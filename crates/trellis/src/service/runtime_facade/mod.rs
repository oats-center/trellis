//! High-level Trellis service runtime facade for generated Rust services.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::marker::PhantomData;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use async_nats::header::HeaderMap;
use base64::{engine::general_purpose::STANDARD, Engine as _};
use bytes::Bytes;
use futures_util::future::BoxFuture;
use futures_util::{Stream, StreamExt};
use opentelemetry::trace::{FutureExt as _, TraceContextExt as _};
use tokio::sync::mpsc;
use tokio::task::AbortHandle;
use tracing_opentelemetry::OpenTelemetrySpanExt as _;
use trellis_protocol::event_patterns_overlap;

pub use super::core_bootstrap::CoreBootstrapBinding;
use super::resources::{validate_kv_binding, validate_store_binding};
use super::resources::{KvHandle, KvResourceHandle, StoreHandle, StoreResourceHandle};
use super::transfer::{
    spawn_download_transfer_endpoint, spawn_upload_transfer_endpoint_with_completion,
    spawn_upload_transfer_endpoint_with_progress_and_completion,
};
use super::{
    bootstrap_service_host, control_subject, BootstrapBindingInfo, DownloadTransferGrantPlan,
    EventPublisher, HandlerResult, JobsResourceBinding, KvResourceBinding, LiveDescriptor,
    OperationControl, OperationDescriptor, OperationTransferProgress, RequestContext, Router,
    RpcDescriptor, ServerError, ServiceResourceBindings, StoreResourceBinding, StoreResourceClient,
    UploadTransferCompletion, UploadTransferSession,
};

use crate::client::{
    EventReplayPolicy, EventSubscribeOptions, EventSubscriptionMode,
    ServiceConnectWithContractOptions, TrellisClient, TrellisClientError,
};
use crate::jobs::{
    start_worker_host_from_client, JobDescriptor, JobManager, JobProcessError, JobRef, JobsError,
    TrellisJobEventPublisher, TrellisJobMetaSource, WorkerHostHandle, WorkerHostOptions,
};
use crate::service::local_validator::LocalAuthVerifier;

const DURABLE_EVENT_CONSUMER_RETRY_MS: u64 = 100;
static SERVICE_EVENT_HANDLER_ID: AtomicU64 = AtomicU64::new(1);

type SharedDurableEventListeners =
    Arc<StdMutex<BTreeMap<DurableEventListenerKey, SharedDurableEventListener>>>;
type SharedEventHandler = Arc<
    dyn Fn(
            Bytes,
            ServiceEventListenerContext,
        ) -> BoxFuture<'static, Result<(), ServiceRuntimeError>>
        + Send
        + Sync,
>;

#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd)]
struct DurableEventListenerKey {
    stream: String,
    durable_name: String,
}

struct SharedDurableEventListener {
    registrations: BTreeMap<String, EventRegistration>,
    concurrency: u32,
    pull_abort_handles: Vec<AbortHandle>,
}

#[derive(Clone)]
struct EventRegistration {
    event_api_id: String,
    event_name: String,
    publish_action: trellis_protocol::CatalogActionIdentity,
    handlers: BTreeMap<u64, SharedEventHandler>,
}

struct DurableEventPullConfig {
    key: DurableEventListenerKey,
    subscribe_options: EventSubscribeOptions,
    replay_subscribe_options: EventSubscribeOptions,
    context: ServiceEventListenerContext,
    ack_wait: Duration,
    backoff: Vec<Duration>,
    max_deliver: u64,
    resource_id: String,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct ConsumerReplayEnvelope {
    dead_letter_id: String,
    generation: u64,
    resource_id: String,
    original_record_sequence: u64,
    original_subject: String,
    original_payload_bytes: Vec<u8>,
    original_headers: BTreeMap<String, Vec<String>>,
}

#[derive(serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "camelCase")]
struct ConsumerDeliveryReport {
    resource_id: String,
    source_stream: String,
    source_sequence: String,
    delivery_count: u64,
    delivery_proof: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    replay_generation: Option<u64>,
    outcome: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
}

struct ConsumerReportDelivery;
struct ConsumerDeadLetterInspect;

#[derive(serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "camelCase")]
struct ConsumerDeadLetterInspectInput {
    resource_id: String,
    dead_letter_id: String,
}

impl crate::generated::RpcDescriptor for ConsumerReportDelivery {
    type Input = ConsumerDeliveryReport;
    type Output = serde_json::Value;
    type Error = serde_json::Value;

    const API_ID: &'static str = "trellis.events@v1";
    const DESCRIPTOR_NAME: &'static str = "rpc.Consumers.ReportDelivery";
    // `rpc.v1.<token of trellis.events@v1>.Consumers.ReportDelivery`
    const SUBJECT: &'static str = "rpc.v1.dHJlbGxpcy5ldmVudHNAdjE.Consumers.ReportDelivery";
    const KEY: &'static str = "events.Consumers.ReportDelivery";
    const CALLER_CAPABILITIES: &'static [&'static str] = &[];
    const DOWNLOAD: bool = false;
    // Only called through, never served here; the events service validates.
    const INPUT_SCHEMA_JSON: &'static str = "{}";

    fn decode_error(value: serde_json::Value) -> Result<Option<Self::Error>, serde_json::Error> {
        Ok(Some(value))
    }
}

impl crate::generated::RpcDescriptor for ConsumerDeadLetterInspect {
    type Input = ConsumerDeadLetterInspectInput;
    type Output = serde_json::Value;
    type Error = serde_json::Value;

    const API_ID: &'static str = "trellis.events@v1";
    const DESCRIPTOR_NAME: &'static str = "rpc.DeadLetters.Inspect";
    // `rpc.v1.<token of trellis.events@v1>.DeadLetters.Inspect`
    const SUBJECT: &'static str = "rpc.v1.dHJlbGxpcy5ldmVudHNAdjE.DeadLetters.Inspect";
    const KEY: &'static str = "events.DeadLetters.Inspect";
    const CALLER_CAPABILITIES: &'static [&'static str] = &[];
    const DOWNLOAD: bool = false;
    // Only called through, never served here; the events service validates.
    const INPUT_SCHEMA_JSON: &'static str = "{}";

    fn decode_error(value: serde_json::Value) -> Result<Option<Self::Error>, serde_json::Error> {
        Ok(Some(value))
    }
}

#[derive(Clone)]
struct ServiceEventListenerRegistration {
    event_listeners: SharedDurableEventListeners,
    key: DurableEventListenerKey,
    subject: String,
    handler_id: u64,
}

struct ServiceEventListenerRegistryCleanup {
    event_listeners: SharedDurableEventListeners,
}

impl ServiceEventListenerRegistryCleanup {
    fn new(event_listeners: SharedDurableEventListeners) -> Self {
        Self { event_listeners }
    }
}

impl Drop for ServiceEventListenerRegistryCleanup {
    fn drop(&mut self) {
        remove_service_event_listeners(&self.event_listeners);
    }
}

/// Default request/connect timeout for service bootstrap and NATS RPC calls.
pub const DEFAULT_TIMEOUT_MS: u64 = 5_000;

/// The identity a service connects with.
#[derive(Clone, Debug)]
enum ServiceIdentity<'a> {
    /// A base64url-encoded provisioned identity seed.
    Seed(&'a str),
    /// Enroll a new instance with an enrollment secret.
    #[cfg(feature = "http")]
    Enroll(Box<super::enrollment::Enrollment>),
}

/// High-level options for connecting a generated Rust service runtime.
#[derive(Clone)]
pub struct ServiceConnectOptions<'a> {
    /// Broker endpoints supplied by provisioning.
    nats_servers: Vec<String>,
    /// Installation, account, and issuer pin supplied by provisioning.
    trust: crate::client::RuntimeAuthorizationTrust,
    /// Optional display metadata; never an assignment or authorization identity.
    name: Option<&'a str>,
    /// A provisioned seed, or how to enroll a new instance.
    identity: ServiceIdentity<'a>,
    /// Request/connect timeout in milliseconds.
    timeout_ms: u64,
    /// Health heartbeat interval override; absence preserves the production default.
    health_heartbeat_interval_ms: Option<u64>,
    /// Readiness probe and stop timeout.
    lifecycle: super::lifecycle::LifecycleOptions,
    /// Whether the service owns its process: signals, systemd and probes.
    owns_process: bool,
}

impl<'a> ServiceConnectOptions<'a> {
    /// Create service connect options with ergonomic default timeouts.
    pub fn new(
        nats_servers: Vec<String>,
        trust: crate::client::RuntimeAuthorizationTrust,
        provisioned_identity_seed_base64url: &'a str,
    ) -> Self {
        Self {
            nats_servers,
            trust,
            name: None,
            identity: ServiceIdentity::Seed(provisioned_identity_seed_base64url),
            timeout_ms: DEFAULT_TIMEOUT_MS,
            health_heartbeat_interval_ms: None,
            lifecycle: super::lifecycle::LifecycleOptions::default(),
            owns_process: true,
        }
    }

    /// Connect as a new instance that enrolls itself with its deployment's
    /// enrollment secret, instead of a provisioned seed. `origin` is the
    /// Trellis origin the installation was discovered at (the discovered
    /// `issuer`).
    ///
    /// The secret comes from [`Self::with_enrollment_secret`], or else from
    /// `TRELLIS_ENROLLMENT_SECRET`. Without [`Self::with_key_file`] the key
    /// lives in memory only: every start enrolls a new instance, which retires
    /// itself when the service stops gracefully.
    #[cfg(feature = "http")]
    pub fn enrolling(
        nats_servers: Vec<String>,
        trust: crate::client::RuntimeAuthorizationTrust,
        origin: impl Into<String>,
    ) -> Self {
        let mut options = Self::new(nats_servers, trust, "");
        options.identity = ServiceIdentity::Enroll(Box::new(super::enrollment::Enrollment {
            origin: origin.into(),
            secret: None,
            key_file: None,
            title: None,
        }));
        options
    }

    /// The enrollment secret for an [`Self::enrolling`] service. Has no effect
    /// on a provisioned seed.
    #[cfg(feature = "http")]
    #[must_use]
    pub fn with_enrollment_secret(mut self, secret: impl Into<String>) -> Self {
        if let ServiceIdentity::Enroll(enrollment) = &mut self.identity {
            enrollment.secret = Some(secret.into());
        }
        self
    }

    /// Keep an [`Self::enrolling`] service's identity key in this file, so
    /// the process keeps its instance across restarts. On start it connects
    /// with the stored key first and retries transient failures; it enrolls a
    /// new key only when Auth reports the stored one retired or unknown, and
    /// it stops with [`ServiceRuntimeError::InstanceRemoved`] when an
    /// administrator removed its instance.
    #[cfg(feature = "http")]
    #[must_use]
    pub fn with_key_file(mut self, path: impl Into<std::path::PathBuf>) -> Self {
        if let ServiceIdentity::Enroll(enrollment) = &mut self.identity {
            enrollment.key_file = Some(path.into());
        }
        self
    }

    /// Title an [`Self::enrolling`] service's new instance; the host name by
    /// default.
    #[cfg(feature = "http")]
    #[must_use]
    pub fn with_instance_title(mut self, title: impl Into<String>) -> Self {
        if let ServiceIdentity::Enroll(enrollment) = &mut self.identity {
            enrollment.title = Some(title.into());
        }
        self
    }

    /// Run as part of a host process that owns its own signals and readiness,
    /// as Trellis's built-in services do: `run` ignores SIGTERM and Ctrl-C,
    /// and nothing is sent to systemd.
    #[doc(hidden)]
    #[must_use]
    pub const fn embedded_in_host(mut self) -> Self {
        self.owns_process = false;
        self
    }

    /// Attach optional display metadata without changing the server-owned assignment.
    pub fn with_name(mut self, name: &'a str) -> Self {
        self.name = Some(name);
        self
    }

    /// Set the request/connect timeout in milliseconds.
    pub const fn with_timeout_ms(mut self, timeout_ms: u64) -> Self {
        self.timeout_ms = timeout_ms;
        self
    }

    /// Set the interval for genuine signed health heartbeats (1000–600000 ms).
    /// The default remains 30 seconds when this method is not called.
    pub const fn with_health_heartbeat_interval_ms(mut self, interval_ms: u64) -> Self {
        self.health_heartbeat_interval_ms = Some(interval_ms);
        self
    }

    /// Keep a file at `path` while the service serves, for orchestrators that
    /// check for a file. It is removed whenever the service stops serving.
    #[must_use]
    pub fn with_readiness_file(mut self, path: impl Into<std::path::PathBuf>) -> Self {
        self.lifecycle.readiness_file = Some(path.into());
        self
    }

    /// Answer HTTP readiness and liveness probes on `address`.
    ///
    /// `GET /ready` returns 200 while the service serves and 503 otherwise;
    /// `GET /live` returns 200 until it has stopped. The listener opens when
    /// the service starts connecting, so liveness answers while it waits for
    /// approval or settings.
    #[must_use]
    pub const fn with_readiness_http(mut self, address: std::net::SocketAddr) -> Self {
        self.lifecycle.readiness_http = Some(address);
        self
    }

    /// How long a stopping service waits for the requests, deliveries and jobs
    /// it holds before it hands the rest back. The default is
    /// [`DEFAULT_STOP_TIMEOUT`](super::DEFAULT_STOP_TIMEOUT).
    #[must_use]
    pub const fn with_stop_timeout(mut self, timeout: Duration) -> Self {
        self.lifecycle.stop_timeout = timeout;
        self
    }
}

/// Errors returned by the high-level service runtime facade.
#[derive(Debug, thiserror::Error)]
pub enum ServiceRuntimeError {
    /// Client-side bootstrap, transport, or outbound RPC failure.
    #[error(transparent)]
    Client(#[from] TrellisClientError),

    /// Server-side handler, auth-validation, or runtime-loop failure.
    #[error(transparent)]
    Server(Box<ServerError>),

    /// A service event listener handler failed while processing a concrete event message.
    #[error("event handler failed: {source}")]
    EventHandler {
        /// Handler failure returned by the service implementation.
        source: Box<ServerError>,
        /// Event metadata observed from the delivered message.
        context: Box<ServiceEventListenerContext>,
    },

    /// The service bootstrap response did not include a resource binding.
    #[error("service bootstrap response did not include a binding")]
    MissingBootstrapBinding,

    /// The HTTP readiness probe could not listen on its address.
    #[error("readiness probe could not listen: {0}")]
    ReadinessProbe(#[source] std::io::Error),

    /// Readmitted with only the right to submit a build, this running build no
    /// longer answers for its instance: the deployment moved past it.
    #[error(
        "this build is no longer installed for its instance; restart it with the \
        deployment's current build"
    )]
    BuildRetired,

    /// An administrator removed the instance whose key is in this key file.
    /// The process does not enroll again on its own.
    #[error(
        "an administrator removed the instance whose key is in {}; this process will not \
        enroll again on its own",
        key_file.display()
    )]
    InstanceRemoved {
        /// The key file of the removed instance.
        key_file: std::path::PathBuf,
    },

    /// Trellis retired this enrolled instance, or an administrator removed
    /// it, while it was disconnected: its key can never connect again.
    /// Starting the process again enrolls a new instance while its secret
    /// is still valid.
    #[error(
        "this instance was retired or removed while it was disconnected; start the process \
        again to enroll a new instance"
    )]
    InstanceRetired,

    /// An enrolling service has neither a usable stored key nor an
    /// enrollment secret.
    #[error("no enrollment secret was given (set TRELLIS_ENROLLMENT_SECRET)")]
    EnrollmentSecretMissing,

    /// An administrator rejected this build's participant update.
    #[error("an administrator rejected this build's update ({review})")]
    UpdateRejected {
        /// Console page of the rejected update, or the CLI command that shows
        /// it when the installation serves no Console.
        review: String,
    },

    /// The service bootstrap binding could not be parsed as a core binding.
    #[error("invalid service bootstrap binding: {0}")]
    InvalidBootstrapBinding(#[source] serde_json::Error),

    /// Service-private jobs bindings were missing or invalid.
    #[error(transparent)]
    JobsBinding(#[from] crate::jobs::bindings::JobsBindingError),

    /// A service-private jobs worker host failed.
    #[error(transparent)]
    JobWorker(#[from] crate::jobs::internal::WorkerHostError),

    /// A generated jobs queue was not present in the resolved binding.
    #[error("jobs queue '{queue_type}' was not found in service bootstrap bindings")]
    MissingJobQueue {
        /// Declared queue type absent from the binding.
        queue_type: String,
    },

    /// No durable event consumer group was declared for the requested event subject.
    #[error("event subject '{subject}' is not declared in any event consumer group")]
    MissingEventConsumerGroup {
        /// Event subject requested by the listener.
        subject: String,
    },

    /// More than one durable event consumer group matched the requested event subject.
    #[error(
        "event subject '{subject}' is declared in multiple event consumer \
        groups: {}; specify a group",
        groups.join(", ")
    )]
    AmbiguousEventConsumerGroup {
        /// Event subject requested by the listener.
        subject: String,
        /// Matching group names.
        groups: Vec<String>,
    },

    /// The requested event consumer group is not present in the bootstrap binding.
    #[error("event consumer group '{group}' was not found in service bootstrap bindings")]
    EventConsumerGroupNotFound {
        /// Requested event consumer group name.
        group: String,
    },

    /// The requested event consumer group does not include the event subject.
    #[error("event consumer group '{group}' does not include event subject '{subject}'")]
    EventConsumerGroupSubjectMismatch {
        /// Requested event consumer group name.
        group: String,
        /// Event subject requested by the listener.
        subject: String,
    },

    /// A bound durable listener count must be at least one.
    #[error(
        "event consumer group '{group}' has invalid listener concurrency \
        {concurrency}; expected >= 1"
    )]
    InvalidEventListenerConcurrency {
        /// Event consumer group name.
        group: String,
        /// Invalid requested listener count.
        concurrency: u32,
    },

    /// Registrations sharing one durable consumer must use the same local count.
    #[error(
        "event consumer group '{group}' already uses listener concurrency \
        {existing}; requested {requested}"
    )]
    EventListenerConcurrencyMismatch {
        /// Event consumer group name.
        group: String,
        /// Listener count already registered locally.
        existing: u32,
        /// Conflicting requested listener count.
        requested: u32,
    },
}

impl From<ServerError> for ServiceRuntimeError {
    fn from(source: ServerError) -> Self {
        Self::Server(Box::new(source))
    }
}

/// Options for registering a service event listener.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServiceEventListenOptions {
    /// Listener delivery mode. Durable listeners use Trellis-provisioned bindings by default.
    pub mode: ServiceEventListenerMode,
    /// Contract-local event consumer group name. Required when more than one group matches.
    pub group: Option<String>,
}

impl Default for ServiceEventListenOptions {
    fn default() -> Self {
        Self {
            mode: ServiceEventListenerMode::Durable,
            group: None,
        }
    }
}

/// Runtime context passed to service event listener handlers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServiceEventListenerContext {
    /// Listener delivery mode.
    pub mode: ServiceEventListenerMode,
    /// Contract-local event consumer group selected for durable listeners.
    pub group: Option<String>,
    /// Trellis event id from the `Nats-Msg-Id` header, when present.
    pub id: Option<String>,
    /// Trellis event timestamp from the `Trellis-Event-Time` header, when present.
    pub time: Option<String>,
    /// W3C traceparent propagated with the event, when present.
    pub traceparent: Option<String>,
    /// Raw event transport headers delivered with the message.
    pub headers: HeaderMap,
    /// Verified publisher metadata from local event verification, when available.
    pub publisher: Option<ServiceEventPublisherContext>,
}

/// Verified event publisher metadata produced by local event verification.
///
/// The publisher projection is derived from the verified authorization
/// context bound into the event proof: principal kind, deployment/instance
/// identity, participant contract identity, and the active session state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServiceEventPublisherContext {
    /// Publisher participant kind.
    pub kind: String,
    /// Publisher deployment id, when the publisher is deployment-backed.
    pub deployment_id: Option<String>,
    /// Publisher runtime instance id, when known.
    pub instance_id: Option<String>,
    /// Publisher contract id, when known.
    pub contract_id: Option<String>,
    /// Publisher contract digest, when known.
    pub contract_digest: Option<String>,
    /// Retained session lifecycle status used for validation.
    pub session_status: String,
}

/// Event listener delivery mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ServiceEventListenerMode {
    /// Delivery comes from a live NATS subscription without durable JetStream cursor metadata.
    Ephemeral,
    /// Delivery comes from a Trellis-provisioned durable JetStream consumer.
    Durable,
}

/// Handle for a registered service event listener.
///
/// Call [`ServiceEventListenerHandle::abort`] to stop delivery for this handler
/// registration. Durable listeners are removed from the shared listener registry;
/// when the last handler for a durable consumer is removed, the shared pull task
/// is also aborted.
pub struct ServiceEventListenerHandle {
    task: Option<AbortHandle>,
    registration: StdMutex<Option<ServiceEventListenerRegistration>>,
}

impl std::fmt::Debug for ServiceEventListenerHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ServiceEventListenerHandle")
            .field(
                "has_registration",
                &self
                    .registration
                    .lock()
                    .map(|registration| registration.is_some())
                    .unwrap_or(false),
            )
            .finish_non_exhaustive()
    }
}

impl ServiceEventListenerHandle {
    fn new(
        task: Option<AbortHandle>,
        registration: Option<ServiceEventListenerRegistration>,
    ) -> Self {
        Self {
            task,
            registration: StdMutex::new(registration),
        }
    }

    /// Abort this listener and remove its durable handler registration, if any.
    pub fn abort(&self) {
        if let Ok(mut registration) = self.registration.lock() {
            if let Some(registration) = registration.take() {
                remove_service_event_listener_registration(registration);
            }
        }
        if let Some(task) = &self.task {
            task.abort();
        }
    }
}

impl Drop for ServiceEventListenerHandle {
    fn drop(&mut self) {
        self.abort();
    }
}

/// When a service's job workers and durable consumer loops take work.
///
/// Nothing is fetched until `open`, which the service calls as it starts
/// serving, once `attached` finds every loop's consumers at the broker.
/// `begin` stops every loop from fetching more; `hand_back` makes a loop that
/// still holds a delivery give it back at once. `idle` resolves when
/// no loop runs.
#[derive(Clone)]
pub(crate) struct EventDrain {
    serving: Arc<tokio::sync::watch::Sender<bool>>,
    draining: Arc<tokio::sync::watch::Sender<bool>>,
    hand_back: Arc<tokio::sync::watch::Sender<bool>>,
    running: Arc<tokio::sync::watch::Sender<usize>>,
    /// Loops that have not yet found their consumers at the broker.
    attaching: Arc<tokio::sync::watch::Sender<usize>>,
}

impl Default for EventDrain {
    fn default() -> Self {
        Self {
            serving: Arc::new(tokio::sync::watch::channel(false).0),
            draining: Arc::new(tokio::sync::watch::channel(false).0),
            hand_back: Arc::new(tokio::sync::watch::channel(false).0),
            running: Arc::new(tokio::sync::watch::channel(0).0),
            attaching: Arc::new(tokio::sync::watch::channel(0).0),
        }
    }
}

impl EventDrain {
    fn open(&self) {
        self.serving.send_replace(true);
    }

    /// Turns true once the service serves; job workers wait for it.
    fn serving(&self) -> tokio::sync::watch::Receiver<bool> {
        self.serving.subscribe()
    }

    /// Wait until the service serves. Returns `false` if it stops first.
    async fn wait_serving(&self) -> bool {
        let mut serving = self.serving.subscribe();
        let mut draining = self.draining.subscribe();
        tokio::select! {
            result = serving.wait_for(|serving| *serving) => result.is_ok(),
            _ = draining.wait_for(|draining| *draining) => false,
        }
    }

    fn begin(&self) {
        self.draining.send_replace(true);
    }

    fn hand_back(&self) {
        self.hand_back.send_replace(true);
    }

    fn is_draining(&self) -> bool {
        *self.draining.borrow()
    }

    async fn draining(&self) {
        if self.is_draining() {
            return;
        }
        let mut draining = self.draining.subscribe();
        let _ = draining.wait_for(|draining| *draining).await;
    }

    async fn hand_back_requested(&self) {
        let mut hand_back = self.hand_back.subscribe();
        // The sender lives as long as this drain, so this only ends on a request.
        let _ = hand_back.wait_for(|hand_back| *hand_back).await;
    }

    /// Count one running loop until the returned guard drops.
    fn enter(&self) -> EventLoopGuard {
        self.running.send_modify(|running| *running += 1);
        EventLoopGuard(Arc::clone(&self.running))
    }

    /// Count one loop as attaching until the returned guard drops.
    fn attaching(&self) -> AttachingGuard {
        self.attaching.send_modify(|attaching| *attaching += 1);
        AttachingGuard(Some(Arc::clone(&self.attaching)))
    }

    /// Resolves once every loop has found its consumers at the broker.
    async fn attached(&self) {
        let mut attaching = self.attaching.subscribe();
        let _ = attaching.wait_for(|attaching| *attaching == 0).await;
    }

    async fn idle(&self) {
        let mut running = self.running.subscribe();
        let _ = running.wait_for(|running| *running == 0).await;
    }
}

struct EventLoopGuard(Arc<tokio::sync::watch::Sender<usize>>);

impl Drop for EventLoopGuard {
    fn drop(&mut self) {
        self.0.send_modify(|running| *running -= 1);
    }
}

/// One loop counted as attaching. Dropping it stops counting the loop, which
/// found its consumers or was removed; [`AttachingGuard::failed`] keeps it
/// counted, so a loop whose lookup failed never lets the service serve.
struct AttachingGuard(Option<Arc<tokio::sync::watch::Sender<usize>>>);

impl AttachingGuard {
    fn failed(mut self) {
        self.0 = None;
    }
}

impl Drop for AttachingGuard {
    fn drop(&mut self) {
        if let Some(attaching) = self.0.take() {
            attaching.send_modify(|attaching| *attaching -= 1);
        }
    }
}

/// Cloneable handle exposed to registered service handlers.
mod connected;
mod durable_events;
mod handle;
#[cfg(test)]
mod tests;

use durable_events::{remove_service_event_listener_registration, remove_service_event_listeners};

pub use connected::ConnectedServiceRuntime;
pub use handle::{
    ServiceHandle, ServiceHandlerContext, ServiceLiveHandlerContext, ServiceOutboxDispatcher,
};
