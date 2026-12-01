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
#[derive(Clone)]
pub struct ServiceHandle {
    transfer_tasks: Arc<super::transfer::TransferTasks>,
    client: Arc<TrellisClient>,
    transport: super::router::GenerationPin,
    service_name: Arc<str>,
    binding: CoreBootstrapBinding,
    resources: ServiceResourceBindings,
    event_listeners: SharedDurableEventListeners,
    event_failures: mpsc::UnboundedSender<ServiceRuntimeError>,
    auth: LocalAuthVerifier,
    event_subscribe_needs: &'static [&'static str],
    event_drain: EventDrain,
}

impl std::fmt::Debug for ServiceHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ServiceHandle")
            .field("service_name", &self.service_name)
            .field("binding", &self.binding)
            .finish_non_exhaustive()
    }
}

impl ServiceHandle {
    /// Return the authenticated transport used by generated clients.
    pub fn generated_client(&self) -> crate::generated::Client {
        crate::generated::Client::from_client(Arc::clone(&self.client))
    }

    /// Return the authenticated service session's public key.
    pub fn session_key(&self) -> &str {
        &self.client.auth().session_key
    }

    fn client(&self) -> &Arc<TrellisClient> {
        &self.client
    }

    /// Move this service's own authority off `issuer_key_id` before that key
    /// is revoked, so the service can still sign the reply that revokes it.
    /// The Trellis runtime uses this for `Issuers.Revoke`.
    ///
    /// # Errors
    ///
    /// Returns [`ServerError::Internal`] when the authority is still signed by
    /// the key after `timeout`.
    #[doc(hidden)]
    pub async fn release_own_issuer(
        &self,
        issuer_key_id: &str,
        timeout: std::time::Duration,
    ) -> Result<(), ServerError> {
        self.client
            .release_issuer(issuer_key_id, timeout)
            .await
            .map_err(|error| ServerError::Internal(error.to_string()))
    }

    /// The issuer key that signed the own authority this service signs its
    /// replies with, or `None` while it holds no usable authority. The
    /// Trellis runtime checks it as `Issuers.Revoke` commits.
    #[doc(hidden)]
    pub fn own_issuer_key_id(&self) -> Option<String> {
        self.client
            .authorization_owner()
            .own_authority()
            .ok()
            .map(|authority| authority.authority().issuer_key_id.clone())
    }

    /// Return the service instance name used during bootstrap.
    pub fn service_name(&self) -> &str {
        &self.service_name
    }

    /// Return the parsed core bootstrap binding supplied by service bootstrap.
    pub fn binding(&self) -> &CoreBootstrapBinding {
        &self.binding
    }

    /// Return all typed resource bindings resolved during service bootstrap.
    pub fn resources(&self) -> &ServiceResourceBindings {
        &self.resources
    }

    /// Return one KV/state resource binding by contract-local resource name.
    pub fn kv_binding(&self, name: &str) -> Result<&KvResourceBinding, ServerError> {
        self.resources
            .kv
            .get(name)
            .ok_or_else(|| ServerError::MissingResourceBinding {
                service_name: self.service_name().to_string(),
                resource_kind: "kv".to_string(),
                resource_name: name.to_string(),
            })
    }

    /// Open one generated typed KV resource against its installed binding.
    #[doc(hidden)]
    pub async fn generated_kv_handle<T>(
        &self,
        name: &str,
        codec: crate::client::ResourceCodec<T>,
    ) -> Result<KvHandle<T>, ServerError>
    where
        T: crate::generated::Codec + Send + 'static,
    {
        let binding = self.kv_binding(name)?;
        validate_kv_binding(self.service_name(), name, binding)?;
        // The logical handle owns no generation: every KV call acquires a
        // suitable generation for this resource's exact subject family.
        let client = crate::service::resources::backend::BoundKvResourceClient::managed(
            self.client().transport_generations(),
            binding.clone(),
            self.client().timeout_ms(),
        );
        Ok(KvResourceHandle::from_generated(
            name,
            binding.clone(),
            codec,
            client,
            self.client.watch_availability(),
        ))
    }

    /// Return one object-store resource binding by contract-local resource name.
    pub fn store_binding(&self, name: &str) -> Result<&StoreResourceBinding, ServerError> {
        self.resources
            .store
            .get(name)
            .ok_or_else(|| ServerError::MissingResourceBinding {
                service_name: self.service_name().to_string(),
                resource_kind: "store".to_string(),
                resource_name: name.to_string(),
            })
    }

    /// Return the service-private jobs resource binding.
    pub fn jobs_binding(&self) -> Result<&JobsResourceBinding, ServerError> {
        self.resources
            .jobs
            .as_ref()
            .ok_or_else(|| ServerError::MissingResourceBinding {
                service_name: self.service_name().to_string(),
                resource_kind: "jobs".to_string(),
                resource_name: "jobs".to_string(),
            })
    }

    /// Return an event publisher backed by the connected Trellis client.
    pub fn event_publisher(&self) -> EventPublisher {
        EventPublisher::new(Arc::clone(self.client()))
    }

    /// Create a typed service-private job for generated participant code.
    ///
    /// A key policy that refuses the job fails with [`JobsError::NotEnqueued`].
    #[doc(hidden)]
    pub async fn generated_create_job<D>(
        &self,
        payload: D::Payload,
    ) -> Result<JobRef<D::Payload, D::Result, D::Update>, JobsError>
    where
        D: JobDescriptor,
    {
        let (manager, queue, _lease) = self.job_manager::<D>().await?;
        let job = manager
            .create(D::QUEUE_TYPE, payload)
            .await
            .map_err(|error| match error {
                crate::jobs::JobManagerError::NotEnqueued(error) => {
                    JobsError::NotEnqueued(error.into())
                }
                error => submit_failure(D::QUEUE_TYPE, &error),
            })?;
        Ok(JobRef::from_runtime(
            job,
            self.client().clone(),
            manager.bindings().clone(),
            queue,
            D::UPDATE_SCHEMA,
        ))
    }

    /// Submit a typed service-private job through its queue's key policy for
    /// generated participant code.
    #[doc(hidden)]
    pub async fn generated_submit_job<D>(
        &self,
        payload: D::Payload,
    ) -> Result<crate::jobs::JobSubmitOutcome<D::Payload, D::Result, D::Update>, JobsError>
    where
        D: JobDescriptor,
    {
        use crate::jobs::manager::JobSubmitOutcome as Submitted;
        use crate::jobs::JobSubmitOutcome;
        let (manager, queue, _lease) = self.job_manager::<D>().await?;
        let job_ref = |job| {
            JobRef::from_runtime(
                job,
                self.client().clone(),
                manager.bindings().clone(),
                queue.clone(),
                D::UPDATE_SCHEMA,
            )
        };
        let identity = |id: String| crate::jobs::JobIdentity {
            service: manager.bindings().service_name.clone(),
            job_type: D::QUEUE_TYPE.to_owned(),
            id,
        };
        Ok(
            match manager
                .submit(D::QUEUE_TYPE, payload)
                .await
                .map_err(|error| submit_failure(D::QUEUE_TYPE, &error))?
            {
                Submitted::Accepted { job, key } => JobSubmitOutcome::Accepted {
                    job_ref: job_ref(job),
                    key,
                },
                Submitted::Rejected(error) => JobSubmitOutcome::Rejected(error.into()),
                Submitted::Coalesced {
                    key,
                    existing_job_id,
                    reason,
                } => JobSubmitOutcome::Coalesced {
                    key,
                    existing: identity(existing_job_id),
                    reason,
                },
                Submitted::Replaced {
                    key,
                    replaced_job_id,
                    job,
                } => JobSubmitOutcome::Replaced {
                    key,
                    replaced: identity(replaced_job_id),
                    job_ref: job_ref(job),
                },
            },
        )
    }

    /// Subscribe to one job's live-only updates by ID for generated participant code.
    #[doc(hidden)]
    pub async fn generated_job_updates<D>(
        &self,
        job_id: &str,
    ) -> Result<
        futures_util::stream::BoxStream<
            'static,
            Result<crate::jobs::JobUpdate<D::Update>, JobsError>,
        >,
        JobsError,
    >
    where
        D: JobDescriptor,
    {
        let schema = D::UPDATE_SCHEMA.ok_or_else(|| JobsError::Message {
            message: format!("jobs queue '{}' does not declare updates", D::QUEUE_TYPE),
        })?;
        let (_, queue, _) = self.job_manager::<D>().await?;
        let lease = self
            .client()
            .transport_generations()
            .acquire_application_published()
            .map_err(|error| JobsError::Message {
                message: error.to_string(),
            })?;
        let waiter = crate::jobs::runtime_ref::NatsJobWaiter::new(
            self.client().clone(),
            lease.nats().clone(),
            queue,
            Duration::from_secs(30),
        );
        let updates = waiter.updates(job_id, schema).await?;
        // The stream keeps the transport it subscribed on.
        Ok(Box::pin(updates.map(move |update| {
            let _ = &lease;
            update
        })))
    }

    /// Prepare a typed service-private job for a durable outbox for generated
    /// participant code.
    #[doc(hidden)]
    pub fn generated_prepare_job<D>(
        &self,
        payload: D::Payload,
    ) -> Result<crate::jobs::PreparedJobSubmission, JobsError>
    where
        D: JobDescriptor,
    {
        let binding = self
            .binding
            .jobs_runtime_binding()
            .map_err(|error| JobsError::Message {
                message: error.to_string(),
            })?;
        crate::jobs::manager::prepare_submission::<_, String>(
            &TrellisJobMetaSource,
            &binding.jobs,
            D::QUEUE_TYPE,
            payload,
        )
        .map_err(|error| JobsError::Message {
            message: error.to_string(),
        })
    }

    /// Return a dispatcher that publishes this service's outboxed events and
    /// submits its outboxed jobs; see [`crate::client::dispatch_outbox_once`].
    pub fn outbox_dispatcher(&self) -> ServiceOutboxDispatcher {
        ServiceOutboxDispatcher {
            handle: self.clone(),
        }
    }

    async fn job_manager<D>(
        &self,
    ) -> Result<
        (
            JobManager<TrellisJobEventPublisher, TrellisJobMetaSource>,
            crate::jobs::JobsQueueBinding,
            crate::client::TransportLease,
        ),
        JobsError,
    >
    where
        D: JobDescriptor,
    {
        self.job_manager_for(D::QUEUE_TYPE).await
    }

    async fn job_manager_for(
        &self,
        queue_type: &str,
    ) -> Result<
        (
            JobManager<TrellisJobEventPublisher, TrellisJobMetaSource>,
            crate::jobs::JobsQueueBinding,
            crate::client::TransportLease,
        ),
        JobsError,
    > {
        let binding = self
            .binding
            .jobs_runtime_binding()
            .map_err(|error| JobsError::Message {
                message: error.to_string(),
            })?;
        let queue = binding
            .jobs
            .queues
            .get(queue_type)
            .cloned()
            .ok_or_else(|| JobsError::Message {
                message: format!("missing jobs queue binding '{}'", queue_type),
            })?;
        let lease = self
            .client()
            .acquire_transport(&[], &[], self.client().transport_deadline())
            .await
            .map_err(|error| JobsError::Message {
                message: error.to_string(),
            })?;
        let publisher = TrellisJobEventPublisher::new(lease.nats().clone());
        let manager = if queue.key_concurrency.is_some() {
            let coordinator = crate::jobs::keys::NatsKeyCoordinator::open_for_service(
                lease.nats().clone(),
                &binding.jobs.namespace,
            )
            .await
            .map_err(|error| JobsError::Message {
                message: error.to_string(),
            })?;
            JobManager::new_with_key_coordinator(
                publisher,
                binding.jobs,
                TrellisJobMetaSource,
                Arc::new(coordinator),
            )
        } else {
            JobManager::new(publisher, binding.jobs, TrellisJobMetaSource)
        };
        // The manager publishes on this generation's connection, so the caller
        // holds the lease until its submission has finished.
        Ok((manager, queue, lease))
    }

    /// Start a descriptor-backed event listener.
    pub async fn listen_event<D, F, Fut>(
        &self,
        handler: F,
        options: ServiceEventListenOptions,
    ) -> Result<ServiceEventListenerHandle, ServiceRuntimeError>
    where
        D: crate::client::EventDescriptor + 'static,
        D::Event: Send + 'static,
        F: Fn(D::Event, ServiceEventListenerContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), ServerError>> + Send + 'static,
    {
        listen_event_with_bindings::<D, _, _>(self, self.auth.api_id(), handler, options).await
    }

    /// Start a descriptor-backed event listener with an explicit owning API id.
    ///
    /// Use this form for events imported from another participant contract; the
    /// API id is part of the precompiled event descriptor and is required for
    /// exact publisher-permission verification.
    pub async fn listen_event_with_api_id<D, F, Fut>(
        &self,
        event_api_id: &str,
        handler: F,
        options: ServiceEventListenOptions,
    ) -> Result<ServiceEventListenerHandle, ServiceRuntimeError>
    where
        D: crate::client::EventDescriptor + 'static,
        D::Event: Send + 'static,
        F: Fn(D::Event, ServiceEventListenerContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), ServerError>> + Send + 'static,
    {
        listen_event_with_bindings::<D, _, _>(self, event_api_id, handler, options).await
    }

    /// Open a bound object-store resource client by contract-local resource name.
    pub async fn store_client(&self, name: &str) -> Result<StoreHandle, ServerError> {
        let binding = self.store_binding(name)?;
        validate_store_binding(self.service_name(), name, binding)?;
        // The logical handle owns no generation: every store call acquires a
        // suitable generation for this resource's exact subject family.
        let client = crate::service::resources::backend::BoundStoreResourceClient::managed(
            self.client().transport_generations(),
            binding.clone(),
            self.client().timeout_ms(),
        );
        Ok(StoreResourceHandle::new(
            self.service_name(),
            name,
            binding.clone(),
            client,
            self.client.watch_availability(),
        ))
    }

    /// Subscribe and run an upload transfer endpoint backed by the connected NATS client.
    pub async fn spawn_upload_transfer_endpoint_with_progress<C, F>(
        &self,
        session: UploadTransferSession,
        store: C,
        on_progress: F,
    ) -> Result<(), ServerError>
    where
        C: StoreResourceClient,
        F: Fn(OperationTransferProgress) + Send + Sync + 'static,
    {
        let lease = match self.transport.lease() {
            Some(lease) => lease.clone(),
            None => self
                .client()
                .acquire_transport(&[], &[], self.client().transport_deadline())
                .await
                .map_err(|error| ServerError::Internal(error.to_string()))?,
        };
        let completion = spawn_upload_transfer_endpoint_with_progress_and_completion(
            Arc::clone(&self.client),
            session,
            store,
            lease,
            on_progress,
        )
        .await?;
        self.transfer_tasks
            .own(tokio::spawn(async move {
                completion.completed().await.map(|_| ())
            }))
            .await?;
        Ok(())
    }

    /// Subscribe and run an upload transfer endpoint that can be awaited until durable storage.
    pub async fn spawn_upload_transfer_endpoint_with_completion<C>(
        &self,
        session: UploadTransferSession,
        store: C,
    ) -> Result<UploadTransferCompletion, ServerError>
    where
        C: StoreResourceClient,
    {
        let lease = match self.transport.lease() {
            Some(lease) => lease.clone(),
            None => self
                .client()
                .acquire_transport(&[], &[], self.client().transport_deadline())
                .await
                .map_err(|error| ServerError::Internal(error.to_string()))?,
        };
        spawn_upload_transfer_endpoint_with_completion(
            Arc::clone(&self.client),
            session,
            store,
            lease,
        )
        .await
    }

    /// Run a download on the request's accepting generation, retaining it until
    /// completion, cancellation, or expiry. Outside a handler, use the current generation.
    pub async fn spawn_download_transfer_endpoint<C>(
        &self,
        plan: DownloadTransferGrantPlan,
        store: C,
    ) -> Result<(), ServerError>
    where
        C: StoreResourceClient,
    {
        let lease = match self.transport.lease() {
            Some(lease) => lease.clone(),
            None => self
                .client()
                .acquire_transport(&[], &[], self.client().transport_deadline())
                .await
                .map_err(|error| ServerError::Internal(error.to_string()))?,
        };
        let task =
            spawn_download_transfer_endpoint(Arc::clone(&self.client), plan, store, lease).await?;
        self.transfer_tasks.own(task).await?;
        Ok(())
    }

    /// Run a download whose bytes come from `reader`, on the request's
    /// accepting generation, retaining it until completion, cancellation, or
    /// expiry. Plan it with
    /// [`ServiceHandlerContext::plan_stream_download_transfer`].
    pub async fn spawn_stream_download_endpoint<R>(
        &self,
        plan: DownloadTransferGrantPlan,
        reader: R,
    ) -> Result<(), ServerError>
    where
        R: tokio::io::AsyncRead + Unpin + Send + 'static,
    {
        let lease = match self.transport.lease() {
            Some(lease) => lease.clone(),
            None => self
                .client()
                .acquire_transport(&[], &[], self.client().transport_deadline())
                .await
                .map_err(|error| ServerError::Internal(error.to_string()))?,
        };
        let task = super::transfer::spawn_stream_download_endpoint(
            Arc::clone(&self.client),
            plan,
            reader,
            lease,
        )
        .await?;
        self.transfer_tasks.own(task).await?;
        Ok(())
    }
}

/// High-level context for one verified live Live handler invocation.
///
/// Embeds the ordinary [`ServiceHandlerContext`] unchanged and adds the source
/// scope's cancellation token. The token has no authority constructor exposed
/// to applications.
#[derive(Debug, Clone)]
pub struct ServiceLiveHandlerContext {
    /// Ordinary service handler context for this invocation.
    pub context: ServiceHandlerContext,
    /// Cancellation for this Live source scope.
    pub cancellation: crate::live::LiveCancellation,
}

/// Delivers a service's outboxed events and jobs through its own bindings.
#[derive(Clone)]
pub struct ServiceOutboxDispatcher {
    handle: ServiceHandle,
}

impl std::fmt::Debug for ServiceOutboxDispatcher {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ServiceOutboxDispatcher")
            .finish_non_exhaustive()
    }
}

impl crate::client::OutboxDispatcher for ServiceOutboxDispatcher {
    type Error = String;

    async fn publish_event(
        &self,
        event: crate::client::PreparedTrellisEvent,
    ) -> Result<(), String> {
        self.handle
            .client()
            .publish_prepared(&event)
            .await
            .map_err(|error| error.to_string())
    }

    async fn dispatch_job(
        &self,
        job: crate::jobs::PreparedJobSubmission,
    ) -> Result<crate::jobs::OutboxJobOutcome, String> {
        use crate::jobs::manager::JobSubmitOutcome as Submitted;
        use crate::jobs::{JobIdentity, JobManagerError, OutboxJobOutcome};
        let job_id = job.job_id().to_owned();
        let queue_type = job.queue().to_owned();
        let binding = self
            .handle
            .binding
            .jobs_runtime_binding()
            .map_err(|error| error.to_string())?;
        if !binding.jobs.queues.contains_key(&queue_type) {
            return Ok(OutboxJobOutcome::Invalid {
                job_id,
                error: format!("this service has no jobs queue '{queue_type}'"),
            });
        }
        let identity = |id: String| JobIdentity {
            service: binding.jobs.service_name.clone(),
            job_type: queue_type.clone(),
            id,
        };
        // A dispatcher that crashed before marking its record comes back with a
        // job that may have finished and freed its key slot. Admitting it again
        // would reserve a slot that no delivery ever clears.
        let keyed = binding.jobs.queues[&queue_type].key_concurrency.is_some();
        let created = keyed
            && crate::jobs::history::read(self.handle.client(), &queue_type, &job_id)
                .await
                .map_err(|error| error.to_string())?
                .iter()
                .any(|(_, event)| event.event_type == crate::jobs::types::JobEventType::Created);
        let (manager, _, _lease) = self
            .handle
            .job_manager_for(&queue_type)
            .await
            .map_err(|error| error.to_string())?;
        let submitted = if created {
            manager.already_admitted(job)
        } else {
            manager.dispatch_prepared(job).await
        };
        Ok(match submitted {
            Ok(Submitted::Accepted { job, key }) => OutboxJobOutcome::Accepted {
                job: identity(job.id),
                key,
            },
            Ok(Submitted::Rejected(error)) => OutboxJobOutcome::Rejected {
                job: identity(job_id),
                error: error.into(),
            },
            Ok(Submitted::Coalesced {
                key,
                existing_job_id,
                ..
            }) => OutboxJobOutcome::Coalesced {
                job: identity(job_id),
                key,
                existing: identity(existing_job_id),
            },
            Ok(Submitted::Replaced {
                key,
                replaced_job_id,
                job,
            }) => OutboxJobOutcome::Replaced {
                job: identity(job.id),
                key,
                replaced: identity(replaced_job_id),
            },
            Err(
                error @ (JobManagerError::InvalidTimestamp { .. }
                | JobManagerError::KeyDerivation(_)
                | JobManagerError::SerializePayload(_)),
            ) => OutboxJobOutcome::Invalid {
                job_id,
                error: error.to_string(),
            },
            Err(error) => return Err(error.to_string()),
        })
    }
}

/// Per-request handler context with request metadata and a cloneable service handle.
#[derive(Debug, Clone)]
pub struct ServiceHandlerContext {
    request: RequestContext,
    handle: ServiceHandle,
    download_allowed: bool,
}

impl ServiceHandlerContext {
    /// Build a handler context from low-level request metadata and a service handle.
    pub fn new(request: RequestContext, mut handle: ServiceHandle) -> Self {
        handle.transport = request.transport.clone();
        Self {
            request,
            handle,
            download_allowed: false,
        }
    }

    /// Return low-level request metadata, including caller and tracing fields.
    pub fn request(&self) -> &RequestContext {
        &self.request
    }

    /// Return the cloneable service handle for outbound calls and bindings.
    pub fn handle(&self) -> &ServiceHandle {
        &self.handle
    }

    /// Plan a download transfer using this request's authenticated caller and service bindings.
    pub fn plan_download_transfer(
        &self,
        store: &str,
        transfer_id: &str,
        expires_at: &str,
        info: super::FileTransferInfo,
    ) -> Result<DownloadTransferGrantPlan, ServerError> {
        self.plan_download(Some(store), transfer_id, expires_at, info)
    }

    /// Plan a download whose bytes come from a provider reader, not a store.
    ///
    /// `info` must declare the exact size and SHA-256 digest the reader will
    /// produce; the grant binds them, and different bytes fail the transfer.
    /// Serve the plan with [`ServiceHandle::spawn_stream_download_endpoint`].
    pub fn plan_stream_download_transfer(
        &self,
        transfer_id: &str,
        expires_at: &str,
        info: super::FileTransferInfo,
    ) -> Result<DownloadTransferGrantPlan, ServerError> {
        self.plan_download(None, transfer_id, expires_at, info)
    }

    fn plan_download(
        &self,
        store: Option<&str>,
        transfer_id: &str,
        expires_at: &str,
        info: super::FileTransferInfo,
    ) -> Result<DownloadTransferGrantPlan, ServerError> {
        if !self.download_allowed {
            return Err(ServerError::Internal(
                "RPC descriptor does not declare a download transfer".to_owned(),
            ));
        }
        let session_key = self
            .request
            .caller
            .as_ref()
            .map(|caller| caller.session_public_key.as_str())
            .ok_or_else(|| ServerError::MissingSessionKey {
                subject: self.request.subject.clone(),
            })?;
        super::plan_download_transfer_grant(super::TransferDownloadGrantArgs {
            admission: &self.request,
            service_name: self.handle.service_name(),
            session_key,
            service_session_key: self.handle.session_key(),
            provider_connection_id: &self
                .handle
                .client()
                .own_connection_id()
                .map_err(|error| ServerError::Internal(error.to_string()))?,
            consumer_connection_id: &self
                .request
                .caller
                .as_ref()
                .ok_or_else(|| ServerError::MissingSessionKey {
                    subject: self.request.subject.clone(),
                })?
                .runtime_id,
            resources: self.handle.resources(),
            store,
            transfer_id,
            expires_at,
            max_payload: self.handle.transport.lease().map_or_else(
                || self.handle.client().nats().server_info().max_payload as u64,
                |lease| lease.nats().server_info().max_payload as u64,
            ),
            info,
        })
    }

    /// Consume this context into the low-level request metadata.
    pub fn into_request_context(self) -> RequestContext {
        self.request
    }
}

/// Connected high-level service runtime for one generated service contract.
pub struct ConnectedServiceRuntime<C> {
    transfer_tasks: Arc<super::transfer::TransferTasks>,
    _transfer_cleanup: super::transfer::TransferTasksCleanup,
    client: Arc<TrellisClient>,
    binding: CoreBootstrapBinding,
    resources: ServiceResourceBindings,
    store_handles: BTreeMap<String, StoreHandle>,
    event_listeners: SharedDurableEventListeners,
    event_failures: mpsc::UnboundedSender<ServiceRuntimeError>,
    event_failure_receiver: mpsc::UnboundedReceiver<ServiceRuntimeError>,
    auth: LocalAuthVerifier,
    _event_listener_cleanup: ServiceEventListenerRegistryCleanup,
    router: Router,
    provider_deployment_id: String,
    operation_executor_id: String,
    operation_connection_id: String,
    operation_repository: Option<super::KvOperationRepository>,
    operation_staging: Option<super::resources::backend::BoundStoreResourceClient>,
    service_name: String,
    registered_subjects: BTreeSet<String>,
    /// Raw subjects other replicas send this instance, such as reconciliation.
    peer_routes: Vec<(String, super::provider_ingress::PeerHandler)>,
    job_hosts: Vec<WorkerHostHandle>,
    event_subscribe_needs: &'static [&'static str],
    /// Live settings, when the participant declares any.
    config: Option<super::config::LiveConfig>,
    lifecycle: super::lifecycle::ServiceLifecycle,
    event_drain: EventDrain,
    /// Whether `run` stops on SIGTERM and Ctrl-C.
    handle_signals: bool,
    /// Whether a graceful stop retires the instance: its key lives only in
    /// this process.
    retire_on_stop: bool,
    /// For an enrolled instance, where to ask whether its key still exists
    /// while it cannot connect: the origin, trust roots, and seed.
    #[cfg(feature = "http")]
    enrolled_key: Option<(String, Vec<std::path::PathBuf>, String)>,
    _contract: PhantomData<C>,
}

impl<C> std::fmt::Debug for ConnectedServiceRuntime<C> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConnectedServiceRuntime")
            .field("binding", &self.binding)
            .field("service_name", &self.service_name)
            .field("registered_subjects", &self.registered_subjects)
            .finish_non_exhaustive()
    }
}

impl<C> ConnectedServiceRuntime<C> {
    /// Build a connected runtime from an injected client and bootstrap binding.
    pub(crate) fn from_parts(
        service_name: impl Into<String>,
        client: Arc<TrellisClient>,
        binding: CoreBootstrapBinding,
        api_id: impl Into<String>,
        lifecycle: super::lifecycle::ServiceLifecycle,
    ) -> Self {
        let resources = binding.resource_bindings();
        let event_listeners = SharedDurableEventListeners::default();
        let transfer_tasks = Arc::new(super::transfer::TransferTasks::default());
        let (event_failures, event_failure_receiver) = mpsc::unbounded_channel();
        let api_id = api_id.into();
        let auth =
            LocalAuthVerifier::new(client.authorization_owner().clone(), client.nats(), api_id);
        let mut router = Router::new();
        router.set_live_owner(super::live_router::LiveProviderOwner::new(Arc::clone(
            &client,
        )));
        let provider_deployment_id = client
            .own_deployment_id()
            .expect("connected services always have a deployment assignment");
        router.set_provider_deployment_id(provider_deployment_id.clone());
        let provider_instance_id = client
            .own_instance_id()
            .expect("connected services always have an instance assignment");
        let operation_connection_id = client
            .own_connection_id()
            .expect("connected services always have a logical connection identity");
        router.set_provider_instance_id(provider_instance_id.clone());
        Self {
            transfer_tasks: Arc::clone(&transfer_tasks),
            _transfer_cleanup: super::transfer::TransferTasksCleanup(transfer_tasks),
            client,
            binding,
            resources,
            store_handles: BTreeMap::new(),
            event_listeners: Arc::clone(&event_listeners),
            event_failures,
            event_failure_receiver,
            auth,
            _event_listener_cleanup: ServiceEventListenerRegistryCleanup::new(event_listeners),
            router,
            provider_deployment_id,
            operation_executor_id: trellis_protocol::model::IdKind::Owner.generate(),
            operation_connection_id,
            operation_repository: None,
            operation_staging: None,
            service_name: service_name.into(),
            registered_subjects: BTreeSet::new(),
            peer_routes: Vec::new(),
            job_hosts: Vec::new(),
            event_subscribe_needs: &[],
            config: None,
            lifecycle,
            event_drain: EventDrain::default(),
            handle_signals: true,
            retire_on_stop: false,
            #[cfg(feature = "http")]
            enrolled_key: None,
            _contract: PhantomData,
        }
    }

    /// This service's lifecycle: its phase, whether it serves yet, and a way
    /// to stop it. Take it before [`run`](Self::run), which consumes the runtime.
    #[must_use]
    pub fn lifecycle(&self) -> super::lifecycle::ServiceLifecycle {
        self.lifecycle.clone()
    }

    /// Return the internal Trellis client owned by this runtime.
    pub(crate) fn client(&self) -> &Arc<TrellisClient> {
        &self.client
    }

    /// Settings Trellis keeps for this service, decoded as the generated
    /// `Config` struct. Generated code calls this; services use the generated
    /// `config()` accessor.
    #[must_use]
    pub fn generated_config<T: serde::de::DeserializeOwned + Send + 'static>(
        &self,
    ) -> super::ConfigHandle<T> {
        match &self.config {
            Some(config) => super::ConfigHandle::new(&config.live),
            None => super::ConfigHandle::new(&super::config::Live::detached()),
        }
    }

    /// Health details and checks added to this service's automatic heartbeats.
    ///
    /// Each heartbeat reports the info set here and runs every added check,
    /// so the Console shows the instance's current state.
    pub fn health(&self) -> &crate::client::ServiceHealth {
        self.client.health()
    }

    /// Return the authenticated transport consumed by generated facades.
    #[doc(hidden)]
    pub fn generated_client(&self) -> crate::generated::Client {
        crate::generated::Client::from_client(Arc::clone(&self.client))
    }

    /// Return the parsed core bootstrap binding supplied by service bootstrap.
    pub fn binding(&self) -> &CoreBootstrapBinding {
        &self.binding
    }

    /// Return all typed resource bindings resolved during service bootstrap.
    pub fn resources(&self) -> &ServiceResourceBindings {
        &self.resources
    }

    /// Return an opened generic object-store handle when bootstrap installed the resource.
    #[doc(hidden)]
    pub fn generated_store_handle(&self, name: &str) -> Option<&StoreHandle> {
        self.store_handles.get(name)
    }

    /// Return one KV/state resource binding by contract-local resource name.
    pub fn kv_binding(&self, name: &str) -> Result<&KvResourceBinding, ServerError> {
        self.resources
            .kv
            .get(name)
            .ok_or_else(|| ServerError::MissingResourceBinding {
                service_name: self.service_name().to_string(),
                resource_kind: "kv".to_string(),
                resource_name: name.to_string(),
            })
    }

    /// Open one generated typed KV resource against its installed binding.
    #[doc(hidden)]
    pub async fn generated_kv_handle<T>(
        &self,
        name: &str,
        codec: crate::client::ResourceCodec<T>,
    ) -> Result<KvHandle<T>, ServerError>
    where
        T: crate::generated::Codec + Send + 'static,
    {
        let binding = self.kv_binding(name)?;
        validate_kv_binding(self.service_name(), name, binding)?;
        // The logical handle owns no generation: every KV call acquires a
        // suitable generation for this resource's exact subject family.
        let client = crate::service::resources::backend::BoundKvResourceClient::managed(
            self.client().transport_generations(),
            binding.clone(),
            self.client().timeout_ms(),
        );
        Ok(KvResourceHandle::from_generated(
            name,
            binding.clone(),
            codec,
            client,
            self.client.watch_availability(),
        ))
    }

    /// Return one object-store resource binding by contract-local resource name.
    pub fn store_binding(&self, name: &str) -> Result<&StoreResourceBinding, ServerError> {
        self.resources
            .store
            .get(name)
            .ok_or_else(|| ServerError::MissingResourceBinding {
                service_name: self.service_name().to_string(),
                resource_kind: "store".to_string(),
                resource_name: name.to_string(),
            })
    }

    /// Return the service-private jobs resource binding.
    pub fn jobs_binding(&self) -> Result<&JobsResourceBinding, ServerError> {
        self.resources
            .jobs
            .as_ref()
            .ok_or_else(|| ServerError::MissingResourceBinding {
                service_name: self.service_name().to_string(),
                resource_kind: "jobs".to_string(),
                resource_name: "jobs".to_string(),
            })
    }

    /// Return the Jobs-domain transport used by Trellis infrastructure services.
    pub fn jobs_runtime(&self) -> crate::jobs::JobsRuntime {
        crate::jobs::JobsRuntime::from_client(std::sync::Arc::clone(self.client()))
    }

    /// Return the Event Log domain transport used by Trellis infrastructure.
    pub fn events_runtime(&self) -> super::EventsRuntime {
        super::EventsRuntime::from_client(Arc::clone(self.client()))
    }

    /// Open the platform-provisioned durable operation repository for this deployment.
    pub async fn operation_repository(&self) -> Result<super::KvOperationRepository, ServerError> {
        if let Some(repository) = &self.operation_repository {
            return Ok(repository.clone());
        }
        let bucket = format!("trellis_operations_{}", self.provider_deployment_id);
        // Validate provisioned metadata at connect, but do not retain this
        // initial socket in the logical repository cached by the service.
        async_nats::jetstream::new(self.client.nats())
            .get_key_value(&bucket)
            .await
            .map_err(|error| ServerError::Internal(error.to_string()))?;
        Ok(super::KvOperationRepository::managed(
            self.client.transport_generations(),
            bucket,
            self.client.timeout_ms(),
        ))
    }

    /// Create a typed service-private job for generated participant code.
    #[doc(hidden)]
    pub async fn generated_create_job<D>(
        &self,
        payload: D::Payload,
    ) -> Result<JobRef<D::Payload, D::Result, D::Update>, JobsError>
    where
        D: JobDescriptor,
    {
        self.generated_handle()
            .generated_create_job::<D>(payload)
            .await
    }

    /// Prepare a typed service-private job for a durable outbox for generated
    /// participant code.
    #[doc(hidden)]
    pub fn generated_prepare_job<D>(
        &self,
        payload: D::Payload,
    ) -> Result<crate::jobs::PreparedJobSubmission, JobsError>
    where
        D: JobDescriptor,
    {
        self.generated_handle().generated_prepare_job::<D>(payload)
    }

    /// Return a dispatcher that publishes this service's outboxed events and
    /// submits its outboxed jobs; see [`crate::client::dispatch_outbox_once`].
    pub fn outbox_dispatcher(&self) -> ServiceOutboxDispatcher {
        self.generated_handle().outbox_dispatcher()
    }

    /// Submit a typed service-private job through its key policy for generated
    /// participant code.
    #[doc(hidden)]
    pub async fn generated_submit_job<D>(
        &self,
        payload: D::Payload,
    ) -> Result<crate::jobs::JobSubmitOutcome<D::Payload, D::Result, D::Update>, JobsError>
    where
        D: JobDescriptor,
    {
        self.generated_handle()
            .generated_submit_job::<D>(payload)
            .await
    }

    /// Subscribe to one job's live-only updates for generated participant code.
    #[doc(hidden)]
    pub async fn generated_job_updates<D>(
        &self,
        job_id: &str,
    ) -> Result<
        futures_util::stream::BoxStream<
            'static,
            Result<crate::jobs::JobUpdate<D::Update>, JobsError>,
        >,
        JobsError,
    >
    where
        D: JobDescriptor,
    {
        self.generated_handle()
            .generated_job_updates::<D>(job_id)
            .await
    }

    /// Start one generated service-private job worker and retain its lifecycle.
    #[doc(hidden)]
    pub async fn register_generated_job_worker<D, H, Fut, E>(
        &mut self,
        handler: H,
    ) -> Result<(), ServiceRuntimeError>
    where
        D: JobDescriptor + 'static,
        H: Fn(crate::jobs::ActiveJob<D::Payload, D::Result, D::Update>) -> Fut
            + Clone
            + Send
            + Sync
            + 'static,
        Fut: Future<Output = Result<D::Result, JobProcessError<E>>> + Send + 'static,
        E: ToString + Send + 'static,
    {
        self.register_generated_job_worker_with_concurrency::<D, H, Fut, E>(handler, 1)
            .await
    }

    /// Start generated service-private job workers with local concurrency.
    #[doc(hidden)]
    pub async fn register_generated_job_worker_with_concurrency<D, H, Fut, E>(
        &mut self,
        handler: H,
        concurrency: u32,
    ) -> Result<(), ServiceRuntimeError>
    where
        D: JobDescriptor + 'static,
        H: Fn(crate::jobs::ActiveJob<D::Payload, D::Result, D::Update>) -> Fut
            + Clone
            + Send
            + Sync
            + 'static,
        Fut: Future<Output = Result<D::Result, JobProcessError<E>>> + Send + 'static,
        E: ToString + Send + 'static,
    {
        let mut binding = self.binding.jobs_runtime_binding()?;
        binding
            .jobs
            .queues
            .retain(|queue, _| queue == D::QUEUE_TYPE);
        if binding.jobs.queues.is_empty() {
            return Err(ServiceRuntimeError::MissingJobQueue {
                queue_type: D::QUEUE_TYPE.to_string(),
            });
        }
        let host = start_worker_host_from_client(
            Arc::clone(self.client()),
            binding,
            trellis_protocol::model::IdKind::Owner.generate(),
            |_, _| TrellisJobMetaSource,
            move |active| {
                let handler = handler.clone();
                async move {
                    let active = crate::jobs::internal::typed_active_job::<D>(active)
                        .map_err(|error| JobProcessError::Failed(error.to_string()))?;
                    // A panic fails the job like an unexpected error, and the
                    // worker goes on with the next one.
                    let result = super::request_loop::catch_handler_panic(async {
                        handler(active).await.map_err(|error| match error {
                            JobProcessError::Retryable(error) => {
                                JobProcessError::Retryable(error.to_string())
                            }
                            JobProcessError::Failed(error) => {
                                JobProcessError::Failed(error.to_string())
                            }
                        })
                    })
                    .await
                    .unwrap_or_else(|panic| {
                        Err(JobProcessError::Failed(format!(
                            "job handler panicked: {panic}"
                        )))
                    })?;
                    serde_json::to_value(result)
                        .map_err(|error| JobProcessError::Failed(error.to_string()))
                }
            },
            WorkerHostOptions {
                queue_concurrency: std::collections::BTreeMap::from([(
                    D::QUEUE_TYPE.to_owned(),
                    concurrency,
                )]),
                ..WorkerHostOptions::default()
            },
            self.event_drain.serving(),
        )
        .await?;
        self.job_hosts.push(host);
        Ok(())
    }

    /// Return an event publisher backed by the connected NATS client.
    pub fn event_publisher(&self) -> EventPublisher {
        EventPublisher::new(Arc::clone(self.client()))
    }

    /// Start a descriptor-backed event listener.
    pub async fn listen_event<D, F, Fut>(
        &self,
        handler: F,
        options: ServiceEventListenOptions,
    ) -> Result<ServiceEventListenerHandle, ServiceRuntimeError>
    where
        D: crate::client::EventDescriptor + 'static,
        D::Event: Send + 'static,
        F: Fn(D::Event, ServiceEventListenerContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), ServerError>> + Send + 'static,
    {
        self.generated_handle()
            .listen_event::<D, _, _>(handler, options)
            .await
    }

    /// Open a bound object-store resource client by contract-local resource name.
    pub async fn store_client(&self, name: &str) -> Result<StoreHandle, ServerError> {
        let binding = self.store_binding(name)?;
        validate_store_binding(self.service_name(), name, binding)?;
        // The logical handle owns no generation: every store call acquires a
        // suitable generation for this resource's exact subject family.
        let client = crate::service::resources::backend::BoundStoreResourceClient::managed(
            self.client().transport_generations(),
            binding.clone(),
            self.client().timeout_ms(),
        );
        Ok(StoreResourceHandle::new(
            self.service_name(),
            name,
            binding.clone(),
            client,
            self.client.watch_availability(),
        ))
    }

    /// Return the service instance name used during bootstrap.
    pub fn service_name(&self) -> &str {
        &self.service_name
    }

    /// Return the registered NATS subjects, derived from descriptors.
    pub fn registered_subjects(&self) -> Vec<&str> {
        self.registered_subjects
            .iter()
            .map(String::as_str)
            .collect()
    }

    /// Start a descriptor-backed event listener with an explicit owning API id.
    ///
    /// Use this form for events imported from another participant contract; the
    /// API id is part of the precompiled event descriptor and is required for
    /// exact publisher-permission verification.
    pub async fn listen_event_with_api_id<D, F, Fut>(
        &self,
        event_api_id: &str,
        handler: F,
        options: ServiceEventListenOptions,
    ) -> Result<ServiceEventListenerHandle, ServiceRuntimeError>
    where
        D: crate::client::EventDescriptor + 'static,
        D::Event: Send + 'static,
        F: Fn(D::Event, ServiceEventListenerContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), ServerError>> + Send + 'static,
    {
        self.generated_handle()
            .listen_event_with_api_id::<D, _, _>(event_api_id, handler, options)
            .await
    }

    /// Register one descriptor-backed RPC handler and record its subject.
    pub fn register_rpc<D, F, Fut>(&mut self, handler: F)
    where
        D: RpcDescriptor + 'static,
        F: Fn(ServiceHandlerContext, D::Input) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = HandlerResult<D::Output>> + Send + 'static,
    {
        let handle = self.generated_handle();
        self.router.register_rpc::<D, _, _>(move |request, input| {
            let mut context = ServiceHandlerContext::new(request, handle.clone());
            context.download_allowed = D::DOWNLOAD;
            handler(context, input)
        });
        self.registered_subjects.insert(D::SUBJECT.to_owned());
    }

    /// Register one descriptor-backed live Live handler and record its subject.
    ///
    /// The high-level handler receives the embedded ordinary
    /// [`ServiceHandlerContext`] plus this source scope's cancellation token.
    pub fn register_live<D, F, S>(&mut self, handler: F)
    where
        D: LiveDescriptor + 'static,
        D::Input: Send + 'static,
        F: Fn(ServiceLiveHandlerContext, D::Input) -> S + Send + Sync + 'static,
        S: Stream<Item = Result<D::Event, ServerError>> + Send + 'static,
    {
        let handle = self.generated_handle();
        self.router.register_live::<D, _, _>(move |request, input| {
            handler(
                ServiceLiveHandlerContext {
                    context: ServiceHandlerContext::new(request.request, handle.clone()),
                    cancellation: request.cancellation,
                },
                input,
            )
        });
        let subject = D::SUBJECT.to_owned();
        self.registered_subjects.insert(subject);
    }

    /// Register one operation business handler and record its runtime-owned lifecycle routes.
    ///
    /// Starts accept canonical and explicitly deployment-bound subjects; controls retain their
    /// owner.
    pub fn register_operation_handler<D, F, Fut>(
        &mut self,
        handler: F,
    ) -> super::operations::OperationRegistration<D>
    where
        D: OperationDescriptor + 'static,
        D::Progress: serde::de::DeserializeOwned,
        D::Output: serde::de::DeserializeOwned,
        F: Fn(RequestContext, D::Input, OperationControl<D>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), ServerError>> + Send + 'static,
    {
        let provider = super::operations::RuntimeOperationProvider::new_authenticated(
            super::operations::OperationHandlerRuntime {
                service: self.service_name.clone(),
                deployment_id: self.provider_deployment_id.clone(),
                executor_id: self.operation_executor_id.clone(),
                connection_id: self.operation_connection_id.clone(),
                repository: self
                    .operation_repository
                    .clone()
                    .expect("connected service operation repository"),
                transport: super::operations::OperationTransport::managed(
                    self.client.transport_generations(),
                    self.client.timeout_ms(),
                ),
                service_session_key: self.client.auth().session_key.clone(),
                staging: self
                    .operation_staging
                    .clone()
                    .expect("connected service operation staging store"),
                validator: self.auth.clone(),
            },
            handler,
            self.client
                .participant_id()
                .expect("connected services always have a participant identity"),
            Some(Arc::clone(&self.client)),
        );
        let registration = provider.registration();
        self.router.register_operation_provider::<D, _>(provider);
        let answering = registration.clone();
        self.peer_routes.push((
            registration.reconcile_subject(),
            Arc::new(move |request| {
                let answering = answering.clone();
                Box::pin(async move { answering.answer_reconcile(&request).await })
            }),
        ));
        self.registered_subjects.insert(D::SUBJECT.to_owned());
        // Explicit starts and established controls share the same deployment repository.
        let action = D::KEY
            .split_once(":operation:")
            .expect("generated canonical Operation identity")
            .1;
        let owner_subject = trellis_protocol::derive_bound_operation_subject(
            D::API_ID,
            &self.provider_deployment_id,
            action,
        )
        .expect("generated operation metadata must form a valid owner subject");
        self.registered_subjects.insert(owner_subject.clone());
        self.registered_subjects
            .insert(control_subject(&owner_subject));
        registration
    }

    /// Run registered subjects using the default NATS request loop.
    ///
    /// Generic provider intake follows the connection's current transport
    /// generation: a new generation is fully subscribed before the superseded
    /// one stops accepting new requests, and every accepted callback drains on
    /// the generation that accepted it.
    pub async fn run(self) -> Result<(), ServiceRuntimeError> {
        // A service that cannot start has stopped: whoever waits for it to
        // serve learns that it never will.
        let started = async {
            self.router.validate_operation_schemas()?;
            // A live-capable router must be given its connection's provider
            // owner before it serves any traffic; fail before readiness, not at
            // the first caller.
            self.router.require_live_owner()?;
            let handlers = self.router.operation_recovery_handlers();
            if handlers.is_empty() {
                Ok::<_, ServiceRuntimeError>(None)
            } else {
                use super::operation_repository::OperationRepository as _;
                let repository = self
                    .operation_repository
                    .clone()
                    .expect("connected service operation repository");
                let initial_records = repository.list_nonterminal().await?;
                Ok(Some((repository, handlers, initial_records)))
            }
        };
        let operation_recovery = match started.await {
            Ok(recovery) => recovery,
            Err(error) => {
                self.lifecycle.set(super::lifecycle::ServicePhase::Stopping);
                self.event_drain.begin();
                self.event_drain.hand_back();
                let _ = tokio::time::timeout(Duration::from_secs(5), async {
                    let _ = futures_util::future::join_all(
                        self.job_hosts.into_iter().map(WorkerHostHandle::stop),
                    )
                    .await;
                    self.event_drain.idle().await;
                })
                .await;
                self.transfer_tasks.shutdown().await;
                if !matches!(
                    tokio::time::timeout(
                        Duration::from_secs(5),
                        self.client.shutdown_native_runtime()
                    )
                    .await,
                    Ok(Ok(()))
                ) {
                    self.client.abort_native_runtime();
                }
                self.lifecycle.set(super::lifecycle::ServicePhase::Stopped);
                return Err(error);
            }
        };
        let lifecycle = self.lifecycle.clone();
        lifecycle.attach_health(self.client.health().clone());
        let client = Arc::clone(&self.client);
        let event_drain = self.event_drain.clone();
        let handle_signals = self.handle_signals;
        let retire_on_stop = self.retire_on_stop;
        let mut event_failures = self.event_failure_receiver;
        let subjects: std::sync::Arc<[String]> = self
            .registered_subjects
            .into_iter()
            .collect::<Vec<_>>()
            .into();
        let job_hosts = self.job_hosts;
        let job_drains: Vec<_> = job_hosts
            .iter()
            .map(WorkerHostHandle::drain_handle)
            .collect();
        let manager = self.client.transport_generations();
        let host = std::sync::Arc::new(bootstrap_service_host(
            &self.service_name,
            self.binding.bootstrap_binding(),
            self.router,
            self.auth,
        ));
        let peer_routes: std::sync::Arc<[_]> = self.peer_routes.into();
        // Latching it stops request intake on every generation at once.
        let intake_stop = Arc::new(tokio::sync::watch::channel(false).0);
        let mut recovery_task =
            operation_recovery.map(|(repository, handlers, initial_records)| {
                let transport = super::operations::OperationTransport::managed(
                    manager.clone(),
                    client.timeout_ms(),
                );
                tokio::spawn(super::operations::run_operation_recovery(
                    repository,
                    transport,
                    manager.clone(),
                    handlers,
                    initial_records,
                    intake_stop.subscribe(),
                ))
            });
        let (provider_attached, provider_ready) = tokio::sync::oneshot::channel();
        let (peer_attached, peer_ready) = tokio::sync::oneshot::channel();
        let serve = {
            let provider_stop = Arc::clone(&intake_stop);
            let peer_stop = Arc::clone(&intake_stop);
            async move {
                tokio::try_join!(
                    super::provider_ingress::run_provider_intake(
                        manager.clone(),
                        subjects,
                        host,
                        provider_attached,
                        provider_stop,
                    ),
                    super::provider_ingress::run_peer_intake(
                        manager,
                        peer_routes,
                        peer_attached,
                        peer_stop
                    ),
                )?;
                Ok::<(), ServiceRuntimeError>(())
            }
        };
        let workers = async {
            futures_util::future::try_join_all(job_hosts.into_iter().map(WorkerHostHandle::join))
                .await
                .map_err(ServiceRuntimeError::JobWorker)?;
            Ok::<(), ServiceRuntimeError>(())
        };
        // A current build installs itself when it connects; this one stops
        // rather than linger without authority of its own.
        let owner = self.client.authorization_owner().clone();
        let retired = async move {
            let mut changes = owner.subscribe_changes();
            loop {
                if let Err(tokio::sync::broadcast::error::RecvError::Closed) = changes.recv().await
                {
                    return std::future::pending().await;
                }
                let submit_only = owner.own_authority().is_ok_and(|own| {
                    own.authority()
                        .extensions
                        .get("trellis.nativeParticipant.v1")
                        .and_then(|metadata| metadata["participantDigest"].as_str())
                        == Some("")
                });
                if submit_only {
                    return ServiceRuntimeError::BuildRetired;
                }
            }
        };
        // Serving needs both intakes attached. One that ends without
        // attaching, because the connection closed or the stop came first,
        // leaves the service short of serving. It also waits until the broker
        // has every durable event consumer, so a delivery has somewhere to go.
        let attached = async {
            if provider_ready.await.is_err() || peer_ready.await.is_err() {
                std::future::pending::<()>().await;
            }
            event_drain.attached().await;
        };
        // An enrolled instance that cannot reconnect may have been retired
        // while it was away; its key then never connects again.
        #[cfg(feature = "http")]
        let enrolled_key = self.enrolled_key.clone();
        let mut publication = client.subscribe_transport_publication();
        let ended_identity = async move {
            #[cfg(feature = "http")]
            if let Some((origin, roots, seed)) = enrolled_key {
                loop {
                    if publication.borrow_and_update().is_none() {
                        let reconnected = tokio::time::timeout(
                            Duration::from_secs(5),
                            publication.wait_for(Option::is_some),
                        )
                        .await
                        .map(|reconnected| reconnected.is_ok());
                        if reconnected.is_err() {
                            use super::enrollment::IdentityState;
                            if let Ok(IdentityState::Retired | IdentityState::Removed) =
                                super::enrollment::identity_state(&origin, &roots, &seed).await
                            {
                                return ServiceRuntimeError::InstanceRetired;
                            }
                        }
                        continue;
                    }
                    if publication.changed().await.is_err() {
                        break;
                    }
                }
            }
            let _ = &mut publication;
            std::future::pending().await
        };
        let stop_requested = stop_signal(&lifecycle, handle_signals);
        tokio::pin!(
            serve,
            workers,
            retired,
            ended_identity,
            attached,
            stop_requested
        );
        let mut serve_done = false;
        let mut workers_done = false;
        let mut follower: Option<tokio::task::JoinHandle<()>> = None;
        let mut serving = false;
        // Serve until the connection ends, something fails, or a stop arrives.
        let ended = loop {
            tokio::select! {
                result = &mut serve, if !serve_done => {
                    serve_done = true;
                    if result.is_err() || workers_done {
                        break Some(result);
                    }
                    // Intake that ends before it attached means the connection
                    // closed first: this service will never serve.
                    if !serving {
                        break Some(Err(TrellisClientError::TransportUnavailable(
                            "the connection closed before the service could serve".into(),
                        )
                        .into()));
                    }
                }
                result = &mut workers, if !workers_done => {
                    workers_done = true;
                    if result.is_err() || serve_done {
                        break Some(result);
                    }
                }
                () = &mut attached, if !serving => {
                    serving = true;
                    // Jobs and durable deliveries flow from here on, with
                    // requests.
                    event_drain.open();
                    lifecycle.set(super::lifecycle::ServicePhase::Serving);
                    // Every check and derive registered before run() has
                    // run, so the starting revision's outcome is final.
                    if let Some(config) = &self.config {
                        config.live.start();
                    }
                    follower = Some(tokio::spawn(follow_transport(
                        lifecycle.clone(),
                        client.subscribe_transport_publication(),
                    )));
                }
                Some(error) = event_failures.recv() => break Some(Err(error)),
                error = &mut retired => break Some(Err(error)),
                error = &mut ended_identity => break Some(Err(error)),
                () = &mut stop_requested => break None,
            }
        };
        if let Some(follower) = follower {
            follower.abort();
        }
        lifecycle.set(super::lifecycle::ServicePhase::Stopping);
        if let Some(result) = ended {
            intake_stop.send_replace(true);
            for drain in &job_drains {
                drain.drain();
                drain.hand_back();
            }
            event_drain.begin();
            event_drain.hand_back();
            let recovery_abort = recovery_task
                .as_ref()
                .map(tokio::task::JoinHandle::abort_handle);
            let drained_on_error = tokio::time::timeout(Duration::from_secs(5), async {
                if let Some(live) = client.live_manager() {
                    live.end_provider_sessions().await;
                }
                if let Some(recovery) = recovery_task.take() {
                    let _ = recovery.await;
                }
                if !serve_done {
                    let _ = (&mut serve).await;
                }
                if !workers_done {
                    let _ = (&mut workers).await;
                }
                event_drain.idle().await;
            })
            .await;
            if drained_on_error.is_err() {
                if let Some(abort) = recovery_abort {
                    abort.abort();
                }
            }
            self.transfer_tasks.shutdown().await;
            if !matches!(
                tokio::time::timeout(Duration::from_secs(5), client.shutdown_native_runtime())
                    .await,
                Ok(Ok(()))
            ) {
                client.abort_native_runtime();
            }
            lifecycle.set(super::lifecycle::ServicePhase::Stopped);
            return result;
        }

        // A graceful stop. Take no new work anywhere, so the next request,
        // job and delivery go to another instance, and end open Live streams
        // so their callers can open them again there. Then finish the
        // requests, deliveries and jobs already taken, all within the stop
        // timeout.
        let deadline = tokio::time::sleep(lifecycle.stop_timeout());
        intake_stop.send_replace(true);
        for drain in &job_drains {
            drain.drain();
        }
        event_drain.begin();
        let drained = async {
            if let Some(live) = client.live_manager() {
                live.end_provider_sessions().await;
            }
            futures_util::future::join_all(job_drains.iter().map(|drain| drain.idle())).await;
            event_drain.idle().await;
        };
        tokio::pin!(drained, deadline);
        let mut drained_done = false;
        while !(drained_done && serve_done) {
            tokio::select! {
                _result = &mut serve, if !serve_done => {
                    serve_done = true;
                }
                _result = &mut workers, if !workers_done => {
                    workers_done = true;
                }
                () = &mut drained, if !drained_done => drained_done = true,
                () = &mut deadline => {
                    tracing::warn!(
                        timeout_ms = lifecycle.stop_timeout().as_millis() as u64,
                        "Stop timeout reached; handing back what is still running"
                    );
                    break;
                }
            }
        }
        // Hand back whatever is still running, at once, rather than leaving it
        // until its lease or acknowledgement deadline runs out.
        for drain in &job_drains {
            drain.hand_back();
        }
        event_drain.hand_back();
        let recovery_abort = recovery_task
            .as_ref()
            .map(tokio::task::JoinHandle::abort_handle);
        let drained_graceful = tokio::time::timeout(Duration::from_secs(5), async {
            if let Some(recovery) = recovery_task.take() {
                let _ = recovery.await;
            }
            if !workers_done {
                let _ = (&mut workers).await;
            }
            event_drain.idle().await;
        })
        .await;
        if drained_graceful.is_err() {
            if let Some(abort) = recovery_abort {
                abort.abort();
            }
        }
        self.transfer_tasks.shutdown().await;
        if retire_on_stop {
            // The key ends with this process, so its instance could never
            // connect again: retire it rather than leave it offline.
            let subject = trellis_protocol::derive_rpc_subject(
                "trellis.auth@v1",
                "ServiceInstances.RetireOwn",
            )
            .expect("a built-in RPC forms a valid subject");
            let retired = tokio::time::timeout(
                Duration::from_secs(5),
                client.request_json_value(
                    "trellis.auth@v1",
                    trellis_protocol::CatalogActionIdentity {
                        kind: trellis_protocol::ApiSurfaceKind::Rpc,
                        name: "ServiceInstances.RetireOwn".into(),
                        direction: trellis_protocol::PermissionAction::Call,
                    },
                    &subject,
                    &serde_json::json!({}),
                ),
            )
            .await;
            if !matches!(retired, Ok(Ok(_))) {
                tracing::warn!("Could not retire this instance at stop; timed retirement will");
            }
        }
        let closed = client.shutdown_native_runtime().await;
        lifecycle.set(super::lifecycle::ServicePhase::Stopped);
        closed?;
        Ok(())
    }

    /// The seed an enrolling service connects with, whether a graceful stop
    /// retires its instance, and the client when the stored key connected.
    #[cfg(feature = "http")]
    async fn enrolled_identity<F, Fut>(
        enrollment: &super::enrollment::Enrollment,
        roots: &[std::path::PathBuf],
        participant: (&str, &str),
        connect_with: &F,
    ) -> Result<(String, bool, Option<TrellisClient>), ServiceRuntimeError>
    where
        F: Fn(String) -> Fut,
        Fut: std::future::Future<Output = Result<TrellisClient, TrellisClientError>>,
    {
        use super::enrollment::{
            enroll, identity_state, new_seed, read_key_file, write_key_file, IdentityState,
            ENROLLMENT_SECRET_ENV,
        };
        let secret = enrollment.secret.clone().or_else(|| {
            std::env::var(ENROLLMENT_SECRET_ENV)
                .ok()
                .map(|secret| secret.trim().to_owned())
                .filter(|secret| !secret.is_empty())
        });
        let enroll_new = || async {
            let secret = secret
                .as_deref()
                .ok_or(ServiceRuntimeError::EnrollmentSecretMissing)?;
            let seed = new_seed()?;
            if let Some(path) = &enrollment.key_file {
                write_key_file(path, &seed)?;
            }
            let title = enrollment
                .title
                .clone()
                .unwrap_or_else(super::enrollment::default_title);
            let instance = enroll(
                &enrollment.origin,
                roots,
                secret,
                &seed,
                participant.0,
                participant.1,
                &title,
            )
            .await?;
            tracing::info!(
                instance_id = instance["instanceId"].as_str().unwrap_or_default(),
                deployment_id = instance["deploymentId"].as_str().unwrap_or_default(),
                title = instance["title"].as_str().unwrap_or_default(),
                "Enrolled as a new instance"
            );
            Ok::<_, ServiceRuntimeError>(seed)
        };
        let Some(path) = &enrollment.key_file else {
            return Ok((enroll_new().await?, true, None));
        };
        let Some(stored) = read_key_file(path)? else {
            return Ok((enroll_new().await?, false, None));
        };
        let mut backoff =
            crate::retry::Backoff::new(Duration::from_secs(1), Duration::from_secs(30));
        loop {
            let error = match connect_with(stored.clone()).await {
                Ok(client) => return Ok((stored, false, Some(client))),
                Err(error) => error,
            };
            match identity_state(&enrollment.origin, roots, &stored).await {
                Ok(IdentityState::Removed) => {
                    return Err(ServiceRuntimeError::InstanceRemoved {
                        key_file: path.clone(),
                    })
                }
                Ok(IdentityState::Retired | IdentityState::Unregistered) => {
                    tracing::info!(
                        key_file = %path.display(),
                        "The stored key cannot connect; enrolling a new instance"
                    );
                    return Ok((enroll_new().await?, false, None));
                }
                state => tracing::warn!(
                    key_file = %path.display(),
                    ?state,
                    %error,
                    "Could not connect with the stored key; retrying"
                ),
            }
            tokio::time::sleep(backoff.failed()).await;
        }
    }

    /// Return a cloneable service handle for generated participant code.
    #[doc(hidden)]
    pub fn generated_handle(&self) -> ServiceHandle {
        ServiceHandle {
            transfer_tasks: Arc::clone(&self.transfer_tasks),
            transport: Default::default(),
            client: Arc::clone(&self.client),
            service_name: Arc::from(self.service_name.as_str()),
            binding: self.binding.clone(),
            resources: self.resources.clone(),
            event_listeners: Arc::clone(&self.event_listeners),
            event_failures: self.event_failures.clone(),
            auth: self.auth.clone(),
            event_subscribe_needs: self.event_subscribe_needs,
            event_drain: self.event_drain.clone(),
        }
    }
}

impl<C: crate::generated::ParticipantDescriptor> ConnectedServiceRuntime<C> {
    /// Connect with generated participant evidence and parse the returned bootstrap binding.
    ///
    /// When this build's participant differs from the revision its instance
    /// runs, the service submits its IDL to Auth and connects again once the
    /// update is installed. An update that asks for new access waits for an
    /// administrator; meanwhile the review link is logged and printed as a QR
    /// code on standard error.
    pub async fn connect(options: ServiceConnectOptions<'_>) -> Result<Self, ServiceRuntimeError> {
        // Connecting is a large state machine; on the heap it leaves the
        // caller's future and stack frames small.
        Box::pin(async move {
            let lifecycle = super::lifecycle::ServiceLifecycle::start(
                options.lifecycle.clone(),
                options.owns_process,
            )
            .await
            .map_err(ServiceRuntimeError::ReadinessProbe)?;
            let connect_with = |seed: String| {
                let options = &options;
                async move {
                    TrellisClient::connect_service_with_contract_with_health_interval(
                        ServiceConnectWithContractOptions {
                            nats_servers: options.nats_servers.clone(),
                            trust: options.trust.clone(),
                            participant_id: C::ID,
                            name: options.name,
                            provisioned_identity_seed_base64url: &seed,
                            timeout_ms: options.timeout_ms,
                        },
                        options.health_heartbeat_interval_ms,
                    )
                    .await
                }
            };
            let (seed, retire_on_stop, mut first) = match &options.identity {
                ServiceIdentity::Seed(seed) => ((*seed).to_owned(), false, None),
                #[cfg(feature = "http")]
                ServiceIdentity::Enroll(enrollment) => {
                    Self::enrolled_identity(
                        enrollment,
                        &options.trust.root_certificates,
                        (C::ID, C::DIGEST),
                        &connect_with,
                    )
                    .await?
                }
            };
            let (client, binding) = loop {
                let client = match first.take() {
                    Some(client) => client,
                    None => Box::pin(connect_with(seed.clone())).await?,
                };
                let binding = parse_bootstrap_binding(&client)?;
                if BootstrapBindingInfo::bootstrap_binding(&binding).digest == C::DIGEST {
                    break (client, binding);
                }
                // Each step of connecting is a large state machine; on the heap
                // they keep this body's debug stack frames small.
                Box::pin(await_service_update::<C>(&client, &lifecycle)).await?;
                client.shutdown_native_runtime().await?;
            };
            // Resource-only services have no default inbound API. Explicit generated
            // routes still supply their real API identity to the shared verifier.
            let api_id = C::IMPLEMENTED_API_IDS.first().copied().unwrap_or_default();
            let mut runtime = Self::from_parts(
                options.name.unwrap_or(C::ID),
                Arc::new(client),
                binding,
                api_id,
                lifecycle.clone(),
            );
            runtime.handle_signals = options.owns_process;
            runtime.retire_on_stop = retire_on_stop;
            #[cfg(feature = "http")]
            if let ServiceIdentity::Enroll(enrollment) = &options.identity {
                runtime.enrolled_key = Some((
                    enrollment.origin.clone(),
                    options.trust.root_certificates.clone(),
                    seed.clone(),
                ));
            }
            runtime.event_subscribe_needs = C::EVENT_SUBSCRIBE_NEEDS;
            if !C::CONFIG_FIELDS.is_empty() {
                let loaded = Box::pin(super::config::load(&runtime.client, C::ID, &|missing| {
                    lifecycle.status(&format!("Waiting for settings: {missing}"));
                }))
                .await?;
                let instance = runtime.client.own_instance_id()?;
                let waiting = lifecycle.clone();
                runtime.config = Some(super::config::follow(
                    Arc::clone(&runtime.client),
                    C::CONFIG_FIELDS,
                    C::ID,
                    loaded,
                    runtime.provider_deployment_id.clone(),
                    instance,
                    Some(Box::new(move |text| waiting.status(text))),
                ));
            }
            let owner = runtime.client.authorization_owner();
            let authority = owner.own_authority()?;
            let mut implements_operations = false;
            for api_id in C::IMPLEMENTED_API_IDS {
                let certificate = Box::pin(owner.provider_certificate(
                    &runtime.client.nats(),
                    &authority,
                    api_id,
                ))
                .await?;
                implements_operations |= certificate
                    .implemented_actions
                    .iter()
                    .any(|action| action.kind == trellis_protocol::ApiSurfaceKind::Operation);
            }
            if implements_operations {
                runtime.operation_repository = Some(runtime.operation_repository().await?);
                let staging_bucket = format!(
                    "trellis_operation_staging_{}",
                    runtime.provider_deployment_id
                );
                // Validate the runtime-provisioned staging bucket on the initial
                // generation, then acquire a suitable generation per staging call so
                // staging follows cutover instead of pinning one.
                async_nats::jetstream::new(runtime.client.nats().clone())
                    .get_object_store(&staging_bucket)
                    .await
                    .map_err(|error| {
                        ServiceRuntimeError::Server(Box::new(ServerError::Internal(
                            error.to_string(),
                        )))
                    })?;
                runtime.operation_staging = Some(
                    super::resources::backend::BoundStoreResourceClient::managed_current(
                        runtime.client.transport_generations(),
                        staging_bucket,
                        runtime.client.timeout_ms(),
                    ),
                );
            }
            for name in runtime.resources.store.keys().cloned().collect::<Vec<_>>() {
                let handle = runtime.store_client(&name).await?;
                runtime.store_handles.insert(name, handle);
            }
            Ok(runtime)
        })
        .await
    }
}

/// Resolve on the first SIGTERM or Ctrl-C, or when the lifecycle is asked to
/// stop. After a signal, a second one ends the process at once.
async fn stop_signal(lifecycle: &super::lifecycle::ServiceLifecycle, signals: bool) {
    if !signals {
        lifecycle.stop_requested().await;
        return;
    }
    #[cfg(unix)]
    let terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate());
    #[cfg(unix)]
    let terminated = async {
        match terminate {
            Ok(mut terminate) => {
                terminate.recv().await;
            }
            Err(_) => std::future::pending().await,
        }
    };
    #[cfg(not(unix))]
    let terminated = std::future::pending::<()>();
    let signalled = tokio::select! {
        () = terminated => true,
        result = tokio::signal::ctrl_c() => result.is_ok(),
        () = lifecycle.stop_requested() => false,
    };
    if signalled {
        tokio::spawn(async {
            #[cfg(unix)]
            if let Ok(mut terminate) =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            {
                tokio::select! {
                    _ = terminate.recv() => std::process::exit(143),
                    _ = tokio::signal::ctrl_c() => std::process::exit(130),
                }
            }
            let _ = tokio::signal::ctrl_c().await;
            std::process::exit(130);
        });
    }
}

/// Report serving while the connection has a current generation, and
/// connecting while it is recovering one.
async fn follow_transport(
    lifecycle: super::lifecycle::ServiceLifecycle,
    mut publication: tokio::sync::watch::Receiver<Option<u64>>,
) {
    use super::lifecycle::ServicePhase;
    loop {
        let current = *publication.borrow_and_update();
        match (lifecycle.phase(), current) {
            (ServicePhase::Serving, None) => lifecycle.set(ServicePhase::Connecting),
            (ServicePhase::Connecting, Some(_)) => lifecycle.set(ServicePhase::Serving),
            _ => {}
        }
        if publication.changed().await.is_err() {
            return;
        }
    }
}

/// Submit this build's IDL and wait until Auth installs it for this instance.
async fn await_service_update<C: crate::generated::ParticipantDescriptor>(
    client: &TrellisClient,
    lifecycle: &super::lifecycle::ServiceLifecycle,
) -> Result<(), ServiceRuntimeError> {
    const API: &str = "trellis.auth@v1";
    let action = |name: &str| trellis_protocol::CatalogActionIdentity {
        kind: trellis_protocol::ApiSurfaceKind::Rpc,
        name: name.into(),
        direction: trellis_protocol::PermissionAction::Call,
    };
    let evidence = serde_json::to_value(C::package_evidence()).map_err(|error| {
        ServiceRuntimeError::Server(Box::new(ServerError::Internal(error.to_string())))
    })?;
    let body = serde_json::json!({ "participantId": C::ID, "packageEvidence": evidence });
    let subject = |name: &str| {
        trellis_protocol::derive_rpc_subject(API, name).map_err(|error| {
            ServiceRuntimeError::Server(Box::new(ServerError::Internal(error.to_string())))
        })
    };
    let submit_subject = subject("ServiceUpdates.Submit")?;
    let status_subject = subject("ServiceUpdates.Status")?;
    let submit =
        || client.request_json_value(API, action("ServiceUpdates.Submit"), &submit_subject, &body);
    let waited = async {
        let mut update = submit().await?["update"].take();
        let mut shown = None;
        let mut backoff = crate::retry::Backoff::new(
            std::time::Duration::from_secs(1),
            std::time::Duration::from_secs(15),
        );
        loop {
            let review_url = update["reviewUrl"].as_str().map(str::to_owned);
            let deployment = update["deploymentId"]
                .as_str()
                .unwrap_or_default()
                .to_owned();
            match update["state"].as_str() {
                Some("applied") => return Ok(()),
                Some("rejected") => {
                    return Err(ServiceRuntimeError::UpdateRejected {
                        review: review_url
                            .unwrap_or_else(|| format!("trellis svc {deployment} updates")),
                    })
                }
                Some("superseded") => {
                    update = submit().await?["update"].take();
                    continue;
                }
                _ => {}
            }
            let update_id = update["updateId"].as_str().unwrap_or_default().to_owned();
            if shown.as_deref() != Some(update_id.as_str()) {
                lifecycle.status(&format!(
                    "Waiting for approval: {}",
                    review_url
                        .clone()
                        .unwrap_or_else(|| format!("trellis svc {deployment} approve"))
                ));
                tracing::warn!(
                    participant = C::ID,
                    review_url,
                    "This build asks for new access; waiting for an administrator to approve it"
                );
                match &review_url {
                Some(review_url) => {
                    let qr = qrcode::QrCode::new(review_url.as_bytes())
                        .map(|code| {
                            code.render::<qrcode::render::unicode::Dense1x2>()
                                .quiet_zone(true)
                                .build()
                        })
                        .unwrap_or_default();
                    eprintln!(
                        "\n{} needs an administrator to approve its update.\nOpen {review_url}\nor scan:\n{qr}",
                        C::ID
                    );
                }
                None => eprintln!(
                    "\n{} needs an administrator to approve its update with\n  trellis svc {deployment} approve",
                    C::ID
                ),
            }
                shown = Some(update_id);
            }
            tokio::time::sleep(backoff.failed()).await;
            update = client
                .request_json_value(
                    API,
                    action("ServiceUpdates.Status"),
                    &status_subject,
                    &serde_json::json!({ "updateId": update["updateId"] }),
                )
                .await?["update"]
                .take();
        }
    };
    match waited.await {
        // Approval retires this session, sometimes before Submit's reply
        // arrives, and its replacement may not be admitted yet.
        // Connecting again shows whether the update installed; if not,
        // Submit returns the same update.
        Err(ServiceRuntimeError::Client(error)) if connection_was_replaced(&error) => Ok(()),
        result => result,
    }
}

/// A failed job submission to `queue_type` as service code sees it: a
/// refusal for lack of room names the queue, and anything else is a message.
fn submit_failure<E: std::fmt::Display>(
    queue_type: &str,
    error: &crate::jobs::JobManagerError<E>,
) -> JobsError {
    let message = error.to_string();
    crate::client::ResourceExhausted::from_text("jobs", queue_type, &message)
        .map_or(JobsError::Message { message }, JobsError::ResourceExhausted)
}

fn parse_bootstrap_binding(
    client: &TrellisClient,
) -> Result<CoreBootstrapBinding, ServiceRuntimeError> {
    client
        .service_bootstrap_binding()
        .cloned()
        .ok_or(ServiceRuntimeError::MissingBootstrapBinding)
}

/// Whether a participant's declared Event Subscribe needs authorize ephemeral
/// delivery for one event. A declared durable consumer is not included.
#[must_use]
pub(crate) fn ephemeral_event_authorized(needs: &[&str], event_name: &str) -> bool {
    let need = format!("event:{event_name}");
    needs.contains(&need.as_str())
}

fn service_event_context_from_headers(
    mode: ServiceEventListenerMode,
    group: Option<String>,
    headers: Option<&HeaderMap>,
    publisher: Option<ServiceEventPublisherContext>,
) -> ServiceEventListenerContext {
    let headers = headers.cloned().unwrap_or_default();
    ServiceEventListenerContext {
        mode,
        group,
        id: headers
            .get("Nats-Msg-Id")
            .map(|value| value.as_str().to_string()),
        time: headers
            .get("Trellis-Event-Time")
            .map(|value| value.as_str().to_string()),
        traceparent: headers
            .get("traceparent")
            .map(|value| value.as_str().to_string()),
        headers,
        publisher,
    }
}

async fn listen_event_with_bindings<D, F, Fut>(
    service: &ServiceHandle,
    event_api_id: &str,
    handler: F,
    options: ServiceEventListenOptions,
) -> Result<ServiceEventListenerHandle, ServiceRuntimeError>
where
    D: crate::client::EventDescriptor + 'static,
    D::Event: Send + 'static,
    F: Fn(D::Event, ServiceEventListenerContext) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<(), ServerError>> + Send + 'static,
{
    let client = &service.client;
    let auth = service.auth.clone();
    let bindings = &service.resources.event_consumers;
    let event_listeners = Arc::clone(&service.event_listeners);
    let failures = service.event_failures.clone();
    let event_api_id = event_api_id.to_owned();
    let event_name = D::KEY
        .split_once('.')
        .map_or(D::KEY, |(_, name)| name)
        .to_owned();
    let publish_action = trellis_protocol::CatalogActionIdentity {
        kind: trellis_protocol::ApiSurfaceKind::Event,
        name: event_name.clone(),
        direction: trellis_protocol::PermissionAction::Publish,
    };
    let route = crate::telemetry::instruments::route_token(
        crate::telemetry::instruments::RouteFamily::Consumer,
        &event_name,
    );
    if options.mode == ServiceEventListenerMode::Ephemeral {
        // A declared durable consumer grants Consume authority only. Raw
        // ephemeral observation needs its own Event Subscribe need; fail fast
        // rather than sitting on a subscription the broker will not deliver to.
        if !ephemeral_event_authorized(service.event_subscribe_needs, &event_name) {
            return Err(ServiceRuntimeError::Client(
                TrellisClientError::EventSubscriptionProtocol(format!(
                    "ephemeral event delivery for '{event_name}' requires an Event \
                    Subscribe authority; a declared consumer grants durable delivery only"
                )),
            ));
        }
        let mut events = client
            .nats()
            .subscribe(client.descriptor_subject(D::SUBSCRIBE_SUBJECT))
            .await
            .map_err(|error| TrellisClientError::NatsRequest(error.to_string()))?;
        client
            .nats()
            .flush()
            .await
            .map_err(|error| TrellisClientError::NatsRequest(error.to_string()))?;
        let event_auth = auth.clone();
        let publish_action = publish_action.clone();
        let task = tokio::spawn(async move {
            while let Some(message) = events.next().await {
                let observation = crate::telemetry::lifecycle::Observation::start(
                    crate::telemetry::instruments::DurationFamily::EventProcess,
                    vec![crate::telemetry::KeyValue::new("trellis.route", route)],
                    "cancelled",
                );
                let publisher = match event_auth
                    .verify_event(
                        message.subject.as_ref(),
                        &message.payload,
                        message.headers.as_ref(),
                        &event_api_id,
                        &publish_action,
                        None,
                    )
                    .await
                {
                    Ok(publisher) => publisher,
                    Err(error) => {
                        observation.finish(match &error {
                            super::EventVerificationFailure::Retryable(_) => "unavailable",
                            super::EventVerificationFailure::Rejected(_) => "invalid",
                        });
                        tracing::warn!(
                            subject = %message.subject,
                            error = %error.message(),
                            "Event auth validation failed"
                        );
                        continue;
                    }
                };
                let context = service_event_context_from_headers(
                    ServiceEventListenerMode::Ephemeral,
                    None,
                    message.headers.as_ref(),
                    Some(publisher),
                );
                let event = match serde_json::from_slice::<D::Event>(&message.payload) {
                    Ok(event) => event,
                    Err(error) => {
                        observation.finish("invalid");
                        let trace_id = context
                            .traceparent
                            .as_deref()
                            .and_then(super::request_loop::trace_id_from_traceparent);
                        tracing::error!(
                            event_id = context.id.as_deref(),
                            event = %event_name,
                            subject = %message.subject,
                            trace_id,
                            %error,
                            "dropping undecodable ephemeral event",
                        );
                        continue;
                    }
                };
                let attempt_span = tracing::info_span!(parent: None, "trellis.event.attempt.start", "trellis.route" = route);
                if let Some(headers) = message.headers.as_ref() {
                    let pairs: Vec<_> = headers
                        .iter()
                        .flat_map(|(name, values)| {
                            values
                                .iter()
                                .map(move |value| (name.to_string(), value.as_str().to_owned()))
                        })
                        .collect();
                    let carrier = crate::telemetry::propagation::extract_context(&pairs);
                    let linked = carrier.span().span_context().clone();
                    if linked.is_valid() {
                        attempt_span.add_link(linked);
                    }
                }
                let attempt_context = opentelemetry::Context::new()
                    .with_remote_span_context(attempt_span.context().span().span_context().clone());
                drop(attempt_span);
                // A panic is this event's failure, as an error is.
                let handled = super::request_loop::catch_handler_panic(
                    async { handler(event, context.clone()).await }.with_context(attempt_context),
                )
                .await
                .unwrap_or_else(|panic| {
                    Err(ServerError::Internal(format!(
                        "event handler panicked: {panic}"
                    )))
                });
                if let Err(error) = handled {
                    // An ephemeral delivery is never redelivered: its
                    // failure is logged once and the listener goes on
                    // with the next event, as in TypeScript.
                    observation.finish("error");
                    let trace_id = context
                        .traceparent
                        .as_deref()
                        .and_then(super::request_loop::trace_id_from_traceparent);
                    tracing::warn!(
                        event_id = context.id.as_deref(),
                        event = %event_name,
                        subject = %message.subject,
                        trace_id,
                        %error,
                        "event handler failed",
                    );
                    continue;
                }
                observation.finish("ok");
            }
        });
        return Ok(ServiceEventListenerHandle::new(
            Some(task.abort_handle()),
            None,
        ));
    }

    let subject = client.descriptor_subject(D::SUBSCRIBE_SUBJECT);
    let (group, binding) =
        resolve_event_consumer_binding(bindings, &subject, options.group.as_deref())?;
    validate_event_listener_concurrency(&group, binding.concurrency, None)?;
    let key = DurableEventListenerKey {
        stream: binding.stream.clone(),
        durable_name: binding.consumer_name.clone(),
    };
    let context = ServiceEventListenerContext {
        mode: ServiceEventListenerMode::Durable,
        group: Some(group),
        id: None,
        time: None,
        traceparent: None,
        headers: HeaderMap::new(),
        publisher: None,
    };
    let handler = Arc::new(handler);
    let handler_id = SERVICE_EVENT_HANDLER_ID.fetch_add(1, Ordering::Relaxed);
    let handler: SharedEventHandler = Arc::new(move |payload, context| {
        let handler = Arc::clone(&handler);
        let event = serde_json::from_slice::<D::Event>(&payload)
            .map_err(TrellisClientError::from)
            .map_err(ServiceRuntimeError::from);
        Box::pin(async move {
            let event = event?;
            // A panic is this delivery's failure, as an error is: it is
            // logged and the delivery is tried again.
            super::request_loop::catch_handler_panic(async {
                handler(event, context.clone()).await
            })
            .await
            .unwrap_or_else(|panic| {
                Err(ServerError::Internal(format!(
                    "event handler panicked: {panic}"
                )))
            })
            .map_err(|source| ServiceRuntimeError::EventHandler {
                source: Box::new(source),
                context: Box::new(context),
            })
        })
    });

    let mut listeners = lock_service_event_listeners(&event_listeners);
    if let Some(listener) = listeners.get_mut(&key) {
        validate_event_listener_concurrency(
            context.group.as_deref().expect("durable listener group"),
            binding.concurrency,
            Some(listener.concurrency),
        )?;
        for (pattern, registration) in &listener.registrations {
            if event_patterns_overlap(pattern, &subject)
                && (pattern != &subject
                    || registration.event_api_id != event_api_id
                    || registration.event_name != event_name
                    || registration.publish_action != publish_action)
            {
                return Err(TrellisClientError::EventSubscriptionProtocol(format!(
                    "event registration '{subject}' overlaps '{pattern}'"
                ))
                .into());
            }
        }
        listener
            .registrations
            .entry(subject.clone())
            .or_insert_with(|| EventRegistration {
                event_api_id: event_api_id.clone(),
                event_name: event_name.clone(),
                publish_action: publish_action.clone(),
                handlers: BTreeMap::new(),
            })
            .handlers
            .insert(handler_id, handler);
        return Ok(ServiceEventListenerHandle::new(
            None,
            Some(ServiceEventListenerRegistration {
                event_listeners: Arc::clone(&event_listeners),
                key,
                subject,
                handler_id,
            }),
        ));
    }

    let subscribe_options = EventSubscribeOptions {
        stream: Some(binding.stream.clone()),
        mode: EventSubscriptionMode::Durable,
        replay: EventReplayPolicy::New,
        durable_name: Some(binding.consumer_name.clone()),
    };
    let pull_abort_handles = (0..binding.concurrency)
        .map(|_| {
            let pull = run_durable_event_pull_loop(
                Arc::clone(client),
                auth.clone(),
                Arc::clone(&event_listeners),
                service.event_drain.clone(),
                service.event_drain.attaching(),
                DurableEventPullConfig {
                    key: key.clone(),
                    subscribe_options: subscribe_options.clone(),
                    replay_subscribe_options: EventSubscribeOptions {
                        stream: Some(binding.replay_binding.stream.clone()),
                        mode: EventSubscriptionMode::Durable,
                        replay: EventReplayPolicy::New,
                        durable_name: Some(binding.replay_binding.consumer_name.clone()),
                    },
                    context: context.clone(),
                    ack_wait: Duration::from_millis(binding.ack_wait_ms.unsigned_abs()),
                    backoff: binding
                        .backoff_ms
                        .iter()
                        .map(|delay| Duration::from_millis(delay.unsigned_abs()))
                        .collect(),
                    max_deliver: binding.max_deliver.unsigned_abs(),
                    resource_id: binding.resource_id.clone(),
                },
            );
            let failures = failures.clone();
            tokio::spawn(async move {
                if let Err(error) = pull.await {
                    let _ = failures.send(error);
                }
            })
            .abort_handle()
        })
        .collect();
    listeners.insert(
        key.clone(),
        SharedDurableEventListener {
            registrations: BTreeMap::from([(
                subject.clone(),
                EventRegistration {
                    event_api_id,
                    event_name,
                    publish_action,
                    handlers: BTreeMap::from([(handler_id, handler)]),
                },
            )]),
            concurrency: binding.concurrency,
            pull_abort_handles,
        },
    );
    drop(listeners);

    Ok(ServiceEventListenerHandle::new(
        None,
        Some(ServiceEventListenerRegistration {
            event_listeners,
            key,
            subject,
            handler_id,
        }),
    ))
}

fn validate_event_listener_concurrency(
    group: &str,
    requested: u32,
    existing: Option<u32>,
) -> Result<(), ServiceRuntimeError> {
    if requested == 0 {
        return Err(ServiceRuntimeError::InvalidEventListenerConcurrency {
            group: group.to_string(),
            concurrency: requested,
        });
    }
    if let Some(existing) = existing.filter(|existing| *existing != requested) {
        return Err(ServiceRuntimeError::EventListenerConcurrencyMismatch {
            group: group.to_string(),
            existing,
            requested,
        });
    }
    Ok(())
}

fn lock_service_event_listeners(
    event_listeners: &SharedDurableEventListeners,
) -> std::sync::MutexGuard<'_, BTreeMap<DurableEventListenerKey, SharedDurableEventListener>> {
    event_listeners
        .lock()
        .unwrap_or_else(|error| error.into_inner())
}

fn remove_service_event_listener_registration(registration: ServiceEventListenerRegistration) {
    let mut listeners = lock_service_event_listeners(&registration.event_listeners);
    let Some(listener) = listeners.get_mut(&registration.key) else {
        return;
    };
    if let Some(event) = listener.registrations.get_mut(&registration.subject) {
        event.handlers.remove(&registration.handler_id);
        if event.handlers.is_empty() {
            listener.registrations.remove(&registration.subject);
        }
    }
    if listener.registrations.is_empty() {
        if let Some(listener) = listeners.remove(&registration.key) {
            for handle in listener.pull_abort_handles {
                handle.abort();
            }
        }
    }
}

fn remove_service_event_listeners(event_listeners: &SharedDurableEventListeners) {
    let listeners = std::mem::take(&mut *lock_service_event_listeners(event_listeners));
    for (_, listener) in listeners {
        for handle in listener.pull_abort_handles {
            handle.abort();
        }
    }
}

enum DurableRetryOutcome {
    Continue,
    Stop,
}

async fn wait_durable_retry(
    drain: &EventDrain,
    manager: &crate::client::TransportGenerationManager,
    backoff: &mut crate::retry::Backoff,
    log_limit: &mut crate::retry::LogLimit,
    consumer: &str,
    error: &TrellisClientError,
    phase: &str,
) -> Result<DurableRetryOutcome, ServiceRuntimeError> {
    let delay = backoff.failed();
    if let Some(suppressed) = log_limit.admit() {
        tracing::warn!(
            %consumer,
            %phase,
            %error,
            suppressed,
            retry_ms = delay.as_millis() as u64,
            "durable event consumer unavailable; retrying",
        );
    }
    tokio::select! {
        biased;
        () = drain.draining() => Ok(DurableRetryOutcome::Stop),
        cause = manager.pace_or_terminal(delay) => match cause {
            Some(cause) => Err(cause.client_error().into()),
            None => Ok(DurableRetryOutcome::Continue),
        }
    }
}

async fn run_durable_event_pull_loop(
    client: Arc<TrellisClient>,
    auth: LocalAuthVerifier,
    event_listeners: SharedDurableEventListeners,
    drain: EventDrain,
    attaching: AttachingGuard,
    config: DurableEventPullConfig,
) -> Result<(), ServiceRuntimeError> {
    // Counted while it runs, so a stopping service knows when its deliveries
    // are settled.
    let _running = drain.enter();
    let manager = client.transport_generations();
    // Initial 100 ms backoff matches consumer provisioning cadence and caps at 30 s.
    let mut attach_backoff = crate::retry::Backoff::new(
        Duration::from_millis(DURABLE_EVENT_CONSUMER_RETRY_MS),
        Duration::from_secs(30),
    );
    let mut attach_log_limit = crate::retry::LogLimit::default();
    // The service serves only once the broker has this loop's consumers, the
    // original and the replay one; until then a delivery has nowhere to go.
    let consumers = [&config.subscribe_options, &config.replay_subscribe_options];
    loop {
        if drain.is_draining() {
            return Ok(());
        }
        let found = async {
            let lease = client
                .acquire_transport(&[], &[], client.transport_deadline())
                .await?;
            let jetstream = async_nats::jetstream::new(lease.nats().clone());
            for options in consumers {
                let (Some(stream), Some(name)) = (&options.stream, &options.durable_name) else {
                    continue;
                };
                use async_nats::jetstream::consumer::pull;
                let lookup = jetstream.get_consumer_from_stream::<pull::Config, _, _>(name, stream);
                tokio::time::timeout(Duration::from_millis(client.timeout_ms()), lookup)
                    .await
                    .map_err(|_| TrellisClientError::Timeout)?
                    .map_err(|error| TrellisClientError::NatsRequest(error.to_string()))?;
            }
            Ok::<(), TrellisClientError>(())
        }
        .await;
        match found {
            Ok(()) => {
                if attach_log_limit.recovered() {
                    tracing::info!(
                        consumer = %config.key.durable_name,
                        "durable event consumer attached",
                    );
                }
                break;
            }
            Err(error)
                if is_missing_durable_event_consumer_error(&error)
                    || durable_event_transport_error_is_retryable(&error) =>
            {
                match wait_durable_retry(
                    &drain,
                    &manager,
                    &mut attach_backoff,
                    &mut attach_log_limit,
                    &config.key.durable_name,
                    &error,
                    "attach",
                )
                .await
                {
                    Ok(DurableRetryOutcome::Stop) => return Ok(()),
                    Ok(DurableRetryOutcome::Continue) => {}
                    Err(terminal) => {
                        attaching.failed();
                        return Err(terminal);
                    }
                }
            }
            Err(error) => {
                attaching.failed();
                return Err(error.into());
            }
        }
    }
    drop(attaching);
    // A delivery waits until the service serves; one that stops first takes
    // none.
    if !drain.wait_serving().await {
        return Ok(());
    }
    let mut replay = false;
    let mut original_consumer_opened = false;
    // Initial 100 ms backoff preserves fast transient recovery and caps at 30 s.
    let mut retry_backoff = crate::retry::Backoff::new(
        Duration::from_millis(DURABLE_EVENT_CONSUMER_RETRY_MS),
        Duration::from_secs(30),
    );
    let mut retry_log_limit = crate::retry::LogLimit::default();
    // Transient transport recovery is paced by the logical connection, not an
    // arbitrary per-loop window: the durable intake keeps consuming while a
    // usable generation returns, and stops only on an authoritative logical
    // terminal cause. Application errors and a missing durable consumer keep
    // their own fail-fast paths below.
    let mut settle_failure: Option<TrellisClientError> = None;
    // A message-settle transport failure (ack/nak/term/progress) enters the same
    // paced recovery instead of tearing down the service runtime; a permanent
    // protocol failure still propagates. Application handler failures are handled
    // inline below and never re-run here.
    macro_rules! settle {
        ($label:lifetime, $operation:expr) => {
            match $operation {
                Ok(value) => value,
                Err(error) => {
                    if durable_event_transport_error_is_retryable(&error) {
                        settle_failure = Some(error);
                        break $label;
                    }
                    return Err(error.into());
                }
            }
        };
    }
    loop {
        // A stopping service fetches no more deliveries.
        if drain.is_draining() {
            return Ok(());
        }
        let is_replay = replay;
        replay = !replay;
        let (messages, auth) = match async {
            let lease = client
                .acquire_transport(&[], &[], client.transport_deadline())
                .await?;
            let verifier = LocalAuthVerifier::new(
                client.authorization_owner().clone(),
                lease.nats().clone(),
                auth.api_id(),
            );
            let messages = client
                .event_messages_with_transport::<serde_json::Value>(
                    lease,
                    if is_replay {
                        config.replay_subscribe_options.clone()
                    } else {
                        config.subscribe_options.clone()
                    },
                    None,
                    Some(1),
                )
                .await?;
            Ok::<_, TrellisClientError>((messages, verifier))
        }
        .await
        {
            Ok(messages) => messages,
            Err(error)
                if missing_durable_event_consumer_is_retryable(
                    &error,
                    is_replay,
                    original_consumer_opened,
                ) || durable_event_transport_error_is_retryable(&error) =>
            {
                match wait_durable_retry(
                    &drain,
                    &manager,
                    &mut retry_backoff,
                    &mut retry_log_limit,
                    &config.key.durable_name,
                    &error,
                    "open",
                )
                .await?
                {
                    DurableRetryOutcome::Stop => return Ok(()),
                    DurableRetryOutcome::Continue => continue,
                }
            }
            Err(error) => return Err(error.into()),
        };
        if !is_replay {
            original_consumer_opened = true;
        }
        let mut messages = messages.take(1);

        'batch: loop {
            // The bounded pull owns its subscription until the broker completes
            // delivery or expiry; a local timer must not abandon an issued pull.
            let Some(result) = messages.next().await else {
                retry_backoff.succeeded();
                if retry_log_limit.recovered() {
                    tracing::info!(
                        consumer = %config.key.durable_name,
                        "durable event consumer recovered",
                    );
                }
                break;
            };
            let message = match result {
                Ok(message) => {
                    retry_backoff.succeeded();
                    if retry_log_limit.recovered() {
                        tracing::info!(
                            consumer = %config.key.durable_name,
                            "durable event consumer recovered",
                        );
                    }
                    message
                }
                Err(error)
                    if missing_durable_event_consumer_is_retryable(
                        &error,
                        is_replay,
                        original_consumer_opened,
                    ) || durable_event_transport_error_is_retryable(&error) =>
                {
                    match wait_durable_retry(
                        &drain,
                        &manager,
                        &mut retry_backoff,
                        &mut retry_log_limit,
                        &config.key.durable_name,
                        &error,
                        "receive",
                    )
                    .await?
                    {
                        DurableRetryOutcome::Stop => return Ok(()),
                        DurableRetryOutcome::Continue => break,
                    }
                }
                Err(error) => return Err(error.into()),
            };
            // A pull already issued when the stop began can still return a
            // delivery; give it straight back for another instance.
            if drain.is_draining() {
                let _ = message.nak_after(Duration::ZERO).await;
                return Ok(());
            }
            let mut replay_envelope = if is_replay {
                match serde_json::from_slice::<ConsumerReplayEnvelope>(message.payload()) {
                    Ok(envelope) => Some(envelope),
                    Err(error) => {
                        tracing::error!(
                            consumer = %config.key.durable_name,
                            subject = %message.subject(),
                            stream_sequence = message.stream_sequence().ok(),
                            %error,
                            "terminating malformed durable replay envelope",
                        );
                        settle!('batch, message.term().await);
                        continue;
                    }
                }
            } else {
                None
            };
            let mut trusted_replay_publication = None;
            if let Some(envelope) = &mut replay_envelope {
                if envelope.resource_id != config.resource_id
                    || envelope.original_record_sequence == 0
                {
                    settle!('batch, message.nak_after(Duration::ZERO).await);
                    continue;
                }
                let generation = envelope.generation;
                let reject_replay = async |reason: &str| {
                    crate::generated::Client::from_client(Arc::clone(&client))
                        .call::<ConsumerReportDelivery>(&ConsumerDeliveryReport {
                            resource_id: config.resource_id.clone(),
                            source_stream: config
                                .replay_subscribe_options
                                .stream
                                .clone()
                                .unwrap_or_default(),
                            source_sequence: message.stream_sequence()?.to_string(),
                            delivery_count: message.delivery_count(),
                            delivery_proof: message.delivery_proof()?,
                            replay_generation: Some(generation),
                            outcome: "unreplayable".into(),
                            error: Some(reason.into()),
                        })
                        .await
                        .map_err(|error| {
                            TrellisClientError::EventSubscriptionProtocol(error.to_string())
                        })?;
                    message.term().await
                };
                let inspected = match crate::generated::Client::from_client(Arc::clone(&client))
                    .call::<ConsumerDeadLetterInspect>(&ConsumerDeadLetterInspectInput {
                        resource_id: config.resource_id.clone(),
                        dead_letter_id: envelope.dead_letter_id.clone(),
                    })
                    .await
                {
                    Ok(inspected) => inspected,
                    Err(error) => {
                        tracing::warn!(error = %error, "Replay state inspection unavailable");
                        let delivery = message.delivery_count();
                        let delay = config
                            .backoff
                            .get(delivery.saturating_sub(1) as usize)
                            .or_else(|| config.backoff.last())
                            .copied()
                            .unwrap_or(config.ack_wait);
                        settle!('batch, message.nak_after(delay).await);
                        continue;
                    }
                };
                let detail = inspected.get("deadLetter").unwrap_or(&inspected);
                let dead_letter = detail.get("deadLetter").unwrap_or(detail);
                trusted_replay_publication = detail
                    .get("originalPublishedAt")
                    .and_then(serde_json::Value::as_str)
                    .zip(dead_letter.get("originalSequence"))
                    .and_then(|(published_at, sequence)| {
                        serde_json::from_value::<trellis_protocol::U64s>(sequence.clone())
                            .ok()
                            .map(
                                |stream_sequence| trellis_protocol::OriginalEventPublication {
                                    published_at: published_at.to_owned(),
                                    stream_sequence,
                                },
                            )
                    });
                let projected_generation = dead_letter.get("generation").and_then(|value| {
                    value
                        .as_u64()
                        .or_else(|| value.as_str().and_then(|value| value.parse().ok()))
                });
                if projected_generation.is_none_or(|generation| generation < envelope.generation) {
                    settle!(
                        'batch,
                        message
                            .nak_after(Duration::from_millis(DURABLE_EVENT_CONSUMER_RETRY_MS))
                            .await
                    );
                    continue;
                }
                if projected_generation != Some(envelope.generation)
                    || !matches!(
                        dead_letter.get("state").and_then(serde_json::Value::as_str),
                        Some("replayPending" | "replaying")
                    )
                {
                    settle!('batch, message.ack().await);
                    continue;
                }
                // The signed inspection binds provenance to the retained bytes. A replay
                // envelope alone cannot substitute another event under this timestamp.
                let retained = detail
                    .get("originalSubject")
                    .and_then(serde_json::Value::as_str)
                    .zip(
                        detail
                            .get("originalPayload")
                            .and_then(serde_json::Value::as_str),
                    )
                    .zip(detail.get("originalHeaders").cloned());
                let Some(((subject, payload), headers)) = retained else {
                    if let Err(error) = reject_replay("retained event fields unavailable").await {
                        tracing::warn!(%error, "Replay terminal report unavailable");
                        settle!('batch, message.nak_after(Duration::from_secs(5)).await);
                    }
                    continue;
                };
                let (Ok(payload), Ok(headers)) = (
                    STANDARD.decode(payload),
                    serde_json::from_value::<BTreeMap<String, String>>(headers),
                ) else {
                    if let Err(error) = reject_replay("retained event encoding invalid").await {
                        tracing::warn!(%error, "Replay terminal report unavailable");
                        settle!('batch, message.nak_after(Duration::from_secs(5)).await);
                    }
                    continue;
                };
                envelope.original_subject = subject.to_owned();
                envelope.original_payload_bytes = payload;
                envelope.original_headers = headers
                    .into_iter()
                    .map(|(name, value)| (name, vec![value]))
                    .collect();
            }
            let effective_subject = replay_envelope.as_ref().map_or_else(
                || message.subject(),
                |envelope| envelope.original_subject.as_str(),
            );
            let registration = lock_service_event_listeners(&event_listeners)
                .get(&config.key)
                .and_then(|listener| {
                    listener
                        .registrations
                        .iter()
                        .find(|(pattern, _)| event_patterns_overlap(pattern, effective_subject))
                        .map(|(_, registration)| registration.clone())
                });
            let Some(registration) = registration else {
                tracing::warn!(subject = %message.subject(), "No registered event handler; retaining message for redelivery");
                settle!('batch, message.nak_after(Duration::from_secs(5)).await);
                continue;
            };
            let mut replay_headers = HeaderMap::new();
            if let Some(envelope) = &replay_envelope {
                for (name, values) in &envelope.original_headers {
                    for value in values {
                        replay_headers.append(name.as_str(), value.as_str());
                    }
                }
            }
            let effective_payload = replay_envelope.as_ref().map_or_else(
                || message.payload(),
                |envelope| envelope.original_payload_bytes.as_slice(),
            );
            let effective_headers = replay_envelope
                .as_ref()
                .map_or_else(|| message.headers(), |_| Some(&replay_headers));
            let route = crate::telemetry::instruments::route_token(
                crate::telemetry::instruments::RouteFamily::Consumer,
                &registration.event_name,
            );
            let mut observations: Vec<_> = registration
                .handlers
                .values()
                .map(|_| {
                    crate::telemetry::lifecycle::Observation::start(
                        crate::telemetry::instruments::DurationFamily::EventProcess,
                        vec![crate::telemetry::KeyValue::new("trellis.route", route)],
                        "cancelled",
                    )
                })
                .collect();
            let publisher = match async {
                let original_publication = if replay_envelope.is_some() {
                    trusted_replay_publication.ok_or_else(|| {
                        super::EventVerificationFailure::retryable(
                            "original broker publication metadata unavailable",
                        )
                    })?
                } else {
                    message.original_publication().map_err(|error| {
                        super::EventVerificationFailure::retryable(error.to_string())
                    })?
                };
                let status = auth.historical_status(effective_headers).await?;
                auth.verify_event(
                    effective_subject,
                    effective_payload,
                    effective_headers,
                    &registration.event_api_id,
                    &registration.publish_action,
                    Some((&original_publication, &status)),
                )
                .await
            }
            .await
            {
                Ok(publisher) => publisher,
                Err(error) => {
                    tracing::warn!(
                        subject = %message.subject(),
                        error = %error.message(),
                        "Event auth validation failed"
                    );
                    match error {
                        super::EventVerificationFailure::Retryable(_) => {
                            let delivery = message.delivery_count();
                            let delay = config
                                .backoff
                                .get(delivery.saturating_sub(1) as usize)
                                .or_else(|| config.backoff.last())
                                .copied()
                                .unwrap_or(config.ack_wait);
                            let result = message.nak_after(delay).await;
                            for observation in observations.drain(..) {
                                observation.finish(if result.is_ok() {
                                    "unavailable"
                                } else {
                                    "error"
                                });
                            }
                            settle!('batch, result);
                        }
                        super::EventVerificationFailure::Rejected(_) => {
                            if let Some(envelope) = &replay_envelope {
                                settle!('batch, message.ack_progress().await);
                                let report = ConsumerDeliveryReport {
                                    resource_id: config.resource_id.clone(),
                                    source_stream: config
                                        .replay_subscribe_options
                                        .stream
                                        .clone()
                                        .unwrap_or_default(),
                                    source_sequence: message.stream_sequence()?.to_string(),
                                    delivery_count: message.delivery_count(),
                                    delivery_proof: message.delivery_proof()?,
                                    replay_generation: Some(envelope.generation),
                                    outcome: "unreplayable".to_owned(),
                                    error: Some(error.message().to_owned()),
                                };
                                if let Err(error) =
                                    crate::generated::Client::from_client(Arc::clone(&client))
                                        .call::<ConsumerReportDelivery>(&report)
                                        .await
                                {
                                    tracing::warn!(%error, consumer = %config.key.durable_name, "Replay delivery report unavailable");
                                    for observation in observations.drain(..) {
                                        observation.finish("error");
                                    }
                                    continue;
                                }
                                let result = message.term().await;
                                for observation in observations.drain(..) {
                                    observation.finish(if result.is_ok() {
                                        "invalid"
                                    } else {
                                        "error"
                                    });
                                }
                                settle!('batch, result);
                            } else {
                                let result = message.term().await;
                                for observation in observations.drain(..) {
                                    observation.finish(if result.is_ok() {
                                        "invalid"
                                    } else {
                                        "error"
                                    });
                                }
                                settle!('batch, result);
                            }
                        }
                    }
                    continue;
                }
            };
            let attempt_span = tracing::info_span!(parent: None, "trellis.event.attempt.start", "trellis.route" = route);
            if let Some(headers) = effective_headers {
                let pairs: Vec<_> = headers
                    .iter()
                    .flat_map(|(name, values)| {
                        values
                            .iter()
                            .map(move |value| (name.to_string(), value.as_str().to_owned()))
                    })
                    .collect();
                let carrier = crate::telemetry::propagation::extract_context(&pairs);
                let linked = carrier.span().span_context().clone();
                if linked.is_valid() {
                    attempt_span.add_link(linked);
                }
            }
            let attempt_context = opentelemetry::Context::new()
                .with_remote_span_context(attempt_span.context().span().span_context().clone());
            drop(attempt_span);
            let mut handled = true;
            let delivery = message.delivery_count();
            let effective_wait = config
                .backoff
                .get(delivery.saturating_sub(1) as usize)
                .or_else(|| config.backoff.last())
                .copied()
                .unwrap_or(config.ack_wait);
            let progress_interval = durable_event_progress_interval(effective_wait);
            let mut completed: Vec<crate::telemetry::lifecycle::Observation> = Vec::new();
            let mut observations = observations.into_iter();
            for handler in registration.handlers.values() {
                let observation = observations.next().expect("one observation per handler");
                let context = service_event_context_from_headers(
                    config.context.mode,
                    config.context.group.clone(),
                    effective_headers,
                    Some(publisher.clone()),
                );
                let future =
                    async { handler(Bytes::copy_from_slice(effective_payload), context).await }
                        .with_context(attempt_context.clone());
                tokio::pin!(future);
                let mut progress = tokio::time::interval(progress_interval);
                progress.tick().await;
                let result = loop {
                    tokio::select! {
                        result = &mut future => break result,
                        () = drain.hand_back_requested() => {
                            // Past the stop timeout: hand the delivery back now
                            // instead of leaving it to its acknowledgement deadline.
                            let _ = message.nak_after(Duration::ZERO).await;
                            return Ok(());
                        }
                        _ = progress.tick() => {
                            // A progress-ack transport failure must never drop the
                            // in-flight handler: it is already-accepted work. Record
                            // the recovery need and keep waiting for the handler to
                            // finish before the batch is re-opened.
                            if let Err(error) = message.ack_progress().await {
                                if durable_event_transport_error_is_retryable(&error) {
                                    settle_failure = Some(error);
                                } else {
                                    return Err(error.into());
                                }
                            }
                        }
                    }
                };
                if let Err(error) = &result {
                    // The event's own ID, which publishers send as
                    // `Nats-Msg-Id`, is the reference an operator sees in a
                    // dead letter; the trace is the publisher's, else this
                    // attempt's when it is traced.
                    let header = |name: &str| {
                        effective_headers
                            .and_then(|headers| headers.get(name))
                            .map(|value| value.as_str().to_owned())
                    };
                    let event_id = header("Nats-Msg-Id");
                    let trace_id = header("traceparent")
                        .and_then(|traceparent| {
                            super::request_loop::trace_id_from_traceparent(&traceparent)
                                .map(str::to_owned)
                        })
                        .or_else(|| {
                            let context = attempt_context.span().span_context().clone();
                            context.is_valid().then(|| context.trace_id().to_string())
                        });
                    tracing::warn!(
                        event_id = event_id.as_deref(),
                        event = %registration.event_name,
                        consumer = %config.key.durable_name,
                        stream_sequence = message.stream_sequence().ok(),
                        delivery,
                        max_deliver = config.max_deliver,
                        trace_id = trace_id.as_deref(),
                        publisher_deployment = publisher.deployment_id.as_deref(),
                        publisher_instance = publisher.instance_id.as_deref(),
                        %error,
                        "event handler failed",
                    );
                    if delivery >= config.max_deliver {
                        // Exhaustion belongs to the broker advisory path; never ACK a failed
                        // delivery.
                        let result = message.nak_after(Duration::ZERO).await;
                        for earlier in completed.drain(..) {
                            earlier.finish("ok");
                        }
                        observation.finish(if result.is_ok() { "exhausted" } else { "error" });
                        settle!('batch, result);
                        handled = false;
                        break;
                    }
                    let delay = config
                        .backoff
                        .get(delivery.saturating_sub(1) as usize)
                        .or_else(|| config.backoff.last())
                        .copied()
                        .unwrap_or(Duration::ZERO);
                    let result = message.nak_after(delay).await;
                    for earlier in completed.drain(..) {
                        earlier.finish("ok");
                    }
                    observation.finish(if result.is_ok() { "retry" } else { "error" });
                    settle!('batch, result);
                    handled = false;
                    break;
                }
                completed.push(observation);
            }
            for uncalled in observations {
                uncalled.discard();
            }
            if !handled {
                continue;
            }
            if let Some(envelope) = &replay_envelope {
                settle!('batch, message.ack_progress().await);
                let report = ConsumerDeliveryReport {
                    resource_id: config.resource_id.clone(),
                    source_stream: config
                        .replay_subscribe_options
                        .stream
                        .clone()
                        .unwrap_or_default(),
                    source_sequence: message.stream_sequence()?.to_string(),
                    delivery_count: delivery,
                    delivery_proof: message.delivery_proof()?,
                    replay_generation: Some(envelope.generation),
                    outcome: "succeeded".to_owned(),
                    error: None,
                };
                if let Err(error) = crate::generated::Client::from_client(Arc::clone(&client))
                    .call::<ConsumerReportDelivery>(&report)
                    .await
                {
                    tracing::warn!(%error, consumer = %config.key.durable_name, "Replay delivery report unavailable");
                    for observation in completed {
                        observation.finish("error");
                    }
                    continue;
                }
            }
            let ack = message.ack().await;
            for observation in completed {
                observation.finish(if ack.is_ok() { "ok" } else { "error" });
            }
            settle!('batch, ack);
        }

        // A settle that failed on the transport is a paced recovery condition:
        // re-open the durable consumer on the current generation and let the
        // broker redeliver the unacknowledged message. A permanent error already
        // returned; only an authoritative logical terminal ends the loop.
        if let Some(error) = settle_failure.take() {
            if let DurableRetryOutcome::Stop = wait_durable_retry(
                &drain,
                &manager,
                &mut retry_backoff,
                &mut retry_log_limit,
                &config.key.durable_name,
                &error,
                "settle",
            )
            .await?
            {
                return Ok(());
            }
        }
    }
}

fn durable_event_progress_interval(effective_wait: Duration) -> Duration {
    Duration::from_millis((effective_wait.as_millis() as u64 / 3).max(1))
}

fn resolve_event_consumer_binding(
    bindings: &BTreeMap<String, super::EventConsumerResourceBinding>,
    subject: &str,
    group: Option<&str>,
) -> Result<(String, super::EventConsumerResourceBinding), ServiceRuntimeError> {
    if let Some(group) = group {
        let binding =
            bindings
                .get(group)
                .ok_or_else(|| ServiceRuntimeError::EventConsumerGroupNotFound {
                    group: group.to_string(),
                })?;
        if !binding
            .filter_subjects
            .iter()
            .any(|filter_subject| filter_subject == subject)
        {
            return Err(ServiceRuntimeError::EventConsumerGroupSubjectMismatch {
                group: group.to_string(),
                subject: subject.to_string(),
            });
        }
        return Ok((group.to_string(), binding.clone()));
    }

    let matches = bindings
        .iter()
        .filter(|(_, binding)| {
            binding
                .filter_subjects
                .iter()
                .any(|filter_subject| filter_subject == subject)
        })
        .collect::<Vec<_>>();
    match matches.as_slice() {
        [] => Err(ServiceRuntimeError::MissingEventConsumerGroup {
            subject: subject.to_string(),
        }),
        [(group, binding)] => Ok(((*group).clone(), (*binding).clone())),
        _ => Err(ServiceRuntimeError::AmbiguousEventConsumerGroup {
            subject: subject.to_string(),
            groups: matches.iter().map(|(group, _)| (*group).clone()).collect(),
        }),
    }
}

fn is_missing_durable_event_consumer_error(error: &TrellisClientError) -> bool {
    let TrellisClientError::NatsRequest(message) = error else {
        return false;
    };

    let message = message.to_ascii_lowercase();
    message.contains("consumer not found")
        || message.contains("consumer does not exist")
        || message.contains("no consumer")
        || message.contains("consumer is paused")
        || message.contains("consumer paused")
}

fn missing_durable_event_consumer_is_retryable(
    error: &TrellisClientError,
    is_replay: bool,
    original_consumer_opened: bool,
) -> bool {
    is_missing_durable_event_consumer_error(error) && (is_replay || !original_consumer_opened)
}

/// Whether a durable event intake error is a transient transport condition.
///
/// A revoked or refreshing authorization context, a suspended transport, a
/// recovering generation, and a raw NATS transport/request failure are all
/// transient for a generation-following intake loop: it must keep consuming
/// rather than tear down the whole service runtime. Such a recoverable outage is
/// paced indefinitely until the logical connection latches an authoritative
/// terminal cause; individual operation callers retain their own deadlines.
///
/// The class matches the client's transport-`unavailable` outcome
/// classification. Non-transport errors stay terminal: an uninstalled bootstrap
/// context, protocol/codec failures, and a misconfigured subscription. A
/// missing or paused durable consumer has its own guard and is not folded in.
fn durable_event_transport_error_is_retryable(error: &TrellisClientError) -> bool {
    !is_missing_durable_event_consumer_error(error) && connection_was_replaced(error)
}

/// A retired session is replaced by fresh admission under the same credential;
/// the logical connection decides whether that can recover.
fn connection_was_replaced(error: &TrellisClientError) -> bool {
    matches!(
        error,
        TrellisClientError::AuthorizationUnavailable(_)
            | TrellisClientError::TransportUnavailable(_)
            | TrellisClientError::Nats(_)
            | TrellisClientError::NatsConnect(_)
            | TrellisClientError::NatsRequest(_)
            | TrellisClientError::Timeout
            | TrellisClientError::Protocol(trellis_protocol::ProtocolError::Authorization {
                code: trellis_protocol::AuthorizationErrorCode::SessionRevoked,
                ..
            })
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::service::{
        BootstrapBinding, EventConsumerReplay, EventConsumerReplayBinding,
        EventConsumerResourceBinding, KvResourceBinding, StoreResourceBinding,
    };
    use std::collections::BTreeMap;

    #[test]
    fn explicit_ephemeral_requires_a_declared_event_subscribe_need() {
        // A declared durable consumer alone grants no raw-subscribe authority.
        assert!(!ephemeral_event_authorized(&[], "Alpha"));
        assert!(!ephemeral_event_authorized(&["event:Beta"], "Alpha"));
        assert!(ephemeral_event_authorized(&["event:Alpha"], "Alpha"));
        assert!(ephemeral_event_authorized(
            &["event:Beta", "event:Alpha"],
            "Alpha"
        ));
    }

    fn binding() -> CoreBootstrapBinding {
        CoreBootstrapBinding::new(
            BootstrapBinding {
                contract_id: "example.service@v1".to_string(),
                digest: "sha256:test".to_string(),
            },
            ServiceResourceBindings {
                state: BTreeMap::new(),
                event_consumers: BTreeMap::from([(
                    "projection".to_string(),
                    EventConsumerResourceBinding {
                        resource_id: "consumer/projection".to_string(),
                        stream: "trellis".to_string(),
                        consumer_name: "svc-projection".to_string(),
                        filter_subjects: vec!["events.v1.Billing.Paid".to_string()],
                        replay: EventConsumerReplay::New,
                        concurrency: 1,
                        ack_wait_ms: 30_000,
                        max_deliver: 5,
                        backoff_ms: vec![1_000, 5_000],
                        replay_binding: EventConsumerReplayBinding {
                            stream: "trellis-replay".to_string(),
                            consumer_name: "svc-projection-replay".to_string(),
                        },
                    },
                )]),
                jobs: None,
                kv: BTreeMap::from([(
                    "drafts".to_string(),
                    KvResourceBinding {
                        bucket: "svc_drafts".to_string(),
                        history: 3,
                        max_value_bytes: Some(4096),
                        ttl_ms: 60_000,
                    },
                )]),
                store: BTreeMap::from([(
                    "evidence".to_string(),
                    StoreResourceBinding {
                        name: "svc_evidence".to_string(),
                        max_object_bytes: Some(8192),
                        max_total_bytes: None,
                        ttl_ms: 0,
                    },
                )]),
            },
        )
    }

    fn event_consumer_binding(subjects: &[&str]) -> EventConsumerResourceBinding {
        EventConsumerResourceBinding {
            resource_id: "consumer/test".to_string(),
            stream: "trellis".to_string(),
            consumer_name: "consumer".to_string(),
            filter_subjects: subjects
                .iter()
                .map(|subject| (*subject).to_string())
                .collect(),
            replay: EventConsumerReplay::New,
            concurrency: 1,
            ack_wait_ms: 30_000,
            max_deliver: 5,
            backoff_ms: vec![1_000, 5_000],
            replay_binding: EventConsumerReplayBinding {
                stream: "trellis-replay".to_string(),
                consumer_name: "consumer-replay".to_string(),
            },
        }
    }

    #[test]
    fn resolve_event_consumer_binding_infers_unique_group() {
        let bindings = BTreeMap::from([(
            "projection".to_string(),
            event_consumer_binding(&["events.v1.Billing.Paid"]),
        )]);

        let (group, binding) =
            resolve_event_consumer_binding(&bindings, "events.v1.Billing.Paid", None)
                .expect("binding resolves");

        assert_eq!(group, "projection");
        assert_eq!(binding.consumer_name, "consumer");
    }

    #[test]
    fn core_bootstrap_maps_event_consumer_concurrency() {
        let mut resources = binding().resource_bindings();
        resources
            .event_consumers
            .get_mut("projection")
            .expect("projection event consumer binding")
            .concurrency = 4;

        assert_eq!(resources.event_consumers["projection"].concurrency, 4);
    }

    #[test]
    fn durable_event_listener_concurrency_enforces_group_agreement() {
        assert!(validate_event_listener_concurrency("projection", 4, Some(4)).is_ok());
        assert!(matches!(
            validate_event_listener_concurrency("projection", 2, Some(4)),
            Err(ServiceRuntimeError::EventListenerConcurrencyMismatch {
                group,
                existing: 4,
                requested: 2
            }) if group == "projection"
        ));
        assert!(matches!(
            validate_event_listener_concurrency("projection", 0, None),
            Err(ServiceRuntimeError::InvalidEventListenerConcurrency {
                group,
                concurrency: 0
            }) if group == "projection"
        ));
    }

    #[test]
    fn resolve_event_consumer_binding_rejects_invalid_group_selection() {
        let bindings = BTreeMap::from([(
            "projection".to_string(),
            event_consumer_binding(&["events.v1.Billing.Paid"]),
        )]);

        assert!(matches!(
            resolve_event_consumer_binding(&bindings, "events.v1.Missing", None),
            Err(ServiceRuntimeError::MissingEventConsumerGroup { subject })
                if subject == "events.v1.Missing"
        ));
        assert!(matches!(
            resolve_event_consumer_binding(
                &bindings,
                "events.v1.Billing.Paid",
                Some("missing"),
            ),
            Err(ServiceRuntimeError::EventConsumerGroupNotFound { group })
                if group == "missing"
        ));
        assert!(matches!(
            resolve_event_consumer_binding(
                &bindings,
                "events.v1.Other",
                Some("projection"),
            ),
            Err(ServiceRuntimeError::EventConsumerGroupSubjectMismatch { group, subject })
                if group == "projection" && subject == "events.v1.Other"
        ));
    }

    #[test]
    fn resolve_event_consumer_binding_requires_group_for_ambiguous_match() {
        let bindings = BTreeMap::from([
            (
                "first".to_string(),
                event_consumer_binding(&["events.v1.Billing.Paid"]),
            ),
            (
                "second".to_string(),
                event_consumer_binding(&["events.v1.Billing.Paid"]),
            ),
        ]);

        assert!(matches!(
            resolve_event_consumer_binding(
                &bindings,
                "events.v1.Billing.Paid",
                None,
            ),
            Err(ServiceRuntimeError::AmbiguousEventConsumerGroup { subject, groups })
                if subject == "events.v1.Billing.Paid"
                    && groups == vec!["first".to_string(), "second".to_string()]
        ));
    }

    #[test]
    fn is_missing_durable_event_consumer_error_matches_only_missing_consumer_requests() {
        assert!(is_missing_durable_event_consumer_error(
            &TrellisClientError::NatsRequest("consumer not found".to_string())
        ));
        assert!(is_missing_durable_event_consumer_error(
            &TrellisClientError::NatsRequest("Consumer does not exist".to_string())
        ));
        assert!(is_missing_durable_event_consumer_error(
            &TrellisClientError::NatsRequest("no consumer available".to_string())
        ));
        assert!(!is_missing_durable_event_consumer_error(
            &TrellisClientError::NatsRequest("permissions violation".to_string())
        ));
        assert!(!is_missing_durable_event_consumer_error(
            &TrellisClientError::Timeout
        ));
    }

    #[tokio::test]
    async fn a_loop_whose_consumer_lookup_failed_never_counts_as_attached() {
        let drain = EventDrain::default();
        let found = drain.attaching();
        let removed = drain.attaching();
        let failed = drain.attaching();
        drop(found);
        drop(removed);
        failed.failed();
        // The service would serve once this resolves: it must not, as one
        // loop's consumers were never found.
        let serving = tokio::time::timeout(Duration::from_millis(100), drain.attached()).await;
        assert!(serving.is_err());

        let drain = EventDrain::default();
        let found = drain.attaching();
        let removed = drain.attaching();
        drop(found);
        drop(removed);
        tokio::time::timeout(Duration::from_secs(1), drain.attached())
            .await
            .expect("every loop attached or was removed");
    }

    #[test]
    fn deleting_an_opened_original_consumer_is_fatal() {
        let deleted = TrellisClientError::NatsRequest("consumer not found".to_string());

        assert!(missing_durable_event_consumer_is_retryable(
            &deleted, false, false
        ));
        assert!(!missing_durable_event_consumer_is_retryable(
            &deleted, false, true
        ));
        assert!(missing_durable_event_consumer_is_retryable(
            &deleted, true, true
        ));
    }

    #[test]
    fn durable_event_progress_interval_has_one_millisecond_minimum() {
        assert_eq!(
            durable_event_progress_interval(Duration::from_millis(1)),
            Duration::from_millis(1)
        );
        assert_eq!(
            durable_event_progress_interval(Duration::from_millis(2)),
            Duration::from_millis(1)
        );
        assert_eq!(
            durable_event_progress_interval(Duration::from_millis(6)),
            Duration::from_millis(2)
        );
    }
}
