use std::future::Future;
use std::marker::PhantomData;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use trellis_protocol::SessionBinding;

use bytes::Bytes;
use futures_util::future::BoxFuture;
use futures_util::stream::{self, BoxStream};
use futures_util::{Stream, StreamExt};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::Value;
use time::format_description::well_known::Rfc3339;
use time::OffsetDateTime;
use tokio::sync::{oneshot, watch, Mutex};
use trellis_protocol::{ApiSurfaceKind, PermissionAction};

use super::{
    operation_invocation_digest, DurableOperationRecord, DurableOperationSignal, FileTransferInfo,
    KvOperationRepository, OperationRepository, RequestContext, RequestValidator,
    RevisionedOperationRecord, ServerError, UploadTransferGrant, UploadTransferGrantPlan,
    UploadTransferSession,
};

use super::resources::backend::BoundStoreResourceClient;
use super::resources::StoreResourceClient;

pub use trellis_protocol::operation_record::{
    OperationError, OperationSnapshot, OperationState, OperationTransferProgress,
};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
#[doc = concat!("Public Trellis data type `", stringify!(OperationRefData), "`.")]
pub struct OperationRefData {
    #[doc = concat!("The `", stringify!(id), "` value.")]
    pub id: String,
    #[doc = concat!("The `", stringify!(service), "` value.")]
    pub service: String,
    #[doc = concat!("The `", stringify!(operation), "` value.")]
    pub operation: String,
    /// Deployment retained in the durable operation record for owner-directed controls.
    pub deployment_id: String,
}

/// A typed operation failure payload that can be serialized into the operation snapshot.
pub trait OperationFailureLike: Send + 'static {
    /// The wire error type discriminator (e.g. "NotFoundError").
    fn error_type(&self) -> &str;
    /// Human-facing error message.
    fn message(&self) -> String;
    /// Additional structured fields for the error payload.
    fn fields(&self) -> serde_json::Map<String, Value>;
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
#[doc = concat!("Public Trellis data type `", stringify!(OperationFailure), "`.")]
pub struct OperationFailure {
    #[doc = concat!("The `", stringify!(message), "` value.")]
    pub message: String,
}

impl OperationFailureLike for OperationFailure {
    fn error_type(&self) -> &str {
        "OperationFailure"
    }
    fn message(&self) -> String {
        self.message.clone()
    }
    fn fields(&self) -> serde_json::Map<String, Value> {
        serde_json::Map::new()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
#[doc(hidden)]
pub struct AcceptedOperation<TProgress = Value, TOutput = Value> {
    #[doc = concat!("The `", stringify!(kind), "` value.")]
    pub kind: String,
    #[serde(rename = "ref")]
    #[doc = concat!("The `", stringify!(operation_ref), "` value.")]
    pub operation_ref: OperationRefData,
    #[doc = concat!("The `", stringify!(snapshot), "` value.")]
    pub snapshot: OperationSnapshot<TProgress, TOutput>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[doc = concat!("The `", stringify!(transfer), "` value.")]
    pub transfer: Option<UploadTransferGrant>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
#[doc(hidden)]
pub struct OperationSnapshotFrame<TProgress = Value, TOutput = Value> {
    #[doc = concat!("The `", stringify!(kind), "` value.")]
    pub kind: String,
    #[doc = concat!("The `", stringify!(snapshot), "` value.")]
    pub snapshot: OperationSnapshot<TProgress, TOutput>,
}

/// Signal accepted for delivery to an operation provider.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
#[doc = concat!("Public Trellis data type `", stringify!(OperationSignal), "`.")]
pub struct OperationSignal {
    #[doc = concat!("The `", stringify!(operation_id), "` value.")]
    pub operation_id: String,
    #[doc = concat!("The `", stringify!(signal), "` value.")]
    pub signal: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[doc = concat!("The `", stringify!(input), "` value.")]
    pub input: Option<Value>,
    #[doc = concat!("The `", stringify!(signal_sequence), "` value.")]
    pub signal_sequence: u64,
    #[doc = concat!("The `", stringify!(accepted_at), "` value.")]
    pub accepted_at: String,
}

/// Acknowledgement frame returned to callers after a signal is accepted.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct OperationSignalAccepted<TProgress = Value, TOutput = Value> {
    #[doc = concat!("The `", stringify!(kind), "` value.")]
    pub kind: String,
    #[doc = concat!("The `", stringify!(operation_id), "` value.")]
    pub operation_id: String,
    #[doc = concat!("The `", stringify!(signal), "` value.")]
    pub signal: String,
    #[doc = concat!("The `", stringify!(signal_sequence), "` value.")]
    pub signal_sequence: u64,
    #[doc = concat!("The `", stringify!(accepted_at), "` value.")]
    pub accepted_at: String,
    #[doc = concat!("The `", stringify!(snapshot), "` value.")]
    pub snapshot: OperationSnapshot<TProgress, TOutput>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
#[doc = concat!("Public Trellis data type `", stringify!(OperationControlRequest), "`.")]
pub struct OperationControlRequest {
    #[doc = concat!("The `", stringify!(action), "` value.")]
    pub action: String,
    #[doc = concat!("The `", stringify!(operation_id), "` value.")]
    pub operation_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[doc = concat!("The `", stringify!(signal), "` value.")]
    pub signal: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[doc = concat!("The `", stringify!(input), "` value.")]
    pub input: Option<Value>,
    /// Whether this watch request opts in to live-only updates.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[doc = concat!("The `", stringify!(include_updates), "` value.")]
    pub include_updates: Option<bool>,
}

/// One item in an opt-in operation stream that includes live updates.
#[derive(Debug, Clone, PartialEq)]
pub enum OperationLiveEvent<TProgress = Value, TUpdate = Value, TOutput = Value> {
    /// Durable lifecycle snapshot.
    Snapshot(OperationSnapshot<TProgress, TOutput>),
    /// Live-only update that never mutates the durable snapshot.
    Update(crate::client::OperationUpdateEvent<TUpdate>),
}

#[doc(hidden)]
pub trait OperationDescriptor {
    type Input: Serialize + DeserializeOwned + Send + 'static;
    type Progress: Serialize + Send + 'static;
    type Output: Serialize + Send + 'static;
    type Update: Serialize + DeserializeOwned + Send + 'static;
    type UpdateEvidence: crate::client::OperationUpdateEvidence;
    type Error: OperationFailureLike + Send + 'static;

    const API_ID: &'static str;
    const KEY: &'static str;
    const SUBJECT: &'static str;
    const CALLER_CAPABILITIES: &'static [&'static str] = &[];
    const OBSERVE_CAPABILITIES: &'static [&'static str] = Self::CALLER_CAPABILITIES;
    const CANCEL_CAPABILITIES: &'static [&'static str] = &[];
    const CONTROL_CAPABILITIES: &'static [&'static str] = &[];
    const CANCELABLE: bool;
    const UPLOAD: bool = false;
    /// Upload bytes stream directly to the running handler; not replayable.
    const STREAM: bool = false;
    const ERRORS: &'static [&'static str] = &[];
    const INPUT_SCHEMA_JSON: &'static str;
    const PROGRESS_SCHEMA_JSON: Option<&'static str>;
    const OUTPUT_SCHEMA_JSON: &'static str;
    const UPDATE_SCHEMA_JSON: Option<&'static str>;
    const SIGNAL_INPUT_SCHEMAS_JSON: &'static str;
}

impl<D> OperationDescriptor for D
where
    D: crate::client::OperationDescriptor,
    D::Input: DeserializeOwned + Send + 'static,
    D::Progress: Serialize + Send + 'static,
    D::Output: Serialize + Send + 'static,
    D::Error: OperationFailureLike,
{
    type Input = D::Input;
    type Progress = D::Progress;
    type Output = D::Output;
    type Update = D::Update;
    type UpdateEvidence = D::UpdateEvidence;
    type Error = D::Error;

    const API_ID: &'static str = D::API_ID;
    const KEY: &'static str = D::KEY;
    const SUBJECT: &'static str = D::SUBJECT;
    const CALLER_CAPABILITIES: &'static [&'static str] = D::CALLER_CAPABILITIES;
    const OBSERVE_CAPABILITIES: &'static [&'static str] = D::OBSERVE_CAPABILITIES;
    const CANCEL_CAPABILITIES: &'static [&'static str] = D::CANCEL_CAPABILITIES;
    const CONTROL_CAPABILITIES: &'static [&'static str] = D::CONTROL_CAPABILITIES;
    const CANCELABLE: bool = D::CANCELABLE;
    const UPLOAD: bool = <D as crate::client::OperationDescriptor>::UPLOAD;
    const STREAM: bool = <D as crate::client::OperationDescriptor>::STREAM;
    const ERRORS: &'static [&'static str] = D::ERRORS;
    const INPUT_SCHEMA_JSON: &'static str = D::INPUT_SCHEMA_JSON;
    const PROGRESS_SCHEMA_JSON: Option<&'static str> = D::PROGRESS_SCHEMA_JSON;
    const OUTPUT_SCHEMA_JSON: &'static str = D::OUTPUT_SCHEMA_JSON;
    const UPDATE_SCHEMA_JSON: Option<&'static str> = D::UPDATE_SCHEMA_JSON;
    const SIGNAL_INPUT_SCHEMAS_JSON: &'static str = D::SIGNAL_INPUT_SCHEMAS_JSON;
}

type AcceptedOperationFuture<D> = BoxFuture<
    'static,
    Result<
        AcceptedOperation<<D as OperationDescriptor>::Progress, <D as OperationDescriptor>::Output>,
        ServerError,
    >,
>;
type OperationSnapshotFuture<D> = BoxFuture<
    'static,
    Result<
        OperationSnapshot<<D as OperationDescriptor>::Progress, <D as OperationDescriptor>::Output>,
        ServerError,
    >,
>;
/// Stream returned by operation providers for snapshots and live updates.
pub type OperationLiveWatch<TProgress, TUpdate, TOutput> = Pin<
    Box<
        dyn Stream<Item = Result<OperationLiveEvent<TProgress, TUpdate, TOutput>, ServerError>>
            + Send,
    >,
>;
type OperationSignalFuture<D> = BoxFuture<
    'static,
    Result<
        OperationSignalAccepted<
            <D as OperationDescriptor>::Progress,
            <D as OperationDescriptor>::Output,
        >,
        ServerError,
    >,
>;

/// Descriptor-backed operation handler registered by owning services.
pub(crate) trait ServiceOperationProvider<D>: Send + Sync + 'static
where
    D: OperationDescriptor,
{
    /// Validate compiled schemas before the runtime reports serving.
    fn validate_schemas(&self) -> Result<(), ServerError> {
        Ok(())
    }

    /// Dispatch one recovery sweep over persisted non-terminal invocations.
    fn recover_records(
        &self,
        _support: SupportTransport,
        _records: Arc<[RevisionedOperationRecord]>,
    ) {
    }
    /// Start a new operation instance from the decoded input.
    fn start(&self, context: RequestContext, input: D::Input) -> AcceptedOperationFuture<D>;

    /// Start or replay one caller-selected idempotent invocation id.
    fn start_invocation(
        &self,
        context: RequestContext,
        _invocation_id: String,
        input: D::Input,
        cancelled_admission: Option<Bytes>,
    ) -> AcceptedOperationFuture<D> {
        if cancelled_admission.is_some() {
            return Box::pin(async {
                Err(ServerError::Internal(
                    "cancelled admission is unsupported".to_owned(),
                ))
            });
        }
        self.start(context, input)
    }

    /// Return the current snapshot for an operation id.
    fn get(&self, context: RequestContext, operation_id: String) -> OperationSnapshotFuture<D>;

    /// Wait until the operation reaches a terminal snapshot.
    fn wait(&self, context: RequestContext, operation_id: String) -> OperationSnapshotFuture<D>;

    /// Stream operation snapshots and optional live updates.
    ///
    /// The default preserves one-shot wait behavior for providers without a live stream.
    fn watch(
        &self,
        context: RequestContext,
        operation_id: String,
    ) -> OperationLiveWatch<D::Progress, D::Update, D::Output> {
        Box::pin(
            futures_util::stream::once(self.wait(context, operation_id))
                .map(|snapshot| snapshot.map(OperationLiveEvent::Snapshot)),
        )
    }

    /// Request cancellation and acknowledge its durable snapshot; callers wait for cleanup.
    fn cancel(
        &self,
        _context: RequestContext,
        _operation_id: String,
    ) -> OperationSnapshotFuture<D> {
        Box::pin(async {
            Err(ServerError::InvalidOperationControlAction {
                subject: D::SUBJECT.to_owned(),
                action: "cancel".to_owned(),
            })
        })
    }

    /// Apply a named operation signal.
    ///
    /// Providers without signal support return `InvalidOperationControlAction`.
    fn signal(
        &self,
        _context: RequestContext,
        _operation_id: String,
        _signal: String,
        _input: Option<Value>,
    ) -> OperationSignalFuture<D> {
        Box::pin(async {
            Err(ServerError::InvalidOperationControlAction {
                subject: D::SUBJECT.to_owned(),
                action: "signal".to_owned(),
            })
        })
    }
}

/// Generation-following transport for operation execution support traffic.
///
/// A service provider's accepted executions and control/observe calls pin the
/// exact generation that accepted them.
#[derive(Clone)]
pub(crate) struct OperationTransport {
    manager: crate::client::TransportGenerationManager,
    timeout_ms: u64,
}

impl OperationTransport {
    /// A generation-following transport for one connected service.
    pub(crate) fn managed(
        manager: crate::client::TransportGenerationManager,
        timeout_ms: u64,
    ) -> Self {
        Self {
            manager,
            timeout_ms,
        }
    }

    /// A current-generation support connection for framework recovery.
    pub(crate) async fn current(&self) -> Result<SupportTransport, ServerError> {
        let lease = self
            .manager
            .acquire_for(
                &[],
                &[],
                std::time::Instant::now() + std::time::Duration::from_millis(self.timeout_ms),
            )
            .await
            .map_err(|error| ServerError::Internal(error.to_string()))?;
        Ok(SupportTransport {
            nats: lease.nats().clone(),
            lease: Some(lease),
        })
    }
}

/// One resolved support connection and the lease that pins it, when managed.
#[derive(Clone)]
pub(crate) struct SupportTransport {
    nats: async_nats::Client,
    lease: Option<crate::client::TransportLease>,
}

impl SupportTransport {
    /// The accepting generation's support connection for one request.
    ///
    /// The request must carry the generation that accepted it: routing its
    /// physical exchange to a different generation would violate the
    /// accepted-execution pin.
    fn accepting(context: &RequestContext) -> Result<SupportTransport, ServerError> {
        match context.transport.lease() {
            Some(lease) => Ok(SupportTransport {
                nats: lease.nats().clone(),
                lease: Some(lease.clone()),
            }),
            None => Err(ServerError::Internal(
                "operation request is missing its accepting transport generation".to_owned(),
            )),
        }
    }
}

/// One registered operation handler's slice of a deployment recovery sweep.
pub(crate) type OperationRecoveryCallback =
    Arc<dyn Fn(SupportTransport, Arc<[RevisionedOperationRecord]>) + Send + Sync>;

/// Poll non-terminal operations once per interval across all registered
/// operation handlers until the runtime stops or its logical transport closes.
pub(crate) async fn run_operation_recovery(
    repository: KvOperationRepository,
    transport: OperationTransport,
    manager: crate::client::TransportGenerationManager,
    handlers: Vec<OperationRecoveryCallback>,
    initial_records: Vec<RevisionedOperationRecord>,
    mut stop: watch::Receiver<bool>,
) {
    const RECOVERY_SCAN_INTERVAL: std::time::Duration = std::time::Duration::from_secs(10);
    let mut records = Some(initial_records);
    let mut backoff = crate::retry::Backoff::default();
    let mut log_limit = crate::retry::LogLimit::default();

    loop {
        if *stop.borrow() || manager.terminal().is_some() {
            return;
        }
        let support = tokio::select! {
            biased;
            _ = stop.wait_for(|stopped| *stopped) => return,
            _ = manager.wait_terminal() => return,
            result = transport.current() => result,
        };
        let support = match support {
            Ok(support) => support,
            Err(error) => {
                let delay = backoff.failed();
                if let Some(suppressed) = log_limit.admit() {
                    tracing::warn!(
                        %error,
                        suppressed,
                        retry_ms = delay.as_millis() as u64,
                        "operation recovery transport unavailable",
                    );
                }
                tokio::select! {
                    biased;
                    _ = stop.wait_for(|stopped| *stopped) => return,
                    cause = manager.pace_or_terminal(delay) => {
                        if cause.is_some() {
                            return;
                        }
                    }
                }
                continue;
            }
        };

        let batch = if let Some(initial) = records.take() {
            initial
        } else {
            let listed = tokio::select! {
                biased;
                _ = stop.wait_for(|stopped| *stopped) => return,
                _ = manager.wait_terminal() => return,
                result = repository.list_nonterminal() => result,
            };
            match listed {
                Ok(batch) => batch,
                Err(error) => {
                    drop(support);
                    let delay = backoff.failed();
                    if let Some(suppressed) = log_limit.admit() {
                        tracing::warn!(
                            %error,
                            suppressed,
                            retry_ms = delay.as_millis() as u64,
                            "operation survivor discovery failed",
                        );
                    }
                    tokio::select! {
                        biased;
                        _ = stop.wait_for(|stopped| *stopped) => return,
                        cause = manager.pace_or_terminal(delay) => {
                            if cause.is_some() {
                                return;
                            }
                        }
                    }
                    continue;
                }
            }
        };

        backoff.succeeded();
        if log_limit.recovered() {
            tracing::info!("operation recovery resumed");
        }
        if !batch.is_empty() {
            let shared: Arc<[RevisionedOperationRecord]> = batch.into();
            for recover in &handlers {
                recover(support.clone(), Arc::clone(&shared));
            }
        }
        drop(support);

        tokio::select! {
            biased;
            _ = stop.wait_for(|stopped| *stopped) => return,
            cause = manager.pace_or_terminal(RECOVERY_SCAN_INTERVAL) => {
                if cause.is_some() {
                    return;
                }
            }
        }
    }
}

pub(crate) struct RuntimeOperationProvider<D: OperationDescriptor, F, V> {
    service: String,
    provider_participant_id: String,
    deployment_id: String,
    executor_id: String,
    connection_id: String,
    repository: KvOperationRepository,
    mutation_gate: Arc<Mutex<()>>,
    active: ActiveExecutions<D>,
    next_update_sequence: Arc<AtomicU64>,
    schemas: Arc<super::schema_validation::PreparedOperationSchemas>,
    handler: Arc<F>,
    transport: OperationTransport,
    service_session_key: String,
    staging: BoundStoreResourceClient,
    validator: V,
    publisher: Option<Arc<crate::client::TrellisClient>>,
    _descriptor: PhantomData<fn() -> D>,
}

#[doc(hidden)]
pub struct OperationHandlerRuntime<V> {
    pub service: String,
    pub deployment_id: String,
    pub executor_id: String,
    pub connection_id: String,
    pub repository: KvOperationRepository,
    pub transport: OperationTransport,
    pub service_session_key: String,
    pub staging: BoundStoreResourceClient,
    pub validator: V,
}

mod control;
use control::ActiveExecutions;
mod provider;
mod service_provider;
#[cfg(test)]
mod tests;

pub use control::{
    control_subject, OperationCancellation, OperationCancellationReason, OperationControl,
    OperationRegistration,
};
