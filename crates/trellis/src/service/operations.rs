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

impl<D, F, V> RuntimeOperationProvider<D, F, V>
where
    D: OperationDescriptor + 'static,
{
    pub(crate) fn new_authenticated(
        runtime: OperationHandlerRuntime<V>,
        handler: F,
        provider_participant_id: String,
        publisher: Option<Arc<crate::client::TrellisClient>>,
    ) -> Self {
        Self {
            service: runtime.service,
            provider_participant_id,
            deployment_id: runtime.deployment_id,
            executor_id: runtime.executor_id,
            connection_id: runtime.connection_id,
            repository: runtime.repository,
            mutation_gate: Arc::new(Mutex::new(())),
            active: Arc::default(),
            next_update_sequence: Arc::new(AtomicU64::new(1)),
            schemas: Arc::new(super::schema_validation::PreparedOperationSchemas::new::<D>()),
            handler: Arc::new(handler),
            transport: runtime.transport,
            service_session_key: runtime.service_session_key,
            staging: runtime.staging,
            validator: runtime.validator,
            publisher,
            _descriptor: PhantomData,
        }
    }

    /// This provider's owner-side controls.
    pub(crate) fn registration(&self) -> OperationRegistration<D> {
        let action = D::KEY
            .split_once(":operation:")
            .expect("generated canonical Operation identity")
            .1;
        let base = trellis_protocol::derive_bound_operation_subject(
            D::API_ID,
            &self.deployment_id,
            action,
        )
        .expect("generated operation metadata must form a valid owner subject");
        OperationRegistration {
            active: Arc::clone(&self.active),
            repository: self.repository.clone(),
            transport: self.transport.clone(),
            deployment_id: self.deployment_id.clone(),
            connection_id: self.connection_id.clone(),
            reconcile_prefix: format!("{base}.reconcile"),
        }
    }

    fn authorize_record(
        deployment_id: &str,
        context: &RequestContext,
        record: &DurableOperationRecord,
        action: PermissionAction,
    ) -> Result<(), ServerError> {
        let caller = context
            .caller
            .as_ref()
            .ok_or_else(|| ServerError::RequestDenied {
                subject: context.subject.clone(),
                session_key: context.session_key.clone().unwrap_or_default(),
            })?;
        let name = D::KEY
            .split_once(":operation:")
            .expect("generated canonical Operation identity")
            .1;
        let permission_matches = context
            .required_permission
            .as_ref()
            .is_some_and(|permission| {
                permission.api == D::API_ID
                    && permission.surface == ApiSurfaceKind::Operation
                    && permission.name == name
                    && permission.action == action
            });
        if record.api_id == D::API_ID
            && record.operation == D::KEY
            && record.deployment_id == deployment_id
            && !record.creator_principal_id.is_empty()
            && caller.principal_id == record.creator_principal_id
            && caller.binding == record.creator_binding
            && permission_matches
        {
            Ok(())
        } else {
            Err(ServerError::RequestDenied {
                subject: context.subject.clone(),
                session_key: caller.session_public_key.clone(),
            })
        }
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "resumption restores one runtime-owned handle"
    )]
    async fn resume<Fut>(
        service: String,
        deployment_id: String,
        fence: OwnerFence,
        repository: KvOperationRepository,
        mutation_gate: Arc<Mutex<()>>,
        active: ActiveExecutions<D>,
        handler: Arc<F>,
        support: SupportTransport,
        staging: BoundStoreResourceClient,
        publisher: Option<Arc<crate::client::TrellisClient>>,
        update_subject: String,
        next_update_sequence: Arc<AtomicU64>,
        schemas: Arc<super::schema_validation::PreparedOperationSchemas>,
        claimed: super::RevisionedOperationRecord,
        upload_stream: Option<super::transfer::OperationUploadStream>,
    ) -> Result<(), ServerError>
    where
        D::Input: DeserializeOwned,
        D::Progress: DeserializeOwned,
        D::Output: DeserializeOwned,
        F: Fn(RequestContext, D::Input, OperationControl<D>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), ServerError>> + Send + 'static,
    {
        schemas.get()?;
        let claimed = admit_operation_execution::<D>(
            &repository,
            &mutation_gate,
            &fence,
            &deployment_id,
            &claimed.record.invocation_id,
        )
        .await?
        .ok_or_else(|| ServerError::Internal("operation owner fence is stale".to_owned()))?;
        let mut cancellation = repository.watch(&claimed.record.invocation_id).await?;
        let input = serde_json::from_value(claimed.record.input.clone())?;
        let route = crate::telemetry::instruments::route_token(
            crate::telemetry::instruments::RouteFamily::Operation,
            &format!("{}:{}", D::API_ID, D::KEY),
        );
        tokio::spawn(async move {
            // Final entry admission after asynchronous setup: the captured fence,
            // identity, lease, and nonterminal state must still hold immediately
            // before user code runs. The mutation gate only fences this check.
            let admitted = admit_operation_execution::<D>(
                &repository,
                &mutation_gate,
                &fence,
                &deployment_id,
                &claimed.record.invocation_id,
            )
            .await
            .ok()
            .flatten();
            let Some(admitted) = admitted else {
                return;
            };
            let operation_id = claimed.record.invocation_id.clone();
            let cancellation_requested = admitted.record.cancellation_requested;
            // One telemetry-only terminal witness for this acquired execution.
            let witness = Arc::new(TerminalWitness::default());
            let (cancel_sender, cancel_receiver) = tokio::sync::watch::channel(
                cancellation_requested.then_some(OperationCancellationReason::Requested),
            );
            let deferred = Arc::new(AtomicBool::new(false));
            let operation_ref = OperationRefData {
                id: operation_id.clone(),
                deployment_id: claimed.record.deployment_id.clone(),
                service,
                operation: D::KEY.to_owned(),
            };
            // Every handle to this execution shares its fence, witness and
            // cancellation; only the first entry gets the live upload.
            let make_control: Arc<dyn Fn() -> OperationControl<D> + Send + Sync> = {
                let durable = DurableOperationControl {
                    repository: repository.clone(),
                    fence: fence.clone(),
                    mutation_gate: Arc::clone(&mutation_gate),
                    witness: Arc::clone(&witness),
                };
                let support = support.clone();
                let deferred = Arc::clone(&deferred);
                let cancel_receiver = cancel_receiver.clone();
                Arc::new(move || OperationControl {
                    operation_ref: operation_ref.clone(),
                    durable: durable.clone(),
                    nats: support.nats.clone(),
                    _lease: support.lease.clone(),
                    staging: staging.clone(),
                    publisher: publisher.clone(),
                    update_subject: update_subject.clone(),
                    next_update_sequence: Arc::clone(&next_update_sequence),
                    schemas: Arc::clone(&schemas),
                    cancellation: OperationCancellation {
                        receiver: cancel_receiver.clone(),
                    },
                    upload_stream: std::sync::Mutex::new(None),
                    deferred: Arc::clone(&deferred),
                    _descriptor: PhantomData,
                })
            };
            let (reentry_sender, mut reentries) = tokio::sync::mpsc::unbounded_channel();
            let _registered = ActiveExecutionGuard::register(
                &active,
                &operation_id,
                fence.owner_epoch,
                ActiveExecution {
                    owner_epoch: fence.owner_epoch,
                    control: Arc::clone(&make_control),
                    reentry: reentry_sender,
                },
            );
            let run_handler = |record: &DurableOperationRecord, input: D::Input, upload| {
                let control = make_control();
                if let Some(upload) = upload {
                    *control
                        .upload_stream
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(upload);
                }
                deferred.store(false, Ordering::SeqCst);
                let context = RequestContext {
                    resuming: record.owner_epoch > 1,
                    operation_progress: record.snapshot.progress.clone(),
                    session_key: Some(record.caller_session_key.clone()),
                    caller: record.caller.clone(),
                    ..RequestContext::default()
                };
                // A panic in the handler fails this execution like an error
                // would, so the caller gets its reference and the provider
                // goes on.
                let handler = Arc::clone(&handler);
                Box::pin(async move {
                    super::request_loop::catch_handler_panic(async move {
                        handler(context, input, control).await
                    })
                    .await
                    .unwrap_or_else(|panic| {
                        Err(ServerError::Internal(format!(
                            "operation handler panicked: {panic}"
                        )))
                    })
                })
            };
            // One acquired execution observation; it ends with the attempt's
            // lifecycle disposition and never creates a lifetime-long span.
            let observation = crate::telemetry::lifecycle::Observation::start_counted(
                crate::telemetry::instruments::DurationFamily::OperationExecution,
                crate::telemetry::instruments::UpDownFamily::OperationActive,
                vec![crate::telemetry::KeyValue::new("trellis.route", route)],
                "interrupted",
            );
            // A short execution-start span roots locally and links back to the
            // operation's creation carrier when one was retained.
            let start_span = tracing::info_span!(
                "trellis.operation.execute.start",
                "trellis.route" = route,
                "trellis.outcome" = tracing::field::Empty,
            );
            if let Some(carrier) = admitted.record.telemetry.as_ref() {
                crate::telemetry::propagation::link_span_to_carrier(
                    &start_span,
                    &carrier.traceparent,
                    carrier.tracestate.as_deref(),
                );
            }
            start_span.record("trellis.outcome", "admitted");
            // The short execution-start span closes here; stream lifetime is
            // not attributed to it.
            drop(start_span);
            let mut heartbeat = tokio::time::interval(std::time::Duration::from_secs(10));
            heartbeat.tick().await;
            let mut execution = Some(run_handler(&admitted.record, input, upload_stream));
            // Reconciliations answered when the current entry returns, and those
            // that arrived during it and need another.
            let mut answering: Vec<oneshot::Sender<Result<(), String>>> = Vec::new();
            let mut waiting: Vec<oneshot::Sender<Result<(), String>>> = Vec::new();
            let mut renewal_due = false;
            let mut cancellation_started = cancellation_requested.then(std::time::Instant::now);
            let outcome = loop {
                tokio::select! {
                    Some(result) = futures_util::future::OptionFuture::from(execution.as_mut()) => {
                        execution = None;
                        let current = repository
                            .get(&operation_id)
                            .await
                            .ok()
                            .flatten();
                        let cancellation_requested = current
                            .as_ref()
                            .is_some_and(|current| current.record.cancellation_requested);
                        // A deferring handler keeps ownership: the lease stays
                        // renewed until `control` writes a terminal state or a
                        // reconciliation enters the handler again.
                        if result.is_ok()
                            && deferred.load(Ordering::SeqCst)
                            && witness.get().is_none()
                            && !cancellation_requested
                        {
                            for answer in answering.drain(..) {
                                let _ = answer.send(Ok(()));
                            }
                            if !waiting.is_empty() {
                                let Some(current) = current else {
                                    break "error";
                                };
                                let stored = current.record.input.clone();
                                let Ok(input) = serde_json::from_value(stored) else {
                                    break "error";
                                };
                                answering.append(&mut waiting);
                                execution = Some(run_handler(&current.record, input, None));
                            }
                            continue;
                        }
                        // Telemetry attributes the durable result of the final
                        // fenced mutation, never the handler's return value: a
                        // handler that returns Ok(()) without a committed
                        // terminal snapshot is not a completed operation.
                        let mut durable = if cancellation_requested {
                            if let Err(error) = &result {
                                tracing::error!(%error, "operation cancellation cleanup failed; intent retained for recovery");
                                witness.get().unwrap_or("interrupted")
                            } else {
                                match finalize_cancellation::<D>(
                                    &repository,
                                    &fence,
                                    &mutation_gate,
                                    &operation_id,
                                    Some(&witness),
                                )
                                .await
                                {
                                    Ok(_) => witness.get().unwrap_or("interrupted"),
                                    Err(error) => {
                                        tracing::warn!(%error, "operation cancellation persistence failed");
                                        "error"
                                    }
                                }
                            }
                        } else if let Err(error) = &result {
                            // The caller gets these IDs instead of the failure text.
                            let error_id = super::request_loop::error_id();
                            let trace_id = admitted.record.telemetry.as_ref().and_then(|carrier| {
                                super::request_loop::trace_id_from_traceparent(&carrier.traceparent)
                                    .map(str::to_owned)
                            });
                            let record = &admitted.record;
                            let caller_session = record
                                .caller
                                .as_ref()
                                .map(|caller| caller.authorization_session_id.as_str());
                            tracing::error!(
                                error_id = %error_id,
                                operation_id = %operation_id,
                                trace_id = trace_id.as_deref(),
                                route = %record.operation,
                                api = %record.api_id,
                                caller_principal = %record.creator_principal_id,
                                caller_session,
                                error_type = "OperationHandlerError",
                                %error,
                                "operation failed",
                            );
                            let mut fields = serde_json::Map::new();
                            fields.insert("id".to_owned(), Value::String(error_id));
                            if let Some(trace_id) = trace_id {
                                fields.insert("traceId".to_owned(), Value::String(trace_id));
                            }
                            match durable_snapshot_update::<D>(
                                &repository,
                                &fence,
                                &mutation_gate,
                                &operation_id,
                                SnapshotUpdate {
                                    state: OperationState::Failed,
                                    progress: None,
                                    output: None,
                                    error: Some(OperationError {
                                        error_type: "OperationHandlerError".to_owned(),
                                        message: "An unexpected error has occurred".to_owned(),
                                        fields: Box::new(fields),
                                    }),
                                    cancellation_requested: false,
                                },
                                Some(&witness),
                            )
                            .await
                            {
                                Ok(_) => witness.get().unwrap_or("interrupted"),
                                Err(error) => {
                                    tracing::warn!(%error, "operation failure persistence failed");
                                    "error"
                                }
                            }
                        } else {
                            // The handler returned success; only this
                            // execution's own confirmed terminal persistence
                            // makes it a completed/failed/cancelled outcome.
                            witness.get().unwrap_or("interrupted")
                        };
                        // Cancellation may commit after the read above. Only a
                        // successful cleanup may finalize it under this fence;
                        // a failed handler leaves the intent for recovery.
                        if result.is_ok()
                            && witness.get().is_none()
                            && repository
                                .get(&operation_id)
                                .await
                                .ok()
                                .flatten()
                                .is_some_and(|current| current.record.cancellation_requested)
                        {
                            durable = match finalize_cancellation::<D>(
                                &repository,
                                &fence,
                                &mutation_gate,
                                &operation_id,
                                Some(&witness),
                            )
                            .await
                            {
                                Ok(_) => witness.get().unwrap_or("interrupted"),
                                Err(error) => {
                                    tracing::warn!(%error, "operation cancellation persistence failed");
                                    "error"
                                }
                            };
                        }
                        if durable == "cancelled" {
                            crate::telemetry::instruments::record_family_duration(
                    crate::telemetry::instruments::DurationFamily::OperationCancellationCleanup,
                    cancellation_started.unwrap_or_else(std::time::Instant::now).elapsed(),
                    &[crate::telemetry::KeyValue::new("trellis.route", route)],
                        );
                        }
                        break durable;
                    }
                    Some(answer) = reentries.recv() => {
                        if execution.is_some() {
                            waiting.push(answer);
                            continue;
                        }
                        let current = match repository.get(&operation_id).await {
                            Ok(Some(current)) if fence.matches(&current.record) => current,
                            Ok(_) => {
                                let _ = answer.send(Err("operation owner changed before reconciliation".to_owned()));
                                continue;
                            }
                            Err(error) => {
                                let _ = answer.send(Err(error.to_string()));
                                continue;
                            }
                        };
                        match serde_json::from_value(current.record.input.clone()) {
                            Ok(input) => {
                                answering.push(answer);
                                execution = Some(run_handler(&current.record, input, None));
                            }
                            Err(error) => {
                                let _ = answer.send(Err(error.to_string()));
                            }
                        }
                    }
                    changed = cancellation.next() => {
                        match changed {
                            Some(Ok(current)) if !fence.matches(&current.record) => {
                                // A retired fence also fails to match.
                                cancel_sender.send_replace(Some(if fence.is_retired() {
                                    OperationCancellationReason::ServiceStopping
                                } else {
                                    OperationCancellationReason::OwnershipLost
                                }));
                                if let Some(execution) = execution.take() {
                                    let _ = execution.await;
                                }
                                break if fence.is_retired() { "interrupted" } else { "lease_lost" };
                            }
                            // A deferred operation ends once `control` writes
                            // its terminal state.
                            Some(Ok(current))
                                if execution.is_none()
                                    && current.record.snapshot.state.is_terminal() =>
                            {
                                break witness.get().unwrap_or("interrupted");
                            }
                            Some(Ok(current)) if current.record.cancellation_requested => {
                                cancellation_started.get_or_insert_with(std::time::Instant::now);
                                cancel_sender
                                    .send_replace(Some(OperationCancellationReason::Requested));
                                // A deferred operation has no handler left to
                                // see this: enter it again to clean up. Its
                                // return then settles the cancellation.
                                if execution.is_none() {
                                    let stored = current.record.input.clone();
                                    let Ok(input) = serde_json::from_value(stored) else {
                                        break "error";
                                    };
                                    execution = Some(run_handler(&current.record, input, None));
                                }
                            }
                            Some(Ok(_)) => {}
                            Some(Err(error)) => {
                                cancel_sender.send_replace(Some(
                                    OperationCancellationReason::ServiceStopping,
                                ));
                                tracing::warn!(%error, "operation cancellation watch failed");
                                if let Some(execution) = execution.take() {
                                    let _ = execution.await;
                                }
                                break "error";
                            }
                            None => {
                                cancel_sender.send_replace(Some(
                                    OperationCancellationReason::ServiceStopping,
                                ));
                                if let Some(execution) = execution.take() {
                                    let _ = execution.await;
                                }
                                break "interrupted";
                            }
                        }
                    }
                    () = fence.retired() => {
                        // Authoritative state became unreadable: stop the
                        // handler and never renew or write with this fence.
                        cancel_sender
                            .send_replace(Some(OperationCancellationReason::ServiceStopping));
                        if let Some(execution) = execution.take() {
                            let _ = execution.await;
                        }
                        break "interrupted";
                    }
                    _ = heartbeat.tick(), if !renewal_due => {
                        renewal_due = true;
                    }
                    guard = mutation_gate.lock(), if renewal_due => {
                        renewal_due = false;
                        let renewed = {
                            let _guard = guard;
                            let now = now_ms();
                            repository
                                .renew(
                                    &operation_id,
                                    &fence.executor_id,
                                    fence.owner_epoch,
                                    now,
                                    now + 30_000,
                                )
                                .await
                        };
                        record_ownership_event("renew", renewed.is_ok());
                        if renewed.is_err() {
                            cancel_sender
                                .send_replace(Some(OperationCancellationReason::OwnershipLost));
                            if let Some(execution) = execution.take() {
                                let _ = execution.await;
                            }
                            break "lease_lost";
                        }
                    }
                }
            };
            // Every reconciliation waiting on this execution sees its end.
            for answer in answering.into_iter().chain(waiting) {
                let _ = answer.send(Ok(()));
            }
            observation.finish(outcome);
        });
        Ok(())
    }
}

impl<D, F, Fut, V> ServiceOperationProvider<D> for RuntimeOperationProvider<D, F, V>
where
    D: OperationDescriptor + 'static,
    D::Progress: DeserializeOwned,
    D::Output: DeserializeOwned,
    F: Fn(RequestContext, D::Input, OperationControl<D>) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<(), ServerError>> + Send + 'static,
    V: RequestValidator + Clone + 'static,
{
    fn validate_schemas(&self) -> Result<(), ServerError> {
        self.schemas.get().map(|_| ())
    }

    fn recover_records(
        &self,
        support: SupportTransport,
        records: Arc<[RevisionedOperationRecord]>,
    ) {
        for record in records.iter() {
            if record.record.deployment_id != self.deployment_id
                || record.record.api_id != D::API_ID
                || record.record.operation != D::KEY
                || record.record.creator_principal_id.is_empty()
                || record.record.caller.as_ref().is_none_or(|caller| {
                    caller.principal_id != record.record.creator_principal_id
                        || caller.binding != record.record.creator_binding
                })
                || record
                    .record
                    .lease_expires_at_ms
                    .is_some_and(|expiry| expiry > now_ms())
            {
                continue;
            }
            if D::UPLOAD && !record.record.cancellation_requested {
                let Some(upload) = record.record.transfer.as_ref().and_then(|value| {
                    serde_json::from_value::<DurableOperationUpload>(value.clone()).ok()
                }) else {
                    continue;
                };
                if upload.state == "invalid" {
                    continue;
                }
            }
            let operation_id = record.record.invocation_id.clone();
            let repository = self.repository.clone();
            let deployment_id_for_resume = self.deployment_id.clone();
            let executor_id = self.executor_id.clone();
            let connection_id = self.connection_id.clone();
            let service = self.service.clone();
            let mutation_gate = Arc::clone(&self.mutation_gate);
            let active = Arc::clone(&self.active);
            let handler = Arc::clone(&self.handler);
            let support = support.clone();
            let publisher = self.publisher.clone();
            let update_subject = operation_update_subject::<D>(&self.deployment_id, &operation_id);
            let next_update_sequence = Arc::clone(&self.next_update_sequence);
            let schemas = Arc::clone(&self.schemas);
            let staging = self.staging.clone();
            tokio::spawn(async move {
                let repository = match repository.pinned(support.lease.as_ref()).await {
                    Ok(repository) => repository,
                    Err(error) => {
                        tracing::warn!(%error, %operation_id, "operation recovery repository unavailable");
                        return;
                    }
                };
                let now = now_ms();
                let claim = repository
                    .claim_for_connection(
                        &operation_id,
                        &executor_id,
                        &connection_id,
                        now,
                        now + 30_000,
                    )
                    .await;
                record_ownership_event("claim", claim.is_ok());
                if let Ok(claimed) = claim {
                    let reconciled = async {
                        if D::STREAM && !claimed.record.cancellation_requested {
                            // Its bytes went to the lost execution.
                            let fence = OwnerFence::from(&claimed.record)?;
                            fail_interrupted_stream::<D>(
                                &repository,
                                &fence,
                                &mutation_gate,
                                &operation_id,
                            )
                            .await?;
                            return Ok(None);
                        }
                        if !D::UPLOAD || claimed.record.transfer.is_none() {
                            return Ok(Some(claimed));
                        }
                        let upload: DurableOperationUpload = serde_json::from_value(
                            claimed.record.transfer.clone().ok_or_else(|| {
                                ServerError::Internal(
                                    "operation upload staging state is missing".to_owned(),
                                )
                            })?,
                        )?;
                        if upload.state == "committed" {
                            let objects = staging.list_objects().await?;
                            let committed = objects.into_iter().any(|object| {
                                object.key == upload.staging_key
                                    && Some(object.size) == upload.size
                                    && object
                                        .digest
                                        .as_deref()
                                        .zip(upload.digest.as_deref())
                                        .is_some_and(|(digest, expected)| {
                                            super::transfer::transfer_digests_match(
                                                digest, expected,
                                            )
                                        })
                            });
                            if committed {
                                return Ok(Some(claimed));
                            }
                            return Err(ServerError::Internal(
                                "committed operation upload metadata does not match staging"
                                    .to_owned(),
                            ));
                        }
                        let fence = OwnerFence::from(&claimed.record)?;
                        settle_operation_upload(
                            &repository,
                            &fence,
                            &mutation_gate,
                            &operation_id,
                            &staging,
                            &upload.staging_key,
                        )
                        .await
                    }
                    .await;
                    let claimed = match reconciled {
                        Ok(Some(claimed)) => claimed,
                        Ok(None) => return,
                        Err(error) => {
                            tracing::error!(%error, %operation_id, "operation upload recovery failed");
                            return;
                        }
                    };
                    let fence = match OwnerFence::from(&claimed.record) {
                        Ok(fence) => fence,
                        Err(error) => {
                            tracing::error!(%error, %operation_id, "operation upload recovery fence is invalid");
                            return;
                        }
                    };
                    if let Err(error) = Self::resume(
                        service,
                        deployment_id_for_resume,
                        fence,
                        repository,
                        mutation_gate,
                        Arc::clone(&active),
                        handler,
                        support,
                        staging,
                        publisher,
                        update_subject,
                        next_update_sequence,
                        schemas,
                        claimed,
                        None,
                    )
                    .await
                    {
                        tracing::error!(%error, %operation_id, "operation recovery failed");
                    }
                }
            });
        }
    }

    fn start(&self, context: RequestContext, input: D::Input) -> AcceptedOperationFuture<D> {
        self.start_invocation(
            context,
            trellis_protocol::model::IdKind::Operation.generate(),
            input,
            None,
        )
    }

    fn start_invocation(
        &self,
        context: RequestContext,
        invocation_id: String,
        input: D::Input,
        cancelled_admission: Option<Bytes>,
    ) -> AcceptedOperationFuture<D> {
        let service = self.service.clone();
        let deployment_id = self.deployment_id.clone();
        let executor_id = self.executor_id.clone();
        let connection_id = self.connection_id.clone();
        let repository = self.repository.clone();
        let mutation_gate = Arc::clone(&self.mutation_gate);
        let active = Arc::clone(&self.active);
        let handler = Arc::clone(&self.handler);
        let publisher = self.publisher.clone();
        let service_session_key = self.service_session_key.clone();
        let staging = self.staging.clone();
        let validator = self.validator.clone();
        let next_update_sequence = Arc::clone(&self.next_update_sequence);
        let schemas = Arc::clone(&self.schemas);
        let update_subject = operation_update_subject::<D>(&deployment_id, &invocation_id);
        Box::pin(async move {
            let cancellation_requested = cancelled_admission.is_some();
            if let Some(payload) = cancelled_admission {
                if !D::CANCELABLE {
                    return Err(ServerError::Internal(
                        "operation is not cancelable".to_owned(),
                    ));
                }
                // Invoke was verified by the authenticated router. Verify Cancel
                // against the same proof and raw payload before any durable write.
                let cancel_context = RequestContext {
                    required_capabilities: Some(
                        D::CANCEL_CAPABILITIES
                            .iter()
                            .map(|capability| (*capability).to_owned())
                            .collect(),
                    ),
                    required_permission: Some(super::RoutePermission {
                        api: D::API_ID.to_owned(),
                        surface: ApiSurfaceKind::Operation,
                        name: D::KEY
                            .split_once(":operation:")
                            .expect("generated canonical Operation identity")
                            .1
                            .to_owned(),
                        action: PermissionAction::Cancel,
                        signal: None,
                    }),
                    ..context.clone()
                };
                if !validator
                    .validate(&context.subject, &payload, &cancel_context)
                    .await?
                    .allowed
                {
                    return Err(ServerError::RequestDenied {
                        subject: context.subject.clone(),
                        session_key: context.session_key.clone().unwrap_or_default(),
                    });
                }
            }
            // Accepted executions pin the exact generation that accepted the
            // start; support traffic stays on it until completion or real loss.
            let support = SupportTransport::accepting(&context)?;
            let repository = repository.pinned(support.lease.as_ref()).await?;
            let caller = context.caller.as_ref().ok_or_else(|| {
                ServerError::Internal("operation start is missing verified caller".to_owned())
            })?;
            let input_value = serde_json::to_value(&input)?;
            let digest = operation_invocation_digest(
                D::API_ID,
                D::KEY,
                &caller.principal_id,
                &caller.binding,
                &input_value,
            )?;
            let timestamp = now_timestamp();
            let upload = if D::UPLOAD && !cancellation_requested {
                Some(DurableOperationUpload {
                    // A stream stages nothing; its bytes go to the handler.
                    staging_key: if D::STREAM {
                        String::new()
                    } else {
                        format!("operation-{invocation_id}")
                    },
                    state: if D::STREAM { "streaming" } else { "pending" }.to_owned(),
                    file_info: None,
                    grant: operation_upload_grant::<D>(
                        &service,
                        &service_session_key,
                        &connection_id,
                        caller,
                        support.nats.server_info().max_payload as u64,
                        None,
                    )?,
                    size: None,
                    digest: None,
                    updated_at: None,
                    content_type: None,
                })
            } else {
                None
            };
            let created = repository
                .create(DurableOperationRecord {
                    invocation_id: invocation_id.clone(),
                    invocation_digest: digest,
                    api_id: D::API_ID.to_owned(),
                    operation: D::KEY.to_owned(),
                    deployment_id: deployment_id.clone(),
                    creator_principal_id: caller.principal_id.clone(),
                    creator_binding: caller.binding.clone(),
                    caller_session_key: caller.session_public_key.clone(),
                    caller: Some(caller.clone()),
                    input: input_value,
                    snapshot: OperationSnapshot {
                        id: Some(invocation_id.clone()),
                        service: Some(service.clone()),
                        operation: Some(D::KEY.to_owned()),
                        revision: 1,
                        state: OperationState::Pending,
                        created_at: Some(timestamp.clone()),
                        updated_at: Some(timestamp),
                        ..OperationSnapshot::default()
                    },
                    revision: 1,
                    owner_executor_id: None,
                    owner_connection_id: None,
                    owner_epoch: 0,
                    lease_expires_at_ms: None,
                    cancellation_requested,
                    cancellation_requested_at: cancellation_requested.then(now_timestamp),
                    next_signal_sequence: 1,
                    update_sequence: 0,
                    signals: Vec::new(),
                    transfer: upload.as_ref().map(serde_json::to_value).transpose()?,
                    // Diagnostic creation carrier; omitted when no valid
                    // caller context exists and never part of the digest.
                    telemetry: match context.traceparent.as_ref() {
                        Some(parent) => crate::telemetry::propagation::TraceCarrier::new(
                            parent.clone(),
                            context.tracestate.clone(),
                        ),
                        None => crate::telemetry::propagation::TraceCarrier::capture(),
                    }
                    .map(|carrier| {
                        super::operation_repository::OperationTraceCarrier {
                            traceparent: carrier.traceparent,
                            tracestate: carrier.tracestate,
                        }
                    }),
                })
                .await?;
            if created.record.snapshot.state.is_terminal() {
                return Ok(AcceptedOperation {
                    kind: "accepted".to_owned(),
                    operation_ref: OperationRefData {
                        id: invocation_id,
                        deployment_id: created.record.deployment_id.clone(),
                        service,
                        operation: D::KEY.to_owned(),
                    },
                    snapshot: typed_snapshot(created.record.snapshot)?,
                    transfer: None,
                });
            }
            let now = now_ms();
            if created
                .record
                .lease_expires_at_ms
                .is_some_and(|expires| expires > now)
            {
                let transfer = created
                    .record
                    .transfer
                    .clone()
                    .map(serde_json::from_value::<DurableOperationUpload>)
                    .transpose()?
                    .filter(|upload| {
                        !matches!(upload.state.as_str(), "committed" | "streamed")
                            && !created.record.cancellation_requested
                    })
                    .map(|upload| upload.grant);
                return Ok(AcceptedOperation {
                    kind: "accepted".to_owned(),
                    operation_ref: OperationRefData {
                        id: invocation_id,
                        deployment_id: created.record.deployment_id.clone(),
                        service,
                        operation: D::KEY.to_owned(),
                    },
                    snapshot: typed_snapshot(created.record.snapshot)?,
                    transfer,
                });
            }
            let claimed = repository
                .claim_for_connection(
                    &invocation_id,
                    &executor_id,
                    &connection_id,
                    now,
                    now + 30_000,
                )
                .await;
            record_ownership_event("claim", claimed.is_ok());
            let claimed = match claimed {
                Ok(claimed) => claimed,
                Err(error) => {
                    let current = repository.get(&invocation_id).await?;
                    if let Some(current) = current.filter(|current| {
                        current.record.snapshot.state.is_terminal()
                            || current
                                .record
                                .lease_expires_at_ms
                                .is_some_and(|expiry| expiry > now_ms())
                    }) {
                        let transfer = current
                            .record
                            .transfer
                            .clone()
                            .map(serde_json::from_value::<DurableOperationUpload>)
                            .transpose()?
                            .filter(|upload| {
                                !matches!(upload.state.as_str(), "committed" | "streamed")
                                    && !current.record.cancellation_requested
                            })
                            .map(|upload| upload.grant);
                        return Ok(AcceptedOperation {
                            kind: "accepted".to_owned(),
                            operation_ref: OperationRefData {
                                id: invocation_id,
                                deployment_id: current.record.deployment_id.clone(),
                                service,
                                operation: D::KEY.to_owned(),
                            },
                            snapshot: typed_snapshot(current.record.snapshot)?,
                            transfer,
                        });
                    }
                    return Err(error);
                }
            };
            let fence = OwnerFence::from(&claimed.record)?;
            if D::STREAM && !claimed.record.cancellation_requested {
                let upload: DurableOperationUpload =
                    serde_json::from_value(claimed.record.transfer.clone().ok_or_else(|| {
                        ServerError::Internal("operation stream state is missing".to_owned())
                    })?)?;
                let operation_ref = OperationRefData {
                    id: invocation_id.clone(),
                    deployment_id: claimed.record.deployment_id.clone(),
                    service: service.clone(),
                    operation: D::KEY.to_owned(),
                };
                // A stream's bytes went to the execution that accepted it; a
                // reclaimed execution has nothing to replay, so it fails and
                // the caller starts a new Operation.
                if claimed.record.owner_epoch > 1 || upload.state != "streaming" {
                    let snapshot = fail_interrupted_stream::<D>(
                        &repository,
                        &fence,
                        &mutation_gate,
                        &invocation_id,
                    )
                    .await?;
                    return Ok(AcceptedOperation {
                        kind: "accepted".to_owned(),
                        operation_ref,
                        snapshot,
                        transfer: None,
                    });
                }
                durable_snapshot_update::<D>(
                    &repository,
                    &fence,
                    &mutation_gate,
                    &invocation_id,
                    SnapshotUpdate {
                        state: OperationState::Running,
                        progress: None,
                        output: None,
                        error: None,
                        cancellation_requested: false,
                    },
                    None,
                )
                .await?;
                let grant = upload.grant.clone();
                let plan = UploadTransferGrantPlan {
                    admission: context.clone(),
                    grant: grant.clone(),
                    store_alias: "__stream".to_owned(),
                    store: String::new(),
                    key: format!("operation-{invocation_id}"),
                };
                let (progress_sender, progress_receiver) = watch::channel(None);
                let checkpoint_bytes = Arc::new(AtomicU64::new(0));
                let (stop_progress, stop_receiver) = oneshot::channel();
                let progress_worker = coalesce_operation_upload_progress(
                    repository.clone(),
                    fence.clone(),
                    Arc::clone(&mutation_gate),
                    invocation_id.clone(),
                    progress_receiver,
                    stop_receiver,
                    Arc::clone(&checkpoint_bytes),
                );
                let (mut completion, stream) = super::transfer::spawn_stream_upload_endpoint(
                    publisher.clone().ok_or_else(|| {
                        ServerError::Internal(
                            "operation stream is missing its signing client".to_owned(),
                        )
                    })?,
                    UploadTransferSession::new(plan, now_timestamp()),
                    support.lease.clone().ok_or_else(|| {
                        ServerError::Internal(
                            "operation stream is missing its accepting generation".to_owned(),
                        )
                    })?,
                    move |progress| {
                        progress_sender.send_if_modified(|latest| {
                            if latest.as_ref().is_some_and(
                                |previous: &(OperationTransferProgress, tokio::time::Instant)| {
                                    previous.0.transferred_bytes >= progress.transferred_bytes
                                },
                            ) {
                                return false;
                            }
                            let pending_since = latest
                                .as_ref()
                                .filter(|previous| {
                                    previous.0.transferred_bytes
                                        > checkpoint_bytes.load(Ordering::Relaxed)
                                })
                                .map_or_else(tokio::time::Instant::now, |previous| previous.1);
                            *latest = Some((progress, pending_since));
                            true
                        });
                    },
                )
                .await?;
                let cancellation = completion
                    .cancellation
                    .take()
                    .expect("stream cancellation owner");
                let mut cancellation_updates = repository.watch(&invocation_id).await?;
                let persist_repository = repository.clone();
                let persist_fence = fence.clone();
                let persist_gate = Arc::clone(&mutation_gate);
                let persist_id = invocation_id.clone();
                let monitor_fence = fence.clone();
                let task_id = invocation_id.clone();
                tokio::spawn(async move {
                    let (final_progress_sender, final_progress_receiver) = oneshot::channel();
                    let completion = completion.completed_after(move |info| async move {
                        let _ = stop_progress.send(());
                        let progress = final_progress_receiver
                            .await
                            .map_err(|error| ServerError::Internal(error.to_string()))??;
                        persist_operation_upload(
                            persist_repository,
                            persist_fence,
                            persist_gate,
                            persist_id,
                            info,
                            progress,
                        )
                        .await
                    });
                    let monitor = async move {
                        while let Some(update) = cancellation_updates.next().await {
                            if update.as_ref().map_or(true, |update| {
                                update.record.cancellation_requested
                                    || update.record.snapshot.state.is_terminal()
                                    || !monitor_fence.matches(&update.record)
                            }) {
                                let _ = cancellation.send(());
                                return;
                            }
                        }
                        let _ = cancellation.send(());
                    };
                    let completed = async move {
                        let (result, ()) = tokio::join!(completion, async move {
                            let _ = final_progress_sender.send(progress_worker.await);
                        });
                        result
                    };
                    tokio::pin!(completed);
                    let result = tokio::select! {
                        result = &mut completed => result,
                        () = monitor => completed.await,
                    };
                    // The handler observes a failed stream as a read error.
                    if let Err(error) = result {
                        tracing::warn!(%error, operation_id = %task_id, "operation stream endpoint failed");
                    }
                });
                let claimed = repository.get(&invocation_id).await?.ok_or_else(|| {
                    ServerError::OperationNotFound {
                        operation_id: invocation_id.clone(),
                    }
                })?;
                let accepted = AcceptedOperation {
                    kind: "accepted".to_owned(),
                    operation_ref,
                    snapshot: typed_snapshot(claimed.record.snapshot.clone())?,
                    transfer: Some(grant),
                };
                // The handler starts now and consumes bytes as they arrive.
                Self::resume(
                    service,
                    deployment_id,
                    fence,
                    repository,
                    mutation_gate,
                    Arc::clone(&active),
                    handler,
                    support,
                    staging,
                    publisher,
                    update_subject,
                    next_update_sequence,
                    schemas,
                    claimed,
                    Some(stream),
                )
                .await?;
                return Ok(accepted);
            }
            if D::UPLOAD && !claimed.record.cancellation_requested {
                let mut upload: DurableOperationUpload =
                    serde_json::from_value(claimed.record.transfer.clone().ok_or_else(|| {
                        ServerError::Internal(
                            "operation upload staging state is missing".to_owned(),
                        )
                    })?)?;
                if upload.state == "committed" {
                    durable_snapshot_update::<D>(
                        &repository,
                        &fence,
                        &mutation_gate,
                        &invocation_id,
                        SnapshotUpdate {
                            state: OperationState::Running,
                            progress: None,
                            output: None,
                            error: None,
                            cancellation_requested: false,
                        },
                        None,
                    )
                    .await?;
                    let claimed = repository.get(&invocation_id).await?.ok_or_else(|| {
                        ServerError::OperationNotFound {
                            operation_id: invocation_id.clone(),
                        }
                    })?;
                    let accepted = AcceptedOperation {
                        kind: "accepted".to_owned(),
                        operation_ref: OperationRefData {
                            id: invocation_id,
                            deployment_id: claimed.record.deployment_id.clone(),
                            service: service.clone(),
                            operation: D::KEY.to_owned(),
                        },
                        snapshot: typed_snapshot(claimed.record.snapshot.clone())?,
                        transfer: None,
                    };
                    Self::resume(
                        service,
                        deployment_id,
                        fence,
                        repository,
                        mutation_gate,
                        Arc::clone(&active),
                        handler,
                        support.clone(),
                        staging.clone(),
                        publisher.clone(),
                        update_subject.clone(),
                        Arc::clone(&next_update_sequence),
                        Arc::clone(&schemas),
                        claimed,
                        None,
                    )
                    .await?;
                    return Ok(accepted);
                }

                let previous_staging_key =
                    (upload.state != "pending").then(|| upload.staging_key.clone());
                if upload.state != "pending" {
                    upload.grant = operation_upload_grant::<D>(
                        &service,
                        &service_session_key,
                        &connection_id,
                        caller,
                        support.nats.server_info().max_payload as u64,
                        upload.content_type.clone(),
                    )?;
                    upload.staging_key =
                        format!("operation-{invocation_id}-{}", upload.grant.transfer_id);
                    upload.size = None;
                    upload.digest = None;
                    upload.updated_at = None;
                }
                upload.state = "uploading".to_owned();
                let mut staged = claimed.record;
                staged.snapshot.transfer = None;
                staged.snapshot.revision += 1;
                staged.snapshot.updated_at = Some(now_timestamp());
                staged.revision += 1;
                staged.transfer = Some(serde_json::to_value(&upload)?);
                let fence = OwnerFence::from(&staged)?;
                let staged = repository
                    .compare_exchange(
                        claimed.revision,
                        &fence.executor_id,
                        fence.owner_epoch,
                        staged,
                    )
                    .await?;
                if let Some(previous_staging_key) = previous_staging_key {
                    if staging
                        .list_objects()
                        .await?
                        .into_iter()
                        .any(|object| object.key == previous_staging_key)
                    {
                        staging.delete(&previous_staging_key).await?;
                    }
                }
                let grant = upload.grant.clone();
                let plan = UploadTransferGrantPlan {
                    admission: context.clone(),
                    grant: grant.clone(),
                    store_alias: "__operations".to_owned(),
                    store: format!("trellis_operation_staging_{}", staged.record.deployment_id),
                    key: upload.staging_key.clone(),
                };
                let (progress_sender, progress_receiver) = watch::channel(None);
                let checkpoint_bytes = Arc::new(AtomicU64::new(0));
                let (stop_progress, stop_receiver) = oneshot::channel();
                let (final_progress_sender, final_progress_receiver) = oneshot::channel();
                let progress_worker = coalesce_operation_upload_progress(
                    repository.clone(),
                    fence.clone(),
                    Arc::clone(&mutation_gate),
                    invocation_id.clone(),
                    progress_receiver,
                    stop_receiver,
                    Arc::clone(&checkpoint_bytes),
                );
                // The acknowledgement task below owns `support` (and its accepting
                // generation lease) until the durable transfer completes, so the
                // upload's physical exchange stays pinned to the accepting
                // generation for its whole lifetime.
                let completion =
                    super::transfer::spawn_upload_transfer_endpoint_with_progress_and_completion(
                        publisher.clone().ok_or_else(|| {
                            ServerError::Internal(
                                "operation upload is missing its signing client".to_owned(),
                            )
                        })?,
                        UploadTransferSession::new(plan, now_timestamp()),
                        staging.clone(),
                        support.lease.clone().ok_or_else(|| {
                            ServerError::Internal(
                                "operation upload is missing its accepting generation".to_owned(),
                            )
                        })?,
                        move |progress| {
                            progress_sender.send_if_modified(|latest| {
                                if latest.as_ref().is_some_and(
                                    |previous: &(
                                        OperationTransferProgress,
                                        tokio::time::Instant,
                                    )| {
                                        previous.0.transferred_bytes >= progress.transferred_bytes
                                    },
                                ) {
                                    return false;
                                }
                                let pending_since = latest
                                    .as_ref()
                                    .filter(|previous| {
                                        previous.0.transferred_bytes
                                            > checkpoint_bytes.load(Ordering::Relaxed)
                                    })
                                    .map_or_else(tokio::time::Instant::now, |previous| previous.1);
                                *latest = Some((progress, pending_since));
                                true
                            });
                        },
                    )
                    .await?;
                let operation_id = invocation_id.clone();
                let service_for_resume = service.clone();
                let deployment_id_for_resume = deployment_id.clone();
                let repository_for_completion = repository.clone();
                let fence_for_completion = fence.clone();
                let gate_for_completion = Arc::clone(&mutation_gate);
                let active_for_completion = Arc::clone(&active);
                let heartbeat_repository = repository.clone();
                let heartbeat_fence = fence.clone();
                let heartbeat_operation_id = operation_id.clone();
                let heartbeat_gate = Arc::clone(&mutation_gate);
                let mut cancellation_updates =
                    repository_for_completion.watch(&operation_id).await?;
                let heartbeat =
                    tokio_util::task::AbortOnDropHandle::new(tokio::spawn(async move {
                        let mut interval =
                            tokio::time::interval(std::time::Duration::from_secs(10));
                        interval.tick().await;
                        loop {
                            interval.tick().await;
                            let _guard = heartbeat_gate.lock().await;
                            if heartbeat_fence.is_retired() {
                                return;
                            }
                            let now = now_ms();
                            if heartbeat_repository
                                .renew(
                                    &heartbeat_operation_id,
                                    &heartbeat_fence.executor_id,
                                    heartbeat_fence.owner_epoch,
                                    now,
                                    now + 30_000,
                                )
                                .await
                                .is_err()
                            {
                                return;
                            }
                        }
                    }));
                let acknowledgement_repository = repository_for_completion.clone();
                let acknowledgement_fence = fence_for_completion.clone();
                let acknowledgement_gate = Arc::clone(&gate_for_completion);
                let acknowledgement_operation_id = operation_id.clone();
                let staging_key_for_completion = upload.staging_key.clone();
                let mut completion = completion;
                let cancellation = completion
                    .cancellation
                    .take()
                    .expect("upload cancellation owner");
                tokio::spawn(async move {
                    let completion = completion.completed_after(move |info| async move {
                        let _ = stop_progress.send(());
                        let progress = final_progress_receiver
                            .await
                            .map_err(|error| ServerError::Internal(error.to_string()))??;
                        persist_operation_upload(
                            acknowledgement_repository,
                            acknowledgement_fence,
                            acknowledgement_gate,
                            acknowledgement_operation_id,
                            info,
                            progress,
                        )
                        .await
                    });
                    // Both futures belong to this upload task. No detached per-frame
                    // work can race the final fenced mutation or outlive completion.
                    let cancellation_fence = fence_for_completion.clone();
                    let monitor = async move {
                        while let Some(update) = cancellation_updates.next().await {
                            if update.as_ref().map_or(true, |update| {
                                update.record.cancellation_requested
                                    || !cancellation_fence.matches(&update.record)
                            }) {
                                let _ = cancellation.send(());
                                return;
                            }
                        }
                        let _ = cancellation.send(());
                    };
                    let completed = async move {
                        let (result, ()) = tokio::join!(completion, async move {
                            let _ = final_progress_sender.send(progress_worker.await);
                        });
                        result
                    };
                    tokio::pin!(completed);
                    let result = tokio::select! {
                        result = &mut completed => result,
                        () = monitor => completed.await,
                    };
                    if let Err(error) = result {
                        tracing::warn!(%error, %operation_id, "operation upload endpoint completion failed");
                    }
                    // The durable transaction, not delivery of the client reply,
                    // decides whether execution is runnable. The same path also
                    // removes uncommitted backend output after cancellation.
                    match settle_operation_upload(
                        &repository_for_completion,
                        &fence_for_completion,
                        &gate_for_completion,
                        &operation_id,
                        &staging,
                        &staging_key_for_completion,
                    )
                    .await
                    {
                        Ok(Some(claimed)) => {
                            let resumed = Self::resume(
                                service_for_resume,
                                deployment_id_for_resume,
                                fence_for_completion.clone(),
                                repository_for_completion.clone(),
                                Arc::clone(&gate_for_completion),
                                Arc::clone(&active_for_completion),
                                handler,
                                support.clone(),
                                staging.clone(),
                                publisher.clone(),
                                update_subject.clone(),
                                Arc::clone(&next_update_sequence),
                                Arc::clone(&schemas),
                                claimed,
                                None,
                            )
                            .await;
                            if let Err(error) = resumed {
                                tracing::error!(%error, %operation_id, "committed operation upload handler admission failed");
                                heartbeat.abort();
                                let _guard = gate_for_completion.lock().await;
                                let release = async {
                                    let Some(current) =
                                        repository_for_completion.get(&operation_id).await?
                                    else {
                                        return Ok::<(), ServerError>(());
                                    };
                                    if !fence_for_completion.matches(&current.record)
                                        || current.record.snapshot.state.is_terminal()
                                    {
                                        return Ok(());
                                    }
                                    // Lease renewal owns lease-only changes and
                                    // preserves the snapshot, including a pending
                                    // cancellation. Shorten the real lease to the
                                    // next millisecond instead of a forbidden
                                    // nonterminal domain mutation.
                                    let now = now_ms();
                                    repository_for_completion
                                        .renew(
                                            &operation_id,
                                            &fence_for_completion.executor_id,
                                            fence_for_completion.owner_epoch,
                                            now,
                                            now + 1,
                                        )
                                        .await?;
                                    Ok(())
                                }
                                .await;
                                if let Err(error) = release {
                                    tracing::error!(%error, %operation_id, "operation upload owner release failed");
                                }
                            }
                        }
                        Ok(None) => {}
                        Err(error) => {
                            tracing::error!(%error, %operation_id, "operation upload settlement failed")
                        }
                    }
                    heartbeat.abort();
                });
                return Ok(AcceptedOperation {
                    kind: "accepted".to_owned(),
                    operation_ref: OperationRefData {
                        id: invocation_id,
                        deployment_id: staged.record.deployment_id.clone(),
                        service,
                        operation: D::KEY.to_owned(),
                    },
                    snapshot: typed_snapshot(staged.record.snapshot)?,
                    transfer: Some(grant),
                });
            }
            if !claimed.record.cancellation_requested {
                let running = durable_snapshot_update::<D>(
                    &repository,
                    &fence,
                    &mutation_gate,
                    &invocation_id,
                    SnapshotUpdate {
                        state: OperationState::Running,
                        progress: None,
                        output: None,
                        error: None,
                        cancellation_requested: false,
                    },
                    None,
                )
                .await;
                if let Err(error) = running {
                    let current = repository.get(&invocation_id).await?;
                    if !current.is_some_and(|current| {
                        current.record.cancellation_requested && fence.matches(&current.record)
                    }) {
                        return Err(error);
                    }
                }
            }
            let claimed = repository.get(&invocation_id).await?.ok_or_else(|| {
                ServerError::OperationNotFound {
                    operation_id: invocation_id.clone(),
                }
            })?;
            let accepted = AcceptedOperation {
                kind: "accepted".to_owned(),
                operation_ref: OperationRefData {
                    id: invocation_id,
                    deployment_id: claimed.record.deployment_id.clone(),
                    service: service.clone(),
                    operation: D::KEY.to_owned(),
                },
                snapshot: typed_snapshot(claimed.record.snapshot.clone())?,
                transfer: None,
            };
            Self::resume(
                service,
                deployment_id,
                fence,
                repository,
                mutation_gate,
                Arc::clone(&active),
                handler,
                support,
                staging,
                publisher,
                update_subject,
                next_update_sequence,
                schemas,
                claimed,
                None,
            )
            .await?;
            Ok(accepted)
        })
    }

    fn get(&self, context: RequestContext, operation_id: String) -> OperationSnapshotFuture<D> {
        let repository = self.repository.clone();
        let deployment_id = self.deployment_id.clone();
        Box::pin(async move {
            let support = SupportTransport::accepting(&context)?;
            let repository = repository.pinned(support.lease.as_ref()).await?;
            let record = repository
                .get(&operation_id)
                .await?
                .ok_or(ServerError::OperationNotFound { operation_id })?;
            Self::authorize_record(
                &deployment_id,
                &context,
                &record.record,
                PermissionAction::Observe,
            )?;
            typed_snapshot(record.record.snapshot)
        })
    }

    fn wait(&self, context: RequestContext, operation_id: String) -> OperationSnapshotFuture<D> {
        let repository = self.repository.clone();
        let deployment_id = self.deployment_id.clone();
        Box::pin(async move {
            let support = SupportTransport::accepting(&context)?;
            let repository = repository.pinned(support.lease.as_ref()).await?;
            let mut watch = repository.watch(&operation_id).await?;
            while let Some(record) = watch.next().await {
                let record = record?;
                Self::authorize_record(
                    &deployment_id,
                    &context,
                    &record.record,
                    PermissionAction::Observe,
                )?;
                let snapshot = record.record.snapshot;
                if snapshot.state.is_terminal() {
                    return typed_snapshot(snapshot);
                }
            }
            Err(ServerError::Internal(
                "operation watch closed before terminal state".to_owned(),
            ))
        })
    }

    fn watch(
        &self,
        context: RequestContext,
        operation_id: String,
    ) -> OperationLiveWatch<D::Progress, D::Update, D::Output> {
        let repository = self.repository.clone();
        let deployment_id = self.deployment_id.clone();
        let validator = self.validator.clone();
        let provider_participant_id = self.provider_participant_id.clone();
        let update_subject = operation_update_subject::<D>(&deployment_id, &operation_id);
        let schemas = Arc::clone(&self.schemas);
        Box::pin(
            stream::once(async move {
                let schemas = Arc::clone(schemas.get()?);
                let support = SupportTransport::accepting(&context)?;
                let repository = repository.pinned(support.lease.as_ref()).await?;
                let updates = support
                    .nats
                    .subscribe(update_subject)
                    .await
                    .map_err(|error| ServerError::Internal(error.to_string()))?;
                support
                    .nats
                    .flush()
                    .await
                    .map_err(|error| ServerError::Internal(error.to_string()))?;
                let record = repository.get(&operation_id).await?.ok_or_else(|| {
                    ServerError::OperationNotFound {
                        operation_id: operation_id.clone(),
                    }
                })?;
                Self::authorize_record(
                    &deployment_id,
                    &context,
                    &record.record,
                    PermissionAction::Observe,
                )?;
                Ok((
                    repository.watch(&operation_id).await?,
                    updates,
                    operation_id,
                    deployment_id,
                    context,
                    repository,
                    validator,
                    provider_participant_id,
                    support.lease,
                    schemas,
                ))
            })
            .flat_map(|result| match result {
                Ok((
                    durable,
                    updates,
                    update_operation_id,
                    deployment_id,
                    context,
                    repository,
                    validator,
                    provider_participant_id,
                    observation_lease,
                    schemas,
                )) => {
                    let update_deployment_id = deployment_id.clone();
                    let (terminal_tx, terminal_rx) = tokio::sync::oneshot::channel();
                    let terminal_tx = Some(terminal_tx);
                    stream::select(
                stream::unfold(
                    (durable, false, terminal_tx, deployment_id, context),
                    |(mut durable, stopped, mut terminal_tx, deployment_id, context)| async move {
                        if stopped {
                            return None;
                        }
                        let record = durable.next().await?;
                        let mut stopped = record
                            .as_ref()
                            .is_ok_and(|record| record.record.snapshot.state.is_terminal());
                        let result = record
                            .and_then(|record| {
                                Self::authorize_record(
                                    &deployment_id,
                                    &context,
                                    &record.record,
                                    PermissionAction::Observe,
                                )?;
                                typed_snapshot(record.record.snapshot)
                            })
                            .map(OperationLiveEvent::Snapshot);
                        stopped |= result.is_err();
                        if stopped {
                            if let Some(terminal_tx) = terminal_tx.take() {
                                let _ = terminal_tx.send(());
                            }
                        }
                        Some((
                            result,
                            (durable, stopped, terminal_tx, deployment_id, context),
                        ))
                    },
                ),
                stream::unfold(
                    (
                        updates,
                        update_operation_id,
                        repository,
                        update_deployment_id,
                        validator,
                        provider_participant_id,
                        observation_lease,
                        schemas,
                    ),
                    move |(
                        mut updates,
                        update_operation_id,
                        repository,
                        update_deployment_id,
                        validator,
                        provider_participant_id,
                        observation_lease,
                        schemas,
                    )| async move {
                        loop {
                            let message = updates.next().await?;
                            let Some(reply_to) = message.reply.as_ref().map(ToString::to_string)
                            else {
                                continue;
                            };
                            let Some(session_request) = message
                                .headers
                                .as_ref()
                                .and_then(|headers| headers.get("Trellis-Session-Request"))
                                .and_then(|value| {
                                    serde_json::from_str::<trellis_protocol::SessionRequest>(
                                        value.as_str(),
                                    )
                                    .ok()
                                })
                            else {
                                continue;
                            };
                            if session_request.api_id != D::API_ID
                                || session_request.action
                                    != D::KEY
                                        .split_once(":operation:")
                                        .expect("generated canonical Operation identity")
                                        .1
                            {
                                continue;
                            }
                            let request = RequestContext {
                                session_request: Some(session_request),
                                subject: message.subject.to_string(),
                                reply_to: Some(reply_to),
                                session_key: message
                                    .headers
                                    .as_ref()
                                    .and_then(|headers| headers.get("session-key"))
                                    .map(|value| value.as_str().to_owned()),
                                proof: message
                                    .headers
                                    .as_ref()
                                    .and_then(|headers| headers.get("proof"))
                                    .map(|value| value.as_str().to_owned()),
                                authorization_context: message
                                    .headers
                                    .as_ref()
                                    .and_then(|headers| headers.get("authorization-context"))
                                    .map(|value| value.as_str().to_owned()),
                                iat: message
                                    .headers
                                    .as_ref()
                                    .and_then(|headers| headers.get("iat"))
                                    .and_then(|value| value.as_str().parse().ok()),
                                request_id: message
                                    .headers
                                    .as_ref()
                                    .and_then(|headers| headers.get("request-id"))
                                    .map(|value| value.as_str().to_owned()),
                                ..RequestContext::default()
                            };
                            let Ok(validation) = validator
                                .validate_possession(&request.subject, &message.payload, &request)
                                .await
                            else {
                                continue;
                            };
                            let Some(caller) = validation.caller.filter(|_| validation.allowed)
                            else {
                                continue;
                            };
                            if !matches!(
                                &caller.binding,
                                SessionBinding::Service { participant_id, deployment_id, .. }
                                    | SessionBinding::Device { participant_id, deployment_id, .. }
                                    if participant_id == &provider_participant_id
                                        && deployment_id == &update_deployment_id
                            ) {
                                continue;
                            }
                            let Ok(envelope) =
                                serde_json::from_slice::<OperationUpdateEnvelope>(&message.payload)
                            else {
                                continue;
                            };
                            let Ok(epoch) = envelope.owner_epoch.parse::<u64>() else {
                                continue;
                            };
                            let Ok(sequence) = envelope.sequence.parse::<u64>() else {
                                continue;
                            };
                            if epoch == 0
                                || sequence == 0
                                || epoch.to_string() != envelope.owner_epoch
                                || sequence.to_string() != envelope.sequence
                            {
                                continue;
                            }
                            let Ok(Some(current)) = repository.get(&update_operation_id).await
                            else {
                                continue;
                            };
                            if envelope.operation_id != update_operation_id
                                || envelope.api_id != D::API_ID
                                || envelope.operation != D::KEY
                                || envelope.deployment_id != update_deployment_id
                                || current.record.owner_epoch != epoch
                                || current.record.owner_executor_id.as_deref()
                                    != Some(&envelope.owner_executor_id)
                                || current.record.owner_connection_id.as_deref()
                                    != Some(&envelope.owner_connection_id)
                                || caller.runtime_id != envelope.owner_connection_id
                                || current
                                    .record
                                    .lease_expires_at_ms
                                    .is_none_or(|expiry| expiry <= now_ms())
                                || current.record.snapshot.state.is_terminal()
                                || current.record.cancellation_requested
                                || current.record.api_id != D::API_ID
                                || current.record.operation != D::KEY
                                || current.record.deployment_id != update_deployment_id
                            {
                                continue;
                            }
                            if schemas
                                .update
                                .as_ref()
                                .is_none_or(|schema| schema.validate(&envelope.update).is_err())
                            {
                                continue;
                            }
                            let result = serde_json::from_value(envelope.update)
                                .map(|update| {
                                    OperationLiveEvent::Update(
                                        crate::client::OperationUpdateEvent {
                                            operation_id: update_operation_id.clone(),
                                            sequence,
                                            timestamp: envelope.occurred_at,
                                            update,
                                        },
                                    )
                                })
                                .map_err(ServerError::from);
                            return Some((
                                result,
                                (
                                    updates,
                                    update_operation_id,
                                    repository,
                                    update_deployment_id,
                                    validator,
                                    provider_participant_id,
                                    observation_lease,
                                    schemas,
                                ),
                            ));
                        }
                    },
                )
                .take_until(terminal_rx),
                    )
                    .boxed()
                }
                Err(error) => stream::once(async move { Err(error) }).boxed(),
            }),
        )
    }

    fn cancel(&self, context: RequestContext, operation_id: String) -> OperationSnapshotFuture<D> {
        let repository = self.repository.clone();
        let gate = Arc::clone(&self.mutation_gate);
        let deployment_id = self.deployment_id.clone();
        Box::pin(async move {
            let support = SupportTransport::accepting(&context)?;
            let repository = repository.pinned(support.lease.as_ref()).await?;
            let _guard = gate.lock().await;
            let current = repository.get(&operation_id).await?.ok_or_else(|| {
                ServerError::OperationNotFound {
                    operation_id: operation_id.clone(),
                }
            })?;
            Self::authorize_record(
                &deployment_id,
                &context,
                &current.record,
                PermissionAction::Cancel,
            )?;
            if current.record.snapshot.state.is_terminal() {
                if current.record.cancellation_requested {
                    return typed_snapshot(current.record.snapshot);
                }
                return Err(operation_terminal_error(&current.record));
            }
            let mut record = current.record;
            if !record.cancellation_requested {
                record.revision += 1;
                record.cancellation_requested = true;
                record.cancellation_requested_at = Some(now_timestamp());
                record.snapshot.updated_at = Some(now_timestamp());
                record.snapshot.revision = record.revision;
                return typed_snapshot(
                    repository
                        .compare_record_exchange(current.revision, record)
                        .await?
                        .record
                        .snapshot,
                );
            }
            typed_snapshot(record.snapshot)
        })
    }

    fn signal(
        &self,
        context: RequestContext,
        operation_id: String,
        signal: String,
        input: Option<Value>,
    ) -> OperationSignalFuture<D> {
        let repository = self.repository.clone();
        let gate = Arc::clone(&self.mutation_gate);
        let deployment_id = self.deployment_id.clone();
        Box::pin(async move {
            let support = SupportTransport::accepting(&context)?;
            let repository = repository.pinned(support.lease.as_ref()).await?;
            let _guard = gate.lock().await;
            let current = repository.get(&operation_id).await?.ok_or_else(|| {
                ServerError::OperationNotFound {
                    operation_id: operation_id.clone(),
                }
            })?;
            Self::authorize_record(
                &deployment_id,
                &context,
                &current.record,
                PermissionAction::Control,
            )?;
            if context
                .required_permission
                .as_ref()
                .and_then(|permission| permission.signal.as_deref())
                != Some(&signal)
            {
                return Err(ServerError::RequestDenied {
                    subject: context.subject.clone(),
                    session_key: context.session_key.clone().unwrap_or_default(),
                });
            }
            if current.record.snapshot.state.is_terminal() {
                return Err(operation_terminal_error(&current.record));
            }
            let mut record = current.record;
            let request_id = context
                .request_id
                .unwrap_or_else(|| trellis_protocol::model::IdKind::Request.generate());
            if let Some(existing) = record
                .signals
                .iter()
                .find(|accepted| accepted.request_id == request_id)
            {
                let payload = serde_json::to_value(&input)?;
                if existing.name != signal || existing.payload != payload {
                    return Err(ServerError::OperationIdempotencyConflict {
                        kind: "signal",
                        request_id,
                    });
                }
                return Ok(OperationSignalAccepted {
                    kind: "signal-accepted".to_owned(),
                    operation_id,
                    signal: existing.name.clone(),
                    signal_sequence: existing.sequence,
                    accepted_at: existing.accepted_at.clone(),
                    snapshot: typed_snapshot(record.snapshot)?,
                });
            }
            let sequence = record.next_signal_sequence;
            record.next_signal_sequence += 1;
            record.revision += 1;
            record.signals.push(DurableOperationSignal {
                sequence,
                request_id,
                name: signal.clone(),
                payload: serde_json::to_value(&input)?,
                accepted_at: now_timestamp(),
                acknowledged: false,
            });
            let updated = repository
                .compare_record_exchange(current.revision, record)
                .await?;
            Ok(OperationSignalAccepted {
                kind: "signal-accepted".to_owned(),
                operation_id,
                signal,
                signal_sequence: sequence,
                accepted_at: now_timestamp(),
                snapshot: typed_snapshot(updated.record.snapshot)?,
            })
        })
    }
}

#[doc = concat!("Trellis API operation `", stringify!(control_subject), "`.")]
pub fn control_subject(subject: &str) -> String {
    format!("{subject}.control")
}

fn operation_update_subject<D: OperationDescriptor>(
    deployment_id: &str,
    operation_id: &str,
) -> String {
    let action = D::KEY
        .split_once(":operation:")
        .expect("generated canonical Operation identity")
        .1;
    let start = trellis_protocol::derive_bound_operation_subject(D::API_ID, deployment_id, action)
        .expect("generated operation metadata must form a valid bound subject");
    format!("{start}.updates.{operation_id}")
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct OperationUpdateEnvelope {
    operation_id: String,
    api_id: String,
    operation: String,
    deployment_id: String,
    owner_executor_id: String,
    owner_connection_id: String,
    owner_epoch: String,
    sequence: String,
    occurred_at: String,
    update: Value,
}

/// Why a running operation should stop accepting work.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OperationCancellationReason {
    /// The caller requested cancellation; finish owned child work before returning.
    Requested,
    /// Another executor owns the lease; the old handler cannot mutate Trellis state.
    OwnershipLost,
    /// The service can no longer observe the operation's durable state.
    ServiceStopping,
}

/// Read-only cooperative cancellation observer for an operation handler and its child work.
#[derive(Debug, Clone)]
pub struct OperationCancellation {
    receiver: tokio::sync::watch::Receiver<Option<OperationCancellationReason>>,
}

impl OperationCancellation {
    /// Whether cancellation or ownership loss has been observed.
    pub fn is_cancelled(&self) -> bool {
        self.reason().is_some()
    }

    /// Return the reason, if cancellation has been observed.
    pub fn reason(&self) -> Option<OperationCancellationReason> {
        *self.receiver.borrow()
    }

    /// Wait without losing a notification between checking and subscribing.
    pub async fn cancelled(&self) -> OperationCancellationReason {
        let mut receiver = self.receiver.clone();
        loop {
            if let Some(reason) = *receiver.borrow_and_update() {
                return reason;
            }
            if receiver.changed().await.is_err() {
                return OperationCancellationReason::ServiceStopping;
            }
        }
    }
}

/// Typed service-owned operation lifecycle control handle.
pub struct OperationControl<D>
where
    D: OperationDescriptor,
{
    operation_ref: OperationRefData,
    durable: DurableOperationControl,
    nats: async_nats::Client,
    /// Pins the accepting generation for the accepted execution's lifetime.
    _lease: Option<crate::client::TransportLease>,
    staging: BoundStoreResourceClient,
    publisher: Option<Arc<crate::client::TrellisClient>>,
    update_subject: String,
    next_update_sequence: Arc<AtomicU64>,
    schemas: Arc<super::schema_validation::PreparedOperationSchemas>,
    cancellation: OperationCancellation,
    /// Live upload of a `stream` Operation, taken once by its handler.
    upload_stream: std::sync::Mutex<Option<super::transfer::OperationUploadStream>>,
    /// Set by [`OperationControl::defer`] for the running handler entry.
    deferred: Arc<AtomicBool>,
    _descriptor: PhantomData<fn() -> D>,
}

/// A registered Operation handler's owner-side controls, returned by its
/// generated `register_<operation>`.
pub struct OperationRegistration<D: OperationDescriptor> {
    active: ActiveExecutions<D>,
    repository: KvOperationRepository,
    transport: OperationTransport,
    deployment_id: String,
    connection_id: String,
    /// `<operation subject>.reconcile`; an owner listens under its own token.
    reconcile_prefix: String,
}

impl<D: OperationDescriptor> Clone for OperationRegistration<D> {
    fn clone(&self) -> Self {
        Self {
            active: Arc::clone(&self.active),
            repository: self.repository.clone(),
            transport: self.transport.clone(),
            deployment_id: self.deployment_id.clone(),
            connection_id: self.connection_id.clone(),
            reconcile_prefix: self.reconcile_prefix.clone(),
        }
    }
}

impl<D: OperationDescriptor> std::fmt::Debug for OperationRegistration<D> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("OperationRegistration")
            .field("operation", &D::KEY)
            .finish_non_exhaustive()
    }
}

/// The request one replica sends the owner of an operation to reconcile it.
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ReconcileRequest {
    operation_id: String,
    owner_epoch: u64,
}

impl<D> OperationRegistration<D>
where
    D: OperationDescriptor,
    D::Progress: DeserializeOwned,
    D::Output: DeserializeOwned,
{
    /// The owner-fenced handle of an execution this instance runs, including a
    /// deferred one, so code outside the handler can report progress or finish
    /// it. Another instance's execution, or one that has ended, is
    /// `ServerError::OperationNotFound`.
    pub fn control(&self, operation_id: &str) -> Result<OperationControl<D>, ServerError> {
        self.active
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(operation_id)
            .map(|execution| (execution.control)())
            .ok_or_else(|| ServerError::OperationNotFound {
                operation_id: operation_id.to_owned(),
            })
    }

    /// Ask the operation's current owner, on any instance, to enter the
    /// handler again with the stored input, caller and progress, and return
    /// the snapshot once that entry returns. A live lease is never taken
    /// over; an expired one is first claimed by ordinary recovery. A terminal
    /// operation returns its snapshot unchanged.
    pub async fn reconcile(
        &self,
        operation_id: &str,
    ) -> Result<OperationSnapshot<D::Progress, D::Output>, ServerError> {
        self.reconcile_owned(operation_id, None).await
    }

    async fn reconcile_owned(
        &self,
        operation_id: &str,
        expected_epoch: Option<u64>,
    ) -> Result<OperationSnapshot<D::Progress, D::Output>, ServerError> {
        let not_found = || ServerError::OperationNotFound {
            operation_id: operation_id.to_owned(),
        };
        let support = self.transport.current().await?;
        let repository = self.repository.pinned(support.lease.as_ref()).await?;
        let read = || async {
            repository
                .get(operation_id)
                .await?
                .filter(|current| {
                    current.record.api_id == D::API_ID
                        && current.record.operation == D::KEY
                        && current.record.deployment_id == self.deployment_id
                })
                .ok_or_else(not_found)
        };
        for _ in 0..3 {
            let mut current = read().await?;
            if current.record.snapshot.state.is_terminal() {
                return typed_snapshot(current.record.snapshot);
            }
            if expected_epoch.is_some_and(|epoch| epoch != current.record.owner_epoch) {
                return Err(ServerError::Internal(
                    "operation owner changed before reconciliation".to_owned(),
                ));
            }
            // Recovery claims an expired lease; wait for the next owner.
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
            while current
                .record
                .lease_expires_at_ms
                .is_none_or(|expiry| expiry <= now_ms())
            {
                if expected_epoch.is_some() || std::time::Instant::now() >= deadline {
                    return Err(ServerError::Internal(
                        "operation has no live owner to reconcile it".to_owned(),
                    ));
                }
                tokio::time::sleep(std::time::Duration::from_millis(250)).await;
                current = read().await?;
                if current.record.snapshot.state.is_terminal() {
                    return typed_snapshot(current.record.snapshot);
                }
            }
            let owner_epoch = current.record.owner_epoch;
            let Some(owner) = current.record.owner_connection_id.clone() else {
                continue;
            };
            if owner == self.connection_id {
                let reentry = self
                    .active
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .get(operation_id)
                    .filter(|execution| execution.owner_epoch == owner_epoch)
                    .map(|execution| execution.reentry.clone());
                if let Some(reentry) = reentry {
                    let (answer, answered) = oneshot::channel();
                    if reentry.send(answer).is_ok() {
                        if let Ok(Err(error)) = answered.await {
                            return Err(ServerError::Internal(error));
                        }
                    }
                    return typed_snapshot(read().await?.record.snapshot);
                }
            }
            if expected_epoch.is_some() {
                return Err(ServerError::Internal(
                    "reconciliation reached a non-owner executor".to_owned(),
                ));
            }
            let subject = format!(
                "{}.{}",
                self.reconcile_prefix,
                trellis_protocol::encode_subject_token(&owner)
            );
            let request = serde_json::to_vec(&ReconcileRequest {
                operation_id: operation_id.to_owned(),
                owner_epoch,
            })?;
            let reply = tokio::time::timeout(
                std::time::Duration::from_secs(30),
                support.nats.request(subject, request.into()),
            )
            .await
            .map_err(|_| ServerError::Internal("operation reconciliation timed out".to_owned()))
            .and_then(|reply| reply.map_err(|error| ServerError::Internal(error.to_string())))
            .and_then(|reply| {
                let frame: Value = serde_json::from_slice(&reply.payload)?;
                if let Some(error) = frame.get("error").and_then(Value::as_str) {
                    return Err(ServerError::Internal(error.to_owned()));
                }
                if frame.get("kind").and_then(Value::as_str) != Some("reconciled") {
                    return Err(ServerError::Internal(
                        "invalid operation reconciliation response".to_owned(),
                    ));
                }
                Ok(())
            });
            let latest = read().await?;
            let unchanged = latest.record.owner_epoch == owner_epoch
                && latest.record.owner_connection_id.as_deref() == Some(owner.as_str());
            match reply {
                Ok(()) if unchanged || latest.record.snapshot.state.is_terminal() => {
                    return typed_snapshot(latest.record.snapshot);
                }
                Err(error) if unchanged => return Err(error),
                _ => {}
            }
        }
        Err(ServerError::Internal(
            "operation owner changed during reconciliation".to_owned(),
        ))
    }

    /// Answer another instance's reconciliation request for an execution this
    /// instance owns.
    pub(crate) async fn answer_reconcile(&self, request: &[u8]) -> Bytes {
        let frame = match serde_json::from_slice::<ReconcileRequest>(request) {
            Ok(request) => match self
                .reconcile_owned(&request.operation_id, Some(request.owner_epoch))
                .await
            {
                Ok(_) => serde_json::json!({ "kind": "reconciled" }),
                Err(error) => serde_json::json!({ "error": error.to_string() }),
            },
            Err(error) => serde_json::json!({ "error": error.to_string() }),
        };
        Bytes::from(frame.to_string())
    }

    /// The subject this instance answers reconciliation requests on.
    pub(crate) fn reconcile_subject(&self) -> String {
        format!(
            "{}.{}",
            self.reconcile_prefix,
            trellis_protocol::encode_subject_token(&self.connection_id)
        )
    }
}

/// This instance's live executions by operation ID, for `control(id)` and
/// owner reconciliation.
type ActiveExecutions<D> =
    Arc<std::sync::Mutex<std::collections::HashMap<String, ActiveExecution<D>>>>;

/// One live execution this instance owns.
struct ActiveExecution<D: OperationDescriptor> {
    owner_epoch: u64,
    control: Arc<dyn Fn() -> OperationControl<D> + Send + Sync>,
    /// Asks the execution to enter its handler again; answered once that entry
    /// returns or the execution ends.
    reentry: tokio::sync::mpsc::UnboundedSender<oneshot::Sender<Result<(), String>>>,
}

/// Removes an execution from the registry when it ends, unless a later epoch
/// of the same operation already replaced it.
struct ActiveExecutionGuard<D: OperationDescriptor> {
    active: ActiveExecutions<D>,
    operation_id: String,
    owner_epoch: u64,
}

impl<D: OperationDescriptor> ActiveExecutionGuard<D> {
    fn register(
        active: &ActiveExecutions<D>,
        operation_id: &str,
        owner_epoch: u64,
        execution: ActiveExecution<D>,
    ) -> Self {
        active
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(operation_id.to_owned(), execution);
        Self {
            active: Arc::clone(active),
            operation_id: operation_id.to_owned(),
            owner_epoch,
        }
    }
}

impl<D: OperationDescriptor> Drop for ActiveExecutionGuard<D> {
    fn drop(&mut self) {
        let mut active = self
            .active
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if active
            .get(&self.operation_id)
            .is_some_and(|execution| execution.owner_epoch == self.owner_epoch)
        {
            active.remove(&self.operation_id);
        }
    }
}

impl<D: OperationDescriptor> std::fmt::Debug for OperationControl<D> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("OperationControl")
            .field("operation_ref", &self.operation_ref)
            .field("durable", &self.durable)
            .finish_non_exhaustive()
    }
}

/// The exact execution-entry admission for one acquired Operation fence.
///
/// Runs under the provider mutation gate and is called both before setup and
/// again immediately before user code so a delayed execution cannot enter after
/// a successor acquired the operation.
async fn admit_operation_execution<D>(
    repository: &KvOperationRepository,
    mutation_gate: &Arc<Mutex<()>>,
    fence: &OwnerFence,
    deployment_id: &str,
    invocation_id: &str,
) -> Result<Option<RevisionedOperationRecord>, ServerError>
where
    D: OperationDescriptor,
{
    let _guard = mutation_gate.lock().await;
    Ok(fence
        .read(repository, invocation_id)
        .await?
        .filter(|current| {
            fence.matches(&current.record)
                && current.record.api_id == D::API_ID
                && current.record.operation == D::KEY
                && current.record.deployment_id == deployment_id
                && !current.record.snapshot.state.is_terminal()
                && current
                    .record
                    .lease_expires_at_ms
                    .is_some_and(|expiry| expiry > now_ms())
                && !current.record.creator_principal_id.is_empty()
                && current.record.caller.as_ref().is_some_and(|caller| {
                    caller.principal_id == current.record.creator_principal_id
                        && caller.binding == current.record.creator_binding
                })
        }))
}

#[derive(Debug, Clone)]
struct DurableOperationControl {
    repository: KvOperationRepository,
    fence: OwnerFence,
    mutation_gate: Arc<Mutex<()>>,
    witness: Arc<TerminalWitness>,
}

/// Telemetry-only terminal witness for one acquired execution.
///
/// In-memory observation state only: it records which terminal state the
/// existing fenced mutation actually persisted for this execution, so the
/// catalog outcome is never inferred from a later unrelated record read.
#[derive(Default, Debug)]
struct TerminalWitness {
    state: std::sync::Mutex<Option<&'static str>>,
}

impl TerminalWitness {
    /// Records the outcome of a successful fenced terminal persistence.
    fn set(&self, outcome: &'static str) {
        if let Ok(mut state) = self.state.lock() {
            *state = Some(outcome);
        }
    }

    /// Returns the confirmed terminal outcome for this execution, if any.
    fn get(&self) -> Option<&'static str> {
        self.state.lock().ok().and_then(|state| *state)
    }
}

/// Bounded catalog label for one persisted terminal operation state.
fn terminal_state_label(state: OperationState) -> &'static str {
    match state {
        OperationState::Completed => "completed",
        OperationState::Failed => "failed",
        OperationState::Cancelled => "cancelled",
        OperationState::Pending | OperationState::Running => "interrupted",
    }
}

#[derive(Debug, Clone)]
struct OwnerFence {
    executor_id: String,
    connection_id: String,
    owner_epoch: u64,
    /// Shared by every clone of this execution's fence.
    retirement: Arc<FenceRetirement>,
}

/// Latched once an execution can no longer read its authoritative state.
#[derive(Debug, Default)]
struct FenceRetirement {
    retired: AtomicBool,
    notify: tokio::sync::Notify,
}

impl OwnerFence {
    fn from(record: &DurableOperationRecord) -> Result<Self, ServerError> {
        Ok(Self {
            executor_id: record
                .owner_executor_id
                .clone()
                .ok_or_else(|| ServerError::Internal("operation has no active owner".to_owned()))?,
            connection_id: record.owner_connection_id.clone().ok_or_else(|| {
                ServerError::Internal("operation has no owning connection".to_owned())
            })?,
            owner_epoch: record.owner_epoch,
            retirement: Arc::default(),
        })
    }

    fn matches(&self, record: &DurableOperationRecord) -> bool {
        !self.is_retired()
            && record.owner_executor_id.as_deref() == Some(&self.executor_id)
            && record.owner_connection_id.as_deref() == Some(&self.connection_id)
            && record.owner_epoch == self.owner_epoch
            && record
                .lease_expires_at_ms
                .is_some_and(|expiry| expiry > now_ms())
    }

    fn is_retired(&self) -> bool {
        self.retirement.retired.load(Ordering::Acquire)
    }

    /// Give up this execution's ownership for good: once authoritative state
    /// could not be read, no later write may use this fence, even if storage
    /// recovers within the lease.
    fn retire(&self) {
        self.retirement.retired.store(true, Ordering::Release);
        self.retirement.notify.notify_waiters();
    }

    /// Resolves once this fence has been retired.
    async fn retired(&self) {
        loop {
            let notified = self.retirement.notify.notified();
            if self.is_retired() {
                return;
            }
            notified.await;
        }
    }

    /// Read authoritative state, retiring the fence before a failed read
    /// reaches the handler.
    async fn read(
        &self,
        repository: &KvOperationRepository,
        operation_id: &str,
    ) -> Result<Option<RevisionedOperationRecord>, ServerError> {
        repository
            .get(operation_id)
            .await
            .inspect_err(|_| self.retire())
    }
}

type DurableOperationUpload =
    trellis_protocol::operation_record::OperationUpload<UploadTransferGrant>;

fn operation_upload_grant<D: OperationDescriptor>(
    service: &str,
    service_session_key: &str,
    connection_id: &str,
    caller: &crate::client::AuthenticatedCaller,
    max_payload: u64,
    content_type: Option<String>,
) -> Result<UploadTransferGrant, ServerError> {
    use trellis_protocol::transfer::{
        derive_transfer_subject, generate_transfer_id, negotiate_transfer_max_frame_bytes,
        TransferSubjectKind, TRANSFER_OPERATION_STREAM_LIFETIME_SECONDS,
        TRANSFER_OPERATION_UPLOAD_LIFETIME_SECONDS, TRANSFER_OPERATION_UPLOAD_MAX_BYTES,
        TRANSFER_VERSION,
    };
    let transfer_id =
        generate_transfer_id().map_err(|error| ServerError::Internal(error.to_string()))?;
    let subject = |kind| {
        derive_transfer_subject(kind, connection_id, &caller.runtime_id, &transfer_id)
            .map_err(|error| ServerError::Internal(error.to_string()))
    };
    let max_frame_bytes = negotiate_transfer_max_frame_bytes(max_payload, max_payload)
        .map_err(|error| ServerError::Internal(error.to_string()))?;
    // The provider receives the upload: offer what the process can admit.
    let (window_frames, window_bytes) = crate::data_plane::budget::ReceiveBudget::process()
        .offer(max_frame_bytes)
        .ok_or_else(|| ServerError::Internal("transfer receive capacity exhausted".to_owned()))?;
    let lifetime_seconds = if D::STREAM {
        TRANSFER_OPERATION_STREAM_LIFETIME_SECONDS
    } else {
        TRANSFER_OPERATION_UPLOAD_LIFETIME_SECONDS
    };
    Ok(UploadTransferGrant {
        origin: trellis_protocol::transfer::TransferOrigin {
            api_id: D::API_ID.to_owned(),
            action: trellis_protocol::CatalogActionIdentity {
                kind: trellis_protocol::ApiSurfaceKind::Operation,
                name: D::KEY
                    .split_once(":operation:")
                    .expect("generated canonical Operation identity")
                    .1
                    .to_owned(),
                direction: trellis_protocol::PermissionAction::Invoke,
            },
        },
        format: TRANSFER_VERSION.to_owned(),
        type_name: "TransferGrant".to_owned(),
        direction: "send".to_owned(),
        service: service.to_owned(),
        provider: super::transfer::TransferIdentity {
            connection_id: connection_id.to_owned(),
            session_key: service_session_key.to_owned(),
        },
        consumer: super::transfer::TransferIdentity {
            connection_id: caller.runtime_id.clone(),
            session_key: caller.session_public_key.clone(),
        },
        transport: super::transfer::TransferTransport::NatsStream(
            super::transfer::NatsStreamTransferTransport {
                data_subject: subject(TransferSubjectKind::UploadData)?,
                control_subject: subject(TransferSubjectKind::Control)?,
                signal_subject: subject(TransferSubjectKind::Signal)?,
                max_frame_bytes,
                window_frames,
                window_bytes,
            },
        ),
        expires_at: (OffsetDateTime::now_utc() + time::Duration::seconds(lifetime_seconds as i64))
            .format(&Rfc3339)
            .map_err(|error| ServerError::Internal(error.to_string()))?,
        transfer_id,
        max_bytes: (!D::STREAM).then_some(TRANSFER_OPERATION_UPLOAD_MAX_BYTES),
        content_type,
        metadata: Default::default(),
    })
}

async fn settle_operation_upload(
    repository: &KvOperationRepository,
    fence: &OwnerFence,
    gate: &Mutex<()>,
    operation_id: &str,
    staging: &BoundStoreResourceClient,
    staging_key: &str,
) -> Result<Option<RevisionedOperationRecord>, ServerError> {
    let _guard = gate.lock().await;
    let current = fence.read(repository, operation_id).await?.ok_or_else(|| {
        ServerError::OperationNotFound {
            operation_id: operation_id.to_owned(),
        }
    })?;
    let upload: DurableOperationUpload =
        serde_json::from_value(current.record.transfer.clone().ok_or_else(|| {
            ServerError::Internal("operation upload staging state is missing".to_owned())
        })?)?;
    if upload.state == "committed" && upload.staging_key == staging_key {
        // A failed committed reply is not a failed durable upload. Only the
        // current nonterminal owner may start (or cancel) its handler.
        return Ok((fence.matches(&current.record)
            && !current.record.snapshot.state.is_terminal())
        .then_some(current));
    }
    let owns_attempt = fence.matches(&current.record)
        && !current.record.snapshot.state.is_terminal()
        && upload.staging_key == staging_key;
    // Each replacement uses a different key. Even after owner loss, deleting
    // this uncommitted attempt cannot remove a newer attempt's staged bytes.
    // Missing output is normal when cancellation interrupted the store write.
    if staging.metadata(staging_key).await?.is_some() {
        staging.delete(staging_key).await?;
    }
    if !owns_attempt {
        return Ok(None);
    }
    // Cancellation forbids every non-Cancelled CAS. Cleanup must not depend
    // on such an intermediate write; the unique attempt key and mutation gate
    // prevent this delete from racing the local final commit or a replacement.
    let Some(current) = fence.read(repository, operation_id).await? else {
        return Ok(None);
    };
    let mut upload: DurableOperationUpload =
        serde_json::from_value(current.record.transfer.clone().ok_or_else(|| {
            ServerError::Internal("operation upload staging state is missing".to_owned())
        })?)?;
    if !fence.matches(&current.record)
        || current.record.snapshot.state.is_terminal()
        || upload.staging_key != staging_key
    {
        return Ok(None);
    }
    if current.record.cancellation_requested {
        return Ok(Some(current));
    }
    upload.state = "invalid".to_owned();
    upload.size = None;
    upload.digest = None;
    upload.updated_at = None;
    let mut record = current.record;
    record.revision += 1;
    // The next ordinary Start can claim immediately and restart at zero.
    record.lease_expires_at_ms = Some(now_ms());
    record.transfer = Some(serde_json::to_value(upload)?);
    let settled = repository
        .compare_exchange(
            current.revision,
            &fence.executor_id,
            fence.owner_epoch,
            record,
        )
        .await;
    match settled {
        Ok(_) => Ok(None),
        Err(ServerError::OperationAlreadyTerminal { state, .. }) if state == "cancelled" => {
            // A real cancellation can win between the read and CAS. Its output
            // is already removed; hand cleanup to the still-current owner.
            Ok(fence
                .read(repository, operation_id)
                .await?
                .filter(|current| {
                    fence.matches(&current.record)
                        && current.record.cancellation_requested
                        && !current.record.snapshot.state.is_terminal()
                }))
        }
        Err(error) => Err(error),
    }
}

async fn coalesce_operation_upload_progress(
    repository: KvOperationRepository,
    fence: OwnerFence,
    gate: Arc<Mutex<()>>,
    operation_id: String,
    mut receiver: watch::Receiver<Option<(OperationTransferProgress, tokio::time::Instant)>>,
    mut stop: oneshot::Receiver<()>,
    checkpoint_bytes: Arc<AtomicU64>,
) -> Result<Option<OperationTransferProgress>, ServerError> {
    let mut persisted_bytes = 0;
    let mut deadline = None;
    loop {
        let progress = receiver.borrow_and_update().clone();
        if progress
            .as_ref()
            .is_some_and(|value| value.0.transferred_bytes > persisted_bytes)
        {
            let due = progress.as_ref().expect("pending progress exists").1
                + std::time::Duration::from_millis(250);
            deadline = Some(due);
            if progress.as_ref().is_some_and(|value| {
                value.0.transferred_bytes.saturating_sub(persisted_bytes) >= 1024 * 1024
            }) || tokio::time::Instant::now() >= due
            {
                let progress = progress.expect("pending progress exists").0;
                // Newer submissions retain their own first-pending timestamp
                // while this checkpoint awaits its transaction.
                checkpoint_bytes.store(progress.transferred_bytes, Ordering::Relaxed);
                let _guard = gate.lock().await;
                let current = fence
                    .read(&repository, &operation_id)
                    .await?
                    .ok_or_else(|| ServerError::OperationNotFound {
                        operation_id: operation_id.clone(),
                    })?;
                if !fence.matches(&current.record)
                    || current.record.snapshot.state.is_terminal()
                    || current.record.cancellation_requested
                {
                    return Err(ServerError::Internal(
                        "operation owner fence is stale".to_owned(),
                    ));
                }
                let mut record = current.record;
                if record
                    .snapshot
                    .transfer
                    .as_ref()
                    .is_none_or(|previous| previous.transferred_bytes < progress.transferred_bytes)
                {
                    record.revision += 1;
                    record.snapshot.revision += 1;
                    record.snapshot.updated_at = Some(now_timestamp());
                    record.snapshot.transfer = Some(progress.clone());
                    repository
                        .compare_exchange(
                            current.revision,
                            &fence.executor_id,
                            fence.owner_epoch,
                            record,
                        )
                        .await?;
                }
                persisted_bytes = progress.transferred_bytes;
                deadline = None;
                continue;
            }
        }
        tokio::select! {
            biased;
            _ = &mut stop => return Ok(receiver.borrow().clone().map(|value| value.0)),
            changed = receiver.changed() => {
                if changed.is_err() { return Ok(receiver.borrow().clone().map(|value| value.0)); }
            }
            _ = async {
                match deadline {
                    Some(due) => tokio::time::sleep_until(due).await,
                    None => std::future::pending().await,
                }
            } => {}
        }
    }
}

async fn persist_operation_upload(
    repository: KvOperationRepository,
    fence: OwnerFence,
    gate: Arc<Mutex<()>>,
    operation_id: String,
    info: FileTransferInfo,
    progress: Option<OperationTransferProgress>,
) -> Result<(), ServerError> {
    let _guard = gate.lock().await;
    let current =
        repository
            .get(&operation_id)
            .await?
            .ok_or_else(|| ServerError::OperationNotFound {
                operation_id: operation_id.clone(),
            })?;
    if !fence.matches(&current.record)
        || current.record.snapshot.state.is_terminal()
        || current.record.cancellation_requested
    {
        return Err(ServerError::Internal(
            "operation owner fence is stale".to_owned(),
        ));
    }
    let mut record = current.record;
    let mut upload: DurableOperationUpload =
        serde_json::from_value(record.transfer.clone().ok_or_else(|| {
            ServerError::Internal("operation upload staging state is missing".to_owned())
        })?)?;
    upload.state = if upload.state == "streaming" {
        "streamed"
    } else {
        "committed"
    }
    .to_owned();
    upload.file_info = Some(serde_json::to_value(&info)?);
    upload.size = Some(info.size);
    upload.digest = Some(info.digest);
    upload.updated_at = Some(info.updated_at);
    upload.content_type = info.content_type;
    record.revision += 1;
    record.snapshot.revision += 1;
    record.snapshot.state = OperationState::Running;
    record.snapshot.updated_at = Some(now_timestamp());
    let progress = progress.unwrap_or(OperationTransferProgress {
        chunk_index: 0,
        chunk_bytes: 0,
        transferred_bytes: 0,
    });
    if progress.transferred_bytes != info.size {
        return Err(ServerError::Internal(
            "final operation upload progress does not match stored size".to_owned(),
        ));
    }
    record.snapshot.transfer = Some(progress);
    record.transfer = Some(serde_json::to_value(upload)?);
    repository
        .compare_exchange(
            current.revision,
            &fence.executor_id,
            fence.owner_epoch,
            record,
        )
        .await?;
    Ok(())
}

/// Fail a `stream` Operation whose bytes went to an execution that no longer
/// owns it. Nothing was staged, so there is nothing to replay.
async fn fail_interrupted_stream<D>(
    repository: &KvOperationRepository,
    fence: &OwnerFence,
    gate: &Arc<Mutex<()>>,
    operation_id: &str,
) -> Result<OperationSnapshot<D::Progress, D::Output>, ServerError>
where
    D: OperationDescriptor,
    D::Progress: DeserializeOwned,
    D::Output: DeserializeOwned,
{
    durable_snapshot_update::<D>(
        repository,
        fence,
        gate,
        operation_id,
        SnapshotUpdate {
            state: OperationState::Failed,
            progress: None,
            output: None,
            error: Some(OperationError {
                error_type: "OperationStreamInterrupted".to_owned(),
                message: "the stream upload was interrupted; start a new Operation to resend it"
                    .to_owned(),
                fields: Box::default(),
            }),
            cancellation_requested: false,
        },
        None,
    )
    .await
}

impl<D> OperationControl<D>
where
    D: OperationDescriptor,
    D::Progress: Serialize + DeserializeOwned + Send + 'static,
    D::Output: Serialize + DeserializeOwned + Send + 'static,
{
    /// The complete reference a caller resumes this operation with, for example
    /// in a return URL the handler builds.
    pub fn operation_ref(&self) -> &OperationRefData {
        &self.operation_ref
    }

    /// Return a read-only observer that child work can clone and join before the handler returns.
    pub fn cancellation(&self) -> OperationCancellation {
        self.cancellation.clone()
    }

    async fn committed_upload(&self) -> Result<Option<(FileTransferInfo, String)>, ServerError> {
        let record = self
            .durable
            .fence
            .read(&self.durable.repository, &self.operation_ref.id)
            .await?
            .ok_or_else(|| ServerError::OperationNotFound {
                operation_id: self.operation_ref.id.clone(),
            })?
            .record;
        if !self.durable.fence.matches(&record) {
            return Err(ServerError::Internal(
                "operation owner fence is stale".to_owned(),
            ));
        }
        let Some(upload) = record.transfer else {
            return Ok(None);
        };
        let upload: DurableOperationUpload = serde_json::from_value(upload)?;
        if !matches!(upload.state.as_str(), "committed" | "streamed") {
            return Err(ServerError::Internal(
                "operation upload is not committed".to_owned(),
            ));
        }
        let info = serde_json::from_value(upload.file_info.ok_or_else(|| {
            ServerError::Internal("committed upload logical metadata is missing".to_owned())
        })?)?;
        Ok(Some((info, upload.staging_key)))
    }

    /// Take the live upload of a `stream` Operation as a backpressured reader.
    ///
    /// Returns `None` for an Operation without a stream upload, or after the
    /// reader was already taken. Bytes arrive as the caller sends them, before
    /// the object is verified; end of file means the caller's final sequence,
    /// size and SHA-256 digest were verified and the delivery was durably
    /// recorded. Read errors mean the transfer failed. Read to end of file
    /// before completing: a stream cannot be replayed, so an interrupted
    /// Operation fails and its caller must start a new one.
    pub fn take_upload_stream(&self) -> Option<super::transfer::OperationUploadStream> {
        self.upload_stream
            .lock()
            .ok()
            .and_then(|mut slot| slot.take())
    }

    /// Return logical metadata for the runtime-owned committed upload.
    ///
    /// For a `stream` Operation this is available once its stream reached end
    /// of file.
    pub async fn upload(&self) -> Result<Option<FileTransferInfo>, ServerError> {
        Ok(self.committed_upload().await?.map(|(info, _)| info))
    }

    /// Open this operation's committed staged upload as a backpressured reader.
    ///
    /// Returns `None` for an operation without an upload. The reader is valid
    /// only while staging retains the object; read errors surface as I/O errors.
    pub async fn open_staged_upload(
        &self,
    ) -> Result<Option<impl tokio::io::AsyncRead + Unpin + Send>, ServerError> {
        if D::STREAM {
            return Err(ServerError::Internal(
                "stream Operations stage no upload; use take_upload_stream".to_owned(),
            ));
        }
        let Some((upload, staging_key)) = self.committed_upload().await? else {
            return Ok(None);
        };
        let object = self.staging.open(&staging_key).await?.ok_or_else(|| {
            ServerError::Internal("committed operation upload is missing from staging".to_owned())
        })?;
        if object.info().size as u64 != upload.size
            || !object.info().digest.as_deref().is_some_and(|digest| {
                super::transfer::transfer_digests_match(digest, &upload.digest)
            })
        {
            return Err(ServerError::Internal(
                "committed operation upload metadata does not match staging".to_owned(),
            ));
        }
        Ok(Some(object))
    }
    /// Keep owning this operation after the handler returns without a terminal
    /// state. The lease stays renewed until code holding
    /// [`OperationRegistration::control`] completes, fails or cancels it, or
    /// [`OperationRegistration::reconcile`] enters the handler again. Without
    /// this, a handler that returns `Ok(())` early lets its lease lapse and
    /// recovery runs it again. A caller's cancellation also enters the handler
    /// again, with [`Self::cancellation`] already set, and its return settles
    /// the operation as cancelled.
    pub fn defer(&self) {
        self.deferred.store(true, Ordering::SeqCst);
    }

    /// Mark the operation as started/running.
    #[doc = concat!("Asynchronous Trellis API operation `", stringify!(started), "`.")]
    pub async fn started(&self) -> Result<OperationSnapshot<D::Progress, D::Output>, ServerError> {
        self.update(OperationState::Running, None, None, None).await
    }

    /// Publish typed operation progress and mark the operation as running.
    #[doc = concat!("Asynchronous Trellis API operation `", stringify!(progress), "`.")]
    pub async fn progress(
        &self,
        progress: D::Progress,
    ) -> Result<OperationSnapshot<D::Progress, D::Output>, ServerError> {
        self.update(
            OperationState::Running,
            Some(serde_json::to_value(progress)?),
            None,
            None,
        )
        .await
    }

    /// Emit a validated live-only update without changing the durable snapshot.
    pub async fn emit_update(
        &self,
        update: D::Update,
    ) -> Result<crate::client::OperationUpdateEvent<D::Update>, ServerError>
    where
        D::UpdateEvidence: crate::client::HasOperationUpdates,
        D::Update: Clone,
    {
        let schemas = self.schemas.get()?;
        let update_schema =
            schemas
                .update
                .as_ref()
                .ok_or_else(|| ServerError::InvalidOperationControlAction {
                    subject: D::SUBJECT.to_owned(),
                    action: "update".to_owned(),
                })?;
        let update_value = serde_json::to_value(&update)?;
        update_schema.validate(&update_value)?;
        let durable = &self.durable;
        let _guard = durable.mutation_gate.lock().await;
        let current = durable
            .fence
            .read(&durable.repository, &self.operation_ref.id)
            .await?
            .ok_or_else(|| ServerError::OperationNotFound {
                operation_id: self.operation_ref.id.clone(),
            })?;
        if current.record.snapshot.state.is_terminal() {
            return Err(operation_terminal_error(&current.record));
        }
        if !durable.fence.matches(&current.record) {
            return Err(ServerError::Internal(
                "operation owner fence is stale".to_owned(),
            ));
        }
        let sequence = self.next_update_sequence.fetch_add(1, Ordering::Relaxed);
        let timestamp = now_timestamp();
        let publisher = self.publisher.as_ref().ok_or_else(|| {
            ServerError::Internal(
                "operation update publisher authentication is unavailable".to_owned(),
            )
        })?;
        let reply = self.nats.new_inbox();
        let owner_connection_id = current.record.owner_connection_id.clone().ok_or_else(|| {
            ServerError::Internal("operation owner connection is missing".to_owned())
        })?;
        let payload = serde_json::to_vec(&OperationUpdateEnvelope {
            operation_id: self.operation_ref.id.clone(),
            api_id: D::API_ID.to_owned(),
            operation: D::KEY.to_owned(),
            deployment_id: current.record.deployment_id.clone(),
            owner_executor_id: durable.fence.executor_id.clone(),
            owner_connection_id,
            owner_epoch: durable.fence.owner_epoch.to_string(),
            sequence: sequence.to_string(),
            occurred_at: timestamp.clone(),
            update: update_value,
        })?;
        let authorization = publisher.authorization_owner();
        let authority = authorization
            .own_authority()
            .map_err(|error| ServerError::Internal(error.to_string()))?;
        authorization
            .assert_current(&authority)
            .map_err(|error| ServerError::Internal(error.to_string()))?;
        let api = authority
            .authority()
            .apis
            .iter()
            .find(|api| api.api_id == D::API_ID)
            .ok_or_else(|| {
                ServerError::Internal("operation update API authority is unavailable".into())
            })?;
        let request = trellis_protocol::SessionRequest {
            authority_digest: authority.digest().to_owned(),
            api_id: D::API_ID.to_owned(),
            api_generation: api.generation,
            accepted_revision: api.accepted_revision,
            action: D::KEY
                .split_once(":operation:")
                .expect("generated canonical Operation identity")
                .1
                .to_owned(),
            subject: self.update_subject.clone(),
            reply_subject: Some(reply.clone()),
            request_id: crate::client::new_request_id(),
            issued_at: crate::client::now_iat_seconds() as i64,
        };
        let auth = publisher.auth_handle();
        let (proof, _) = auth
            .create_request_proof(&request, &payload)
            .map_err(|error| ServerError::Internal(error.to_string()))?;
        let mut headers = async_nats::HeaderMap::new();
        headers.insert(
            "Trellis-Session-Request",
            serde_json::to_string(&request)?.as_str(),
        );
        headers.insert("authorization-context", request.authority_digest.as_str());
        headers.insert("session-key", auth.session_key.as_str());
        headers.insert("proof", proof.as_str());
        headers.insert("request-id", request.request_id.as_str());
        headers.insert("iat", request.issued_at.to_string().as_str());
        headers.insert(
            "Trellis-Api-Generation",
            request.api_generation.get().to_string().as_str(),
        );
        headers.insert(
            "Trellis-Accepted-Revision",
            request.accepted_revision.get().to_string().as_str(),
        );
        self.nats
            .publish_with_reply_and_headers(
                self.update_subject.clone(),
                reply,
                headers,
                payload.into(),
            )
            .await
            .map_err(|error| ServerError::Internal(error.to_string()))?;
        self.nats
            .flush()
            .await
            .map_err(|error| ServerError::Internal(error.to_string()))?;
        Ok(crate::client::OperationUpdateEvent {
            operation_id: self.operation_ref.id.clone(),
            sequence,
            timestamp,
            update,
        })
    }

    /// Complete the operation with typed output.
    #[doc = concat!("Asynchronous Trellis API operation `", stringify!(complete), "`.")]
    pub async fn complete(
        &self,
        output: D::Output,
    ) -> Result<OperationSnapshot<D::Progress, D::Output>, ServerError> {
        self.update(
            OperationState::Completed,
            None,
            Some(serde_json::to_value(output)?),
            None,
        )
        .await
    }

    /// Fail the operation with a typed failure payload.
    pub async fn fail(
        &self,
        error: D::Error,
    ) -> Result<OperationSnapshot<D::Progress, D::Output>, ServerError>
    where
        D::Error: OperationFailureLike,
    {
        self.update(
            OperationState::Failed,
            None,
            None,
            Some(OperationError {
                error_type: error.error_type().to_string(),
                message: error.message(),
                fields: Box::new(error.fields()),
            }),
        )
        .await
    }

    /// Attach operation completion to a service-owned async task.
    ///
    /// The attached task is expected to drive operation lifecycle updates through
    /// this control handle or another service-owned control path. After the task
    /// returns, the operation must have a terminal snapshot.
    pub async fn attach<Fut, E>(
        &self,
        task: Fut,
    ) -> Result<OperationSnapshot<D::Progress, D::Output>, ServerError>
    where
        Fut: Future<Output = Result<(), E>>,
        E: std::fmt::Display,
    {
        task.await.map_err(|error| {
            ServerError::Internal(format!("attached operation task failed: {error}"))
        })?;
        let record = self
            .durable
            .fence
            .read(&self.durable.repository, &self.operation_ref.id)
            .await?
            .ok_or_else(|| ServerError::OperationNotFound {
                operation_id: self.operation_ref.id.clone(),
            })?;
        if !self.durable.fence.matches(&record.record) {
            return Err(ServerError::Internal(
                "operation owner fence is stale".to_owned(),
            ));
        }
        let snapshot = typed_snapshot(record.record.snapshot)?;
        if snapshot.state.is_terminal() {
            Ok(snapshot)
        } else {
            Err(ServerError::Internal(
                "attached operation task completed without terminal operation state".to_string(),
            ))
        }
    }

    /// Cancel the operation.
    #[doc = concat!("Asynchronous Trellis API operation `", stringify!(cancel), "`.")]
    pub async fn cancel(&self) -> Result<OperationSnapshot<D::Progress, D::Output>, ServerError> {
        if !D::CANCELABLE {
            return Err(ServerError::OperationUnsupportedControl {
                operation: D::KEY.to_string(),
                action: "cancel".to_string(),
            });
        }
        let durable = &self.durable;
        let _guard = durable.mutation_gate.lock().await;
        let current = durable
            .fence
            .read(&durable.repository, &self.operation_ref.id)
            .await?
            .ok_or_else(|| ServerError::OperationNotFound {
                operation_id: self.operation_ref.id.clone(),
            })?;
        // Repository CAS checks the stored owner, not this execution's
        // retirement, so every write checks the live fence first.
        if !durable.fence.matches(&current.record) {
            return Err(ServerError::Internal(
                "operation owner fence is stale".to_owned(),
            ));
        }
        if current.record.snapshot.state.is_terminal() {
            return Err(operation_terminal_error(&current.record));
        }
        if current.record.cancellation_requested {
            return typed_snapshot(current.record.snapshot);
        }
        let mut record = current.record;
        record.revision += 1;
        record.cancellation_requested = true;
        record.cancellation_requested_at = Some(now_timestamp());
        record.snapshot.updated_at = Some(now_timestamp());
        let updated = durable
            .repository
            .compare_exchange(
                current.revision,
                &durable.fence.executor_id,
                durable.fence.owner_epoch,
                record,
            )
            .await?;
        typed_snapshot(updated.record.snapshot)
    }

    /// Iterate accepted signals for this operation from this subscription onward.
    #[doc = concat!("Asynchronous Trellis API operation `", stringify!(signals), "`.")]
    pub async fn signals(
        &self,
    ) -> Result<BoxStream<'static, Result<OperationSignal, ServerError>>, ServerError> {
        let durable = &self.durable;
        let state = (
            durable.repository.clone(),
            durable.fence.clone(),
            Arc::clone(&durable.mutation_gate),
            self.operation_ref.id.clone(),
            0_u64,
        );
        Ok(Box::pin(stream::unfold(
            state,
            |(repository, fence, gate, id, mut sequence)| async move {
                loop {
                    let _guard = gate.lock().await;
                    let current = match fence.read(&repository, &id).await {
                        Ok(Some(current)) => current,
                        Ok(None) => {
                            return Some((
                                Err(ServerError::OperationNotFound {
                                    operation_id: id.clone(),
                                }),
                                (repository, fence, Arc::clone(&gate), id, sequence),
                            ))
                        }
                        Err(error) => {
                            return Some((
                                Err(error),
                                (repository, fence, Arc::clone(&gate), id, sequence),
                            ))
                        }
                    };
                    if !fence.matches(&current.record) {
                        return Some((
                            Err(ServerError::Internal(
                                "operation owner fence is stale".to_owned(),
                            )),
                            (repository, fence, Arc::clone(&gate), id, sequence),
                        ));
                    }
                    if current.record.cancellation_requested {
                        // A cancelled operation stops handing out signals, so a
                        // handler waiting for one observes the request and
                        // returns to let the runtime finalize the cancellation.
                        return None;
                    }
                    if let Some(signal) = current
                        .record
                        .signals
                        .iter()
                        .find(|signal| !signal.acknowledged && signal.sequence > sequence)
                        .cloned()
                    {
                        sequence = signal.sequence;
                        let input = Some(signal.payload.clone());
                        return Some((
                            Ok(OperationSignal {
                                operation_id: id.clone(),
                                signal_sequence: sequence,
                                signal: signal.name,
                                input,
                                accepted_at: signal.accepted_at,
                            }),
                            (repository, fence, Arc::clone(&gate), id, sequence),
                        ));
                    }
                    drop(_guard);
                    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                }
            },
        )))
    }

    /// Durably acknowledge a signal after the handler has accepted its side effects.
    pub async fn acknowledge_signal(&self, sequence: u64) -> Result<(), ServerError> {
        let durable = &self.durable;
        let _guard = durable.mutation_gate.lock().await;
        let current = durable
            .fence
            .read(&durable.repository, &self.operation_ref.id)
            .await?
            .ok_or_else(|| ServerError::OperationNotFound {
                operation_id: self.operation_ref.id.clone(),
            })?;
        if !durable.fence.matches(&current.record) {
            return Err(ServerError::Internal(
                "operation owner fence is stale".to_owned(),
            ));
        }
        if current.record.snapshot.state.is_terminal() {
            return Err(operation_terminal_error(&current.record));
        }
        let mut record = current.record;
        let signal = record
            .signals
            .iter_mut()
            .find(|signal| signal.sequence == sequence)
            .ok_or_else(|| {
                ServerError::Internal(format!("operation signal {sequence} was not found"))
            })?;
        if signal.acknowledged {
            return Ok(());
        }
        signal.acknowledged = true;
        record.revision += 1;
        durable
            .repository
            .compare_exchange(
                current.revision,
                &durable.fence.executor_id,
                durable.fence.owner_epoch,
                record,
            )
            .await?;
        Ok(())
    }

    async fn update(
        &self,
        state: OperationState,
        progress: Option<Value>,
        output: Option<Value>,
        error: Option<OperationError>,
    ) -> Result<OperationSnapshot<D::Progress, D::Output>, ServerError> {
        let durable = &self.durable;
        let updated = durable_snapshot_update::<D>(
            &durable.repository,
            &durable.fence,
            &durable.mutation_gate,
            &self.operation_ref.id,
            SnapshotUpdate {
                state: state.clone(),
                progress,
                output,
                error,
                cancellation_requested: state == OperationState::Cancelled,
            },
            Some(&durable.witness),
        )
        .await?;
        Ok(updated)
    }
}

fn typed_snapshot<TProgress, TOutput>(
    snapshot: OperationSnapshot<Value, Value>,
) -> Result<OperationSnapshot<TProgress, TOutput>, ServerError>
where
    TProgress: DeserializeOwned,
    TOutput: DeserializeOwned,
{
    Ok(OperationSnapshot {
        id: snapshot.id,
        service: snapshot.service,
        operation: snapshot.operation,
        revision: snapshot.revision,
        state: snapshot.state,
        created_at: snapshot.created_at,
        updated_at: snapshot.updated_at,
        completed_at: snapshot.completed_at,
        progress: snapshot.progress.map(serde_json::from_value).transpose()?,
        transfer: snapshot.transfer,
        output: snapshot.output.map(serde_json::from_value).transpose()?,
        error: snapshot.error,
    })
}

fn now_timestamp() -> String {
    OffsetDateTime::now_utc()
        .format(&Rfc3339)
        .unwrap_or_else(|_| "1970-01-01T00:00:00Z".to_string())
}

fn now_ms() -> i64 {
    OffsetDateTime::now_utc().unix_timestamp_nanos() as i64 / 1_000_000
}

struct SnapshotUpdate {
    state: OperationState,
    progress: Option<Value>,
    output: Option<Value>,
    error: Option<OperationError>,
    cancellation_requested: bool,
}

async fn durable_snapshot_update<D: OperationDescriptor>(
    repository: &KvOperationRepository,
    fence: &OwnerFence,
    gate: &Mutex<()>,
    operation_id: &str,
    update: SnapshotUpdate,
    witness: Option<&TerminalWitness>,
) -> Result<OperationSnapshot<D::Progress, D::Output>, ServerError>
where
    D::Progress: DeserializeOwned,
    D::Output: DeserializeOwned,
{
    let SnapshotUpdate {
        state,
        progress,
        output,
        error,
        cancellation_requested,
    } = update;
    let _guard = gate.lock().await;
    let current = fence.read(repository, operation_id).await?.ok_or_else(|| {
        ServerError::OperationNotFound {
            operation_id: operation_id.to_owned(),
        }
    })?;
    let mut record = current.record;
    if record.snapshot.state.is_terminal() || record.cancellation_requested {
        return Err(operation_terminal_error(&record));
    }
    if !fence.matches(&record) {
        return Err(ServerError::Internal(
            "operation owner fence is stale".to_owned(),
        ));
    }
    record.revision += 1;
    if cancellation_requested && !record.cancellation_requested {
        record.cancellation_requested_at = Some(now_timestamp());
    }
    record.cancellation_requested |= cancellation_requested;
    record.snapshot.revision += 1;
    record.snapshot.state = state.clone();
    record.snapshot.updated_at = Some(now_timestamp());
    if state.is_terminal() {
        record.snapshot.completed_at = record.snapshot.updated_at.clone();
    }
    if progress.is_some() {
        record.snapshot.progress = progress;
    }
    if output.is_some() {
        record.snapshot.output = output;
    }
    if error.is_some() {
        record.snapshot.error = error;
    }
    let updated = repository
        .compare_exchange(
            current.revision,
            &fence.executor_id,
            fence.owner_epoch,
            record,
        )
        .await?;
    if state.is_terminal() {
        if let Some(witness) = witness {
            witness.set(terminal_state_label(state));
        }
    }
    typed_snapshot(updated.record.snapshot)
}

async fn finalize_cancellation<D: OperationDescriptor>(
    repository: &KvOperationRepository,
    fence: &OwnerFence,
    gate: &Mutex<()>,
    operation_id: &str,
    witness: Option<&TerminalWitness>,
) -> Result<OperationSnapshot<D::Progress, D::Output>, ServerError>
where
    D::Progress: DeserializeOwned,
    D::Output: DeserializeOwned,
{
    let _guard = gate.lock().await;
    let current = fence.read(repository, operation_id).await?.ok_or_else(|| {
        ServerError::OperationNotFound {
            operation_id: operation_id.to_owned(),
        }
    })?;
    if current.record.snapshot.state.is_terminal() {
        return typed_snapshot(current.record.snapshot);
    }
    if !current.record.cancellation_requested {
        return Err(ServerError::Internal(
            "operation cancellation was not requested".to_owned(),
        ));
    }
    if !fence.matches(&current.record) {
        return Err(ServerError::Internal(
            "operation owner fence is stale".to_owned(),
        ));
    }
    let mut record = current.record;
    record.revision += 1;
    record.snapshot.state = OperationState::Cancelled;
    record.snapshot.updated_at = Some(now_timestamp());
    record.snapshot.completed_at = record.snapshot.updated_at.clone();
    let updated = repository
        .compare_exchange(
            current.revision,
            &fence.executor_id,
            fence.owner_epoch,
            record,
        )
        .await?;
    if let Some(witness) = witness {
        witness.set("cancelled");
    }
    typed_snapshot(updated.record.snapshot)
}

fn operation_terminal_error(record: &DurableOperationRecord) -> ServerError {
    ServerError::OperationAlreadyTerminal {
        operation_id: record.invocation_id.clone(),
        state: if record.cancellation_requested {
            "cancelled".to_owned()
        } else {
            match record.snapshot.state {
                OperationState::Pending => "pending",
                OperationState::Running => "running",
                OperationState::Completed => "completed",
                OperationState::Failed => "failed",
                OperationState::Cancelled => "cancelled",
            }
            .to_owned()
        },
    }
}

/// Records one observed operation ownership result.
fn record_ownership_event(action: &'static str, ok: bool) {
    crate::telemetry::instruments::add_counter(
        crate::telemetry::instruments::CounterFamily::OperationOwnershipEvents,
        1,
        &[
            crate::telemetry::KeyValue::new("trellis.action", action),
            crate::telemetry::KeyValue::new("trellis.outcome", if ok { "ok" } else { "error" }),
        ],
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use trellis_protocol::{PrincipalKind, SessionBinding};

    struct TestUploadOp<const STREAM: bool>;

    impl<const STREAM: bool> OperationDescriptor for TestUploadOp<STREAM> {
        type Input = Value;
        type Progress = Value;
        type Output = Value;
        type Update = Value;
        type UpdateEvidence = crate::client::NoOperationUpdates;
        type Error = OperationFailure;

        const API_ID: &'static str = "example.test.v1";
        const KEY: &'static str = "example.test@v1:operation:Ingest";
        const SUBJECT: &'static str = "example.test.v1.operation.ingest";
        const CANCELABLE: bool = true;
        const UPLOAD: bool = true;
        const STREAM: bool = STREAM;
        const INPUT_SCHEMA_JSON: &'static str = "{}";
        const PROGRESS_SCHEMA_JSON: Option<&'static str> = None;
        const OUTPUT_SCHEMA_JSON: &'static str = "{}";
        const UPDATE_SCHEMA_JSON: Option<&'static str> = None;
        const SIGNAL_INPUT_SCHEMAS_JSON: &'static str = "{}";
    }

    fn test_caller() -> crate::client::AuthenticatedCaller {
        crate::client::AuthenticatedCaller {
            authority_digest: "digest".to_owned(),
            principal_id: "U01J00000000000000000000001".to_owned(),
            principal_kind: PrincipalKind::User,
            binding: SessionBinding::Browser {
                client_id: "trellis.cli".to_owned(),
                origin: "https://localhost".to_owned(),
            },
            authorization_session_id: "SE01J00000000000000000000002".to_owned(),
            runtime_id: "runtime-1".to_owned(),
            session_public_key: "key-1".to_owned(),
            inbox_prefix: "inbox.1".to_owned(),
            login_session_id: None,
            oauth_grant_id: None,
            capabilities: Vec::new(),
            apis: Vec::new(),
            user: None,
        }
    }

    #[test]
    fn operation_upload_grant_omits_staging_cap_for_stream_operations() {
        let caller = test_caller();
        let before = OffsetDateTime::now_utc();
        let stream_grant = operation_upload_grant::<TestUploadOp<true>>(
            "service", "svc-key", "conn-1", &caller, 1_048_576, None,
        )
        .expect("stream operation upload grant");
        let staged_grant = operation_upload_grant::<TestUploadOp<false>>(
            "service", "svc-key", "conn-1", &caller, 1_048_576, None,
        )
        .expect("staged operation upload grant");

        assert_eq!(stream_grant.max_bytes, None);
        assert_eq!(
            staged_grant.max_bytes,
            Some(trellis_protocol::transfer::TRANSFER_OPERATION_UPLOAD_MAX_BYTES)
        );

        let stream_expiry = OffsetDateTime::parse(&stream_grant.expires_at, &Rfc3339).unwrap();
        let staged_expiry = OffsetDateTime::parse(&staged_grant.expires_at, &Rfc3339).unwrap();
        assert!((stream_expiry - before).whole_seconds() >= 3_590);
        assert!((staged_expiry - before).whole_seconds() <= 905);
    }
}
