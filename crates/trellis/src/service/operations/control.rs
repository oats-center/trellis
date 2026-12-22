use super::*;

#[doc = concat!("Trellis API operation `", stringify!(control_subject), "`.")]
pub fn control_subject(subject: &str) -> String {
    format!("{subject}.control")
}

pub(super) fn operation_update_subject<D: OperationDescriptor>(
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
pub(super) struct OperationUpdateEnvelope {
    pub(super) operation_id: String,
    pub(super) api_id: String,
    pub(super) operation: String,
    pub(super) deployment_id: String,
    pub(super) owner_executor_id: String,
    pub(super) owner_connection_id: String,
    pub(super) owner_epoch: String,
    pub(super) sequence: String,
    pub(super) occurred_at: String,
    pub(super) update: Value,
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
    pub(super) receiver: tokio::sync::watch::Receiver<Option<OperationCancellationReason>>,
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
    pub(super) operation_ref: OperationRefData,
    pub(super) durable: DurableOperationControl,
    pub(super) nats: async_nats::Client,
    /// Pins the accepting generation for the accepted execution's lifetime.
    pub(super) _lease: Option<crate::client::TransportLease>,
    pub(super) staging: BoundStoreResourceClient,
    pub(super) publisher: Option<Arc<crate::client::TrellisClient>>,
    pub(super) update_subject: String,
    pub(super) next_update_sequence: Arc<AtomicU64>,
    pub(super) schemas: Arc<crate::service::schema_validation::PreparedOperationSchemas>,
    pub(super) cancellation: OperationCancellation,
    /// Live upload of a `stream` Operation, taken once by its handler.
    pub(super) upload_stream:
        std::sync::Mutex<Option<crate::service::transfer::OperationUploadStream>>,
    /// Set by [`OperationControl::defer`] for the running handler entry.
    pub(super) deferred: Arc<AtomicBool>,
    pub(super) _descriptor: PhantomData<fn() -> D>,
}

/// A registered Operation handler's owner-side controls, returned by its
/// generated `register_<operation>`.
pub struct OperationRegistration<D: OperationDescriptor> {
    pub(super) active: ActiveExecutions<D>,
    pub(super) repository: KvOperationRepository,
    pub(super) transport: OperationTransport,
    pub(super) deployment_id: String,
    pub(super) connection_id: String,
    /// `<operation subject>.reconcile`; an owner listens under its own token.
    pub(super) reconcile_prefix: String,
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
pub(super) struct ReconcileRequest {
    pub(super) operation_id: String,
    pub(super) owner_epoch: u64,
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

    pub(super) async fn reconcile_owned(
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
pub(super) type ActiveExecutions<D> =
    Arc<std::sync::Mutex<std::collections::HashMap<String, ActiveExecution<D>>>>;

/// One live execution this instance owns.
pub(super) struct ActiveExecution<D: OperationDescriptor> {
    pub(super) owner_epoch: u64,
    pub(super) control: Arc<dyn Fn() -> OperationControl<D> + Send + Sync>,
    /// Asks the execution to enter its handler again; answered once that entry
    /// returns or the execution ends.
    pub(super) reentry: tokio::sync::mpsc::UnboundedSender<oneshot::Sender<Result<(), String>>>,
}

/// Removes an execution from the registry when it ends, unless a later epoch
/// of the same operation already replaced it.
pub(super) struct ActiveExecutionGuard<D: OperationDescriptor> {
    pub(super) active: ActiveExecutions<D>,
    pub(super) operation_id: String,
    pub(super) owner_epoch: u64,
}

impl<D: OperationDescriptor> ActiveExecutionGuard<D> {
    pub(super) fn register(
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
pub(super) async fn admit_operation_execution<D>(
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
pub(super) struct DurableOperationControl {
    pub(super) repository: KvOperationRepository,
    pub(super) fence: OwnerFence,
    pub(super) mutation_gate: Arc<Mutex<()>>,
    pub(super) witness: Arc<TerminalWitness>,
}

/// Telemetry-only terminal witness for one acquired execution.
///
/// In-memory observation state only: it records which terminal state the
/// existing fenced mutation actually persisted for this execution, so the
/// catalog outcome is never inferred from a later unrelated record read.
#[derive(Default, Debug)]
pub(super) struct TerminalWitness {
    pub(super) state: std::sync::Mutex<Option<&'static str>>,
}

impl TerminalWitness {
    /// Records the outcome of a successful fenced terminal persistence.
    pub(super) fn set(&self, outcome: &'static str) {
        if let Ok(mut state) = self.state.lock() {
            *state = Some(outcome);
        }
    }

    /// Returns the confirmed terminal outcome for this execution, if any.
    pub(super) fn get(&self) -> Option<&'static str> {
        self.state.lock().ok().and_then(|state| *state)
    }
}

/// Bounded catalog label for one persisted terminal operation state.
pub(super) fn terminal_state_label(state: OperationState) -> &'static str {
    match state {
        OperationState::Completed => "completed",
        OperationState::Failed => "failed",
        OperationState::Cancelled => "cancelled",
        OperationState::Pending | OperationState::Running => "interrupted",
    }
}

#[derive(Debug, Clone)]
pub(super) struct OwnerFence {
    pub(super) executor_id: String,
    pub(super) connection_id: String,
    pub(super) owner_epoch: u64,
    /// Shared by every clone of this execution's fence.
    pub(super) retirement: Arc<FenceRetirement>,
}

/// Latched once an execution can no longer read its authoritative state.
#[derive(Debug, Default)]
pub(super) struct FenceRetirement {
    pub(super) retired: AtomicBool,
    pub(super) notify: tokio::sync::Notify,
}

impl OwnerFence {
    pub(super) fn from(record: &DurableOperationRecord) -> Result<Self, ServerError> {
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

    pub(super) fn matches(&self, record: &DurableOperationRecord) -> bool {
        !self.is_retired()
            && record.owner_executor_id.as_deref() == Some(&self.executor_id)
            && record.owner_connection_id.as_deref() == Some(&self.connection_id)
            && record.owner_epoch == self.owner_epoch
            && record
                .lease_expires_at_ms
                .is_some_and(|expiry| expiry > now_ms())
    }

    pub(super) fn is_retired(&self) -> bool {
        self.retirement.retired.load(Ordering::Acquire)
    }

    /// Give up this execution's ownership for good: once authoritative state
    /// could not be read, no later write may use this fence, even if storage
    /// recovers within the lease.
    pub(super) fn retire(&self) {
        self.retirement.retired.store(true, Ordering::Release);
        self.retirement.notify.notify_waiters();
    }

    /// Resolves once this fence has been retired.
    pub(super) async fn retired(&self) {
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
    pub(super) async fn read(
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

pub(super) type DurableOperationUpload =
    trellis_protocol::operation_record::OperationUpload<UploadTransferGrant>;

pub(super) fn operation_upload_grant<D: OperationDescriptor>(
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
        provider: crate::service::transfer::TransferIdentity {
            connection_id: connection_id.to_owned(),
            session_key: service_session_key.to_owned(),
        },
        consumer: crate::service::transfer::TransferIdentity {
            connection_id: caller.runtime_id.clone(),
            session_key: caller.session_public_key.clone(),
        },
        transport: crate::service::transfer::TransferTransport::NatsStream(
            crate::service::transfer::NatsStreamTransferTransport {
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

pub(super) async fn settle_operation_upload(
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

pub(super) async fn coalesce_operation_upload_progress<D: OperationDescriptor>(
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
            // Direct streams have no staged bytes to recover. Keep the first
            // checkpoint prompt, then coalesce observations on fast streams.
            let step = if D::STREAM && persisted_bytes != 0 {
                16 * 1024 * 1024
            } else {
                1024 * 1024
            };
            if progress.as_ref().is_some_and(|value| {
                value.0.transferred_bytes.saturating_sub(persisted_bytes) >= step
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

pub(super) async fn persist_operation_upload(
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
pub(super) async fn fail_interrupted_stream<D>(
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

    pub(super) async fn committed_upload(
        &self,
    ) -> Result<Option<(FileTransferInfo, String)>, ServerError> {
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
    pub fn take_upload_stream(&self) -> Option<crate::service::transfer::OperationUploadStream> {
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
                crate::service::transfer::transfer_digests_match(digest, &upload.digest)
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

    pub(super) async fn update(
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

pub(super) fn typed_snapshot<TProgress, TOutput>(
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

pub(super) fn now_timestamp() -> String {
    OffsetDateTime::now_utc()
        .format(&Rfc3339)
        .unwrap_or_else(|_| "1970-01-01T00:00:00Z".to_string())
}

pub(super) fn now_ms() -> i64 {
    OffsetDateTime::now_utc().unix_timestamp_nanos() as i64 / 1_000_000
}

pub(super) struct SnapshotUpdate {
    pub(super) state: OperationState,
    pub(super) progress: Option<Value>,
    pub(super) output: Option<Value>,
    pub(super) error: Option<OperationError>,
    pub(super) cancellation_requested: bool,
}

pub(super) async fn durable_snapshot_update<D: OperationDescriptor>(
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

pub(super) async fn finalize_cancellation<D: OperationDescriptor>(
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

pub(super) fn operation_terminal_error(record: &DurableOperationRecord) -> ServerError {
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
pub(super) fn record_ownership_event(action: &'static str, ok: bool) {
    crate::telemetry::instruments::add_counter(
        crate::telemetry::instruments::CounterFamily::OperationOwnershipEvents,
        1,
        &[
            crate::telemetry::KeyValue::new("trellis.action", action),
            crate::telemetry::KeyValue::new("trellis.outcome", if ok { "ok" } else { "error" }),
        ],
    );
}
