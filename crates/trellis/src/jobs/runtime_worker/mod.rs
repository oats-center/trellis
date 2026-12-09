use std::collections::BTreeMap;
use std::future::Future;
use std::sync::{
    atomic::{AtomicBool, AtomicU8, Ordering},
    Arc,
};
use std::time::Duration;

use async_nats::jetstream::{self, consumer, stream, AckKind};
use futures_util::future::BoxFuture;
use futures_util::stream::FuturesUnordered;
use futures_util::{FutureExt, StreamExt};
use serde_json::Value;
use time::format_description::well_known::Rfc3339;
use time::{Duration as TimeDuration, OffsetDateTime};
use tracing::Instrument as _;

use crate::client::{
    GenerationIntake, GenerationIntakeHandle, GenerationIntakeRetireReason, TransportGeneration,
    TrellisClientError,
};
use crate::jobs::active_job::ActiveJob;
use crate::jobs::bindings::{
    JobKeyConcurrencyBinding, JobQueueWhenFull, JobsQueueBinding, JobsRuntimeBinding,
};
use crate::jobs::job_key;
use crate::jobs::keys::{
    derive_job_key, new_key_state, release_active_slot, renew_active_slot, AcquireSlotInput,
    AcquireSlotOutcome, JobKeyActiveSlot, JobKeyCoordinator, JobKeyPolicy, LeaseMutationOutcome,
    NatsKeyCoordinator, QueueMutationOutcome,
};
use crate::jobs::manager::{
    JobManager, JobMetaSource, JobProcessError, JobProcessOutcome, TerminalPublishDecision,
};
use crate::jobs::projection::{job_from_work_event, reduce_job_event};
use crate::jobs::publisher::JobEventPublisher;
use crate::jobs::registry::{
    start_worker_heartbeat_loop, ActiveJobCancellationRegistry, ServiceRegistryError,
    WorkerHeartbeatHandle, WorkerHeartbeatOptions,
};
use crate::jobs::subjects::job_event_subject;
use crate::jobs::types::{Job, JobConcurrency, JobEvent, JobEventType};

const JOBS_STREAM: &str = "JOBS";

const CANCELLATION_NONE: u8 = 0;
const CANCELLATION_HOST_SHUTDOWN: u8 = 1;
const CANCELLATION_JOB: u8 = 2;
const CANCELLATION_LEASE_LOST: u8 = 3;
const CANCELLATION_DEADLINE: u8 = 4;
const CANCELLATION_RETRY_EXHAUSTED: u8 = 5;
const CANCELLATION_STALE_ATTEMPT: u8 = 6;

/// Why a job attempt must stop or reconcile previously started work.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JobCancellationReason {
    /// A business-level cancellation was requested.
    Requested,
    /// The worker host is stopping; work must remain redeliverable.
    HostShutdown,
    /// This attempt no longer owns its execution lease.
    LeaseLost,
    /// The absolute job deadline elapsed; reconcile before declaring Expired.
    DeadlineExceeded,
    /// Ordinary attempts were exhausted; reconcile before declaring Dead.
    RetryExhausted,
    /// Another job displaced the previous attempt; reconcile before Stale.
    StaleAttempt,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WorkerAckAction {
    Ack,
    Nak(Duration),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ProjectedWorkDecision {
    Process,
    SkipAck,
    OldRunAck,
}

/// Cooperative cancellation token passed into worker handlers.
#[derive(Debug, Clone, Default)]
pub struct JobCancellationToken {
    cancelled: Arc<AtomicU8>,
    signal: tokio_util::sync::CancellationToken,
    /// Cancelled once the stopping host hands the work back, whatever the
    /// reason it was cancelled for first.
    shutdown: tokio_util::sync::CancellationToken,
}

impl JobCancellationToken {
    /// Create a new uncancelled token.
    pub fn new() -> Self {
        Self::default()
    }

    /// Mark the token as cancelled.
    pub fn cancel(&self) {
        let _ = self
            .cancelled
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |reason| {
                matches!(
                    reason,
                    CANCELLATION_NONE
                        | CANCELLATION_DEADLINE
                        | CANCELLATION_RETRY_EXHAUSTED
                        | CANCELLATION_STALE_ATTEMPT
                )
                .then_some(CANCELLATION_JOB)
            });
        self.signal.cancel();
    }

    /// Mark the token as cancelled because the worker host is shutting down.
    pub fn cancel_for_shutdown(&self) {
        let _ = self
            .cancelled
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |reason| {
                (reason != CANCELLATION_LEASE_LOST).then_some(CANCELLATION_HOST_SHUTDOWN)
            });
        self.shutdown.cancel();
        self.signal.cancel();
    }

    /// Wait until the stopping host hands this work back, even when an
    /// earlier reason, such as a lost lease, already cancelled it.
    async fn handed_back(&self) {
        self.shutdown.cancelled().await;
    }

    fn cancel_for_lease_loss(&self) {
        self.cancelled
            .store(CANCELLATION_LEASE_LOST, Ordering::SeqCst);
        self.signal.cancel();
    }

    pub(crate) fn cancel_for_deadline(&self) {
        let _ = self.cancelled.compare_exchange(
            CANCELLATION_NONE,
            CANCELLATION_DEADLINE,
            Ordering::SeqCst,
            Ordering::SeqCst,
        );
        self.signal.cancel();
    }

    #[cfg(test)]
    pub(crate) fn cancel_for_retry_exhaustion(&self) {
        let _ = self.cancelled.compare_exchange(
            CANCELLATION_NONE,
            CANCELLATION_RETRY_EXHAUSTED,
            Ordering::SeqCst,
            Ordering::SeqCst,
        );
        self.signal.cancel();
    }

    /// Request reconciliation of a displaced attempt under a recovered fence.
    pub(crate) fn cancel_for_stale_attempt(&self) {
        let _ = self.cancelled.compare_exchange(
            CANCELLATION_NONE,
            CANCELLATION_STALE_ATTEMPT,
            Ordering::SeqCst,
            Ordering::SeqCst,
        );
        self.signal.cancel();
    }

    /// Return the explicit cancellation reason, or None while execution is allowed.
    pub fn reason(&self) -> Option<JobCancellationReason> {
        match self.cancelled.load(Ordering::SeqCst) {
            CANCELLATION_JOB => Some(JobCancellationReason::Requested),
            CANCELLATION_HOST_SHUTDOWN => Some(JobCancellationReason::HostShutdown),
            CANCELLATION_LEASE_LOST => Some(JobCancellationReason::LeaseLost),
            CANCELLATION_DEADLINE => Some(JobCancellationReason::DeadlineExceeded),
            CANCELLATION_RETRY_EXHAUSTED => Some(JobCancellationReason::RetryExhausted),
            CANCELLATION_STALE_ATTEMPT => Some(JobCancellationReason::StaleAttempt),
            _ => None,
        }
    }

    /// Return whether cancellation has been requested.
    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::SeqCst) != CANCELLATION_NONE
    }

    /// Return whether cancellation came from a business-level job cancel event.
    pub fn is_job_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::SeqCst) == CANCELLATION_JOB
    }

    /// Return whether cancellation came from worker-host shutdown.
    pub fn is_host_shutdown(&self) -> bool {
        self.cancelled.load(Ordering::SeqCst) == CANCELLATION_HOST_SHUTDOWN
    }

    pub(crate) fn is_lease_lost(&self) -> bool {
        self.cancelled.load(Ordering::SeqCst) == CANCELLATION_LEASE_LOST
    }

    pub(crate) fn is_same_token(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.cancelled, &other.cancelled)
    }

    /// Wait until the job is cancelled for any reason.
    ///
    /// A handler that runs for long selects on this so it can return when an
    /// administrator cancels the job or the service stops and hands it back;
    /// [`reason`](Self::reason) then says which.
    pub async fn cancelled(&self) {
        self.signal.cancelled().await;
    }
}

/// Errors returned while consuming or acknowledging job work items.
#[derive(Debug, thiserror::Error)]
pub enum RuntimeWorkerError {
    #[error("failed to open work stream '{stream}': {details}")]
    OpenStream { stream: String, details: String },
    #[error("worker queue binding '{queue_type}' is missing")]
    MissingQueueBinding { queue_type: String },
    #[error("failed to open worker consumer '{consumer}' for subject '{subject}': {details}")]
    Consumer {
        consumer: String,
        subject: String,
        details: String,
    },
    #[error("failed to read worker messages for consumer '{consumer}': {details}")]
    Messages { consumer: String, details: String },
    #[error("failed to process job payload: {0}")]
    Process(String),
    #[error("failed to acknowledge worker message: {0}")]
    Ack(String),
    #[error("failed to subscribe to cancellation subject '{subject}': {details}")]
    CancellationSubscription { subject: String, details: String },
    #[error("failed to open jobs lifecycle stream '{stream}': {details}")]
    LifecycleStream { stream: String, details: String },
    #[error(
        "failed to read latest jobs lifecycle event for subject '{subject}' \
        from stream '{stream}': {details}"
    )]
    LifecycleRead {
        stream: String,
        subject: String,
        details: String,
    },
    #[error(
        "failed to decode latest jobs lifecycle event for subject '{subject}' \
        from stream '{stream}': {details}"
    )]
    LifecycleDecode {
        stream: String,
        subject: String,
        details: String,
    },
    #[error("failed to coordinate keyed job concurrency: {0}")]
    KeyCoordinator(String),
    #[error("worker panicked")]
    Panicked,
}

#[derive(Debug, Clone)]
struct ActiveKeyLease {
    policy: JobKeyPolicy,
    slot: JobKeyActiveSlot,
    heartbeat_interval: Duration,
    heartbeat_ttl_ms: u64,
    cleanup_required: bool,
    stale_takeover_count: u64,
}

/// Options controlling first-class worker-host startup from a resolved binding.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerHostOptions {
    /// Optional subset of queue types to run. When omitted, all bound queues run.
    pub queue_types: Option<Vec<String>>,
    /// Local worker count by queue type. Selected queues not present here use one worker.
    pub queue_concurrency: BTreeMap<String, u32>,
    /// How often worker presence heartbeats should be published.
    pub heartbeat_interval: Duration,
    /// Optional service version to include in worker heartbeats.
    pub version: Option<String>,
}

impl Default for WorkerHostOptions {
    fn default() -> Self {
        Self {
            queue_types: None,
            queue_concurrency: BTreeMap::new(),
            heartbeat_interval: Duration::from_secs(30),
            version: None,
        }
    }
}

/// Errors returned while composing or stopping a worker host.
#[derive(Debug, thiserror::Error)]
pub enum WorkerHostError {
    #[error("requested worker queue binding '{queue_type}' is missing")]
    MissingQueueBinding { queue_type: String },
    #[error("worker queue '{queue_type}' has invalid concurrency {concurrency}; expected >= 1")]
    InvalidConcurrency {
        queue_type: String,
        concurrency: u32,
    },
    #[error("failed to start worker heartbeat lifecycle: {0}")]
    Heartbeat(#[from] ServiceRegistryError),
    #[error("failed to prepare worker queue '{queue_type}': {details}")]
    WorkerStartup { queue_type: String, details: String },
    #[error("worker task for queue '{queue_type}' slot {worker_index} failed: {details}")]
    WorkerTask {
        queue_type: String,
        worker_index: u32,
        details: String,
    },
}

struct WorkerTaskHandle {
    queue_type: String,
    worker_index: u32,
    task: tokio::task::JoinHandle<Result<(), RuntimeWorkerError>>,
}

type WorkerJoinResult = (
    String,
    u32,
    Result<Result<(), RuntimeWorkerError>, tokio::task::JoinError>,
);
type WorkerJoinFuture = BoxFuture<'static, WorkerJoinResult>;
type HeartbeatHook = Arc<dyn Fn() -> BoxFuture<'static, Result<(), String>> + Send + Sync>;

/// Handle for a binding-driven worker host.
pub struct WorkerHostHandle {
    cancellation: JobCancellationToken,
    heartbeats: Vec<WorkerHeartbeatHandle>,
    workers: Vec<WorkerTaskHandle>,
    intake: Option<Arc<dyn WorkerIntake>>,
    /// The manager-registered owner, unregistered on stop/drop so a stopped host
    /// is never resurrected by a later candidate adoption.
    intake_owner: Option<Arc<dyn GenerationIntake>>,
    manager: Option<crate::client::TransportGenerationManager>,
}

/// Shuts down a generation-following worker intake owner.
pub(crate) trait WorkerIntake: Send + Sync {
    /// Retire all installed intake, await accepted work, and release leases.
    fn shutdown<'a>(&'a self) -> BoxFuture<'a, ()>;
    /// Signal retirement without awaiting accepted work (bounded drop path).
    fn retire_now(&self);
    /// Resolve with the first unexpected worker failure; otherwise wait forever.
    fn failure<'a>(&'a self) -> BoxFuture<'a, Option<WorkerHostError>>;
    /// The logical worker count this host owns across every physical generation.
    fn worker_count(&self) -> usize;
    /// Stop taking new jobs on every generation while accepted jobs keep running.
    fn drain(&self);
    /// Resolve once no accepted job is still running.
    fn idle<'a>(&'a self) -> BoxFuture<'a, ()>;
}

/// Lets a stopping service drain one worker host while it is being joined.
#[derive(Clone)]
pub(crate) struct WorkerHostDrain {
    cancellation: JobCancellationToken,
    intake: Option<Arc<dyn WorkerIntake>>,
}

impl WorkerHostDrain {
    /// Stop taking new jobs; running jobs continue.
    pub(crate) fn drain(&self) {
        if let Some(intake) = &self.intake {
            intake.drain();
        }
    }

    /// Resolve once the jobs this host accepted have all finished.
    pub(crate) async fn idle(&self) {
        if let Some(intake) = &self.intake {
            intake.idle().await;
        }
    }

    /// Cancel the jobs still running for shutdown, so each is handed back at
    /// once, and let the host's `join` return.
    pub(crate) fn hand_back(&self) {
        self.cancellation.cancel_for_shutdown();
    }
}

impl WorkerHostHandle {
    /// A handle that drains this host while its `join` runs elsewhere.
    pub(crate) fn drain_handle(&self) -> WorkerHostDrain {
        WorkerHostDrain {
            cancellation: self.cancellation.clone(),
            intake: self.intake.clone(),
        }
    }

    /// Unregister the owner so no future generation can resurrect a stopped host.
    fn detach_owner(&mut self) {
        if let (Some(manager), Some(owner)) = (&self.manager, &self.intake_owner) {
            manager.detach_intake(owner);
        }
    }
}

impl Drop for WorkerHostHandle {
    fn drop(&mut self) {
        // Bounded cancellation: a host dropped without `stop` still stops
        // accepting new intake, unregisters its owner, and signals shutdown to
        // in-flight handlers.
        self.cancellation.cancel_for_shutdown();
        if let Some(intake) = &self.intake {
            intake.retire_now();
        }
        self.detach_owner();
    }
}

impl WorkerHostHandle {
    /// Return the number of logical queue workers owned by this host.
    pub fn worker_count(&self) -> usize {
        match &self.intake {
            Some(intake) => intake.worker_count(),
            None => self.workers.len(),
        }
    }

    /// Stop all worker tasks and then stop host heartbeats.
    pub async fn stop(mut self) -> Result<(), WorkerHostError> {
        self.cancellation.cancel_for_shutdown();
        self.detach_owner();
        let intake = self.intake.take();
        if let Some(intake) = &intake {
            intake.shutdown().await;
        }

        let mut first_error = None;
        for worker in std::mem::take(&mut self.workers) {
            match worker.task.await {
                Ok(Ok(())) => {}
                Ok(Err(error)) => {
                    first_error.get_or_insert(WorkerHostError::WorkerTask {
                        queue_type: worker.queue_type,
                        worker_index: worker.worker_index,
                        details: error.to_string(),
                    });
                }
                Err(error) if error.is_cancelled() => {}
                Err(error) => {
                    first_error.get_or_insert(WorkerHostError::WorkerTask {
                        queue_type: worker.queue_type,
                        worker_index: worker.worker_index,
                        details: error.to_string(),
                    });
                }
            }
        }

        for heartbeat in std::mem::take(&mut self.heartbeats) {
            heartbeat.stop().await.map_err(WorkerHostError::Heartbeat)?;
        }

        if let Some(error) = first_error {
            return Err(error);
        }
        Ok(())
    }

    /// Supervise worker tasks until one exits, then stop the complete host.
    pub async fn join(mut self) -> Result<(), WorkerHostError> {
        if let Some(intake) = self.intake.take() {
            // A generation-following host is supervised across generations: it
            // stops on host cancellation or on the first unexpected worker
            // failure, and always awaits accepted work before returning.
            let cancellation = self.cancellation.clone();
            let _cancel_on_drop = CancelWorkersOnDrop(cancellation.clone());
            let failure = tokio::select! {
                _ = cancellation.cancelled() => None,
                failure = intake.failure() => failure,
            };
            intake.shutdown().await;
            for heartbeat in std::mem::take(&mut self.heartbeats) {
                heartbeat.stop().await.map_err(WorkerHostError::Heartbeat)?;
            }
            if let Some(error) = failure {
                return Err(error);
            }
            return Ok(());
        }
        let cancellation = self.cancellation.clone();
        let _cancel_on_drop = CancelWorkersOnDrop(cancellation.clone());
        let mut workers: FuturesUnordered<WorkerJoinFuture> = std::mem::take(&mut self.workers)
            .into_iter()
            .map(|worker| {
                Box::pin(async move { (worker.queue_type, worker.worker_index, worker.task.await) })
                    as BoxFuture<'static, _>
            })
            .collect::<FuturesUnordered<_>>();

        let first_error = match workers.next().await {
            Some((queue_type, worker_index, Ok(Ok(())))) => WorkerHostError::WorkerTask {
                queue_type,
                worker_index,
                details: "worker exited unexpectedly".to_string(),
            },
            Some((queue_type, worker_index, Ok(Err(error)))) => WorkerHostError::WorkerTask {
                queue_type,
                worker_index,
                details: error.to_string(),
            },
            Some((queue_type, worker_index, Err(error))) => WorkerHostError::WorkerTask {
                queue_type,
                worker_index,
                details: error.to_string(),
            },
            None => WorkerHostError::WorkerStartup {
                queue_type: "*".to_string(),
                details: "worker host has no tasks".to_string(),
            },
        };
        cancellation.cancel_for_shutdown();
        while workers.next().await.is_some() {}
        for heartbeat in std::mem::take(&mut self.heartbeats) {
            heartbeat.stop().await.map_err(WorkerHostError::Heartbeat)?;
        }
        Err(first_error)
    }
}

struct CancelWorkersOnDrop(JobCancellationToken);

impl Drop for CancelWorkersOnDrop {
    fn drop(&mut self) {
        self.0.cancel_for_shutdown();
    }
}

/// Decode a work payload and run it through a manager with explicit runtime hooks.
mod host;
mod loop_exec;
#[cfg(test)]
mod tests;

pub use host::{start_worker_host_from_binding, start_worker_host_generation_following};
pub use loop_exec::process_work_payload;
