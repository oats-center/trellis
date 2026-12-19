use std::collections::hash_map::DefaultHasher;
use std::future::Future;
use std::hash::{Hash, Hasher};
use std::sync::{Arc, Mutex};

use futures_util::future::BoxFuture;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use time::format_description::well_known::Rfc3339;
use time::{Duration as TimeDuration, OffsetDateTime};

use crate::jobs::active_job::ActiveJob;
use crate::jobs::bindings::{JobQueueWhenFull, JobsBinding, JobsQueueBinding};
use crate::jobs::events::{self, EventMeta};
use crate::jobs::keys::{
    derive_job_key, AdmitJobInput, AdmitJobOutcome, JobKeyCoordinator, JobKeyPolicy,
    JobKeyQueuedEntry, KeyRejectReason,
};
use crate::jobs::publisher::{JobEventHeaders, JobEventPublisher};
use crate::jobs::runtime_worker::{JobCancellationReason, JobCancellationToken};
use crate::jobs::types::{
    Job, JobConcurrency, JobContext, JobLineage, JobLogEntry, JobProgress, JobQueuePolicy,
    JobQueuePolicyOutcome, JobState, JobTrigger, JobTriggerKind, JobWaitEdge,
};
use crate::jobs::updates::{
    update_validator, validate_update, JobUpdate, JobUpdateError, JobUpdateSchema,
};

type HeartbeatHook = Arc<dyn Fn() -> BoxFuture<'static, Result<(), String>> + Send + Sync>;

tokio::task_local! {
    static ACTIVE_PARENT_JOB: Job;
}

#[derive(Debug, Clone, PartialEq)]
pub enum JobProcessError<E> {
    Retryable(E),
    Failed(E),
}

impl<E> JobProcessError<E> {
    #[doc = concat!("Trellis API operation `", stringify!(retryable), "`.")]
    pub fn retryable(error: E) -> Self {
        Self::Retryable(error)
    }

    #[doc = concat!("Trellis API operation `", stringify!(failed), "`.")]
    pub fn failed(error: E) -> Self {
        Self::Failed(error)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum JobProcessOutcome<TResult> {
    Completed { tries: u64, result: TResult },
    Retry { tries: u64, error: String },
    Failed { tries: u64, error: String },
    Cancelled { tries: u64 },
    Expired { tries: u64 },
    Dead { tries: u64 },
    Stale { tries: u64 },
    Interrupted { tries: u64 },
    StaleCompletionIgnored { tries: u64 },
}

/// Raw manager-level result for policy-aware job submission.
#[derive(Debug, Clone, PartialEq)]
pub enum JobSubmitOutcome<TJob> {
    Accepted {
        job: TJob,
        key: Option<String>,
    },
    Rejected(JobNotEnqueued),
    Coalesced {
        key: String,
        existing_job_id: String,
        reason: String,
    },
    Replaced {
        key: String,
        replaced_job_id: String,
        job: TJob,
    },
}

/// A job prepared for a durable outbox: its ID, payload, creation time and
/// trace context are fixed, so dispatching it again submits the same job.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PreparedJobSubmission {
    queue: String,
    job_id: String,
    payload: Value,
    created_at: String,
    pub(crate) context: JobContext,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    trigger: Option<JobTrigger>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    lineage: Option<JobLineage>,
}

impl PreparedJobSubmission {
    /// The queue the job is submitted to.
    pub fn queue(&self) -> &str {
        &self.queue
    }

    /// The ID the job has once admitted.
    pub fn job_id(&self) -> &str {
        &self.job_id
    }

    /// When the job was prepared, as RFC 3339.
    pub fn created_at(&self) -> &str {
        &self.created_at
    }
}

/// Reason a raw manager-level job submission was not enqueued.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[doc = concat!("Public Trellis value set `", stringify!(JobNotEnqueuedReason), "`.")]
pub enum JobNotEnqueuedReason {
    ActiveLimit,
    QueueDepth,
    StaleBlocked,
    Coalesced,
}

/// Raw manager-level expected not-enqueued outcome details.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("job was not enqueued for key '{key}': {reason:?}")]
#[doc = concat!("Public Trellis data type `", stringify!(JobNotEnqueued), "`.")]
pub struct JobNotEnqueued {
    #[doc = concat!("The `", stringify!(reason), "` value.")]
    pub reason: JobNotEnqueuedReason,
    #[doc = concat!("The `", stringify!(key), "` value.")]
    pub key: String,
    #[doc = concat!("The `", stringify!(active), "` value.")]
    pub active: usize,
    #[doc = concat!("The `", stringify!(queued), "` value.")]
    pub queued: usize,
    #[doc = concat!("The `", stringify!(limit), "` value.")]
    pub limit: usize,
    #[doc = concat!("The `", stringify!(existing_job_id), "` value.")]
    pub existing_job_id: Option<String>,
}

pub trait JobMetaSource {
    fn next_job_id(&self) -> String;
    fn now_iso(&self) -> String;
}

/// Production Trellis metadata source for job ids and timestamps.
#[derive(Debug, Default, Clone, Copy)]
pub struct TrellisJobMetaSource;

impl JobMetaSource for TrellisJobMetaSource {
    fn next_job_id(&self) -> String {
        trellis_protocol::model::IdKind::Job.generate()
    }

    fn now_iso(&self) -> String {
        OffsetDateTime::now_utc()
            .format(&Rfc3339)
            .unwrap_or_else(|_| "1970-01-01T00:00:00Z".to_string())
    }
}

#[derive(Debug, thiserror::Error)]
pub enum JobManagerError<E> {
    #[error("missing jobs queue binding for queue type '{queue_type}'")]
    MissingQueueBinding { queue_type: String },
    #[error("failed to serialize job payload: {0}")]
    SerializePayload(serde_json::Error),
    #[error("failed to serialize created event payload: {0}")]
    SerializeEvent(serde_json::Error),
    #[error("failed to serialize job result: {0}")]
    SerializeResult(serde_json::Error),
    #[error(transparent)]
    Update(#[from] JobUpdateError),
    #[error(
        "job update descriptor for '{queue_type}' does not match bound schema '{bound_schema}'"
    )]
    UpdateBindingMismatch {
        queue_type: String,
        bound_schema: String,
    },
    #[error("job '{job_id}' no longer accepts live updates")]
    UpdatesClosed { job_id: String },
    #[error("feature '{feature}' is disabled for queue type '{queue_type}'")]
    FeatureDisabled {
        queue_type: String,
        feature: &'static str,
    },
    #[error("invalid transition '{action}' for job '{job_id}' in state '{state:?}'")]
    InvalidTransition {
        job_id: String,
        state: JobState,
        action: &'static str,
    },
    #[error("failed to compute job deadline from timestamp '{timestamp}': {details}")]
    InvalidTimestamp { timestamp: String, details: String },
    #[error("failed to publish job event: {0}")]
    Publish(E),
    #[error("failed to derive keyed job key: {0}")]
    KeyDerivation(#[from] crate::jobs::keys::KeyDerivationError),
    #[error(transparent)]
    NotEnqueued(#[from] JobNotEnqueued),
    #[error("failed to coordinate keyed job concurrency: {0}")]
    KeyCoordinator(String),
}

/// Decision returned by keyed terminal guards before lifecycle publication.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[doc = concat!("Public Trellis value set `", stringify!(TerminalPublishDecision), "`.")]
pub enum TerminalPublishDecision {
    Publish,
    StaleCompletionIgnored,
}

struct JobManagerInner<P, M> {
    update_validators: Mutex<std::collections::HashMap<&'static str, Arc<jsonschema::Validator>>>,
    publisher: P,
    bindings: Arc<JobsBinding>,
    meta: Arc<M>,
    key_coordinator: Option<Arc<dyn JobKeyCoordinator>>,
}

pub struct JobManager<P, M> {
    inner: Arc<JobManagerInner<P, M>>,
}

impl<P, M> Clone for JobManager<P, M> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl JobManager<crate::jobs::TrellisJobEventPublisher, TrellisJobMetaSource> {
    pub(crate) async fn for_queue(
        lease: &crate::client::TransportLease,
        jobs: &Arc<JobsBinding>,
        queue: &JobsQueueBinding,
    ) -> Result<Self, crate::jobs::keys::NatsKeyCoordinatorError> {
        let coordinator: Option<Arc<dyn JobKeyCoordinator>> = if queue.key_concurrency.is_some() {
            Some(lease.job_keys(&jobs.namespace).await?)
        } else {
            None
        };
        Ok(Self::from_shared(
            crate::jobs::TrellisJobEventPublisher::new(lease.nats().clone()),
            Arc::clone(jobs),
            Arc::new(TrellisJobMetaSource),
            coordinator,
        ))
    }
}

impl<P, M> JobManager<P, M> {
    #[doc = concat!("Trellis API operation `", stringify!(new), "`.")]
    pub fn new(publisher: P, bindings: JobsBinding, meta: M) -> Self {
        Self::from_shared(publisher, Arc::new(bindings), Arc::new(meta), None)
    }

    pub(crate) fn from_shared(
        publisher: P,
        bindings: Arc<JobsBinding>,
        meta: Arc<M>,
        key_coordinator: Option<Arc<dyn JobKeyCoordinator>>,
    ) -> Self {
        Self {
            inner: Arc::new(JobManagerInner {
                update_validators: Mutex::default(),
                publisher,
                bindings,
                meta,
                key_coordinator,
            }),
        }
    }

    #[doc(hidden)]
    #[doc = concat!("Trellis API operation `", stringify!(new_with_key_coordinator), "`.")]
    pub fn new_with_key_coordinator(
        publisher: P,
        bindings: JobsBinding,
        meta: M,
        key_coordinator: Arc<dyn JobKeyCoordinator>,
    ) -> Self {
        Self::from_shared(
            publisher,
            Arc::new(bindings),
            Arc::new(meta),
            Some(key_coordinator),
        )
    }

    #[doc = concat!("Trellis API operation `", stringify!(publisher), "`.")]
    pub fn publisher(&self) -> &P {
        &self.inner.publisher
    }

    #[doc = concat!("Trellis API operation `", stringify!(bindings), "`.")]
    pub fn bindings(&self) -> &JobsBinding {
        &self.inner.bindings
    }

    /// Return the optional keyed-concurrency coordinator used by this manager.
    #[doc = concat!("Trellis API operation `", stringify!(key_coordinator), "`.")]
    pub fn key_coordinator(&self) -> Option<Arc<dyn JobKeyCoordinator>> {
        self.inner.key_coordinator.clone()
    }
}

impl<P, M> JobManager<P, M>
where
    P: JobEventPublisher,
    M: JobMetaSource,
{
    fn queue_binding(
        &self,
        queue_type: &str,
    ) -> Result<&JobsQueueBinding, JobManagerError<P::Error>> {
        self.inner.bindings.queues.get(queue_type).ok_or_else(|| {
            JobManagerError::MissingQueueBinding {
                queue_type: queue_type.to_string(),
            }
        })
    }

    fn queue_binding_for_job(
        &self,
        job: &Job,
    ) -> Result<&JobsQueueBinding, JobManagerError<P::Error>> {
        self.queue_binding(&job.job_type)
    }

    #[doc = concat!("Trellis API operation `", stringify!(now_iso), "`.")]
    pub fn now_iso(&self) -> String {
        self.inner.meta.now_iso()
    }

    pub(crate) fn deadline_delay(
        &self,
        job: &Job,
    ) -> Result<Option<std::time::Duration>, JobManagerError<P::Error>> {
        let Some(deadline) = job.deadline.as_deref() else {
            return Ok(None);
        };
        let now = self.now_iso();
        let parse = |timestamp: &str| {
            OffsetDateTime::parse(timestamp, &Rfc3339).map_err(|error| {
                JobManagerError::InvalidTimestamp {
                    timestamp: timestamp.into(),
                    details: error.to_string(),
                }
            })
        };
        let remaining = parse(deadline)? - parse(&now)?;
        Ok(Some(if remaining <= TimeDuration::ZERO {
            std::time::Duration::ZERO
        } else {
            remaining.unsigned_abs()
        }))
    }

    pub async fn create<TPayload>(
        &self,
        queue_type: &str,
        payload: TPayload,
    ) -> Result<Job, JobManagerError<P::Error>>
    where
        TPayload: Serialize + Clone,
    {
        match self.submit(queue_type, payload).await? {
            JobSubmitOutcome::Accepted { job, .. } | JobSubmitOutcome::Replaced { job, .. } => {
                Ok(job)
            }
            JobSubmitOutcome::Rejected(error) => Err(JobManagerError::NotEnqueued(error)),
            JobSubmitOutcome::Coalesced {
                key,
                existing_job_id,
                ..
            } => Err(JobManagerError::NotEnqueued(JobNotEnqueued {
                reason: JobNotEnqueuedReason::Coalesced,
                key,
                active: 0,
                queued: 0,
                limit: 0,
                existing_job_id: Some(existing_job_id),
            })),
        }
    }

    /// Submit a job through the policy-aware API surface.
    ///
    pub async fn submit<TPayload>(
        &self,
        queue_type: &str,
        payload: TPayload,
    ) -> Result<JobSubmitOutcome<Job>, JobManagerError<P::Error>>
    where
        TPayload: Serialize + Clone,
    {
        let route = crate::telemetry::instruments::route_token(
            crate::telemetry::instruments::RouteFamily::Job,
            queue_type,
        );
        let observation = crate::telemetry::lifecycle::Observation::start(
            crate::telemetry::instruments::DurationFamily::JobSubmission,
            vec![crate::telemetry::KeyValue::new("trellis.route", route)],
            "cancelled",
        );
        let result = self.submit_inner(queue_type, payload).await;
        let outcome = match &result {
            Ok(JobSubmitOutcome::Accepted { .. }) => "accepted",
            Ok(JobSubmitOutcome::Rejected(_)) => "rejected",
            Ok(JobSubmitOutcome::Coalesced { .. }) => "coalesced",
            Ok(JobSubmitOutcome::Replaced { .. }) => "replaced",
            Err(_) => "error",
        };
        observation.finish(outcome);
        result
    }

    async fn submit_inner<TPayload>(
        &self,
        queue_type: &str,
        payload: TPayload,
    ) -> Result<JobSubmitOutcome<Job>, JobManagerError<P::Error>>
    where
        TPayload: Serialize + Clone,
    {
        let submission = self.prepare(queue_type, payload)?;
        self.admit(submission, false).await
    }

    /// Fix a job's ID, payload, creation time and trace context without
    /// submitting it, so a durable outbox can store it inside the caller's
    /// transaction and [`JobManager::dispatch_prepared`] submit it later.
    pub fn prepare<TPayload>(
        &self,
        queue_type: &str,
        payload: TPayload,
    ) -> Result<PreparedJobSubmission, JobManagerError<P::Error>>
    where
        TPayload: Serialize,
    {
        prepare_submission(
            self.inner.meta.as_ref(),
            &self.inner.bindings,
            queue_type,
            payload,
        )
    }

    /// Submit a prepared job through its queue's key policy. Lifecycle events
    /// carry message IDs derived from the job ID, so dispatching the same
    /// submission again after a crash does not create a second job. A
    /// submission the policy refuses is recorded as skipped.
    pub async fn dispatch_prepared(
        &self,
        submission: PreparedJobSubmission,
    ) -> Result<JobSubmitOutcome<Job>, JobManagerError<P::Error>> {
        self.admit(submission, true).await
    }

    /// The outcome of dispatching a prepared job whose Created event already
    /// exists: it was admitted the first time, and key state must not change.
    pub fn already_admitted(
        &self,
        submission: PreparedJobSubmission,
    ) -> Result<JobSubmitOutcome<Job>, JobManagerError<P::Error>> {
        let queue = self.queue_binding(&submission.queue)?.clone();
        let job = self.job_from_submission(&queue, submission)?;
        let key = self
            .key_policy_for_job(&queue, &job)?
            .map(|policy| policy.key);
        Ok(JobSubmitOutcome::Accepted { job, key })
    }

    async fn admit(
        &self,
        submission: PreparedJobSubmission,
        stable: bool,
    ) -> Result<JobSubmitOutcome<Job>, JobManagerError<P::Error>> {
        let queue = self.queue_binding(&submission.queue)?.clone();
        let created_id = stable.then(|| format!("trellis-job-created:{}", submission.job_id));
        let job = self.job_from_submission(&queue, submission)?;
        let payload_value = job.payload.clone();
        let Some(policy) = self.key_policy_for_job(&queue, &job)? else {
            self.publish_created(&queue, &job, payload_value, None, None, created_id)
                .await?;
            return Ok(JobSubmitOutcome::Accepted { job, key: None });
        };

        let Some(coordinator) = self.key_coordinator() else {
            return Err(JobManagerError::KeyCoordinator(format!(
                "keyed queue '{}' requires a key coordinator",
                queue.queue_type
            )));
        };

        let admission = coordinator
            .admit(
                policy.clone(),
                AdmitJobInput {
                    job_id: job.id.clone(),
                    request_id: job.context.request_id.clone(),
                    created_at: job.created_at.clone(),
                    context: job.context.clone(),
                },
            )
            .await
            .map_err(|error| JobManagerError::KeyCoordinator(error.to_string()))?;

        let outcome = match admission {
            AdmitJobOutcome::Accepted { .. } => {
                let publish_result = self
                    .publish_created(
                        &queue,
                        &job,
                        payload_value,
                        Some(concurrency_metadata(&policy, None)),
                        Some(queue_policy_metadata(
                            JobQueuePolicyOutcome::Accepted,
                            None,
                            None,
                            None,
                        )),
                        created_id,
                    )
                    .await;
                if let Err(error) = publish_result {
                    let _ = cleanup_queued_admission(
                        coordinator.as_ref(),
                        &policy,
                        &job.id,
                        &self.now_iso(),
                    )
                    .await;
                    return Err(error);
                }
                return Ok(JobSubmitOutcome::Accepted {
                    job,
                    key: Some(policy.key),
                });
            }
            AdmitJobOutcome::Rejected {
                reason,
                active,
                queued,
                limit,
            } => JobSubmitOutcome::Rejected(not_enqueued(
                &policy, reason, active, queued, limit, None,
            )),
            AdmitJobOutcome::Coalesced { existing_job_id } => JobSubmitOutcome::Coalesced {
                key: policy.key,
                existing_job_id,
                reason: "coalesced".to_string(),
            },
            AdmitJobOutcome::Replaced { replaced, .. } => {
                let skipped_id =
                    stable.then(|| format!("trellis-job-skipped:{}:{}", job.id, replaced.job_id));
                let replaced_context = replaced.context.clone().ok_or_else(|| {
                    JobManagerError::KeyCoordinator(format!(
                        "queued job '{}' is missing lifecycle context",
                        replaced.job_id
                    ))
                });
                let skipped = match replaced_context {
                    Ok(context) => {
                        self.publish_skipped(
                            &queue,
                            &replaced.job_id,
                            &context,
                            "replace-oldest",
                            skipped_id,
                        )
                        .await
                    }
                    Err(error) => Err(error),
                };
                if let Err(error) = skipped {
                    let _ = restore_replaced_admission(
                        coordinator.as_ref(),
                        &policy,
                        replaced,
                        &job.id,
                        &self.now_iso(),
                    )
                    .await;
                    return Err(error);
                }
                let replaced_job_id = replaced.job_id;
                let publish_result = self
                    .publish_created(
                        &queue,
                        &job,
                        payload_value,
                        Some(concurrency_metadata(&policy, None)),
                        Some(queue_policy_metadata(
                            JobQueuePolicyOutcome::Replaced,
                            Some("replace-oldest"),
                            None,
                            Some(&replaced_job_id),
                        )),
                        created_id,
                    )
                    .await;
                if let Err(error) = publish_result {
                    let _ = cleanup_queued_admission(
                        coordinator.as_ref(),
                        &policy,
                        &job.id,
                        &self.now_iso(),
                    )
                    .await;
                    return Err(error);
                }
                return Ok(JobSubmitOutcome::Replaced {
                    key: policy.key,
                    replaced_job_id,
                    job,
                });
            }
        };
        // A prepared job's ID is already known to its caller, so record it as
        // skipped rather than leave it unknown.
        if stable {
            let reason = match &outcome {
                JobSubmitOutcome::Rejected(error) => match error.reason {
                    JobNotEnqueuedReason::ActiveLimit => "active-limit",
                    JobNotEnqueuedReason::QueueDepth => "queue-depth",
                    JobNotEnqueuedReason::StaleBlocked => "stale-blocked",
                    JobNotEnqueuedReason::Coalesced => "coalesced",
                },
                _ => "coalesced",
            };
            self.publish_skipped(
                &queue,
                &job.id,
                &job.context,
                &format!("job submission not enqueued: {reason}"),
                Some(format!("trellis-job-skipped:{}:{}", job.id, job.id)),
            )
            .await?;
        }
        Ok(outcome)
    }

    fn job_from_submission(
        &self,
        queue: &JobsQueueBinding,
        submission: PreparedJobSubmission,
    ) -> Result<Job, JobManagerError<P::Error>> {
        let deadline = compute_deadline(&submission.created_at, queue.default_deadline_ms)
            .map_err(|details| JobManagerError::InvalidTimestamp {
                timestamp: submission.created_at.clone(),
                details,
            })?;
        Ok(Job {
            id: submission.job_id,
            context: submission.context,
            service: self.inner.bindings.service_name.clone(),
            job_type: submission.queue,
            state: JobState::Pending,
            payload: submission.payload,
            result: None,
            created_at: submission.created_at.clone(),
            updated_at: submission.created_at,
            started_at: None,
            completed_at: None,
            tries: 0,
            max_tries: queue.max_deliver,
            last_error: None,
            error_detail: None,
            deadline,
            progress: None,
            logs: None,
            concurrency: None,
            queue_policy: None,
            trigger: submission.trigger,
            lineage: submission.lineage,
            waiting_on: None,
        })
    }

    fn key_policy_for_job(
        &self,
        queue: &JobsQueueBinding,
        job: &Job,
    ) -> Result<Option<JobKeyPolicy>, JobManagerError<P::Error>> {
        let Some(key_concurrency) = queue.key_concurrency.as_ref() else {
            return Ok(None);
        };
        let queue_depth = queue.queue.as_ref();
        let derived = derive_job_key(&job.payload, &key_concurrency.key)?;
        Ok(Some(JobKeyPolicy {
            service: self.inner.bindings.namespace.clone(),
            job_type: job.job_type.clone(),
            key: derived.key,
            key_hash: derived.key_hash,
            max_active: key_concurrency.max_active,
            max_queued_per_key: queue_depth.map_or(0, |queue| queue.max_queued_per_key),
            when_full: queue_depth
                .map_or(JobQueueWhenFull::Reject, |queue| queue.when_full.clone()),
            stale_policy: key_concurrency.stale_policy.clone(),
        }))
    }

    async fn publish_created(
        &self,
        queue: &JobsQueueBinding,
        job: &Job,
        payload: Value,
        concurrency: Option<JobConcurrency>,
        queue_policy: Option<JobQueuePolicy>,
        message_id: Option<String>,
    ) -> Result<(), JobManagerError<P::Error>> {
        let mut event = match concurrency.or_else(|| job.concurrency.clone()) {
            Some(concurrency) => events::created_with_policy(
                EventMeta {
                    service: &job.service,
                    job_type: &job.job_type,
                    job_id: &job.id,
                    context: &job.context,
                    timestamp: &job.created_at,
                },
                payload,
                queue.max_deliver,
                job.deadline.as_deref(),
                Some(concurrency),
                queue_policy.or_else(|| job.queue_policy.clone()),
            ),
            None => events::created(
                EventMeta {
                    service: &job.service,
                    job_type: &job.job_type,
                    job_id: &job.id,
                    context: &job.context,
                    timestamp: &job.created_at,
                },
                payload,
                queue.max_deliver,
                job.deadline.as_deref(),
            ),
        };
        event.trigger = job.trigger.clone();
        event.lineage = job.lineage.clone();
        self.publish_queue_event_with_id(queue, &job.id, &event, message_id)
            .await
    }

    async fn publish_skipped(
        &self,
        queue: &JobsQueueBinding,
        job_id: &str,
        context: &JobContext,
        reason: &str,
        message_id: Option<String>,
    ) -> Result<(), JobManagerError<P::Error>> {
        let timestamp = self.now_iso();
        let event = events::skipped(
            EventMeta {
                service: &self.inner.bindings.service_name,
                job_type: &queue.queue_type,
                job_id,
                context,
                timestamp: &timestamp,
            },
            JobState::Pending,
            Some(reason),
        );
        self.publish_queue_event_with_id(queue, job_id, &event, message_id)
            .await
    }

    /// Process a job with separate terminal-publish guard and cleanup hooks.
    ///
    /// Never-started expiration runs cleanup before publication so a recovered
    /// keyed reservation cannot survive a terminal event. Executed attempts
    /// retain their fence through terminal publication and then run cleanup.
    pub async fn process_with_heartbeat_and_terminal_hooks<
        TResult,
        E,
        HB,
        HBFut,
        G,
        GFut,
        C,
        CFut,
        F,
        Fut,
    >(
        &self,
        job: Job,
        cancellation: JobCancellationToken,
        heartbeat: HB,
        terminal_guard: G,
        terminal_cleanup: C,
        process: F,
    ) -> Result<JobProcessOutcome<TResult>, JobManagerError<P::Error>>
    where
        TResult: Serialize + Clone,
        E: ToString,
        HB: Fn() -> HBFut + Send + Sync + 'static,
        HBFut: Future<Output = Result<(), String>> + Send + 'static,
        G: Fn(String) -> GFut + Send + Sync,
        GFut: Future<Output = Result<TerminalPublishDecision, String>>,
        C: Fn(String) -> CFut + Send + Sync,
        CFut: Future<Output = Result<(), String>>,
        F: FnOnce(ActiveJob<P, M>) -> Fut,
        Fut: Future<Output = Result<TResult, JobProcessError<E>>>,
    {
        let queue = self.queue_binding_for_job(&job)?;

        let stale_attempt = cancellation.reason() == Some(JobCancellationReason::StaleAttempt);
        let initial_deadline_expired = self
            .deadline_delay(&job)?
            .is_some_and(|delay| delay.is_zero());
        if (initial_deadline_expired && !cancellation.is_cancelled() || stale_attempt)
            && job.tries == 0
        {
            let terminal_at = self.now_iso();
            if self
                .guard_terminal_publish(&job, queue, 0, &terminal_at, &terminal_guard)
                .await?
                == TerminalPublishDecision::StaleCompletionIgnored
            {
                return Ok(JobProcessOutcome::StaleCompletionIgnored { tries: 0 });
            }
            let meta = EventMeta {
                service: &job.service,
                job_type: &job.job_type,
                job_id: &job.id,
                context: &job.context,
                timestamp: &terminal_at,
            };
            let mut terminal = if stale_attempt {
                events::stale(
                    meta,
                    0,
                    Some("key reservation displaced before execution"),
                    None,
                )
            } else {
                events::expired(
                    EventMeta {
                        service: &job.service,
                        job_type: &job.job_type,
                        job_id: &job.id,
                        context: &job.context,
                        timestamp: &terminal_at,
                    },
                    0,
                    job.state,
                    "job deadline exceeded before execution",
                )
            };
            terminal.previous_state = Some(job.state);
            self.publish_queue_event(queue, &job.id, &terminal).await?;
            // Keep the fenced reservation until settlement is durable. A
            // terminal redelivery reconciles any slot left after publication.
            self.run_terminal_cleanup(&terminal_cleanup, &terminal_at)
                .await?;
            return Ok(if stale_attempt {
                JobProcessOutcome::Stale { tries: 0 }
            } else {
                JobProcessOutcome::Expired { tries: 0 }
            });
        }

        let max_tries = job.max_tries.max(1);
        if job.tries >= max_tries && !stale_attempt && !initial_deadline_expired {
            if cancellation.is_host_shutdown() || cancellation.is_lease_lost() {
                self.run_terminal_cleanup(&terminal_cleanup, &job.updated_at)
                    .await?;
                return Ok(JobProcessOutcome::Interrupted { tries: job.tries });
            }
            if cancellation.is_job_cancelled() {
                self.run_terminal_cleanup(&terminal_cleanup, &job.updated_at)
                    .await?;
                return Ok(JobProcessOutcome::Cancelled { tries: job.tries });
            }
            let terminal_at = self.now_iso();
            if self
                .guard_terminal_publish(&job, queue, job.tries, &terminal_at, &terminal_guard)
                .await?
                == TerminalPublishDecision::StaleCompletionIgnored
            {
                return Ok(JobProcessOutcome::StaleCompletionIgnored { tries: job.tries });
            }
            let error = job
                .last_error
                .as_deref()
                .unwrap_or("ordinary job attempts exhausted");
            let dead = events::dead(
                EventMeta {
                    service: &job.service,
                    job_type: &job.job_type,
                    job_id: &job.id,
                    context: &job.context,
                    timestamp: &terminal_at,
                },
                job.tries,
                job.state,
                error,
            );
            self.publish_queue_event(queue, &job.id, &dead).await?;
            self.run_terminal_cleanup(&terminal_cleanup, &terminal_at)
                .await?;
            return Ok(JobProcessOutcome::Dead { tries: job.tries });
        }

        let tries = job.tries.saturating_add(1);
        let started_at = self.now_iso();
        let started = match job.concurrency.clone() {
            Some(concurrency) => events::started_with_concurrency(
                EventMeta {
                    service: &job.service,
                    job_type: &job.job_type,
                    job_id: &job.id,
                    context: &job.context,
                    timestamp: &started_at,
                },
                tries,
                job.state,
                concurrency,
            ),
            None => events::started(
                EventMeta {
                    service: &job.service,
                    job_type: &job.job_type,
                    job_id: &job.id,
                    context: &job.context,
                    timestamp: &started_at,
                },
                tries,
                job.state,
            ),
        };
        self.publish_queue_event(queue, &job.id, &started).await?;

        let deadline_delay = self.deadline_delay(&job)?;
        if deadline_delay.is_some_and(|delay| delay.is_zero()) {
            cancellation.cancel_for_deadline();
        }

        let active_job = self.make_active_job(
            job.clone(),
            tries,
            started_at,
            cancellation.clone(),
            Arc::new(move || Box::pin(heartbeat())),
        );

        let parent = active_job.job().clone();
        let update_gate = active_job.update_gate();
        let process_result = {
            let process = ACTIVE_PARENT_JOB.scope(parent, process(active_job));
            tokio::pin!(process);
            if let Some(delay) = deadline_delay.filter(|delay| !delay.is_zero()) {
                tokio::select! {
                    biased;
                    () = tokio::time::sleep(delay) => {
                        cancellation.cancel_for_deadline();
                        process.await
                    }
                    result = &mut process => result,
                }
            } else {
                process.await
            }
        };
        *update_gate.lock().await = false;

        if matches!(
            cancellation.reason(),
            Some(
                JobCancellationReason::DeadlineExceeded
                    | JobCancellationReason::RetryExhausted
                    | JobCancellationReason::StaleAttempt
            )
        ) {
            // Only a retryable error asks for another cleanup attempt. A failed
            // one is the handler's last word, so the job settles with it.
            if matches!(process_result, Err(JobProcessError::Retryable(_))) {
                self.run_terminal_cleanup(&terminal_cleanup, &self.now_iso())
                    .await?;
                return Ok(JobProcessOutcome::Interrupted { tries });
            }
            let cleanup_failure = match &process_result {
                Err(JobProcessError::Failed(error)) => Some(error.to_string()),
                _ => None,
            };
            let reconciled = |outcome: &str| match &cleanup_failure {
                Some(error) => format!("{outcome}; cleanup failed: {error}"),
                None => format!("{outcome}; execution owner reconciled"),
            };
            let terminal_at = self.now_iso();
            if self
                .guard_terminal_publish(&job, queue, tries, &terminal_at, &terminal_guard)
                .await?
                == TerminalPublishDecision::StaleCompletionIgnored
            {
                return Ok(JobProcessOutcome::StaleCompletionIgnored { tries });
            }
            if cancellation.is_host_shutdown() || cancellation.is_lease_lost() {
                self.run_terminal_cleanup(&terminal_cleanup, &terminal_at)
                    .await?;
                return Ok(JobProcessOutcome::Interrupted { tries });
            }
            if cancellation.is_job_cancelled() {
                self.run_terminal_cleanup(&terminal_cleanup, &terminal_at)
                    .await?;
                return Ok(JobProcessOutcome::Cancelled { tries });
            }
            let expired = cancellation.reason() == Some(JobCancellationReason::DeadlineExceeded);
            let stale = cancellation.reason() == Some(JobCancellationReason::StaleAttempt);
            let event = if stale {
                events::stale(
                    EventMeta {
                        service: &job.service,
                        job_type: &job.job_type,
                        job_id: &job.id,
                        context: &job.context,
                        timestamp: &terminal_at,
                    },
                    tries,
                    Some(&reconciled("key lease displaced")),
                    None,
                )
            } else if expired {
                events::expired(
                    EventMeta {
                        service: &job.service,
                        job_type: &job.job_type,
                        job_id: &job.id,
                        context: &job.context,
                        timestamp: &terminal_at,
                    },
                    tries,
                    JobState::Active,
                    &reconciled("job deadline exceeded"),
                )
            } else {
                events::dead(
                    EventMeta {
                        service: &job.service,
                        job_type: &job.job_type,
                        job_id: &job.id,
                        context: &job.context,
                        timestamp: &terminal_at,
                    },
                    tries,
                    JobState::Active,
                    &reconciled("ordinary job attempts exhausted"),
                )
            };
            self.publish_queue_event(queue, &job.id, &event).await?;
            self.run_terminal_cleanup(&terminal_cleanup, &terminal_at)
                .await?;
            return Ok(if stale {
                JobProcessOutcome::Stale { tries }
            } else if expired {
                JobProcessOutcome::Expired { tries }
            } else {
                JobProcessOutcome::Dead { tries }
            });
        }
        match process_result {
            Ok(result) => {
                if cancellation.is_host_shutdown() || cancellation.is_lease_lost() {
                    self.run_terminal_cleanup(&terminal_cleanup, &job.updated_at)
                        .await?;
                    return Ok(JobProcessOutcome::Interrupted { tries });
                }
                if cancellation.is_cancelled() {
                    self.run_terminal_cleanup(&terminal_cleanup, &job.updated_at)
                        .await?;
                    return Ok(JobProcessOutcome::Cancelled { tries });
                }
                let terminal_at = self.now_iso();
                if self
                    .guard_terminal_publish(&job, queue, tries, &terminal_at, &terminal_guard)
                    .await?
                    == TerminalPublishDecision::StaleCompletionIgnored
                {
                    return Ok(JobProcessOutcome::StaleCompletionIgnored { tries });
                }
                let result_value = serde_json::to_value(result.clone())
                    .map_err(JobManagerError::SerializeResult)?;
                let completed = events::completed(
                    EventMeta {
                        service: &job.service,
                        job_type: &job.job_type,
                        job_id: &job.id,
                        context: &job.context,
                        timestamp: &terminal_at,
                    },
                    tries,
                    result_value,
                );
                self.publish_queue_event(queue, &job.id, &completed).await?;
                self.run_terminal_cleanup(&terminal_cleanup, &terminal_at)
                    .await?;
                Ok(JobProcessOutcome::Completed { tries, result })
            }
            Err(JobProcessError::Retryable(error)) => {
                if cancellation.is_host_shutdown() || cancellation.is_lease_lost() {
                    self.run_terminal_cleanup(&terminal_cleanup, &job.updated_at)
                        .await?;
                    return Ok(JobProcessOutcome::Interrupted { tries });
                }
                if cancellation.is_cancelled() {
                    self.run_terminal_cleanup(&terminal_cleanup, &job.updated_at)
                        .await?;
                    return Ok(JobProcessOutcome::Cancelled { tries });
                }
                let error = error.to_string();
                let terminal_at = self.now_iso();
                if self
                    .guard_terminal_publish(&job, queue, tries, &terminal_at, &terminal_guard)
                    .await?
                    == TerminalPublishDecision::StaleCompletionIgnored
                {
                    return Ok(JobProcessOutcome::StaleCompletionIgnored { tries });
                }
                if tries >= max_tries {
                    let dead = events::dead(
                        EventMeta {
                            service: &job.service,
                            job_type: &job.job_type,
                            job_id: &job.id,
                            context: &job.context,
                            timestamp: &terminal_at,
                        },
                        tries,
                        JobState::Active,
                        &error,
                    );
                    self.publish_queue_event(queue, &job.id, &dead).await?;
                    self.run_terminal_cleanup(&terminal_cleanup, &terminal_at)
                        .await?;
                    return Ok(JobProcessOutcome::Dead { tries });
                }
                let retry = events::retry(
                    EventMeta {
                        service: &job.service,
                        job_type: &job.job_type,
                        job_id: &job.id,
                        context: &job.context,
                        timestamp: &terminal_at,
                    },
                    tries,
                    JobState::Active,
                    Some(&error),
                );
                self.publish_queue_event(queue, &job.id, &retry).await?;
                self.run_terminal_cleanup(&terminal_cleanup, &terminal_at)
                    .await?;
                Ok(JobProcessOutcome::Retry { tries, error })
            }
            Err(JobProcessError::Failed(error)) => {
                if cancellation.is_host_shutdown() || cancellation.is_lease_lost() {
                    self.run_terminal_cleanup(&terminal_cleanup, &job.updated_at)
                        .await?;
                    return Ok(JobProcessOutcome::Interrupted { tries });
                }
                if cancellation.is_cancelled() {
                    self.run_terminal_cleanup(&terminal_cleanup, &job.updated_at)
                        .await?;
                    return Ok(JobProcessOutcome::Cancelled { tries });
                }
                let error = error.to_string();
                let terminal_at = self.now_iso();
                if self
                    .guard_terminal_publish(&job, queue, tries, &terminal_at, &terminal_guard)
                    .await?
                    == TerminalPublishDecision::StaleCompletionIgnored
                {
                    return Ok(JobProcessOutcome::StaleCompletionIgnored { tries });
                }
                let failed = events::failed(
                    EventMeta {
                        service: &job.service,
                        job_type: &job.job_type,
                        job_id: &job.id,
                        context: &job.context,
                        timestamp: &terminal_at,
                    },
                    tries,
                    JobState::Active,
                    &error,
                );
                self.publish_queue_event(queue, &job.id, &failed).await?;
                self.run_terminal_cleanup(&terminal_cleanup, &terminal_at)
                    .await?;
                Ok(JobProcessOutcome::Failed { tries, error })
            }
        }
    }

    async fn run_terminal_cleanup<C, CFut>(
        &self,
        terminal_cleanup: &C,
        cleanup_at: &str,
    ) -> Result<(), JobManagerError<P::Error>>
    where
        C: Fn(String) -> CFut + Send + Sync,
        CFut: Future<Output = Result<(), String>>,
    {
        terminal_cleanup(cleanup_at.to_string())
            .await
            .map_err(JobManagerError::KeyCoordinator)
    }

    async fn guard_terminal_publish<G, GFut>(
        &self,
        job: &Job,
        queue: &JobsQueueBinding,
        tries: u64,
        terminal_at: &str,
        terminal_guard: &G,
    ) -> Result<TerminalPublishDecision, JobManagerError<P::Error>>
    where
        G: Fn(String) -> GFut + Send + Sync,
        GFut: Future<Output = Result<TerminalPublishDecision, String>>,
    {
        let decision = terminal_guard(terminal_at.to_string())
            .await
            .map_err(JobManagerError::KeyCoordinator)?;
        if decision == TerminalPublishDecision::StaleCompletionIgnored {
            let ignored = events::stale_completion_ignored(
                EventMeta {
                    service: &job.service,
                    job_type: &job.job_type,
                    job_id: &job.id,
                    context: &job.context,
                    timestamp: terminal_at,
                },
                tries,
                Some("lost key slot"),
                job.concurrency.clone(),
            );
            self.publish_queue_event(queue, &job.id, &ignored).await?;
        }
        Ok(decision)
    }

    #[doc = concat!("Asynchronous Trellis API operation `", stringify!(emit_progress), "`.")]
    pub async fn emit_progress(
        &self,
        job: &Job,
        progress: JobProgress,
    ) -> Result<(), JobManagerError<P::Error>> {
        let queue = self.queue_binding_for_job(job)?;
        if job.state != JobState::Active {
            return Err(JobManagerError::InvalidTransition {
                job_id: job.id.clone(),
                state: job.state,
                action: "emit_progress",
            });
        }

        let timestamp = self.now_iso();
        let event = events::progress(
            EventMeta {
                service: &job.service,
                job_type: &job.job_type,
                job_id: &job.id,
                context: &job.context,
                timestamp: &timestamp,
            },
            job.tries,
            progress,
        );
        self.publish_queue_event(queue, &job.id, &event).await
    }

    /// Publish one validated live-only update for an active job attempt.
    pub async fn emit_update<U>(
        &self,
        job: &Job,
        sequence: u64,
        schema: JobUpdateSchema,
        update: U,
    ) -> Result<JobUpdate<U>, JobManagerError<P::Error>>
    where
        U: Serialize,
    {
        let queue = self.queue_binding_for_job(job)?;
        let Some(bound_schema) = queue.update.as_deref() else {
            return Err(JobManagerError::FeatureDisabled {
                queue_type: queue.queue_type.clone(),
                feature: "update",
            });
        };
        let Some(updates_prefix) = queue.updates_prefix.as_deref() else {
            return Err(JobManagerError::FeatureDisabled {
                queue_type: queue.queue_type.clone(),
                feature: "update",
            });
        };
        if queue.queue_type != job.job_type || schema.name != bound_schema {
            return Err(JobManagerError::UpdateBindingMismatch {
                queue_type: queue.queue_type.clone(),
                bound_schema: bound_schema.to_string(),
            });
        }
        if job.state != JobState::Active {
            return Err(JobManagerError::InvalidTransition {
                job_id: job.id.clone(),
                state: job.state,
                action: "emit_update",
            });
        }
        let update_value = serde_json::to_value(&update).map_err(JobUpdateError::Json)?;
        let validator = {
            let mut validators = self
                .inner
                .update_validators
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            match validators.entry(schema.json) {
                std::collections::hash_map::Entry::Occupied(entry) => Arc::clone(entry.get()),
                std::collections::hash_map::Entry::Vacant(entry) => {
                    Arc::clone(entry.insert(Arc::new(update_validator(schema.json)?)))
                }
            }
        };
        validate_update(&validator, &update_value)?;
        let envelope = JobUpdate {
            job_id: job.id.clone(),
            attempt: job.tries,
            sequence,
            timestamp: self.now_iso(),
            update,
        };
        self.publisher()
            .publish_update(
                format!("{updates_prefix}.{}", job.id),
                JobEventHeaders::from(&job.context),
                serde_json::to_vec(&envelope).map_err(JobUpdateError::Json)?,
            )
            .await
            .map_err(JobManagerError::Publish)?;
        Ok(envelope)
    }

    #[doc = concat!("Asynchronous Trellis API operation `", stringify!(emit_log), "`.")]
    pub async fn emit_log(
        &self,
        job: &Job,
        log: JobLogEntry,
    ) -> Result<(), JobManagerError<P::Error>> {
        let queue = self.queue_binding_for_job(job)?;
        if job.state != JobState::Active {
            return Err(JobManagerError::InvalidTransition {
                job_id: job.id.clone(),
                state: job.state,
                action: "emit_log",
            });
        }

        let timestamp = self.now_iso();
        let event = events::logged(
            EventMeta {
                service: &job.service,
                job_type: &job.job_type,
                job_id: &job.id,
                context: &job.context,
                timestamp: &timestamp,
            },
            job.tries,
            vec![log],
        );
        self.publish_queue_event(queue, &job.id, &event).await
    }

    /// Publish `waiting` evidence for an active job.
    #[doc = concat!("Asynchronous Trellis API operation `", stringify!(emit_waiting), "`.")]
    pub async fn emit_waiting(
        &self,
        job: &Job,
        wait_edge: JobWaitEdge,
    ) -> Result<(), JobManagerError<P::Error>> {
        let queue = self.queue_binding_for_job(job)?;
        if job.state != JobState::Active {
            return Err(JobManagerError::InvalidTransition {
                job_id: job.id.clone(),
                state: job.state,
                action: "emit_waiting",
            });
        }

        let timestamp = self.now_iso();
        let event = events::waiting(
            EventMeta {
                service: &job.service,
                job_type: &job.job_type,
                job_id: &job.id,
                context: &job.context,
                timestamp: &timestamp,
            },
            job.tries,
            wait_edge,
        );
        self.publish_queue_event(queue, &job.id, &event).await
    }

    /// Publish `resumed` evidence for an active job.
    #[doc = concat!("Asynchronous Trellis API operation `", stringify!(emit_resumed), "`.")]
    pub async fn emit_resumed(
        &self,
        job: &Job,
        wait_edge: JobWaitEdge,
    ) -> Result<(), JobManagerError<P::Error>> {
        let queue = self.queue_binding_for_job(job)?;
        if job.state != JobState::Active {
            return Err(JobManagerError::InvalidTransition {
                job_id: job.id.clone(),
                state: job.state,
                action: "emit_resumed",
            });
        }

        let timestamp = self.now_iso();
        let event = events::resumed(
            EventMeta {
                service: &job.service,
                job_type: &job.job_type,
                job_id: &job.id,
                context: &job.context,
                timestamp: &timestamp,
            },
            job.tries,
            wait_edge,
        );
        self.publish_queue_event(queue, &job.id, &event).await
    }

    #[doc = concat!("Asynchronous Trellis API operation `", stringify!(cancel), "`.")]
    pub async fn cancel(&self, job: &Job) -> Result<(), JobManagerError<P::Error>> {
        let queue = self.queue_binding_for_job(job)?;
        if !matches!(
            job.state,
            JobState::Pending | JobState::Retry | JobState::Active
        ) {
            return Err(JobManagerError::InvalidTransition {
                job_id: job.id.clone(),
                state: job.state,
                action: "cancel",
            });
        }

        if self.key_policy_for_job(queue, job)?.is_some() && self.key_coordinator().is_none() {
            return Err(JobManagerError::KeyCoordinator(format!(
                "keyed queue '{}' requires a key coordinator for cancellation cleanup",
                queue.queue_type
            )));
        }

        let cancelled_at = self.now_iso();
        let event = events::cancelled(
            EventMeta {
                service: &job.service,
                job_type: &job.job_type,
                job_id: &job.id,
                context: &job.context,
                timestamp: &cancelled_at,
            },
            job.tries,
            job.state,
        );
        self.publish_queue_event(queue, &job.id, &event).await?;
        self.cleanup_cancelled_keyed_job(queue, job, &cancelled_at)
            .await?;
        Ok(())
    }

    async fn cleanup_cancelled_keyed_job(
        &self,
        queue: &JobsQueueBinding,
        job: &Job,
        cancelled_at: &str,
    ) -> Result<(), JobManagerError<P::Error>> {
        let Some(policy) = self.key_policy_for_job(queue, job)? else {
            return Ok(());
        };
        let Some(coordinator) = self.key_coordinator() else {
            return Err(JobManagerError::KeyCoordinator(format!(
                "keyed queue '{}' requires a key coordinator for cancellation cleanup",
                queue.queue_type
            )));
        };
        match job.state {
            JobState::Pending | JobState::Retry => {
                cleanup_queued_admission(coordinator.as_ref(), &policy, &job.id, cancelled_at)
                    .await
                    .map_err(JobManagerError::KeyCoordinator)
            }
            JobState::Active => {
                let Some(slot_token) = job
                    .concurrency
                    .as_ref()
                    .and_then(|concurrency| concurrency.slot_token.clone())
                else {
                    return Ok(());
                };
                coordinator
                    .release(policy, job.id.clone(), slot_token, cancelled_at.to_string())
                    .await
                    .map(|_| ())
                    .map_err(|error| JobManagerError::KeyCoordinator(error.to_string()))
            }
            _ => Ok(()),
        }
    }

    pub async fn with_active_job_and_heartbeat<T, HB, HBFut, F, Fut>(
        &self,
        job: Job,
        cancellation: JobCancellationToken,
        heartbeat: HB,
        f: F,
    ) -> Result<T, JobManagerError<P::Error>>
    where
        HB: Fn() -> HBFut + Send + Sync + 'static,
        HBFut: Future<Output = Result<(), String>> + Send + 'static,
        F: FnOnce(ActiveJob<P, M>) -> Fut,
        Fut: Future<Output = Result<T, JobManagerError<P::Error>>>,
    {
        let heartbeat: HeartbeatHook = Arc::new(move || Box::pin(heartbeat()));
        let active_job = ActiveJob::new((*self).clone(), job, cancellation, heartbeat);
        let parent = active_job.job().clone();
        ACTIVE_PARENT_JOB.scope(parent, f(active_job)).await
    }

    fn make_active_job(
        &self,
        job: Job,
        tries: u64,
        started_at: String,
        cancellation: JobCancellationToken,
        heartbeat: HeartbeatHook,
    ) -> ActiveJob<P, M> {
        ActiveJob::new(
            (*self).clone(),
            Job {
                state: JobState::Active,
                tries,
                started_at: Some(started_at.clone()),
                updated_at: started_at,
                ..job
            },
            cancellation,
            heartbeat,
        )
    }

    async fn publish_queue_event(
        &self,
        queue: &JobsQueueBinding,
        job_id: &str,
        event: &crate::jobs::types::JobEvent,
    ) -> Result<(), JobManagerError<P::Error>> {
        self.publish_queue_event_with_id(queue, job_id, event, None)
            .await
    }

    async fn publish_queue_event_with_id(
        &self,
        queue: &JobsQueueBinding,
        job_id: &str,
        event: &crate::jobs::types::JobEvent,
        message_id: Option<String>,
    ) -> Result<(), JobManagerError<P::Error>> {
        let payload = serde_json::to_vec(event).map_err(JobManagerError::SerializeEvent)?;
        let subject = format!(
            "{}.{}.{}",
            queue.publish_prefix,
            job_id,
            event.event_type.as_token()
        );
        let mut headers = JobEventHeaders::from(&event.context);
        headers.message_id = message_id;
        self.publisher()
            .publish(subject, headers, payload)
            .await
            .map_err(JobManagerError::Publish)
    }
}

fn concurrency_metadata(policy: &JobKeyPolicy, slot_token: Option<String>) -> JobConcurrency {
    JobConcurrency {
        key: policy.key.clone(),
        key_hash: policy.key_hash(),
        instance_id: None,
        slot_token,
        heartbeat_at: None,
        lease_expires_at: None,
        stale_takeover_count: None,
    }
}

fn queue_policy_metadata(
    outcome: JobQueuePolicyOutcome,
    reason: Option<&str>,
    existing_job_id: Option<&str>,
    replaced_job_id: Option<&str>,
) -> JobQueuePolicy {
    JobQueuePolicy {
        outcome: Some(outcome),
        reason: reason.map(ToString::to_string),
        existing_job_id: existing_job_id.map(ToString::to_string),
        replaced_job_id: replaced_job_id.map(ToString::to_string),
    }
}

async fn cleanup_queued_admission(
    coordinator: &dyn JobKeyCoordinator,
    policy: &JobKeyPolicy,
    job_id: &str,
    removed_at: &str,
) -> Result<(), String> {
    coordinator
        .remove_queued(policy.clone(), job_id.to_string(), removed_at.to_string())
        .await
        .map(|_| ())
        .map_err(|error| error.to_string())
}

async fn restore_replaced_admission(
    coordinator: &dyn JobKeyCoordinator,
    policy: &JobKeyPolicy,
    replaced: JobKeyQueuedEntry,
    replacement_job_id: &str,
    restored_at: &str,
) -> Result<(), String> {
    coordinator
        .restore_replaced(
            policy.clone(),
            replaced,
            replacement_job_id.to_string(),
            restored_at.to_string(),
        )
        .await
        .map(|_| ())
        .map_err(|error| error.to_string())
}

fn not_enqueued(
    policy: &JobKeyPolicy,
    reason: KeyRejectReason,
    active: usize,
    queued: usize,
    limit: usize,
    existing_job_id: Option<String>,
) -> JobNotEnqueued {
    JobNotEnqueued {
        reason: match reason {
            KeyRejectReason::ActiveLimit => JobNotEnqueuedReason::ActiveLimit,
            KeyRejectReason::QueueDepth => JobNotEnqueuedReason::QueueDepth,
            KeyRejectReason::StaleBlocked => JobNotEnqueuedReason::StaleBlocked,
        },
        key: policy.key.clone(),
        active,
        queued,
        limit,
        existing_job_id,
    }
}

fn new_job_context(request_id: String, job_id: &str, timestamp: &str) -> JobContext {
    if let Some(carrier) = crate::telemetry::propagation::TraceCarrier::capture() {
        if let Some(trace_id) = trace_id_from_traceparent(&carrier.traceparent) {
            return JobContext {
                request_id,
                trace_id: trace_id.to_owned(),
                traceparent: carrier.traceparent,
                tracestate: carrier.tracestate,
            };
        }
    }
    let trace_id = synthesize_trace_id(&request_id, job_id, timestamp);
    let span_id = synthesize_span_id(&trace_id, &request_id);
    let traceparent = format!("00-{trace_id}-{span_id}-01");
    let trace_id = trace_id_from_traceparent(&traceparent)
        .expect("synthesized traceparent should be valid")
        .to_string();
    JobContext {
        request_id,
        trace_id,
        traceparent,
        tracestate: None,
    }
}

fn synthesize_trace_id(request_id: &str, job_id: &str, timestamp: &str) -> String {
    let left = stable_hash64(&(request_id, job_id, timestamp, "trace-left"));
    let right = stable_hash64(&(timestamp, job_id, request_id, "trace-right"));
    let trace_id = format!("{left:016x}{right:016x}");
    if trace_id == "00000000000000000000000000000000" {
        "00000000000000000000000000000001".to_string()
    } else {
        trace_id
    }
}

fn synthesize_span_id(trace_id: &str, request_id: &str) -> String {
    let value = stable_hash64(&(trace_id, request_id, "span"));
    if value == 0 {
        "0000000000000001".to_string()
    } else {
        format!("{value:016x}")
    }
}

fn stable_hash64(value: &impl Hash) -> u64 {
    let mut hasher = DefaultHasher::new();
    value.hash(&mut hasher);
    hasher.finish()
}

#[doc = concat!("Trellis API operation `", stringify!(trace_id_from_traceparent), "`.")]
pub fn trace_id_from_traceparent(traceparent: &str) -> Option<&str> {
    let mut parts = traceparent.split('-');
    let version = parts.next()?;
    let trace_id = parts.next()?;
    let span_id = parts.next()?;
    let flags = parts.next()?;
    if parts.next().is_some()
        || version.len() != 2
        || trace_id.len() != 32
        || span_id.len() != 16
        || flags.len() != 2
        || trace_id == "00000000000000000000000000000000"
        || span_id == "0000000000000000"
        || !trace_id.chars().all(|value| value.is_ascii_hexdigit())
        || !span_id.chars().all(|value| value.is_ascii_hexdigit())
    {
        return None;
    }
    Some(trace_id)
}

fn compute_deadline(now: &str, default_deadline_ms: Option<u64>) -> Result<Option<String>, String> {
    let Some(default_deadline_ms) = default_deadline_ms else {
        return Ok(None);
    };
    let parsed = OffsetDateTime::parse(now, &Rfc3339).map_err(|error| error.to_string())?;
    let deadline =
        parsed + TimeDuration::milliseconds(i64::try_from(default_deadline_ms).unwrap_or(i64::MAX));
    deadline
        .format(&Rfc3339)
        .map(Some)
        .map_err(|error| error.to_string())
}

/// Prepare a job for `queue_type` of `bindings`; see [`JobManager::prepare`].
pub(crate) fn prepare_submission<TPayload, E>(
    meta: &(impl JobMetaSource + ?Sized),
    bindings: &JobsBinding,
    queue_type: &str,
    payload: TPayload,
) -> Result<PreparedJobSubmission, JobManagerError<E>>
where
    TPayload: Serialize,
{
    if !bindings.queues.contains_key(queue_type) {
        return Err(JobManagerError::MissingQueueBinding {
            queue_type: queue_type.to_owned(),
        });
    }
    let now = meta.now_iso();
    let id = meta.next_job_id();
    let parent = ACTIVE_PARENT_JOB.try_with(Clone::clone).ok();
    let context = parent.as_ref().map_or_else(
        || {
            // Capture a real producer even when submission is the first traced work.
            let request_id = meta.next_job_id();
            tracing::info_span!(
                "trellis.job.create",
                "otel.kind" = "producer",
                "trellis.route" = queue_type,
                "trellis.job.id" = id.as_str(),
                "trellis.request.id" = request_id.as_str(),
            )
            .in_scope(|| new_job_context(request_id, &id, &now))
        },
        |parent| parent.context.clone(),
    );
    let trigger = parent.as_ref().map_or_else(
        || JobTrigger {
            kind: JobTriggerKind::ServiceCode,
            id: None,
            subject: None,
            operation_id: None,
            parent_job_id: None,
            trace_id: None,
            request_id: None,
            scheduled_at: None,
        },
        |parent| JobTrigger {
            kind: JobTriggerKind::ParentJob,
            id: None,
            subject: None,
            operation_id: parent
                .lineage
                .as_ref()
                .and_then(|lineage| lineage.operation_id.clone()),
            parent_job_id: Some(parent.id.clone()),
            trace_id: Some(parent.context.trace_id.clone()),
            request_id: Some(parent.context.request_id.clone()),
            scheduled_at: None,
        },
    );
    let lineage = parent.as_ref().map(|parent| JobLineage {
        parent_job_id: Some(parent.id.clone()),
        root_job_id: Some(
            parent
                .lineage
                .as_ref()
                .and_then(|lineage| lineage.root_job_id.clone())
                .unwrap_or_else(|| parent.id.clone()),
        ),
        operation_id: parent
            .lineage
            .as_ref()
            .and_then(|lineage| lineage.operation_id.clone()),
        related_keys: None,
    });
    Ok(PreparedJobSubmission {
        queue: queue_type.to_owned(),
        job_id: id,
        payload: match serde_json::to_value(payload).map_err(JobManagerError::SerializePayload)? {
            Value::Null => serde_json::json!({}),
            other => other,
        },
        created_at: now,
        context,
        trigger: Some(trigger),
        lineage,
    })
}

#[cfg(test)]
mod deadline_tests {
    use super::compute_deadline;

    #[test]
    fn deadline_is_relative_to_job_creation() {
        assert_eq!(
            compute_deadline("2026-09-13T12:00:00Z", Some(250)).unwrap(),
            Some("2026-09-13T12:00:00.25Z".to_owned())
        );
        assert_eq!(
            compute_deadline("2026-09-13T12:00:00Z", None).unwrap(),
            None
        );
    }
}
