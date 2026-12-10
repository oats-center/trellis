//! PostgreSQL 17+ storage for Jobs projections, timelines, waits, errors,
//! worker presence, and recurring schedules (`trellis_jobs` schema).

use std::collections::BTreeMap;
use std::time::Duration;

use sqlx::migrate::Migrator;
use sqlx::{PgPool, Postgres, Transaction};
use time::format_description::well_known::Rfc3339;
use time::OffsetDateTime;
use trellis_rs::jobs::types::{
    Job, JobLineage, JobState, JobTrigger, JobTriggerKind, JobWaitEdge, JobWaitTargetKind,
};
use trellis_runtime_support::postgres::{
    classify_sqlx_error, run_schema_migrator, PostgresPoolError, SCHEMA_JOBS,
};
use trellis_runtime_support::Failure;

mod metrics;
mod projector;
mod prune;
mod queries;
pub mod repository;
mod schedules;

pub(crate) use projector::{
    get_job_from_tx, get_job_run_timestamps_from_tx, project_timeline_event_on_tx,
    project_wait_edge_on_tx, upsert_error_projection_on_tx, upsert_job_on_tx,
};
pub use repository::JobsRepository;
pub use schedules::{
    deterministic_schedule_job_id, ClaimedDueSchedule, ExportedScheduleState, JobScheduleRecord,
    ListSchedulesFilter,
};

/// Default tenant identifier for single-tenant installations.
pub const DEFAULT_TENANT_ID: &str = "default";

/// Embedded `sqlx` migrator for the `trellis_jobs` schema.
pub static MIGRATOR: Migrator = sqlx::migrate!("./migrations");

/// Applies the `trellis_jobs` schema migrations to `pool`.
pub async fn migrate(pool: &PgPool) -> Result<(), PostgresPoolError> {
    run_schema_migrator(pool, SCHEMA_JOBS, &MIGRATOR).await
}

/// PostgreSQL-backed Jobs projection and schedule store scoped to one tenant.
#[derive(Debug, Clone)]
pub struct JobsStore {
    pub(super) pool: PgPool,
    pub(super) tenant_id: String,
}

/// Filter used when listing projected jobs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListJobsFilter {
    /// Optional service filter.
    pub service: Option<String>,
    /// Optional job type filter.
    pub job_type: Option<String>,
    /// Optional state set filter.
    pub states: Option<Vec<JobState>>,
    /// Optional lower bound on `updated_at`.
    pub since: Option<OffsetDateTime>,
    /// Optional keyset pagination cursor `(updated_at_nanos, service, job_type, id)`.
    pub after: Option<(i64, String, String, String)>,
    /// Maximum number of rows to return.
    pub limit: u64,
}

impl Default for ListJobsFilter {
    fn default() -> Self {
        Self {
            service: None,
            job_type: None,
            states: None,
            since: None,
            after: None,
            limit: u64::MAX,
        }
    }
}

/// Page of projected jobs using the public Jobs list ordering.
#[derive(Debug, Clone, PartialEq)]
pub struct JobsPage {
    /// Jobs in this page.
    pub jobs: Vec<Job>,
    /// Total matching count.
    pub count: u64,
    /// Requested page size limit.
    pub limit: u64,
    /// Cursor for the next page, if more rows exist.
    pub next_after: Option<(i64, String, String, String)>,
}

/// Filter used by the Jobs workbench query surface.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobsWorkbenchFilter {
    /// Optional service filter.
    pub service: Option<String>,
    /// Optional job type filter.
    pub job_type: Option<String>,
    /// Optional state set filter.
    pub states: Option<Vec<JobState>>,
    /// Optional lower bound on `updated_at`.
    pub since: Option<OffsetDateTime>,
    /// Optional full-text search query.
    pub search: Option<String>,
    /// Optional keyed-concurrency queue key filter.
    pub queue_key: Option<String>,
    /// Optional runtime band filter (`queued`, `running`, `slow`, `terminal`).
    pub runtime_band: Option<String>,
    /// Optional trigger kind filter.
    pub trigger: Option<String>,
    /// Sort specification.
    pub sort: JobsWorkbenchSort,
    /// Optional server-side grouping key.
    pub group_by: Option<JobsWorkbenchGroupBy>,
    /// Optional keyset cursor `(primary, updated_at_nanos, service, job_type, id)`.
    pub after: Option<(Option<i64>, i64, String, String, String)>,
    /// Maximum number of rows to return.
    pub limit: u64,
}

/// Sort order used by the Jobs workbench query surface.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct JobsWorkbenchSort {
    /// Field to sort by.
    pub field: JobsWorkbenchSortField,
    /// Whether to sort descending.
    pub descending: bool,
}

impl Default for JobsWorkbenchSort {
    fn default() -> Self {
        Self {
            field: JobsWorkbenchSortField::UpdatedAt,
            descending: true,
        }
    }
}

/// Sortable scalar fields for Jobs workbench rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JobsWorkbenchSortField {
    /// Sort by `updated_at_nanos`.
    UpdatedAt,
    /// Sort by queue age anchor (`created_at_nanos` for queued jobs).
    QueueAge,
    /// Sort by `runtime_ms`.
    Runtime,
    /// Sort by attempt count (`tries`).
    Retries,
    /// Sort groups by queued depth.
    Depth,
    /// Sort groups by failure rate.
    FailureRate,
}

/// Supported server-side grouping keys for Jobs workbench rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JobsWorkbenchGroupBy {
    /// Group by service name.
    Service,
    /// Group by job type.
    Type,
    /// Group by job state.
    State,
    /// Group by concurrency queue key.
    QueueKey,
    /// Group by runtime band.
    RuntimeBand,
    /// Group by trigger kind.
    Trigger,
}

/// Page of projected jobs with scalar workbench fields.
#[derive(Debug, Clone, PartialEq)]
pub struct JobsWorkbenchPage {
    /// Entries in this page.
    pub entries: Vec<JobsWorkbenchEntry>,
    /// Total matching count.
    pub count: u64,
    /// Requested page size limit.
    pub limit: u64,
    /// Cursor for the next page, if more rows exist.
    pub next_after: Option<(Option<i64>, i64, String, String, String)>,
    /// Aggregate state counts across matching jobs.
    pub stats: JobsWorkbenchStats,
}

/// One projected Jobs workbench row.
#[derive(Debug, Clone, PartialEq)]
pub struct JobsWorkbenchEntry {
    /// Decoded job model.
    pub job: Job,
    /// Elapsed runtime in milliseconds, when started.
    pub runtime_ms: Option<i64>,
    /// Queue-age anchor timestamp in nanoseconds, when queued.
    pub queue_age_anchor_nanos: Option<i64>,
    /// Optional keyed-concurrency queue key.
    pub queue_key: Option<String>,
    /// Optional computed runtime band.
    pub runtime_band: Option<String>,
    /// Optional normalized last-error fingerprint.
    pub last_error_fingerprint: Option<String>,
    /// Relation label when returned from `list_related_jobs`.
    pub matched_by: Option<String>,
    /// Currently active wait edges for this job.
    pub waiting_on: Vec<JobWaitEdge>,
}

/// One active wait projected for a job.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobWaitProjection {
    /// Owning service.
    pub service: String,
    /// Owning job type.
    pub job_type: String,
    /// Owning job ID.
    pub job_id: String,
    /// Decoded wait edge.
    pub wait_edge: JobWaitEdge,
}

/// Aggregate projection for one normalized job error fingerprint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobErrorProjection {
    /// Normalized error fingerprint.
    pub fingerprint: String,
    /// Sample error message.
    pub message: String,
    /// First-seen RFC 3339 timestamp.
    pub first_seen: String,
    /// Last-seen RFC 3339 timestamp.
    pub last_seen: String,
    /// Total observed occurrences.
    pub occurrence_count: u64,
    /// Sample service name.
    pub sample_service: String,
    /// Sample job type.
    pub sample_job_type: String,
    /// Sample job state token.
    pub sample_state: String,
}

/// One grouped Jobs workbench aggregate row.
#[derive(Debug, Clone, PartialEq)]
pub struct JobsWorkbenchGroup {
    /// Group key.
    pub key: String,
    /// Display label.
    pub label: String,
    /// Total jobs in the group.
    pub count: u64,
    /// Queued (`pending` + `retry`) depth in the group.
    pub depth: Option<u64>,
    /// Ratio of `failed` + `dead` jobs to `count`.
    pub failure_rate: Option<f64>,
    /// Latest `updated_at` timestamp in the group.
    pub latest_updated_at: Option<String>,
    /// Oldest `created_at` timestamp in the group.
    pub oldest_created_at: Option<String>,
    /// State token when grouped by state.
    pub state: Option<String>,
}

/// Jobs workbench aggregate counts.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct JobsWorkbenchStats {
    /// Total matching jobs.
    pub total: u64,
    /// Counts keyed by state token.
    pub by_state: BTreeMap<String, u64>,
    /// Count of `pending` + `retry` jobs.
    pub queued: Option<u64>,
    /// Count of `active` jobs.
    pub running: Option<u64>,
    /// Count of `failed` jobs.
    pub failed: Option<u64>,
    /// Count of `dead` jobs.
    pub dead: Option<u64>,
    /// Count of `active` jobs with `runtime_ms >= 60000`.
    pub slow: Option<u64>,
}

/// Filter used by the Jobs metrics dashboard surface.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobsMetricsFilter {
    /// Optional service filter.
    pub service: Option<String>,
    /// Optional job type filter.
    pub job_type: Option<String>,
    /// Optional state set filter.
    pub states: Option<Vec<JobState>>,
    /// Inclusive window start.
    pub since: OffsetDateTime,
    /// Exclusive window end.
    pub until: OffsetDateTime,
    /// Bucket step width in nanoseconds.
    pub step_nanos: i64,
    /// Optional concurrency queue key filter.
    pub queue_key: Option<String>,
    /// Optional trigger kind filter.
    pub trigger: Option<String>,
    /// Grouping key.
    pub group_by: JobsWorkbenchGroupBy,
}

/// Percentile latency summary in milliseconds.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct JobsMetricsLatency {
    /// Number of samples.
    pub count: u64,
    /// 50th percentile in milliseconds.
    pub p50_ms: Option<u64>,
    /// 95th percentile in milliseconds.
    pub p95_ms: Option<u64>,
    /// Maximum value in milliseconds.
    pub max_ms: Option<u64>,
}

/// Aggregated metrics summary for one group.
#[derive(Debug, Clone, PartialEq)]
pub struct JobsMetricsSummaryGroup {
    /// Group key.
    pub key: String,
    /// Group display label.
    pub label: String,
    /// Total jobs in window.
    pub total: u64,
    /// Counts by state token.
    pub by_state: BTreeMap<String, u64>,
    /// Active count.
    pub running: Option<u64>,
    /// Queued count.
    pub queued: Option<u64>,
    /// Failed count.
    pub failed: Option<u64>,
    /// Dead count.
    pub dead: Option<u64>,
    /// Slow active count.
    pub slow: Option<u64>,
    /// Ratio of failed + dead to total.
    pub failure_rate: Option<f64>,
    /// Runtime latency summary.
    pub runtime: JobsMetricsLatency,
    /// Queue-wait latency summary.
    pub queue_wait: JobsMetricsLatency,
    /// Oldest `created_at` timestamp.
    pub oldest_created_at: Option<String>,
    /// Latest `updated_at` timestamp.
    pub latest_updated_at: Option<String>,
}

/// Per-group counts and latencies inside one time bucket.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct JobsMetricsBucketGroup {
    /// Group key.
    pub key: String,
    /// Group display label.
    pub label: String,
    /// Created events count.
    pub submitted: u64,
    /// Started events count.
    pub started: u64,
    /// Completed events count.
    pub completed: u64,
    /// Failed events count.
    pub failed: u64,
    /// Retry / retried events count.
    pub retried: u64,
    /// Dead events count.
    pub dead: u64,
    /// Cancelled / expired / skipped / stale events count.
    pub cancelled: u64,
    /// Dismissed events count.
    pub dismissed: u64,
    /// Runtime latency summary.
    pub runtime: JobsMetricsLatency,
    /// Queue-wait latency summary.
    pub queue_wait: JobsMetricsLatency,
}

/// One time bucket of metrics across groups.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobsMetricsBucket {
    /// Inclusive bucket start timestamp (RFC 3339).
    pub start: String,
    /// Exclusive bucket end timestamp (RFC 3339).
    pub end: String,
    /// Group summaries in this bucket.
    pub groups: Vec<JobsMetricsBucketGroup>,
}

/// Complete metrics response payload from storage.
#[derive(Debug, Clone, PartialEq)]
pub struct JobsMetricsPage {
    /// Window-wide grouped summaries.
    pub summary: Vec<JobsMetricsSummaryGroup>,
    /// Ordered time buckets.
    pub buckets: Vec<JobsMetricsBucket>,
}

/// One projected lifecycle event for a job evidence timeline.
#[derive(Debug, Clone, PartialEq)]
pub struct JobTimelineEvent {
    /// Monotonic per-job sequence number.
    pub sequence: u64,
    /// Lifecycle event type token.
    pub event_type: String,
    /// Job state token after this event.
    pub state: String,
    /// Previous job state token, when reported.
    pub previous_state: Option<String>,
    /// Event RFC 3339 timestamp.
    pub timestamp: String,
    /// Attempt count at this event.
    pub tries: u64,
    /// Optional human message (progress or admin reason).
    pub message: Option<String>,
    /// Optional error message.
    pub error_message: Option<String>,
    /// Optional serialized progress JSON.
    pub progress_json: Option<String>,
    /// Optional serialized logs JSON.
    pub logs_json: Option<String>,
    /// Optional worker instance ID.
    pub worker_instance_id: Option<String>,
    /// Raw event JSON payload.
    pub raw_event_json: String,
    /// Whether this event changed the projected job state.
    pub projected: Option<bool>,
    /// Optional non-projection reason.
    pub reason: Option<String>,
}

/// Keyed concurrency metadata projected from job lifecycle event metadata.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct JobConcurrencyMetadata {
    /// Display concurrency key.
    pub key: String,
    /// Hashed concurrency key.
    pub key_hash: String,
    /// Active worker instance ID.
    pub instance_id: Option<String>,
    /// Latest concurrency heartbeat timestamp.
    pub heartbeat_at: Option<String>,
    /// Current lease expiration timestamp.
    pub lease_expires_at: Option<String>,
    /// Number of stale lease takeovers observed.
    pub stale_takeover_count: Option<u64>,
}

/// Queue policy metadata projected from job lifecycle event metadata.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct JobQueuePolicyMetadata {
    /// Policy outcome token.
    pub outcome: String,
    /// Optional policy reason.
    pub reason: Option<String>,
    /// Optional existing job ID referenced by the policy.
    pub existing_job_id: Option<String>,
    /// Optional replaced job ID referenced by the policy.
    pub replaced_job_id: Option<String>,
}

/// Optional admin metadata associated with one projected job.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct JobProjectionMetadata {
    /// Keyed concurrency metadata.
    pub concurrency: Option<JobConcurrencyMetadata>,
    /// Queue policy metadata.
    pub queue_policy: Option<JobQueuePolicyMetadata>,
}

/// Sparse metadata patch extracted from one lifecycle event payload.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct JobProjectionMetadataPatch {
    /// Keyed concurrency metadata patch.
    pub concurrency: Option<JobConcurrencyMetadata>,
    /// Queue policy metadata patch.
    pub queue_policy: Option<JobQueuePolicyMetadata>,
}

/// Projected trigger and lineage metadata for one job.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct JobLineageProjection {
    /// Trigger descriptor.
    pub trigger: Option<JobTrigger>,
    /// Lineage descriptor.
    pub lineage: Option<JobLineage>,
}

/// Current-run enqueue and first-start timestamps preserved across replays (#271).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct JobRunTimestamps {
    /// Timestamp when the current run was enqueued (initial `Created` or latest `Retried`).
    pub current_run_enqueued_at: Option<String>,
    /// Timestamp of the first `Started` event after `current_run_enqueued_at`.
    pub current_run_started_at: Option<String>,
}

/// Projection-backed active job entry for one keyed-concurrency key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProjectedJobKeyActive {
    /// Active job ID.
    pub job_id: String,
    /// Owning worker instance ID.
    pub instance_id: Option<String>,
    /// Start timestamp.
    pub started_at: Option<String>,
    /// Latest heartbeat timestamp.
    pub heartbeat_at: Option<String>,
    /// Lease expiration timestamp.
    pub lease_expires_at: Option<String>,
}

/// Projection-backed queued job entry for one keyed-concurrency key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProjectedJobKeyQueued {
    /// Queued job ID.
    pub job_id: String,
    /// Creation timestamp.
    pub created_at: String,
}

/// Projection-backed state for one keyed-concurrency key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProjectedJobKey {
    /// Owning service name.
    pub service: String,
    /// Owning job type.
    pub job_type: String,
    /// Display concurrency key.
    pub key: String,
    /// Hashed concurrency key.
    pub key_hash: String,
    /// Currently active jobs for this key.
    pub active: Vec<ProjectedJobKeyActive>,
    /// Currently queued jobs for this key.
    pub queued: Vec<ProjectedJobKeyQueued>,
    /// Highest observed stale takeover count.
    pub stale_takeover_count: u64,
    /// Most recent queue policy reason.
    pub latest_policy_reason: Option<String>,
}

/// Errors returned by the PostgreSQL Jobs projection store.
#[derive(Debug, thiserror::Error)]
pub enum JobsStoreError {
    /// PostgreSQL query or connection failure.
    #[error("postgres operation failed: {0}")]
    Sqlx(#[from] sqlx::Error),
    /// JSON serialization failure.
    #[error("failed to encode {model}: {details}")]
    EncodeJson {
        /// Model name being serialized.
        model: &'static str,
        /// Underlying error details.
        details: String,
    },
    /// JSON deserialization failure.
    #[error("failed to decode {model}: {details}")]
    DecodeJson {
        /// Model name being deserialized.
        model: &'static str,
        /// Underlying error details.
        details: String,
    },
    /// Caller input validation failure.
    #[error("invalid {field}: {details}")]
    Validation {
        /// Invalid field name.
        field: &'static str,
        /// Validation failure details.
        details: String,
    },
}

impl JobsStoreError {
    /// Whether the database itself is unusable, so retrying cannot help.
    pub(crate) fn database_unusable(&self) -> bool {
        matches!(
            self,
            Self::Sqlx(error) if classify_sqlx_error(error) == Failure::Unusable
        )
    }

    /// Whether the failure is transient and can be retried.
    pub(crate) fn transient(&self) -> bool {
        matches!(
            self,
            Self::Sqlx(error) if classify_sqlx_error(error) == Failure::Transient
        )
    }
}

impl JobsStore {
    /// Creates a new tenant-scoped [`JobsStore`] backed by `pool`.
    #[must_use]
    pub fn new(pool: PgPool, tenant_id: impl Into<String>) -> Self {
        Self {
            pool,
            tenant_id: tenant_id.into(),
        }
    }

    /// Returns a clone of this store scoped to a different `tenant_id`.
    #[must_use]
    pub fn for_tenant(&self, tenant_id: impl Into<String>) -> Self {
        Self {
            pool: self.pool.clone(),
            tenant_id: tenant_id.into(),
        }
    }

    /// Returns a reference to the underlying PostgreSQL connection pool.
    #[must_use]
    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    /// Returns the tenant identifier this store is scoped to.
    #[must_use]
    pub fn tenant_id(&self) -> &str {
        &self.tenant_id
    }

    /// Returns the already-established projection identity without writing.
    pub async fn established_projection_id(&self) -> Result<String, JobsStoreError> {
        let value = sqlx::query_scalar!(
            r#"
            SELECT projection_id
            FROM trellis_jobs.jobs_projection_checkpoint
            WHERE tenant_id = $1 AND projection_id IS NOT NULL
            "#,
            &self.tenant_id,
        )
        .fetch_optional(&self.pool)
        .await?
        .flatten()
        .ok_or(sqlx::Error::RowNotFound)?;
        Ok(value)
    }

    /// Returns the stable identity for this tenant's Jobs projection, creating it if absent.
    pub async fn projection_id(&self) -> Result<String, JobsStoreError> {
        if let Some(Some(id)) = sqlx::query_scalar!(
            r#"
            SELECT projection_id
            FROM trellis_jobs.jobs_projection_checkpoint
            WHERE tenant_id = $1
            "#,
            &self.tenant_id,
        )
        .fetch_optional(&self.pool)
        .await?
        {
            return Ok(id);
        }

        let candidate = format!("{:032x}", ulid::Ulid::generate().0);
        let id = sqlx::query_scalar!(
            r#"
            INSERT INTO trellis_jobs.jobs_projection_checkpoint (tenant_id, projection_id)
            VALUES ($1, $2)
            ON CONFLICT (tenant_id) DO UPDATE SET
                projection_id = COALESCE(
                    trellis_jobs.jobs_projection_checkpoint.projection_id,
                    EXCLUDED.projection_id
                )
            RETURNING projection_id
            "#,
            &self.tenant_id,
            candidate,
        )
        .fetch_one(&self.pool)
        .await?
        .ok_or(sqlx::Error::RowNotFound)?;
        Ok(id)
    }

    /// Returns the latest Jobs stream sequence durably covered by this projection.
    pub async fn projected_sequence(&self) -> Result<u64, JobsStoreError> {
        let Some(seq) = sqlx::query_scalar!(
            r#"
            SELECT last_projected_sequence
            FROM trellis_jobs.jobs_projection_checkpoint
            WHERE tenant_id = $1
            "#,
            &self.tenant_id,
        )
        .fetch_optional(&self.pool)
        .await?
        else {
            return Ok(0);
        };
        Ok(u64::try_from(seq).unwrap_or(0))
    }

    /// Advances the durable Jobs stream projection checkpoint monotonically.
    pub async fn advance_projected_sequence(
        &self,
        stream_sequence: u64,
    ) -> Result<(), JobsStoreError> {
        let seq = u64_to_i64(stream_sequence);
        sqlx::query!(
            r#"
            INSERT INTO trellis_jobs.jobs_projection_checkpoint (tenant_id, last_projected_sequence)
            VALUES ($1, $2)
            ON CONFLICT (tenant_id) DO UPDATE SET
                last_projected_sequence = GREATEST(
                    trellis_jobs.jobs_projection_checkpoint.last_projected_sequence,
                    EXCLUDED.last_projected_sequence
                )
            "#,
            &self.tenant_id,
            seq,
        )
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Begins a PostgreSQL transaction on this store's pool.
    pub(crate) async fn begin_tx(&self) -> Result<Transaction<'_, Postgres>, JobsStoreError> {
        Ok(self.pool.begin().await?)
    }
}

pub(super) fn timestamp_nanos_to_string(nanos: i64) -> String {
    OffsetDateTime::from_unix_timestamp_nanos(i128::from(nanos))
        .unwrap_or(OffsetDateTime::UNIX_EPOCH)
        .format(&Rfc3339)
        .unwrap_or_else(|_| "1970-01-01T00:00:00Z".to_string())
}

pub(super) fn u64_to_i64(value: u64) -> i64 {
    i64::try_from(value).unwrap_or(i64::MAX)
}

pub(super) fn job_state_token(state: JobState) -> &'static str {
    match state {
        JobState::Pending => "pending",
        JobState::Active => "active",
        JobState::Retry => "retry",
        JobState::Completed => "completed",
        JobState::Failed => "failed",
        JobState::Cancelled => "cancelled",
        JobState::Expired => "expired",
        JobState::Skipped => "skipped",
        JobState::Stale => "stale",
        JobState::Dead => "dead",
        JobState::Dismissed => "dismissed",
    }
}

pub(super) fn trigger_kind_token(kind: JobTriggerKind) -> &'static str {
    match kind {
        JobTriggerKind::Schedule => "schedule",
        JobTriggerKind::Operation => "operation",
        JobTriggerKind::Rpc => "rpc",
        JobTriggerKind::Event => "event",
        JobTriggerKind::ManualReplay => "manualReplay",
        JobTriggerKind::ServiceCode => "serviceCode",
        JobTriggerKind::ParentJob => "parentJob",
    }
}

pub(super) fn wait_target_kind_token(kind: JobWaitTargetKind) -> &'static str {
    match kind {
        JobWaitTargetKind::Job => "job",
        JobWaitTargetKind::Operation => "operation",
        JobWaitTargetKind::External => "external",
    }
}

pub(super) fn parse_timestamp(timestamp: &str) -> OffsetDateTime {
    OffsetDateTime::parse(timestamp, &Rfc3339).unwrap_or(OffsetDateTime::UNIX_EPOCH)
}

pub(super) fn timestamp_str_nanos(timestamp: &str) -> i64 {
    timestamp_nanos(parse_timestamp(timestamp))
}

pub(super) fn timestamp_nanos(timestamp: OffsetDateTime) -> i64 {
    i64::try_from(timestamp.unix_timestamp_nanos()).unwrap_or_else(|_| {
        if timestamp < OffsetDateTime::UNIX_EPOCH {
            i64::MIN
        } else {
            i64::MAX
        }
    })
}

#[cfg(test)]
pub(crate) mod tests;
