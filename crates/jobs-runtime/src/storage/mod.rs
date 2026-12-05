use std::collections::BTreeMap;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use rusqlite::{types::Value as SqlValue, Connection, OptionalExtension, Transaction};
use time::format_description::well_known::Rfc3339;
use time::OffsetDateTime;
use trellis_rs::jobs::types::{
    Job, JobLineage, JobState, JobTrigger, JobTriggerKind, JobWaitEdge, JobWaitTargetKind,
};

mod metrics;
mod projector;
mod prune;
mod queries;
pub mod repository;
mod schedules;
pub(crate) use projector::{
    apply_job_metadata_patch_on_connection, get_job_from_connection,
    project_timeline_event_on_connection, project_wait_edge_on_connection,
    upsert_error_projection_on_connection, upsert_job_lineage_on_connection,
    upsert_job_on_connection,
};
pub use repository::JobsRepository;
pub use schedules::{ExportedScheduleState, JobScheduleRecord, ListSchedulesFilter};

/// Canonical SQLite migrations shared with the production runtime's migration runner.
pub mod sqlite_migrations {
    use refinery::embed_migrations;
    embed_migrations!("src/storage/sqlite");
}

#[derive(Debug)]
pub(super) struct OffloadConnection(Option<Connection>);

impl OffloadConnection {
    fn new(connection: Connection) -> Self {
        Self(Some(connection))
    }
}

impl std::ops::Deref for OffloadConnection {
    type Target = Connection;

    fn deref(&self) -> &Connection {
        self.0.as_ref().expect("SQLite connection already dropped")
    }
}

impl std::ops::DerefMut for OffloadConnection {
    fn deref_mut(&mut self) -> &mut Connection {
        self.0.as_mut().expect("SQLite connection already dropped")
    }
}

impl Drop for OffloadConnection {
    fn drop(&mut self) {
        let Some(connection) = self.0.take() else {
            return;
        };
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread {
                drop(handle.spawn_blocking(move || drop(connection)));
                return;
            }
        }
        drop(connection);
    }
}

/// SQLite-backed Jobs projection store.
#[derive(Debug, Clone)]
pub struct SqliteJobsStore {
    pub(super) connection: Arc<Mutex<OffloadConnection>>,
}

/// Filter used when listing projected jobs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListJobsFilter {
    pub service: Option<String>,
    pub job_type: Option<String>,
    pub states: Option<Vec<JobState>>,
    pub since: Option<OffsetDateTime>,
    pub after: Option<(i64, String, String, String)>,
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
    pub jobs: Vec<Job>,
    pub count: u64,
    pub limit: u64,
    pub next_after: Option<(i64, String, String, String)>,
}

/// Filter used by the Jobs workbench query surface.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobsWorkbenchFilter {
    pub service: Option<String>,
    pub job_type: Option<String>,
    pub states: Option<Vec<JobState>>,
    pub since: Option<OffsetDateTime>,
    pub search: Option<String>,
    pub queue_key: Option<String>,
    pub runtime_band: Option<String>,
    pub trigger: Option<String>,
    pub sort: JobsWorkbenchSort,
    pub group_by: Option<JobsWorkbenchGroupBy>,
    pub after: Option<(Option<i64>, i64, String, String, String)>,
    pub limit: u64,
}

/// Sort order used by the Jobs workbench query surface.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct JobsWorkbenchSort {
    pub field: JobsWorkbenchSortField,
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
    UpdatedAt,
    QueueAge,
    Runtime,
    Retries,
    Depth,
    FailureRate,
}

/// Supported server-side grouping keys for Jobs workbench rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JobsWorkbenchGroupBy {
    Service,
    Type,
    State,
    QueueKey,
    RuntimeBand,
    Trigger,
}

/// Page of projected jobs with scalar workbench fields.
#[derive(Debug, Clone, PartialEq)]
pub struct JobsWorkbenchPage {
    pub entries: Vec<JobsWorkbenchEntry>,
    pub count: u64,
    pub limit: u64,
    pub next_after: Option<(Option<i64>, i64, String, String, String)>,
    pub stats: JobsWorkbenchStats,
}

/// One projected Jobs workbench row.
#[derive(Debug, Clone, PartialEq)]
pub struct JobsWorkbenchEntry {
    pub job: Job,
    pub runtime_ms: Option<i64>,
    pub queue_age_anchor_nanos: Option<i64>,
    pub queue_key: Option<String>,
    pub runtime_band: Option<String>,
    pub last_error_fingerprint: Option<String>,
    pub matched_by: Option<String>,
    pub waiting_on: Vec<JobWaitEdge>,
}

/// One active wait projected for a job.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobWaitProjection {
    pub service: String,
    pub job_type: String,
    pub job_id: String,
    pub wait_edge: JobWaitEdge,
}

#[derive(Debug, Clone, PartialEq, Eq)]
/// Aggregate projection for one normalized job error fingerprint.
pub struct JobErrorProjection {
    pub fingerprint: String,
    pub message: String,
    pub first_seen: String,
    pub last_seen: String,
    pub occurrence_count: u64,
    pub sample_service: String,
    pub sample_job_type: String,
    pub sample_state: String,
}

/// One grouped Jobs workbench aggregate row.
#[derive(Debug, Clone, PartialEq)]
pub struct JobsWorkbenchGroup {
    pub key: String,
    pub label: String,
    pub count: u64,
    pub depth: Option<u64>,
    pub failure_rate: Option<f64>,
    pub latest_updated_at: Option<String>,
    pub oldest_created_at: Option<String>,
    pub state: Option<String>,
}

/// Jobs workbench aggregate counts.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct JobsWorkbenchStats {
    pub total: u64,
    pub by_state: BTreeMap<String, u64>,
    pub queued: Option<u64>,
    pub running: Option<u64>,
    pub failed: Option<u64>,
    pub dead: Option<u64>,
    pub slow: Option<u64>,
}

/// Filter used by the Jobs metrics dashboard surface.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobsMetricsFilter {
    pub service: Option<String>,
    pub job_type: Option<String>,
    pub states: Option<Vec<JobState>>,
    pub since: OffsetDateTime,
    pub until: OffsetDateTime,
    pub step_nanos: i64,
    pub queue_key: Option<String>,
    pub trigger: Option<String>,
    pub group_by: JobsWorkbenchGroupBy,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct JobsMetricsLatency {
    pub count: u64,
    pub p50_ms: Option<u64>,
    pub p95_ms: Option<u64>,
    pub max_ms: Option<u64>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct JobsMetricsSummaryGroup {
    pub key: String,
    pub label: String,
    pub total: u64,
    pub by_state: BTreeMap<String, u64>,
    pub running: Option<u64>,
    pub queued: Option<u64>,
    pub failed: Option<u64>,
    pub dead: Option<u64>,
    pub slow: Option<u64>,
    pub failure_rate: Option<f64>,
    pub runtime: JobsMetricsLatency,
    pub queue_wait: JobsMetricsLatency,
    pub oldest_created_at: Option<String>,
    pub latest_updated_at: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct JobsMetricsBucketGroup {
    pub key: String,
    pub label: String,
    pub submitted: u64,
    pub started: u64,
    pub completed: u64,
    pub failed: u64,
    pub retried: u64,
    pub dead: u64,
    pub cancelled: u64,
    pub dismissed: u64,
    pub runtime: JobsMetricsLatency,
    pub queue_wait: JobsMetricsLatency,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobsMetricsBucket {
    pub start: String,
    pub end: String,
    pub groups: Vec<JobsMetricsBucketGroup>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct JobsMetricsPage {
    pub summary: Vec<JobsMetricsSummaryGroup>,
    pub buckets: Vec<JobsMetricsBucket>,
}

/// One projected lifecycle event for a job evidence timeline.
#[derive(Debug, Clone, PartialEq)]
pub struct JobTimelineEvent {
    pub sequence: u64,
    pub event_type: String,
    pub state: String,
    pub previous_state: Option<String>,
    pub timestamp: String,
    pub tries: u64,
    pub message: Option<String>,
    pub error_message: Option<String>,
    pub progress_json: Option<String>,
    pub logs_json: Option<String>,
    pub worker_instance_id: Option<String>,
    pub raw_event_json: String,
    pub projected: Option<bool>,
    pub reason: Option<String>,
}

/// Keyed concurrency metadata projected from job lifecycle event metadata.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct JobConcurrencyMetadata {
    pub key: String,
    pub key_hash: String,
    pub instance_id: Option<String>,
    pub heartbeat_at: Option<String>,
    pub lease_expires_at: Option<String>,
    pub stale_takeover_count: Option<u64>,
}

/// Queue policy metadata projected from job lifecycle event metadata.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct JobQueuePolicyMetadata {
    pub outcome: String,
    pub reason: Option<String>,
    pub existing_job_id: Option<String>,
    pub replaced_job_id: Option<String>,
}

/// Optional admin metadata associated with one projected job.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct JobProjectionMetadata {
    pub concurrency: Option<JobConcurrencyMetadata>,
    pub queue_policy: Option<JobQueuePolicyMetadata>,
}

/// Sparse metadata patch extracted from one lifecycle event payload.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct JobProjectionMetadataPatch {
    pub concurrency: Option<JobConcurrencyMetadata>,
    pub queue_policy: Option<JobQueuePolicyMetadata>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct JobLineageProjection {
    pub trigger: Option<JobTrigger>,
    pub lineage: Option<JobLineage>,
}

/// Projection-backed active job entry for one keyed-concurrency key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProjectedJobKeyActive {
    pub job_id: String,
    pub instance_id: Option<String>,
    pub started_at: Option<String>,
    pub heartbeat_at: Option<String>,
    pub lease_expires_at: Option<String>,
}

/// Projection-backed queued job entry for one keyed-concurrency key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProjectedJobKeyQueued {
    pub job_id: String,
    pub created_at: String,
}

/// Projection-backed state for one keyed-concurrency key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProjectedJobKey {
    pub service: String,
    pub job_type: String,
    pub key: String,
    pub key_hash: String,
    pub active: Vec<ProjectedJobKeyActive>,
    pub queued: Vec<ProjectedJobKeyQueued>,
    pub stale_takeover_count: u64,
    pub latest_policy_reason: Option<String>,
}

/// Errors returned by the SQLite Jobs projection store.
#[derive(Debug, thiserror::Error)]
pub enum SqliteJobsStoreError {
    #[error("sqlite operation failed: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("sqlite connection lock is poisoned")]
    Poisoned,
    #[error("failed to encode {model}: {details}")]
    EncodeJson {
        model: &'static str,
        details: String,
    },
    #[error("failed to decode {model}: {details}")]
    DecodeJson {
        model: &'static str,
        details: String,
    },
    #[error("invalid {field}: {details}")]
    Validation {
        field: &'static str,
        details: String,
    },
}

impl SqliteJobsStoreError {
    /// Whether the database itself is unusable, so trying again cannot help:
    /// the file is corrupt or is not a database. A lock another connection
    /// holds, a busy database or an I/O error can pass.
    pub(crate) fn database_unusable(&self) -> bool {
        matches!(
            self,
            Self::Sqlite(error) if matches!(
                error.sqlite_error_code(),
                Some(rusqlite::ErrorCode::DatabaseCorrupt | rusqlite::ErrorCode::NotADatabase)
            )
        )
    }

    /// Whether the failure can pass, so the same work is tried again: a lock
    /// another connection holds, a busy database, an interrupted or failed
    /// I/O, a full disk. Anything else fails the same way again.
    pub(crate) fn transient(&self) -> bool {
        use rusqlite::ErrorCode;
        matches!(
            self,
            Self::Sqlite(error) if matches!(
                error.sqlite_error_code(),
                Some(
                    ErrorCode::DatabaseBusy
                        | ErrorCode::DatabaseLocked
                        | ErrorCode::OperationInterrupted
                        | ErrorCode::SystemIoFailure
                        | ErrorCode::DiskFull
                        | ErrorCode::OutOfMemory
                        | ErrorCode::CannotOpen
                        | ErrorCode::FileLockingProtocolFailed
                        | ErrorCode::SchemaChanged
                        | ErrorCode::ReadOnly
                )
            )
        )
    }
}

impl SqliteJobsStore {
    /// Open a store at `path` and initialize the schema if needed. The
    /// connection waits up to `busy_timeout` for a lock another connection
    /// holds before failing with "database is locked".
    pub fn open(
        path: impl AsRef<Path>,
        busy_timeout: std::time::Duration,
    ) -> Result<Self, SqliteJobsStoreError> {
        let connection = Connection::open(path)?;
        connection.busy_timeout(busy_timeout)?;
        connection.pragma_update(None, "foreign_keys", true)?;
        let journal_mode: String =
            connection.query_row("PRAGMA journal_mode", [], |row| row.get(0))?;
        if !journal_mode.eq_ignore_ascii_case("wal") {
            connection.pragma_update(None, "journal_mode", "wal")?;
        }
        connection.pragma_update(None, "synchronous", "normal")?;
        let store = Self {
            connection: Arc::new(Mutex::new(OffloadConnection::new(connection))),
        };
        store.initialize_schema()?;
        Ok(store)
    }

    /// Open an in-memory store and initialize the schema. Intended for tests.
    pub fn open_in_memory() -> Result<Self, SqliteJobsStoreError> {
        let connection = Connection::open_in_memory()?;
        connection.pragma_update(None, "foreign_keys", true)?;
        let store = Self {
            connection: Arc::new(Mutex::new(OffloadConnection::new(connection))),
        };
        store.initialize_schema()?;
        Ok(store)
    }

    /// Initialize the projection schema. Safe to call more than once.
    ///
    /// The runtime migration baseline is the single authoritative schema
    /// definition; persistent setup applies it through the migration runner.
    pub fn initialize_schema(&self) -> Result<(), SqliteJobsStoreError> {
        let connection = self
            .connection
            .lock()
            .map_err(|_| SqliteJobsStoreError::Poisoned)?;
        connection.execute_batch(include_str!("sqlite/V1__jobs_projection_init.sql"))?;
        connection.execute_batch(include_str!("sqlite/V2__jobs_schedules.sql"))?;
        Ok(())
    }

    /// Return the already-established projection identity without writing.
    ///
    /// Telemetry polls use this pure read: it never inserts the identity and
    /// never waits on the writer lock for a mutation. The owner establishes the
    /// identity during normal initialization.
    pub fn established_projection_id(&self) -> Result<String, SqliteJobsStoreError> {
        let connection = self
            .connection
            .lock()
            .map_err(|_| SqliteJobsStoreError::Poisoned)?;
        connection
            .query_row(
                "SELECT value FROM projection_metadata WHERE name = 'projection_id'",
                [],
                |row| row.get(0),
            )
            .map_err(SqliteJobsStoreError::from)
    }

    /// Return the stable identity for this local projection database.
    pub fn projection_id(&self) -> Result<String, SqliteJobsStoreError> {
        let connection = self
            .connection
            .lock()
            .map_err(|_| SqliteJobsStoreError::Poisoned)?;
        let select = "SELECT value FROM projection_metadata WHERE name = 'projection_id'";
        // Once established, the identity is only read, so a lock another
        // connection holds does not hold it up.
        if let Some(id) = connection
            .query_row(select, [], |row| row.get(0))
            .optional()?
        {
            return Ok(id);
        }
        connection.execute(
            "INSERT OR IGNORE INTO projection_metadata (name, value) \
            VALUES ('projection_id', lower(hex(randomblob(16))))",
            [],
        )?;
        connection
            .query_row(select, [], |row| row.get(0))
            .map_err(SqliteJobsStoreError::from)
    }

    /// Return the latest Jobs stream sequence durably covered by this projection.
    pub fn projected_sequence(&self) -> Result<u64, SqliteJobsStoreError> {
        let connection = self
            .connection
            .lock()
            .map_err(|_| SqliteJobsStoreError::Poisoned)?;
        let value: String = connection.query_row(
            "SELECT value FROM projection_metadata WHERE name = 'last_projected_sequence'",
            [],
            |row| row.get(0),
        )?;
        value
            .parse::<u64>()
            .map_err(|error| SqliteJobsStoreError::DecodeJson {
                model: "Jobs projection checkpoint",
                details: error.to_string(),
            })
    }

    /// Advance the durable Jobs stream projection checkpoint monotonically.
    pub fn advance_projected_sequence(
        &self,
        stream_sequence: u64,
    ) -> Result<(), SqliteJobsStoreError> {
        let connection = self
            .connection
            .lock()
            .map_err(|_| SqliteJobsStoreError::Poisoned)?;
        connection.execute(
            "UPDATE projection_metadata \
            SET value = max(CAST(value AS INTEGER), ?1) \
            WHERE name = 'last_projected_sequence'",
            [stream_sequence],
        )?;
        Ok(())
    }

    pub(crate) fn with_write_transaction<T>(
        &self,
        f: impl FnOnce(&Transaction<'_>) -> Result<T, SqliteJobsStoreError>,
    ) -> Result<T, SqliteJobsStoreError> {
        let mut connection = self
            .connection
            .lock()
            .map_err(|_| SqliteJobsStoreError::Poisoned)?;
        let transaction = connection.transaction()?;
        let value = f(&transaction)?;
        transaction.commit()?;
        Ok(value)
    }
}

fn timestamp_nanos_to_string(nanos: i64) -> String {
    OffsetDateTime::from_unix_timestamp_nanos(i128::from(nanos))
        .unwrap_or(OffsetDateTime::UNIX_EPOCH)
        .format(&Rfc3339)
        .unwrap_or_else(|_| "1970-01-01T00:00:00Z".to_string())
}

fn sql_u64(value: u64) -> SqlValue {
    SqlValue::Integer(i64::try_from(value).unwrap_or(i64::MAX))
}

fn job_state_token(state: JobState) -> &'static str {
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

fn trigger_kind_token(kind: JobTriggerKind) -> &'static str {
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

fn wait_target_kind_token(kind: JobWaitTargetKind) -> &'static str {
    match kind {
        JobWaitTargetKind::Job => "job",
        JobWaitTargetKind::Operation => "operation",
        JobWaitTargetKind::External => "external",
    }
}

fn parse_timestamp(timestamp: &str) -> OffsetDateTime {
    OffsetDateTime::parse(timestamp, &Rfc3339).unwrap_or(OffsetDateTime::UNIX_EPOCH)
}

fn timestamp_str_nanos(timestamp: &str) -> i64 {
    timestamp_nanos(parse_timestamp(timestamp))
}

fn timestamp_nanos(timestamp: OffsetDateTime) -> i64 {
    i64::try_from(timestamp.unix_timestamp_nanos()).unwrap_or_else(|_| {
        if timestamp < OffsetDateTime::UNIX_EPOCH {
            i64::MIN
        } else {
            i64::MAX
        }
    })
}

#[cfg(test)]
mod tests;
