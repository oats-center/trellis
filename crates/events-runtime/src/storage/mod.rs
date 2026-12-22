//! PostgreSQL 17+ persistence for the Trellis Events projection and dead-letter store.

use std::collections::HashMap;

use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::PgPool;
use time::format_description::well_known::Rfc3339;
use time::OffsetDateTime;
use trellis_runtime_support::postgres::{
    classify_sqlx_error, run_schema_migrator, PostgresPoolError, SCHEMA_EVENTS,
};

use crate::dead_letters::DeadLetterTransition;

mod queries;

/// Embedded `sqlx` migrations for the `trellis_events` PostgreSQL schema.
pub static MIGRATOR: sqlx::migrate::Migrator = sqlx::migrate!("./migrations");

/// Default tenant identifier for single-tenant deployments.
pub const DEFAULT_TENANT_ID: &str = "default";

/// Runs the `trellis_events` schema migrations against `pool`.
pub async fn migrate(pool: &PgPool) -> Result<(), PostgresPoolError> {
    run_schema_migrator(pool, SCHEMA_EVENTS, &MIGRATOR).await
}

/// PostgreSQL-backed Events projection store, scoped to one tenant.
#[derive(Debug, Clone)]
pub struct EventsStore {
    pool: PgPool,
    tenant_id: String,
    fanout: Option<async_nats::Client>,
}

/// One projected Trellis event row.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProjectedEvent {
    /// JetStream stream sequence.
    pub stream_sequence: u64,
    /// Trellis event id, normally from `Nats-Msg-Id`.
    pub event_id: Option<String>,
    /// Event timestamp.
    pub event_time: String,
    /// Concrete event subject.
    pub subject: String,
    /// Owner contract id resolved from the catalog, when available.
    pub owner_contract_id: Option<String>,
    /// Owner event name resolved from the catalog, when available.
    pub owner_event_name: Option<String>,
    /// Resolution status.
    pub resolution: String,
    /// Auth proof validation status.
    pub verification_status: String,
    /// Publisher kind when event verification metadata is available.
    pub publisher_kind: Option<String>,
    /// Publisher deployment id when event verification metadata is available.
    pub publisher_deployment_id: Option<String>,
    /// Publisher instance id when event verification metadata is available.
    pub publisher_instance_id: Option<String>,
    /// Publisher participant id proven by the authorization context.
    pub publisher_participant_id: Option<String>,
    /// Stable principal proven by the authorization context.
    pub publisher_principal_id: Option<String>,
    /// Logical runtime connection that owns the proof key.
    pub publisher_connection_id: Option<String>,
    /// Durable user login, when the publisher is a user.
    pub publisher_login_session_id: Option<String>,
    /// Permanent Auth SQL context record referenced by this event.
    pub authorization_context_digest: Option<String>,
    /// W3C trace id, when traceparent is present.
    pub trace_id: Option<String>,
    /// W3C traceparent header.
    pub traceparent: Option<String>,
    /// Raw payload bytes.
    pub payload_bytes: Vec<u8>,
    /// JSON object of message headers.
    pub headers_json: String,
    /// Projection timestamp.
    pub projected_at: String,
}

/// A resolved Events event type.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EventTypeRef {
    /// Owner contract id.
    pub owner_contract_id: String,
    /// Owner event name.
    pub owner_event_name: String,
}

/// Filters supported by `Events.Query`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct EventsFilter {
    /// Free-text search over indexed metadata fields.
    pub search: Option<String>,
    /// Exact event subject.
    pub subject: Option<String>,
    /// Owner contract id.
    pub owner_contract_id: Option<String>,
    /// Owner event name.
    pub owner_event_name: Option<String>,
    /// Event types to include.
    pub include_event_types: Vec<EventTypeRef>,
    /// Event types to exclude.
    pub exclude_event_types: Vec<EventTypeRef>,
    /// Publisher deployment id.
    pub publisher_deployment_id: Option<String>,
    /// Exact publisher participant id.
    pub publisher_participant_id: Option<String>,
    /// Resolution statuses.
    pub resolution: Vec<String>,
    /// Verification statuses.
    pub verification_status: Vec<String>,
    /// Whether to include only events with a resolution or verification exception.
    pub integrity_exception_only: bool,
    /// Lower bound for event time.
    pub since: Option<i64>,
    /// Stable key strictly after which the page starts.
    pub after: Option<(String, u64)>,
    /// Page limit.
    pub limit: u64,
    /// Sort field.
    pub sort_field: String,
    /// Sort direction.
    pub sort_direction: String,
}

/// Errors returned by the PostgreSQL Events projection store.
#[derive(Debug, thiserror::Error)]
pub enum EventsStoreError {
    /// The broker could not answer an inspection request.
    #[error("event stream read failed: {0}")]
    Broker(String),
    /// The retained publication differs from the indexed record.
    #[error("event stream sequence {0} differs from the projected message")]
    MessageMismatch(u64),
    /// PostgreSQL operation failed.
    #[error("postgres operation failed: {0}")]
    Postgres(#[from] sqlx::Error),
    /// JSON encode/decode failed.
    #[error("failed to encode {model}: {details}")]
    EncodeJson {
        /// Model name.
        model: &'static str,
        /// Error details.
        details: String,
    },
    /// Stream sequence cannot be represented in PostgreSQL's signed BIGINT range.
    #[error("stream sequence {0} is outside PostgreSQL integer range")]
    SequenceOutOfRange(u64),
    /// Cursor cannot be decoded.
    #[error("invalid pagination cursor")]
    InvalidCursor,
    /// A persisted timestamp is not RFC3339 or cannot fit signed Unix nanoseconds.
    #[error("timestamp cannot be represented as Unix nanoseconds: {0}")]
    InvalidTimestamp(String),
    /// A journal entry contradicts already projected lifecycle identity or ordering.
    #[error("contradictory dead-letter transition for {id}: {details}")]
    ContradictoryDeadLetter {
        /// Dead-letter identity.
        id: String,
        /// Contradiction detail.
        details: String,
    },
}

impl EventsStoreError {
    /// Whether the database itself is unusable, so trying again cannot help.
    pub(crate) fn database_unusable(&self) -> bool {
        matches!(
            self,
            Self::Postgres(error)
                if classify_sqlx_error(error) == trellis_runtime_support::Failure::Unusable
        )
    }

    /// Whether the failure is transient and safe to retry.
    pub(crate) fn transient(&self) -> bool {
        matches!(
            self,
            Self::Postgres(error)
                if classify_sqlx_error(error) == trellis_runtime_support::Failure::Transient
        )
    }

    /// Whether retrying this storage failure can never succeed.
    pub(crate) fn is_permanent(&self) -> bool {
        match self {
            Self::Postgres(error) => trellis_runtime_support::postgres::sqlstate(error)
                .as_deref()
                .is_some_and(|code| code.starts_with("22") || code.starts_with("23")),
            Self::Broker(_) => false,
            Self::MessageMismatch(_)
            | Self::EncodeJson { .. }
            | Self::SequenceOutOfRange(_)
            | Self::InvalidCursor
            | Self::InvalidTimestamp(_)
            | Self::ContradictoryDeadLetter { .. } => true,
        }
    }
}

impl EventsStore {
    /// Construct a lightweight tenant-scoped store handle over an existing `PgPool`.
    #[must_use]
    pub fn new(pool: PgPool, tenant_id: impl Into<String>) -> Self {
        Self {
            pool,
            tenant_id: tenant_id.into(),
            fanout: None,
        }
    }

    /// Construct a tenant-scoped store handle and ensure its metadata rows are initialized.
    pub async fn open(
        pool: PgPool,
        tenant_id: impl Into<String>,
    ) -> Result<Self, EventsStoreError> {
        let store = Self::new(pool, tenant_id);
        store.initialize_tenant().await?;
        Ok(store)
    }

    /// Return a handle sharing the same connection pool and fanout publisher for another tenant.
    #[must_use]
    pub fn for_tenant(&self, tenant_id: impl Into<String>) -> Self {
        Self {
            pool: self.pool.clone(),
            tenant_id: tenant_id.into(),
            fanout: self.fanout.clone(),
        }
    }

    /// Attach a NATS client for cross-replica projected-event Watch fanout.
    #[must_use]
    pub fn with_fanout(&self, nats: async_nats::Client) -> Self {
        Self {
            pool: self.pool.clone(),
            tenant_id: self.tenant_id.clone(),
            fanout: Some(nats),
        }
    }

    /// Return the underlying PostgreSQL connection pool.
    #[must_use]
    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    /// Return the tenant identifier this handle is scoped to.
    #[must_use]
    pub fn tenant_id(&self) -> &str {
        &self.tenant_id
    }

    /// Seed initial projection metadata and dead-letter checkpoint rows for this tenant.
    /// Safe to call more than once.
    pub async fn initialize_tenant(&self) -> Result<(), EventsStoreError> {
        queries::metadata::initialize_tenant(&self.pool, &self.tenant_id).await
    }

    /// Return this tenant's stable projection id.
    pub async fn projection_id(&self) -> Result<String, EventsStoreError> {
        queries::metadata::projection_id(&self.pool, &self.tenant_id).await
    }

    /// Return whether one JetStream sequence has already been projected.
    pub async fn contains_stream_sequence(
        &self,
        stream_sequence: u64,
    ) -> Result<bool, EventsStoreError> {
        queries::events::contains_stream_sequence(&self.pool, &self.tenant_id, stream_sequence)
            .await
    }

    /// Remove recorded events older than `cutoff`, at most `batch` per call.
    ///
    /// Removal walks stream order from the oldest row and stops at the first
    /// one recorded at or after `cutoff`, or at the first sequence not yet
    /// projected, so the removed history is always one stream-sequence prefix.
    /// That prefix is history removed by policy: a missing-history marker
    /// inside it no longer describes retained history. Returns how many rows
    /// were removed; fewer than `batch` means nothing older remains.
    pub async fn prune_history(
        &self,
        cutoff: OffsetDateTime,
        batch: u64,
    ) -> Result<u64, EventsStoreError> {
        queries::events::prune_history(&self.pool, &self.tenant_id, cutoff, batch).await
    }

    /// Remove projected events matching `subject` in bounded batches.
    pub async fn prune_subject_events(
        &self,
        subject: &str,
        batch: u64,
    ) -> Result<u64, EventsStoreError> {
        queries::events::prune_subject_events(&self.pool, &self.tenant_id, subject, batch).await
    }

    /// List up to `batch` resolved or dismissed dead letters last changed
    /// before `cutoff`, with the journal sequence of their latest transition.
    pub async fn settled_dead_letters_before(
        &self,
        cutoff: OffsetDateTime,
        batch: u64,
    ) -> Result<Vec<(String, u64)>, EventsStoreError> {
        queries::dead_letters::settled_dead_letters_before(
            &self.pool,
            &self.tenant_id,
            cutoff,
            batch,
        )
        .await
    }

    /// Remove one settled dead letter whose journal records through
    /// `journal_sequence` were purged. Returns whether it was removed: an
    /// entry that moved on since keeps its rows.
    pub async fn remove_settled_dead_letter(
        &self,
        id: &str,
        journal_sequence: u64,
    ) -> Result<bool, EventsStoreError> {
        queries::dead_letters::remove_settled_dead_letter(
            &self.pool,
            &self.tenant_id,
            id,
            journal_sequence,
        )
        .await
    }

    /// Drop what a dead letter's journal records through `journal_sequence`
    /// carried, after retention purged them while a later transition survived.
    pub async fn forget_purged_dead_letter_records(
        &self,
        id: &str,
        journal_sequence: u64,
    ) -> Result<(), EventsStoreError> {
        queries::dead_letters::forget_purged_dead_letter_records(
            &self.pool,
            &self.tenant_id,
            id,
            journal_sequence,
        )
        .await
    }

    /// Record that the broker retains event history only from `first_sequence`.
    pub async fn record_stream_bounds(&self, first_sequence: u64) -> Result<(), EventsStoreError> {
        queries::events::record_stream_bounds(&self.pool, &self.tenant_id, first_sequence).await
    }

    /// Record that the projector received the event at `stream_sequence`,
    /// whether or not it could project it yet.
    pub async fn record_observed(&self, stream_sequence: u64) -> Result<(), EventsStoreError> {
        queries::events::record_observed(&self.pool, &self.tenant_id, stream_sequence).await
    }

    /// Return the lowest sequence at or below the highest observed one that
    /// is neither projected nor known to be missing.
    pub async fn next_unprojected_sequence(&self) -> Result<Option<u64>, EventsStoreError> {
        queries::events::next_unprojected_sequence(&self.pool, &self.tenant_id).await
    }

    // Only advance a complete run at the head of the projection. An earlier
    // hole or later observed message needs the normal reconciliation path.
    // observed_sequence tracks work that might still need redelivery. This
    // entire run is complete, so it needs only the processed checkpoint.
    pub(crate) async fn advance_heartbeats(
        &self,
        first: u64,
        last: u64,
    ) -> Result<bool, EventsStoreError> {
        let result = sqlx::query(
            "UPDATE trellis_events.projection_checkpoints \
             SET events_stream_sequence = $3 \
             WHERE tenant_id = $1 AND events_stream_sequence = $2::bigint - 1 \
               AND COALESCE((metadata->>'observed_sequence')::bigint, 0) <= $3",
        )
        .bind(&self.tenant_id)
        .bind(queries::sql_sequence(first)?)
        .bind(queries::sql_sequence(last)?)
        .execute(&self.pool)
        .await?;
        Ok(result.rows_affected() == 1)
    }

    /// Account for a stream sequence that holds no Events message.
    pub async fn skip_sequence(&self, stream_sequence: u64) -> Result<(), EventsStoreError> {
        queries::events::skip_sequence(&self.pool, &self.tenant_id, stream_sequence).await
    }

    /// Record broker evidence that every sequence through `sequence` this
    /// projection has not stored is gone for good.
    pub async fn record_missing_history(&self, sequence: u64) -> Result<(), EventsStoreError> {
        queries::events::record_missing_history(&self.pool, &self.tenant_id, sequence).await
    }

    /// Persist one projected event, advance projection metadata, and publish
    /// a cross-replica Watch fanout notification when NATS fanout is configured.
    pub async fn insert_event(&self, event: &ProjectedEvent) -> Result<(), EventsStoreError> {
        queries::events::insert_event(&self.pool, &self.tenant_id, event).await?;
        if let Some(nats) = &self.fanout {
            crate::watch::publish_projected_event(nats, &self.tenant_id, event).await;
        }
        Ok(())
    }

    /// Mark source evidence that expired before it could be projected or dead-lettered.
    pub async fn record_retention_gap(&self, sequence: u64) -> Result<(), EventsStoreError> {
        queries::events::record_retention_gap(&self.pool, &self.tenant_id, sequence).await
    }

    /// Query projected event rows.
    pub async fn query_events(
        &self,
        filter: &EventsFilter,
    ) -> Result<Vec<Value>, EventsStoreError> {
        queries::events::query_events(&self.pool, &self.tenant_id, filter).await
    }

    /// Inspect one event by id or stream sequence using this tenant's transport.
    /// Returns `None` for an expired publication. A missing stream or a mismatch
    /// against the indexed digest fails the read. Older full rows remain self-contained.
    pub async fn inspect_event(
        &self,
        runtime: &crate::EventsRuntime,
        event_id: Option<&str>,
        stream_sequence: Option<u64>,
    ) -> Result<Option<Value>, EventsStoreError> {
        queries::events::inspect_event(
            &self.pool,
            runtime,
            &self.tenant_id,
            event_id,
            stream_sequence,
        )
        .await
    }

    /// Return Events metrics from the projection.
    pub async fn metrics(
        &self,
        window: Option<(i64, i64, i64)>,
        resource_id: Option<&str>,
    ) -> Result<Value, EventsStoreError> {
        queries::events::metrics(&self.pool, &self.tenant_id, window, resource_id).await
    }

    /// Apply one authoritative dead-letter journal transition and checkpoint atomically.
    pub async fn project_dead_letter(
        &self,
        transition: &DeadLetterTransition,
        journal_sequence: u64,
    ) -> Result<(), EventsStoreError> {
        queries::dead_letters::project_dead_letter(
            &self.pool,
            &self.tenant_id,
            transition,
            journal_sequence,
        )
        .await
    }

    /// Reads the unresolved dead-letter snapshot without claiming or mutating.
    pub async fn telemetry_snapshot(
        &self,
    ) -> Result<crate::telemetry::DlqTelemetrySnapshot, EventsStoreError> {
        queries::dead_letters::telemetry_snapshot(&self.pool, &self.tenant_id).await
    }

    /// Counts each consumer resource's failed deliveries awaiting a decision.
    pub async fn dead_letters_by_resource(&self) -> Result<HashMap<String, u64>, EventsStoreError> {
        queries::dead_letters::dead_letters_by_resource(&self.pool, &self.tenant_id).await
    }

    pub(crate) async fn dead_letter_projection_checkpoint(&self) -> Result<u64, EventsStoreError> {
        queries::dead_letters::dead_letter_checkpoint(&self.pool, &self.tenant_id).await
    }

    /// Look up the projected result of an idempotent dead-letter command.
    pub async fn dead_letter_command(
        &self,
        dead_letter_id: &str,
        request_id: &str,
    ) -> Result<Option<Value>, EventsStoreError> {
        queries::dead_letters::dead_letter_command(
            &self.pool,
            &self.tenant_id,
            dead_letter_id,
            request_id,
        )
        .await
    }

    /// Clear only the rebuildable dead-letter projection and checkpoint.
    pub async fn reset_dead_letter_projection(&self) -> Result<(), EventsStoreError> {
        queries::dead_letters::reset_dead_letter_projection(&self.pool, &self.tenant_id).await
    }

    /// Return projection watermarks for diagnostics.
    pub async fn diagnostics(&self) -> Result<Value, EventsStoreError> {
        queries::events::diagnostics(&self.pool, &self.tenant_id).await
    }

    /// Query the rebuildable dead-letter projection using a query-bound keyset cursor.
    pub async fn query_dead_letters(
        &self,
        resource_id: Option<&str>,
        states: &[String],
        cursor: Option<&str>,
        limit: u64,
    ) -> Result<Value, EventsStoreError> {
        queries::dead_letters::query_dead_letters(
            &self.pool,
            &self.tenant_id,
            resource_id,
            states,
            cursor,
            limit,
        )
        .await
    }

    /// Inspect one projected dead letter with original evidence and journal references.
    pub async fn inspect_dead_letter(&self, id: &str) -> Result<Option<Value>, EventsStoreError> {
        queries::dead_letters::inspect_dead_letter(&self.pool, &self.tenant_id, id).await
    }
}

/// Return the current UTC timestamp in RFC3339 form.
pub fn now_timestamp_string() -> String {
    OffsetDateTime::now_utc()
        .format(&Rfc3339)
        .unwrap_or_else(|_| "1970-01-01T00:00:00Z".to_string())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use trellis_local_postgres::test_harness::TestPostgres;

    use super::queries::timestamp_nanos;
    use super::{
        migrate, EventTypeRef, EventsFilter, EventsStore, ProjectedEvent, DEFAULT_TENANT_ID,
    };
    use crate::dead_letters::{
        dead_letter_id, DeadLetterCause, DeadLetterState, DeadLetterTransition, OriginalEvent,
    };

    async fn test_store() -> (TestPostgres, EventsStore) {
        let pg = TestPostgres::new().await;
        migrate(pg.pool()).await.expect("migrate trellis_events");
        let store = EventsStore::open(pg.pool().clone(), DEFAULT_TENANT_ID)
            .await
            .expect("open store");
        (pg, store)
    }

    fn event(stream_sequence: u64) -> ProjectedEvent {
        ProjectedEvent {
            stream_sequence,
            event_id: Some(format!("event-{stream_sequence}")),
            event_time: "2026-01-01T00:00:00Z".to_string(),
            subject: "events.v1.Test.Created".to_string(),
            owner_contract_id: None,
            owner_event_name: None,
            resolution: "unresolved".to_string(),
            verification_status: "verified".to_string(),
            publisher_kind: None,
            publisher_deployment_id: None,
            publisher_instance_id: None,
            publisher_participant_id: None,
            publisher_principal_id: None,
            publisher_connection_id: None,
            publisher_login_session_id: None,
            authorization_context_digest: None,
            trace_id: None,
            traceparent: None,
            payload_bytes: b"{}".to_vec(),
            headers_json: "{}".to_string(),
            projected_at: "2026-01-01T00:00:00Z".to_string(),
        }
    }

    #[tokio::test]
    async fn retention_gap_evidence_survives_projection_restart() {
        let (pg, store) = test_store().await;
        store
            .record_stream_bounds(10)
            .await
            .expect("record truncated stream");
        let mut first_retained = event(10);
        first_retained.event_time = "2026-01-02T00:00:00Z".to_owned();
        store
            .insert_event(&first_retained)
            .await
            .expect("project retained event");
        drop(store);

        let second_pool = pg.second_pool().await;
        let reopened = EventsStore::open(second_pool, DEFAULT_TENANT_ID)
            .await
            .expect("reopen store");
        let diagnostics = reopened.diagnostics().await.expect("read diagnostics");
        assert_eq!(diagnostics["gapDetected"], true);
        assert_eq!(diagnostics["retainedFrom"], "2026-01-02T00:00:00Z");
        assert_eq!(diagnostics["completeSince"], "2026-01-02T00:00:00Z");
    }

    #[tokio::test]
    async fn heartbeat_checkpoint_preserves_missing_events_and_rejects_redelivery() {
        let (_pg, store) = test_store().await;
        assert!(store.advance_heartbeats(1, 1).await.unwrap());
        let complete = store.diagnostics().await.unwrap();
        assert_eq!(complete["projectedThroughSequence"], 1);
        assert_eq!(complete["awaitingRedelivery"], false);
        store.record_observed(4).await.unwrap();
        // Sequence 2 might be a business event still awaiting delivery.
        assert!(!store.advance_heartbeats(3, 4).await.unwrap());
        assert_eq!(store.next_unprojected_sequence().await.unwrap(), Some(2));
        store.insert_event(&event(2)).await.unwrap();
        assert!(store.advance_heartbeats(3, 4).await.unwrap());
        store.record_observed(5).await.unwrap();
        assert!(!store.advance_heartbeats(3, 4).await.unwrap());
        assert_eq!(store.next_unprojected_sequence().await.unwrap(), Some(5));
        store.insert_event(&event(5)).await.unwrap();
        assert_eq!(store.next_unprojected_sequence().await.unwrap(), None);
        assert_eq!(store.diagnostics().await.unwrap()["gapDetected"], false);
    }

    #[tokio::test]
    async fn retention_gap_is_detected_after_projection_has_started() {
        let (_pg, store) = test_store().await;
        store
            .insert_event(&event(1))
            .await
            .expect("project first event");

        store
            .record_stream_bounds(5)
            .await
            .expect("record live gap");
        let mut first_after_gap = event(5);
        first_after_gap.event_time = "2026-01-02T00:00:00Z".to_owned();
        store
            .insert_event(&first_after_gap)
            .await
            .expect("project first event after gap");

        let diagnostics = store.diagnostics().await.expect("read diagnostics");
        assert_eq!(diagnostics["gapDetected"], true);
        assert_eq!(diagnostics["completeSince"], "2026-01-02T00:00:00Z");
    }

    #[tokio::test]
    async fn event_keyset_uses_sequence_tie_breaker_across_mutation() {
        let (_pg, store) = test_store().await;
        for sequence in [2, 3, 4] {
            store.insert_event(&event(sequence)).await.unwrap();
        }
        let mut filter = EventsFilter {
            limit: 2,
            sort_field: "eventTime".to_owned(),
            sort_direction: "desc".to_owned(),
            ..Default::default()
        };
        let mut first = store.query_events(&filter).await.unwrap();
        assert_eq!(
            first
                .iter()
                .map(|row| row["streamSequence"].as_u64().unwrap())
                .collect::<Vec<_>>(),
            [4, 3, 2]
        );
        first.pop();
        filter.after = Some((first[1]["eventTime"].as_str().unwrap().to_owned(), 3));
        store.insert_event(&event(5)).await.unwrap();
        let second = store.query_events(&filter).await.unwrap();
        assert_eq!(
            second
                .iter()
                .map(|row| row["streamSequence"].as_u64().unwrap())
                .collect::<Vec<_>>(),
            [2]
        );
    }

    #[tokio::test]
    async fn payload_size_keyset_uses_sequence_tie_breaker() {
        let (_pg, store) = test_store().await;
        for (sequence, size) in [(1, 2), (2, 4), (3, 4), (4, 1)] {
            let mut event = event(sequence);
            event.payload_bytes = vec![0; size];
            store.insert_event(&event).await.expect("insert event");
        }
        let mut filter = EventsFilter {
            limit: 2,
            sort_field: "payloadSize".to_owned(),
            sort_direction: "desc".to_owned(),
            ..Default::default()
        };
        let mut first = store.query_events(&filter).await.expect("first page");
        assert_eq!(
            first
                .iter()
                .map(|row| row["streamSequence"].as_u64().unwrap())
                .collect::<Vec<_>>(),
            [3, 2, 1]
        );
        first.pop();
        filter.after = Some(("4".to_owned(), 2));
        let second = store.query_events(&filter).await.expect("second page");
        assert_eq!(
            second
                .iter()
                .map(|row| row["streamSequence"].as_u64().unwrap())
                .collect::<Vec<_>>(),
            [1, 4]
        );
    }

    #[tokio::test]
    async fn event_search_treats_percent_and_underscore_as_literals() {
        let (_pg, store) = test_store().await;
        for (sequence, subject) in [
            (1, "events.v1.Test.percent%literal"),
            (2, "events.v1.Test.underscore_literal"),
            (3, "events.v1.Test.percentXliteral"),
            (4, "events.v1.Test.underscoreXliteral"),
        ] {
            let mut projected = event(sequence);
            projected.subject = subject.to_owned();
            store.insert_event(&projected).await.expect("insert event");
        }

        for (search, sequence) in [("percent%literal", 1), ("underscore_literal", 2)] {
            let filter = EventsFilter {
                search: Some(search.to_owned()),
                limit: 100,
                ..EventsFilter::default()
            };
            let rows = store.query_events(&filter).await.expect("search events");
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0]["streamSequence"], sequence);
        }
    }

    #[tokio::test]
    async fn event_time_keyset_is_chronological_across_variable_precision_pages() {
        for direction in ["asc", "desc"] {
            let (_pg, store) = test_store().await;
            for (sequence, timestamp) in [
                (1, "2026-01-01T00:00:00.9Z"),
                (2, "2026-01-01T00:00:00Z"),
                (3, "2026-01-01T00:00:00.1Z"),
                (4, "2026-01-01T00:00:00.1Z"),
            ] {
                let mut event = event(sequence);
                event.event_time = timestamp.to_owned();
                store.insert_event(&event).await.expect("insert event");
            }

            let mut filter = EventsFilter {
                limit: 2,
                sort_field: "eventTime".to_owned(),
                sort_direction: direction.to_owned(),
                ..Default::default()
            };
            let mut sequences = Vec::new();
            loop {
                let mut page = store.query_events(&filter).await.expect("query page");
                let has_next = page.len() > filter.limit as usize;
                if has_next {
                    page.pop();
                }
                sequences.extend(
                    page.iter()
                        .map(|row| row["streamSequence"].as_u64().expect("sequence")),
                );
                if !has_next {
                    break;
                }
                let last = page.last().expect("last page item");
                filter.after = Some((
                    last["eventTime"].as_str().expect("timestamp").to_owned(),
                    last["streamSequence"].as_u64().expect("sequence"),
                ));
            }

            let expected = if direction == "asc" {
                vec![2, 3, 4, 1]
            } else {
                vec![1, 4, 3, 2]
            };
            assert_eq!(sequences, expected);
        }
    }

    #[tokio::test]
    async fn metrics_window_counts_messages_across_sources_and_time_offsets() {
        let (_pg, store) = test_store().await;
        for (sequence, event_time) in [
            (1, "2026-01-01T00:30:00+01:00"),
            (2, "2026-01-01T00:30:00Z"),
            (3, "2026-01-01T00:31:00Z"),
            (4, "2026-01-01T00:40:00Z"),
        ] {
            let mut event = event(sequence);
            event.event_time = event_time.to_owned();
            event.publisher_instance_id = Some(if sequence == 4 { "b" } else { "a" }.into());
            event.payload_bytes = vec![b'x'; sequence as usize];
            event.owner_contract_id = Some("test.events@v1".into());
            event.owner_event_name = Some("Created".into());
            event.resolution = "resolved".into();
            store.insert_event(&event).await.expect("insert event");
        }

        let metrics = store
            .metrics(
                Some((
                    timestamp_nanos("2026-01-01T00:00:00Z").expect("window timestamp"),
                    60 * 60,
                    5 * 60,
                )),
                None,
            )
            .await
            .expect("query metrics");
        let summary = &metrics["summary"];
        assert_eq!(summary["total"], 3);
        assert_eq!(summary["uniqueSubjects"], 1);
        assert_eq!(summary["eventTypes"][0]["count"], 3);
        assert_eq!(summary["payloadSizeBytes"], 9);
        assert_eq!(metrics["buckets"][6]["payloadSizeBytes"], 5);
        assert_eq!(metrics["buckets"][6]["byVerificationStatus"]["verified"], 2);
        assert_eq!(metrics["buckets"][7]["total"], 0);
        assert_eq!(metrics["buckets"][8]["total"], 1);
    }

    #[tokio::test]
    async fn dead_letter_time_keyset_is_chronological_and_query_bound() {
        let (_pg, store) = test_store().await;
        for (sequence, timestamp) in [
            (1, "2026-01-01T00:00:00.9Z"),
            (2, "2026-01-01T00:00:00Z"),
            (3, "2026-01-01T00:00:00.1Z"),
            (4, "2026-01-01T00:00:00.1Z"),
        ] {
            let transition = DeadLetterTransition {
                id: dead_letter_id("consumer-1", "trellis", sequence),
                resource_id: "consumer-1".to_owned(),
                revision: 1,
                previous_subject_sequence: 0,
                generation: 0,
                state: DeadLetterState::Dead,
                occurred_at: timestamp.to_owned(),
                request_id: None,
                request_digest: None,
                cause: DeadLetterCause::Exhausted,
                original: Some(OriginalEvent {
                    stream: "trellis".to_owned(),
                    sequence,
                    published_at: timestamp.to_owned(),
                    event_id: Some(format!("event-{sequence}")),
                    subject: "events.v1.orders.Created".to_owned(),
                    payload_bytes: Vec::new(),
                    headers: BTreeMap::new(),
                    api_id: Some("orders@v1".to_owned()),
                    event_name: Some("Created".to_owned()),
                    context_digest: None,
                    verification_status: "verified".to_owned(),
                }),
                original_record_sequence: 0,
                deliveries: 1,
                last_error: Some("failed".to_owned()),
                replay_stream_sequence: None,
            };
            store
                .project_dead_letter(&transition, sequence)
                .await
                .expect("project dead letter");
        }

        let first = store
            .query_dead_letters(Some("consumer-1"), &[], None, 2)
            .await
            .expect("first page");
        let cursor = first["page"]["nextCursor"].as_str().expect("cursor");
        let second = store
            .query_dead_letters(Some("consumer-1"), &[], Some(cursor), 2)
            .await
            .expect("second page");
        let times = first["items"]
            .as_array()
            .into_iter()
            .flatten()
            .chain(second["items"].as_array().into_iter().flatten())
            .map(|row| row["updatedAt"].as_str().expect("timestamp"))
            .collect::<Vec<_>>();
        assert_eq!(
            times,
            [
                "2026-01-01T00:00:00.9Z",
                "2026-01-01T00:00:00.1Z",
                "2026-01-01T00:00:00.1Z",
                "2026-01-01T00:00:00Z"
            ]
        );
        let ids = first["items"]
            .as_array()
            .into_iter()
            .flatten()
            .chain(second["items"].as_array().into_iter().flatten())
            .map(|row| row["deadLetterId"].as_str().expect("id"))
            .collect::<std::collections::BTreeSet<_>>();
        assert_eq!(ids.len(), 4);
        assert!(store
            .query_dead_letters(Some("consumer-2"), &[], Some(cursor), 2)
            .await
            .is_err());
        let digest = trellis_protocol::pagination_query_digest(
            "events.DeadLetters.Query",
            &serde_json::json!({
                "resourceId": "consumer-1",
                "state": [],
                "order": ["updatedAt:desc", "deadLetterId:asc"]
            }),
        )
        .expect("digest");
        let invalid_cursor = trellis_protocol::encode_pagination_cursor(
            &digest,
            &("not-a-timestamp", "dead-letter"),
        )
        .expect("cursor");
        assert!(store
            .query_dead_letters(Some("consumer-1"), &[], Some(&invalid_cursor), 2)
            .await
            .is_err());
    }

    #[tokio::test]
    async fn event_type_filters_and_metrics_use_resolved_type_pairs() {
        let (_pg, store) = test_store().await;
        for (sequence, event_name) in [(1, Some("Created")), (2, Some("Updated")), (3, None)] {
            let mut projected = event(sequence);
            projected.owner_contract_id = event_name.map(|_| "test.events@v1".to_string());
            projected.owner_event_name = event_name.map(str::to_string);
            projected.resolution = if event_name.is_some() {
                "resolved"
            } else {
                "unresolved"
            }
            .to_string();
            projected.verification_status = if sequence == 2 {
                "invalid-signature"
            } else {
                "verified"
            }
            .to_string();
            store.insert_event(&projected).await.expect("insert event");
        }

        let event_type = |name: &str| EventTypeRef {
            owner_contract_id: "test.events@v1".to_string(),
            owner_event_name: name.to_string(),
        };
        let filter = EventsFilter {
            include_event_types: vec![event_type("Created"), event_type("Updated")],
            exclude_event_types: vec![event_type("Updated")],
            limit: 100,
            ..EventsFilter::default()
        };
        let events = store
            .query_events(&filter)
            .await
            .expect("query included events");
        assert_eq!(events.len(), 1);
        assert_eq!(events[0]["ownerEventName"], "Created");

        let filter = EventsFilter {
            exclude_event_types: vec![event_type("Created")],
            limit: 100,
            ..EventsFilter::default()
        };
        let events = store
            .query_events(&filter)
            .await
            .expect("query excluded events");
        assert_eq!(
            events.len(),
            2,
            "excluding a resolved type keeps unresolved events"
        );

        let metrics = store.metrics(None, None).await.expect("query metrics");
        assert_eq!(
            metrics["summary"]["eventTypes"].as_array().map(Vec::len),
            Some(2)
        );

        let metrics = store
            .metrics(
                Some((
                    timestamp_nanos("2025-12-31T23:00:00Z").expect("window timestamp"),
                    60 * 60,
                    5 * 60,
                )),
                None,
            )
            .await
            .expect("query bucketed metrics");
        let event_bucket = metrics["buckets"]
            .as_array()
            .and_then(|buckets| buckets.iter().find(|bucket| bucket["total"] == 3))
            .expect("find populated bucket");
        assert_eq!(metrics["buckets"].as_array().map(Vec::len), Some(13));
        assert_eq!(metrics["summary"]["integrityExceptions"], 2);
        assert_eq!(event_bucket["integrityExceptions"], 2);
        assert_eq!(event_bucket["byResolution"]["unresolved"], 1);
        assert_eq!(event_bucket["byVerificationStatus"]["invalidSignature"], 1);

        let filter = EventsFilter {
            integrity_exception_only: true,
            limit: 100,
            ..EventsFilter::default()
        };
        let events = store
            .query_events(&filter)
            .await
            .expect("query integrity exceptions");
        assert_eq!(events.len(), 2);
    }

    #[tokio::test]
    async fn dead_letter_projection_is_ordered_idempotent_and_rebuildable() {
        let (_pg, store) = test_store().await;
        let id = dead_letter_id("consumer-1", "trellis", 42);
        let first = DeadLetterTransition {
            id: id.clone(),
            resource_id: "consumer-1".to_owned(),
            revision: 1,
            previous_subject_sequence: 0,
            generation: 0,
            state: DeadLetterState::Dead,
            occurred_at: "2026-01-01T00:00:00Z".to_owned(),
            request_id: None,
            request_digest: None,
            cause: DeadLetterCause::Exhausted,
            original: Some(OriginalEvent {
                stream: "trellis".to_owned(),
                sequence: 42,
                published_at: "2026-01-01T00:00:00Z".to_owned(),
                event_id: Some("event-42".to_owned()),
                subject: "events.v1.orders.Created".to_owned(),
                payload_bytes: vec![0, 1, 255],
                headers: BTreeMap::from([("proof".to_owned(), vec!["signed".to_owned()])]),
                api_id: Some("orders@v1".to_owned()),
                event_name: Some("Created".to_owned()),
                context_digest: Some("context".to_owned()),
                verification_status: "verified".to_owned(),
            }),
            original_record_sequence: 0,
            deliveries: 3,
            last_error: Some("failed".to_owned()),
            replay_stream_sequence: None,
        };
        store
            .project_dead_letter(&first, 10)
            .await
            .expect("project first");
        store
            .project_dead_letter(&first, 10)
            .await
            .expect("duplicate is idempotent");

        let second = DeadLetterTransition {
            revision: 2,
            previous_subject_sequence: 10,
            generation: 1,
            state: DeadLetterState::ReplayPending,
            occurred_at: "2026-01-01T00:01:00Z".to_owned(),
            request_id: Some("request-1".to_owned()),
            request_digest: Some("digest-1".to_owned()),
            cause: DeadLetterCause::ReplayRequested,
            original: None,
            original_record_sequence: 10,
            deliveries: 0,
            last_error: None,
            ..first.clone()
        };
        store
            .project_dead_letter(&second, 11)
            .await
            .expect("project successor");
        let detail = store
            .inspect_dead_letter(&id)
            .await
            .expect("inspect")
            .expect("entry");
        assert_eq!(detail["deadLetter"]["state"], "replayPending");
        assert_eq!(detail["transitionReferences"], serde_json::json!([10, 11]));
        assert_eq!(
            store
                .dead_letter_command(&id, "request-1")
                .await
                .expect("query command")
                .expect("projected command")["generation"],
            1
        );

        let illegal = DeadLetterTransition {
            revision: 3,
            previous_subject_sequence: 11,
            generation: 1,
            state: DeadLetterState::Dismissed,
            occurred_at: "2026-01-01T00:02:00Z".to_owned(),
            request_id: Some("request-2".to_owned()),
            request_digest: Some("digest-2".to_owned()),
            cause: DeadLetterCause::Dismissed,
            original: None,
            original_record_sequence: 10,
            deliveries: 0,
            last_error: None,
            replay_stream_sequence: None,
            ..first.clone()
        };
        assert!(store.project_dead_letter(&illegal, 12).await.is_err());

        let contradictory = DeadLetterTransition {
            revision: 4,
            previous_subject_sequence: 11,
            ..second
        };
        assert!(store.project_dead_letter(&contradictory, 12).await.is_err());

        store
            .reset_dead_letter_projection()
            .await
            .expect("reset projection");
        assert!(store
            .inspect_dead_letter(&id)
            .await
            .expect("inspect reset")
            .is_none());
    }

    fn recorded(stream_sequence: u64, at: &str) -> ProjectedEvent {
        ProjectedEvent {
            event_time: at.to_owned(),
            projected_at: at.to_owned(),
            ..event(stream_sequence)
        }
    }

    fn at(value: &str) -> time::OffsetDateTime {
        time::OffsetDateTime::parse(value, &time::format_description::well_known::Rfc3339)
            .expect("timestamp")
    }

    async fn all_sequences(store: &EventsStore) -> Vec<u64> {
        let rows = store
            .query_events(&EventsFilter {
                limit: 100,
                sort_field: "streamSequence".to_owned(),
                sort_direction: "asc".to_owned(),
                ..Default::default()
            })
            .await
            .expect("query events");
        rows.iter()
            .map(|row| row["streamSequence"].as_u64().expect("sequence"))
            .collect()
    }

    #[tokio::test]
    async fn attribution_survives_partial_pruning_and_expires_with_its_last_event() {
        let (pg, store) = test_store().await;
        let other = store.for_tenant("second");
        other.initialize_tenant().await.unwrap();
        let mut first = event(1);
        first.publisher_connection_id = Some("connection-a".into());
        first.publisher_participant_id = Some("depot-one".into());
        let mut second = first.clone();
        second.stream_sequence = 2;
        second.event_id = Some("newer".into());
        second.verification_status = "invalid-signature".into();
        let (left, right) = tokio::join!(store.insert_event(&first), store.insert_event(&second));
        left.unwrap();
        right.unwrap();
        other.insert_event(&first).await.unwrap();
        let mut third = event(3);
        third.publisher_participant_id = first.publisher_participant_id.clone();
        third.publisher_connection_id = Some("connection-b".into());
        store.insert_event(&third).await.unwrap();

        // Remove one reference, then look up the remaining publication by
        // part of its publisher's name. Each row retains its own verdict.
        let cutoff = at("2026-02-01T00:00:00Z");
        assert_eq!(store.prune_history(cutoff, 1).await.unwrap(), 1);
        let filter = EventsFilter {
            search: Some("pot-on".into()),
            sort_field: "streamSequence".into(),
            sort_direction: "asc".into(),
            limit: 10,
            ..Default::default()
        };
        let rows = store.query_events(&filter).await.unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0]["publisherConnectionId"], "connection-a");
        assert_eq!(rows[0]["verificationStatus"], "invalid-signature");
        assert_eq!(rows[1]["publisherConnectionId"], "connection-b");
        assert_eq!(rows[1]["verificationStatus"], "verified");

        assert_eq!(store.prune_history(cutoff, 1).await.unwrap(), 1);
        assert_eq!(
            store
                .prune_subject_events(&third.subject, 10)
                .await
                .unwrap(),
            1
        );
        // Expired publisher identities must not accumulate outside the Event window.
        let owners: Vec<String> = sqlx::query_scalar(
            "SELECT tenant_id FROM trellis_events.event_sources WHERE publisher_participant_id = 'depot-one'"
        ).fetch_all(pg.pool()).await.unwrap();
        assert_eq!(owners, ["second"]);
        let rows = other.query_events(&filter).await.unwrap();
        assert_eq!(rows[0]["publisherConnectionId"], "connection-a");
    }

    #[tokio::test]
    async fn pruning_removes_only_policy_history_and_retires_gaps_it_covers() {
        let old = "2026-01-01T00:00:00Z";
        let new = "2026-03-01T00:00:00Z";
        let cutoff = at("2026-02-01T00:00:00Z");
        let (_pg, store) = test_store().await;
        store
            .insert_event(&recorded(1, old))
            .await
            .expect("record 1");
        store
            .insert_event(&recorded(2, old))
            .await
            .expect("record 2");
        // Sequence 3 expired from the broker before it was recorded.
        store
            .record_stream_bounds(4)
            .await
            .expect("record expired sequence");
        for sequence in [4, 5] {
            store
                .insert_event(&recorded(sequence, old))
                .await
                .expect("record old");
        }
        for sequence in [6, 7] {
            store
                .insert_event(&recorded(sequence, new))
                .await
                .expect("record new");
        }
        let before = store.diagnostics().await.expect("diagnostics");
        assert_eq!(before["gapDetected"], true);
        assert_eq!(before["completeSince"], old);
        assert_eq!(before["prunedBefore"], serde_json::Value::Null);

        // Batches are bounded, and the gap stays reported while retained
        // history still reaches below it.
        assert_eq!(
            store.prune_history(cutoff, 2).await.expect("first batch"),
            2
        );
        assert_eq!(all_sequences(&store).await, vec![4, 5, 6, 7]);
        assert_eq!(
            store.diagnostics().await.expect("diagnostics")["gapDetected"],
            true
        );

        assert_eq!(
            store.prune_history(cutoff, 2).await.expect("second batch"),
            2
        );
        assert_eq!(
            store.prune_history(cutoff, 2).await.expect("nothing older"),
            0
        );
        assert_eq!(all_sequences(&store).await, vec![6, 7]);
        let after = store.diagnostics().await.expect("diagnostics");
        assert_eq!(after["gapDetected"], false);
        assert_eq!(after["completeSince"], serde_json::Value::Null);
        assert_eq!(after["prunedBefore"], "2026-02-01T00:00:00Z");
        assert_eq!(after["retainedFrom"], new);
        // A late redelivery of removed history is not recorded again.
        assert!(store
            .contains_stream_sequence(4)
            .await
            .expect("removed sequence"));
        assert!(!store
            .contains_stream_sequence(8)
            .await
            .expect("next sequence"));

        // History that expires after pruning is still missing, not policy.
        store
            .record_stream_bounds(10)
            .await
            .expect("record new expiry");
        store
            .insert_event(&recorded(10, new))
            .await
            .expect("record 10");
        let missing = store.diagnostics().await.expect("diagnostics");
        assert_eq!(missing["gapDetected"], true);
        assert_eq!(missing["completeSince"], new);
    }

    #[tokio::test]
    async fn pruning_stops_at_a_sequence_still_awaiting_projection() {
        let old = "2026-01-01T00:00:00Z";
        let (_pg, store) = test_store().await;
        store
            .insert_event(&recorded(1, old))
            .await
            .expect("record 1");
        // Sequence 2 was received but could not be verified yet.
        store
            .insert_event(&recorded(3, old))
            .await
            .expect("record 3");
        assert_eq!(
            store
                .prune_history(at("2026-02-01T00:00:00Z"), 100)
                .await
                .expect("prune"),
            1
        );
        assert_eq!(all_sequences(&store).await, vec![3]);
        assert!(!store
            .contains_stream_sequence(2)
            .await
            .expect("pending sequence"));
    }

    #[tokio::test]
    async fn settled_dead_letters_leave_the_projection_and_open_ones_stay() {
        let (_pg, store) = test_store().await;
        let dead = |resource: &str, sequence: u64| DeadLetterTransition {
            id: dead_letter_id(resource, "trellis", sequence),
            resource_id: resource.to_owned(),
            revision: 1,
            previous_subject_sequence: 0,
            generation: 0,
            state: DeadLetterState::Dead,
            occurred_at: "2026-01-01T00:00:00Z".to_owned(),
            request_id: None,
            request_digest: None,
            cause: DeadLetterCause::Exhausted,
            original: Some(OriginalEvent {
                stream: "trellis".to_owned(),
                sequence,
                published_at: "2026-01-01T00:00:00Z".to_owned(),
                event_id: None,
                subject: "events.v1.orders.Created".to_owned(),
                payload_bytes: vec![1],
                headers: BTreeMap::new(),
                api_id: None,
                event_name: None,
                context_digest: None,
                verification_status: "verified".to_owned(),
            }),
            original_record_sequence: 0,
            deliveries: 3,
            last_error: None,
            replay_stream_sequence: None,
        };
        let open = dead("consumer", 1);
        let settled = dead("consumer", 2);
        store
            .project_dead_letter(&open, 1)
            .await
            .expect("project open");
        store
            .project_dead_letter(&settled, 2)
            .await
            .expect("project settled");
        let dismissed = DeadLetterTransition {
            revision: 2,
            previous_subject_sequence: 2,
            state: DeadLetterState::Dismissed,
            cause: DeadLetterCause::Dismissed,
            request_id: Some("dismiss".to_owned()),
            request_digest: Some("digest".to_owned()),
            original: None,
            original_record_sequence: 2,
            occurred_at: "2026-01-02T00:00:00Z".to_owned(),
            ..settled.clone()
        };
        store
            .project_dead_letter(&dismissed, 3)
            .await
            .expect("project dismissal");

        assert!(store
            .settled_dead_letters_before(at("2026-01-02T00:00:00Z"), 10)
            .await
            .expect("list before dismissal")
            .is_empty());
        let listed = store
            .settled_dead_letters_before(at("2026-02-01T00:00:00Z"), 10)
            .await
            .expect("list settled");
        assert_eq!(listed, vec![(settled.id.clone(), 3)]);
        // An entry that moved on after it was listed keeps its rows.
        assert!(!store
            .remove_settled_dead_letter(&settled.id, 2)
            .await
            .expect("stale removal"));
        assert!(store
            .remove_settled_dead_letter(&settled.id, 3)
            .await
            .expect("remove settled"));
        assert!(store
            .inspect_dead_letter(&settled.id)
            .await
            .expect("inspect removed")
            .is_none());
        assert!(store
            .dead_letter_command(&settled.id, "dismiss")
            .await
            .expect("command removed")
            .is_none());
        assert!(store
            .inspect_dead_letter(&open.id)
            .await
            .expect("inspect open")
            .is_some());
    }

    #[tokio::test]
    async fn shared_pool_isolates_events_and_watermarks_across_tenants() {
        let (_pg, store_a) = test_store().await;
        let store_b = store_a.for_tenant("tenant-b");
        store_b.initialize_tenant().await.expect("init tenant-b");

        store_a
            .insert_event(&event(1))
            .await
            .expect("insert tenant-a event 1");
        store_a
            .insert_event(&event(2))
            .await
            .expect("insert tenant-a event 2");
        store_b
            .insert_event(&event(1))
            .await
            .expect("insert tenant-b event 1");

        assert_eq!(all_sequences(&store_a).await, vec![1, 2]);
        assert_eq!(all_sequences(&store_b).await, vec![1]);
        assert!(store_a.contains_stream_sequence(2).await.unwrap());
        assert!(!store_b.contains_stream_sequence(2).await.unwrap());
        assert_eq!(
            store_a.diagnostics().await.unwrap()["eventProjectionSequence"],
            2
        );
        assert_eq!(
            store_b.diagnostics().await.unwrap()["eventProjectionSequence"],
            1
        );
    }

    #[tokio::test]
    async fn nul_in_event_fields_does_not_block_indexing() {
        let (_pg, store) = test_store().await;

        // 1. Valid UTF-8 JSON containing a \u0000 Unicode escape + NUL in a header.
        let unicode_nul_bytes = br#"{"msg":"hello\u0000world"}"#.to_vec();
        let mut ev1 = event(1);
        ev1.event_id = Some("EV_NUL\0_1".to_owned());
        ev1.headers_json = serde_json::json!({ "X-Custom": ["a\0b"] }).to_string();
        ev1.payload_bytes = unicode_nul_bytes;

        // 2. Raw 0x00 byte inside UTF-8 payload.
        let raw_nul_bytes = b"hello\x00world".to_vec();
        let mut ev2 = event(2);
        ev2.payload_bytes = raw_nul_bytes;

        // 3. Normal subsequent valid JSON event.
        let ev3 = event(3);

        store
            .insert_event(&ev1)
            .await
            .expect("insert event with \\u0000 JSON and NUL header");
        store
            .insert_event(&ev2)
            .await
            .expect("insert event with raw 0x00 payload");
        store
            .insert_event(&ev3)
            .await
            .expect("insert subsequent valid event");

        assert_eq!(all_sequences(&store).await, vec![1, 2, 3]);
        assert_eq!(
            store.diagnostics().await.unwrap()["eventProjectionSequence"],
            3
        );
    }
}
