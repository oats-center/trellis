//! Disk use and age of every data class the runtime keeps.
//!
//! The same read feeds `Health.Storage` and the `trellis.storage.*` gauges. It
//! only reads: stream info from JetStream and read-only PostgreSQL queries.

use sqlx::PgPool;
use time::OffsetDateTime;
use trellis_runtime_support::postgres::{
    SCHEMA_EVENTS, SCHEMA_HEALTH, SCHEMA_JOBS, SCHEMA_PLATFORM,
};

use crate::config::EVENT_STREAM_RETENTION_DAYS;
use crate::resources::{
    days, EVENT_STREAM, JOBS_ADVISORIES_STREAM, JOBS_STREAM, JOBS_STREAM_GRACE, JOBS_WORK_STREAM,
};
use crate::RuntimeConfig;
use trellis_events_runtime::{DLQ_STREAM, REPLAY_STREAM};

use super::{DEFAULT_HISTORY_RETENTION_DAYS, DEFAULT_TRANSPORT_RETENTION_HOURS, HEALTH_STREAM};

/// One measured data class.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct StorageClass {
    /// Wire token naming the data class.
    pub(crate) name: &'static str,
    /// Stream name or PostgreSQL schema location.
    pub(crate) location: String,
    /// Bytes on disk, or the estimated bytes of one table set.
    pub(crate) bytes: u64,
    /// Messages or rows, when countable.
    pub(crate) records: Option<u64>,
    /// When the oldest retained record was written or last changed.
    pub(crate) oldest: Option<OffsetDateTime>,
    /// The retention policy in a few words.
    pub(crate) retention: String,
}

/// Measure every data class this process can see.
///
/// A stream or PostgreSQL schema the selected mode does not create is left out
/// rather than reported as empty.
pub(crate) async fn collect(
    config: &RuntimeConfig,
    nats: &async_nats::Client,
    pool: &PgPool,
) -> Vec<StorageClass> {
    let jetstream = async_nats::jetstream::new(nats.clone());
    let jobs_days = config.jobs_history_retention_days();
    let dead_letter_days = config.dead_letter_retention_days();
    let health_hours = config
        .health
        .as_ref()
        .and_then(|health| health.transport_retention_hours)
        .map_or(DEFAULT_TRANSPORT_RETENTION_HOURS, u64::from);
    let streams = [
        (
            EVENT_STREAM,
            "eventStream",
            format!("{EVENT_STREAM_RETENTION_DAYS} days"),
        ),
        (
            HEALTH_STREAM,
            "healthStream",
            format!("{health_hours} hours"),
        ),
        (
            JOBS_STREAM,
            "jobHistory",
            format!(
                "{} days",
                (days(jobs_days) + JOBS_STREAM_GRACE).as_secs() / 86_400
            ),
        ),
        (
            JOBS_WORK_STREAM,
            "jobWork",
            format!("until done; unclaimed expire after {jobs_days} days"),
        ),
        (
            JOBS_ADVISORIES_STREAM,
            "jobAdvisories",
            format!("{EVENT_STREAM_RETENTION_DAYS} days"),
        ),
        (
            DLQ_STREAM,
            "deadLetterJournal",
            format!("open kept; settled {dead_letter_days} days"),
        ),
        (
            REPLAY_STREAM,
            "replayStream",
            format!("{dead_letter_days} days"),
        ),
    ];
    let mut classes = Vec::new();
    for (stream_name, name, retention) in streams {
        let Ok(mut stream) = jetstream.get_stream(stream_name).await else {
            continue;
        };
        let Ok(info) = stream.info().await else {
            continue;
        };
        classes.push(StorageClass {
            name,
            location: stream_name.to_owned(),
            bytes: info.state.bytes,
            records: Some(info.state.messages),
            oldest: (info.state.messages > 0).then_some(info.state.first_timestamp),
            retention,
        });
    }

    classes.extend(databases(config, pool).await);
    classes
}

async fn databases(config: &RuntimeConfig, pool: &PgPool) -> Vec<StorageClass> {
    let mut classes = Vec::new();
    let health_days = config
        .health
        .as_ref()
        .and_then(|health| health.history_retention_days)
        .map_or(DEFAULT_HISTORY_RETENTION_DAYS, i64::from);
    let events_days = config.events_history_retention_days();
    let dead_letter_days = config.dead_letter_retention_days();
    let jobs_days = config.jobs_history_retention_days();
    let audit_days = config.audit_retention_days();
    let base_url = config
        .redacted_storage_url()
        .unwrap_or_else(|| "postgresql".to_owned());

    if let Some(bytes) = schema_bytes(pool, SCHEMA_PLATFORM).await {
        classes.push(StorageClass {
            name: "authDatabase",
            location: format!("{base_url} ({SCHEMA_PLATFORM})"),
            bytes,
            records: None,
            oldest: None,
            retention: format!("while in use; audit {audit_days} days + signed archive"),
        });
    }

    if let Some(bytes) = schema_bytes(pool, SCHEMA_HEALTH).await {
        let oldest = sqlx::query_scalar!(
            r#"
            SELECT MIN(bucket_start_ns) AS oldest
            FROM trellis_health.health_metric_buckets
            "#,
        )
        .fetch_one(pool)
        .await
        .ok()
        .flatten()
        .and_then(from_nanos);
        classes.push(StorageClass {
            name: "healthDatabase",
            location: format!("{base_url} ({SCHEMA_HEALTH})"),
            bytes,
            records: None,
            oldest,
            retention: format!("{health_days} days"),
        });
    }

    if let Some(bytes) = schema_bytes(pool, SCHEMA_JOBS).await {
        let counted = sqlx::query!(
            r#"
            SELECT COUNT(*) AS "count!", MIN(updated_at_nanos) AS oldest
            FROM trellis_jobs.jobs_projection
            "#,
        )
        .fetch_one(pool)
        .await
        .ok();
        classes.push(StorageClass {
            name: "jobsDatabase",
            location: format!("{base_url} ({SCHEMA_JOBS})"),
            bytes,
            records: counted
                .as_ref()
                .map(|row| u64::try_from(row.count.max(0)).unwrap_or_default()),
            oldest: counted.and_then(|row| row.oldest).and_then(from_nanos),
            retention: format!("settled {jobs_days} days; failed and dead kept"),
        });
    }

    if let Some(bytes) = schema_bytes(pool, SCHEMA_EVENTS).await {
        let location = format!("{base_url} ({SCHEMA_EVENTS})");
        classes.push(StorageClass {
            name: "eventsDatabase",
            location: location.clone(),
            bytes,
            records: None,
            oldest: None,
            retention: format!("{events_days} days"),
        });
        if let Ok(row) = sqlx::query!(
            r#"
            SELECT
                COUNT(*) AS "count!",
                MIN(projected_at_ns) AS oldest,
                COALESCE(
                    SUM(
                        payload_size_bytes
                        + octet_length(headers_json::text)
                        + COALESCE(octet_length(payload_json::text), 0)
                        + COALESCE(octet_length(payload_text), 0)
                    ),
                    0
                )::BIGINT AS "bytes!"
            FROM trellis_events.events
            "#,
        )
        .fetch_one(pool)
        .await
        {
            classes.push(StorageClass {
                name: "recordedEvents",
                location: location.clone(),
                bytes: u64::try_from(row.bytes.max(0)).unwrap_or_default(),
                records: Some(u64::try_from(row.count.max(0)).unwrap_or_default()),
                oldest: row.oldest.and_then(from_nanos),
                retention: format!("{events_days} days"),
            });
        }
        if let Ok(row) = sqlx::query!(
            r#"
            SELECT
                COUNT(*) AS "count!",
                MIN(updated_at_ns) AS oldest,
                COALESCE(
                    SUM(octet_length(payload_bytes) + octet_length(headers_json::text)),
                    0
                )::BIGINT AS "bytes!"
            FROM trellis_events.consumer_dead_letters
            "#,
        )
        .fetch_one(pool)
        .await
        {
            classes.push(StorageClass {
                name: "deadLetters",
                location,
                bytes: u64::try_from(row.bytes.max(0)).unwrap_or_default(),
                records: Some(u64::try_from(row.count.max(0)).unwrap_or_default()),
                oldest: row.oldest.and_then(from_nanos),
                retention: format!("open kept; settled {dead_letter_days} days"),
            });
        }
    }

    classes
}

async fn schema_bytes(pool: &PgPool, schema: &str) -> Option<u64> {
    let exists = sqlx::query_scalar!(
        r#"
        SELECT EXISTS(SELECT 1 FROM pg_namespace WHERE nspname = $1) AS "exists!"
        "#,
        schema,
    )
    .fetch_one(pool)
    .await
    .ok()?;
    if !exists {
        return None;
    }
    let bytes = sqlx::query_scalar!(
        r#"
        SELECT COALESCE(SUM(pg_total_relation_size(c.oid)), 0)::BIGINT AS "bytes!"
        FROM pg_class c
        JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = $1 AND c.relkind IN ('r', 'm')
        "#,
        schema,
    )
    .fetch_one(pool)
    .await
    .ok()?;
    Some(u64::try_from(bytes.max(0)).unwrap_or_default())
}

fn from_nanos(nanos: i64) -> Option<OffsetDateTime> {
    OffsetDateTime::from_unix_timestamp_nanos(i128::from(nanos)).ok()
}
