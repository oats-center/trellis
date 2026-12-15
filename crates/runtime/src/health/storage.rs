//! Disk use and age of every data class the runtime keeps.
//!
//! On-demand reports count rows directly. Background gauges use PostgreSQL
//! statistics and relation sizes to avoid scanning all retained payloads.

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

/// Measure every data class this process can see (installation-wide).
///
/// A stream or PostgreSQL schema the selected mode does not create is left out
/// rather than reported as empty.
pub(crate) async fn collect(
    config: &RuntimeConfig,
    nats: &async_nats::Client,
    pool: &PgPool,
) -> Vec<StorageClass> {
    let mut classes = streams(config, nats).await;
    classes.extend(databases(config, pool, Measurement::Exact).await);
    classes
}

/// Measure data classes scoped to a single non-default workspace tenant so
/// workspace storage views never report installation-wide PostgreSQL totals.
pub(crate) async fn collect_for_tenant(
    config: &RuntimeConfig,
    nats: &async_nats::Client,
    pool: &PgPool,
    tenant_id: &str,
) -> Vec<StorageClass> {
    let mut classes = streams(config, nats).await;
    classes.extend(tenant_databases(config, pool, tenant_id).await);
    classes
}

pub(crate) async fn streams(
    config: &RuntimeConfig,
    nats: &async_nats::Client,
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
        let Ok(stream) = jetstream.get_stream(stream_name).await else {
            continue;
        };
        let info = stream.cached_info();
        classes.push(StorageClass {
            name,
            location: stream_name.to_owned(),
            bytes: info.state.bytes,
            records: Some(info.state.messages),
            oldest: (info.state.messages > 0).then_some(info.state.first_timestamp),
            retention,
        });
    }

    classes
}

/// On-demand measurement. A full queue is measured by its transactional
/// counters. Never walk seven days of settled deliveries to render Health.
pub(crate) async fn http(pool: &PgPool, tenant: &str) -> Option<serde_json::Value> {
    use serde_json::json;
    use sqlx::Row;
    let timestamp = |at: Option<i64>| {
        at.and_then(|s| OffsetDateTime::from_unix_timestamp(s).ok())
            .and_then(|t| {
                t.format(&time::format_description::well_known::Rfc3339)
                    .ok()
            })
    };
    let mut usage = Vec::new();
    for (table, time, predicate) in [
        ("http_revisions", "accepted_at", ""),
        ("http_mounts", "NULL::bigint", ""),
        ("principals", "created_at", "AND kind='service_account'"),
        ("http_keys", "approved_at", ""),
        ("http_approvals", "NULL::bigint", ""),
        ("http_staged_approvals", "NULL::bigint", ""),
        ("http_contexts", "NULL::bigint", ""),
        ("hook_destinations", "created_at", ""),
        ("hook_intake", "received_at", ""),
        ("hook_deliveries", "created_at", ""),
    ] {
        // Table, time column and predicate come only from this fixed list.
        let sql = format!(
            "SELECT count(*),coalesce(sum(bytes),0),min(at_time) FROM (
             SELECT pg_column_size(r.*) bytes,{time} at_time FROM trellis_platform.{table} r
             WHERE tenant_id=$1 {predicate} LIMIT 10001) sample"
        );
        let (count, bytes, oldest): (i64, i64, Option<i64>) =
            sqlx::query_as(sqlx::AssertSqlSafe(sql))
                .bind(tenant)
                .fetch_one(pool)
                .await
                .ok()?;
        if count > 0 {
            let name = if table == "principals" {
                "service_accounts"
            } else {
                table
            };
            usage.push(json!({
                "name": name,
                "records": count.to_string(),
                "bytes": bytes.to_string(),
                "oldestAt": timestamp(oldest.filter(|_| count <= 10000)),
                "truncated": count > 10000,
            }));
        }
    }
    let row=sqlx::query("SELECT
         (SELECT pending FROM trellis_platform.hook_pressure WHERE tenant_id=$1) pending,
         (SELECT bytes FROM trellis_platform.hook_pressure WHERE tenant_id=$1) bytes,
         (SELECT min(created_at) FROM trellis_platform.hook_deliveries WHERE tenant_id=$1 AND state='pending') oldest,
         (SELECT min(available_at) FROM trellis_platform.hook_deliveries WHERE tenant_id=$1 AND state='pending') retry,
         (SELECT extract(epoch FROM min((evidence->>'publishedAt')::timestamptz))::bigint
          FROM trellis_platform.hook_intake WHERE tenant_id=$1 AND NOT complete) intake,
         (SELECT max(last_intake) FROM trellis_platform.hook_sources WHERE tenant_id=$1) last,
         (SELECT min(possible_gap_at) FROM trellis_platform.hook_sources WHERE tenant_id=$1) gap")
        .bind(tenant).fetch_one(pool).await.ok()?;
    let headroom = row.get::<Option<i64>, _>("intake").map(|published| {
        (published + 604800 - crate::clock::unix_now())
            .max(0)
            .to_string()
    });
    Some(
        json!({"usage":usage,"pending":row.get::<Option<i32>,_>("pending").unwrap_or_default().to_string(),
        "pendingBytes":row.get::<Option<i64>,_>("bytes").unwrap_or_default().to_string(),
        "oldestPending":timestamp(row.get("oldest")),"earliestRetry":timestamp(row.get("retry")),
        "lastIntake":timestamp(row.get("last")),"possibleGapAt":timestamp(row.get("gap")),
        "intakeHeadroomSeconds":headroom}),
    )
}

async fn tenant_databases(
    config: &RuntimeConfig,
    pool: &PgPool,
    tenant_id: &str,
) -> Vec<StorageClass> {
    let mut classes = Vec::new();
    let health_days = config
        .health
        .as_ref()
        .and_then(|health| health.history_retention_days)
        .map_or(DEFAULT_HISTORY_RETENTION_DAYS, i64::from);
    let events_days = config.events_history_retention_days();
    let dead_letter_days = config.dead_letter_retention_days();
    let jobs_days = config.jobs_history_retention_days();
    let base_url = config
        .redacted_storage_url()
        .unwrap_or_else(|| "postgresql".to_owned());

    if schema_exists(pool, SCHEMA_HEALTH).await {
        if let Ok((bytes, oldest)) = sqlx::query_as::<_, (i64, Option<i64>)>(
            "SELECT \
                 COALESCE(SUM(pg_column_size(h.*)), 0)::BIGINT, \
                 MIN(h.bucket_start_ns) \
             FROM trellis_health.health_metric_buckets h \
             WHERE h.tenant_id = $1",
        )
        .bind(tenant_id)
        .fetch_one(pool)
        .await
        {
            classes.push(StorageClass {
                name: "healthDatabase",
                location: format!("{base_url} ({SCHEMA_HEALTH}, tenant={tenant_id})"),
                bytes: u64::try_from(bytes.max(0)).unwrap_or_default(),
                records: None,
                oldest: oldest.and_then(from_nanos),
                retention: format!("{health_days} days"),
            });
        }
    }

    if schema_exists(pool, SCHEMA_JOBS).await {
        if let Ok((count, bytes, oldest)) = sqlx::query_as::<_, (i64, i64, Option<i64>)>(
            "SELECT \
                 COUNT(*), \
                 COALESCE(SUM(pg_column_size(j.*)), 0)::BIGINT, \
                 MIN(j.updated_at_nanos) \
             FROM trellis_jobs.jobs_projection j \
             WHERE j.tenant_id = $1",
        )
        .bind(tenant_id)
        .fetch_one(pool)
        .await
        {
            classes.push(StorageClass {
                name: "jobsDatabase",
                location: format!("{base_url} ({SCHEMA_JOBS}, tenant={tenant_id})"),
                bytes: u64::try_from(bytes.max(0)).unwrap_or_default(),
                records: Some(u64::try_from(count.max(0)).unwrap_or_default()),
                oldest: oldest.and_then(from_nanos),
                retention: format!("settled {jobs_days} days; failed and dead kept"),
            });
        }
    }

    if schema_exists(pool, SCHEMA_EVENTS).await {
        let location = format!("{base_url} ({SCHEMA_EVENTS}, tenant={tenant_id})");
        if let Ok((count, oldest, bytes)) = sqlx::query_as::<_, (i64, Option<i64>, i64)>(
            "SELECT \
                 COUNT(*), \
                 MIN(projected_at_ns), \
                 COALESCE( \
                     SUM( \
                         payload_size_bytes \
                         + octet_length(headers_json::text) \
                         + COALESCE(octet_length(payload_json::text), 0) \
                         + COALESCE(octet_length(payload_text), 0) \
                     ), \
                     0 \
                 )::BIGINT \
             FROM trellis_events.events \
             WHERE tenant_id = $1",
        )
        .bind(tenant_id)
        .fetch_one(pool)
        .await
        {
            classes.push(StorageClass {
                name: "recordedEvents",
                location: location.clone(),
                bytes: u64::try_from(bytes.max(0)).unwrap_or_default(),
                records: Some(u64::try_from(count.max(0)).unwrap_or_default()),
                oldest: oldest.and_then(from_nanos),
                retention: format!("{events_days} days"),
            });
        }
        if let Ok((count, oldest, bytes)) = sqlx::query_as::<_, (i64, Option<i64>, i64)>(
            "SELECT \
                 COUNT(*), \
                 MIN(updated_at_ns), \
                 COALESCE( \
                     SUM(octet_length(payload_bytes) + octet_length(headers_json::text)), \
                     0 \
                 )::BIGINT \
             FROM trellis_events.consumer_dead_letters \
             WHERE tenant_id = $1",
        )
        .bind(tenant_id)
        .fetch_one(pool)
        .await
        {
            classes.push(StorageClass {
                name: "deadLetters",
                location,
                bytes: u64::try_from(bytes.max(0)).unwrap_or_default(),
                records: Some(u64::try_from(count.max(0)).unwrap_or_default()),
                oldest: oldest.and_then(from_nanos),
                retention: format!("open kept; settled {dead_letter_days} days"),
            });
        }
    }

    classes
}

async fn schema_exists(pool: &PgPool, schema: &str) -> bool {
    sqlx::query_scalar::<_, bool>("SELECT EXISTS(SELECT 1 FROM pg_namespace WHERE nspname = $1)")
        .bind(schema)
        .fetch_one(pool)
        .await
        .unwrap_or(false)
}

pub(crate) enum Measurement {
    Exact,
    Estimate,
}

pub(crate) async fn databases(
    config: &RuntimeConfig,
    pool: &PgPool,
    mode: Measurement,
) -> Vec<StorageClass> {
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
        let counted = match mode {
            Measurement::Exact => sqlx::query_as::<_, (i64, Option<i64>)>(
                "SELECT COUNT(*), MIN(updated_at_nanos) FROM trellis_jobs.jobs_projection"
            ),
            Measurement::Estimate => sqlx::query_as(
                "SELECT n_live_tup, (SELECT MIN(updated_at_nanos) FROM trellis_jobs.jobs_projection) \
                 FROM pg_stat_user_tables WHERE relid = 'trellis_jobs.jobs_projection'::regclass"
            ),
        }.fetch_one(pool).await.ok();
        classes.push(StorageClass {
            name: "jobsDatabase",
            location: format!("{base_url} ({SCHEMA_JOBS})"),
            bytes,
            records: counted
                .as_ref()
                .map(|row| u64::try_from(row.0.max(0)).unwrap_or_default()),
            oldest: counted.and_then(|row| row.1).and_then(from_nanos),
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
        let query = match mode {
            Measurement::Exact => {
                r#"
            SELECT
                COUNT(*),
                MIN(projected_at_ns) AS oldest,
                COALESCE(
                    SUM(
                        payload_size_bytes
                        + octet_length(headers_json::text)
                        + COALESCE(octet_length(payload_json::text), 0)
                        + COALESCE(octet_length(payload_text), 0)
                    ),
                    0
                )::BIGINT
            FROM trellis_events.events
            "#
            }
            Measurement::Estimate => {
                "SELECT n_live_tup, \
                (SELECT MIN(projected_at_ns) FROM trellis_events.events), pg_table_size(relid) \
                FROM pg_stat_user_tables WHERE relid = 'trellis_events.events'::regclass"
            }
        };
        if let Ok((count, oldest, bytes)) = sqlx::query_as::<_, (i64, Option<i64>, i64)>(query)
            .fetch_one(pool)
            .await
        {
            classes.push(StorageClass {
                name: "recordedEvents",
                location: location.clone(),
                bytes: u64::try_from(bytes.max(0)).unwrap_or_default(),
                records: Some(u64::try_from(count.max(0)).unwrap_or_default()),
                oldest: oldest.and_then(from_nanos),
                retention: format!("{events_days} days"),
            });
        }
        let query = match mode {
            Measurement::Exact => r#"
            SELECT
                COUNT(*),
                MIN(updated_at_ns) AS oldest,
                COALESCE(
                    SUM(octet_length(payload_bytes) + octet_length(headers_json::text)),
                    0
                )::BIGINT
            FROM trellis_events.consumer_dead_letters
            "#,
            Measurement::Estimate => "SELECT n_live_tup, \
                (SELECT MIN(updated_at_ns) FROM trellis_events.consumer_dead_letters), pg_table_size(relid) \
                FROM pg_stat_user_tables WHERE relid = 'trellis_events.consumer_dead_letters'::regclass",
        };
        if let Ok((count, oldest, bytes)) = sqlx::query_as::<_, (i64, Option<i64>, i64)>(query)
            .fetch_one(pool)
            .await
        {
            classes.push(StorageClass {
                name: "deadLetters",
                location,
                bytes: u64::try_from(bytes.max(0)).unwrap_or_default(),
                records: Some(u64::try_from(count.max(0)).unwrap_or_default()),
                oldest: oldest.and_then(from_nanos),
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

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn tenant_databases_isolate_workspace_storage_totals_from_other_tenants() {
        let pg = trellis_local_postgres::test_harness::TestPostgres::new().await;
        crate::storage::migrate_all(pg.pool()).await.unwrap();

        let default_events = trellis_events_runtime::EventsStore::new(pg.pool().clone(), "default");
        let tenant_a_events =
            trellis_events_runtime::EventsStore::new(pg.pool().clone(), "workspace-a");

        let make_event = |seq: u64, size: usize| trellis_events_runtime::ProjectedEvent {
            stream_sequence: seq,
            event_id: None,
            event_time: "2026-01-01T00:00:00Z".to_owned(),
            subject: "events.v1.Test.Created".to_owned(),
            owner_contract_id: None,
            owner_event_name: None,
            resolution: "malformed".to_owned(),
            verification_status: "missing-proof".to_owned(),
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
            payload_bytes: vec![b'x'; size],
            headers_json: "{}".to_owned(),
            projected_at: "2026-01-01T00:00:00Z".to_owned(),
        };

        default_events
            .insert_event(&make_event(1, 5_000))
            .await
            .unwrap();
        tenant_a_events
            .insert_event(&make_event(1, 1_200))
            .await
            .unwrap();

        let cfg = RuntimeConfig::from_toml_str("").unwrap();
        let a_classes = tenant_databases(&cfg, pg.pool(), "workspace-a").await;
        let b_classes = tenant_databases(&cfg, pg.pool(), "workspace-b").await;

        assert!(
            !a_classes
                .iter()
                .any(|c| c.name == "authDatabase" || c.name == "eventsDatabase"),
            "non-default workspace must not report installation-wide schema totals"
        );
        let a_events = a_classes
            .iter()
            .find(|c| c.name == "recordedEvents")
            .expect("workspace-a recordedEvents");
        assert_eq!(a_events.records, Some(1));
        assert!(a_events.bytes >= 1_200 && a_events.bytes < 5_000);

        let b_events = b_classes
            .iter()
            .find(|c| c.name == "recordedEvents")
            .expect("workspace-b recordedEvents");
        assert_eq!(b_events.records, Some(0));
        assert_eq!(b_events.bytes, 0);

        // Installation metrics include both tenants. Statistics can lag,
        // but the oldest retained event must agree with the direct report.
        let exact = databases(&cfg, pg.pool(), Measurement::Exact).await;
        let recorded = exact.iter().find(|c| c.name == "recordedEvents").unwrap();
        assert_eq!(recorded.records, Some(2));
        assert!(recorded.bytes >= 6_200);
        assert!(recorded.oldest.is_some());
        let gauges = databases(&cfg, pg.pool(), Measurement::Estimate).await;
        let sampled = gauges.iter().find(|c| c.name == "recordedEvents").unwrap();
        assert_eq!(sampled.oldest, recorded.oldest);
        assert!(sampled.bytes > 0);
    }
}
