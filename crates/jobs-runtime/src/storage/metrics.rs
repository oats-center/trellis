//! Aggregated job metrics and telemetry snapshots for [`JobsStore`].

use std::collections::BTreeMap;

use futures_util::TryStreamExt;
use sqlx::{Postgres, QueryBuilder};
use time::OffsetDateTime;

use super::projector::*;
use super::queries::workbench_group_sql;
use super::*;

impl JobsStore {
    /// Queries grouped current summaries and time buckets for the Jobs metrics dashboard.
    pub async fn query_metrics(
        &self,
        filter: &JobsMetricsFilter,
    ) -> Result<JobsMetricsPage, JobsStoreError> {
        Ok(JobsMetricsPage {
            summary: self.query_metrics_summary(filter).await?,
            buckets: self.query_metrics_buckets(filter).await?,
        })
    }

    async fn query_metrics_summary(
        &self,
        filter: &JobsMetricsFilter,
    ) -> Result<Vec<JobsMetricsSummaryGroup>, JobsStoreError> {
        let mut qb = QueryBuilder::<Postgres>::new("SELECT ");
        qb.push(workbench_group_sql(filter.group_by)).push(
            ", j.state, COUNT(*), COUNT(*) FILTER (WHERE j.runtime_ms >= 60000), \
             MIN(j.created_at), MAX(j.updated_at) ",
        );
        push_metrics_jobs_from_where(&mut qb, &self.tenant_id, filter, Some("j.updated_at_nanos"));
        qb.push(" GROUP BY 1, 2");

        let rows = qb
            .build_query_as::<(String, String, i64, i64, String, String)>()
            .fetch_all(&self.pool)
            .await?;
        let mut groups = BTreeMap::<String, JobsMetricsSummaryGroup>::new();
        for (key, state, count, slow, oldest, latest) in rows {
            let count = i64_to_u64(count).unwrap_or(0);
            let entry = groups
                .entry(key.clone())
                .or_insert_with(|| JobsMetricsSummaryGroup {
                    label: key.clone(),
                    key,
                    total: 0,
                    by_state: BTreeMap::new(),
                    running: None,
                    queued: None,
                    failed: None,
                    dead: None,
                    slow: Some(0),
                    failure_rate: None,
                    runtime: JobsMetricsLatency::default(),
                    queue_wait: JobsMetricsLatency::default(),
                    oldest_created_at: None,
                    latest_updated_at: None,
                });
            entry.total = entry.total.saturating_add(count);
            if state == "active" {
                entry.slow = i64_to_u64(slow);
            }
            entry.by_state.insert(state, count);
            if entry
                .oldest_created_at
                .as_ref()
                .is_none_or(|value| value > &oldest)
            {
                entry.oldest_created_at = Some(oldest);
            }
            if entry
                .latest_updated_at
                .as_ref()
                .is_none_or(|value| value < &latest)
            {
                entry.latest_updated_at = Some(latest);
            }
        }

        if groups.is_empty() {
            return Ok(Vec::new());
        }
        let mut runtimes = latency_rows(
            &self.pool,
            &self.tenant_id,
            filter,
            "j.runtime_ms",
            "j.updated_at_nanos",
            false,
        )
        .await?
        .into_iter()
        .map(|(_, key, stats)| (key, stats))
        .collect::<BTreeMap<_, _>>();
        let mut waits = latency_rows(
            &self.pool,
            &self.tenant_id,
            filter,
            "((j.started_at_nanos - j.created_at_nanos) / 1000000)",
            "j.started_at_nanos",
            false,
        )
        .await?
        .into_iter()
        .map(|(_, key, stats)| (key, stats))
        .collect::<BTreeMap<_, _>>();
        for group in groups.values_mut() {
            let count = |state: &str| group.by_state.get(state).copied().unwrap_or(0);
            group.queued = Some(count("pending") + count("retry"));
            group.running = Some(count("active"));
            group.failed = Some(count("failed"));
            group.dead = Some(count("dead"));
            let failures = count("failed") + count("dead");
            group.failure_rate = (group.total > 0).then(|| failures as f64 / group.total as f64);
            group.runtime = runtimes.remove(&group.key).unwrap_or_default();
            group.queue_wait = waits.remove(&group.key).unwrap_or_default();
        }

        let mut groups = groups.into_values().collect::<Vec<_>>();
        groups.sort_by(|left, right| {
            right
                .total
                .cmp(&left.total)
                .then_with(|| left.key.cmp(&right.key))
        });
        Ok(groups)
    }

    async fn query_metrics_buckets(
        &self,
        filter: &JobsMetricsFilter,
    ) -> Result<Vec<JobsMetricsBucket>, JobsStoreError> {
        let since_nanos = timestamp_nanos(filter.since);
        let until_nanos = timestamp_nanos(filter.until);
        let mut buckets = BTreeMap::<i64, BTreeMap<String, JobsMetricsBucketGroup>>::new();
        collect_event_counts(&self.pool, &self.tenant_id, filter, &mut buckets).await?;
        collect_latency_buckets(
            &self.pool,
            &self.tenant_id,
            filter,
            &mut buckets,
            |group| &mut group.runtime,
            "j.runtime_ms",
            "COALESCE(j.completed_at_nanos, j.updated_at_nanos)",
        )
        .await?;
        collect_latency_buckets(
            &self.pool,
            &self.tenant_id,
            filter,
            &mut buckets,
            |group| &mut group.queue_wait,
            "((j.started_at_nanos - j.created_at_nanos) / 1000000)",
            "j.started_at_nanos",
        )
        .await?;

        let mut output = Vec::new();
        let mut start = since_nanos;
        while start < until_nanos {
            let end = start.saturating_add(filter.step_nanos).min(until_nanos);
            let groups = buckets
                .remove(&start)
                .map(|groups| groups.into_values().collect::<Vec<_>>())
                .unwrap_or_default();
            output.push(JobsMetricsBucket {
                start: timestamp_nanos_to_string(start),
                end: timestamp_nanos_to_string(end),
                groups,
            });
            start = end;
        }
        Ok(output)
    }

    /// Captures a point-in-time read-only telemetry snapshot for this tenant.
    pub async fn telemetry_snapshot(
        &self,
        now_nanos: i64,
        now: OffsetDateTime,
    ) -> Result<crate::telemetry::JobsTelemetrySnapshot, JobsStoreError> {
        let ready_row = sqlx::query!(
            r#"
            SELECT COUNT(*) FILTER (WHERE state = 'pending') AS "ready!",
                   MIN(queue_age_anchor_nanos) FILTER (WHERE state = 'pending') AS oldest_anchor,
                   COUNT(*) FILTER (WHERE state = 'retry') AS "waiting_retry!",
                   COUNT(*) FILTER (WHERE state = 'dead') AS "dead!"
            FROM trellis_jobs.jobs_projection
            WHERE tenant_id = $1 AND state IN ('pending','retry','dead')
              AND (state <> 'pending' OR (queue_age_anchor_nanos <= $2
                   AND (deadline_nanos IS NULL OR deadline_nanos > $2)))
            "#,
            &self.tenant_id,
            now_nanos,
        )
        .fetch_one(&self.pool)
        .await?;
        let oldest_ready_age_seconds = ready_row
            .oldest_anchor
            .map(|anchor| ((now_nanos - anchor).max(0) as f64) / 1_000_000_000.0)
            .unwrap_or(0.0);
        // Read only heartbeat times here. Parsing the original RFC3339 value
        // keeps offset and subsecond semantics identical to the worker list.
        let threshold = now - crate::worker_presence::WORKER_PRESENCE_FRESH_FOR;
        let mut heartbeats = sqlx::query_scalar!(
            "SELECT heartbeat_at FROM trellis_jobs.worker_presence_projection WHERE tenant_id = $1",
            &self.tenant_id
        )
        .fetch(&self.pool);
        let mut worker_registrations = 0;
        while let Some(at) = heartbeats.try_next().await? {
            if parse_timestamp(&at) >= threshold {
                worker_registrations += 1;
            }
        }

        Ok(crate::telemetry::JobsTelemetrySnapshot {
            ready: ready_row.ready.max(0) as u64,
            oldest_ready_age_seconds,
            waiting_retry: ready_row.waiting_retry.max(0) as u64,
            dead: ready_row.dead.max(0) as u64,
            worker_registrations,
        })
    }
}

fn push_metrics_jobs_from_where(
    qb: &mut QueryBuilder<Postgres>,
    tenant_id: &str,
    filter: &JobsMetricsFilter,
    time_column: Option<&str>,
) {
    qb.push("FROM trellis_jobs.jobs_projection j WHERE j.tenant_id = ")
        .push_bind(tenant_id);
    push_metrics_filter_predicates(qb, filter, time_column);
}

fn push_metrics_filter_predicates(
    qb: &mut QueryBuilder<Postgres>,
    filter: &JobsMetricsFilter,
    time_column: Option<&str>,
) {
    if let Some(service) = &filter.service {
        qb.push(" AND j.service = ").push_bind(service);
    }
    if let Some(job_type) = &filter.job_type {
        qb.push(" AND j.job_type = ").push_bind(job_type);
    }
    if let Some(states) = &filter.states {
        if states.is_empty() {
            qb.push(" AND FALSE");
        } else {
            let tokens: Vec<&'static str> = states.iter().map(|s| job_state_token(*s)).collect();
            qb.push(" AND j.state = ANY(").push_bind(tokens).push(")");
        }
    }
    if let Some(queue_key) = &filter.queue_key {
        qb.push(" AND COALESCE(j.concurrency_key, 'unkeyed') = ")
            .push_bind(queue_key);
    }
    if let Some(trigger) = &filter.trigger {
        qb.push(" AND COALESCE(j.trigger_kind, 'unknown') = ")
            .push_bind(trigger);
    }
    if let Some(time_column) = time_column {
        qb.push(" AND ")
            .push(time_column)
            .push(" >= ")
            .push_bind(timestamp_nanos(filter.since))
            .push(" AND ")
            .push(time_column)
            .push(" < ")
            .push_bind(timestamp_nanos(filter.until));
    }
}

// The public percentile is the value at floor((n - 1) * p / 100).
// Rank within Postgres so large windows can spill to disk and only one
// result per group crosses the connection, including for two-sample groups.
async fn latency_rows(
    pool: &PgPool,
    tenant_id: &str,
    filter: &JobsMetricsFilter,
    value_sql: &str,
    time_column: &str,
    bucketed: bool,
) -> Result<Vec<(i64, String, JobsMetricsLatency)>, JobsStoreError> {
    let mut qb = QueryBuilder::<Postgres>::new("WITH samples AS (SELECT ");
    if bucketed {
        push_bucket_expr(
            &mut qb,
            time_column,
            timestamp_nanos(filter.since),
            filter.step_nanos,
        );
    } else {
        qb.push("0::bigint");
    }
    qb.push(" AS bucket, ")
        .push(workbench_group_sql(filter.group_by))
        .push(" AS label, (")
        .push(value_sql)
        .push(")::bigint AS ms ");
    push_metrics_jobs_from_where(&mut qb, tenant_id, filter, Some(time_column));
    qb.push(
        "), ranked AS (
        SELECT bucket, label, ms,
               row_number() OVER (PARTITION BY bucket,label ORDER BY ms) - 1 AS pos,
               count(*) OVER (PARTITION BY bucket,label) AS n
        FROM samples WHERE ms >= 0
    )
    SELECT bucket,label,n,
           max(ms) FILTER (WHERE pos = (n-1)/2),
           max(ms) FILTER (WHERE pos = (n-1)*95/100),
           max(ms)
    FROM ranked GROUP BY bucket,label,n",
    );
    let mut results = Vec::new();
    let mut rows = qb
        .build_query_as::<(i64, String, i64, i64, i64, i64)>()
        .fetch(pool);
    while let Some((bucket, label, n, p50, p95, max)) = rows.try_next().await? {
        results.push((
            bucket,
            label,
            JobsMetricsLatency {
                count: i64_to_u64(n).unwrap_or_default(),
                p50_ms: i64_to_u64(p50),
                p95_ms: i64_to_u64(p95),
                max_ms: i64_to_u64(max),
            },
        ));
    }
    Ok(results)
}

async fn collect_event_counts(
    pool: &PgPool,
    tenant_id: &str,
    filter: &JobsMetricsFilter,
    buckets: &mut BTreeMap<i64, BTreeMap<String, JobsMetricsBucketGroup>>,
) -> Result<(), JobsStoreError> {
    let since_nanos = timestamp_nanos(filter.since);
    let until_nanos = timestamp_nanos(filter.until);

    let mut qb = QueryBuilder::<Postgres>::new("SELECT ");
    push_bucket_expr(&mut qb, "e.timestamp_nanos", since_nanos, filter.step_nanos);
    qb.push(" AS bucket, ")
        .push(workbench_group_sql(filter.group_by))
        .push(
            ", e.event_type, COUNT(*) \
             FROM trellis_jobs.jobs_events_projection e \
             JOIN trellis_jobs.jobs_projection j \
               ON j.tenant_id = e.tenant_id AND j.service = e.service \
              AND j.job_type = e.job_type AND j.id = e.id \
             WHERE e.tenant_id = ",
        )
        .push_bind(tenant_id);
    push_metrics_filter_predicates(&mut qb, filter, None);
    qb.push(" AND e.timestamp_nanos >= ")
        .push_bind(since_nanos)
        .push(" AND e.timestamp_nanos < ")
        .push_bind(until_nanos)
        .push(" GROUP BY 1, 2, 3");

    let mut rows = qb
        .build_query_as::<(i64, String, String, i64)>()
        .fetch(pool);
    while let Some((bucket, key, event_type, count)) = rows.try_next().await? {
        let count = i64_to_u64(count).unwrap_or(0);
        let group = bucket_group(buckets, bucket, key);
        match event_type.as_str() {
            "created" => group.submitted = group.submitted.saturating_add(count),
            "started" => group.started = group.started.saturating_add(count),
            "completed" => group.completed = group.completed.saturating_add(count),
            "failed" => group.failed = group.failed.saturating_add(count),
            "retried" | "retry" => group.retried = group.retried.saturating_add(count),
            "dead" => group.dead = group.dead.saturating_add(count),
            "cancelled" | "expired" | "skipped" | "stale" => {
                group.cancelled = group.cancelled.saturating_add(count);
            }
            "dismissed" => group.dismissed = group.dismissed.saturating_add(count),
            _ => {}
        }
    }
    Ok(())
}

async fn collect_latency_buckets(
    pool: &PgPool,
    tenant_id: &str,
    filter: &JobsMetricsFilter,
    buckets: &mut BTreeMap<i64, BTreeMap<String, JobsMetricsBucketGroup>>,
    target: fn(&mut JobsMetricsBucketGroup) -> &mut JobsMetricsLatency,
    value_sql: &str,
    time_column: &str,
) -> Result<(), JobsStoreError> {
    for (bucket, key, stats) in
        latency_rows(pool, tenant_id, filter, value_sql, time_column, true).await?
    {
        *target(bucket_group(buckets, bucket, key)) = stats;
    }
    Ok(())
}

fn push_bucket_expr(
    qb: &mut QueryBuilder<Postgres>,
    column: &str,
    since_nanos: i64,
    step_nanos: i64,
) {
    qb.push("(((")
        .push(column)
        .push(" - ")
        .push_bind(since_nanos)
        .push(") / ")
        .push_bind(step_nanos)
        .push(") * ")
        .push_bind(step_nanos)
        .push(" + ")
        .push_bind(since_nanos)
        .push(")");
}

fn bucket_group(
    buckets: &mut BTreeMap<i64, BTreeMap<String, JobsMetricsBucketGroup>>,
    bucket: i64,
    key: String,
) -> &mut JobsMetricsBucketGroup {
    buckets
        .entry(bucket)
        .or_default()
        .entry(key.clone())
        .or_insert_with(|| JobsMetricsBucketGroup {
            label: key.clone(),
            key,
            ..JobsMetricsBucketGroup::default()
        })
}
