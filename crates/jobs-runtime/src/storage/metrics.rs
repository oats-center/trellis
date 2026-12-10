//! Aggregated job metrics and telemetry snapshots for [`JobsStore`].

use std::collections::BTreeMap;

use sqlx::{Postgres, QueryBuilder, Row};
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
        let (key_sql, label_sql, _) = workbench_group_sql(filter.group_by);
        let mut qb = QueryBuilder::<Postgres>::new("SELECT ");
        qb.push(key_sql)
            .push(" AS key, ")
            .push(label_sql)
            .push(
                " AS label, j.state, COUNT(*) AS count, \
                 SUM(CASE WHEN j.state IN ('pending', 'retry') THEN 1 ELSE 0 END)::bigint AS queued, \
                 SUM(CASE WHEN j.state = 'active' THEN 1 ELSE 0 END)::bigint AS running, \
                 SUM(CASE WHEN j.state = 'failed' THEN 1 ELSE 0 END)::bigint AS failed, \
                 SUM(CASE WHEN j.state = 'dead' THEN 1 ELSE 0 END)::bigint AS dead, \
                 SUM(CASE WHEN j.state = 'active' AND j.runtime_ms >= 60000 THEN 1 ELSE 0 END)::bigint AS slow, \
                 MIN(j.created_at) AS oldest_created_at, \
                 MAX(j.updated_at) AS latest_updated_at ",
            );
        push_metrics_jobs_from_where(&mut qb, &self.tenant_id, filter, Some("j.updated_at_nanos"));
        qb.push(" GROUP BY 1, 2, 3 ORDER BY count DESC, key ASC");

        let rows = qb.build().fetch_all(&self.pool).await?;
        let mut groups = BTreeMap::<String, JobsMetricsSummaryGroup>::new();
        for row in rows {
            let key: String = row.try_get(0)?;
            let label: String = row.try_get(1)?;
            let state: String = row.try_get(2)?;
            let count_i64: i64 = row.try_get(3)?;
            let queued: Option<i64> = row.try_get(4)?;
            let running: Option<i64> = row.try_get(5)?;
            let failed: Option<i64> = row.try_get(6)?;
            let dead: Option<i64> = row.try_get(7)?;
            let slow: Option<i64> = row.try_get(8)?;
            let oldest_created: Option<String> = row.try_get(9)?;
            let latest_updated: Option<String> = row.try_get(10)?;

            let count = i64_to_u64(count_i64).unwrap_or(0);
            let entry = groups
                .entry(key.clone())
                .or_insert_with(|| JobsMetricsSummaryGroup {
                    key,
                    label,
                    total: 0,
                    by_state: BTreeMap::new(),
                    running: None,
                    queued: None,
                    failed: None,
                    dead: None,
                    slow: None,
                    failure_rate: None,
                    runtime: JobsMetricsLatency::default(),
                    queue_wait: JobsMetricsLatency::default(),
                    oldest_created_at: oldest_created.clone(),
                    latest_updated_at: latest_updated.clone(),
                });
            entry.total = entry.total.saturating_add(count);
            entry.by_state.insert(state, count);
            add_optional_count(&mut entry.queued, queued.and_then(i64_to_u64));
            add_optional_count(&mut entry.running, running.and_then(i64_to_u64));
            add_optional_count(&mut entry.failed, failed.and_then(i64_to_u64));
            add_optional_count(&mut entry.dead, dead.and_then(i64_to_u64));
            add_optional_count(&mut entry.slow, slow.and_then(i64_to_u64));
            if entry.oldest_created_at.as_ref() > oldest_created.as_ref() {
                entry.oldest_created_at = oldest_created;
            }
            if entry.latest_updated_at.as_ref() < latest_updated.as_ref() {
                entry.latest_updated_at = latest_updated;
            }
        }

        for group in groups.values_mut() {
            let failures = group
                .failed
                .unwrap_or(0)
                .saturating_add(group.dead.unwrap_or(0));
            group.failure_rate = (group.total > 0).then(|| failures as f64 / group.total as f64);
            group.runtime = query_group_latency(
                &self.pool,
                &self.tenant_id,
                filter,
                &group.key,
                "j.runtime_ms",
                "j.updated_at_nanos",
            )
            .await?;
            group.queue_wait = query_group_latency(
                &self.pool,
                &self.tenant_id,
                filter,
                &group.key,
                "((j.started_at_nanos - j.created_at_nanos) / 1000000)",
                "j.started_at_nanos",
            )
            .await?;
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
            "runtime",
            "j.runtime_ms",
            "COALESCE(j.completed_at_nanos, j.updated_at_nanos)",
        )
        .await?;
        collect_latency_buckets(
            &self.pool,
            &self.tenant_id,
            filter,
            &mut buckets,
            "queueWait",
            "((j.started_at_nanos - j.created_at_nanos) / 1000000)",
            "j.started_at_nanos",
        )
        .await?;

        let mut output = Vec::new();
        let mut start = since_nanos;
        while start < until_nanos {
            let end = start.saturating_add(filter.step_nanos).min(until_nanos);
            let mut groups = buckets
                .remove(&start)
                .map(|groups| groups.into_values().collect::<Vec<_>>())
                .unwrap_or_default();
            groups.sort_by(|left, right| left.label.cmp(&right.label));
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
            SELECT COUNT(*) AS "ready!", MIN(queue_age_anchor_nanos) AS oldest_anchor
            FROM trellis_jobs.jobs_projection
            WHERE tenant_id = $1
              AND state = 'pending'
              AND queue_age_anchor_nanos IS NOT NULL
              AND queue_age_anchor_nanos <= $2
              AND (deadline_nanos IS NULL OR deadline_nanos > $2)
            "#,
            &self.tenant_id,
            now_nanos,
        )
        .fetch_one(&self.pool)
        .await?;

        let waiting_retry: i64 = sqlx::query_scalar!(
            r#"
            SELECT COUNT(*) AS "count!"
            FROM trellis_jobs.jobs_projection
            WHERE tenant_id = $1 AND state = 'retry'
            "#,
            &self.tenant_id,
        )
        .fetch_one(&self.pool)
        .await?;

        let dead: i64 = sqlx::query_scalar!(
            r#"
            SELECT COUNT(*) AS "count!"
            FROM trellis_jobs.jobs_projection
            WHERE tenant_id = $1 AND state = 'dead'
            "#,
            &self.tenant_id,
        )
        .fetch_one(&self.pool)
        .await?;

        let oldest_ready_age_seconds = ready_row
            .oldest_anchor
            .map(|anchor| ((now_nanos - anchor).max(0) as f64) / 1_000_000_000.0)
            .unwrap_or(0.0);
        let worker_registrations = self
            .list_fresh_workers(now, crate::worker_presence::WORKER_PRESENCE_FRESH_FOR)
            .await?
            .len() as u64;

        Ok(crate::telemetry::JobsTelemetrySnapshot {
            ready: ready_row.ready.max(0) as u64,
            oldest_ready_age_seconds,
            waiting_retry: waiting_retry.max(0) as u64,
            dead: dead.max(0) as u64,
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

async fn query_group_latency(
    pool: &PgPool,
    tenant_id: &str,
    filter: &JobsMetricsFilter,
    group_key: &str,
    value_sql: &str,
    time_column: &str,
) -> Result<JobsMetricsLatency, JobsStoreError> {
    let (key_sql, _, _) = workbench_group_sql(filter.group_by);
    let mut qb = QueryBuilder::<Postgres>::new("SELECT (");
    qb.push(value_sql).push(")::bigint ");
    push_metrics_jobs_from_where(&mut qb, tenant_id, filter, Some(time_column));
    qb.push(" AND ")
        .push(key_sql)
        .push(" = ")
        .push_bind(group_key)
        .push(" AND ")
        .push(value_sql)
        .push(" IS NOT NULL ORDER BY 1 ASC");

    let rows: Vec<i64> = qb.build_query_scalar().fetch_all(pool).await?;
    let values = rows.into_iter().filter_map(i64_to_u64).collect();
    Ok(latency_stats(values))
}

async fn collect_event_counts(
    pool: &PgPool,
    tenant_id: &str,
    filter: &JobsMetricsFilter,
    buckets: &mut BTreeMap<i64, BTreeMap<String, JobsMetricsBucketGroup>>,
) -> Result<(), JobsStoreError> {
    let (key_sql, label_sql, _) = workbench_group_sql(filter.group_by);
    let since_nanos = timestamp_nanos(filter.since);
    let until_nanos = timestamp_nanos(filter.until);

    let mut qb = QueryBuilder::<Postgres>::new("SELECT ");
    push_bucket_expr(&mut qb, "e.timestamp_nanos", since_nanos, filter.step_nanos);
    qb.push(" AS bucket, ")
        .push(key_sql)
        .push(" AS key, ")
        .push(label_sql)
        .push(
            " AS label, e.event_type, COUNT(*) \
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
        .push(" GROUP BY 1, 2, 3, 4");

    let rows = qb.build().fetch_all(pool).await?;
    for row in rows {
        let bucket: i64 = row.try_get(0)?;
        let key: String = row.try_get(1)?;
        let label: String = row.try_get(2)?;
        let event_type: String = row.try_get(3)?;
        let count_i64: i64 = row.try_get(4)?;
        let count = i64_to_u64(count_i64).unwrap_or(0);
        let group = bucket_group(buckets, bucket, key, label);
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
    target: &str,
    value_sql: &str,
    time_column: &str,
) -> Result<(), JobsStoreError> {
    let (key_sql, label_sql, _) = workbench_group_sql(filter.group_by);
    let since_nanos = timestamp_nanos(filter.since);

    let mut qb = QueryBuilder::<Postgres>::new("SELECT ");
    push_bucket_expr(&mut qb, time_column, since_nanos, filter.step_nanos);
    qb.push(" AS bucket, ")
        .push(key_sql)
        .push(" AS key, ")
        .push(label_sql)
        .push(" AS label, (")
        .push(value_sql)
        .push(")::bigint AS val ");
    push_metrics_jobs_from_where(&mut qb, tenant_id, filter, Some(time_column));
    qb.push(" AND ")
        .push(value_sql)
        .push(" IS NOT NULL ORDER BY 1 ASC, 2 ASC, 4 ASC");

    let rows = qb.build().fetch_all(pool).await?;
    let mut values = BTreeMap::<(i64, String), Vec<u64>>::new();
    let mut labels = BTreeMap::<(i64, String), String>::new();
    for row in rows {
        let bucket: i64 = row.try_get(0)?;
        let key: String = row.try_get(1)?;
        let label: String = row.try_get(2)?;
        let value: i64 = row.try_get(3)?;
        if let Some(value) = i64_to_u64(value) {
            values.entry((bucket, key.clone())).or_default().push(value);
            labels.insert((bucket, key), label);
        }
    }
    for ((bucket, key), values) in values {
        let label = labels
            .remove(&(bucket, key.clone()))
            .unwrap_or_else(|| key.clone());
        let group = bucket_group(buckets, bucket, key, label);
        let stats = latency_stats(values);
        if target == "runtime" {
            group.runtime = stats;
        } else {
            group.queue_wait = stats;
        }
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
    label: String,
) -> &mut JobsMetricsBucketGroup {
    buckets
        .entry(bucket)
        .or_default()
        .entry(key.clone())
        .or_insert_with(|| JobsMetricsBucketGroup {
            key,
            label,
            ..JobsMetricsBucketGroup::default()
        })
}

fn latency_stats(mut values: Vec<u64>) -> JobsMetricsLatency {
    values.sort_unstable();
    if values.is_empty() {
        return JobsMetricsLatency::default();
    }
    JobsMetricsLatency {
        count: u64::try_from(values.len()).unwrap_or(u64::MAX),
        p50_ms: percentile(&values, 50),
        p95_ms: percentile(&values, 95),
        max_ms: values.last().copied(),
    }
}

fn percentile(values: &[u64], pct: usize) -> Option<u64> {
    if values.is_empty() {
        return None;
    }
    let index = ((values.len() - 1) * pct) / 100;
    values.get(index).copied()
}

fn add_optional_count(target: &mut Option<u64>, value: Option<u64>) {
    if let Some(value) = value {
        *target = Some(target.unwrap_or(0).saturating_add(value));
    }
}
