//! Aggregated job metrics and telemetry snapshots for [`SqliteJobsStore`].

use std::collections::BTreeMap;

use rusqlite::{params_from_iter, types::Value as SqlValue, Connection};
use time::OffsetDateTime;

use super::projector::*;
use super::queries::workbench_group_sql;
use super::*;

impl SqliteJobsStore {
    pub fn query_metrics(
        &self,
        filter: &JobsMetricsFilter,
    ) -> Result<JobsMetricsPage, SqliteJobsStoreError> {
        Ok(JobsMetricsPage {
            summary: self.query_metrics_summary(filter)?,
            buckets: self.query_metrics_buckets(filter)?,
        })
    }

    fn query_metrics_summary(
        &self,
        filter: &JobsMetricsFilter,
    ) -> Result<Vec<JobsMetricsSummaryGroup>, SqliteJobsStoreError> {
        let (from_sql, where_sql, params) =
            metrics_jobs_where_clause(filter, Some("j.updated_at_nanos"))?;
        let (key_sql, label_sql, _) = workbench_group_sql(filter.group_by);
        let sql = format!(
            "SELECT {key_sql} AS key, {label_sql} AS label, j.state, COUNT(*) AS count, \
            SUM(CASE \
            WHEN j.state IN ('pending', 'retry') THEN 1 \
            ELSE 0 END) AS queued, SUM(CASE \
            WHEN j.state = 'active' THEN 1 \
            ELSE 0 END) AS running, SUM(CASE \
            WHEN j.state = 'failed' THEN 1 \
            ELSE 0 END) AS failed, SUM(CASE \
            WHEN j.state = 'dead' THEN 1 \
            ELSE 0 END) AS dead, SUM(CASE \
            WHEN j.state = 'active' \
            AND j.runtime_ms >= 60000 THEN 1 \
            ELSE 0 END) AS slow, MIN(j.created_at) AS oldest_created_at, \
            MAX(j.updated_at) AS latest_updated_at {from_sql}{where_sql} \
            GROUP BY key, j.state \
            ORDER BY count DESC, key ASC"
        );
        let connection = self
            .connection
            .lock()
            .map_err(|_| SqliteJobsStoreError::Poisoned)?;
        let mut groups = BTreeMap::<String, JobsMetricsSummaryGroup>::new();
        {
            let mut statement = connection.prepare(&sql)?;
            let rows = statement.query_map(params_from_iter(params.iter()), |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, i64>(3)?,
                    row.get::<_, Option<i64>>(4)?,
                    row.get::<_, Option<i64>>(5)?,
                    row.get::<_, Option<i64>>(6)?,
                    row.get::<_, Option<i64>>(7)?,
                    row.get::<_, Option<i64>>(8)?,
                    row.get::<_, Option<String>>(9)?,
                    row.get::<_, Option<String>>(10)?,
                ))
            })?;
            for row in rows {
                let (
                    key,
                    label,
                    state,
                    count,
                    queued,
                    running,
                    failed,
                    dead,
                    slow,
                    oldest_created,
                    latest_updated,
                ) = row?;
                let count = i64_to_u64(count).unwrap_or(0);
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
        }

        for group in groups.values_mut() {
            let failures = group
                .failed
                .unwrap_or(0)
                .saturating_add(group.dead.unwrap_or(0));
            group.failure_rate = (group.total > 0).then(|| failures as f64 / group.total as f64);
            group.runtime = query_group_latency(
                &connection,
                filter,
                &group.key,
                "j.runtime_ms",
                "j.updated_at_nanos",
            )?;
            group.queue_wait = query_group_latency(
                &connection,
                filter,
                &group.key,
                "((j.started_at_nanos - j.created_at_nanos) / 1000000)",
                "j.started_at_nanos",
            )?;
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

    fn query_metrics_buckets(
        &self,
        filter: &JobsMetricsFilter,
    ) -> Result<Vec<JobsMetricsBucket>, SqliteJobsStoreError> {
        let since_nanos = timestamp_nanos(filter.since);
        let until_nanos = timestamp_nanos(filter.until);
        let mut buckets = BTreeMap::<i64, BTreeMap<String, JobsMetricsBucketGroup>>::new();
        let connection = self
            .connection
            .lock()
            .map_err(|_| SqliteJobsStoreError::Poisoned)?;
        collect_event_counts(&connection, filter, &mut buckets)?;
        collect_latency_buckets(
            &connection,
            filter,
            &mut buckets,
            "runtime",
            "j.runtime_ms",
            "COALESCE(j.completed_at_nanos, j.updated_at_nanos)",
        )?;
        collect_latency_buckets(
            &connection,
            filter,
            &mut buckets,
            "queueWait",
            "((j.started_at_nanos - j.created_at_nanos) / 1000000)",
            "j.started_at_nanos",
        )?;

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

    /// List non-terminal jobs whose business deadline is at or before `now`.
    pub fn telemetry_snapshot(
        &self,
        now_nanos: i64,
        now: OffsetDateTime,
    ) -> Result<crate::telemetry::JobsTelemetrySnapshot, SqliteJobsStoreError> {
        let connection = self
            .connection
            .lock()
            .map_err(|_| SqliteJobsStoreError::Poisoned)?;
        let (ready, oldest_anchor): (i64, Option<i64>) = connection.query_row(
            "SELECT COUNT(*), MIN(queue_age_anchor_nanos) FROM jobs_projection \
            WHERE state = 'pending' \
            AND queue_age_anchor_nanos IS NOT NULL \
            AND queue_age_anchor_nanos <= ?1 \
            AND (deadline_nanos IS NULL OR deadline_nanos > ?1)",
            rusqlite::params![now_nanos],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        let waiting_retry: i64 = connection.query_row(
            "SELECT COUNT(*) FROM jobs_projection WHERE state = 'retry'",
            [],
            |row| row.get(0),
        )?;
        let dead: i64 = connection.query_row(
            "SELECT COUNT(*) FROM jobs_projection WHERE state = 'dead'",
            [],
            |row| row.get(0),
        )?;
        let oldest_ready_age_seconds = oldest_anchor
            .map(|anchor| ((now_nanos - anchor).max(0) as f64) / 1_000_000_000.0)
            .unwrap_or(0.0);
        let worker_registrations = self
            .list_fresh_workers(now, crate::worker_presence::WORKER_PRESENCE_FRESH_FOR)?
            .len() as u64;
        Ok(crate::telemetry::JobsTelemetrySnapshot {
            ready: ready.max(0) as u64,
            oldest_ready_age_seconds,
            waiting_retry: waiting_retry.max(0) as u64,
            dead: dead.max(0) as u64,
            worker_registrations,
        })
    }
}

fn metrics_jobs_where_clause(
    filter: &JobsMetricsFilter,
    time_column: Option<&str>,
) -> Result<(String, String, Vec<SqlValue>), SqliteJobsStoreError> {
    let mut clauses = Vec::new();
    let mut params = Vec::new();
    let from_sql = "FROM jobs_projection j \
        LEFT JOIN jobs_metadata_projection m ON m.service = j.service \
        AND m.job_type = j.job_type \
        AND m.id = j.id LEFT \
        JOIN jobs_lineage_projection l ON l.service = j.service \
        AND l.job_type = j.job_type \
        AND l.id = j.id"
        .to_string();

    if let Some(service) = &filter.service {
        clauses.push("j.service = ?".to_string());
        params.push(SqlValue::Text(service.clone()));
    }
    if let Some(job_type) = &filter.job_type {
        clauses.push("j.job_type = ?".to_string());
        params.push(SqlValue::Text(job_type.clone()));
    }
    if let Some(states) = &filter.states {
        if states.is_empty() {
            clauses.push("1 = 0".to_string());
        } else {
            clauses.push(format!(
                "j.state IN ({})",
                vec!["?"; states.len()].join(", ")
            ));
            params.extend(
                states
                    .iter()
                    .map(|state| SqlValue::Text(job_state_token(*state).to_string())),
            );
        }
    }
    if let Some(queue_key) = &filter.queue_key {
        clauses.push("COALESCE(m.concurrency_key, 'unkeyed') = ?".to_string());
        params.push(SqlValue::Text(queue_key.clone()));
    }
    if let Some(trigger) = &filter.trigger {
        clauses.push("COALESCE(l.trigger_kind, 'unknown') = ?".to_string());
        params.push(SqlValue::Text(trigger.clone()));
    }
    if let Some(time_column) = time_column {
        clauses.push(format!("{time_column} >= ? AND {time_column} < ?"));
        params.push(SqlValue::Integer(timestamp_nanos(filter.since)));
        params.push(SqlValue::Integer(timestamp_nanos(filter.until)));
    }

    let where_sql = if clauses.is_empty() {
        String::new()
    } else {
        format!(" WHERE {}", clauses.join(" AND "))
    };
    Ok((from_sql, where_sql, params))
}

fn query_group_latency(
    connection: &Connection,
    filter: &JobsMetricsFilter,
    group_key: &str,
    value_sql: &str,
    time_column: &str,
) -> Result<JobsMetricsLatency, SqliteJobsStoreError> {
    let (from_sql, mut where_sql, mut params) =
        metrics_jobs_where_clause(filter, Some(time_column))?;
    let (key_sql, _, _) = workbench_group_sql(filter.group_by);
    if where_sql.is_empty() {
        where_sql = format!(" WHERE {key_sql} = ? AND {value_sql} IS NOT NULL");
    } else {
        where_sql.push_str(&format!(" AND {key_sql} = ? AND {value_sql} IS NOT NULL"));
    }
    params.push(SqlValue::Text(group_key.to_string()));
    let sql = format!("SELECT {value_sql} {from_sql}{where_sql} ORDER BY {value_sql} ASC");
    let mut statement = connection.prepare(&sql)?;
    let rows = statement.query_map(params_from_iter(params.iter()), |row| row.get::<_, i64>(0))?;
    let mut values = Vec::new();
    for row in rows {
        if let Some(value) = i64_to_u64(row?) {
            values.push(value);
        }
    }
    Ok(latency_stats(values))
}

fn collect_event_counts(
    connection: &Connection,
    filter: &JobsMetricsFilter,
    buckets: &mut BTreeMap<i64, BTreeMap<String, JobsMetricsBucketGroup>>,
) -> Result<(), SqliteJobsStoreError> {
    let (from_sql, where_sql, params) = metrics_jobs_where_clause(filter, None)?;
    let (key_sql, label_sql, _) = workbench_group_sql(filter.group_by);
    let time_bucket_sql = bucket_sql(
        "e.timestamp_nanos",
        timestamp_nanos(filter.since),
        filter.step_nanos,
    );
    let event_from_sql = from_sql.replacen(
        "FROM jobs_projection j",
        "FROM jobs_events_projection e \
        JOIN jobs_projection j ON j.service = e.service \
        AND j.job_type = e.job_type \
        AND j.id = e.id",
        1,
    );
    let mut clauses = Vec::new();
    if !where_sql.is_empty() {
        clauses.push(where_sql.trim_start_matches(" WHERE ").to_string());
    }
    clauses.push("e.timestamp_nanos >= ?".to_string());
    clauses.push("e.timestamp_nanos < ?".to_string());
    let mut params = params;
    params.push(SqlValue::Integer(timestamp_nanos(filter.since)));
    params.push(SqlValue::Integer(timestamp_nanos(filter.until)));
    let sql = format!(
        "SELECT {time_bucket_sql} AS bucket, {key_sql} AS key, {label_sql} AS \
        label, e.event_type, COUNT(*) {event_from_sql} \
        WHERE {} GROUP BY bucket, key, e.event_type",
        clauses.join(" AND ")
    );
    let mut statement = connection.prepare(&sql)?;
    let rows = statement.query_map(params_from_iter(params.iter()), |row| {
        Ok((
            row.get::<_, i64>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, String>(2)?,
            row.get::<_, String>(3)?,
            row.get::<_, i64>(4)?,
        ))
    })?;
    for row in rows {
        let (bucket, key, label, event_type, count) = row?;
        let count = i64_to_u64(count).unwrap_or(0);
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

fn collect_latency_buckets(
    connection: &Connection,
    filter: &JobsMetricsFilter,
    buckets: &mut BTreeMap<i64, BTreeMap<String, JobsMetricsBucketGroup>>,
    target: &str,
    value_sql: &str,
    time_column: &str,
) -> Result<(), SqliteJobsStoreError> {
    let (from_sql, mut where_sql, params) = metrics_jobs_where_clause(filter, Some(time_column))?;
    let (key_sql, label_sql, _) = workbench_group_sql(filter.group_by);
    if where_sql.is_empty() {
        where_sql = format!(" WHERE {value_sql} IS NOT NULL");
    } else {
        where_sql.push_str(&format!(" AND {value_sql} IS NOT NULL"));
    }
    let sql = format!(
        "SELECT {} AS bucket, {key_sql} AS key, {label_sql} AS label, {value_sql} \
        {from_sql}{where_sql} ORDER BY bucket ASC, key ASC, {value_sql} ASC",
        bucket_sql(
            time_column,
            timestamp_nanos(filter.since),
            filter.step_nanos
        )
    );
    let mut statement = connection.prepare(&sql)?;
    let rows = statement.query_map(params_from_iter(params.iter()), |row| {
        Ok((
            row.get::<_, i64>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, String>(2)?,
            row.get::<_, i64>(3)?,
        ))
    })?;
    let mut values = BTreeMap::<(i64, String), Vec<u64>>::new();
    let mut labels = BTreeMap::<(i64, String), String>::new();
    for row in rows {
        let (bucket, key, label, value) = row?;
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

fn bucket_sql(column: &str, since_nanos: i64, step_nanos: i64) -> String {
    format!("((({column} - {since_nanos}) / {step_nanos}) * {step_nanos} + {since_nanos})")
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
