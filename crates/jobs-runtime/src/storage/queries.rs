//! Job lookup, workbench query, and worker presence reads for [`SqliteJobsStore`].

use rusqlite::{params, params_from_iter, types::Value as SqlValue, Connection, OptionalExtension};
use time::OffsetDateTime;
use trellis_rs::jobs::types::{Job, JobState};

use crate::worker_presence::WorkerPresenceRecord;

use super::projector::*;
use super::*;

impl SqliteJobsStore {
    pub fn get_job(
        &self,
        service: &str,
        job_type: &str,
        id: &str,
    ) -> Result<Option<Job>, SqliteJobsStoreError> {
        let connection = self
            .connection
            .lock()
            .map_err(|_| SqliteJobsStoreError::Poisoned)?;
        get_job_from_connection(&connection, service, job_type, id)
    }

    pub fn get_job_lineage_by_global_id(
        &self,
        id: &str,
    ) -> Result<JobLineageProjection, SqliteJobsStoreError> {
        let Some(job) = self.get_job_by_global_id(id)? else {
            return Ok(JobLineageProjection::default());
        };
        Ok(JobLineageProjection {
            trigger: job.trigger,
            lineage: job.lineage,
        })
    }

    /// Merge one sparse metadata patch into a projected job metadata row.
    pub fn get_job_metadata(
        &self,
        service: &str,
        job_type: &str,
        id: &str,
    ) -> Result<Option<JobProjectionMetadata>, SqliteJobsStoreError> {
        let connection = self
            .connection
            .lock()
            .map_err(|_| SqliteJobsStoreError::Poisoned)?;
        get_job_metadata_from_connection(&connection, service, job_type, id)
    }

    /// Fetch a job by the globally addressable admin id.
    pub fn get_job_by_global_id(&self, id: &str) -> Result<Option<Job>, SqliteJobsStoreError> {
        let connection = self
            .connection
            .lock()
            .map_err(|_| SqliteJobsStoreError::Poisoned)?;
        get_job_by_global_id_from_connection(&connection, id)
    }

    /// Append one lifecycle event row to a job evidence timeline.
    pub fn list_current_waits(
        &self,
        id: &str,
    ) -> Result<Vec<JobWaitProjection>, SqliteJobsStoreError> {
        let connection = self
            .connection
            .lock()
            .map_err(|_| SqliteJobsStoreError::Poisoned)?;
        list_current_waits_on_connection(&connection, id)
    }

    /// Fetch one current active wait by globally addressable job id and wait id.
    pub fn get_current_wait(
        &self,
        id: &str,
        wait_id: &str,
    ) -> Result<Option<JobWaitProjection>, SqliteJobsStoreError> {
        let connection = self
            .connection
            .lock()
            .map_err(|_| SqliteJobsStoreError::Poisoned)?;
        Ok(connection
            .query_row(
                r#"
                SELECT service, job_type, id, wait_edge_json
                FROM jobs_wait_projection
                WHERE id = ?1 AND wait_id = ?2
                "#,
                params![id, wait_id],
                wait_projection_from_row,
            )
            .optional()?)
    }

    /// Fetch one projected error aggregate by fingerprint.
    pub fn get_error_projection(
        &self,
        fingerprint: &str,
    ) -> Result<Option<JobErrorProjection>, SqliteJobsStoreError> {
        let connection = self
            .connection
            .lock()
            .map_err(|_| SqliteJobsStoreError::Poisoned)?;
        Ok(connection
            .query_row(
                r#"
                SELECT fingerprint, message, first_seen, last_seen, occurrence_count,
                       sample_service, sample_job_type, sample_state
                FROM jobs_error_projection
                WHERE fingerprint = ?1
                "#,
                params![fingerprint],
                error_projection_from_row,
            )
            .optional()?)
    }

    /// List timeline events for one globally addressable job id.
    pub fn list_timeline_events(
        &self,
        id: &str,
        limit: u64,
    ) -> Result<Vec<JobTimelineEvent>, SqliteJobsStoreError> {
        let connection = self
            .connection
            .lock()
            .map_err(|_| SqliteJobsStoreError::Poisoned)?;
        let mut statement = connection.prepare(
            r#"
            SELECT sequence, event_type, state, previous_state, timestamp, tries, message,
                   error_message, progress_json, logs_json, worker_instance_id, raw_event_json,
                   projected, reason
            FROM jobs_events_projection
            WHERE id = ?1
            ORDER BY timestamp_nanos ASC, sequence ASC
            LIMIT ?2
            "#,
        )?;
        let rows = statement.query_map(params![id, sql_u64(limit)], timeline_event_from_row)?;
        rows.collect::<Result<Vec<_>, _>>()
            .map_err(SqliteJobsStoreError::from)
    }

    /// List a small set of jobs related by trace id, lineage, operation, or queue key.
    pub fn list_related_jobs(
        &self,
        job: &Job,
        limit: u64,
    ) -> Result<Vec<JobsWorkbenchEntry>, SqliteJobsStoreError> {
        let metadata = self.get_job_metadata(&job.service, &job.job_type, &job.id)?;
        let queue_key = metadata
            .as_ref()
            .and_then(|metadata| metadata.concurrency.as_ref())
            .map(|concurrency| concurrency.key.clone());
        let lineage = self.get_job_lineage_by_global_id(&job.id)?;
        let mut clauses = Vec::new();
        let mut match_arms = Vec::new();
        let mut query_params = vec![SqlValue::Text(job.id.clone())];
        let wait_target_job_ids = self
            .list_current_waits(&job.id)?
            .into_iter()
            .filter_map(|wait| match wait.wait_edge.target.kind {
                JobWaitTargetKind::Job => wait.wait_edge.target.id,
                JobWaitTargetKind::Operation | JobWaitTargetKind::External => None,
            })
            .collect::<Vec<_>>();
        if !wait_target_job_ids.is_empty() {
            let placeholders = wait_target_job_ids
                .iter()
                .map(|id| {
                    query_params.push(SqlValue::Text(id.clone()));
                    format!("?{}", query_params.len())
                })
                .collect::<Vec<_>>()
                .join(", ");
            let clause = format!("j.id IN ({placeholders})");
            match_arms.push(format!("WHEN {clause} THEN 'wait'"));
            clauses.push(clause);
        }
        query_params.push(SqlValue::Text(job.id.clone()));
        let reverse_wait_clause = format!(
            "EXISTS (SELECT 1 FROM jobs_wait_projection w \
            WHERE w.id = j.id AND w.target_kind = 'job' \
            AND w.target_id = ?{})",
            query_params.len()
        );
        match_arms.push(format!("WHEN {reverse_wait_clause} THEN 'wait'"));
        clauses.push(reverse_wait_clause);
        if !job.context.trace_id.is_empty() {
            query_params.push(SqlValue::Text(job.context.trace_id.clone()));
            let clause = format!("COALESCE(l.trace_id, j.trace_id) = ?{}", query_params.len());
            match_arms.push(format!("WHEN {clause} THEN 'trace'"));
            clauses.push(clause);
        }
        if let Some(parent_job_id) = lineage
            .lineage
            .as_ref()
            .and_then(|lineage| lineage.parent_job_id.clone())
        {
            query_params.push(SqlValue::Text(parent_job_id));
            let clause = format!(
                "(l.parent_job_id = ?{} OR j.id = ?{})",
                query_params.len(),
                query_params.len()
            );
            match_arms.push(format!("WHEN {clause} THEN 'parent'"));
            clauses.push(clause);
        }
        if let Some(root_job_id) = lineage
            .lineage
            .as_ref()
            .and_then(|lineage| lineage.root_job_id.clone())
        {
            query_params.push(SqlValue::Text(root_job_id));
            let clause = format!(
                "(l.root_job_id = ?{} OR j.id = ?{})",
                query_params.len(),
                query_params.len()
            );
            match_arms.push(format!("WHEN {clause} THEN 'root'"));
            clauses.push(clause);
        }
        if let Some(operation_id) = lineage
            .lineage
            .as_ref()
            .and_then(|lineage| lineage.operation_id.clone())
        {
            query_params.push(SqlValue::Text(operation_id));
            let clause = format!("l.operation_id = ?{}", query_params.len());
            match_arms.push(format!("WHEN {clause} THEN 'operation'"));
            clauses.push(clause);
        }
        if let Some(queue_key) = queue_key {
            query_params.push(SqlValue::Text(queue_key));
            let clause = format!("m.concurrency_key = ?{}", query_params.len());
            match_arms.push(format!("WHEN {clause} THEN 'concurrency'"));
            clauses.push(clause);
        }
        if clauses.is_empty() {
            return Ok(Vec::new());
        }
        query_params.push(sql_u64(limit));
        let limit_param = query_params.len();
        let sql = format!(
            "SELECT j.job_json, j.runtime_ms, j.queue_age_anchor_nanos, \
                m.concurrency_key, {RUNTIME_BAND_SQL}, j.last_error_fingerprint, CASE \
                {} \
                ELSE NULL END AS matched_by \
                FROM jobs_projection j \
                LEFT JOIN jobs_metadata_projection m ON m.service = j.service \
                AND m.job_type = j.job_type \
                AND m.id = j.id LEFT \
                JOIN jobs_lineage_projection l ON l.service = j.service \
                AND l.job_type = j.job_type \
                AND l.id = j.id WHERE j.id <> ?1 \
                AND ({}) ORDER BY j.updated_at_nanos DESC, j.service ASC, j.job_type \
                ASC, j.id ASC \
                LIMIT ?{limit_param}",
            match_arms.join(" "),
            clauses.join(" OR ")
        );
        let connection = self
            .connection
            .lock()
            .map_err(|_| SqliteJobsStoreError::Poisoned)?;
        let mut statement = connection.prepare(&sql)?;
        let rows = statement.query_map(params_from_iter(query_params.iter()), |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, Option<i64>>(1)?,
                row.get::<_, Option<i64>>(2)?,
                row.get::<_, Option<String>>(3)?,
                row.get::<_, Option<String>>(4)?,
                row.get::<_, Option<String>>(5)?,
                row.get::<_, Option<String>>(6)?,
            ))
        })?;
        let mut entries = Vec::new();
        for row in rows {
            let (
                job_json,
                runtime_ms,
                queue_age_anchor_nanos,
                queue_key,
                runtime_band,
                last_error_fingerprint,
                matched_by,
            ) = row?;
            entries.push(JobsWorkbenchEntry {
                job: decode_job_json(&job_json)?,
                runtime_ms,
                queue_age_anchor_nanos,
                queue_key,
                runtime_band,
                last_error_fingerprint,
                matched_by,
                waiting_on: Vec::new(),
            });
        }
        attach_waits_to_entries(&connection, &mut entries)?;
        Ok(entries)
    }

    /// List projected jobs with stable offset pagination.
    pub fn list_jobs(&self, filter: &ListJobsFilter) -> Result<JobsPage, SqliteJobsStoreError> {
        let (mut where_sql, mut query_params) = list_jobs_where_clause(filter);
        let connection = self
            .connection
            .lock()
            .map_err(|_| SqliteJobsStoreError::Poisoned)?;

        let count_sql = format!("SELECT COUNT(*) FROM jobs_projection{where_sql}");
        let count =
            connection.query_row(&count_sql, params_from_iter(query_params.iter()), |row| {
                row.get::<_, i64>(0)
            })?;
        let count = u64::try_from(count).unwrap_or(0);

        if let Some((updated_at, service, job_type, id)) = &filter.after {
            let predicate = "(updated_at_nanos < ? \
                OR (updated_at_nanos = ? \
                AND (service > ? OR (service = ? \
                AND (job_type > ? OR (job_type = ? \
                AND id > ?))))))";
            where_sql = if where_sql.is_empty() {
                format!(" WHERE {predicate}")
            } else {
                format!("{where_sql} AND {predicate}")
            };
            query_params.extend([
                SqlValue::Integer(*updated_at),
                SqlValue::Integer(*updated_at),
                SqlValue::Text(service.clone()),
                SqlValue::Text(service.clone()),
                SqlValue::Text(job_type.clone()),
                SqlValue::Text(job_type.clone()),
                SqlValue::Text(id.clone()),
            ]);
        }
        query_params.push(sql_u64(filter.limit.saturating_add(1)));
        let list_sql = format!(
            "SELECT job_json FROM jobs_projection{where_sql} \
                ORDER BY updated_at_nanos DESC, service ASC, job_type ASC, id ASC \
                LIMIT ?"
        );
        let mut statement = connection.prepare(&list_sql)?;
        let rows = statement.query_map(params_from_iter(query_params.iter()), |row| {
            row.get::<_, String>(0)
        })?;
        let mut jobs = Vec::new();
        for row in rows {
            jobs.push(decode_job_json(&row?)?);
        }

        let next_after = (jobs.len() > filter.limit as usize).then(|| {
            jobs.pop();
            let job = jobs.last().expect("non-empty full page");
            (
                timestamp_str_nanos(&job.updated_at),
                job.service.clone(),
                job.job_type.clone(),
                job.id.clone(),
            )
        });

        Ok(JobsPage {
            jobs,
            count,
            limit: filter.limit,
            next_after,
        })
    }

    /// Query projected jobs for the Jobs workbench.
    pub fn query_jobs(
        &self,
        filter: &JobsWorkbenchFilter,
    ) -> Result<JobsWorkbenchPage, SqliteJobsStoreError> {
        let (from_sql, mut where_sql, mut query_params) = workbench_from_where_clause(filter)?;
        let connection = self
            .connection
            .lock()
            .map_err(|_| SqliteJobsStoreError::Poisoned)?;

        let count_sql = format!("SELECT COUNT(*) {from_sql}{where_sql}");
        let count =
            connection.query_row(&count_sql, params_from_iter(query_params.iter()), |row| {
                row.get::<_, i64>(0)
            })?;
        let count = u64::try_from(count).unwrap_or(0);
        let stats = query_workbench_stats(&connection, &from_sql, &where_sql, &query_params)?;

        if let Some((primary, updated_at, service, job_type, id)) = &filter.after {
            let (predicate, mut cursor_params) = workbench_after_predicate(
                filter.sort,
                *primary,
                *updated_at,
                service,
                job_type,
                id,
            );
            where_sql = if where_sql.is_empty() {
                format!(" WHERE {predicate}")
            } else {
                format!("{where_sql} AND {predicate}")
            };
            query_params.append(&mut cursor_params);
        }
        query_params.push(sql_u64(filter.limit.saturating_add(1)));
        let list_sql = format!(
            "SELECT j.job_json, j.runtime_ms, j.queue_age_anchor_nanos, \
                m.concurrency_key, {RUNTIME_BAND_SQL}, j.last_error_fingerprint \
                {from_sql}{where_sql} \
                ORDER BY {} LIMIT ?",
            workbench_order_sql(filter.sort)
        );
        let mut statement = connection.prepare(&list_sql)?;
        let rows = statement.query_map(params_from_iter(query_params.iter()), |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, Option<i64>>(1)?,
                row.get::<_, Option<i64>>(2)?,
                row.get::<_, Option<String>>(3)?,
                row.get::<_, Option<String>>(4)?,
                row.get::<_, Option<String>>(5)?,
            ))
        })?;
        let mut entries = Vec::new();
        for row in rows {
            let (
                job_json,
                runtime_ms,
                queue_age_anchor_nanos,
                queue_key,
                runtime_band,
                last_error_fingerprint,
            ) = row?;
            entries.push(JobsWorkbenchEntry {
                job: decode_job_json(&job_json)?,
                runtime_ms,
                queue_age_anchor_nanos,
                queue_key,
                runtime_band,
                last_error_fingerprint,
                matched_by: None,
                waiting_on: Vec::new(),
            });
        }
        attach_waits_to_entries(&connection, &mut entries)?;

        let next_after = (entries.len() > filter.limit as usize).then(|| {
            entries.pop();
            workbench_cursor(entries.last().expect("non-empty full page"), filter.sort)
        });

        Ok(JobsWorkbenchPage {
            entries,
            count,
            limit: filter.limit,
            next_after,
            stats,
        })
    }

    /// Query grouped projected jobs for the Jobs workbench.
    pub fn query_job_groups(
        &self,
        filter: &JobsWorkbenchFilter,
    ) -> Result<Vec<JobsWorkbenchGroup>, SqliteJobsStoreError> {
        let Some(group_by) = filter.group_by else {
            return Ok(Vec::new());
        };
        let (from_sql, where_sql, query_params) = workbench_from_where_clause(filter)?;
        let (key_sql, label_sql, state_sql) = workbench_group_sql(group_by);
        let order_sql = match filter.sort.field {
            JobsWorkbenchSortField::Depth => "depth DESC, key ASC",
            JobsWorkbenchSortField::FailureRate => "failure_rate DESC, key ASC",
            _ => "count DESC, key ASC",
        };
        let sql = format!(
            "SELECT {key_sql} AS key, {label_sql} AS label, COUNT(*) AS count, \
                SUM(CASE \
                WHEN j.state IN ('pending', 'retry') THEN 1 \
                ELSE 0 END) AS depth, CAST(SUM(CASE \
                WHEN j.state IN ('failed', 'dead') THEN 1 \
                ELSE 0 END) AS REAL) / COUNT(*) AS failure_rate, MAX(j.updated_at) AS \
                latest_updated_at, MIN(j.created_at) AS oldest_created_at, {state_sql} \
                AS state {from_sql}{where_sql} \
                GROUP BY key ORDER BY {order_sql}"
        );
        let connection = self
            .connection
            .lock()
            .map_err(|_| SqliteJobsStoreError::Poisoned)?;
        let mut statement = connection.prepare(&sql)?;
        let rows = statement.query_map(params_from_iter(query_params.iter()), |row| {
            Ok(JobsWorkbenchGroup {
                key: row.get(0)?,
                label: row.get(1)?,
                count: row.get::<_, i64>(2).ok().and_then(i64_to_u64).unwrap_or(0),
                depth: row.get::<_, Option<i64>>(3)?.and_then(i64_to_u64),
                failure_rate: row.get(4)?,
                latest_updated_at: row.get(5)?,
                oldest_created_at: row.get(6)?,
                state: row.get(7)?,
            })
        })?;

        rows.collect::<Result<Vec<_>, _>>()
            .map_err(SqliteJobsStoreError::from)
    }

    /// Query grouped current summaries and time buckets for the Jobs metrics dashboard.
    pub fn scan_expired_jobs(&self, now: &str) -> Result<Vec<Job>, SqliteJobsStoreError> {
        let now_nanos = timestamp_str_nanos(now);
        let connection = self
            .connection
            .lock()
            .map_err(|_| SqliteJobsStoreError::Poisoned)?;
        let mut statement = connection.prepare(
            r#"
            SELECT job_json FROM jobs_projection
            WHERE state IN ('pending', 'retry', 'active')
              AND deadline_nanos IS NOT NULL
              AND deadline_nanos <= ?1
            ORDER BY deadline_nanos ASC, service ASC, job_type ASC, id ASC
            "#,
        )?;
        let rows = statement.query_map(params![now_nanos], |row| row.get::<_, String>(0))?;
        let mut jobs = Vec::new();
        for row in rows {
            jobs.push(decode_job_json(&row?)?);
        }
        Ok(jobs)
    }

    /// Fetch projection-backed keyed-concurrency state for one service/job-type/key.
    pub fn get_projected_key(
        &self,
        service: &str,
        job_type: &str,
        key: &str,
    ) -> Result<Option<ProjectedJobKey>, SqliteJobsStoreError> {
        let connection = self
            .connection
            .lock()
            .map_err(|_| SqliteJobsStoreError::Poisoned)?;
        let mut statement = connection.prepare(
            r#"
            SELECT j.job_json, m.concurrency_key_hash, m.concurrency_instance_id,
                   m.concurrency_heartbeat_at, m.concurrency_lease_expires_at,
                   m.concurrency_stale_takeover_count, m.queue_policy_reason,
                   m.updated_at_nanos
            FROM jobs_metadata_projection m
            JOIN jobs_projection j
              ON j.service = m.service AND j.job_type = m.job_type AND j.id = m.id
            WHERE m.service = ?1 AND m.job_type = ?2 AND m.concurrency_key = ?3
            ORDER BY j.updated_at_nanos DESC, j.id ASC
            "#,
        )?;
        let rows = statement.query_map(params![service, job_type, key], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, Option<String>>(1)?,
                row.get::<_, Option<String>>(2)?,
                row.get::<_, Option<String>>(3)?,
                row.get::<_, Option<String>>(4)?,
                row.get::<_, Option<i64>>(5)?,
                row.get::<_, Option<String>>(6)?,
                row.get::<_, Option<i64>>(7)?,
            ))
        })?;

        let mut key_hash = None;
        let mut active = Vec::new();
        let mut queued = Vec::new();
        let mut stale_takeover_count = 0;
        let mut latest_policy_reason = None;
        let mut latest_policy_reason_nanos = i64::MIN;

        for row in rows {
            let (
                job_json,
                row_key_hash,
                instance_id,
                heartbeat_at,
                lease_expires_at,
                row_stale_takeover_count,
                policy_reason,
                metadata_updated_at_nanos,
            ) = row?;
            let job = decode_job_json(&job_json)?;
            if key_hash.is_none() {
                key_hash = row_key_hash;
            }
            if let Some(count) = row_stale_takeover_count.and_then(i64_to_u64) {
                stale_takeover_count = stale_takeover_count.max(count);
            }
            if let Some(reason) = policy_reason {
                let updated_at_nanos = metadata_updated_at_nanos.unwrap_or(i64::MIN);
                if latest_policy_reason.is_none() || updated_at_nanos >= latest_policy_reason_nanos
                {
                    latest_policy_reason = Some(reason);
                    latest_policy_reason_nanos = updated_at_nanos;
                }
            }
            match job.state {
                JobState::Active => active.push(ProjectedJobKeyActive {
                    job_id: job.id,
                    instance_id,
                    started_at: job.started_at,
                    heartbeat_at,
                    lease_expires_at,
                }),
                JobState::Pending | JobState::Retry => queued.push(ProjectedJobKeyQueued {
                    job_id: job.id,
                    created_at: job.created_at,
                }),
                _ => {}
            }
        }

        let Some(key_hash) = key_hash else {
            return Ok(None);
        };

        active.sort_by(|left, right| left.job_id.cmp(&right.job_id));
        queued.sort_by(|left, right| {
            left.created_at
                .cmp(&right.created_at)
                .then_with(|| left.job_id.cmp(&right.job_id))
        });

        Ok(Some(ProjectedJobKey {
            service: service.to_string(),
            job_type: job_type.to_string(),
            key: key.to_string(),
            key_hash,
            active,
            queued,
            stale_takeover_count,
            latest_policy_reason,
        }))
    }

    /// Upsert one worker-presence projection row.
    pub fn upsert_worker_presence(
        &self,
        worker: &WorkerPresenceRecord,
    ) -> Result<(), SqliteJobsStoreError> {
        let record_json =
            serde_json::to_string(worker).map_err(|error| SqliteJobsStoreError::EncodeJson {
                model: "worker presence",
                details: error.to_string(),
            })?;
        let connection = self
            .connection
            .lock()
            .map_err(|_| SqliteJobsStoreError::Poisoned)?;
        connection.execute(
            r#"
            INSERT INTO worker_presence_projection
                (service, job_type, instance_id, concurrency, version, heartbeat_at, record_json)
            VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
            ON CONFLICT(service, job_type, instance_id) DO UPDATE SET
                concurrency = excluded.concurrency,
                version = excluded.version,
                heartbeat_at = excluded.heartbeat_at,
                record_json = excluded.record_json
            "#,
            params![
                worker.service,
                worker.job_type,
                worker.instance_id,
                worker.concurrency,
                worker.version,
                worker.heartbeat_at,
                record_json
            ],
        )?;
        Ok(())
    }

    /// Fetch one worker-presence projection row by its fully-qualified key.
    pub fn get_worker_presence(
        &self,
        service: &str,
        job_type: &str,
        instance_id: &str,
    ) -> Result<Option<WorkerPresenceRecord>, SqliteJobsStoreError> {
        let connection = self
            .connection
            .lock()
            .map_err(|_| SqliteJobsStoreError::Poisoned)?;
        connection
            .query_row(
                "SELECT record_json FROM worker_presence_projection \
                WHERE service = ?1 AND job_type = ?2 \
                AND instance_id = ?3",
                params![service, job_type, instance_id],
                |row| row.get::<_, String>(0),
            )
            .optional()?
            .map(|json| {
                serde_json::from_str::<WorkerPresenceRecord>(&json).map_err(|error| {
                    SqliteJobsStoreError::DecodeJson {
                        model: "worker presence",
                        details: error.to_string(),
                    }
                })
            })
            .transpose()
    }

    /// Remove up to `batch` settled jobs last changed before `cutoff`, with
    /// their timeline, metadata, lineage, waits and search entries, and drop
    /// error groups and worker registrations last seen before it.
    ///
    pub fn list_fresh_workers(
        &self,
        now: OffsetDateTime,
        fresh_for: Duration,
    ) -> Result<Vec<WorkerPresenceRecord>, SqliteJobsStoreError> {
        let threshold = now - fresh_for;
        let connection = self
            .connection
            .lock()
            .map_err(|_| SqliteJobsStoreError::Poisoned)?;
        let mut statement = connection.prepare(
            "SELECT record_json FROM worker_presence_projection \
            ORDER BY service ASC, job_type ASC, instance_id ASC",
        )?;
        let rows = statement.query_map([], |row| row.get::<_, String>(0))?;
        let mut workers = Vec::new();
        for row in rows {
            let worker = serde_json::from_str::<WorkerPresenceRecord>(&row?).map_err(|error| {
                SqliteJobsStoreError::DecodeJson {
                    model: "worker presence",
                    details: error.to_string(),
                }
            })?;
            if parse_timestamp(&worker.heartbeat_at) >= threshold {
                workers.push(worker);
            }
        }
        Ok(workers)
    }
}

fn workbench_from_where_clause(
    filter: &JobsWorkbenchFilter,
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
    if let Some(since) = filter.since {
        clauses.push("j.updated_at_nanos >= ?".to_string());
        params.push(SqlValue::Integer(timestamp_nanos(since)));
    }
    if let Some(search) = sanitize_fts_query(filter.search.as_deref())? {
        clauses.push(
            "j.rowid IN (SELECT rowid FROM jobs_search_fts WHERE jobs_search_fts MATCH ?)"
                .to_string(),
        );
        params.push(SqlValue::Text(search));
    }
    if let Some(queue_key) = &filter.queue_key {
        clauses.push("COALESCE(m.concurrency_key, 'unkeyed') = ?".to_string());
        params.push(SqlValue::Text(queue_key.clone()));
    }
    if let Some(runtime_band) = &filter.runtime_band {
        clauses.push(format!("{RUNTIME_BAND_SQL} = ?"));
        params.push(SqlValue::Text(runtime_band.clone()));
    }
    if let Some(trigger) = &filter.trigger {
        clauses.push("COALESCE(l.trigger_kind, 'unknown') = ?".to_string());
        params.push(SqlValue::Text(trigger.clone()));
    }

    let where_sql = if clauses.is_empty() {
        String::new()
    } else {
        format!(" WHERE {}", clauses.join(" AND "))
    };
    Ok((from_sql, where_sql, params))
}

fn sanitize_fts_query(value: Option<&str>) -> Result<Option<String>, SqliteJobsStoreError> {
    let Some(value) = value else {
        return Ok(None);
    };
    let value = value.trim();
    if value.is_empty() {
        return Ok(None);
    }
    if value.chars().count() > MAX_FTS_SEARCH_CHARS {
        return Err(SqliteJobsStoreError::Validation {
            field: "search",
            details: format!("must be at most {MAX_FTS_SEARCH_CHARS} characters"),
        });
    }
    let terms = value
        .split_whitespace()
        .filter_map(|term| {
            let term = term.replace('"', "");
            (!term.is_empty()).then(|| format!("\"{term}\""))
        })
        .collect::<Vec<_>>();
    if terms.is_empty() {
        Ok(None)
    } else {
        Ok(Some(terms.join(" AND ")))
    }
}

fn workbench_order_sql(sort: JobsWorkbenchSort) -> &'static str {
    match (sort.field, sort.descending) {
        (JobsWorkbenchSortField::QueueAge, false) => {
            "CASE WHEN j.state IN ('pending', 'retry') THEN j.created_at_nanos END ASC, \
            j.updated_at_nanos DESC, j.service ASC, j.job_type ASC, j.id ASC"
        }
        (JobsWorkbenchSortField::QueueAge, true) => {
            "CASE WHEN j.state IN ('pending', 'retry') THEN j.created_at_nanos END \
                DESC, j.updated_at_nanos DESC, j.service ASC, j.job_type ASC, j.id ASC"
        }
        (JobsWorkbenchSortField::Runtime, false) => {
            "j.runtime_ms ASC, j.updated_at_nanos DESC, j.service ASC, j.job_type ASC, j.id ASC"
        }
        (JobsWorkbenchSortField::Runtime, true) => {
            "j.runtime_ms DESC, j.updated_at_nanos DESC, j.service ASC, j.job_type ASC, j.id ASC"
        }
        (JobsWorkbenchSortField::Retries, false) => {
            "json_extract(j.job_json, '$.tries') ASC, j.updated_at_nanos DESC, \
            j.service ASC, j.job_type ASC, j.id ASC"
        }
        (JobsWorkbenchSortField::Retries, true) => {
            "json_extract(j.job_json, '$.tries') DESC, j.updated_at_nanos DESC, \
            j.service ASC, j.job_type ASC, j.id ASC"
        }
        (_, false) => "j.updated_at_nanos ASC, j.service ASC, j.job_type ASC, j.id ASC",
        (_, true) => "j.updated_at_nanos DESC, j.service ASC, j.job_type ASC, j.id ASC",
    }
}

fn workbench_cursor(
    entry: &JobsWorkbenchEntry,
    sort: JobsWorkbenchSort,
) -> (Option<i64>, i64, String, String, String) {
    let updated_at = timestamp_str_nanos(&entry.job.updated_at);
    let primary = match sort.field {
        JobsWorkbenchSortField::QueueAge => entry.queue_age_anchor_nanos,
        JobsWorkbenchSortField::Runtime => entry.runtime_ms,
        JobsWorkbenchSortField::Retries => Some(i64::try_from(entry.job.tries).unwrap_or(i64::MAX)),
        _ => Some(updated_at),
    };
    (
        primary,
        updated_at,
        entry.job.service.clone(),
        entry.job.job_type.clone(),
        entry.job.id.clone(),
    )
}

fn workbench_after_predicate(
    sort: JobsWorkbenchSort,
    primary: Option<i64>,
    updated_at: i64,
    service: &str,
    job_type: &str,
    id: &str,
) -> (String, Vec<SqlValue>) {
    let field = match sort.field {
        JobsWorkbenchSortField::QueueAge => {
            "CASE WHEN j.state IN ('pending', 'retry') THEN j.created_at_nanos END"
        }
        JobsWorkbenchSortField::Runtime => "j.runtime_ms",
        JobsWorkbenchSortField::Retries => "json_extract(j.job_json, '$.tries')",
        _ => "j.updated_at_nanos",
    };
    let tie = "(j.updated_at_nanos < ? \
        OR (j.updated_at_nanos = ? \
        AND (j.service > ? OR (j.service = ? \
        AND (j.job_type > ? \
        OR (j.job_type = ? AND j.id > ?))))))";
    let mut params = Vec::new();
    let predicate = match (primary, sort.descending) {
        (Some(primary), false) => {
            params.extend([SqlValue::Integer(primary), SqlValue::Integer(primary)]);
            format!("({field} > ? OR ({field} = ? AND {tie}))")
        }
        (Some(primary), true) => {
            params.extend([SqlValue::Integer(primary), SqlValue::Integer(primary)]);
            format!("({field} < ? OR {field} IS NULL OR ({field} = ? AND {tie}))")
        }
        (None, false) => format!("({field} IS NOT NULL OR ({field} IS NULL AND {tie}))"),
        (None, true) => format!("({field} IS NULL AND {tie})"),
    };
    params.extend([
        SqlValue::Integer(updated_at),
        SqlValue::Integer(updated_at),
        SqlValue::Text(service.to_owned()),
        SqlValue::Text(service.to_owned()),
        SqlValue::Text(job_type.to_owned()),
        SqlValue::Text(job_type.to_owned()),
        SqlValue::Text(id.to_owned()),
    ]);
    (predicate, params)
}

pub(super) fn workbench_group_sql(
    group_by: JobsWorkbenchGroupBy,
) -> (&'static str, &'static str, &'static str) {
    match group_by {
        JobsWorkbenchGroupBy::Service => ("j.service", "j.service", "NULL"),
        JobsWorkbenchGroupBy::Type => ("j.job_type", "j.job_type", "NULL"),
        JobsWorkbenchGroupBy::State => ("j.state", "j.state", "j.state"),
        JobsWorkbenchGroupBy::QueueKey => (
            "COALESCE(m.concurrency_key, 'unkeyed')",
            "COALESCE(m.concurrency_key, 'unkeyed')",
            "NULL",
        ),
        JobsWorkbenchGroupBy::RuntimeBand => (RUNTIME_BAND_SQL, RUNTIME_BAND_SQL, "NULL"),
        JobsWorkbenchGroupBy::Trigger => (
            "COALESCE(l.trigger_kind, 'unknown')",
            "COALESCE(l.trigger_kind, 'unknown')",
            "NULL",
        ),
    }
}

fn query_workbench_stats(
    connection: &Connection,
    from_sql: &str,
    where_sql: &str,
    query_params: &[SqlValue],
) -> Result<JobsWorkbenchStats, SqliteJobsStoreError> {
    let sql = format!("SELECT j.state, COUNT(*) {from_sql}{where_sql} GROUP BY j.state");
    let mut statement = connection.prepare(&sql)?;
    let rows = statement.query_map(params_from_iter(query_params.iter()), |row| {
        Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
    })?;
    let mut stats = JobsWorkbenchStats::default();
    for row in rows {
        let (state, count) = row?;
        let count = i64_to_u64(count).unwrap_or(0);
        stats.total = stats.total.saturating_add(count);
        stats.by_state.insert(state.clone(), count);
        match state.as_str() {
            "pending" | "retry" => stats.queued = Some(stats.queued.unwrap_or(0) + count),
            "active" => stats.running = Some(stats.running.unwrap_or(0) + count),
            "failed" => stats.failed = Some(stats.failed.unwrap_or(0) + count),
            "dead" => stats.dead = Some(stats.dead.unwrap_or(0) + count),
            _ => {}
        }
    }
    let slow_sql = format!(
        "SELECT COUNT(*) {from_sql}{where_sql} AND j.state = 'active' AND j.runtime_ms >= 60000"
    );
    let slow_sql = if where_sql.is_empty() {
        slow_sql.replace(" AND j.state", " WHERE j.state")
    } else {
        slow_sql
    };
    let slow = connection.query_row(&slow_sql, params_from_iter(query_params.iter()), |row| {
        row.get::<_, i64>(0)
    })?;
    stats.slow = i64_to_u64(slow).filter(|count| *count > 0);
    Ok(stats)
}

fn list_jobs_where_clause(filter: &ListJobsFilter) -> (String, Vec<SqlValue>) {
    let mut clauses = Vec::new();
    let mut params = Vec::new();

    if let Some(service) = &filter.service {
        clauses.push("service = ?".to_string());
        params.push(SqlValue::Text(service.clone()));
    }
    if let Some(job_type) = &filter.job_type {
        clauses.push("job_type = ?".to_string());
        params.push(SqlValue::Text(job_type.clone()));
    }
    if let Some(states) = &filter.states {
        if states.is_empty() {
            clauses.push("1 = 0".to_string());
        } else {
            let placeholders = vec!["?"; states.len()].join(", ");
            clauses.push(format!("state IN ({placeholders})"));
            params.extend(
                states
                    .iter()
                    .map(|state| SqlValue::Text(job_state_token(*state).to_string())),
            );
        }
    }
    if let Some(since) = filter.since {
        clauses.push("updated_at_nanos >= ?".to_string());
        params.push(SqlValue::Integer(timestamp_nanos(since)));
    }

    if clauses.is_empty() {
        (String::new(), params)
    } else {
        (format!(" WHERE {}", clauses.join(" AND ")), params)
    }
}
