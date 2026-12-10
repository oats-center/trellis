//! Job lookup, workbench query, and worker presence reads for [`JobsStore`].

use sqlx::{Postgres, QueryBuilder, Row};
use time::OffsetDateTime;
use trellis_rs::jobs::types::{Job, JobState};

use crate::worker_presence::WorkerPresenceRecord;

use super::projector::*;
use super::*;

impl JobsStore {
    /// Fetches one projected job by `(service, job_type, id)`.
    pub async fn get_job(
        &self,
        service: &str,
        job_type: &str,
        id: &str,
    ) -> Result<Option<Job>, JobsStoreError> {
        let row = sqlx::query_scalar!(
            r#"
            SELECT job_json
            FROM trellis_jobs.jobs_projection
            WHERE tenant_id = $1 AND service = $2 AND job_type = $3 AND id = $4
            "#,
            &self.tenant_id,
            service,
            job_type,
            id,
        )
        .fetch_optional(&self.pool)
        .await?;
        row.map(decode_job_value).transpose()
    }

    /// Fetches projected trigger and lineage metadata by globally addressable job ID.
    pub async fn get_job_lineage_by_global_id(
        &self,
        id: &str,
    ) -> Result<JobLineageProjection, JobsStoreError> {
        let Some(job) = self.get_job_by_global_id(id).await? else {
            return Ok(JobLineageProjection::default());
        };
        Ok(JobLineageProjection {
            trigger: job.trigger,
            lineage: job.lineage,
        })
    }

    /// Fetches projected current-run enqueue and first-start timestamps by
    /// globally addressable job ID (#271).
    pub async fn get_job_run_timestamps_by_global_id(
        &self,
        id: &str,
    ) -> Result<Option<JobRunTimestamps>, JobsStoreError> {
        let row = sqlx::query!(
            r#"
            SELECT current_run_enqueued_at, current_run_started_at
            FROM trellis_jobs.jobs_projection
            WHERE tenant_id = $1 AND id = $2
            "#,
            &self.tenant_id,
            id,
        )
        .fetch_optional(&self.pool)
        .await?;
        Ok(row.map(|r| JobRunTimestamps {
            current_run_enqueued_at: r.current_run_enqueued_at,
            current_run_started_at: r.current_run_started_at,
        }))
    }

    /// Fetches projected admin metadata for one job.
    pub async fn get_job_metadata(
        &self,
        service: &str,
        job_type: &str,
        id: &str,
    ) -> Result<Option<JobProjectionMetadata>, JobsStoreError> {
        let mut conn = self.pool.acquire().await?;
        super::projector::get_job_metadata_from_tx(
            &mut conn,
            &self.tenant_id,
            service,
            job_type,
            id,
        )
        .await
    }

    /// Fetches a job by its globally addressable admin ID within this tenant.
    pub async fn get_job_by_global_id(&self, id: &str) -> Result<Option<Job>, JobsStoreError> {
        let row = sqlx::query_scalar!(
            r#"
            SELECT job_json
            FROM trellis_jobs.jobs_projection
            WHERE tenant_id = $1 AND id = $2
            "#,
            &self.tenant_id,
            id,
        )
        .fetch_optional(&self.pool)
        .await?;
        row.map(decode_job_value).transpose()
    }

    /// Lists all active wait edges for one globally addressable job ID.
    pub async fn list_current_waits(
        &self,
        id: &str,
    ) -> Result<Vec<JobWaitProjection>, JobsStoreError> {
        list_current_waits_on_pool(&self.pool, &self.tenant_id, id).await
    }

    /// Fetches one current active wait by globally addressable job ID and wait ID.
    pub async fn get_current_wait(
        &self,
        id: &str,
        wait_id: &str,
    ) -> Result<Option<JobWaitProjection>, JobsStoreError> {
        let row = sqlx::query!(
            r#"
            SELECT service, job_type, id, wait_edge_json
            FROM trellis_jobs.jobs_wait_projection
            WHERE tenant_id = $1 AND id = $2 AND wait_id = $3
            "#,
            &self.tenant_id,
            id,
            wait_id,
        )
        .fetch_optional(&self.pool)
        .await?;

        let Some(row) = row else {
            return Ok(None);
        };
        let wait_edge = serde_json::from_value(row.wait_edge_json).map_err(|error| {
            JobsStoreError::DecodeJson {
                model: "job wait edge",
                details: error.to_string(),
            }
        })?;
        Ok(Some(JobWaitProjection {
            service: row.service,
            job_type: row.job_type,
            job_id: row.id,
            wait_edge,
        }))
    }

    /// Fetches one projected error aggregate by fingerprint.
    pub async fn get_error_projection(
        &self,
        fingerprint: &str,
    ) -> Result<Option<JobErrorProjection>, JobsStoreError> {
        let row = sqlx::query!(
            r#"
            SELECT fingerprint, message, first_seen, last_seen, occurrence_count,
                   sample_service, sample_job_type, sample_state
            FROM trellis_jobs.jobs_error_projection
            WHERE tenant_id = $1 AND fingerprint = $2
            "#,
            &self.tenant_id,
            fingerprint,
        )
        .fetch_optional(&self.pool)
        .await?;

        Ok(row.map(|r| JobErrorProjection {
            fingerprint: r.fingerprint,
            message: r.message,
            first_seen: r.first_seen,
            last_seen: r.last_seen,
            occurrence_count: i64_to_u64(r.occurrence_count).unwrap_or(0),
            sample_service: r.sample_service,
            sample_job_type: r.sample_job_type,
            sample_state: r.sample_state,
        }))
    }

    /// Lists timeline events for one globally addressable job ID.
    pub async fn list_timeline_events(
        &self,
        id: &str,
        limit: u64,
    ) -> Result<Vec<JobTimelineEvent>, JobsStoreError> {
        let limit_i64 = u64_to_i64(limit);
        let rows = sqlx::query!(
            r#"
            SELECT sequence, event_type, state, previous_state, timestamp, tries, message,
                   error_message, progress_json, logs_json, worker_instance_id, raw_event_json,
                   projected, reason
            FROM trellis_jobs.jobs_events_projection
            WHERE tenant_id = $1 AND id = $2
            ORDER BY timestamp_nanos ASC, sequence ASC
            LIMIT $3
            "#,
            &self.tenant_id,
            id,
            limit_i64,
        )
        .fetch_all(&self.pool)
        .await?;

        Ok(rows
            .into_iter()
            .map(|r| JobTimelineEvent {
                sequence: i64_to_u64(r.sequence).unwrap_or(0),
                event_type: r.event_type,
                state: r.state,
                previous_state: r.previous_state,
                timestamp: r.timestamp,
                tries: i64_to_u64(r.tries).unwrap_or(0),
                message: r.message,
                error_message: r.error_message,
                progress_json: r.progress_json.map(|v| v.to_string()),
                logs_json: r.logs_json.map(|v| v.to_string()),
                worker_instance_id: r.worker_instance_id,
                raw_event_json: r.raw_event_json,
                projected: r.projected,
                reason: r.reason,
            })
            .collect())
    }

    /// Lists a small set of jobs related by wait edges, trace ID, lineage, operation, or queue key.
    pub async fn list_related_jobs(
        &self,
        job: &Job,
        limit: u64,
    ) -> Result<Vec<JobsWorkbenchEntry>, JobsStoreError> {
        let metadata = self
            .get_job_metadata(&job.service, &job.job_type, &job.id)
            .await?;
        let queue_key = metadata
            .as_ref()
            .and_then(|metadata| metadata.concurrency.as_ref())
            .map(|concurrency| concurrency.key.clone());
        let lineage = self.get_job_lineage_by_global_id(&job.id).await?;
        let wait_target_job_ids = self
            .list_current_waits(&job.id)
            .await?
            .into_iter()
            .filter_map(|wait| match wait.wait_edge.target.kind {
                JobWaitTargetKind::Job => wait.wait_edge.target.id,
                JobWaitTargetKind::Operation | JobWaitTargetKind::External => None,
            })
            .collect::<Vec<_>>();
        let trace_id = (!job.context.trace_id.is_empty()).then(|| job.context.trace_id.clone());
        let parent_job_id = lineage
            .lineage
            .as_ref()
            .and_then(|l| l.parent_job_id.clone());
        let root_job_id = lineage.lineage.as_ref().and_then(|l| l.root_job_id.clone());
        let operation_id = lineage
            .lineage
            .as_ref()
            .and_then(|l| l.operation_id.clone());

        let mut qb = QueryBuilder::<Postgres>::new(
            "SELECT j.job_json, j.runtime_ms, j.queue_age_anchor_nanos, \
             j.concurrency_key, ",
        );
        qb.push(RUNTIME_BAND_SQL);
        qb.push(" AS runtime_band, j.last_error_fingerprint, CASE ");

        if !wait_target_job_ids.is_empty() {
            qb.push("WHEN j.id = ANY(")
                .push_bind(&wait_target_job_ids)
                .push(") THEN 'wait' ");
        }
        qb.push(
            "WHEN EXISTS (SELECT 1 FROM trellis_jobs.jobs_wait_projection w \
             WHERE w.tenant_id = j.tenant_id AND w.id = j.id \
             AND w.target_kind = 'job' AND w.target_id = ",
        )
        .push_bind(&job.id)
        .push(") THEN 'wait' ");

        if let Some(ref tid) = trace_id {
            qb.push("WHEN j.trace_id = ")
                .push_bind(tid)
                .push(" THEN 'trace' ");
        }
        if let Some(ref pid) = parent_job_id {
            qb.push("WHEN (j.parent_job_id = ")
                .push_bind(pid)
                .push(" OR j.id = ")
                .push_bind(pid)
                .push(") THEN 'parent' ");
        }
        if let Some(ref rid) = root_job_id {
            qb.push("WHEN (j.root_job_id = ")
                .push_bind(rid)
                .push(" OR j.id = ")
                .push_bind(rid)
                .push(") THEN 'root' ");
        }
        if let Some(ref oid) = operation_id {
            qb.push("WHEN j.operation_id = ")
                .push_bind(oid)
                .push(" THEN 'operation' ");
        }
        if let Some(ref qk) = queue_key {
            qb.push("WHEN j.concurrency_key = ")
                .push_bind(qk)
                .push(" THEN 'concurrency' ");
        }

        qb.push(
            "ELSE NULL::text END AS matched_by \
             FROM trellis_jobs.jobs_projection j \
             WHERE j.tenant_id = ",
        )
        .push_bind(&self.tenant_id)
        .push(" AND j.id <> ")
        .push_bind(&job.id)
        .push(" AND (");

        let mut first = true;
        if !wait_target_job_ids.is_empty() {
            qb.push("j.id = ANY(")
                .push_bind(&wait_target_job_ids)
                .push(")");
            first = false;
        }
        if !first {
            qb.push(" OR ");
        }
        qb.push(
            "EXISTS (SELECT 1 FROM trellis_jobs.jobs_wait_projection w \
             WHERE w.tenant_id = j.tenant_id AND w.id = j.id \
             AND w.target_kind = 'job' AND w.target_id = ",
        )
        .push_bind(&job.id)
        .push(")");

        if let Some(ref tid) = trace_id {
            qb.push(" OR j.trace_id = ").push_bind(tid);
        }
        if let Some(ref pid) = parent_job_id {
            qb.push(" OR (j.parent_job_id = ")
                .push_bind(pid)
                .push(" OR j.id = ")
                .push_bind(pid)
                .push(")");
        }
        if let Some(ref rid) = root_job_id {
            qb.push(" OR (j.root_job_id = ")
                .push_bind(rid)
                .push(" OR j.id = ")
                .push_bind(rid)
                .push(")");
        }
        if let Some(ref oid) = operation_id {
            qb.push(" OR j.operation_id = ").push_bind(oid);
        }
        if let Some(ref qk) = queue_key {
            qb.push(" OR j.concurrency_key = ").push_bind(qk);
        }

        qb.push(
            ") ORDER BY j.updated_at_nanos DESC, j.service ASC, j.job_type ASC, j.id ASC LIMIT ",
        )
        .push_bind(u64_to_i64(limit));

        let rows = qb.build().fetch_all(&self.pool).await?;
        let mut entries = Vec::with_capacity(rows.len());
        for row in rows {
            let job_json: serde_json::Value = row.try_get(0)?;
            entries.push(JobsWorkbenchEntry {
                job: decode_job_value(job_json)?,
                runtime_ms: row.try_get(1)?,
                queue_age_anchor_nanos: row.try_get(2)?,
                queue_key: row.try_get(3)?,
                runtime_band: row.try_get(4)?,
                last_error_fingerprint: row.try_get(5)?,
                matched_by: row.try_get(6)?,
                waiting_on: Vec::new(),
            });
        }
        attach_waits_to_entries(&self.pool, &self.tenant_id, &mut entries).await?;
        Ok(entries)
    }

    /// Lists projected jobs with stable keyset pagination.
    pub async fn list_jobs(&self, filter: &ListJobsFilter) -> Result<JobsPage, JobsStoreError> {
        let mut count_qb = QueryBuilder::<Postgres>::new(
            "SELECT COUNT(*) FROM trellis_jobs.jobs_projection WHERE tenant_id = ",
        );
        count_qb.push_bind(&self.tenant_id);
        push_list_jobs_filters(&mut count_qb, filter);
        let count_i64: i64 = count_qb.build_query_scalar().fetch_one(&self.pool).await?;
        let count = u64::try_from(count_i64).unwrap_or(0);

        let mut list_qb = QueryBuilder::<Postgres>::new(
            "SELECT job_json FROM trellis_jobs.jobs_projection WHERE tenant_id = ",
        );
        list_qb.push_bind(&self.tenant_id);
        push_list_jobs_filters(&mut list_qb, filter);
        if let Some((updated_at, service, job_type, id)) = &filter.after {
            list_qb
                .push(" AND (updated_at_nanos < ")
                .push_bind(*updated_at)
                .push(" OR (updated_at_nanos = ")
                .push_bind(*updated_at)
                .push(" AND (service > ")
                .push_bind(service)
                .push(" OR (service = ")
                .push_bind(service)
                .push(" AND (job_type > ")
                .push_bind(job_type)
                .push(" OR (job_type = ")
                .push_bind(job_type)
                .push(" AND id > ")
                .push_bind(id)
                .push("))))))");
        }
        list_qb
            .push(" ORDER BY updated_at_nanos DESC, service ASC, job_type ASC, id ASC LIMIT ")
            .push_bind(u64_to_i64(filter.limit.saturating_add(1)));

        let rows: Vec<serde_json::Value> =
            list_qb.build_query_scalar().fetch_all(&self.pool).await?;
        let mut jobs = Vec::with_capacity(rows.len());
        for value in rows {
            jobs.push(decode_job_value(value)?);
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

    /// Queries projected jobs for the Jobs workbench.
    pub async fn query_jobs(
        &self,
        filter: &JobsWorkbenchFilter,
    ) -> Result<JobsWorkbenchPage, JobsStoreError> {
        let search = sanitize_fts_query(filter.search.as_deref())?;

        let mut count_qb = QueryBuilder::<Postgres>::new("SELECT COUNT(*) ");
        push_workbench_from_where(&mut count_qb, &self.tenant_id, filter, search.as_deref());
        let count_i64: i64 = count_qb.build_query_scalar().fetch_one(&self.pool).await?;
        let count = u64::try_from(count_i64).unwrap_or(0);

        let stats =
            query_workbench_stats(&self.pool, &self.tenant_id, filter, search.as_deref()).await?;

        let mut list_qb = QueryBuilder::<Postgres>::new(
            "SELECT j.job_json, j.runtime_ms, j.queue_age_anchor_nanos, \
             j.concurrency_key, ",
        );
        list_qb.push(RUNTIME_BAND_SQL);
        list_qb.push(" AS runtime_band, j.last_error_fingerprint ");
        push_workbench_from_where(&mut list_qb, &self.tenant_id, filter, search.as_deref());

        if let Some((primary, updated_at, service, job_type, id)) = &filter.after {
            list_qb.push(" AND ");
            push_workbench_after_predicate(
                &mut list_qb,
                filter.sort,
                *primary,
                *updated_at,
                service,
                job_type,
                id,
            );
        }
        list_qb
            .push(" ORDER BY ")
            .push(workbench_order_sql(filter.sort))
            .push(" LIMIT ")
            .push_bind(u64_to_i64(filter.limit.saturating_add(1)));

        let rows = list_qb.build().fetch_all(&self.pool).await?;
        let mut entries = Vec::with_capacity(rows.len());
        for row in rows {
            let job_json: serde_json::Value = row.try_get(0)?;
            entries.push(JobsWorkbenchEntry {
                job: decode_job_value(job_json)?,
                runtime_ms: row.try_get(1)?,
                queue_age_anchor_nanos: row.try_get(2)?,
                queue_key: row.try_get(3)?,
                runtime_band: row.try_get(4)?,
                last_error_fingerprint: row.try_get(5)?,
                matched_by: None,
                waiting_on: Vec::new(),
            });
        }
        attach_waits_to_entries(&self.pool, &self.tenant_id, &mut entries).await?;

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

    /// Queries grouped projected jobs for the Jobs workbench.
    pub async fn query_job_groups(
        &self,
        filter: &JobsWorkbenchFilter,
    ) -> Result<Vec<JobsWorkbenchGroup>, JobsStoreError> {
        let Some(group_by) = filter.group_by else {
            return Ok(Vec::new());
        };
        let search = sanitize_fts_query(filter.search.as_deref())?;
        let (key_sql, label_sql, state_sql) = workbench_group_sql(group_by);
        let order_sql = match filter.sort.field {
            JobsWorkbenchSortField::Depth => "depth DESC, key ASC",
            JobsWorkbenchSortField::FailureRate => "failure_rate DESC, key ASC",
            _ => "count DESC, key ASC",
        };

        let mut qb = QueryBuilder::<Postgres>::new("SELECT ");
        qb.push(key_sql)
            .push(" AS key, ")
            .push(label_sql)
            .push(
                " AS label, COUNT(*) AS count, \
                 SUM(CASE WHEN j.state IN ('pending', 'retry') THEN 1 ELSE 0 END)::bigint AS depth, \
                 SUM(CASE WHEN j.state IN ('failed', 'dead') THEN 1 ELSE 0 END)::double precision \
                     / COUNT(*)::double precision AS failure_rate, \
                 MAX(j.updated_at) AS latest_updated_at, \
                 MIN(j.created_at) AS oldest_created_at, ",
            )
            .push(state_sql)
            .push(" AS state ");
        push_workbench_from_where(&mut qb, &self.tenant_id, filter, search.as_deref());
        qb.push(" GROUP BY 1, 2, 8 ORDER BY ").push(order_sql);

        let rows = qb.build().fetch_all(&self.pool).await?;
        let mut groups = Vec::with_capacity(rows.len());
        for row in rows {
            let count_i64: i64 = row.try_get(2)?;
            let depth_opt: Option<i64> = row.try_get(3)?;
            groups.push(JobsWorkbenchGroup {
                key: row.try_get(0)?,
                label: row.try_get(1)?,
                count: i64_to_u64(count_i64).unwrap_or(0),
                depth: depth_opt.and_then(i64_to_u64),
                failure_rate: row.try_get(4)?,
                latest_updated_at: row.try_get(5)?,
                oldest_created_at: row.try_get(6)?,
                state: row.try_get(7)?,
            });
        }
        Ok(groups)
    }

    /// Lists non-terminal jobs whose business deadline is at or before `now`.
    pub async fn scan_expired_jobs(&self, now: &str) -> Result<Vec<Job>, JobsStoreError> {
        let now_nanos = timestamp_str_nanos(now);
        let rows = sqlx::query_scalar!(
            r#"
            SELECT job_json
            FROM trellis_jobs.jobs_projection
            WHERE tenant_id = $1
              AND state IN ('pending', 'retry', 'active')
              AND deadline_nanos IS NOT NULL
              AND deadline_nanos <= $2
            ORDER BY deadline_nanos ASC, service ASC, job_type ASC, id ASC
            "#,
            &self.tenant_id,
            now_nanos,
        )
        .fetch_all(&self.pool)
        .await?;

        let mut jobs = Vec::with_capacity(rows.len());
        for value in rows {
            jobs.push(decode_job_value(value)?);
        }
        Ok(jobs)
    }

    /// Fetches projection-backed keyed-concurrency state for one `(service, job_type, key)`.
    pub async fn get_projected_key(
        &self,
        service: &str,
        job_type: &str,
        key: &str,
    ) -> Result<Option<ProjectedJobKey>, JobsStoreError> {
        let rows = sqlx::query!(
            r#"
            SELECT job_json, concurrency_key_hash, concurrency_instance_id,
                   concurrency_heartbeat_at, concurrency_lease_expires_at,
                   concurrency_stale_takeover_count, queue_policy_reason,
                   updated_at_nanos
            FROM trellis_jobs.jobs_projection
            WHERE tenant_id = $1
              AND service = $2
              AND job_type = $3
              AND concurrency_key = $4
            ORDER BY updated_at_nanos DESC, id ASC
            "#,
            &self.tenant_id,
            service,
            job_type,
            key,
        )
        .fetch_all(&self.pool)
        .await?;

        let mut key_hash = None;
        let mut active = Vec::new();
        let mut queued = Vec::new();
        let mut stale_takeover_count = 0;
        let mut latest_policy_reason = None;
        let mut latest_policy_reason_nanos = i64::MIN;

        for row in rows {
            let job = decode_job_value(row.job_json)?;
            if key_hash.is_none() {
                key_hash = row.concurrency_key_hash;
            }
            if let Some(count) = row.concurrency_stale_takeover_count.and_then(i64_to_u64) {
                stale_takeover_count = stale_takeover_count.max(count);
            }
            if let Some(reason) = row.queue_policy_reason {
                let updated_at_nanos = row.updated_at_nanos;
                if latest_policy_reason.is_none() || updated_at_nanos >= latest_policy_reason_nanos
                {
                    latest_policy_reason = Some(reason);
                    latest_policy_reason_nanos = updated_at_nanos;
                }
            }
            match job.state {
                JobState::Active => active.push(ProjectedJobKeyActive {
                    job_id: job.id,
                    instance_id: row.concurrency_instance_id,
                    started_at: job.started_at,
                    heartbeat_at: row.concurrency_heartbeat_at,
                    lease_expires_at: row.concurrency_lease_expires_at,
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

    /// Upserts one worker-presence projection row.
    pub async fn upsert_worker_presence(
        &self,
        worker: &WorkerPresenceRecord,
    ) -> Result<(), JobsStoreError> {
        let record_json =
            serde_json::to_value(worker).map_err(|error| JobsStoreError::EncodeJson {
                model: "worker presence",
                details: error.to_string(),
            })?;
        let concurrency = worker.concurrency.map(i64::from);
        sqlx::query!(
            r#"
            INSERT INTO trellis_jobs.worker_presence_projection
                (tenant_id, service, job_type, instance_id, concurrency, version, heartbeat_at, record_json)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
            ON CONFLICT (tenant_id, service, job_type, instance_id) DO UPDATE SET
                concurrency = EXCLUDED.concurrency,
                version = EXCLUDED.version,
                heartbeat_at = EXCLUDED.heartbeat_at,
                record_json = EXCLUDED.record_json
            "#,
            &self.tenant_id,
            &worker.service,
            &worker.job_type,
            &worker.instance_id,
            concurrency,
            worker.version.as_deref(),
            &worker.heartbeat_at,
            &record_json,
        )
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Fetches one worker-presence projection row by its fully-qualified key.
    pub async fn get_worker_presence(
        &self,
        service: &str,
        job_type: &str,
        instance_id: &str,
    ) -> Result<Option<WorkerPresenceRecord>, JobsStoreError> {
        let row = sqlx::query_scalar!(
            r#"
            SELECT record_json
            FROM trellis_jobs.worker_presence_projection
            WHERE tenant_id = $1 AND service = $2 AND job_type = $3 AND instance_id = $4
            "#,
            &self.tenant_id,
            service,
            job_type,
            instance_id,
        )
        .fetch_optional(&self.pool)
        .await?;

        row.map(|value| {
            serde_json::from_value::<WorkerPresenceRecord>(value).map_err(|error| {
                JobsStoreError::DecodeJson {
                    model: "worker presence",
                    details: error.to_string(),
                }
            })
        })
        .transpose()
    }

    /// Lists worker registrations with a heartbeat within `fresh_for` of `now`.
    pub async fn list_fresh_workers(
        &self,
        now: OffsetDateTime,
        fresh_for: Duration,
    ) -> Result<Vec<WorkerPresenceRecord>, JobsStoreError> {
        let threshold = now - fresh_for;
        let rows = sqlx::query_scalar!(
            r#"
            SELECT record_json
            FROM trellis_jobs.worker_presence_projection
            WHERE tenant_id = $1
            ORDER BY service ASC, job_type ASC, instance_id ASC
            "#,
            &self.tenant_id,
        )
        .fetch_all(&self.pool)
        .await?;

        let mut workers = Vec::new();
        for value in rows {
            let worker =
                serde_json::from_value::<WorkerPresenceRecord>(value).map_err(|error| {
                    JobsStoreError::DecodeJson {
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

fn push_list_jobs_filters(qb: &mut QueryBuilder<Postgres>, filter: &ListJobsFilter) {
    if let Some(service) = &filter.service {
        qb.push(" AND service = ").push_bind(service);
    }
    if let Some(job_type) = &filter.job_type {
        qb.push(" AND job_type = ").push_bind(job_type);
    }
    if let Some(states) = &filter.states {
        if states.is_empty() {
            qb.push(" AND FALSE");
        } else {
            let tokens: Vec<&'static str> = states.iter().map(|s| job_state_token(*s)).collect();
            qb.push(" AND state = ANY(").push_bind(tokens).push(")");
        }
    }
    if let Some(since) = filter.since {
        qb.push(" AND updated_at_nanos >= ")
            .push_bind(timestamp_nanos(since));
    }
}

fn push_workbench_from_where(
    qb: &mut QueryBuilder<Postgres>,
    tenant_id: &str,
    filter: &JobsWorkbenchFilter,
    search: Option<&str>,
) {
    qb.push("FROM trellis_jobs.jobs_projection j WHERE j.tenant_id = ")
        .push_bind(tenant_id);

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
    if let Some(since) = filter.since {
        qb.push(" AND j.updated_at_nanos >= ")
            .push_bind(timestamp_nanos(since));
    }
    if let Some(search) = search {
        qb.push(" AND j.search_tsv @@ websearch_to_tsquery('simple', ")
            .push_bind(search)
            .push(")");
    }
    if let Some(queue_key) = &filter.queue_key {
        qb.push(" AND COALESCE(j.concurrency_key, 'unkeyed') = ")
            .push_bind(queue_key);
    }
    if let Some(runtime_band) = &filter.runtime_band {
        qb.push(" AND ")
            .push(RUNTIME_BAND_SQL)
            .push(" = ")
            .push_bind(runtime_band);
    }
    if let Some(trigger) = &filter.trigger {
        qb.push(" AND COALESCE(j.trigger_kind, 'unknown') = ")
            .push_bind(trigger);
    }
}

fn sanitize_fts_query(value: Option<&str>) -> Result<Option<String>, JobsStoreError> {
    let Some(value) = value else {
        return Ok(None);
    };
    let value = value.trim();
    if value.is_empty() {
        return Ok(None);
    }
    if value.chars().count() > MAX_FTS_SEARCH_CHARS {
        return Err(JobsStoreError::Validation {
            field: "search",
            details: format!("must be at most {MAX_FTS_SEARCH_CHARS} characters"),
        });
    }
    let cleaned = value.replace('"', " ");
    let terms: Vec<&str> = cleaned.split_whitespace().collect();
    if terms.is_empty() {
        Ok(None)
    } else {
        Ok(Some(terms.join(" ")))
    }
}

fn workbench_order_sql(sort: JobsWorkbenchSort) -> &'static str {
    match (sort.field, sort.descending) {
        (JobsWorkbenchSortField::QueueAge, false) => {
            "CASE WHEN j.state IN ('pending', 'retry') THEN j.created_at_nanos END ASC NULLS FIRST, \
             j.updated_at_nanos DESC, j.service ASC, j.job_type ASC, j.id ASC"
        }
        (JobsWorkbenchSortField::QueueAge, true) => {
            "CASE WHEN j.state IN ('pending', 'retry') THEN j.created_at_nanos END DESC NULLS LAST, \
             j.updated_at_nanos DESC, j.service ASC, j.job_type ASC, j.id ASC"
        }
        (JobsWorkbenchSortField::Runtime, false) => {
            "j.runtime_ms ASC NULLS FIRST, j.updated_at_nanos DESC, j.service ASC, j.job_type ASC, j.id ASC"
        }
        (JobsWorkbenchSortField::Runtime, true) => {
            "j.runtime_ms DESC NULLS LAST, j.updated_at_nanos DESC, j.service ASC, j.job_type ASC, j.id ASC"
        }
        (JobsWorkbenchSortField::Retries, false) => {
            "COALESCE((j.job_json->>'tries')::bigint, 0) ASC, j.updated_at_nanos DESC, \
             j.service ASC, j.job_type ASC, j.id ASC"
        }
        (JobsWorkbenchSortField::Retries, true) => {
            "COALESCE((j.job_json->>'tries')::bigint, 0) DESC, j.updated_at_nanos DESC, \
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
        JobsWorkbenchSortField::Retries => Some(u64_to_i64(entry.job.tries)),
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

fn push_workbench_after_predicate(
    qb: &mut QueryBuilder<Postgres>,
    sort: JobsWorkbenchSort,
    primary: Option<i64>,
    updated_at: i64,
    service: &str,
    job_type: &str,
    id: &str,
) {
    let field = match sort.field {
        JobsWorkbenchSortField::QueueAge => {
            "CASE WHEN j.state IN ('pending', 'retry') THEN j.created_at_nanos END"
        }
        JobsWorkbenchSortField::Runtime => "j.runtime_ms",
        JobsWorkbenchSortField::Retries => "COALESCE((j.job_json->>'tries')::bigint, 0)",
        _ => "j.updated_at_nanos",
    };

    let push_tie = |qb: &mut QueryBuilder<Postgres>| {
        qb.push("(j.updated_at_nanos < ")
            .push_bind(updated_at)
            .push(" OR (j.updated_at_nanos = ")
            .push_bind(updated_at)
            .push(" AND (j.service > ")
            .push_bind(service)
            .push(" OR (j.service = ")
            .push_bind(service)
            .push(" AND (j.job_type > ")
            .push_bind(job_type)
            .push(" OR (j.job_type = ")
            .push_bind(job_type)
            .push(" AND j.id > ")
            .push_bind(id)
            .push("))))))");
    };

    match (primary, sort.descending) {
        (Some(primary), false) => {
            qb.push("(")
                .push(field)
                .push(" > ")
                .push_bind(primary)
                .push(" OR (")
                .push(field)
                .push(" = ")
                .push_bind(primary)
                .push(" AND ");
            push_tie(qb);
            qb.push("))");
        }
        (Some(primary), true) => {
            qb.push("(")
                .push(field)
                .push(" < ")
                .push_bind(primary)
                .push(" OR ")
                .push(field)
                .push(" IS NULL OR (")
                .push(field)
                .push(" = ")
                .push_bind(primary)
                .push(" AND ");
            push_tie(qb);
            qb.push("))");
        }
        (None, false) => {
            qb.push("(")
                .push(field)
                .push(" IS NOT NULL OR (")
                .push(field)
                .push(" IS NULL AND ");
            push_tie(qb);
            qb.push("))");
        }
        (None, true) => {
            qb.push("(").push(field).push(" IS NULL AND ");
            push_tie(qb);
            qb.push(")");
        }
    }
}

pub(super) fn workbench_group_sql(
    group_by: JobsWorkbenchGroupBy,
) -> (&'static str, &'static str, &'static str) {
    match group_by {
        JobsWorkbenchGroupBy::Service => ("j.service", "j.service", "NULL::text"),
        JobsWorkbenchGroupBy::Type => ("j.job_type", "j.job_type", "NULL::text"),
        JobsWorkbenchGroupBy::State => ("j.state", "j.state", "j.state"),
        JobsWorkbenchGroupBy::QueueKey => (
            "COALESCE(j.concurrency_key, 'unkeyed')",
            "COALESCE(j.concurrency_key, 'unkeyed')",
            "NULL::text",
        ),
        JobsWorkbenchGroupBy::RuntimeBand => (RUNTIME_BAND_SQL, RUNTIME_BAND_SQL, "NULL::text"),
        JobsWorkbenchGroupBy::Trigger => (
            "COALESCE(j.trigger_kind, 'unknown')",
            "COALESCE(j.trigger_kind, 'unknown')",
            "NULL::text",
        ),
    }
}

async fn query_workbench_stats(
    pool: &PgPool,
    tenant_id: &str,
    filter: &JobsWorkbenchFilter,
    search: Option<&str>,
) -> Result<JobsWorkbenchStats, JobsStoreError> {
    let mut qb = QueryBuilder::<Postgres>::new("SELECT j.state, COUNT(*) ");
    push_workbench_from_where(&mut qb, tenant_id, filter, search);
    qb.push(" GROUP BY j.state");
    let rows = qb.build().fetch_all(pool).await?;

    let mut stats = JobsWorkbenchStats::default();
    for row in rows {
        let state: String = row.try_get(0)?;
        let count_i64: i64 = row.try_get(1)?;
        let count = i64_to_u64(count_i64).unwrap_or(0);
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

    let mut slow_qb = QueryBuilder::<Postgres>::new("SELECT COUNT(*) ");
    push_workbench_from_where(&mut slow_qb, tenant_id, filter, search);
    slow_qb.push(" AND j.state = 'active' AND j.runtime_ms >= 60000");
    let slow: i64 = slow_qb.build_query_scalar().fetch_one(pool).await?;
    stats.slow = i64_to_u64(slow).filter(|count| *count > 0);
    Ok(stats)
}
