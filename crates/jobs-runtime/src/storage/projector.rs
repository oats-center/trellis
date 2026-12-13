//! Event projection, search text indexing, and run-timestamp tracking for [`JobsStore`].

use sqlx::PgConnection;
use trellis_rs::jobs::types::{
    error_fingerprint, Job, JobErrorDetail, JobEvent, JobEventType, JobState,
};

use super::*;

impl JobsStore {
    /// Upserts one projected job row into `trellis_jobs.jobs_projection`.
    pub async fn upsert_job(&self, job: &Job) -> Result<(), JobsStoreError> {
        let mut tx = self.begin_tx().await?;
        upsert_job_on_tx(&mut tx, &self.tenant_id, job, None, None).await?;
        tx.commit().await?;
        Ok(())
    }

    /// Updates trigger and lineage columns on `trellis_jobs.jobs_projection` for one job.
    pub async fn upsert_job_lineage(&self, job: &Job) -> Result<(), JobsStoreError> {
        if job.trigger.is_none() && job.lineage.is_none() {
            return Ok(());
        }
        let trigger_kind = job
            .trigger
            .as_ref()
            .map(|trigger| trigger_kind_token(trigger.kind));
        let parent_job_id = job
            .lineage
            .as_ref()
            .and_then(|lineage| lineage.parent_job_id.as_deref());
        let root_job_id = job
            .lineage
            .as_ref()
            .and_then(|lineage| lineage.root_job_id.as_deref());
        let operation_id = job
            .lineage
            .as_ref()
            .and_then(|lineage| lineage.operation_id.as_deref())
            .or_else(|| {
                job.trigger
                    .as_ref()
                    .and_then(|trigger| trigger.operation_id.as_deref())
            });
        let trigger_id = job
            .trigger
            .as_ref()
            .and_then(|trigger| trigger.id.as_deref());
        let trace_id = job
            .trigger
            .as_ref()
            .and_then(|trigger| trigger.trace_id.as_deref())
            .unwrap_or(&job.context.trace_id);
        let request_id = job
            .trigger
            .as_ref()
            .and_then(|trigger| trigger.request_id.as_deref())
            .unwrap_or(&job.context.request_id);

        sqlx::query!(
            r#"
            UPDATE trellis_jobs.jobs_projection
            SET parent_job_id = $5,
                root_job_id = $6,
                operation_id = $7,
                trigger_kind = $8,
                trigger_id = $9,
                trace_id = $10,
                request_id = $11
            WHERE tenant_id = $1 AND service = $2 AND job_type = $3 AND id = $4
            "#,
            &self.tenant_id,
            &job.service,
            &job.job_type,
            &job.id,
            parent_job_id,
            root_job_id,
            operation_id,
            trigger_kind,
            trigger_id,
            trace_id,
            request_id,
        )
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Merges one sparse concurrency/queue-policy metadata patch into
    /// `trellis_jobs.jobs_projection`.
    pub async fn apply_job_metadata_patch(
        &self,
        service: &str,
        job_type: &str,
        id: &str,
        timestamp: &str,
        patch: &JobProjectionMetadataPatch,
    ) -> Result<(), JobsStoreError> {
        if patch.concurrency.is_none() && patch.queue_policy.is_none() {
            return Ok(());
        }
        let mut tx = self.begin_tx().await?;
        let existing = get_job_metadata_from_tx(&mut tx, &self.tenant_id, service, job_type, id)
            .await?
            .unwrap_or_default();
        let concurrency =
            merge_concurrency_metadata(existing.concurrency, patch.concurrency.clone());
        let queue_policy =
            merge_queue_policy_metadata(existing.queue_policy, patch.queue_policy.clone());
        let stale_takeover_count = concurrency
            .as_ref()
            .and_then(|m| m.stale_takeover_count)
            .map(u64_to_i64);
        let _ = timestamp;

        sqlx::query!(
            r#"
            UPDATE trellis_jobs.jobs_projection
            SET concurrency_key = $5,
                concurrency_key_hash = $6,
                concurrency_instance_id = $7,
                concurrency_heartbeat_at = $8,
                concurrency_lease_expires_at = $9,
                concurrency_stale_takeover_count = $10,
                queue_policy_outcome = $11,
                queue_policy_reason = $12,
                queue_policy_existing_job_id = $13,
                queue_policy_replaced_job_id = $14
            WHERE tenant_id = $1 AND service = $2 AND job_type = $3 AND id = $4
            "#,
            &self.tenant_id,
            service,
            job_type,
            id,
            concurrency.as_ref().map(|m| m.key.as_str()),
            concurrency.as_ref().map(|m| m.key_hash.as_str()),
            concurrency.as_ref().and_then(|m| m.instance_id.as_deref()),
            concurrency.as_ref().and_then(|m| m.heartbeat_at.as_deref()),
            concurrency
                .as_ref()
                .and_then(|m| m.lease_expires_at.as_deref()),
            stale_takeover_count,
            queue_policy.as_ref().map(|m| m.outcome.as_str()),
            queue_policy.as_ref().and_then(|m| m.reason.as_deref()),
            queue_policy
                .as_ref()
                .and_then(|m| m.existing_job_id.as_deref()),
            queue_policy
                .as_ref()
                .and_then(|m| m.replaced_job_id.as_deref()),
        )
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(())
    }

    /// Appends one lifecycle event row to `trellis_jobs.jobs_events_projection`.
    pub async fn project_timeline_event(
        &self,
        event: &JobEvent,
        raw_event: &serde_json::Value,
        projected: Option<bool>,
        reason: Option<&str>,
    ) -> Result<(), JobsStoreError> {
        let mut tx = self.begin_tx().await?;
        project_timeline_event_on_tx(
            &mut tx,
            &self.tenant_id,
            event,
            raw_event,
            projected,
            reason,
            None,
        )
        .await?;
        tx.commit().await?;
        Ok(())
    }

    /// Projects one wait-edge lifecycle event into `trellis_jobs.jobs_wait_projection`.
    pub async fn project_wait_edge(&self, event: &JobEvent) -> Result<(), JobsStoreError> {
        let mut tx = self.begin_tx().await?;
        project_wait_edge_on_tx(&mut tx, &self.tenant_id, event).await?;
        tx.commit().await?;
        Ok(())
    }
}

pub(crate) async fn upsert_job_on_tx(
    conn: &mut PgConnection,
    tenant_id: &str,
    job: &Job,
    run_timestamps: Option<&JobRunTimestamps>,
    metadata_patch: Option<&JobProjectionMetadataPatch>,
) -> Result<(), JobsStoreError> {
    let state = job_state_token(job.state);
    let updated_at_nanos = timestamp_str_nanos(&job.updated_at);
    let created_at_nanos = timestamp_str_nanos(&job.created_at);
    let started_at_nanos = job.started_at.as_deref().map(timestamp_str_nanos);
    let completed_at_nanos = job.completed_at.as_deref().map(timestamp_str_nanos);
    let runtime_ms = runtime_ms(started_at_nanos, completed_at_nanos, updated_at_nanos);
    let queue_age_anchor_nanos = queue_age_anchor_nanos(job, created_at_nanos);
    let last_error_fingerprint = job
        .error_detail
        .as_ref()
        .map(|detail| detail.fingerprint.clone())
        .or_else(|| {
            job.last_error
                .as_deref()
                .map(|message| error_fingerprint(&job.service, &job.job_type, message))
        });
    let deadline_nanos = job.deadline.as_deref().map(timestamp_str_nanos);
    let mut job_json = serde_json::to_value(job).map_err(|error| JobsStoreError::EncodeJson {
        model: "job",
        details: error.to_string(),
    })?;
    sanitize_pg_json(&mut job_json);
    let raw_search_text = build_search_text(job);
    let search_text = sanitize_pg_text(&raw_search_text);
    let last_error_message = job.last_error.as_deref().map(sanitize_pg_text);

    let (current_run_enqueued_at, current_run_started_at) = match run_timestamps {
        Some(ts) => (
            ts.current_run_enqueued_at.as_deref(),
            ts.current_run_started_at.as_deref(),
        ),
        None => (Some(job.created_at.as_str()), job.started_at.as_deref()),
    };

    // Fold 1:1 concurrency & queue-policy metadata into jobs_projection.
    let (concurrency, queue_policy) = match metadata_patch {
        Some(patch) if patch.concurrency.is_some() || patch.queue_policy.is_some() => {
            let existing =
                get_job_metadata_from_tx(conn, tenant_id, &job.service, &job.job_type, &job.id)
                    .await?
                    .unwrap_or_default();
            (
                merge_concurrency_metadata(existing.concurrency, patch.concurrency.clone()),
                merge_queue_policy_metadata(existing.queue_policy, patch.queue_policy.clone()),
            )
        }
        _ => (None, None),
    };
    let stale_takeover_count = concurrency
        .as_ref()
        .and_then(|m| m.stale_takeover_count)
        .map(u64_to_i64);

    // Fold 1:1 trigger & lineage columns into jobs_projection.
    let trigger_kind = job
        .trigger
        .as_ref()
        .map(|trigger| trigger_kind_token(trigger.kind));
    let parent_job_id = job
        .lineage
        .as_ref()
        .and_then(|lineage| lineage.parent_job_id.as_deref());
    let root_job_id = job
        .lineage
        .as_ref()
        .and_then(|lineage| lineage.root_job_id.as_deref());
    let operation_id = job
        .lineage
        .as_ref()
        .and_then(|lineage| lineage.operation_id.as_deref())
        .or_else(|| {
            job.trigger
                .as_ref()
                .and_then(|trigger| trigger.operation_id.as_deref())
        });
    let trigger_id = job
        .trigger
        .as_ref()
        .and_then(|trigger| trigger.id.as_deref());
    let trace_id = job
        .trigger
        .as_ref()
        .and_then(|trigger| trigger.trace_id.as_deref())
        .unwrap_or(&job.context.trace_id);
    let request_id = job
        .trigger
        .as_ref()
        .and_then(|trigger| trigger.request_id.as_deref())
        .unwrap_or(&job.context.request_id);
    let concurrency_key = concurrency.as_ref().map(|m| sanitize_pg_text(&m.key));
    let concurrency_instance_id = concurrency
        .as_ref()
        .and_then(|m| m.instance_id.as_deref())
        .map(sanitize_pg_text);
    let queue_policy_reason = queue_policy
        .as_ref()
        .and_then(|m| m.reason.as_deref())
        .map(sanitize_pg_text);
    let trigger_id = trigger_id.map(sanitize_pg_text);

    sqlx::query!(
        r#"
        INSERT INTO trellis_jobs.jobs_projection
            (tenant_id, service, job_type, id, state, created_at, updated_at, updated_at_nanos,
             request_id, trace_id, traceparent, started_at_nanos, completed_at_nanos,
             created_at_nanos, runtime_ms, queue_age_anchor_nanos,
             current_run_enqueued_at, current_run_started_at,
             last_error_message, last_error_fingerprint, deadline, deadline_nanos,
             concurrency_key, concurrency_key_hash, concurrency_instance_id,
             concurrency_heartbeat_at, concurrency_lease_expires_at,
             concurrency_stale_takeover_count, queue_policy_outcome, queue_policy_reason,
             queue_policy_existing_job_id, queue_policy_replaced_job_id,
             parent_job_id, root_job_id, operation_id, trigger_kind, trigger_id,
             job_json, search_text)
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8,
                $9, $10, $11, $12, $13,
                $14, $15, $16,
                $17, $18,
                $19, $20, $21, $22,
                $23, $24, $25,
                $26, $27,
                $28, $29, $30,
                $31, $32,
                $33, $34, $35, $36, $37,
                $38, $39)
        ON CONFLICT (tenant_id, service, job_type, id) DO UPDATE SET
            state = EXCLUDED.state,
            created_at = EXCLUDED.created_at,
            updated_at = EXCLUDED.updated_at,
            updated_at_nanos = EXCLUDED.updated_at_nanos,
            request_id = EXCLUDED.request_id,
            trace_id = EXCLUDED.trace_id,
            traceparent = EXCLUDED.traceparent,
            started_at_nanos = EXCLUDED.started_at_nanos,
            completed_at_nanos = EXCLUDED.completed_at_nanos,
            created_at_nanos = EXCLUDED.created_at_nanos,
            runtime_ms = EXCLUDED.runtime_ms,
            queue_age_anchor_nanos = EXCLUDED.queue_age_anchor_nanos,
            current_run_enqueued_at = EXCLUDED.current_run_enqueued_at,
            current_run_started_at = EXCLUDED.current_run_started_at,
            last_error_message = EXCLUDED.last_error_message,
            last_error_fingerprint = EXCLUDED.last_error_fingerprint,
            deadline = EXCLUDED.deadline,
            deadline_nanos = EXCLUDED.deadline_nanos,
            concurrency_key = COALESCE(EXCLUDED.concurrency_key, trellis_jobs.jobs_projection.concurrency_key),
            concurrency_key_hash = COALESCE(EXCLUDED.concurrency_key_hash, trellis_jobs.jobs_projection.concurrency_key_hash),
            concurrency_instance_id = COALESCE(EXCLUDED.concurrency_instance_id, trellis_jobs.jobs_projection.concurrency_instance_id),
            concurrency_heartbeat_at = COALESCE(EXCLUDED.concurrency_heartbeat_at, trellis_jobs.jobs_projection.concurrency_heartbeat_at),
            concurrency_lease_expires_at = COALESCE(EXCLUDED.concurrency_lease_expires_at, trellis_jobs.jobs_projection.concurrency_lease_expires_at),
            concurrency_stale_takeover_count = COALESCE(EXCLUDED.concurrency_stale_takeover_count, trellis_jobs.jobs_projection.concurrency_stale_takeover_count),
            queue_policy_outcome = COALESCE(EXCLUDED.queue_policy_outcome, trellis_jobs.jobs_projection.queue_policy_outcome),
            queue_policy_reason = COALESCE(EXCLUDED.queue_policy_reason, trellis_jobs.jobs_projection.queue_policy_reason),
            queue_policy_existing_job_id = COALESCE(EXCLUDED.queue_policy_existing_job_id, trellis_jobs.jobs_projection.queue_policy_existing_job_id),
            queue_policy_replaced_job_id = COALESCE(EXCLUDED.queue_policy_replaced_job_id, trellis_jobs.jobs_projection.queue_policy_replaced_job_id),
            parent_job_id = COALESCE(EXCLUDED.parent_job_id, trellis_jobs.jobs_projection.parent_job_id),
            root_job_id = COALESCE(EXCLUDED.root_job_id, trellis_jobs.jobs_projection.root_job_id),
            operation_id = COALESCE(EXCLUDED.operation_id, trellis_jobs.jobs_projection.operation_id),
            trigger_kind = COALESCE(EXCLUDED.trigger_kind, trellis_jobs.jobs_projection.trigger_kind),
            trigger_id = COALESCE(EXCLUDED.trigger_id, trellis_jobs.jobs_projection.trigger_id),
            payload_json = NULL,
            job_json = EXCLUDED.job_json,
            search_text = EXCLUDED.search_text
        "#,
        tenant_id,
        &job.service,
        &job.job_type,
        &job.id,
        state,
        &job.created_at,
        &job.updated_at,
        updated_at_nanos,
        request_id,
        trace_id,
        &job.context.traceparent,
        started_at_nanos,
        completed_at_nanos,
        created_at_nanos,
        runtime_ms,
        queue_age_anchor_nanos,
        current_run_enqueued_at,
        current_run_started_at,
        last_error_message.as_deref(),
        last_error_fingerprint.as_deref(),
        job.deadline.as_deref(),
        deadline_nanos,
        concurrency_key.as_deref(),
        concurrency.as_ref().map(|m| m.key_hash.as_str()),
        concurrency_instance_id.as_deref(),
        concurrency.as_ref().and_then(|m| m.heartbeat_at.as_deref()),
        concurrency
            .as_ref()
            .and_then(|m| m.lease_expires_at.as_deref()),
        stale_takeover_count,
        queue_policy.as_ref().map(|m| m.outcome.as_str()),
        queue_policy_reason.as_deref(),
        queue_policy
            .as_ref()
            .and_then(|m| m.existing_job_id.as_deref()),
        queue_policy
            .as_ref()
            .and_then(|m| m.replaced_job_id.as_deref()),
        parent_job_id,
        root_job_id,
        operation_id,
        trigger_kind,
        trigger_id.as_deref(),
        &job_json,
        search_text.as_ref(),
    )
    .execute(conn)
    .await?;
    Ok(())
}

pub(crate) async fn get_job_from_tx(
    conn: &mut PgConnection,
    tenant_id: &str,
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
        tenant_id,
        service,
        job_type,
        id,
    )
    .fetch_optional(conn)
    .await?;
    row.map(decode_job_value).transpose()
}

pub(crate) async fn get_job_run_timestamps_from_tx(
    conn: &mut PgConnection,
    tenant_id: &str,
    service: &str,
    job_type: &str,
    id: &str,
) -> Result<Option<JobRunTimestamps>, JobsStoreError> {
    let row = sqlx::query!(
        r#"
        SELECT current_run_enqueued_at, current_run_started_at
        FROM trellis_jobs.jobs_projection
        WHERE tenant_id = $1 AND service = $2 AND job_type = $3 AND id = $4
        "#,
        tenant_id,
        service,
        job_type,
        id,
    )
    .fetch_optional(conn)
    .await?;
    Ok(row.map(|r| JobRunTimestamps {
        current_run_enqueued_at: r.current_run_enqueued_at,
        current_run_started_at: r.current_run_started_at,
    }))
}

pub(crate) async fn get_job_metadata_from_tx(
    conn: &mut PgConnection,
    tenant_id: &str,
    service: &str,
    job_type: &str,
    id: &str,
) -> Result<Option<JobProjectionMetadata>, JobsStoreError> {
    let row = sqlx::query!(
        r#"
        SELECT concurrency_key, concurrency_key_hash, concurrency_instance_id,
               concurrency_heartbeat_at, concurrency_lease_expires_at,
               concurrency_stale_takeover_count, queue_policy_outcome,
               queue_policy_reason, queue_policy_existing_job_id,
               queue_policy_replaced_job_id
        FROM trellis_jobs.jobs_projection
        WHERE tenant_id = $1 AND service = $2 AND job_type = $3 AND id = $4
        "#,
        tenant_id,
        service,
        job_type,
        id,
    )
    .fetch_optional(conn)
    .await?;

    Ok(row.and_then(|r| {
        let concurrency = match (r.concurrency_key, r.concurrency_key_hash) {
            (Some(key), Some(key_hash)) => Some(JobConcurrencyMetadata {
                key,
                key_hash,
                instance_id: r.concurrency_instance_id,
                heartbeat_at: r.concurrency_heartbeat_at,
                lease_expires_at: r.concurrency_lease_expires_at,
                stale_takeover_count: r.concurrency_stale_takeover_count.and_then(i64_to_u64),
            }),
            _ => None,
        };
        let queue_policy = r
            .queue_policy_outcome
            .map(|outcome| JobQueuePolicyMetadata {
                outcome,
                reason: r.queue_policy_reason,
                existing_job_id: r.queue_policy_existing_job_id,
                replaced_job_id: r.queue_policy_replaced_job_id,
            });
        if concurrency.is_none() && queue_policy.is_none() {
            None
        } else {
            Some(JobProjectionMetadata {
                concurrency,
                queue_policy,
            })
        }
    }))
}

pub(crate) async fn project_timeline_event_on_tx(
    conn: &mut PgConnection,
    tenant_id: &str,
    event: &JobEvent,
    raw_event: &serde_json::Value,
    projected: Option<bool>,
    reason: Option<&str>,
    source_sequence: Option<i64>,
) -> Result<(), JobsStoreError> {
    let raw_event_json =
        serde_json::to_string(raw_event).map_err(|error| JobsStoreError::EncodeJson {
            model: "job raw event",
            details: error.to_string(),
        })?;
    let mut progress_json = event
        .progress
        .as_ref()
        .map(serde_json::to_value)
        .transpose()
        .map_err(|error| JobsStoreError::EncodeJson {
            model: "job event progress",
            details: error.to_string(),
        })?;
    if let Some(ref mut value) = progress_json {
        sanitize_pg_json(value);
    }
    let mut logs_json = event
        .logs
        .as_ref()
        .map(serde_json::to_value)
        .transpose()
        .map_err(|error| JobsStoreError::EncodeJson {
            model: "job event logs",
            details: error.to_string(),
        })?;
    if let Some(ref mut value) = logs_json {
        sanitize_pg_json(value);
    }
    let admin_reason = event
        .admin_action
        .as_ref()
        .and_then(|action| action.reason.as_deref());
    let message = event
        .progress
        .as_ref()
        .and_then(|progress| progress.message.as_deref())
        .or(admin_reason)
        .map(sanitize_pg_text);
    let error_message = event.error.as_deref().map(sanitize_pg_text);
    let reason = reason.map(sanitize_pg_text);
    let next_seq: i64 = sqlx::query_scalar!(
        r#"
        SELECT COALESCE(MAX(sequence), 0) + 1 AS "next_seq!"
        FROM trellis_jobs.jobs_events_projection
        WHERE tenant_id = $1 AND service = $2 AND job_type = $3 AND id = $4
        "#,
        tenant_id,
        &event.service,
        &event.job_type,
        &event.job_id,
    )
    .fetch_one(&mut *conn)
    .await?;

    let timestamp_nanos = timestamp_str_nanos(&event.timestamp);
    let tries = u64_to_i64(event.tries);
    let worker_instance_id = event
        .concurrency
        .as_ref()
        .and_then(|value| value.instance_id.as_deref())
        .map(sanitize_pg_text);
    let raw_event_json = sanitize_pg_text(&raw_event_json);

    sqlx::query!(
        r#"
        INSERT INTO trellis_jobs.jobs_events_projection
            (tenant_id, service, job_type, id, sequence, event_type, state, previous_state,
             timestamp, timestamp_nanos, tries, message, error_message, progress_json,
             logs_json, worker_instance_id, raw_event_json, projected, reason,
             source_sequence)
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8,
                $9, $10, $11, $12, $13, $14,
                $15, $16, $17, $18, $19, $20)
        "#,
        tenant_id,
        &event.service,
        &event.job_type,
        &event.job_id,
        next_seq,
        event.event_type.as_token(),
        job_state_token(event.state),
        event.previous_state.map(job_state_token),
        &event.timestamp,
        timestamp_nanos,
        tries,
        message.as_deref(),
        error_message.as_deref(),
        progress_json,
        logs_json,
        worker_instance_id.as_deref(),
        raw_event_json.as_ref(),
        projected,
        reason.as_deref(),
        source_sequence,
    )
    .execute(conn)
    .await?;
    Ok(())
}

pub(crate) async fn project_wait_edge_on_tx(
    conn: &mut PgConnection,
    tenant_id: &str,
    event: &JobEvent,
) -> Result<(), JobsStoreError> {
    if trellis_rs::jobs::is_terminal(event.state) {
        sqlx::query!(
            r#"
            DELETE FROM trellis_jobs.jobs_wait_projection
            WHERE tenant_id = $1 AND service = $2 AND job_type = $3 AND id = $4
            "#,
            tenant_id,
            &event.service,
            &event.job_type,
            &event.job_id,
        )
        .execute(conn)
        .await?;
        return Ok(());
    }

    match (event.event_type, event.wait_edge.as_ref()) {
        (JobEventType::Waiting, Some(wait_edge)) => {
            let mut wait_edge_json =
                serde_json::to_value(wait_edge).map_err(|error| JobsStoreError::EncodeJson {
                    model: "job wait edge",
                    details: error.to_string(),
                })?;
            sanitize_pg_json(&mut wait_edge_json);
            let target_id = wait_edge
                .target
                .id
                .as_deref()
                .or(wait_edge.target.operation_id.as_deref());
            sqlx::query!(
                r#"
                INSERT INTO trellis_jobs.jobs_wait_projection
                    (tenant_id, service, job_type, id, wait_id, started_at, target_kind,
                     target_id, target_service, target_type, wait_edge_json)
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
                ON CONFLICT (tenant_id, service, job_type, id, wait_id) DO UPDATE SET
                    started_at = EXCLUDED.started_at,
                    target_kind = EXCLUDED.target_kind,
                    target_id = EXCLUDED.target_id,
                    target_service = EXCLUDED.target_service,
                    target_type = EXCLUDED.target_type,
                    wait_edge_json = EXCLUDED.wait_edge_json
                "#,
                tenant_id,
                &event.service,
                &event.job_type,
                &event.job_id,
                &wait_edge.id,
                &wait_edge.started_at,
                wait_target_kind_token(wait_edge.target.kind),
                target_id,
                wait_edge.target.service.as_deref(),
                wait_edge.target.target_type.as_deref(),
                &wait_edge_json,
            )
            .execute(conn)
            .await?;
        }
        (JobEventType::Resumed, Some(wait_edge)) => {
            sqlx::query!(
                r#"
                DELETE FROM trellis_jobs.jobs_wait_projection
                WHERE tenant_id = $1 AND service = $2 AND job_type = $3 AND id = $4 AND wait_id = $5
                "#,
                tenant_id,
                &event.service,
                &event.job_type,
                &event.job_id,
                &wait_edge.id,
            )
            .execute(conn)
            .await?;
        }
        _ => {}
    }

    Ok(())
}

pub(crate) async fn upsert_error_projection_on_tx(
    conn: &mut PgConnection,
    tenant_id: &str,
    service: &str,
    job_type: &str,
    state: JobState,
    timestamp: &str,
    detail: &JobErrorDetail,
) -> Result<(), JobsStoreError> {
    let ts_nanos = timestamp_str_nanos(timestamp);
    let message = sanitize_pg_text(&detail.message);
    sqlx::query!(
        r#"
        INSERT INTO trellis_jobs.jobs_error_projection
            (tenant_id, fingerprint, message, first_seen, first_seen_nanos,
             last_seen, last_seen_nanos, occurrence_count,
             sample_service, sample_job_type, sample_state)
        VALUES ($1, $2, $3, $4, $5, $4, $5, 1, $6, $7, $8)
        ON CONFLICT (tenant_id, fingerprint) DO UPDATE SET
            last_seen = EXCLUDED.last_seen,
            last_seen_nanos = EXCLUDED.last_seen_nanos,
            occurrence_count = trellis_jobs.jobs_error_projection.occurrence_count + 1,
            sample_service = EXCLUDED.sample_service,
            sample_job_type = EXCLUDED.sample_job_type,
            sample_state = EXCLUDED.sample_state
        "#,
        tenant_id,
        &detail.fingerprint,
        message.as_ref(),
        timestamp,
        ts_nanos,
        service,
        job_type,
        job_state_token(state),
    )
    .execute(conn)
    .await?;
    Ok(())
}

pub(super) async fn list_current_waits_on_pool(
    pool: &PgPool,
    tenant_id: &str,
    ids: &[String],
) -> Result<Vec<JobWaitProjection>, JobsStoreError> {
    let rows = sqlx::query!(
        r#"
        SELECT service, job_type, id, wait_edge_json
        FROM trellis_jobs.jobs_wait_projection
        WHERE tenant_id = $1 AND id = ANY($2)
        ORDER BY id, started_at ASC, wait_id ASC
        "#,
        tenant_id,
        ids,
    )
    .fetch_all(pool)
    .await?;

    let mut waits = Vec::with_capacity(rows.len());
    for row in rows {
        let wait_edge = serde_json::from_value(row.wait_edge_json).map_err(|error| {
            JobsStoreError::DecodeJson {
                model: "job wait edge",
                details: error.to_string(),
            }
        })?;
        waits.push(JobWaitProjection {
            service: row.service,
            job_type: row.job_type,
            job_id: row.id,
            wait_edge,
        });
    }
    Ok(waits)
}

pub(super) async fn attach_waits_to_entries(
    pool: &PgPool,
    tenant_id: &str,
    entries: &mut [JobsWorkbenchEntry],
) -> Result<(), JobsStoreError> {
    if entries.is_empty() {
        return Ok(());
    }
    let ids = entries
        .iter()
        .map(|entry| entry.job.id.clone())
        .collect::<Vec<_>>();
    let mut by_id = entries
        .iter_mut()
        .map(|entry| (entry.job.id.as_str(), &mut entry.waiting_on))
        .collect::<std::collections::HashMap<_, _>>();
    for wait in list_current_waits_on_pool(pool, tenant_id, &ids).await? {
        if let Some(edges) = by_id.get_mut(wait.job_id.as_str()) {
            edges.push(wait.wait_edge);
        }
    }
    Ok(())
}

/// Builds the auxiliary `search_text` column value indexed by `search_tsv`
/// (`concurrency_key` and `queue_policy_reason` are indexed directly by `search_tsv`).
pub(super) fn build_search_text(job: &Job) -> String {
    let mut parts: Vec<String> = Vec::new();
    if let Some(progress) = &job.progress {
        if let Some(step) = &progress.step {
            if !step.is_empty() {
                parts.push(step.clone());
            }
        }
        if let Some(message) = &progress.message {
            if !message.is_empty() {
                parts.push(message.clone());
            }
        }
    }
    if let Some(logs) = &job.logs {
        for log in logs {
            parts.push(format!("{:?} {}", log.level, log.message));
        }
    }
    parts.join(" ")
}

pub(super) fn merge_concurrency_metadata(
    existing: Option<JobConcurrencyMetadata>,
    patch: Option<JobConcurrencyMetadata>,
) -> Option<JobConcurrencyMetadata> {
    match (existing, patch) {
        (None, None) => None,
        (Some(existing), None) => Some(existing),
        (None, Some(patch)) => Some(patch),
        (Some(existing), Some(patch)) => Some(JobConcurrencyMetadata {
            key: patch.key,
            key_hash: patch.key_hash,
            instance_id: patch.instance_id.or(existing.instance_id),
            heartbeat_at: patch.heartbeat_at.or(existing.heartbeat_at),
            lease_expires_at: patch.lease_expires_at.or(existing.lease_expires_at),
            stale_takeover_count: patch.stale_takeover_count.or(existing.stale_takeover_count),
        }),
    }
}

pub(super) fn merge_queue_policy_metadata(
    existing: Option<JobQueuePolicyMetadata>,
    patch: Option<JobQueuePolicyMetadata>,
) -> Option<JobQueuePolicyMetadata> {
    match (existing, patch) {
        (None, None) => None,
        (Some(existing), None) => Some(existing),
        (None, Some(patch)) => Some(patch),
        (Some(existing), Some(patch)) => Some(JobQueuePolicyMetadata {
            outcome: patch.outcome,
            reason: patch.reason.or(existing.reason),
            existing_job_id: patch.existing_job_id.or(existing.existing_job_id),
            replaced_job_id: patch.replaced_job_id.or(existing.replaced_job_id),
        }),
    }
}

pub(super) fn i64_to_u64(value: i64) -> Option<u64> {
    u64::try_from(value).ok()
}

pub(super) fn runtime_ms(
    started_at_nanos: Option<i64>,
    completed_at_nanos: Option<i64>,
    updated_at_nanos: i64,
) -> Option<i64> {
    let started = started_at_nanos?;
    let ended = completed_at_nanos.unwrap_or(updated_at_nanos);
    ended
        .checked_sub(started)
        .map(|nanos| nanos.max(0) / 1_000_000)
}

pub(super) fn queue_age_anchor_nanos(job: &Job, created_at_nanos: i64) -> Option<i64> {
    match job.state {
        JobState::Pending | JobState::Retry => Some(created_at_nanos),
        _ => None,
    }
}

pub(super) fn decode_job_value(value: serde_json::Value) -> Result<Job, JobsStoreError> {
    serde_json::from_value(value).map_err(|error| JobsStoreError::DecodeJson {
        model: "job",
        details: error.to_string(),
    })
}

pub(super) const MAX_FTS_SEARCH_CHARS: usize = 512;
pub(super) const RUNTIME_BAND_SQL: &str =
    "CASE WHEN j.state IN ('pending', 'retry') THEN 'queued' \
    WHEN j.state = 'active' THEN CASE \
    WHEN j.runtime_ms >= 60000 THEN 'slow' \
    ELSE 'running' END ELSE 'terminal' \
    END";

/// Replaces NUL bytes (`\0`) that PostgreSQL `TEXT` rejects (SQLSTATE `22021`).
fn sanitize_pg_text(value: &str) -> std::borrow::Cow<'_, str> {
    if value.contains('\0') {
        std::borrow::Cow::Owned(value.replace('\0', "\u{FFFD}"))
    } else {
        std::borrow::Cow::Borrowed(value)
    }
}

/// Replaces NUL characters (`\u0000`) inside JSON strings and object keys that
/// PostgreSQL `JSONB` rejects (SQLSTATE `22P05`).
fn sanitize_pg_json(value: &mut serde_json::Value) {
    match value {
        serde_json::Value::String(s) => {
            if s.contains('\0') {
                *s = s.replace('\0', "\u{FFFD}");
            }
        }
        serde_json::Value::Array(items) => {
            for item in items {
                sanitize_pg_json(item);
            }
        }
        serde_json::Value::Object(map) => {
            let has_nul_key = map.keys().any(|key| key.contains('\0'));
            if has_nul_key {
                let old = std::mem::take(map);
                for (mut key, mut val) in old {
                    if key.contains('\0') {
                        key = key.replace('\0', "\u{FFFD}");
                    }
                    sanitize_pg_json(&mut val);
                    map.insert(key, val);
                }
            } else {
                for val in map.values_mut() {
                    sanitize_pg_json(val);
                }
            }
        }
        serde_json::Value::Null | serde_json::Value::Bool(_) | serde_json::Value::Number(_) => {}
    }
}
