//! Event projection and FTS indexing helpers for [`SqliteJobsStore`].

use rusqlite::{params, types::Value as SqlValue, Connection, OptionalExtension};
use trellis_rs::jobs::types::{
    error_fingerprint, Job, JobErrorDetail, JobEvent, JobEventType, JobState,
};

use super::*;

impl SqliteJobsStore {
    pub fn upsert_job(&self, job: &Job) -> Result<(), SqliteJobsStoreError> {
        let connection = self
            .connection
            .lock()
            .map_err(|_| SqliteJobsStoreError::Poisoned)?;
        upsert_job_on_connection(&connection, job)
    }

    /// Fetch a job by its fully-qualified projection key.
    pub fn upsert_job_lineage(&self, job: &Job) -> Result<(), SqliteJobsStoreError> {
        let connection = self
            .connection
            .lock()
            .map_err(|_| SqliteJobsStoreError::Poisoned)?;
        upsert_job_lineage_on_connection(&connection, job)
    }

    pub fn apply_job_metadata_patch(
        &self,
        service: &str,
        job_type: &str,
        id: &str,
        timestamp: &str,
        patch: &JobProjectionMetadataPatch,
    ) -> Result<(), SqliteJobsStoreError> {
        let connection = self
            .connection
            .lock()
            .map_err(|_| SqliteJobsStoreError::Poisoned)?;
        apply_job_metadata_patch_on_connection(&connection, service, job_type, id, timestamp, patch)
    }

    /// Fetch projected admin metadata for one job.
    pub fn project_timeline_event(
        &self,
        event: &JobEvent,
        raw_event: &serde_json::Value,
        projected: Option<bool>,
        reason: Option<&str>,
    ) -> Result<(), SqliteJobsStoreError> {
        let connection = self
            .connection
            .lock()
            .map_err(|_| SqliteJobsStoreError::Poisoned)?;
        project_timeline_event_on_connection(&connection, event, raw_event, projected, reason, None)
    }

    /// Project one wait-edge lifecycle event into the current active waits table.
    pub fn project_wait_edge(&self, event: &JobEvent) -> Result<(), SqliteJobsStoreError> {
        let connection = self
            .connection
            .lock()
            .map_err(|_| SqliteJobsStoreError::Poisoned)?;
        project_wait_edge_on_connection(&connection, event)
    }
}

pub(crate) fn upsert_job_on_connection(
    connection: &Connection,
    job: &Job,
) -> Result<(), SqliteJobsStoreError> {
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
    let payload_json =
        serde_json::to_string(&job.payload).map_err(|error| SqliteJobsStoreError::EncodeJson {
            model: "job payload",
            details: error.to_string(),
        })?;
    let job_json =
        serde_json::to_string(job).map_err(|error| SqliteJobsStoreError::EncodeJson {
            model: "job",
            details: error.to_string(),
        })?;
    let old_fts = fts_row_for_job(connection, &job.service, &job.job_type, &job.id)?;
    connection.execute(
    r#"
        INSERT INTO jobs_projection
            (service, job_type, id, state, created_at, updated_at, updated_at_nanos,
             request_id, trace_id, traceparent, started_at_nanos, completed_at_nanos,
             created_at_nanos, runtime_ms, queue_age_anchor_nanos, last_error_message,
             last_error_fingerprint, deadline, deadline_nanos, payload_json, job_json)
        VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18, ?19, ?20, ?21)
        ON CONFLICT(service, job_type, id) DO UPDATE SET
            state = excluded.state,
            created_at = excluded.created_at,
            updated_at = excluded.updated_at,
            updated_at_nanos = excluded.updated_at_nanos,
            request_id = excluded.request_id,
            trace_id = excluded.trace_id,
            traceparent = excluded.traceparent,
            started_at_nanos = excluded.started_at_nanos,
            completed_at_nanos = excluded.completed_at_nanos,
            created_at_nanos = excluded.created_at_nanos,
            runtime_ms = excluded.runtime_ms,
            queue_age_anchor_nanos = excluded.queue_age_anchor_nanos,
            last_error_message = excluded.last_error_message,
            last_error_fingerprint = excluded.last_error_fingerprint,
            deadline = excluded.deadline,
            deadline_nanos = excluded.deadline_nanos,
            payload_json = excluded.payload_json,
            job_json = excluded.job_json
        "#,
    params![
        job.service,
        job.job_type,
        job.id,
        state,
        job.created_at,
        job.updated_at,
        updated_at_nanos,
        job.context.request_id,
        job.context.trace_id,
        job.context.traceparent,
        started_at_nanos,
        completed_at_nanos,
        created_at_nanos,
        runtime_ms,
        queue_age_anchor_nanos,
        job.last_error.as_deref(),
        last_error_fingerprint,
        job.deadline,
        deadline_nanos,
        payload_json,
        job_json
    ],
)?;
    let new_fts = fts_row_for_job(connection, &job.service, &job.job_type, &job.id)?;
    replace_fts_row(connection, old_fts.as_ref(), new_fts.as_ref())?;
    Ok(())
}

pub(crate) fn get_job_from_connection(
    connection: &Connection,
    service: &str,
    job_type: &str,
    id: &str,
) -> Result<Option<Job>, SqliteJobsStoreError> {
    connection
        .query_row(
            "SELECT job_json FROM jobs_projection WHERE service = ?1 AND job_type = ?2 AND id = ?3",
            params![service, job_type, id],
            |row| row.get::<_, String>(0),
        )
        .optional()?
        .map(|json| decode_job_json(&json))
        .transpose()
}

pub(crate) fn upsert_job_lineage_on_connection(
    connection: &Connection,
    job: &Job,
) -> Result<(), SqliteJobsStoreError> {
    if job.trigger.is_none() && job.lineage.is_none() {
        return Ok(());
    }
    let trigger_kind = job
        .trigger
        .as_ref()
        .map(|trigger| trigger_kind_token(trigger.kind));
    connection.execute(
        r#"
        INSERT INTO jobs_lineage_projection
            (service, job_type, id, parent_job_id, root_job_id, operation_id,
             trigger_kind, trigger_id, trace_id, request_id, updated_at_nanos)
        VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)
        ON CONFLICT(service, job_type, id) DO UPDATE SET
            parent_job_id = excluded.parent_job_id,
            root_job_id = excluded.root_job_id,
            operation_id = excluded.operation_id,
            trigger_kind = excluded.trigger_kind,
            trigger_id = excluded.trigger_id,
            trace_id = excluded.trace_id,
            request_id = excluded.request_id,
            updated_at_nanos = excluded.updated_at_nanos
        "#,
        params![
            job.service,
            job.job_type,
            job.id,
            job.lineage
                .as_ref()
                .and_then(|lineage| lineage.parent_job_id.as_deref()),
            job.lineage
                .as_ref()
                .and_then(|lineage| lineage.root_job_id.as_deref()),
            job.lineage
                .as_ref()
                .and_then(|lineage| lineage.operation_id.as_deref())
                .or_else(|| job
                    .trigger
                    .as_ref()
                    .and_then(|trigger| trigger.operation_id.as_deref())),
            trigger_kind,
            job.trigger
                .as_ref()
                .and_then(|trigger| trigger.id.as_deref()),
            job.trigger
                .as_ref()
                .and_then(|trigger| trigger.trace_id.as_deref())
                .or(Some(job.context.trace_id.as_str())),
            job.trigger
                .as_ref()
                .and_then(|trigger| trigger.request_id.as_deref())
                .or(Some(job.context.request_id.as_str())),
            timestamp_str_nanos(&job.updated_at),
        ],
    )?;
    Ok(())
}

pub(crate) fn apply_job_metadata_patch_on_connection(
    connection: &Connection,
    service: &str,
    job_type: &str,
    id: &str,
    timestamp: &str,
    patch: &JobProjectionMetadataPatch,
) -> Result<(), SqliteJobsStoreError> {
    if patch.concurrency.is_none() && patch.queue_policy.is_none() {
        return Ok(());
    }

    let existing =
        get_job_metadata_from_connection(connection, service, job_type, id)?.unwrap_or_default();
    let concurrency = merge_concurrency_metadata(existing.concurrency, patch.concurrency.clone());
    let queue_policy =
        merge_queue_policy_metadata(existing.queue_policy, patch.queue_policy.clone());

    let stale_takeover_count = concurrency
        .as_ref()
        .and_then(|metadata| metadata.stale_takeover_count)
        .map(|count| i64::try_from(count).unwrap_or(i64::MAX));
    let old_fts = fts_row_for_job(connection, service, job_type, id)?;
    connection.execute(
    r#"
        INSERT INTO jobs_metadata_projection
            (service, job_type, id, concurrency_key, concurrency_key_hash, concurrency_instance_id,
             concurrency_heartbeat_at, concurrency_lease_expires_at, concurrency_stale_takeover_count,
             queue_policy_outcome, queue_policy_reason, queue_policy_existing_job_id,
             queue_policy_replaced_job_id, updated_at, updated_at_nanos)
        VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15)
        ON CONFLICT(service, job_type, id) DO UPDATE SET
            concurrency_key = excluded.concurrency_key,
            concurrency_key_hash = excluded.concurrency_key_hash,
            concurrency_instance_id = excluded.concurrency_instance_id,
            concurrency_heartbeat_at = excluded.concurrency_heartbeat_at,
            concurrency_lease_expires_at = excluded.concurrency_lease_expires_at,
            concurrency_stale_takeover_count = excluded.concurrency_stale_takeover_count,
            queue_policy_outcome = excluded.queue_policy_outcome,
            queue_policy_reason = excluded.queue_policy_reason,
            queue_policy_existing_job_id = excluded.queue_policy_existing_job_id,
            queue_policy_replaced_job_id = excluded.queue_policy_replaced_job_id,
            updated_at = excluded.updated_at,
            updated_at_nanos = excluded.updated_at_nanos
        "#,
    params![
        service,
        job_type,
        id,
        concurrency.as_ref().map(|metadata| metadata.key.as_str()),
        concurrency.as_ref().map(|metadata| metadata.key_hash.as_str()),
        concurrency
            .as_ref()
            .and_then(|metadata| metadata.instance_id.as_deref()),
        concurrency
            .as_ref()
            .and_then(|metadata| metadata.heartbeat_at.as_deref()),
        concurrency
            .as_ref()
            .and_then(|metadata| metadata.lease_expires_at.as_deref()),
        stale_takeover_count,
        queue_policy.as_ref().map(|metadata| metadata.outcome.as_str()),
        queue_policy
            .as_ref()
            .and_then(|metadata| metadata.reason.as_deref()),
        queue_policy
            .as_ref()
            .and_then(|metadata| metadata.existing_job_id.as_deref()),
        queue_policy
            .as_ref()
            .and_then(|metadata| metadata.replaced_job_id.as_deref()),
        timestamp,
        timestamp_str_nanos(timestamp),
    ],
)?;
    let new_fts = fts_row_for_job(connection, service, job_type, id)?;
    replace_fts_row(connection, old_fts.as_ref(), new_fts.as_ref())?;
    Ok(())
}

pub(crate) fn get_job_metadata_from_connection(
    connection: &Connection,
    service: &str,
    job_type: &str,
    id: &str,
) -> Result<Option<JobProjectionMetadata>, SqliteJobsStoreError> {
    Ok(connection
        .query_row(
            r#"
            SELECT concurrency_key, concurrency_key_hash, concurrency_instance_id,
                   concurrency_heartbeat_at, concurrency_lease_expires_at,
                   concurrency_stale_takeover_count, queue_policy_outcome,
                   queue_policy_reason, queue_policy_existing_job_id,
                   queue_policy_replaced_job_id
            FROM jobs_metadata_projection
            WHERE service = ?1 AND job_type = ?2 AND id = ?3
            "#,
            params![service, job_type, id],
            metadata_from_row,
        )
        .optional()?)
}

pub(crate) fn get_job_by_global_id_from_connection(
    connection: &Connection,
    id: &str,
) -> Result<Option<Job>, SqliteJobsStoreError> {
    connection
        .query_row(
            "SELECT job_json FROM jobs_projection WHERE id = ?1",
            params![id],
            |row| row.get::<_, String>(0),
        )
        .optional()?
        .map(|json| decode_job_json(&json))
        .transpose()
}

pub(crate) fn project_timeline_event_on_connection(
    connection: &Connection,
    event: &JobEvent,
    raw_event: &serde_json::Value,
    projected: Option<bool>,
    reason: Option<&str>,
    source_sequence: Option<i64>,
) -> Result<(), SqliteJobsStoreError> {
    let raw_event_json =
        serde_json::to_string(raw_event).map_err(|error| SqliteJobsStoreError::EncodeJson {
            model: "job raw event",
            details: error.to_string(),
        })?;
    let progress_json = event
        .progress
        .as_ref()
        .map(serde_json::to_string)
        .transpose()
        .map_err(|error| SqliteJobsStoreError::EncodeJson {
            model: "job event progress",
            details: error.to_string(),
        })?;
    let logs_json = event
        .logs
        .as_ref()
        .map(serde_json::to_string)
        .transpose()
        .map_err(|error| SqliteJobsStoreError::EncodeJson {
            model: "job event logs",
            details: error.to_string(),
        })?;
    let admin_reason = event
        .admin_action
        .as_ref()
        .and_then(|action| action.reason.as_deref());
    let message = event
        .progress
        .as_ref()
        .and_then(|progress| progress.message.as_deref())
        .or(admin_reason);
    let sequence = connection.query_row(
        r#"
        SELECT COALESCE(MAX(sequence), 0) + 1
        FROM jobs_events_projection
        WHERE service = ?1 AND job_type = ?2 AND id = ?3
        "#,
        params![event.service, event.job_type, event.job_id],
        |row| row.get::<_, i64>(0),
    )?;
    connection.execute(
        r#"
        INSERT INTO jobs_events_projection
            (service, job_type, id, sequence, event_type, state, previous_state,
             timestamp, timestamp_nanos, tries, message, error_message, progress_json,
             logs_json, worker_instance_id, raw_event_json, projected, reason,
             source_sequence)
        VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18,
                ?19)
        "#,
        params![
            event.service,
            event.job_type,
            event.job_id,
            sequence,
            event.event_type.as_token(),
            job_state_token(event.state),
            event.previous_state.map(job_state_token),
            event.timestamp,
            timestamp_str_nanos(&event.timestamp),
            sql_u64(event.tries),
            message,
            event.error.as_deref(),
            progress_json,
            logs_json,
            event
                .concurrency
                .as_ref()
                .and_then(|value| value.instance_id.as_deref()),
            raw_event_json,
            projected.map(i64::from),
            reason,
            source_sequence,
        ],
    )?;
    Ok(())
}

pub(crate) fn project_wait_edge_on_connection(
    connection: &Connection,
    event: &JobEvent,
) -> Result<(), SqliteJobsStoreError> {
    if trellis_rs::jobs::is_terminal(event.state) {
        connection.execute(
            r#"
            DELETE FROM jobs_wait_projection
            WHERE service = ?1 AND job_type = ?2 AND id = ?3
            "#,
            params![event.service, event.job_type, event.job_id],
        )?;
        return Ok(());
    }

    match (event.event_type, event.wait_edge.as_ref()) {
        (JobEventType::Waiting, Some(wait_edge)) => {
            let wait_edge_json = serde_json::to_string(wait_edge).map_err(|error| {
                SqliteJobsStoreError::EncodeJson {
                    model: "job wait edge",
                    details: error.to_string(),
                }
            })?;
            connection.execute(
                r#"
                INSERT OR REPLACE INTO jobs_wait_projection
                    (service, job_type, id, wait_id, started_at, target_kind, target_id,
                     target_service, target_type, wait_edge_json)
                VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)
                "#,
                params![
                    event.service,
                    event.job_type,
                    event.job_id,
                    wait_edge.id,
                    wait_edge.started_at,
                    wait_target_kind_token(wait_edge.target.kind),
                    wait_edge
                        .target
                        .id
                        .as_deref()
                        .or(wait_edge.target.operation_id.as_deref()),
                    wait_edge.target.service.as_deref(),
                    wait_edge.target.target_type.as_deref(),
                    wait_edge_json,
                ],
            )?;
        }
        (JobEventType::Resumed, Some(wait_edge)) => {
            connection.execute(
                r#"
                DELETE FROM jobs_wait_projection
                WHERE service = ?1 AND job_type = ?2 AND id = ?3 AND wait_id = ?4
                "#,
                params![event.service, event.job_type, event.job_id, wait_edge.id],
            )?;
        }
        _ => {}
    }

    Ok(())
}

pub(crate) fn upsert_error_projection_on_connection(
    connection: &Connection,
    service: &str,
    job_type: &str,
    state: JobState,
    timestamp: &str,
    detail: &JobErrorDetail,
) -> Result<(), SqliteJobsStoreError> {
    connection.execute(
        r#"
        INSERT INTO jobs_error_projection
            (fingerprint, message, first_seen, first_seen_nanos, last_seen, last_seen_nanos,
             occurrence_count, sample_service, sample_job_type, sample_state)
        VALUES (?1, ?2, ?3, ?4, ?3, ?4, 1, ?5, ?6, ?7)
        ON CONFLICT(fingerprint) DO UPDATE SET
            last_seen = excluded.last_seen,
            last_seen_nanos = excluded.last_seen_nanos,
            occurrence_count = jobs_error_projection.occurrence_count + 1,
            sample_service = excluded.sample_service,
            sample_job_type = excluded.sample_job_type,
            sample_state = excluded.sample_state
        "#,
        params![
            detail.fingerprint,
            detail.message,
            timestamp,
            timestamp_str_nanos(timestamp),
            service,
            job_type,
            job_state_token(state),
        ],
    )?;
    Ok(())
}

pub(super) fn timeline_event_from_row(
    row: &rusqlite::Row<'_>,
) -> rusqlite::Result<JobTimelineEvent> {
    Ok(JobTimelineEvent {
        sequence: row.get::<_, i64>(0).ok().and_then(i64_to_u64).unwrap_or(0),
        event_type: row.get(1)?,
        state: row.get(2)?,
        previous_state: row.get(3)?,
        timestamp: row.get(4)?,
        tries: row.get::<_, i64>(5).ok().and_then(i64_to_u64).unwrap_or(0),
        message: row.get(6)?,
        error_message: row.get(7)?,
        progress_json: row.get(8)?,
        logs_json: row.get(9)?,
        worker_instance_id: row.get(10)?,
        raw_event_json: row.get(11)?,
        projected: row.get::<_, Option<i64>>(12)?.map(|value| value != 0),
        reason: row.get(13)?,
    })
}

pub(super) fn list_current_waits_on_connection(
    connection: &Connection,
    id: &str,
) -> Result<Vec<JobWaitProjection>, SqliteJobsStoreError> {
    let mut statement = connection.prepare(
        r#"
        SELECT service, job_type, id, wait_edge_json
        FROM jobs_wait_projection
        WHERE id = ?1
        ORDER BY started_at ASC, wait_id ASC
        "#,
    )?;
    let rows = statement.query_map(params![id], wait_projection_from_row)?;
    rows.collect::<Result<Vec<_>, _>>()
        .map_err(SqliteJobsStoreError::from)
}

pub(super) fn wait_projection_from_row(
    row: &rusqlite::Row<'_>,
) -> rusqlite::Result<JobWaitProjection> {
    let wait_edge_json: String = row.get(3)?;
    let wait_edge = serde_json::from_str(&wait_edge_json).map_err(|error| {
        rusqlite::Error::FromSqlConversionFailure(3, rusqlite::types::Type::Text, Box::new(error))
    })?;
    Ok(JobWaitProjection {
        service: row.get(0)?,
        job_type: row.get(1)?,
        job_id: row.get(2)?,
        wait_edge,
    })
}

pub(super) fn attach_waits_to_entries(
    connection: &Connection,
    entries: &mut [JobsWorkbenchEntry],
) -> Result<(), SqliteJobsStoreError> {
    for entry in entries {
        entry.waiting_on = list_current_waits_on_connection(connection, &entry.job.id)?
            .into_iter()
            .map(|wait| wait.wait_edge)
            .collect();
    }
    Ok(())
}

pub(super) fn error_projection_from_row(
    row: &rusqlite::Row<'_>,
) -> rusqlite::Result<JobErrorProjection> {
    Ok(JobErrorProjection {
        fingerprint: row.get(0)?,
        message: row.get(1)?,
        first_seen: row.get(2)?,
        last_seen: row.get(3)?,
        occurrence_count: row.get::<_, i64>(4).ok().and_then(i64_to_u64).unwrap_or(0),
        sample_service: row.get(5)?,
        sample_job_type: row.get(6)?,
        sample_state: row.get(7)?,
    })
}

#[derive(Debug, Clone)]
pub(super) struct SearchFtsRow {
    rowid: i64,
    service: String,
    job_type: String,
    id: String,
    state: String,
    request_id: Option<String>,
    trace_id: Option<String>,
    traceparent: Option<String>,
    concurrency_key: Option<String>,
    queue_policy_reason: Option<String>,
    progress_text: Option<String>,
    log_text: Option<String>,
    error_text: Option<String>,
}

pub(super) fn fts_row_for_job(
    connection: &Connection,
    service: &str,
    job_type: &str,
    id: &str,
) -> Result<Option<SearchFtsRow>, SqliteJobsStoreError> {
    connection
        .query_row(
            fts_row_select_sql("WHERE j.service = ?1 AND j.job_type = ?2 AND j.id = ?3"),
            params![service, job_type, id],
            fts_row_from_query_row,
        )
        .optional()
        .map_err(SqliteJobsStoreError::from)
}

pub(super) fn fts_row_select_sql(where_sql: &str) -> &'static str {
    match where_sql {
        "" => {
            r#"
            SELECT j.rowid, j.service, j.job_type, j.id, j.state, j.request_id, j.trace_id,
                   j.traceparent, m.concurrency_key, m.queue_policy_reason, j.job_json
            FROM jobs_projection j
            LEFT JOIN jobs_metadata_projection m
              ON m.service = j.service AND m.job_type = j.job_type AND m.id = j.id
            "#
        }
        _ => {
            r#"
            SELECT j.rowid, j.service, j.job_type, j.id, j.state, j.request_id, j.trace_id,
                   j.traceparent, m.concurrency_key, m.queue_policy_reason, j.job_json
            FROM jobs_projection j
            LEFT JOIN jobs_metadata_projection m
              ON m.service = j.service AND m.job_type = j.job_type AND m.id = j.id
            WHERE j.service = ?1 AND j.job_type = ?2 AND j.id = ?3
            "#
        }
    }
}

pub(super) fn fts_row_from_query_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<SearchFtsRow> {
    let job_json = row.get::<_, String>(10)?;
    let job = serde_json::from_str::<Job>(&job_json).map_err(|error| {
        rusqlite::Error::FromSqlConversionFailure(10, rusqlite::types::Type::Text, Box::new(error))
    })?;
    Ok(SearchFtsRow {
        rowid: row.get(0)?,
        service: row.get(1)?,
        job_type: row.get(2)?,
        id: row.get(3)?,
        state: row.get(4)?,
        request_id: row.get(5)?,
        trace_id: row.get(6)?,
        traceparent: row.get(7)?,
        concurrency_key: row.get(8)?,
        queue_policy_reason: row.get(9)?,
        progress_text: job.progress.as_ref().map(|progress| {
            [progress.step.as_deref(), progress.message.as_deref()]
                .into_iter()
                .flatten()
                .collect::<Vec<_>>()
                .join(" ")
        }),
        log_text: job.logs.as_ref().map(|logs| {
            logs.iter()
                .map(|log| format!("{:?} {}", log.level, log.message))
                .collect::<Vec<_>>()
                .join(" ")
        }),
        error_text: job.last_error,
    })
}

pub(super) fn replace_fts_row(
    connection: &Connection,
    old: Option<&SearchFtsRow>,
    new: Option<&SearchFtsRow>,
) -> Result<(), SqliteJobsStoreError> {
    if let Some(old) = old {
        connection.execute(
            r#"
            INSERT INTO jobs_search_fts(jobs_search_fts, rowid, service, job_type, id, state,
                request_id, trace_id, traceparent, concurrency_key, queue_policy_reason,
                progress_text, log_text, error_text)
            VALUES('delete', ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)
            "#,
            fts_params(old),
        )?;
    }
    if let Some(new) = new {
        insert_fts_row(connection, new)?;
    }
    Ok(())
}

pub(super) fn insert_fts_row(
    connection: &Connection,
    row: &SearchFtsRow,
) -> Result<(), SqliteJobsStoreError> {
    connection.execute(
        r#"
        INSERT INTO jobs_search_fts(rowid, service, job_type, id, state, request_id, trace_id,
            traceparent, concurrency_key, queue_policy_reason, progress_text, log_text, error_text)
        VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)
        "#,
        fts_params(row),
    )?;
    Ok(())
}

pub(super) fn fts_params(row: &SearchFtsRow) -> [SqlValue; 13] {
    [
        SqlValue::Integer(row.rowid),
        SqlValue::Text(row.service.clone()),
        SqlValue::Text(row.job_type.clone()),
        SqlValue::Text(row.id.clone()),
        SqlValue::Text(row.state.clone()),
        option_text_value(&row.request_id),
        option_text_value(&row.trace_id),
        option_text_value(&row.traceparent),
        option_text_value(&row.concurrency_key),
        option_text_value(&row.queue_policy_reason),
        option_text_value(&row.progress_text),
        option_text_value(&row.log_text),
        option_text_value(&row.error_text),
    ]
}

pub(super) fn option_text_value(value: &Option<String>) -> SqlValue {
    value
        .as_ref()
        .map_or(SqlValue::Null, |value| SqlValue::Text(value.clone()))
}

pub(super) fn metadata_from_row(
    row: &rusqlite::Row<'_>,
) -> rusqlite::Result<JobProjectionMetadata> {
    let key = row.get::<_, Option<String>>(0)?;
    let key_hash = row.get::<_, Option<String>>(1)?;
    let concurrency = match (key, key_hash) {
        (Some(key), Some(key_hash)) => Some(JobConcurrencyMetadata {
            key,
            key_hash,
            instance_id: row.get(2)?,
            heartbeat_at: row.get(3)?,
            lease_expires_at: row.get(4)?,
            stale_takeover_count: row.get::<_, Option<i64>>(5)?.and_then(i64_to_u64),
        }),
        _ => None,
    };
    let queue_policy = row
        .get::<_, Option<String>>(6)?
        .map(|outcome| JobQueuePolicyMetadata {
            outcome,
            reason: row.get::<_, Option<String>>(7).ok().flatten(),
            existing_job_id: row.get::<_, Option<String>>(8).ok().flatten(),
            replaced_job_id: row.get::<_, Option<String>>(9).ok().flatten(),
        });
    Ok(JobProjectionMetadata {
        concurrency,
        queue_policy,
    })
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

pub(super) fn decode_job_json(json: &str) -> Result<Job, SqliteJobsStoreError> {
    serde_json::from_str(json).map_err(|error| SqliteJobsStoreError::DecodeJson {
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
