//! Dead-letter projection, query, inspection, and retention queries for `trellis_events`.

use std::collections::{BTreeMap, HashMap};

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sqlx::{PgExecutor, PgPool, Postgres, QueryBuilder};
use time::OffsetDateTime;

use crate::dead_letters::{
    dead_letter_id, DeadLetterCause, DeadLetterState, DeadLetterTransition, OriginalEvent,
};
use crate::storage::{now_timestamp_string, EventsStoreError};
use crate::telemetry::DlqTelemetrySnapshot;

use super::{sanitize_pg_json, sanitize_pg_text, sql_sequence, timestamp_nanos, u64_from_i64};

/// Verification status of a dead letter whose original retention removed.
const REMOVED_ORIGINAL_STATUS: &str = "unavailable: removed by retention";

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ProjectedTransitionEntry {
    journal_sequence: u64,
    revision: u64,
    state: String,
    occurred_at: String,
}

#[derive(sqlx::FromRow)]
struct DeadLetterSummaryRow {
    id: String,
    resource_id: String,
    revision: i64,
    generation: i64,
    state: String,
    updated_at: String,
    original_stream: String,
    original_sequence: i64,
    deliveries: i64,
    last_error: Option<String>,
}

impl DeadLetterSummaryRow {
    fn into_json(self) -> Value {
        json!({
            "deadLetterId": self.id,
            "resourceId": self.resource_id,
            "revision": u64_from_i64(self.revision),
            "generation": u64_from_i64(self.generation),
            "state": self.state,
            "updatedAt": self.updated_at,
            "originalStream": self.original_stream,
            "originalSequence": u64_from_i64(self.original_sequence),
            "deliveries": u64_from_i64(self.deliveries),
            "lastError": self.last_error,
        })
    }
}

pub(crate) async fn dead_letter_checkpoint<'e, E>(
    executor: E,
    tenant_id: &str,
) -> Result<u64, EventsStoreError>
where
    E: PgExecutor<'e>,
{
    let sequence = sqlx::query_scalar!(
        r#"
        SELECT dlq_stream_sequence
        FROM trellis_events.projection_checkpoints
        WHERE tenant_id = $1
        "#,
        tenant_id,
    )
    .fetch_optional(executor)
    .await?;
    Ok(sequence.map(u64_from_i64).unwrap_or_default())
}

pub(crate) async fn settled_dead_letters_before(
    pool: &PgPool,
    tenant_id: &str,
    cutoff: OffsetDateTime,
    batch: u64,
) -> Result<Vec<(String, u64)>, EventsStoreError> {
    let cutoff_ns = i64::try_from(cutoff.unix_timestamp_nanos())
        .map_err(|_| EventsStoreError::InvalidTimestamp(cutoff.to_string()))?;
    let rows = sqlx::query!(
        r#"
        SELECT id, last_journal_sequence
        FROM trellis_events.consumer_dead_letters
        WHERE tenant_id = $1
          AND state IN ('resolved', 'dismissed')
          AND updated_at_ns < $2
        ORDER BY updated_at_ns, id
        LIMIT $3
        "#,
        tenant_id,
        cutoff_ns,
        sql_sequence(batch)?,
    )
    .fetch_all(pool)
    .await?;
    Ok(rows
        .into_iter()
        .map(|row| (row.id, u64_from_i64(row.last_journal_sequence)))
        .collect())
}

pub(crate) async fn remove_settled_dead_letter(
    pool: &PgPool,
    tenant_id: &str,
    id: &str,
    journal_sequence: u64,
) -> Result<bool, EventsStoreError> {
    let mut tx = pool.begin().await?;
    let removed = sqlx::query!(
        r#"
        DELETE FROM trellis_events.consumer_dead_letters
        WHERE tenant_id = $1
          AND id = $2
          AND last_journal_sequence = $3
          AND state IN ('resolved', 'dismissed')
        "#,
        tenant_id,
        id,
        sql_sequence(journal_sequence)?,
    )
    .execute(&mut *tx)
    .await?
    .rows_affected()
        > 0;
    if removed {
        sqlx::query!(
            r#"
            DELETE FROM trellis_events.consumer_dlq_commands
            WHERE tenant_id = $1 AND dead_letter_id = $2
            "#,
            tenant_id,
            id,
        )
        .execute(&mut *tx)
        .await?;
    }
    tx.commit().await?;
    Ok(removed)
}

pub(crate) async fn forget_purged_dead_letter_records(
    pool: &PgPool,
    tenant_id: &str,
    id: &str,
    journal_sequence: u64,
) -> Result<(), EventsStoreError> {
    let journal_sequence = sql_sequence(journal_sequence)?;
    let mut tx = pool.begin().await?;
    sqlx::query!(
        r#"
        UPDATE trellis_events.consumer_dead_letters
        SET original_stream = '',
            original_sequence = 0,
            event_id = NULL,
            subject = '',
            payload_bytes = ''::bytea,
            headers_json = '{}'::jsonb,
            api_id = NULL,
            event_name = NULL,
            context_digest = NULL,
            verification_status = $3,
            transitions = COALESCE(
                (
                    SELECT jsonb_agg(elem ORDER BY (elem->>'revision')::BIGINT)
                    FROM jsonb_array_elements(trellis_events.consumer_dead_letters.transitions) AS elem
                    WHERE (elem->>'journalSequence')::BIGINT > $4
                ),
                '[]'::jsonb
            )
        WHERE tenant_id = $1 AND id = $2
        "#,
        tenant_id,
        id,
        REMOVED_ORIGINAL_STATUS,
        journal_sequence,
    )
    .execute(&mut *tx)
    .await?;

    sqlx::query!(
        r#"
        DELETE FROM trellis_events.consumer_dlq_commands
        WHERE tenant_id = $1 AND dead_letter_id = $2 AND journal_sequence <= $3
        "#,
        tenant_id,
        id,
        journal_sequence,
    )
    .execute(&mut *tx)
    .await?;

    tx.commit().await?;
    Ok(())
}

pub(crate) async fn project_dead_letter(
    pool: &PgPool,
    tenant_id: &str,
    transition: &DeadLetterTransition,
    journal_sequence: u64,
) -> Result<(), EventsStoreError> {
    let journal_sequence_i64 = sql_sequence(journal_sequence)?;
    let revision = sql_sequence(transition.revision)?;
    let generation = sql_sequence(transition.generation)?;
    let deliveries = sql_sequence(transition.deliveries)?;
    let occurred_at_ns = timestamp_nanos(&transition.occurred_at)?;
    let original_record_sequence = sql_sequence(if transition.original_record_sequence == 0 {
        journal_sequence
    } else {
        transition.original_record_sequence
    })?;
    let transition_entry = ProjectedTransitionEntry {
        journal_sequence,
        revision: transition.revision,
        state: state_token(transition.state).to_owned(),
        occurred_at: transition.occurred_at.clone(),
    };
    let transition_patch = serde_json::to_value(vec![&transition_entry]).map_err(|error| {
        EventsStoreError::EncodeJson {
            model: "dead-letter transition",
            details: error.to_string(),
        }
    })?;

    let mut tx = pool.begin().await?;
    let checkpoint = dead_letter_checkpoint(&mut *tx, tenant_id).await?;
    if journal_sequence <= checkpoint {
        let projected_transitions = sqlx::query_scalar!(
            r#"
            SELECT transitions
            FROM trellis_events.consumer_dead_letters
            WHERE tenant_id = $1 AND id = $2
            "#,
            tenant_id,
            &transition.id,
        )
        .fetch_optional(&mut *tx)
        .await?;

        let matches_projected = projected_transitions
            .and_then(|value| serde_json::from_value::<Vec<ProjectedTransitionEntry>>(value).ok())
            .is_some_and(|entries| {
                entries.iter().any(|entry| {
                    entry.journal_sequence == journal_sequence
                        && entry.revision == transition.revision
                        && entry.state == state_token(transition.state)
                })
            });
        if matches_projected {
            tx.commit().await?;
            return Ok(());
        }
        return Err(EventsStoreError::ContradictoryDeadLetter {
            id: transition.id.clone(),
            details: format!(
                "journal sequence {journal_sequence} contradicts its projected checkpoint"
            ),
        });
    }

    let current = sqlx::query!(
        r#"
        SELECT resource_id, revision, generation, state,
               original_record_sequence, last_journal_sequence
        FROM trellis_events.consumer_dead_letters
        WHERE tenant_id = $1 AND id = $2
        "#,
        tenant_id,
        &transition.id,
    )
    .fetch_optional(&mut *tx)
    .await?;

    if let Some(current) = current {
        let current_revision = u64_from_i64(current.revision);
        let current_generation = u64_from_i64(current.generation);
        let current_original_sequence = u64_from_i64(current.original_record_sequence);
        let current_sequence = u64_from_i64(current.last_journal_sequence);

        if current_sequence == journal_sequence {
            if current.resource_id == transition.resource_id
                && current_revision == transition.revision
                && current_generation == transition.generation
                && current.state == state_token(transition.state)
                && current_original_sequence == u64_from_i64(original_record_sequence)
            {
                tx.commit().await?;
                return Ok(());
            }
            return Err(EventsStoreError::ContradictoryDeadLetter {
                id: transition.id.clone(),
                details: format!(
                    "journal sequence {current_sequence} conflicts with its projected state"
                ),
            });
        }
        if current.resource_id != transition.resource_id
            || transition.revision != current_revision + 1
            || transition.generation < current_generation
            || transition.previous_subject_sequence != current_sequence
            || transition.original_record_sequence != current_original_sequence
            || transition.original.is_some()
            || !legal_dead_letter_successor(&current.state, current_generation, transition)
        {
            return Err(EventsStoreError::ContradictoryDeadLetter {
                id: transition.id.clone(),
                details: format!(
                    "current revision/generation/sequence is \
                     {current_revision}/{current_generation}/{current_sequence}, incoming \
                     is {}/{}/{} after {}",
                    transition.revision,
                    transition.generation,
                    journal_sequence,
                    transition.previous_subject_sequence
                ),
            });
        }
        let replay_stream_sequence = transition
            .replay_stream_sequence
            .map(sql_sequence)
            .transpose()?;
        let last_error = transition.last_error.as_deref().map(sanitize_pg_text);
        sqlx::query!(
            r#"
            UPDATE trellis_events.consumer_dead_letters
            SET revision = $3,
                generation = $4,
                state = $5,
                updated_at = $6,
                updated_at_ns = $7,
                deliveries = $8,
                last_error = $9,
                replay_stream_sequence = $10,
                last_journal_sequence = $11,
                transitions = transitions || $12
            WHERE tenant_id = $1 AND id = $2
            "#,
            tenant_id,
            &transition.id,
            revision,
            generation,
            state_token(transition.state),
            &transition.occurred_at,
            occurred_at_ns,
            deliveries,
            last_error.as_deref(),
            replay_stream_sequence,
            journal_sequence_i64,
            transition_patch,
        )
        .execute(&mut *tx)
        .await?;
    } else {
        // Retention purges a dismissed entry's records through the
        // dismissal; a replay accepted meanwhile survives as the entry's
        // first record, without the original it can no longer have.
        let purged_survivor = transition.revision > 1
            && transition.original.is_none()
            && transition.original_record_sequence != 0
            && transition.state == DeadLetterState::ReplayPending
            && transition.cause == DeadLetterCause::ReplayRequested
            && transition.request_id.is_some()
            && transition.request_digest.is_some();
        let removed;
        let original = if purged_survivor {
            removed = OriginalEvent {
                stream: String::new(),
                sequence: 0,
                published_at: String::new(),
                event_id: None,
                subject: String::new(),
                payload_bytes: Vec::new(),
                headers: BTreeMap::new(),
                api_id: None,
                event_name: None,
                context_digest: None,
                verification_status: REMOVED_ORIGINAL_STATUS.to_owned(),
            };
            &removed
        } else {
            if transition.revision != 1 || transition.previous_subject_sequence != 0 {
                return Err(EventsStoreError::ContradictoryDeadLetter {
                    id: transition.id.clone(),
                    details: "first projected transition is not revision one".to_owned(),
                });
            }
            let original = transition.original.as_ref().ok_or_else(|| {
                EventsStoreError::ContradictoryDeadLetter {
                    id: transition.id.clone(),
                    details: "revision one has no original evidence".to_owned(),
                }
            })?;
            if transition.resource_id.is_empty()
                || transition.generation != 0
                || transition.state != DeadLetterState::Dead
                || transition.cause != DeadLetterCause::Exhausted
                || transition.request_id.is_some()
                || transition.request_digest.is_some()
                || transition.id
                    != dead_letter_id(&transition.resource_id, &original.stream, original.sequence)
            {
                return Err(EventsStoreError::ContradictoryDeadLetter {
                    id: transition.id.clone(),
                    details: "revision one has invalid identity or lifecycle fields".to_owned(),
                });
            }
            original
        };

        let mut headers_json = serde_json::to_value(&original.headers).map_err(|error| {
            EventsStoreError::EncodeJson {
                model: "dead-letter headers",
                details: error.to_string(),
            }
        })?;
        sanitize_pg_json(&mut headers_json);
        let event_id = original.event_id.as_deref().map(sanitize_pg_text);
        let subject = sanitize_pg_text(&original.subject);
        let context_digest = original.context_digest.as_deref().map(sanitize_pg_text);
        let last_error = transition.last_error.as_deref().map(sanitize_pg_text);
        let replay_stream_sequence = transition
            .replay_stream_sequence
            .map(sql_sequence)
            .transpose()?;
        sqlx::query!(
            r#"
            INSERT INTO trellis_events.consumer_dead_letters (
                tenant_id, id, resource_id, revision, generation, state,
                created_at, updated_at, updated_at_ns,
                original_stream, original_sequence, original_record_sequence,
                event_id, subject, payload_bytes, headers_json,
                api_id, event_name, context_digest, verification_status,
                deliveries, last_error, replay_stream_sequence, last_journal_sequence,
                transitions
            ) VALUES (
                $1, $2, $3, $4, $5, $6,
                $7, $7, $8,
                $9, $10, $11,
                $12, $13, $14, $15,
                $16, $17, $18, $19,
                $20, $21, $22, $23,
                $24
            )
            "#,
            tenant_id,
            &transition.id,
            &transition.resource_id,
            revision,
            generation,
            state_token(transition.state),
            &transition.occurred_at,
            occurred_at_ns,
            &original.stream,
            sql_sequence(original.sequence)?,
            original_record_sequence,
            event_id.as_deref(),
            subject.as_ref(),
            original.payload_bytes.as_slice(),
            headers_json,
            original.api_id.as_deref(),
            original.event_name.as_deref(),
            context_digest.as_deref(),
            &original.verification_status,
            deliveries,
            last_error.as_deref(),
            replay_stream_sequence,
            journal_sequence_i64,
            transition_patch,
        )
        .execute(&mut *tx)
        .await?;
    }

    if let (Some(request_id), Some(request_digest)) =
        (&transition.request_id, &transition.request_digest)
    {
        sqlx::query!(
            r#"
            INSERT INTO trellis_events.consumer_dlq_commands (
                tenant_id, request_id, request_digest, dead_letter_id,
                revision, generation, state, journal_sequence
            ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
            "#,
            tenant_id,
            request_id,
            request_digest,
            &transition.id,
            revision,
            generation,
            state_token(transition.state),
            journal_sequence_i64,
        )
        .execute(&mut *tx)
        .await?;
    }

    sqlx::query!(
        r#"
        INSERT INTO trellis_events.projection_checkpoints (tenant_id, dlq_stream_sequence)
        VALUES ($1, $2)
        ON CONFLICT (tenant_id) DO UPDATE
        SET dlq_stream_sequence = GREATEST(
            trellis_events.projection_checkpoints.dlq_stream_sequence,
            EXCLUDED.dlq_stream_sequence
        )
        "#,
        tenant_id,
        journal_sequence_i64,
    )
    .execute(&mut *tx)
    .await?;

    tx.commit().await?;
    Ok(())
}

pub(crate) async fn telemetry_snapshot(
    pool: &PgPool,
    tenant_id: &str,
) -> Result<DlqTelemetrySnapshot, EventsStoreError> {
    let rows = sqlx::query!(
        r#"
        SELECT state AS "state!", COUNT(*) AS "count!"
        FROM trellis_events.consumer_dead_letters
        WHERE tenant_id = $1
        GROUP BY state
        "#,
        tenant_id,
    )
    .fetch_all(pool)
    .await?;
    let mut snapshot = DlqTelemetrySnapshot::default();
    for row in rows {
        let count = u64_from_i64(row.count);
        match row.state.as_str() {
            "dead" | "open" => snapshot.open = count,
            "replayPending" | "replay_pending" => snapshot.replay_pending = count,
            "replaying" => snapshot.replaying = count,
            _ => {}
        }
    }
    Ok(snapshot)
}

pub(crate) async fn dead_letters_by_resource(
    pool: &PgPool,
    tenant_id: &str,
) -> Result<HashMap<String, u64>, EventsStoreError> {
    let rows = sqlx::query!(
        r#"
        SELECT resource_id AS "resource_id!", COUNT(*) AS "count!"
        FROM trellis_events.consumer_dead_letters
        WHERE tenant_id = $1 AND state = 'dead'
        GROUP BY resource_id
        "#,
        tenant_id,
    )
    .fetch_all(pool)
    .await?;
    Ok(rows
        .into_iter()
        .map(|row| (row.resource_id, u64_from_i64(row.count)))
        .collect())
}

pub(crate) async fn dead_letter_command(
    pool: &PgPool,
    tenant_id: &str,
    dead_letter_id: &str,
    request_id: &str,
) -> Result<Option<Value>, EventsStoreError> {
    let row = sqlx::query!(
        r#"
        SELECT request_digest, revision, generation, state, journal_sequence
        FROM trellis_events.consumer_dlq_commands
        WHERE tenant_id = $1 AND dead_letter_id = $2 AND request_id = $3
        "#,
        tenant_id,
        dead_letter_id,
        request_id,
    )
    .fetch_optional(pool)
    .await?;
    Ok(row.map(|row| {
        json!({
            "requestDigest": row.request_digest,
            "revision": u64_from_i64(row.revision),
            "generation": u64_from_i64(row.generation),
            "state": row.state,
            "journalSequence": u64_from_i64(row.journal_sequence),
        })
    }))
}

pub(crate) async fn reset_dead_letter_projection(
    pool: &PgPool,
    tenant_id: &str,
) -> Result<(), EventsStoreError> {
    let mut tx = pool.begin().await?;
    sqlx::query!(
        "DELETE FROM trellis_events.consumer_dlq_commands WHERE tenant_id = $1",
        tenant_id,
    )
    .execute(&mut *tx)
    .await?;
    sqlx::query!(
        "DELETE FROM trellis_events.consumer_dead_letters WHERE tenant_id = $1",
        tenant_id,
    )
    .execute(&mut *tx)
    .await?;
    let projection_id = format!("{}-{}", std::process::id(), now_timestamp_string());
    let patch = json!({ "projection_id": projection_id });
    sqlx::query!(
        r#"
        INSERT INTO trellis_events.projection_checkpoints (
            tenant_id, dlq_stream_sequence, metadata
        )
        VALUES ($1, 0, $2)
        ON CONFLICT (tenant_id) DO UPDATE
        SET dlq_stream_sequence = 0,
            metadata = trellis_events.projection_checkpoints.metadata || EXCLUDED.metadata
        "#,
        tenant_id,
        patch,
    )
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(())
}

pub(crate) async fn query_dead_letters(
    pool: &PgPool,
    tenant_id: &str,
    resource_id: Option<&str>,
    states: &[String],
    cursor: Option<&str>,
    limit: u64,
) -> Result<Value, EventsStoreError> {
    if limit == 0 || limit > 500 {
        return Err(EventsStoreError::InvalidCursor);
    }
    let mut digest_states = states.to_vec();
    digest_states.sort_unstable();
    digest_states.dedup();
    let query_digest = trellis_protocol::pagination_query_digest(
        "events.DeadLetters.Query",
        &json!({
            "resourceId": resource_id,
            "state": digest_states,
            "order": ["updatedAt:desc", "deadLetterId:asc"]
        }),
    )
    .map_err(|_| EventsStoreError::InvalidCursor)?;

    let mut builder = QueryBuilder::<Postgres>::new(
        "SELECT id, resource_id, revision, generation, state, updated_at, \
         original_stream, original_sequence, deliveries, last_error \
         FROM trellis_events.consumer_dead_letters WHERE tenant_id = ",
    );
    builder.push_bind(tenant_id);
    if let Some(resource_id) = resource_id {
        builder.push(" AND resource_id = ");
        builder.push_bind(resource_id);
    }
    if !states.is_empty() {
        builder.push(" AND state = ANY(");
        builder.push_bind(states);
        builder.push(")");
    }
    if let Some(cursor) = cursor {
        let (updated_at, id): (String, String) =
            trellis_protocol::decode_pagination_cursor(cursor, &query_digest)
                .map_err(|_| EventsStoreError::InvalidCursor)?;
        let updated_at_ns =
            timestamp_nanos(&updated_at).map_err(|_| EventsStoreError::InvalidCursor)?;
        builder.push(" AND (updated_at_ns < ");
        builder.push_bind(updated_at_ns);
        builder.push(" OR (updated_at_ns = ");
        builder.push_bind(updated_at_ns);
        builder.push(" AND id > ");
        builder.push_bind(id);
        builder.push("))");
    }
    builder.push(" ORDER BY updated_at_ns DESC, id ASC LIMIT ");
    builder.push_bind(sql_sequence(limit.saturating_add(1))?);

    let mut rows: Vec<Value> = builder
        .build_query_as::<DeadLetterSummaryRow>()
        .fetch_all(pool)
        .await?
        .into_iter()
        .map(DeadLetterSummaryRow::into_json)
        .collect();

    let next_cursor = if rows.len() > limit as usize {
        rows.pop();
        rows.last()
            .map(|row| {
                let updated_at = row
                    .get("updatedAt")
                    .and_then(Value::as_str)
                    .ok_or(EventsStoreError::InvalidCursor)?;
                let id = row
                    .get("deadLetterId")
                    .and_then(Value::as_str)
                    .ok_or(EventsStoreError::InvalidCursor)?;
                trellis_protocol::encode_pagination_cursor(&query_digest, &(updated_at, id))
                    .map_err(|_| EventsStoreError::InvalidCursor)
            })
            .transpose()?
    } else {
        None
    };
    Ok(json!({ "items": rows, "page": { "nextCursor": next_cursor } }))
}

pub(crate) async fn inspect_dead_letter(
    pool: &PgPool,
    tenant_id: &str,
    id: &str,
) -> Result<Option<Value>, EventsStoreError> {
    let row = sqlx::query!(
        r#"
        SELECT id, resource_id, revision, generation, state, updated_at,
               original_stream, original_sequence, deliveries, last_error,
               subject, payload_bytes, headers_json, verification_status,
               transitions
        FROM trellis_events.consumer_dead_letters
        WHERE tenant_id = $1 AND id = $2
        "#,
        tenant_id,
        id,
    )
    .fetch_optional(pool)
    .await?;

    let Some(row) = row else {
        return Ok(None);
    };
    let headers = serde_json::from_value::<BTreeMap<String, Vec<String>>>(row.headers_json)
        .unwrap_or_default()
        .into_iter()
        .map(|(name, values)| (name, values.join(",")))
        .collect::<BTreeMap<_, _>>();
    let mut transitions = serde_json::from_value::<Vec<ProjectedTransitionEntry>>(row.transitions)
        .unwrap_or_default();
    transitions.sort_by_key(|entry| entry.revision);
    let references: Vec<u64> = transitions
        .into_iter()
        .map(|entry| entry.journal_sequence)
        .collect();
    let summary = DeadLetterSummaryRow {
        id: row.id,
        resource_id: row.resource_id,
        revision: row.revision,
        generation: row.generation,
        state: row.state,
        updated_at: row.updated_at,
        original_stream: row.original_stream,
        original_sequence: row.original_sequence,
        deliveries: row.deliveries,
        last_error: row.last_error,
    }
    .into_json();

    Ok(Some(json!({
        "deadLetter": summary,
        "originalHeaders": headers,
        "originalPayload": row.payload_bytes,
        "originalSubject": row.subject,
        "transitionReferences": references,
        "verificationStatus": normalize_verification_status(&row.verification_status),
    })))
}

fn state_token(state: DeadLetterState) -> &'static str {
    match state {
        DeadLetterState::Dead => "dead",
        DeadLetterState::ReplayPending => "replayPending",
        DeadLetterState::Replaying => "replaying",
        DeadLetterState::Resolved => "resolved",
        DeadLetterState::Dismissed => "dismissed",
    }
}

fn legal_dead_letter_successor(
    current_state: &str,
    current_generation: u64,
    next: &DeadLetterTransition,
) -> bool {
    let is_command = matches!(
        next.cause,
        DeadLetterCause::ReplayRequested | DeadLetterCause::Dismissed
    );
    if is_command != (next.request_id.is_some() && next.request_digest.is_some()) {
        return false;
    }
    match (current_state, next.state, next.cause) {
        (
            "dead" | "dismissed",
            DeadLetterState::ReplayPending,
            DeadLetterCause::ReplayRequested,
        ) => next.generation == current_generation + 1 && next.replay_stream_sequence.is_none(),
        ("dead", DeadLetterState::Dismissed, DeadLetterCause::Dismissed) => {
            next.generation == current_generation
        }
        ("dead", DeadLetterState::Dead, DeadLetterCause::Exhausted) => {
            next.generation == current_generation
        }
        ("replayPending", DeadLetterState::Replaying, DeadLetterCause::ReplayDispatched) => {
            next.generation == current_generation && next.replay_stream_sequence.is_some()
        }
        (
            "replayPending" | "replaying",
            DeadLetterState::Resolved,
            DeadLetterCause::ReplaySucceeded,
        )
        | (
            "replayPending" | "replaying",
            DeadLetterState::Dead,
            DeadLetterCause::Exhausted | DeadLetterCause::ReplayUnreplayable,
        ) => next.generation == current_generation,
        _ => false,
    }
}

fn normalize_verification_status(status: &str) -> &'static str {
    if status == "verified" {
        "verified"
    } else if status.contains("revoked") {
        "revoked"
    } else if status.contains("unavailable") {
        "unavailable"
    } else {
        "invalid"
    }
}
