//! Metadata and watermark queries for `trellis_events.projection_checkpoints`.

use serde_json::json;
use sqlx::{PgExecutor, PgPool};

use crate::storage::{now_timestamp_string, EventsStoreError};

use super::{sql_sequence, u64_from_i64};

/// Seed initial projection checkpoint and metadata row for `tenant_id`.
pub(crate) async fn initialize_tenant(
    pool: &PgPool,
    tenant_id: &str,
) -> Result<(), EventsStoreError> {
    let initial_metadata = json!({
        "projection_id": format!("{}-{}", std::process::id(), now_timestamp_string()),
        "observed_sequence": "0",
        "retention_gap_sequence": "0",
        "complete_since_sequence": "0",
        "complete_since": "",
        "pruned_through_sequence": "0",
        "pruned_before": "",
    });
    sqlx::query!(
        r#"
        INSERT INTO trellis_events.projection_checkpoints (
            tenant_id, events_stream_sequence, dlq_stream_sequence, metadata
        )
        VALUES ($1, 0, 0, $2)
        ON CONFLICT (tenant_id) DO NOTHING
        "#,
        tenant_id,
        initial_metadata,
    )
    .execute(pool)
    .await?;
    Ok(())
}

/// Return the tenant's stable projection id, initializing tenant metadata if absent.
pub(crate) async fn projection_id(
    pool: &PgPool,
    tenant_id: &str,
) -> Result<String, EventsStoreError> {
    if let Some(Some(value)) = sqlx::query_scalar!(
        r#"
        SELECT metadata->>'projection_id'
        FROM trellis_events.projection_checkpoints
        WHERE tenant_id = $1
        "#,
        tenant_id,
    )
    .fetch_optional(pool)
    .await?
    {
        return Ok(value);
    }
    initialize_tenant(pool, tenant_id).await?;
    let value = sqlx::query_scalar!(
        r#"
        SELECT COALESCE(metadata->>'projection_id', '') AS "projection_id!"
        FROM trellis_events.projection_checkpoints
        WHERE tenant_id = $1
        "#,
        tenant_id,
    )
    .fetch_one(pool)
    .await?;
    Ok(value)
}

pub(crate) async fn projected_through_sequence<'e, E>(
    executor: E,
    tenant_id: &str,
) -> Result<u64, EventsStoreError>
where
    E: PgExecutor<'e>,
{
    let sequence = sqlx::query_scalar!(
        r#"
        SELECT events_stream_sequence
        FROM trellis_events.projection_checkpoints
        WHERE tenant_id = $1
        "#,
        tenant_id,
    )
    .fetch_optional(executor)
    .await?;
    Ok(sequence.map(u64_from_i64).unwrap_or_default())
}

pub(crate) async fn set_projected_through_sequence<'e, E>(
    executor: E,
    tenant_id: &str,
    sequence: u64,
) -> Result<(), EventsStoreError>
where
    E: PgExecutor<'e>,
{
    let seq_i64 = sql_sequence(sequence)?;
    sqlx::query!(
        r#"
        INSERT INTO trellis_events.projection_checkpoints (tenant_id, events_stream_sequence)
        VALUES ($1, $2)
        ON CONFLICT (tenant_id) DO UPDATE
        SET events_stream_sequence = EXCLUDED.events_stream_sequence
        "#,
        tenant_id,
        seq_i64,
    )
    .execute(executor)
    .await?;
    Ok(())
}

pub(crate) async fn metadata_sequence<'e, E>(
    executor: E,
    tenant_id: &str,
    key: &str,
) -> Result<u64, EventsStoreError>
where
    E: PgExecutor<'e>,
{
    let value = sqlx::query_scalar!(
        r#"
        SELECT metadata->>$2
        FROM trellis_events.projection_checkpoints
        WHERE tenant_id = $1
        "#,
        tenant_id,
        key,
    )
    .fetch_optional(executor)
    .await?;
    Ok(value
        .flatten()
        .and_then(|raw| raw.parse::<u64>().ok())
        .unwrap_or_default())
}

pub(crate) async fn metadata_text<'e, E>(
    executor: E,
    tenant_id: &str,
    key: &str,
) -> Result<String, EventsStoreError>
where
    E: PgExecutor<'e>,
{
    let value = sqlx::query_scalar!(
        r#"
        SELECT metadata->>$2
        FROM trellis_events.projection_checkpoints
        WHERE tenant_id = $1
        "#,
        tenant_id,
        key,
    )
    .fetch_optional(executor)
    .await?;
    Ok(value.flatten().unwrap_or_default())
}

pub(crate) async fn set_metadata<'e, E>(
    executor: E,
    tenant_id: &str,
    key: &str,
    value: &str,
) -> Result<(), EventsStoreError>
where
    E: PgExecutor<'e>,
{
    let patch = json!({ key: value });
    sqlx::query!(
        r#"
        INSERT INTO trellis_events.projection_checkpoints (tenant_id, metadata)
        VALUES ($1, $2)
        ON CONFLICT (tenant_id) DO UPDATE
        SET metadata = trellis_events.projection_checkpoints.metadata || EXCLUDED.metadata
        "#,
        tenant_id,
        patch,
    )
    .execute(executor)
    .await?;
    Ok(())
}

pub(crate) async fn raise_observed<'e, E>(
    executor: E,
    tenant_id: &str,
    stream_sequence: u64,
) -> Result<(), EventsStoreError>
where
    E: PgExecutor<'e>,
{
    let seq_i64 = sql_sequence(stream_sequence)?;
    let initial = json!({ "observed_sequence": stream_sequence.to_string() });
    sqlx::query!(
        r#"
        INSERT INTO trellis_events.projection_checkpoints (tenant_id, metadata)
        VALUES ($1, $2)
        ON CONFLICT (tenant_id) DO UPDATE
        SET metadata = jsonb_set(
            trellis_events.projection_checkpoints.metadata,
            '{observed_sequence}',
            to_jsonb(
                GREATEST(
                    COALESCE(
                        (trellis_events.projection_checkpoints.metadata->>'observed_sequence')::BIGINT,
                        0
                    ),
                    $3
                )::TEXT
            ),
            true
        )
        "#,
        tenant_id,
        initial,
        seq_i64,
    )
    .execute(executor)
    .await?;
    Ok(())
}

/// Move contiguous projection progress over the projected rows that follow it.
pub(crate) async fn advance_projected_through(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    tenant_id: &str,
) -> Result<(), EventsStoreError> {
    let mut through = projected_through_sequence(&mut **tx, tenant_id).await?;
    let sequences = sqlx::query_scalar!(
        r#"
        SELECT stream_sequence
        FROM trellis_events.events
        WHERE tenant_id = $1 AND stream_sequence > $2
        ORDER BY stream_sequence
        "#,
        tenant_id,
        sql_sequence(through)?,
    )
    .fetch_all(&mut **tx)
    .await?;

    for sequence in sequences {
        let sequence = u64_from_i64(sequence);
        if sequence != through + 1 {
            break;
        }
        through = sequence;
    }
    set_projected_through_sequence(&mut **tx, tenant_id, through).await
}

/// Account for every unstored sequence through `sequence` as permanently missing.
pub(crate) async fn record_missing_through(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    tenant_id: &str,
    sequence: u64,
) -> Result<(), EventsStoreError> {
    if projected_through_sequence(&mut **tx, tenant_id).await? >= sequence {
        return Ok(());
    }
    mark_gap(tx, tenant_id, sequence.saturating_add(1)).await?;
    set_projected_through_sequence(&mut **tx, tenant_id, sequence).await?;
    raise_observed(&mut **tx, tenant_id, sequence).await?;
    advance_projected_through(tx, tenant_id).await
}

/// Record that history is complete only from `complete_from` onward.
pub(crate) async fn mark_gap(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    tenant_id: &str,
    complete_from: u64,
) -> Result<(), EventsStoreError> {
    if metadata_sequence(&mut **tx, tenant_id, "retention_gap_sequence").await? >= complete_from {
        return Ok(());
    }
    let first_complete = sqlx::query!(
        r#"
        SELECT stream_sequence, event_time
        FROM trellis_events.events
        WHERE tenant_id = $1 AND stream_sequence >= $2
        ORDER BY stream_sequence
        LIMIT 1
        "#,
        tenant_id,
        sql_sequence(complete_from)?,
    )
    .fetch_optional(&mut **tx)
    .await?;

    let (complete_sequence, complete_since) = first_complete
        .map(|row| (u64_from_i64(row.stream_sequence), row.event_time))
        .unwrap_or_default();

    let patch = json!({
        "retention_gap_sequence": complete_from.to_string(),
        "complete_since_sequence": complete_sequence.to_string(),
        "complete_since": complete_since,
    });
    sqlx::query!(
        r#"
        INSERT INTO trellis_events.projection_checkpoints (tenant_id, metadata)
        VALUES ($1, $2)
        ON CONFLICT (tenant_id) DO UPDATE
        SET metadata = trellis_events.projection_checkpoints.metadata || EXCLUDED.metadata
        "#,
        tenant_id,
        patch,
    )
    .execute(&mut **tx)
    .await?;
    Ok(())
}
