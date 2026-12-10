//! Event projection, query, inspection, metrics, retention, and diagnostics queries.

use std::collections::BTreeMap;

use base64::{engine::general_purpose::STANDARD, Engine as _};
use serde_json::{json, Value};
use sqlx::{PgPool, Postgres, QueryBuilder};
use time::format_description::well_known::Rfc3339;
use time::OffsetDateTime;

use crate::storage::{EventsFilter, EventsStoreError, ProjectedEvent};

use super::dead_letters::dead_letter_checkpoint;
use super::metadata::{
    advance_projected_through, mark_gap, metadata_sequence, metadata_text,
    projected_through_sequence, raise_observed, record_missing_through, set_metadata,
    set_projected_through_sequence,
};
use super::{sql_sequence, timestamp_nanos, u64_from_i64};

#[derive(sqlx::FromRow)]
struct EventSummaryRow {
    stream_sequence: i64,
    event_id: Option<String>,
    event_time: String,
    subject: String,
    owner_contract_id: Option<String>,
    owner_event_name: Option<String>,
    resolution: String,
    verification_status: String,
    publisher_kind: Option<String>,
    publisher_deployment_id: Option<String>,
    publisher_instance_id: Option<String>,
    publisher_participant_id: Option<String>,
    publisher_principal_id: Option<String>,
    publisher_connection_id: Option<String>,
    publisher_login_session_id: Option<String>,
    authorization_context_digest: Option<String>,
    trace_id: Option<String>,
    payload_size_bytes: i64,
    headers_json: Value,
}

impl EventSummaryRow {
    fn into_json(self) -> Value {
        let header_count = self
            .headers_json
            .as_object()
            .map(serde_json::Map::len)
            .unwrap_or(0);
        json!({
            "eventId": self.event_id.unwrap_or_default(),
            "eventTime": self.event_time,
            "streamSequence": u64_from_i64(self.stream_sequence),
            "subject": self.subject,
            "ownerContractId": self.owner_contract_id,
            "ownerEventName": self.owner_event_name,
            "resolution": self.resolution,
            "verificationStatus": self.verification_status,
            "publisherKind": self.publisher_kind,
            "publisherDeploymentId": self.publisher_deployment_id,
            "publisherInstanceId": self.publisher_instance_id,
            "publisherParticipantId": self.publisher_participant_id,
            "publisherPrincipalId": self.publisher_principal_id,
            "publisherConnectionId": self.publisher_connection_id,
            "publisherLoginSessionId": self.publisher_login_session_id,
            "authorizationContextDigest": self.authorization_context_digest,
            "traceId": self.trace_id,
            "payloadSizeBytes": u64_from_i64(self.payload_size_bytes),
            "headerCount": header_count,
        })
    }
}

struct EventInspectRow {
    stream_sequence: i64,
    event_id: Option<String>,
    event_time: String,
    subject: String,
    owner_contract_id: Option<String>,
    owner_event_name: Option<String>,
    resolution: String,
    verification_status: String,
    publisher_kind: Option<String>,
    publisher_deployment_id: Option<String>,
    publisher_instance_id: Option<String>,
    publisher_participant_id: Option<String>,
    publisher_principal_id: Option<String>,
    publisher_connection_id: Option<String>,
    publisher_login_session_id: Option<String>,
    authorization_context_digest: Option<String>,
    trace_id: Option<String>,
    payload_size_bytes: i64,
    payload_bytes: Vec<u8>,
    headers_json: Value,
}

impl EventInspectRow {
    fn into_json(self) -> Value {
        let headers_map =
            serde_json::from_value::<BTreeMap<String, Vec<String>>>(self.headers_json.clone())
                .unwrap_or_default()
                .into_iter()
                .map(|(name, values)| (name, values.join(",")))
                .collect::<BTreeMap<_, _>>();
        let summary = EventSummaryRow {
            stream_sequence: self.stream_sequence,
            event_id: self.event_id,
            event_time: self.event_time,
            subject: self.subject,
            owner_contract_id: self.owner_contract_id,
            owner_event_name: self.owner_event_name,
            resolution: self.resolution,
            verification_status: self.verification_status,
            publisher_kind: self.publisher_kind,
            publisher_deployment_id: self.publisher_deployment_id,
            publisher_instance_id: self.publisher_instance_id,
            publisher_participant_id: self.publisher_participant_id,
            publisher_principal_id: self.publisher_principal_id,
            publisher_connection_id: self.publisher_connection_id,
            publisher_login_session_id: self.publisher_login_session_id,
            authorization_context_digest: self.authorization_context_digest,
            trace_id: self.trace_id,
            payload_size_bytes: self.payload_size_bytes,
            headers_json: self.headers_json,
        }
        .into_json();
        json!({
            "event": {
                "row": summary,
                "headers": headers_map,
                "payload": STANDARD.encode(self.payload_bytes),
            }
        })
    }
}

pub(crate) async fn contains_stream_sequence(
    pool: &PgPool,
    tenant_id: &str,
    stream_sequence: u64,
) -> Result<bool, EventsStoreError> {
    let seq_i64 = sql_sequence(stream_sequence)?;
    // A sequence the retention policy removed was recorded once; a late
    // redelivery must not bring it back.
    if stream_sequence <= metadata_sequence(pool, tenant_id, "pruned_through_sequence").await? {
        return Ok(true);
    }
    let exists = sqlx::query_scalar!(
        r#"
        SELECT EXISTS(
            SELECT 1
            FROM trellis_events.events
            WHERE tenant_id = $1 AND stream_sequence = $2
        ) AS "exists!"
        "#,
        tenant_id,
        seq_i64,
    )
    .fetch_one(pool)
    .await?;
    Ok(exists)
}

pub(crate) async fn prune_history(
    pool: &PgPool,
    tenant_id: &str,
    cutoff: OffsetDateTime,
    batch: u64,
) -> Result<u64, EventsStoreError> {
    let cutoff_ns = i64::try_from(cutoff.unix_timestamp_nanos())
        .map_err(|_| EventsStoreError::InvalidTimestamp(cutoff.to_string()))?;
    let mut tx = pool.begin().await?;
    let projected_through = projected_through_sequence(&mut *tx, tenant_id).await?;
    let candidates = sqlx::query!(
        r#"
        SELECT stream_sequence, projected_at_ns
        FROM trellis_events.events
        WHERE tenant_id = $1 AND stream_sequence <= $2
        ORDER BY stream_sequence
        LIMIT $3
        "#,
        tenant_id,
        sql_sequence(projected_through)?,
        sql_sequence(batch)?,
    )
    .fetch_all(&mut *tx)
    .await?;

    let mut removed = 0_u64;
    let mut through = None;
    for row in candidates {
        if row.projected_at_ns >= cutoff_ns {
            break;
        }
        through = Some(u64_from_i64(row.stream_sequence));
        removed += 1;
    }
    let Some(through) = through else {
        return Ok(0);
    };
    sqlx::query!(
        r#"
        DELETE FROM trellis_events.events
        WHERE tenant_id = $1 AND stream_sequence <= $2
        "#,
        tenant_id,
        sql_sequence(through)?,
    )
    .execute(&mut *tx)
    .await?;

    if metadata_sequence(&mut *tx, tenant_id, "pruned_through_sequence").await? < through {
        set_metadata(
            &mut *tx,
            tenant_id,
            "pruned_through_sequence",
            &through.to_string(),
        )
        .await?;
    }
    let pruned_before = cutoff
        .format(&Rfc3339)
        .map_err(|_| EventsStoreError::InvalidTimestamp(cutoff.to_string()))?;
    set_metadata(&mut *tx, tenant_id, "pruned_before", &pruned_before).await?;
    tx.commit().await?;
    Ok(removed)
}

pub(crate) async fn prune_subject_events(
    pool: &PgPool,
    tenant_id: &str,
    subject: &str,
    batch: u64,
) -> Result<u64, EventsStoreError> {
    let mut tx = pool.begin().await?;
    let result = sqlx::query!(
        r#"
        DELETE FROM trellis_events.events
        WHERE tenant_id = $1
          AND stream_sequence IN (
              SELECT stream_sequence
              FROM trellis_events.events
              WHERE tenant_id = $1 AND subject = $2
              ORDER BY stream_sequence
              LIMIT $3
          )
        "#,
        tenant_id,
        subject,
        sql_sequence(batch)?,
    )
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(result.rows_affected())
}

pub(crate) async fn record_stream_bounds(
    pool: &PgPool,
    tenant_id: &str,
    first_sequence: u64,
) -> Result<(), EventsStoreError> {
    if first_sequence == 0 {
        return Ok(());
    }
    let mut tx = pool.begin().await?;
    let projected_through = projected_through_sequence(&mut *tx, tenant_id).await?;
    if projected_through.saturating_add(1) < first_sequence {
        record_missing_through(&mut tx, tenant_id, first_sequence - 1).await?;
    }
    tx.commit().await?;
    Ok(())
}

pub(crate) async fn record_observed(
    pool: &PgPool,
    tenant_id: &str,
    stream_sequence: u64,
) -> Result<(), EventsStoreError> {
    raise_observed(pool, tenant_id, stream_sequence).await
}

pub(crate) async fn next_unprojected_sequence(
    pool: &PgPool,
    tenant_id: &str,
) -> Result<Option<u64>, EventsStoreError> {
    let projected_through = projected_through_sequence(pool, tenant_id).await?;
    let observed = metadata_sequence(pool, tenant_id, "observed_sequence").await?;
    Ok((projected_through < observed).then_some(projected_through + 1))
}

pub(crate) async fn skip_sequence(
    pool: &PgPool,
    tenant_id: &str,
    stream_sequence: u64,
) -> Result<(), EventsStoreError> {
    let mut tx = pool.begin().await?;
    if projected_through_sequence(&mut *tx, tenant_id)
        .await?
        .saturating_add(1)
        == stream_sequence
    {
        set_projected_through_sequence(&mut *tx, tenant_id, stream_sequence).await?;
        advance_projected_through(&mut tx, tenant_id).await?;
    }
    tx.commit().await?;
    Ok(())
}

pub(crate) async fn record_missing_history(
    pool: &PgPool,
    tenant_id: &str,
    sequence: u64,
) -> Result<(), EventsStoreError> {
    let mut tx = pool.begin().await?;
    record_missing_through(&mut tx, tenant_id, sequence).await?;
    tx.commit().await?;
    Ok(())
}

pub(crate) async fn insert_event(
    pool: &PgPool,
    tenant_id: &str,
    event: &ProjectedEvent,
) -> Result<(), EventsStoreError> {
    let seq_i64 = sql_sequence(event.stream_sequence)?;
    let event_time_ns = timestamp_nanos(&event.event_time)?;
    let projected_at_ns = timestamp_nanos(&event.projected_at)?;
    let payload_size_bytes = sql_sequence(event.payload_bytes.len() as u64)?;
    let headers_json: Value = serde_json::from_str(&event.headers_json).map_err(|error| {
        EventsStoreError::EncodeJson {
            model: "event headers",
            details: error.to_string(),
        }
    })?;
    let payload_json: Option<Value> = event
        .payload_json
        .as_deref()
        .map(serde_json::from_str)
        .transpose()
        .map_err(|error| EventsStoreError::EncodeJson {
            model: "event payload",
            details: error.to_string(),
        })?;

    let mut tx = pool.begin().await?;
    sqlx::query!(
        r#"
        INSERT INTO trellis_events.events (
            tenant_id, stream_sequence, event_id, event_time, event_time_ns, subject,
            owner_contract_id, owner_event_name, resolution, verification_status,
            publisher_kind, publisher_deployment_id, publisher_instance_id,
            publisher_participant_id, publisher_principal_id, publisher_connection_id,
            publisher_login_session_id, authorization_context_digest, trace_id, traceparent,
            payload_size_bytes, payload_bytes, headers_json, payload_json, payload_text,
            decode_error, projected_at, projected_at_ns
        ) VALUES (
            $1, $2, $3, $4, $5, $6,
            $7, $8, $9, $10,
            $11, $12, $13,
            $14, $15, $16,
            $17, $18, $19, $20,
            $21, $22, $23, $24, $25,
            $26, $27, $28
        )
        ON CONFLICT (tenant_id, stream_sequence) DO UPDATE SET
            event_id = EXCLUDED.event_id,
            event_time = EXCLUDED.event_time,
            event_time_ns = EXCLUDED.event_time_ns,
            subject = EXCLUDED.subject,
            owner_contract_id = EXCLUDED.owner_contract_id,
            owner_event_name = EXCLUDED.owner_event_name,
            resolution = EXCLUDED.resolution,
            verification_status = EXCLUDED.verification_status,
            publisher_kind = EXCLUDED.publisher_kind,
            publisher_deployment_id = EXCLUDED.publisher_deployment_id,
            publisher_instance_id = EXCLUDED.publisher_instance_id,
            publisher_participant_id = EXCLUDED.publisher_participant_id,
            publisher_principal_id = EXCLUDED.publisher_principal_id,
            publisher_connection_id = EXCLUDED.publisher_connection_id,
            publisher_login_session_id = EXCLUDED.publisher_login_session_id,
            authorization_context_digest = EXCLUDED.authorization_context_digest,
            trace_id = EXCLUDED.trace_id,
            traceparent = EXCLUDED.traceparent,
            payload_size_bytes = EXCLUDED.payload_size_bytes,
            payload_bytes = EXCLUDED.payload_bytes,
            headers_json = EXCLUDED.headers_json,
            payload_json = EXCLUDED.payload_json,
            payload_text = EXCLUDED.payload_text,
            decode_error = EXCLUDED.decode_error,
            projected_at = EXCLUDED.projected_at,
            projected_at_ns = EXCLUDED.projected_at_ns
        "#,
        tenant_id,
        seq_i64,
        event.event_id.as_deref(),
        &event.event_time,
        event_time_ns,
        &event.subject,
        event.owner_contract_id.as_deref(),
        event.owner_event_name.as_deref(),
        &event.resolution,
        &event.verification_status,
        event.publisher_kind.as_deref(),
        event.publisher_deployment_id.as_deref(),
        event.publisher_instance_id.as_deref(),
        event.publisher_participant_id.as_deref(),
        event.publisher_principal_id.as_deref(),
        event.publisher_connection_id.as_deref(),
        event.publisher_login_session_id.as_deref(),
        event.authorization_context_digest.as_deref(),
        event.trace_id.as_deref(),
        event.traceparent.as_deref(),
        payload_size_bytes,
        event.payload_bytes.as_slice(),
        headers_json,
        payload_json,
        event.payload_text.as_deref(),
        event.decode_error.as_deref(),
        &event.projected_at,
        projected_at_ns,
    )
    .execute(&mut *tx)
    .await?;

    raise_observed(&mut *tx, tenant_id, event.stream_sequence).await?;
    if projected_through_sequence(&mut *tx, tenant_id)
        .await?
        .saturating_add(1)
        == event.stream_sequence
    {
        advance_projected_through(&mut tx, tenant_id).await?;
    }
    let gap_sequence = metadata_sequence(&mut *tx, tenant_id, "retention_gap_sequence").await?;
    let complete_sequence =
        metadata_sequence(&mut *tx, tenant_id, "complete_since_sequence").await?;
    if event.stream_sequence >= gap_sequence
        && gap_sequence > 0
        && (complete_sequence == 0 || event.stream_sequence < complete_sequence)
    {
        set_metadata(
            &mut *tx,
            tenant_id,
            "complete_since_sequence",
            &event.stream_sequence.to_string(),
        )
        .await?;
        set_metadata(&mut *tx, tenant_id, "complete_since", &event.event_time).await?;
    }
    tx.commit().await?;
    Ok(())
}

pub(crate) async fn record_retention_gap(
    pool: &PgPool,
    tenant_id: &str,
    sequence: u64,
) -> Result<(), EventsStoreError> {
    let mut tx = pool.begin().await?;
    mark_gap(&mut tx, tenant_id, sequence.saturating_add(1)).await?;
    tx.commit().await?;
    Ok(())
}

pub(crate) async fn query_events(
    pool: &PgPool,
    tenant_id: &str,
    filter: &EventsFilter,
) -> Result<(Vec<Value>, u64), EventsStoreError> {
    let mut count_builder = QueryBuilder::<Postgres>::new(
        "SELECT COUNT(*) FROM trellis_events.events WHERE tenant_id = ",
    );
    count_builder.push_bind(tenant_id);
    push_event_filter_predicates(&mut count_builder, filter);
    let total_i64: i64 = count_builder.build_query_scalar().fetch_one(pool).await?;
    let total = u64_from_i64(total_i64);

    let order_field = match filter.sort_field.as_str() {
        "streamSequence" => "stream_sequence",
        "payloadSize" => "payload_size_bytes",
        _ => "event_time_ns",
    };
    let order_direction = if filter.sort_direction == "asc" {
        "ASC"
    } else {
        "DESC"
    };

    let mut select_builder = QueryBuilder::<Postgres>::new(
        "SELECT stream_sequence, event_id, event_time, subject, \
         owner_contract_id, owner_event_name, resolution, verification_status, \
         publisher_kind, publisher_deployment_id, publisher_instance_id, \
         publisher_participant_id, publisher_principal_id, \
         publisher_connection_id, publisher_login_session_id, \
         authorization_context_digest, trace_id, payload_size_bytes, \
         headers_json \
         FROM trellis_events.events WHERE tenant_id = ",
    );
    select_builder.push_bind(tenant_id);
    push_event_filter_predicates(&mut select_builder, filter);

    if let Some((value, sequence)) = &filter.after {
        let comparison = if order_direction == "ASC" { ">" } else { "<" };
        let cursor_value = if order_field == "event_time_ns" {
            timestamp_nanos(value).map_err(|_| EventsStoreError::InvalidCursor)?
        } else {
            value
                .parse::<i64>()
                .map_err(|_| EventsStoreError::InvalidCursor)?
        };
        let cursor_seq = sql_sequence(*sequence)?;
        select_builder.push(" AND (");
        select_builder.push(order_field);
        select_builder.push(" ");
        select_builder.push(comparison);
        select_builder.push(" ");
        select_builder.push_bind(cursor_value);
        select_builder.push(" OR (");
        select_builder.push(order_field);
        select_builder.push(" = ");
        select_builder.push_bind(cursor_value);
        select_builder.push(" AND stream_sequence ");
        select_builder.push(comparison);
        select_builder.push(" ");
        select_builder.push_bind(cursor_seq);
        select_builder.push("))");
    }

    select_builder.push(" ORDER BY ");
    select_builder.push(order_field);
    select_builder.push(" ");
    select_builder.push(order_direction);
    select_builder.push(", stream_sequence ");
    select_builder.push(order_direction);
    select_builder.push(" LIMIT ");
    select_builder.push_bind(sql_sequence(filter.limit.saturating_add(1))?);

    let rows: Vec<EventSummaryRow> = select_builder.build_query_as().fetch_all(pool).await?;
    Ok((
        rows.into_iter().map(EventSummaryRow::into_json).collect(),
        total,
    ))
}

fn push_event_filter_predicates(builder: &mut QueryBuilder<Postgres>, filter: &EventsFilter) {
    if let Some(value) = filter.subject.as_deref() {
        builder.push(" AND subject = ");
        builder.push_bind(value.to_owned());
    }
    if let Some(value) = filter.owner_contract_id.as_deref() {
        builder.push(" AND owner_contract_id = ");
        builder.push_bind(value.to_owned());
    }
    if let Some(value) = filter.owner_event_name.as_deref() {
        builder.push(" AND owner_event_name = ");
        builder.push_bind(value.to_owned());
    }
    if !filter.include_event_types.is_empty() {
        builder.push(" AND (");
        let mut separated = builder.separated(" OR ");
        for event_type in &filter.include_event_types {
            separated
                .push("(owner_contract_id = ")
                .push_bind_unseparated(event_type.owner_contract_id.clone())
                .push_unseparated(" AND owner_event_name = ")
                .push_bind_unseparated(event_type.owner_event_name.clone())
                .push_unseparated(")");
        }
        builder.push(")");
    }
    if !filter.exclude_event_types.is_empty() {
        builder.push(" AND (owner_contract_id IS NULL OR owner_event_name IS NULL OR NOT (");
        let mut separated = builder.separated(" OR ");
        for event_type in &filter.exclude_event_types {
            separated
                .push("(owner_contract_id = ")
                .push_bind_unseparated(event_type.owner_contract_id.clone())
                .push_unseparated(" AND owner_event_name = ")
                .push_bind_unseparated(event_type.owner_event_name.clone())
                .push_unseparated(")");
        }
        builder.push("))");
    }
    if let Some(value) = filter.publisher_deployment_id.as_deref() {
        builder.push(" AND publisher_deployment_id = ");
        builder.push_bind(value.to_owned());
    }
    if let Some(value) = filter.publisher_participant_id.as_deref() {
        builder.push(" AND publisher_participant_id = ");
        builder.push_bind(value.to_owned());
    }
    if let Some(value) = filter.since {
        builder.push(" AND event_time_ns >= ");
        builder.push_bind(value);
    }
    if !filter.resolution.is_empty() {
        builder.push(" AND resolution = ANY(");
        builder.push_bind(filter.resolution.clone());
        builder.push(")");
    }
    if !filter.verification_status.is_empty() {
        builder.push(" AND verification_status = ANY(");
        builder.push_bind(filter.verification_status.clone());
        builder.push(")");
    }
    if filter.integrity_exception_only {
        builder.push(" AND (resolution != 'resolved' OR verification_status != 'verified')");
    }
    if let Some(value) = filter
        .search
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
    {
        let pattern = format!(
            "%{}%",
            value
                .replace('\\', "\\\\")
                .replace('%', "\\%")
                .replace('_', "\\_")
        );
        builder.push(" AND (event_id ILIKE ");
        builder.push_bind(pattern.clone());
        builder.push(" ESCAPE '\\' OR subject ILIKE ");
        builder.push_bind(pattern.clone());
        builder.push(" ESCAPE '\\' OR owner_contract_id ILIKE ");
        builder.push_bind(pattern.clone());
        builder.push(" ESCAPE '\\' OR owner_event_name ILIKE ");
        builder.push_bind(pattern.clone());
        builder.push(" ESCAPE '\\' OR publisher_deployment_id ILIKE ");
        builder.push_bind(pattern.clone());
        builder.push(" ESCAPE '\\' OR publisher_participant_id ILIKE ");
        builder.push_bind(pattern.clone());
        builder.push(" ESCAPE '\\' OR trace_id ILIKE ");
        builder.push_bind(pattern);
        builder.push(" ESCAPE '\\')");
    }
}

pub(crate) async fn inspect_event(
    pool: &PgPool,
    tenant_id: &str,
    event_id: Option<&str>,
    stream_sequence: Option<u64>,
) -> Result<Option<Value>, EventsStoreError> {
    let row = if let Some(sequence) = stream_sequence {
        sqlx::query_as!(
            EventInspectRow,
            r#"
            SELECT stream_sequence, event_id, event_time, subject,
                owner_contract_id, owner_event_name, resolution, verification_status,
                publisher_kind, publisher_deployment_id, publisher_instance_id,
                publisher_participant_id, publisher_principal_id,
                publisher_connection_id, publisher_login_session_id,
                authorization_context_digest, trace_id,
                payload_size_bytes, payload_bytes, headers_json
            FROM trellis_events.events
            WHERE tenant_id = $1 AND stream_sequence = $2
            ORDER BY stream_sequence DESC
            LIMIT 1
            "#,
            tenant_id,
            sql_sequence(sequence)?,
        )
        .fetch_optional(pool)
        .await?
    } else if let Some(id) = event_id {
        sqlx::query_as!(
            EventInspectRow,
            r#"
            SELECT stream_sequence, event_id, event_time, subject,
                owner_contract_id, owner_event_name, resolution, verification_status,
                publisher_kind, publisher_deployment_id, publisher_instance_id,
                publisher_participant_id, publisher_principal_id,
                publisher_connection_id, publisher_login_session_id,
                authorization_context_digest, trace_id,
                payload_size_bytes, payload_bytes, headers_json
            FROM trellis_events.events
            WHERE tenant_id = $1 AND event_id = $2
            ORDER BY stream_sequence DESC
            LIMIT 1
            "#,
            tenant_id,
            id,
        )
        .fetch_optional(pool)
        .await?
    } else {
        None
    };
    Ok(row.map(EventInspectRow::into_json))
}

pub(crate) async fn metrics(
    pool: &PgPool,
    tenant_id: &str,
    window: Option<(i64, i64, i64)>,
    resource_id: Option<&str>,
) -> Result<Value, EventsStoreError> {
    let since_ns = window.map(|(since, _, _)| since);
    let summary = sqlx::query!(
        r#"
        SELECT
            COUNT(*) AS "total!",
            COUNT(DISTINCT subject) AS "unique_subjects!",
            COALESCE(SUM(payload_size_bytes), 0)::BIGINT AS "payload_bytes!",
            COUNT(*) FILTER (
                WHERE resolution != 'resolved' OR verification_status != 'verified'
            ) AS "integrity_exceptions!"
        FROM trellis_events.events
        WHERE tenant_id = $1
          AND ($2::BIGINT IS NULL OR event_time_ns >= $2)
        "#,
        tenant_id,
        since_ns,
    )
    .fetch_one(pool)
    .await?;

    let event_type_rows = sqlx::query!(
        r#"
        SELECT
            owner_contract_id AS "owner_contract_id!",
            owner_event_name AS "owner_event_name!",
            COUNT(*) AS "count!"
        FROM trellis_events.events
        WHERE tenant_id = $1
          AND ($2::BIGINT IS NULL OR event_time_ns >= $2)
          AND owner_contract_id IS NOT NULL
          AND owner_event_name IS NOT NULL
        GROUP BY owner_contract_id, owner_event_name
        ORDER BY COUNT(*) DESC, owner_contract_id, owner_event_name
        "#,
        tenant_id,
        since_ns,
    )
    .fetch_all(pool)
    .await?;

    let event_types: Vec<Value> = event_type_rows
        .into_iter()
        .map(|row| {
            json!({
                "ownerContractId": row.owner_contract_id,
                "ownerEventName": row.owner_event_name,
                "count": u64_from_i64(row.count),
            })
        })
        .collect();

    let resolution_rows = sqlx::query!(
        r#"
        SELECT resolution AS "key!", COUNT(*) AS "count!"
        FROM trellis_events.events
        WHERE tenant_id = $1
          AND ($2::BIGINT IS NULL OR event_time_ns >= $2)
        GROUP BY resolution
        "#,
        tenant_id,
        since_ns,
    )
    .fetch_all(pool)
    .await?;
    let mut by_resolution = serde_json::Map::new();
    for row in resolution_rows {
        by_resolution.insert(row.key, json!(u64_from_i64(row.count)));
    }

    let verification_rows = sqlx::query!(
        r#"
        SELECT verification_status AS "key!", COUNT(*) AS "count!"
        FROM trellis_events.events
        WHERE tenant_id = $1
          AND ($2::BIGINT IS NULL OR event_time_ns >= $2)
        GROUP BY verification_status
        "#,
        tenant_id,
        since_ns,
    )
    .fetch_all(pool)
    .await?;
    let mut by_verification = serde_json::Map::new();
    for row in verification_rows {
        let key = match row.key.as_str() {
            "missing-proof" => "missingProof",
            "invalid-signature" => "invalidSignature",
            "missing-session" => "missingSession",
            "subject-denied" => "subjectDenied",
            "outside-session-window" => "outsideSessionWindow",
            "auth-unavailable" => "authUnavailable",
            other => other,
        }
        .to_owned();
        by_verification.insert(key, json!(u64_from_i64(row.count)));
    }

    let buckets = if let Some((since, window_seconds, bucket_seconds)) = window {
        let bucket_ns = bucket_seconds * 1_000_000_000;
        let bucket_rows = sqlx::query!(
            r#"
            SELECT
                ((event_time_ns / $3) * $3) AS "start_ns!",
                COUNT(*) AS "total!",
                COALESCE(SUM(payload_size_bytes), 0)::BIGINT AS "payload_size_bytes!",
                COUNT(*) FILTER (
                    WHERE resolution != 'resolved' OR verification_status != 'verified'
                ) AS "integrity_exceptions!",
                COUNT(*) FILTER (WHERE resolution = 'resolved') AS "resolved!",
                COUNT(*) FILTER (WHERE resolution = 'unresolved') AS "unresolved!",
                COUNT(*) FILTER (WHERE resolution = 'malformed') AS "malformed!",
                COUNT(*) FILTER (WHERE verification_status = 'verified') AS "verified!",
                COUNT(*) FILTER (WHERE verification_status = 'missing-proof') AS "missing_proof!",
                COUNT(*) FILTER (WHERE verification_status = 'invalid-signature') AS "invalid_signature!",
                COUNT(*) FILTER (WHERE verification_status = 'missing-session') AS "missing_session!",
                COUNT(*) FILTER (WHERE verification_status = 'subject-denied') AS "subject_denied!",
                COUNT(*) FILTER (WHERE verification_status = 'outside-session-window') AS "outside_session_window!",
                COUNT(*) FILTER (WHERE verification_status = 'auth-unavailable') AS "auth_unavailable!"
            FROM trellis_events.events
            WHERE tenant_id = $1 AND event_time_ns >= $2
            GROUP BY 1
            ORDER BY 1
            "#,
            tenant_id,
            since,
            bucket_ns,
        )
        .fetch_all(pool)
        .await?;

        let mut buckets_by_start = bucket_rows
            .into_iter()
            .filter_map(|row| {
                let start = OffsetDateTime::from_unix_timestamp_nanos(row.start_ns.into())
                    .ok()?
                    .format(&Rfc3339)
                    .ok()?;
                Some((
                    row.start_ns,
                    json!({
                        "start": start,
                        "total": u64_from_i64(row.total),
                        "payloadSizeBytes": u64_from_i64(row.payload_size_bytes),
                        "integrityExceptions": u64_from_i64(row.integrity_exceptions),
                        "byResolution": {
                            "resolved": u64_from_i64(row.resolved),
                            "unresolved": u64_from_i64(row.unresolved),
                            "malformed": u64_from_i64(row.malformed),
                        },
                        "byVerificationStatus": {
                            "verified": u64_from_i64(row.verified),
                            "missingProof": u64_from_i64(row.missing_proof),
                            "invalidSignature": u64_from_i64(row.invalid_signature),
                            "missingSession": u64_from_i64(row.missing_session),
                            "subjectDenied": u64_from_i64(row.subject_denied),
                            "outsideSessionWindow": u64_from_i64(row.outside_session_window),
                            "authUnavailable": u64_from_i64(row.auth_unavailable),
                        }
                    }),
                ))
            })
            .collect::<BTreeMap<_, _>>();

        let start = since.div_euclid(bucket_ns) * bucket_ns;
        let end = (since + window_seconds * 1_000_000_000).div_euclid(bucket_ns) * bucket_ns;
        (start..=end)
            .step_by(bucket_ns as usize)
            .filter_map(|timestamp| {
                let formatted = OffsetDateTime::from_unix_timestamp_nanos(timestamp.into())
                    .ok()?
                    .format(&Rfc3339)
                    .ok()?;
                Some(buckets_by_start.remove(&timestamp).unwrap_or_else(|| {
                    json!({
                        "start": formatted,
                        "total": 0,
                        "payloadSizeBytes": 0,
                        "integrityExceptions": 0,
                        "byResolution": {
                            "resolved": 0,
                            "unresolved": 0,
                            "malformed": 0,
                        },
                        "byVerificationStatus": {
                            "verified": 0,
                            "missingProof": 0,
                            "invalidSignature": 0,
                            "missingSession": 0,
                            "subjectDenied": 0,
                            "outsideSessionWindow": 0,
                            "authUnavailable": 0,
                        }
                    })
                }))
            })
            .collect()
    } else {
        Vec::new()
    };

    let mut dead_letters_by_state = BTreeMap::from([
        ("dead".to_owned(), 0_u64),
        ("dismissed".to_owned(), 0),
        ("replayPending".to_owned(), 0),
        ("replaying".to_owned(), 0),
        ("resolved".to_owned(), 0),
    ]);
    let dlq_rows = sqlx::query!(
        r#"
        SELECT state AS "state!", COUNT(*) AS "count!"
        FROM trellis_events.consumer_dead_letters
        WHERE tenant_id = $1
          AND ($2::TEXT IS NULL OR resource_id = $2)
        GROUP BY state
        "#,
        tenant_id,
        resource_id,
    )
    .fetch_all(pool)
    .await?;
    for row in dlq_rows {
        dead_letters_by_state.insert(row.state, u64_from_i64(row.count));
    }

    Ok(json!({
        "summary": {
            "total": u64_from_i64(summary.total),
            "uniqueSubjects": u64_from_i64(summary.unique_subjects),
            "payloadSizeBytes": u64_from_i64(summary.payload_bytes),
            "integrityExceptions": u64_from_i64(summary.integrity_exceptions),
            "byResolution": Value::Object(by_resolution),
            "byVerificationStatus": Value::Object(by_verification),
            "eventTypes": event_types,
            "deadLettersByState": dead_letters_by_state,
        },
        "buckets": buckets
    }))
}

pub(crate) async fn diagnostics(pool: &PgPool, tenant_id: &str) -> Result<Value, EventsStoreError> {
    let event_sequence = sqlx::query_scalar!(
        r#"
        SELECT MAX(stream_sequence)
        FROM trellis_events.events
        WHERE tenant_id = $1
        "#,
        tenant_id,
    )
    .fetch_one(pool)
    .await?;

    let dead_letter_sequence = dead_letter_checkpoint(pool, tenant_id).await?;
    let retention_gap_sequence =
        metadata_sequence(pool, tenant_id, "retention_gap_sequence").await?;
    let projected_through = projected_through_sequence(pool, tenant_id).await?;
    let observed = metadata_sequence(pool, tenant_id, "observed_sequence").await?;
    let pruned_through = metadata_sequence(pool, tenant_id, "pruned_through_sequence").await?;
    let complete_since = metadata_text(pool, tenant_id, "complete_since").await?;
    let pruned_before = metadata_text(pool, tenant_id, "pruned_before").await?;

    // Missing history lies below the gap marker. Once the retention policy
    // has removed everything below it, retained history has no hole.
    let gap_detected =
        retention_gap_sequence > 0 && retention_gap_sequence > pruned_through.saturating_add(1);

    let retained_from = sqlx::query_scalar!(
        r#"
        SELECT event_time
        FROM trellis_events.events
        WHERE tenant_id = $1
        ORDER BY event_time_ns, stream_sequence
        LIMIT 1
        "#,
        tenant_id,
    )
    .fetch_optional(pool)
    .await?;

    Ok(json!({
        "eventProjectionSequence": event_sequence.map(u64_from_i64).unwrap_or_default(),
        "projectedThroughSequence": projected_through,
        "awaitingRedelivery": projected_through < observed,
        "deadLetterProjectionSequence": dead_letter_sequence,
        "gapDetected": gap_detected,
        "completeSince": (gap_detected && !complete_since.is_empty()).then_some(complete_since),
        "prunedBefore": (!pruned_before.is_empty()).then_some(pruned_before),
        "retainedFrom": retained_from,
    }))
}
