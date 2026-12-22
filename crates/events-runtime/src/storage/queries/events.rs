//! Event projection, query, inspection, metrics, retention, and diagnostics queries.

use std::collections::BTreeMap;

use base64::{engine::general_purpose::STANDARD, Engine as _};
use serde_json::{json, Value};
use sha2::{Digest as _, Sha256};
use sqlx::{PgPool, Postgres, QueryBuilder};
use time::format_description::well_known::Rfc3339;
use time::OffsetDateTime;

use crate::storage::{EventsFilter, EventsStoreError, ProjectedEvent};

use super::dead_letters::dead_letter_checkpoint;
use super::metadata::{
    advance_projected_through, mark_gap, metadata_sequence, metadata_text,
    projected_through_sequence, raise_observed, record_missing_through, set_metadata,
};
use super::{sanitize_pg_text, sql_sequence, timestamp_nanos, u64_from_i64};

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
    header_count: i64,
}

impl EventSummaryRow {
    fn into_json(self) -> Value {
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
            "headerCount": self.header_count,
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
    payload_bytes: Option<Vec<u8>>,
    headers_json: Option<Value>,
    message_digest: Option<Vec<u8>>,
}

impl EventInspectRow {
    async fn inspect(
        self,
        runtime: &crate::EventsRuntime,
    ) -> Result<Option<Value>, EventsStoreError> {
        let (payload, headers) = match (self.payload_bytes, self.headers_json, self.message_digest)
        {
            (Some(payload), Some(headers), None) => (payload.into(), headers),
            (None, None, Some(expected)) => {
                let sequence = u64_from_i64(self.stream_sequence);
                let Some(message) = runtime
                    .stream_message(sequence)
                    .await
                    .map_err(EventsStoreError::Broker)?
                else {
                    return Ok(None);
                };
                let headers = crate::projector::headers_json(Some(&message.headers));
                if message.sequence != sequence
                    || message.subject.as_str() != self.subject
                    || message_digest(&self.subject, &headers, &message.payload)?[..] != expected
                {
                    return Err(EventsStoreError::MessageMismatch(sequence));
                }
                (message.payload, headers)
            }
            _ => {
                return Err(EventsStoreError::MessageMismatch(u64_from_i64(
                    self.stream_sequence,
                )))
            }
        };
        let headers_map = serde_json::from_value::<BTreeMap<String, Vec<String>>>(headers)
            .map_err(|error| EventsStoreError::EncodeJson {
                model: "event headers",
                details: error.to_string(),
            })?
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
            header_count: headers_map.len() as i64,
        }
        .into_json();
        Ok(Some(json!({
            "event": {
                "row": summary,
                "headers": headers_map,
                "payload": STANDARD.encode(payload),
            }
        })))
    }
}

// Use a stable order for names even when the broker returns a differently
// ordered header map. Repeated values retain their original order. Frame
// both variable-width fields so no header bytes can move into the body.
fn message_digest(
    subject: &str,
    headers: &Value,
    payload: &[u8],
) -> Result<[u8; 32], EventsStoreError> {
    let mut hash = Sha256::new();
    hash.update((subject.len() as u64).to_be_bytes());
    hash.update(subject.as_bytes());
    let fields = headers
        .as_object()
        .ok_or_else(|| EventsStoreError::EncodeJson {
            model: "event headers",
            details: "expected a header map".into(),
        })?;
    let encoded =
        serde_json::to_vec(&fields.iter().collect::<BTreeMap<_, _>>()).map_err(|error| {
            EventsStoreError::EncodeJson {
                model: "event headers",
                details: error.to_string(),
            }
        })?;
    hash.update((encoded.len() as u64).to_be_bytes());
    hash.update(encoded);
    hash.update(payload);
    Ok(hash.finalize().into())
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
    let projected_through = sqlx::query_scalar!(
        "SELECT events_stream_sequence FROM trellis_events.projection_checkpoints
         WHERE tenant_id = $1 FOR UPDATE",
        tenant_id
    )
    .fetch_optional(&mut *tx)
    .await?
    .unwrap_or_default();
    let candidates = sqlx::query!(
        r#"
        SELECT stream_sequence, projected_at_ns
        FROM trellis_events.events
        WHERE tenant_id = $1 AND stream_sequence <= $2
        ORDER BY stream_sequence
        LIMIT $3
        "#,
        tenant_id,
        projected_through,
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
    let sources = sqlx::query_scalar!(
        r#"
        DELETE FROM trellis_events.events
        WHERE tenant_id = $1 AND stream_sequence <= $2
        RETURNING source_id
        "#,
        tenant_id,
        sql_sequence(through)?,
    )
    .fetch_all(&mut *tx)
    .await?;
    prune_sources(&mut tx, tenant_id, sources).await?;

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
    sqlx::query!(
        "SELECT tenant_id FROM trellis_events.projection_checkpoints
         WHERE tenant_id = $1 FOR UPDATE",
        tenant_id
    )
    .fetch_optional(&mut *tx)
    .await?;
    let sources = sqlx::query_scalar!(
        r#"
        DELETE FROM trellis_events.events
        WHERE tenant_id = $1
          AND stream_sequence IN (
              SELECT stream_sequence
              FROM trellis_events.events
              WHERE tenant_id = $1 AND (
                (source_id IS NULL AND subject = $2)
                OR source_id = ANY(ARRAY(SELECT source_id FROM trellis_events.event_sources
                                          WHERE tenant_id = $1 AND subject = $2))
              )
              ORDER BY stream_sequence
              LIMIT $3
          )
        RETURNING source_id
        "#,
        tenant_id,
        subject,
        sql_sequence(batch)?,
    )
    .fetch_all(&mut *tx)
    .await?;
    let removed = sources.len() as u64;
    prune_sources(&mut tx, tenant_id, sources).await?;
    tx.commit().await?;
    Ok(removed)
}

async fn prune_sources(
    tx: &mut sqlx::Transaction<'_, Postgres>,
    tenant_id: &str,
    sources: Vec<Option<i64>>,
) -> Result<(), EventsStoreError> {
    let ids: Vec<_> = sources.into_iter().flatten().collect();
    if !ids.is_empty() {
        sqlx::query!(
            "DELETE FROM trellis_events.event_sources s
             WHERE tenant_id = $1 AND source_id = ANY($2)
               AND NOT EXISTS (SELECT FROM trellis_events.events e
                               WHERE e.tenant_id = $1 AND e.source_id = s.source_id)",
            tenant_id,
            &ids,
        )
        .execute(&mut **tx)
        .await?;
    }
    Ok(())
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
        advance_projected_through(&mut tx, tenant_id, stream_sequence).await?;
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
    let digest = message_digest(&event.subject, &headers_json, &event.payload_bytes)?;
    let header_count = headers_json
        .as_object()
        .map_or(0, |fields| fields.len() as i32);
    let event_id = event.event_id.as_deref().map(sanitize_pg_text);
    let subject = sanitize_pg_text(&event.subject);
    let authorization_context_digest = event
        .authorization_context_digest
        .as_deref()
        .map(sanitize_pg_text);
    let trace_id = event.trace_id.as_deref().map(sanitize_pg_text);
    let traceparent = event.traceparent.as_deref().map(sanitize_pg_text);

    // JSON preserves field boundaries, nulls and empty strings. Include every
    // field that may vary independently of the publishing session.
    let source = (
        subject.as_ref(),
        event.owner_contract_id.as_deref(),
        event.owner_event_name.as_deref(),
        event.publisher_kind.as_deref(),
        event.publisher_deployment_id.as_deref(),
        event.publisher_instance_id.as_deref(),
        event.publisher_participant_id.as_deref(),
        event.publisher_principal_id.as_deref(),
        event.publisher_connection_id.as_deref(),
        event.publisher_login_session_id.as_deref(),
        authorization_context_digest.as_deref(),
    );
    let fingerprint = Sha256::digest(serde_json::to_vec(&source).map_err(|error| {
        EventsStoreError::EncodeJson {
            model: "event source",
            details: error.to_string(),
        }
    })?);
    let mut tx = pool.begin().await?;
    // The checkpoint upsert locks this tenant even if observed has already
    // advanced. Retention takes the same lock before removing unused sources.
    raise_observed(&mut *tx, tenant_id, event.stream_sequence).await?;
    sqlx::query!(
        r#"
        WITH existing AS (
            SELECT source_id FROM trellis_events.event_sources
            WHERE tenant_id = $1 AND fingerprint = $2
        ), created AS (
            INSERT INTO trellis_events.event_sources (
                tenant_id, fingerprint, subject, owner_contract_id, owner_event_name,
                publisher_kind, publisher_deployment_id, publisher_instance_id,
                publisher_participant_id, publisher_principal_id, publisher_connection_id,
                publisher_login_session_id, authorization_context_digest
            )
            SELECT $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13
            WHERE NOT EXISTS (SELECT FROM existing)
              AND NOT EXISTS (SELECT FROM trellis_events.events
                              WHERE tenant_id = $1 AND stream_sequence = $14)
            RETURNING source_id
        )
        INSERT INTO trellis_events.events (
            tenant_id, source_id, stream_sequence, event_id, event_time, event_time_ns,
            resolution, verification_status, trace_id, traceparent,
            payload_size_bytes, message_digest, header_count, projected_at_ns
        )
        SELECT $1, source_id, $14, $15, $16, $17, $18, $19, $20, $21, $22, $23, $24, $25
        FROM (SELECT * FROM existing UNION ALL SELECT * FROM created) AS sources
        ON CONFLICT (tenant_id, stream_sequence) DO NOTHING
        "#,
        tenant_id,
        fingerprint.as_slice(),
        source.0,
        source.1,
        source.2,
        source.3,
        source.4,
        source.5,
        source.6,
        source.7,
        source.8,
        source.9,
        source.10,
        seq_i64,
        event_id.as_deref(),
        &event.event_time,
        event_time_ns,
        &event.resolution,
        &event.verification_status,
        trace_id.as_deref(),
        traceparent.as_deref(),
        payload_size_bytes,
        digest.as_slice(),
        header_count,
        projected_at_ns,
    )
    .execute(&mut *tx)
    .await?;

    let checkpoint = sqlx::query!(
        "SELECT events_stream_sequence, metadata->>'retention_gap_sequence' AS gap,
                metadata->>'complete_since_sequence' AS complete
         FROM trellis_events.projection_checkpoints WHERE tenant_id = $1",
        tenant_id
    )
    .fetch_one(&mut *tx)
    .await?;
    if u64_from_i64(checkpoint.events_stream_sequence).saturating_add(1) == event.stream_sequence {
        advance_projected_through(&mut tx, tenant_id, event.stream_sequence).await?;
    }
    let gap_sequence = checkpoint
        .gap
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or_default();
    let complete_sequence = checkpoint
        .complete
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or_default();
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
) -> Result<Vec<Value>, EventsStoreError> {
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

    // Resolve the page before fetching its publisher details. In particular,
    // sorting by size should only sort narrow keys, even with a large history.
    let mut select_builder = QueryBuilder::<Postgres>::new(
        "WITH page AS (SELECT tenant_id, stream_sequence FROM trellis_events.events WHERE tenant_id = ",
    );
    select_builder.push_bind(tenant_id);
    push_event_filter_predicates(&mut select_builder, tenant_id, filter);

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

    let order =
        format!(" ORDER BY {order_field} {order_direction}, stream_sequence {order_direction}");
    select_builder.push(&order);
    select_builder.push(" LIMIT ");
    select_builder.push_bind(sql_sequence(filter.limit.saturating_add(1))?);
    select_builder.push(") ");
    select_builder.push(
        "SELECT stream_sequence, event_id, event_time, subject, \
         owner_contract_id, owner_event_name, resolution, verification_status, \
         publisher_kind, publisher_deployment_id, publisher_instance_id, \
         publisher_participant_id, publisher_principal_id, \
         publisher_connection_id, publisher_login_session_id, \
         authorization_context_digest, trace_id, payload_size_bytes, \
         COALESCE(header_count, (SELECT count(*) FROM jsonb_object_keys(headers_json))) AS header_count \
         FROM page JOIN trellis_events.event_details USING (tenant_id, stream_sequence) ",
    );
    select_builder.push(order);

    let rows: Vec<EventSummaryRow> = select_builder.build_query_as().fetch_all(pool).await?;
    Ok(rows.into_iter().map(EventSummaryRow::into_json).collect())
}

fn push_event_filter_predicates(
    builder: &mut QueryBuilder<Postgres>,
    tenant_id: &str,
    filter: &EventsFilter,
) {
    if filter.subject.is_some()
        || filter.owner_contract_id.is_some()
        || filter.owner_event_name.is_some()
        || !filter.include_event_types.is_empty()
        || !filter.exclude_event_types.is_empty()
        || filter.publisher_deployment_id.is_some()
        || filter.publisher_participant_id.is_some()
    {
        // Evaluate all attribution predicates on the same source. Older
        // rows carry the same fields inline until their retention expires.
        builder.push(" AND (source_id = ANY(ARRAY(SELECT source_id FROM trellis_events.event_sources WHERE tenant_id = ");
        builder.push_bind(tenant_id.to_owned());
        push_source_filters(builder, filter);
        builder.push(")) OR (source_id IS NULL");
        push_source_filters(builder, filter);
        builder.push("))");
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
        // Match repeated names once per source. Keeping the ID/trace
        // predicates on the event table allows optional trigram indexes.
        builder.push(" AND (event_id ILIKE ");
        builder.push_bind(pattern.clone());
        builder.push(" OR trace_id ILIKE ");
        builder.push_bind(pattern.clone());
        builder
            .push(" OR source_id = ANY(ARRAY(SELECT source_id FROM trellis_events.event_sources ");
        builder.push("WHERE tenant_id = ");
        builder.push_bind(tenant_id.to_owned());
        builder.push(" AND (");
        push_source_search(builder, &pattern);
        builder.push("))) OR (source_id IS NULL AND (");
        push_source_search(builder, &pattern);
        builder.push(")))");
    }
}

fn push_source_search(builder: &mut QueryBuilder<Postgres>, pattern: &str) {
    let mut fields = builder.separated(" OR ");
    for field in [
        "subject",
        "owner_contract_id",
        "owner_event_name",
        "publisher_deployment_id",
        "publisher_participant_id",
    ] {
        fields
            .push(field)
            .push_unseparated(" ILIKE ")
            .push_bind_unseparated(pattern.to_owned());
    }
}

fn push_source_filters(builder: &mut QueryBuilder<Postgres>, filter: &EventsFilter) {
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
}

pub(crate) async fn inspect_event(
    pool: &PgPool,
    runtime: &crate::EventsRuntime,
    tenant_id: &str,
    event_id: Option<&str>,
    stream_sequence: Option<u64>,
) -> Result<Option<Value>, EventsStoreError> {
    let row = if let Some(sequence) = stream_sequence {
        sqlx::query_as!(
            EventInspectRow,
            r#"
            SELECT stream_sequence AS "stream_sequence!", event_id,
                event_time AS "event_time!", subject AS "subject!",
                owner_contract_id, owner_event_name, resolution AS "resolution!",
                verification_status AS "verification_status!",
                publisher_kind, publisher_deployment_id, publisher_instance_id,
                publisher_participant_id, publisher_principal_id,
                publisher_connection_id, publisher_login_session_id,
                authorization_context_digest, trace_id,
                payload_size_bytes AS "payload_size_bytes!", payload_bytes, headers_json, message_digest
            FROM trellis_events.event_details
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
            SELECT stream_sequence AS "stream_sequence!", event_id,
                event_time AS "event_time!", subject AS "subject!",
                owner_contract_id, owner_event_name, resolution AS "resolution!",
                verification_status AS "verification_status!",
                publisher_kind, publisher_deployment_id, publisher_instance_id,
                publisher_participant_id, publisher_principal_id,
                publisher_connection_id, publisher_login_session_id,
                authorization_context_digest, trace_id,
                payload_size_bytes AS "payload_size_bytes!", payload_bytes, headers_json, message_digest
            FROM trellis_events.event_details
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
    match row {
        Some(row) if event_id.is_none() || row.event_id.as_deref() == event_id => {
            row.inspect(runtime).await
        }
        _ => Ok(None),
    }
}

pub(crate) async fn metrics(
    pool: &PgPool,
    tenant_id: &str,
    window: Option<(i64, i64, i64)>,
    resource_id: Option<&str>,
) -> Result<Value, EventsStoreError> {
    let since_ns = window.map(|(since, _, _)| since);
    let bucket_ns = window.map(|(_, _, seconds)| seconds * 1_000_000_000);
    // Collapse repeated messages before resolving their source. Rows from
    // before migration 0004 still carry their subject and owner inline.
    // A source can span every bucket. Count by source and by time separately
    // so their combinations never need to be materialized. The outer query
    // uses source counts only for types and subjects, avoiding double counting.
    let rows = sqlx::query!(
        r#"
        WITH batches AS (
            SELECT source_id, subject, owner_contract_id, owner_event_name,
                   resolution, verification_status, (event_time_ns / $3::bigint) * $3 AS bucket,
                   grouping(source_id) = 0 AS by_source,
                   count(*) AS n, sum(payload_size_bytes) AS bytes
            FROM trellis_events.events
            WHERE tenant_id = $1 AND ($2::bigint IS NULL OR event_time_ns >= $2)
            GROUP BY GROUPING SETS ((source_id, subject, owner_contract_id, owner_event_name),
                                    (resolution, verification_status, bucket))
        ), labeled AS (
            SELECT coalesce(s.subject, b.subject) AS subject,
                   coalesce(s.owner_contract_id, b.owner_contract_id) AS owner_contract_id,
                   coalesce(s.owner_event_name, b.owner_event_name) AS owner_event_name,
                   b.by_source, b.bucket, b.resolution, b.verification_status, b.n, b.bytes
            FROM batches b LEFT JOIN trellis_events.event_sources s
              ON s.tenant_id = $1 AND s.source_id = b.source_id
        )
        SELECT owner_contract_id AS "owner_contract_id?", owner_event_name AS "owner_event_name?",
               resolution AS "resolution?", verification_status AS "verification_status?",
               bucket AS "start_ns?", by_source AS "event_type!",
               (SELECT count(DISTINCT subject) FROM labeled) AS "unique_subjects!",
               coalesce(sum(n), 0)::bigint AS "count!",
               coalesce(sum(bytes), 0)::bigint AS "payload_size_bytes!",
               coalesce(sum(n) FILTER (
                   WHERE resolution != 'resolved' OR verification_status != 'verified'
               ), 0)::bigint AS "integrity_exceptions!",
               COALESCE(SUM(n) FILTER (WHERE resolution = 'resolved'), 0)::bigint AS "resolved!",
               COALESCE(SUM(n) FILTER (WHERE resolution = 'unresolved'), 0)::bigint AS "unresolved!",
               COALESCE(SUM(n) FILTER (WHERE resolution = 'malformed'), 0)::bigint AS "malformed!",
               COALESCE(SUM(n) FILTER (WHERE verification_status = 'verified'), 0)::bigint AS "verified!",
               COALESCE(SUM(n) FILTER (WHERE verification_status = 'missing-proof'), 0)::bigint AS "missing_proof!",
               COALESCE(SUM(n) FILTER (WHERE verification_status = 'invalid-signature'), 0)::bigint AS "invalid_signature!",
               COALESCE(SUM(n) FILTER (WHERE verification_status = 'missing-session'), 0)::bigint AS "missing_session!",
               COALESCE(SUM(n) FILTER (WHERE verification_status = 'subject-denied'), 0)::bigint AS "subject_denied!",
               COALESCE(SUM(n) FILTER (WHERE verification_status = 'outside-session-window'), 0)::bigint AS "outside_session_window!",
               COALESCE(SUM(n) FILTER (WHERE verification_status = 'auth-unavailable'), 0)::bigint AS "auth_unavailable!"
        FROM labeled
        GROUP BY by_source, GROUPING SETS ((), (owner_contract_id, owner_event_name),
                                          (resolution), (verification_status), (bucket))
        HAVING by_source = (grouping(owner_contract_id) = 0)
           AND (grouping(bucket) = 1 OR bucket IS NOT NULL)
        ORDER BY sum(n) DESC, owner_contract_id, owner_event_name
        "#,
        tenant_id,
        since_ns,
        bucket_ns,
    )
    .fetch_all(pool)
    .await?;
    let mut buckets_by_start = BTreeMap::new();
    let (mut total, mut unique_subjects, mut payload_bytes, mut exceptions) = (0, 0, 0, 0);
    let mut event_types = Vec::new();
    let mut by_resolution = serde_json::Map::new();
    let mut by_verification = serde_json::Map::new();
    for row in rows {
        if let Some(resolution) = row.resolution {
            by_resolution.insert(resolution, json!(u64_from_i64(row.count)));
        } else if let Some(status) = row.verification_status {
            let key = match status.as_str() {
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
        } else if let Some(timestamp) = row.start_ns {
            if let Some(start) = OffsetDateTime::from_unix_timestamp_nanos(timestamp.into())
                .ok()
                .and_then(|date| date.format(&Rfc3339).ok())
            {
                buckets_by_start.insert(
                    timestamp,
                    json!({
                        "start": start,
                        "total": u64_from_i64(row.count),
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
                );
            }
        } else if row.event_type {
            if let (Some(contract), Some(event)) = (row.owner_contract_id, row.owner_event_name) {
                event_types.push(json!({
                    "ownerContractId": contract,
                    "ownerEventName": event,
                    "count": u64_from_i64(row.count),
                }));
            }
        } else {
            total = u64_from_i64(row.count);
            unique_subjects = u64_from_i64(row.unique_subjects);
            payload_bytes = u64_from_i64(row.payload_size_bytes);
            exceptions = u64_from_i64(row.integrity_exceptions);
        }
    }

    let buckets = if let (Some((since, window_seconds, _)), Some(bucket_ns)) = (window, bucket_ns) {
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
            "total": total,
            "uniqueSubjects": unique_subjects,
            "payloadSizeBytes": payload_bytes,
            "integrityExceptions": exceptions,
            "byResolution": by_resolution,
            "byVerificationStatus": by_verification,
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
