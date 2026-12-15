//! Only the broker intake is retried by JetStream. HTTP retries and replays
//! own their projected bytes and never republish the Event.
use super::super::{http_dispatch::Workspace, remote_http};

use super::{receiver, reserve, verification, AuthError, Mapping, Store};
use crate::platform::webhooks::limits::BoundedLru;
use async_nats::jetstream::{self, consumer};
use futures_util::StreamExt;
use serde_json::{json, Value};
use sqlx::Row;
use std::{collections::HashMap, sync::Arc, time::Duration};
use trellis_protocol::{model::IdKind, OriginalEventPublication, SessionEvent, U64s};
use trellis_rs::{__internal::LiveProviderOwner, service::EventVerificationFailure};
use trellis_runtime_support::{Backoff, LogLimit};

pub(crate) async fn run(
    store: Arc<Store>,
    nats: async_nats::Client,
    owner: LiveProviderOwner,
    material: jetstream::kv::Store,
) {
    let workspace = Workspace {
        store: store.clone(),
        nats: nats.clone(),
        material,
    };
    let mut challenges = tokio::task::JoinSet::new();
    let mut changes = store.subscribe_webhook_signal();
    let mut workers = HashMap::new();
    let mut sends = tokio::task::JoinSet::new();
    let mut refresh = true;
    let mut recover = false;
    let mut mappings = BoundedLru::new(16);
    let mut interval = tokio::time::interval(Duration::from_secs(15));
    let mut retry = Backoff::default();
    let mut log = LogLimit::default();
    let wake = Arc::new(tokio::sync::Notify::new());
    loop {
        let pass = async {
            if refresh {
                while challenges.len() < 4 {
                    let Some(row) = verification::claim(&workspace).await? else {
                        break;
                    };
                    challenges.spawn(verification::verify(workspace.clone(), row));
                }
                let rows = sqlx::query("SELECT source_id,subject,first_sequence,native_generation FROM trellis_platform.hook_sources s
                                        WHERE tenant_id=$1 AND EXISTS(SELECT FROM trellis_platform.hook_destinations d
                                        WHERE d.tenant_id=s.tenant_id AND d.source_id=s.source_id
                                          AND d.disabled_at IS NULL AND d.verified AND NOT d.suspended)")
                    .bind(store.tenant_id())
                    .fetch_all(store.pool())
                    .await?;
                let mut current = HashMap::new();
                for row in rows {
                    let source: String = row.get("source_id");
                    let handle = workers.remove(&source).unwrap_or_else(|| {
                        tokio_util::task::AbortOnDropHandle::new(tokio::spawn(intake(
                            store.clone(),
                            jetstream::new(nats.clone()),
                            owner.clone(),
                            source.clone(),
                            row,
                            wake.clone(),
                        )))
                    });
                    current.insert(source, handle);
                }
                workers = current;
                refresh = false;
            }
            if recover {
                recover = false;
                // A crash can leave a committed cursor whose broker message
                // expires before redelivery. The partial index also covers
                // sources whose last destination has since been retired.
                let unfinished: Vec<(String, String)> = sqlx::query_as(
                    "SELECT source_id,event_id FROM trellis_platform.hook_intake
                     WHERE tenant_id=$1 AND NOT complete ORDER BY received_at LIMIT 16",
                )
                .bind(store.tenant_id())
                .fetch_all(store.pool())
                .await?;
                for (source, event) in unfinished {
                    match page(&store, &source, &event, &mut mappings).await {
                        Ok(_) | Err(AuthError::ResourceLimit) => {}
                        Err(error) => {
                            if let Some(held) = log.admit() {
                                tracing::warn!(%error, held, %source, "outgoing recovery interrupted");
                            }
                        }
                    }
                }
            }
            // Recover earlier pending rows even after the last intake stopped.
            while sends.len() < 16 {
                let Some(row) = claim(&store).await? else {
                    break;
                };
                let session = workspace.clone();
                sends.spawn(async move { send(&session, row).await });
            }
            Ok::<(), AuthError>(())
        }
        .await;
        if let Err(error) = pass {
            if let Some(held) = log.admit() {
                tracing::warn!(%error,held,"outgoing queue unavailable");
            }
            tokio::time::sleep(retry.failed()).await;
            continue;
        }
        retry.succeeded();
        tokio::select! {
            _=interval.tick()=>{refresh=true;recover=true;},
            result=challenges.join_next(), if !challenges.is_empty()=>{
                refresh=true;
                if !matches!(result,Some(Ok(Ok(())))) {
                    if let Some(held)=log.admit(){tracing::warn!(held,"destination verification interrupted");}
                }
            },
            _=changes.changed()=>refresh=true,
            _=wake.notified()=>{},
            _=tokio::time::sleep(Duration::from_secs(1)),if !workers.is_empty()=>{},
            result=sends.join_next(),if !sends.is_empty()=>{
                if !matches!(result,Some(Ok(Ok(())))) {
                    if let Some(held)=log.admit(){tracing::warn!(held,"outgoing attempt lost its claim; retry after expiry");}
                }
            }
        }
    }
}

async fn intake(
    store: Arc<Store>,
    js: jetstream::Context,
    owner: LiveProviderOwner,
    source: String,
    row: sqlx::postgres::PgRow,
    wake: Arc<tokio::sync::Notify>,
) {
    let name = format!("hooks_{source}");
    let mut mappings = BoundedLru::new(16);
    let mut retry = Backoff::default();
    let mut log = LogLimit::default();
    let tid = store.tenant_id();
    loop {
        let result = async {
            let stream = js
                .get_stream(crate::resources::EVENT_STREAM)
                .await
                .map_err(|e| e.to_string())?;
            // Only report uncertainty when the stream retention floor moved
            // beyond our durable position, never from a filtered sequence jump.
            let first_sequence = row.get::<i64, _>("first_sequence");
            let check_floor = async |floor: u64| {
                if floor as i64 > first_sequence {
                    sqlx::query(
                        "UPDATE trellis_platform.hook_sources SET possible_gap_at=$3
                         WHERE tenant_id=$1 AND source_id=$2 AND possible_gap_at IS NULL
                         AND coalesce(last_sequence+1,first_sequence)<$4",
                    )
                    .bind(tid)
                    .bind(&source)
                    .bind(crate::clock::unix_now())
                    .bind(floor as i64)
                    .execute(store.pool())
                    .await
                    .map_err(|e| e.to_string())?;
                }
                Ok::<(), String>(())
            };
            check_floor(stream.cached_info().state.first_sequence).await?;
            let refresh_floor = async || {
                let info = stream.get_info().await.map_err(|e| e.to_string())?;
                check_floor(info.state.first_sequence).await
            };
            let consumer: consumer::PullConsumer = stream
                .get_or_create_consumer(
                    &name,
                    consumer::pull::Config {
                        durable_name: Some(name.clone()),
                        filter_subject: row.get("subject"),
                        deliver_policy: consumer::DeliverPolicy::ByStartSequence {
                            start_sequence: first_sequence as u64,
                        },
                        ack_policy: consumer::AckPolicy::Explicit,
                        ack_wait: Duration::from_secs(60),
                        max_deliver: -1,
                        max_ack_pending: 128,
                        inactive_threshold: Duration::from_secs(900),
                        ..Default::default()
                    },
                )
                .await
                .map_err(|e| e.to_string())?;
            let mut messages = consumer
                .stream()
                .max_messages_per_batch(16)
                .messages()
                .await
                .map_err(|e| e.to_string())?;
            while let Some(message) = messages.next().await {
                let message = message.map_err(|e| e.to_string())?;
                let info = message.info().map_err(|e| e.to_string())?;
                let original = OriginalEventPublication {
                    published_at: info
                        .published
                        .format(&time::format_description::well_known::Rfc3339)
                        .map_err(|e| e.to_string())?,
                    stream_sequence: U64s::new(info.stream_sequence),
                };
                let verified = crate::events::verify_event(
                    &owner,
                    trellis_events_runtime::EventAuthorizationInput {
                        subject: message.subject.to_string(),
                        headers: message.headers.clone(),
                        payload: message.payload.to_vec(),
                        original_publication: original.clone(),
                    },
                )
                .await;
                match verified {
                    Err(EventVerificationFailure::Retryable(e)) => return Err(e),
                    Err(EventVerificationFailure::Rejected(_)) => {
                        message
                            .ack_with(jetstream::AckKind::Term)
                            .await
                            .map_err(|e| e.to_string())?;
                        continue;
                    }
                    Ok(_) => {}
                }
                let headers = message.headers.as_ref().ok_or("missing event headers")?;
                let header = |key: &str| {
                    headers
                        .get(key)
                        .map(|v| v.as_str())
                        .ok_or("missing event proof")
                };
                let event: SessionEvent =
                    serde_json::from_str(header("Trellis-Session-Event")?).map_err(|e| e.to_string())?;
                if event.api_generation.get() != row.get::<i64, _>("native_generation") as u64 {
                    message.ack().await.map_err(|e| e.to_string())?;
                    continue;
                }
                let evidence = json!({
                    "event": event,
                    "proof": header("proof")?,
                    "publishedAt": original.published_at,
                    "descriptor": header("Trellis-Event-Descriptor")?,
                });
                let seq = info.stream_sequence as i64;
                let now = crate::clock::unix_now();
                sqlx::query(
                    "INSERT INTO trellis_platform.hook_intake
                       (tenant_id,source_id,event_id,stream_sequence,received_at,selection_epoch,evidence,payload)
                     SELECT tenant_id,source_id,$3,$4,$5,epoch,$6,$7 FROM trellis_platform.hook_sources
                     WHERE tenant_id=$1 AND source_id=$2 ON CONFLICT DO NOTHING",
                )
                .bind(tid)
                .bind(&source)
                .bind(&event.event_id)
                .bind(seq)
                .bind(now)
                .bind(evidence)
                .bind(message.payload.as_ref())
                .execute(store.pool())
                .await
                .map_err(|e| e.to_string())?;
                let mut stalled = None;
                loop {
                    match page(&store, &source, &event.event_id, &mut mappings).await {
                        Ok(done) => {
                            wake.notify_one();
                            retry.succeeded();
                            if done {
                                break;
                            }
                        }
                        Err(AuthError::ResourceLimit) => {
                            let last = stalled.get_or_insert_with(tokio::time::Instant::now);
                            if last.elapsed() >= Duration::from_secs(15) {
                                refresh_floor().await?;
                                *last = tokio::time::Instant::now();
                            }
                            tokio::time::sleep(Duration::from_secs(1)).await;
                        }
                        Err(e) => return Err(e.to_string()),
                    }
                    message
                        .ack_with(jetstream::AckKind::Progress)
                        .await
                        .map_err(|e| e.to_string())?;
                }
                if stalled.is_some() {
                    refresh_floor().await?;
                }
                message.double_ack().await.map_err(|e| e.to_string())?;
            }
            Ok::<(), String>(())
        }.await;
        if let Err(error) = result {
            if let Some(held) = log.admit() {
                tracing::warn!(%error,held,%source,"outgoing intake interrupted");
            }
        }
        tokio::time::sleep(retry.failed()).await;
    }
}

// Revisions are immutable. Cache the compiled projection, never authorization
// or a destination's mutable filters. Each worker serves exactly one tenant.
type Revision = (String, i64, i64, String);
async fn page(
    store: &Store,
    source: &str,
    event: &str,
    mappings: &mut BoundedLru<Revision, Mapping>,
) -> Result<bool, AuthError> {
    let tid = store.tenant_id();
    let mut tx = store.pool().begin().await?;
    let Some(row) = sqlx::query("SELECT next_epoch,selection_epoch,stream_sequence,evidence,payload,received_at
                                 FROM trellis_platform.hook_intake WHERE tenant_id=$1 AND source_id=$2
                                   AND event_id=$3 AND NOT complete FOR UPDATE")
        .bind(tid)
        .bind(source)
        .bind(event)
        .fetch_optional(&mut *tx)
        .await?
    else {
        return Ok(true);
    };
    let seq: i64 = row.get("stream_sequence");
    let now: i64 = row.get("received_at");
    let subject = row.get::<Value, _>("evidence")["event"]["subject"].clone();
    let payload: Value = serde_json::from_slice(row.get("payload"))?;
    let mut cursor: i64 = row.get("next_epoch");
    let rows = sqlx::query("SELECT d.subscription_id,d.epoch,d.api_id,d.hook,d.filters,d.revision,d.generation,
                            CASE WHEN subscriber IS NOT NULL THEN
                            (SELECT jsonb_agg(filters) FROM trellis_platform.hook_transitions h
                              WHERE h.tenant_id=d.tenant_id
                            AND h.subscription_id=d.subscription_id AND h.last_sequence>=$5) END history
                            FROM trellis_platform.hook_destinations d
                            WHERE d.tenant_id=$1 AND d.source_id=$2 AND d.epoch>$3 AND d.epoch<=$4
                              AND d.first_sequence<=$5 AND disabled_at IS NULL AND verified AND NOT suspended
                            ORDER BY d.epoch LIMIT 128 FOR SHARE OF d")
        .bind(tid)
        .bind(source)
        .bind(cursor)
        .bind(row.get::<i64, _>("selection_epoch"))
        .bind(seq)
        .fetch_all(&mut *tx)
        .await?;
    let mut done = rows.len() < 128;
    let mut projected = HashMap::new();
    let mut deliveries = Vec::new();
    let mut destinations = Vec::new();
    let mut bodies = Vec::new();
    let mut bytes = 0;
    for target in rows {
        if bytes >= 4 * 1024 * 1024 {
            done = false;
            break;
        }
        cursor = target.get("epoch");
        let api: &str = target.get("api_id");
        let hook: &str = target.get("hook");
        let key = (
            api.to_owned(),
            target.get::<i64, _>("generation"),
            target.get::<i64, _>("revision"),
            hook.to_owned(),
        );
        let filters: Value = target.get("filters");
        let matches = |filters: &Value| {
            filters.as_object().is_some_and(|map| {
                map.iter().all(|(key, value)| {
                    key.split('.').try_fold(&payload, |object, k| object.get(k)) == Some(value)
                })
            })
        };
        if !matches(&filters)
            || target
                .get::<Option<Value>, _>("history")
                .is_some_and(|h| h.as_array().is_some_and(|list| !list.iter().all(matches)))
        {
            continue;
        }
        let body = match projected.entry(key) {
            std::collections::hash_map::Entry::Occupied(v) => v.into_mut(),
            std::collections::hash_map::Entry::Vacant(v) => {
                let mapping = if let Some(cached) = mappings.get_mut(v.key()) {
                    cached
                } else {
                    let evidence: String = sqlx::query_scalar(
                        "SELECT evidence FROM trellis_platform.http_revisions
                         WHERE tenant_id=$1 AND api_id=$2 AND generation=$3 AND revision=$4",
                    )
                    .bind(tid)
                    .bind(api)
                    .bind(v.key().1)
                    .bind(v.key().2)
                    .fetch_one(&mut *tx)
                    .await?;
                    let graph = trellis_idl::compile_evidence(super::decode(&evidence)?)
                        .map_err(|_| AuthError::Unavailable)?;
                    let mapping = Mapping::new(&graph, api, hook)?;
                    mappings.get_or_insert_with(v.key().clone(), || mapping)
                };
                let mut template =
                    trellis_protocol::derive_event_subject(&mapping.api, &mapping.event)?;
                for path in &mapping.paths {
                    template.push_str(&format!(".{{/{}}}", path.join("/")));
                }
                if trellis_rs::client::resolve_subject(&template, &payload)
                    .ok()
                    .as_deref()
                    != subject.as_str()
                {
                    // A signed Event whose parameters disagree with its subject
                    // must never authorize a send or stall subsequent intake.
                    continue;
                }
                let Ok(value) = mapping.projection.project(payload.clone()) else {
                    continue;
                };
                v.insert(serde_json::to_vec(&value)?)
            }
        };
        deliveries.push(IdKind::HookDelivery.generate());
        destinations.push(target.get::<String, _>("subscription_id"));
        bodies.push(body.clone());
        bytes += body.len();
    }
    if !deliveries.is_empty() {
        // Reserve only new rows. Redelivery can resume the same page on any replica.
        let (count, bytes): (i32, i64) = sqlx::query_as("WITH inserted AS (
             INSERT INTO trellis_platform.hook_deliveries
             (tenant_id,delivery_id,subscription_id,source_id,event_id,body,state,available_at,created_at)
             SELECT $1,id,destination,$2,$3,body,'pending',$4,$4
             FROM unnest($5::text[], $6::text[], $7::bytea[]) AS batch(id,destination,body)
             ON CONFLICT DO NOTHING RETURNING octet_length(body) AS size
             ) SELECT count(*)::integer,COALESCE(sum(size),0) FROM inserted")
            .bind(tid)
            .bind(source)
            .bind(event)
            .bind(now)
            .bind(deliveries)
            .bind(destinations)
            .bind(bodies)
            .fetch_one(&mut *tx)
            .await?;
        reserve(&mut tx, tid, count, bytes).await?;
    }
    sqlx::query("UPDATE trellis_platform.hook_intake SET next_epoch=$4,complete=$5 WHERE tenant_id=$1 AND source_id=$2
                   AND event_id=$3")
        .bind(tid)
        .bind(source)
        .bind(event)
        .bind(cursor)
        .bind(done)
        .execute(&mut *tx)
        .await?;
    if done {
        sqlx::query(
            "UPDATE trellis_platform.hook_sources SET last_sequence=GREATEST(last_sequence,$3),
                       last_intake=GREATEST(last_intake,$4) WHERE tenant_id=$1 AND source_id=$2",
        )
        .bind(tid)
        .bind(source)
        .bind(seq)
        .bind(now)
        .execute(&mut *tx)
        .await?;
    }
    tx.commit().await?;
    Ok(done)
}

async fn claim(store: &Store) -> Result<Option<sqlx::postgres::PgRow>, AuthError> {
    let now = crate::clock::unix_now();
    let tid = store.tenant_id();
    let mut tx = store.pool().begin().await?;
    // Every replica must see leases from the previous claim before counting.
    // Avoid any write or row lock when the queue is idle.
    if sqlx::query(
        "SELECT FROM trellis_platform.hook_pressure p WHERE tenant_id=$1 AND pending>0
                    AND EXISTS (SELECT FROM trellis_platform.hook_deliveries d WHERE d.tenant_id=$1
                    AND state='pending' AND available_at<=$2) FOR UPDATE SKIP LOCKED",
    )
    .bind(tid)
    .bind(now)
    .fetch_optional(&mut *tx)
    .await?
    .is_none()
    {
        return Ok(None);
    }
    let Some(row) = sqlx::query("SELECT d.delivery_id,d.subscription_id,d.event_id,d.body,d.attempts,d.replays,d.created_at,s.url,s.issuer_pem,
                                   s.sealed_secret,s.customer,s.version,s.suspended,
                                 CASE WHEN s.subscriber IS NOT NULL THEN trellis_platform.hook_allowed(s.tenant_id,
                                   s.subscriber,s.customer,$2) END allowed,
                                 CASE WHEN s.subscriber IS NOT NULL THEN (SELECT payload
                                   FROM trellis_platform.hook_intake i
                                 WHERE i.tenant_id=d.tenant_id AND i.source_id=d.source_id
                                   AND i.event_id=d.event_id) END payload,
                                 CASE WHEN s.overlap_until>$2 THEN s.sealed_previous END AS previous_secret
                                 FROM trellis_platform.hook_deliveries d
                                   JOIN trellis_platform.hook_destinations s USING(tenant_id,subscription_id)
                                 WHERE d.tenant_id=$1 AND d.state='pending' AND d.available_at<=$2
                                   AND s.disabled_at IS NULL
                                 AND (SELECT count(*) FROM trellis_platform.hook_deliveries x WHERE x.tenant_id=$1
                                   AND x.state='pending' AND x.lease_until>$2)<16
                                 AND (SELECT count(*) FROM trellis_platform.hook_deliveries x
                                   WHERE x.tenant_id=d.tenant_id AND x.subscription_id=d.subscription_id
                                 AND x.state='pending' AND x.lease_until>$2)<2
                                 ORDER BY d.available_at,d.delivery_id LIMIT 1 FOR UPDATE OF d,s SKIP LOCKED")
        .bind(tid)
        .bind(now)
        .fetch_optional(&mut *tx)
        .await?
    else {
        return Ok(None);
    };
    sqlx::query("UPDATE trellis_platform.hook_deliveries SET attempts=attempts+1,available_at=$3,lease_until=$3
                 WHERE tenant_id=$1 AND delivery_id=$2")
        .bind(tid)
        .bind(row.get::<&str, _>("delivery_id"))
        .bind(now + 30)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(Some(row))
}

async fn send(workspace: &Workspace, row: sqlx::postgres::PgRow) -> Result<(), AuthError> {
    let store = &workspace.store;
    let tid = store.tenant_id();
    let destination: &str = row.get("subscription_id");
    let id: &str = row.get("delivery_id");
    let event: &str = row.get("event_id");
    let body: &[u8] = row.get("body");
    let attempts = row.get::<i32, _>("attempts") + 1;
    let replay = row.get::<i32, _>("replays") > 0;
    let age = crate::clock::unix_now() - row.get::<i64, _>("created_at");
    let expired = if replay {
        age >= 604800
    } else {
        age >= 86400 || attempts > 8
    };
    let mut skip = false;
    let mut retry = false;
    let customer: Option<Value> = row.get("customer");
    if let Some(proposal) = customer.as_ref().filter(|_| !expired) {
        let allowed = row.get::<Option<bool>, _>("allowed") == Some(true);
        let version: i64 = row.get("version");
        if !allowed || row.get::<bool, _>("suspended") {
            // Expiry need not produce an explicit grant change. Retire all
            // retries under the same destination lock used by intake.
            let mut tx = store.pool().begin().await?;
            let stopped = sqlx::query(
                "UPDATE trellis_platform.hook_destinations SET suspended=true,version=version+1,
                     proposal=NULL,proposed_key=NULL,verifying=NULL,verify_due=NULL
                 WHERE tenant_id=$1 AND subscription_id=$2 AND version=$3 AND disabled_at IS NULL
                   AND (suspended OR NOT trellis_platform.hook_allowed(tenant_id,subscriber,customer,$4))",
            )
            .bind(tid)
            .bind(destination)
            .bind(version)
            .bind(crate::clock::unix_now())
            .execute(&mut *tx)
            .await?;
            if stopped.rows_affected() == 1 {
                super::cancel_pending(&mut tx, tid, destination).await?;
                tx.commit().await?;
                return Ok(());
            }
            tx.commit().await?;
            skip = true;
        } else {
            let mut request = proposal["request"].clone();
            request["revision"] = json!(version.to_string());
            request["deliveryId"] = json!(id);
            request["eventId"] = json!(event);
            request["attempt"] = json!(attempts);
            request["payload"] = serde_json::from_slice(row.get("payload"))?;
            request["constraints"] = proposal["constraints"].clone();
            match workspace.decide(proposal, true, &request).await {
                Ok(answer) if answer["deliver"] == false => skip = true,
                Ok(answer) if answer["deliver"] == true => {}
                _ => retry = true,
            }
            // Never use a decision across a replacement, cancellation, grant
            // change or a lease takeover. A surviving candidate is retried.
            let current: bool = sqlx::query_scalar("SELECT EXISTS(SELECT FROM trellis_platform.hook_destinations s
                                                    JOIN trellis_platform.hook_deliveries d USING(tenant_id,
                                                      subscription_id)
                                                    WHERE s.tenant_id=$1 AND d.delivery_id=$2 AND d.state='pending'
                                                      AND d.attempts=$3 AND d.lease_until>$4
                                                    AND s.version=$5 AND s.disabled_at IS NULL AND NOT s.suspended
                                                    AND trellis_platform.hook_allowed(s.tenant_id,s.subscriber,
                                                      s.customer,$4))")
                .bind(tid)
                .bind(id)
                .bind(attempts)
                .bind(crate::clock::unix_now())
                .bind(version)
                .fetch_one(store.pool())
                .await?;
            if !current {
                retry = true;
                skip = false;
            }
        }
    }
    let status = if expired || skip || retry {
        None
    } else {
        let now = crate::clock::unix_now();
        let mut signatures = Vec::new();
        for field in ["sealed_secret", "previous_secret"] {
            if let Some(sealed) = row.get::<Option<&[u8]>, _>(field) {
                let key = store.unseal_bytes("outgoing", destination, sealed)?;
                let mut signer = ring::hmac::Context::with_key(&ring::hmac::Key::new(
                    ring::hmac::HMAC_SHA256,
                    &key,
                ));
                signer.update(format!("{now}.{id}.{event}.").as_bytes());
                signer.update(body);
                let mut signature = String::with_capacity(64);
                for b in signer.sign().as_ref() {
                    use std::fmt::Write;
                    write!(&mut signature, "{b:02x}").unwrap();
                }
                signatures.push(signature);
            }
        }
        if signatures.is_empty() {
            return Err(AuthError::Denied);
        }
        let client = if customer.is_some() {
            let url = url::Url::parse(row.get("url")).map_err(|_| AuthError::Denied)?;
            if !remote_http::public_url(&url) {
                return Err(AuthError::Denied);
            }
            remote_http::client()
                .timeout(Duration::from_secs(10))
                .build()
                .map_err(|_| AuthError::Unavailable)?
        } else {
            receiver(row.get("issuer_pem"))?
        };
        client
            .post(row.get::<&str, _>("url"))
            .header("Content-Type", "application/json")
            .header("Trellis-Webhook-Type", "delivery")
            .header("Trellis-Delivery-Id", id)
            .header("Trellis-Event-Id", event)
            .header("Trellis-Timestamp", now.to_string())
            .header("Trellis-Signature", signatures.join(","))
            .body(body.to_vec())
            .send()
            .await
            .ok()
            .map(|r| i32::from(r.status().as_u16()))
    };
    let state = match status {
        _ if skip => "cancelled",
        Some(200..=299) => "sent",
        None | Some(408 | 429 | 500..=599) if !expired && !replay && attempts < 8 => "pending",
        _ => "dead",
    };
    let mut backoff = Backoff::new(Duration::from_secs(2), Duration::from_secs(3600));
    for _ in 1..attempts {
        backoff.failed();
    }
    let next = crate::clock::unix_now() + backoff.next_delay().as_secs() as i64;
    let mut tx = store.pool().begin().await?;
    let changed = sqlx::query("UPDATE trellis_platform.hook_deliveries SET state=$4,last_status=$5,available_at=$6,lease_until=NULL
                               WHERE tenant_id=$1 AND delivery_id=$2 AND attempts=$3 AND state='pending'")
        .bind(tid)
        .bind(id)
        .bind(attempts)
        .bind(state)
        .bind(status)
        .bind(next)
        .execute(&mut *tx)
        .await?
        .rows_affected();
    if changed == 1 && state != "pending" {
        reserve(&mut tx, tid, -1, -(body.len() as i64)).await?;
    }
    tx.commit().await?;
    Ok(())
}
