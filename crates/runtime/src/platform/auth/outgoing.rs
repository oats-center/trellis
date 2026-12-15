//! Operator-approved exports and the durable outgoing delivery queue.
mod verification;
mod worker;
pub(crate) use worker::run;

use super::{
    postgres::decode,
    rpc::{caller, mutation, requested_id, resolve_operator_tenant, rpc_error},
    Administration, AuthError, PostgresAuthorizationStore as Store,
};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use serde_json::Value;
use sqlx::{PgConnection, Row};
use std::{sync::Arc, time::Duration};
use trellis_idl::{ActionDefinition, ActionId, ActionKind, PackageGraph};
use trellis_protocol::model::{IdKind, Ulid};
use trellis_rs::generated::ParticipantDescriptor;
use trellis_runtime_apis::{__types::trellis::*, apis::trellis_auth_v1::Provider};

const MANAGE: Administration = Administration::ManagePlatform;

pub(super) fn register<P: ParticipantDescriptor>(
    provider: &mut Provider<'_, P>,
    store: Arc<Store>,
    operational: async_nats::Client,
    oauth: Arc<super::OAuthEngine>,
) {
    macro_rules! rpc {
        ($method:ident,$ctx:ident,$i:ident,$target:ident,$code:block)=>{{
            let (store,nats,oauth)=(store.clone(),operational.clone(),oauth.clone());
            provider.$method(move|$ctx,$i|{
                let (store,nats,oauth)=(store.clone(),nats.clone(),oauth.clone());
                async move {
                    let actor=caller(&$ctx,Some(MANAGE)).map_err(rpc_error)?;
                    let $target = resolve_operator_tenant(
                        &store, &oauth, &nats, &actor,
                        $i.tenant_id.as_ref().map(|v| v.as_str()), MANAGE
                    ).await.map_err(rpc_error)?;
                    let result:Result<_,AuthError>=async $code.await;
                    result.map_err(rpc_error)
                }
            });
        }}
    }
    macro_rules! manage {
        ($name:ident,$input:ident,$first:ident,$cmd:expr,$create:expr) => {{
            rpc!($name, ctx, $input, target, {
                let identity = mutation(&ctx, &$input.idempotency_key, Some(MANAGE), &$input)?;
                let $first = if $create {
                    let stream = async_nats::jetstream::new(target.nats.clone())
                        .get_stream(crate::resources::EVENT_STREAM)
                        .await
                        .map_err(|e| AuthError::Broker(e.to_string()))?;
                    stream.cached_info().state.last_sequence as i64 + 1
                } else {
                    0
                };
                let command = $cmd;
                let mut secret = [0; 32];
                getrandom::fill(&mut secret).map_err(|_| AuthError::Unavailable)?;
                let now = crate::clock::unix_now();
                let nonce = IdKind::Audit.generate();
                let (subscription_id, version, issued): (Ulid, u64, String) = target
                    .store
                    .mutate(stringify!($name), &identity, &$input, now, |tx| {
                        let (actor, store, command, nonce) = (
                            identity.actor.clone(),
                            target.store.clone(),
                            command.clone(),
                            nonce.clone(),
                        );
                        Box::pin(async move {
                            Store::require_tenant_capability(
                                tx.conn(),
                                &actor,
                                store.tenant_id(),
                                MANAGE.capability_id(),
                            )
                            .await?;
                            let (id, version) = command
                                .apply(tx.conn(), &store, &actor, &secret, now)
                                .await?;
                            tx.mark_webhooks_changed();
                            Ok((id, version, nonce))
                        })
                    })
                    .await?;
                let signing_secret = (issued == nonce
                    && matches!(command, Change::Rotate(_) | Change::Create(..)))
                .then(|| URL_SAFE_NO_PAD.encode(secret));
                Ok(AuthHttpHookChange {
                    subscription_id,
                    revision: AuthRevision(version.into()),
                    signing_secret,
                    extra: Default::default(),
                })
            });
        }};
    }
    manage!(
        register_http_hooks_create,
        i,
        first,
        Change::Create(i.clone(), first),
        true
    );
    manage!(
        register_http_hooks_resume,
        i,
        first,
        Change::Resume(i.clone(), first),
        true
    );
    manage!(
        register_http_hooks_rotate,
        i,
        _first,
        Change::Rotate(i.clone()),
        false
    );
    manage!(
        register_http_hooks_disable,
        i,
        _first,
        Change::Disable(i.clone()),
        false
    );
    rpc!(register_http_hooks_list, ctx, i, target, {
        let mut items = sqlx::query_scalar::<_, sqlx::types::Json<AuthHttpHook>>("SELECT jsonb_build_object('subscriptionId',s.subscription_id,'apiId',s.api_id,'hook',s.hook,'revision',
               s.version::text,'url',s.url,
             'customer',s.subscriber IS NOT NULL,'disabled',s.disabled_at IS NOT NULL,'suspended',s.suspended,
             'possibleGap',EXISTS(SELECT FROM trellis_platform.hook_sources h WHERE h.tenant_id=s.tenant_id
               AND h.source_id=s.source_id AND possible_gap_at IS NOT NULL),
             'active',s.disabled_at IS NULL AND verified AND NOT suspended,'pending',q.pending::text,'failed',
               q.failed::text)
             FROM (SELECT * FROM trellis_platform.hook_destinations WHERE tenant_id=$1 AND subscription_id>$2
               ORDER BY subscription_id LIMIT 51) s
             CROSS JOIN LATERAL (SELECT count(*) FILTER(WHERE state='pending') pending,
               count(*) FILTER(WHERE state='dead') failed
             FROM trellis_platform.hook_deliveries d WHERE d.tenant_id=s.tenant_id
               AND d.subscription_id=s.subscription_id AND state IN ('pending','dead')) q ORDER BY s.subscription_id")
            .bind(&target.tenant_id)
            .bind(i.after.map(|a| a.to_string()).unwrap_or_default())
            .fetch_all(target.store.pool())
            .await?
            .into_iter()
            .map(|v| v.0)
            .collect::<Vec<_>>();
        let next = if items.len() > 50 {
            items.pop();
            items.last().map(|v| v.subscription_id)
        } else {
            None
        };
        Ok(AuthHttpHooks {
            items,
            next,
            extra: Default::default(),
        })
    });
    rpc!(register_http_hooks_deliveries, ctx, i, target, {
        let mut items = sqlx::query("SELECT delivery_id,event_id,state,attempts,replays,last_status FROM trellis_platform.hook_deliveries
                                     WHERE tenant_id=$1 AND subscription_id=$2 AND delivery_id>$3
                                       ORDER BY delivery_id LIMIT 51")
            .bind(&target.tenant_id)
            .bind(requested_id(
                &i.subscription_id,
                &[IdKind::HookSubscription],
            )?)
            .bind(i.after.map(|v| v.to_string()).unwrap_or_default())
            .fetch_all(target.store.pool())
            .await?
            .iter()
            .map(delivery)
            .collect::<Result<Vec<_>, _>>()?;
        let next = if items.len() > 50 {
            items.pop();
            items.last().map(|v| v.delivery_id)
        } else {
            None
        };
        Ok(AuthHttpDeliveries {
            items,
            next,
            extra: Default::default(),
        })
    });
    rpc!(register_http_hooks_replay, ctx, i, target, {
        let identity = mutation(&ctx, &i.idempotency_key, Some(MANAGE), &i)?;
        let now = crate::clock::unix_now();
        let delivery_id = requested_id(&i.delivery_id, &[IdKind::HookDelivery])?;
        target
            .store
            .mutate("http.replay", &identity, &i, now, |tx| {
                let (actor, tid, id) = (
                    identity.actor.clone(),
                    target.tenant_id.clone(),
                    delivery_id.clone(),
                );
                Box::pin(async move {
                    Store::require_tenant_capability(
                        tx.conn(),
                        &actor,
                        &tid,
                        MANAGE.capability_id(),
                    )
                    .await?;
                    let row = sqlx::query("UPDATE trellis_platform.hook_deliveries d SET replays=replays+1,state='pending',available_at=$3
                                           WHERE d.tenant_id=$1 AND delivery_id=$2 AND state='dead' AND replays<3
                                             AND created_at>$3::bigint-604800
                                           AND EXISTS(SELECT FROM trellis_platform.hook_destinations s
                                             WHERE s.tenant_id=d.tenant_id AND s.subscription_id=d.subscription_id
                                             AND disabled_at IS NULL AND verified AND NOT suspended
                                             AND (subscriber IS NULL OR trellis_platform.hook_allowed(s.tenant_id,
                                             subscriber,customer,$3)))
                                           RETURNING delivery_id,event_id,state,attempts,replays,last_status,
                                             octet_length(body) AS size")
                        .bind(&tid)
                        .bind(id)
                        .bind(now)
                        .fetch_optional(tx.conn())
                        .await?
                        .ok_or_else(|| AuthError::Conflict("delivery cannot be replayed".into()))?;
                    reserve(tx.conn(), &tid, 1, i64::from(row.get::<i32, _>("size"))).await?;
                    delivery(&row)
                })
            })
            .await
    });
}

fn delivery(r: &sqlx::postgres::PgRow) -> Result<AuthHttpDelivery, AuthError> {
    Ok(AuthHttpDelivery {
        delivery_id: r
            .get::<String, _>("delivery_id")
            .parse()
            .map_err(|_| AuthError::Unavailable)?,
        event_id: r
            .get::<String, _>("event_id")
            .parse()
            .map_err(|_| AuthError::Unavailable)?,
        state: r.get("state"),
        attempts: r.get::<i32, _>("attempts") as u32,
        replays: r.get::<i32, _>("replays") as u32,
        last_status: r.get::<Option<i32>, _>("last_status").map(|s| s as u32),
        extra: Default::default(),
    })
}

/// The caller holds the destination lock, excluding new intake until commit.
pub(super) async fn cancel_pending(
    conn: &mut PgConnection,
    tid: &str,
    destination: &str,
) -> Result<(), AuthError> {
    let (count, bytes): (i32, i64) = sqlx::query_as(
        "WITH cancelled AS (
            UPDATE trellis_platform.hook_deliveries SET state='cancelled',lease_until=NULL
            WHERE tenant_id=$1 AND subscription_id=$2 AND state='pending'
            RETURNING octet_length(body) AS size
        ) SELECT count(*)::integer,coalesce(sum(size),0) FROM cancelled",
    )
    .bind(tid)
    .bind(destination)
    .fetch_one(&mut *conn)
    .await?;
    if count > 0 {
        reserve(conn, tid, -count, -bytes).await?;
    }
    Ok(())
}

pub(super) async fn reserve(
    conn: &mut PgConnection,
    tid: &str,
    count: i32,
    bytes: i64,
) -> Result<(), AuthError> {
    if sqlx::query(
        "UPDATE trellis_platform.hook_pressure SET pending=pending+$2,bytes=bytes+$3
                    WHERE tenant_id=$1 AND pending+$2<=10000 AND bytes+$3<=268435456",
    )
    .bind(tid)
    .bind(count)
    .bind(bytes)
    .execute(conn)
    .await?
    .rows_affected()
        != 1
    {
        return Err(AuthError::ResourceLimit);
    }
    Ok(())
}

fn receiver(issuer: Option<&str>) -> Result<reqwest::Client, AuthError> {
    let mut client = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .https_only(true)
        .timeout(Duration::from_secs(10));
    if let Some(pem) = issuer {
        let cert = reqwest::Certificate::from_pem(pem.as_bytes())
            .map_err(|_| AuthError::Invalid("invalid HTTPS issuer".into()))?;
        client = client.add_root_certificate(cert);
    }
    client.build().map_err(|_| AuthError::Unavailable)
}

pub(super) struct Mapping {
    pub(super) customer: Option<(String, trellis_idl::ValueProjection)>,
    pub(super) api: String,
    event: String,
    paths: Vec<Vec<String>>,
    projection: trellis_idl::ValueProjection,
}

impl Mapping {
    pub(super) async fn allocate(
        &self,
        conn: &mut PgConnection,
        tid: &str,
        first: i64,
    ) -> Result<(String, i64), AuthError> {
        let subject = trellis_protocol::derive_event_wildcard_subject(
            &self.api,
            &self.event,
            self.paths.len(),
        )?;
        let native_generation: i64 = sqlx::query_scalar("SELECT generation FROM trellis_platform.accepted_apis WHERE tenant_id=$1 AND api_id=$2")
            .bind(tid)
            .bind(&self.api)
            .fetch_one(&mut *conn)
            .await?;
        let source = super::postgres::digest(&(tid, &self.api, native_generation, &self.event))?;
        let epoch: i64 = sqlx::query_scalar("INSERT INTO trellis_platform.hook_sources AS s(tenant_id,source_id,native_api,native_generation,event_name,
                                               subject,epoch,first_sequence)
                                             VALUES ($1,$2,$3,$4,$5,$6,1,$7) ON CONFLICT (tenant_id,
                                               source_id) DO UPDATE SET epoch=s.epoch+1,
                                               first_sequence=least(s.first_sequence,excluded.first_sequence)
                                               RETURNING epoch")
            .bind(tid)
            .bind(&source)
            .bind(&self.api)
            .bind(native_generation)
            .bind(&self.event)
            .bind(subject)
            .bind(first)
            .fetch_one(&mut *conn)
            .await?;
        let count: i64 = sqlx::query_scalar("SELECT count(*) FROM trellis_platform.hook_destinations WHERE tenant_id=$1 AND source_id=$2 AND disabled_at IS NULL")
            .bind(tid)
            .bind(&source)
            .fetch_one(&mut *conn)
            .await?;
        if count >= 1000 {
            return Err(AuthError::ResourceLimit);
        }

        sqlx::query("INSERT INTO trellis_platform.hook_pressure(tenant_id) VALUES($1) ON CONFLICT DO NOTHING").bind(tid).execute(conn).await?;
        Ok((source, epoch))
    }
    pub(super) fn new(graph: &Arc<PackageGraph>, id: &str, name: &str) -> Result<Self, AuthError> {
        let hook = graph
            .root_package()
            .http_apis()
            .values()
            .find(|api| api.identity.as_str() == id)
            .and_then(|api| api.hooks.get(name))
            .ok_or_else(|| AuthError::NotFound("system hook".into()))?;
        let native = graph.api(&hook.api).ok_or(AuthError::Unavailable)?;
        let mut customer = None;
        let mut event = hook.name.clone();
        if hook.customer {
            let h = native
                .definition()
                .hooks()
                .get(&hook.name)
                .ok_or(AuthError::Unavailable)?;
            event = h.event.clone();
            customer = Some((
                hook.name.clone(),
                trellis_idl::ValueProjection::new(graph.clone(), h.input.clone())
                    .map_err(|_| AuthError::Unavailable)?,
            ));
        }
        let Some(ActionDefinition::Event {
            payload,
            parameters,
        }) = native.definition().actions().get(&ActionId {
            kind: ActionKind::Event,
            name: event.clone(),
        })
        else {
            return Err(AuthError::Unavailable);
        };
        let projection = trellis_idl::ValueProjection::new(graph.clone(), payload.clone())
            .map_err(|e| AuthError::Invalid(e.to_string()))?;
        Ok(Self {
            api: hook.api.to_string(),
            event,
            customer,
            paths: parameters.clone(),
            projection,
        })
    }
}

#[derive(Clone)]
enum Change {
    Create(AuthHttpHookCreateRequest, i64),
    Disable(AuthHttpHookChangeRequest),
    Rotate(AuthHttpHookChangeRequest),
    Resume(AuthHttpHookChangeRequest, i64),
}

impl Change {
    async fn apply(
        self,
        conn: &mut PgConnection,
        store: &Store,
        actor: &str,
        secret: &[u8],
        now: i64,
    ) -> Result<(Ulid, u64), AuthError> {
        let tid = store.tenant_id();
        let stale = || AuthError::Conflict("subscription changed or disabled".into());
        match self {
            Self::Create(input, first) => {
                let url = url::Url::parse(input.url.as_str())
                    .map_err(|_| AuthError::Invalid("invalid destination URL".into()))?;
                if url.scheme() != "https"
                    || !url.username().is_empty()
                    || url.password().is_some()
                    || url.fragment().is_some()
                {
                    return Err(AuthError::Invalid(
                        "expected HTTPS destination without user information or fragment".into(),
                    ));
                }
                receiver(input.issuer_pem.as_deref())?;
                let (evidence, openapi): (String, Value) = sqlx::query_as("SELECT evidence,openapi FROM trellis_platform.http_revisions r
                     JOIN trellis_platform.http_apis a USING(tenant_id,api_id,generation) WHERE tenant_id=$1
                       AND api_id=$2 AND generation=$3 AND r.revision=$4 AND NOT retired")
                    .bind(tid)
                    .bind(input.api_id.as_str())
                    .bind(input.generation.0 .0 as i64)
                    .bind(input.revision.0 .0 as i64)
                    .fetch_optional(&mut *conn)
                    .await?
                    .ok_or_else(stale)?;
                let graph = trellis_idl::compile_evidence(decode(&evidence)?)
                    .map_err(|e| AuthError::Invalid(e.to_string()))?;
                let mapping = Mapping::new(&graph, input.api_id.as_str(), input.hook.as_str())?;
                super::http_bridge::verify_publication(conn, tid, input.api_id.as_str(), &graph)
                    .await?;
                let mut schema =
                    openapi["webhooks"][input.hook.as_str()]["post"]["x-trellis-filters"].clone();
                schema["components"] = openapi["components"].clone();
                let filters = serde_json::to_value(input.filters)?;
                if !jsonschema::validator_for(&schema)
                    .map_err(|_| AuthError::Unavailable)?
                    .is_valid(&filters)
                {
                    return Err(AuthError::Invalid("invalid subscription filters".into()));
                }
                if mapping.customer.is_some() {
                    return Err(AuthError::Denied);
                }
                let (source, epoch) = mapping.allocate(conn, tid, first).await?;
                let subscription = Ulid::generate_for(IdKind::HookSubscription);
                let id = subscription.to_string();
                sqlx::query("INSERT INTO trellis_platform.hook_destinations(tenant_id,subscription_id,source_id,epoch,first_sequence,api_id,
                               generation,revision,hook,filters,url,issuer_pem,sealed_secret,approved_by,created_at)
                             VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15)")
                    .bind(tid)
                    .bind(&id)
                    .bind(source)
                    .bind(epoch)
                    .bind(first)
                    .bind(input.api_id.as_str())
                    .bind(input.generation.0 .0 as i64)
                    .bind(input.revision.0 .0 as i64)
                    .bind(input.hook.as_str())
                    .bind(filters)
                    .bind(url.as_str())
                    .bind(input.issuer_pem)
                    .bind(store.seal_bytes("outgoing", &id, secret)?)
                    .bind(actor)
                    .bind(now)
                    .execute(conn)
                    .await?;
                Ok((subscription, 1))
            }
            Self::Resume(i, first) => {
                let id = requested_id(&i.subscription_id, &[IdKind::HookSubscription])?;
                let (version, source): (i64, String) = sqlx::query_as("UPDATE trellis_platform.hook_destinations SET version=version+1,approved_by=$4,
                     suspended=false,first_sequence=$5 WHERE tenant_id=$1 AND subscription_id=$2 AND version=$3
                     AND suspended AND subscriber IS NULL AND disabled_at IS NULL RETURNING version,source_id")
                    .bind(tid)
                    .bind(id)
                    .bind(i.expected_revision.0 .0 as i64)
                    .bind(actor)
                    .bind(first)
                    .fetch_optional(&mut *conn)
                    .await?
                    .ok_or_else(stale)?;
                sqlx::query("UPDATE trellis_platform.hook_sources SET first_sequence=least(first_sequence,$3)
                             WHERE tenant_id=$1 AND source_id=$2")
                    .bind(tid)
                    .bind(source)
                    .bind(first)
                    .execute(conn)
                    .await?;
                Ok((i.subscription_id, version as u64))
            }
            Self::Rotate(i) => {
                let id = requested_id(&i.subscription_id, &[IdKind::HookSubscription])?;
                let version: i64 = sqlx::query_scalar("UPDATE trellis_platform.hook_destinations SET version=version+1,sealed_previous=sealed_secret,sealed_secret=$4,
                       overlap_until=$5
                     WHERE subscriber IS NULL AND tenant_id=$1 AND subscription_id=$2 AND version=$3
                       AND disabled_at IS NULL RETURNING version")
                    .bind(tid)
                    .bind(&id)
                    .bind(i.expected_revision.0 .0 as i64)
                    .bind(store.seal_bytes("outgoing", &id, secret)?)
                    .bind(now + 86400)
                    .fetch_optional(conn)
                    .await?
                    .ok_or_else(stale)?;
                Ok((i.subscription_id, version as u64))
            }
            Self::Disable(i) => {
                let id = requested_id(&i.subscription_id, &[IdKind::HookSubscription])?;
                let version: i64 = sqlx::query_scalar("UPDATE trellis_platform.hook_destinations SET version=version+1,disabled_at=$4,sealed_secret=NULL,
                       sealed_previous=NULL,proposed_key=NULL,proposal=NULL,verify_due=NULL,verifying=NULL
                     WHERE tenant_id=$1 AND subscription_id=$2 AND version=$3 AND disabled_at IS NULL
                       RETURNING version")
                    .bind(tid)
                    .bind(&id)
                    .bind(i.expected_revision.0 .0 as i64)
                    .bind(now)
                    .fetch_optional(&mut *conn)
                    .await?
                    .ok_or_else(stale)?;
                cancel_pending(conn, tid, &id).await?;
                Ok((i.subscription_id, version as u64))
            }
        }
    }
}

/// Stop continuing exports even when no delivery observes the period between
/// withdrawal and regrant. Invalidate challenges and release queued bytes in
/// the same transaction as the change to the owner's persistent grants.
pub(super) async fn suspend_invalid(
    conn: &mut PgConnection,
    tenant: &str,
    scope: &super::EnforcementScope,
    now: i64,
) -> Result<(), AuthError> {
    let (owner, role) = match scope {
        super::EnforcementScope::Principal(id) => (Some(id), None),
        super::EnforcementScope::Role(id) => (None, Some(id)),
        _ => return Ok(()),
    };
    let (count,bytes):(i32,i64) = sqlx::query_as(
        "WITH affected AS (
             SELECT $2::text AS principal_id WHERE $2 IS NOT NULL
             UNION ALL
             SELECT principal_id FROM trellis_platform.role_assignments
             WHERE tenant_id=$1 AND role_id=$3
         ), stopped AS (
             UPDATE trellis_platform.hook_destinations s SET
                 suspended=true,version=version+1,proposal=NULL,proposed_key=NULL,
                 verifying=NULL,verify_due=NULL,disabled_at=CASE WHEN NOT verified THEN $4::bigint END
             FROM affected a
             WHERE s.tenant_id=$1 AND s.subscriber=a.principal_id AND s.disabled_at IS NULL
               AND (NOT s.suspended OR s.proposal IS NOT NULL)
               AND NOT trellis_platform.hook_allowed($1,s.subscriber,coalesce(s.customer,s.proposal),$4)
             RETURNING subscription_id
         ), cancelled AS (
             UPDATE trellis_platform.hook_deliveries d SET state='cancelled'
             FROM stopped s WHERE d.tenant_id=$1 AND d.subscription_id=s.subscription_id AND d.state='pending'
             RETURNING octet_length(d.body) size
         )
         SELECT count(*)::integer,coalesce(sum(size),0) FROM cancelled")
        .bind(tenant).bind(owner).bind(role).bind(now).fetch_one(&mut *conn).await?;
    if count > 0 {
        reserve(conn, tenant, -count, -bytes).await?;
    }
    Ok(())
}
