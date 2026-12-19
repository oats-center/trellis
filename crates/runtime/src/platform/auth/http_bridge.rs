//! HTTP publications are tenant-owned consumers of accepted native actions.
//! Only an enabled mount claims a segment on the installation's public origin.
use super::{
    postgres::{decode, digest, json},
    rpc::{caller, mutation, resolve_operator_tenant, rpc_error},
    Administration, AuthError, PostgresAuthorizationStore as Store,
};
use sqlx::PgConnection;
use std::{collections::BTreeMap, sync::Arc};
use trellis_idl::{
    compile_evidence, http::PreparedHttpApi, ActionKind, ActionSelection, InteractionDirection,
    InteractionSelection, PackageEvidence, PackageGraph,
};
use trellis_protocol::model::IdKind;
use trellis_rs::generated::ParticipantDescriptor;
use trellis_runtime_apis::{__types::trellis::*, apis::trellis_auth_v1::Provider};

const ADMIN: Administration = Administration::AcceptApis;

pub(super) fn register<P: ParticipantDescriptor>(
    provider: &mut Provider<'_, P>,
    store: Arc<Store>,
    operational: async_nats::Client,
    oauth: Arc<super::OAuthEngine>,
) {
    macro_rules! route {
        ($registration:ident, $context:ident, $input:ident,
         $store:ident, $actor:ident, $body:expr) => {{
            let store = store.clone();
            let oauth = oauth.clone();
            let operational = operational.clone();
            provider.$registration(move |$context, $input| {
                let store = store.clone();
                let oauth = oauth.clone();
                let operational = operational.clone();
                async move {
                    let $actor = caller(&$context, Some(ADMIN)).map_err(rpc_error)?;
                    let $store = resolve_operator_tenant(
                        &store,
                        &oauth,
                        &operational,
                        &$actor,
                        $input.tenant_id.as_ref().map(|t| t.as_str()),
                        ADMIN,
                    )
                    .await
                    .map_err(rpc_error)?
                    .store;
                    let result: Result<_, AuthError> = async { $body }.await;
                    result.map_err(rpc_error)
                }
            });
        }};
    }
    route!(register_http_apis_review, context, input, store, actor, {
        let tid = store.tenant_id().to_owned();
        let evidence: PackageEvidence =
            serde_json::from_value(serde_json::to_value(&input.package_evidence)?)?;
        store
            .transaction("http.review", |tx| {
                let (tid, actor, api, evidence) = (
                    tid.clone(),
                    actor.clone(),
                    input.api_id.clone(),
                    evidence.clone(),
                );
                Box::pin(async move {
                    Store::require_tenant_capability(
                        tx.conn(),
                        &actor,
                        &tid,
                        ADMIN.capability_id(),
                    )
                    .await?;
                    review(tx.conn(), &tid, &api, &evidence).await
                })
            })
            .await
    });
    route!(register_http_apis_list, context, input, store, actor, {
        let tid = store.tenant_id().to_owned();
        store
            .transaction("http.list", |tx| {
                let (tid, actor, after) = (tid.clone(), actor.clone(), input.after.clone());
                let describe = input.describe.clone();
                Box::pin(async move {
                    Store::require_tenant_capability(
                        tx.conn(),
                        &actor,
                        &tid,
                        ADMIN.capability_id(),
                    )
                    .await?;
                    if let Some(target) = describe {
                        if after.is_some() {
                            return Err(AuthError::Invalid(
                                "choose a revision or a page cursor".into(),
                            ));
                        }
                        let id = target.api_id.as_str();
                        let candidate = installed_graph(
                            tx.conn(),
                            &tid,
                            id,
                            target.generation.0 .0 as i64,
                            target.revision.0 .0 as i64,
                        )
                        .await?
                        .ok_or_else(|| AuthError::NotFound(id.into()))?;
                        let api = candidate
                            .root_package()
                            .http_apis()
                            .values()
                            .find(|api| api.identity.as_str() == id)
                            .ok_or(AuthError::Unavailable)?;
                        let mut routes = Vec::new();
                        for ((method, path), route) in &api.routes {
                            let source = candidate.api(&route.api).ok_or(AuthError::Unavailable)?;
                            let permissions = source
                                .definition()
                                .capabilities()
                                .iter()
                                .filter(|(_, c)| {
                                    !c.public && c.allows.iter().any(|s| s.action == route.action)
                                })
                                .map(|(id, _)| trellis_idl::role_selection_id(id.as_str()).into())
                                .collect();
                            routes.push(AuthHttpRouteInfo {
                                method: method.to_ascii_uppercase(),
                                path: path.clone(),
                                api_id: route.api.to_string().into(),
                                action: route.action.name.clone(),
                                anonymous: route.anonymous,
                                permissions,
                                extra: Default::default(),
                            });
                        }
                        let mut hooks = Vec::new();
                        for (name, hook) in &api.hooks {
                            let source = candidate.api(&hook.api).ok_or(AuthError::Unavailable)?;
                            let permissions = source
                                .definition()
                                .capabilities()
                                .iter()
                                .filter(|(_, c)| hook.customer && c.hooks.contains(&hook.name))
                                .map(|(id, _)| trellis_idl::role_selection_id(id.as_str()).into())
                                .collect();
                            hooks.push(AuthHttpHookInfo {
                                name: name.clone(),
                                api_id: hook.api.to_string().into(),
                                target: hook.name.clone(),
                                customer: hook.customer,
                                permissions,
                                extra: Default::default(),
                            });
                        }
                        return Ok(AuthHttpListResponse {
                            installations: Vec::new(),
                            next: None,
                            declaration: Some(AuthHttpDeclaration {
                                title: api.title.clone(),
                                description: api.description.clone(),
                                routes,
                                hooks,
                                extra: Default::default(),
                            }),
                            extra: Default::default(),
                        });
                    }
                    let mut installations = installations(
                        tx.conn(),
                        &tid,
                        after.as_ref().map_or("", |a| a.as_str()),
                        None,
                    )
                    .await?;
                    let next = if installations.len() > 50 {
                        installations.pop();
                        installations.last().map(|v| v.api_id.clone())
                    } else {
                        None
                    };
                    Ok(AuthHttpListResponse {
                        installations,
                        next,
                        declaration: None,
                        extra: Default::default(),
                    })
                })
            })
            .await
    });
    macro_rules! change {
        ($rpc:ident, $input:ident, $command:expr) => {
            route!($rpc, context, $input, store, actor, {
                let identity = mutation(&context, &$input.idempotency_key, Some(ADMIN), &$input)?;
                let tid = store.tenant_id().to_owned();
                let now = crate::clock::unix_now();
                store
                    .mutate(stringify!($rpc), &identity, &$input, now, |tx| {
                        let (tid, actor, $input) = (tid.clone(), actor.clone(), $input.clone());
                        Box::pin(async move {
                            Store::require_tenant_capability(
                                tx.conn(),
                                &actor,
                                &tid,
                                ADMIN.capability_id(),
                            )
                            .await?;
                            let (id, generation) =
                                $command.apply(tx.conn(), &tid, &actor, now).await?;
                            installations(tx.conn(), &tid, &id, Some(generation))
                                .await?
                                .pop()
                                .ok_or(AuthError::Unavailable)
                        })
                    })
                    .await
            });
        };
    }
    change!(register_http_apis_install, i, Change::Accept(i, false));
    change!(register_http_apis_update, i, Change::Accept(i, true));
    change!(register_http_apis_retire, i, Change::Retire(i));
    change!(register_http_mounts_apply, i, Change::Mount(i));
    change!(register_http_mounts_disable, i, Change::Disable(i));
}

async fn installations(
    conn: &mut PgConnection,
    tid: &str,
    id: &str,
    generation: Option<i64>,
) -> Result<Vec<AuthHttpInstallation>, AuthError> {
    // Bound the parent page before fetching child rows. Keep the list and
    // point queries distinct so PostgreSQL can seek directly to the cursor.
    let q = sqlx::query_scalar::<_, sqlx::types::Json<AuthHttpInstallation>>("WITH page AS (
         (SELECT * FROM trellis_platform.http_apis WHERE $3::bigint IS NULL AND tenant_id=$1 AND api_id>$2
           AND NOT retired ORDER BY api_id LIMIT 51)
         UNION ALL
         SELECT * FROM trellis_platform.http_apis WHERE tenant_id=$1 AND api_id=$2 AND generation=$3)
         SELECT jsonb_build_object('apiId',p.api_id,'generation',p.generation::text,'revision',
           p.revision::text,'retired',p.retired,
         'mounts', COALESCE((SELECT jsonb_agg(jsonb_build_object('mountId',m.mount_id,'segment',
           m.segment,'revision',m.revision::text,
         'version',m.version::text,'enabled',m.enabled,'startsEnabled',m.starts_enabled,'origins',m.origins)
           ORDER BY m.mount_id)
         FROM trellis_platform.http_mounts m WHERE (m.tenant_id,m.api_id,m.generation)=(p.tenant_id,p.api_id,
           p.generation)), '[]'::jsonb))
         FROM page p ORDER BY p.api_id")
        .bind(tid)
        .bind(id)
        .bind(generation);
    Ok(q.fetch_all(conn).await?.into_iter().map(|v| v.0).collect())
}

fn graph(evidence: &PackageEvidence) -> Result<Arc<PackageGraph>, AuthError> {
    compile_evidence(evidence.clone()).map_err(|e| AuthError::Invalid(e.to_string()))
}

// Inspect and publish the same immutable declaration. Never resolve a newer
// revision implicitly if the caller is looking at a pinned path.
async fn installed_graph(
    conn: &mut PgConnection,
    tid: &str,
    id: &str,
    generation: i64,
    revision: i64,
) -> Result<Option<Arc<PackageGraph>>, AuthError> {
    let evidence: Option<String> = sqlx::query_scalar(
        "SELECT evidence FROM trellis_platform.http_revisions r
         JOIN trellis_platform.http_apis USING(tenant_id,api_id,generation)
         WHERE tenant_id=$1 AND api_id=$2 AND generation=$3 AND r.revision=$4 AND NOT retired",
    )
    .bind(tid)
    .bind(id)
    .bind(generation)
    .bind(revision)
    .fetch_optional(conn)
    .await?;
    evidence.map(|value| graph(&decode(&value)?)).transpose()
}

async fn review(
    conn: &mut PgConnection,
    tid: &str,
    id: &AuthApiId,
    evidence: &PackageEvidence,
) -> Result<AuthHttpReview, AuthError> {
    let candidate = graph(evidence)?;
    let api = candidate
        .root_package()
        .http_apis()
        .values()
        .find(|d| d.identity.as_str() == id.as_str())
        .ok_or_else(|| AuthError::Invalid(format!("no HTTP API {id}")))?;
    let openapi = api
        .openapi(&candidate)
        .map_err(|e| AuthError::Invalid(e.to_string()))?;
    let previous: Option<(i64, i64, bool, String)> = sqlx::query_as("SELECT a.generation,a.revision,a.retired,r.evidence
         FROM trellis_platform.http_apis a JOIN trellis_platform.http_revisions r USING(tenant_id,api_id,
           generation,revision)
         WHERE a.tenant_id=$1 AND a.api_id=$2 ORDER BY a.generation DESC LIMIT 1")
        .bind(tid)
        .bind(id.as_str())
        .fetch_optional(conn)
        .await?;
    let mut changes = Vec::new();
    let (generation, revision) = match previous {
        None => (1, 1),
        Some((g, _, true, _)) => (g + 1, 1),
        Some((g, r, false, old)) => {
            let before = graph(&decode(&old)?)?;
            changes = trellis_idl::compare_http(&before, &candidate, &api.identity)
                .issues
                .into_iter()
                .map(|i| format!("{}: {}", i.path, i.message))
                .collect();
            (g, r + 1)
        }
    };
    let targets = api
        .routes
        .iter()
        .map(|((v, p), r)| {
            format!(
                "{v} {p} -> {}.{}{}",
                r.api,
                r.action.name,
                if r.anonymous { " (anonymous)" } else { "" }
            )
        })
        .chain(
            api.hooks
                .iter()
                .map(|(n, h)| format!("hook {n} -> {}.{}", h.api, h.name)),
        )
        .collect();
    Ok(AuthHttpReview {
        api_id: id.clone(),
        generation: AuthRevision((generation as u64).into()),
        revision: AuthRevision((revision as u64).into()),
        review_digest: digest(&(tid, id, generation, revision, evidence, &changes))?.into(),
        openapi,
        targets,
        changes,
        extra: Default::default(),
    })
}

enum Change {
    Accept(AuthHttpAcceptRequest, bool),
    Retire(AuthHttpRetireRequest),
    Mount(AuthHttpApplyRequest),
    Disable(AuthHttpDisableRequest),
}

impl Change {
    async fn apply(
        self,
        conn: &mut PgConnection,
        tid: &str,
        actor: &str,
        now: i64,
    ) -> Result<(String, i64), AuthError> {
        let conflict =
            || AuthError::Conflict("HTTP installation changed, refresh before applying".into());
        match self {
            Self::Accept(i, update) => {
                let evidence: PackageEvidence =
                    serde_json::from_value(serde_json::to_value(&i.package_evidence)?)?;
                let current = review(conn, tid, &i.api_id, &evidence).await?;
                let id = i.api_id.to_string();
                let g = current.generation.0 .0 as i64;
                let r = current.revision.0 .0 as i64;
                if current.review_digest != i.review_digest || (r > 1) != update {
                    return Err(conflict());
                }
                if !current.changes.is_empty() {
                    return Err(AuthError::Conflict(current.changes.join(", ")));
                }
                let query = if update {
                    "UPDATE trellis_platform.http_apis SET revision=$4 WHERE tenant_id=$1 AND api_id=$2 AND generation=$3
                                           AND revision=$4::bigint-1 AND NOT retired"
                } else {
                    "INSERT INTO trellis_platform.http_apis(tenant_id,api_id,generation,revision) VALUES ($1,$2,$3,$4)
                       ON CONFLICT DO NOTHING"
                };
                if sqlx::query(query)
                    .bind(tid)
                    .bind(&id)
                    .bind(g)
                    .bind(r)
                    .execute(&mut *conn)
                    .await?
                    .rows_affected()
                    != 1
                {
                    return Err(conflict());
                }
                sqlx::query("INSERT INTO trellis_platform.http_revisions (tenant_id,api_id,generation,revision,evidence,openapi,accepted_by,
                               accepted_at)
                             VALUES($1,$2,$3,$4,$5,$6,$7,$8)")
                    .bind(tid)
                    .bind(&id)
                    .bind(g)
                    .bind(r)
                    .bind(json(&evidence)?)
                    .bind(current.openapi)
                    .bind(actor)
                    .bind(now)
                    .execute(conn)
                    .await?;
                Ok((id, g))
            }
            Self::Retire(i) => {
                let id = i.api_id.to_string();
                let g = i.generation.0 .0 as i64;
                if sqlx::query("UPDATE trellis_platform.http_apis SET retired=true WHERE tenant_id=$1 AND api_id=$2 AND generation=$3
                                  AND revision=$4 AND NOT retired
                                AND NOT EXISTS (SELECT 1 FROM trellis_platform.http_mounts WHERE tenant_id=$1
                                  AND api_id=$2 AND generation=$3 AND enabled) AND NOT EXISTS (SELECT
                                  FROM trellis_platform.hook_destinations WHERE tenant_id=$1 AND api_id=$2
                                  AND generation=$3 AND disabled_at IS NULL)")
                    .bind(tid)
                    .bind(&id)
                    .bind(g)
                    .bind(i.revision.0 .0 as i64)
                    .execute(conn)
                    .await?
                    .rows_affected()
                    != 1
                {
                    return Err(conflict());
                }
                Ok((id, g))
            }
            Self::Disable(i) => {
                let mount = i.mount_id.to_string();
                let installation = sqlx::query_as("UPDATE trellis_platform.http_mounts SET enabled=false,version=version+1
                                                   WHERE tenant_id=$1 AND mount_id=$2 AND version=$3 AND enabled
                                                     RETURNING api_id,generation")
                    .bind(tid)
                    .bind(&mount)
                    .bind(i.expected_version.0 .0 as i64)
                    .fetch_optional(&mut *conn)
                    .await?
                    .ok_or_else(conflict)?;
                // A disabled mount loses its pending challenges as well. A
                // destination that never verified has no live version to keep.
                sqlx::query("UPDATE trellis_platform.hook_destinations SET proposal=NULL,proposed_key=NULL,
                             verifying=NULL,verify_due=NULL,disabled_at=CASE WHEN NOT verified THEN $3::bigint END
                             WHERE tenant_id=$1 AND disabled_at IS NULL AND proposal->>'mount'=$2")
                    .bind(tid)
                    .bind(&mount)
                    .bind(now)
                    .execute(&mut *conn)
                    .await?;
                let (count, bytes): (i32, i64) = sqlx::query_as("WITH suspended AS (
                     UPDATE trellis_platform.hook_destinations SET suspended=true,version=version+1
                     WHERE tenant_id=$1 AND disabled_at IS NULL AND customer->>'mount'=$2 RETURNING subscription_id
                     ), cancelled AS (
                     UPDATE trellis_platform.hook_deliveries d SET state='cancelled' FROM suspended s
                     WHERE tenant_id=$1 AND d.subscription_id=s.subscription_id AND d.state='pending'
                     RETURNING octet_length(body) size
                     ) SELECT count(*)::integer,coalesce(sum(size),0) FROM cancelled")
                    .bind(tid)
                    .bind(mount)
                    .fetch_one(&mut *conn)
                    .await?;
                if count > 0 {
                    super::outgoing::reserve(conn, tid, -count, -bytes).await?;
                }
                Ok(installation)
            }
            Self::Mount(i) => {
                let id = i.api_id.to_string();
                let g = i.generation.0 .0 as i64;
                let revision = i.revision.0 .0 as i64;
                let segment = i.segment.as_str();
                if !segment
                    .as_bytes()
                    .first()
                    .is_some_and(u8::is_ascii_alphanumeric)
                    || !segment
                        .bytes()
                        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b"-_".contains(&b))
                    || i.origins.iter().any(|o| {
                        !url::Url::parse(o).is_ok_and(|url| {
                            matches!(url.scheme(), "http" | "https")
                                && url.origin().ascii_serialization() == *o
                        })
                    })
                {
                    return Err(AuthError::Invalid(
                        "expected a lowercase mount segment and exact HTTP origins".into(),
                    ));
                }
                let candidate = installed_graph(conn, tid, &id, g, revision)
                    .await?
                    .ok_or_else(conflict)?;
                let (anonymous, projections) =
                    verify_publication(conn, tid, &id, &candidate).await?;
                let (mount, version, query) = match (i.mount_id, i.expected_version) {
                    (None, None) => (IdKind::HttpMount.generate(), 1, "INSERT INTO trellis_platform.http_mounts(tenant_id,api_id,generation,revision,segment,origins,starts_enabled,
                           mount_id,version,enabled,anonymous_principals,control_projections) VALUES ($1,$2,$3,$4,
                           $5,$6,$7,$8,$9,true,$10,$11) ON CONFLICT DO NOTHING"),
                    (Some(m), Some(v)) => (m.to_string(), v.0 .0 as i64, "UPDATE trellis_platform.http_mounts SET revision=$4,origins=$6,starts_enabled=$7,enabled=true,version=version+1,
                           anonymous_principals=$10,control_projections=$11
                         WHERE tenant_id=$1 AND api_id=$2 AND generation=$3 AND segment=$5 AND mount_id=$8
                           AND version=$9 AND control_projections <@ $11"),
                    _ => return Err(conflict()),
                };
                let result = sqlx::query(query)
                    .bind(tid)
                    .bind(&id)
                    .bind(g)
                    .bind(revision)
                    .bind(segment)
                    .bind(i.origins)
                    .bind(i.starts_enabled)
                    .bind(mount)
                    .bind(version)
                    .bind(anonymous)
                    .bind(projections)
                    .execute(conn)
                    .await;
                match result {
                    Ok(r) if r.rows_affected() == 1 => Ok((id, g)),
                    Err(sqlx::Error::Database(e)) if e.is_unique_violation() => {
                        Err(AuthError::InUse(segment.into()))
                    }
                    Err(e) => Err(e.into()),
                    _ => Err(conflict()),
                }
            }
        }
    }
}

pub(super) async fn verify_publication(
    conn: &mut PgConnection,
    tid: &str,
    id: &str,
    candidate: &Arc<PackageGraph>,
) -> Result<(serde_json::Value, serde_json::Value), AuthError> {
    let api = candidate
        .root_package()
        .http_apis()
        .values()
        .find(|d| d.identity.as_str() == id)
        .ok_or_else(|| AuthError::NotFound(id.into()))?;
    PreparedHttpApi::new(candidate.clone(), &api.identity)
        .map_err(|e| AuthError::Invalid(e.to_string()))?;
    let mut targets = BTreeMap::new();
    for route in api.routes.values() {
        targets
            .entry(&route.api)
            .or_insert_with(std::collections::BTreeSet::new)
            .insert(ActionSelection {
                action: route.action.clone(),
                direction: if route.action.kind == ActionKind::Rpc {
                    InteractionDirection::Call
                } else {
                    InteractionDirection::Invoke
                },
            });
    }
    for hook in api.hooks.values() {
        let source = candidate.api(&hook.api).ok_or(AuthError::Unavailable)?;
        let event = if hook.customer {
            for prefix in ["AuthorizeSubscription", "AuthorizeDelivery"] {
                targets
                    .entry(&hook.api)
                    .or_default()
                    .insert(ActionSelection {
                        action: trellis_idl::ActionId {
                            kind: ActionKind::Rpc,
                            name: format!("{prefix}{}", hook.name),
                        },
                        direction: InteractionDirection::Call,
                    });
            }
            &source.definition().hooks()[&hook.name].event
        } else {
            &hook.name
        };
        targets
            .entry(&hook.api)
            .or_default()
            .insert(ActionSelection {
                action: trellis_idl::ActionId {
                    kind: ActionKind::Event,
                    name: event.clone(),
                },
                direction: InteractionDirection::Subscribe,
            });
    }
    for (target, actions) in targets {
        let authority_tenant = super::catalog::api_tenant_id(tid, target.as_str());
        let native: String = sqlx::query_scalar("SELECT definition_json FROM trellis_platform.accepted_apis WHERE tenant_id=$1 AND api_id=$2")
            .bind(authority_tenant)
            .bind(target.as_str())
            .fetch_optional(&mut *conn)
            .await?
            .ok_or_else(|| AuthError::NotFound(target.to_string()))?;
        let provider = graph(&decode(&native)?)?;
        let selection = InteractionSelection {
            api: target.clone(),
            actions,
            required_capabilities: Default::default(),
            optional_capabilities: Default::default(),
        };
        if !trellis_idl::compare_selected(candidate, &selection, &provider).compatible {
            return Err(AuthError::Conflict(format!(
                "incompatible native API {target}"
            )));
        }
    }
    let mut anonymous = serde_json::Map::new();
    for r in api.routes.values().filter(|r| r.anonymous) {
        anonymous
            .entry(format!("{}:{}", r.api, r.action.name))
            .or_insert_with(|| IdKind::Anonymous.generate().into());
    }
    let mut projections = serde_json::Map::new();
    for route in api
        .routes
        .values()
        .filter(|r| r.action.kind == ActionKind::Operation)
    {
        let projection = route
            .control_projection(candidate)
            .map_err(|e| AuthError::Invalid(e.to_string()))?;
        projections.insert(
            format!("{}:operation:{}", route.api, route.action.name),
            digest(&projection)?.into(),
        );
    }
    Ok((anonymous.into(), projections.into()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::platform::auth::tests::{accept, fixture, package_evidence, NOW, SOURCE};
    use trellis_protocol::model::Ulid;

    #[tokio::test]
    async fn competing_workspaces_cannot_replace_the_winning_publication() {
        let f = fixture().await;
        let other = f.store.for_tenant("second");
        sqlx::query(
            "INSERT INTO trellis_platform.tenants(tenant_id,kind,title,created_at,updated_at)
                       VALUES('second','workspace','Second',$1,$1)",
        )
        .bind(NOW)
        .execute(other.pool())
        .await
        .unwrap();
        accept(&other, &f.admin, SOURCE, false, NOW).await;
        let evidence = package_evidence(
            "phase-two",
            &format!(
                "{SOURCE}\n{}",
                r#"
        http Library@v1 {
            title "Library";
            description "Lookup";
            post "/find" { rpc documents.Get; }
        }"#
            ),
        );
        let api_id: AuthApiId = graph(&evidence)
            .unwrap()
            .root_package()
            .http_apis()
            .keys()
            .next()
            .unwrap()
            .to_string()
            .into();
        let mut conn = f.store.pool().acquire().await.unwrap();
        for tid in [f.store.tenant_id(), other.tenant_id()] {
            let proposal = review(&mut conn, tid, &api_id, &evidence).await.unwrap();
            let change = Change::Accept(
                AuthHttpAcceptRequest {
                    api_id: api_id.clone(),
                    tenant_id: None,
                    package_evidence: serde_json::from_value(
                        serde_json::to_value(&evidence).unwrap(),
                    )
                    .unwrap(),
                    review_digest: proposal.review_digest,
                    idempotency_key: Ulid::generate_for(IdKind::IdempotencyKey).into(),
                    extra: Default::default(),
                },
                false,
            );
            change.apply(&mut conn, tid, &f.admin, NOW).await.unwrap();
        }
        let claim = |store: &Store| {
            let tid = store.tenant_id().to_owned();
            let actor = f.admin.clone();
            let api_id = api_id.clone();
            let store = store.clone();
            async move {
                store
                    .transaction("publish", |tx| {
                        let mount = AuthHttpApplyRequest {
                            tenant_id: None,
                            api_id: api_id.clone(),
                            generation: AuthRevision(1u64.into()),
                            revision: AuthRevision(1u64.into()),
                            segment: "library".to_string().into(),
                            origins: vec![],
                            starts_enabled: true,
                            mount_id: None,
                            expected_version: None,
                            idempotency_key: Ulid::generate_for(IdKind::IdempotencyKey).into(),
                            extra: Default::default(),
                        };
                        let (tid, actor) = (tid.clone(), actor.clone());
                        Box::pin(async move {
                            Change::Mount(mount)
                                .apply(tx.conn(), &tid, &actor, NOW)
                                .await
                        })
                    })
                    .await
            }
        };
        let winner = match tokio::join!(claim(&f.store), claim(&other)) {
            (Ok(_), Err(AuthError::Conflict(_))) => f.store.tenant_id(),
            (Err(AuthError::Conflict(_)), Ok(_)) => other.tenant_id(),
            result => panic!("expected a single claim, got {result:?}"),
        };
        let installed = installations(&mut conn, winner, "", None)
            .await
            .unwrap()
            .pop()
            .unwrap();
        let mount = &installed.mounts[0];
        let retire = AuthHttpRetireRequest {
            tenant_id: None,
            api_id: api_id.clone(),
            generation: installed.generation,
            revision: installed.revision,
            idempotency_key: Ulid::generate_for(IdKind::IdempotencyKey).into(),
            extra: Default::default(),
        };
        assert!(matches!(
            Change::Retire(retire.clone())
                .apply(&mut conn, winner, &f.admin, NOW)
                .await,
            Err(AuthError::Conflict(_))
        ));
        Change::Disable(AuthHttpDisableRequest {
            tenant_id: None,
            mount_id: mount.mount_id,
            expected_version: mount.version,
            idempotency_key: Ulid::generate_for(IdKind::IdempotencyKey).into(),
            extra: Default::default(),
        })
        .apply(&mut conn, winner, &f.admin, NOW)
        .await
        .unwrap();
        Change::Retire(retire)
            .apply(&mut conn, winner, &f.admin, NOW)
            .await
            .unwrap();
        let next = review(&mut conn, winner, &api_id, &evidence).await.unwrap();
        assert_eq!(next.generation.0 .0, 2);
    }
}
