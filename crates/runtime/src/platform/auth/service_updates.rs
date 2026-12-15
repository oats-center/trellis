//! Participant updates a running service submits for itself.
//!
//! See `design/auth/service-updates.md`. An update that asks for no capability
//! or resource the deployment does not already hold installs at once; one that
//! does waits for an administrator. Either way the submitting instance moves to
//! the installed revision only when that revision is exactly its own build.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use serde_json::{json, Value};
use sqlx::PgConnection;
use trellis_idl::{api_digest, compare_implementation, compile_evidence, ParticipantKind};
use trellis_protocol::model::IdKind;
use trellis_rs::generated::ParticipantDescriptor;
use trellis_runtime_apis::{
    __types::{trellis::*, CursorPage, CursorPageInfo},
    apis::trellis_auth_v1::Provider,
};

use crate::platform::auth::rpc::requested_id;

use super::catalog::{resolve_api, ApiAcceptance};
use super::deployments::{DeploymentBinding, CONSUMER_RUNTIME_CAPABILITY, JOB_HISTORY_CAPABILITY};
use super::postgres::{
    changed_since, decode, digest, json, timestamp, AuthError, Mutation, PgTx,
    PostgresAuthorizationStore, SYSTEM_TENANT_ID,
};
use super::rpc::{caller, mutation, rpc_error};
use super::{Administration, EnforcementScope};

/// Lease duration in seconds for cross-replica `service_updates.materializing_until`.
const MATERIALIZING_LEASE_SECONDS: i64 = 120;

/// Each successful claim has a later deadline than its predecessor. Return
/// that deadline so an expired worker cannot release its successor's claim.
async fn claim_materializing(
    store: &PostgresAuthorizationStore,
    update_id: &str,
    now: i64,
) -> Result<i64, AuthError> {
    sqlx::query_scalar(
        "UPDATE trellis_platform.service_updates SET materializing_until = $3 \
         WHERE update_id IN (SELECT update_id FROM trellis_platform.service_updates \
             WHERE update_id = $1 AND (materializing_until IS NULL OR materializing_until <= $2) \
             FOR UPDATE SKIP LOCKED) RETURNING materializing_until",
    )
    .bind(update_id)
    .bind(now)
    .bind(now.saturating_add(MATERIALIZING_LEASE_SECONDS))
    .fetch_optional(store.pool())
    .await?
    .ok_or(AuthError::Unavailable)
}

/// Releases the cross-replica materialization lease on `update_id`.
async fn clear_materializing(store: &PostgresAuthorizationStore, update_id: &str, lease: i64) {
    let _ = sqlx::query(
        "UPDATE trellis_platform.service_updates \
         SET materializing_until = NULL \
         WHERE update_id = $1 AND materializing_until = $2",
    )
    .bind(update_id)
    .bind(lease)
    .execute(store.pool())
    .await;
}

/// Resolves the `tenant_id` owning `(capability_id, identity_generation)` for
/// a deployment's tenant.
async fn capability_tenant_id(
    conn: &mut PgConnection,
    tenant_id: &str,
    capability_id: &str,
    generation: i64,
) -> Result<String, AuthError> {
    sqlx::query_scalar(
        "SELECT tenant_id \
         FROM trellis_platform.capability_identities \
         WHERE capability_id = $1 \
           AND identity_generation = $2 \
           AND tenant_id IN ($3, $4) \
         ORDER BY (tenant_id = $3) DESC \
         LIMIT 1",
    )
    .bind(capability_id)
    .bind(generation)
    .bind(tenant_id)
    .bind(SYSTEM_TENANT_ID)
    .fetch_optional(&mut *conn)
    .await?
    .ok_or(AuthError::Denied)
}

/// Register the self-service submission and the administrator review surface.
pub(crate) fn register_service_update_rpc<P: ParticipantDescriptor>(
    provider: &mut Provider<'_, P>,
    store: Arc<PostgresAuthorizationStore>,
    oauth: Arc<super::OAuthEngine>,
    operational: async_nats::Client,
) {
    let submit_store = Arc::clone(&store);
    let submit_operational = operational.clone();
    provider.register_service_updates_submit(move |context, input| {
        let store = Arc::clone(&submit_store);
        let operational = submit_operational.clone();
        async move {
            let actor = caller(&context, None).map_err(rpc_error)?;
            let session = context
                .request()
                .verified_request()
                .map(|request| request.caller().authorization_session_id.clone())
                .ok_or_else(|| rpc_error(AuthError::Denied))?;
            let now = crate::clock::unix_now();
            let (mut update, enforcement) = submit(
                &store,
                &actor,
                Some(&session),
                &input.participant_id,
                &input.package_evidence,
                now,
            )
            .await
            .map_err(rpc_error)?;
            if let Some((decided_by, decided_at, scope)) = enforcement {
                let deployment = update.deployment_id.to_string();
                let update_id = update.update_id.to_string();
                let lease = claim_materializing(&store, &update_id, now)
                    .await
                    .map_err(rpc_error)?;
                let mat_result =
                    super::resources::materialize_native_kv(&store, &operational, &deployment, now)
                        .await;
                if let Err(err) = mat_result {
                    clear_materializing(&store, &update_id, lease).await;
                    return Err(rpc_error(err));
                }
                let finalize_result = store
                    .transaction("service_update_submit_finalize", |tx| {
                        let update_id = update_id.clone();
                        let decided_by = decided_by.clone();
                        let scope = scope.clone();
                        let session = session.clone();
                        let store = Arc::clone(&store);
                        Box::pin(async move {
                            let finalized_at = crate::clock::unix_now();
                            finalize_reconciled_update(
                                tx,
                                &update_id,
                                &decided_by,
                                decided_at,
                                &scope,
                                Some(&session),
                                (lease, finalized_at),
                            )
                            .await?;
                            read_update(tx.conn(), &store, &update_id).await
                        })
                    })
                    .await;
                clear_materializing(&store, &update_id, lease).await;
                update = finalize_result.map_err(rpc_error)?;
            }
            Ok(AuthServiceUpdateResponse {
                update,
                extra: Default::default(),
            })
        }
    });
    let status_store = Arc::clone(&store);
    provider.register_service_updates_status(move |context, input| {
        let store = Arc::clone(&status_store);
        async move {
            let actor = caller(&context, None).map_err(rpc_error)?;
            let now = crate::clock::unix_now();
            let mut conn = store
                .pool()
                .acquire()
                .await
                .map_err(|e| rpc_error(e.into()))?;
            // A claim's update moves to the deployment its approval
            // creates; the waiting service still asks as the claim.
            let deployments = match claim_of(&mut conn, &actor).await.map_err(rpc_error)? {
                Some((claim, deployment)) => [Some(claim), deployment],
                None => [
                    Some(
                        submitting_instance(&mut conn, &actor)
                            .await
                            .map_err(rpc_error)?
                            .1,
                    ),
                    None,
                ],
            };
            // An update of another deployment is answered as one
            // that doesn't exist, after the same lookup.
            let update_id =
                requested_id(&input.update_id, &[IdKind::ServiceUpdate]).map_err(rpc_error)?;
            let owner_row: Option<(String, Option<i64>)> = sqlx::query_as(
                "SELECT deployment_id, materializing_until \
                 FROM trellis_platform.service_updates \
                 WHERE update_id = $1",
            )
            .bind(&update_id)
            .fetch_optional(&mut *conn)
            .await
            .map_err(|e| rpc_error(e.into()))?;
            let missing = format!("no service update {update_id}");
            let materializing_until = match owner_row {
                None => return Err(rpc_error(AuthError::NotFound(missing))),
                Some((ref owner, _))
                    if !deployments
                        .iter()
                        .any(|d| d.as_deref() == Some(owner.as_str())) =>
                {
                    return Err(rpc_error(AuthError::Hidden(
                        missing,
                        "another deployment's update",
                    )));
                }
                Some((_, until)) => until,
            };
            let mut update = read_update(&mut conn, &store, &update_id)
                .await
                .map_err(rpc_error)?;
            if update.state == AuthServiceUpdateState::Applied
                && materializing_until.is_some_and(|until| until > now)
            {
                // Storage is still being provisioned on a replica; keep the service
                // waiting so it does not reconnect before resource bindings exist.
                update.state = AuthServiceUpdateState::Pending;
                update.decided_at = None;
                update.decided_by = None;
            }
            Ok(AuthServiceUpdateResponse {
                update,
                extra: Default::default(),
            })
        }
    });
    let list_store = Arc::clone(&store);
    provider.register_service_updates_list(move |context, input| {
        let store = Arc::clone(&list_store);
        async move {
            let actor =
                caller(&context, Some(Administration::ManagePrincipals)).map_err(rpc_error)?;
            let mut conn = store
                .pool()
                .acquire()
                .await
                .map_err(|e| rpc_error(e.into()))?;
            PostgresAuthorizationStore::require_administration(
                &mut conn,
                &actor,
                Administration::ManagePrincipals,
            )
            .await
            .map_err(rpc_error)?;
            read_updates(&mut conn, &store, &input)
                .await
                .map_err(rpc_error)
        }
    });
    let get_store = Arc::clone(&store);
    provider.register_service_updates_get(move |context, input| {
        let store = Arc::clone(&get_store);
        async move {
            let actor =
                caller(&context, Some(Administration::ManagePrincipals)).map_err(rpc_error)?;
            let mut conn = store
                .pool()
                .acquire()
                .await
                .map_err(|e| rpc_error(e.into()))?;
            PostgresAuthorizationStore::require_administration(
                &mut conn,
                &actor,
                Administration::ManagePrincipals,
            )
            .await
            .map_err(rpc_error)?;
            let update_id =
                requested_id(&input.update_id, &[IdKind::ServiceUpdate]).map_err(rpc_error)?;
            Ok(AuthServiceUpdateResponse {
                update: read_update(&mut conn, &store, &update_id)
                    .await
                    .map_err(rpc_error)?,
                extra: Default::default(),
            })
        }
    });
    let claims_store = Arc::clone(&store);
    provider.register_service_claims_create(move |context, input| {
        let store = Arc::clone(&claims_store);
        async move {
            let identity = mutation(
                &context,
                &input.idempotency_key,
                Some(Administration::ManagePrincipals),
                &input,
            )
            .map_err(rpc_error)?;
            create_claim(&store, &identity, &input, crate::clock::unix_now())
                .await
                .map_err(rpc_error)
        }
    });
    let claims_store = Arc::clone(&store);
    provider.register_service_claims_list(move |context, input| {
        let store = Arc::clone(&claims_store);
        async move {
            let actor =
                caller(&context, Some(Administration::ManagePrincipals)).map_err(rpc_error)?;
            let mut conn = store
                .pool()
                .acquire()
                .await
                .map_err(|e| rpc_error(e.into()))?;
            PostgresAuthorizationStore::require_administration(
                &mut conn,
                &actor,
                Administration::ManagePrincipals,
            )
            .await
            .map_err(rpc_error)?;
            read_claims(&mut conn, store.tenant_id(), &input)
                .await
                .map_err(rpc_error)
        }
    });
    let claims_store = Arc::clone(&store);
    provider.register_service_claims_remove(move |context, input| {
        let store = Arc::clone(&claims_store);
        async move {
            let identity = mutation(
                &context,
                &input.idempotency_key,
                Some(Administration::ManagePrincipals),
                &input,
            )
            .map_err(rpc_error)?;
            remove_claim(&store, &identity, &input, crate::clock::unix_now())
                .await
                .map_err(rpc_error)
        }
    });
    provider.register_service_updates_decide(move |context, input| {
        let store = Arc::clone(&store);
        let oauth = Arc::clone(&oauth);
        let operational = operational.clone();
        async move {
            let identity = mutation(
                &context,
                &input.idempotency_key,
                Some(Administration::ManagePrincipals),
                &input,
            )
            .map_err(rpc_error)?;
            let update_id = requested_id(&input.update_id, &[IdKind::ServiceUpdate])
                .map_err(rpc_error)?
                .to_owned();
            let now = crate::clock::unix_now();
            let decision = input.decision.clone();
            let idempotency_actor = identity.actor.clone();
            let idempotency_request_id = identity.request_id.clone();
            let lease = claim_materializing(&store, &update_id, now)
                .await
                .map_err(rpc_error)?;
            let result: Result<AuthServiceUpdateResponse, AuthError> = async {
                let (mut response, mut enforcement) =
                    decide(&store, oauth.server.store(), &identity, &input, now).await?;
                if enforcement.is_none() && decision == AuthDecision::Approved {
                    let check_update_id = response.update.update_id.to_string();
                    let mut conn = store.pool().acquire().await?;
                    let live_update = read_update(&mut conn, &store, &check_update_id).await?;
                    let pending = pending_resource_reconcile(&mut conn, &check_update_id).await?;
                    response.update = live_update;
                    enforcement = pending;
                }
                if let Some((decided_by, decided_at, scope)) = enforcement {
                    let deployment = response.update.deployment_id.to_string();
                    super::resources::materialize_native_kv(&store, &operational, &deployment, now)
                        .await?;
                    let finalized_update_id = response.update.update_id.to_string();
                    response = store
                        .transaction("service_update_decide_finalize", |tx| {
                            let finalized_update_id = finalized_update_id.clone();
                            let decided_by = decided_by.clone();
                            let scope = scope.clone();
                            let idempotency_actor = idempotency_actor.clone();
                            let idempotency_request_id = idempotency_request_id.clone();
                            let store = Arc::clone(&store);
                            Box::pin(async move {
                                let finalized_at = crate::clock::unix_now();
                                finalize_reconciled_update(
                                    tx,
                                    &finalized_update_id,
                                    &decided_by,
                                    decided_at,
                                    &scope,
                                    None,
                                    (lease, finalized_at),
                                )
                                .await?;
                                let finalized = AuthServiceUpdateResponse {
                                    update: read_update(tx.conn(), &store, &finalized_update_id)
                                        .await?,
                                    extra: Default::default(),
                                };
                                let finalized_value = serde_json::to_value(&finalized)?;
                                sqlx::query(
                                    "UPDATE trellis_platform.idempotency_results \
                                     SET result_json = $1 \
                                     WHERE tenant_id = $2 \
                                       AND purpose = 'rpc.serviceUpdates.decide' \
                                       AND signer_id = $3 \
                                       AND request_id = $4",
                                )
                                .bind(&finalized_value)
                                .bind(store.tenant_id())
                                .bind(&idempotency_actor)
                                .bind(&idempotency_request_id)
                                .execute(tx.conn())
                                .await?;
                                Ok(finalized)
                            })
                        })
                        .await?;
                }
                Ok(response)
            }
            .await;
            clear_materializing(&store, &update_id, lease).await;
            result.map_err(rpc_error)
        }
    });
}

/// Persists pending resource reconciliation for an approved service update so
/// the update stays `pending` until storage is ready and `policy_changed` is
/// durably queued.
async fn enqueue_resource_reconcile(
    tx: &mut PgTx<'_>,
    tenant_id: &str,
    update_id: &str,
    deployment_id: &str,
    identity: &Mutation,
    scope: &EnforcementScope,
    now: i64,
) -> Result<(), AuthError> {
    let decided_by = identity.actor.as_str();
    let defer_session = identity.session.as_deref();
    let (scope_kind, scope_id) = match scope {
        EnforcementScope::Deployment(id) => ("deployment", id.as_str()),
        EnforcementScope::Principal(id) => ("principal", id.as_str()),
        _ => return Err(AuthError::Unavailable),
    };
    // Delay background pickup by 5 seconds so the foreground RPC's immediate
    // `materialize_native_kv` finishes without racing the background outbox
    // worker on the same deployment's resources, while still recovering
    // durably if the foreground RPC fails or the server restarts.
    super::revocation::enqueue_effect(
        tx,
        tenant_id,
        "resource_reconcile",
        &serde_json::json!({
            "updateId": update_id,
            "deploymentId": deployment_id,
            "decidedBy": decided_by,
            "decidedAt": now,
            "scopeKind": scope_kind,
            "scopeId": scope_id,
            "deferSession": defer_session,
        }),
        None,
        now + 5,
    )
    .await?;
    Ok(())
}

/// `(decided_by, decided_at, scope)` for a pending service-update resource
/// reconciliation.
pub(super) type PendingEnforcement = (String, i64, EnforcementScope);

/// Returns any pending `resource_reconcile` post-commit action for `update_id`
/// as `(decided_by, decided_at, scope)`.
async fn pending_resource_reconcile(
    conn: &mut PgConnection,
    update_id: &str,
) -> Result<Option<PendingEnforcement>, AuthError> {
    let payload: Option<Value> = sqlx::query_scalar(
        "SELECT payload_json \
         FROM trellis_platform.post_commit_actions \
         WHERE kind = 'resource_reconcile' \
           AND payload_json->>'updateId' = $1 \
         ORDER BY action_id DESC \
         LIMIT 1",
    )
    .bind(update_id)
    .fetch_optional(&mut *conn)
    .await?;
    let Some(payload) = payload else {
        return Ok(None);
    };
    let decided_by = payload["decidedBy"]
        .as_str()
        .ok_or(AuthError::Unavailable)?
        .to_owned();
    let decided_at = payload["decidedAt"]
        .as_i64()
        .ok_or(AuthError::Unavailable)?;
    let scope = match (payload["scopeKind"].as_str(), payload["scopeId"].as_str()) {
        (Some("deployment"), Some(id)) => EnforcementScope::Deployment(id.to_owned()),
        (Some("principal"), Some(id)) => EnforcementScope::Principal(id.to_owned()),
        _ => return Err(AuthError::Unavailable),
    };
    Ok(Some((decided_by, decided_at, scope)))
}

/// Atomically marks a pending service update `applied`, queues its durable
/// policy-change enforcement, and removes any pending `resource_reconcile`
/// post-commit action for the same update.
async fn finalize_reconciled_update(
    tx: &mut PgTx<'_>,
    update_id: &str,
    decided_by: &str,
    decided_at: i64,
    scope: &EnforcementScope,
    defer_session: Option<&str>,
    (lease, now): (i64, i64),
) -> Result<(), AuthError> {
    let changed = sqlx::query(
        "UPDATE trellis_platform.service_updates \
         SET state = 'applied', \
             decided_at = $2, \
             decided_by = $3, \
             materializing_until = NULL, \
             revision = revision + 1 \
         WHERE update_id = $1 \
           AND state = 'pending' AND materializing_until = $4 AND $4 > $5",
    )
    .bind(update_id)
    .bind(decided_at)
    .bind(decided_by)
    .bind(lease)
    .bind(now)
    .execute(tx.conn())
    .await?
    .rows_affected();
    if changed == 0 {
        return Err(AuthError::Unavailable);
    }
    sqlx::query(
        "DELETE FROM trellis_platform.post_commit_actions \
         WHERE kind = 'resource_reconcile' \
           AND payload_json->>'updateId' = $1",
    )
    .bind(update_id)
    .execute(tx.conn())
    .await?;
    PostgresAuthorizationStore::policy_changed(tx, scope, now).await?;
    if let Some(session) = defer_session {
        super::revocation::defer_caller_enforcement(tx.conn(), session, scope, now).await?;
    }
    Ok(())
}

/// Completes a persisted `resource_reconcile` effect in the background outbox
/// worker when the originating RPC failed or the server restarted mid-approval.
pub(super) async fn process_resource_reconcile(
    store: &Arc<PostgresAuthorizationStore>,
    operational: &async_nats::Client,
    payload: &serde_json::Value,
    now: i64,
) -> Result<(), AuthError> {
    let update_id = payload["updateId"]
        .as_str()
        .ok_or(AuthError::Denied)?
        .to_owned();
    let deployment_id = payload["deploymentId"]
        .as_str()
        .ok_or(AuthError::Denied)?
        .to_owned();
    let decided_by = payload["decidedBy"]
        .as_str()
        .unwrap_or("automatic")
        .to_owned();
    let decided_at = payload["decidedAt"].as_i64().unwrap_or(now);
    let defer_session = payload["deferSession"].as_str().map(str::to_owned);
    let scope = match (payload["scopeKind"].as_str(), payload["scopeId"].as_str()) {
        (Some("deployment"), Some(id)) => EnforcementScope::Deployment(id.to_owned()),
        (Some("principal"), Some(id)) => EnforcementScope::Principal(id.to_owned()),
        _ => return Err(AuthError::Denied),
    };
    let lease = claim_materializing(store, &update_id, now).await?;
    let result: Result<(), AuthError> = async {
        // If a bundle import is currently restoring this deployment's resources,
        // treat it as a transient conflict (`Unavailable`) so the background worker
        // retries once the import completes rather than setting the effect aside.
        super::resources::materialize(
            store,
            operational,
            &deployment_id,
            now,
            super::resources::WhileImporting::Skip,
        )
        .await?
        .ok_or(AuthError::Unavailable)?;
        store
            .transaction("process_resource_reconcile_finalize", |tx| {
                let update_id = update_id.clone();
                let decided_by = decided_by.clone();
                let scope = scope.clone();
                let defer_session = defer_session.clone();
                Box::pin(async move {
                    let finalized_at = crate::clock::unix_now();
                    finalize_reconciled_update(
                        tx,
                        &update_id,
                        &decided_by,
                        decided_at,
                        &scope,
                        defer_session.as_deref(),
                        (lease, finalized_at),
                    )
                    .await
                })
            })
            .await
    }
    .await;
    clear_materializing(store, &update_id, lease).await;
    result
}

/// The caller's own service instance: `(instance, deployment, installed revision)`.
async fn submitting_instance(
    conn: &mut PgConnection,
    principal: &str,
) -> Result<(String, String, i64), AuthError> {
    sqlx::query_as(
        "SELECT i.instance_id, i.deployment_id, i.installed_revision \
         FROM trellis_platform.instances i \
         JOIN trellis_platform.deployments d ON d.deployment_id = i.deployment_id \
         JOIN trellis_platform.principals p ON p.principal_id = i.principal_id \
         WHERE i.principal_id = $1 \
           AND p.kind = 'service' \
           AND p.state = 'active' \
           AND i.state = 'active' \
           AND d.state = 'active'",
    )
    .bind(principal)
    .fetch_optional(&mut *conn)
    .await?
    .ok_or(AuthError::Denied)
}

/// The APIs among `apis` that a deployment other than `deployment` serves.
/// Every deployment serving an API joins one queue group, so another one would
/// split callers' requests with it at random.
pub(super) async fn shared_apis_of(
    conn: &mut PgConnection,
    tenant_id: &str,
    deployment: &str,
    apis: impl IntoIterator<Item = String>,
) -> Result<Vec<String>, AuthError> {
    let requested: Vec<_> = apis.into_iter().collect();
    if requested.is_empty() {
        return Ok(requested);
    }
    let shared = sqlx::query_scalar(
        "SELECT DISTINCT coalesce(p->>'api_id', p->>'apiId') AS api \
         FROM trellis_platform.deployments d \
         CROSS JOIN LATERAL jsonb_array_elements(d.binding_json->'providedApis') p \
         WHERE d.tenant_id = $1 AND d.deployment_id != $2 AND d.state != 'revoked' \
           AND coalesce(p->>'api_id', p->>'apiId') = ANY($3) ORDER BY api",
    )
    .bind(tenant_id)
    .bind(deployment)
    .bind(&requested)
    .fetch_all(conn)
    .await?;
    Ok(shared)
}

pub(super) fn require_sharing_acknowledged(
    shared: Vec<String>,
    acknowledged: Option<bool>,
) -> Result<(), AuthError> {
    if shared.is_empty() || acknowledged == Some(true) {
        return Ok(());
    }
    Err(AuthError::Invalid(format!(
        "this makes the service answer {} alongside the service that already does; \
        callers' requests would be split between them at random, and each keeps its own \
        data. Confirm with acknowledgeSharedApis only if that is intended",
        shared.join(", ")
    )))
}

/// A compiled candidate participant and the evidence it came from.
struct Candidate {
    evidence: trellis_idl::PackageEvidence,
    graph: Arc<trellis_idl::PackageGraph>,
    participant: String,
    digest: String,
}

impl Candidate {
    fn compile(
        evidence: trellis_idl::PackageEvidence,
        participant: &str,
    ) -> Result<Self, AuthError> {
        let graph = compile_evidence(evidence.clone())
            .map_err(|error| AuthError::Invalid(error.to_string()))?;
        let definition = graph
            .root_package()
            .participants()
            .values()
            .find(|definition| definition.identity().as_str() == participant)
            .ok_or_else(|| {
                AuthError::Invalid(format!("the submitted IDL does not declare {participant}"))
            })?;
        if definition.kind() != ParticipantKind::Service {
            return Err(AuthError::Invalid("only services submit updates".into()));
        }
        let digest = trellis_idl::participant_digest(&graph, definition.identity())
            .map_err(|error| AuthError::Invalid(error.to_string()))?;
        Ok(Self {
            evidence,
            graph,
            participant: participant.into(),
            digest,
        })
    }

    fn definition(&self) -> Result<&trellis_idl::ParticipantDefinition, AuthError> {
        self.graph
            .root_package()
            .participants()
            .values()
            .find(|definition| definition.identity().as_str() == self.participant)
            .ok_or(AuthError::Unavailable)
    }
}

/// What the deployment's current revision selects, declares, and provides.
struct Installed {
    tenant_id: String,
    revision: i64,
    binding_revision: i64,
    digest: String,
    title: String,
    capabilities: BTreeSet<String>,
    resources: BTreeMap<(String, String), trellis_idl::ResourceDefinition>,
    apis: BTreeSet<String>,
    resource_commitments: Value,
}

impl Installed {
    /// A claim has nothing installed yet; its first update asks for everything.
    fn empty(tenant_id: String) -> Self {
        Self {
            tenant_id,
            revision: 0,
            binding_revision: 0,
            digest: String::new(),
            title: String::new(),
            capabilities: BTreeSet::new(),
            resources: BTreeMap::new(),
            apis: BTreeSet::new(),
            resource_commitments: json!({}),
        }
    }
}

async fn installed(conn: &mut PgConnection, deployment: &str) -> Result<Installed, AuthError> {
    type InstalledRow = (
        String,
        String,
        Option<i64>,
        Option<i64>,
        Option<String>,
        String,
        Option<Value>,
        String,
    );
    let row: Option<InstalledRow> = sqlx::query_as(
        "SELECT d.tenant_id, d.participant_id, d.binding_installed_revision, \
                d.binding_revision, d.implementation_digest, d.title, d.binding_json, \
                p.projection_json \
         FROM trellis_platform.deployments d \
         JOIN trellis_platform.installed_participants p \
           ON p.tenant_id = d.tenant_id \
          AND p.participant_id = d.participant_id \
          AND p.revision = d.binding_installed_revision \
         WHERE d.deployment_id = $1",
    )
    .bind(deployment)
    .fetch_optional(&mut *conn)
    .await?;
    let (tenant_id, participant, revision, binding_revision, digest, title, bind_json, evidence) =
        row.ok_or_else(|| AuthError::NotFound(format!("no deployment {deployment}")))?;
    let revision = revision.ok_or(AuthError::Unavailable)?;
    let binding_revision = binding_revision.ok_or(AuthError::Unavailable)?;
    let digest = digest.ok_or(AuthError::Unavailable)?;
    let binding: DeploymentBinding =
        serde_json::from_value(bind_json.ok_or(AuthError::Unavailable)?)?;
    let graph = compile_evidence(decode(&evidence)?)
        .map_err(|error| AuthError::Invalid(error.to_string()))?;
    let definition = graph
        .root_package()
        .participants()
        .values()
        .find(|definition| definition.identity().as_str() == participant)
        .ok_or(AuthError::Unavailable)?;
    Ok(Installed {
        tenant_id,
        revision,
        binding_revision,
        digest,
        title,
        capabilities: binding
            .required_capabilities
            .into_iter()
            .chain(binding.optional_capabilities)
            .collect(),
        resources: definition
            .resources()
            .iter()
            .map(|(name, resource)| {
                (
                    (resource_kind(resource).into(), name.to_string()),
                    resource.clone(),
                )
            })
            .collect(),
        apis: binding
            .provided_apis
            .into_iter()
            .map(|provider| provider.api_id)
            .collect(),
        resource_commitments: binding.resource_commitments,
    })
}

fn resource_kind(resource: &trellis_idl::ResourceDefinition) -> &'static str {
    match resource {
        trellis_idl::ResourceDefinition::Kv { .. } => "kv",
        trellis_idl::ResourceDefinition::Store { .. } => "store",
        trellis_idl::ResourceDefinition::State { .. } => "state",
        trellis_idl::ResourceDefinition::Job { .. } => "job",
        trellis_idl::ResourceDefinition::Consumer { .. } => "eventConsumer",
        trellis_idl::ResourceDefinition::Webhook { .. } => "webhook",
    }
}

/// A webhook endpoint described for the people approving it.
pub(super) fn webhook_summary(
    name: &str,
    resource: &trellis_idl::ResourceDefinition,
) -> Option<serde_json::Value> {
    let trellis_idl::ResourceDefinition::Webhook { docs, endpoint } = resource else {
        return None;
    };
    Some(json!({
        "name": name,
        "title": docs.title,
        "mode": match endpoint.mode {
            trellis_idl::WebhookMode::Async => "async",
            trellis_idl::WebhookMode::Sync => "sync",
        },
        "methods": endpoint.methods,
        "verifiers": endpoint
            .verifiers
            .iter()
            .map(trellis_idl::webhook::describe_verifier)
            .collect::<Vec<_>>(),
        "decides": endpoint.decide.is_some(),
        "unauthenticated": endpoint.verifiers.contains(&trellis_idl::WebhookVerifier::None),
    }))
}

/// Webhook endpoints that check nothing are never approved by accident:
/// whoever installs one, through any client, says they intend it.
pub(super) fn require_webhooks_acknowledged(
    unauthenticated: Vec<String>,
    acknowledged: Option<bool>,
) -> Result<(), AuthError> {
    if unauthenticated.is_empty() || acknowledged == Some(true) {
        return Ok(());
    }
    Err(AuthError::Invalid(format!(
        "webhook endpoint {} checks nothing, so anyone who learns its URL can send it \
        requests. Confirm with acknowledgeUnauthenticatedWebhooks only if that is intended",
        unauthenticated.join(", ")
    )))
}

/// The webhook endpoints of `definition` that declare `verify none`.
pub(super) fn unauthenticated_webhooks(
    definition: &trellis_idl::ParticipantDefinition,
) -> Vec<String> {
    definition
        .resources()
        .iter()
        .filter(|(_, resource)| {
            matches!(resource, trellis_idl::ResourceDefinition::Webhook { endpoint, .. }
                if endpoint.verifiers.contains(&trellis_idl::WebhookVerifier::None))
        })
        .map(|(name, _)| name.to_string())
        .collect()
}

/// Whether a redeclared resource asks for more than the old declaration: more
/// retained data or capacity, or delivery of events it did not consume before.
/// Schema changes are representation evolution, which materialization checks.
fn resource_grows(
    old: &trellis_idl::ResourceDefinition,
    new: &trellis_idl::ResourceDefinition,
) -> bool {
    use trellis_idl::ResourceDefinition as R;
    match (old, new) {
        (
            R::Kv {
                history: a,
                ttl_ms: b,
                desired_max_value: c,
                ..
            },
            R::Kv {
                history: x,
                ttl_ms: y,
                desired_max_value: z,
                ..
            },
        ) => (a, b, c) != (x, y, z),
        (
            R::Store {
                ttl_ms: a,
                desired_max_object: b,
                desired_max_total: c,
                ..
            },
            R::Store {
                ttl_ms: x,
                desired_max_object: y,
                desired_max_total: z,
                ..
            },
        ) => (a, b, c) != (x, y, z),
        (R::Consumer { events: a, .. }, R::Consumer { events: b, .. }) => !b.is_subset(a),
        (R::State { .. }, R::State { .. }) | (R::Job { .. }, R::Job { .. }) => false,
        // Anything but a webhook's title or description changes what reaches the service.
        (R::Webhook { endpoint: a, .. }, R::Webhook { endpoint: b, .. }) => a != b,
        _ => true,
    }
}

/// Compare a candidate with the deployment's current revision. An implemented
/// API must stay compatible with its accepted definition; a compatible change
/// is accepted when the update installs.
async fn changes(
    conn: &mut PgConnection,
    deployment: &str,
    current: &Installed,
    candidate: &Candidate,
) -> Result<AuthServiceUpdateChanges, AuthError> {
    let definition = candidate.definition()?;
    let needs = candidate
        .graph
        .participant_needs(definition.identity())
        .ok_or(AuthError::Unavailable)?;
    let capabilities: BTreeSet<String> = needs
        .required_capabilities()
        .iter()
        .chain(needs.optional_capabilities())
        .map(ToString::to_string)
        .collect();
    let owned_rows: Vec<(String, String)> = sqlx::query_as(
        "SELECT kind, local_name \
         FROM trellis_platform.resources \
         WHERE tenant_id = $1 \
           AND owner_kind = 'deployment' \
           AND owner_id = $2 \
           AND state != 'destroying'",
    )
    .bind(&current.tenant_id)
    .bind(deployment)
    .fetch_all(&mut *conn)
    .await?;
    let owned: BTreeSet<(String, String)> = owned_rows.into_iter().collect();
    let resources: BTreeMap<(String, String), &trellis_idl::ResourceDefinition> = definition
        .resources()
        .iter()
        .map(|(name, resource)| ((resource_kind(resource).into(), name.to_string()), resource))
        .collect();
    let mut added_resources = Vec::new();
    let mut reattached_resources = Vec::new();
    let mut changed_resources = Vec::new();
    for (key, resource) in &resources {
        match current.resources.get(key) {
            Some(old) if resource_grows(old, resource) => changed_resources.push(key),
            Some(_) => {}
            // A resource an earlier revision dropped is still this deployment's,
            // data included: declaring it again asks to reattach that data.
            None if owned.contains(key) => reattached_resources.push(key),
            None => added_resources.push(key),
        }
    }
    let removed_resources: Vec<_> = current
        .resources
        .keys()
        .filter(|key| !resources.contains_key(*key))
        .collect();
    let apis: BTreeSet<String> = definition
        .implements()
        .iter()
        .map(ToString::to_string)
        .collect();
    let added: Vec<_> = definition
        .implements()
        .iter()
        .map(ToString::to_string)
        .filter(|api| !current.apis.contains(api))
        .collect();
    let shared_apis = shared_apis_of(conn, &current.tenant_id, deployment, added).await?;
    let accepted_apis =
        apis_to_accept(&mut *conn, &current.tenant_id, &candidate.graph, definition).await?;
    let accepted_used_apis =
        used_apis_to_accept(&mut *conn, &current.tenant_id, definition).await?;
    // Ask before invalidating continuing access, even for an otherwise
    // automatic service update. Providers see capability IDs only.
    let mut http_consent_changes = Vec::<String>::new();
    if !accepted_apis.is_empty() && super::http_keys::consent::available(conn).await? {
        for api in &accepted_apis {
            let proposed = resolve_api(&candidate.graph, api)?;
            let meanings = proposed
                .definition()
                .capabilities()
                .iter()
                .map(|(id, c)| (id.to_string(), json!({"grants":c.grants,"hooks":c.hooks})))
                .collect::<serde_json::Map<_, _>>();
            let impacted:Vec<String>=sqlx::query_scalar(
            "SELECT c.capability_id FROM trellis_platform.capability_identities c
             WHERE c.tenant_id=$1 AND c.api_id=$2 AND c.state='active'
              AND (c.grants<>$3::jsonb->c.capability_id->>'grants' OR to_jsonb(c.managed_hooks)<>$3->c.capability_id->'hooks')
              AND EXISTS (SELECT FROM trellis_platform.http_consents a
                 WHERE a.tenant_id=$1 AND a.capability_id=c.capability_id
                   AND a.identity_generation=c.identity_generation AND a.consent_revision=c.consent_revision
                   AND (a.expires_at IS NULL OR a.expires_at>$4))
             ORDER BY c.capability_id")
            .bind(&current.tenant_id).bind(api).bind(serde_json::Value::Object(meanings))
            .bind(crate::clock::unix_now()).fetch_all(&mut *conn).await?;
            http_consent_changes.extend(impacted);
        }
    }
    let webhooks: Vec<_> = added_resources
        .iter()
        .chain(&reattached_resources)
        .chain(&changed_resources)
        .filter_map(|key| webhook_summary(&key.1, resources[*key]))
        .collect();
    let resource = |(kind, name): &&(String, String)| json!({"kind": kind, "name": name});
    Ok(serde_json::from_value(json!({
        "addedCapabilities": capabilities.difference(&current.capabilities).collect::<Vec<_>>(),
        "removedCapabilities": current.capabilities.difference(&capabilities).collect::<Vec<_>>(),
        "addedResources": added_resources.iter().map(resource).collect::<Vec<_>>(),
        "reattachedResources": reattached_resources.iter().map(resource).collect::<Vec<_>>(),
        "changedResources": changed_resources.iter().map(resource).collect::<Vec<_>>(),
        "removedResources": removed_resources.iter().map(resource).collect::<Vec<_>>(),
        "addedApis": apis.difference(&current.apis).collect::<Vec<_>>(),
        "sharedApis": shared_apis,
        "webhooks": webhooks,
        "removedApis": current.apis.difference(&apis).collect::<Vec<_>>(),
        "httpConsentChanges": http_consent_changes,
        "acceptedApis": accepted_apis,
        "acceptedUsedApis": accepted_used_apis,
    }))?)
}

/// The APIs `definition` uses, without implementing them, that the catalog
/// holds no definition of. Approving the participant accepts them from its own
/// evidence, which carries their verified source, so a consumer can be added
/// before its provider. A consumer never changes an API the catalog holds.
async fn used_apis_to_accept(
    conn: &mut PgConnection,
    tenant_id: &str,
    definition: &trellis_idl::ParticipantDefinition,
) -> Result<Vec<String>, AuthError> {
    let implemented: BTreeSet<String> = definition
        .implements()
        .iter()
        .map(ToString::to_string)
        .collect();
    let mut apis = Vec::new();
    for api in definition.uses().keys() {
        let api = api.to_string();
        if implemented.contains(&api) {
            continue;
        }
        let accepted: bool = sqlx::query_scalar(
            "SELECT EXISTS( \
                 SELECT 1 \
                 FROM trellis_platform.accepted_apis \
                 WHERE api_id = $1 \
                   AND tenant_id IN ($2, $3) \
             )",
        )
        .bind(&api)
        .bind(tenant_id)
        .bind(SYSTEM_TENANT_ID)
        .fetch_one(&mut *conn)
        .await?;
        if !accepted {
            apis.push(api);
        }
    }
    Ok(apis)
}

/// The APIs `definition` provides that the catalog does not hold at the
/// definition `graph` gives them: new ones and compatible changes. An
/// incompatible change fails, since it needs a force replacement first.
async fn apis_to_accept(
    conn: &mut PgConnection,
    tenant_id: &str,
    graph: &trellis_idl::PackageGraph,
    definition: &trellis_idl::ParticipantDefinition,
) -> Result<Vec<String>, AuthError> {
    let mut accepted_apis = Vec::new();
    for identity in definition.implements() {
        let api = identity.to_string();
        let accepted: Option<(String, String)> = sqlx::query_as(
            "SELECT definition_digest, definition_json \
             FROM trellis_platform.accepted_apis \
             WHERE api_id = $1 \
               AND tenant_id IN ($2, $3) \
             ORDER BY (tenant_id = $2) DESC \
             LIMIT 1",
        )
        .bind(&api)
        .bind(tenant_id)
        .bind(SYSTEM_TENANT_ID)
        .fetch_optional(&mut *conn)
        .await?;
        let proposed =
            api_digest(graph, identity).map_err(|error| AuthError::Invalid(error.to_string()))?;
        match accepted {
            None => accepted_apis.push(api),
            Some((digest, _)) if digest == proposed => {}
            Some((_, accepted)) => {
                let accepted = compile_evidence(decode(&accepted)?)
                    .map_err(|error| AuthError::Invalid(error.to_string()))?;
                if !compare_implementation(resolve_api(&accepted, &api)?, resolve_api(graph, &api)?)
                    .compatible
                {
                    return Err(AuthError::Invalid(format!(
                        "API {api} changed incompatibly with its accepted definition; \
                        an administrator must force-replace it first"
                    )));
                }
                accepted_apis.push(api);
            }
        }
    }
    Ok(accepted_apis)
}

/// Accepts every API `participant` in `evidence` provides that the catalog
/// does not hold at that definition yet, and every API it uses that the
/// catalog holds no definition of. Approving a deployment accepts the APIs it
/// publishes and the ones it needs, under the approver's authority.
pub(super) fn accept_participant_apis<'a, 'tx>(
    tx: &'a mut PgTx<'tx>,
    store: &'a PostgresAuthorizationStore,
    identity: &'a Mutation,
    evidence: &'a trellis_idl::PackageEvidence,
    participant: &'a str,
    now: i64,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), AuthError>> + Send + 'a>> {
    Box::pin(async move {
        let graph = compile_evidence(evidence.clone())
            .map_err(|error| AuthError::Invalid(error.to_string()))?;
        let definition = graph
            .root_package()
            .participants()
            .values()
            .find(|definition| definition.identity().as_str() == participant)
            .ok_or_else(|| {
                AuthError::NotFound(format!("the package has no participant {participant}"))
            })?;
        let mut apis = apis_to_accept(tx.conn(), store.tenant_id(), &graph, definition).await?;
        apis.extend(used_apis_to_accept(tx.conn(), store.tenant_id(), definition).await?);
        accept_apis(tx, store, identity, evidence, &apis, now).await
    })
}

/// Reviews and accepts each of `apis` from `evidence` in the caller's
/// transaction.
async fn accept_apis(
    tx: &mut PgTx<'_>,
    store: &PostgresAuthorizationStore,
    identity: &Mutation,
    evidence: &trellis_idl::PackageEvidence,
    apis: &[impl AsRef<str> + Sync],
    now: i64,
) -> Result<(), AuthError> {
    for api in apis {
        let review = store
            .review_api_in_transaction(tx.conn(), evidence.clone(), api.as_ref(), now)
            .await?;
        let acceptance = ApiAcceptance {
            review_id: review.review_id,
            reviewed_digest: review.definition_digest,
            force: false,
            acknowledge_breakage: false,
            confirm_consent_meanings: false,
            materially_changed: vec![],
            policy_edits: vec![],
        };
        let fut: std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<_, AuthError>> + Send + '_>,
        > = Box::pin(store.accept_api_in_transaction(tx, identity, &acceptance, now));
        fut.await?;
    }
    Ok(())
}

fn requests_access(changes: &AuthServiceUpdateChanges) -> bool {
    changes.http_consent_changes.as_ref().is_some_and(|v|!v.is_empty())
        || !changes.added_capabilities.is_empty()
        || !changes.added_resources.is_empty()
        || !changes.reattached_resources.is_empty()
        || !changes.changed_resources.is_empty()
        || !changes.added_apis.is_empty()
        || !changes.shared_apis.is_empty()
        // Only an administrator adds an API to the catalog for a consumer.
        || !changes.accepted_used_apis.is_empty()
}

pub(super) async fn submit(
    store: &PostgresAuthorizationStore,
    principal: &str,
    session: Option<&str>,
    submitted: &str,
    evidence: &AuthPackageEvidence,
    now: i64,
) -> Result<(AuthServiceUpdate, Option<PendingEnforcement>), AuthError> {
    let evidence: trellis_idl::PackageEvidence =
        serde_json::from_value(serde_json::to_value(evidence)?)?;
    store
        .transaction("service_updates_submit", |tx| {
            submit_in_tx(
                tx,
                store,
                principal,
                session,
                submitted,
                evidence.clone(),
                now,
            )
        })
        .await
}

type SubmitUpdateFuture<'a> = std::pin::Pin<
    Box<
        dyn std::future::Future<
                Output = Result<(AuthServiceUpdate, Option<PendingEnforcement>), AuthError>,
            > + Send
            + 'a,
    >,
>;

fn submit_in_tx<'a, 'tx>(
    tx: &'a mut PgTx<'tx>,
    store: &'a PostgresAuthorizationStore,
    principal: &'a str,
    session: Option<&'a str>,
    submitted: &'a str,
    evidence: trellis_idl::PackageEvidence,
    now: i64,
) -> SubmitUpdateFuture<'a> {
    Box::pin(async move {
        if let Some((claim, None)) = claim_of(tx.conn(), principal).await? {
            return Ok((
                submit_to_claim(tx.conn(), store, &claim, submitted, evidence, now).await?,
                None,
            ));
        }
        let (instance, deployment, pinned) = submitting_instance(tx.conn(), principal).await?;
        let current_build_only: bool = sqlx::query_scalar(
            "SELECT EXISTS( \
                         SELECT 1 \
                         FROM trellis_platform.instances i \
                         JOIN trellis_platform.enrollment_secrets e \
                           ON e.secret_id = i.enrollment_secret_id \
                         WHERE i.instance_id = $1 \
                           AND e.current_build_only = TRUE \
                     )",
        )
        .bind(&instance)
        .fetch_one(tx.conn())
        .await?;
        let (tenant_id, participant): (String, String) = sqlx::query_as(
            "SELECT tenant_id, participant_id \
                     FROM trellis_platform.deployments \
                     WHERE deployment_id = $1",
        )
        .bind(&deployment)
        .fetch_one(tx.conn())
        .await?;
        if current_build_only {
            // A process holding only the secret may not propose a build; an
            // administrator installs it first.
            return Err(AuthError::DeniedNeeding(format!(
                "this instance was enrolled with a secret limited to the installed build; \
                        install the new build first with `trellis svc {deployment} apply`"
            )));
        }
        if submitted != participant {
            return Err(AuthError::Invalid(format!(
                "this identity belongs to a deployment of {participant}, not {submitted}"
            )));
        }
        let candidate = Candidate::compile(evidence, &participant)?;
        let pending_reconcile: Option<String> = sqlx::query_scalar(
            "SELECT update_id \
                     FROM trellis_platform.service_updates \
                     WHERE deployment_id = $1 \
                       AND participant_digest = $2 \
                       AND state = 'pending' \
                     ORDER BY update_id DESC \
                     LIMIT 1",
        )
        .bind(&deployment)
        .bind(&candidate.digest)
        .fetch_optional(tx.conn())
        .await?;
        if let Some(pending_id) = pending_reconcile {
            if let Some(pending) = pending_resource_reconcile(tx.conn(), &pending_id).await? {
                return Ok((
                    read_update(tx.conn(), store, &pending_id).await?,
                    Some(pending),
                ));
            }
        }
        let running: String = sqlx::query_scalar(
            "SELECT participant_digest \
                     FROM trellis_platform.installed_participants \
                     WHERE tenant_id = $1 \
                       AND participant_id = $2 \
                       AND revision = $3",
        )
        .bind(&tenant_id)
        .bind(&participant)
        .bind(pinned)
        .fetch_one(tx.conn())
        .await?;
        if candidate.digest == running {
            // Submitting the build an instance already runs would roll its
            // deployment back to it; that is the administrator's call.
            return Err(AuthError::Invalid(
                "this instance already runs the submitted build".into(),
            ));
        }
        let current = installed(tx.conn(), &deployment).await?;
        // Several instances of one deployment share one pending update.
        let pending: Option<String> = sqlx::query_scalar(
            "SELECT update_id \
                     FROM trellis_platform.service_updates \
                     WHERE deployment_id = $1 \
                       AND participant_digest = $2 \
                       AND state = 'pending' \
                       AND base_binding_revision = $3",
        )
        .bind(&deployment)
        .bind(&candidate.digest)
        .bind(current.binding_revision)
        .fetch_optional(tx.conn())
        .await?;
        if let Some(pending) = pending {
            return Ok((read_update(tx.conn(), store, &pending).await?, None));
        }
        let changes = if candidate.digest == current.digest {
            // An administrator already installed this exact build.
            serde_json::from_value(json!({
                "addedCapabilities": [], "removedCapabilities": [], "addedResources": [],
                "changedResources": [], "reattachedResources": [], "removedResources": [], "addedApis": [],
                "sharedApis": [], "webhooks": [],
                "removedApis": [], "acceptedApis": [], "acceptedUsedApis": []
            }))?
        } else {
            changes(tx.conn(), &deployment, &current, &candidate).await?
        };
        // Deploying administration capabilities takes platform.manage, which a
        // service never holds; such an update always waits for an administrator.
        let needs_approval = requests_access(&changes)
            || (candidate.digest != current.digest
                && PostgresAuthorizationStore::require_platform_for(
                    tx.conn(),
                    principal,
                    current.capabilities.iter().map(String::as_str),
                )
                .await
                .is_err());
        let update = IdKind::ServiceUpdate.generate();
        sqlx::query(
            "UPDATE trellis_platform.service_updates \
                     SET state = 'superseded', \
                         decided_at = $2, \
                         revision = revision + 1 \
                     WHERE deployment_id = $1 \
                       AND state = 'pending'",
        )
        .bind(&deployment)
        .bind(now)
        .execute(tx.conn())
        .await?;
        let changes_value = serde_json::to_value(&changes)?;
        sqlx::query(
            "INSERT INTO trellis_platform.service_updates ( \
                         update_id, tenant_id, deployment_id, instance_id, participant_id, \
                         participant_digest, evidence_json, base_binding_revision, changes_json, \
                         state, requested_at, revision \
                     ) \
                     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, 'pending', $10, 1)",
        )
        .bind(&update)
        .bind(&tenant_id)
        .bind(&deployment)
        .bind(&instance)
        .bind(&participant)
        .bind(&candidate.digest)
        .bind(json(&candidate.evidence)?)
        .bind(current.binding_revision)
        .bind(&changes_value)
        .bind(now)
        .execute(tx.conn())
        .await?;
        let enforcement = if !needs_approval {
            let identity = Mutation {
                actor: principal.into(),
                request_id: IdKind::Request.generate(),
                request_digest: digest(&update)?,
                session: session.map(str::to_owned),
            };
            let apply_fut: std::pin::Pin<
                Box<
                    dyn std::future::Future<Output = Result<EnforcementScope, AuthError>>
                        + Send
                        + '_,
                >,
            > = Box::pin(apply(
                tx, store, &identity, &update, &candidate, &changes, &current, now,
            ));
            Some((principal.to_owned(), now, apply_fut.await?))
        } else {
            None
        };
        Ok((read_update(tx.conn(), store, &update).await?, enforcement))
    })
}

/// Install the candidate as the deployment's revision and move the submitting
/// instance onto it, in the caller's transaction. Returns the scope whose
/// sessions should be notified after storage materialization completes.
#[expect(
    clippy::too_many_arguments,
    reason = "internal transaction helper receiving validated update components"
)]
async fn apply(
    tx: &mut PgTx<'_>,
    store: &PostgresAuthorizationStore,
    identity: &Mutation,
    update: &str,
    candidate: &Candidate,
    changes: &AuthServiceUpdateChanges,
    current: &Installed,
    now: i64,
) -> Result<EnforcementScope, AuthError> {
    let (deployment, instance): (String, String) = sqlx::query_as(
        "SELECT deployment_id, instance_id \
         FROM trellis_platform.service_updates \
         WHERE update_id = $1",
    )
    .bind(update)
    .fetch_one(tx.conn())
    .await?;
    if candidate.digest != current.digest {
        accept_apis(
            tx,
            store,
            identity,
            &candidate.evidence,
            &changes.accepted_apis,
            now,
        )
        .await?;
        accept_apis(
            tx,
            store,
            identity,
            &candidate.evidence,
            &changes.accepted_used_apis,
            now,
        )
        .await?;
        let provisioning = super::rpc_deployments::deployment_input(
            tx.conn(),
            &current.tenant_id,
            &serde_json::from_value(serde_json::to_value(&candidate.evidence)?)?,
            &candidate.participant,
            current.resource_commitments.clone(),
        )
        .await?;
        PostgresAuthorizationStore::install_deployment_in_transaction(
            tx,
            &current.tenant_id,
            &identity.actor,
            &provisioning,
            Some(&deployment),
            &current.title,
            now,
        )
        .await?;
    }
    let installed = installed(tx.conn(), &deployment).await?;
    let (principal, revision): (String, i64) = sqlx::query_as(
        "SELECT principal_id, installed_revision \
         FROM trellis_platform.instances \
         WHERE instance_id = $1",
    )
    .bind(&instance)
    .fetch_one(tx.conn())
    .await?;
    if revision != installed.revision {
        // The instance gives up what its old revision selected and the new one
        // does not, and is granted only what the new one adds. A grant the old
        // revision also selected keeps its current state: one an administrator
        // revoked stays revoked. Grants made outside either selection stay.
        let previous = selected_capabilities(tx.conn(), &deployment, revision).await?;
        let next = selected_capabilities(tx.conn(), &deployment, installed.revision).await?;
        for removed in previous.difference(&next) {
            sqlx::query(
                "DELETE FROM trellis_platform.direct_capabilities \
                 WHERE tenant_id = $1 \
                   AND principal_id = $2 \
                   AND capability_id = $3",
            )
            .bind(&installed.tenant_id)
            .bind(&principal)
            .bind(removed)
            .execute(tx.conn())
            .await?;
        }
        let expiry: Option<i64> = sqlx::query_scalar(
            "SELECT expires_at FROM trellis_platform.deployments WHERE deployment_id = $1",
        )
        .bind(&deployment)
        .fetch_one(tx.conn())
        .await?;
        for added in next.difference(&previous) {
            let capability = super::policy::capability(tx.conn(), added).await?;
            let cap_gen = i64::try_from(capability.identity_generation.get())
                .map_err(|_| AuthError::Unavailable)?;
            let cap_tenant =
                capability_tenant_id(tx.conn(), &installed.tenant_id, added, cap_gen).await?;
            sqlx::query(
                "INSERT INTO trellis_platform.direct_capabilities ( \
                     grant_id, tenant_id, principal_id, capability_tenant_id, \
                     capability_id, capability_generation, revision, expires_at, created_at \
                 ) \
                 VALUES ($1, $2, $3, $4, $5, $6, 1, $7, $8) \
                 ON CONFLICT ( \
                     tenant_id, principal_id, capability_tenant_id, \
                     capability_id, capability_generation \
                 ) DO NOTHING",
            )
            .bind(IdKind::Grant.generate())
            .bind(&installed.tenant_id)
            .bind(&principal)
            .bind(&cap_tenant)
            .bind(added)
            .bind(cap_gen)
            .bind(expiry)
            .bind(now)
            .execute(tx.conn())
            .await?;
        }
        sqlx::query(
            "UPDATE trellis_platform.instances \
             SET installed_revision = $2, \
                 version = version + 1, \
                 updated_at = $3 \
             WHERE instance_id = $1",
        )
        .bind(&instance)
        .bind(installed.revision)
        .bind(now)
        .execute(tx.conn())
        .await?;
    }
    let scope = EnforcementScope::Deployment(deployment.clone());
    enqueue_resource_reconcile(
        tx,
        &current.tenant_id,
        update,
        &deployment,
        identity,
        &scope,
        now,
    )
    .await?;
    Ok(scope)
}

/// Install a built-in's changed build for the instance holding `identity_key_id`,
/// recorded as an update `administrator` applied, in the caller's transaction.
pub(super) async fn upgrade_builtin(
    tx: &mut PgTx<'_>,
    store: &PostgresAuthorizationStore,
    administrator: &str,
    identity_key_id: &str,
    evidence: &trellis_idl::PackageEvidence,
    participant: &str,
    now: i64,
) -> Result<(), AuthError> {
    let (tenant_id, deployment, instance): (String, String, String) = sqlx::query_as(
        "SELECT tenant_id, deployment_id, instance_id \
         FROM trellis_platform.instances \
         WHERE identity_key_id = $1",
    )
    .bind(identity_key_id)
    .fetch_one(tx.conn())
    .await?;
    let candidate = Candidate::compile(evidence.clone(), participant)?;
    let current = installed(tx.conn(), &deployment).await?;
    let changes = changes(tx.conn(), &deployment, &current, &candidate).await?;
    let update = IdKind::ServiceUpdate.generate();
    let changes_value = serde_json::to_value(&changes)?;
    sqlx::query(
        "INSERT INTO trellis_platform.service_updates ( \
             update_id, tenant_id, deployment_id, instance_id, participant_id, \
             participant_digest, evidence_json, base_binding_revision, changes_json, \
             state, requested_at, revision \
         ) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, 'pending', $10, 1)",
    )
    .bind(&update)
    .bind(&tenant_id)
    .bind(&deployment)
    .bind(&instance)
    .bind(participant)
    .bind(&candidate.digest)
    .bind(json(&candidate.evidence)?)
    .bind(current.binding_revision)
    .bind(&changes_value)
    .bind(now)
    .execute(tx.conn())
    .await?;
    let identity = Mutation {
        actor: administrator.into(),
        request_id: IdKind::Request.generate(),
        request_digest: digest(&update)?,
        session: None,
    };
    let _scope = apply(
        tx, store, &identity, &update, &candidate, &changes, &current, now,
    )
    .await?;
    // Leave the update pending until `process_resource_reconcile` prepares its
    // resources and atomically finalizes `applied` + `policy_changed`.
    Ok(())
}

/// The capabilities an installed revision of this deployment selects for its
/// instances, including those its declared resources imply.
async fn selected_capabilities(
    conn: &mut PgConnection,
    deployment: &str,
    revision: i64,
) -> Result<BTreeSet<String>, AuthError> {
    let (participant, evidence): (String, String) = sqlx::query_as(
        "SELECT p.participant_id, p.projection_json \
         FROM trellis_platform.deployments d \
         JOIN trellis_platform.installed_participants p \
           ON p.tenant_id = d.tenant_id \
          AND p.participant_id = d.participant_id \
         WHERE d.deployment_id = $1 \
           AND p.revision = $2",
    )
    .bind(deployment)
    .bind(revision)
    .fetch_one(&mut *conn)
    .await?;
    let graph = compile_evidence(decode(&evidence)?)
        .map_err(|error| AuthError::Invalid(error.to_string()))?;
    let definition = graph
        .root_package()
        .participants()
        .values()
        .find(|definition| definition.identity().as_str() == participant)
        .ok_or(AuthError::Unavailable)?;
    let needs = graph
        .participant_needs(definition.identity())
        .ok_or(AuthError::Unavailable)?;
    let mut selected: BTreeSet<String> = needs
        .required_capabilities()
        .iter()
        .chain(needs.optional_capabilities())
        .map(ToString::to_string)
        .collect();
    // The rights a service holds because of what it declares, granted the same
    // way at provisioning.
    for resource in definition.resources().values() {
        match resource {
            trellis_idl::ResourceDefinition::Job { .. } => {
                selected.insert(JOB_HISTORY_CAPABILITY.into());
            }
            trellis_idl::ResourceDefinition::Consumer { .. }
            | trellis_idl::ResourceDefinition::Webhook { .. } => {
                selected.insert(CONSUMER_RUNTIME_CAPABILITY.into());
            }
            _ => {}
        }
    }
    Ok(selected)
}

pub(super) async fn decide(
    store: &PostgresAuthorizationStore,
    storage: &super::oauth::storage::OAuthStorage,
    identity: &Mutation,
    input: &AuthServiceUpdateDecideRequest,
    now: i64,
) -> Result<(AuthServiceUpdateResponse, Option<PendingEnforcement>), AuthError> {
    let enforcement_slot: Arc<Mutex<Option<PendingEnforcement>>> = Arc::new(Mutex::new(None));
    let response = store
        .mutate("rpc.serviceUpdates.decide", identity, input, now, |tx| {
            decide_in_tx(
                tx,
                store,
                storage,
                identity,
                input,
                Arc::clone(&enforcement_slot),
                now,
            )
        })
        .await?;
    let enforcement = enforcement_slot
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .take();
    Ok((response, enforcement))
}

fn decide_in_tx<'a, 'tx>(
    tx: &'a mut PgTx<'tx>,
    store: &'a PostgresAuthorizationStore,
    storage: &'a super::oauth::storage::OAuthStorage,
    identity: &'a Mutation,
    input: &'a AuthServiceUpdateDecideRequest,
    enforcement_slot: Arc<Mutex<Option<PendingEnforcement>>>,
    now: i64,
) -> std::pin::Pin<
    Box<dyn std::future::Future<Output = Result<AuthServiceUpdateResponse, AuthError>> + Send + 'a>,
> {
    Box::pin(async move {
        PostgresAuthorizationStore::require_administration(
            tx.conn(),
            &identity.actor,
            Administration::ManagePrincipals,
        )
        .await?;
        let update = requested_id(&input.update_id, &[IdKind::ServiceUpdate])?;
        let row: Option<(String, String, String, String, i64, String, i64)> = sqlx::query_as(
            "SELECT tenant_id, deployment_id, participant_id, evidence_json, \
                                base_binding_revision, state, revision \
                         FROM trellis_platform.service_updates \
                         WHERE update_id = $1",
        )
        .bind(&update)
        .fetch_optional(tx.conn())
        .await?;
        let (tenant_id, deployment, participant, evidence, base, state, revision) =
            row.ok_or_else(|| AuthError::NotFound(format!("no service update {update}")))?;
        if state == "applied" && input.decision == AuthDecision::Approved {
            // Approving an installed update again only retries its storage.
            let claim_principal: Option<String> = sqlx::query_scalar(
                "SELECT principal_id \
                         FROM trellis_platform.service_claims \
                         WHERE deployment_id = $1",
            )
            .bind(&deployment)
            .fetch_optional(tx.conn())
            .await?;
            *enforcement_slot
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = Some((
                identity.actor.clone(),
                now,
                match claim_principal {
                    Some(principal) => EnforcementScope::Principal(principal),
                    None => EnforcementScope::Deployment(deployment),
                },
            ));
            return Ok(AuthServiceUpdateResponse {
                update: read_update(tx.conn(), store, &update).await?,
                extra: Default::default(),
            });
        }
        if state == "pending" {
            if let Some((decided_by, decided_at, scope)) =
                pending_resource_reconcile(tx.conn(), &update).await?
            {
                if input.decision == AuthDecision::Approved {
                    *enforcement_slot
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner) =
                        Some((decided_by, decided_at, scope));
                    return Ok(AuthServiceUpdateResponse {
                        update: read_update(tx.conn(), store, &update).await?,
                        extra: Default::default(),
                    });
                }
                return Err(AuthError::Invalid(format!(
                    "service update {update} is already approved and installing storage"
                )));
            }
        }
        if state != "pending" {
            return Err(AuthError::Invalid(format!(
                "service update {update} is already {}",
                match state.as_str() {
                    "applied" => "approved and installed",
                    "superseded" => "replaced by a newer update",
                    _ => "rejected",
                }
            )));
        }
        let expected = i64::try_from(input.expected_revision.0 .0)
            .map_err(|_| AuthError::Invalid("invalid expected revision".into()))?;
        if revision != expected {
            return Err(changed_since(
                &format!("service update {update}"),
                input.expected_revision.0 .0,
            ));
        }
        if input.decision == AuthDecision::Approved && claim_waiting(tx.conn(), &deployment).await?
        {
            let candidate = Candidate::compile(decode(&evidence)?, &participant)?;
            let approve_fut: std::pin::Pin<
                Box<
                    dyn std::future::Future<Output = Result<EnforcementScope, AuthError>>
                        + Send
                        + '_,
                >,
            > = Box::pin(approve_claim(
                tx,
                store,
                storage,
                identity,
                input,
                &deployment,
                &update,
                &candidate,
                now,
            ));
            let scope = approve_fut.await?;
            *enforcement_slot
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) =
                Some((identity.actor.clone(), now, scope));
            return Ok(AuthServiceUpdateResponse {
                update: read_update(tx.conn(), store, &update).await?,
                extra: Default::default(),
            });
        }
        let current = if claim_waiting(tx.conn(), &deployment).await? {
            Installed::empty(tenant_id)
        } else {
            installed(tx.conn(), &deployment).await?
        };
        if current.binding_revision != base && current.revision != 0 {
            // Someone changed the deployment since the service submitted; its
            // changes no longer describe what approval would do.
            sqlx::query(
                "UPDATE trellis_platform.service_updates \
                         SET state = 'superseded', \
                             decided_at = $2, \
                             decided_by = $3, \
                             revision = revision + 1 \
                         WHERE update_id = $1",
            )
            .bind(&update)
            .bind(now)
            .bind(&identity.actor)
            .execute(tx.conn())
            .await?;
        } else if input.decision == AuthDecision::Approved {
            let candidate = Candidate::compile(decode(&evidence)?, &participant)?;
            // Recomputed, so an API another service started serving since
            // the submission is shown and acknowledged before approval.
            let changes = self::changes(tx.conn(), &deployment, &current, &candidate).await?;
            require_sharing_acknowledged(
                changes
                    .shared_apis
                    .iter()
                    .map(|api| api.to_string())
                    .collect(),
                input.acknowledge_shared_apis,
            )?;
            require_webhooks_acknowledged(
                changes
                    .webhooks
                    .iter()
                    .filter(|webhook| webhook.unauthenticated)
                    .map(|webhook| webhook.name.clone())
                    .collect(),
                input.acknowledge_unauthenticated_webhooks,
            )?;
            PostgresAuthorizationStore::require_platform_for(
                tx.conn(),
                &identity.actor,
                changes.added_capabilities.iter().map(AsRef::as_ref),
            )
            .await?;
            let apply_fut: std::pin::Pin<
                Box<
                    dyn std::future::Future<Output = Result<EnforcementScope, AuthError>>
                        + Send
                        + '_,
                >,
            > = Box::pin(apply(
                tx, store, identity, &update, &candidate, &changes, &current, now,
            ));
            let scope = apply_fut.await?;
            *enforcement_slot
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) =
                Some((identity.actor.clone(), now, scope));
        } else {
            sqlx::query(
                "UPDATE trellis_platform.service_updates \
                         SET state = 'rejected', \
                             decided_at = $2, \
                             decided_by = $3, \
                             revision = revision + 1 \
                         WHERE update_id = $1",
            )
            .bind(&update)
            .bind(now)
            .bind(&identity.actor)
            .execute(tx.conn())
            .await?;
        }
        Ok(AuthServiceUpdateResponse {
            update: read_update(tx.conn(), store, &update).await?,
            extra: Default::default(),
        })
    })
}

/// `service_updates` columns `read_update` selects, in order.
type UpdateRow = (
    String,
    String,
    String,
    String,
    Value,
    String,
    i64,
    Option<i64>,
    Option<String>,
    i64,
);

pub(super) async fn read_update(
    conn: &mut PgConnection,
    store: &PostgresAuthorizationStore,
    update: &str,
) -> Result<AuthServiceUpdate, AuthError> {
    let (
        deployment,
        instance,
        participant,
        digest,
        changes,
        state,
        requested,
        decided,
        actor,
        revision,
    ): UpdateRow = sqlx::query_as(
        "SELECT deployment_id, instance_id, participant_id, participant_digest, changes_json, \
                state, requested_at, decided_at, decided_by, revision \
         FROM trellis_platform.service_updates \
         WHERE update_id = $1",
    )
    .bind(update)
    .fetch_optional(&mut *conn)
    .await?
    .ok_or_else(|| AuthError::NotFound(format!("no service update {update}")))?;
    // A person decided when the recorded actor is a user. Any other actor (the
    // submitting instance for a build that asked for no more access, or
    // Trellis for a built-in's build) decided without asking anyone.
    let decided_by = match actor {
        None => None,
        Some(actor) => {
            let name: Option<String> = sqlx::query_scalar(
                "SELECT COALESCE( \
                     p.profile_json->>'displayName', \
                     (SELECT c.normalized_username \
                      FROM trellis_platform.local_credentials c \
                      WHERE c.principal_id = p.principal_id), \
                     p.principal_id \
                 ) \
                 FROM trellis_platform.principals p \
                 WHERE p.principal_id = $1 \
                   AND p.kind = 'user'",
            )
            .bind(&actor)
            .fetch_optional(&mut *conn)
            .await?;
            Some(AuthServiceUpdateDecider {
                kind: if name.is_some() {
                    AuthServiceUpdateDeciderKind::User
                } else {
                    AuthServiceUpdateDeciderKind::Automatic
                },
                principal_id: name.as_ref().and_then(|_| actor.parse().ok()),
                name,
                extra: Default::default(),
            })
        }
    };
    let ulid = |value: &str| value.parse().map_err(|_| AuthError::Unavailable);
    let revision = u64::try_from(revision).map_err(|_| AuthError::Unavailable)?;
    Ok(AuthServiceUpdate {
        update_id: ulid(update)?,
        deployment_id: ulid(&deployment)?,
        instance_id: ulid(&instance)?,
        participant_id: participant,
        participant_digest: digest.into(),
        state: serde_json::from_value(state.into())?,
        changes: serde_json::from_value(changes)?,
        review_url: store
            .settings
            .console_origin
            .as_ref()
            .map(|origin| format!("{origin}/console/admin/services/{deployment}?update={update}")),
        requested_at: timestamp(requested)?,
        decided_at: decided.map(timestamp).transpose()?,
        decided_by,
        revision: AuthRevision(revision.into()),
        extra: Default::default(),
    })
}

pub(super) async fn read_updates(
    conn: &mut PgConnection,
    store: &PostgresAuthorizationStore,
    input: &AuthServiceUpdatesListRequest,
) -> Result<AuthServiceUpdatesListResponse, AuthError> {
    let limit = input
        .page
        .as_ref()
        .and_then(|page| page.limit)
        .unwrap_or(50);
    if !(1..=200).contains(&limit) {
        return Err(AuthError::Invalid("invalid page limit".into()));
    }
    let limit = limit as usize;
    let cursor = input
        .page
        .as_ref()
        .and_then(|page| page.cursor.clone())
        .unwrap_or_default();
    // A service still waiting for approval files its updates under
    // its claim, so the owner is a deployment or a claim.
    let deployment_filter = input
        .deployment_id
        .as_ref()
        .map(|id| {
            requested_id(
                id,
                &[
                    IdKind::ServiceDeployment,
                    IdKind::DeviceDeployment,
                    IdKind::ServiceClaim,
                ],
            )
        })
        .transpose()?;
    // Newest first: update IDs are ULIDs, so the cursor walks down from the last one shown.
    let mut ids: Vec<String> = sqlx::query_scalar(
        "SELECT update_id \
         FROM trellis_platform.service_updates \
         WHERE tenant_id = $1 \
           AND ($2 = '' OR update_id < $2) \
           AND ($3::text IS NULL OR deployment_id = $3) \
         ORDER BY update_id DESC \
         LIMIT $4",
    )
    .bind(store.tenant_id())
    .bind(&cursor)
    .bind(deployment_filter)
    .bind(i64::try_from(limit + 1).map_err(|_| AuthError::Unavailable)?)
    .fetch_all(&mut *conn)
    .await?;
    let next_cursor = (ids.len() > limit).then(|| ids[limit - 1].clone());
    ids.truncate(limit);
    let mut items = Vec::with_capacity(ids.len());
    for update in &ids {
        items.push(read_update(&mut *conn, store, update).await?);
    }
    Ok(CursorPage {
        items,
        page: CursorPageInfo { next_cursor },
    })
}

/// The claim `principal` connects as, and the deployment approving it created.
async fn claim_of(
    conn: &mut PgConnection,
    principal: &str,
) -> Result<Option<(String, Option<String>)>, AuthError> {
    Ok(sqlx::query_as(
        "SELECT claim_id, deployment_id \
         FROM trellis_platform.service_claims \
         WHERE principal_id = $1 \
           AND state != 'removed'",
    )
    .bind(principal)
    .fetch_optional(&mut *conn)
    .await?)
}

async fn claim_waiting(conn: &mut PgConnection, claim: &str) -> Result<bool, AuthError> {
    Ok(sqlx::query_scalar(
        "SELECT EXISTS( \
             SELECT 1 \
             FROM trellis_platform.service_claims \
             WHERE claim_id = $1 \
               AND state = 'waiting' \
         )",
    )
    .bind(claim)
    .fetch_one(&mut *conn)
    .await?)
}

/// Record whatever service connected to a claim as its pending first update.
/// Nothing is installed yet, so it always waits for an administrator.
async fn submit_to_claim(
    conn: &mut PgConnection,
    store: &PostgresAuthorizationStore,
    claim: &str,
    participant: &str,
    evidence: trellis_idl::PackageEvidence,
    now: i64,
) -> Result<AuthServiceUpdate, AuthError> {
    let candidate = Candidate::compile(evidence, participant)?;
    let pending: Option<String> = sqlx::query_scalar(
        "SELECT update_id \
         FROM trellis_platform.service_updates \
         WHERE deployment_id = $1 \
           AND participant_digest = $2 \
           AND state = 'pending'",
    )
    .bind(claim)
    .bind(&candidate.digest)
    .fetch_optional(&mut *conn)
    .await?;
    if let Some(pending) = pending {
        return read_update(&mut *conn, store, &pending).await;
    }
    let tenant_id: String = sqlx::query_scalar(
        "SELECT tenant_id FROM trellis_platform.service_claims WHERE claim_id = $1",
    )
    .bind(claim)
    .fetch_one(&mut *conn)
    .await?;
    let changes = changes(
        &mut *conn,
        claim,
        &Installed::empty(tenant_id.clone()),
        &candidate,
    )
    .await?;
    sqlx::query(
        "UPDATE trellis_platform.service_updates \
         SET state = 'superseded', \
             decided_at = $2, \
             revision = revision + 1 \
         WHERE deployment_id = $1 \
           AND state = 'pending'",
    )
    .bind(claim)
    .bind(now)
    .execute(&mut *conn)
    .await?;
    let update = IdKind::ServiceUpdate.generate();
    let changes_value = serde_json::to_value(&changes)?;
    sqlx::query(
        "INSERT INTO trellis_platform.service_updates ( \
             update_id, tenant_id, deployment_id, instance_id, participant_id, \
             participant_digest, evidence_json, base_binding_revision, changes_json, \
             state, requested_at, revision \
         ) \
         VALUES ($1, $2, $3, $3, $4, $5, $6, 1, $7, 'pending', $8, 1)",
    )
    .bind(&update)
    .bind(&tenant_id)
    .bind(claim)
    .bind(participant)
    .bind(&candidate.digest)
    .bind(json(&candidate.evidence)?)
    .bind(&changes_value)
    .bind(now)
    .execute(&mut *conn)
    .await?;
    read_update(&mut *conn, store, &update).await
}

/// Approving a claim's update creates its deployment from the submitted build,
/// accepting the APIs it provides and the unaccepted ones it uses, and
/// provisions an instance holding the claim's identity. The waiting session is
/// retired; the service connects again as that instance.
#[expect(
    clippy::too_many_arguments,
    reason = "internal transaction helper receiving validated claim approval context"
)]
async fn approve_claim(
    tx: &mut PgTx<'_>,
    store: &PostgresAuthorizationStore,
    storage: &super::oauth::storage::OAuthStorage,
    identity: &Mutation,
    input: &AuthServiceUpdateDecideRequest,
    claim: &str,
    update: &str,
    candidate: &Candidate,
    now: i64,
) -> Result<EnforcementScope, AuthError> {
    let (tenant_id, principal, public_key, title, instance_title): (
        String,
        String,
        String,
        String,
        String,
    ) = sqlx::query_as(
        "SELECT tenant_id, principal_id, identity_public_key, title, instance_title \
         FROM trellis_platform.service_claims \
         WHERE claim_id = $1",
    )
    .bind(claim)
    .fetch_one(tx.conn())
    .await?;
    let changes = changes(
        tx.conn(),
        claim,
        &Installed::empty(tenant_id.clone()),
        candidate,
    )
    .await?;
    require_sharing_acknowledged(
        changes
            .shared_apis
            .iter()
            .map(|api| api.to_string())
            .collect(),
        input.acknowledge_shared_apis,
    )?;
    require_webhooks_acknowledged(
        changes
            .webhooks
            .iter()
            .filter(|webhook| webhook.unauthenticated)
            .map(|webhook| webhook.name.clone())
            .collect(),
        input.acknowledge_unauthenticated_webhooks,
    )?;
    accept_apis(
        tx,
        store,
        identity,
        &candidate.evidence,
        &changes.accepted_apis,
        now,
    )
    .await?;
    accept_apis(
        tx,
        store,
        identity,
        &candidate.evidence,
        &changes.accepted_used_apis,
        now,
    )
    .await?;
    let provisioning = super::rpc_deployments::deployment_input(
        tx.conn(),
        &tenant_id,
        &serde_json::from_value(serde_json::to_value(&candidate.evidence)?)?,
        &candidate.participant,
        json!({}),
    )
    .await?;
    let deployment = PostgresAuthorizationStore::install_deployment_in_transaction(
        tx,
        &tenant_id,
        &identity.actor,
        &provisioning,
        None,
        &title,
        now,
    )
    .await?;
    let instance = PostgresAuthorizationStore::provision_instance_in_transaction(
        tx,
        &deployment,
        Some(&public_key),
        &instance_title,
        None,
        now,
    )
    .await?
    .instance_id;
    sqlx::query(
        "UPDATE trellis_platform.service_claims \
         SET state = 'claimed', \
             deployment_id = $2, \
             revision = revision + 1 \
         WHERE claim_id = $1",
    )
    .bind(claim)
    .bind(&deployment)
    .execute(tx.conn())
    .await?;
    // Settings set while it waited are the deployment's, so the service
    // starts with them when it connects as the new instance.
    super::config::adopt_claim(tx, storage, claim, &deployment).await?;
    sqlx::query(
        "UPDATE trellis_platform.service_updates \
         SET deployment_id = $2, \
             instance_id = $3 \
         WHERE update_id = $1",
    )
    .bind(update)
    .bind(&deployment)
    .bind(&instance)
    .execute(tx.conn())
    .await?;
    let scope = EnforcementScope::Principal(principal);
    enqueue_resource_reconcile(tx, &tenant_id, update, &deployment, identity, &scope, now).await?;
    Ok(scope)
}

pub(super) async fn create_claim(
    store: &PostgresAuthorizationStore,
    identity: &Mutation,
    input: &AuthServiceClaimCreateRequest,
    now: i64,
) -> Result<AuthServiceClaimResponse, AuthError> {
    let tenant_id = store.tenant_id().to_owned();
    store
        .mutate("rpc.serviceClaims.create", identity, input, now, |tx| {
            let tenant_id = tenant_id.clone();
            Box::pin(async move {
                PostgresAuthorizationStore::require_administration(
                    tx.conn(),
                    &identity.actor,
                    Administration::ManagePrincipals,
                )
                .await?;
                let public_key = input.identity_public_key.to_string();
                let key = super::deployments::identity_key_id(&public_key)?;
                let known: bool = sqlx::query_scalar(
                    "SELECT EXISTS( \
                         SELECT 1 FROM trellis_platform.instances WHERE identity_key_id = $1 \
                     ) OR EXISTS( \
                         SELECT 1 FROM trellis_platform.service_claims WHERE identity_key_id = $1 \
                     )",
                )
                .bind(&key)
                .fetch_one(tx.conn())
                .await?;
                if known {
                    return Err(AuthError::Invalid(format!(
                        "a service with identity key {public_key} is already added"
                    )));
                }
                let (claim, principal) = (
                    IdKind::ServiceClaim.generate(),
                    IdKind::InstancePrincipal.generate(),
                );
                sqlx::query(
                    "INSERT INTO trellis_platform.principals ( \
                         principal_id, kind, tenant_id, state, created_at, updated_at, version \
                     ) \
                     VALUES ($1, 'service', $2, 'active', $3, $3, 1)",
                )
                .bind(&principal)
                .bind(&tenant_id)
                .bind(now)
                .execute(tx.conn())
                .await?;
                // The waiting service may only submit itself and ask how that went.
                let capability = super::policy::capability(
                    tx.conn(),
                    super::deployments::SERVICE_UPDATE_CAPABILITY,
                )
                .await?;
                let cap_gen = i64::try_from(capability.identity_generation.get())
                    .map_err(|_| AuthError::Unavailable)?;
                sqlx::query(
                    "INSERT INTO trellis_platform.direct_capabilities ( \
                         grant_id, tenant_id, principal_id, capability_tenant_id, \
                         capability_id, capability_generation, revision, created_at \
                     ) \
                     VALUES ($1, $2, $3, $4, $5, $6, 1, $7)",
                )
                .bind(IdKind::Grant.generate())
                .bind(&tenant_id)
                .bind(&principal)
                .bind(SYSTEM_TENANT_ID)
                .bind(super::deployments::SERVICE_UPDATE_CAPABILITY)
                .bind(cap_gen)
                .bind(now)
                .execute(tx.conn())
                .await?;
                sqlx::query(
                    "INSERT INTO trellis_platform.service_claims ( \
                         claim_id, tenant_id, principal_id, identity_key_id, identity_public_key, \
                         title, instance_title, state, created_at, created_by, revision \
                     ) \
                     VALUES ($1, $2, $3, $4, $5, $6, $7, 'waiting', $8, $9, 1)",
                )
                .bind(&claim)
                .bind(&tenant_id)
                .bind(&principal)
                .bind(&key)
                .bind(&public_key)
                .bind(input.title.as_ref())
                .bind(input.instance_title.as_ref())
                .bind(now)
                .bind(&identity.actor)
                .execute(tx.conn())
                .await?;
                Ok(AuthServiceClaimResponse {
                    claim: read_claim(tx.conn(), &claim).await?,
                    extra: Default::default(),
                })
            })
        })
        .await
}

/// Removing a waiting claim turns its identity away and rejects whatever it
/// submitted. A claimed one is a deployment now; remove that instead.
pub(super) async fn remove_claim(
    store: &PostgresAuthorizationStore,
    identity: &Mutation,
    input: &AuthServiceClaimRemoveRequest,
    now: i64,
) -> Result<AuthServiceClaimResponse, AuthError> {
    store
        .mutate("rpc.serviceClaims.remove", identity, input, now, |tx| {
            Box::pin(async move {
                PostgresAuthorizationStore::require_administration(
                    tx.conn(),
                    &identity.actor,
                    Administration::ManagePrincipals,
                )
                .await?;
                let claim = requested_id(&input.claim_id, &[IdKind::ServiceClaim])?;
                let row: Option<(String, String, i64)> = sqlx::query_as(
                    "SELECT principal_id, state, revision \
                 FROM trellis_platform.service_claims \
                 WHERE claim_id = $1",
                )
                .bind(&claim)
                .fetch_optional(tx.conn())
                .await?;
                let (principal, state, revision) =
                    row.ok_or_else(|| AuthError::NotFound(format!("no waiting service {claim}")))?;
                if state != "waiting" {
                    return Err(AuthError::Invalid(if state == "claimed" {
                        format!(
                        "waiting service {claim} is approved and is a deployment now; remove the \
                        deployment instead"
                    )
                    } else {
                        format!("waiting service {claim} is already removed")
                    }));
                }
                let expected = i64::try_from(input.expected_revision.0 .0)
                    .map_err(|_| AuthError::Invalid("invalid expected revision".into()))?;
                if revision != expected {
                    return Err(changed_since(
                        &format!("waiting service {claim}"),
                        input.expected_revision.0 .0,
                    ));
                }
                sqlx::query(
                    "UPDATE trellis_platform.service_claims \
                 SET state = 'removed', \
                     revision = revision + 1 \
                 WHERE claim_id = $1",
                )
                .bind(&claim)
                .execute(tx.conn())
                .await?;
                sqlx::query(
                    "UPDATE trellis_platform.principals \
                 SET state = 'revoked', \
                     revoked_at = $2, \
                     updated_at = $2, \
                     version = version + 1 \
                 WHERE principal_id = $1",
                )
                .bind(&principal)
                .bind(now)
                .execute(tx.conn())
                .await?;
                sqlx::query(
                    "UPDATE trellis_platform.service_updates \
                 SET state = 'rejected', \
                     decided_at = $2, \
                     decided_by = $3, \
                     revision = revision + 1 \
                 WHERE deployment_id = $1 \
                   AND state = 'pending'",
                )
                .bind(&claim)
                .bind(now)
                .bind(&identity.actor)
                .execute(tx.conn())
                .await?;
                // Nothing will ever read the settings stored for it, secrets included.
                sqlx::query("DELETE FROM trellis_platform.config_revisions WHERE claim_id = $1")
                    .bind(&claim)
                    .execute(tx.conn())
                    .await?;
                sqlx::query(
                    "DELETE FROM trellis_platform.config_secret_generations WHERE claim_id = $1",
                )
                .bind(&claim)
                .execute(tx.conn())
                .await?;
                PostgresAuthorizationStore::policy_changed(
                    tx,
                    &EnforcementScope::Principal(principal),
                    now,
                )
                .await?;
                Ok(AuthServiceClaimResponse {
                    claim: read_claim(tx.conn(), &claim).await?,
                    extra: Default::default(),
                })
            })
        })
        .await
}

async fn read_claim(conn: &mut PgConnection, claim: &str) -> Result<AuthServiceClaim, AuthError> {
    let row: Option<(String, String, String, Option<String>, i64, i64)> = sqlx::query_as(
        "SELECT title, instance_title, state, deployment_id, created_at, revision \
         FROM trellis_platform.service_claims \
         WHERE claim_id = $1",
    )
    .bind(claim)
    .fetch_optional(&mut *conn)
    .await?;
    let (title, instance_title, state, deployment, created, revision) =
        row.ok_or_else(|| AuthError::NotFound(format!("no waiting service {claim}")))?;
    let ulid = |value: &str| value.parse().map_err(|_| AuthError::Unavailable);
    let revision = u64::try_from(revision).map_err(|_| AuthError::Unavailable)?;
    Ok(AuthServiceClaim {
        claim_id: ulid(claim)?,
        title: serde_json::from_value(title.into())?,
        instance_title: serde_json::from_value(instance_title.into())?,
        state: serde_json::from_value(state.into())?,
        deployment_id: deployment.as_deref().map(ulid).transpose()?,
        created_at: timestamp(created)?,
        revision: AuthRevision(revision.into()),
        extra: Default::default(),
    })
}

async fn read_claims(
    conn: &mut PgConnection,
    tenant_id: &str,
    input: &AuthPageRequest,
) -> Result<AuthServiceClaimsListResponse, AuthError> {
    let limit = input
        .page
        .as_ref()
        .and_then(|page| page.limit)
        .unwrap_or(50);
    if !(1..=200).contains(&limit) {
        return Err(AuthError::Invalid("invalid page limit".into()));
    }
    let limit = limit as usize;
    let cursor = input
        .page
        .as_ref()
        .and_then(|page| page.cursor.clone())
        .unwrap_or_default();
    let search = input.search.as_ref().map(|value| value.as_ref());
    let mut ids: Vec<String> = sqlx::query_scalar(
        "SELECT claim_id \
         FROM trellis_platform.service_claims \
         WHERE tenant_id = $1 \
           AND claim_id > $2 \
           AND ($3::text IS NULL OR strpos(lower(title), lower($3)) > 0) \
         ORDER BY claim_id \
         LIMIT $4",
    )
    .bind(tenant_id)
    .bind(&cursor)
    .bind(search)
    .bind(i64::try_from(limit + 1).map_err(|_| AuthError::Unavailable)?)
    .fetch_all(&mut *conn)
    .await?;
    let next_cursor = (ids.len() > limit).then(|| ids[limit - 1].clone());
    ids.truncate(limit);
    let mut items = Vec::with_capacity(ids.len());
    for claim in &ids {
        items.push(read_claim(&mut *conn, claim).await?);
    }
    Ok(CursorPage {
        items,
        page: CursorPageInfo { next_cursor },
    })
}
