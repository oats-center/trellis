//! Participant updates a running service submits for itself.
//!
//! See `design/auth/service-updates.md`. An update that asks for no capability
//! or resource the deployment does not already hold installs at once; one that
//! does waits for an administrator. Either way the submitting instance moves to
//! the installed revision only when that revision is exactly its own build.

use crate::platform::auth::rpc::requested_id;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use trellis_protocol::model::IdKind;

use rusqlite::{params, OptionalExtension};
use serde_json::{json, Value};
use trellis_idl::{api_digest, compare_implementation, compile_evidence, ParticipantKind};
use trellis_rs::generated::ParticipantDescriptor;
use trellis_runtime_apis::{
    __types::{trellis::*, CursorPage, CursorPageInfo},
    apis::trellis_auth_v1::Provider,
};

use super::catalog::{resolve_api, ApiAcceptance};
use super::deployments::{CONSUMER_RUNTIME_CAPABILITY, JOB_HISTORY_CAPABILITY};
use super::rpc::{caller, mutation, rpc_error};
use super::sqlite::{changed_since, decode, digest, json, timestamp, Connection};
use super::{
    blocking, Administration, AuthError, EnforcementScope, Mutation, SqliteAuthorizationStore,
};

/// Tracks service updates whose SQLite approval has committed while NATS
/// storage materialization is still in flight.
type Materializing = Arc<Mutex<BTreeMap<String, usize>>>;

/// Marks `update_id` as actively materializing until dropped so status checks
/// and caller enforcement wait until storage bindings exist.
struct MaterializingGuard {
    tracker: Materializing,
    update_id: String,
}

impl MaterializingGuard {
    fn start(tracker: &Materializing, update_id: impl Into<String>) -> Self {
        let update_id = update_id.into();
        *tracker
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .entry(update_id.clone())
            .or_default() += 1;
        Self {
            tracker: Arc::clone(tracker),
            update_id,
        }
    }
}

impl Drop for MaterializingGuard {
    fn drop(&mut self) {
        let mut active = self
            .tracker
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(count) = active.get_mut(&self.update_id) {
            *count -= 1;
            if *count == 0 {
                active.remove(&self.update_id);
            }
        }
    }
}

/// Returns whether an update is still waiting on storage materialization.
fn is_materializing(tracker: &Materializing, update_id: &str) -> bool {
    tracker
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .contains_key(update_id)
}

/// Register the self-service submission and the administrator review surface.
pub(crate) fn register_service_update_rpc<P: ParticipantDescriptor>(
    provider: &mut Provider<'_, P>,
    store: Arc<SqliteAuthorizationStore>,
    oauth: Arc<super::OAuthEngine>,
    operational: async_nats::Client,
) {
    let materializing: Materializing = Arc::default();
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
            let saved = Arc::clone(&store);
            let submit_session = session.clone();
            let (mut update, enforcement) = blocking(move || {
                submit(
                    &saved,
                    &actor,
                    Some(&submit_session),
                    &input.participant_id,
                    &input.package_evidence,
                    now,
                )
            })
            .await
            .map_err(rpc_error)?;
            if let Some((decided_by, decided_at, scope)) = enforcement {
                let deployment = update.deployment_id.to_string();
                super::resources::materialize_native_kv(&store, &operational, &deployment, now)
                    .await
                    .map_err(rpc_error)?;
                let update_id = update.update_id.to_string();
                let notify_store = Arc::clone(&store);
                update = blocking(move || {
                    notify_store.transaction(|connection| {
                        let finalized_at = crate::clock::unix_now();
                        finalize_reconciled_update(
                            connection,
                            &update_id,
                            &decided_by,
                            decided_at,
                            &scope,
                            Some(&session),
                            finalized_at,
                        )?;
                        read_update(connection, &notify_store, &update_id)
                    })
                })
                .await
                .map_err(rpc_error)?;
            }
            Ok(AuthServiceUpdateResponse {
                update,
                extra: Default::default(),
            })
        }
    });
    let status_store = Arc::clone(&store);
    let status_materializing = Arc::clone(&materializing);
    provider.register_service_updates_status(move |context, input| {
        let store = Arc::clone(&status_store);
        let materializing = Arc::clone(&status_materializing);
        async move {
            let actor = caller(&context, None).map_err(rpc_error)?;
            let mut response = blocking(move || {
                store.transaction(|connection| {
                    // A claim's update moves to the deployment its approval
                    // creates; the waiting service still asks as the claim.
                    let deployments = match claim_of(connection, &actor)? {
                        Some((claim, deployment)) => [Some(claim), deployment],
                        None => [Some(submitting_instance(connection, &actor)?.1), None],
                    };
                    // An update of another deployment is answered as one
                    // that doesn't exist, after the same lookup.
                    let update = requested_id(&input.update_id, &[IdKind::ServiceUpdate])?;
                    let owner: Option<String> = connection
                        .query_row(
                            "SELECT deployment_id FROM auth_service_updates WHERE update_id=?1",
                            [&update],
                            |row| row.get(0),
                        )
                        .optional()?;
                    let missing = format!("no service update {update}");
                    match owner {
                        None => return Err(AuthError::NotFound(missing)),
                        owner if !deployments.contains(&owner) => {
                            return Err(AuthError::Hidden(missing, "another deployment's update"));
                        }
                        _ => {}
                    }
                    Ok(AuthServiceUpdateResponse {
                        update: read_update(connection, &store, &update)?,
                        extra: Default::default(),
                    })
                })
            })
            .await
            .map_err(rpc_error)?;
            if response.update.state == AuthServiceUpdateState::Applied
                && is_materializing(&materializing, &response.update.update_id.to_string())
            {
                // Storage is still being provisioned; keep the service waiting so it
                // does not reconnect before resource bindings exist.
                response.update.state = AuthServiceUpdateState::Pending;
                response.update.decided_at = None;
                response.update.decided_by = None;
            }
            Ok(response)
        }
    });
    let list_store = Arc::clone(&store);
    provider.register_service_updates_list(move |context, input| {
        let store = Arc::clone(&list_store);
        async move {
            use super::repository::ServiceUpdateRepository as _;
            let actor =
                caller(&context, Some(Administration::ManagePrincipals)).map_err(rpc_error)?;
            store
                .list_service_updates(&actor, &input)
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
            blocking(move || {
                store.transaction(|connection| {
                    SqliteAuthorizationStore::require_administration(
                        connection,
                        &actor,
                        Administration::ManagePrincipals,
                    )?;
                    Ok(AuthServiceUpdateResponse {
                        update: read_update(
                            connection,
                            &store,
                            &requested_id(&input.update_id, &[IdKind::ServiceUpdate])?,
                        )?,
                        extra: Default::default(),
                    })
                })
            })
            .await
            .map_err(rpc_error)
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
            blocking(move || create_claim(&store, &identity, &input, crate::clock::unix_now()))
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
            blocking(move || {
                store.transaction(|connection| {
                    SqliteAuthorizationStore::require_administration(
                        connection,
                        &actor,
                        Administration::ManagePrincipals,
                    )?;
                    read_claims(connection, &input)
                })
            })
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
            blocking(move || remove_claim(&store, &identity, &input, crate::clock::unix_now()))
                .await
                .map_err(rpc_error)
        }
    });
    let decide_materializing = Arc::clone(&materializing);
    provider.register_service_updates_decide(move |context, input| {
        let store = Arc::clone(&store);
        let oauth = Arc::clone(&oauth);
        let operational = operational.clone();
        let materializing = Arc::clone(&decide_materializing);
        async move {
            let identity = mutation(
                &context,
                &input.idempotency_key,
                Some(Administration::ManagePrincipals),
                &input,
            )
            .map_err(rpc_error)?;
            let update_id =
                requested_id(&input.update_id, &[IdKind::ServiceUpdate]).map_err(rpc_error)?;
            let _guard = MaterializingGuard::start(&materializing, update_id);
            let now = crate::clock::unix_now();
            let saved = Arc::clone(&store);
            let engine = Arc::clone(&oauth);
            let decision = input.decision.clone();
            let idempotency_actor = identity.actor.clone();
            let idempotency_request_id = identity.request_id.clone();
            let (mut response, mut enforcement) =
                blocking(move || decide(&saved, engine.server.store(), &identity, &input, now))
                    .await
                    .map_err(rpc_error)?;
            if enforcement.is_none() && decision == AuthDecision::Approved {
                let check_store = Arc::clone(&store);
                let check_update_id = response.update.update_id.to_string();
                let (live_update, pending) = blocking(move || {
                    check_store.transaction(|connection| {
                        Ok((
                            read_update(connection, &check_store, &check_update_id)?,
                            pending_resource_reconcile(connection, &check_update_id)?,
                        ))
                    })
                })
                .await
                .map_err(rpc_error)?;
                response.update = live_update;
                enforcement = pending;
            }
            if let Some((decided_by, decided_at, scope)) = enforcement {
                let deployment = response.update.deployment_id.to_string();
                super::resources::materialize_native_kv(&store, &operational, &deployment, now)
                    .await
                    .map_err(rpc_error)?;
                let update_id = response.update.update_id.to_string();
                let notify_store = Arc::clone(&store);
                response = blocking(move || {
                    notify_store.transaction(|connection| {
                        let finalized_at = crate::clock::unix_now();
                        finalize_reconciled_update(
                            connection,
                            &update_id,
                            &decided_by,
                            decided_at,
                            &scope,
                            None,
                            finalized_at,
                        )?;
                        let finalized = AuthServiceUpdateResponse {
                            update: read_update(connection, &notify_store, &update_id)?,
                            extra: Default::default(),
                        };
                        connection.execute(
                            "UPDATE auth_idempotency_results SET result_json=?1 \
                            WHERE purpose='rpc.serviceUpdates.decide' AND signer_id=?2 AND request_id=?3",
                            params![json(&finalized)?, idempotency_actor, idempotency_request_id],
                        )?;
                        Ok(finalized)
                    })
                })
                .await
                .map_err(rpc_error)?;
            }
            drop(_guard);
            Ok(response)
        }
    });
}

/// Persists pending resource reconciliation for an approved service update so
/// the update stays `pending` until storage is ready and `policy_changed` is
/// durably queued.
fn enqueue_resource_reconcile(
    connection: &Connection,
    update_id: &str,
    deployment_id: &str,
    decided_by: &str,
    scope: &EnforcementScope,
    defer_session: Option<&str>,
    now: i64,
) -> Result<(), AuthError> {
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
        connection,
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
    )?;
    Ok(())
}

/// `(decided_by, decided_at, scope)` for a pending service-update resource
/// reconciliation.
pub(super) type PendingEnforcement = (String, i64, EnforcementScope);

/// Returns any pending `resource_reconcile` post-commit action for `update_id`
/// as `(decided_by, decided_at, scope)`.
fn pending_resource_reconcile(
    connection: &Connection,
    update_id: &str,
) -> Result<Option<PendingEnforcement>, AuthError> {
    let payload: Option<String> = connection
        .query_row(
            "SELECT payload_json FROM auth_post_commit_actions \
            WHERE kind='resource_reconcile' AND json_extract(payload_json, '$.updateId')=?1 \
            ORDER BY action_id DESC LIMIT 1",
            [update_id],
            |row| row.get(0),
        )
        .optional()?;
    let Some(payload) = payload else {
        return Ok(None);
    };
    let payload: Value = decode(&payload)?;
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
pub(super) fn finalize_reconciled_update(
    connection: &Connection,
    update_id: &str,
    decided_by: &str,
    decided_at: i64,
    scope: &EnforcementScope,
    defer_session: Option<&str>,
    now: i64,
) -> Result<(), AuthError> {
    let changed = connection.execute(
        "UPDATE auth_service_updates SET state='applied',decided_at=?2,decided_by=?3,\
        revision=revision+1 WHERE update_id=?1 AND state='pending'",
        params![update_id, decided_at, decided_by],
    )?;
    let deleted = connection.execute(
        "DELETE FROM auth_post_commit_actions \
        WHERE kind='resource_reconcile' AND json_extract(payload_json, '$.updateId')=?1",
        [update_id],
    )?;
    if changed > 0 || deleted > 0 {
        SqliteAuthorizationStore::policy_changed(connection, scope, now)?;
        if let Some(session) = defer_session {
            super::revocation::defer_caller_enforcement(connection, session, scope, now)?;
        }
    }
    Ok(())
}

/// Completes a persisted `resource_reconcile` effect in the background outbox
/// worker when the originating RPC failed or the server restarted mid-approval.
pub(super) async fn process_resource_reconcile(
    store: &Arc<SqliteAuthorizationStore>,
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
    let store = Arc::clone(store);
    blocking(move || {
        store.transaction(|connection| {
            let finalized_at = crate::clock::unix_now();
            finalize_reconciled_update(
                connection,
                &update_id,
                &decided_by,
                decided_at,
                &scope,
                defer_session.as_deref(),
                finalized_at,
            )
        })
    })
    .await
}

/// The caller's own service instance: `(instance, deployment, installed revision)`.
fn submitting_instance(
    connection: &Connection,
    principal: &str,
) -> Result<(String, String, u64), AuthError> {
    connection
        .query_row(
            "SELECT i.instance_id,i.deployment_id,i.installed_revision \
            FROM auth_instances i \
            JOIN auth_deployments d USING(deployment_id) \
            JOIN auth_principals p ON p.principal_id=i.principal_id \
            WHERE i.principal_id=?1 AND p.kind='service' AND p.state='active' \
            AND i.state='active' AND d.state='active'",
            [principal],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()?
        .ok_or(AuthError::Denied)
}

/// The APIs among `apis` that a deployment other than `deployment` serves.
/// Every deployment serving an API joins one queue group, so another one would
/// split callers' requests with it at random.
pub(super) fn shared_apis_of(
    connection: &Connection,
    deployment: &str,
    apis: impl IntoIterator<Item = String>,
) -> Result<Vec<String>, AuthError> {
    let mut shared = Vec::new();
    for api in apis {
        let served: bool = connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM auth_deployment_bindings b \
            JOIN auth_deployments d USING(deployment_id), json_each(b.provided_apis_json) p \
            WHERE d.deployment_id!=?1 AND d.state!='revoked' \
            AND json_extract(p.value,'$.api_id')=?2)",
            params![deployment, api],
            |row| row.get(0),
        )?;
        if served {
            shared.push(api);
        }
    }
    Ok(shared)
}

/// Sharing an API with another deployment is never implied: whoever installs
/// it, through any client, must say they intend it.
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

    fn definition(&self) -> &trellis_idl::ParticipantDefinition {
        self.graph
            .root_package()
            .participants()
            .values()
            .find(|definition| definition.identity().as_str() == self.participant)
            .expect("compiled candidate declares its participant")
    }
}

/// What the deployment's current revision selects, declares, and provides.
struct Installed {
    revision: u64,
    binding_revision: u64,
    digest: String,
    title: String,
    capabilities: BTreeSet<String>,
    resources: BTreeMap<(String, String), trellis_idl::ResourceDefinition>,
    apis: BTreeSet<String>,
    resource_commitments: Value,
}

impl Installed {
    /// A claim has nothing installed yet; its first update asks for everything.
    fn empty() -> Self {
        Self {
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

fn installed(connection: &Connection, deployment: &str) -> Result<Installed, AuthError> {
    let (
        participant,
        revision,
        binding_revision,
        digest,
        title,
        required,
        optional,
        provided,
        commitments,
        evidence,
    ): (
        String,
        u64,
        u64,
        String,
        String,
        String,
        String,
        String,
        String,
        String,
    ) = connection.query_row(
        "SELECT d.participant_id,b.installed_revision,b.revision,b.implementation_digest,\
        d.title,b.required_capabilities_json,b.optional_capabilities_json,\
        b.provided_apis_json,b.resource_commitments_json,p.projection_json \
        FROM auth_deployments d \
        JOIN auth_deployment_bindings b USING(deployment_id) \
        JOIN auth_installed_participants p ON p.participant_id=d.participant_id \
        AND p.revision=b.installed_revision \
        WHERE d.deployment_id=?1",
        [deployment],
        |row| {
            Ok((
                row.get(0)?,
                row.get(1)?,
                row.get(2)?,
                row.get(3)?,
                row.get(4)?,
                row.get(5)?,
                row.get(6)?,
                row.get(7)?,
                row.get(8)?,
                row.get(9)?,
            ))
        },
    )?;
    let graph = compile_evidence(decode(&evidence)?)
        .map_err(|error| AuthError::Invalid(error.to_string()))?;
    let definition = graph
        .root_package()
        .participants()
        .values()
        .find(|definition| definition.identity().as_str() == participant)
        .ok_or(AuthError::Unavailable)?;
    let provided: Vec<Value> = decode(&provided)?;
    Ok(Installed {
        revision,
        binding_revision,
        digest,
        title,
        capabilities: decode::<Vec<String>>(&required)?
            .into_iter()
            .chain(decode::<Vec<String>>(&optional)?)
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
        apis: provided
            .iter()
            .filter_map(|provider| provider["api_id"].as_str().map(str::to_owned))
            .collect(),
        resource_commitments: decode(&commitments)?,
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
fn changes(
    connection: &Connection,
    deployment: &str,
    current: &Installed,
    candidate: &Candidate,
) -> Result<AuthServiceUpdateChanges, AuthError> {
    let definition = candidate.definition();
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
    let mut owned = connection.prepare(
        "SELECT kind,local_name FROM auth_resources \
        WHERE owner_kind='deployment' AND owner_id=?1 AND state!='destroying'",
    )?;
    let owned: BTreeSet<(String, String)> = owned
        .query_map([deployment], |row| Ok((row.get(0)?, row.get(1)?)))?
        .collect::<rusqlite::Result<_>>()?;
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
    let mut shared_apis = Vec::new();
    for identity in definition.implements() {
        let api = &identity.to_string();
        if !current.apis.contains(api)
            && !shared_apis_of(connection, deployment, [api.clone()])?.is_empty()
        {
            shared_apis.push(api.clone());
        }
    }
    let accepted_apis = apis_to_accept(connection, &candidate.graph, definition)?;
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
        "acceptedApis": accepted_apis,
        "acceptedUsedApis": used_apis_to_accept(connection, definition)?,
    }))?)
}

/// The APIs `definition` uses, without implementing them, that the catalog
/// holds no definition of. Approving the participant accepts them from its own
/// evidence, which carries their verified source, so a consumer can be added
/// before its provider. A consumer never changes an API the catalog holds.
fn used_apis_to_accept(
    connection: &Connection,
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
        let accepted: bool = connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM auth_accepted_apis WHERE api_id=?1)",
            [&api],
            |row| row.get(0),
        )?;
        if !accepted {
            apis.push(api);
        }
    }
    Ok(apis)
}

/// The APIs `definition` provides that the catalog does not hold at the
/// definition `graph` gives them: new ones and compatible changes. An
/// incompatible change fails, since it needs a force replacement first.
fn apis_to_accept(
    connection: &Connection,
    graph: &trellis_idl::PackageGraph,
    definition: &trellis_idl::ParticipantDefinition,
) -> Result<Vec<String>, AuthError> {
    let mut accepted_apis = Vec::new();
    for identity in definition.implements() {
        let api = &identity.to_string();
        let accepted: Option<(String, String)> = connection
            .query_row(
                "SELECT definition_digest,definition_json FROM auth_accepted_apis WHERE api_id=?1",
                [api],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        let proposed =
            api_digest(graph, identity).map_err(|error| AuthError::Invalid(error.to_string()))?;
        match accepted {
            None => accepted_apis.push(api.clone()),
            Some((digest, _)) if digest == proposed => {}
            Some((_, accepted)) => {
                let accepted = compile_evidence(decode(&accepted)?)
                    .map_err(|error| AuthError::Invalid(error.to_string()))?;
                if !compare_implementation(resolve_api(&accepted, api)?, resolve_api(graph, api)?)
                    .compatible
                {
                    return Err(AuthError::Invalid(format!(
                        "API {api} changed incompatibly with its accepted definition; \
                        an administrator must force-replace it first"
                    )));
                }
                accepted_apis.push(api.clone());
            }
        }
    }
    Ok(accepted_apis)
}

/// Accepts every API `participant` in `evidence` provides that the catalog
/// does not hold at that definition yet, and every API it uses that the
/// catalog holds no definition of. Approving a deployment accepts the APIs it
/// publishes and the ones it needs, under the approver's authority.
pub(super) fn accept_participant_apis(
    connection: &Connection,
    store: &SqliteAuthorizationStore,
    identity: &Mutation,
    evidence: &trellis_idl::PackageEvidence,
    participant: &str,
    now: i64,
) -> Result<(), AuthError> {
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
    let mut apis = apis_to_accept(connection, &graph, definition)?;
    apis.extend(used_apis_to_accept(connection, definition)?);
    accept_apis(connection, store, identity, evidence, &apis, now)
}

/// Reviews and accepts each of `apis` from `evidence` in the caller's
/// transaction.
fn accept_apis(
    connection: &Connection,
    store: &SqliteAuthorizationStore,
    identity: &Mutation,
    evidence: &trellis_idl::PackageEvidence,
    apis: &[impl AsRef<str>],
    now: i64,
) -> Result<(), AuthError> {
    for api in apis {
        let review =
            store.review_api_in_transaction(connection, evidence.clone(), api.as_ref(), now)?;
        store.accept_api_in_transaction(
            connection,
            identity,
            &ApiAcceptance {
                review_id: review.review_id,
                reviewed_digest: review.definition_digest,
                force: false,
                acknowledge_breakage: false,
                confirm_consent_meanings: false,
                materially_changed: vec![],
                policy_edits: vec![],
            },
            now,
        )?;
    }
    Ok(())
}

fn requests_access(changes: &AuthServiceUpdateChanges) -> bool {
    !changes.added_capabilities.is_empty()
        || !changes.added_resources.is_empty()
        || !changes.reattached_resources.is_empty()
        || !changes.changed_resources.is_empty()
        || !changes.added_apis.is_empty()
        || !changes.shared_apis.is_empty()
        // Only an administrator adds an API to the catalog for a consumer.
        || !changes.accepted_used_apis.is_empty()
}

pub(super) fn submit(
    store: &SqliteAuthorizationStore,
    principal: &str,
    session: Option<&str>,
    submitted: &str,
    evidence: &AuthPackageEvidence,
    now: i64,
) -> Result<(AuthServiceUpdate, Option<PendingEnforcement>), AuthError> {
    let evidence: trellis_idl::PackageEvidence =
        serde_json::from_value(serde_json::to_value(evidence)?)?;
    store.transaction(|connection| {
        if let Some((claim, None)) = claim_of(connection, principal)? {
            return Ok((
                submit_to_claim(connection, store, &claim, submitted, evidence, now)?,
                None,
            ));
        }
        let (instance, deployment, pinned) = submitting_instance(connection, principal)?;
        let current_build_only: bool = connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM auth_instances i \
            JOIN auth_enrollment_secrets e ON e.secret_id=i.enrollment_secret_id \
            WHERE i.instance_id=?1 AND e.current_build_only=1)",
            [&instance],
            |row| row.get(0),
        )?;
        let participant: String = connection.query_row(
            "SELECT participant_id FROM auth_deployments WHERE deployment_id=?1",
            [&deployment],
            |row| row.get(0),
        )?;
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
        let pending_reconcile: Option<String> = connection
            .query_row(
                "SELECT update_id FROM auth_service_updates \
                WHERE deployment_id=?1 AND participant_digest=?2 AND state='pending' \
                ORDER BY update_id DESC LIMIT 1",
                params![deployment, candidate.digest],
                |row| row.get(0),
            )
            .optional()?;
        if let Some(pending_id) = pending_reconcile {
            if let Some(pending) = pending_resource_reconcile(connection, &pending_id)? {
                return Ok((read_update(connection, store, &pending_id)?, Some(pending)));
            }
        }
        let running: String = connection.query_row(
            "SELECT participant_digest FROM auth_installed_participants \
            WHERE participant_id=?1 AND revision=?2",
            params![participant, pinned],
            |row| row.get(0),
        )?;
        if candidate.digest == running {
            // Submitting the build an instance already runs would roll its
            // deployment back to it; that is the administrator's call.
            return Err(AuthError::Invalid(
                "this instance already runs the submitted build".into(),
            ));
        }
        let current = installed(connection, &deployment)?;
        // Several instances of one deployment share one pending update.
        let pending: Option<String> = connection
            .query_row(
                "SELECT update_id FROM auth_service_updates \
                WHERE deployment_id=?1 AND participant_digest=?2 AND state='pending' \
                AND base_binding_revision=?3",
                params![deployment, candidate.digest, current.binding_revision],
                |row| row.get(0),
            )
            .optional()?;
        if let Some(pending) = pending {
            return Ok((read_update(connection, store, &pending)?, None));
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
            changes(connection, &deployment, &current, &candidate)?
        };
        // Deploying administration capabilities takes platform.manage, which a
        // service never holds; such an update always waits for an administrator.
        let needs_approval = requests_access(&changes)
            || (candidate.digest != current.digest
                && SqliteAuthorizationStore::require_platform_for(
                    connection,
                    principal,
                    current.capabilities.iter().map(String::as_str),
                )
                .is_err());
        let update = IdKind::ServiceUpdate.generate();
        connection.execute(
            "UPDATE auth_service_updates SET state='superseded',decided_at=?2,revision=revision+1 \
            WHERE deployment_id=?1 AND state='pending'",
            params![deployment, now],
        )?;
        connection.execute(
            "INSERT INTO auth_service_updates(update_id,deployment_id,instance_id,participant_id,\
            participant_digest,evidence_json,base_binding_revision,changes_json,state,\
            requested_at,revision) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,'pending',?9,1)",
            params![
                update,
                deployment,
                instance,
                participant,
                candidate.digest,
                json(&candidate.evidence)?,
                current.binding_revision,
                json(&changes)?,
                now
            ],
        )?;
        let enforcement = if !needs_approval {
            let identity = Mutation {
                actor: principal.into(),
                request_id: trellis_protocol::model::IdKind::Request.generate(),
                request_digest: digest(&update)?,
                session: session.map(str::to_owned),
            };
            Some((
                principal.to_owned(),
                now,
                apply(
                    connection, store, &identity, &update, &candidate, &changes, &current, now,
                )?,
            ))
        } else {
            None
        };
        Ok((read_update(connection, store, &update)?, enforcement))
    })
}

/// Install the candidate as the deployment's revision and move the submitting
/// instance onto it, in the caller's transaction. Returns the scope whose
/// sessions should be notified after storage materialization completes.
#[allow(clippy::too_many_arguments)]
fn apply(
    connection: &Connection,
    store: &SqliteAuthorizationStore,
    identity: &Mutation,
    update: &str,
    candidate: &Candidate,
    changes: &AuthServiceUpdateChanges,
    current: &Installed,
    now: i64,
) -> Result<EnforcementScope, AuthError> {
    let (deployment, instance): (String, String) = connection.query_row(
        "SELECT deployment_id,instance_id FROM auth_service_updates WHERE update_id=?1",
        [update],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    if candidate.digest != current.digest {
        accept_apis(
            connection,
            store,
            identity,
            &candidate.evidence,
            &changes.accepted_apis,
            now,
        )?;
        accept_apis(
            connection,
            store,
            identity,
            &candidate.evidence,
            &changes.accepted_used_apis,
            now,
        )?;
        let provisioning = super::rpc_deployments::deployment_input(
            connection,
            &serde_json::from_value(serde_json::to_value(&candidate.evidence)?)?,
            &candidate.participant,
            current.resource_commitments.clone(),
        )?;
        SqliteAuthorizationStore::install_deployment_in_transaction(
            connection,
            &identity.actor,
            &provisioning,
            Some(&deployment),
            &current.title,
            now,
        )?;
    }
    let installed = installed(connection, &deployment)?;
    let (principal, revision): (String, u64) = connection.query_row(
        "SELECT principal_id,installed_revision FROM auth_instances WHERE instance_id=?1",
        [&instance],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    if revision != installed.revision {
        // The instance gives up what its old revision selected and the new one
        // does not, and is granted only what the new one adds. A grant the old
        // revision also selected keeps its current state: one an administrator
        // revoked stays revoked. Grants made outside either selection stay.
        let previous = selected_capabilities(connection, &deployment, revision)?;
        let next = selected_capabilities(connection, &deployment, installed.revision)?;
        for removed in previous.difference(&next) {
            connection.execute(
                "DELETE FROM auth_direct_capabilities WHERE principal_id=?1 AND capability_id=?2",
                params![principal, removed],
            )?;
        }
        let expiry: Option<i64> = connection.query_row(
            "SELECT expires_at FROM auth_deployments WHERE deployment_id=?1",
            [&deployment],
            |row| row.get(0),
        )?;
        for added in next.difference(&previous) {
            let capability = super::policy::capability(connection, added)?;
            connection.execute(
                "INSERT OR IGNORE INTO auth_direct_capabilities(grant_id,principal_id,\
                capability_id,capability_generation,revision,expires_at,created_at) \
                VALUES(?1,?2,?3,?4,1,?5,?6)",
                params![
                    IdKind::Grant.generate(),
                    principal,
                    added,
                    capability.identity_generation.get(),
                    expiry,
                    now
                ],
            )?;
        }
        connection.execute(
            "UPDATE auth_instances SET installed_revision=?2,version=version+1,updated_at=?3 \
            WHERE instance_id=?1",
            params![instance, installed.revision, now],
        )?;
    }
    let scope = EnforcementScope::Deployment(deployment.clone());
    enqueue_resource_reconcile(
        connection,
        update,
        &deployment,
        &identity.actor,
        &scope,
        identity.session.as_deref(),
        now,
    )?;
    Ok(scope)
}

/// Install a built-in's changed build for the instance holding `identity_key_id`,
/// recorded as an update `administrator` applied, in the caller's transaction.
pub(super) fn upgrade_builtin(
    connection: &Connection,
    store: &SqliteAuthorizationStore,
    administrator: &str,
    identity_key_id: &str,
    evidence: &trellis_idl::PackageEvidence,
    participant: &str,
    now: i64,
) -> Result<(), AuthError> {
    let (deployment, instance): (String, String) = connection.query_row(
        "SELECT deployment_id,instance_id FROM auth_provisioned_identities \
        WHERE identity_key_id=?1",
        [identity_key_id],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    let candidate = Candidate::compile(evidence.clone(), participant)?;
    let current = installed(connection, &deployment)?;
    let changes = changes(connection, &deployment, &current, &candidate)?;
    let update = IdKind::ServiceUpdate.generate();
    connection.execute(
        "INSERT INTO auth_service_updates(update_id,deployment_id,instance_id,participant_id,\
        participant_digest,evidence_json,base_binding_revision,changes_json,state,\
        requested_at,revision) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,'pending',?9,1)",
        params![
            update,
            deployment,
            instance,
            participant,
            candidate.digest,
            json(&candidate.evidence)?,
            current.binding_revision,
            json(&changes)?,
            now
        ],
    )?;
    let identity = Mutation {
        actor: administrator.into(),
        request_id: trellis_protocol::model::IdKind::Request.generate(),
        request_digest: digest(&update)?,
        session: None,
    };
    let _scope = apply(
        connection, store, &identity, &update, &candidate, &changes, &current, now,
    )?;
    // Leave the update pending until `process_resource_reconcile` prepares its
    // resources and atomically finalizes `applied` + `policy_changed`.
    Ok(())
}

/// The capabilities an installed revision of this deployment selects for its
/// instances, including those its declared resources imply.
fn selected_capabilities(
    connection: &Connection,
    deployment: &str,
    revision: u64,
) -> Result<BTreeSet<String>, AuthError> {
    let (participant, evidence): (String, String) = connection.query_row(
        "SELECT p.participant_id,p.projection_json FROM auth_deployments d \
        JOIN auth_installed_participants p ON p.participant_id=d.participant_id \
        WHERE d.deployment_id=?1 AND p.revision=?2",
        params![deployment, revision],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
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

pub(super) fn decide(
    store: &SqliteAuthorizationStore,
    storage: &super::oauth::storage::OAuthStorage,
    identity: &Mutation,
    input: &AuthServiceUpdateDecideRequest,
    now: i64,
) -> Result<(AuthServiceUpdateResponse, Option<PendingEnforcement>), AuthError> {
    let mut enforcement = None;
    let response = store.mutate(
        identity,
        "rpc.serviceUpdates.decide",
        input,
        now,
        |connection| {
            SqliteAuthorizationStore::require_administration(
                connection,
                &identity.actor,
                Administration::ManagePrincipals,
            )?;
            let update = requested_id(&input.update_id, &[IdKind::ServiceUpdate])?;
            let (deployment, participant, evidence, base, _, state, revision): (
                String,
                String,
                String,
                u64,
                String,
                String,
                u64,
            ) = connection
                .query_row(
                    "SELECT deployment_id,participant_id,evidence_json,base_binding_revision,\
                changes_json,state,revision FROM auth_service_updates WHERE update_id=?1",
                    [&update],
                    |row| {
                        Ok((
                            row.get(0)?,
                            row.get(1)?,
                            row.get(2)?,
                            row.get(3)?,
                            row.get(4)?,
                            row.get(5)?,
                            row.get(6)?,
                        ))
                    },
                )
                .optional()?
                .ok_or_else(|| AuthError::NotFound(format!("no service update {update}")))?;
            if state == "applied" && input.decision == AuthDecision::Approved {
                // Approving an installed update again only retries its storage.
                let claim_principal: Option<String> = connection
                    .query_row(
                        "SELECT principal_id FROM auth_service_claims WHERE deployment_id=?1",
                        [&deployment],
                        |row| row.get(0),
                    )
                    .optional()?;
                enforcement = Some((
                    identity.actor.clone(),
                    now,
                    match claim_principal {
                        Some(principal) => EnforcementScope::Principal(principal),
                        None => EnforcementScope::Deployment(deployment),
                    },
                ));
                return Ok(AuthServiceUpdateResponse {
                    update: read_update(connection, store, &update)?,
                    extra: Default::default(),
                });
            }
            if state == "pending" {
                if let Some((decided_by, decided_at, scope)) =
                    pending_resource_reconcile(connection, &update)?
                {
                    if input.decision == AuthDecision::Approved {
                        enforcement = Some((decided_by, decided_at, scope));
                        return Ok(AuthServiceUpdateResponse {
                            update: read_update(connection, store, &update)?,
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
            if revision != input.expected_revision.0 .0 {
                return Err(changed_since(
                    &format!("service update {update}"),
                    input.expected_revision.0 .0,
                ));
            }
            if input.decision == AuthDecision::Approved && claim_waiting(connection, &deployment)? {
                let candidate = Candidate::compile(decode(&evidence)?, &participant)?;
                enforcement = Some((
                    identity.actor.clone(),
                    now,
                    approve_claim(
                        connection,
                        store,
                        storage,
                        identity,
                        input,
                        &deployment,
                        &update,
                        &candidate,
                        now,
                    )?,
                ));
                return Ok(AuthServiceUpdateResponse {
                    update: read_update(connection, store, &update)?,
                    extra: Default::default(),
                });
            }
            let current = if claim_waiting(connection, &deployment)? {
                Installed::empty()
            } else {
                installed(connection, &deployment)?
            };
            if current.binding_revision != base && current.revision != 0 {
                // Someone changed the deployment since the service submitted; its
                // changes no longer describe what approval would do.
                connection.execute(
                    "UPDATE auth_service_updates SET state='superseded',decided_at=?2,\
                decided_by=?3,revision=revision+1 WHERE update_id=?1",
                    params![update, now, identity.actor],
                )?;
            } else if input.decision == AuthDecision::Approved {
                let candidate = Candidate::compile(decode(&evidence)?, &participant)?;
                // Recomputed, so an API another service started serving since
                // the submission is shown and acknowledged before approval.
                let changes = self::changes(connection, &deployment, &current, &candidate)?;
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
                SqliteAuthorizationStore::require_platform_for(
                    connection,
                    &identity.actor,
                    changes.added_capabilities.iter().map(AsRef::as_ref),
                )?;
                enforcement = Some((
                    identity.actor.clone(),
                    now,
                    apply(
                        connection, store, identity, &update, &candidate, &changes, &current, now,
                    )?,
                ));
            } else {
                connection.execute(
                    "UPDATE auth_service_updates SET state='rejected',decided_at=?2,\
                decided_by=?3,revision=revision+1 WHERE update_id=?1",
                    params![update, now, identity.actor],
                )?;
            }
            Ok(AuthServiceUpdateResponse {
                update: read_update(connection, store, &update)?,
                extra: Default::default(),
            })
        },
    )?;
    Ok((response, enforcement))
}

/// `auth_service_updates` columns `read_update` selects, in order.
type UpdateRow = (
    String,
    String,
    String,
    String,
    String,
    String,
    i64,
    Option<i64>,
    Option<String>,
    u64,
);

pub(super) fn read_update(
    connection: &Connection,
    store: &SqliteAuthorizationStore,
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
    ): UpdateRow = connection
        .query_row(
            "SELECT deployment_id,instance_id,participant_id,participant_digest,changes_json,\
            state,requested_at,decided_at,decided_by,revision FROM auth_service_updates \
            WHERE update_id=?1",
            [update],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                    row.get(5)?,
                    row.get(6)?,
                    row.get(7)?,
                    row.get(8)?,
                    row.get(9)?,
                ))
            },
        )
        .optional()?
        .ok_or_else(|| AuthError::NotFound(format!("no service update {update}")))?;
    // A person decided when the recorded actor is a user. Any other actor (the
    // submitting instance for a build that asked for no more access, or
    // Trellis for a built-in's build) decided without asking anyone.
    let decided_by = match actor {
        None => None,
        Some(actor) => {
            let name: Option<String> = connection
                .query_row(
                    "SELECT coalesce(u.display_name,(SELECT c.normalized_username \
                    FROM auth_local_credentials c WHERE c.principal_id=p.principal_id),\
                    p.principal_id) FROM auth_principals p \
                    LEFT JOIN auth_user_profiles u ON u.principal_id=p.principal_id \
                    WHERE p.principal_id=?1 AND p.kind='user'",
                    [&actor],
                    |row| row.get(0),
                )
                .optional()?;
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
    Ok(AuthServiceUpdate {
        update_id: ulid(update)?,
        deployment_id: ulid(&deployment)?,
        instance_id: ulid(&instance)?,
        participant_id: participant,
        participant_digest: digest.into(),
        state: serde_json::from_value(state.into())?,
        changes: decode(&changes)?,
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

pub(super) fn read_updates(
    connection: &Connection,
    store: &SqliteAuthorizationStore,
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
    // Newest first: update IDs are ULIDs, so the cursor walks down from the last one shown.
    let mut statement = connection.prepare(
        "SELECT update_id FROM auth_service_updates \
        WHERE (?1='' OR update_id<?1) AND (?2 IS NULL OR deployment_id=?2) \
        ORDER BY update_id DESC LIMIT ?3",
    )?;
    let mut ids = statement
        .query_map(
            params![
                cursor,
                // A service still waiting for approval files its updates under
                // its claim, so the owner is a deployment or a claim.
                input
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
                    .transpose()?,
                limit + 1
            ],
            |row| row.get::<_, String>(0),
        )?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let next_cursor = (ids.len() > limit).then(|| ids[limit - 1].clone());
    ids.truncate(limit);
    Ok(CursorPage {
        items: ids
            .iter()
            .map(|update| read_update(connection, store, update))
            .collect::<Result<_, _>>()?,
        page: CursorPageInfo { next_cursor },
    })
}

/// The claim `principal` connects as, and the deployment approving it created.
fn claim_of(
    connection: &Connection,
    principal: &str,
) -> Result<Option<(String, Option<String>)>, AuthError> {
    Ok(connection
        .query_row(
            "SELECT claim_id,deployment_id FROM auth_service_claims \
            WHERE principal_id=?1 AND state!='removed'",
            [principal],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?)
}

fn claim_waiting(connection: &Connection, claim: &str) -> Result<bool, AuthError> {
    Ok(connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM auth_service_claims WHERE claim_id=?1 AND state='waiting')",
        [claim],
        |row| row.get(0),
    )?)
}

/// Record whatever service connected to a claim as its pending first update.
/// Nothing is installed yet, so it always waits for an administrator.
fn submit_to_claim(
    connection: &Connection,
    store: &SqliteAuthorizationStore,
    claim: &str,
    participant: &str,
    evidence: trellis_idl::PackageEvidence,
    now: i64,
) -> Result<AuthServiceUpdate, AuthError> {
    let candidate = Candidate::compile(evidence, participant)?;
    let pending: Option<String> = connection
        .query_row(
            "SELECT update_id FROM auth_service_updates \
            WHERE deployment_id=?1 AND participant_digest=?2 AND state='pending'",
            params![claim, candidate.digest],
            |row| row.get(0),
        )
        .optional()?;
    if let Some(pending) = pending {
        return read_update(connection, store, &pending);
    }
    let changes = changes(connection, claim, &Installed::empty(), &candidate)?;
    connection.execute(
        "UPDATE auth_service_updates SET state='superseded',decided_at=?2,revision=revision+1 \
        WHERE deployment_id=?1 AND state='pending'",
        params![claim, now],
    )?;
    let update = IdKind::ServiceUpdate.generate();
    connection.execute(
        "INSERT INTO auth_service_updates(update_id,deployment_id,instance_id,participant_id,\
        participant_digest,evidence_json,base_binding_revision,changes_json,state,\
        requested_at,revision) VALUES(?1,?2,?2,?3,?4,?5,1,?6,'pending',?7,1)",
        params![
            update,
            claim,
            participant,
            candidate.digest,
            json(&candidate.evidence)?,
            json(&changes)?,
            now
        ],
    )?;
    read_update(connection, store, &update)
}

/// Approving a claim's update creates its deployment from the submitted build,
/// accepting the APIs it provides and the unaccepted ones it uses, and
/// provisions an instance holding the claim's identity. The waiting session is
/// retired; the service connects again as that instance.
#[allow(clippy::too_many_arguments)]
fn approve_claim(
    connection: &Connection,
    store: &SqliteAuthorizationStore,
    storage: &super::oauth::storage::OAuthStorage,
    identity: &Mutation,
    input: &AuthServiceUpdateDecideRequest,
    claim: &str,
    update: &str,
    candidate: &Candidate,
    now: i64,
) -> Result<EnforcementScope, AuthError> {
    let changes = changes(connection, claim, &Installed::empty(), candidate)?;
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
    let (principal, public_key, title, instance_title): (String, String, String, String) =
        connection.query_row(
            "SELECT principal_id,identity_public_key,title,instance_title \
            FROM auth_service_claims WHERE claim_id=?1",
            [claim],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )?;
    accept_apis(
        connection,
        store,
        identity,
        &candidate.evidence,
        &changes.accepted_apis,
        now,
    )?;
    accept_apis(
        connection,
        store,
        identity,
        &candidate.evidence,
        &changes.accepted_used_apis,
        now,
    )?;
    let provisioning = super::rpc_deployments::deployment_input(
        connection,
        &serde_json::from_value(serde_json::to_value(&candidate.evidence)?)?,
        &candidate.participant,
        json!({}),
    )?;
    let deployment = SqliteAuthorizationStore::install_deployment_in_transaction(
        connection,
        &identity.actor,
        &provisioning,
        None,
        &title,
        now,
    )?;
    let instance = SqliteAuthorizationStore::provision_instance_in_transaction(
        connection,
        &deployment,
        Some(&public_key),
        &instance_title,
        None,
        now,
    )?
    .instance_id;
    connection.execute(
        "UPDATE auth_service_claims SET state='claimed',deployment_id=?2,revision=revision+1 \
        WHERE claim_id=?1",
        params![claim, deployment],
    )?;
    // Settings set while it waited are the deployment's, so the service
    // starts with them when it connects as the new instance.
    super::config::adopt_claim(connection, storage, claim, &deployment)?;
    connection.execute(
        "UPDATE auth_service_updates SET deployment_id=?2,instance_id=?3 \
        WHERE update_id=?1",
        params![update, deployment, instance],
    )?;
    let scope = EnforcementScope::Principal(principal);
    enqueue_resource_reconcile(
        connection,
        update,
        &deployment,
        &identity.actor,
        &scope,
        identity.session.as_deref(),
        now,
    )?;
    Ok(scope)
}

pub(super) fn create_claim(
    store: &SqliteAuthorizationStore,
    identity: &Mutation,
    input: &AuthServiceClaimCreateRequest,
    now: i64,
) -> Result<AuthServiceClaimResponse, AuthError> {
    store.mutate(
        identity,
        "rpc.serviceClaims.create",
        input,
        now,
        |connection| {
            SqliteAuthorizationStore::require_administration(
                connection,
                &identity.actor,
                Administration::ManagePrincipals,
            )?;
            let public_key = input.identity_public_key.to_string();
            let key = super::deployments::identity_key_id(&public_key)?;
            let known: bool = connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM auth_provisioned_identities WHERE identity_key_id=?1) \
            OR EXISTS(SELECT 1 FROM auth_service_claims WHERE identity_key_id=?1)",
            [&key],
            |row| row.get(0),
        )?;
            if known {
                return Err(AuthError::Invalid(format!(
                    "a service with identity key {public_key} is already added"
                )));
            }
            let (claim, principal) = (
                IdKind::ServiceClaim.generate(),
                IdKind::InstancePrincipal.generate(),
            );
            connection.execute(
            "INSERT INTO auth_principals(principal_id,kind,state,created_at,updated_at,version) \
            VALUES(?1,'service','active',?2,?2,1)",
            params![principal, now],
        )?;
            // The waiting service may only submit itself and ask how that went.
            let capability = super::policy::capability(
                connection,
                super::deployments::SERVICE_UPDATE_CAPABILITY,
            )?;
            connection.execute(
                "INSERT INTO auth_direct_capabilities(grant_id,principal_id,capability_id,\
            capability_generation,revision,created_at) VALUES(?1,?2,?3,?4,1,?5)",
                params![
                    IdKind::Grant.generate(),
                    principal,
                    super::deployments::SERVICE_UPDATE_CAPABILITY,
                    capability.identity_generation.get(),
                    now
                ],
            )?;
            connection.execute(
                "INSERT INTO auth_service_claims(claim_id,principal_id,identity_key_id,\
            identity_public_key,title,instance_title,state,created_at,created_by,revision) \
            VALUES(?1,?2,?3,?4,?5,?6,'waiting',?7,?8,1)",
                params![
                    claim,
                    principal,
                    key,
                    public_key,
                    input.title.as_ref(),
                    input.instance_title.as_ref(),
                    now,
                    identity.actor
                ],
            )?;
            Ok(AuthServiceClaimResponse {
                claim: read_claim(connection, &claim)?,
                extra: Default::default(),
            })
        },
    )
}

/// Removing a waiting claim turns its identity away and rejects whatever it
/// submitted. A claimed one is a deployment now; remove that instead.
pub(super) fn remove_claim(
    store: &SqliteAuthorizationStore,
    identity: &Mutation,
    input: &AuthServiceClaimRemoveRequest,
    now: i64,
) -> Result<AuthServiceClaimResponse, AuthError> {
    store.mutate(
        identity,
        "rpc.serviceClaims.remove",
        input,
        now,
        |connection| {
            SqliteAuthorizationStore::require_administration(
                connection,
                &identity.actor,
                Administration::ManagePrincipals,
            )?;
            let claim = requested_id(&input.claim_id, &[IdKind::ServiceClaim])?;
            let (principal, state, revision): (String, String, u64) = connection
                .query_row(
                    "SELECT principal_id,state,revision FROM auth_service_claims WHERE claim_id=?1",
                    [&claim],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
                .optional()?
                .ok_or_else(|| AuthError::NotFound(format!("no waiting service {claim}")))?;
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
            if revision != input.expected_revision.0 .0 {
                return Err(changed_since(
                    &format!("waiting service {claim}"),
                    input.expected_revision.0 .0,
                ));
            }
            connection.execute(
            "UPDATE auth_service_claims SET state='removed',revision=revision+1 WHERE claim_id=?1",
            [&claim],
        )?;
            connection.execute(
                "UPDATE auth_principals SET state='revoked',revoked_at=?2,updated_at=?2,\
            version=version+1 WHERE principal_id=?1",
                params![principal, now],
            )?;
            connection.execute(
                "UPDATE auth_service_updates SET state='rejected',decided_at=?2,decided_by=?3,\
            revision=revision+1 WHERE deployment_id=?1 AND state='pending'",
                params![claim, now, identity.actor],
            )?;
            // Nothing will ever read the settings stored for it, secrets included.
            connection.execute(
                "DELETE FROM auth_config_revisions WHERE claim_id=?1",
                [&claim],
            )?;
            connection.execute(
                "DELETE FROM auth_config_secret_generations WHERE claim_id=?1",
                [&claim],
            )?;
            SqliteAuthorizationStore::policy_changed(
                connection,
                &EnforcementScope::Principal(principal),
                now,
            )?;
            Ok(AuthServiceClaimResponse {
                claim: read_claim(connection, &claim)?,
                extra: Default::default(),
            })
        },
    )
}

fn read_claim(connection: &Connection, claim: &str) -> Result<AuthServiceClaim, AuthError> {
    let (title, instance_title, state, deployment, created, revision): (
        String,
        String,
        String,
        Option<String>,
        i64,
        u64,
    ) = connection
        .query_row(
            "SELECT title,instance_title,state,deployment_id,created_at,revision \
            FROM auth_service_claims WHERE claim_id=?1",
            [claim],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                    row.get(5)?,
                ))
            },
        )
        .optional()?
        .ok_or_else(|| AuthError::NotFound(format!("no waiting service {claim}")))?;
    let ulid = |value: &str| value.parse().map_err(|_| AuthError::Unavailable);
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

fn read_claims(
    connection: &Connection,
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
    let mut statement = connection.prepare(
        "SELECT claim_id FROM auth_service_claims WHERE claim_id>?1 \
        AND (?2 IS NULL OR instr(lower(title),lower(?2))>0) ORDER BY claim_id LIMIT ?3",
    )?;
    let mut ids = statement
        .query_map(
            params![
                cursor,
                input.search.as_ref().map(|value| value.as_ref()),
                limit + 1
            ],
            |row| row.get::<_, String>(0),
        )?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let next_cursor = (ids.len() > limit).then(|| ids[limit - 1].clone());
    ids.truncate(limit);
    Ok(CursorPage {
        items: ids
            .iter()
            .map(|claim| read_claim(connection, claim))
            .collect::<Result<_, _>>()?,
        page: CursorPageInfo { next_cursor },
    })
}
