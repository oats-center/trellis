//! Typed catalog and provisioning reads over the authoritative PostgreSQL aggregates.

use std::sync::Arc;

use serde_json::Value;
use sqlx::PgConnection;
use trellis_protocol::model::IdKind;
use trellis_rs::{
    generated::{ParticipantDescriptor, TrellisError},
    service::{DeclaredRpcError, ServerError},
};
use trellis_runtime_apis::{
    __types::{trellis::*, CursorPage, CursorPageInfo, CursorQuery},
    apis::trellis_auth_v1::{errors::ValidationError as AuthValidationError, Provider},
};

use super::{
    catalog::{ApiAcceptance, ApiReview},
    deployments::DeploymentBinding,
    policy::StoredOidcRoleMapping,
    postgres::{changed_since, decode, timestamp, PgTx, SYSTEM_TENANT_ID},
    rpc::{
        caller, mutation, requested_id, requested_tenant, resolve_operator_tenant, rpc_error,
        DEPLOYMENT_KINDS, INSTANCE_KINDS,
    },
    Administration, AuthError, Mutation, PolicyMutation, PostgresAuthorizationStore,
};

/// Register supported catalog operations and deployment/instance projections.
pub(crate) fn register_deployment_rpc<P: ParticipantDescriptor>(
    provider: &mut Provider<'_, P>,
    store: Arc<PostgresAuthorizationStore>,
    operational: async_nats::Client,
    oauth: Arc<super::OAuthEngine>,
) {
    macro_rules! read {
        ($registration:ident, $privilege:ident, $tid_fn:expr, $operation:expr) => {{
            let store = Arc::clone(&store);
            let oauth = Arc::clone(&oauth);
            let operational = operational.clone();
            provider.$registration(move |context, input| {
                let store = Arc::clone(&store);
                let oauth = Arc::clone(&oauth);
                let operational = operational.clone();
                async move {
                    let actor =
                        caller(&context, Some(Administration::$privilege)).map_err(rpc_error)?;
                    let req_tid = ($tid_fn)(&input);
                    let target = resolve_operator_tenant(
                        &store,
                        &oauth,
                        &operational,
                        &actor,
                        req_tid.as_deref(),
                        Administration::$privilege,
                    )
                    .await
                    .map_err(rpc_error)?;
                    async {
                        let mut conn = target.store.pool().acquire().await?;
                        ($operation)(&mut conn, target.store.tenant_id(), &input).await
                    }
                    .await
                    .map_err(rpc_error)
                }
            });
        }};
    }
    read!(
        register_apis_list,
        AcceptApis,
        |input: &AuthPageRequest| requested_tenant(
            input.tenant_id.as_ref().map(|t| t.as_str()),
            &input.extra
        )
        .map(str::to_owned),
        read_apis
    );
    read!(
        register_apis_get,
        AcceptApis,
        |input: &AuthApiGetRequest| requested_tenant(None, &input.extra).map(str::to_owned),
        read_api
    );
    read!(
        register_deployments_list,
        ManagePrincipals,
        |input: &AuthPageRequest| requested_tenant(
            input.tenant_id.as_ref().map(|t| t.as_str()),
            &input.extra
        )
        .map(str::to_owned),
        read_deployments
    );
    read!(
        register_deployments_get,
        ManagePrincipals,
        |input: &AuthDeploymentGetRequest| requested_tenant(None, &input.extra).map(str::to_owned),
        read_deployment_get
    );
    for kind in ["service", "device"] {
        let engine = Arc::clone(&oauth);
        let root_store = Arc::clone(&store);
        let root_nats = operational.clone();
        let list = move |context, input: AuthInstancesListRequest| {
            let engine = Arc::clone(&engine);
            let root_store = Arc::clone(&root_store);
            let root_nats = root_nats.clone();
            async move {
                let actor =
                    caller(&context, Some(Administration::ManagePrincipals)).map_err(rpc_error)?;
                let req_tid = requested_tenant(None, &input.extra);
                let target = resolve_operator_tenant(
                    &root_store,
                    &engine,
                    &root_nats,
                    &actor,
                    req_tid,
                    Administration::ManagePrincipals,
                )
                .await
                .map_err(rpc_error)?;
                let storage = engine.server.store();
                async {
                    let mut conn = target.store.pool().acquire().await?;
                    let mut page =
                        read_instances(&mut conn, target.store.tenant_id(), &input, kind).await?;
                    for item in &mut page.items {
                        if item.connected_at.is_some() {
                            item.waiting = waiting(&mut conn, storage, item).await?;
                        }
                    }
                    Ok::<_, AuthError>(page)
                }
                .await
                .map_err(rpc_error)
            }
        };
        if kind == "service" {
            provider.register_service_instances_list(list);
        } else {
            provider.register_devices_list(list);
        }
    }
    let resolver = Arc::clone(&store);
    let resolver_oauth = Arc::clone(&oauth);
    let resolver_nats = operational.clone();
    provider.register_packages_resolve(move |context, input| {
        let store = Arc::clone(&resolver);
        let oauth = Arc::clone(&resolver_oauth);
        let operational = resolver_nats.clone();
        async move {
            let actor =
                caller(&context, Some(Administration::ManagePrincipals)).map_err(rpc_error)?;
            let req_tid = requested_tenant(None, &input.extra);
            let target = resolve_operator_tenant(
                &store,
                &oauth,
                &operational,
                &actor,
                req_tid,
                Administration::ManagePrincipals,
            )
            .await
            .map_err(rpc_error)?;
            // Compiling happens outside the transaction; it only reads.
            let held = async {
                let mut conn = target.store.pool().acquire().await?;
                super::packages::held_evidence(&mut conn).await
            }
            .await
            .map_err(rpc_error)?;
            super::packages::resolve(held, &input).map_err(rpc_error)
        }
    });
    let reviews = Arc::clone(&store);
    let reviews_oauth = Arc::clone(&oauth);
    let reviews_nats = operational.clone();
    provider.register_apis_review(move |context, input| {
        let store = Arc::clone(&reviews);
        let oauth = Arc::clone(&reviews_oauth);
        let operational = reviews_nats.clone();
        async move {
            let actor = caller(&context, Some(Administration::AcceptApis)).map_err(rpc_error)?;
            let req_tid = requested_tenant(None, &input.extra);
            let target = resolve_operator_tenant(
                &store,
                &oauth,
                &operational,
                &actor,
                req_tid,
                Administration::AcceptApis,
            )
            .await
            .map_err(rpc_error)?;
            review_api(&target.store, &actor, &input, crate::clock::unix_now())
                .await
                .map_err(rpc_error)
        }
    });
    macro_rules! accept {
        ($registration:ident, $privilege:ident, $operation:ident) => {{
            let store = Arc::clone(&store);
            let oauth = Arc::clone(&oauth);
            let operational = operational.clone();
            provider.$registration(move |context, input| {
                let store = Arc::clone(&store);
                let oauth = Arc::clone(&oauth);
                let operational = operational.clone();
                async move {
                    let identity = mutation(
                        &context,
                        &input.idempotency_key,
                        Some(Administration::$privilege),
                        &input,
                    )
                    .map_err(rpc_error)?;
                    let req_tid = requested_tenant(None, &input.extra);
                    let target = resolve_operator_tenant(
                        &store,
                        &oauth,
                        &operational,
                        &identity.actor,
                        req_tid,
                        Administration::$privilege,
                    )
                    .await
                    .map_err(rpc_error)?;
                    $operation(&target.store, &identity, &input, crate::clock::unix_now())
                        .await
                        .map_err(rpc_error)
                }
            });
        }};
    }
    accept!(register_apis_accept, AcceptApis, accept_api);
    accept!(
        register_apis_force_replace,
        ForceReplaceApis,
        force_replace_api
    );
    macro_rules! provision {
        ($registration:ident, $tid_fn:expr, $operation:expr) => {{
            let store = Arc::clone(&store);
            let oauth = Arc::clone(&oauth);
            let operational = operational.clone();
            provider.$registration(move |context, input| {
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
                    let req_tid = ($tid_fn)(&input);
                    let target = resolve_operator_tenant(
                        &store,
                        &oauth,
                        &operational,
                        &identity.actor,
                        req_tid.as_deref(),
                        Administration::ManagePrincipals,
                    )
                    .await
                    .map_err(rpc_error)?;
                    ($operation)(&target.store, &identity, &input, crate::clock::unix_now())
                        .await
                        .map_err(provision_rpc_error)
                }
            });
        }};
    }
    provision!(
        register_deployments_create,
        |input: &AuthDeploymentCreateRequest| requested_tenant(
            input.tenant_id.as_ref().map(|t| t.as_str()),
            &input.extra
        )
        .map(str::to_owned),
        create_deployment
    );
    provision!(
        register_webhooks_update,
        |input: &AuthWebhooksUpdateRequest| requested_tenant(None, &input.extra).map(str::to_owned),
        super::webhooks::update
    );
    provision!(
        register_deployments_apply,
        |input: &AuthDeploymentApplyRequest| requested_tenant(None, &input.extra)
            .map(str::to_owned),
        apply_deployment
    );
    provision!(
        register_deployments_enable,
        |input: &AuthDeploymentMutationRequest| requested_tenant(None, &input.extra)
            .map(str::to_owned),
        |store, identity, input, now| change_deployment(store, identity, input, "active", now)
    );
    provision!(
        register_deployments_disable,
        |input: &AuthDeploymentMutationRequest| requested_tenant(None, &input.extra)
            .map(str::to_owned),
        |store, identity, input, now| change_deployment(store, identity, input, "disabled", now)
    );
    provision!(
        register_deployments_remove,
        |input: &AuthDeploymentMutationRequest| requested_tenant(None, &input.extra)
            .map(str::to_owned),
        |store, identity, input, now| change_deployment(store, identity, input, "revoked", now)
    );
    let instances = Arc::clone(&store);
    let instances_oauth = Arc::clone(&oauth);
    let service_operational = operational.clone();
    provider.register_service_instances_provision(move |context, input| {
        let store = Arc::clone(&instances);
        let oauth = Arc::clone(&instances_oauth);
        let operational = service_operational.clone();
        async move {
            let identity = mutation(
                &context,
                &input.idempotency_key,
                Some(Administration::ManagePrincipals),
                &input,
            )
            .map_err(rpc_error)?;
            let owner = oauth
                .deployment_owner(&input.deployment_id.to_string())
                .await
                .map_err(rpc_error)?;
            if requested_tenant(None, &input.extra).is_some_and(|tid| tid != owner) {
                return Err(rpc_error(AuthError::Denied));
            }
            let req_tid = Some(owner.as_str());
            let target = resolve_operator_tenant(
                &store,
                &oauth,
                &operational,
                &identity.actor,
                req_tid,
                Administration::ManagePrincipals,
            )
            .await
            .map_err(rpc_error)?;
            provision_service_instance(
                &target.store,
                &target.nats,
                &identity,
                &input,
                crate::clock::unix_now(),
            )
            .await
            .map_err(provision_rpc_error)
        }
    });
    let devices = Arc::clone(&store);
    let devices_oauth = Arc::clone(&oauth);
    let devices_nats = operational.clone();
    provider.register_devices_provision(move |context, input| {
        let store = devices.clone();
        let operational = devices_nats.clone();
        let oauth = devices_oauth.clone();
        async move {
            let identity = mutation(
                &context,
                &input.idempotency_key,
                Some(Administration::ManagePrincipals),
                &input,
            )
            .map_err(rpc_error)?;
            let deployment =
                requested_id(&input.deployment_id, DEPLOYMENT_KINDS).map_err(rpc_error)?;
            let now = crate::clock::unix_now();
            let active = input.identity_public_key.is_some();
            let owner = oauth
                .deployment_owner(&input.deployment_id.to_string())
                .await
                .map_err(rpc_error)?;
            if requested_tenant(None, &input.extra).is_some_and(|tid| tid != owner) {
                return Err(rpc_error(AuthError::Denied));
            }
            let req_tid = Some(owner.as_str());
            let target = resolve_operator_tenant(
                &store,
                &oauth,
                &operational,
                &identity.actor,
                req_tid,
                Administration::ManagePrincipals,
            )
            .await
            .map_err(rpc_error)?;
            let response =
                super::oauth::enrollment::provision(oauth.server.store(), &identity, &input, now)
                    .await
                    .map_err(provision_rpc_error)?;
            if active {
                super::resources::prepare_for_instance(
                    &target.store,
                    &target.nats,
                    &deployment,
                    now,
                )
                .await
                .map_err(rpc_error)?;
            }
            Ok(response)
        }
    });
    provision!(
        register_service_instances_enable,
        |input: &AuthInstanceMutationRequest| requested_tenant(None, &input.extra)
            .map(str::to_owned),
        |store, identity, input, now| change_instance(
            store, identity, input, "service", "active", now
        )
    );
    provision!(
        register_service_instances_disable,
        |input: &AuthInstanceMutationRequest| requested_tenant(None, &input.extra)
            .map(str::to_owned),
        |store, identity, input, now| change_instance(
            store, identity, input, "service", "disabled", now
        )
    );
    provision!(
        register_service_instances_remove,
        |input: &AuthInstanceMutationRequest| requested_tenant(None, &input.extra)
            .map(str::to_owned),
        |store, identity, input, now| change_instance(
            store, identity, input, "service", "revoked", now
        )
    );
    provision!(
        register_devices_enable,
        |input: &AuthInstanceMutationRequest| requested_tenant(None, &input.extra)
            .map(str::to_owned),
        |store, identity, input, now| {
            change_instance(store, identity, input, "device", "active", now)
        }
    );
    provision!(
        register_devices_disable,
        |input: &AuthInstanceMutationRequest| requested_tenant(None, &input.extra)
            .map(str::to_owned),
        |store, identity, input, now| {
            change_instance(store, identity, input, "device", "disabled", now)
        }
    );
    provision!(
        register_devices_remove,
        |input: &AuthInstanceMutationRequest| requested_tenant(None, &input.extra)
            .map(str::to_owned),
        |store, identity, input, now| {
            change_instance(store, identity, input, "device", "revoked", now)
        }
    );
}

fn provision_rpc_error(error: AuthError) -> ServerError {
    match error {
        AuthError::Invalid(ref code) if code == "identity_public_key_required" => {
            ServerError::DeclaredRpc(DeclaredRpcError::new(
                <AuthValidationError as TrellisError>::TYPE,
                "Identity public key required",
                [("code", Value::String("identity_public_key_required".into()))],
            ))
        }
        error => rpc_error(error),
    }
}

pub(super) async fn create_deployment(
    store: &PostgresAuthorizationStore,
    identity: &Mutation,
    input: &AuthDeploymentCreateRequest,
    now: i64,
) -> Result<AuthDeploymentMutationResponse, AuthError> {
    store
        .mutate("rpc.deployments.create", identity, input, now, |tx| {
            create_deployment_in_tx(tx, store, identity, input, now)
        })
        .await
}

fn create_deployment_in_tx<'a, 'tx>(
    tx: &'a mut PgTx<'tx>,
    store: &'a PostgresAuthorizationStore,
    identity: &'a Mutation,
    input: &'a AuthDeploymentCreateRequest,
    now: i64,
) -> std::pin::Pin<
    Box<
        dyn std::future::Future<Output = Result<AuthDeploymentMutationResponse, AuthError>>
            + Send
            + 'a,
    >,
> {
    Box::pin(async move {
        PostgresAuthorizationStore::require_administration(
            tx.conn(),
            &identity.actor,
            Administration::ManagePrincipals,
        )
        .await?;
        let evidence: trellis_idl::PackageEvidence =
            serde_json::from_value(serde_json::to_value(&input.package_evidence)?)?;
        super::service_updates::accept_participant_apis(
            tx,
            store,
            identity,
            &evidence,
            &input.participant_id,
            now,
        )
        .await?;
        let provisioning = deployment_input(
            tx.conn(),
            store.tenant_id(),
            &input.package_evidence,
            &input.participant_id,
            serde_json::json!({}),
        )
        .await?;
        let unauthenticated_webhooks = {
            let graph = trellis_idl::compile_evidence(provisioning.evidence.clone())
                .map_err(|error| AuthError::Invalid(error.to_string()))?;
            let participant = graph
                .root_package()
                .participants()
                .values()
                .find(|participant| participant.identity().as_str() == input.participant_id)
                .ok_or_else(|| {
                    AuthError::NotFound(format!(
                        "the package has no participant {}",
                        input.participant_id
                    ))
                })?;
            let kind = match participant.kind() {
                trellis_idl::ParticipantKind::Service => "service",
                trellis_idl::ParticipantKind::Device => "device",
            };
            if kind != input.kind.as_str() {
                return Err(AuthError::Invalid("participant kind mismatch".into()));
            }
            super::service_updates::unauthenticated_webhooks(participant)
        };
        let expected_apis: Vec<String> = provisioning
            .expected_api_generations
            .keys()
            .cloned()
            .collect();
        super::service_updates::require_sharing_acknowledged(
            super::service_updates::shared_apis_of(tx.conn(), store.tenant_id(), "", expected_apis)
                .await?,
            input.acknowledge_shared_apis,
        )?;
        super::service_updates::require_webhooks_acknowledged(
            unauthenticated_webhooks,
            input.acknowledge_unauthenticated_webhooks,
        )?;
        let install_fut: std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<String, AuthError>> + Send + '_>,
        > = Box::pin(
            PostgresAuthorizationStore::install_deployment_in_transaction(
                tx,
                store.tenant_id(),
                &identity.actor,
                &provisioning,
                None,
                &input.title,
                now,
            ),
        );
        let deployment = install_fut.await?;
        Ok(AuthDeploymentMutationResponse {
            deployment: read_deployment(tx.conn(), &deployment).await?,
            enforcement: None,
            extra: Default::default(),
        })
    })
}

pub(super) async fn deployment_input(
    conn: &mut PgConnection,
    tenant_id: &str,
    evidence: &AuthPackageEvidence,
    participant: &str,
    resources: Value,
) -> Result<super::DeploymentProvisioning, AuthError> {
    let evidence: trellis_idl::PackageEvidence =
        serde_json::from_value(serde_json::to_value(evidence)?)?;
    let graph = trellis_idl::compile_evidence(evidence.clone())
        .map_err(|error| AuthError::Invalid(error.to_string()))?;
    let definition = graph
        .root_package()
        .participants()
        .values()
        .find(|definition| definition.identity().as_str() == participant)
        .ok_or_else(|| {
            AuthError::NotFound(format!("the package has no participant {participant}"))
        })?;
    let mut expected_api_generations = std::collections::BTreeMap::new();
    for api in definition.implements() {
        let generation: Option<i64> = sqlx::query_scalar(
            "SELECT generation FROM trellis_platform.accepted_apis \
             WHERE (tenant_id = $1 OR tenant_id = $2) AND api_id = $3 \
             ORDER BY (tenant_id = $1) DESC \
             LIMIT 1",
        )
        .bind(tenant_id)
        .bind(SYSTEM_TENANT_ID)
        .bind(api.as_str())
        .fetch_optional(&mut *conn)
        .await?;
        let generation = generation.ok_or_else(|| {
            AuthError::Invalid(format!(
                "API {api} is not accepted; review and accept it before deploying"
            ))
        })?;
        let generation = u64::try_from(generation).map_err(|_| AuthError::Unavailable)?;
        expected_api_generations.insert(api.to_string(), generation);
    }
    Ok(super::DeploymentProvisioning {
        evidence,
        participant_id: participant.into(),
        expected_api_generations,
        identity_public_key: String::new(),
        resource_commitments: resources,
        expires_at: None,
    })
}

pub(super) async fn apply_deployment(
    store: &PostgresAuthorizationStore,
    identity: &Mutation,
    input: &AuthDeploymentApplyRequest,
    now: i64,
) -> Result<AuthDeploymentMutationResponse, AuthError> {
    store
        .mutate("rpc.deployments.apply", identity, input, now, |tx| {
            apply_deployment_in_tx(tx, store, identity, input, now)
        })
        .await
}

fn apply_deployment_in_tx<'a, 'tx>(
    tx: &'a mut PgTx<'tx>,
    store: &'a PostgresAuthorizationStore,
    identity: &'a Mutation,
    input: &'a AuthDeploymentApplyRequest,
    now: i64,
) -> std::pin::Pin<
    Box<
        dyn std::future::Future<Output = Result<AuthDeploymentMutationResponse, AuthError>>
            + Send
            + 'a,
    >,
> {
    Box::pin(async move {
        PostgresAuthorizationStore::require_administration(
            tx.conn(),
            &identity.actor,
            Administration::ManagePrincipals,
        )
        .await?;
        let deployment = requested_id(&input.deployment_id, DEPLOYMENT_KINDS)?;
        let current = read_deployment(tx.conn(), &deployment).await?;
        if current.state == AuthDeploymentState::Removed {
            return Err(AuthError::Invalid(format!(
                "deployment {deployment} is removed"
            )));
        }
        if current.revision != input.expected_revision {
            return Err(changed_since(
                &format!("deployment {deployment}"),
                input.expected_revision.0 .0,
            ));
        }
        let binding_json: Option<Value> = sqlx::query_scalar(
            "SELECT binding_json FROM trellis_platform.deployments \
                     WHERE deployment_id = $1",
        )
        .bind(&deployment)
        .fetch_one(tx.conn())
        .await?;
        let binding: DeploymentBinding = binding_json
            .map(serde_json::from_value)
            .transpose()?
            .unwrap_or_default();
        let resources = if binding.resource_commitments.is_null() {
            serde_json::json!({})
        } else {
            binding.resource_commitments.clone()
        };
        let evidence: trellis_idl::PackageEvidence =
            serde_json::from_value(serde_json::to_value(&input.package_evidence)?)?;
        super::service_updates::accept_participant_apis(
            tx,
            store,
            identity,
            &evidence,
            &current.participant_id,
            now,
        )
        .await?;
        let provisioning = deployment_input(
            tx.conn(),
            store.tenant_id(),
            &input.package_evidence,
            &current.participant_id,
            resources,
        )
        .await?;
        let unauthenticated_webhooks = {
            let graph = trellis_idl::compile_evidence(evidence)
                .map_err(|error| AuthError::Invalid(error.to_string()))?;
            let participant = graph
                .root_package()
                .participants()
                .values()
                .find(|participant| participant.identity().as_str() == current.participant_id)
                .ok_or_else(|| {
                    AuthError::NotFound(format!(
                        "the package has no participant {}",
                        current.participant_id
                    ))
                })?;
            super::service_updates::unauthenticated_webhooks(participant)
        };
        super::service_updates::require_webhooks_acknowledged(
            unauthenticated_webhooks,
            input.acknowledge_unauthenticated_webhooks,
        )?;
        let new_apis: Vec<String> = provisioning
            .expected_api_generations
            .keys()
            .filter(|api| {
                !binding
                    .provided_apis
                    .iter()
                    .any(|entry| entry.api_id == api.as_str())
            })
            .cloned()
            .collect();
        super::service_updates::require_sharing_acknowledged(
            super::service_updates::shared_apis_of(
                tx.conn(),
                store.tenant_id(),
                &deployment,
                new_apis,
            )
            .await?,
            input.acknowledge_shared_apis,
        )?;
        let install_fut: std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<String, AuthError>> + Send + '_>,
        > = Box::pin(
            PostgresAuthorizationStore::install_deployment_in_transaction(
                tx,
                store.tenant_id(),
                &identity.actor,
                &provisioning,
                Some(&deployment),
                &current.title,
                now,
            ),
        );
        install_fut.await?;
        // Processes retain their installed revision. Current policy projects and
        // fences their pinned authority; a newer deployment is not a revocation.
        super::revocation::enqueue_scope(
            tx,
            store.tenant_id(),
            &super::EnforcementScope::Deployment(deployment.clone()),
            now,
        )
        .await?;
        Ok(AuthDeploymentMutationResponse {
            deployment: read_deployment(tx.conn(), &deployment).await?,
            enforcement: None,
            extra: Default::default(),
        })
    })
}

/// Complete service provisioning through the same resource owner used at startup.
/// The original typed provisioning result remains replayable after broker failure;
/// retrying its request resumes non-destructive materialization before success.
pub(super) async fn provision_service_instance(
    store: &Arc<PostgresAuthorizationStore>,
    operational: &async_nats::Client,
    identity: &Mutation,
    input: &AuthInstanceProvisionRequest,
    now: i64,
) -> Result<AuthInstanceProvisionResponse, AuthError> {
    let response = provision_instance(store, identity, input, "service", now).await?;
    super::resources::prepare_for_instance(
        store,
        operational,
        &requested_id(&input.deployment_id, DEPLOYMENT_KINDS)?,
        now,
    )
    .await?;
    Ok(response)
}

pub(super) async fn change_deployment(
    store: &PostgresAuthorizationStore,
    identity: &Mutation,
    input: &AuthDeploymentMutationRequest,
    state: &str,
    now: i64,
) -> Result<AuthDeploymentMutationResponse, AuthError> {
    let purpose = match state {
        "active" => "rpc.deployments.active",
        "disabled" => "rpc.deployments.disabled",
        _ => "rpc.deployments.revoked",
    };
    let tenant_id = store.tenant_id().to_owned();
    let state_owned = state.to_owned();
    store
        .mutate(purpose, identity, input, now, |tx| {
            let tenant_id = tenant_id.clone();
            let identity = identity.clone();
            let input = input.clone();
            let state = state_owned.clone();
            Box::pin(async move {
                PostgresAuthorizationStore::require_administration(
                    tx.conn(),
                    &identity.actor,
                    Administration::ManagePrincipals,
                )
                .await?;
                let deployment = requested_id(&input.deployment_id, DEPLOYMENT_KINDS)?;
                let current = read_deployment(tx.conn(), &deployment).await?;
                if current.state == AuthDeploymentState::Removed {
                    return Err(AuthError::Invalid(format!(
                        "deployment {deployment} is removed"
                    )));
                }
                if current.revision != input.expected_revision {
                    return Err(changed_since(
                        &format!("deployment {deployment}"),
                        input.expected_revision.0 .0,
                    ));
                }
                sqlx::query(
                    "UPDATE trellis_platform.deployments \
                     SET state = $2, \
                         binding_revision = COALESCE(binding_revision, 0) + 1 \
                     WHERE deployment_id = $1",
                )
                .bind(&deployment)
                .bind(&state)
                .execute(tx.conn())
                .await?;
                tx.mark_webhooks_changed();
                if state == "active" && current.state == AuthDeploymentState::Disabled {
                    // Its instances could not connect while it was disabled, so
                    // each gets a full retirement period from now.
                    sqlx::query(
                        "UPDATE trellis_platform.deployments \
                         SET enabled_at = $2 \
                         WHERE deployment_id = $1",
                    )
                    .bind(&deployment)
                    .bind(now)
                    .execute(tx.conn())
                    .await?;
                }
                if state != "revoked" {
                    // Lifecycle changes retain the same materialization. Advance only
                    // evidence that was current before this transition, never stale state.
                    let current_rev =
                        i64::try_from(current.revision.0 .0).map_err(|_| AuthError::Unavailable)?;
                    sqlx::query(
                        "UPDATE trellis_platform.resources \
                         SET binding_revision = binding_revision + 1 \
                         WHERE owner_kind = 'deployment' \
                           AND owner_id = $1 \
                           AND state = 'ready' \
                           AND binding_revision = $2",
                    )
                    .bind(&deployment)
                    .bind(current_rev)
                    .execute(tx.conn())
                    .await?;
                }
                if state == "revoked" {
                    super::resources::detach_deployment_resources(
                        tx.conn(),
                        &deployment,
                        &Default::default(),
                        now,
                    )
                    .await?;
                    sqlx::query(
                        "UPDATE trellis_platform.deployments \
                         SET binding_json = jsonb_set( \
                             COALESCE(binding_json, '{}'::jsonb), \
                             '{resourceCommitments}', \
                             '{}'::jsonb, \
                             true \
                         ) \
                         WHERE deployment_id = $1",
                    )
                    .bind(&deployment)
                    .execute(tx.conn())
                    .await?;
                    // Removal is final, so the Operation storage Trellis made for
                    // the deployment goes once this commits; the effect is retried
                    // until it has, across restarts.
                    sqlx::query(
                        "DELETE FROM trellis_platform.resource_binding_evidence \
                         WHERE owner_kind = 'deployment' \
                           AND owner_id = $1 \
                           AND resource_kind = 'framework_operation'",
                    )
                    .bind(&deployment)
                    .execute(tx.conn())
                    .await?;
                    super::revocation::enqueue_effect(
                        tx,
                        &tenant_id,
                        "operation_storage_delete",
                        &serde_json::json!({ "deploymentId": deployment }),
                        None,
                        now,
                    )
                    .await?;
                    sqlx::query(
                        "INSERT INTO trellis_platform.identity_tombstones \
                             (identity_key_id, tenant_id, kind, outcome, recorded_at) \
                         SELECT identity_key_id, tenant_id, kind, 'removed', $2 \
                         FROM trellis_platform.instances \
                         WHERE deployment_id = $1 \
                           AND identity_key_id IS NOT NULL \
                           AND identity_state = 'active' \
                         ON CONFLICT (identity_key_id) DO NOTHING",
                    )
                    .bind(&deployment)
                    .bind(now)
                    .execute(tx.conn())
                    .await?;
                    sqlx::query(
                        "UPDATE trellis_platform.instances \
                         SET identity_state = 'revoked', identity_revoked_at = $2 \
                         WHERE deployment_id = $1 AND identity_state = 'active'",
                    )
                    .bind(&deployment)
                    .bind(now)
                    .execute(tx.conn())
                    .await?;
                }
                super::revocation::enqueue_scope(
                    tx,
                    &tenant_id,
                    &super::EnforcementScope::Deployment(deployment.clone()),
                    now,
                )
                .await?;
                if state == "active" {
                    super::deployments::announce_providers(tx, &deployment, now).await?;
                }
                Ok(AuthDeploymentMutationResponse {
                    deployment: read_deployment(tx.conn(), &deployment).await?,
                    enforcement: None,
                    extra: Default::default(),
                })
            })
        })
        .await
}

pub(super) async fn provision_instance(
    store: &PostgresAuthorizationStore,
    identity: &Mutation,
    input: &AuthInstanceProvisionRequest,
    kind: &str,
    now: i64,
) -> Result<AuthInstanceProvisionResponse, AuthError> {
    let purpose = match kind {
        "service" => "rpc.service.provision",
        _ => "rpc.device.provision",
    };
    let kind_owned = kind.to_owned();
    store
        .mutate(purpose, identity, input, now, |tx| {
            let identity = identity.clone();
            let input = input.clone();
            let kind = kind_owned.clone();
            Box::pin(async move {
                PostgresAuthorizationStore::require_administration(
                    tx.conn(),
                    &identity.actor,
                    Administration::ManagePrincipals,
                )
                .await?;
                let deployment = requested_id(&input.deployment_id, DEPLOYMENT_KINDS)?;
                let current = read_deployment(tx.conn(), &deployment).await?;
                if current.kind.as_str() != kind {
                    return Err(AuthError::Invalid("deployment kind mismatch".into()));
                }
                let public_key = input
                    .identity_public_key
                    .as_ref()
                    .ok_or_else(|| AuthError::Invalid("identity_public_key_required".into()))?;
                let provisioned = PostgresAuthorizationStore::provision_instance_in_transaction(
                    tx,
                    &deployment,
                    Some(public_key.as_ref()),
                    &input.title,
                    None,
                    now,
                )
                .await?;
                Ok(AuthInstanceProvisionResponse {
                    instance: read_instance(tx.conn(), &provisioned.instance_id).await?,
                    provisioning_secret: None,
                    extra: Default::default(),
                })
            })
        })
        .await
}

pub(super) async fn change_instance(
    store: &PostgresAuthorizationStore,
    identity: &Mutation,
    input: &AuthInstanceMutationRequest,
    kind: &str,
    state: &str,
    now: i64,
) -> Result<AuthInstanceMutationResponse, AuthError> {
    let purpose = match (kind, state) {
        ("service", "active") => "rpc.service.active",
        ("service", "disabled") => "rpc.service.disabled",
        ("service", _) => "rpc.service.revoked",
        (_, "active") => "rpc.device.active",
        (_, "disabled") => "rpc.device.disabled",
        (_, _) => "rpc.device.revoked",
    };
    let kind_owned = kind.to_owned();
    let state_owned = state.to_owned();
    store
        .mutate(purpose, identity, input, now, |tx| {
            let identity = identity.clone();
            let input = input.clone();
            let kind = kind_owned.clone();
            let state = state_owned.clone();
            Box::pin(async move {
                PostgresAuthorizationStore::require_administration(
                    tx.conn(),
                    &identity.actor,
                    Administration::ManagePrincipals,
                )
                .await?;
                let instance_id = requested_id(&input.instance_id, INSTANCE_KINDS)?;
                let instance = read_instance(tx.conn(), &instance_id).await?;
                if instance.principal.kind.as_str() != kind {
                    return Err(AuthError::NotFound(format!(
                        "no {kind} instance {instance_id}"
                    )));
                }
                let ended: Option<String> = sqlx::query_scalar(
                    "SELECT state FROM trellis_platform.instances \
                     WHERE instance_id = $1 AND state IN ('revoked', 'retired')",
                )
                .bind(&instance_id)
                .fetch_optional(tx.conn())
                .await?;
                if let Some(ended) = ended {
                    return Err(AuthError::Invalid(format!(
                        "{kind} instance {instance_id} is already {}",
                        if ended == "retired" {
                            "retired"
                        } else {
                            "removed"
                        }
                    )));
                }
                if instance.revision != input.expected_revision {
                    return Err(changed_since(
                        &format!("{kind} instance {instance_id}"),
                        input.expected_revision.0 .0,
                    ));
                }
                let deployment =
                    read_deployment(tx.conn(), &instance.deployment_id.to_string()).await?;
                if state == "active" {
                    if deployment.state != AuthDeploymentState::Enabled {
                        return Err(AuthError::Denied);
                    }
                    let current: bool = sqlx::query_scalar(
                        "SELECT COALESCE(i.installed_revision = d.binding_installed_revision, FALSE) \
                         FROM trellis_platform.instances i \
                         JOIN trellis_platform.deployments d USING (deployment_id) \
                         WHERE i.instance_id = $1",
                    )
                    .bind(&instance_id)
                    .fetch_one(tx.conn())
                    .await?;
                    if !current {
                        return Err(AuthError::Invalid(format!(
                            "{kind} instance {instance_id} is not on its deployment's current version, \
                            so it can't be turned on until it updates"
                        )));
                    }
                }
                let command = PolicyMutation::PrincipalState {
                    principal_id: instance.principal.principal_id.to_string(),
                    expected_revision: instance.principal.revision.0 .0,
                    state: state.clone(),
                };
                super::policy::apply_policy_in_transaction(tx, &identity, &command, now).await?;
                let expected_version =
                    i64::try_from(input.expected_revision.0 .0).map_err(|_| AuthError::Denied)?;
                let changed = sqlx::query(
                    "UPDATE trellis_platform.instances \
                     SET state = $2, \
                         device_state = CASE WHEN kind = 'device' THEN $2 ELSE device_state END, \
                         version = version + 1, \
                         updated_at = $3 \
                     WHERE instance_id = $1 \
                       AND version = $4 \
                       AND state NOT IN ('revoked', 'retired')",
                )
                .bind(&instance_id)
                .bind(&state)
                .bind(now)
                .bind(expected_version)
                .execute(tx.conn())
                .await?
                .rows_affected();
                if changed != 1 {
                    return Err(changed_since(
                        &format!("{kind} instance {instance_id}"),
                        input.expected_revision.0 .0,
                    ));
                }
                if state == "revoked" {
                    // A returning process is told it was removed, even after the
                    // instance's own rows are cleaned up.
                    super::instances::tombstone(tx.conn(), &instance_id, "removed", now).await?;
                    sqlx::query(
                        "UPDATE trellis_platform.instances \
                         SET identity_state = 'revoked', identity_revoked_at = $2 \
                         WHERE instance_id = $1 AND identity_state = 'active'",
                    )
                    .bind(&instance_id)
                    .bind(now)
                    .execute(tx.conn())
                    .await?;
                }
                if state == "active" {
                    super::deployments::announce_providers(
                        tx,
                        &instance.deployment_id.to_string(),
                        now,
                    )
                    .await?;
                }
                Ok(AuthInstanceMutationResponse {
                    instance: read_instance(tx.conn(), &instance_id).await?,
                    enforcement: None,
                    extra: Default::default(),
                })
            })
        })
        .await
}

pub(super) async fn read_instance(
    conn: &mut PgConnection,
    instance_id: &str,
) -> Result<AuthProvisionedInstance, AuthError> {
    #[expect(clippy::type_complexity)]
    let row: Option<(
        String,
        String,
        i64,
        Option<String>,
        String,
        String,
        bool,
        Option<String>,
        Option<String>,
        Option<i64>,
        Option<i64>,
        Option<String>,
    )> = sqlx::query_as(
        "SELECT i.deployment_id, i.principal_id, i.version, i.identity_public_key, \
                i.title, i.state, \
                COALESCE(i.installed_revision = d.binding_installed_revision, TRUE), \
                i.enrollment_secret_id, e.title, i.last_seen_at, i.retired_at, i.retired_reason \
         FROM trellis_platform.instances i \
         LEFT JOIN trellis_platform.deployments d ON d.deployment_id = i.deployment_id \
         LEFT JOIN trellis_platform.enrollment_secrets e ON e.secret_id = i.enrollment_secret_id \
         WHERE i.instance_id = $1",
    )
    .bind(instance_id)
    .fetch_optional(&mut *conn)
    .await?;
    let (
        deployment,
        principal,
        revision,
        key,
        title,
        instance_state,
        up_to_date,
        secret,
        secret_title,
        last_seen,
        retired_at,
        retired_reason,
    ) = row.ok_or_else(|| AuthError::NotFound(format!("no instance {instance_id}")))?;
    let revision = u64::try_from(revision).map_err(|_| AuthError::Unavailable)?;
    let (kind, state, created_at, version): (String, String, i64, i64) = sqlx::query_as(
        "SELECT kind, state, created_at, version \
         FROM trellis_platform.principals \
         WHERE principal_id = $1",
    )
    .bind(&principal)
    .fetch_one(&mut *conn)
    .await?;
    let version = u64::try_from(version).map_err(|_| AuthError::Unavailable)?;
    let participant_digest: Option<String> = sqlx::query_scalar(
        "SELECT p.participant_digest \
         FROM trellis_platform.instances i \
         JOIN trellis_platform.deployments d USING (deployment_id) \
         JOIN trellis_platform.installed_participants p \
           ON p.tenant_id = d.tenant_id \
          AND p.participant_id = d.participant_id \
          AND p.revision = i.installed_revision \
         WHERE i.instance_id = $1",
    )
    .bind(instance_id)
    .fetch_optional(&mut *conn)
    .await?;
    // A logical connection keeps its runtime ID across authorization renewals,
    // so it began when the first session of a still admitted runtime was issued.
    let connected_at: Option<i64> = sqlx::query_scalar(
        "SELECT min(s.issued_at) \
         FROM trellis_platform.authorization_sessions s \
         WHERE s.principal_id = $1 \
           AND s.runtime_id IN ( \
               SELECT c.runtime_id \
               FROM trellis_platform.authorization_sessions c \
               JOIN trellis_platform.attachments a USING (authorization_session_id) \
               WHERE c.principal_id = $1 AND c.state = 'active' AND a.state = 'admitted' \
           )",
    )
    .bind(&principal)
    .fetch_one(&mut *conn)
    .await?;
    Ok(AuthProvisionedInstance {
        instance_id: instance_id.parse().map_err(|_| AuthError::Unavailable)?,
        deployment_id: deployment.parse().map_err(|_| AuthError::Unavailable)?,
        identity_public_key: key.map(Into::into),
        revision: AuthRevision(revision.into()),
        state: match instance_state.as_str() {
            "active" => AuthInstanceState::Active,
            "revoked" => AuthInstanceState::Removed,
            "retired" => AuthInstanceState::Retired,
            _ => AuthInstanceState::Disabled,
        },
        origin: AuthInstanceOrigin {
            kind: if secret.is_some() {
                AuthInstanceOriginKind::Enrolled
            } else {
                AuthInstanceOriginKind::Provisioned
            },
            secret_id: secret
                .map(|secret| secret.parse().map_err(|_| AuthError::Unavailable))
                .transpose()?,
            secret_title: secret_title.map(Into::into),
            extra: Default::default(),
        },
        last_seen_at: last_seen.map(timestamp).transpose()?,
        retired_at: retired_at.map(timestamp).transpose()?,
        retired_reason: retired_reason
            .map(|reason| serde_json::from_value(reason.into()))
            .transpose()?,
        up_to_date,
        participant_digest: participant_digest.map(Into::into),
        connected_at: connected_at.map(timestamp).transpose()?,
        waiting: None,
        principal: AuthPrincipal {
            principal_id: principal.parse().map_err(|_| AuthError::Unavailable)?,
            title,
            kind: serde_json::from_value(kind.into())?,
            enabled: state == "active",
            created_at: timestamp(created_at)?,
            revision: AuthRevision(version.into()),
            extra: Default::default(),
        },
        extra: Default::default(),
    })
}

pub(super) async fn review_api(
    store: &PostgresAuthorizationStore,
    actor: &str,
    input: &AuthApiReviewRequest,
    now: i64,
) -> Result<AuthApiReviewResponse, AuthError> {
    let evidence: trellis_idl::PackageEvidence =
        serde_json::from_value(serde_json::to_value(&input.package_evidence)?)?;
    let store_for_tx = store.clone();
    let actor = actor.to_owned();
    let api_id = input.api_id.to_string();
    store
        .transaction("rpc_apis_review", |tx| {
            let store = store_for_tx.clone();
            let actor = actor.clone();
            let api_id = api_id.clone();
            let evidence = evidence.clone();
            Box::pin(async move {
                PostgresAuthorizationStore::require_administration(
                    tx.conn(),
                    &actor,
                    Administration::AcceptApis,
                )
                .await?;
                let review = store
                    .review_api_in_transaction(tx.conn(), evidence, &api_id, now)
                    .await?;
                let graph = trellis_idl::compile_evidence(review.proposed.clone())
                    .map_err(|error| AuthError::Invalid(error.to_string()))?;
                let candidate = super::catalog::resolve_api(&graph, &review.api_id)?;
                let mut capability_changes = Vec::new();
                for name in review
                    .removed_capabilities
                    .iter()
                    .chain(&review.consent_changes)
                    .filter(|id| trellis_idl::role_member_name(id).is_none())
                {
                    let previous: Option<(i64, i64)> = sqlx::query_as(
                        "SELECT identity_generation, consent_revision \
                         FROM trellis_platform.capability_identities \
                         WHERE (tenant_id = $1 OR tenant_id = $2) \
                           AND capability_id = $3 \
                           AND state = 'active' \
                         ORDER BY (tenant_id = $1) DESC \
                         LIMIT 1",
                    )
                    .bind(store.tenant_id())
                    .bind(SYSTEM_TENANT_ID)
                    .bind(name)
                    .fetch_optional(tx.conn())
                    .await?;
                    let previous = previous
                        .map(|(g, c)| {
                            Ok::<_, AuthError>((
                                u64::try_from(g).map_err(|_| AuthError::Unavailable)?,
                                u64::try_from(c).map_err(|_| AuthError::Unavailable)?,
                            ))
                        })
                        .transpose()?;
                    capability_changes.push(AuthCapabilityChange {
                        capability_id: name.clone().into(),
                        description: if review.removed_capabilities.contains(name) {
                            "Removed"
                        } else {
                            "Grants changed; users approve again"
                        }
                        .into(),
                        previous_identity_generation: previous
                            .map(|value| AuthRevision(value.0.into())),
                        previous_consent_revision: previous
                            .map(|value| AuthRevision(value.1.into())),
                        proposed_consent_revision: previous
                            .filter(|_| !review.removed_capabilities.contains(name))
                            .map(|value| AuthRevision((value.1 + 1).into())),
                        extra: Default::default(),
                    });
                }
                // Changed actions include removed actions: resolve against both definitions.
                let previous: Option<String> = sqlx::query_scalar(
                    "SELECT definition_json FROM trellis_platform.accepted_apis \
                     WHERE (tenant_id = $1 OR tenant_id = $2) AND api_id = $3 \
                     ORDER BY (tenant_id = $1) DESC \
                     LIMIT 1",
                )
                .bind(store.tenant_id())
                .bind(SYSTEM_TENANT_ID)
                .bind(&review.api_id)
                .fetch_optional(tx.conn())
                .await?;
                let previous = previous
                    .map(|value| decode(&value))
                    .transpose()?
                    .map(trellis_idl::compile_evidence)
                    .transpose()
                    .map_err(|error| AuthError::Invalid(error.to_string()))?;
                let mut action_changes = Vec::new();
                for key in &review.changed_actions {
                    let identity = candidate
                        .definition()
                        .actions()
                        .keys()
                        .find(|action| format!("{:?}:{}", action.kind, action.name) == *key)
                        .cloned()
                        .or_else(|| {
                            previous
                                .as_ref()
                                .and_then(|graph| {
                                    super::catalog::resolve_api(graph, &review.api_id).ok()
                                })
                                .and_then(|api| {
                                    api.definition()
                                        .actions()
                                        .keys()
                                        .find(|action| {
                                            format!("{:?}:{}", action.kind, action.name) == *key
                                        })
                                        .cloned()
                                })
                        })
                        .ok_or(AuthError::Unavailable)?;
                    let direction = match identity.kind {
                        trellis_idl::ActionKind::Rpc => trellis_idl::InteractionDirection::Call,
                        trellis_idl::ActionKind::Operation => {
                            trellis_idl::InteractionDirection::Invoke
                        }
                        trellis_idl::ActionKind::Event | trellis_idl::ActionKind::Broadcast => {
                            trellis_idl::InteractionDirection::Publish
                        }
                        trellis_idl::ActionKind::Live => {
                            trellis_idl::InteractionDirection::Subscribe
                        }
                    };
                    for action in super::catalog::action_identity(&trellis_idl::ActionSelection {
                        action: identity.clone(),
                        direction,
                    }) {
                        action_changes.push(serde_json::from_value(serde_json::to_value(action)?)?);
                    }
                }
                Ok(AuthApiReviewResponse {
                    review: AuthApiReview {
                        review_id: review
                            .review_id
                            .parse()
                            .map_err(|_| AuthError::Unavailable)?,
                        api_id: review.api_id.into(),
                        canonical_digest: review.definition_digest.into(),
                        compatible: review.compatible,
                        breakage: review.breaking_changes,
                        capability_changes,
                        action_changes,
                        affected_role_ids: review
                            .affected_roles
                            .keys()
                            .map(|value| value.parse().map_err(|_| AuthError::Unavailable))
                            .collect::<Result<_, _>>()?,
                        affected_deployment_ids: review
                            .affected_providers
                            .iter()
                            .map(|value| value.parse().map_err(|_| AuthError::Unavailable))
                            .collect::<Result<_, _>>()?,
                        current_generation: (review.expected_generation != 0)
                            .then(|| AuthRevision(review.expected_generation.into())),
                        current_accepted_revision: (review.expected_revision != 0)
                            .then(|| AuthRevision(review.expected_revision.into())),
                        expires_at: timestamp(now.saturating_add(900))?,
                        extra: Default::default(),
                    },
                    extra: Default::default(),
                })
            })
        })
        .await
}

pub(super) async fn accept_api(
    store: &PostgresAuthorizationStore,
    identity: &Mutation,
    input: &AuthApiAcceptRequest,
    now: i64,
) -> Result<AuthApiAcceptResponse, AuthError> {
    let store_for_tx = store.clone();
    store
        .mutate("rpc.apis.accept", identity, input, now, |tx| {
            let store = store_for_tx.clone();
            let identity = identity.clone();
            let input = input.clone();
            Box::pin(async move {
                let acceptance = reviewed_acceptance(
                    tx.conn(),
                    ApiAcceptance {
                        review_id: requested_id(&input.review_id, &[IdKind::Review])?,
                        reviewed_digest: input.canonical_digest.to_string(),
                        force: false,
                        acknowledge_breakage: false,
                        confirm_consent_meanings: false,
                        materially_changed: vec![],
                        policy_edits: vec![],
                    },
                    input.expected_generation.0,
                    input.expected_accepted_revision.0,
                    &input.role_edits,
                    &input.mapping_edits,
                    now,
                )
                .await?;
                PostgresAuthorizationStore::require_acceptance(tx.conn(), &identity.actor, false)
                    .await?;
                let snapshot = store
                    .accept_api_in_transaction(tx, &identity, &acceptance, now)
                    .await?;
                Ok(AuthApiAcceptResponse {
                    api: accepted_api(tx.conn(), store.tenant_id(), &snapshot.api_id).await?,
                    enforcement: None,
                    extra: Default::default(),
                })
            })
        })
        .await
}

pub(super) async fn force_replace_api(
    store: &PostgresAuthorizationStore,
    identity: &Mutation,
    input: &AuthApiForceReplaceRequest,
    now: i64,
) -> Result<AuthApiAcceptResponse, AuthError> {
    let store_for_tx = store.clone();
    store
        .mutate("rpc.apis.forceReplace", identity, input, now, |tx| {
            let store = store_for_tx.clone();
            let identity = identity.clone();
            let input = input.clone();
            Box::pin(async move {
                let acceptance = reviewed_acceptance(
                    tx.conn(),
                    ApiAcceptance {
                        review_id: requested_id(&input.review_id, &[IdKind::Review])?,
                        reviewed_digest: input.canonical_digest.to_string(),
                        force: true,
                        acknowledge_breakage: input.acknowledge_breakage,
                        confirm_consent_meanings: input.acknowledge_consent_impact,
                        materially_changed: vec![],
                        policy_edits: vec![],
                    },
                    input.expected_generation.0 .0,
                    input.expected_accepted_revision.0 .0,
                    &input.role_edits,
                    &input.mapping_edits,
                    now,
                )
                .await?;
                PostgresAuthorizationStore::require_acceptance(tx.conn(), &identity.actor, true)
                    .await?;
                let snapshot = store
                    .accept_api_in_transaction(tx, &identity, &acceptance, now)
                    .await?;
                Ok(AuthApiAcceptResponse {
                    api: accepted_api(tx.conn(), store.tenant_id(), &snapshot.api_id).await?,
                    enforcement: None,
                    extra: Default::default(),
                })
            })
        })
        .await
}

async fn reviewed_acceptance(
    conn: &mut PgConnection,
    mut acceptance: ApiAcceptance,
    generation: u64,
    revision: u64,
    roles: &[AuthReviewedRoleEdit],
    mappings: &[AuthReviewedMappingEdit],
    now: i64,
) -> Result<ApiAcceptance, AuthError> {
    let review: Option<Value> = sqlx::query_scalar(
        "SELECT review_json FROM trellis_platform.api_reviews \
         WHERE review_id = $1 AND expires_at > $2 AND consumed_at IS NULL",
    )
    .bind(&acceptance.review_id)
    .bind(now)
    .fetch_optional(&mut *conn)
    .await?;
    let review = review.ok_or_else(|| {
        AuthError::Invalid(format!(
            "API review {} has expired or was already used; review the API again",
            acceptance.review_id
        ))
    })?;
    let review: ApiReview = serde_json::from_value(review)?;
    if (generation, revision) != (review.expected_generation, review.expected_revision) {
        return Err(AuthError::Conflict(format!(
            "API {} changed since it was reviewed; review it again",
            review.api_id
        )));
    }
    let mut edits = Vec::new();
    for edit in roles {
        let role = super::rpc_policy::read_role(&mut *conn, &edit.role_id.to_string()).await?;
        edits.push(PolicyMutation::RolePut {
            role_id: edit.role_id.to_string(),
            expected_revision: edit.expected_revision.0 .0,
            title: role.title,
            description: role.description,
            capabilities: edit
                .capability_ids
                .iter()
                .map(ToString::to_string)
                .collect(),
        });
    }
    for edit in mappings {
        let mapping_id = edit.mapping_id.to_string();
        match edit.role_ids.as_slice() {
            [] => edits.push(PolicyMutation::OidcMappingDelete {
                mapping_id,
                expected_revision: edit.expected_revision.0 .0,
            }),
            roles => {
                let providers: Vec<(String, Value)> = sqlx::query_as(
                    "SELECT provider_id, role_mappings_json \
                     FROM trellis_platform.oidc_providers",
                )
                .fetch_all(&mut *conn)
                .await?;
                let mut found = None;
                for (provider_id, mappings_json) in providers {
                    let stored: Vec<StoredOidcRoleMapping> = serde_json::from_value(mappings_json)?;
                    if let Some(mapping) = stored.into_iter().find(|m| m.mapping_id == mapping_id) {
                        found = Some((provider_id, mapping.claim_name, mapping.claim_value));
                        break;
                    }
                }
                let (provider_id, claim_name, claim_value) = found.ok_or_else(|| {
                    AuthError::NotFound(format!("no OIDC role mapping {mapping_id}"))
                })?;
                edits.push(PolicyMutation::OidcMappingPut {
                    mapping_id,
                    provider_id,
                    claim_name,
                    claim_value,
                    role_ids: roles.iter().map(ToString::to_string).collect(),
                    expected_revision: edit.expected_revision.0 .0,
                });
            }
        }
    }
    if acceptance.force {
        acceptance.materially_changed = review.consent_changes;
    }
    acceptance.policy_edits = edits;
    Ok(acceptance)
}

/// One API's definition in a compiled accepted package.
fn defined_api<'a>(
    graph: &'a trellis_idl::PackageGraph,
    api_id: &str,
) -> Result<
    (
        &'a trellis_idl::SemanticPackage,
        &'a trellis_idl::ApiDefinition,
    ),
    AuthError,
> {
    graph
        .packages()
        .values()
        .find_map(|package| {
            package
                .apis()
                .values()
                .find(|api| api.identity().as_str() == api_id)
                .map(|api| (package, api))
        })
        .ok_or_else(|| AuthError::NotFound(format!("no API {api_id} in the package")))
}

pub(super) async fn accepted_api(
    conn: &mut PgConnection,
    tenant_id: &str,
    api_id: &str,
) -> Result<AuthAcceptedApi, AuthError> {
    let row: Option<(i64, i64, String, i64, String, String)> = sqlx::query_as(
        "SELECT generation, accepted_revision, definition_digest, accepted_at, \
                definition_json, tenant_id \
         FROM trellis_platform.accepted_apis \
         WHERE (tenant_id = $1 OR tenant_id = $2) AND api_id = $3 \
         ORDER BY (tenant_id = $1) DESC \
         LIMIT 1",
    )
    .bind(tenant_id)
    .bind(SYSTEM_TENANT_ID)
    .bind(api_id)
    .fetch_optional(&mut *conn)
    .await?;
    let (generation, revision, digest, accepted_at, evidence, owner_tenant_id) =
        row.ok_or_else(|| AuthError::NotFound(format!("no accepted API {api_id}")))?;
    let generation = u64::try_from(generation).map_err(|_| AuthError::Unavailable)?;
    let revision = u64::try_from(revision).map_err(|_| AuthError::Unavailable)?;
    let graph =
        trellis_idl::compile_evidence(decode(&evidence)?).map_err(|_| AuthError::Unavailable)?;
    let (_, definition) = defined_api(&graph, api_id)?;
    let cap_ids: Vec<String> = sqlx::query_scalar(
        "SELECT capability_id FROM trellis_platform.capability_identities \
         WHERE tenant_id = $1 AND api_id = $2 AND state = 'active' \
         ORDER BY capability_id",
    )
    .bind(&owner_tenant_id)
    .bind(api_id)
    .fetch_all(&mut *conn)
    .await?;
    let mut capabilities = Vec::with_capacity(cap_ids.len());
    for id in cap_ids {
        if trellis_idl::role_member_name(&id).is_some() {
            continue;
        }
        capabilities.push(
            super::rpc_policy::read_capability(&mut *conn, &id, Some(&owner_tenant_id)).await?,
        );
    }
    Ok(AuthAcceptedApi {
        api_id: api_id.to_owned().into(),
        title: definition.documentation().title.clone(),
        description: definition.documentation().description.clone(),
        version: definition.version().map(ToString::to_string),
        generation: AuthRevision(generation.into()),
        accepted_revision: AuthRevision(revision.into()),
        canonical_digest: digest.into(),
        accepted_at: timestamp(accepted_at)?,
        capabilities,
        tenant_id: Some(owner_tenant_id.into()),
        extra: Default::default(),
    })
}

pub(super) async fn read_api(
    conn: &mut PgConnection,
    tenant_id: &str,
    input: &AuthApiGetRequest,
) -> Result<AuthApiGetResponse, AuthError> {
    let evidence: Option<String> = sqlx::query_scalar(
        "SELECT definition_json FROM trellis_platform.accepted_apis \
         WHERE (tenant_id = $1 OR tenant_id = $2) AND api_id = $3 \
         ORDER BY (tenant_id = $1) DESC \
         LIMIT 1",
    )
    .bind(tenant_id)
    .bind(SYSTEM_TENANT_ID)
    .bind(input.api_id.as_ref())
    .fetch_optional(&mut *conn)
    .await?;
    let evidence =
        evidence.ok_or_else(|| AuthError::NotFound(format!("no accepted API {}", input.api_id)))?;
    let evidence: trellis_idl::PackageEvidence = decode(&evidence)?;
    let graph = trellis_idl::compile_evidence(evidence).map_err(|_| AuthError::Unavailable)?;
    let canonical_idl = trellis_idl::canonical_package(
        &graph,
        graph.root(),
        trellis_idl::CanonicalMode::Presentation,
    )
    .map_err(|_| AuthError::Unavailable)?;
    let (package, api) = defined_api(&graph, input.api_id.as_ref())?;
    let schema = |ty: &trellis_idl::TypeRef| {
        trellis_idl::described_json_schema(&graph, ty).map_err(|_| AuthError::Unavailable)
    };
    let mut actions = Vec::new();
    for (id, action) in api.actions() {
        let kind = match id.kind {
            trellis_idl::ActionKind::Rpc => "rpc",
            trellis_idl::ActionKind::Operation => "operation",
            trellis_idl::ActionKind::Event | trellis_idl::ActionKind::Broadcast => "event",
            trellis_idl::ActionKind::Live => "live",
        };
        let errors = |names: &std::collections::BTreeSet<String>| {
            names
                .iter()
                .map(|name| {
                    Ok(AuthApiActionError {
                        name: name.clone(),
                        payload: api.errors()[name].as_ref().map(schema).transpose()?,
                        extra: Default::default(),
                    })
                })
                .collect::<Result<Vec<_>, AuthError>>()
        };
        let mut entry = AuthApiAction {
            kind: serde_json::from_value(serde_json::json!(kind))?,
            name: id.name.clone(),
            description: package
                .doc(&format!("api.{}.{kind}.{}", api.name(), id.name))
                .map(str::to_owned),
            input: None,
            output: None,
            payload: None,
            progress: None,
            update: None,
            signals: Default::default(),
            errors: Vec::new(),
            params: Vec::new(),
            paginated: false,
            upload: false,
            stream: false,
            download: false,
            extra: Default::default(),
        };
        match action {
            trellis_idl::ActionDefinition::Rpc {
                input,
                output,
                errors: names,
                download,
                pagination,
            } => {
                entry.input = Some(schema(input)?);
                entry.output = Some(schema(output)?);
                entry.errors = errors(names)?;
                entry.download = *download;
                entry.paginated = pagination.is_some();
            }
            trellis_idl::ActionDefinition::Operation {
                input,
                output,
                progress,
                update,
                errors: names,
                signals,
                upload,
                stream,
            } => {
                entry.input = Some(schema(input)?);
                entry.output = Some(schema(output)?);
                entry.progress = progress.as_ref().map(schema).transpose()?;
                entry.update = update.as_ref().map(schema).transpose()?;
                entry.signals = signals
                    .iter()
                    .map(|(name, ty)| Ok((name.clone(), schema(ty)?)))
                    .collect::<Result<_, AuthError>>()?;
                entry.errors = errors(names)?;
                entry.upload = *upload;
                entry.stream = *stream;
            }
            trellis_idl::ActionDefinition::Broadcast { payload } => {
                entry.payload = Some(schema(payload)?);
            }
            trellis_idl::ActionDefinition::Event {
                payload,
                parameters,
            } => {
                entry.payload = Some(schema(payload)?);
                entry.params = parameters.iter().map(|path| path.join(".")).collect();
            }
            trellis_idl::ActionDefinition::Live { input, event, .. } => {
                entry.input = Some(schema(input)?);
                entry.payload = Some(schema(event)?);
            }
        }
        actions.push(entry);
    }
    Ok(AuthApiGetResponse {
        api: accepted_api(&mut *conn, tenant_id, &input.api_id).await?,
        actions,
        canonical_idl,
        extra: Default::default(),
    })
}

pub(super) async fn read_apis(
    conn: &mut PgConnection,
    tenant_id: &str,
    input: &AuthPageRequest,
) -> Result<AuthApisListResponse, AuthError> {
    let (cursor, limit) = page_bounds(input.page.as_ref())?;
    // A search matches what people read, the title and description, as well
    // as the id; both live in the accepted definition, so match here.
    let term = input
        .search
        .as_ref()
        .map(|value| value.as_ref().trim().to_lowercase())
        .filter(|term| !term.is_empty());
    let ids: Vec<String> = sqlx::query_scalar(
        "SELECT DISTINCT api_id FROM trellis_platform.accepted_apis \
         WHERE tenant_id IN ($1, $2) AND api_id > $3 \
         ORDER BY api_id",
    )
    .bind(tenant_id)
    .bind(SYSTEM_TENANT_ID)
    .bind(cursor)
    .fetch_all(&mut *conn)
    .await?;
    let (mut items, mut next_cursor) = (Vec::new(), None);
    for id in ids {
        let api = accepted_api(&mut *conn, tenant_id, &id).await?;
        if term.as_ref().is_some_and(|term| {
            !format!("{} {} {}", api.title, api.description, api.api_id)
                .to_lowercase()
                .contains(term.as_str())
        }) {
            continue;
        }
        if items.len() == limit {
            next_cursor = items
                .last()
                .map(|last: &AuthAcceptedApi| last.api_id.to_string());
            break;
        }
        items.push(api);
    }
    Ok(CursorPage {
        items,
        page: CursorPageInfo { next_cursor },
    })
}

fn page_bounds(page: Option<&CursorQuery>) -> Result<(&str, usize), AuthError> {
    let limit = page.and_then(|page| page.limit).unwrap_or(50);
    if !(1..=200).contains(&limit) {
        return Err(AuthError::Invalid("invalid page limit".into()));
    }
    Ok((
        page.and_then(|page| page.cursor.as_deref()).unwrap_or(""),
        limit as usize,
    ))
}

async fn read_deployment_get(
    conn: &mut PgConnection,
    _tenant_id: &str,
    input: &AuthDeploymentGetRequest,
) -> Result<AuthDeploymentGetResponse, AuthError> {
    Ok(AuthDeploymentGetResponse {
        deployment: read_deployment(conn, &requested_id(&input.deployment_id, DEPLOYMENT_KINDS)?)
            .await?,
        extra: Default::default(),
    })
}

pub(super) async fn read_deployment(
    conn: &mut PgConnection,
    deployment_id: &str,
) -> Result<AuthDeployment, AuthError> {
    #[expect(clippy::type_complexity)]
    let row: Option<(
        String,
        String,
        String,
        Option<i64>,
        Option<String>,
        Option<Value>,
        String,
        Option<i64>,
        String,
    )> = sqlx::query_as(
        "SELECT participant_id, participant_kind, state, binding_revision, \
                implementation_digest, binding_json, title, imported_at, tenant_id \
         FROM trellis_platform.deployments \
         WHERE deployment_id = $1",
    )
    .bind(deployment_id)
    .fetch_optional(&mut *conn)
    .await?;
    let (participant, kind, state, revision, digest, binding_json, title, imported_at, tenant_id) =
        row.ok_or_else(|| AuthError::NotFound(format!("no deployment {deployment_id}")))?;
    let revision =
        revision.ok_or_else(|| AuthError::NotFound(format!("no deployment {deployment_id}")))?;
    let revision = u64::try_from(revision).map_err(|_| AuthError::Unavailable)?;
    let digest = digest.ok_or(AuthError::Unavailable)?;
    let binding: DeploymentBinding = binding_json
        .map(serde_json::from_value)
        .transpose()?
        .unwrap_or_default();
    let ids: Vec<_> = binding
        .required_capabilities
        .iter()
        .chain(&binding.optional_capabilities)
        .collect();
    let mut roles = Vec::with_capacity(ids.len());
    if !ids.is_empty() {
        let rows: Vec<(String, String, String)> = sqlx::query_as(
            "SELECT DISTINCT ON (capability_id) capability_id, title, description
             FROM trellis_platform.capability_identities
             WHERE tenant_id IN ('system', $1) AND capability_id = ANY($2) AND state = 'active'
             ORDER BY capability_id, (tenant_id = 'system') DESC",
        )
        .bind(&tenant_id)
        .bind(&ids)
        .fetch_all(&mut *conn)
        .await?;
        for id in ids {
            let info = rows.iter().find(|(key, _, _)| key == id);
            roles.push(AuthParticipantRole {
                role_id: id.clone().into(),
                title: info
                    .map(|row| row.1.clone())
                    .unwrap_or_else(|| "Withdrawn role".into()),
                description: info.map(|row| row.2.clone()).unwrap_or_default(),
                required: binding.required_capabilities.contains(id),
                available: Some(info.is_some()),
                extra: Default::default(),
            });
        }
    }
    Ok(AuthDeployment {
        roles: Some(roles),
        deployment_id: deployment_id.parse().map_err(|_| AuthError::Unavailable)?,
        title,
        participant_id: participant,
        kind: serde_json::from_value(kind.into())?,
        state: match state.as_str() {
            "active" => AuthDeploymentState::Enabled,
            "disabled" => AuthDeploymentState::Disabled,
            "revoked" => AuthDeploymentState::Removed,
            _ => return Err(AuthError::Unavailable),
        },
        revision: AuthRevision(revision.into()),
        implementation_digest: digest.into(),
        selection: AuthCapabilitySelection {
            required_capabilities: binding
                .required_capabilities
                .into_iter()
                .map(Into::into)
                .collect(),
            optional_capabilities: binding
                .optional_capabilities
                .into_iter()
                .map(Into::into)
                .collect(),
            extra: Default::default(),
        },
        imported_at: imported_at.map(timestamp).transpose()?,
        tenant_id: Some(tenant_id.into()),
        extra: Default::default(),
    })
}

pub(super) async fn read_deployments(
    conn: &mut PgConnection,
    tenant_id: &str,
    input: &AuthPageRequest,
) -> Result<CursorPage<AuthDeployment>, AuthError> {
    let (cursor, limit) = page_bounds(input.page.as_ref())?;
    let ids: Vec<String> = sqlx::query_scalar(
        "SELECT deployment_id \
         FROM trellis_platform.deployments \
         WHERE (tenant_id = $1 OR ($1 = 'default' AND tenant_id = 'system')) \
           AND deployment_id > $2 \
           AND ($3::TEXT IS NULL \
             OR strpos(lower(participant_id), lower($3)) > 0 \
             OR strpos(lower(title), lower($3)) > 0) \
         ORDER BY deployment_id \
         LIMIT $4",
    )
    .bind(tenant_id)
    .bind(cursor)
    .bind(input.search.as_deref())
    .bind((limit + 1) as i64)
    .fetch_all(&mut *conn)
    .await?;
    let next_cursor = (ids.len() > limit).then(|| ids[limit - 1].clone());
    let mut items = Vec::with_capacity(ids.len().min(limit));
    for id in ids.into_iter().take(limit) {
        items.push(read_deployment(&mut *conn, &id).await?);
    }
    Ok(CursorPage {
        items,
        page: CursorPageInfo { next_cursor },
    })
}

pub(super) async fn read_instances(
    conn: &mut PgConnection,
    tenant_id: &str,
    input: &AuthInstancesListRequest,
    kind: &str,
) -> Result<AuthInstancesListResponse, AuthError> {
    let (cursor, limit) = page_bounds(input.page.as_ref())?;
    let deployment_filter = input
        .deployment_id
        .as_ref()
        .map(|id| requested_id(id, DEPLOYMENT_KINDS))
        .transpose()?;
    let rows: Vec<String> = sqlx::query_scalar(
        "SELECT i.instance_id \
         FROM trellis_platform.instances i \
         JOIN trellis_platform.deployments d USING (deployment_id) \
         WHERE (i.tenant_id = $1 OR ($1 = 'default' AND i.tenant_id = 'system')) \
           AND i.instance_id > $2 \
           AND ($3::TEXT IS NULL OR i.deployment_id = $3) \
           AND d.participant_kind = $4 \
         ORDER BY i.instance_id \
         LIMIT $5",
    )
    .bind(tenant_id)
    .bind(cursor)
    .bind(deployment_filter.as_deref())
    .bind(kind)
    .bind((limit + 1) as i64)
    .fetch_all(&mut *conn)
    .await?;
    let next_cursor = (rows.len() > limit).then(|| rows[limit - 1].clone());
    let mut items = Vec::with_capacity(rows.len().min(limit));
    for instance in rows.into_iter().take(limit) {
        items.push(read_instance(&mut *conn, &instance).await?);
    }
    Ok(CursorPage {
        items,
        page: CursorPageInfo { next_cursor },
    })
}

/// What a connected instance waits for: its build's update to be approved, or
/// required settings its installed build has no value for.
pub(super) async fn waiting(
    conn: &mut PgConnection,
    storage: &super::OAuthStorage,
    instance: &AuthProvisionedInstance,
) -> Result<Option<AuthInstanceWaiting>, AuthError> {
    let instance_id = instance.instance_id.to_string();
    let deployment = instance.deployment_id.to_string();
    let update: Option<String> = sqlx::query_scalar(
        "SELECT update_id FROM trellis_platform.service_updates \
         WHERE instance_id = $1 AND state = 'pending' \
         ORDER BY update_id DESC \
         LIMIT 1",
    )
    .bind(&instance_id)
    .fetch_optional(&mut *conn)
    .await?;
    let origin = storage.authority.settings.console_origin.as_ref();
    let (missing, settings_url) =
        super::config::missing_settings(&mut *conn, storage, &instance_id).await?;
    if update.is_none() && missing.is_empty() {
        return Ok(None);
    }
    Ok(Some(AuthInstanceWaiting {
        update: update
            .map(|update| {
                Ok::<_, AuthError>(AuthInstanceWaitingUpdate {
                    update_id: update.parse().map_err(|_| AuthError::Unavailable)?,
                    review_url: origin.map(|origin| {
                        format!("{origin}/console/admin/services/{deployment}?update={update}")
                    }),
                    extra: Default::default(),
                })
            })
            .transpose()?,
        missing_settings: missing.into_iter().map(Into::into).collect(),
        settings_url,
        extra: Default::default(),
    }))
}

#[cfg(test)]
#[path = "rpc_deployments_tests.rs"]
mod tests;
