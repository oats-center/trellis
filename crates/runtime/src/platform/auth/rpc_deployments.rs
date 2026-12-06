//! Typed catalog and provisioning reads over the authoritative SQLite aggregates.

use super::sqlite::{changed_since, timestamp};
use super::Administration;
use crate::platform::auth::blocking;
use crate::platform::auth::rpc::{requested_id, DEPLOYMENT_KINDS, INSTANCE_KINDS};
use std::sync::Arc;
use trellis_rs::generated::TrellisError;
use trellis_rs::service::{DeclaredRpcError, ServerError};
use trellis_runtime_apis::apis::trellis_auth_v1::errors::ValidationError as AuthValidationError;

use crate::platform::auth::sqlite::Connection;
use rusqlite::{params, OptionalExtension};
use trellis_rs::generated::ParticipantDescriptor;
use trellis_runtime_apis::{
    __types::{trellis::*, CursorPage, CursorPageInfo, CursorQuery},
    apis::trellis_auth_v1::Provider,
};

use super::{
    catalog::{ApiAcceptance, ApiReview},
    rpc::{caller, mutation, requested_tenant, resolve_operator_tenant, rpc_error},
    AuthError, Mutation, PolicyMutation, SqliteAuthorizationStore,
};

/// Register supported catalog operations and deployment/instance projections.
pub(crate) fn register_deployment_rpc<P: ParticipantDescriptor>(
    provider: &mut Provider<'_, P>,
    store: Arc<SqliteAuthorizationStore>,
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
                    blocking(move || {
                        let req_tid = ($tid_fn)(&input);
                        let target = resolve_operator_tenant(
                            &store,
                            &oauth,
                            &operational,
                            &actor,
                            req_tid.as_deref(),
                            Administration::$privilege,
                        )?;
                        target.run_sync(|target_store| {
                            target_store.transaction(|connection| ($operation)(connection, &input))
                        })
                    })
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
        |connection: &Connection, input: &AuthDeploymentGetRequest| {
            Ok(AuthDeploymentGetResponse {
                deployment: read_deployment(
                    connection,
                    &requested_id(&input.deployment_id, DEPLOYMENT_KINDS)?,
                )?,
                extra: Default::default(),
            })
        }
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
                blocking(move || {
                    let req_tid = requested_tenant(None, &input.extra);
                    let target = resolve_operator_tenant(
                        &root_store,
                        &engine,
                        &root_nats,
                        &actor,
                        req_tid,
                        Administration::ManagePrincipals,
                    )?;
                    let storage = target
                        .cell
                        .as_ref()
                        .map(|c| c.oauth.server.store())
                        .unwrap_or_else(|| engine.server.store());
                    target.run_sync(|target_store| {
                        target_store.transaction(|connection| {
                            let mut page = read_instances(connection, &input, kind)?;
                            for item in &mut page.items {
                                if item.connected_at.is_some() {
                                    item.waiting = waiting(connection, storage, item)?;
                                }
                            }
                            Ok(page)
                        })
                    })
                })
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
            blocking(move || {
                let req_tid = requested_tenant(None, &input.extra);
                let target = resolve_operator_tenant(
                    &store,
                    &oauth,
                    &operational,
                    &actor,
                    req_tid,
                    Administration::ManagePrincipals,
                )?;
                // Compiling happens outside the transaction; it only reads.
                let held = target.run_sync(|target_store| {
                    target_store.transaction(super::packages::held_evidence)
                })?;
                super::packages::resolve(held, &input)
            })
            .await
            .map_err(rpc_error)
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
            blocking(move || {
                let req_tid = requested_tenant(None, &input.extra);
                let target = resolve_operator_tenant(
                    &store,
                    &oauth,
                    &operational,
                    &actor,
                    req_tid,
                    Administration::AcceptApis,
                )?;
                target.run_sync(|target_store| {
                    review_api(target_store, &actor, &input, crate::clock::unix_now())
                })
            })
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
                    blocking(move || {
                        let req_tid = requested_tenant(None, &input.extra);
                        let target = resolve_operator_tenant(
                            &store,
                            &oauth,
                            &operational,
                            &identity.actor,
                            req_tid,
                            Administration::$privilege,
                        )?;
                        target.run_sync(|target_store| {
                            $operation(target_store, &identity, &input, crate::clock::unix_now())
                        })
                    })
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
                    blocking(move || {
                        let req_tid = ($tid_fn)(&input);
                        let target = resolve_operator_tenant(
                            &store,
                            &oauth,
                            &operational,
                            &identity.actor,
                            req_tid.as_deref(),
                            Administration::ManagePrincipals,
                        )?;
                        target.run_sync(|target_store| {
                            ($operation)(target_store, &identity, &input, crate::clock::unix_now())
                        })
                    })
                    .await
                    .map_err(|error| match error {
                        AuthError::Invalid(ref code) if code == "identity_public_key_required" => {
                            ServerError::DeclaredRpc(DeclaredRpcError::new(
                                <AuthValidationError as TrellisError>::TYPE,
                                "Identity public key required",
                                [(
                                    "code",
                                    serde_json::Value::String(
                                        "identity_public_key_required".into(),
                                    ),
                                )],
                            ))
                        }
                        error => rpc_error(error),
                    })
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
            let actor = identity.actor.clone();
            let req_tid = requested_tenant(None, &input.extra).map(str::to_owned);
            let target = blocking(move || {
                resolve_operator_tenant(
                    &store,
                    &oauth,
                    &operational,
                    &actor,
                    req_tid.as_deref(),
                    Administration::ManagePrincipals,
                )
            })
            .await
            .map_err(rpc_error)?;
            let delegated = target.cell.is_some().then(|| {
                (
                    target.actor.clone(),
                    target.capability.clone(),
                    target.is_system_admin,
                )
            });
            provision_service_instance_inner(
                &target.store,
                &target.nats,
                &identity,
                &input,
                crate::clock::unix_now(),
                delegated,
            )
            .await
            .map_err(|error| match error {
                AuthError::Invalid(ref code) if code == "identity_public_key_required" => {
                    ServerError::DeclaredRpc(DeclaredRpcError::new(
                        <AuthValidationError as TrellisError>::TYPE,
                        "Identity public key required",
                        [(
                            "code",
                            serde_json::Value::String("identity_public_key_required".into()),
                        )],
                    ))
                }
                error => rpc_error(error),
            })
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
            let req_tid = requested_tenant(None, &input.extra).map(str::to_owned);
            let (target_store, target_nats, response) = blocking(move || {
                let target = resolve_operator_tenant(
                    &store,
                    &oauth,
                    &operational,
                    &identity.actor,
                    req_tid.as_deref(),
                    Administration::ManagePrincipals,
                )?;
                let storage = target
                    .cell
                    .as_ref()
                    .map(|c| c.oauth.server.store())
                    .unwrap_or_else(|| oauth.server.store());
                let resp = target.run_sync(|_| {
                    super::oauth::enrollment::provision(storage, &identity, &input, now)
                })?;
                Ok::<_, AuthError>((target.store, target.nats, resp))
            })
            .await
            .map_err(|error| match error {
                AuthError::Invalid(ref code) if code == "identity_public_key_required" => {
                    ServerError::DeclaredRpc(DeclaredRpcError::new(
                        <AuthValidationError as TrellisError>::TYPE,
                        "Identity public key required",
                        [(
                            "code",
                            serde_json::Value::String("identity_public_key_required".into()),
                        )],
                    ))
                }
                error => rpc_error(error),
            })?;
            if active {
                super::resources::prepare_for_instance(
                    &target_store,
                    &target_nats,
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

pub(super) fn create_deployment(
    store: &SqliteAuthorizationStore,
    identity: &Mutation,
    input: &AuthDeploymentCreateRequest,
    now: i64,
) -> Result<AuthDeploymentMutationResponse, AuthError> {
    store.mutate(
        identity,
        "rpc.deployments.create",
        input,
        now,
        |connection| {
            SqliteAuthorizationStore::require_administration(
                connection,
                &identity.actor,
                Administration::ManagePrincipals,
            )?;
            super::service_updates::accept_participant_apis(
                connection,
                store,
                identity,
                &serde_json::from_value(serde_json::to_value(&input.package_evidence)?)?,
                &input.participant_id,
                now,
            )?;
            let provisioning = deployment_input(
                connection,
                &input.package_evidence,
                &input.participant_id,
                serde_json::json!({}),
            )?;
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
            super::service_updates::require_sharing_acknowledged(
                super::service_updates::shared_apis_of(
                    connection,
                    "",
                    provisioning.expected_api_generations.keys().cloned(),
                )?,
                input.acknowledge_shared_apis,
            )?;
            super::service_updates::require_webhooks_acknowledged(
                super::service_updates::unauthenticated_webhooks(participant),
                input.acknowledge_unauthenticated_webhooks,
            )?;
            let deployment = SqliteAuthorizationStore::install_deployment_in_transaction(
                connection,
                &identity.actor,
                &provisioning,
                None,
                &input.title,
                now,
            )?;
            Ok(AuthDeploymentMutationResponse {
                deployment: read_deployment(connection, &deployment)?,
                enforcement: None,
                extra: Default::default(),
            })
        },
    )
}

pub(super) fn deployment_input(
    connection: &Connection,
    evidence: &AuthPackageEvidence,
    participant: &str,
    resources: serde_json::Value,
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
        let generation = connection
            .query_row(
                "SELECT generation FROM auth_accepted_apis WHERE api_id=?1",
                [api.as_str()],
                |row| row.get(0),
            )
            .optional()?
            .ok_or_else(|| {
                AuthError::Invalid(format!(
                    "API {api} is not accepted; review and accept it before deploying"
                ))
            })?;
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

pub(super) fn apply_deployment(
    store: &SqliteAuthorizationStore,
    identity: &Mutation,
    input: &AuthDeploymentApplyRequest,
    now: i64,
) -> Result<AuthDeploymentMutationResponse, AuthError> {
    store.mutate(
        identity,
        "rpc.deployments.apply",
        input,
        now,
        |connection| {
            SqliteAuthorizationStore::require_administration(
                connection,
                &identity.actor,
                Administration::ManagePrincipals,
            )?;
            let deployment = requested_id(&input.deployment_id, DEPLOYMENT_KINDS)?;
            let current = read_deployment(connection, &deployment)?;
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
            let resources: String = connection.query_row(
                "SELECT resource_commitments_json \
                FROM auth_deployment_bindings \
                WHERE deployment_id=?1",
                [&deployment],
                |row| row.get(0),
            )?;
            super::service_updates::accept_participant_apis(
                connection,
                store,
                identity,
                &serde_json::from_value(serde_json::to_value(&input.package_evidence)?)?,
                &current.participant_id,
                now,
            )?;
            let provisioning = deployment_input(
                connection,
                &input.package_evidence,
                &current.participant_id,
                serde_json::from_str(&resources)?,
            )?;
            let graph = trellis_idl::compile_evidence(serde_json::from_value(
                serde_json::to_value(&input.package_evidence)?,
            )?)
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
            super::service_updates::require_webhooks_acknowledged(
                super::service_updates::unauthenticated_webhooks(participant),
                input.acknowledge_unauthenticated_webhooks,
            )?;
            let provided: String = connection.query_row(
                "SELECT provided_apis_json FROM auth_deployment_bindings WHERE deployment_id=?1",
                [&deployment],
                |row| row.get(0),
            )?;
            let provided: Vec<serde_json::Value> = serde_json::from_str(&provided)?;
            super::service_updates::require_sharing_acknowledged(
                super::service_updates::shared_apis_of(
                    connection,
                    &deployment,
                    provisioning
                        .expected_api_generations
                        .keys()
                        .filter(|api| {
                            !provided
                                .iter()
                                .any(|entry| entry["api_id"].as_str() == Some(api.as_str()))
                        })
                        .cloned(),
                )?,
                input.acknowledge_shared_apis,
            )?;
            SqliteAuthorizationStore::install_deployment_in_transaction(
                connection,
                &identity.actor,
                &provisioning,
                Some(&deployment),
                &current.title,
                now,
            )?;
            // Processes retain their installed revision. Current policy projects and
            // fences their pinned authority; a newer deployment is not a revocation.
            SqliteAuthorizationStore::policy_changed(
                connection,
                &super::EnforcementScope::Deployment(deployment.clone()),
                now,
            )?;
            Ok(AuthDeploymentMutationResponse {
                deployment: read_deployment(connection, &deployment)?,
                enforcement: None,
                extra: Default::default(),
            })
        },
    )
}

/// Complete service provisioning through the same resource owner used at startup.
/// The original typed provisioning result remains replayable after broker failure;
/// retrying its request resumes non-destructive materialization before success.
#[allow(dead_code)]
pub(super) async fn provision_service_instance(
    store: &Arc<SqliteAuthorizationStore>,
    operational: &async_nats::Client,
    identity: &Mutation,
    input: &AuthInstanceProvisionRequest,
    now: i64,
) -> Result<AuthInstanceProvisionResponse, AuthError> {
    provision_service_instance_inner(store, operational, identity, input, now, None).await
}

async fn provision_service_instance_inner(
    store: &Arc<SqliteAuthorizationStore>,
    operational: &async_nats::Client,
    identity: &Mutation,
    input: &AuthInstanceProvisionRequest,
    now: i64,
    delegated: Option<(String, String, bool)>,
) -> Result<AuthInstanceProvisionResponse, AuthError> {
    let saved_store = store.clone();
    let saved_identity = identity.clone();
    let saved_input = input.clone();
    let response = blocking(move || {
        if let Some((a, cap, sys)) = delegated {
            super::administration::with_delegated_tenant_auth(&a, &cap, sys, || {
                provision_instance(&saved_store, &saved_identity, &saved_input, "service", now)
            })
        } else {
            provision_instance(&saved_store, &saved_identity, &saved_input, "service", now)
        }
    })
    .await?;
    super::resources::prepare_for_instance(
        store,
        operational,
        &requested_id(&input.deployment_id, DEPLOYMENT_KINDS)?,
        now,
    )
    .await?;
    Ok(response)
}

pub(super) fn change_deployment(
    store: &SqliteAuthorizationStore,
    identity: &Mutation,
    input: &AuthDeploymentMutationRequest,
    state: &str,
    now: i64,
) -> Result<AuthDeploymentMutationResponse, AuthError> {
    store.mutate(
        identity,
        &format!("rpc.deployments.{state}"),
        input,
        now,
        |connection| {
            SqliteAuthorizationStore::require_administration(
                connection,
                &identity.actor,
                Administration::ManagePrincipals,
            )?;
            let deployment = requested_id(&input.deployment_id, DEPLOYMENT_KINDS)?;
            let current = read_deployment(connection, &deployment)?;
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
            connection.execute(
                "UPDATE auth_deployments SET state=?2 WHERE deployment_id=?1",
                params![deployment, state],
            )?;
            if state == "active" && current.state == AuthDeploymentState::Disabled {
                // Its instances could not connect while it was disabled, so
                // each gets a full retirement period from now.
                connection.execute(
                    "UPDATE auth_deployments SET enabled_at=?2 WHERE deployment_id=?1",
                    params![deployment, now],
                )?;
            }
            connection.execute(
                "UPDATE auth_deployment_bindings SET revision=revision+1 WHERE deployment_id=?1",
                [&deployment],
            )?;
            if state != "revoked" {
                // Lifecycle changes retain the same materialization. Advance only
                // evidence that was current before this transition, never stale state.
                connection.execute(
                    "UPDATE auth_resources \
                    SET binding_revision=binding_revision+1 \
                    WHERE owner_kind='deployment' \
                    AND owner_id=?1 AND state='ready' \
                    AND binding_revision=?2",
                    params![deployment, current.revision.0 .0],
                )?;
            }
            if state == "revoked" {
                super::resources::detach_deployment_resources(
                    connection,
                    &deployment,
                    &Default::default(),
                    now,
                )?;
                connection.execute(
                    "UPDATE auth_deployment_bindings \
                    SET resource_commitments_json='{}' \
                    WHERE deployment_id=?1",
                    [&deployment],
                )?;
                // Removal is final, so the Operation storage Trellis made for
                // the deployment goes once this commits; the effect is retried
                // until it has, across restarts.
                connection.execute(
                    "DELETE FROM auth_resource_binding_evidence \
                    WHERE owner_kind='deployment' AND owner_id=?1 \
                    AND resource_kind='framework_operation'",
                    [&deployment],
                )?;
                super::revocation::enqueue_effect(
                    connection,
                    "operation_storage_delete",
                    &serde_json::json!({ "deploymentId": deployment }),
                    None,
                    now,
                )?;
                connection.execute(
                    "INSERT OR IGNORE INTO auth_identity_tombstones(identity_key_id,kind,\
                    outcome,recorded_at) SELECT identity_key_id,kind,'removed',?2 \
                    FROM auth_provisioned_identities WHERE deployment_id=?1 AND state='active'",
                    params![deployment, now],
                )?;
                connection.execute(
                    "UPDATE auth_provisioned_identities \
                    SET state='revoked',revoked_at=?2 \
                    WHERE deployment_id=?1 \
                    AND state='active'",
                    params![deployment, now],
                )?;
            }
            SqliteAuthorizationStore::policy_changed(
                connection,
                &super::EnforcementScope::Deployment(deployment.clone()),
                now,
            )?;
            if state == "active" {
                super::deployments::announce_providers(connection, &deployment, now)?;
            }
            Ok(AuthDeploymentMutationResponse {
                deployment: read_deployment(connection, &deployment)?,
                enforcement: None,
                extra: Default::default(),
            })
        },
    )
}

pub(super) fn provision_instance(
    store: &SqliteAuthorizationStore,
    identity: &Mutation,
    input: &AuthInstanceProvisionRequest,
    kind: &str,
    now: i64,
) -> Result<AuthInstanceProvisionResponse, AuthError> {
    store.mutate(
        identity,
        &format!("rpc.{kind}.provision"),
        input,
        now,
        |connection| {
            SqliteAuthorizationStore::require_administration(
                connection,
                &identity.actor,
                Administration::ManagePrincipals,
            )?;
            let deployment = requested_id(&input.deployment_id, DEPLOYMENT_KINDS)?;
            let current = read_deployment(connection, &deployment)?;
            if current.kind.as_str() != kind {
                return Err(AuthError::Invalid("deployment kind mismatch".into()));
            }
            let public_key = input
                .identity_public_key
                .as_ref()
                .ok_or_else(|| AuthError::Invalid("identity_public_key_required".into()))?;
            let provisioned = SqliteAuthorizationStore::provision_instance_in_transaction(
                connection,
                &deployment,
                Some(public_key.as_ref()),
                &input.title,
                None,
                now,
            )?;
            Ok(AuthInstanceProvisionResponse {
                instance: read_instance(connection, &provisioned.instance_id)?,
                provisioning_secret: None,
                extra: Default::default(),
            })
        },
    )
}

pub(super) fn change_instance(
    store: &SqliteAuthorizationStore,
    identity: &Mutation,
    input: &AuthInstanceMutationRequest,
    kind: &str,
    state: &str,
    now: i64,
) -> Result<AuthInstanceMutationResponse, AuthError> {
    store.mutate(
        identity,
        &format!("rpc.{kind}.{state}"),
        input,
        now,
        |connection| {
            SqliteAuthorizationStore::require_administration(
                connection,
                &identity.actor,
                Administration::ManagePrincipals,
            )?;
            let instance_id = requested_id(&input.instance_id, INSTANCE_KINDS)?;
            let instance = read_instance(connection, &instance_id)?;
            if instance.principal.kind.as_str() != kind {
                return Err(AuthError::NotFound(format!(
                    "no {kind} instance {instance_id}"
                )));
            }
            let ended: Option<String> = connection
                .query_row(
                    "SELECT state FROM auth_instances \
                    WHERE instance_id=?1 AND state IN ('revoked','retired')",
                    [&instance_id],
                    |row| row.get(0),
                )
                .optional()?;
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
            let deployment = read_deployment(connection, &instance.deployment_id.to_string())?;
            if state == "active" {
                if deployment.state != AuthDeploymentState::Enabled {
                    return Err(AuthError::Denied);
                }
                let current: bool = connection.query_row(
                    "SELECT i.installed_revision=b.installed_revision \
                    FROM auth_instances i \
                    JOIN auth_deployment_bindings b USING(deployment_id) \
                    WHERE instance_id=?1",
                    [&instance_id],
                    |row| row.get(0),
                )?;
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
                state: state.into(),
            };
            super::policy::apply_policy_in_transaction(connection, identity, &command, now)?;
            if connection.execute(
                "UPDATE auth_instances \
                SET state=?2,version=version+1,updated_at=?3 \
                WHERE instance_id=?1 \
                AND version=?4 AND state NOT IN ('revoked','retired')",
                params![instance_id, state, now, input.expected_revision.0 .0],
            )? != 1
            {
                return Err(changed_since(
                    &format!("{kind} instance {instance_id}"),
                    input.expected_revision.0 .0,
                ));
            }
            if state == "revoked" {
                // A returning process is told it was removed, even after the
                // instance's own rows are cleaned up.
                super::instances::tombstone(connection, &instance_id, "removed", now)?;
                connection.execute(
                    "UPDATE auth_provisioned_identities \
                    SET state='revoked',revoked_at=?2 \
                    WHERE instance_id=?1 \
                    AND state='active'",
                    params![instance_id, now],
                )?;
            }
            if kind == "device" {
                connection.execute(
                    "UPDATE auth_devices \
                    SET state=?2,updated_at=?3,version=version+1 \
                    WHERE principal_id=?1",
                    params![instance.principal.principal_id.to_string(), state, now],
                )?;
            }
            if state == "active" {
                super::deployments::announce_providers(
                    connection,
                    &instance.deployment_id.to_string(),
                    now,
                )?;
            }
            Ok(AuthInstanceMutationResponse {
                instance: read_instance(connection, &instance_id)?,
                enforcement: None,
                extra: Default::default(),
            })
        },
    )
}

pub(super) fn read_instance(
    connection: &Connection,
    instance_id: &str,
) -> Result<AuthProvisionedInstance, AuthError> {
    let (deployment, principal, revision, key, title, instance_state, up_to_date): (
        String,
        String,
        u64,
        Option<String>,
        String,
        String,
        bool,
    ) = connection
        .query_row(
            "SELECT i.deployment_id,i.principal_id,i.version,p.identity_public_key,\
            i.title,i.state,coalesce(i.installed_revision=b.installed_revision,1) \
            FROM auth_instances i \
            LEFT JOIN auth_provisioned_identities p USING(instance_id) \
            LEFT JOIN auth_deployment_bindings b ON b.deployment_id=i.deployment_id \
            WHERE i.instance_id=?1",
            [instance_id],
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
        .ok_or_else(|| AuthError::NotFound(format!("no instance {instance_id}")))?;
    let (kind, state, created_at, version): (String, String, i64, u64) = connection.query_row(
        "SELECT kind,state,created_at,version FROM auth_principals WHERE principal_id=?1",
        [&principal],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
    )?;
    let participant_digest: Option<String> = connection
        .query_row(
            "SELECT p.participant_digest FROM auth_instances i \
            JOIN auth_deployments d USING(deployment_id) \
            JOIN auth_installed_participants p \
            ON p.participant_id=d.participant_id AND p.revision=i.installed_revision \
            WHERE i.instance_id=?1",
            [instance_id],
            |row| row.get(0),
        )
        .optional()?;
    // enrolling secret and its title, last seen, retired at, retired reason
    type Lifecycle = (
        Option<String>,
        Option<String>,
        Option<i64>,
        Option<i64>,
        Option<String>,
    );
    let (secret, secret_title, last_seen, retired_at, retired_reason): Lifecycle = connection
        .query_row(
            "SELECT i.enrollment_secret_id,e.title,i.last_seen_at,i.retired_at,i.retired_reason \
        FROM auth_instances i \
        LEFT JOIN auth_enrollment_secrets e ON e.secret_id=i.enrollment_secret_id \
        WHERE i.instance_id=?1",
            [instance_id],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                ))
            },
        )?;
    // A logical connection keeps its runtime ID across authorization renewals,
    // so it began when the first session of a still admitted runtime was issued.
    let connected_at: Option<i64> = connection.query_row(
        "SELECT min(s.issued_at) FROM auth_authorization_sessions s \
        WHERE s.principal_id=?1 AND s.runtime_id IN (\
        SELECT c.runtime_id FROM auth_authorization_sessions c \
        JOIN auth_attachments a USING(authorization_session_id) \
        WHERE c.principal_id=?1 AND c.state='active' AND a.state='admitted')",
        [&principal],
        |row| row.get(0),
    )?;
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

pub(super) fn review_api(
    store: &SqliteAuthorizationStore,
    actor: &str,
    input: &AuthApiReviewRequest,
    now: i64,
) -> Result<AuthApiReviewResponse, AuthError> {
    let evidence = serde_json::from_value(serde_json::to_value(&input.package_evidence)?)?;
    store.transaction(|connection| {
        SqliteAuthorizationStore::require_administration(
            connection,
            actor,
            Administration::AcceptApis,
        )?;
        let review = store.review_api_in_transaction(connection, evidence, &input.api_id, now)?;
        let graph = trellis_idl::compile_evidence(review.proposed.clone())
            .map_err(|error| AuthError::Invalid(error.to_string()))?;
        let candidate = super::catalog::resolve_api(&graph, &review.api_id)?;
        let mut capability_changes = Vec::new();
        for name in review
            .removed_capabilities
            .iter()
            .chain(&review.consent_changes)
        {
            let previous: Option<(u64, u64)> = connection
                .query_row(
                    "SELECT identity_generation,consent_revision \
                    FROM auth_capability_identities \
                    WHERE capability_id=?1 \
                    AND state='active'",
                    [name],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .optional()?;
            capability_changes.push(AuthCapabilityChange {
                capability_id: name.clone().into(),
                description: if review.removed_capabilities.contains(name) {
                    "Removed"
                } else {
                    "Grants changed; users approve again"
                }
                .into(),
                previous_identity_generation: previous.map(|value| AuthRevision(value.0.into())),
                previous_consent_revision: previous.map(|value| AuthRevision(value.1.into())),
                proposed_consent_revision: previous
                    .filter(|_| !review.removed_capabilities.contains(name))
                    .map(|value| AuthRevision((value.1 + 1).into())),
                extra: Default::default(),
            });
        }
        // Changed actions include removed actions: resolve against both definitions.
        let previous: Option<String> = connection
            .query_row(
                "SELECT definition_json FROM auth_accepted_apis WHERE api_id=?1",
                [&review.api_id],
                |row| row.get(0),
            )
            .optional()?;
        let previous = previous
            .map(|value| super::sqlite::decode(&value))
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
                        .and_then(|graph| super::catalog::resolve_api(graph, &review.api_id).ok())
                        .and_then(|api| {
                            api.definition()
                                .actions()
                                .keys()
                                .find(|action| format!("{:?}:{}", action.kind, action.name) == *key)
                                .cloned()
                        })
                })
                .ok_or(AuthError::Unavailable)?;
            let direction = match identity.kind {
                trellis_idl::ActionKind::Rpc => trellis_idl::InteractionDirection::Call,
                trellis_idl::ActionKind::Operation => trellis_idl::InteractionDirection::Invoke,
                trellis_idl::ActionKind::Event => trellis_idl::InteractionDirection::Publish,
                trellis_idl::ActionKind::Live => trellis_idl::InteractionDirection::Subscribe,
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
}

pub(super) fn accept_api(
    store: &SqliteAuthorizationStore,
    identity: &Mutation,
    input: &AuthApiAcceptRequest,
    now: i64,
) -> Result<AuthApiAcceptResponse, AuthError> {
    store.mutate(identity, "rpc.apis.accept", input, now, |connection| {
        let acceptance = reviewed_acceptance(
            connection,
            ApiAcceptance {
                review_id: requested_id(
                    &input.review_id,
                    &[trellis_protocol::model::IdKind::Review],
                )?,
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
        )?;
        SqliteAuthorizationStore::require_acceptance(connection, &identity.actor, false)?;
        let snapshot = store.accept_api_in_transaction(connection, identity, &acceptance, now)?;
        Ok(AuthApiAcceptResponse {
            api: accepted_api(connection, &snapshot.api_id)?,
            enforcement: None,
            extra: Default::default(),
        })
    })
}

pub(super) fn force_replace_api(
    store: &SqliteAuthorizationStore,
    identity: &Mutation,
    input: &AuthApiForceReplaceRequest,
    now: i64,
) -> Result<AuthApiAcceptResponse, AuthError> {
    store.mutate(
        identity,
        "rpc.apis.forceReplace",
        input,
        now,
        |connection| {
            let acceptance = reviewed_acceptance(
                connection,
                ApiAcceptance {
                    review_id: requested_id(
                        &input.review_id,
                        &[trellis_protocol::model::IdKind::Review],
                    )?,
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
            )?;
            SqliteAuthorizationStore::require_acceptance(connection, &identity.actor, true)?;
            let snapshot =
                store.accept_api_in_transaction(connection, identity, &acceptance, now)?;
            Ok(AuthApiAcceptResponse {
                api: accepted_api(connection, &snapshot.api_id)?,
                enforcement: None,
                extra: Default::default(),
            })
        },
    )
}

fn reviewed_acceptance(
    connection: &Connection,
    mut acceptance: ApiAcceptance,
    generation: u64,
    revision: u64,
    roles: &[AuthReviewedRoleEdit],
    mappings: &[AuthReviewedMappingEdit],
    now: i64,
) -> Result<ApiAcceptance, AuthError> {
    let review: String = connection
        .query_row(
            "SELECT review_json FROM auth_api_reviews \
            WHERE review_id=?1 AND expires_at>?2 \
            AND consumed_at IS NULL",
            params![acceptance.review_id, now],
            |row| row.get(0),
        )
        .optional()?
        .ok_or_else(|| {
            AuthError::Invalid(format!(
                "API review {} has expired or was already used; review the API again",
                acceptance.review_id
            ))
        })?;
    let review: ApiReview = super::sqlite::decode(&review)?;
    if (generation, revision) != (review.expected_generation, review.expected_revision) {
        return Err(AuthError::Conflict(format!(
            "API {} changed since it was reviewed; review it again",
            review.api_id
        )));
    }
    let mut edits = Vec::new();
    for edit in roles {
        let role = super::rpc_policy::read_role(connection, &edit.role_id.to_string())?;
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
                let (provider_id, claim_name, claim_value) = connection
                    .query_row(
                        "SELECT provider_id,claim_name,claim_value \
                        FROM auth_oidc_role_mappings \
                        WHERE mapping_id=?1",
                        [&mapping_id],
                        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                    )
                    .optional()?
                    .ok_or_else(|| {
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

pub(super) fn accepted_api(
    connection: &Connection,
    api_id: &str,
) -> Result<AuthAcceptedApi, AuthError> {
    let (generation, revision, digest, accepted_at, evidence, tenant_id): (
        u64,
        u64,
        String,
        i64,
        String,
        String,
    ) = connection
        .query_row(
            "SELECT generation,accepted_revision,definition_digest,accepted_at,definition_json,\
            tenant_id \
            FROM auth_accepted_apis \
            WHERE api_id=?1",
            [api_id],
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
        .ok_or_else(|| AuthError::NotFound(format!("no accepted API {api_id}")))?;
    let graph = trellis_idl::compile_evidence(super::sqlite::decode(&evidence)?)
        .map_err(|_| AuthError::Unavailable)?;
    let (_, definition) = defined_api(&graph, api_id)?;
    let capabilities = connection
        .prepare(
            "SELECT capability_id FROM auth_capability_identities \
            WHERE api_id=?1 AND state='active' ORDER BY capability_id",
        )?
        .query_map([api_id], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?
        .iter()
        .map(|id| super::rpc_policy::read_capability(connection, id))
        .collect::<Result<_, AuthError>>()?;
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
        tenant_id: Some(tenant_id.into()),
        extra: Default::default(),
    })
}

pub(super) fn read_api(
    connection: &Connection,
    input: &AuthApiGetRequest,
) -> Result<AuthApiGetResponse, AuthError> {
    let evidence: String = connection
        .query_row(
            "SELECT definition_json FROM auth_accepted_apis WHERE api_id=?1",
            [input.api_id.as_ref()],
            |row| row.get(0),
        )
        .optional()?
        .ok_or_else(|| AuthError::NotFound(format!("no accepted API {}", input.api_id)))?;
    let evidence: trellis_idl::PackageEvidence = super::sqlite::decode(&evidence)?;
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
            trellis_idl::ActionKind::Event => "event",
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
            trellis_idl::ActionDefinition::Event {
                payload,
                parameters,
            } => {
                entry.payload = Some(schema(payload)?);
                entry.params = parameters.iter().map(|path| path.join(".")).collect();
            }
            trellis_idl::ActionDefinition::Live { input, event } => {
                entry.input = Some(schema(input)?);
                entry.payload = Some(schema(event)?);
            }
        }
        actions.push(entry);
    }
    Ok(AuthApiGetResponse {
        api: accepted_api(connection, &input.api_id)?,
        actions,
        canonical_idl,
        extra: Default::default(),
    })
}

pub(super) fn read_apis(
    connection: &Connection,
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
    let mut statement = connection
        .prepare("SELECT api_id FROM auth_accepted_apis WHERE api_id>?1 ORDER BY api_id")?;
    let ids = statement.query_map([cursor], |row| row.get::<_, String>(0))?;
    let (mut items, mut next_cursor) = (Vec::new(), None);
    for id in ids {
        let api = accepted_api(connection, &id?)?;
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

pub(super) fn read_deployment(
    connection: &Connection,
    deployment_id: &str,
) -> Result<AuthDeployment, AuthError> {
    let (
        participant,
        kind,
        state,
        revision,
        digest,
        required,
        optional,
        title,
        imported_at,
        tenant_id,
    ): (
        String,
        String,
        String,
        u64,
        String,
        String,
        String,
        String,
        Option<i64>,
        String,
    ) = connection
        .query_row(
            "SELECT d.participant_id,d.participant_kind,d.state,b.revision,\
            b.implementation_digest,b.required_capabilities_json,\
            b.optional_capabilities_json,d.title,d.imported_at,d.tenant_id \
            FROM auth_deployments d \
            JOIN auth_deployment_bindings b USING(deployment_id) \
            WHERE deployment_id=?1",
            [deployment_id],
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
        .ok_or_else(|| AuthError::NotFound(format!("no deployment {deployment_id}")))?;
    Ok(AuthDeployment {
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
            required_capabilities: serde_json::from_str(&required)?,
            optional_capabilities: serde_json::from_str(&optional)?,
            extra: Default::default(),
        },
        imported_at: imported_at.map(timestamp).transpose()?,
        tenant_id: Some(tenant_id.into()),
        extra: Default::default(),
    })
}

pub(super) fn read_deployments(
    connection: &Connection,
    input: &AuthPageRequest,
) -> Result<CursorPage<AuthDeployment>, AuthError> {
    let (cursor, limit) = page_bounds(input.page.as_ref())?;
    let mut statement = connection.prepare(
        "SELECT deployment_id \
        FROM auth_deployments \
        WHERE deployment_id>?1 \
        AND (?2 IS NULL OR instr(lower(participant_id),lower(?2))>0 \
        OR instr(lower(title),lower(?2))>0) \
        ORDER BY deployment_id \
        LIMIT ?3",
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
            .map(|id| read_deployment(connection, id))
            .collect::<Result<_, _>>()?,
        page: CursorPageInfo { next_cursor },
    })
}

pub(super) fn read_instances(
    connection: &Connection,
    input: &AuthInstancesListRequest,
    kind: &str,
) -> Result<AuthInstancesListResponse, AuthError> {
    let (cursor, limit) = page_bounds(input.page.as_ref())?;
    let mut statement = connection.prepare(
        "SELECT i.instance_id \
        FROM auth_instances i \
        JOIN auth_deployments d USING(deployment_id) \
        WHERE i.instance_id>?1 \
        AND (?2 IS NULL OR i.deployment_id=?2) \
        AND d.participant_kind=?3 \
        ORDER BY i.instance_id \
        LIMIT ?4",
    )?;
    let mut rows = statement
        .query_map(
            params![
                cursor,
                input
                    .deployment_id
                    .as_ref()
                    .map(|id| requested_id(id, DEPLOYMENT_KINDS))
                    .transpose()?,
                kind,
                limit + 1
            ],
            |row| row.get::<_, String>(0),
        )?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let next_cursor = (rows.len() > limit).then(|| rows[limit - 1].clone());
    rows.truncate(limit);
    let items = rows
        .into_iter()
        .map(|instance| read_instance(connection, &instance))
        .collect::<Result<_, AuthError>>()?;
    Ok(CursorPage {
        items,
        page: CursorPageInfo { next_cursor },
    })
}

/// What a connected instance waits for: its build's update to be approved, or
/// required settings its installed build has no value for.
pub(super) fn waiting(
    connection: &Connection,
    storage: &super::OAuthStorage,
    instance: &AuthProvisionedInstance,
) -> Result<Option<AuthInstanceWaiting>, AuthError> {
    let instance_id = instance.instance_id.to_string();
    let deployment = instance.deployment_id.to_string();
    let update: Option<String> = connection
        .query_row(
            "SELECT update_id FROM auth_service_updates \
            WHERE instance_id=?1 AND state='pending' ORDER BY update_id DESC LIMIT 1",
            [&instance_id],
            |row| row.get(0),
        )
        .optional()?;
    let origin = storage.authority.settings.console_origin.as_ref();
    let (missing, settings_url) =
        super::config::missing_settings(connection, storage, &instance_id)?;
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
