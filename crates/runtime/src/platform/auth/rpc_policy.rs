//! Native policy RPC projections over the authoritative PostgreSQL authorization store.

use std::sync::Arc;

use sqlx::PgConnection;
use trellis_protocol::model::IdKind;
use trellis_rs::generated::ParticipantDescriptor;
use trellis_runtime_apis::{
    __types::{trellis::*, CursorPage, CursorPageInfo, CursorQuery},
    apis::trellis_auth_v1::Provider,
};

use super::policy::{apply_workspace_policy, capability_with_tenant};
use super::postgres::{
    digest, timestamp, AuthError, Mutation, PostgresAuthorizationStore, DEFAULT_TENANT_ID,
    SYSTEM_TENANT_ID,
};
use super::rpc::{
    caller, mutation, requested_id, requested_tenant, resolve_operator_tenant, rpc_error,
    PRINCIPAL_KINDS,
};
use super::{Administration, PolicyMutation};

async fn guard_non_system_role(
    store: &PostgresAuthorizationStore,
    role_id: &str,
    is_system_admin: bool,
) -> Result<(), AuthError> {
    if is_system_admin {
        return Ok(());
    }
    let tenant_id: Option<String> = sqlx::query_scalar(
        "SELECT tenant_id FROM trellis_platform.roles WHERE role_id = $1 AND state = 'active'",
    )
    .bind(role_id)
    .fetch_optional(store.pool())
    .await?;
    if tenant_id.as_deref() == Some(SYSTEM_TENANT_ID) {
        return Err(AuthError::Denied);
    }
    Ok(())
}

/// Register native role, assignment, grant, and effective-access policy RPCs.
pub(crate) fn register_policy_rpc<P: ParticipantDescriptor>(
    provider: &mut Provider<'_, P>,
    store: Arc<PostgresAuthorizationStore>,
    oauth: Arc<super::OAuthEngine>,
    operational: async_nats::Client,
) {
    let roles = Arc::clone(&store);
    let roles_oauth = Arc::clone(&oauth);
    let roles_nats = operational.clone();
    provider.register_roles_list(move |context, input| {
        let store = Arc::clone(&roles);
        let oauth = Arc::clone(&roles_oauth);
        let nats = roles_nats.clone();
        async move {
            let actor = caller(&context, Some(Administration::ManageRoles)).map_err(rpc_error)?;
            let req_tid =
                requested_tenant(input.tenant_id.as_ref().map(|t| t.as_str()), &input.extra);
            let target = resolve_operator_tenant(
                &store,
                &oauth,
                &nats,
                &actor,
                req_tid,
                Administration::ManageRoles,
            )
            .await
            .map_err(rpc_error)?;
            let tenant_filter = target.tenant_id.clone();
            let include_system = target.is_system_admin && target.tenant_id == DEFAULT_TENANT_ID;
            target
                .store
                .transaction("rpc_roles_list", |tx| {
                    let input = input.clone();
                    let tenant_filter = tenant_filter.clone();
                    Box::pin(async move {
                        read_roles_filtered(
                            tx.conn(),
                            &input,
                            Some(tenant_filter.as_str()),
                            include_system,
                        )
                        .await
                    })
                })
                .await
                .map_err(rpc_error)
        }
    });

    let roles = Arc::clone(&store);
    let roles_oauth = Arc::clone(&oauth);
    let roles_nats = operational.clone();
    provider.register_roles_get(move |context, input| {
        let store = Arc::clone(&roles);
        let oauth = Arc::clone(&roles_oauth);
        let nats = roles_nats.clone();
        async move {
            let actor = caller(&context, Some(Administration::ManageRoles)).map_err(rpc_error)?;
            let req_tid = requested_tenant(None, &input.extra);
            let target = resolve_operator_tenant(
                &store,
                &oauth,
                &nats,
                &actor,
                req_tid,
                Administration::ManageRoles,
            )
            .await
            .map_err(rpc_error)?;
            let role_id = requested_id(&input.role_id, &[IdKind::Role]).map_err(rpc_error)?;
            guard_non_system_role(&target.store, &role_id, target.is_system_admin)
                .await
                .map_err(rpc_error)?;
            target
                .store
                .transaction("rpc_roles_get", |tx| {
                    let role_id = role_id.clone();
                    Box::pin(async move {
                        Ok(AuthRoleGetResponse {
                            role: read_role(tx.conn(), &role_id).await?,
                            extra: Default::default(),
                        })
                    })
                })
                .await
                .map_err(rpc_error)
        }
    });

    // Roles.Put
    {
        let store = Arc::clone(&store);
        let oauth = Arc::clone(&oauth);
        let nats = operational.clone();
        provider.register_roles_put(move |context, mut input| {
            let store = Arc::clone(&store);
            let oauth = Arc::clone(&oauth);
            let nats = nats.clone();
            async move {
                let mut identity = mutation(
                    &context,
                    &input.idempotency_key,
                    Some(Administration::ManageRoles),
                    &input,
                )
                .map_err(rpc_error)?;
                let req_tid =
                    requested_tenant(input.tenant_id.as_ref().map(|t| t.as_str()), &input.extra)
                        .map(str::to_owned);
                let target = resolve_operator_tenant(
                    &store,
                    &oauth,
                    &nats,
                    &identity.actor,
                    req_tid.as_deref(),
                    Administration::ManageRoles,
                )
                .await
                .map_err(rpc_error)?;
                if !target.is_system_admin {
                    if let Some(ref role_id) = input.role_id {
                        guard_non_system_role(&target.store, &role_id.to_string(), false)
                            .await
                            .map_err(rpc_error)?;
                    }
                    if input.tenant_id.as_ref().map(|t| t.as_str())
                        != Some(target.tenant_id.as_str())
                    {
                        input.tenant_id = Some(AuthTenantId(target.tenant_id.clone()));
                        identity.request_digest = digest(&input).map_err(rpc_error)?;
                    }
                }
                put_role(&target.store, &identity, &input, crate::clock::unix_now())
                    .await
                    .map_err(rpc_error)
            }
        });
    }

    // Roles.Delete
    {
        let store = Arc::clone(&store);
        let oauth = Arc::clone(&oauth);
        let nats = operational.clone();
        provider.register_roles_delete(move |context, input| {
            let store = Arc::clone(&store);
            let oauth = Arc::clone(&oauth);
            let nats = nats.clone();
            async move {
                let identity = mutation(
                    &context,
                    &input.idempotency_key,
                    Some(Administration::ManageRoles),
                    &input,
                )
                .map_err(rpc_error)?;
                let req_tid = requested_tenant(None, &input.extra);
                let target = resolve_operator_tenant(
                    &store,
                    &oauth,
                    &nats,
                    &identity.actor,
                    req_tid,
                    Administration::ManageRoles,
                )
                .await
                .map_err(rpc_error)?;
                let role_id = requested_id(&input.role_id, &[IdKind::Role]).map_err(rpc_error)?;
                guard_non_system_role(&target.store, &role_id, target.is_system_admin)
                    .await
                    .map_err(rpc_error)?;
                delete_role(&target.store, &identity, &input, crate::clock::unix_now())
                    .await
                    .map_err(rpc_error)
            }
        });
    }

    // RoleAssignments.Assign
    {
        let store = Arc::clone(&store);
        let oauth = Arc::clone(&oauth);
        let nats = operational.clone();
        provider.register_role_assignments_assign(move |context, input| {
            let store = Arc::clone(&store);
            let oauth = Arc::clone(&oauth);
            let nats = nats.clone();
            async move {
                let identity = mutation(
                    &context,
                    &input.idempotency_key,
                    Some(Administration::ManageRoles),
                    &input,
                )
                .map_err(rpc_error)?;
                let req_tid = requested_tenant(None, &input.extra);
                let target = resolve_operator_tenant(
                    &store,
                    &oauth,
                    &nats,
                    &identity.actor,
                    req_tid,
                    Administration::ManageRoles,
                )
                .await
                .map_err(rpc_error)?;
                let role_id = requested_id(&input.role_id, &[IdKind::Role]).map_err(rpc_error)?;
                guard_non_system_role(&target.store, &role_id, target.is_system_admin)
                    .await
                    .map_err(rpc_error)?;
                assign_role(&target.store, &identity, &input, crate::clock::unix_now())
                    .await
                    .map_err(rpc_error)
            }
        });
    }

    // RoleAssignments.Revoke
    {
        let store = Arc::clone(&store);
        let oauth = Arc::clone(&oauth);
        let nats = operational.clone();
        provider.register_role_assignments_revoke(move |context, input| {
            let store = Arc::clone(&store);
            let oauth = Arc::clone(&oauth);
            let nats = nats.clone();
            async move {
                let identity = mutation(
                    &context,
                    &input.idempotency_key,
                    Some(Administration::ManageRoles),
                    &input,
                )
                .map_err(rpc_error)?;
                let req_tid = requested_tenant(None, &input.extra);
                let target = resolve_operator_tenant(
                    &store,
                    &oauth,
                    &nats,
                    &identity.actor,
                    req_tid,
                    Administration::ManageRoles,
                )
                .await
                .map_err(rpc_error)?;
                if !target.is_system_admin {
                    let assignment_id =
                        requested_id(&input.assignment_id, &[IdKind::RoleAssignment])
                            .map_err(rpc_error)?;
                    let role_id: Option<String> = sqlx::query_scalar(
                        "SELECT role_id FROM trellis_platform.role_assignments WHERE assignment_id = $1",
                    )
                    .bind(&assignment_id)
                    .fetch_optional(target.store.pool())
                    .await
                    .map_err(|e| rpc_error(AuthError::from(e)))?;
                    if let Some(role_id) = role_id {
                        guard_non_system_role(&target.store, &role_id, false)
                            .await
                            .map_err(rpc_error)?;
                    }
                }
                revoke_assignment(&target.store, &identity, &input, crate::clock::unix_now())
                    .await
                    .map_err(rpc_error)
            }
        });
    }

    // CapabilityGrants.Grant
    {
        let store = Arc::clone(&store);
        let oauth = Arc::clone(&oauth);
        let nats = operational.clone();
        provider.register_capability_grants_grant(move |context, input| {
            let store = Arc::clone(&store);
            let oauth = Arc::clone(&oauth);
            let nats = nats.clone();
            async move {
                let identity = mutation(
                    &context,
                    &input.idempotency_key,
                    Some(Administration::ManageRoles),
                    &input,
                )
                .map_err(rpc_error)?;
                let req_tid = requested_tenant(None, &input.extra);
                let target = resolve_operator_tenant(
                    &store,
                    &oauth,
                    &nats,
                    &identity.actor,
                    req_tid,
                    Administration::ManageRoles,
                )
                .await
                .map_err(rpc_error)?;
                grant_capability(&target.store, &identity, &input, crate::clock::unix_now())
                    .await
                    .map_err(rpc_error)
            }
        });
    }

    // CapabilityGrants.Revoke
    {
        let store = Arc::clone(&store);
        let oauth = Arc::clone(&oauth);
        let nats = operational.clone();
        provider.register_capability_grants_revoke(move |context, input| {
            let store = Arc::clone(&store);
            let oauth = Arc::clone(&oauth);
            let nats = nats.clone();
            async move {
                let identity = mutation(
                    &context,
                    &input.idempotency_key,
                    Some(Administration::ManageRoles),
                    &input,
                )
                .map_err(rpc_error)?;
                let req_tid = requested_tenant(None, &input.extra);
                let target = resolve_operator_tenant(
                    &store,
                    &oauth,
                    &nats,
                    &identity.actor,
                    req_tid,
                    Administration::ManageRoles,
                )
                .await
                .map_err(rpc_error)?;
                revoke_grant(&target.store, &identity, &input, crate::clock::unix_now())
                    .await
                    .map_err(rpc_error)
            }
        });
    }

    let assignments = Arc::clone(&store);
    let assignments_oauth = Arc::clone(&oauth);
    let assignments_nats = operational.clone();
    provider.register_role_assignments_list(move |context, input| {
        let store = Arc::clone(&assignments);
        let oauth = Arc::clone(&assignments_oauth);
        let nats = assignments_nats.clone();
        async move {
            let actor = caller(&context, Some(Administration::ManageRoles)).map_err(rpc_error)?;
            let req_tid = requested_tenant(None, &input.extra);
            let target = resolve_operator_tenant(
                &store,
                &oauth,
                &nats,
                &actor,
                req_tid,
                Administration::ManageRoles,
            )
            .await
            .map_err(rpc_error)?;
            let tenant_id = target.tenant_id.clone();
            target
                .store
                .transaction("rpc_role_assignments_list", |tx| {
                    let input = input.clone();
                    let tenant_id = tenant_id.clone();
                    Box::pin(async move { read_assignments(tx.conn(), &tenant_id, &input).await })
                })
                .await
                .map_err(rpc_error)
        }
    });

    let grants = Arc::clone(&store);
    let grants_oauth = Arc::clone(&oauth);
    let grants_nats = operational.clone();
    provider.register_capability_grants_list(move |context, input| {
        let store = Arc::clone(&grants);
        let oauth = Arc::clone(&grants_oauth);
        let nats = grants_nats.clone();
        async move {
            let actor = caller(&context, Some(Administration::ManageRoles)).map_err(rpc_error)?;
            let req_tid = requested_tenant(None, &input.extra);
            let target = resolve_operator_tenant(
                &store,
                &oauth,
                &nats,
                &actor,
                req_tid,
                Administration::ManageRoles,
            )
            .await
            .map_err(rpc_error)?;
            let tenant_id = target.tenant_id.clone();
            target
                .store
                .transaction("rpc_capability_grants_list", |tx| {
                    let input = input.clone();
                    let tenant_id = tenant_id.clone();
                    Box::pin(async move { read_grants(tx.conn(), &tenant_id, &input).await })
                })
                .await
                .map_err(rpc_error)
        }
    });

    let capabilities = Arc::clone(&store);
    let caps_oauth = Arc::clone(&oauth);
    let caps_nats = operational.clone();
    provider.register_capabilities_list(move |context, input| {
        let store = Arc::clone(&capabilities);
        let oauth = Arc::clone(&caps_oauth);
        let nats = caps_nats.clone();
        async move {
            let actor = caller(&context, Some(Administration::ManageRoles)).map_err(rpc_error)?;
            let req_tid = requested_tenant(None, &input.extra);
            let target = resolve_operator_tenant(
                &store,
                &oauth,
                &nats,
                &actor,
                req_tid,
                Administration::ManageRoles,
            )
            .await
            .map_err(rpc_error)?;
            let tenant_id = target.tenant_id.clone();
            target
                .store
                .transaction("rpc_capabilities_list", |tx| {
                    let input = input.clone();
                    let tenant_id = tenant_id.clone();
                    Box::pin(async move { read_capabilities(tx.conn(), &tenant_id, &input).await })
                })
                .await
                .map_err(rpc_error)
        }
    });

    provider.register_principals_effective_access(move |context, input| {
        let store = Arc::clone(&store);
        let oauth = Arc::clone(&oauth);
        let nats = operational.clone();
        async move {
            let actor = caller(&context, Some(Administration::ManageRoles)).map_err(rpc_error)?;
            let req_tid = requested_tenant(None, &input.extra);
            let target = resolve_operator_tenant(
                &store,
                &oauth,
                &nats,
                &actor,
                req_tid,
                Administration::ManageRoles,
            )
            .await
            .map_err(rpc_error)?;
            let pid = requested_id(&input.principal_id, PRINCIPAL_KINDS).map_err(rpc_error)?;
            target
                .store
                .transaction("rpc_principals_effective_access", |tx| {
                    let pid = pid.clone();
                    Box::pin(async move {
                        read_effective_access(tx.conn(), &pid, crate::clock::unix_now()).await
                    })
                })
                .await
                .map_err(rpc_error)
        }
    });
}

pub(super) async fn put_role(
    store: &PostgresAuthorizationStore,
    identity: &Mutation,
    input: &AuthRolePutRequest,
    now: i64,
) -> Result<AuthRolePutResponse, AuthError> {
    let store_tenant = store.tenant_id().to_owned();
    store
        .mutate("rpc.roles.put", identity, input, now, |tx| {
            let identity = identity.clone();
            let input = input.clone();
            let store_tenant = store_tenant.clone();
            Box::pin(async move {
                let role_id = input
                    .role_id
                    .as_ref()
                    .map(ToString::to_string)
                    .unwrap_or_else(|| IdKind::Role.generate());
                let existing_tenant: Option<String> = sqlx::query_scalar(
                    "SELECT tenant_id FROM trellis_platform.roles WHERE role_id = $1 AND state = 'active'",
                )
                .bind(&role_id)
                .fetch_optional(tx.conn())
                .await?;
                let effective_tenant = existing_tenant.unwrap_or_else(|| {
                    input
                        .tenant_id
                        .as_ref()
                        .map(|t| t.as_str().trim())
                        .filter(|s| !s.is_empty())
                        .unwrap_or(&store_tenant)
                        .to_owned()
                });
                if effective_tenant != SYSTEM_TENANT_ID && effective_tenant != DEFAULT_TENANT_ID {
                    let expanded = super::policy::with_members(
                        tx.conn(),
                        input
                            .capability_ids
                            .iter()
                            .map(ToString::to_string)
                            .collect(),
                    )
                    .await?;
                    for cap in &expanded {
                        if super::administration::is_system_only_capability(cap) {
                            return Err(AuthError::Invalid(format!(
                                "capability '{cap}' is system-only and cannot be granted to a role in workspace tenant '{effective_tenant}'"
                            )));
                        }
                    }
                }
                let command = PolicyMutation::RolePut {
                    role_id: role_id.clone(),
                    expected_revision: input.expected_revision.0,
                    title: input.title.to_string(),
                    description: input.description.to_string(),
                    capabilities: input
                        .capability_ids
                        .iter()
                        .map(ToString::to_string)
                        .collect(),
                };
                apply_workspace_policy(tx, &identity, &command, now, &effective_tenant).await?;
                sqlx::query(
                    "UPDATE trellis_platform.roles \
                     SET assign_to_new_users = $1 \
                     WHERE tenant_id = $2 AND role_id = $3 AND state = 'active'",
                )
                .bind(input.assign_to_new_users)
                .bind(&effective_tenant)
                .bind(&role_id)
                .execute(tx.conn())
                .await?;
                Ok(AuthRolePutResponse {
                    role: read_role(tx.conn(), &role_id).await?,
                    enforcement: None,
                    extra: Default::default(),
                })
            })
        })
        .await
}

pub(super) async fn delete_role(
    store: &PostgresAuthorizationStore,
    identity: &Mutation,
    input: &AuthRoleDeleteRequest,
    now: i64,
) -> Result<AuthMutationResult, AuthError> {
    store
        .mutate("rpc.roles.delete", identity, input, now, |tx| {
            let identity = identity.clone();
            let input = input.clone();
            Box::pin(async move {
                let command = PolicyMutation::RoleDelete {
                    role_id: requested_id(&input.role_id, &[IdKind::Role])?,
                    expected_revision: input.expected_revision.0 .0,
                };
                let revision =
                    super::policy::apply_policy_in_transaction(tx, &identity, &command, now)
                        .await?;
                Ok(AuthMutationResult {
                    revision: AuthRevision(revision.into()),
                    enforcement: None,
                    extra: Default::default(),
                })
            })
        })
        .await
}

pub(super) async fn assign_role(
    store: &PostgresAuthorizationStore,
    identity: &Mutation,
    input: &AuthRoleAssignRequest,
    now: i64,
) -> Result<AuthRoleAssignResponse, AuthError> {
    let tenant_id = store.tenant_id().to_owned();
    store
        .mutate("rpc.roleAssignments.assign", identity, input, now, |tx| {
            let identity = identity.clone();
            let input = input.clone();
            let tenant_id = tenant_id.clone();
            Box::pin(async move {
                let principal_id = requested_id(&input.principal_id, PRINCIPAL_KINDS)?;
                let role_id = requested_id(&input.role_id, &[IdKind::Role])?;
                let expires_at = input
                    .expires_at
                    .as_ref()
                    .map(|value| {
                        time::OffsetDateTime::parse(
                            value.as_str(),
                            &time::format_description::well_known::Rfc3339,
                        )
                        .map(|value| value.unix_timestamp())
                        .map_err(|_| AuthError::Invalid("invalid expiry".into()))
                    })
                    .transpose()?;
                let command = PolicyMutation::RoleAssign {
                    principal_id: principal_id.clone(),
                    role_id: role_id.clone(),
                    expected_revision: input.expected_revision.0,
                    expires_at,
                };
                super::policy::apply_policy_in_transaction(tx, &identity, &command, now).await?;
                let (generation, _) = super::policy::role(tx.conn(), &role_id).await?;
                let gen_i64 = i64::try_from(generation).map_err(|_| AuthError::Unavailable)?;
                let row = sqlx::query_as(
                    "SELECT assignment_id, principal_id, role_id, role_generation, revision, expires_at \
                     FROM trellis_platform.role_assignments \
                     WHERE tenant_id = $1 AND principal_id = $2 \
                       AND role_id = $3 AND role_generation = $4",
                )
                .bind(&tenant_id)
                .bind(&principal_id)
                .bind(&role_id)
                .bind(gen_i64)
                .fetch_one(tx.conn())
                .await?;
                Ok(AuthRoleAssignResponse {
                    assignment: decode_assignment(row)?,
                    enforcement: None,
                    extra: Default::default(),
                })
            })
        })
        .await
}

pub(super) async fn revoke_assignment(
    store: &PostgresAuthorizationStore,
    identity: &Mutation,
    input: &AuthRoleRevokeRequest,
    now: i64,
) -> Result<AuthMutationResult, AuthError> {
    store
        .mutate("rpc.roleAssignments.revoke", identity, input, now, |tx| {
            let identity = identity.clone();
            let input = input.clone();
            Box::pin(async move {
                let assignment_id = requested_id(&input.assignment_id, &[IdKind::RoleAssignment])?;
                let row = sqlx::query_as(
                    "SELECT assignment_id, principal_id, role_id, role_generation, revision, expires_at \
                     FROM trellis_platform.role_assignments \
                     WHERE assignment_id = $1 AND tenant_id = $2",
                )
                .bind(&assignment_id)
                .bind(store.tenant_id())
                .fetch_optional(tx.conn()).await?
                .ok_or_else(|| AuthError::NotFound(format!("no role assignment {assignment_id}")))?;
                let assignment = decode_assignment(row)?;
                let (generation, _) =
                    super::policy::role(tx.conn(), &assignment.role_id.to_string()).await?;
                if generation != assignment.role_identity_generation.0 .0 {
                    return Err(AuthError::Conflict(format!(
                        "role {} was replaced since this assignment was made; reload and try again",
                        assignment.role_id
                    )));
                }
                let command = PolicyMutation::RoleRevoke {
                    principal_id: assignment.principal_id.to_string(),
                    role_id: assignment.role_id.to_string(),
                    expected_revision: input.expected_revision.0 .0,
                };
                let revision =
                    super::policy::apply_policy_in_transaction(tx, &identity, &command, now)
                        .await?;
                Ok(AuthMutationResult {
                    revision: AuthRevision(revision.into()),
                    enforcement: None,
                    extra: Default::default(),
                })
            })
        })
        .await
}

pub(super) async fn grant_capability(
    store: &PostgresAuthorizationStore,
    identity: &Mutation,
    input: &AuthCapabilityGrantRequest,
    now: i64,
) -> Result<AuthCapabilityGrantResponse, AuthError> {
    let tenant_id = store.tenant_id().to_owned();
    store
        .mutate("rpc.capabilityGrants.grant", identity, input, now, |tx| {
            let identity = identity.clone();
            let input = input.clone();
            let tenant_id = tenant_id.clone();
            Box::pin(async move {
                let principal_id = requested_id(&input.principal_id, PRINCIPAL_KINDS)?;
                let capability_id = input.capability_id.to_string();
                let expires_at = input
                    .expires_at
                    .as_ref()
                    .map(|value| {
                        time::OffsetDateTime::parse(
                            value.as_str(),
                            &time::format_description::well_known::Rfc3339,
                        )
                        .map(|value| value.unix_timestamp())
                        .map_err(|_| AuthError::Invalid("invalid expiry".into()))
                    })
                    .transpose()?;
                let command = PolicyMutation::CapabilityGrant {
                    principal_id: principal_id.clone(),
                    capability_id: capability_id.clone(),
                    expected_revision: input.expected_revision.0,
                    expires_at,
                };
                apply_workspace_policy(tx, &identity, &command, now, &tenant_id).await?;
                let (owner, capability) = capability_with_tenant(
                    tx.conn(), Some(&tenant_id), &capability_id,
                ).await?;
                let gen_i64 = i64::try_from(capability.identity_generation.get())
                    .map_err(|_| AuthError::Unavailable)?;
                let row = sqlx::query_as(
                    "SELECT grant_id, principal_id, capability_id, capability_generation, revision, expires_at \
                     FROM trellis_platform.direct_capabilities \
                     WHERE tenant_id = $1 AND principal_id = $2 \
                       AND capability_id = $3 AND capability_generation = $4 \
                       AND capability_tenant_id = $5 \
                     LIMIT 1",
                )
                .bind(&tenant_id)
                .bind(&principal_id)
                .bind(&capability_id)
                .bind(gen_i64)
                .bind(owner)
                .fetch_one(tx.conn())
                .await?;
                Ok(AuthCapabilityGrantResponse {
                    grant: decode_grant(row)?,
                    enforcement: None,
                    extra: Default::default(),
                })
            })
        })
        .await
}

pub(super) async fn revoke_grant(
    store: &PostgresAuthorizationStore,
    identity: &Mutation,
    input: &AuthCapabilityRevokeRequest,
    now: i64,
) -> Result<AuthMutationResult, AuthError> {
    store
        .mutate("rpc.capabilityGrants.revoke", identity, input, now, |tx| {
            let identity = identity.clone();
            let input = input.clone();
            Box::pin(async move {
                let grant_id = requested_id(&input.grant_id, &[IdKind::Grant])?;
                let row = sqlx::query_as(
                    "SELECT grant_id, principal_id, capability_id, capability_generation, revision, expires_at \
                     FROM trellis_platform.direct_capabilities \
                     WHERE grant_id = $1 AND tenant_id = $2",
                )
                .bind(&grant_id)
                .bind(store.tenant_id())
                .fetch_optional(tx.conn()).await?
                .ok_or_else(|| AuthError::NotFound(format!("no capability grant {grant_id}")))?;
                let grant = decode_grant(row)?;
                let capability =
                    capability_with_tenant(
                        tx.conn(), Some(store.tenant_id()), &grant.capability.capability_id,
                    ).await?.1;
                if capability.identity_generation.get()
                    != grant.capability.identity_generation.0 .0
                {
                    return Err(AuthError::Conflict(format!(
                        "capability {} was replaced since this grant was made; reload and try again",
                        grant.capability.capability_id
                    )));
                }
                let command = PolicyMutation::CapabilityRevoke {
                    principal_id: grant.principal_id.to_string(),
                    capability_id: grant.capability.capability_id.to_string(),
                    expected_revision: input.expected_revision.0 .0,
                };
                let revision =
                    apply_workspace_policy(tx, &identity, &command, now, store.tenant_id())
                        .await?;
                Ok(AuthMutationResult {
                    revision: AuthRevision(revision.into()),
                    enforcement: None,
                    extra: Default::default(),
                })
            })
        })
        .await
}

// Assignment and grant pages project the same identity, generation and expiry.
type PolicyRow = (String, String, String, i64, i64, Option<i64>);

fn decode_assignment(
    (assignment_id, principal, role, generation, revision, expiry): PolicyRow,
) -> Result<AuthRoleAssignment, AuthError> {
    let gen_u64 = u64::try_from(generation).map_err(|_| AuthError::Unavailable)?;
    let rev_u64 = u64::try_from(revision).map_err(|_| AuthError::Unavailable)?;
    Ok(AuthRoleAssignment {
        assignment_id: assignment_id.parse().map_err(|_| AuthError::Unavailable)?,
        principal_id: principal.parse().map_err(|_| AuthError::Unavailable)?,
        role_id: role.parse().map_err(|_| AuthError::Unavailable)?,
        role_identity_generation: AuthRevision(gen_u64.into()),
        revision: AuthRevision(rev_u64.into()),
        expires_at: expiry.map(timestamp).transpose()?,
        extra: Default::default(),
    })
}

fn decode_grant(
    (grant_id, principal, capability, generation, revision, expiry): PolicyRow,
) -> Result<AuthCapabilityGrant, AuthError> {
    let gen_u64 = u64::try_from(generation).map_err(|_| AuthError::Unavailable)?;
    let rev_u64 = u64::try_from(revision).map_err(|_| AuthError::Unavailable)?;
    Ok(AuthCapabilityGrant {
        grant_id: grant_id.parse().map_err(|_| AuthError::Unavailable)?,
        principal_id: principal.parse().map_err(|_| AuthError::Unavailable)?,
        capability: AuthCapabilityIdentity {
            capability_id: capability.into(),
            identity_generation: AuthRevision(gen_u64.into()),
            extra: Default::default(),
        },
        revision: AuthRevision(rev_u64.into()),
        expires_at: expiry.map(timestamp).transpose()?,
        extra: Default::default(),
    })
}

pub(super) async fn read_assignments(
    conn: &mut PgConnection,
    tenant_id: &str,
    input: &AuthRoleAssignmentsListRequest,
) -> Result<AuthRoleAssignmentsListResponse, AuthError> {
    let (cursor, limit) = page_bounds(input.page.as_ref())?;
    let principal_id = input
        .principal_id
        .as_ref()
        .map(|id| requested_id(id, PRINCIPAL_KINDS))
        .transpose()?;
    let role_id = input
        .role_id
        .as_ref()
        .map(|id| requested_id(id, &[IdKind::Role]))
        .transpose()?;
    let mut rows: Vec<PolicyRow> = sqlx::query_as(
        "SELECT assignment_id, principal_id, role_id, role_generation, revision, expires_at \
         FROM trellis_platform.role_assignments \
         WHERE tenant_id = $1 \
           AND assignment_id > $2 \
           AND ($3::TEXT IS NULL OR principal_id = $3) \
           AND ($4::TEXT IS NULL OR role_id = $4) \
         ORDER BY assignment_id \
         LIMIT $5",
    )
    .bind(tenant_id)
    .bind(cursor)
    .bind(principal_id.as_deref())
    .bind(role_id.as_deref())
    .bind((limit + 1) as i64)
    .fetch_all(&mut *conn)
    .await?;
    let next_cursor = (rows.len() > limit).then(|| rows[limit - 1].0.clone());
    rows.truncate(limit);
    let items = rows
        .into_iter()
        .map(decode_assignment)
        .collect::<Result<_, _>>()?;
    Ok(CursorPage {
        items,
        page: CursorPageInfo { next_cursor },
    })
}

pub(super) async fn read_grants(
    conn: &mut PgConnection,
    tenant_id: &str,
    input: &AuthCapabilityGrantsListRequest,
) -> Result<AuthCapabilityGrantsListResponse, AuthError> {
    let (cursor, limit) = page_bounds(input.page.as_ref())?;
    let principal_id = input
        .principal_id
        .as_ref()
        .map(|id| requested_id(id, PRINCIPAL_KINDS))
        .transpose()?;
    let mut rows: Vec<PolicyRow> = sqlx::query_as(
        "SELECT grant_id, principal_id, capability_id, capability_generation, revision, expires_at \
         FROM trellis_platform.direct_capabilities \
         WHERE tenant_id = $1 \
           AND grant_id > $2 \
           AND ($3::TEXT IS NULL OR principal_id = $3) \
           AND ($4::TEXT IS NULL OR capability_id = $4) \
         ORDER BY grant_id \
         LIMIT $5",
    )
    .bind(tenant_id)
    .bind(cursor)
    .bind(principal_id.as_deref())
    .bind(input.capability_id.as_ref().map(|value| value.as_ref()))
    .bind((limit + 1) as i64)
    .fetch_all(&mut *conn)
    .await?;
    let next_cursor = (rows.len() > limit).then(|| rows[limit - 1].0.clone());
    rows.truncate(limit);
    let items = rows
        .into_iter()
        .map(decode_grant)
        .collect::<Result<_, _>>()?;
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

#[cfg(test)]
pub(super) async fn read_roles(
    conn: &mut PgConnection,
    input: &AuthPageRequest,
) -> Result<AuthRolesListResponse, AuthError> {
    read_roles_filtered(conn, input, None, true).await
}

pub(super) async fn read_roles_filtered(
    conn: &mut PgConnection,
    input: &AuthPageRequest,
    tenant_filter: Option<&str>,
    include_system: bool,
) -> Result<AuthRolesListResponse, AuthError> {
    let (cursor, limit) = page_bounds(input.page.as_ref())?;
    let mut ids: Vec<String> = sqlx::query_scalar(
        "SELECT role_id FROM trellis_platform.roles \
         WHERE state = 'active' \
           AND ($4::TEXT IS NULL OR tenant_id = $4 OR ($5 AND tenant_id = 'system')) \
           AND role_id > $1 \
           AND ( \
               $2::TEXT IS NULL \
               OR strpos(lower(title), lower($2)) > 0 \
               OR strpos(lower(description), lower($2)) > 0 \
           ) \
         ORDER BY role_id \
         LIMIT $3",
    )
    .bind(cursor)
    .bind(input.search.as_ref().map(|value| value.as_ref()))
    .bind((limit + 1) as i64)
    .bind(tenant_filter)
    .bind(include_system)
    .fetch_all(&mut *conn)
    .await?;
    let next_cursor = (ids.len() > limit).then(|| ids[limit - 1].clone());
    ids.truncate(limit);
    let mut items = Vec::with_capacity(ids.len());
    for id in &ids {
        items.push(read_role(conn, id).await?);
    }
    Ok(CursorPage {
        items,
        page: CursorPageInfo { next_cursor },
    })
}

pub(super) async fn read_role(
    conn: &mut PgConnection,
    role_id: &str,
) -> Result<AuthRole, AuthError> {
    type Row = (i64, i64, String, String, bool, String, serde_json::Value);
    let row: Option<Row> = sqlx::query_as(
        "SELECT identity_generation, revision, title, description, assign_to_new_users, \
                tenant_id, capabilities_json \
         FROM trellis_platform.roles \
         WHERE role_id = $1 AND state = 'active'",
    )
    .bind(role_id)
    .fetch_optional(conn)
    .await?;
    let (generation, revision, title, description, assign_to_new_users, tenant_id, caps_json) =
        row.ok_or_else(|| AuthError::NotFound(format!("no role {role_id}")))?;
    let mut stored_caps: Vec<super::policy::RoleCapabilityRef> = serde_json::from_value(caps_json)?;
    stored_caps.sort_by(|a, b| a.capability_id.cmp(&b.capability_id));
    let capabilities = stored_caps
        .into_iter()
        .map(|cap| AuthCapabilityIdentity {
            capability_id: cap.capability_id.into(),
            identity_generation: AuthRevision(cap.capability_generation.into()),
            extra: Default::default(),
        })
        .collect();
    let gen_u64 = u64::try_from(generation).map_err(|_| AuthError::Unavailable)?;
    let rev_u64 = u64::try_from(revision).map_err(|_| AuthError::Unavailable)?;
    Ok(AuthRole {
        role_id: role_id.parse().map_err(|_| AuthError::Unavailable)?,
        identity_generation: AuthRevision(gen_u64.into()),
        revision: AuthRevision(rev_u64.into()),
        title,
        description,
        capabilities,
        assign_to_new_users,
        tenant_id: Some(tenant_id.into()),
        extra: Default::default(),
    })
}

pub(super) async fn read_capabilities(
    conn: &mut PgConnection,
    tenant_id: &str,
    input: &AuthCapabilitiesListRequest,
) -> Result<AuthCapabilitiesListResponse, AuthError> {
    let (cursor, limit) = page_bounds(input.page.as_ref())?;
    let mut ids: Vec<String> = sqlx::query_scalar(
        "SELECT DISTINCT capability_id \
         FROM trellis_platform.capability_identities \
         WHERE state = 'active' \
           AND strpos(capability_id, ':.role.') = 0 \
           AND tenant_id IN ($1, $5) \
           AND capability_id > $2 \
           AND ($3::TEXT IS NULL OR api_id = $3) \
           AND ( \
               $4::TEXT IS NULL \
               OR strpos(lower(title), lower($4)) > 0 \
               OR strpos(lower(description), lower($4)) > 0 \
               OR strpos(lower(capability_id), lower($4)) > 0 \
           ) \
         ORDER BY capability_id \
         LIMIT $6",
    )
    .bind(tenant_id)
    .bind(cursor)
    .bind(input.api_id.as_ref().map(|value| value.as_ref()))
    .bind(input.search.as_ref().map(|value| value.as_ref()))
    .bind(SYSTEM_TENANT_ID)
    .bind((limit + 1) as i64)
    .fetch_all(&mut *conn)
    .await?;
    let next_cursor = (ids.len() > limit).then(|| ids[limit - 1].clone());
    ids.truncate(limit);
    let mut items = Vec::with_capacity(ids.len());
    for id in &ids {
        items.push(read_capability(conn, id, Some(tenant_id)).await?);
    }
    Ok(CursorPage {
        items,
        page: CursorPageInfo { next_cursor },
    })
}

pub(super) async fn read_capability(
    conn: &mut PgConnection,
    capability_id: &str,
    workspace: Option<&str>,
) -> Result<AuthCapabilityDefinition, AuthError> {
    type Row = (
        i64,
        i64,
        String,
        String,
        String,
        String,
        String,
        Vec<String>,
        serde_json::Value,
    );
    let row: Option<Row> = sqlx::query_as(
        "SELECT identity_generation, consent_revision, api_id, title, \
                description, grants, kind, member_capability_ids, actions_json \
         FROM trellis_platform.capability_identities \
         WHERE capability_id = $1 AND state = 'active' AND ($2::text IS NULL OR tenant_id IN ('system',$2)) \
         ORDER BY (tenant_id = 'system') DESC, tenant_id LIMIT 1",
    )
    .bind(capability_id)
    .bind(workspace)
    .fetch_optional(&mut *conn)
    .await?;
    let (
        generation,
        consent_revision,
        api_id,
        title,
        description,
        grants,
        kind,
        members,
        actions_json,
    ) = row.ok_or_else(|| AuthError::NotFound(format!("no capability {capability_id}")))?;
    let mut allows = Vec::new();
    let collect_actions =
        |value: serde_json::Value, allows: &mut Vec<AuthActionSummary>| -> Result<(), AuthError> {
            let memberships: Vec<trellis_protocol::CatalogCapabilityMembership> =
                serde_json::from_value(value)?;
            for membership in memberships {
                let summary: AuthActionSummary =
                    serde_json::from_value(serde_json::to_value(&membership.action)?)?;
                if !allows.contains(&summary) {
                    allows.push(summary);
                }
            }
            Ok(())
        };
    if members.is_empty() {
        collect_actions(actions_json, &mut allows)?;
    } else {
        for member in &members {
            let member_actions: Option<serde_json::Value> = sqlx::query_scalar(
                "SELECT actions_json FROM trellis_platform.capability_identities \
                 WHERE capability_id = $1 AND state = 'active' AND ($2::text IS NULL OR tenant_id IN ('system',$2)) ORDER BY (tenant_id = 'system') DESC, tenant_id LIMIT 1",
            )
            .bind(member)
            .bind(workspace)
            .fetch_optional(&mut *conn)
            .await?;
            if let Some(member_actions) = member_actions {
                collect_actions(member_actions, &mut allows)?;
            }
        }
    }
    let gen_u64 = u64::try_from(generation).map_err(|_| AuthError::Unavailable)?;
    let consent_u64 = u64::try_from(consent_revision).map_err(|_| AuthError::Unavailable)?;
    Ok(AuthCapabilityDefinition {
        identity: AuthCapabilityIdentity {
            capability_id: capability_id.to_owned().into(),
            identity_generation: AuthRevision(gen_u64.into()),
            extra: Default::default(),
        },
        consent_revision: AuthRevision(consent_u64.into()),
        api_id: api_id.into(),
        title,
        description,
        grants,
        kind: kind.into(),
        members: members
            .into_iter()
            .filter_map(|member| {
                let included = trellis_idl::role_selection_id(&member);
                (included != capability_id).then_some(included)
            })
            .collect(),
        allows,
        extra: Default::default(),
    })
}

pub(super) async fn read_effective_access(
    conn: &mut PgConnection,
    principal_id: &str,
    now: i64,
) -> Result<AuthEffectiveAccessResponse, AuthError> {
    type Row = (String, String, i64, i64, String);
    let row: Option<Row> = sqlx::query_as(
        "SELECT p.kind, p.state, p.version, p.created_at, \
                COALESCE( \
                    p.profile_json->>'displayName', \
                    (SELECT c.normalized_username FROM trellis_platform.local_credentials c \
                     WHERE c.principal_id = p.principal_id), \
                    p.principal_id \
                ) \
         FROM trellis_platform.principals p \
         WHERE p.principal_id = $1",
    )
    .bind(principal_id)
    .fetch_optional(&mut *conn)
    .await?;
    let (kind, state, revision, created_at, title) =
        row.ok_or_else(|| AuthError::NotFound(format!("no user or service {principal_id}")))?;
    let rev_u64 = u64::try_from(revision).map_err(|_| AuthError::Unavailable)?;
    let principal = AuthPrincipal {
        principal_id: principal_id.parse().map_err(|_| AuthError::Unavailable)?,
        kind: kind.into(),
        enabled: state == "active",
        revision: AuthRevision(rev_u64.into()),
        created_at: timestamp(created_at)?,
        title,
        extra: Default::default(),
    };
    let entitlements = super::policy::entitlements(&mut *conn, principal_id, None, now).await?;
    let mut capabilities = Vec::with_capacity(entitlements.len());
    for (
        id,
        super::policy::Entitlement {
            deadline,
            sources: origins,
        },
    ) in entitlements
    {
        if trellis_idl::role_member_name(&id).is_some() {
            continue;
        }
        let definition = read_capability(&mut *conn, &id, None).await?;
        let mut sources = Vec::with_capacity(origins.len());
        for origin in origins {
            let role_id = origin
                .strip_prefix("role:")
                .map(|value| value.parse().map_err(|_| AuthError::Unavailable))
                .transpose()?;
            let grant_id = if origin == "direct" {
                let grant_id: String = sqlx::query_scalar(
                    "SELECT d.grant_id FROM trellis_platform.direct_capabilities d \
                     JOIN trellis_platform.capability_identities c \
                       ON c.tenant_id = d.capability_tenant_id \
                      AND c.capability_id = d.capability_id \
                      AND c.identity_generation = d.capability_generation \
                      AND c.state = 'active' \
                     WHERE d.principal_id = $1 \
                       AND (d.capability_id = $2 OR $2 = ANY(c.member_capability_ids)) \
                     ORDER BY (d.capability_id = $2) DESC \
                     LIMIT 1",
                )
                .bind(principal_id)
                .bind(&id)
                .fetch_one(&mut *conn)
                .await?;
                Some(grant_id.parse().map_err(|_| AuthError::Unavailable)?)
            } else {
                None
            };
            sources.push(AuthCapabilitySource {
                kind: if role_id.is_some() {
                    AuthCapabilitySourceKind::Role
                } else if origin == "administrator" {
                    AuthCapabilitySourceKind::Administrator
                } else if origin == "account" {
                    AuthCapabilitySourceKind::Account
                } else {
                    AuthCapabilitySourceKind::Direct
                },
                role_id,
                grant_id,
                mapping_id: None,
                provider_id: None,
                extra: Default::default(),
            });
        }
        let expires_at = deadline.map(timestamp).transpose()?;
        capabilities.push(AuthEffectiveCapability {
            definition,
            sources,
            expires_at,
            extra: Default::default(),
        });
    }
    Ok(AuthEffectiveAccessResponse {
        principal,
        capabilities,
        extra: Default::default(),
    })
}
