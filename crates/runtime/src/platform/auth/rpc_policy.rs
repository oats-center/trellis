//! Native policy RPC projections over the authoritative authorization store.

use super::sqlite::timestamp;
use super::Administration;
use crate::platform::auth::blocking;
use crate::platform::auth::rpc::{requested_id, PRINCIPAL_KINDS};
use std::sync::Arc;
use trellis_protocol::model::IdKind;

use crate::platform::auth::sqlite::Connection;
use rusqlite::{params, OptionalExtension};
use trellis_rs::generated::ParticipantDescriptor;
use trellis_runtime_apis::{
    __types::{trellis::*, CursorPage, CursorPageInfo, CursorQuery},
    apis::trellis_auth_v1::Provider,
};

use super::{
    rpc::{caller, mutation, requested_tenant, resolve_operator_tenant, rpc_error},
    AuthError, PolicyMutation, SqliteAuthorizationStore,
};

fn guard_non_system_role(
    store: &SqliteAuthorizationStore,
    role_id: &str,
    is_system_admin: bool,
) -> Result<(), AuthError> {
    if is_system_admin {
        return Ok(());
    }
    store.read(|conn| {
        let tenant_id: Option<String> = conn
            .query_row(
                "SELECT tenant_id FROM auth_roles WHERE role_id=?1",
                [role_id],
                |row| row.get(0),
            )
            .optional()?;
        if tenant_id.as_deref() == Some("system") {
            return Err(AuthError::Denied);
        }
        Ok(())
    })
}

/// Register native role, assignment, grant, and effective-access policy RPCs.
pub(crate) fn register_policy_rpc<P: ParticipantDescriptor>(
    provider: &mut Provider<'_, P>,
    store: Arc<SqliteAuthorizationStore>,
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
            blocking(move || {
                let req_tid =
                    requested_tenant(input.tenant_id.as_ref().map(|t| t.as_str()), &input.extra);
                let explicit_tid = req_tid.is_some();
                let target = resolve_operator_tenant(
                    &store,
                    &oauth,
                    &nats,
                    &actor,
                    req_tid,
                    Administration::ManageRoles,
                )?;
                let tenant_filter =
                    if target.cell.is_none() && (explicit_tid || !target.is_system_admin) {
                        Some(target.tenant_id.as_str())
                    } else {
                        None
                    };
                target.run_sync(|target_store| {
                    target_store.transaction(|connection| {
                        read_roles_filtered(connection, &input, tenant_filter)
                    })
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
            blocking(move || {
                let req_tid = requested_tenant(None, &input.extra);
                let target = resolve_operator_tenant(
                    &store,
                    &oauth,
                    &nats,
                    &actor,
                    req_tid,
                    Administration::ManageRoles,
                )?;
                let role_id = requested_id(&input.role_id, &[IdKind::Role])?;
                if target.cell.is_none() {
                    guard_non_system_role(&target.store, &role_id, target.is_system_admin)?;
                }
                target.run_sync(|target_store| {
                    target_store.transaction(|connection| {
                        Ok(AuthRoleGetResponse {
                            role: read_role(connection, &role_id)?,
                            extra: Default::default(),
                        })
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
                let identity = mutation(
                    &context,
                    &input.idempotency_key,
                    Some(Administration::ManageRoles),
                    &input,
                )
                .map_err(rpc_error)?;
                blocking(move || {
                    let req_tid = requested_tenant(
                        input.tenant_id.as_ref().map(|t| t.as_str()),
                        &input.extra,
                    );
                    let target = resolve_operator_tenant(
                        &store,
                        &oauth,
                        &nats,
                        &identity.actor,
                        req_tid,
                        Administration::ManageRoles,
                    )?;
                    let mut identity = identity;
                    if target.cell.is_some() {
                        input.tenant_id = Some(AuthTenantId(target.tenant_id.clone()));
                        identity.request_digest = super::sqlite::digest(&input)?;
                    } else if !target.is_system_admin {
                        if let Some(ref role_id) = input.role_id {
                            guard_non_system_role(&target.store, &role_id.to_string(), false)?;
                        }
                        if input.tenant_id.as_ref().map(|t| t.as_str())
                            != Some(target.tenant_id.as_str())
                        {
                            input.tenant_id = Some(AuthTenantId(target.tenant_id.clone()));
                            identity.request_digest = super::sqlite::digest(&input)?;
                        }
                    }
                    let now = crate::clock::unix_now();
                    let res = target
                        .run_sync(|target_store| put_role(target_store, &identity, &input, now))?;
                    if target.cell.is_some() {
                        super::administration::sync_tenant_admin_entitlements(
                            &target.root_store,
                            &target.tenant_id,
                            &target.store,
                            now,
                        )?;
                    }
                    Ok(res)
                })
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
                blocking(move || {
                    let req_tid = requested_tenant(None, &input.extra);
                    let target = resolve_operator_tenant(
                        &store,
                        &oauth,
                        &nats,
                        &identity.actor,
                        req_tid,
                        Administration::ManageRoles,
                    )?;
                    if target.cell.is_none() {
                        guard_non_system_role(
                            &target.store,
                            &requested_id(&input.role_id, &[IdKind::Role])?,
                            target.is_system_admin,
                        )?;
                    }
                    let now = crate::clock::unix_now();
                    let res = target.run_sync(|target_store| {
                        delete_role(target_store, &identity, &input, now)
                    })?;
                    if target.cell.is_some() {
                        super::administration::sync_tenant_admin_entitlements(
                            &target.root_store,
                            &target.tenant_id,
                            &target.store,
                            now,
                        )?;
                    }
                    Ok(res)
                })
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
                blocking(move || {
                    let req_tid = requested_tenant(None, &input.extra);
                    let target = resolve_operator_tenant(
                        &store,
                        &oauth,
                        &nats,
                        &identity.actor,
                        req_tid,
                        Administration::ManageRoles,
                    )?;
                    if target.cell.is_none() {
                        guard_non_system_role(
                            &target.store,
                            &requested_id(&input.role_id, &[IdKind::Role])?,
                            target.is_system_admin,
                        )?;
                    } else {
                        let pid = requested_id(&input.principal_id, PRINCIPAL_KINDS)?;
                        target
                            .store
                            .sync_user_from(&target.root_store, &pid, None)?;
                    }
                    let now = crate::clock::unix_now();
                    let res = target.run_sync(|target_store| {
                        assign_role(target_store, &identity, &input, now)
                    })?;
                    if target.cell.is_some() {
                        super::administration::sync_tenant_admin_entitlements(
                            &target.root_store,
                            &target.tenant_id,
                            &target.store,
                            now,
                        )?;
                    }
                    Ok(res)
                })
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
                blocking(move || {
                    let req_tid = requested_tenant(None, &input.extra);
                    let target = resolve_operator_tenant(
                        &store,
                        &oauth,
                        &nats,
                        &identity.actor,
                        req_tid,
                        Administration::ManageRoles,
                    )?;
                    if target.cell.is_none() && !target.is_system_admin {
                        let assignment_id =
                            requested_id(&input.assignment_id, &[IdKind::RoleAssignment])?;
                        let role_id = target.store.read(|conn| {
                            conn.query_row(
                                "SELECT role_id FROM auth_role_assignments WHERE assignment_id=?1",
                                [&assignment_id],
                                |row| row.get::<_, String>(0),
                            )
                            .optional()
                            .map_err(AuthError::from)
                        })?;
                        if let Some(role_id) = role_id {
                            guard_non_system_role(&target.store, &role_id, false)?;
                        }
                    }
                    let now = crate::clock::unix_now();
                    let res = target.run_sync(|target_store| {
                        revoke_assignment(target_store, &identity, &input, now)
                    })?;
                    if target.cell.is_some() {
                        super::administration::sync_tenant_admin_entitlements(
                            &target.root_store,
                            &target.tenant_id,
                            &target.store,
                            now,
                        )?;
                    }
                    Ok(res)
                })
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
                blocking(move || {
                    let req_tid = requested_tenant(None, &input.extra);
                    let target = resolve_operator_tenant(
                        &store,
                        &oauth,
                        &nats,
                        &identity.actor,
                        req_tid,
                        Administration::ManageRoles,
                    )?;
                    if target.cell.is_some() {
                        let pid = requested_id(&input.principal_id, PRINCIPAL_KINDS)?;
                        target
                            .store
                            .sync_user_from(&target.root_store, &pid, None)?;
                    }
                    let now = crate::clock::unix_now();
                    target.run_sync(|target_store| {
                        grant_capability(target_store, &identity, &input, now)
                    })
                })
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
                blocking(move || {
                    let req_tid = requested_tenant(None, &input.extra);
                    let target = resolve_operator_tenant(
                        &store,
                        &oauth,
                        &nats,
                        &identity.actor,
                        req_tid,
                        Administration::ManageRoles,
                    )?;
                    let now = crate::clock::unix_now();
                    target
                        .run_sync(|target_store| revoke_grant(target_store, &identity, &input, now))
                })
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
            blocking(move || {
                let req_tid = requested_tenant(None, &input.extra);
                let target = resolve_operator_tenant(
                    &store,
                    &oauth,
                    &nats,
                    &actor,
                    req_tid,
                    Administration::ManageRoles,
                )?;
                target.run_sync(|target_store| {
                    target_store.transaction(|connection| read_assignments(connection, &input))
                })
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
            blocking(move || {
                let req_tid = requested_tenant(None, &input.extra);
                let target = resolve_operator_tenant(
                    &store,
                    &oauth,
                    &nats,
                    &actor,
                    req_tid,
                    Administration::ManageRoles,
                )?;
                target.run_sync(|target_store| {
                    target_store.transaction(|connection| read_grants(connection, &input))
                })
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
            blocking(move || {
                let req_tid = requested_tenant(None, &input.extra);
                let target = resolve_operator_tenant(
                    &store,
                    &oauth,
                    &nats,
                    &actor,
                    req_tid,
                    Administration::ManageRoles,
                )?;
                target.run_sync(|target_store| {
                    target_store.transaction(|connection| read_capabilities(connection, &input))
                })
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
            blocking(move || {
                let req_tid = requested_tenant(None, &input.extra);
                let target = resolve_operator_tenant(
                    &store,
                    &oauth,
                    &nats,
                    &actor,
                    req_tid,
                    Administration::ManageRoles,
                )?;
                let pid = requested_id(&input.principal_id, PRINCIPAL_KINDS)?;
                if target.cell.is_some() {
                    target
                        .store
                        .sync_user_from(&target.root_store, &pid, None)?;
                }
                target.run_sync(|target_store| {
                    target_store.transaction(|connection| {
                        read_effective_access(connection, &pid, crate::clock::unix_now())
                    })
                })
            })
            .await
            .map_err(rpc_error)
        }
    });
}

pub(super) fn put_role(
    store: &SqliteAuthorizationStore,
    identity: &super::Mutation,
    input: &AuthRolePutRequest,
    now: i64,
) -> Result<AuthRolePutResponse, AuthError> {
    store.mutate(identity, "rpc.roles.put", input, now, |connection| {
        let role_id = input
            .role_id
            .as_ref()
            .map(ToString::to_string)
            .unwrap_or_else(|| IdKind::Role.generate());
        let existing_tenant: Option<String> = connection
            .query_row(
                "SELECT tenant_id FROM auth_roles WHERE role_id=?1",
                [&role_id],
                |row| row.get(0),
            )
            .optional()?;
        let effective_tenant = existing_tenant.unwrap_or_else(|| {
            input
                .tenant_id
                .as_ref()
                .map(|t| t.as_str().trim())
                .filter(|s| !s.is_empty())
                .unwrap_or("default")
                .to_owned()
        });
        let is_child_cell = store.settings.oauth_issuer.contains("/t/");
        if is_child_cell || (effective_tenant != "system" && effective_tenant != "default") {
            let expanded = super::policy::with_members(
                connection,
                input
                    .capability_ids
                    .iter()
                    .map(ToString::to_string)
                    .collect(),
            )?;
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
        super::policy::apply_policy_in_transaction(connection, identity, &command, now)?;
        connection.execute(
            "UPDATE auth_roles SET assign_to_new_users=?1, tenant_id=?2 WHERE role_id=?3 AND state='active'",
            params![input.assign_to_new_users, effective_tenant, role_id],
        )?;
        Ok(AuthRolePutResponse {
            role: read_role(connection, &role_id)?,
            enforcement: None,
            extra: Default::default(),
        })
    })
}

pub(super) fn delete_role(
    store: &SqliteAuthorizationStore,
    identity: &super::Mutation,
    input: &AuthRoleDeleteRequest,
    now: i64,
) -> Result<AuthMutationResult, AuthError> {
    store.mutate(identity, "rpc.roles.delete", input, now, |connection| {
        let command = PolicyMutation::RoleDelete {
            role_id: requested_id(&input.role_id, &[IdKind::Role])?,
            expected_revision: input.expected_revision.0 .0,
        };
        let revision =
            super::policy::apply_policy_in_transaction(connection, identity, &command, now)?;
        Ok(AuthMutationResult {
            revision: AuthRevision(revision.into()),
            enforcement: None,
            extra: Default::default(),
        })
    })
}

pub(super) fn assign_role(
    store: &SqliteAuthorizationStore,
    identity: &super::Mutation,
    input: &AuthRoleAssignRequest,
    now: i64,
) -> Result<AuthRoleAssignResponse, AuthError> {
    store.mutate(
        identity,
        "rpc.roleAssignments.assign",
        input,
        now,
        |connection| {
            let principal_id = requested_id(&input.principal_id, PRINCIPAL_KINDS)?;
            let role_id = requested_id(&input.role_id, &[IdKind::Role])?;
            let command = PolicyMutation::RoleAssign {
                principal_id: principal_id.clone(),
                role_id: role_id.clone(),
                expected_revision: input.expected_revision.0,
                expires_at: input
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
                    .transpose()?,
            };
            super::policy::apply_policy_in_transaction(connection, identity, &command, now)?;
            let (generation, _) = super::policy::role(connection, &role_id)?;
            let assignment_id: String = connection.query_row(
                "SELECT assignment_id \
                FROM auth_role_assignments \
                WHERE principal_id=?1 \
                AND role_id=?2 AND role_generation=?3",
                params![principal_id, role_id, generation],
                |row| row.get(0),
            )?;
            Ok(AuthRoleAssignResponse {
                assignment: read_assignment(connection, &assignment_id)?,
                enforcement: None,
                extra: Default::default(),
            })
        },
    )
}

pub(super) fn revoke_assignment(
    store: &SqliteAuthorizationStore,
    identity: &super::Mutation,
    input: &AuthRoleRevokeRequest,
    now: i64,
) -> Result<AuthMutationResult, AuthError> {
    store.mutate(
        identity,
        "rpc.roleAssignments.revoke",
        input,
        now,
        |connection| {
            // Resolve only after idempotency replay, inside the mutation transaction.
            let assignment = read_assignment(
                connection,
                &requested_id(&input.assignment_id, &[IdKind::RoleAssignment])?,
            )?;
            let (generation, _) = super::policy::role(connection, &assignment.role_id.to_string())?;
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
                super::policy::apply_policy_in_transaction(connection, identity, &command, now)?;
            Ok(AuthMutationResult {
                revision: AuthRevision(revision.into()),
                enforcement: None,
                extra: Default::default(),
            })
        },
    )
}

pub(super) fn grant_capability(
    store: &SqliteAuthorizationStore,
    identity: &super::Mutation,
    input: &AuthCapabilityGrantRequest,
    now: i64,
) -> Result<AuthCapabilityGrantResponse, AuthError> {
    store.mutate(
        identity,
        "rpc.capabilityGrants.grant",
        input,
        now,
        |connection| {
            let principal_id = requested_id(&input.principal_id, PRINCIPAL_KINDS)?;
            let capability_id = input.capability_id.to_string();
            let command = PolicyMutation::CapabilityGrant {
                principal_id: principal_id.clone(),
                capability_id: capability_id.clone(),
                expected_revision: input.expected_revision.0,
                expires_at: input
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
                    .transpose()?,
            };
            super::policy::apply_policy_in_transaction(connection, identity, &command, now)?;
            let capability = super::policy::capability(connection, &capability_id)?;
            let grant_id: String = connection.query_row(
                "SELECT grant_id FROM auth_direct_capabilities \
                WHERE principal_id=?1 \
                AND capability_id=?2 \
                AND capability_generation=?3",
                params![
                    principal_id,
                    capability_id,
                    capability.identity_generation.get()
                ],
                |row| row.get(0),
            )?;
            Ok(AuthCapabilityGrantResponse {
                grant: read_grant(connection, &grant_id)?,
                enforcement: None,
                extra: Default::default(),
            })
        },
    )
}

pub(super) fn revoke_grant(
    store: &SqliteAuthorizationStore,
    identity: &super::Mutation,
    input: &AuthCapabilityRevokeRequest,
    now: i64,
) -> Result<AuthMutationResult, AuthError> {
    store.mutate(
        identity,
        "rpc.capabilityGrants.revoke",
        input,
        now,
        |connection| {
            let grant = read_grant(
                connection,
                &requested_id(&input.grant_id, &[IdKind::Grant])?,
            )?;
            let capability =
                super::policy::capability(connection, &grant.capability.capability_id)?;
            if capability.identity_generation.get() != grant.capability.identity_generation.0 .0 {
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
                super::policy::apply_policy_in_transaction(connection, identity, &command, now)?;
            Ok(AuthMutationResult {
                revision: AuthRevision(revision.into()),
                enforcement: None,
                extra: Default::default(),
            })
        },
    )
}

fn read_assignment(
    connection: &Connection,
    assignment_id: &str,
) -> Result<AuthRoleAssignment, AuthError> {
    let (principal, role, generation, revision, expiry) = connection
        .query_row(
            "SELECT principal_id,role_id,role_generation,revision,expires_at \
            FROM auth_role_assignments \
            WHERE assignment_id=?1",
            [assignment_id],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, u64>(2)?,
                    row.get::<_, u64>(3)?,
                    row.get::<_, Option<i64>>(4)?,
                ))
            },
        )
        .optional()?
        .ok_or_else(|| AuthError::NotFound(format!("no role assignment {assignment_id}")))?;
    Ok(AuthRoleAssignment {
        assignment_id: assignment_id.parse().map_err(|_| AuthError::Unavailable)?,
        principal_id: principal.parse().map_err(|_| AuthError::Unavailable)?,
        role_id: role.parse().map_err(|_| AuthError::Unavailable)?,
        role_identity_generation: AuthRevision(generation.into()),
        revision: AuthRevision(revision.into()),
        expires_at: expiry.map(timestamp).transpose()?,
        extra: Default::default(),
    })
}

fn read_grant(connection: &Connection, grant_id: &str) -> Result<AuthCapabilityGrant, AuthError> {
    let (principal, capability, generation, revision, expiry) = connection
        .query_row(
            "SELECT principal_id,capability_id,capability_generation,revision,\
            expires_at \
            FROM auth_direct_capabilities \
            WHERE grant_id=?1",
            [grant_id],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, u64>(2)?,
                    row.get::<_, u64>(3)?,
                    row.get::<_, Option<i64>>(4)?,
                ))
            },
        )
        .optional()?
        .ok_or_else(|| AuthError::NotFound(format!("no capability grant {grant_id}")))?;
    Ok(AuthCapabilityGrant {
        grant_id: grant_id.parse().map_err(|_| AuthError::Unavailable)?,
        principal_id: principal.parse().map_err(|_| AuthError::Unavailable)?,
        capability: AuthCapabilityIdentity {
            capability_id: capability.into(),
            identity_generation: AuthRevision(generation.into()),
            extra: Default::default(),
        },
        revision: AuthRevision(revision.into()),
        expires_at: expiry.map(timestamp).transpose()?,
        extra: Default::default(),
    })
}

pub(super) fn read_assignments(
    connection: &Connection,
    input: &AuthRoleAssignmentsListRequest,
) -> Result<AuthRoleAssignmentsListResponse, AuthError> {
    let (cursor, limit) = page_bounds(input.page.as_ref())?;
    let mut statement = connection.prepare(
        "SELECT assignment_id \
        FROM auth_role_assignments \
        WHERE assignment_id>?1 \
        AND (?2 IS NULL OR principal_id=?2) \
        AND (?3 IS NULL OR role_id=?3) \
        ORDER BY assignment_id \
        LIMIT ?4",
    )?;
    let mut ids = statement
        .query_map(
            params![
                cursor,
                input
                    .principal_id
                    .as_ref()
                    .map(|id| requested_id(id, PRINCIPAL_KINDS))
                    .transpose()?,
                input
                    .role_id
                    .as_ref()
                    .map(|id| requested_id(id, &[IdKind::Role]))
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
            .map(|id| read_assignment(connection, id))
            .collect::<Result<Vec<_>, _>>()?,
        page: CursorPageInfo { next_cursor },
    })
}

pub(super) fn read_grants(
    connection: &Connection,
    input: &AuthCapabilityGrantsListRequest,
) -> Result<AuthCapabilityGrantsListResponse, AuthError> {
    let (cursor, limit) = page_bounds(input.page.as_ref())?;
    let mut statement = connection.prepare(
        "SELECT grant_id FROM auth_direct_capabilities \
        WHERE grant_id>?1 AND (?2 IS NULL \
        OR principal_id=?2) \
        AND (?3 IS NULL OR capability_id=?3) \
        ORDER BY grant_id LIMIT ?4",
    )?;
    let mut ids = statement
        .query_map(
            params![
                cursor,
                input
                    .principal_id
                    .as_ref()
                    .map(|id| requested_id(id, PRINCIPAL_KINDS))
                    .transpose()?,
                input.capability_id.as_ref().map(|value| value.as_ref()),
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
            .map(|id| read_grant(connection, id))
            .collect::<Result<Vec<_>, _>>()?,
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

#[allow(dead_code)]
pub(super) fn read_roles(
    connection: &Connection,
    input: &AuthPageRequest,
) -> Result<AuthRolesListResponse, AuthError> {
    read_roles_filtered(connection, input, None)
}

pub(super) fn read_roles_filtered(
    connection: &Connection,
    input: &AuthPageRequest,
    tenant_filter: Option<&str>,
) -> Result<AuthRolesListResponse, AuthError> {
    let (cursor, limit) = page_bounds(input.page.as_ref())?;
    let mut statement = connection.prepare(
        "SELECT role_id FROM auth_roles \
        WHERE state='active' \
        AND (?4 IS NULL OR tenant_id=?4) \
        AND role_id>?1 AND (?2 IS NULL \
        OR instr(lower(title),lower(?2))>0 \
        OR instr(lower(description),lower(?2))>0) \
        ORDER BY role_id LIMIT ?3",
    )?;
    let mut ids = statement
        .query_map(
            params![
                cursor,
                input.search.as_ref().map(|value| value.as_ref()),
                limit + 1,
                tenant_filter
            ],
            |row| row.get::<_, String>(0),
        )?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let next_cursor = (ids.len() > limit).then(|| ids[limit - 1].clone());
    ids.truncate(limit);
    let items = ids
        .iter()
        .map(|id| read_role(connection, id))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(CursorPage {
        items,
        page: CursorPageInfo { next_cursor },
    })
}

pub(super) fn read_role(connection: &Connection, role_id: &str) -> Result<AuthRole, AuthError> {
    let (generation, revision, title, description, assign_to_new_users, tenant_id) = connection
        .query_row(
            "SELECT identity_generation,revision,title,description,assign_to_new_users,tenant_id \
            FROM auth_roles WHERE role_id=?1 \
            AND state='active'",
            [role_id],
            |row| {
                Ok((
                    row.get::<_, u64>(0)?,
                    row.get::<_, u64>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, bool>(4)?,
                    row.get::<_, String>(5)?,
                ))
            },
        )
        .optional()?
        .ok_or_else(|| AuthError::NotFound(format!("no role {role_id}")))?;
    let mut statement = connection.prepare(
        "SELECT capability_id,capability_generation \
        FROM auth_role_capabilities \
        WHERE role_id=?1 AND role_generation=?2 \
        ORDER BY capability_id",
    )?;
    let capabilities = statement
        .query_map(params![role_id, generation], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, u64>(1)?))
        })?
        .map(|row| {
            let (id, generation) = row?;
            Ok(AuthCapabilityIdentity {
                capability_id: id.into(),
                identity_generation: AuthRevision(generation.into()),
                extra: Default::default(),
            })
        })
        .collect::<Result<Vec<_>, AuthError>>()?;
    Ok(AuthRole {
        role_id: role_id.parse().map_err(|_| AuthError::Unavailable)?,
        identity_generation: AuthRevision(generation.into()),
        revision: AuthRevision(revision.into()),
        title,
        description,
        capabilities,
        assign_to_new_users,
        tenant_id: Some(tenant_id.into()),
        extra: Default::default(),
    })
}

pub(super) fn read_capabilities(
    connection: &Connection,
    input: &AuthCapabilitiesListRequest,
) -> Result<AuthCapabilitiesListResponse, AuthError> {
    let (cursor, limit) = page_bounds(input.page.as_ref())?;
    let mut statement = connection.prepare(
        "SELECT capability_id \
        FROM auth_capability_identities \
        WHERE state='active' \
        AND capability_id>?1 \
        AND (?2 IS NULL OR api_id=?2) \
        AND (?3 IS NULL OR instr(lower(title),lower(?3))>0 \
        OR instr(lower(description),lower(?3))>0 \
        OR instr(lower(capability_id),lower(?3))>0) \
        ORDER BY capability_id \
        LIMIT ?4",
    )?;
    let mut ids = statement
        .query_map(
            params![
                cursor,
                input.api_id.as_ref().map(|value| value.as_ref()),
                input.search.as_ref().map(|value| value.as_ref()),
                limit + 1
            ],
            |row| row.get::<_, String>(0),
        )?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let next_cursor = (ids.len() > limit).then(|| ids[limit - 1].clone());
    ids.truncate(limit);
    let items = ids
        .iter()
        .map(|id| read_capability(connection, id))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(CursorPage {
        items,
        page: CursorPageInfo { next_cursor },
    })
}

pub(super) fn read_capability(
    connection: &Connection,
    capability_id: &str,
) -> Result<AuthCapabilityDefinition, AuthError> {
    let (generation, consent_revision, api_id, title, description, grants, kind) = connection
        .query_row(
            "SELECT identity_generation,consent_revision,api_id,title,\
            description,grants,kind \
            FROM auth_capability_identities \
            WHERE capability_id=?1 \
            AND state='active'",
            [capability_id],
            |row| {
                Ok((
                    row.get::<_, u64>(0)?,
                    row.get::<_, u64>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, String>(4)?,
                    row.get::<_, String>(5)?,
                    row.get::<_, String>(6)?,
                ))
            },
        )
        .optional()?
        .ok_or_else(|| AuthError::NotFound(format!("no capability {capability_id}")))?;
    let members = super::policy::current_members(connection, capability_id)?.unwrap_or_default();
    // A group allows what its current members allow.
    let mut allows = Vec::new();
    for member in if members.is_empty() {
        vec![capability_id.to_owned()]
    } else {
        members.clone()
    } {
        let mut statement = connection.prepare(
            "SELECT a.descriptor_json \
            FROM auth_capability_actions c \
            JOIN auth_capability_identities i ON i.capability_id=c.capability_id \
            AND i.identity_generation=c.identity_generation AND i.state='active' \
            JOIN auth_api_actions a ON a.api_id=c.api_id \
            AND a.generation=c.api_generation \
            AND a.action_key=c.action_key \
            WHERE c.capability_id=?1 \
            ORDER BY a.action_key",
        )?;
        for row in statement.query_map([&member], |row| row.get::<_, String>(0))? {
            let summary: AuthActionSummary = serde_json::from_str(&row?)?;
            if !allows.contains(&summary) {
                allows.push(summary);
            }
        }
    }
    Ok(AuthCapabilityDefinition {
        identity: AuthCapabilityIdentity {
            capability_id: capability_id.to_owned().into(),
            identity_generation: AuthRevision(generation.into()),
            extra: Default::default(),
        },
        consent_revision: AuthRevision(consent_revision.into()),
        api_id: api_id.into(),
        title,
        description,
        grants,
        kind: kind.into(),
        members,
        allows,
        extra: Default::default(),
    })
}

pub(super) fn read_effective_access(
    connection: &Connection,
    principal_id: &str,
    now: i64,
) -> Result<AuthEffectiveAccessResponse, AuthError> {
    let (kind, state, revision, created_at, title) = connection
        .query_row(
            "SELECT p.kind,p.state,p.version,p.created_at,coalesce(u.display_name,\
            (SELECT c.normalized_username FROM auth_local_credentials c \
            WHERE c.principal_id=p.principal_id),p.principal_id) \
            FROM auth_principals p \
            LEFT JOIN auth_user_profiles u ON u.principal_id=p.principal_id \
            WHERE p.principal_id=?1",
            [principal_id],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, u64>(2)?,
                    row.get::<_, i64>(3)?,
                    row.get::<_, String>(4)?,
                ))
            },
        )
        .optional()?
        .ok_or_else(|| AuthError::NotFound(format!("no user or service {principal_id}")))?;
    let principal = AuthPrincipal {
        principal_id: principal_id.parse().map_err(|_| AuthError::Unavailable)?,
        kind: kind.into(),
        enabled: state == "active",
        revision: AuthRevision(revision.into()),
        created_at: timestamp(created_at)?,
        title,
        extra: Default::default(),
    };
    let entitlements = super::policy::entitlements(connection, principal_id, None, now)?;
    let capabilities = entitlements
        .into_iter()
        .map(
            |(
                id,
                super::policy::Entitlement {
                    deadline,
                    sources: origins,
                },
            )| {
                let definition = read_capability(connection, &id)?;
                let sources = origins
                    .into_iter()
                    .map(|origin| {
                        let role_id = origin
                            .strip_prefix("role:")
                            .map(|value| value.parse().map_err(|_| AuthError::Unavailable))
                            .transpose()?;
                        Ok(AuthCapabilitySource {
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
                            grant_id: if origin == "direct" {
                                // Its own grant, or the grant of a group that includes it.
                                let grant_id: String = connection.query_row(
                                    "SELECT d.grant_id FROM auth_direct_capabilities d \
                                    JOIN auth_capability_identities c \
                                    ON c.capability_id=d.capability_id \
                                    AND c.identity_generation=d.capability_generation \
                                    AND c.state='active' \
                                    WHERE d.principal_id=?1 \
                                    AND (d.capability_id=?2 OR EXISTS(SELECT 1 \
                                    FROM auth_capability_group_members m \
                                    WHERE m.group_id=d.capability_id \
                                    AND m.group_generation=d.capability_generation \
                                    AND m.capability_id=?2)) \
                                    ORDER BY d.capability_id=?2 DESC LIMIT 1",
                                    params![principal_id, id],
                                    |row| row.get(0),
                                )?;
                                Some(grant_id.parse().map_err(|_| AuthError::Unavailable)?)
                            } else {
                                None
                            },
                            mapping_id: None,
                            provider_id: None,
                            extra: Default::default(),
                        })
                    })
                    .collect::<Result<Vec<_>, AuthError>>()?;
                let expires_at = deadline.map(timestamp).transpose()?;
                Ok(AuthEffectiveCapability {
                    definition,
                    sources,
                    expires_at,
                    extra: Default::default(),
                })
            },
        )
        .collect::<Result<Vec<_>, AuthError>>()?;
    Ok(AuthEffectiveAccessResponse {
        principal,
        capabilities,
        extra: Default::default(),
    })
}
