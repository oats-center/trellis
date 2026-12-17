//! The administrative capabilities: installation-wide powers in the
//! reserved `trellis.*` namespace, declared by the builtin Auth contract.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use sqlx::PgConnection;

use super::postgres::{AuthError, PostgresAuthorizationStore, SYSTEM_TENANT_ID};

/// Non-critical signed session authority extension carrying the caller's
/// system vs. per-tenant administrative scope for `trellis.console` and `trellis.cli`.
pub(crate) const ADMIN_SCOPE_EXTENSION: &str = "trellis.adminScope.v1";

/// Signed administrative scope summary emitted on Console and CLI sessions.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct AdminScope {
    /// True if the principal holds any installation-wide (`system`) admin capability.
    pub(crate) system: bool,
    /// Map of `tenant_id` -> sorted list of workspace-scopable administrative
    /// capabilities held by the principal in that tenant.
    pub(crate) tenants: BTreeMap<String, Vec<String>>,
}

/// Capabilities that may ONLY be held via the `'system'` tenant (installation-wide).
pub(crate) const SYSTEM_ONLY_CAPABILITIES: [&str; 7] = [
    "trellis.auth.v1:accounts.read",
    "trellis.auth.v1:accounts.manage",
    "trellis.auth.v1:platform.manage",
    "trellis.auth.v1:config.manage",
    "trellis.auth.v1:config.manageSecrets",
    "trellis.auth.v1:accountFlows.deliver",
    "trellis.auth.v1:administration",
];

/// Verifies that a verified RPC/Live caller's `trellis.adminScope.v1` session
/// authority extension authorizes `required_capability` in `tenant_id`.
pub(crate) fn verify_caller_tenant_scope(
    context: &trellis_rs::service::RequestContext,
    tenant_id: &str,
    required_capability: &str,
) -> Result<(), trellis_rs::service::ServerError> {
    let denied = || {
        trellis_rs::service::ServerError::DeclaredRpc(trellis_rs::service::DeclaredRpcError::new(
            "Forbidden",
            format!("not authorized for tenant '{tenant_id}'"),
            [("code", serde_json::json!("forbidden"))],
        ))
    };
    let verified = context.verified_request().ok_or_else(denied)?;
    let authority = verified.authority().authority();
    let Some(raw) = authority.extensions.get(ADMIN_SCOPE_EXTENSION) else {
        // Non-Console/CLI sessions only have access to the tenant they connected to.
        return if tenant_id == "default" {
            Ok(())
        } else {
            Err(denied())
        };
    };
    let scope: AdminScope = serde_json::from_value(raw.clone()).map_err(|_| denied())?;
    if scope.system {
        return Ok(());
    }
    if tenant_id == "default" && scope.tenants.is_empty() {
        return Ok(());
    }
    if is_system_only_capability(required_capability) || tenant_id == SYSTEM_TENANT_ID {
        return Err(denied());
    }
    if scope
        .tenants
        .get(tenant_id)
        .is_some_and(|caps| caps.iter().any(|c| c == required_capability))
    {
        return Ok(());
    }
    Err(denied())
}

/// Returns true if `capability` is strictly installation-wide (`system` tenant only).
pub(crate) fn is_system_only_capability(capability: &str) -> bool {
    SYSTEM_ONLY_CAPABILITIES.contains(&capability)
}

/// Returns true if `capability` is a workspace-scopable administrative capability.
pub(crate) fn is_workspace_scopable_admin(capability: &str) -> bool {
    if is_system_only_capability(capability) {
        return false;
    }
    is_administrative(capability)
        || capability.starts_with("trellis.jobs.v1:")
        || capability.starts_with("trellis.events.v1:")
        || capability.starts_with("trellis.health.v1:")
        || capability.starts_with("trellis.webhooks.v1:")
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Administration {
    ReadAccounts,
    ManageAccounts,
    ManagePrincipals,
    ManageRoles,
    AcceptApis,
    ForceReplaceApis,
    ManageClients,
    ManagePlatform,
    ReadConfig,
    ManageConfig,
    ManageConfigSecrets,
    InspectResourceData,
}

impl Administration {
    pub(crate) const ALL: [Self; 12] = [
        Self::ReadAccounts,
        Self::ManageAccounts,
        Self::ManagePrincipals,
        Self::ManageRoles,
        Self::AcceptApis,
        Self::ForceReplaceApis,
        Self::ManageClients,
        Self::ManagePlatform,
        Self::ReadConfig,
        Self::ManageConfig,
        Self::ManageConfigSecrets,
        Self::InspectResourceData,
    ];

    pub(crate) fn capability_id(self) -> &'static str {
        match self {
            Self::ReadAccounts => "trellis.auth.v1:accounts.read",
            Self::ManageAccounts => "trellis.auth.v1:accounts.manage",
            Self::ManagePrincipals => "trellis.auth.v1:users.manage",
            Self::ManageRoles => "trellis.auth.v1:roles.manage",
            Self::AcceptApis => "trellis.auth.v1:apis.accept",
            Self::ForceReplaceApis => "trellis.auth.v1:apis.forceReplace",
            Self::ManageClients => "trellis.auth.v1:clients.manage",
            Self::ManagePlatform => "trellis.auth.v1:platform.manage",
            Self::ReadConfig => "trellis.auth.v1:config.read",
            Self::ManageConfig => "trellis.auth.v1:config.manage",
            Self::ManageConfigSecrets => "trellis.auth.v1:config.manageSecrets",
            Self::InspectResourceData => "trellis.auth.v1:resources.inspectData",
        }
    }
}

/// Whether a capability ID is one of the administrative capabilities.
pub(crate) fn is_administrative(capability: &str) -> bool {
    Administration::ALL
        .iter()
        .any(|administration| administration.capability_id() == capability)
}

/// Whether a capability is administrative, or a group contains one.
pub(super) async fn administrative(conn: &mut PgConnection, id: &str) -> Result<bool, AuthError> {
    if is_administrative(id) {
        return Ok(true);
    }
    Ok(super::policy::current_members(conn, id)
        .await?
        .is_some_and(|members| members.iter().any(|member| is_administrative(member))))
}

impl PostgresAuthorizationStore {
    /// Recheck inside the mutation's transaction that `actor` still holds
    /// `administration` through a live entitlement path: a direct grant, a role,
    /// or an identity-provider mapping under any of their active logins.
    pub(super) async fn require_administration(
        conn: &mut PgConnection,
        actor: &str,
        administration: Administration,
    ) -> Result<(), AuthError> {
        if holds(conn, actor, administration.capability_id()).await? {
            Ok(())
        } else {
            Err(AuthError::Denied)
        }
    }

    /// Managing accounts reaches every user account except the default
    /// administrator's, which only that administrator may act on. Holders of
    /// `accounts.manage` are administrators: what the target account holds
    /// does not limit them.
    pub(super) async fn require_account_access(
        conn: &mut PgConnection,
        actor: &str,
        target: &str,
    ) -> Result<(), AuthError> {
        Self::require_administration(conn, actor, Administration::ManageAccounts).await?;
        let protected: bool = sqlx::query_scalar(
            "SELECT COALESCE(bootstrap_admin_principal_id = $1, FALSE) \
             FROM trellis_platform.installation WHERE id = 1",
        )
        .bind(target)
        .fetch_one(&mut *conn)
        .await?;
        if protected && target != actor {
            return Err(AuthError::Denied);
        }
        Ok(())
    }

    /// Recheck inside the caller's transaction that `actor` still holds
    /// `capability` through an active principal and live entitlement path.
    pub(super) async fn require_capability(
        conn: &mut PgConnection,
        actor: &str,
        capability: &str,
    ) -> Result<(), AuthError> {
        if holds(conn, actor, capability).await? {
            Ok(())
        } else {
            Err(AuthError::Denied)
        }
    }

    /// Returns true if `actor` holds `administration` at installation (`system`) scope.
    pub(crate) async fn holds_system_administration(
        conn: &mut PgConnection,
        actor: &str,
        administration: Administration,
    ) -> Result<bool, AuthError> {
        holds_in_tenant(
            conn,
            actor,
            SYSTEM_TENANT_ID,
            administration.capability_id(),
        )
        .await
    }

    /// Requires that `actor` holds `capability` either at installation (`system`)
    /// scope OR as a workspace-scoped entitlement in `tenant_id`.
    /// System-Only capabilities always require `system` scope.
    pub(crate) async fn require_tenant_capability(
        conn: &mut PgConnection,
        actor: &str,
        tenant_id: &str,
        capability: &str,
    ) -> Result<bool, AuthError> {
        if holds_in_tenant(conn, actor, SYSTEM_TENANT_ID, capability).await? {
            return Ok(true);
        }
        if is_system_only_capability(capability) || tenant_id == SYSTEM_TENANT_ID {
            return Err(AuthError::Denied);
        }
        if holds_in_tenant(conn, actor, tenant_id, capability).await? {
            return Ok(false);
        }
        Err(AuthError::Denied)
    }

    /// Requires that `actor` holds `administration` either at installation (`system`)
    /// scope OR as a workspace-scoped entitlement in `tenant_id`.
    /// System-Only capabilities always require `system` scope.
    pub(crate) async fn require_tenant_administration(
        conn: &mut PgConnection,
        actor: &str,
        tenant_id: &str,
        administration: Administration,
    ) -> Result<(), AuthError> {
        Self::require_tenant_capability(conn, actor, tenant_id, administration.capability_id())
            .await
            .map(|_| ())
    }

    /// Returns the set of workspace tenant IDs where `actor` holds `administration`
    /// (empty if none; system admins should be checked via `holds_system_administration`).
    pub(crate) async fn administered_tenants_for(
        conn: &mut PgConnection,
        actor: &str,
        administration: Administration,
    ) -> Result<BTreeSet<String>, AuthError> {
        let cap = administration.capability_id();
        let scope = load_admin_scope(conn, actor, crate::clock::unix_now()).await?;
        let mut out = BTreeSet::new();
        for (tid, caps) in scope.tenants {
            if caps.iter().any(|c| c == cap) {
                out.insert(tid);
            }
        }
        Ok(out)
    }

    /// Returns true if `target_principal_id` is the bootstrap administrator,
    /// holds any `'system'` role/direct grant, or holds any role/grant in a
    /// tenant outside `allowed_tenants`.
    pub(crate) async fn user_has_access_outside_tenants(
        conn: &mut PgConnection,
        target_principal_id: &str,
        allowed_tenants: &BTreeSet<String>,
        now: i64,
    ) -> Result<bool, AuthError> {
        let is_bootstrap: bool = sqlx::query_scalar(
            "SELECT COALESCE(bootstrap_admin_principal_id = $1, FALSE) \
             FROM trellis_platform.installation WHERE id = 1",
        )
        .bind(target_principal_id)
        .fetch_one(&mut *conn)
        .await?;
        if is_bootstrap {
            return Ok(true);
        }
        let direct_tenants: Vec<String> = sqlx::query_scalar(
            "SELECT DISTINCT tenant_id FROM trellis_platform.direct_capabilities \
             WHERE principal_id = $1 AND (expires_at IS NULL OR expires_at > $2)",
        )
        .bind(target_principal_id)
        .bind(now)
        .fetch_all(&mut *conn)
        .await?;
        for tid in direct_tenants {
            if tid == SYSTEM_TENANT_ID || !allowed_tenants.contains(&tid) {
                return Ok(true);
            }
        }
        let role_tenants: Vec<String> = sqlx::query_scalar(
            "SELECT DISTINCT ra.tenant_id \
             FROM trellis_platform.role_assignments ra \
             JOIN trellis_platform.roles r \
               ON r.role_id = ra.role_id AND r.identity_generation = ra.role_generation \
             WHERE ra.principal_id = $1 \
               AND (ra.expires_at IS NULL OR ra.expires_at > $2) \
               AND r.state = 'active'",
        )
        .bind(target_principal_id)
        .bind(now)
        .fetch_all(&mut *conn)
        .await?;
        for tid in role_tenants {
            if tid == SYSTEM_TENANT_ID || !allowed_tenants.contains(&tid) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Changing who holds an administrative capability is itself the power to
    /// manage the platform.
    pub(super) async fn require_platform_for<'a>(
        conn: &mut PgConnection,
        actor: &str,
        capabilities: impl IntoIterator<Item = &'a str>,
    ) -> Result<(), AuthError> {
        for capability in capabilities {
            if administrative(conn, capability).await? {
                return Self::require_administration(conn, actor, Administration::ManagePlatform)
                    .await;
            }
        }
        Ok(())
    }
}

async fn holds(conn: &mut PgConnection, actor: &str, capability: &str) -> Result<bool, AuthError> {
    let active: Option<bool> = sqlx::query_scalar(
        "SELECT state = 'active' FROM trellis_platform.principals WHERE principal_id = $1",
    )
    .bind(actor)
    .fetch_optional(&mut *conn)
    .await?;
    Ok(active == Some(true) && held(conn, actor).await?.contains(capability))
}

/// Every capability `principal` holds through a direct grant, a role, or an
/// identity-provider mapping under any of their active logins, whatever the
/// account's state.
async fn held(conn: &mut PgConnection, principal: &str) -> Result<BTreeSet<String>, AuthError> {
    let now = crate::clock::unix_now();
    let mut logins: Vec<Option<String>> = vec![None];
    let active_logins: Vec<String> = sqlx::query_scalar(
        "SELECT login_session_id FROM trellis_platform.login_sessions \
         WHERE principal_id = $1 AND revoked_at IS NULL AND expires_at > $2",
    )
    .bind(principal)
    .bind(now)
    .fetch_all(&mut *conn)
    .await?;
    logins.extend(active_logins.into_iter().map(Some));
    let mut capabilities = BTreeSet::new();
    for login in logins {
        for (cap, ent) in
            super::policy::entitlements(conn, principal, login.as_deref(), now).await?
        {
            if ent.sources.iter().any(|s| !s.starts_with("tenant:")) {
                capabilities.insert(cap);
            }
        }
    }
    Ok(capabilities)
}

async fn holds_in_tenant(
    conn: &mut PgConnection,
    actor: &str,
    tenant_id: &str,
    capability: &str,
) -> Result<bool, AuthError> {
    let now = crate::clock::unix_now();
    let active: Option<bool> = sqlx::query_scalar(
        "SELECT state = 'active' FROM trellis_platform.principals WHERE principal_id = $1",
    )
    .bind(actor)
    .fetch_optional(&mut *conn)
    .await?;
    if active != Some(true) {
        return Ok(false);
    }
    if tenant_id == SYSTEM_TENANT_ID {
        let is_bootstrap: bool = sqlx::query_scalar(
            "SELECT COALESCE(bootstrap_admin_principal_id = $1, FALSE) \
             FROM trellis_platform.installation WHERE id = 1",
        )
        .bind(actor)
        .fetch_one(&mut *conn)
        .await?;
        if is_bootstrap {
            return Ok(true);
        }
        let direct: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM trellis_platform.direct_capabilities \
             WHERE tenant_id = 'system' AND principal_id = $1 AND capability_id = $2 \
               AND (expires_at IS NULL OR expires_at > $3))",
        )
        .bind(actor)
        .bind(capability)
        .bind(now)
        .fetch_one(&mut *conn)
        .await?;
        if direct {
            return Ok(true);
        }
        let caps: Vec<String> = sqlx::query_scalar(
            "SELECT UNNEST(r.capability_ids) \
             FROM trellis_platform.role_assignments ra \
             JOIN trellis_platform.roles r \
               ON r.role_id = ra.role_id AND r.identity_generation = ra.role_generation \
             WHERE ra.principal_id = $1 \
               AND (ra.expires_at IS NULL OR ra.expires_at > $2) \
               AND r.state = 'active' AND ra.tenant_id = 'system'",
        )
        .bind(actor)
        .bind(now)
        .fetch_all(&mut *conn)
        .await?;
        let expanded = super::policy::with_members(conn, caps).await?;
        if expanded.iter().any(|c| c == capability) {
            return Ok(true);
        }
        // Fall back to OIDC-mapped roles in 'system' when actor has no non-system role.
        let has_workspace_role: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM trellis_platform.role_assignments ra \
             JOIN trellis_platform.roles r \
               ON r.role_id = ra.role_id AND r.identity_generation = ra.role_generation \
             WHERE ra.principal_id = $1 \
               AND (ra.expires_at IS NULL OR ra.expires_at > $2) \
               AND r.state = 'active' AND ra.tenant_id != 'system')",
        )
        .bind(actor)
        .bind(now)
        .fetch_one(&mut *conn)
        .await?;
        return Ok(!has_workspace_role && held(conn, actor).await?.contains(capability));
    }
    // Non-system workspace tenant: check direct grants and workspace role assignments.
    let direct: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM trellis_platform.direct_capabilities \
         WHERE tenant_id = $1 AND principal_id = $2 AND capability_id = $3 \
           AND (expires_at IS NULL OR expires_at > $4))",
    )
    .bind(tenant_id)
    .bind(actor)
    .bind(capability)
    .bind(now)
    .fetch_one(&mut *conn)
    .await?;
    if direct {
        return Ok(true);
    }
    let caps: Vec<String> = sqlx::query_scalar(
        "SELECT UNNEST(r.capability_ids) \
         FROM trellis_platform.role_assignments ra \
         JOIN trellis_platform.roles r \
           ON r.role_id = ra.role_id AND r.identity_generation = ra.role_generation \
         WHERE ra.principal_id = $1 \
           AND (ra.expires_at IS NULL OR ra.expires_at > $2) \
           AND r.state = 'active' AND ra.tenant_id = $3",
    )
    .bind(actor)
    .bind(now)
    .bind(tenant_id)
    .fetch_all(&mut *conn)
    .await?;
    let expanded = super::policy::with_members(conn, caps).await?;
    Ok(expanded.iter().any(|c| c == capability))
}

/// Computes the signed `trellis.adminScope.v1` summary for `principal_id`
/// directly from `role_assignments JOIN roles` and `direct_capabilities`.
pub(crate) async fn load_admin_scope(
    conn: &mut PgConnection,
    principal_id: &str,
    now: i64,
) -> Result<AdminScope, AuthError> {
    let mut system = false;
    for admin in Administration::ALL {
        // Exact account lookup must not widen a workspace operator's tenant scope.
        if admin == Administration::ReadAccounts {
            continue;
        }
        if PostgresAuthorizationStore::holds_system_administration(conn, principal_id, admin)
            .await?
        {
            system = true;
            break;
        }
    }
    let mut tenant_sets: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    // 1. Workspace role assignments across all non-system tenants.
    let role_rows: Vec<(String, String)> = sqlx::query_as(
        "SELECT ra.tenant_id, UNNEST(r.capability_ids) \
         FROM trellis_platform.role_assignments ra \
         JOIN trellis_platform.roles r \
           ON r.role_id = ra.role_id AND r.identity_generation = ra.role_generation \
         WHERE ra.principal_id = $1 \
           AND (ra.expires_at IS NULL OR ra.expires_at > $2) \
           AND r.state = 'active' AND ra.tenant_id != 'system'",
    )
    .bind(principal_id)
    .bind(now)
    .fetch_all(&mut *conn)
    .await?;
    for (tid, cap) in role_rows {
        let expanded = super::policy::with_members(conn, vec![cap]).await?;
        let entry = tenant_sets.entry(tid).or_default();
        for c in expanded {
            if is_workspace_scopable_admin(&c) {
                entry.insert(c);
            }
        }
    }
    // 2. Direct capability grants across all non-system tenants.
    let direct_rows: Vec<(String, String)> = sqlx::query_as(
        "SELECT d.tenant_id, c.capability_id \
         FROM trellis_platform.direct_capabilities d \
         JOIN trellis_platform.capability_identities c \
           ON c.tenant_id = d.capability_tenant_id \
          AND c.capability_id = d.capability_id \
          AND c.identity_generation = d.capability_generation \
         WHERE d.principal_id = $1 AND c.state = 'active' \
           AND d.tenant_id != 'system' \
           AND (d.expires_at IS NULL OR d.expires_at > $2)",
    )
    .bind(principal_id)
    .bind(now)
    .fetch_all(&mut *conn)
    .await?;
    for (tid, cap) in direct_rows {
        let expanded = super::policy::with_members(conn, vec![cap]).await?;
        let entry = tenant_sets.entry(tid).or_default();
        for c in expanded {
            if is_workspace_scopable_admin(&c) {
                entry.insert(c);
            }
        }
    }
    let tenants = tenant_sets
        .into_iter()
        .filter(|(_, caps)| !caps.is_empty())
        .map(|(tid, caps)| (tid, caps.into_iter().collect()))
        .collect();
    Ok(AdminScope { system, tenants })
}
