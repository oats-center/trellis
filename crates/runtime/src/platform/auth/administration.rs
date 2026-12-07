//! The administrative capabilities: installation-wide powers in the
//! reserved `trellis.*` namespace, declared by the builtin Auth contract.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use super::sqlite::{AuthError, Connection, SqliteAuthorizationStore};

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
pub(crate) const SYSTEM_ONLY_CAPABILITIES: [&str; 6] = [
    "trellis.auth.v1:accounts.manage",
    "trellis.auth.v1:platform.manage",
    "trellis.auth.v1:config.manage",
    "trellis.auth.v1:config.manageSecrets",
    "trellis.auth.v1:accountFlows.deliver",
    "trellis.auth.v1:administration",
];

/// Verifies that a verified RPC/Live caller's `trellis.adminScope.v1` session
/// authority extension authorizes `required_capability` in `tenant_id`.
#[allow(dead_code)]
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
    if is_system_only_capability(required_capability) || tenant_id == "system" {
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
    pub(crate) const ALL: [Self; 11] = [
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
pub(super) fn administrative(connection: &Connection, id: &str) -> Result<bool, AuthError> {
    Ok(is_administrative(id)
        || super::policy::current_members(connection, id)?
            .is_some_and(|members| members.iter().any(|member| is_administrative(member))))
}

impl SqliteAuthorizationStore {
    /// Recheck inside the mutation's transaction that `actor` still holds
    /// `administration` through a live entitlement path: a direct grant, a role,
    /// or an identity-provider mapping under any of their active logins.
    pub(super) fn require_administration(
        connection: &Connection,
        actor: &str,
        administration: Administration,
    ) -> Result<(), AuthError> {
        if holds(connection, actor, administration.capability_id())? {
            Ok(())
        } else {
            Err(AuthError::Denied)
        }
    }

    /// Managing accounts reaches every user account except the default
    /// administrator's, which only that administrator may act on. Holders of
    /// `accounts.manage` are administrators: what the target account holds
    /// does not limit them.
    pub(super) fn require_account_access(
        connection: &Connection,
        actor: &str,
        target: &str,
    ) -> Result<(), AuthError> {
        Self::require_administration(connection, actor, Administration::ManageAccounts)?;
        let protected: bool = connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM auth_bootstrap_administrator WHERE principal_id=?1)",
            [target],
            |row| row.get(0),
        )?;
        if protected && target != actor {
            return Err(AuthError::Denied);
        }
        Ok(())
    }

    /// Recheck inside the caller's transaction that `actor` still holds
    /// `capability` through an active principal and live entitlement path.
    pub(super) fn require_capability(
        connection: &Connection,
        actor: &str,
        capability: &str,
    ) -> Result<(), AuthError> {
        if holds(connection, actor, capability)? {
            Ok(())
        } else {
            Err(AuthError::Denied)
        }
    }

    /// Returns true if `actor` holds `administration` at installation (`system`) scope.
    pub(crate) fn holds_system_administration(
        connection: &Connection,
        actor: &str,
        administration: Administration,
    ) -> Result<bool, AuthError> {
        holds_in_tenant(connection, actor, "system", administration.capability_id())
    }

    /// Requires that `actor` holds `capability` either at installation (`system`)
    /// scope OR as a workspace-scoped entitlement in `tenant_id`.
    /// System-Only capabilities always require `system` scope.
    pub(crate) fn require_tenant_capability(
        connection: &Connection,
        actor: &str,
        tenant_id: &str,
        capability: &str,
    ) -> Result<bool, AuthError> {
        if holds_in_tenant(connection, actor, "system", capability)? {
            return Ok(true);
        }
        if is_system_only_capability(capability) || tenant_id == "system" {
            return Err(AuthError::Denied);
        }
        if holds_in_tenant(connection, actor, tenant_id, capability)? {
            return Ok(false);
        }
        Err(AuthError::Denied)
    }

    /// Requires that `actor` holds `administration` either at installation (`system`)
    /// scope OR as a workspace-scoped entitlement in `tenant_id`.
    /// System-Only capabilities always require `system` scope.
    #[allow(dead_code)]
    pub(crate) fn require_tenant_administration(
        connection: &Connection,
        actor: &str,
        tenant_id: &str,
        administration: Administration,
    ) -> Result<(), AuthError> {
        Self::require_tenant_capability(
            connection,
            actor,
            tenant_id,
            administration.capability_id(),
        )
        .map(|_| ())
    }

    /// Returns the set of workspace tenant IDs where `actor` holds `administration`
    /// (empty if none; system admins should be checked via `holds_system_administration`).
    pub(crate) fn administered_tenants_for(
        connection: &Connection,
        actor: &str,
        administration: Administration,
    ) -> Result<BTreeSet<String>, AuthError> {
        let cap = administration.capability_id();
        let scope = load_admin_scope(connection, actor, crate::clock::unix_now())?;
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
    pub(crate) fn user_has_access_outside_tenants(
        connection: &Connection,
        target_principal_id: &str,
        allowed_tenants: &BTreeSet<String>,
        now: i64,
    ) -> Result<bool, AuthError> {
        let is_bootstrap: bool = connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM auth_bootstrap_administrator WHERE principal_id=?1)",
            [target_principal_id],
            |row| row.get(0),
        )?;
        if is_bootstrap {
            return Ok(true);
        }
        // Any direct capability grant on root_store is installation-level.
        let has_direct_grant: bool = connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM auth_direct_capabilities \
             WHERE principal_id=?1 AND (expires_at IS NULL OR expires_at>?2))",
            rusqlite::params![target_principal_id, now],
            |row| row.get(0),
        )?;
        if has_direct_grant {
            return Ok(true);
        }
        // Check all active role assignments in root_store (both 'system' and 'default').
        let mut stmt = connection.prepare(
            "SELECT DISTINCT r.tenant_id \
             FROM auth_role_assignments ra \
             JOIN auth_roles r ON r.role_id = ra.role_id AND r.identity_generation = ra.role_generation \
             WHERE ra.principal_id = ?1 AND (ra.expires_at IS NULL OR ra.expires_at > ?2) AND r.state = 'active'",
        )?;
        let role_tenants = stmt
            .query_map(rusqlite::params![target_principal_id, now], |row| {
                row.get::<_, String>(0)
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        for tid in role_tenants {
            if tid == "system" || !allowed_tenants.contains(&tid) {
                return Ok(true);
            }
        }
        // Check synced tenant admin entitlements in other tenants.
        let mut tstmt = connection.prepare(
            "SELECT DISTINCT tenant_id FROM auth_tenant_admin_entitlements \
             WHERE principal_id = ?1 AND (expires_at IS NULL OR expires_at > ?2)",
        )?;
        let ent_tenants = tstmt
            .query_map(rusqlite::params![target_principal_id, now], |row| {
                row.get::<_, String>(0)
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        for tid in ent_tenants {
            if tid == "system" || !allowed_tenants.contains(&tid) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Changing who holds an administrative capability is itself the power to
    /// manage the platform.
    pub(super) fn require_platform_for<'a>(
        connection: &Connection,
        actor: &str,
        capabilities: impl IntoIterator<Item = &'a str>,
    ) -> Result<(), AuthError> {
        for capability in capabilities {
            if administrative(connection, capability)? {
                return Self::require_administration(
                    connection,
                    actor,
                    Administration::ManagePlatform,
                );
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug)]
struct DelegatedTenantAuth {
    actor: String,
    capability: String,
    is_system_admin: bool,
}

std::thread_local! {
    static DELEGATED_TENANT_AUTH: std::cell::RefCell<Option<DelegatedTenantAuth>> =
        const { std::cell::RefCell::new(None) };
}

/// Runs `f` on the current synchronous blocking thread with a scoped delegated
/// tenant authorization for `(actor, capability)` that was already verified
/// against `root_store` via `require_tenant_capability`. Cleared on `Drop`.
pub(crate) fn with_delegated_tenant_auth<T>(
    actor: &str,
    capability: &str,
    is_system_admin: bool,
    f: impl FnOnce() -> T,
) -> T {
    struct Guard(Option<DelegatedTenantAuth>);
    impl Drop for Guard {
        fn drop(&mut self) {
            DELEGATED_TENANT_AUTH.with(|cell| {
                *cell.borrow_mut() = self.0.take();
            });
        }
    }
    let prev = DELEGATED_TENANT_AUTH.with(|cell| {
        cell.borrow_mut().replace(DelegatedTenantAuth {
            actor: actor.to_owned(),
            capability: capability.to_owned(),
            is_system_admin,
        })
    });
    let _guard = Guard(prev);
    f()
}

fn holds(connection: &Connection, actor: &str, capability: &str) -> Result<bool, AuthError> {
    if DELEGATED_TENANT_AUTH.with(|cell| {
        cell.borrow().as_ref().is_some_and(|delegated| {
            delegated.actor == actor
                && (delegated.is_system_admin || delegated.capability == capability)
        })
    }) {
        return Ok(true);
    }
    use rusqlite::OptionalExtension as _;
    let active: Option<bool> = connection
        .query_row(
            "SELECT state='active' FROM auth_principals WHERE principal_id=?1",
            [actor],
            |row| row.get(0),
        )
        .optional()?;
    Ok(active == Some(true) && held(connection, actor)?.contains(capability))
}

/// Every capability `principal` holds through a direct grant, a role, or an
/// identity-provider mapping under any of their active logins, whatever the
/// account's state.
fn held(connection: &Connection, principal: &str) -> Result<BTreeSet<String>, AuthError> {
    let now = crate::clock::unix_now();
    let mut logins: Vec<Option<String>> = vec![None];
    logins.extend(
        connection
            .prepare(
                "SELECT login_session_id FROM auth_login_sessions \
                WHERE principal_id=?1 AND revoked_at IS NULL AND expires_at>?2",
            )?
            .query_map(rusqlite::params![principal, now], |row| row.get(0))?
            .collect::<rusqlite::Result<Vec<String>>>()?
            .into_iter()
            .map(Some),
    );
    let mut capabilities = BTreeSet::new();
    for login in logins {
        for (cap, ent) in super::policy::entitlements(connection, principal, login.as_deref(), now)?
        {
            // Synced workspace-tenant admin entitlements (`tenant:<id>`) never grant
            // installation-wide administration in `root_store`.
            if ent.sources.iter().any(|s| !s.starts_with("tenant:")) {
                capabilities.insert(cap);
            }
        }
    }
    Ok(capabilities)
}

fn holds_in_tenant(
    connection: &Connection,
    actor: &str,
    tenant_id: &str,
    capability: &str,
) -> Result<bool, AuthError> {
    use rusqlite::OptionalExtension as _;
    let now = crate::clock::unix_now();
    let active: Option<bool> = connection
        .query_row(
            "SELECT state='active' FROM auth_principals WHERE principal_id=?1",
            [actor],
            |row| row.get(0),
        )
        .optional()?;
    if active != Some(true) {
        return Ok(false);
    }
    if tenant_id == "system" {
        // Bootstrap administrator always holds system administration.
        let is_bootstrap: bool = connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM auth_bootstrap_administrator WHERE principal_id=?1)",
            [actor],
            |row| row.get(0),
        )?;
        if is_bootstrap {
            return Ok(true);
        }
        // Direct grants on root_store are installation-wide.
        let direct: bool = connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM auth_direct_capabilities \
             WHERE principal_id=?1 AND capability_id=?2 \
               AND (expires_at IS NULL OR expires_at>?3))",
            rusqlite::params![actor, capability, now],
            |row| row.get(0),
        )?;
        if direct {
            return Ok(true);
        }
        // Check 'system' roles assigned to actor (including capability groups).
        let mut stmt = connection.prepare(
            "SELECT rc.capability_id \
             FROM auth_role_assignments ra \
             JOIN auth_roles r ON r.role_id = ra.role_id AND r.identity_generation = ra.role_generation \
             JOIN auth_role_capabilities rc ON rc.role_id = r.role_id AND rc.role_generation = r.identity_generation \
             WHERE ra.principal_id = ?1 AND (ra.expires_at IS NULL OR ra.expires_at > ?2) \
               AND r.state = 'active' AND r.tenant_id = 'system'",
        )?;
        let caps = stmt
            .query_map(rusqlite::params![actor, now], |row| row.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let expanded = super::policy::with_members(connection, caps)?;
        if expanded.iter().any(|c| c == capability) {
            return Ok(true);
        }
        // Also fall back to OIDC-mapped roles in 'system' (when actor has no
        // non-system role supplying it).
        return Ok(held(connection, actor)?.contains(capability)
            && !connection.query_row(
                "SELECT EXISTS(SELECT 1 FROM auth_role_assignments ra \
                 JOIN auth_roles r ON r.role_id = ra.role_id AND r.identity_generation = ra.role_generation \
                 WHERE ra.principal_id = ?1 AND (ra.expires_at IS NULL OR ra.expires_at > ?2) \
                   AND r.state = 'active' AND r.tenant_id != 'system')",
                rusqlite::params![actor, now],
                |row| row.get::<_, bool>(0),
            )?);
    }
    // Non-system workspace tenant: check synced auth_tenant_admin_entitlements AND
    // local workspace roles in root_store (for 'default').
    let synced: bool = connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM auth_tenant_admin_entitlements \
         WHERE principal_id=?1 AND tenant_id=?2 AND capability_id=?3 \
           AND (expires_at IS NULL OR expires_at>?4))",
        rusqlite::params![actor, tenant_id, capability, now],
        |row| row.get(0),
    )?;
    if synced {
        return Ok(true);
    }
    let mut stmt = connection.prepare(
        "SELECT rc.capability_id \
         FROM auth_role_assignments ra \
         JOIN auth_roles r ON r.role_id = ra.role_id AND r.identity_generation = ra.role_generation \
         JOIN auth_role_capabilities rc ON rc.role_id = r.role_id AND rc.role_generation = r.identity_generation \
         WHERE ra.principal_id = ?1 AND (ra.expires_at IS NULL OR ra.expires_at > ?2) \
           AND r.state = 'active' AND r.tenant_id = ?3",
    )?;
    let caps = stmt
        .query_map(rusqlite::params![actor, now, tenant_id], |row| {
            row.get::<_, String>(0)
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let expanded = super::policy::with_members(connection, caps)?;
    Ok(expanded.iter().any(|c| c == capability))
}

/// Computes the signed `trellis.adminScope.v1` summary for `principal_id`.
pub(crate) fn load_admin_scope(
    connection: &Connection,
    principal_id: &str,
    now: i64,
) -> Result<AdminScope, AuthError> {
    let mut system = false;
    for admin in Administration::ALL {
        if SqliteAuthorizationStore::holds_system_administration(connection, principal_id, admin)? {
            system = true;
            break;
        }
    }
    let mut tenant_sets: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    // 1. Synced entitlements from non-default tenant cells
    let mut stmt = connection.prepare(
        "SELECT tenant_id, capability_id FROM auth_tenant_admin_entitlements \
         WHERE principal_id = ?1 AND (expires_at IS NULL OR expires_at > ?2) \
         ORDER BY tenant_id, capability_id",
    )?;
    let rows = stmt
        .query_map(rusqlite::params![principal_id, now], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for (tid, cap) in rows {
        if tid == "system" {
            continue;
        }
        if is_workspace_scopable_admin(&cap) {
            tenant_sets.entry(tid).or_default().insert(cap);
        }
    }
    // 2. Workspace roles stored directly in root_store (e.g., `default`)
    let mut rstmt = connection.prepare(
        "SELECT r.tenant_id, rc.capability_id \
         FROM auth_role_assignments ra \
         JOIN auth_roles r ON r.role_id = ra.role_id AND r.identity_generation = ra.role_generation \
         JOIN auth_role_capabilities rc ON rc.role_id = r.role_id AND rc.role_generation = r.identity_generation \
         WHERE ra.principal_id = ?1 AND (ra.expires_at IS NULL OR ra.expires_at > ?2) \
           AND r.state = 'active' AND r.tenant_id != 'system'",
    )?;
    let rrows = rstmt
        .query_map(rusqlite::params![principal_id, now], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for (tid, cap) in rrows {
        let expanded = super::policy::with_members(connection, vec![cap])?;
        let entry = tenant_sets.entry(tid).or_default();
        for c in expanded {
            if is_workspace_scopable_admin(&c) {
                entry.insert(c);
            }
        }
    }
    // 3. Direct capability grants stored in root_store (scoped to `default`)
    let mut gstmt = connection.prepare(
        "SELECT c.capability_id FROM auth_direct_capabilities d \
         JOIN auth_capability_identities c \
           ON c.capability_id = d.capability_id AND c.identity_generation = d.capability_generation \
         WHERE d.principal_id = ?1 AND c.state = 'active' \
           AND (d.expires_at IS NULL OR d.expires_at > ?2)",
    )?;
    let grows = gstmt
        .query_map(rusqlite::params![principal_id, now], |row| {
            row.get::<_, String>(0)
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    if !grows.is_empty() {
        let expanded = super::policy::with_members(connection, grows)?;
        let entry = tenant_sets.entry("default".to_owned()).or_default();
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

/// Syncs workspace-scopable administrative entitlements from `source` (a
/// `TenantCell`'s `platform.sqlite`) into `root`'s `auth_tenant_admin_entitlements`.
#[allow(dead_code)]
pub(crate) fn sync_tenant_admin_entitlements(
    root: &SqliteAuthorizationStore,
    tenant_id: &str,
    source: &SqliteAuthorizationStore,
    now: i64,
) -> Result<(), AuthError> {
    if tenant_id == "system" {
        return Ok(());
    }
    let summary: BTreeMap<String, Vec<String>> = source.read(|conn| {
        let mut by_principal: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        let mut stmt = conn.prepare(
            "SELECT ra.principal_id, rc.capability_id \
             FROM auth_role_assignments ra \
             JOIN auth_roles r ON r.role_id = ra.role_id AND r.identity_generation = ra.role_generation \
             JOIN auth_role_capabilities rc ON rc.role_id = r.role_id AND rc.role_generation = r.identity_generation \
             JOIN auth_principals p ON p.principal_id = ra.principal_id \
             WHERE (ra.expires_at IS NULL OR ra.expires_at > ?1) AND r.state = 'active' \
               AND p.state = 'active' AND p.kind = 'user'",
        )?;
        let rows = stmt
            .query_map([now], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        for (principal, cap) in rows {
            let expanded = super::policy::with_members(conn, vec![cap])?;
            let entry = by_principal.entry(principal).or_default();
            for c in expanded {
                if is_workspace_scopable_admin(&c) {
                    entry.insert(c);
                }
            }
        }
        Ok(by_principal
            .into_iter()
            .filter(|(_, caps)| !caps.is_empty())
            .map(|(p, caps)| (p, caps.into_iter().collect()))
            .collect())
    })?;
    let tid = tenant_id.to_owned();
    root.transaction(|conn| {
        conn.execute(
            "DELETE FROM auth_tenant_admin_entitlements WHERE tenant_id = ?1",
            [&tid],
        )?;
        for (principal, caps) in &summary {
            let exists: bool = conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM auth_principals WHERE principal_id=?1)",
                [principal],
                |row| row.get(0),
            )?;
            if !exists {
                continue;
            }
            for cap in caps {
                conn.execute(
                    "INSERT OR REPLACE INTO auth_tenant_admin_entitlements(\
                     tenant_id, principal_id, capability_id, expires_at) \
                     VALUES(?1, ?2, ?3, NULL)",
                    rusqlite::params![tid, principal, cap],
                )?;
            }
        }
        Ok(())
    })
}
