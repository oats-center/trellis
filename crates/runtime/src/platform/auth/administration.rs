//! The administrative capabilities: installation-wide powers in the
//! reserved `trellis.*` namespace, declared by the builtin Auth contract.

use std::collections::BTreeSet;

use super::sqlite::{AuthError, Connection, SqliteAuthorizationStore};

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

fn holds(connection: &Connection, actor: &str, capability: &str) -> Result<bool, AuthError> {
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
        capabilities.extend(
            super::policy::entitlements(connection, principal, login.as_deref(), now)?.into_keys(),
        );
    }
    Ok(capabilities)
}
