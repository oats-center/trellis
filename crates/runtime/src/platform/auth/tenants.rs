//! First-class Trellis Tenants CRUD and ownership helpers.

use std::sync::Arc;

use rusqlite::{params, OptionalExtension};
use trellis_rs::generated::ParticipantDescriptor;
use trellis_runtime_apis::{
    __types::{CursorPage, CursorPageInfo},
    apis::trellis_auth_v1::Provider,
    types::*,
};

use super::{
    blocking,
    rpc::{caller, rpc_error},
    sqlite::{timestamp, AuthError, Connection, SqliteAuthorizationStore},
    Administration,
};

pub(crate) const SYSTEM_TENANT_ID: &str = "system";
pub(crate) const DEFAULT_TENANT_ID: &str = "default";

pub(super) fn register_rpc<P: ParticipantDescriptor>(
    provider: &mut Provider<'_, P>,
    store: Arc<SqliteAuthorizationStore>,
) {
    let s = store.clone();
    provider.register_tenants_list(move |context, input| {
        let store = s.clone();
        async move {
            let actor = caller(&context, None).map_err(rpc_error)?;
            blocking(move || list_tenants(&store, &actor, &input))
                .await
                .map_err(rpc_error)
        }
    });

    let s = store.clone();
    provider.register_tenants_get(move |context, input| {
        let store = s.clone();
        async move {
            let actor = caller(&context, None).map_err(rpc_error)?;
            blocking(move || get_tenant(&store, &actor, &input))
                .await
                .map_err(rpc_error)
        }
    });

    let s = store.clone();
    provider.register_tenants_create(move |context, input| {
        let store = s.clone();
        async move {
            let actor =
                caller(&context, Some(Administration::ManagePlatform)).map_err(rpc_error)?;
            blocking(move || create_tenant(&store, &actor, &input))
                .await
                .map_err(rpc_error)
        }
    });

    let s = store.clone();
    provider.register_tenants_update(move |context, input| {
        let store = s.clone();
        async move {
            let actor =
                caller(&context, Some(Administration::ManagePlatform)).map_err(rpc_error)?;
            blocking(move || update_tenant(&store, &actor, &input))
                .await
                .map_err(rpc_error)
        }
    });

    let s = store.clone();
    provider.register_tenants_delete(move |context, input| {
        let store = s.clone();
        async move {
            let actor =
                caller(&context, Some(Administration::ManagePlatform)).map_err(rpc_error)?;
            blocking(move || delete_tenant(&store, &actor, &input))
                .await
                .map_err(rpc_error)
        }
    });
}

fn require_tenant_read(connection: &Connection, actor: &str) -> Result<(), AuthError> {
    if SqliteAuthorizationStore::require_administration(
        connection,
        actor,
        Administration::ManagePlatform,
    )
    .is_ok()
        || SqliteAuthorizationStore::require_administration(
            connection,
            actor,
            Administration::ManagePrincipals,
        )
        .is_ok()
        || SqliteAuthorizationStore::require_administration(
            connection,
            actor,
            Administration::ManageRoles,
        )
        .is_ok()
    {
        Ok(())
    } else {
        Err(AuthError::Denied)
    }
}

fn validate_tenant_id(id: &str) -> Result<&str, AuthError> {
    let trimmed = id.trim();
    if trimmed.is_empty() || trimmed.len() > 64 {
        return Err(AuthError::Invalid(
            "tenant_id must be between 1 and 64 characters".into(),
        ));
    }
    if !trimmed
        .bytes()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_')
    {
        return Err(AuthError::Invalid(
            "tenant_id must contain only lowercase letters, digits, '-' or '_'".into(),
        ));
    }
    Ok(trimmed)
}

struct TenantRow {
    tenant_id: String,
    kind: String,
    title: String,
    description: String,
    revision: u64,
    created_at: i64,
    updated_at: i64,
}

impl TenantRow {
    fn into_wire(self) -> Result<AuthTenant, AuthError> {
        let kind = if self.kind == "system" {
            AuthTenantKind::System
        } else {
            AuthTenantKind::Workspace
        };
        Ok(AuthTenant {
            tenant_id: self.tenant_id.into(),
            kind,
            title: self.title.into(),
            description: self.description.into(),
            revision: AuthRevision(self.revision.into()),
            created_at: timestamp(self.created_at)?,
            updated_at: timestamp(self.updated_at)?,
            extra: Default::default(),
        })
    }
}

fn load_tenant(connection: &Connection, tenant_id: &str) -> Result<Option<AuthTenant>, AuthError> {
    let row = connection
        .query_row(
            "SELECT tenant_id, kind, title, description, revision, created_at, updated_at
             FROM auth_tenants WHERE tenant_id = ?1",
            [tenant_id],
            |row| {
                Ok(TenantRow {
                    tenant_id: row.get(0)?,
                    kind: row.get(1)?,
                    title: row.get(2)?,
                    description: row.get(3)?,
                    revision: row.get::<_, i64>(4)? as u64,
                    created_at: row.get(5)?,
                    updated_at: row.get(6)?,
                })
            },
        )
        .optional()?;
    row.map(TenantRow::into_wire).transpose()
}

pub(crate) fn list_tenants(
    store: &SqliteAuthorizationStore,
    actor: &str,
    input: &AuthTenantsListRequest,
) -> Result<AuthTenantsListResponse, AuthError> {
    store.read(|connection| {
        require_tenant_read(connection, actor)?;
        let limit = input
            .page
            .as_ref()
            .and_then(|p| p.limit)
            .unwrap_or(50)
            .clamp(1, 200) as usize;
        let search = input
            .search
            .as_ref()
            .map(|s| s.as_ref().trim().to_lowercase())
            .filter(|s| !s.is_empty());
        let cursor = input.page.as_ref().and_then(|p| p.cursor.as_deref());
        let cursor_key = cursor.map(|raw| match raw.split_once(':') {
            Some(("1", id)) => (1u8, id),
            Some(("0", id)) => (0u8, id),
            _ => (0u8, raw),
        });

        let mut stmt = connection.prepare(
            "SELECT tenant_id, kind, title, description, revision, created_at, updated_at
             FROM auth_tenants
             ORDER BY CASE WHEN kind = 'system' THEN 1 ELSE 0 END ASC, tenant_id ASC",
        )?;
        let rows = stmt
            .query_map([], |row| {
                Ok(TenantRow {
                    tenant_id: row.get(0)?,
                    kind: row.get(1)?,
                    title: row.get(2)?,
                    description: row.get(3)?,
                    revision: row.get::<_, i64>(4)? as u64,
                    created_at: row.get(5)?,
                    updated_at: row.get(6)?,
                })
            })?
            .collect::<Result<Vec<_>, _>>()?;

        let mut filtered = Vec::new();
        for row in rows {
            if let Some((after_rank, after_id)) = cursor_key {
                let row_rank = if row.kind == "system" { 1u8 } else { 0u8 };
                if (row_rank, row.tenant_id.as_str()) <= (after_rank, after_id) {
                    continue;
                }
            }
            if let Some(ref needle) = search {
                let hay =
                    format!("{} {} {}", row.tenant_id, row.title, row.description).to_lowercase();
                if !hay.contains(needle) {
                    continue;
                }
            }
            filtered.push(row.into_wire()?);
        }

        let has_more = filtered.len() > limit;
        let items: Vec<AuthTenant> = filtered.into_iter().take(limit).collect();
        let next_cursor = if has_more {
            items.last().map(|t| {
                let rank = if t.kind == AuthTenantKind::System {
                    1
                } else {
                    0
                };
                format!("{rank}:{}", t.tenant_id.as_ref())
            })
        } else {
            None
        };
        Ok(CursorPage {
            items,
            page: CursorPageInfo { next_cursor },
        })
    })
}

pub(crate) fn get_tenant(
    store: &SqliteAuthorizationStore,
    actor: &str,
    input: &AuthTenantGetRequest,
) -> Result<AuthTenantGetResponse, AuthError> {
    store.read(|connection| {
        require_tenant_read(connection, actor)?;
        let id = input.tenant_id.as_ref();
        let tenant = load_tenant(connection, id)?
            .ok_or_else(|| AuthError::NotFound(format!("tenant {id}")))?;
        Ok(AuthTenantGetResponse {
            tenant,
            extra: Default::default(),
        })
    })
}

pub(crate) fn create_tenant(
    store: &SqliteAuthorizationStore,
    actor: &str,
    input: &AuthTenantCreateRequest,
) -> Result<AuthTenantMutationResponse, AuthError> {
    let tenant_id = validate_tenant_id(input.tenant_id.as_ref())?.to_owned();
    let title = input.title.as_ref().trim().to_owned();
    if title.is_empty() {
        return Err(AuthError::Invalid("title must not be empty".into()));
    }
    let description = input
        .description
        .as_ref()
        .map(|d| d.as_ref().trim().to_owned())
        .unwrap_or_default();

    store.transaction(|connection| {
        SqliteAuthorizationStore::require_administration(
            connection,
            actor,
            Administration::ManagePlatform,
        )?;
        if load_tenant(connection, &tenant_id)?.is_some() {
            return Err(AuthError::Conflict(format!(
                "tenant '{tenant_id}' already exists"
            )));
        }
        let now = crate::clock::unix_now();
        connection.execute(
            "INSERT INTO auth_tenants (tenant_id, kind, title, description, revision, created_at, updated_at)
             VALUES (?1, 'workspace', ?2, ?3, 1, ?4, ?4)",
            params![&tenant_id, &title, &description, now],
        )?;
        let tenant = load_tenant(connection, &tenant_id)?
            .ok_or_else(|| AuthError::NotFound(format!("tenant {tenant_id}")))?;
        Ok(AuthTenantMutationResponse {
            tenant,
            extra: Default::default(),
        })
    })
}

pub(crate) fn update_tenant(
    store: &SqliteAuthorizationStore,
    actor: &str,
    input: &AuthTenantUpdateRequest,
) -> Result<AuthTenantMutationResponse, AuthError> {
    let id = input.tenant_id.as_ref();
    let title = input.title.as_ref().trim().to_owned();
    if title.is_empty() {
        return Err(AuthError::Invalid("title must not be empty".into()));
    }
    let description = input
        .description
        .as_ref()
        .map(|d| d.as_ref().trim().to_owned())
        .unwrap_or_default();

    store.transaction(|connection| {
        SqliteAuthorizationStore::require_administration(
            connection,
            actor,
            Administration::ManagePlatform,
        )?;
        let existing = load_tenant(connection, id)?
            .ok_or_else(|| AuthError::NotFound(format!("tenant {id}")))?;
        if existing.kind == AuthTenantKind::System {
            return Err(AuthError::Invalid(
                "the built-in system tenant cannot be modified".into(),
            ));
        }
        let existing_rev: u64 = existing.revision.0.into();
        let expected_rev: u64 = input.expected_revision.into();
        if existing_rev != expected_rev {
            return Err(AuthError::Conflict("tenant revision mismatch".into()));
        }
        let now = crate::clock::unix_now();
        let next_rev = existing_rev + 1;
        connection.execute(
            "UPDATE auth_tenants
             SET title = ?2, description = ?3, revision = ?4, updated_at = ?5
             WHERE tenant_id = ?1",
            params![id, &title, &description, next_rev as i64, now],
        )?;
        let tenant = load_tenant(connection, id)?
            .ok_or_else(|| AuthError::NotFound(format!("tenant {id}")))?;
        Ok(AuthTenantMutationResponse {
            tenant,
            extra: Default::default(),
        })
    })
}

pub(crate) fn delete_tenant(
    store: &SqliteAuthorizationStore,
    actor: &str,
    input: &AuthTenantDeleteRequest,
) -> Result<AuthMutationResult, AuthError> {
    let id = input.tenant_id.as_ref();
    store.transaction(|connection| {
        SqliteAuthorizationStore::require_administration(
            connection,
            actor,
            Administration::ManagePlatform,
        )?;
        let existing = load_tenant(connection, id)?
            .ok_or_else(|| AuthError::NotFound(format!("tenant {id}")))?;
        if existing.kind == AuthTenantKind::System
            || existing.tenant_id.as_ref() == DEFAULT_TENANT_ID
        {
            return Err(AuthError::Invalid(
                "built-in system and default tenants cannot be deleted".into(),
            ));
        }
        let existing_rev: u64 = existing.revision.0.into();
        let expected_rev: u64 = input.expected_revision.into();
        if existing_rev != expected_rev {
            return Err(AuthError::Conflict("tenant revision mismatch".into()));
        }
        let dep_count: i64 = connection.query_row(
            "SELECT COUNT(*) FROM auth_deployments WHERE tenant_id = ?1 AND state != 'removed'",
            [id],
            |row| row.get(0),
        )?;
        let api_count: i64 = connection.query_row(
            "SELECT COUNT(*) FROM auth_accepted_apis WHERE tenant_id = ?1",
            [id],
            |row| row.get(0),
        )?;
        let role_count: i64 = connection.query_row(
            "SELECT COUNT(*) FROM auth_roles WHERE tenant_id = ?1 AND state = 'active'",
            [id],
            |row| row.get(0),
        )?;
        if dep_count > 0 || api_count > 0 || role_count > 0 {
            return Err(AuthError::Conflict(format!(
                "tenant '{id}' still owns {dep_count} deployments, {api_count} APIs, and {role_count} roles"
            )));
        }
        connection.execute("DELETE FROM auth_tenants WHERE tenant_id = ?1", [id])?;
        Ok(AuthMutationResult {
            revision: AuthRevision((existing_rev + 1).into()),
            enforcement: None,
            extra: Default::default(),
        })
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use trellis_protocol::model::IdKind;
    use trellis_rs::generated::Uint64;

    fn open_v3_store(dir: &std::path::Path) -> (SqliteAuthorizationStore, String) {
        let mut conn = rusqlite::Connection::open(dir.join("platform.db")).unwrap();
        let v1 = refinery::Migration::unapplied(
            "V1__platform_init",
            include_str!("../../storage/sqlite/platform/V1__platform_init.sql"),
        )
        .unwrap();
        let v2 = refinery::Migration::unapplied(
            "V2__platform_audit_and_retention",
            include_str!("../../storage/sqlite/platform/V2__platform_audit_and_retention.sql"),
        )
        .unwrap();
        let v3 = refinery::Migration::unapplied(
            "V3__tenants",
            include_str!("../../storage/sqlite/platform/V3__tenants.sql"),
        )
        .unwrap();
        refinery::Runner::new(&[v1, v2, v3]).run(&mut conn).unwrap();
        let store = SqliteAuthorizationStore::from_connection(
            conn,
            ed25519_dalek::SigningKey::from_bytes(&[31; 32]),
            super::super::sqlite::AuthSettings {
                avatar_external_fetch_enabled: false,
                administration: Default::default(),
                instance_id: IdKind::Installation.generate(),
                account: "tenants-test".into(),
                oauth_issuer: "https://auth.example".into(),
                console_origin: Some("https://trellis.example".into()),
                nats_sentinel: None,
                authority_lifetime_seconds: 300,
                clock_skew_seconds: 30,
                oauth_admission_lifetime_seconds: 300,
                issuer_activation_delay_seconds: 60,
                login_lifetime_seconds: 86400,
                enforcement_page_size: 128,
                jetstream_replicas: 1,
                jobs_db_path: None,
            },
            dir.join("issuer.keys"),
        )
        .unwrap();
        store.initialize_issuer(1_000).unwrap();
        let admin_id = store
            .seed_administrator_and_console(
                "https://trellis.example",
                "admin",
                "Passw0rd!1234",
                1_000,
            )
            .unwrap();
        (store, admin_id)
    }

    fn key() -> AuthIdempotencyKey {
        AuthIdempotencyKey(IdKind::IdempotencyKey.generate().parse().unwrap())
    }

    #[test]
    fn v3_seeds_system_and_default_tenants_and_supports_workspace_crud() {
        let dir = tempfile::tempdir().unwrap();
        let (store, admin) = open_v3_store(dir.path());

        let listed = list_tenants(
            &store,
            &admin,
            &AuthTenantsListRequest {
                page: None,
                search: None,
                extra: Default::default(),
            },
        )
        .unwrap();
        assert_eq!(listed.items.len(), 2);
        assert_eq!(listed.items[0].tenant_id.as_ref(), DEFAULT_TENANT_ID);
        assert_eq!(listed.items[1].tenant_id.as_ref(), SYSTEM_TENANT_ID);

        let created = create_tenant(
            &store,
            &admin,
            &AuthTenantCreateRequest {
                tenant_id: "krishi".to_owned().into(),
                title: "Krishi".to_owned().into(),
                description: Some("Precision ag workspace".to_owned().into()),
                idempotency_key: key(),
                extra: Default::default(),
            },
        )
        .unwrap();
        assert_eq!(created.tenant.tenant_id.as_ref(), "krishi");
        assert_eq!(u64::from(created.tenant.revision.0), 1);

        let updated = update_tenant(
            &store,
            &admin,
            &AuthTenantUpdateRequest {
                tenant_id: "krishi".to_owned().into(),
                title: "Krishi Production".to_owned().into(),
                description: Some("Primary Krishi workspace".to_owned().into()),
                expected_revision: Uint64(1),
                idempotency_key: key(),
                extra: Default::default(),
            },
        )
        .unwrap();
        assert_eq!(updated.tenant.title.as_ref(), "Krishi Production");
        assert_eq!(u64::from(updated.tenant.revision.0), 2);

        // Built-in `system` tenant cannot be modified or deleted.
        assert!(update_tenant(
            &store,
            &admin,
            &AuthTenantUpdateRequest {
                tenant_id: SYSTEM_TENANT_ID.to_owned().into(),
                title: "Nope".to_owned().into(),
                description: None,
                expected_revision: Uint64(1),
                idempotency_key: key(),
                extra: Default::default(),
            },
        )
        .is_err());
        assert!(delete_tenant(
            &store,
            &admin,
            &AuthTenantDeleteRequest {
                tenant_id: SYSTEM_TENANT_ID.to_owned().into(),
                expected_revision: Uint64(1),
                idempotency_key: key(),
                extra: Default::default(),
            },
        )
        .is_err());

        // Empty workspace tenant can be deleted.
        let deleted = delete_tenant(
            &store,
            &admin,
            &AuthTenantDeleteRequest {
                tenant_id: "krishi".to_owned().into(),
                expected_revision: Uint64(2),
                idempotency_key: key(),
                extra: Default::default(),
            },
        )
        .unwrap();
        assert_eq!(u64::from(deleted.revision.0), 3);
    }
}
