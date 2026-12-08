//! First-class Trellis Tenants CRUD, NATS account material, quotas, and ownership helpers.

use std::sync::Arc;

use rusqlite::{params, OptionalExtension};
use trellis_bootstrap::{TenantNatsAccount, TenantNatsQuotas};
use trellis_protocol::model::IdKind;
use trellis_rs::generated::{ParticipantDescriptor, Uint64};
use trellis_runtime_apis::{
    __types::{CursorPage, CursorPageInfo},
    apis::trellis_auth_v1::Provider,
    types::*,
};

use super::{
    blocking,
    oauth::storage::OAuthStorage,
    rpc::{caller, mutation, rpc_error},
    sqlite::{timestamp, AuthError, Connection, Mutation, SqliteAuthorizationStore},
    Administration, OAuthEngine,
};

pub(crate) const SYSTEM_TENANT_ID: &str = "system";
pub(crate) const DEFAULT_TENANT_ID: &str = "default";

const SEAL_NATS_ACCOUNT: &str = "tenantNatsAccount";
const SEAL_NATS_SIGNING: &str = "tenantNatsSigning";
const SEAL_NATS_USER: &str = "tenantNatsUser";

/// Unsealed NATS account material and metadata for one non-default workspace tenant.
#[derive(Clone)]
pub(crate) struct LoadedTenantNats {
    pub(crate) tenant_id: String,
    pub(crate) instance_id: String,
    pub(crate) enabled: bool,
    pub(crate) account_public_key: String,
    pub(crate) account_seed: String,
    pub(crate) signing_seed: String,
    pub(crate) user_creds: String,
    pub(crate) quotas: TenantNatsQuotas,
}

impl std::fmt::Debug for LoadedTenantNats {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LoadedTenantNats")
            .field("tenant_id", &self.tenant_id)
            .field("instance_id", &self.instance_id)
            .field("enabled", &self.enabled)
            .field("account_public_key", &self.account_public_key)
            .field("quotas", &self.quotas)
            .finish_non_exhaustive()
    }
}

/// Whether `participant_id` is a built-in Trellis control-plane participant
/// owned by the immutable `system` tenant.
pub(crate) fn is_system_participant(participant_id: &str) -> bool {
    let lower = participant_id.trim().to_ascii_lowercase();
    lower.starts_with("trellis.")
        || matches!(
            lower.as_str(),
            "platform" | "jobsruntime" | "eventsruntime" | "healthruntime"
        )
}

pub(super) fn register_rpc<P: ParticipantDescriptor>(
    provider: &mut Provider<'_, P>,
    oauth: Arc<OAuthEngine>,
) {
    let engine = Arc::clone(&oauth);
    provider.register_tenants_list(move |context, input| {
        let engine = Arc::clone(&engine);
        let store = Arc::clone(&engine.server.store().authority);
        async move {
            let actor = caller(&context, None).map_err(rpc_error)?;
            let mut page = blocking(move || list_tenants(&store, &actor, &input))
                .await
                .map_err(rpc_error)?;
            if let Some(cells) = engine.tenant_cells() {
                let default_nats = engine.operational();
                for item in &mut page.items {
                    let (counts, usage) = cells
                        .collect_tenant_telemetry(
                            item.tenant_id.as_ref(),
                            item.transport_audience.as_deref(),
                            default_nats,
                        )
                        .await;
                    if let Some(c) = counts {
                        item.counts = Some(c);
                    }
                    if let Some(u) = usage {
                        item.usage = Some(u);
                    }
                }
            }
            Ok(page)
        }
    });

    let engine = Arc::clone(&oauth);
    provider.register_tenants_get(move |context, input| {
        let engine = Arc::clone(&engine);
        let store = Arc::clone(&engine.server.store().authority);
        async move {
            let actor = caller(&context, None).map_err(rpc_error)?;
            let mut resp = blocking(move || get_tenant(&store, &actor, &input))
                .await
                .map_err(rpc_error)?;
            if let Some(cells) = engine.tenant_cells() {
                let default_nats = engine.operational();
                let (counts, usage) = cells
                    .collect_tenant_telemetry(
                        resp.tenant.tenant_id.as_ref(),
                        resp.tenant.transport_audience.as_deref(),
                        default_nats,
                    )
                    .await;
                if let Some(c) = counts {
                    resp.tenant.counts = Some(c);
                }
                if let Some(u) = usage {
                    resp.tenant.usage = Some(u);
                }
            }
            Ok(resp)
        }
    });

    let engine = Arc::clone(&oauth);
    provider.register_tenants_create(move |context, input| {
        let engine = Arc::clone(&engine);
        let storage = engine.server.store().clone();
        async move {
            let identity = mutation(
                &context,
                &input.idempotency_key,
                Some(Administration::ManagePlatform),
                &input,
            )
            .map_err(rpc_error)?;
            let result = blocking(move || {
                create_tenant(&storage, &identity, &input, crate::clock::unix_now())
            })
            .await
            .map_err(rpc_error)?;
            if let Some(cells) = engine.tenant_cells() {
                if let Err(error) = cells.reconcile().await {
                    tracing::warn!(%error, "failed to reconcile tenant cells after create");
                }
            }
            Ok(result)
        }
    });

    let engine = Arc::clone(&oauth);
    provider.register_tenants_update(move |context, input| {
        let engine = Arc::clone(&engine);
        let store = Arc::clone(&engine.server.store().authority);
        async move {
            let identity = mutation(
                &context,
                &input.idempotency_key,
                Some(Administration::ManagePlatform),
                &input,
            )
            .map_err(rpc_error)?;
            let result = blocking(move || {
                update_tenant(&store, &identity, &input, crate::clock::unix_now())
            })
            .await
            .map_err(rpc_error)?;
            if let Some(cells) = engine.tenant_cells() {
                if let Err(error) = cells.reconcile().await {
                    tracing::warn!(%error, "failed to reconcile tenant cells after update");
                }
            }
            Ok(result)
        }
    });

    let engine = Arc::clone(&oauth);
    provider.register_tenants_enable(move |context, input| {
        let engine = Arc::clone(&engine);
        let store = Arc::clone(&engine.server.store().authority);
        async move {
            let identity = mutation(
                &context,
                &input.idempotency_key,
                Some(Administration::ManagePlatform),
                &input,
            )
            .map_err(rpc_error)?;
            let result = blocking(move || {
                set_tenant_state(
                    &store,
                    &identity,
                    &input,
                    "active",
                    crate::clock::unix_now(),
                )
            })
            .await
            .map_err(rpc_error)?;
            if let Some(cells) = engine.tenant_cells() {
                if let Err(error) = cells.reconcile().await {
                    tracing::warn!(%error, "failed to reconcile tenant cells after enable");
                }
            }
            Ok(result)
        }
    });

    let engine = Arc::clone(&oauth);
    provider.register_tenants_disable(move |context, input| {
        let engine = Arc::clone(&engine);
        let store = Arc::clone(&engine.server.store().authority);
        async move {
            let identity = mutation(
                &context,
                &input.idempotency_key,
                Some(Administration::ManagePlatform),
                &input,
            )
            .map_err(rpc_error)?;
            let result = blocking(move || {
                set_tenant_state(
                    &store,
                    &identity,
                    &input,
                    "disabled",
                    crate::clock::unix_now(),
                )
            })
            .await
            .map_err(rpc_error)?;
            if let Some(cells) = engine.tenant_cells() {
                if let Err(error) = cells.reconcile().await {
                    tracing::warn!(%error, "failed to reconcile tenant cells after disable");
                }
            }
            Ok(result)
        }
    });

    let engine = Arc::clone(&oauth);
    provider.register_tenants_delete(move |context, input| {
        let store = Arc::clone(&engine.server.store().authority);
        let engine = Arc::clone(&engine);
        async move {
            let identity = mutation(
                &context,
                &input.idempotency_key,
                Some(Administration::ManagePlatform),
                &input,
            )
            .map_err(rpc_error)?;
            let cells = engine.tenant_cells().cloned();
            let result = blocking(move || {
                delete_tenant_with_cells(
                    &store,
                    cells.as_ref(),
                    &identity,
                    &input,
                    crate::clock::unix_now(),
                )
            })
            .await
            .map_err(rpc_error)?;
            if let Some(cells) = engine.tenant_cells() {
                if let Err(error) = cells.reconcile().await {
                    tracing::warn!(%error, "failed to reconcile tenant cells after delete");
                }
            }
            Ok(result)
        }
    });
}

fn require_tenant_read(connection: &Connection, actor: &str) -> Result<(), AuthError> {
    const ALLOWED: [Administration; 9] = [
        Administration::ManagePlatform,
        Administration::ManagePrincipals,
        Administration::ManageRoles,
        Administration::AcceptApis,
        Administration::ForceReplaceApis,
        Administration::ManageClients,
        Administration::ReadConfig,
        Administration::ManageConfig,
        Administration::ManageConfigSecrets,
    ];
    if ALLOWED.iter().any(|capability| {
        SqliteAuthorizationStore::require_administration(connection, actor, *capability).is_ok()
    }) {
        Ok(())
    } else {
        Err(AuthError::Denied)
    }
}

pub(crate) fn validate_tenant_id(id: &str) -> Result<&str, AuthError> {
    let trimmed = id.trim();
    if trimmed.is_empty() || trimmed.len() > 64 {
        return Err(AuthError::Invalid(
            "tenant_id must be between 1 and 64 characters".into(),
        ));
    }
    let bytes = trimmed.as_bytes();
    if !(bytes[0].is_ascii_lowercase() || bytes[0].is_ascii_digit()) {
        return Err(AuthError::Invalid(
            "tenant_id must start with a lowercase letter or digit".into(),
        ));
    }
    if !bytes
        .iter()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'-' || *b == b'_')
    {
        return Err(AuthError::Invalid(
            "tenant_id must contain only lowercase letters, digits, '-' or '_'".into(),
        ));
    }
    Ok(trimmed)
}

fn quotas_from_wire(input: Option<&AuthTenantQuotas>) -> Result<TenantNatsQuotas, AuthError> {
    let Some(q) = input else {
        return Ok(TenantNatsQuotas::default());
    };
    let check_positive = |name: &str, value: Option<Uint64>| -> Result<Option<u64>, AuthError> {
        let Some(v) = value else {
            return Ok(None);
        };
        let raw: u64 = v.into();
        if raw == 0 {
            return Err(AuthError::Invalid(format!(
                "{name} must be greater than zero when set"
            )));
        }
        Ok(Some(raw))
    };
    Ok(TenantNatsQuotas {
        max_storage_bytes: check_positive("maxStorageBytes", q.max_storage_bytes)?,
        max_memory_bytes: check_positive("maxMemoryBytes", q.max_memory_bytes)?,
        max_connections: check_positive("maxConnections", q.max_connections)?,
        max_streams: check_positive("maxStreams", q.max_streams)?,
        max_consumers: check_positive("maxConsumers", q.max_consumers)?,
    })
}

fn quotas_to_wire(quotas: &TenantNatsQuotas) -> Option<AuthTenantQuotas> {
    if *quotas == TenantNatsQuotas::default() {
        return None;
    }
    Some(AuthTenantQuotas {
        max_storage_bytes: quotas.max_storage_bytes.map(Into::into),
        max_memory_bytes: quotas.max_memory_bytes.map(Into::into),
        max_connections: quotas.max_connections.map(Into::into),
        max_streams: quotas.max_streams.map(Into::into),
        max_consumers: quotas.max_consumers.map(Into::into),
        extra: Default::default(),
    })
}

struct TenantRow {
    tenant_id: String,
    kind: String,
    state: String,
    title: String,
    description: String,
    nats_account_public_key: Option<String>,
    quotas_json: String,
    revision: u64,
    created_at: i64,
    updated_at: i64,
}

impl TenantRow {
    fn into_wire(
        self,
        connection: &Connection,
        default_account: &str,
    ) -> Result<AuthTenant, AuthError> {
        let kind = if self.kind == "system" {
            AuthTenantKind::System
        } else {
            AuthTenantKind::Workspace
        };
        let state = if self.state == "disabled" {
            AuthTenantState::Disabled
        } else {
            AuthTenantState::Active
        };
        let quotas: TenantNatsQuotas = serde_json::from_str(&self.quotas_json).unwrap_or_default();
        let transport_audience = match self.tenant_id.as_str() {
            DEFAULT_TENANT_ID | SYSTEM_TENANT_ID => Some(default_account.to_owned()),
            _ => self.nats_account_public_key,
        };
        let counts = load_root_tenant_counts(connection, &self.tenant_id)?;
        Ok(AuthTenant {
            tenant_id: self.tenant_id.into(),
            kind,
            state: Some(state),
            title: self.title.into(),
            description: self.description.into(),
            transport_audience,
            quotas: quotas_to_wire(&quotas),
            usage: None,
            counts: Some(counts),
            revision: AuthRevision(self.revision.into()),
            created_at: timestamp(self.created_at)?,
            updated_at: timestamp(self.updated_at)?,
            extra: Default::default(),
        })
    }
}

fn load_root_tenant_counts(
    connection: &Connection,
    tenant_id: &str,
) -> Result<AuthTenantCounts, AuthError> {
    let deployments: u64 = connection.query_row(
        "SELECT COUNT(*) FROM auth_deployments WHERE tenant_id = ?1 AND state != 'revoked'",
        [tenant_id],
        |row| row.get::<_, i64>(0).map(|n| n.max(0) as u64),
    )?;
    let apis: u64 = connection.query_row(
        "SELECT COUNT(*) FROM auth_accepted_apis WHERE tenant_id = ?1",
        [tenant_id],
        |row| row.get::<_, i64>(0).map(|n| n.max(0) as u64),
    )?;
    let roles: u64 = connection.query_row(
        "SELECT COUNT(*) FROM auth_roles WHERE tenant_id = ?1 AND state = 'active'",
        [tenant_id],
        |row| row.get::<_, i64>(0).map(|n| n.max(0) as u64),
    )?;
    let clients: u64 = connection.query_row(
        "SELECT COUNT(*) FROM auth_oauth_clients WHERE tenant_id = ?1 AND state != 'deleted'",
        [tenant_id],
        |row| row.get::<_, i64>(0).map(|n| n.max(0) as u64),
    )?;
    Ok(AuthTenantCounts {
        deployments: deployments.into(),
        apis: apis.into(),
        roles: roles.into(),
        clients: clients.into(),
        extra: Default::default(),
    })
}

fn load_tenant(
    connection: &Connection,
    default_account: &str,
    tenant_id: &str,
) -> Result<Option<AuthTenant>, AuthError> {
    let row = connection
        .query_row(
            "SELECT tenant_id, kind, state, title, description, nats_account_public_key, \
             quotas_json, revision, created_at, updated_at
             FROM auth_tenants WHERE tenant_id = ?1",
            [tenant_id],
            |row| {
                Ok(TenantRow {
                    tenant_id: row.get(0)?,
                    kind: row.get(1)?,
                    state: row.get(2)?,
                    title: row.get(3)?,
                    description: row.get(4)?,
                    nats_account_public_key: row.get(5)?,
                    quotas_json: row.get(6)?,
                    revision: row.get::<_, i64>(7)? as u64,
                    created_at: row.get(8)?,
                    updated_at: row.get(9)?,
                })
            },
        )
        .optional()?;
    row.map(|r| r.into_wire(connection, default_account))
        .transpose()
}

/// Ensures every non-default workspace tenant row has a generated `instance_id`
/// and sealed NATS account material (backfilling any pre-V4 custom tenants).
pub(crate) fn ensure_workspace_tenant_accounts(storage: &OAuthStorage) -> Result<bool, AuthError> {
    let missing: Vec<String> = storage.authority.read(|connection| {
        let mut stmt = connection.prepare(
            "SELECT tenant_id FROM auth_tenants \
             WHERE kind = 'workspace' AND tenant_id != ?1 \
               AND (nats_account_public_key IS NULL OR instance_id IS NULL \
                    OR sealed_nats_account_seed IS NULL \
                    OR sealed_nats_signing_seed IS NULL \
                    OR sealed_nats_user_creds IS NULL)",
        )?;
        let ids = stmt
            .query_map([DEFAULT_TENANT_ID], |row| row.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(ids)
    })?;
    if missing.is_empty() {
        return Ok(false);
    }
    let mut prepared = Vec::with_capacity(missing.len());
    for tenant_id in missing {
        let account = TenantNatsAccount::new(&tenant_id)
            .map_err(|error| AuthError::Invalid(format!("mint tenant NATS account: {error}")))?;
        let instance_id = IdKind::Installation.generate();
        let sealed_account = storage
            .encode(SEAL_NATS_ACCOUNT, &tenant_id, &account.account_seed)
            .map_err(|_| AuthError::Unavailable)?;
        let sealed_signing = storage
            .encode(SEAL_NATS_SIGNING, &tenant_id, &account.signing_seed)
            .map_err(|_| AuthError::Unavailable)?;
        let creds = account.user.creds();
        let sealed_user = storage
            .encode(SEAL_NATS_USER, &tenant_id, &creds)
            .map_err(|_| AuthError::Unavailable)?;
        prepared.push((
            tenant_id,
            instance_id,
            account.account_public_key,
            sealed_account,
            sealed_signing,
            sealed_user,
        ));
    }
    storage.authority.transaction(|connection| {
        let now = crate::clock::unix_now();
        for (tenant_id, instance_id, pubkey, sealed_account, sealed_signing, sealed_user) in
            prepared
        {
            connection.execute(
                "UPDATE auth_tenants \
                 SET instance_id = COALESCE(instance_id, ?2), \
                     nats_account_public_key = COALESCE(nats_account_public_key, ?3), \
                     sealed_nats_account_seed = COALESCE(sealed_nats_account_seed, ?4), \
                     sealed_nats_signing_seed = COALESCE(sealed_nats_signing_seed, ?5), \
                     sealed_nats_user_creds = COALESCE(sealed_nats_user_creds, ?6), \
                     updated_at = ?7 \
                 WHERE tenant_id = ?1",
                params![
                    tenant_id,
                    instance_id,
                    pubkey,
                    sealed_account,
                    sealed_signing,
                    sealed_user,
                    now
                ],
            )?;
        }
        Ok(true)
    })
}

/// Returns all non-default workspace tenants with their unsealed NATS account material.
/// Loads default tenant quotas and workspace tenant NATS accounts directly from
/// a read-only SQLite connection without requiring a full `SqliteAuthorizationStore`
/// (used by online backup and offline restore).
pub(crate) fn load_tenant_accounts_from_conn(
    connection: &rusqlite::Connection,
    primary_key: &[u8; 32],
    previous_keys: &[[u8; 32]],
) -> Result<(TenantNatsQuotas, Vec<LoadedTenantNats>), AuthError> {
    let has_table: bool = connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='auth_tenants')",
        [],
        |row| row.get(0),
    )?;
    if !has_table {
        return Ok((TenantNatsQuotas::default(), Vec::new()));
    }
    let default_quotas: TenantNatsQuotas = connection
        .query_row(
            "SELECT quotas_json FROM auth_tenants WHERE tenant_id = ?1",
            [DEFAULT_TENANT_ID],
            |row| row.get::<_, String>(0),
        )
        .optional()?
        .and_then(|json| serde_json::from_str(&json).ok())
        .unwrap_or_default();
    type TenantAccountRow = (
        String,
        Option<String>,
        String,
        Option<String>,
        Option<Vec<u8>>,
        Option<Vec<u8>>,
        Option<Vec<u8>>,
        String,
    );
    let mut stmt = connection.prepare(
        "SELECT tenant_id, instance_id, state, nats_account_public_key, \
                sealed_nats_account_seed, sealed_nats_signing_seed, \
                sealed_nats_user_creds, quotas_json \
         FROM auth_tenants \
         WHERE kind = 'workspace' AND tenant_id != ?1 \
         ORDER BY tenant_id ASC",
    )?;
    let rows: Vec<TenantAccountRow> = stmt
        .query_map([DEFAULT_TENANT_ID], |row| {
            Ok((
                row.get(0)?,
                row.get(1)?,
                row.get(2)?,
                row.get(3)?,
                row.get(4)?,
                row.get(5)?,
                row.get(6)?,
                row.get(7)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut loaded = Vec::with_capacity(rows.len());
    for (
        tenant_id,
        instance_id,
        state,
        pubkey,
        sealed_account,
        sealed_signing,
        sealed_user,
        quotas_json,
    ) in rows
    {
        let (Some(instance_id), Some(account_public_key), Some(sa), Some(ss), Some(su)) = (
            instance_id,
            pubkey,
            sealed_account,
            sealed_signing,
            sealed_user,
        ) else {
            continue;
        };
        let account_seed: String = OAuthStorage::decode_with_raw_keys(
            SEAL_NATS_ACCOUNT,
            &tenant_id,
            &sa,
            primary_key,
            previous_keys,
        )
        .map_err(|_| AuthError::Unavailable)?;
        let signing_seed: String = OAuthStorage::decode_with_raw_keys(
            SEAL_NATS_SIGNING,
            &tenant_id,
            &ss,
            primary_key,
            previous_keys,
        )
        .map_err(|_| AuthError::Unavailable)?;
        let user_creds: String = OAuthStorage::decode_with_raw_keys(
            SEAL_NATS_USER,
            &tenant_id,
            &su,
            primary_key,
            previous_keys,
        )
        .map_err(|_| AuthError::Unavailable)?;
        let quotas: TenantNatsQuotas = serde_json::from_str(&quotas_json).unwrap_or_default();
        loaded.push(LoadedTenantNats {
            tenant_id,
            instance_id,
            enabled: state == "active",
            account_public_key,
            account_seed,
            signing_seed,
            user_creds,
            quotas,
        });
    }
    Ok((default_quotas, loaded))
}

pub(crate) fn list_workspace_tenant_accounts(
    storage: &OAuthStorage,
) -> Result<Vec<LoadedTenantNats>, AuthError> {
    type TenantAccountRow = (
        String,
        Option<String>,
        String,
        Option<String>,
        Option<Vec<u8>>,
        Option<Vec<u8>>,
        Option<Vec<u8>>,
        String,
    );
    let rows: Vec<TenantAccountRow> = storage.authority.read(|connection| {
        let mut stmt = connection.prepare(
            "SELECT tenant_id, instance_id, state, nats_account_public_key, \
                    sealed_nats_account_seed, sealed_nats_signing_seed, \
                    sealed_nats_user_creds, quotas_json \
             FROM auth_tenants \
             WHERE kind = 'workspace' AND tenant_id != ?1 \
             ORDER BY tenant_id ASC",
        )?;
        let rows = stmt
            .query_map([DEFAULT_TENANT_ID], |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                    row.get(5)?,
                    row.get(6)?,
                    row.get(7)?,
                ))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(rows)
    })?;
    let mut loaded = Vec::with_capacity(rows.len());
    for (
        tenant_id,
        instance_id,
        state,
        pubkey,
        sealed_account,
        sealed_signing,
        sealed_user,
        quotas_json,
    ) in rows
    {
        let (Some(instance_id), Some(account_public_key), Some(sa), Some(ss), Some(su)) = (
            instance_id,
            pubkey,
            sealed_account,
            sealed_signing,
            sealed_user,
        ) else {
            continue;
        };
        let account_seed: String = storage
            .decode(SEAL_NATS_ACCOUNT, &tenant_id, &sa)
            .map_err(|_| AuthError::Unavailable)?;
        let signing_seed: String = storage
            .decode(SEAL_NATS_SIGNING, &tenant_id, &ss)
            .map_err(|_| AuthError::Unavailable)?;
        let user_creds: String = storage
            .decode(SEAL_NATS_USER, &tenant_id, &su)
            .map_err(|_| AuthError::Unavailable)?;
        let quotas: TenantNatsQuotas = serde_json::from_str(&quotas_json).unwrap_or_default();
        loaded.push(LoadedTenantNats {
            tenant_id,
            instance_id,
            enabled: state == "active",
            account_public_key,
            account_seed,
            signing_seed,
            user_creds,
            quotas,
        });
    }
    Ok(loaded)
}

/// Returns the configured NATS/JetStream quotas for the built-in `default` tenant.
pub(crate) fn default_tenant_quotas(
    store: &SqliteAuthorizationStore,
) -> Result<TenantNatsQuotas, AuthError> {
    store.read(|connection| {
        let quotas_json: Option<String> = connection
            .query_row(
                "SELECT quotas_json FROM auth_tenants WHERE tenant_id = ?1",
                [DEFAULT_TENANT_ID],
                |row| row.get(0),
            )
            .optional()?;
        Ok(quotas_json
            .as_deref()
            .and_then(|raw| serde_json::from_str(raw).ok())
            .unwrap_or_default())
    })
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
            "SELECT tenant_id, kind, state, title, description, nats_account_public_key, \
             quotas_json, revision, created_at, updated_at
             FROM auth_tenants
             ORDER BY CASE WHEN kind = 'system' THEN 1 ELSE 0 END ASC, tenant_id ASC",
        )?;
        let rows = stmt
            .query_map([], |row| {
                Ok(TenantRow {
                    tenant_id: row.get(0)?,
                    kind: row.get(1)?,
                    state: row.get(2)?,
                    title: row.get(3)?,
                    description: row.get(4)?,
                    nats_account_public_key: row.get(5)?,
                    quotas_json: row.get(6)?,
                    revision: row.get::<_, i64>(7)? as u64,
                    created_at: row.get(8)?,
                    updated_at: row.get(9)?,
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
            filtered.push(row.into_wire(connection, &store.settings.account)?);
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
        let tenant = load_tenant(connection, &store.settings.account, id)?
            .ok_or_else(|| AuthError::NotFound(format!("tenant {id}")))?;
        Ok(AuthTenantGetResponse {
            tenant,
            extra: Default::default(),
        })
    })
}

pub(crate) fn create_tenant(
    storage: &OAuthStorage,
    identity: &Mutation,
    input: &AuthTenantCreateRequest,
    now: i64,
) -> Result<AuthTenantMutationResponse, AuthError> {
    let tenant_id = validate_tenant_id(input.tenant_id.as_ref())?.to_owned();
    if tenant_id == SYSTEM_TENANT_ID || tenant_id == DEFAULT_TENANT_ID {
        return Err(AuthError::Conflict(format!(
            "tenant '{tenant_id}' already exists"
        )));
    }
    let title = input.title.as_ref().trim().to_owned();
    if title.is_empty() {
        return Err(AuthError::Invalid("title must not be empty".into()));
    }
    let description = input
        .description
        .as_ref()
        .map(|d| d.as_ref().trim().to_owned())
        .unwrap_or_default();
    let quotas = quotas_from_wire(input.quotas.as_ref())?;
    let quotas_json = serde_json::to_string(&quotas)?;

    // Generate and seal NATS account material outside the write transaction.
    let account = TenantNatsAccount::new(&tenant_id)
        .map_err(|error| AuthError::Invalid(format!("mint tenant NATS account: {error}")))?;
    let instance_id = IdKind::Installation.generate();
    let sealed_account = storage
        .encode(SEAL_NATS_ACCOUNT, &tenant_id, &account.account_seed)
        .map_err(|_| AuthError::Unavailable)?;
    let sealed_signing = storage
        .encode(SEAL_NATS_SIGNING, &tenant_id, &account.signing_seed)
        .map_err(|_| AuthError::Unavailable)?;
    let sealed_user = storage
        .encode(SEAL_NATS_USER, &tenant_id, &account.user.creds())
        .map_err(|_| AuthError::Unavailable)?;
    let default_account = storage.authority.settings.account.clone();

    storage
        .authority
        .mutate(identity, "rpc.tenants.create", input, now, |connection| {
            SqliteAuthorizationStore::require_administration(
                connection,
                &identity.actor,
                Administration::ManagePlatform,
            )?;
            if load_tenant(connection, &default_account, &tenant_id)?.is_some() {
                return Err(AuthError::Conflict(format!(
                    "tenant '{tenant_id}' already exists"
                )));
            }
            connection.execute(
                "INSERT INTO auth_tenants (\
                    tenant_id, kind, state, title, description, instance_id, \
                    nats_account_public_key, sealed_nats_account_seed, \
                    sealed_nats_signing_seed, sealed_nats_user_creds, \
                    quotas_json, revision, created_at, updated_at\
                 ) VALUES (?1, 'workspace', 'active', ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, 1, ?10, ?10)",
                params![
                    &tenant_id,
                    &title,
                    &description,
                    &instance_id,
                    &account.account_public_key,
                    &sealed_account,
                    &sealed_signing,
                    &sealed_user,
                    &quotas_json,
                    now
                ],
            )?;
            let tenant = load_tenant(connection, &default_account, &tenant_id)?
                .ok_or_else(|| AuthError::NotFound(format!("tenant {tenant_id}")))?;
            Ok(AuthTenantMutationResponse {
                tenant,
                extra: Default::default(),
            })
        })
}

pub(crate) fn update_tenant(
    store: &SqliteAuthorizationStore,
    identity: &Mutation,
    input: &AuthTenantUpdateRequest,
    now: i64,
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
    let next_quotas = input
        .quotas
        .as_ref()
        .map(|q| quotas_from_wire(Some(q)).and_then(|v| Ok(serde_json::to_string(&v)?)))
        .transpose()?;
    let default_account = store.settings.account.clone();

    store.mutate(identity, "rpc.tenants.update", input, now, |connection| {
        SqliteAuthorizationStore::require_administration(
            connection,
            &identity.actor,
            Administration::ManagePlatform,
        )?;
        let existing = load_tenant(connection, &default_account, id)?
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
        let next_rev = existing_rev + 1;
        if let Some(ref quotas_json) = next_quotas {
            connection.execute(
                "UPDATE auth_tenants
                 SET title = ?2, description = ?3, quotas_json = ?4, revision = ?5, updated_at = ?6
                 WHERE tenant_id = ?1",
                params![id, &title, &description, quotas_json, next_rev as i64, now],
            )?;
        } else {
            connection.execute(
                "UPDATE auth_tenants
                 SET title = ?2, description = ?3, revision = ?4, updated_at = ?5
                 WHERE tenant_id = ?1",
                params![id, &title, &description, next_rev as i64, now],
            )?;
        }
        let tenant = load_tenant(connection, &default_account, id)?
            .ok_or_else(|| AuthError::NotFound(format!("tenant {id}")))?;
        Ok(AuthTenantMutationResponse {
            tenant,
            extra: Default::default(),
        })
    })
}

pub(crate) fn set_tenant_state(
    store: &SqliteAuthorizationStore,
    identity: &Mutation,
    input: &AuthTenantStateRequest,
    next_state: &'static str,
    now: i64,
) -> Result<AuthTenantMutationResponse, AuthError> {
    let id = input.tenant_id.as_ref();
    let purpose = if next_state == "active" {
        "rpc.tenants.enable"
    } else {
        "rpc.tenants.disable"
    };
    let default_account = store.settings.account.clone();
    store.mutate(identity, purpose, input, now, |connection| {
        SqliteAuthorizationStore::require_administration(
            connection,
            &identity.actor,
            Administration::ManagePlatform,
        )?;
        let existing = load_tenant(connection, &default_account, id)?
            .ok_or_else(|| AuthError::NotFound(format!("tenant {id}")))?;
        if existing.kind == AuthTenantKind::System || id == DEFAULT_TENANT_ID {
            return Err(AuthError::Invalid(
                "built-in system and default tenants cannot be disabled".into(),
            ));
        }
        let existing_rev: u64 = existing.revision.0.into();
        let expected_rev: u64 = input.expected_revision.into();
        if existing_rev != expected_rev {
            return Err(AuthError::Conflict("tenant revision mismatch".into()));
        }
        let next_rev = existing_rev + 1;
        connection.execute(
            "UPDATE auth_tenants SET state = ?2, revision = ?3, updated_at = ?4 WHERE tenant_id = ?1",
            params![id, next_state, next_rev as i64, now],
        )?;
        let tenant = load_tenant(connection, &default_account, id)?
            .ok_or_else(|| AuthError::NotFound(format!("tenant {id}")))?;
        Ok(AuthTenantMutationResponse {
            tenant,
            extra: Default::default(),
        })
    })
}

#[cfg(test)]
pub(crate) fn delete_tenant(
    store: &SqliteAuthorizationStore,
    identity: &Mutation,
    input: &AuthTenantDeleteRequest,
    now: i64,
) -> Result<AuthMutationResult, AuthError> {
    delete_tenant_with_cells(store, None, identity, input, now)
}

pub(crate) fn delete_tenant_with_cells(
    store: &SqliteAuthorizationStore,
    cells: Option<&crate::tenant_cells::TenantCells>,
    identity: &Mutation,
    input: &AuthTenantDeleteRequest,
    now: i64,
) -> Result<AuthMutationResult, AuthError> {
    let id = input.tenant_id.as_ref();
    let default_account = store.settings.account.clone();
    store.mutate(identity, "rpc.tenants.delete", input, now, |connection| {
        SqliteAuthorizationStore::require_administration(
            connection,
            &identity.actor,
            Administration::ManagePlatform,
        )?;
        let existing = load_tenant(connection, &default_account, id)?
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
        let mut dep_count: i64 = connection.query_row(
            "SELECT COUNT(*) FROM auth_deployments WHERE tenant_id = ?1 AND state != 'revoked'",
            [id],
            |row| row.get(0),
        )?;
        let mut claim_count: i64 = connection.query_row(
            "SELECT COUNT(*) FROM auth_service_claims WHERE tenant_id = ?1 AND state = 'waiting'",
            [id],
            |row| row.get(0),
        )?;
        let mut api_count: i64 = connection.query_row(
            "SELECT COUNT(*) FROM auth_accepted_apis WHERE tenant_id = ?1",
            [id],
            |row| row.get(0),
        )?;
        let mut role_count: i64 = connection.query_row(
            "SELECT COUNT(*) FROM auth_roles WHERE tenant_id = ?1 AND state = 'active'",
            [id],
            |row| row.get(0),
        )?;
        let mut client_count: i64 = connection.query_row(
            "SELECT COUNT(*) FROM auth_oauth_clients WHERE tenant_id = ?1 AND state != 'deleted'",
            [id],
            |row| row.get(0),
        )?;
        if let Some(cells) = cells {
            let (c_deps, c_claims, c_apis, c_roles, c_clients) =
                cells.count_cell_owned_records(id)?;
            dep_count += c_deps;
            claim_count += c_claims;
            api_count += c_apis;
            role_count += c_roles;
            client_count += c_clients;
        }
        if dep_count > 0 || claim_count > 0 || api_count > 0 || role_count > 0 || client_count > 0 {
            return Err(AuthError::Conflict(format!(
                "tenant '{id}' still owns {dep_count} deployments, {claim_count} pending claims, \
                 {api_count} APIs, {role_count} roles, and {client_count} apps"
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
    use crate::platform::auth::sqlite::digest;

    fn open_v4_storage(dir: &std::path::Path) -> (OAuthStorage, String) {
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
        let v4 = refinery::Migration::unapplied(
            "V4__tenant_cells",
            include_str!("../../storage/sqlite/platform/V4__tenant_cells.sql"),
        )
        .unwrap();
        let v5 = refinery::Migration::unapplied(
            "V5__platform_ephemeral_retention",
            include_str!("../../storage/sqlite/platform/V5__platform_ephemeral_retention.sql"),
        )
        .unwrap();
        refinery::Runner::new(&[v1, v2, v3, v4, v5])
            .run(&mut conn)
            .unwrap();
        let store = Arc::new(
            SqliteAuthorizationStore::from_connection(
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
            .unwrap(),
        );
        store.initialize_issuer(1_000).unwrap();
        let admin_id = store
            .seed_administrator_and_console(
                "https://trellis.example",
                "admin",
                "Passw0rd!1234",
                1_000,
            )
            .unwrap();
        let storage = OAuthStorage::new(store, &[42u8; 32]).unwrap();
        (storage, admin_id)
    }

    fn key() -> AuthIdempotencyKey {
        AuthIdempotencyKey(IdKind::IdempotencyKey.generate().parse().unwrap())
    }

    fn make_mutation(
        actor: &str,
        key: &AuthIdempotencyKey,
        input: &impl serde::Serialize,
    ) -> Mutation {
        Mutation {
            actor: actor.to_owned(),
            request_id: key.0.to_string(),
            request_digest: digest(input).unwrap(),
            session: None,
        }
    }

    #[test]
    fn v4_seeds_tenants_supports_idempotent_crud_quotas_state_and_revoked_deletion() {
        let dir = tempfile::tempdir().unwrap();
        let (storage, admin) = open_v4_storage(dir.path());
        let store = &storage.authority;

        let listed = list_tenants(
            store,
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

        // Create workspace tenant with quotas and verify NATS material,
        // idempotency, and audit.
        let create_key = key();
        let create_req = AuthTenantCreateRequest {
            tenant_id: "krishi-dev".to_owned().into(),
            title: "Krishi Dev".to_owned().into(),
            description: Some("Development environment".to_owned().into()),
            quotas: Some(AuthTenantQuotas {
                max_storage_bytes: Some(Uint64(1024 * 1024 * 100)),
                max_memory_bytes: None,
                max_connections: Some(Uint64(50)),
                max_streams: None,
                max_consumers: None,
                extra: Default::default(),
            }),
            idempotency_key: create_key.clone(),
            extra: Default::default(),
        };
        let m = make_mutation(&admin, &create_key, &create_req);
        let created = create_tenant(&storage, &m, &create_req, 1_010).unwrap();
        assert_eq!(created.tenant.tenant_id.as_ref(), "krishi-dev");
        assert_eq!(created.tenant.state, Some(AuthTenantState::Active));
        assert!(created.tenant.transport_audience.is_some());
        assert_eq!(
            created
                .tenant
                .quotas
                .as_ref()
                .and_then(|q| q.max_connections)
                .map(u64::from),
            Some(50)
        );

        // Replay with same idempotency key returns identical result without Conflict.
        let replayed = create_tenant(&storage, &m, &create_req, 1_011).unwrap();
        assert_eq!(
            replayed.tenant.transport_audience,
            created.tenant.transport_audience
        );

        // Unsealing tenant NATS material succeeds.
        let loaded = list_workspace_tenant_accounts(&storage).unwrap();
        assert_eq!(loaded.len(), 1);
        assert_eq!(loaded[0].tenant_id, "krishi-dev");
        assert!(loaded[0].account_public_key.starts_with('A'));
        assert!(loaded[0].account_seed.starts_with("SA"));
        assert!(loaded[0].signing_seed.starts_with("SA"));

        // Disable then re-enable.
        let disable_key = key();
        let disable_req = AuthTenantStateRequest {
            tenant_id: "krishi-dev".to_owned().into(),
            expected_revision: Uint64(1),
            idempotency_key: disable_key.clone(),
            extra: Default::default(),
        };
        let disabled = set_tenant_state(
            store,
            &make_mutation(&admin, &disable_key, &disable_req),
            &disable_req,
            "disabled",
            1_020,
        )
        .unwrap();
        assert_eq!(disabled.tenant.state, Some(AuthTenantState::Disabled));
        assert_eq!(u64::from(disabled.tenant.revision.0), 2);

        let enable_key = key();
        let enable_req = AuthTenantStateRequest {
            tenant_id: "krishi-dev".to_owned().into(),
            expected_revision: Uint64(2),
            idempotency_key: enable_key.clone(),
            extra: Default::default(),
        };
        let enabled = set_tenant_state(
            store,
            &make_mutation(&admin, &enable_key, &enable_req),
            &enable_req,
            "active",
            1_030,
        )
        .unwrap();
        assert_eq!(enabled.tenant.state, Some(AuthTenantState::Active));
        assert_eq!(u64::from(enabled.tenant.revision.0), 3);

        // Verify a revoked deployment does NOT block tenant deletion (fixes Chunk 11 Bug 2).
        store
            .transaction(|connection| {
                connection.execute(
                    "INSERT INTO auth_deployments \
                     (deployment_id, participant_id, participant_kind, state, title, tenant_id) \
                     VALUES (?1, 'krishi.OldSvc', 'service', 'revoked', 'Old', 'krishi-dev')",
                    [IdKind::ServiceDeployment.generate()],
                )?;
                Ok(())
            })
            .unwrap();

        let delete_key = key();
        let delete_req = AuthTenantDeleteRequest {
            tenant_id: "krishi-dev".to_owned().into(),
            expected_revision: Uint64(3),
            idempotency_key: delete_key.clone(),
            extra: Default::default(),
        };
        let deleted = delete_tenant(
            store,
            &make_mutation(&admin, &delete_key, &delete_req),
            &delete_req,
            1_040,
        )
        .unwrap();
        assert_eq!(u64::from(deleted.revision.0), 4);

        // Verify security audit rows were emitted with tenant_id populated.
        let audit_count: i64 = store
            .read(|connection| {
                Ok(connection.query_row(
                    "SELECT COUNT(*) FROM auth_security_audit \
                     WHERE tenant_id = 'krishi-dev' AND kind LIKE 'rpc.tenants.%'",
                    [],
                    |row| row.get(0),
                )?)
            })
            .unwrap();
        assert_eq!(audit_count, 4);
    }

    #[test]
    fn workspace_admin_rbac_admin_scope_and_safe_password_reset_anti_takeover() {
        use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
        let dir = tempfile::tempdir().unwrap();
        let (storage, admin) = open_v4_storage(dir.path());
        let store = &storage.authority;
        let now = 1_800_000_000;
        let key = || -> AuthIdempotencyKey {
            IdKind::IdempotencyKey
                .generate()
                .parse::<trellis_runtime_apis::__types::Ulid>()
                .unwrap()
                .into()
        };

        // Create two workspace tenants: krishi-dev and krishi-prod.
        for (slug, title) in [("krishi-dev", "Krishi Dev"), ("krishi-prod", "Krishi Prod")] {
            let k = key();
            let req = AuthTenantCreateRequest {
                tenant_id: slug.to_owned().into(),
                title: title.to_owned().into(),
                description: None,
                quotas: None,
                idempotency_key: k.clone(),
                extra: Default::default(),
            };
            create_tenant(&storage, &make_mutation(&admin, &k, &req), &req, now).unwrap();
        }

        // 1. Non-system roles must reject System-Only capabilities in put_role.
        for forbidden in [
            "trellis.auth.v1:accounts.manage",
            "trellis.auth.v1:platform.manage",
            "trellis.auth.v1:config.manage",
            "trellis.auth.v1:config.manageSecrets",
            "trellis.auth.v1:accountFlows.deliver",
            "trellis.auth.v1:administration",
        ] {
            let k = key();
            let req = AuthRolePutRequest {
                tenant_id: Some("krishi-dev".to_owned().into()),
                role_id: None,
                title: "Bad Workspace Role".to_owned().into(),
                description: "Must fail".to_owned().into(),
                capability_ids: vec![forbidden.to_owned().into()],
                assign_to_new_users: false,
                expected_revision: Uint64(0),
                idempotency_key: k.clone(),
                extra: Default::default(),
            };
            let err = super::super::rpc_policy::put_role(
                store,
                &make_mutation(&admin, &k, &req),
                &req,
                now,
            )
            .unwrap_err();
            assert!(
                matches!(err, AuthError::Invalid(_)),
                "system-only capability {forbidden} must be rejected on workspace role, got {err:?}"
            );
        }

        // 2. Create users: dev_admin (Workspace Admin of krishi-dev only),
        //    dev_user (no other roles), and prod_user (holds a role in default/prod).
        let mk_user = |actor: &str, uname: &str, tid: Option<&str>| -> String {
            let k = key();
            let req = AuthUserCreateRequest {
                user_id: None,
                username: uname.to_owned().into(),
                display_name: uname.to_owned().into(),
                password: None,
                given_name: None,
                family_name: None,
                email: Some(format!("{uname}@example.com")),
                identities: None,
                tenant_id: tid.map(|s| s.to_owned().into()),
                initial_role_ids: None,
                idempotency_key: k.clone(),
                extra: Default::default(),
            };
            super::super::rpc_users::create_user(store, &make_mutation(actor, &k, &req), &req, now)
                .unwrap()
                .user
                .principal_id
                .to_string()
        };
        let dev_admin = {
            let k = key();
            let req = AuthUserCreateRequest {
                user_id: None,
                username: "devadmin".to_owned().into(),
                display_name: "Dev Admin".to_owned().into(),
                password: Some("a very strong dev admin password".to_owned().into()),
                given_name: None,
                family_name: None,
                email: Some("devadmin@example.com".into()),
                identities: None,
                tenant_id: None,
                initial_role_ids: None,
                idempotency_key: k.clone(),
                extra: Default::default(),
            };
            super::super::rpc_users::create_user(store, &make_mutation(&admin, &k, &req), &req, now)
                .unwrap()
                .user
                .principal_id
                .to_string()
        };
        let prod_user = mk_user(&admin, "produser", None);

        // Give dev_admin workspace-scopable `users.manage` & `roles.manage` ONLY in `krishi-dev`
        // via auth_tenant_admin_entitlements (simulating synced krishi-dev cell entitlements).
        store
            .transaction(|conn| {
                conn.execute(
                    "INSERT INTO auth_tenant_admin_entitlements \
                     (tenant_id, principal_id, capability_id, expires_at) \
                     VALUES ('krishi-dev', ?1, 'trellis.auth.v1:users.manage', NULL), \
                            ('krishi-dev', ?1, 'trellis.auth.v1:roles.manage', NULL)",
                    params![dev_admin],
                )?;
                conn.execute(
                    "INSERT INTO auth_tenant_admin_entitlements \
                     (tenant_id, principal_id, capability_id, expires_at) \
                     VALUES ('krishi-prod', ?1, 'trellis.auth.v1:users.manage', NULL)",
                    params![prod_user],
                )?;
                Ok(())
            })
            .unwrap();

        // Verify AdminScope and strict isolation: dev_admin is NOT a system admin,
        // is allowed in krishi-dev, and is denied in system & krishi-prod.
        store
            .read(|conn| {
                let scope = super::super::administration::load_admin_scope(conn, &dev_admin, now)?;
                assert!(!scope.system);
                assert!(scope.tenants.contains_key("krishi-dev"));
                assert!(!scope.tenants.contains_key("krishi-prod"));
                assert!(SqliteAuthorizationStore::require_tenant_administration(
                    conn,
                    &dev_admin,
                    "krishi-dev",
                    Administration::ManagePrincipals,
                )
                .is_ok());
                assert!(matches!(
                    SqliteAuthorizationStore::require_tenant_administration(
                        conn,
                        &dev_admin,
                        "krishi-prod",
                        Administration::ManagePrincipals,
                    ),
                    Err(AuthError::Denied)
                ));
                assert!(matches!(
                    SqliteAuthorizationStore::require_administration(
                        conn,
                        &dev_admin,
                        Administration::ManagePrincipals,
                    ),
                    Err(AuthError::Denied)
                ));
                Ok(())
            })
            .unwrap();

        // 3. Workspace Admin can create a new user in krishi-dev.
        let dev_user = mk_user(&dev_admin, "devuser", Some("krishi-dev"));

        // Create a real Console OAuth login + grant + signed SessionAuthority for dev_admin
        // and verify signed `extensions["trellis.adminScope.v1"]` with empty `critical`.
        let guest = store.create_portal_session(now).unwrap();
        let login = store
            .portal_local_login(
                &guest.cookie,
                &guest.csrf,
                &"d".repeat(43),
                ("devadmin", "a very strong dev admin password"),
                &IdKind::Request.generate(),
                now,
            )
            .unwrap();
        let manage_principals = Administration::ManagePrincipals.capability_id().to_string();
        let dpop_key = oauth_as::jwt::EcdsaP256Key::generate("dev-admin");
        let public_jwk = dpop_key.public_jwk();
        let approval = super::super::GrantApproval {
            presentation: None,
            principal_id: dev_admin.clone(),
            login_session_id: login.login_session_id,
            client_id: super::super::initialization::CONSOLE_CLIENT_ID.into(),
            binding_kind: "browser".into(),
            binding_value: "https://trellis.example".into(),
            durable_dpop_jkt: public_jwk.thumbprint(),
            public_jwk: serde_json::to_value(&public_jwk).unwrap(),
            selection: super::super::CapabilitySelection {
                required: vec![manage_principals.clone()],
                optional: Vec::new(),
            },
            approved: vec![manage_principals],
            reused_remembered: Vec::new(),
            declined: Vec::new(),
            administration_confirmed: true,
            remember: false,
            remember_until: None,
            expires_at: now + 3600,
            extends: None,
        };
        let grant = store
            .approve_grant(
                &make_mutation(&dev_admin, &key(), &approval),
                &approval,
                now,
            )
            .unwrap();
        let admission = super::super::AdmissionIdentity {
            refresh_family_id: Some(super::super::tests::oauth_family(
                store,
                &grant,
                now,
                now + 3600,
            )),
            credential: super::super::Credential::OAuthGrant(grant),
            runtime_id: URL_SAFE_NO_PAD.encode([7u8; 16]),
            session_public_key: URL_SAFE_NO_PAD.encode(
                ed25519_dalek::SigningKey::from_bytes(&[9u8; 32])
                    .verifying_key()
                    .as_bytes(),
            ),
            inbox_prefix: "_INBOX.devAdmin".into(),
        };
        let issued = super::super::tests::issue_authority(store, &admission, None, now).unwrap();
        assert!(
            issued.authority.unsigned.critical.is_empty(),
            "critical extensions must remain empty for 0.100.0 wire compatibility"
        );
        let scope_ext: super::super::administration::AdminScope = serde_json::from_value(
            issued
                .authority
                .unsigned
                .extensions
                .get(super::super::administration::ADMIN_SCOPE_EXTENSION)
                .expect("trellis.adminScope.v1 extension must be emitted on Console session")
                .clone(),
        )
        .unwrap();
        assert!(!scope_ext.system);
        assert_eq!(
            scope_ext.tenants.get("krishi-dev").map(Vec::as_slice),
            Some(
                &[
                    "trellis.auth.v1:roles.manage".to_string(),
                    "trellis.auth.v1:users.manage".to_string()
                ][..]
            )
        );
        let dev_session = issued.authority.unsigned.authorization_session_id;

        // 3a. Workspace Admin requesting raw reset token for dev_user
        //     (no access outside krishi-dev) SUCCEEDS.
        let k1 = key();
        let reset_dev = AuthPasswordResetCreateRequest {
            user_id: dev_user.parse().unwrap(),
            tenant_id: Some("krishi-dev".to_owned().into()),
            delivery: Some(AuthPasswordResetDelivery::Token),
            idempotency_key: k1.clone(),
            extra: Default::default(),
        };
        let res_dev = super::super::oauth::account::create_reset(
            &storage,
            &make_mutation(&dev_admin, &k1, &reset_dev),
            &reset_dev,
            &dev_session,
            now,
        )
        .unwrap();
        assert!(!res_dev.token.is_empty());
        assert_eq!(res_dev.delivery, Some(AuthPasswordResetDelivery::Token));

        // 3b. Anti-takeover: Workspace Admin requesting raw reset token for
        //     prod_user (has access in krishi-prod) is DENIED!
        let k2 = key();
        let reset_prod_token = AuthPasswordResetCreateRequest {
            user_id: prod_user.parse().unwrap(),
            tenant_id: Some("krishi-dev".to_owned().into()),
            delivery: Some(AuthPasswordResetDelivery::Token),
            idempotency_key: k2.clone(),
            extra: Default::default(),
        };
        let err_prod = super::super::oauth::account::create_reset(
            &storage,
            &make_mutation(&dev_admin, &k2, &reset_prod_token),
            &reset_prod_token,
            &dev_session,
            now,
        )
        .unwrap_err();
        assert!(matches!(err_prod, AuthError::Denied));

        // 3c. Blind notify: Workspace Admin requesting `delivery: Notify` for prod_user SUCCEEDS
        //     without returning the raw token AND queues `AccountFlow.Requested`!
        let k3 = key();
        let reset_prod_notify = AuthPasswordResetCreateRequest {
            user_id: prod_user.parse().unwrap(),
            tenant_id: Some("krishi-dev".to_owned().into()),
            delivery: Some(AuthPasswordResetDelivery::Notify),
            idempotency_key: k3.clone(),
            extra: Default::default(),
        };
        let res_notify = super::super::oauth::account::create_reset(
            &storage,
            &make_mutation(&dev_admin, &k3, &reset_prod_notify),
            &reset_prod_notify,
            &dev_session,
            now,
        )
        .unwrap();
        assert!(
            res_notify.token.is_empty(),
            "notify delivery must never return raw reset token"
        );
        assert_eq!(res_notify.delivery, Some(AuthPasswordResetDelivery::Notify));
        assert!(res_notify.flow_id.is_some());

        // Verify AccountFlow.Requested post-commit event was enqueued without any secret token.
        let event_payload: String = store
            .read(|conn| {
                Ok(conn.query_row(
                    "SELECT payload_json FROM auth_post_commit_actions \
                     WHERE kind = 'event' AND payload_json LIKE '%AccountFlow.Requested%' \
                     ORDER BY action_id DESC LIMIT 1",
                    [],
                    |row| row.get(0),
                )?)
            })
            .unwrap();
        let val: serde_json::Value = serde_json::from_str(&event_payload).unwrap();
        assert_eq!(val["event"]["kind"], "password_reset");
        assert_eq!(val["event"]["principalId"], prod_user);
        assert!(val["event"].get("token").is_none());
    }
}
