//! First-class Trellis Tenants CRUD, NATS account material, quotas, and ownership helpers.

use std::sync::{Arc, OnceLock};

use serde_json::Value;
use sqlx::{PgConnection, PgPool};
use tokio::sync::Mutex;
use trellis_bootstrap::{TenantNatsAccount, TenantNatsQuotas};
use trellis_protocol::model::IdKind;
use trellis_rs::generated::{ParticipantDescriptor, Uint64};
use trellis_runtime_apis::{
    __types::{CursorPage, CursorPageInfo},
    apis::trellis_auth_v1::Provider,
    types::*,
};

use super::{
    oauth::storage::OAuthStorage,
    postgres::{
        timestamp, AuthError, Mutation, PostgresAuthorizationStore,
        DEFAULT_TENANT_ID as PG_DEFAULT_TENANT_ID, SYSTEM_TENANT_ID as PG_SYSTEM_TENANT_ID,
    },
    rpc::{caller, mutation, rpc_error},
    Administration, OAuthEngine,
};

pub(crate) const SYSTEM_TENANT_ID: &str = PG_SYSTEM_TENANT_ID;
pub(crate) const DEFAULT_TENANT_ID: &str = PG_DEFAULT_TENANT_ID;

const SEAL_NATS_ACCOUNT: &str = "tenantNatsAccount";
const SEAL_NATS_SIGNING: &str = "tenantNatsSigning";
const SEAL_NATS_USER: &str = "tenantNatsUser";

static RECONCILE_LOCK: OnceLock<Mutex<()>> = OnceLock::new();

/// Serializes tenant NATS account reconciliation so concurrent tenant CRUD
/// mutations never race on broker account JWT pushes (#263).
pub(crate) async fn serialize_reconcile<F, Fut, T>(f: F) -> T
where
    F: FnOnce() -> Fut,
    Fut: std::future::Future<Output = T>,
{
    let _guard = RECONCILE_LOCK.get_or_init(|| Mutex::new(())).lock().await;
    f().await
}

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
    /// Hash of the last NATS account JWT material pushed to the broker (#260).
    pub(crate) applied_quotas_hash: Option<String>,
}

impl std::fmt::Debug for LoadedTenantNats {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LoadedTenantNats")
            .field("tenant_id", &self.tenant_id)
            .field("instance_id", &self.instance_id)
            .field("enabled", &self.enabled)
            .field("account_public_key", &self.account_public_key)
            .field("quotas", &self.quotas)
            .field("applied_quotas_hash", &self.applied_quotas_hash)
            .finish_non_exhaustive()
    }
}

/// Loads the interrupted-restore stream ledger for `tenant_id` (#256).
pub(crate) async fn load_restored_streams(
    pool: &PgPool,
    tenant_id: &str,
) -> Result<serde_json::Map<String, Value>, AuthError> {
    let val: Option<Value> = sqlx::query_scalar(
        "SELECT restored_streams_json FROM trellis_platform.tenants WHERE tenant_id = $1",
    )
    .bind(tenant_id)
    .fetch_optional(pool)
    .await?;
    Ok(val.and_then(|v| v.as_object().cloned()).unwrap_or_default())
}

/// Records a restored JetStream stream entry in `tenants.restored_streams_json` (#256).
pub(crate) async fn record_restored_stream(
    pool: &PgPool,
    tenant_id: &str,
    stream_name: &str,
    backup_id: &str,
    restored_at: i64,
) -> Result<(), AuthError> {
    let patch = serde_json::json!({
        stream_name: {
            "backupId": backup_id,
            "restoredAt": restored_at,
        }
    });
    sqlx::query(
        "UPDATE trellis_platform.tenants \
         SET restored_streams_json = restored_streams_json || $2 \
         WHERE tenant_id = $1",
    )
    .bind(tenant_id)
    .bind(patch)
    .execute(pool)
    .await?;
    Ok(())
}

/// Clears a stream entry from `tenants.restored_streams_json` after restore completes (#256).
pub(crate) async fn clear_restored_stream(
    pool: &PgPool,
    tenant_id: &str,
    stream_name: &str,
) -> Result<(), AuthError> {
    sqlx::query(
        "UPDATE trellis_platform.tenants \
         SET restored_streams_json = restored_streams_json - $2 \
         WHERE tenant_id = $1",
    )
    .bind(tenant_id)
    .bind(stream_name)
    .execute(pool)
    .await?;
    Ok(())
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
            let mut page = list_tenants(&store, &actor, &input)
                .await
                .map_err(rpc_error)?;
            if let Some(cells) = engine.tenant_cells() {
                cells
                    .populate_usage(&mut page.items, engine.operational())
                    .await;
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
            let mut resp = get_tenant(&store, &actor, &input)
                .await
                .map_err(rpc_error)?;
            if let Some(cells) = engine.tenant_cells() {
                cells
                    .populate_usage(std::slice::from_mut(&mut resp.tenant), engine.operational())
                    .await;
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
            let result = create_tenant(&storage, &identity, &input, crate::clock::unix_now())
                .await
                .map_err(rpc_error)?;
            if let Some(cells) = engine.tenant_cells() {
                if let Err(error) = serialize_reconcile(|| cells.reconcile()).await {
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
            let result = update_tenant(&store, &identity, &input, crate::clock::unix_now())
                .await
                .map_err(rpc_error)?;
            if let Some(cells) = engine.tenant_cells() {
                if let Err(error) = serialize_reconcile(|| cells.reconcile()).await {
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
            let result = set_tenant_state(
                &store,
                &identity,
                &input,
                "active",
                crate::clock::unix_now(),
            )
            .await
            .map_err(rpc_error)?;
            if let Some(cells) = engine.tenant_cells() {
                if let Err(error) = serialize_reconcile(|| cells.reconcile()).await {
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
            let result = set_tenant_state(
                &store,
                &identity,
                &input,
                "disabled",
                crate::clock::unix_now(),
            )
            .await
            .map_err(rpc_error)?;
            if let Some(cells) = engine.tenant_cells() {
                if let Err(error) = serialize_reconcile(|| cells.reconcile()).await {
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
            let result = delete_tenant(&store, &identity, &input, crate::clock::unix_now())
                .await
                .map_err(rpc_error)?;
            if let Some(cells) = engine.tenant_cells() {
                if let Err(error) = serialize_reconcile(|| cells.reconcile()).await {
                    tracing::warn!(%error, "failed to reconcile tenant cells after delete");
                }
            }
            Ok(result)
        }
    });
}

async fn require_tenant_read(conn: &mut PgConnection, actor: &str) -> Result<(), AuthError> {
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
    for capability in ALLOWED {
        if PostgresAuthorizationStore::require_administration(conn, actor, capability)
            .await
            .is_ok()
        {
            return Ok(());
        }
    }
    Err(AuthError::Denied)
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

#[derive(sqlx::FromRow)]
struct TenantRow {
    tenant_id: String,
    kind: String,
    state: String,
    title: String,
    description: String,
    nats_account_public_key: Option<String>,
    quotas_json: Value,
    revision: i64,
    created_at: i64,
    updated_at: i64,
}

impl TenantRow {
    fn into_wire(
        self,
        counts: AuthTenantCounts,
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
        let quotas: TenantNatsQuotas = serde_json::from_value(self.quotas_json).unwrap_or_default();
        let transport_audience = match self.tenant_id.as_str() {
            DEFAULT_TENANT_ID | SYSTEM_TENANT_ID => Some(default_account.to_owned()),
            _ => self.nats_account_public_key,
        };
        let revision = u64::try_from(self.revision).unwrap_or(1);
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
            revision: AuthRevision(revision.into()),
            created_at: timestamp(self.created_at)?,
            updated_at: timestamp(self.updated_at)?,
            extra: Default::default(),
        })
    }
}

/// Load one result per requested ID, in page order, independently of NATS availability.
pub(crate) async fn load_tenant_counts(
    conn: &mut PgConnection,
    ids: &[String],
) -> Result<Vec<AuthTenantCounts>, AuthError> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let rows = sqlx::query!(
        r#"SELECT
            ARRAY(SELECT participant_id FROM trellis_platform.deployments
                   WHERE tenant_id = t.id AND state != 'revoked') AS "participants!",
            (SELECT COUNT(*) FROM trellis_platform.accepted_apis
              WHERE tenant_id = t.id AND api_id NOT LIKE 'trellis.%') AS "apis!",
            (SELECT COUNT(*) FROM trellis_platform.roles
              WHERE tenant_id = t.id AND state = 'active') AS "roles!",
            (SELECT COUNT(*) FROM trellis_platform.oauth_clients
              WHERE tenant_id = t.id AND state != 'deleted'
                AND client_id NOT IN ('trellis.console','trellis.cli')) AS "clients!"
           FROM unnest($1::text[]) WITH ORDINALITY AS t(id, pos) ORDER BY t.pos"#,
        ids,
    )
    .fetch_all(conn)
    .await?;
    Ok(rows
        .into_iter()
        .map(|r| {
            let deployments = r
                .participants
                .iter()
                .filter(|id| !is_system_participant(id))
                .count();
            AuthTenantCounts {
                deployments: u64::try_from(deployments).unwrap_or(0).into(),
                apis: u64::try_from(r.apis).unwrap_or(0).into(),
                roles: u64::try_from(r.roles).unwrap_or(0).into(),
                clients: u64::try_from(r.clients).unwrap_or(0).into(),
                extra: Default::default(),
            }
        })
        .collect())
}

async fn load_tenant(
    conn: &mut PgConnection,
    default_account: &str,
    tenant_id: &str,
) -> Result<Option<AuthTenant>, AuthError> {
    let row: Option<TenantRow> = sqlx::query_as(
        "SELECT tenant_id, kind, state, title, description, nats_account_public_key, \
                quotas_json, revision, created_at, updated_at \
         FROM trellis_platform.tenants \
         WHERE tenant_id = $1",
    )
    .bind(tenant_id)
    .fetch_optional(&mut *conn)
    .await?;
    match row {
        Some(r) => {
            let counts = load_tenant_counts(conn, std::slice::from_ref(&r.tenant_id))
                .await?
                .pop()
                .ok_or(sqlx::Error::RowNotFound)?;
            Ok(Some(r.into_wire(counts, default_account)?))
        }
        None => Ok(None),
    }
}

/// Ensures every non-default workspace tenant row has a generated `instance_id`
/// and sealed NATS account material.
pub(crate) async fn ensure_workspace_tenant_accounts(
    storage: &OAuthStorage,
) -> Result<bool, AuthError> {
    let missing: Vec<String> = sqlx::query_scalar(
        "SELECT tenant_id FROM trellis_platform.tenants \
         WHERE kind = 'workspace' AND tenant_id != $1 \
           AND (nats_account_public_key IS NULL OR instance_id IS NULL \
                OR sealed_nats_account_seed IS NULL \
                OR sealed_nats_signing_seed IS NULL \
                OR sealed_nats_user_creds IS NULL)",
    )
    .bind(DEFAULT_TENANT_ID)
    .fetch_all(storage.authority.pool())
    .await?;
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
    storage
        .authority
        .transaction("ensure_workspace_tenant_accounts", |tx| {
            let prepared = prepared.clone();
            Box::pin(async move {
                let now = crate::clock::unix_now();
                for (tenant_id, instance_id, pubkey, sealed_account, sealed_signing, sealed_user) in
                    prepared
                {
                    sqlx::query(
                        "UPDATE trellis_platform.tenants \
                         SET instance_id = COALESCE(instance_id, $2), \
                             nats_account_public_key = COALESCE(nats_account_public_key, $3), \
                             sealed_nats_account_seed = COALESCE(sealed_nats_account_seed, $4), \
                             sealed_nats_signing_seed = COALESCE(sealed_nats_signing_seed, $5), \
                             sealed_nats_user_creds = COALESCE(sealed_nats_user_creds, $6), \
                             updated_at = $7 \
                         WHERE tenant_id = $1",
                    )
                    .bind(&tenant_id)
                    .bind(&instance_id)
                    .bind(&pubkey)
                    .bind(&sealed_account)
                    .bind(&sealed_signing)
                    .bind(&sealed_user)
                    .bind(now)
                    .execute(tx.conn())
                    .await?;
                }
                tx.mark_tenants_changed();
                Ok(true)
            })
        })
        .await
}

#[derive(sqlx::FromRow)]
struct TenantAccountRow {
    tenant_id: String,
    instance_id: Option<String>,
    state: String,
    nats_account_public_key: Option<String>,
    sealed_nats_account_seed: Option<Vec<u8>>,
    sealed_nats_signing_seed: Option<Vec<u8>>,
    sealed_nats_user_creds: Option<Vec<u8>>,
    quotas_json: Value,
    applied_quotas_hash: Option<String>,
}

/// Returns all non-default workspace tenants with their unsealed NATS account material.
pub(crate) async fn list_workspace_tenant_accounts(
    storage: &OAuthStorage,
) -> Result<Vec<LoadedTenantNats>, AuthError> {
    let rows: Vec<TenantAccountRow> = sqlx::query_as(
        "SELECT tenant_id, instance_id, state, nats_account_public_key, \
                sealed_nats_account_seed, sealed_nats_signing_seed, \
                sealed_nats_user_creds, quotas_json, applied_quotas_hash \
         FROM trellis_platform.tenants \
         WHERE kind = 'workspace' AND tenant_id != $1 \
         ORDER BY tenant_id ASC",
    )
    .bind(DEFAULT_TENANT_ID)
    .fetch_all(storage.authority.pool())
    .await?;

    let mut loaded = Vec::with_capacity(rows.len());
    for row in rows {
        let (Some(instance_id), Some(account_public_key), Some(sa), Some(ss), Some(su)) = (
            row.instance_id,
            row.nats_account_public_key,
            row.sealed_nats_account_seed,
            row.sealed_nats_signing_seed,
            row.sealed_nats_user_creds,
        ) else {
            continue;
        };
        let account_seed: String = storage
            .decode(SEAL_NATS_ACCOUNT, &row.tenant_id, &sa)
            .map_err(|_| AuthError::Unavailable)?;
        let signing_seed: String = storage
            .decode(SEAL_NATS_SIGNING, &row.tenant_id, &ss)
            .map_err(|_| AuthError::Unavailable)?;
        let user_creds: String = storage
            .decode(SEAL_NATS_USER, &row.tenant_id, &su)
            .map_err(|_| AuthError::Unavailable)?;
        let quotas: TenantNatsQuotas = serde_json::from_value(row.quotas_json).unwrap_or_default();
        loaded.push(LoadedTenantNats {
            tenant_id: row.tenant_id,
            instance_id,
            enabled: row.state == "active",
            account_public_key,
            account_seed,
            signing_seed,
            user_creds,
            quotas,
            applied_quotas_hash: row.applied_quotas_hash,
        });
    }
    Ok(loaded)
}

/// Returns the configured NATS/JetStream quotas for the built-in `default` tenant.
pub(crate) async fn default_tenant_quotas(
    store: &PostgresAuthorizationStore,
) -> Result<TenantNatsQuotas, AuthError> {
    let quotas_json: Option<Value> =
        sqlx::query_scalar("SELECT quotas_json FROM trellis_platform.tenants WHERE tenant_id = $1")
            .bind(DEFAULT_TENANT_ID)
            .fetch_optional(store.pool())
            .await?;
    Ok(quotas_json
        .and_then(|raw| serde_json::from_value(raw).ok())
        .unwrap_or_default())
}

pub(crate) async fn list_tenants(
    store: &PostgresAuthorizationStore,
    actor: &str,
    input: &AuthTenantsListRequest,
) -> Result<AuthTenantsListResponse, AuthError> {
    let mut conn = store.pool().acquire().await?;
    require_tenant_read(&mut conn, actor).await?;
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

    let mut rows: Vec<TenantRow> = sqlx::query_as(
        "SELECT tenant_id, kind, state, title, description, nats_account_public_key,
                quotas_json, revision, created_at, updated_at
         FROM trellis_platform.tenants
         WHERE ($1::text IS NULL OR strpos(lower(tenant_id || ' ' || title || ' ' || description), $1) > 0)
           AND ($2::boolean IS NULL OR (kind = 'system', tenant_id COLLATE \"C\") > ($2, $3))
         ORDER BY kind = 'system', tenant_id COLLATE \"C\" LIMIT $4",
    )
    .bind(search)
    .bind(cursor_key.map(|(rank,_)| rank == 1))
    .bind(cursor_key.map(|(_,id)| id))
    .bind(i64::try_from(limit + 1).unwrap_or(201))
    .fetch_all(&mut *conn)
    .await?;
    let has_more = rows.len() > limit;
    rows.truncate(limit);
    let ids = rows.iter().map(|r| r.tenant_id.clone()).collect::<Vec<_>>();
    let counts = load_tenant_counts(&mut conn, &ids).await?;
    let items = rows
        .into_iter()
        .zip(counts)
        .map(|(row, counts)| row.into_wire(counts, &store.settings.account))
        .collect::<Result<Vec<_>, _>>()?;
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
}

pub(crate) async fn get_tenant(
    store: &PostgresAuthorizationStore,
    actor: &str,
    input: &AuthTenantGetRequest,
) -> Result<AuthTenantGetResponse, AuthError> {
    let mut conn = store.pool().acquire().await?;
    require_tenant_read(&mut conn, actor).await?;
    let id = input.tenant_id.as_ref();
    let tenant = load_tenant(&mut conn, &store.settings.account, id)
        .await?
        .ok_or_else(|| AuthError::NotFound(format!("tenant {id}")))?;
    Ok(AuthTenantGetResponse {
        tenant,
        extra: Default::default(),
    })
}

pub(crate) async fn create_tenant(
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
    let quotas_json = serde_json::to_value(&quotas)?;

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
        .mutate("rpc.tenants.create", identity, input, now, |tx| {
            let tenant_id = tenant_id.clone();
            let title = title.clone();
            let description = description.clone();
            let instance_id = instance_id.clone();
            let pubkey = account.account_public_key.clone();
            let sealed_account = sealed_account.clone();
            let sealed_signing = sealed_signing.clone();
            let sealed_user = sealed_user.clone();
            let quotas_json = quotas_json.clone();
            let default_account = default_account.clone();
            Box::pin(async move {
                PostgresAuthorizationStore::require_administration(
                    tx.conn(),
                    &identity.actor,
                    Administration::ManagePlatform,
                )
                .await?;
                if load_tenant(tx.conn(), &default_account, &tenant_id)
                    .await?
                    .is_some()
                {
                    return Err(AuthError::Conflict(format!(
                        "tenant '{tenant_id}' already exists"
                    )));
                }
                // A new broker account cannot resume the old account's stream
                // cursors. Split-role installations may have only some schemas.
                for table in [
                    "trellis_jobs.jobs_projection_checkpoint",
                    "trellis_jobs.jobs_schedules",
                    "trellis_jobs.pending_schedule_publishes",
                    "trellis_events.projection_checkpoints",
                    "trellis_health.health_projection_meta",
                    "trellis_webhooks.webhook_attempts",
                    "trellis_webhooks.webhook_secret_matches",
                ] {
                    let installed: bool = sqlx::query_scalar("SELECT to_regclass($1) IS NOT NULL")
                        .bind(table).fetch_one(tx.conn()).await?;
                    if installed && sqlx::query_scalar::<_,bool>(sqlx::AssertSqlSafe(format!(
                        "SELECT EXISTS(SELECT 1 FROM {table} WHERE tenant_id=$1)"
                    ))).bind(&tenant_id).fetch_one(tx.conn()).await? {
                        return Err(AuthError::Conflict(format!(
                            "tenant '{tenant_id}' still has retained data from a previous account"
                        )));
                    }
                }
                sqlx::query(
                    "INSERT INTO trellis_platform.tenants ( \
                        tenant_id, kind, state, title, description, instance_id, \
                        nats_account_public_key, sealed_nats_account_seed, \
                        sealed_nats_signing_seed, sealed_nats_user_creds, \
                        quotas_json, revision, created_at, updated_at \
                     ) VALUES ($1, 'workspace', 'active', $2, $3, $4, $5, $6, $7, $8, $9, 1, $10, $10)",
                )
                .bind(&tenant_id)
                .bind(&title)
                .bind(&description)
                .bind(&instance_id)
                .bind(&pubkey)
                .bind(&sealed_account)
                .bind(&sealed_signing)
                .bind(&sealed_user)
                .bind(&quotas_json)
                .bind(now)
                .execute(tx.conn())
                .await?;
                tx.mark_tenants_changed();
                let tenant = load_tenant(tx.conn(), &default_account, &tenant_id)
                    .await?
                    .ok_or_else(|| AuthError::NotFound(format!("tenant {tenant_id}")))?;
                Ok(AuthTenantMutationResponse {
                    tenant,
                    extra: Default::default(),
                })
            })
        })
        .await
}

pub(crate) async fn update_tenant(
    store: &PostgresAuthorizationStore,
    identity: &Mutation,
    input: &AuthTenantUpdateRequest,
    now: i64,
) -> Result<AuthTenantMutationResponse, AuthError> {
    let id = input.tenant_id.as_ref().to_owned();
    let title = input.title.as_ref().trim().to_owned();
    if title.is_empty() {
        return Err(AuthError::Invalid("title must not be empty".into()));
    }
    let description = input
        .description
        .as_ref()
        .map(|d| d.as_ref().trim().to_owned())
        .unwrap_or_default();
    let next_quotas: Option<Value> = input
        .quotas
        .as_ref()
        .map(|q| quotas_from_wire(Some(q)).and_then(|v| Ok(serde_json::to_value(&v)?)))
        .transpose()?;
    let default_account = store.settings.account.clone();
    let expected_rev: u64 = input.expected_revision.into();

    store
        .mutate("rpc.tenants.update", identity, input, now, |tx| {
            let id = id.clone();
            let title = title.clone();
            let description = description.clone();
            let next_quotas = next_quotas.clone();
            let default_account = default_account.clone();
            Box::pin(async move {
                PostgresAuthorizationStore::require_administration(
                    tx.conn(),
                    &identity.actor,
                    Administration::ManagePlatform,
                )
                .await?;
                let existing = load_tenant(tx.conn(), &default_account, &id)
                    .await?
                    .ok_or_else(|| AuthError::NotFound(format!("tenant {id}")))?;
                if existing.kind == AuthTenantKind::System {
                    return Err(AuthError::Invalid(
                        "the built-in system tenant cannot be modified".into(),
                    ));
                }
                let existing_rev: u64 = existing.revision.0.into();
                if existing_rev != expected_rev {
                    return Err(AuthError::Conflict("tenant revision mismatch".into()));
                }
                let next_rev =
                    i64::try_from(existing_rev + 1).map_err(|_| AuthError::Unavailable)?;
                if let Some(ref quotas_json) = next_quotas {
                    // Clearing or changing quotas resets applied_quotas_hash so the next
                    // reconciliation is guaranteed to push the updated NATS account JWT (#260).
                    sqlx::query(
                        "UPDATE trellis_platform.tenants \
                         SET title = $2, description = $3, quotas_json = $4, \
                             applied_quotas_hash = NULL, revision = $5, updated_at = $6 \
                         WHERE tenant_id = $1",
                    )
                    .bind(&id)
                    .bind(&title)
                    .bind(&description)
                    .bind(quotas_json)
                    .bind(next_rev)
                    .bind(now)
                    .execute(tx.conn())
                    .await?;
                } else {
                    sqlx::query(
                        "UPDATE trellis_platform.tenants \
                         SET title = $2, description = $3, revision = $4, updated_at = $5 \
                         WHERE tenant_id = $1",
                    )
                    .bind(&id)
                    .bind(&title)
                    .bind(&description)
                    .bind(next_rev)
                    .bind(now)
                    .execute(tx.conn())
                    .await?;
                }
                tx.mark_tenants_changed();
                let tenant = load_tenant(tx.conn(), &default_account, &id)
                    .await?
                    .ok_or_else(|| AuthError::NotFound(format!("tenant {id}")))?;
                Ok(AuthTenantMutationResponse {
                    tenant,
                    extra: Default::default(),
                })
            })
        })
        .await
}

pub(crate) async fn set_tenant_state(
    store: &PostgresAuthorizationStore,
    identity: &Mutation,
    input: &AuthTenantStateRequest,
    next_state: &'static str,
    now: i64,
) -> Result<AuthTenantMutationResponse, AuthError> {
    let id = input.tenant_id.as_ref().to_owned();
    let purpose = if next_state == "active" {
        "rpc.tenants.enable"
    } else {
        "rpc.tenants.disable"
    };
    let default_account = store.settings.account.clone();
    let expected_rev: u64 = input.expected_revision.into();
    store
        .mutate(purpose, identity, input, now, |tx| {
            let id = id.clone();
            let default_account = default_account.clone();
            Box::pin(async move {
                PostgresAuthorizationStore::require_administration(
                    tx.conn(),
                    &identity.actor,
                    Administration::ManagePlatform,
                )
                .await?;
                let existing = load_tenant(tx.conn(), &default_account, &id)
                    .await?
                    .ok_or_else(|| AuthError::NotFound(format!("tenant {id}")))?;
                if existing.kind == AuthTenantKind::System || id == DEFAULT_TENANT_ID {
                    return Err(AuthError::Invalid(
                        "built-in system and default tenants cannot be disabled".into(),
                    ));
                }
                let existing_rev: u64 = existing.revision.0.into();
                if existing_rev != expected_rev {
                    return Err(AuthError::Conflict("tenant revision mismatch".into()));
                }
                let next_rev =
                    i64::try_from(existing_rev + 1).map_err(|_| AuthError::Unavailable)?;
                sqlx::query(
                    "UPDATE trellis_platform.tenants \
                     SET state = $2, revision = $3, updated_at = $4 \
                     WHERE tenant_id = $1",
                )
                .bind(&id)
                .bind(next_state)
                .bind(next_rev)
                .bind(now)
                .execute(tx.conn())
                .await?;
                tx.mark_tenants_changed();
                let tenant = load_tenant(tx.conn(), &default_account, &id)
                    .await?
                    .ok_or_else(|| AuthError::NotFound(format!("tenant {id}")))?;
                Ok(AuthTenantMutationResponse {
                    tenant,
                    extra: Default::default(),
                })
            })
        })
        .await
}

pub(crate) async fn delete_tenant(
    store: &PostgresAuthorizationStore,
    identity: &Mutation,
    input: &AuthTenantDeleteRequest,
    now: i64,
) -> Result<AuthMutationResult, AuthError> {
    let id = input.tenant_id.as_ref().to_owned();
    let default_account = store.settings.account.clone();
    let expected_rev: u64 = input.expected_revision.into();
    store
        .mutate("rpc.tenants.delete", identity, input, now, |tx| {
            let id = id.clone();
            let default_account = default_account.clone();
            Box::pin(async move {
                PostgresAuthorizationStore::require_administration(
                    tx.conn(),
                    &identity.actor,
                    Administration::ManagePlatform,
                )
                .await?;
                let existing = load_tenant(tx.conn(), &default_account, &id)
                    .await?
                    .ok_or_else(|| AuthError::NotFound(format!("tenant {id}")))?;
                if existing.kind == AuthTenantKind::System
                    || existing.tenant_id.as_ref() == DEFAULT_TENANT_ID
                {
                    return Err(AuthError::Invalid(
                        "built-in system and default tenants cannot be deleted".into(),
                    ));
                }
                let existing_rev: u64 = existing.revision.0.into();
                if existing_rev != expected_rev {
                    return Err(AuthError::Conflict("tenant revision mismatch".into()));
                }
                let dep_count: i64 = sqlx::query_scalar(
                    "SELECT COUNT(*) FROM trellis_platform.deployments \
                     WHERE tenant_id = $1 AND state != 'revoked'",
                )
                .bind(&id)
                .fetch_one(tx.conn())
                .await?;
                let claim_count: i64 = sqlx::query_scalar(
                    "SELECT COUNT(*) FROM trellis_platform.service_claims \
                     WHERE tenant_id = $1 AND state = 'waiting'",
                )
                .bind(&id)
                .fetch_one(tx.conn())
                .await?;
                let api_count: i64 = sqlx::query_scalar(
                    "SELECT COUNT(*) FROM trellis_platform.accepted_apis WHERE tenant_id = $1",
                )
                .bind(&id)
                .fetch_one(tx.conn())
                .await?;
                let role_count: i64 = sqlx::query_scalar(
                    "SELECT COUNT(*) FROM trellis_platform.roles \
                     WHERE tenant_id = $1 AND state = 'active'",
                )
                .bind(&id)
                .fetch_one(tx.conn())
                .await?;
                let client_count: i64 = sqlx::query_scalar(
                    "SELECT COUNT(*) FROM trellis_platform.oauth_clients \
                     WHERE tenant_id = $1 AND state != 'deleted'",
                )
                .bind(&id)
                .fetch_one(tx.conn())
                .await?;
                if dep_count > 0
                    || claim_count > 0
                    || api_count > 0
                    || role_count > 0
                    || client_count > 0
                {
                    return Err(AuthError::Conflict(format!(
                        "tenant '{id}' still owns {dep_count} deployments, {claim_count} pending claims, \
                         {api_count} APIs, {role_count} roles, and {client_count} apps"
                    )));
                }
                // Remove revoked/deleted/retired records referencing this tenant in
                // foreign-key dependency order before deleting the tenant row itself.
                for statement in [
                    "DELETE FROM trellis_platform.attachments WHERE tenant_id = $1",
                    "DELETE FROM trellis_platform.session_authorities WHERE tenant_id = $1",
                    "DELETE FROM trellis_platform.authorization_sessions WHERE tenant_id = $1",
                    "DELETE FROM trellis_platform.oauth_artifacts WHERE tenant_id = $1",
                    "DELETE FROM trellis_platform.oauth_families WHERE tenant_id = $1",
                    "DELETE FROM trellis_platform.oauth_grants WHERE tenant_id = $1",
                    "DELETE FROM trellis_platform.remembered_consent \
                     WHERE tenant_id = $1 OR capability_tenant_id = $1",
                    "DELETE FROM trellis_platform.account_flows WHERE tenant_id = $1",
                    "DELETE FROM trellis_platform.hook_deliveries WHERE tenant_id = $1",
                    "DELETE FROM trellis_platform.hook_transitions WHERE tenant_id = $1",
                    "DELETE FROM trellis_platform.hook_intake WHERE tenant_id = $1",
                    "DELETE FROM trellis_platform.hook_destinations WHERE tenant_id = $1",
                    "DELETE FROM trellis_platform.hook_sources WHERE tenant_id = $1",
                    "DELETE FROM trellis_platform.hook_pressure WHERE tenant_id = $1",
                    "DELETE FROM trellis_platform.http_staged_approvals WHERE tenant_id = $1",
                    "DELETE FROM trellis_platform.http_contexts WHERE tenant_id = $1",
                    "DELETE FROM trellis_platform.http_approvals WHERE tenant_id = $1",
                    "DELETE FROM trellis_platform.http_key_apis WHERE tenant_id = $1",
                    "DELETE FROM trellis_platform.http_keys WHERE tenant_id = $1",
                    "DELETE FROM trellis_platform.http_mounts WHERE tenant_id = $1",
                    "DELETE FROM trellis_platform.http_revisions WHERE tenant_id = $1",
                    "DELETE FROM trellis_platform.http_apis WHERE tenant_id = $1",
                    "DELETE FROM trellis_platform.service_export_spools WHERE tenant_id = $1",
                    "DELETE FROM trellis_platform.role_assignments \
                     WHERE tenant_id = $1 \
                        OR (role_id, role_generation) IN ( \
                            SELECT role_id, identity_generation \
                            FROM trellis_platform.roles \
                            WHERE tenant_id = $1 AND state != 'active' \
                        )",
                    "DELETE FROM trellis_platform.roles \
                     WHERE tenant_id = $1 AND state != 'active'",
                    "DELETE FROM trellis_platform.direct_capabilities \
                     WHERE tenant_id = $1 OR capability_tenant_id = $1",
                    "DELETE FROM trellis_platform.config_secret_generations WHERE tenant_id = $1",
                    "DELETE FROM trellis_platform.config_revisions WHERE tenant_id = $1",
                    "DELETE FROM trellis_platform.oauth_clients \
                     WHERE tenant_id = $1 AND state = 'deleted'",
                    "DELETE FROM trellis_platform.provider_certificates WHERE tenant_id = $1",
                    "DELETE FROM trellis_platform.service_claims \
                     WHERE tenant_id = $1 AND state != 'waiting'",
                    "DELETE FROM trellis_platform.service_updates WHERE tenant_id = $1",
                    "DELETE FROM trellis_platform.identity_tombstones WHERE tenant_id = $1",
                    "DELETE FROM trellis_platform.deployments \
                     WHERE tenant_id = $1 AND state = 'revoked'",
                    "DELETE FROM trellis_platform.principals WHERE tenant_id=$1 AND kind='service_account'",
                    "UPDATE trellis_platform.principals SET tenant_id = NULL WHERE tenant_id = $1",
                    "DELETE FROM trellis_platform.resource_binding_evidence \
                     WHERE tenant_id = $1 OR participant_tenant_id = $1",
                    "DELETE FROM trellis_platform.installed_participants WHERE tenant_id = $1",
                    "DELETE FROM trellis_platform.package_evidence WHERE tenant_id = $1",
                    "DELETE FROM trellis_platform.resource_removals WHERE tenant_id = $1",
                    "DELETE FROM trellis_platform.resources WHERE tenant_id = $1",
                    "DELETE FROM trellis_platform.capability_identities WHERE tenant_id = $1",
                    "DELETE FROM trellis_platform.api_verification_snapshots WHERE tenant_id = $1",
                    "DELETE FROM trellis_platform.api_reviews WHERE tenant_id = $1",
                    "DELETE FROM trellis_platform.issuer_rotations WHERE tenant_id = $1",
                    "DELETE FROM trellis_platform.post_commit_actions WHERE tenant_id = $1",
                    "DELETE FROM trellis_platform.enforcement_work WHERE tenant_id = $1",
                    "DELETE FROM trellis_platform.idempotency_results WHERE tenant_id = $1",
                ] {
                    sqlx::query(statement).bind(&id).execute(tx.conn()).await?;
                }
                sqlx::query("DELETE FROM trellis_platform.tenants WHERE tenant_id = $1")
                    .bind(&id)
                    .execute(tx.conn())
                    .await?;
                tx.mark_tenants_changed();
                Ok(AuthMutationResult {
                    revision: AuthRevision((existing_rev + 1).into()),
                    enforcement: None,
                    extra: Default::default(),
                })
            })
        })
        .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::platform::auth::postgres::{digest, AuthSettings};

    async fn open_pg_storage() -> (
        trellis_local_postgres::test_harness::TestPostgres,
        OAuthStorage,
        String,
    ) {
        let pg = trellis_local_postgres::test_harness::TestPostgres::new().await;
        let pool = pg.pool().clone();
        crate::storage::migrate_platform(&pool).await.unwrap();
        let store = Arc::new(
            PostgresAuthorizationStore::from_pool_with_keys(
                pool,
                ed25519_dalek::SigningKey::from_bytes(&[31; 32]),
                [42u8; 32],
                &[],
                AuthSettings {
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
                },
            )
            .await
            .unwrap(),
        );
        store.initialize_issuer(1_000).await.unwrap();
        let admin_id = store
            .seed_administrator_and_console(
                "https://trellis.example",
                "admin",
                "Passw0rd!1234",
                1_000,
            )
            .await
            .unwrap();
        let storage = OAuthStorage::new(store, &[42u8; 32]).unwrap();
        (pg, storage, admin_id)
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

    #[tokio::test]
    async fn pg_seeds_tenants_supports_idempotent_crud_quotas_state_and_revoked_deletion() {
        let (_pg, storage, admin) = open_pg_storage().await;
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
        .await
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
        let created = create_tenant(&storage, &m, &create_req, 1_010)
            .await
            .unwrap();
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

        let mut query: AuthTenantsListRequest =
            serde_json::from_value(serde_json::json!({"page":{"limit":1}})).unwrap();
        let mut tenants = Vec::new();
        loop {
            let page = list_tenants(store, &admin, &query).await.unwrap();
            tenants.extend(page.items);
            let Some(cursor) = page.page.next_cursor else {
                break;
            };
            assert!(tenants.len() < 3);
            query.page.as_mut().unwrap().cursor = Some(cursor);
        }
        assert_eq!(
            tenants
                .iter()
                .map(|t| t.tenant_id.as_ref())
                .collect::<Vec<&str>>(),
            [DEFAULT_TENANT_ID, "krishi-dev", SYSTEM_TENANT_ID]
        );
        assert_eq!(tenants[1].counts, created.tenant.counts);

        // Replay with same idempotency key returns identical result without Conflict.
        let replayed = create_tenant(&storage, &m, &create_req, 1_011)
            .await
            .unwrap();
        assert_eq!(
            replayed.tenant.transport_audience,
            created.tenant.transport_audience
        );

        // Unsealing tenant NATS material succeeds.
        let loaded = list_workspace_tenant_accounts(&storage).await.unwrap();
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
        .await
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
        .await
        .unwrap();
        assert_eq!(enabled.tenant.state, Some(AuthTenantState::Active));
        assert_eq!(u64::from(enabled.tenant.revision.0), 3);

        // Verify a revoked deployment does NOT block tenant deletion.
        sqlx::query(
            "INSERT INTO trellis_platform.deployments \
             (deployment_id, participant_id, participant_kind, state, title, tenant_id) \
             VALUES ($1, 'krishi.OldSvc', 'service', 'revoked', 'Old', 'krishi-dev')",
        )
        .bind(IdKind::ServiceDeployment.generate())
        .execute(store.pool())
        .await
        .unwrap();

        let delete_key = key();
        let delete_req = AuthTenantDeleteRequest {
            tenant_id: "krishi-dev".to_owned().into(),
            expected_revision: Uint64(3),
            idempotency_key: delete_key.clone(),
            extra: Default::default(),
        };
        // Deleting the platform tenant leaves its independently managed
        // projector checkpoint. A fresh broker account must never inherit it.
        crate::storage::migrate_all(store.pool()).await.unwrap();
        trellis_events_runtime::EventsStore::new(store.pool().clone(), "krishi-dev")
            .initialize_tenant()
            .await
            .unwrap();
        let deleted = delete_tenant(
            store,
            &make_mutation(&admin, &delete_key, &delete_req),
            &delete_req,
            1_040,
        )
        .await
        .unwrap();
        assert_eq!(u64::from(deleted.revision.0), 4);

        // Verify security audit rows were emitted with tenant_id populated.
        let audit_count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM trellis_platform.security_audit \
             WHERE tenant_id = 'krishi-dev' AND kind LIKE 'rpc.tenants.%'",
        )
        .fetch_one(store.pool())
        .await
        .unwrap();
        assert_eq!(audit_count, 4);

        let mut recreate = create_req;
        recreate.idempotency_key = key();
        let actor = make_mutation(&admin, &recreate.idempotency_key, &recreate);
        assert!(matches!(
            create_tenant(&storage, &actor, &recreate, 1_050).await,
            Err(AuthError::Conflict(_))
        ));
    }

    #[tokio::test]
    async fn workspace_admin_rbac_admin_scope_and_safe_password_reset_anti_takeover() {
        use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
        let (_pg, storage, admin) = open_pg_storage().await;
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
            create_tenant(&storage, &make_mutation(&admin, &k, &req), &req, now)
                .await
                .unwrap();
        }

        // 1. Non-system roles must reject System-Only capabilities in put_role.
        for forbidden in [
            "trellis.auth.v1:accounts.read",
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
            .await
            .unwrap_err();
            assert!(
                matches!(err, AuthError::Invalid(_)),
                "system-only capability {forbidden} must be rejected on workspace role, got {err:?}"
            );
        }

        // 2. Create users: dev_admin (Workspace Admin of krishi-dev only),
        //    dev_user (no other roles), and prod_user (holds a role in krishi-prod).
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
                .await
                .unwrap()
                .user
                .principal_id
                .to_string()
        };
        let prod_user = {
            let k = key();
            let req = AuthUserCreateRequest {
                user_id: None,
                username: "produser".to_owned().into(),
                display_name: "produser".to_owned().into(),
                password: None,
                given_name: None,
                family_name: None,
                email: Some("produser@example.com".into()),
                identities: None,
                tenant_id: None,
                initial_role_ids: None,
                idempotency_key: k.clone(),
                extra: Default::default(),
            };
            super::super::rpc_users::create_user(store, &make_mutation(&admin, &k, &req), &req, now)
                .await
                .unwrap()
                .user
                .principal_id
                .to_string()
        };

        // Grant dev_admin workspace-scopable `users.manage` & `roles.manage` ONLY in `krishi-dev`
        // and prod_user `users.manage` ONLY in `krishi-prod` via real `roles` + `role_assignments`.
        let dev_role_id = IdKind::Role.generate();
        let prod_role_id = IdKind::Role.generate();
        sqlx::query(
            "INSERT INTO trellis_platform.roles ( \
                role_id, identity_generation, tenant_id, revision, title, description, \
                state, created_at, updated_at, assign_to_new_users, capabilities_json, capability_ids \
             ) VALUES \
             ($1, 1, 'krishi-dev', 1, 'Dev Workspace Admin', '', 'active', $3, $3, FALSE, \
              '[{\"tenantId\":\"system\",\"capabilityId\":\"trellis.auth.v1:users.manage\",\"capabilityGeneration\":1},\
                {\"tenantId\":\"system\",\"capabilityId\":\"trellis.auth.v1:roles.manage\",\"capabilityGeneration\":1}]'::jsonb, \
              ARRAY['trellis.auth.v1:users.manage', 'trellis.auth.v1:roles.manage']::text[]), \
             ($2, 1, 'krishi-prod', 1, 'Prod Workspace Admin', '', 'active', $3, $3, FALSE, \
              '[{\"tenantId\":\"system\",\"capabilityId\":\"trellis.auth.v1:users.manage\",\"capabilityGeneration\":1}]'::jsonb, \
              ARRAY['trellis.auth.v1:users.manage']::text[])",
        )
        .bind(&dev_role_id)
        .bind(&prod_role_id)
        .bind(now)
        .execute(store.pool())
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO trellis_platform.role_assignments ( \
                assignment_id, tenant_id, principal_id, role_id, role_generation, \
                revision, expires_at, created_at \
             ) VALUES \
             ($1, 'krishi-dev', $2, $3, 1, 1, NULL, $7), \
             ($4, 'krishi-prod', $5, $6, 1, 1, NULL, $7)",
        )
        .bind(IdKind::RoleAssignment.generate())
        .bind(&dev_admin)
        .bind(&dev_role_id)
        .bind(IdKind::RoleAssignment.generate())
        .bind(&prod_user)
        .bind(&prod_role_id)
        .bind(now)
        .execute(store.pool())
        .await
        .unwrap();

        // Verify AdminScope and strict isolation: dev_admin is NOT a system admin,
        // is allowed in krishi-dev, and is denied in system & krishi-prod.
        {
            let mut conn = store.pool().acquire().await.unwrap();
            let scope = super::super::administration::load_admin_scope(&mut conn, &dev_admin, now)
                .await
                .unwrap();
            assert!(!scope.system);
            assert!(scope.tenants.contains_key("krishi-dev"));
            assert!(!scope.tenants.contains_key("krishi-prod"));
            assert!(PostgresAuthorizationStore::require_tenant_administration(
                &mut conn,
                &dev_admin,
                "krishi-dev",
                Administration::ManagePrincipals,
            )
            .await
            .is_ok());
            assert!(matches!(
                PostgresAuthorizationStore::require_tenant_administration(
                    &mut conn,
                    &dev_admin,
                    "krishi-prod",
                    Administration::ManagePrincipals,
                )
                .await,
                Err(AuthError::Denied)
            ));
            assert!(matches!(
                PostgresAuthorizationStore::require_administration(
                    &mut conn,
                    &dev_admin,
                    Administration::ManagePrincipals,
                )
                .await,
                Err(AuthError::Denied)
            ));
        }

        // 3. Workspace Admin can create a new user in krishi-dev.
        let dev_user = {
            let k = key();
            let req = AuthUserCreateRequest {
                user_id: None,
                username: "devuser".to_owned().into(),
                display_name: "devuser".to_owned().into(),
                password: None,
                given_name: None,
                family_name: None,
                email: Some("devuser@example.com".into()),
                identities: None,
                tenant_id: Some("krishi-dev".to_owned().into()),
                initial_role_ids: None,
                idempotency_key: k.clone(),
                extra: Default::default(),
            };
            super::super::rpc_users::create_user(
                store,
                &make_mutation(&dev_admin, &k, &req),
                &req,
                now,
            )
            .await
            .unwrap()
            .user
            .principal_id
            .to_string()
        };

        // Create a real Console OAuth login + grant + signed SessionAuthority for dev_admin
        // and verify signed `extensions["trellis.adminScope.v1"]` and `trellis.tenant.v1`
        // with empty `critical`.
        let dev_store = store.for_tenant("krishi-dev");
        let guest = dev_store.create_portal_session(now).await.unwrap();
        let login = dev_store
            .portal_local_login(
                &guest.cookie,
                &guest.csrf,
                &"d".repeat(43),
                ("devadmin", "a very strong dev admin password"),
                &IdKind::Request.generate(),
                now,
            )
            .await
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
            .for_tenant("krishi-dev")
            .approve_grant(
                &make_mutation(&dev_admin, &key(), &approval),
                &approval,
                now,
            )
            .await
            .unwrap();
        let admission = super::super::AdmissionIdentity {
            refresh_family_id: Some(
                super::super::tests::oauth_family(store, &grant, now, now + 3600).await,
            ),
            credential: super::super::Credential::OAuthGrant(grant),
            runtime_id: URL_SAFE_NO_PAD.encode([7u8; 16]),
            session_public_key: URL_SAFE_NO_PAD.encode(
                ed25519_dalek::SigningKey::from_bytes(&[9u8; 32])
                    .verifying_key()
                    .as_bytes(),
            ),
            inbox_prefix: "_INBOX.devAdmin".into(),
        };
        let issued = super::super::tests::issue_authority(store, &admission, None, now)
            .await
            .unwrap();
        assert!(
            issued.authority.unsigned.critical.is_empty(),
            "critical extensions must remain empty for 0.100.0 wire compatibility"
        );
        assert_eq!(
            issued
                .authority
                .unsigned
                .extensions
                .get("trellis.tenant.v1")
                .and_then(|v| v.get("tenantId"))
                .and_then(Value::as_str),
            Some(DEFAULT_TENANT_ID)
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
        .await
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
        .await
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
        .await
        .unwrap();
        assert!(
            res_notify.token.is_empty(),
            "notify delivery must never return raw reset token"
        );
        assert_eq!(res_notify.delivery, Some(AuthPasswordResetDelivery::Notify));
        assert!(res_notify.flow_id.is_some());

        // Verify AccountFlow.Requested post-commit event was enqueued without any secret token.
        let val: Value = sqlx::query_scalar(
            "SELECT payload_json FROM trellis_platform.post_commit_actions \
             WHERE kind = 'event' AND payload_json::text LIKE '%AccountFlow.Requested%' \
             ORDER BY action_id DESC LIMIT 1",
        )
        .fetch_one(store.pool())
        .await
        .unwrap();
        assert_eq!(val["event"]["kind"], "password_reset");
        assert_eq!(val["event"]["principalId"], prod_user);
        assert!(val["event"].get("token").is_none());

        // 3d. A trusted delivery worker claims the one-time delivery token via
        //     AccountFlows.Claim (`claim_delivery_token`); the claimed token
        //     matches the pending flow's token_hash, and a second claim fails.
        let flow_id = res_notify.flow_id.as_deref().unwrap();
        let claimed = super::super::oauth::account::claim_delivery_token(&storage, flow_id, now)
            .await
            .expect("first claim of notify-only delivery token must succeed");
        assert!(!claimed.is_empty());
        let stored_hash: String = sqlx::query_scalar(
            "SELECT token_hash FROM trellis_platform.account_flows WHERE flow_id = $1",
        )
        .bind(flow_id)
        .fetch_one(store.pool())
        .await
        .unwrap();
        use sha2::Digest as _;
        let expected_hash = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .encode(sha2::Sha256::digest(claimed.as_bytes()));
        assert_eq!(
            stored_hash, expected_hash,
            "claimed delivery token must match the pending Portal reset token"
        );
        let second = super::super::oauth::account::claim_delivery_token(&storage, flow_id, now)
            .await
            .unwrap_err();
        assert!(
            matches!(second, AuthError::NotFound(_)),
            "delivery token must be cleared atomically after first claim"
        );
    }

    #[tokio::test]
    async fn delete_empty_workspace_succeeds_after_retiring_role_and_deleting_oauth_app() {
        let (_pg, storage, admin) = open_pg_storage().await;
        let store = &storage.authority;
        let now = 2_000_i64;

        let create_key = key();
        let create_req = AuthTenantCreateRequest {
            tenant_id: "retire-cleanup".to_owned().into(),
            title: "Retire Cleanup".to_owned().into(),
            description: Some(
                "Workspace with retired role and deleted app"
                    .to_owned()
                    .into(),
            ),
            quotas: None,
            idempotency_key: create_key.clone(),
            extra: Default::default(),
        };
        let created = create_tenant(
            &storage,
            &make_mutation(&admin, &create_key, &create_req),
            &create_req,
            now,
        )
        .await
        .expect("create workspace");
        let rev = created.tenant.revision.0;

        // Seed an active role + assignment and an active OAuth client in the workspace.
        let role_id = IdKind::Role.generate();
        sqlx::query(
            "INSERT INTO trellis_platform.roles \
             (role_id, identity_generation, tenant_id, revision, title, description, state, created_at, updated_at) \
             VALUES ($1, 1, 'retire-cleanup', 1, 'Temporary Role', 'desc', 'active', $2, $2)",
        )
        .bind(&role_id)
        .bind(now)
        .execute(store.pool())
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO trellis_platform.role_assignments \
             (assignment_id, tenant_id, principal_id, role_id, role_generation, revision, created_at) \
             VALUES ($1, 'retire-cleanup', $2, $3, 1, 1, $4)",
        )
        .bind("asgn-retire-cleanup-1")
        .bind(&admin)
        .bind(&role_id)
        .bind(now)
        .execute(store.pool())
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO trellis_platform.oauth_clients \
             (client_id, tenant_id, kind, display_name, redirect_uris_json, development, \
              implied_capabilities_json, metadata_json, state, revision, created_at, updated_at) \
             VALUES ('retire.app', 'retire-cleanup', 'browser', 'Retire App', \
                     '[\"https://app.example/cb\"]'::jsonb, false, '[]'::jsonb, '{}'::jsonb, \
                     'active', 1, $1, $1)",
        )
        .bind(now)
        .execute(store.pool())
        .await
        .unwrap();

        // While active, deletion is rejected with Conflict.
        let blocked_key = key();
        let blocked_req = AuthTenantDeleteRequest {
            tenant_id: "retire-cleanup".to_owned().into(),
            expected_revision: rev,
            idempotency_key: blocked_key.clone(),
            extra: Default::default(),
        };
        let err = delete_tenant(
            store,
            &make_mutation(&admin, &blocked_key, &blocked_req),
            &blocked_req,
            now + 1,
        )
        .await
        .unwrap_err();
        assert!(matches!(err, AuthError::Conflict(_)));

        // Retire the role and delete the OAuth app (leaving soft-deleted rows in Postgres).
        sqlx::query(
            "UPDATE trellis_platform.roles \
             SET state = 'deleted', revision = revision + 1, updated_at = $2 \
             WHERE role_id = $1",
        )
        .bind(&role_id)
        .bind(now + 2)
        .execute(store.pool())
        .await
        .unwrap();
        sqlx::query(
            "UPDATE trellis_platform.oauth_clients \
             SET state = 'deleted', revision = revision + 1, updated_at = $1 \
             WHERE client_id = 'retire.app'",
        )
        .bind(now + 2)
        .execute(store.pool())
        .await
        .unwrap();

        let mut conn = store.pool().acquire().await.unwrap();
        let counts = load_tenant_counts(&mut conn, &["retire-cleanup".to_owned()])
            .await
            .unwrap()
            .pop()
            .unwrap();
        assert_eq!(u64::from(counts.roles), 0);
        assert_eq!(u64::from(counts.clients), 0);
        drop(conn);

        // Now the empty workspace must delete cleanly without FK violations.
        let del_key = key();
        let del_req = AuthTenantDeleteRequest {
            tenant_id: "retire-cleanup".to_owned().into(),
            expected_revision: rev,
            idempotency_key: del_key.clone(),
            extra: Default::default(),
        };
        delete_tenant(
            store,
            &make_mutation(&admin, &del_key, &del_req),
            &del_req,
            now + 3,
        )
        .await
        .expect("delete empty workspace after retiring role and deleting app");

        let remaining: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM trellis_platform.tenants WHERE tenant_id = 'retire-cleanup'",
        )
        .fetch_one(store.pool())
        .await
        .unwrap();
        assert_eq!(remaining, 0);
    }
}
