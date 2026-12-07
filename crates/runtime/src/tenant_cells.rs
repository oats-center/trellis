//! Per-tenant runtime cells: isolated NATS accounts, SQLite stores, OAuth engines,
//! built-in providers, and `/t/<tenant>` HTTP dispatch for workspace tenants.

use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
    sync::{Arc, Mutex, RwLock},
    time::Duration,
};

use axum::{
    extract::{Path as AxumPath, Request, State},
    http::{header, StatusCode, Uri},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::any,
    Router,
};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use sha2::{Digest as _, Sha256};
use tokio_util::task::AbortOnDropHandle;
use tower::ServiceExt as _;
use trellis_rs::__internal::{RuntimeOwner as _, RuntimeService as _};

use crate::{
    capacity::Shortages,
    config::{RuntimeConfig, SqliteStorageConfig},
    leases::LeaseManager,
    mode::RuntimeMode,
    platform::{
        auth::{
            self,
            oauth::{http::router_with_base_domain, storage::OAuthStorage},
            tenants::{default_tenant_quotas, list_workspace_tenant_accounts, LoadedTenantNats},
            AuthError, OAuthEngine, SqliteAuthorizationStore,
        },
        auth_callout::CalloutRegistry,
        bootstrap, live_provider, webhooks,
    },
    shutdown::StopHandle,
    storage::SqliteStore,
    supervisor::{connect_nats, RuntimeError},
    ResolvedRuntimeNatsConfig, SubsystemName,
};

const EFFECT_DRAIN_TURNS: usize = 64;

/// Running isolated cell for one non-default workspace tenant.
#[allow(dead_code)]
pub(crate) struct TenantCell {
    pub(crate) tenant_id: String,
    pub(crate) account: String,
    pub(crate) instance_id: String,
    pub(crate) store: Arc<SqliteAuthorizationStore>,
    pub(crate) storage: OAuthStorage,
    pub(crate) oauth: Arc<OAuthEngine>,
    pub(crate) router: Router,
    pub(crate) nats: async_nats::Client,
    pub(crate) jobs_store: Arc<trellis_jobs_runtime::SqliteJobsStore>,
    pub(crate) events_store: Arc<trellis_events_runtime::EventsStore>,
    pub(crate) health_store: crate::health::HealthStore,
    pub(crate) webhooks: webhooks::Webhooks,
    pub(crate) health_console_router: Option<Arc<trellis_rs::service::Router>>,
    pub(crate) jobs_console_router: Option<Arc<trellis_rs::service::Router>>,
    pub(crate) events_console_router: Option<Arc<trellis_rs::service::Router>>,
    live_providers: live_provider::LiveProviderSlots,
    stop: StopHandle,
    tasks: Mutex<Vec<AbortOnDropHandle<()>>>,
}

/// Built-in subsystem router kind for root-to-cell `tenantId` dispatch.
#[derive(Clone, Copy, Debug)]
pub(crate) enum BuiltinRouterKind {
    Health,
    Jobs,
    Events,
}

/// Builds a [`trellis_rs::__internal::TenantRouterResolver`] that verifies
/// `trellis.adminScope.v1` and dispatches requests carrying `tenantId` to the
/// target workspace [`TenantCell`]'s console router.
pub(crate) fn make_builtin_tenant_resolver(
    tenant_cells: Arc<RwLock<Option<TenantCells>>>,
    root_owner: trellis_rs::__internal::LiveProviderOwner,
    kind: BuiltinRouterKind,
) -> trellis_rs::__internal::TenantRouterResolver {
    Arc::new(move |subject, payload, context| {
        if subject.contains(".ctl.") {
            return Ok(None);
        }
        let requested = serde_json::from_slice::<serde_json::Value>(payload)
            .ok()
            .and_then(|value| {
                value
                    .get("tenantId")
                    .and_then(|v| v.as_str())
                    .or_else(|| {
                        value
                            .get("input")
                            .and_then(|input| input.get("tenantId"))
                            .and_then(|v| v.as_str())
                    })
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned)
            });
        let effective_tid = requested.as_deref().unwrap_or("default");
        for cap in context.required_capabilities.as_deref().unwrap_or(&[]) {
            auth::administration::verify_caller_tenant_scope(context, effective_tid, cap)?;
        }
        if effective_tid == "default" || effective_tid == "system" {
            return Ok(None);
        }
        let cells = tenant_cells.read().ok().and_then(|guard| guard.clone());
        let Some(cell) = cells.and_then(|c| c.get(effective_tid)) else {
            return Err(trellis_rs::service::ServerError::DeclaredRpc(
                trellis_rs::service::DeclaredRpcError::new(
                    "NotFound",
                    format!("tenant '{effective_tid}' is not active"),
                    [("code", serde_json::json!("not_found"))],
                ),
            ));
        };
        let router = match kind {
            BuiltinRouterKind::Health => cell.health_console_router.clone(),
            BuiltinRouterKind::Jobs => cell.jobs_console_router.clone(),
            BuiltinRouterKind::Events => cell.events_console_router.clone(),
        };
        let Some(router) = router else {
            return Err(trellis_rs::service::ServerError::DeclaredRpc(
                trellis_rs::service::DeclaredRpcError::new(
                    "Unavailable",
                    format!("tenant '{effective_tid}' {kind:?} router is unavailable"),
                    [("code", serde_json::json!("unavailable"))],
                ),
            ));
        };
        router.set_live_owner_shared(root_owner.clone());
        Ok(Some(router))
    })
}

impl std::fmt::Debug for TenantCell {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TenantCell")
            .field("tenant_id", &self.tenant_id)
            .field("account", &self.account)
            .field("instance_id", &self.instance_id)
            .finish_non_exhaustive()
    }
}

impl TenantCell {
    /// Signals all background tasks in this tenant cell to stop.
    pub(crate) fn stop(&self) {
        self.stop.stop();
        self.live_providers.abort();
        if let Ok(mut tasks) = self.tasks.lock() {
            tasks.clear();
        }
    }
}

/// Shared coordinator for all active workspace tenant cells in one `trellis-server` process.
#[derive(Clone)]
pub(crate) struct TenantCells {
    inner: Arc<TenantCellsInner>,
}

struct TenantCellsInner {
    root_store: Arc<SqliteAuthorizationStore>,
    root_storage: OAuthStorage,
    root_config: RuntimeConfig,
    root_nats: ResolvedRuntimeNatsConfig,
    system_nats: async_nats::Client,
    callout_registry: CalloutRegistry,
    advertised_endpoints: Vec<String>,
    generated_tls: bool,
    shortages: Arc<Shortages>,
    leases: LeaseManager,
    started_at: time::OffsetDateTime,
    mode: RuntimeMode,
    tenants_root_dir: PathBuf,
    cells: RwLock<BTreeMap<String, Arc<TenantCell>>>,
}

impl std::fmt::Debug for TenantCells {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let keys: Vec<String> = self
            .inner
            .cells
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .keys()
            .cloned()
            .collect();
        f.debug_struct("TenantCells")
            .field("active_tenants", &keys)
            .finish()
    }
}

impl TenantCells {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        root_store: Arc<SqliteAuthorizationStore>,
        root_storage: OAuthStorage,
        root_config: RuntimeConfig,
        root_nats: ResolvedRuntimeNatsConfig,
        system_nats: async_nats::Client,
        callout_registry: CalloutRegistry,
        advertised_endpoints: Vec<String>,
        generated_tls: bool,
        shortages: Arc<Shortages>,
        leases: LeaseManager,
        started_at: time::OffsetDateTime,
        mode: RuntimeMode,
        platform_db_path: &Path,
    ) -> Self {
        let tenants_root_dir = platform_db_path
            .parent()
            .unwrap_or_else(|| Path::new("."))
            .join("tenants");
        Self {
            inner: Arc::new(TenantCellsInner {
                root_store,
                root_storage,
                root_config,
                root_nats,
                system_nats,
                callout_registry,
                advertised_endpoints,
                generated_tls,
                shortages,
                leases,
                started_at,
                mode,
                tenants_root_dir,
                cells: RwLock::new(BTreeMap::new()),
            }),
        }
    }

    /// Returns the running cell for a non-default workspace tenant, if active.
    pub(crate) fn get(&self, tenant_id: &str) -> Option<Arc<TenantCell>> {
        self.inner
            .cells
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(tenant_id)
            .cloned()
    }

    /// Returns all currently active non-default workspace tenant cells.
    pub(crate) fn all(&self) -> Vec<Arc<TenantCell>> {
        self.inner
            .cells
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .values()
            .cloned()
            .collect()
    }

    /// Collects live per-tenant object counts (for non-default cells) and live
    /// NATS JetStream / connection usage (`$JS.API.INFO` + `$SYS.REQ.ACCOUNT.<PUB>.CONNZ`).
    pub(crate) async fn collect_tenant_telemetry(
        &self,
        tenant_id: &str,
        account_pub: Option<&str>,
        default_nats: Option<&async_nats::Client>,
    ) -> (
        Option<trellis_runtime_apis::__types::trellis::AuthTenantCounts>,
        Option<trellis_runtime_apis::__types::trellis::AuthTenantUsage>,
    ) {
        use trellis_rs::generated::Uint64;
        use trellis_runtime_apis::__types::trellis::{AuthTenantCounts, AuthTenantUsage};

        let cell = self.get(tenant_id);
        let counts = if let Some(cell) = &cell {
            let store = Arc::clone(&cell.store);
            auth::blocking(move || {
                store.read(|conn| {
                    let deployments: u64 = conn.query_row(
                        "SELECT COUNT(*) FROM auth_deployments WHERE state != 'revoked' AND is_system_participant = 0",
                        [],
                        |row| row.get(0),
                    )?;
                    let apis: u64 = conn.query_row(
                        "SELECT COUNT(*) FROM auth_accepted_apis WHERE api_id NOT LIKE 'trellis.%'",
                        [],
                        |row| row.get(0),
                    )?;
                    let roles: u64 = conn.query_row(
                        "SELECT COUNT(*) FROM auth_roles WHERE state = 'active'",
                        [],
                        |row| row.get(0),
                    )?;
                    let clients: u64 = conn.query_row(
                        "SELECT COUNT(*) FROM auth_oauth_clients WHERE state != 'revoked' AND client_id NOT IN ('trellis.console', 'trellis.cli')",
                        [],
                        |row| row.get(0),
                    )?;
                    Ok::<_, AuthError>(AuthTenantCounts {
                        deployments: Uint64(deployments),
                        apis: Uint64(apis),
                        roles: Uint64(roles),
                        clients: Uint64(clients),
                        extra: Default::default(),
                    })
                })
            })
            .await
            .ok()
        } else {
            None
        };

        let js_client = cell.as_ref().map(|c| c.nats.clone()).or_else(|| {
            (tenant_id == "default")
                .then(|| default_nats.cloned())
                .flatten()
        });
        let js_info = if let Some(client) = js_client {
            tokio::time::timeout(
                Duration::from_millis(750),
                client.request("$JS.API.INFO", bytes::Bytes::new()),
            )
            .await
            .ok()
            .and_then(|res| res.ok())
            .and_then(|msg| serde_json::from_slice::<serde_json::Value>(&msg.payload).ok())
        } else {
            None
        };

        let connections = if let Some(pub_key) = account_pub {
            let subject = format!("$SYS.REQ.ACCOUNT.{pub_key}.CONNZ");
            tokio::time::timeout(
                Duration::from_millis(750),
                self.inner.system_nats.request(subject, bytes::Bytes::new()),
            )
            .await
            .ok()
            .and_then(|res| res.ok())
            .and_then(|msg| serde_json::from_slice::<serde_json::Value>(&msg.payload).ok())
            .and_then(|val| val["data"]["num_connections"].as_u64())
            .unwrap_or(0)
        } else {
            0
        };

        let usage = js_info.map(|info| AuthTenantUsage {
            storage_bytes: Uint64(info["storage"].as_u64().unwrap_or(0)),
            memory_bytes: Uint64(info["memory"].as_u64().unwrap_or(0)),
            streams: Uint64(info["streams"].as_u64().unwrap_or(0)),
            consumers: Uint64(info["consumers"].as_u64().unwrap_or(0)),
            connections: Uint64(connections),
            extra: Default::default(),
        });

        (counts, usage)
    }

    /// Returns true if any active tenant cell allows CORS from `origin`.
    pub(crate) fn allows_client_origin(&self, origin: &str) -> bool {
        self.all()
            .iter()
            .any(|cell| cell.store.allows_client_origin(origin))
    }

    /// Propagates a principal's logout/disable/delete revocation into all active
    /// workspace tenant cells.
    pub(crate) async fn revoke_principal(&self, principal_id: &str) {
        let now = crate::clock::unix_now();
        let cells = self.all();
        let principal = principal_id.to_owned();
        let _ = auth::blocking(move || {
            for cell in cells {
                if let Err(error) = cell.store.revoke_principal_sessions(&principal, now) {
                    tracing::warn!(
                        tenant_id = %cell.tenant_id,
                        %error,
                        "failed to propagate principal revocation to tenant cell"
                    );
                }
            }
            Ok::<_, AuthError>(())
        })
        .await;
    }

    /// Syncs the installation's issuer key history from `root_store` into all
    /// active workspace tenant cells.
    pub(crate) async fn sync_issuers(&self) {
        let root = Arc::clone(&self.inner.root_store);
        let cells = self.all();
        if cells.is_empty() {
            return;
        }
        let _ = auth::blocking(move || {
            for cell in cells {
                if let Err(error) = cell.store.sync_issuers_from(&root) {
                    tracing::warn!(
                        tenant_id = %cell.tenant_id,
                        %error,
                        "failed to sync issuer keys into tenant cell"
                    );
                }
            }
            Ok::<_, AuthError>(())
        })
        .await;
    }

    /// Reconciles live NATS accounts, `CalloutRegistry`, and running `TenantCell`s
    /// against `auth_tenants` in `root_store`.
    pub(crate) async fn reconcile(&self) -> Result<(), RuntimeError> {
        let storage = self.inner.root_storage.clone();
        let (default_quotas, desired) = auth::blocking(move || {
            Ok::<_, AuthError>((
                default_tenant_quotas(&storage.authority)?,
                list_workspace_tenant_accounts(&storage)?,
            ))
        })
        .await?;

        if !desired.is_empty() || default_quotas != trellis_bootstrap::TenantNatsQuotas::default() {
            if let Err(error) = crate::installation::push_tenant_nats_accounts(
                &self.inner.root_config,
                &default_quotas,
                &desired,
            )
            .await
            {
                tracing::warn!(%error, "could not push workspace tenant NATS accounts");
            }
        }

        let desired_ids: BTreeSet<String> = desired.iter().map(|t| t.tenant_id.clone()).collect();
        let existing_ids: Vec<String> = self
            .inner
            .cells
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .keys()
            .cloned()
            .collect();

        // Stop and clean up deleted tenants (both currently running cells and
        // previously disabled tenants whose directories still exist on disk).
        for id in existing_ids {
            if !desired_ids.contains(&id) {
                if let Some(cell) = self
                    .inner
                    .cells
                    .write()
                    .unwrap_or_else(|e| e.into_inner())
                    .remove(&id)
                {
                    self.inner.callout_registry.unregister(&cell.account);
                    cell.stop();
                }
            }
        }
        if let Ok(entries) = std::fs::read_dir(&self.inner.tenants_root_dir) {
            for entry in entries.flatten() {
                let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
                    continue;
                };
                if name == "default" || name == "system" || desired_ids.contains(&name) {
                    continue;
                }
                let path = entry.path();
                if path.is_dir() {
                    if let Err(error) = std::fs::remove_dir_all(&path) {
                        tracing::warn!(
                            tenant_id = %name,
                            path = %path.display(),
                            %error,
                            "failed to remove deleted tenant cell directory; will retry on next reconcile"
                        );
                    }
                }
            }
        }

        // Start enabled tenants and suspend disabled tenants.
        for tenant in desired {
            let currently_running = self.get(&tenant.tenant_id);
            match (tenant.enabled, currently_running) {
                (true, Some(cell)) => {
                    self.inner.callout_registry.set_enabled(&cell.account, true);
                }
                (false, Some(cell)) => {
                    self.inner
                        .callout_registry
                        .set_enabled(&cell.account, false);
                    if let Some(removed) = self
                        .inner
                        .cells
                        .write()
                        .unwrap_or_else(|e| e.into_inner())
                        .remove(&tenant.tenant_id)
                    {
                        removed.stop();
                    }
                }
                (false, None) => {
                    self.inner
                        .callout_registry
                        .set_enabled(&tenant.account_public_key, false);
                }
                (true, None) => match self.start_cell(&tenant).await {
                    Ok(cell) => {
                        self.inner
                            .cells
                            .write()
                            .unwrap_or_else(|e| e.into_inner())
                            .insert(tenant.tenant_id.clone(), cell);
                    }
                    Err(error) => {
                        tracing::error!(
                            tenant_id = %tenant.tenant_id,
                            %error,
                            "failed to start workspace tenant cell"
                        );
                    }
                },
            }
        }
        self.sync_issuers().await;
        // Sync workspace-scopable administrative entitlements from active cells into root_store.
        let root_for_sync = Arc::clone(&self.inner.root_store);
        let active_cells = self.all();
        let now = crate::clock::unix_now();
        let _ = auth::blocking(move || {
            for cell in active_cells {
                let _ = auth::administration::sync_tenant_admin_entitlements(
                    &root_for_sync,
                    &cell.tenant_id,
                    &cell.store,
                    now,
                );
            }
            Ok::<_, AuthError>(())
        })
        .await;
        Ok(())
    }

    async fn start_cell(&self, tenant: &LoadedTenantNats) -> Result<Arc<TenantCell>, RuntimeError> {
        let cell_dir = self.inner.tenants_root_dir.join(&tenant.tenant_id);
        std::fs::create_dir_all(&cell_dir).map_err(|error| {
            RuntimeError::Platform(format!(
                "create tenant directory '{}': {error}",
                cell_dir.display()
            ))
        })?;

        let platform_path = cell_dir.join("platform.sqlite");
        let jobs_path = cell_dir.join("jobs.sqlite");
        let events_path = cell_dir.join("events.sqlite");
        let health_path = cell_dir.join("health.sqlite");
        let webhooks_path = cell_dir.join("webhooks.sqlite");

        let sqlite_cfg = |path: PathBuf| SqliteStorageConfig {
            path,
            journal_mode: Some("wal".into()),
            busy_timeout_ms: Some(5_000),
            single_writer: Some(true),
        };
        let platform_store = SqliteStore::new(SubsystemName::Platform, sqlite_cfg(platform_path));
        let jobs_sqlite = SqliteStore::new(SubsystemName::Jobs, sqlite_cfg(jobs_path.clone()));
        let events_sqlite =
            SqliteStore::new(SubsystemName::Events, sqlite_cfg(events_path.clone()));
        let health_sqlite = SqliteStore::new(SubsystemName::Health, sqlite_cfg(health_path));
        let webhooks_sqlite = SqliteStore::webhooks_beside(&platform_store);

        let root_store = Arc::clone(&self.inner.root_store);
        let root_storage = self.inner.root_storage.clone();
        let tenant_id = tenant.tenant_id.clone();
        let tenant_instance_id = tenant.instance_id.clone();
        let tenant_account = tenant.account_public_key.clone();
        let tenant_base_domain = self
            .inner
            .root_config
            .auth
            .as_ref()
            .and_then(|a| a.tenant_base_domain.clone());

        let (store, storage, oauth, jobs_store, events_store, health_store, health_projection_id) =
            auth::blocking(move || {
                platform_store
                    .migrate()
                    .map_err(|e| AuthError::Invalid(format!("migrate tenant platform db: {e}")))?;
                jobs_sqlite
                    .migrate()
                    .map_err(|e| AuthError::Invalid(format!("migrate tenant jobs db: {e}")))?;
                events_sqlite
                    .migrate()
                    .map_err(|e| AuthError::Invalid(format!("migrate tenant events db: {e}")))?;
                health_sqlite
                    .migrate()
                    .map_err(|e| AuthError::Invalid(format!("migrate tenant health db: {e}")))?;
                webhooks_sqlite
                    .migrate()
                    .map_err(|e| AuthError::Invalid(format!("migrate tenant webhooks db: {e}")))?;

                let conn = platform_store
                    .open()
                    .map_err(|e| AuthError::Invalid(format!("open tenant platform db: {e}")))?;
                let (signer, custody_dir) = root_store.clone_signer_and_custody();
                let root_origin = root_store.settings.oauth_origin();
                let mut settings = root_store.settings.clone();
                settings.instance_id = tenant_instance_id;
                settings.account = tenant_account;
                settings.oauth_issuer = format!("{root_origin}/t/{tenant_id}");
                settings.jobs_db_path = Some(jobs_path.clone());

                let cell_store = Arc::new(SqliteAuthorizationStore::from_connection(
                    conn,
                    signer,
                    settings,
                    custody_dir,
                )?);
                cell_store.sync_issuers_from(&root_store)?;
                let console_origin = root_store.settings.console_origin.clone();
                cell_store.initialize_tenant_cell_from_root(
                    &root_store,
                    console_origin.as_deref(),
                    crate::clock::unix_now(),
                )?;
                let cell_storage = root_storage.rebind(Arc::clone(&cell_store));
                let cell_oauth = Arc::new(OAuthEngine::new(cell_storage.clone())?);
                cell_oauth.set_portal_authority(Arc::clone(&root_store));
                let jobs_store = Arc::new(
                    trellis_jobs_runtime::SqliteJobsStore::open(&jobs_path, Duration::from_secs(5))
                        .map_err(|e| AuthError::Invalid(format!("open tenant jobs db: {e}")))?,
                );
                let events_store = Arc::new(
                    trellis_events_runtime::EventsStore::open(&events_path, Duration::from_secs(5))
                        .map_err(|e| AuthError::Invalid(format!("open tenant events db: {e}")))?,
                );
                let health_conn = health_sqlite
                    .open()
                    .map_err(|e| AuthError::Invalid(format!("open tenant health db: {e}")))?;
                let health_store = crate::health::HealthStore::new(health_conn)
                    .map_err(|e| AuthError::Invalid(format!("init tenant health store: {e}")))?;
                let health_projection_id = health_store
                    .projection_id()
                    .map_err(|e| AuthError::Invalid(format!("tenant health projection id: {e}")))?;
                Ok::<_, AuthError>((
                    cell_store,
                    cell_storage,
                    cell_oauth,
                    jobs_store,
                    events_store,
                    health_store,
                    health_projection_id,
                ))
            })
            .await?;

        oauth.serve_generated_tls(self.inner.generated_tls);

        // Connect operational NATS client for this tenant's NATS account.
        let stop = StopHandle::new();
        let stop_check = stop.clone();
        let nats = Box::pin(connect_nats(
            &self.inner.root_nats,
            &tenant.user_creds,
            move || stop_check.is_stopped(),
        ))
        .await?;
        oauth.serve_operational(nats.clone());

        // Ensure Auth KV registries in this tenant's NATS account.
        let jetstream = async_nats::jetstream::new(nats.clone());
        let replicas = self.inner.root_config.jetstream_replicas();
        let material = ensure_kv(&jetstream, auth::MATERIAL_BUCKET, replicas, false).await?;
        let revocations = ensure_kv(&jetstream, auth::REVOCATION_BUCKET, replicas, true).await?;

        // Prepare built-in Platform, Health, Jobs, and Events providers inside this tenant cell.
        let root_platform_seed = live_provider::load_live_provider_seed(
            &self.inner.root_config,
            live_provider::LiveProviderRole::Platform,
        )?;
        let cell_platform_seed =
            derive_tenant_provider_seed(&root_platform_seed, &tenant.tenant_id);
        bootstrap::prepare_builtin_provider::<
            trellis_runtime_apis::participants::trellis_platform::Participant,
        >(&store, &nats, &cell_platform_seed)
        .await?;

        let mut aux_roles = Vec::new();
        for role in live_provider::LiveProviderRole::roles_for_mode(self.inner.mode) {
            if role == live_provider::LiveProviderRole::Platform {
                continue;
            }
            if let Ok(root_seed) =
                live_provider::load_live_provider_seed(&self.inner.root_config, role)
            {
                let seed = derive_tenant_provider_seed(&root_seed, &tenant.tenant_id);
                crate::platform::prepare_builtin_live_provider(role, &store, &nats, &seed).await?;
                aux_roles.push((role, seed));
            }
        }

        // Drain initial startup effects into the tenant's NATS account.
        loop {
            match store
                .process_effects(
                    &material,
                    &revocations,
                    &self.inner.system_nats,
                    &nats,
                    crate::clock::unix_now(),
                )
                .await
            {
                Ok(0) => break,
                Ok(_) => tokio::task::yield_now().await,
                Err(error) => {
                    return Err(RuntimeError::Platform(format!(
                        "tenant '{}' startup effects failed: {error}",
                        tenant.tenant_id
                    )));
                }
            }
        }

        // Register tenant in AuthCallout BEFORE connecting built-in providers.
        self.inner
            .callout_registry
            .register_from_seed(
                tenant.tenant_id.clone(),
                tenant.account_public_key.clone(),
                &tenant.signing_seed,
                Arc::clone(&store),
                true,
            )
            .map_err(|error| RuntimeError::Platform(error.to_string()))?;

        let own_context =
            auth::OwnContextService::start(nats.clone(), material.clone(), Arc::clone(&store))
                .await
                .map_err(|error| RuntimeError::Platform(error.to_string()))?;

        let (publisher, published) = tokio::sync::watch::channel(None);
        let webhooks_runtime = Box::pin(webhooks::Webhooks::open(
            storage.clone(),
            &webhooks_path,
            Duration::from_secs(5),
            nats.clone(),
            published,
            &self.inner.root_config,
            Arc::clone(&self.inner.shortages),
        ))
        .await?;

        let router = router_with_base_domain(
            Arc::clone(&oauth),
            self.inner.advertised_endpoints.clone(),
            tenant_base_domain,
        )
        .merge(webhooks_runtime.router());

        let mut handles = Vec::new();

        // 1. OwnContextService task
        let own_stop = stop.clone();
        handles.push(AbortOnDropHandle::new(tokio::spawn(async move {
            if let Err(error) = own_context.run(own_stop.stopped()).await {
                tracing::warn!(%error, "tenant own-context service ended");
            }
        })));

        // 2. Webhooks watcher task
        let wh_stop = stop.clone();
        let wh_changes = store.webhook_signal();
        let wh_runner = webhooks_runtime.clone();
        handles.push(AbortOnDropHandle::new(tokio::spawn(async move {
            if let Err(error) = wh_runner.run(wh_changes, wh_stop).await {
                tracing::warn!(%error, "tenant webhooks watcher ended");
            }
        })));

        // 3. Background effects worker task
        let eff_stop = stop.clone();
        let eff_store = Arc::clone(&store);
        let eff_system = self.inner.system_nats.clone();
        let eff_notices = nats.clone();
        handles.push(AbortOnDropHandle::new(tokio::spawn(async move {
            let mut queued = eff_store.work_signal();
            let mut interval = tokio::time::interval(Duration::from_secs(1));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    () = eff_stop.stopped() => break,
                    _ = interval.tick() => {}
                    changed = queued.changed() => {
                        if changed.is_err() {
                            break;
                        }
                    }
                }
                for _ in 0..EFFECT_DRAIN_TURNS {
                    match eff_store
                        .process_effects(
                            &material,
                            &revocations,
                            &eff_system,
                            &eff_notices,
                            crate::clock::unix_now(),
                        )
                        .await
                    {
                        Ok(0) => break,
                        Ok(_) => tokio::task::yield_now().await,
                        Err(error) => {
                            tracing::warn!(%error, "tenant Auth effects pass failed");
                            break;
                        }
                    }
                }
            }
        })));

        // 4. Built-in Platform provider inside this tenant's NATS account
        let prov_stop = stop.clone();
        let prov_store = Arc::clone(&store);
        let prov_oauth = Arc::clone(&oauth);
        let prov_nats = nats.clone();
        let prov_servers = self.inner.root_nats.server_urls();
        let prov_roots: Vec<_> = self
            .inner
            .root_nats
            .ca_certificate
            .iter()
            .cloned()
            .collect();
        let prov_server_name = self.inner.root_nats.tls_server_name.clone();
        let prov_webhooks = webhooks_runtime.clone();
        let prov_diagnostics = auth::Diagnostics {
            config: Arc::new(self.inner.root_config.clone()),
            mode: self.inner.mode,
            nats: nats.clone(),
            shortages: Arc::clone(&self.inner.shortages),
            leases: self.inner.leases.clone(),
            started_at: self.inner.started_at,
        };
        let prov_tid = tenant.tenant_id.clone();
        handles.push(AbortOnDropHandle::new(tokio::spawn(async move {
            let event_store = Arc::clone(&prov_store);
            let provider = tokio::select! {
                () = prov_stop.stopped() => return,
                result = Box::pin(bootstrap::connect_platform_provider(
                    prov_store,
                    prov_oauth,
                    prov_nats,
                    prov_servers,
                    prov_roots,
                    prov_server_name,
                    &cell_platform_seed,
                    prov_webhooks,
                    prov_diagnostics,
                )) => match result {
                    Ok(p) => p,
                    Err(error) => {
                        tracing::error!(tenant_id = %prov_tid, %error, "tenant platform provider failed to connect");
                        return;
                    }
                }
            };
            let event_publisher = provider.event_publisher();
            publisher.send_replace(Some(event_publisher.clone()));
            let owner = provider.runtime_native_owner();
            let pub_stop = prov_stop.clone();
            let pub_tid = prov_tid.clone();
            let publications = Box::pin(async move {
                let mut queued = event_store.work_signal();
                let mut interval = tokio::time::interval(Duration::from_secs(1));
                interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                loop {
                    tokio::select! {
                        () = pub_stop.stopped() => break,
                        _ = interval.tick() => {}
                        changed = queued.changed() => {
                            if changed.is_err() {
                                break;
                            }
                        }
                    }
                    for _ in 0..EFFECT_DRAIN_TURNS {
                        let claimer = Arc::clone(&event_store);
                        let claimed = match auth::blocking(move || {
                            claimer.claim_effects(1, crate::clock::unix_now(), 10, true)
                        })
                        .await
                        {
                            Ok(list) => list,
                            Err(error) => {
                                tracing::warn!(tenant_id = %pub_tid, %error, "tenant event claim failed");
                                break;
                            }
                        };
                        let Some(effect) = claimed.into_iter().next() else {
                            break;
                        };
                        let text = |value: &serde_json::Value, key: &str| {
                            value[key].as_str().map(str::to_owned).ok_or_else(|| {
                                AuthError::Invalid(format!("event publication has no {key}"))
                            })
                        };
                        let body = &effect.payload["event"];
                        let result = async {
                            let event = trellis_rs::client::PreparedTrellisEvent::restore(
                                text(&effect.payload, "subject")?,
                                serde_json::to_vec(body)?.into(),
                                text(&effect.payload, "descriptor")?,
                                text(body, "eventId")?,
                                text(body, "occurredAt")?,
                            )
                            .map_err(|error| AuthError::Invalid(error.to_string()))?;
                            event_publisher
                                .publish_prepared(&event)
                                .await
                                .map_err(|error| AuthError::Broker(error.to_string()))
                        }
                        .await;
                        let now = crate::clock::unix_now();
                        let (settler, claimed) = (Arc::clone(&event_store), effect.clone());
                        match result {
                            Ok(()) => {
                                let _ = auth::blocking(move || {
                                    settler.complete_effect(&claimed, now)
                                })
                                .await;
                            }
                            Err(_) => {
                                let _ = auth::blocking(move || settler.retry_effect(&claimed, now))
                                    .await;
                            }
                        }
                    }
                }
            });
            tokio::select! {
                () = prov_stop.stopped() => {}
                result = Box::pin(provider.run()) => {
                    if let Err(error) = result {
                        tracing::warn!(tenant_id = %prov_tid, %error, "tenant platform provider stopped");
                    }
                }
                () = publications => {}
            }
            let _ = owner.shutdown_native_runtime().await;
        })));

        let live_providers = live_provider::LiveProviderSlots::new();

        // 5. Per-tenant Health, Jobs, and Events built-in live providers + subsystems
        let mut cell_trust = {
            let trust_store = Arc::clone(&store);
            auth::blocking(move || trust_store.runtime_authorization_trust()).await?
        };
        cell_trust.root_certificates = self
            .inner
            .root_nats
            .ca_certificate
            .iter()
            .cloned()
            .collect();
        let mut health_console_router = None;
        let mut jobs_console_router = None;
        let mut events_console_router = None;
        for (role, seed) in aux_roles {
            let connect_stop = stop.clone();
            let slots = live_providers.clone();
            let servers = self.inner.root_nats.server_urls();
            let trust = cell_trust.clone();
            let tid = tenant.tenant_id.clone();
            handles.push(AbortOnDropHandle::new(tokio::spawn(async move {
                let client = tokio::select! {
                    () = connect_stop.stopped() => return,
                    result = crate::platform::connect_builtin_live_provider(
                        role,
                        &seed,
                        crate::platform::BuiltinLiveProviderConnectOptions {
                            nats_servers: servers,
                            trust,
                            timeout_ms: 15_000,
                        },
                    ) => match result {
                        Ok(client) => client,
                        Err(error) => {
                            tracing::warn!(tenant_id = %tid, ?role, %error, "tenant built-in provider failed to connect");
                            return;
                        }
                    }
                };
                slots.install(
                    role,
                    trellis_rs::__internal::LiveProviderOwner::from_connected_client(Arc::new(
                        client,
                    )),
                );
                connect_stop.stopped().await;
                let _ = slots.shutdown_role(role).await;
            })));

            match role {
                live_provider::LiveProviderRole::Health => {
                    if let Ok((mut handle, console_router)) = crate::health::start_for_cell(
                        health_store.clone(),
                        health_projection_id.clone(),
                        nats.clone(),
                        self.inner.root_config.clone(),
                        Arc::clone(&self.inner.shortages),
                        live_providers.receiver(role),
                        stop.clone(),
                    ) {
                        health_console_router = Some(console_router);
                        handles.push(AbortOnDropHandle::new(tokio::spawn(async move {
                            let _ = (&mut handle.join).await;
                        })));
                    }
                }
                live_provider::LiveProviderRole::Jobs => {
                    if let Ok((mut handle, console_router)) = crate::jobs::start_for_cell(
                        (*jobs_store).clone(),
                        nats.clone(),
                        self.inner.root_config.clone(),
                        live_providers.receiver(role),
                        stop.clone(),
                    )
                    .await
                    {
                        jobs_console_router = Some(console_router);
                        handles.push(AbortOnDropHandle::new(tokio::spawn(async move {
                            let _ = (&mut handle.join).await;
                        })));
                    }
                }
                live_provider::LiveProviderRole::Events => {
                    if let Ok((mut handle, console_router)) = crate::events::start_for_cell(
                        (*events_store).clone(),
                        nats.clone(),
                        self.inner.root_config.clone(),
                        live_providers.receiver(role),
                        stop.clone(),
                    )
                    .await
                    {
                        events_console_router = Some(console_router);
                        handles.push(AbortOnDropHandle::new(tokio::spawn(async move {
                            let _ = (&mut handle.join).await;
                        })));
                    }
                }
                live_provider::LiveProviderRole::Platform => {}
            }
        }

        Ok(Arc::new(TenantCell {
            tenant_id: tenant.tenant_id.clone(),
            account: tenant.account_public_key.clone(),
            instance_id: tenant.instance_id.clone(),
            store,
            storage,
            oauth,
            router,
            nats,
            jobs_store,
            events_store,
            health_store,
            webhooks: webhooks_runtime,
            health_console_router,
            jobs_console_router,
            events_console_router,
            live_providers,
            stop,
            tasks: Mutex::new(handles),
        }))
    }

    /// Counts non-system deployments, pending claims, accepted APIs, active roles,
    /// and non-built-in OAuth clients stored in `tenant_id`'s cell database
    /// (whether currently running in memory or disabled on disk).
    pub(crate) fn count_cell_owned_records(
        &self,
        tenant_id: &str,
    ) -> Result<(i64, i64, i64, i64, i64), AuthError> {
        let count_conn =
            |conn: &rusqlite::Connection| -> Result<(i64, i64, i64, i64, i64), AuthError> {
                let deps: i64 = conn.query_row(
                    "SELECT COUNT(*) FROM auth_deployments \
                     WHERE state != 'revoked' AND tenant_id != 'system' \
                       AND participant_id NOT LIKE 'trellis.%'",
                    [],
                    |row| row.get(0),
                )?;
                let claims: i64 = conn.query_row(
                    "SELECT COUNT(*) FROM auth_service_claims WHERE state = 'waiting'",
                    [],
                    |row| row.get(0),
                )?;
                let apis: i64 = conn.query_row(
                    "SELECT COUNT(*) FROM auth_accepted_apis \
                     WHERE tenant_id != 'system' AND api_id NOT LIKE 'trellis.%'",
                    [],
                    |row| row.get(0),
                )?;
                let roles: i64 = conn.query_row(
                    "SELECT COUNT(*) FROM auth_roles \
                     WHERE state = 'active' AND tenant_id != 'system'",
                    [],
                    |row| row.get(0),
                )?;
                let clients: i64 = conn.query_row(
                    "SELECT COUNT(*) FROM auth_oauth_clients \
                     WHERE state != 'deleted' AND tenant_id != 'system' \
                       AND client_id NOT IN ('trellis-cli', 'trellis-console')",
                    [],
                    |row| row.get(0),
                )?;
                Ok((deps, claims, apis, roles, clients))
            };
        if let Some(cell) = self.get(tenant_id) {
            return cell.store.read(|conn| count_conn(conn));
        }
        let platform_db = self
            .inner
            .tenants_root_dir
            .join(tenant_id)
            .join("platform.sqlite");
        if !platform_db.is_file() {
            return Ok((0, 0, 0, 0, 0));
        }
        let conn = rusqlite::Connection::open_with_flags(
            &platform_db,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )?;
        count_conn(&conn)
    }

    /// Returns true if `principal_id` holds any active role assignment or active
    /// direct capability grant in any workspace tenant cell NOT in `allowed_tenants`
    /// (checking both running cells and disabled cell databases on disk).
    pub(crate) fn principal_has_access_outside_tenants(
        &self,
        principal_id: &str,
        allowed_tenants: &BTreeSet<String>,
        all_workspace_tenants: &[String],
        now: i64,
    ) -> Result<bool, AuthError> {
        let check_conn = |conn: &rusqlite::Connection| -> Result<bool, AuthError> {
            let has_role: bool = conn.query_row(
                "SELECT EXISTS( \
                   SELECT 1 FROM auth_role_assignments ra \
                   JOIN auth_roles r ON r.role_id = ra.role_id \
                     AND r.identity_generation = ra.role_generation \
                   WHERE ra.principal_id = ?1 AND r.state = 'active' \
                     AND (ra.expires_at IS NULL OR ra.expires_at > ?2) \
                 )",
                rusqlite::params![principal_id, now],
                |row| row.get(0),
            )?;
            if has_role {
                return Ok(true);
            }
            let has_direct: bool = conn.query_row(
                "SELECT EXISTS( \
                   SELECT 1 FROM auth_direct_capabilities \
                   WHERE principal_id = ?1 AND (expires_at IS NULL OR expires_at > ?2) \
                 )",
                rusqlite::params![principal_id, now],
                |row| row.get(0),
            )?;
            Ok(has_direct)
        };
        for tid in all_workspace_tenants {
            if tid == "system" || tid == "default" || allowed_tenants.contains(tid) {
                continue;
            }
            if let Some(cell) = self.get(tid) {
                if cell.store.read(|conn| check_conn(conn))? {
                    return Ok(true);
                }
                continue;
            }
            let platform_db = self
                .inner
                .tenants_root_dir
                .join(tid)
                .join("platform.sqlite");
            if !platform_db.is_file() {
                continue;
            }
            let conn = rusqlite::Connection::open_with_flags(
                &platform_db,
                rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY
                    | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
            )?;
            if check_conn(&conn)? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Stops all active tenant cells cleanly.
    pub(crate) fn stop_all(&self) {
        let cells: Vec<Arc<TenantCell>> = {
            let mut guard = self.inner.cells.write().unwrap_or_else(|e| e.into_inner());
            std::mem::take(&mut *guard).into_values().collect()
        };
        for cell in cells {
            self.inner.callout_registry.unregister(&cell.account);
            cell.stop();
        }
    }

    /// Axum router handling `/t/{tenant}` and `/t/{tenant}/{*rest}` by stripping
    /// the `/t/{tenant}` prefix and dispatching to that tenant cell's router.
    pub(crate) fn router(&self) -> Router {
        Router::new()
            .route("/t/{tenant}", any(dispatch_tenant_root))
            .route("/t/{tenant}/{*rest}", any(dispatch_tenant_subpath))
            .with_state(self.clone())
    }

    /// Wraps the root router so requests with `Host: <tenant>.<base_domain>`
    /// dispatch directly to that tenant cell's router when configured.
    pub(crate) fn wrap_subdomain_dispatch(
        &self,
        router: Router,
        base_domain: Option<String>,
    ) -> Router {
        let Some(base) = base_domain.map(|d| d.trim().trim_start_matches('.').to_ascii_lowercase())
        else {
            return router;
        };
        if base.is_empty() {
            return router;
        }
        let cells = self.clone();
        router.layer(middleware::from_fn(move |request: Request, next: Next| {
            let cells = cells.clone();
            let base = base.clone();
            async move {
                let host = request
                    .headers()
                    .get(header::HOST)
                    .and_then(|value| value.to_str().ok())
                    .or_else(|| request.uri().authority().map(|a| a.as_str()));
                if let Some(tenant) = host.and_then(|h| extract_subdomain_tenant(h, &base)) {
                    let Some(cell) = cells.get(tenant) else {
                        return (StatusCode::NOT_FOUND, "tenant not found or disabled")
                            .into_response();
                    };
                    return match cell.router.clone().oneshot(request).await {
                        Ok(response) => response,
                        Err(_) => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
                    };
                }
                next.run(request).await
            }
        }))
    }
}

fn extract_subdomain_tenant<'a>(host: &'a str, base_domain: &str) -> Option<&'a str> {
    let bare = host.split(':').next().unwrap_or(host);
    let lower = bare.to_ascii_lowercase();
    let suffix = format!(".{base_domain}");
    if !lower.ends_with(&suffix) {
        return None;
    }
    let prefix = &bare[..bare.len() - suffix.len()];
    if prefix.is_empty() || prefix.contains('.') {
        return None;
    }
    Some(prefix)
}

async fn dispatch_tenant_root(
    State(cells): State<TenantCells>,
    AxumPath(tenant): AxumPath<String>,
    request: Request,
) -> Response {
    dispatch_tenant(cells, tenant, String::new(), request).await
}

async fn dispatch_tenant_subpath(
    State(cells): State<TenantCells>,
    AxumPath((tenant, rest)): AxumPath<(String, String)>,
    request: Request,
) -> Response {
    dispatch_tenant(cells, tenant, rest, request).await
}

async fn dispatch_tenant(
    cells: TenantCells,
    tenant: String,
    rest: String,
    mut request: Request,
) -> Response {
    let Some(cell) = cells.get(&tenant) else {
        return (StatusCode::NOT_FOUND, "tenant not found or disabled").into_response();
    };
    let query = request
        .uri()
        .query()
        .map(|q| format!("?{q}"))
        .unwrap_or_default();
    let new_path = if rest.is_empty() {
        format!("/{query}")
    } else {
        format!("/{rest}{query}")
    };
    let mut parts = request.uri().clone().into_parts();
    let Ok(path_and_query) = new_path.parse::<axum::http::uri::PathAndQuery>() else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    parts.path_and_query = Some(path_and_query);
    let Ok(uri) = Uri::from_parts(parts) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    *request.uri_mut() = uri;
    match cell.router.clone().oneshot(request).await {
        Ok(response) => response,
        Err(_) => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    }
}

fn derive_tenant_provider_seed(root_seed: &str, tenant_id: &str) -> String {
    let digest = Sha256::digest(format!(
        "trellis.tenant-provider.v1:{root_seed}:{tenant_id}"
    ));
    URL_SAFE_NO_PAD.encode(digest)
}

async fn ensure_kv(
    jetstream: &async_nats::jetstream::Context,
    name: &str,
    replicas: usize,
    allow_message_ttl: bool,
) -> Result<async_nats::jetstream::kv::Store, RuntimeError> {
    let bucket = match jetstream.get_key_value(name).await {
        Ok(bucket) => bucket,
        Err(_) => match Box::pin(
            jetstream.create_key_value(async_nats::jetstream::kv::Config {
                bucket: name.into(),
                storage: async_nats::jetstream::stream::StorageType::File,
                history: 1,
                num_replicas: replicas,
                ..Default::default()
            }),
        )
        .await
        {
            Ok(bucket) => bucket,
            Err(create_error) => jetstream.get_key_value(name).await.map_err(|_| {
                RuntimeError::Platform(format!("open tenant Auth registry {name}: {create_error}"))
            })?,
        },
    };
    let status = bucket
        .status()
        .await
        .map_err(|error| RuntimeError::Platform(error.to_string()))?;
    let need_ttl = allow_message_ttl && !status.info.config.allow_message_ttl;
    let need_replicas = status.info.config.num_replicas != replicas;
    if need_ttl || need_replicas {
        let mut config = status.info.config.clone();
        if need_ttl {
            config.allow_message_ttl = true;
        }
        if need_replicas {
            config.num_replicas = replicas;
        }
        jetstream
            .update_stream(config)
            .await
            .map_err(|error| RuntimeError::Platform(error.to_string()))?;
    }
    Ok(bucket)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;
    use tokio::io::AsyncBufReadExt as _;
    use trellis_local_nats::ReservedPort;

    #[tokio::test]
    async fn live_tenant_cell_isolates_discovery_subdomain_nats_and_lifecycle() {
        let _ = tracing_subscriber::fmt()
            .with_env_filter("trellis_runtime=debug,warn")
            .with_test_writer()
            .try_init();
        let work = tempfile::tempdir().unwrap();
        let nats_dir = work.path().join("nats");
        let resolver_dir = nats_dir.join("jwt");
        let jetstream_dir = nats_dir.join("jetstream");
        std::fs::create_dir_all(&resolver_dir).unwrap();
        std::fs::create_dir_all(&jetstream_dir).unwrap();

        let operator = trellis_bootstrap::NatsOperator::new("test").unwrap();
        let op_seed_path = nats_dir.join("trellis-operator.nk");
        let sys_creds_path = nats_dir.join("system.creds");
        std::fs::write(&op_seed_path, &operator.signing_seed).unwrap();
        std::fs::write(&sys_creds_path, operator.system_user.creds()).unwrap();

        let reservations = std::array::from_fn::<_, 3, _>(|_| ReservedPort::reserve().unwrap());
        let [nats_port, ws_port, port] = reservations.each_ref().map(|r| r.port());
        drop(reservations);

        let nats_conf = nats_dir.join("nats.conf");
        std::fs::write(
            &nats_conf,
            format!(
                "port: {nats_port}\nwebsocket {{ port: {ws_port}, no_tls: true }}\n\
                jetstream {{ store_dir: '{}' }}\n{}\n",
                jetstream_dir.display(),
                trellis_bootstrap::render_nats_operator(&operator, resolver_dir.to_str().unwrap()),
            ),
        )
        .unwrap();

        let binary =
            std::env::var_os("TRELLIS_NATS_SERVER_BIN").unwrap_or_else(|| "nats-server".into());
        let mut nats_proc = tokio::process::Command::new(binary)
            .arg("-c")
            .arg(&nats_conf)
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .expect("spawn nats-server");
        let mut stderr = tokio::io::BufReader::new(nats_proc.stderr.take().unwrap()).lines();
        tokio::time::timeout(Duration::from_secs(10), async {
            while let Some(line) = stderr.next_line().await.unwrap() {
                if line.contains("Server is ready") {
                    return;
                }
            }
            panic!("nats-server exited before readiness");
        })
        .await
        .expect("nats-server readiness");

        let nats_url = format!("nats://127.0.0.1:{nats_port}");
        let nats_ws_url = format!("ws://127.0.0.1:{ws_port}");

        let config_dir = work.path().join("config");
        let data_dir = work.path().join("data");
        std::fs::create_dir_all(&config_dir).unwrap();
        std::fs::create_dir_all(&data_dir).unwrap();

        let toml = format!(
            r#"
[http]
bind_address = "127.0.0.1"
port = {port}
public_origin = "http://127.0.0.1:{port}"

[auth]
tenant_base_domain = "trellis.local"

[nats]
servers = "{nats_url}"
operator_signing_key = "{op_seed}"
system_credentials = "{sys_creds}"

[client]
nats_servers = ["{nats_url}"]
ws_nats_servers = ["{nats_ws_url}"]

[platform.storage]
kind = "sqlite"
path = "{data}/platform.sqlite"

[jobs.storage]
kind = "sqlite"
path = "{data}/jobs.sqlite"

[events.storage]
kind = "sqlite"
path = "{data}/events.sqlite"

[health.storage]
kind = "sqlite"
path = "{data}/health.sqlite"
"#,
            op_seed = op_seed_path.display(),
            sys_creds = sys_creds_path.display(),
            data = data_dir.display(),
        );
        let mut config = RuntimeConfig::from_toml_str(&toml).expect("parse runtime config");
        config.fill_defaults();
        crate::installation::prepare(&mut config, &config_dir, &data_dir, RuntimeMode::All, true)
            .await
            .expect("prepare installation");

        let stop = StopHandle::new();
        let run_stop = stop.clone();
        let run_config = config.clone();
        let server_task = tokio::spawn(async move {
            crate::supervisor::run_with_stop(
                crate::supervisor::RuntimeOptions {
                    mode: RuntimeMode::All,
                    config: run_config,
                    reset_admin: false,
                    nats_override: None,
                },
                Some(run_stop),
            )
            .await
        });

        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(5))
            .build()
            .unwrap();
        let root_disc_url =
            format!("http://127.0.0.1:{port}/.well-known/oauth-authorization-server");
        let default_disc: serde_json::Value =
            tokio::time::timeout(Duration::from_secs(30), async {
                loop {
                    if let Ok(resp) = http.get(&root_disc_url).send().await {
                        if resp.status().is_success() {
                            return resp.json::<serde_json::Value>().await.unwrap();
                        }
                    }
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            })
            .await
            .expect("default discovery became ready");

        let default_instance = default_disc["trellis"]["trellisInstanceId"]
            .as_str()
            .expect("default instanceId")
            .to_owned();
        let default_account = default_disc["trellis"]["transportAudience"]
            .as_str()
            .expect("default transportAudience")
            .to_owned();
        assert_eq!(
            default_disc["issuer"].as_str(),
            Some(format!("http://127.0.0.1:{port}").as_str())
        );

        // Open root platform.sqlite and create workspace tenant `krishi-dev`.
        let platform_db = data_dir.join("platform.sqlite");
        let platform_sqlite = SqliteStore::new(
            SubsystemName::Platform,
            SqliteStorageConfig {
                path: platform_db.clone(),
                journal_mode: Some("wal".into()),
                busy_timeout_ms: Some(5_000),
                single_writer: Some(true),
            },
        );
        let oauth_key = auth::oauth_storage_key(&config).expect("oauth storage key");
        let root_store = Arc::new(
            SqliteAuthorizationStore::open(&platform_sqlite, &config, &default_account)
                .expect("open root auth store"),
        );
        let root_storage = OAuthStorage::new(Arc::clone(&root_store), &oauth_key).unwrap();
        let admin_id: String = rusqlite::Connection::open(&platform_db)
            .unwrap()
            .query_row(
                "SELECT principal_id FROM auth_bootstrap_administrator LIMIT 1",
                [],
                |row| row.get(0),
            )
            .unwrap();
        let now = crate::clock::unix_now();
        let key: trellis_runtime_apis::__types::Ulid = trellis_protocol::model::IdKind::Request
            .generate()
            .parse()
            .unwrap();
        let create_req = trellis_runtime_apis::types::AuthTenantCreateRequest {
            idempotency_key: key.into(),
            tenant_id: "krishi-dev".to_owned().into(),
            title: "Krishi Dev".to_owned().into(),
            description: Some("Staging environment".to_owned().into()),
            quotas: None,
            extra: Default::default(),
        };
        let identity = auth::Mutation {
            actor: admin_id.clone(),
            request_id: create_req.idempotency_key.to_string(),
            request_digest: auth::digest(&create_req).unwrap(),
            session: None,
        };
        let created = auth::tenants::create_tenant(&root_storage, &identity, &create_req, now)
            .expect("create krishi-dev tenant");
        assert_eq!(created.tenant.tenant_id.as_str(), "krishi-dev");

        // Restart runtime to exercise startup reconciliation & live NATS account push.
        stop.stop();
        let _ = tokio::time::timeout(Duration::from_secs(15), server_task).await;

        let stop2 = StopHandle::new();
        let run_stop2 = stop2.clone();
        let run_config2 = config.clone();
        let server_task2 = tokio::spawn(async move {
            crate::supervisor::run_with_stop(
                crate::supervisor::RuntimeOptions {
                    mode: RuntimeMode::All,
                    config: run_config2,
                    reset_admin: false,
                    nats_override: None,
                },
                Some(run_stop2),
            )
            .await
        });

        let dev_disc_url =
            format!("http://127.0.0.1:{port}/t/krishi-dev/.well-known/oauth-authorization-server");
        let dev_disc: serde_json::Value = tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                if let Ok(resp) = http.get(&dev_disc_url).send().await {
                    if resp.status().is_success() {
                        return resp.json::<serde_json::Value>().await.unwrap();
                    }
                }
                tokio::time::sleep(Duration::from_millis(150)).await;
            }
        })
        .await
        .expect("krishi-dev discovery became ready");

        assert_eq!(
            dev_disc["issuer"].as_str(),
            Some(format!("http://127.0.0.1:{port}/t/krishi-dev").as_str())
        );
        let dev_instance = dev_disc["trellis"]["trellisInstanceId"]
            .as_str()
            .expect("krishi-dev instanceId")
            .to_owned();
        let dev_account = dev_disc["trellis"]["transportAudience"]
            .as_str()
            .expect("krishi-dev transportAudience")
            .to_owned();
        assert_ne!(dev_instance, default_instance);
        assert_ne!(dev_account, default_account);

        // Verify subdomain Host dispatch (`krishi-dev.trellis.local`) returns
        // the same tenant discovery.
        let sub_resp = http
            .get(&root_disc_url)
            .header(
                reqwest::header::HOST,
                format!("krishi-dev.trellis.local:{port}"),
            )
            .send()
            .await
            .expect("subdomain request");
        assert_eq!(sub_resp.status(), reqwest::StatusCode::OK);
        let sub_disc: serde_json::Value = sub_resp.json().await.unwrap();
        assert_eq!(
            sub_disc["trellis"]["transportAudience"],
            dev_disc["trellis"]["transportAudience"]
        );

        // Unknown subdomain & unknown path return 404.
        let missing_sub = http
            .get(&root_disc_url)
            .header(
                reqwest::header::HOST,
                format!("unknown.trellis.local:{port}"),
            )
            .send()
            .await
            .expect("unknown subdomain request");
        assert_eq!(missing_sub.status(), reqwest::StatusCode::NOT_FOUND);

        let missing_path = http
            .get(format!(
                "http://127.0.0.1:{port}/t/nonexistent/.well-known/oauth-authorization-server"
            ))
            .send()
            .await
            .expect("unknown path tenant request");
        assert_eq!(missing_path.status(), reqwest::StatusCode::NOT_FOUND);

        // Verify isolated tenant SQLite files were created under <data_dir>/tenants/krishi-dev/.
        let cell_dir = platform_db
            .parent()
            .unwrap()
            .join("tenants")
            .join("krishi-dev");
        assert!(cell_dir.join("platform.sqlite").is_file());
        assert!(cell_dir.join("jobs.sqlite").is_file());
        assert!(cell_dir.join("events.sqlite").is_file());
        assert!(cell_dir.join("health.sqlite").is_file());
        assert!(cell_dir.join("webhooks.sqlite").is_file());

        // Verify NATS data-plane isolation: a KV bucket/key written in `default`'s NATS
        // account is completely invisible in `krishi-dev`'s NATS account (and vice versa).
        let default_user = config.secrets.nats.users.trellis.as_ref().unwrap();
        let default_creds = format!(
            "-----BEGIN NATS USER JWT-----\n{}\n------END NATS USER JWT------\n\
            -----BEGIN USER NKEY SEED-----\n{}\n------END USER NKEY SEED------\n",
            default_user.jwt, default_user.seed
        );
        let default_nats = async_nats::ConnectOptions::with_credentials(&default_creds)
            .unwrap()
            .connect(&nats_url)
            .await
            .expect("connect default NATS account");
        let loaded_tenants = list_workspace_tenant_accounts(&root_storage).unwrap();
        let dev_creds = &loaded_tenants
            .iter()
            .find(|t| t.tenant_id == "krishi-dev")
            .unwrap()
            .user_creds;
        let dev_nats = async_nats::ConnectOptions::with_credentials(dev_creds)
            .unwrap()
            .connect(&nats_url)
            .await
            .expect("connect krishi-dev NATS account");

        let default_js = async_nats::jetstream::new(default_nats);
        let dev_js = async_nats::jetstream::new(dev_nats.clone());
        let default_kv = default_js
            .create_key_value(async_nats::jetstream::kv::Config {
                bucket: "ISOLATION_TEST".into(),
                ..Default::default()
            })
            .await
            .unwrap();
        default_kv.put("env", "prod".into()).await.unwrap();
        // krishi-dev has NO bucket ISOLATION_TEST yet; creating one with the exact
        // same name stores an independent value without touching default!
        assert!(dev_js.get_key_value("ISOLATION_TEST").await.is_err());
        let dev_kv = dev_js
            .create_key_value(async_nats::jetstream::kv::Config {
                bucket: "ISOLATION_TEST".into(),
                ..Default::default()
            })
            .await
            .unwrap();
        dev_kv.put("env", "dev".into()).await.unwrap();
        assert_eq!(
            default_kv.get("env").await.unwrap().unwrap().as_ref(),
            b"prod"
        );
        assert_eq!(dev_kv.get("env").await.unwrap().unwrap().as_ref(), b"dev");

        // Chunk 12D verification: live JetStream telemetry on krishi-dev's account
        // reports non-zero streams & storage bytes, and control-plane delegated
        // tenant dispatch isolates roles, entitlements, and audit per tenant cell.
        let js_info_msg = tokio::time::timeout(
            Duration::from_secs(5),
            dev_nats.request("$JS.API.INFO", bytes::Bytes::new()),
        )
        .await
        .expect("js info timeout")
        .expect("js info reply");
        let js_info: serde_json::Value = serde_json::from_slice(&js_info_msg.payload).unwrap();
        assert!(
            js_info.get("streams").and_then(|v| v.as_u64()).unwrap_or(0) >= 1,
            "expected krishi-dev JetStream account to report >= 1 stream: {js_info}"
        );
        assert!(
            js_info.get("storage").and_then(|v| v.as_u64()).unwrap_or(0) > 0,
            "expected krishi-dev JetStream account to report > 0 storage bytes: {js_info}"
        );

        let dev_sqlite = SqliteStore::new(
            SubsystemName::Platform,
            SqliteStorageConfig {
                path: data_dir
                    .join("tenants")
                    .join("krishi-dev")
                    .join("platform.sqlite"),
                journal_mode: Some("wal".into()),
                busy_timeout_ms: Some(5_000),
                single_writer: Some(true),
            },
        );
        let dev_store =
            SqliteAuthorizationStore::open_read_only(&dev_sqlite, &config, &dev_account)
                .expect("open krishi-dev platform.sqlite");
        // Verify audit query works on krishi-dev's isolated store with delegated system auth.
        let dev_audit = auth::administration::with_delegated_tenant_auth(
            &admin_id,
            "trellis.auth.v1:audit.read",
            true,
            || {
                auth::audit::query_audit_filtered(
                    &dev_store,
                    &admin_id,
                    &trellis_runtime_apis::types::AuthAuditQueryRequest {
                        actor_principal_id: None,
                        kind: None,
                        page: None,
                        search: None,
                        since: None,
                        target_id: None,
                        tenant_id: Some("krishi-dev".to_owned().into()),
                        until: None,
                        extra: Default::default(),
                    },
                    None,
                )
            },
        )
        .expect("query krishi-dev audit");
        assert!(
            !dev_audit.items.is_empty(),
            "expected krishi-dev audit entries to be present"
        );
        assert!(
            dev_audit
                .items
                .iter()
                .all(|entry| entry.tenant_id.is_some()),
            "expected tenant_id to be populated on audit entries"
        );

        // Disable krishi-dev -> restart -> 404 on /t/krishi-dev while default stays 200.
        let disable_key: trellis_runtime_apis::__types::Ulid =
            trellis_protocol::model::IdKind::Request
                .generate()
                .parse()
                .unwrap();
        let disable_req = trellis_runtime_apis::types::AuthTenantStateRequest {
            idempotency_key: disable_key.into(),
            tenant_id: "krishi-dev".to_owned().into(),
            expected_revision: *created.tenant.revision,
            extra: Default::default(),
        };
        let disable_id = auth::Mutation {
            actor: admin_id.clone(),
            request_id: disable_req.idempotency_key.to_string(),
            request_digest: auth::digest(&disable_req).unwrap(),
            session: None,
        };
        auth::tenants::set_tenant_state(
            &root_store,
            &disable_id,
            &disable_req,
            "disabled",
            now + 1,
        )
        .expect("disable krishi-dev");

        stop2.stop();
        let _ = tokio::time::timeout(Duration::from_secs(15), server_task2).await;

        let config3 = config.clone();
        let stop3 = StopHandle::new();
        let run_stop3 = stop3.clone();
        let server_task3 = tokio::spawn(async move {
            crate::supervisor::run_with_stop(
                crate::supervisor::RuntimeOptions {
                    mode: RuntimeMode::All,
                    config: config3,
                    reset_admin: false,
                    nats_override: None,
                },
                Some(run_stop3),
            )
            .await
        });

        tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                if let Ok(resp) = http.get(&root_disc_url).send().await {
                    if resp.status().is_success() {
                        return;
                    }
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
        .await
        .expect("default discovery became ready after disable");

        let disabled_resp = http.get(&dev_disc_url).send().await.unwrap();
        assert_eq!(disabled_resp.status(), reqwest::StatusCode::NOT_FOUND);

        // Disabled tenant backup must still capture its JetStream streams and
        // cell databases (never silently omit disabled tenants).
        let backup_dir = data_dir.parent().unwrap().join("backup-disabled-tenant");
        let config_file = data_dir.parent().unwrap().join("trellis.toml");
        std::fs::write(&config_file, "").expect("write dummy config file for backup");
        let backup_manifest = crate::backup::backup(&config, &config_file, &data_dir, &backup_dir)
            .await
            .expect("backup while krishi-dev is disabled");
        assert!(
            !backup_manifest.entries.is_empty(),
            "expected backup manifest entries"
        );
        let manifest_raw = std::fs::read_to_string(backup_dir.join("manifest.json"))
            .expect("read backup manifest");
        let manifest_json: serde_json::Value =
            serde_json::from_str(&manifest_raw).expect("parse backup manifest");
        let entries = manifest_json["entries"].as_array().expect("entries array");
        assert!(
            entries
                .iter()
                .any(|e| e["kind"] == "stream" && e["tenantId"] == "krishi-dev"),
            "expected disabled tenant JetStream streams in backup manifest: {manifest_raw}"
        );
        assert!(
            entries
                .iter()
                .any(|e| e["kind"] == "database" && e["tenantId"] == "krishi-dev"),
            "expected disabled tenant databases in backup manifest: {manifest_raw}"
        );

        stop3.stop();
        let _ = tokio::time::timeout(Duration::from_secs(15), server_task3).await;

        // Verify durable cleanup: delete disabled krishi-dev from root_store,
        // restart, and confirm tenants/krishi-dev directory is removed from disk.
        let dev_dir = data_dir.join("tenants").join("krishi-dev");
        assert!(dev_dir.is_dir(), "expected krishi-dev dir before delete");
        let del_key: trellis_runtime_apis::__types::Ulid = trellis_protocol::model::IdKind::Request
            .generate()
            .parse()
            .unwrap();
        let del_req = trellis_runtime_apis::types::AuthTenantDeleteRequest {
            idempotency_key: del_key.into(),
            tenant_id: "krishi-dev".to_owned().into(),
            expected_revision: (u64::from(*created.tenant.revision) + 1).into(),
            extra: Default::default(),
        };
        let del_id = auth::Mutation {
            actor: admin_id.clone(),
            request_id: del_req.idempotency_key.to_string(),
            request_digest: auth::digest(&del_req).unwrap(),
            session: None,
        };
        auth::tenants::delete_tenant(&root_store, &del_id, &del_req, now + 2)
            .expect("delete disabled empty krishi-dev");

        let config4 = config.clone();
        let stop4 = StopHandle::new();
        let run_stop4 = stop4.clone();
        let server_task4 = tokio::spawn(async move {
            crate::supervisor::run_with_stop(
                crate::supervisor::RuntimeOptions {
                    mode: RuntimeMode::All,
                    config: config4,
                    reset_admin: false,
                    nats_override: None,
                },
                Some(run_stop4),
            )
            .await
        });
        tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                if !dev_dir.exists() {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
        .await
        .expect("reconcile durably removed disabled-then-deleted krishi-dev directory");

        stop4.stop();
        let _ = tokio::time::timeout(Duration::from_secs(15), server_task4).await;
    }
}
