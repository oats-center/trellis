//! Shared-DB workspace tenant runtime manager: per-tenant NATS accounts,
//! multi-account AuthCallout registration, tenant-scoped PostgreSQL store handles,
//! built-in console routers, and leased per-`(tenant_id, stream)` projectors.
//!
//! All workspace tenants share the single PostgreSQL database, single root
//! `OAuthEngine`, and single root HTTP origin.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex, RwLock},
};

use crate::{
    capacity::Shortages,
    config::RuntimeConfig,
    leases::LeaseManager,
    mode::RuntimeMode,
    platform::{
        auth::{
            self,
            oauth::storage::OAuthStorage,
            tenants::{default_tenant_quotas, list_workspace_tenant_accounts, LoadedTenantNats},
            PostgresAuthorizationStore,
        },
        auth_callout::CalloutRegistry,
        live_provider, webhooks,
    },
    shutdown::StopHandle,
    supervisor::{connect_nats, RuntimeError},
    ResolvedRuntimeNatsConfig, SubsystemName,
};

/// Running lightweight runtime handle for one non-default workspace tenant.
pub(crate) struct TenantCell {
    pub(crate) tenant_id: String,
    pub(crate) account: String,
    pub(crate) instance_id: String,
    pub(crate) store: Arc<PostgresAuthorizationStore>,
    pub(crate) nats: async_nats::Client,
    pub(crate) webhooks: webhooks::Webhooks,
    pub(crate) health_console_router: Option<Arc<trellis_rs::service::Router>>,
    pub(crate) jobs_console_router: Option<Arc<trellis_rs::service::Router>>,
    pub(crate) events_console_router: Option<Arc<trellis_rs::service::Router>>,
    live_providers: live_provider::LiveProviderSlots,
    stop: StopHandle,
    handles: Mutex<Vec<crate::supervisor::SubsystemHandle>>,
}

/// Built-in subsystem router kind for root-to-tenant `tenantId` dispatch.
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
    /// Signals all background tasks in this tenant runtime to stop.
    pub(crate) fn stop(&self) {
        self.stop.stop();
        self.live_providers.abort();
        if let Ok(mut handles) = self.handles.lock() {
            handles.clear();
        }
    }
}

/// Shared coordinator for all active workspace tenant runtimes in one `trellis-server` replica.
#[derive(Clone)]
pub(crate) struct TenantCells {
    inner: Arc<TenantCellsInner>,
}

struct TenantCellsInner {
    root_store: Arc<PostgresAuthorizationStore>,
    root_storage: OAuthStorage,
    root_config: RuntimeConfig,
    root_nats: ResolvedRuntimeNatsConfig,
    callout_registry: CalloutRegistry,
    shortages: Arc<Shortages>,
    leases: LeaseManager,
    mode: RuntimeMode,
    /// Serializes concurrent tenant reconciliation calls (#263).
    reconcile_lock: tokio::sync::Mutex<()>,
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
    /// Creates a new workspace tenant runtime manager sharing the single PostgreSQL pool.
    #[expect(clippy::too_many_arguments)]
    pub(crate) fn new(
        root_store: Arc<PostgresAuthorizationStore>,
        root_storage: OAuthStorage,
        root_config: RuntimeConfig,
        root_nats: ResolvedRuntimeNatsConfig,
        callout_registry: CalloutRegistry,
        shortages: Arc<Shortages>,
        leases: LeaseManager,
        mode: RuntimeMode,
    ) -> Self {
        Self {
            inner: Arc::new(TenantCellsInner {
                root_store,
                root_storage,
                root_config,
                root_nats,
                callout_registry,
                shortages,
                leases,
                mode,
                reconcile_lock: tokio::sync::Mutex::new(()),
                cells: RwLock::new(BTreeMap::new()),
            }),
        }
    }

    /// Returns the running handle for `tenant_id`, if active on this replica.
    pub(crate) fn get(&self, tenant_id: &str) -> Option<Arc<TenantCell>> {
        self.inner
            .cells
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(tenant_id)
            .cloned()
    }

    /// Stops every active workspace tenant runtime.
    pub(crate) fn stop_all(&self) {
        let existing: Vec<Arc<TenantCell>> = {
            let mut guard = self.inner.cells.write().unwrap_or_else(|e| e.into_inner());
            std::mem::take(&mut *guard).into_values().collect()
        };
        for cell in existing {
            cell.stop();
        }
    }

    /// Reconciles running workspace tenant NATS connections, `CalloutRegistry` entries,
    /// and leased per-tenant projectors against PostgreSQL `trellis_platform.tenants`.
    ///
    /// Serialized via `reconcile_lock` (#263) so concurrent RPC/signal wakes never
    /// race on account JWT pushes or tenant startup/teardown.
    pub(crate) async fn reconcile(&self) -> Result<(), RuntimeError> {
        let _guard = self.inner.reconcile_lock.lock().await;

        let default_quotas = default_tenant_quotas(&self.inner.root_store)
            .await
            .map_err(|e| RuntimeError::Platform(e.to_string()))?;
        let accounts = list_workspace_tenant_accounts(&self.inner.root_storage)
            .await
            .map_err(|e| RuntimeError::Platform(e.to_string()))?;

        // Push updated NATS account JWTs (handles #260 via applied_quotas_hash
        // inside installation).
        if let Err(error) = crate::installation::push_tenant_nats_accounts(
            &self.inner.root_config,
            &default_quotas,
            &accounts,
        )
        .await
        {
            tracing::warn!(%error, "could not push workspace tenant NATS accounts during reconcile");
        }

        let desired_active: BTreeMap<String, LoadedTenantNats> = accounts
            .iter()
            .filter(|t| t.enabled)
            .map(|t| (t.tenant_id.clone(), t.clone()))
            .collect();
        let desired_all: BTreeSet<String> = accounts.iter().map(|t| t.tenant_id.clone()).collect();

        // Update callout enabled/disabled status for non-active tenants.
        for acct in &accounts {
            if !acct.enabled {
                self.inner
                    .callout_registry
                    .set_enabled(&acct.account_public_key, false);
            }
        }

        // Stop cells that are no longer active or were deleted.
        let to_stop: Vec<Arc<TenantCell>> = {
            let mut guard = self.inner.cells.write().unwrap_or_else(|e| e.into_inner());
            let stale_ids: Vec<String> = guard
                .keys()
                .filter(|id| !desired_active.contains_key(*id))
                .cloned()
                .collect();
            let mut removed = Vec::new();
            for id in stale_ids {
                if let Some(cell) = guard.remove(&id) {
                    if !desired_all.contains(&id) {
                        self.inner.callout_registry.unregister(&cell.account);
                    } else {
                        self.inner
                            .callout_registry
                            .set_enabled(&cell.account, false);
                    }
                    removed.push(cell);
                }
            }
            removed
        };
        for cell in to_stop {
            cell.stop();
        }

        // Start any newly active workspace tenants.
        for (tenant_id, acct) in desired_active {
            if self.get(&tenant_id).is_some() {
                self.inner
                    .callout_registry
                    .set_enabled(&acct.account_public_key, true);
                continue;
            }
            match self.start_tenant(&acct).await {
                Ok(cell) => {
                    self.inner
                        .callout_registry
                        .register_from_seed(
                            acct.tenant_id.clone(),
                            acct.account_public_key.clone(),
                            &acct.signing_seed,
                            Arc::clone(&cell.store),
                            true,
                        )
                        .map_err(|e| RuntimeError::Platform(e.to_string()))?;
                    self.inner
                        .cells
                        .write()
                        .unwrap_or_else(|e| e.into_inner())
                        .insert(tenant_id, cell);
                }
                Err(error) => {
                    tracing::warn!(
                        tenant_id = %acct.tenant_id,
                        %error,
                        "failed to start workspace tenant runtime; will retry on next reconcile"
                    );
                }
            }
        }

        Ok(())
    }

    async fn start_tenant(&self, acct: &LoadedTenantNats) -> Result<Arc<TenantCell>, RuntimeError> {
        let stop = StopHandle::new();
        let pool = self.inner.root_store.pool().clone();
        let tenant_store = Arc::new(self.inner.root_store.for_tenant(&acct.tenant_id));

        let stop_check = stop.clone();
        let tenant_nats = connect_nats(&self.inner.root_nats, &acct.user_creds, move || {
            stop_check.is_stopped()
        })
        .await?;

        // Reconcile tenant JetStream streams/KV buckets (idempotent).
        let expected = crate::resources::ExpectedRuntimeResources::for_mode(
            self.inner.mode,
            &self.inner.root_config,
            async_nats::jetstream::stream::StorageType::File,
        );
        expected
            .converge_streams(tenant_nats.clone(), &self.inner.shortages)
            .await?;

        let jobs_store = Arc::new(trellis_jobs_runtime::JobsStore::new(
            pool.clone(),
            acct.tenant_id.clone(),
        ));
        let events_store = Arc::new(trellis_events_runtime::EventsStore::new(
            pool.clone(),
            acct.tenant_id.clone(),
        ));
        let health_store = crate::health::HealthStore::new(pool.clone(), acct.tenant_id.clone());
        let (_pub_tx, pub_rx) = tokio::sync::watch::channel(None);
        let webhooks_store = webhooks::Webhooks::open(
            self.inner.root_storage.for_tenant(&acct.tenant_id),
            pool.clone(),
            acct.tenant_id.clone(),
            tenant_nats.clone(),
            pub_rx,
            &self.inner.root_config,
            Arc::clone(&self.inner.shortages),
        )
        .await?;

        let live_providers = live_provider::LiveProviderSlots::new();
        let mut handles = Vec::new();

        let health_console_router = if self
            .inner
            .mode
            .subsystems()
            .contains(&SubsystemName::Health)
        {
            let projection_id = health_store
                .ensure_initialized()
                .await
                .map_err(|e| RuntimeError::Platform(e.to_string()))?;
            let (handle, router) = crate::health::start_for_cell(
                health_store.clone(),
                acct.tenant_id.clone(),
                projection_id,
                tenant_nats.clone(),
                self.inner.leases.clone(),
                self.inner.root_config.clone(),
                Arc::clone(&self.inner.shortages),
                live_providers.receiver(live_provider::LiveProviderRole::Health),
                stop.clone(),
            )?;
            handles.push(handle);
            Some(router)
        } else {
            None
        };

        let jobs_console_router = if self.inner.mode.subsystems().contains(&SubsystemName::Jobs) {
            let _ = jobs_store
                .projection_id()
                .await
                .map_err(|e| RuntimeError::Nats(e.to_string()))?;
            let (handle, router) = crate::jobs::start_for_cell(
                (*jobs_store).clone(),
                acct.tenant_id.clone(),
                tenant_nats.clone(),
                self.inner.leases.clone(),
                self.inner.root_config.clone(),
                live_providers.receiver(live_provider::LiveProviderRole::Jobs),
                stop.clone(),
            )
            .await?;
            handles.push(handle);
            Some(router)
        } else {
            None
        };

        let events_console_router = if self
            .inner
            .mode
            .subsystems()
            .contains(&SubsystemName::Events)
        {
            let _ = events_store
                .projection_id()
                .await
                .map_err(|e| RuntimeError::Nats(e.to_string()))?;
            let (handle, router) = crate::events::start_for_cell(
                (*events_store).clone(),
                acct.tenant_id.clone(),
                tenant_nats.clone(),
                self.inner.leases.clone(),
                self.inner.root_config.clone(),
                live_providers.receiver(live_provider::LiveProviderRole::Events),
                stop.clone(),
            )
            .await?;
            handles.push(handle);
            Some(router)
        } else {
            None
        };

        Ok(Arc::new(TenantCell {
            tenant_id: acct.tenant_id.clone(),
            account: acct.account_public_key.clone(),
            instance_id: acct.instance_id.clone(),
            store: tenant_store,
            nats: tenant_nats,
            webhooks: webhooks_store,
            health_console_router,
            jobs_console_router,
            events_console_router,
            live_providers,
            stop,
            handles: Mutex::new(handles),
        }))
    }

    /// Collects per-tenant entity counts from PostgreSQL and live JetStream usage
    /// for `Tenants.List` / `Tenants.Get`.
    pub(crate) async fn collect_tenant_telemetry(
        &self,
        tenant_id: &str,
        _account_pub: Option<&str>,
        default_nats: Option<&async_nats::Client>,
    ) -> (
        Option<trellis_runtime_apis::__types::trellis::AuthTenantCounts>,
        Option<trellis_runtime_apis::__types::trellis::AuthTenantUsage>,
    ) {
        use trellis_rs::generated::Uint64;
        use trellis_runtime_apis::__types::trellis::{AuthTenantCounts, AuthTenantUsage};

        let pool = self.inner.root_store.pool();
        let counts = match async {
            let deployment_participants: Vec<String> = sqlx::query_scalar(
                "SELECT participant_id FROM trellis_platform.deployments \
                 WHERE tenant_id = $1 AND state != 'revoked'",
            )
            .bind(tenant_id)
            .fetch_all(pool)
            .await?;
            let deployments = deployment_participants
                .iter()
                .filter(|participant_id| {
                    !crate::platform::auth::tenants::is_system_participant(participant_id)
                })
                .count();
            let apis: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM trellis_platform.accepted_apis \
                 WHERE tenant_id = $1 AND api_id NOT LIKE 'trellis.%'",
            )
            .bind(tenant_id)
            .fetch_one(pool)
            .await?;
            let roles: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM trellis_platform.roles \
                 WHERE tenant_id = $1 AND state = 'active'",
            )
            .bind(tenant_id)
            .fetch_one(pool)
            .await?;
            let clients: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM trellis_platform.oauth_clients \
                 WHERE tenant_id = $1 AND state != 'revoked' \
                   AND client_id NOT IN ('trellis.console', 'trellis.cli')",
            )
            .bind(tenant_id)
            .fetch_one(pool)
            .await?;
            Ok::<_, sqlx::Error>(AuthTenantCounts {
                deployments: Uint64(u64::try_from(deployments).unwrap_or(0)),
                apis: Uint64(u64::try_from(apis).unwrap_or(0)),
                roles: Uint64(u64::try_from(roles).unwrap_or(0)),
                clients: Uint64(u64::try_from(clients).unwrap_or(0)),
                extra: Default::default(),
            })
        }
        .await
        {
            Ok(counts) => Some(counts),
            Err(error) => {
                tracing::warn!(%tenant_id, %error, "failed to collect tenant counts");
                None
            }
        };

        let cell = self.get(tenant_id);
        let js_client = cell.as_ref().map(|c| c.nats.clone()).or_else(|| {
            (tenant_id == "default")
                .then(|| default_nats.cloned())
                .flatten()
        });
        let js_info = if let Some(client) = js_client {
            tokio::time::timeout(
                std::time::Duration::from_millis(750),
                client.request("$JS.API.INFO", bytes::Bytes::new()),
            )
            .await
            .ok()
            .and_then(|res| res.ok())
            .and_then(|msg| serde_json::from_slice::<serde_json::Value>(&msg.payload).ok())
        } else {
            None
        };

        let usage = js_info.map(|info| AuthTenantUsage {
            storage_bytes: Uint64(info["storage"].as_u64().unwrap_or(0)),
            memory_bytes: Uint64(info["memory"].as_u64().unwrap_or(0)),
            streams: Uint64(info["streams"].as_u64().unwrap_or(0)),
            consumers: Uint64(info["consumers"].as_u64().unwrap_or(0)),
            connections: Uint64(0),
            extra: Default::default(),
        });

        (counts, usage)
    }
}
