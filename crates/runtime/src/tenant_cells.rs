//! Shared-DB workspace tenant runtime manager: per-tenant NATS accounts,
//! multi-account AuthCallout registration, tenant-scoped PostgreSQL store handles,
//! built-in console routers, and leased per-`(tenant_id, stream)` projectors.
//!
//! All workspace tenants share the single PostgreSQL database, single root
//! `OAuthEngine`, and single root HTTP origin.

use futures_util::{stream, StreamExt};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex, RwLock},
};
use trellis_rs::__internal::{RuntimeOwner as _, RuntimeService as _};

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
    pub(crate) publisher: tokio::sync::watch::Receiver<Option<trellis_rs::service::EventPublisher>>,
    pub(crate) material: async_nats::jetstream::kv::Store,
    pub(crate) revocations: async_nats::jetstream::kv::Store,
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
    oauth: std::sync::Weak<auth::OAuthEngine>,
    platform_deployment: String,
    started_at: time::OffsetDateTime,
    root_config: RuntimeConfig,
    root_nats: ResolvedRuntimeNatsConfig,
    system_nats: async_nats::Client,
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
        oauth: std::sync::Weak<auth::OAuthEngine>,
        platform_deployment: String,
        started_at: time::OffsetDateTime,
        root_config: RuntimeConfig,
        root_nats: ResolvedRuntimeNatsConfig,
        system_nats: async_nats::Client,
        callout_registry: CalloutRegistry,
        shortages: Arc<Shortages>,
        leases: LeaseManager,
        mode: RuntimeMode,
    ) -> Self {
        Self {
            inner: Arc::new(TenantCellsInner {
                root_store,
                root_storage,
                oauth,
                platform_deployment,
                started_at,
                root_config,
                root_nats,
                system_nats,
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

    /// Resolve a non-default webhook through the indexed URL registry.
    pub(crate) async fn webhook_owner(
        &self,
        url: &str,
    ) -> Result<Option<webhooks::Webhooks>, sqlx::Error> {
        let owner: Option<String> = sqlx::query_scalar(
            "SELECT tenant_id FROM trellis_platform.webhook_urls WHERE url_id = $1",
        )
        .bind(url)
        .fetch_optional(self.inner.root_store.pool())
        .await?;
        Ok(owner
            .and_then(|id| self.get(&id))
            .map(|cell| cell.webhooks.clone()))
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
        let mut scoped = self.inner.root_store.for_tenant(&acct.tenant_id);
        scoped.settings.account.clone_from(&acct.account_public_key);
        scoped.settings.instance_id.clone_from(&acct.instance_id);
        let tenant_store = Arc::new(scoped);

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

        auth::framework_storage::materialize_operations(
            &tenant_store,
            &tenant_nats,
            &self.inner.platform_deployment,
            crate::clock::unix_now(),
        )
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
        let changes = tenant_store.subscribe_webhook_signal();
        let (material, revocations) = crate::platform::open_auth_registries(
            tenant_nats.clone(),
            self.inner.root_config.jetstream_replicas(),
        )
        .await?;
        let own_context = Box::pin(auth::OwnContextService::start(
            tenant_nats.clone(),
            material.clone(),
            tenant_store.clone(),
        ))
        .await
        .map_err(|error| RuntimeError::Platform(error.to_string()))?;
        let (publisher, published) = tokio::sync::watch::channel(None);
        let webhooks_store = webhooks::Webhooks::open(
            self.inner.root_storage.for_tenant(&acct.tenant_id),
            pool.clone(),
            acct.tenant_id.clone(),
            tenant_nats.clone(),
            published.clone(),
            &self.inner.root_config,
            Arc::clone(&self.inner.shortages),
        )
        .await?;

        let live_providers = live_provider::LiveProviderSlots::new();
        let worker = webhooks_store.clone();
        let worker_stop = stop.clone();
        let mut handles = vec![crate::supervisor::SubsystemHandle {
            name: SubsystemName::Platform,
            stop: stop.clone(),
            join: tokio_util::task::AbortOnDropHandle::new(tokio::spawn(
                worker.run(changes, worker_stop),
            )),
            serving: None,
        }];

        let own_stop = stop.clone();
        handles.push(crate::supervisor::SubsystemHandle {
            name: SubsystemName::Platform,
            stop: stop.clone(),
            serving: None,
            join: tokio_util::task::AbortOnDropHandle::new(tokio::spawn(async move {
                own_context
                    .run(own_stop.stopped())
                    .await
                    .map_err(|e| RuntimeError::Platform(e.to_string()))
            })),
        });

        // Callout registration follows cell construction. Connect asynchronously
        // so initial reconciliation can finish before the callout starts.
        let seed = live_provider::load_live_provider_seed(
            &self.inner.root_config,
            live_provider::LiveProviderRole::Platform,
        )?;
        let oauth = self.inner.oauth.clone();
        let store = tenant_store.clone();
        let nats = self.inner.root_nats.clone();
        let hooks = webhooks_store.clone();
        let diagnostics = auth::Diagnostics {
            config: Arc::new(self.inner.root_config.clone()),
            mode: self.inner.mode,
            nats: tenant_nats.clone(),
            shortages: self.inner.shortages.clone(),
            leases: self.inner.leases.clone(),
            started_at: self.inner.started_at,
        };
        let outgoing_material = material.clone();
        let provider_stop = stop.clone();
        handles.push(crate::supervisor::SubsystemHandle {
            name: SubsystemName::Platform,
            stop: stop.clone(),
            serving: None,
            join: tokio_util::task::AbortOnDropHandle::new(tokio::spawn(async move {
                let mut backoff = trellis_runtime_support::Backoff::default();
                while let Some(engine) = oauth.upgrade() {
                    let result = Box::pin(crate::platform::bootstrap::connect_platform_provider(
                        store.clone(),
                        engine,
                        diagnostics.nats.clone(),
                        nats.server_urls(),
                        nats.ca_certificate.iter().cloned().collect(),
                        nats.tls_server_name.clone(),
                        &seed,
                        hooks.clone(),
                        diagnostics.clone(),
                    ))
                    .await;
                    let error = match result {
                        Ok(provider) => {
                            backoff.succeeded();
                            publisher.send_replace(Some(provider.event_publisher()));
                            let owner = provider.runtime_native_owner();
                            let outgoing = crate::platform::auth::outgoing::run(
                                store.clone(),
                                diagnostics.nats.clone(),
                                owner.clone(),
                                outgoing_material.clone(),
                            );
                            let result = tokio::select! {
                                result = Box::pin(provider.run()) => result,
                                () = Box::pin(outgoing) => Ok(()),
                            };
                            publisher.send_replace(None);
                            let _ = owner.shutdown_native_runtime().await;
                            match result {
                                Ok(()) => return Ok(()),
                                Err(error) => RuntimeError::Platform(error.to_string()),
                            }
                        }
                        Err(error) => error,
                    };
                    let delay = backoff.failed();
                    tracing::warn!(
                        tenant = store.tenant_id(), %error, ?delay, "workspace provider retry"
                    );
                    tokio::select! {
                        () = provider_stop.stopped() => return Ok(()),
                        () = tokio::time::sleep(delay) => {}
                    }
                }
                Ok(())
            })),
        });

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

        // The projectors verify events against the material registry in their
        // own account. A root provider cannot resolve that evidence.
        for role in live_provider::LiveProviderRole::roles_for_mode(self.inner.mode) {
            if role == live_provider::LiveProviderRole::Platform {
                continue;
            }
            let seed = live_provider::load_live_provider_seed(&self.inner.root_config, role)?;
            let mut trust = tenant_store.runtime_authorization_trust().await?;
            trust.root_certificates = self
                .inner
                .root_nats
                .ca_certificate
                .iter()
                .cloned()
                .collect();
            trust
                .nats_server_name
                .clone_from(&self.inner.root_nats.tls_server_name);
            let servers = self.inner.root_nats.server_urls();
            let slots = live_providers.clone();
            let stop_role = stop.clone();
            handles.push(crate::supervisor::SubsystemHandle {
                name: SubsystemName::Platform,
                stop: stop.clone(),
                serving: None,
                join: tokio_util::task::AbortOnDropHandle::new(tokio::spawn(async move {
                    let mut backoff = trellis_runtime_support::Backoff::default();
                    loop {
                        let options = crate::platform::BuiltinLiveProviderConnectOptions {
                            nats_servers: servers.clone(),
                            trust: trust.clone(),
                            timeout_ms: crate::supervisor::BUILTIN_LIVE_PROVIDER_CONNECT_TIMEOUT_MS,
                        };
                        let connect =
                            crate::platform::connect_builtin_live_provider(role, &seed, options);
                        match Box::pin(connect).await {
                            Ok(client) => {
                                use trellis_rs::__internal::LiveProviderOwner;
                                let client = Arc::new(client);
                                let owner = LiveProviderOwner::from_connected_client(client);
                                slots.install(role, owner);
                                stop_role.stopped().await;
                                return slots.shutdown_role(role).await;
                            }
                            Err(error) => {
                                let delay = backoff.failed();
                                tracing::warn!(?role, %error, ?delay, "workspace provider retry");
                                tokio::time::sleep(delay).await;
                            }
                        }
                    }
                })),
            });
        }

        Ok(Arc::new(TenantCell {
            tenant_id: acct.tenant_id.clone(),
            account: acct.account_public_key.clone(),
            instance_id: acct.instance_id.clone(),
            store: tenant_store,
            nats: tenant_nats,
            webhooks: webhooks_store,
            publisher: published,
            material,
            revocations,
            health_console_router,
            jobs_console_router,
            events_console_router,
            live_providers,
            stop,
            handles: Mutex::new(handles),
        }))
    }

    /// Query account totals once per page, then bound concurrent JetStream reads.
    pub(crate) async fn populate_usage(
        &self,
        tenants: &mut [trellis_runtime_apis::types::AuthTenant],
        default_nats: Option<&async_nats::Client>,
    ) {
        let accounts = tenants
            .iter()
            .filter_map(|t| t.transport_audience.clone())
            .collect();
        let totals = query_account_connections(&self.inner.system_nats, accounts).await;
        let totals = &totals;
        stream::iter(tenants)
            .for_each_concurrent(8, |tenant| async move {
                let count = tenant
                    .transport_audience
                    .as_ref()
                    .and_then(|a| totals.get(a));
                tenant.usage = self
                    .collect_tenant_usage(tenant.tenant_id.as_ref(), count.copied(), default_nats)
                    .await;
            })
            .await;
    }

    async fn collect_tenant_usage(
        &self,
        tenant_id: &str,
        connections: Option<u64>,
        default_nats: Option<&async_nats::Client>,
    ) -> Option<trellis_runtime_apis::__types::trellis::AuthTenantUsage> {
        use trellis_rs::generated::Uint64;
        use trellis_runtime_apis::__types::trellis::AuthTenantUsage;
        let connections = connections?;
        let cell = self.get(tenant_id);
        let client = cell
            .as_ref()
            .map(|c| &c.nats)
            .or_else(|| (tenant_id == "default").then_some(default_nats).flatten())?;
        let msg = tokio::time::timeout(
            std::time::Duration::from_millis(750),
            client.request("$JS.API.INFO", bytes::Bytes::new()),
        )
        .await
        .ok()?
        .ok()?;
        let info: serde_json::Value = serde_json::from_slice(&msg.payload).ok()?;
        Some(AuthTenantUsage {
            storage_bytes: Uint64(info["storage"].as_u64()?),
            memory_bytes: Uint64(info["memory"].as_u64()?),
            streams: Uint64(info["streams"].as_u64()?),
            consumers: Uint64(info["consumers"].as_u64()?),
            connections: Uint64(connections),
            extra: Default::default(),
        })
    }
}

// STATZ reports local client counts without enumerating sockets. Ask even
// idle brokers to reply so a timeout cannot turn partial data into a total.
async fn query_account_connections(
    system: &async_nats::Client,
    accounts: BTreeSet<String>,
) -> BTreeMap<String, u64> {
    if accounts.is_empty() {
        // An empty filter would request every account on the broker.
        return BTreeMap::new();
    }
    tokio::time::timeout(std::time::Duration::from_millis(750), async {
        let ping = system
            .request("$SYS.REQ.SERVER.PING", "{}".into())
            .await
            .ok()?;
        let status: serde_json::Value = serde_json::from_slice(&ping.payload).ok()?;
        let expected = usize::try_from(status["statsz"]["active_servers"].as_u64()?).ok()?;
        let inbox = system.new_inbox();
        let mut replies = system.subscribe(inbox.clone()).await.ok()?;
        let filter = serde_json::json!({"accounts":accounts, "include_unused":true});
        system
            .publish_with_reply(
                "$SYS.REQ.ACCOUNT.PING.STATZ",
                inbox,
                filter.to_string().into(),
            )
            .await
            .ok()?;
        let mut seen = BTreeSet::new();
        let mut totals = BTreeMap::new();
        while seen.len() < expected {
            let reply = replies.next().await?;
            let reply: serde_json::Value = serde_json::from_slice(&reply.payload).ok()?;
            let data = &reply["data"];
            if !seen.insert(data["server_id"].as_str()?.to_owned()) {
                continue;
            }
            for row in data["account_statz"].as_array()? {
                let account = row["acc"].as_str()?;
                *totals.entry(account.to_owned()).or_default() += row["conns"].as_u64()?;
            }
        }
        Some(totals)
    })
    .await
    .ok()
    .flatten()
    .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;
    use tokio::io::AsyncBufReadExt;

    #[tokio::test]
    async fn collect_tenant_usage_excludes_deleted_clients_and_counts_live_connections() {
        let pg = trellis_local_postgres::test_harness::TestPostgres::new().await;
        crate::storage::migrate_platform(pg.pool()).await.unwrap();

        let store = Arc::new(
            PostgresAuthorizationStore::from_pool_with_keys(
                pg.pool().clone(),
                ed25519_dalek::SigningKey::from_bytes(&[7; 32]),
                [9u8; 32],
                &[],
                auth::postgres::AuthSettings {
                    avatar_external_fetch_enabled: false,
                    administration: Default::default(),
                    instance_id: trellis_protocol::model::IdKind::Installation.generate(),
                    account: "APP".into(),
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
        let storage = OAuthStorage::new(store.clone(), &[9u8; 32]).unwrap();

        // Seed one active OAuth app and one deleted OAuth app in the default workspace.
        let now = 1_700_000_000_i64;
        for (client_id, state) in [("active.app", "active"), ("deleted.app", "deleted")] {
            sqlx::query(
                "INSERT INTO trellis_platform.oauth_clients \
                 (client_id, tenant_id, kind, display_name, redirect_uris_json, development, \
                  implied_capabilities_json, metadata_json, state, revision, created_at, updated_at) \
                 VALUES ($1, 'default', 'browser', $1, '[\"https://app.example/cb\"]'::jsonb, \
                         false, '[]'::jsonb, '{}'::jsonb, $2, 1, $3, $3)",
            )
            .bind(client_id)
            .bind(state)
            .bind(now)
            .execute(pg.pool())
            .await
            .unwrap();
        }

        // A connection on each broker must contribute to the same account total.
        let directory = tempfile::tempdir().unwrap();
        let ports: Vec<_> = (0..4)
            .map(|_| trellis_local_nats::ReservedPort::reserve().unwrap())
            .collect();
        let mut servers = Vec::new();
        for index in 0..2 {
            let port = ports[index].port();
            let route = ports[2 + index].port();
            let peer = ports[3 - index].port();
            let conf = directory.path().join(format!("nats-{index}.conf"));
            std::fs::write(
                &conf,
                format!(
                    "listen: 127.0.0.1:{port}\n\
                 server_name: usage-{index}\n\
                 cluster {{ name: usage, listen: 127.0.0.1:{route},\n\
                 routes: [nats-route://127.0.0.1:{peer}] }}\n\
                 jetstream {{ store_dir: '{}' }}\n\
                 accounts {{\n\
                   SYS {{ users: [{{user: sys, password: pw}}] }},\n\
                   APP {{ jetstream: enabled, users: [{{user: app, password: pw}}] }}\n\
                 }}\n\
                 system_account: SYS\n",
                    directory.path().join(format!("js-{index}")).display()
                ),
            )
            .unwrap();
            let binary = std::env::var_os("TRELLIS_NATS_SERVER_BIN")
                .or_else(|| std::env::var_os("TRELLIS_TEST_NATS_BIN"))
                .unwrap_or_else(|| "nats-server".into());
            let mut server = tokio::process::Command::new(binary)
                .arg("-c")
                .arg(&conf)
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::piped())
                .kill_on_drop(true)
                .spawn()
                .expect("spawn nats-server");
            let mut output = tokio::io::BufReader::new(server.stderr.take().unwrap()).lines();
            tokio::time::timeout(Duration::from_secs(10), async {
                while let Some(line) = output.next_line().await.unwrap() {
                    if line.contains("Server is ready") {
                        return;
                    }
                }
                panic!("nats-server exited before readiness");
            })
            .await
            .expect("nats-server readiness");
            tokio::spawn(async move { while let Ok(Some(_)) = output.next_line().await {} });
            servers.push(server);
        }
        let url = format!("nats://127.0.0.1:{}", ports[0].port());
        let peer = format!("nats://127.0.0.1:{}", ports[1].port());
        drop(ports);
        let sys_client =
            async_nats::ConnectOptions::with_user_and_password("sys".into(), "pw".into())
                .request_timeout(Some(Duration::from_secs(2)))
                .connect(&url)
                .await
                .unwrap();
        let app_client_1 =
            async_nats::ConnectOptions::with_user_and_password("app".into(), "pw".into())
                .request_timeout(Some(Duration::from_secs(2)))
                .connect(&url)
                .await
                .unwrap();

        let cfg = RuntimeConfig::from_toml_str(
            "[leases]\nbucket = \"test-leases\"\nttl_ms = 5000\nrenew_ms = 1000\nreplicas = 1\n",
        )
        .unwrap();
        let leases = LeaseManager::new(&cfg.resolve_leases().unwrap(), "test-replica");
        let cells = TenantCells::new(
            store,
            storage,
            std::sync::Weak::new(),
            String::new(),
            time::OffsetDateTime::now_utc(),
            cfg,
            ResolvedRuntimeNatsConfig {
                servers: url.clone(),
                ca_certificate: None,
                tls_server_name: None,
                trellis_creds: String::new(),
                auth_creds: None,
                system_creds: None,
            },
            sys_client,
            CalloutRegistry::default(),
            Arc::new(Shortages::default()),
            leases,
            RuntimeMode::Platform,
        );

        let usage_1 = tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                let totals = query_account_connections(
                    &cells.inner.system_nats,
                    BTreeSet::from(["APP".into()]),
                )
                .await;
                if let Some(usage) = cells
                    .collect_tenant_usage(
                        "default",
                        totals.get("APP").copied(),
                        Some(&app_client_1),
                    )
                    .await
                {
                    return usage;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("JetStream ready");
        let counts = crate::platform::auth::tenants::load_tenant_counts(
            &mut pg.pool().acquire().await.unwrap(),
            &["default".to_owned()],
        )
        .await
        .unwrap()
        .pop()
        .unwrap();
        assert_eq!(
            u64::from(counts.clients),
            1,
            "deleted OAuth app must not be counted"
        );
        assert_eq!(
            u64::from(usage_1.connections),
            1,
            "expected 1 live connection on APP account"
        );

        let _app_client_2 =
            async_nats::ConnectOptions::with_user_and_password("app".into(), "pw".into())
                .request_timeout(Some(Duration::from_secs(2)))
                .connect(&peer)
                .await
                .unwrap();
        let totals = query_account_connections(
            &cells.inner.system_nats,
            BTreeSet::from(["APP".into(), "MISSING".into()]),
        )
        .await;
        let usage_2 = cells
            .collect_tenant_usage("default", totals.get("APP").copied(), Some(&app_client_1))
            .await;
        assert!(cells
            .collect_tenant_usage(
                "default",
                totals.get("MISSING").copied(),
                Some(&app_client_1)
            )
            .await
            .is_none());
        let usage_2 = usage_2.expect("usage collected with 2 clients");
        assert_eq!(
            u64::from(usage_2.connections),
            2,
            "expected 2 live connections on APP account"
        );
    }
}
