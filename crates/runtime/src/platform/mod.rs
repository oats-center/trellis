//! Runtime ownership of the authoritative Auth store and its serving boundaries.

use std::{sync::Arc, time::Duration};
use trellis_rs::__internal::{RuntimeOwner as _, RuntimeService as _};

pub mod auth;
pub mod auth_callout;
pub mod bootstrap;
mod builtin_live_provider;
mod console;
pub(crate) mod live_provider;
mod state;
pub(crate) mod webhooks;

pub(crate) use builtin_live_provider::{
    connect_builtin_live_provider, prepare_builtin_live_provider, request_builtin_preparation,
    BuiltinLiveProviderConnectOptions,
};
pub(crate) use live_provider::{
    await_live_owner, load_live_provider_seed, LiveProviderRole, LiveProviderSlots,
};

use crate::{
    shutdown::StopHandle,
    supervisor::{
        until_stored, NatsEndpointOverride, RuntimeContext, RuntimeError, SubsystemHandle,
    },
    ResolvedRuntimeNatsConfig, RuntimeConfig, SubsystemName,
};
use auth::SqliteAuthorizationStore;
use auth_callout::{AuthCallout, CalloutKeys};

/// Bounded work batches per wake before a worker yields to the next signal.
const EFFECT_DRAIN_TURNS: usize = 64;

pub(crate) async fn start(context: &RuntimeContext) -> Result<SubsystemHandle, RuntimeError> {
    let _owner = context.owner(crate::ownership::OwnerGroup::Platform)?;
    let nats = context
        .config
        .resolve_nats_runtime_with(
            context
                .nats_override
                .as_ref()
                .and_then(|value| value.runtime_servers.as_deref()),
        )
        .map_err(|error| RuntimeError::Platform(error.to_string()))?;
    let keys = callout_keys(&context.config)?;
    let (platform_store, config, account) = (
        context.stores.platform()?.clone(),
        context.config.clone(),
        keys.target_account().to_owned(),
    );
    let store = Arc::new(
        auth::blocking(move || SqliteAuthorizationStore::open(&platform_store, &config, &account))
            .await?,
    );
    // Another process can hold the database's write lock while the server
    // starts, such as a backup or an operator's query. Startup waits for it.
    let probe = store.clone();
    until_stored(context.stopping(), "Auth startup", move || {
        let probe = probe.clone();
        auth::blocking(move || probe.writable())
    })
    .await?;
    let config_for_oauth = context.config.clone();
    let console_origin = context
        .config
        .resolve_console_origin()
        .map_err(|error| RuntimeError::Platform(error.to_string()))?;
    let keep_admin = !context.take_reset_admin();
    // Each step is its own transaction and safe to run again, so a lock taken
    // part way through only delays startup.
    let (engine, account_url) = until_stored(context.stopping(), "Auth startup", || {
        let (opened, console_origin, cfg) = (
            store.clone(),
            console_origin.clone(),
            config_for_oauth.clone(),
        );
        auth::blocking(move || {
            opened.initialize_issuer(crate::clock::unix_now())?;
            let storage = auth::OAuthStorage::open_from_config(opened.clone(), &cfg)
                .map_err(|error| auth::AuthError::Invalid(error.to_string()))?;
            let account_url = if !opened.has_administrator()? {
                storage
                    .initialize_local_administrator(
                        &console_origin,
                        "admin",
                        None,
                        crate::clock::unix_now(),
                    )?
                    .1
            } else {
                storage.reset_local_administrator(crate::clock::unix_now(), keep_admin)?
            };
            auth::tenants::ensure_workspace_tenant_accounts(&storage)?;
            let engine = auth::OAuthEngine::new(storage)?;
            Ok::<_, auth::AuthError>((Arc::new(engine), account_url))
        })
    })
    .await?;
    {
        let storage = engine.server.store().clone();
        let (default_quotas, workspace_tenants) = auth::blocking(move || {
            Ok::<_, auth::AuthError>((
                auth::tenants::default_tenant_quotas(&storage.authority)?,
                auth::tenants::list_workspace_tenant_accounts(&storage)?,
            ))
        })
        .await?;
        if !workspace_tenants.is_empty()
            || default_quotas != trellis_bootstrap::TenantNatsQuotas::default()
        {
            if let Err(error) = crate::installation::push_tenant_nats_accounts(
                &context.config,
                &default_quotas,
                &workspace_tenants,
            )
            .await
            {
                tracing::warn!(%error, "could not push workspace tenant NATS accounts at startup");
            }
        }
    }
    if let Some(url) = account_url {
        println!("{}", serde_json::json!({"adminAccountUrl":url}));
    }
    let (native, websocket) =
        advertised_endpoints(&context.config, &nats, context.nats_override.as_ref());
    let advertised: Vec<String> = native.into_iter().chain(websocket).collect();
    let generated_tls =
        crate::tls::serves_generated_certificate(&context.config, context.config.http_transport());
    // Every Login Portal page shows the generated-CA notice for the
    // certificate the Trellis listener serves.
    engine.serve_generated_tls(generated_tls);
    engine.serve_operational(context.trellis_nats.clone());
    let tenant_base_domain = context
        .config
        .auth
        .as_ref()
        .and_then(|a| a.tenant_base_domain.clone());
    let router = auth::oauth::http::router_with_base_domain(
        engine.clone(),
        advertised.clone(),
        tenant_base_domain,
    );
    let jetstream = async_nats::jetstream::new(context.trellis_nats.clone());
    let replicas = context.config.jetstream_replicas();
    let mut buckets = Vec::new();
    for name in [auth::MATERIAL_BUCKET, auth::REVOCATION_BUCKET] {
        let bucket = match jetstream.get_key_value(name).await {
            Ok(bucket) => bucket,
            Err(_) => {
                match Box::pin(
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
                        RuntimeError::Platform(format!("open Auth registry {name}: {create_error}"))
                    })?,
                }
            }
        };
        let status = bucket
            .status()
            .await
            .map_err(|error| RuntimeError::Platform(error.to_string()))?;
        // Cutoffs must publish before kicks and remain until the last issued
        // authority expires. Enable their per-entry TTL and configured cluster
        // replication without replacing any retained stream or evidence.
        let need_message_ttl =
            name == auth::REVOCATION_BUCKET && !status.info.config.allow_message_ttl;
        let need_replicas = status.info.config.num_replicas != replicas;
        if need_message_ttl || need_replicas {
            let mut config = status.info.config.clone();
            if need_message_ttl {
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
        // Immutable material and still-usable cutoffs must survive restart and
        // must not be silently evicted by a configured bucket TTL.
        if status.info.config.storage != async_nats::jetstream::stream::StorageType::File
            || !status.max_age().is_zero()
        {
            return Err(RuntimeError::Platform(format!(
                "Auth registry {name} must retain durable verification evidence without expiry"
            )));
        }
        buckets.push(bucket);
    }
    let revocations = buckets.pop().expect("two Auth registries");
    let material = buckets.pop().expect("two Auth registries");
    let (auth_creds, system_creds) = nats.platform_creds()?;
    let stopping = || context.is_stopping();
    // Connections, provider preparation and the Auth services each start a
    // large state machine; on the heap they keep the debug stack frames of
    // this startup, which awaits all of them, small.
    let auth_nats = Box::pin(crate::supervisor::connect_nats(&nats, auth_creds, stopping)).await?;
    let system = Box::pin(crate::supervisor::connect_nats(
        &nats,
        system_creds,
        stopping,
    ))
    .await?;
    // Provider notices reach sessions in the application account.
    let notices = context.trellis_nats.clone();
    // Every built-in this process starts must be one this server can install
    // before any of them is.
    let mut builtins = Vec::new();
    for role in LiveProviderRole::roles_for_mode(context.mode) {
        let (participant, evidence) = builtin_live_provider::builtin_build(role)?;
        let seed = live_provider::load_live_provider_seed(&context.config, role)?;
        builtins.push((participant, evidence, seed));
    }
    let checking = store.clone();
    until_stored(context.stopping(), "Auth startup", move || {
        let (checking, builtins) = (checking.clone(), builtins.clone());
        auth::blocking(move || checking.check_builtin_upgrades(builtins, crate::clock::unix_now()))
    })
    .await?;
    let provider_seed = live_provider::load_live_provider_seed(
        &context.config,
        live_provider::LiveProviderRole::Platform,
    )?;
    until_stored(context.stopping(), "Auth startup", || {
        bootstrap::prepare_builtin_provider::<
            trellis_runtime_apis::participants::trellis_platform::Participant,
        >(&store, &context.trellis_nats, &provider_seed)
    })
    .await?;
    // Startup drains committed effects before serving. A database another
    // process holds locked, or a broker that is not answering yet, delays it;
    // only an unusable database stops startup.
    let mut backoff = trellis_runtime_support::Backoff::default();
    loop {
        match Box::pin(store.process_effects(
            &material,
            &revocations,
            &system,
            &notices,
            crate::clock::unix_now(),
        ))
        .await
        {
            Ok(0) => break,
            Ok(_) => backoff.succeeded(),
            Err(error) if error.storage_failure() == crate::storage::Failure::Unusable => {
                return Err(RuntimeError::Platform(format!(
                    "the Auth database is unusable: {error}"
                )));
            }
            Err(error) => {
                let delay = backoff.failed();
                retrying("Auth startup effects", &error, delay);
                tokio::select! {
                    () = context.stopping().stopped() => {
                        return Err(RuntimeError::Startup(format!(
                            "stopped while Auth startup effects were failing: {error}"
                        )));
                    }
                    () = tokio::time::sleep(delay) => {}
                }
            }
        }
    }
    let own_context = Box::pin(auth::OwnContextService::start(
        context.trellis_nats.clone(),
        material.clone(),
        store.clone(),
    ))
    .await
    .map_err(|error| RuntimeError::Platform(error.to_string()))?;
    let callout = Box::pin(AuthCallout::start(
        auth_nats,
        system.clone(),
        store.clone(),
        keys,
    ))
    .await
    .map_err(|error| RuntimeError::Platform(error.to_string()))?;
    // Roles running apart from the platform ask it to prepare their providers.
    let preparation = Box::pin(builtin_live_provider::BuiltinPreparation::start(
        context.trellis_nats.clone(),
        store.clone(),
        context.config.clone(),
    ))
    .await?;
    *context
        .authorization_store
        .lock()
        .map_err(|_| RuntimeError::Platform("authorization store lock poisoned".into()))? =
        Some(store.clone());
    let (publisher, published) = tokio::sync::watch::channel(None);
    let records = context.stores.webhooks()?;
    let webhooks = Box::pin(webhooks::Webhooks::open(
        engine.server.store().clone(),
        records.path(),
        records.busy_timeout(),
        context.trellis_nats.clone(),
        published,
        &context.config,
        Arc::clone(&context.shortages),
    ))
    .await?;
    let platform_db_path = context.stores.platform()?.path().to_path_buf();
    let tenant_cells = crate::tenant_cells::TenantCells::new(
        store.clone(),
        engine.server.store().clone(),
        context.config.clone(),
        nats.clone(),
        system.clone(),
        callout.registry().clone(),
        advertised,
        generated_tls,
        Arc::clone(&context.shortages),
        context.leases.clone(),
        context.started_at,
        context.mode,
        &platform_db_path,
    );
    engine.set_tenant_cells(tenant_cells.clone());
    if let Ok(mut guard) = context.tenant_cells.write() {
        *guard = Some(tenant_cells.clone());
    }
    if let Err(error) = tenant_cells.reconcile().await {
        tracing::warn!(%error, "initial workspace tenant cell reconciliation failed");
    }
    let tenant_base_domain = context
        .config
        .auth
        .as_ref()
        .and_then(|auth| auth.tenant_base_domain.clone());
    // Sign-in, the Console, workspace tenant routes, and webhook intake share the Trellis listener.
    let combined = router
        .merge(tenant_cells.router())
        .merge(console::router(&context.config)?)
        .merge(webhooks.router());
    let combined = tenant_cells.wrap_subdomain_dispatch(combined, tenant_base_domain);
    context.register_http_router(combined)?;
    let stop = StopHandle::new();
    let task_stop = stop.clone();
    // The platform serves once its service runtime does: until then nothing
    // answers its APIs, and State has no bucket on a new broker.
    let (serving, served) = tokio::sync::oneshot::channel();
    let provider_store = store.clone();
    let provider_operational = context.trellis_nats.clone();
    let provider_roots: Vec<_> = nats.ca_certificate.iter().cloned().collect();
    let provider_server_name = nats.tls_server_name.clone();
    let provider_servers = nats.server_urls();
    let diagnostics = auth::Diagnostics {
        config: Arc::new(context.config.clone()),
        mode: context.mode,
        nats: context.trellis_nats.clone(),
        shortages: Arc::clone(&context.shortages),
        leases: context.leases.clone(),
        started_at: context.started_at,
    };
    let audit_retention_seconds = i64::from(context.config.audit_retention_days()) * 86_400;
    let terminal_op_retention_seconds = context.config.terminal_operation_retention_seconds();
    let tenant_cells_runner = tenant_cells.clone();
    let join = tokio_util::task::AbortOnDropHandle::new(tokio::spawn(async move {
        let cancel = tokio_util::sync::CancellationToken::new();
        let mut tasks = tokio::task::JoinSet::new();
        let callout_stop = task_stop.clone();
        tasks.spawn(async move { callout.run(callout_stop).await });
        let preparation_stop = task_stop.clone();
        tasks.spawn(async move { preparation.run(preparation_stop).await });
        let webhook_stop = task_stop.clone();
        let webhook_changes = store.webhook_signal();
        let webhook_runtime = webhooks.clone();
        tasks.spawn(async move { webhook_runtime.run(webhook_changes, webhook_stop).await });
        let tenant_sync_stop = task_stop.clone();
        let mut tenant_changes = store.tenant_signal();
        tasks.spawn(async move {
            loop {
                tokio::select! {
                    () = tenant_sync_stop.stopped() => {
                        tenant_cells_runner.stop_all();
                        return Ok(());
                    }
                    changed = tenant_changes.changed() => {
                        if changed.is_err() {
                            tenant_cells_runner.stop_all();
                            return Ok(());
                        }
                    }
                }
                if let Err(error) = tenant_cells_runner.reconcile().await {
                    tracing::warn!(%error, "workspace tenant cell reconciliation failed");
                }
            }
        });
        let own_stop = task_stop.clone();
        tasks.spawn(async move {
            own_context
                .run(own_stop.stopped())
                .await
                .map_err(|error| RuntimeError::Platform(error.to_string()))
        });
        if trellis_rs::telemetry::process_metrics_enabled() {
            let sampler_store = store.clone();
            let sampler_stop = task_stop.clone();
            tasks.spawn(async move {
                crate::telemetry::snapshots::run_auth_sampler(sampler_store, sampler_stop)
                    .await
                    .map_err(|error| RuntimeError::Platform(error.to_string()))
            });
        }
        let worker_stop = task_stop.clone();
        let provider_oauth = engine.clone();
        let ops_gc_nats = provider_operational.clone();
        tasks.spawn(async move {
            // Committed work wakes the worker at once; the tick retries backed-off
            // effects and expired claims, and prunes expired artifacts.
            let mut queued = store.work_signal();
            let mut interval = tokio::time::interval(Duration::from_secs(1));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            // Offline instances are retired, and long-ended ones cleaned up,
            // every five minutes, but not in the first minutes after Auth
            // starts, while processes that were connected reconnect.
            let quiet_until = crate::clock::unix_now() + auth::STARTUP_QUIET_SECONDS;
            let mut next_retirement = 0;
            // A database another process holds locked, or a passing I/O error,
            // fails a pass; the work stays durable and the pass runs again.
            let mut backoff = trellis_runtime_support::Backoff::default();
            loop {
                let ticked = tokio::select! {
                    () = worker_stop.stopped() => return Ok(()),
                    _ = interval.tick() => true,
                    changed = queued.changed() => {
                        if changed.is_err() {
                            return Ok(());
                        }
                        false
                    }
                };
                let pass = async {
                    // Keep draining while turns make progress, but give other
                    // tasks a turn between bounded batches.
                    for _ in 0..EFFECT_DRAIN_TURNS {
                        match store
                            .process_effects(
                                &material,
                                &revocations,
                                &system,
                                &notices,
                                crate::clock::unix_now(),
                            )
                            .await
                        {
                            Ok(0) => break,
                            Ok(_) => tokio::task::yield_now().await,
                            Err(auth::AuthError::Broker(_) | auth::AuthError::Unavailable) => {
                                tracing::warn!(
                                    "Auth broker effects unavailable; durable work retained"
                                );
                                break;
                            }
                            Err(error) => return Err(error),
                        }
                    }
                    if !ticked {
                        return Ok(());
                    }
                    let now = crate::clock::unix_now();
                    let (pruned, cleaned) = (store.clone(), engine.server.store().clone());
                    let tenant_stores: Vec<(
                        String,
                        Arc<auth::SqliteAuthorizationStore>,
                        auth::OAuthStorage,
                    )> = engine
                        .tenant_cells()
                        .map(|cells| {
                            cells
                                .all()
                                .into_iter()
                                .map(|cell| {
                                    (
                                        cell.tenant_id.clone(),
                                        cell.store.clone(),
                                        cell.storage.clone(),
                                    )
                                })
                                .collect()
                        })
                        .unwrap_or_default();
                    let retire = now >= next_retirement;
                    auth::blocking(move || {
                        pruned.prune_expired_artifacts(now)?;
                        cleaned
                            .cleanup_expired(now)
                            .map_err(|error| auth::AuthError::Invalid(error.to_string()))?;
                        if retire {
                            let retired = pruned.retire_offline_instances(now, quiet_until)?;
                            let deleted = pruned.clean_ended_instances(now)?;
                            if retired + deleted > 0 {
                                tracing::info!(retired, deleted, "Retired offline instances");
                            }
                            let set_aside = pruned.prune_set_aside_effects(now)?;
                            if set_aside > 0 {
                                tracing::info!(set_aside, "Removed expired set-aside Auth effects");
                            }
                            let retained_pruned =
                                pruned.prune_bounded_retention(now, audit_retention_seconds)?;
                            if retained_pruned > 0 {
                                tracing::info!(
                                    pruned = retained_pruned,
                                    "Pruned expired Auth sessions, authorities, and idempotency rows"
                                );
                            }
                            let archive_dir = pruned.audit_archive_directory();
                            if let Some((path, manifest)) = auth::audit::archive_and_compact_batch(
                                &pruned,
                                &archive_dir,
                                now,
                                audit_retention_seconds,
                            )? {
                                tracing::info!(
                                    archive = %path.display(),
                                    rows = manifest.row_count,
                                    "Archived and compacted expired security audit rows"
                                );
                            }
                        }
                        for (tenant_id, cell_store, cell_storage) in tenant_stores {
                            if let Err(error) = cell_store.prune_expired_artifacts(now) {
                                tracing::warn!(%tenant_id, %error, "Tenant artifact cleanup failed");
                            }
                            if let Err(error) = cell_storage.cleanup_expired(now) {
                                tracing::warn!(%tenant_id, %error, "Tenant OAuth artifact cleanup failed");
                            }
                            if retire {
                                let res = cell_store
                                    .prune_bounded_retention(now, audit_retention_seconds);
                                match res {
                                    Ok(count) if count > 0 => {
                                        tracing::info!(
                                            %tenant_id,
                                            pruned = count,
                                            "Pruned expired tenant Auth sessions, authorities, and certificates"
                                        );
                                    }
                                    Ok(_) => {}
                                    Err(error) => {
                                        tracing::warn!(%tenant_id, %error, "Tenant bounded retention failed");
                                    }
                                }
                            }
                        }
                        Ok::<_, auth::AuthError>(())
                    })
                    .await?;
                    if retire {
                        let purged_ops = prune_terminal_operations(
                            &ops_gc_nats,
                            now,
                            terminal_op_retention_seconds,
                        )
                        .await;
                        if purged_ops > 0 {
                            tracing::info!(
                                purged = purged_ops,
                                "Purged expired terminal operation records"
                            );
                        }
                        next_retirement = now + 300;
                    }
                    Ok(())
                };
                // A pass waiting on a database another process holds locked
                // can take the whole busy timeout per call. Stopping does not
                // wait for it: each call commits on its own, and the work it
                // has not done stays durable for the next start.
                let pass = tokio::select! {
                    () = worker_stop.stopped() => return Ok(()),
                    pass = pass => pass,
                };
                match pass {
                    Ok(()) => backoff.succeeded(),
                    Err(error) if error.storage_failure() == crate::storage::Failure::Unusable => {
                        return Err(RuntimeError::Platform(format!(
                            "the Auth database is unusable: {error}"
                        )));
                    }
                    Err(error) => {
                        let delay = backoff.failed();
                        retrying("Auth background work", &error, delay);
                        tokio::select! {
                            () = worker_stop.stopped() => return Ok(()),
                            () = tokio::time::sleep(delay) => {}
                        }
                    }
                }
            }
        });
        let provider_stop = task_stop.clone();
        tasks.spawn(async move {
            let event_store = provider_store.clone();
            // Connecting and serving the provider are large state machines; on
            // the heap they keep this task's debug stack frames small.
            let provider = tokio::select! {
                () = provider_stop.stopped() => return Ok(()),
                result = Box::pin(bootstrap::connect_platform_provider(
                    provider_store, provider_oauth, provider_operational, provider_servers,
                    provider_roots, provider_server_name, &provider_seed, webhooks,
                    diagnostics,
                )) => result?,
            };
            // Webhook intake publishes `Received` events as the platform.
            publisher.send_replace(Some(provider.event_publisher()));
            let lifecycle = provider.lifecycle();
            let announced = async move {
                if lifecycle.ready().await {
                    let _ = serving.send(());
                }
                std::future::pending::<Result<(), RuntimeError>>().await
            };
            let owner = provider.runtime_native_owner();
            let publisher = provider.event_publisher();
            let publications = Box::pin(async {
                let mut queued = event_store.work_signal();
                let mut interval = tokio::time::interval(Duration::from_secs(1));
                interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                let mut backoff = trellis_runtime_support::Backoff::default();
                loop {
                    tokio::select! {
                        () = provider_stop.stopped() => break Ok::<(), RuntimeError>(()),
                        _ = interval.tick() => {}
                        changed = queued.changed() => {
                            if changed.is_err() {
                                break Ok(());
                            }
                        }
                    }
                    // Claim each publication immediately before sending it, so
                    // a slow broker cannot consume another event's lease.
                    let pass = async {
                        for _ in 0..EFFECT_DRAIN_TURNS {
                            let claimer = event_store.clone();
                            let Some(effect) = auth::blocking(move || {
                                claimer.claim_effects(1, crate::clock::unix_now(), 10, true)
                            })
                            .await?
                            .into_iter()
                            .next() else {
                                break;
                            };
                            let result = async {
                                let text = |value: &serde_json::Value, key: &str| {
                                    value[key].as_str().map(str::to_owned).ok_or_else(|| {
                                        auth::AuthError::Invalid(format!(
                                            "event publication has no {key}"
                                        ))
                                    })
                                };
                                let body = &effect.payload["event"];
                                let event = trellis_rs::client::PreparedTrellisEvent::restore(
                                    text(&effect.payload, "subject")?,
                                    serde_json::to_vec(body)?.into(),
                                    text(&effect.payload, "descriptor")?,
                                    text(body, "eventId")?,
                                    text(body, "occurredAt")?,
                                )
                                .map_err(|error| auth::AuthError::Invalid(error.to_string()))?;
                                publisher
                                    .publish_prepared(&event)
                                    .await
                                    .map_err(|error| auth::AuthError::Broker(error.to_string()))
                            }
                            .await;
                            let now = crate::clock::unix_now();
                            let (settler, claimed) = (event_store.clone(), effect.clone());
                            let settled = match result {
                                Ok(()) => {
                                    auth::blocking(move || settler.complete_effect(&claimed, now))
                                        .await
                                }
                                Err(error)
                                    if error.storage_failure()
                                        == crate::storage::Failure::Permanent =>
                                {
                                    Err(error)
                                }
                                Err(error) => {
                                    tracing::warn!(
                                        action_id=%effect.action_id,
                                        attempt=effect.attempts,
                                        %error,
                                        "Auth event publication remains pending"
                                    );
                                    auth::blocking(move || settler.retry_effect(&claimed, now))
                                        .await
                                }
                            };
                            // One publication that fails the same way every
                            // time is set aside, so the ones after it go out.
                            match settled {
                                Err(error)
                                    if error.storage_failure()
                                        == crate::storage::Failure::Permanent =>
                                {
                                    tracing::error!(
                                        action_id=%effect.action_id,
                                        attempt=effect.attempts,
                                        %error,
                                        "Auth event publication set aside: it cannot succeed"
                                    );
                                    let settler = event_store.clone();
                                    let reason = error.to_string();
                                    auth::blocking(move || {
                                        settler.set_aside_effect(&effect, &reason, now)
                                    })
                                    .await?;
                                }
                                settled => {
                                    settled?;
                                }
                            }
                        }
                        Ok::<(), auth::AuthError>(())
                    };
                    // Stopping does not wait for a pass held up by a locked
                    // database. A claim or settlement the database refused,
                    // or one left unfinished by the stop, leaves the
                    // publication pending; its lease runs out and it is sent
                    // again.
                    let pass = tokio::select! {
                        () = provider_stop.stopped() => break Ok(()),
                        pass = pass => pass,
                    };
                    match pass {
                        Ok(()) => backoff.succeeded(),
                        Err(error)
                            if error.storage_failure() == crate::storage::Failure::Unusable =>
                        {
                            break Err(RuntimeError::Platform(format!(
                                "the Auth database is unusable: {error}"
                            )));
                        }
                        Err(error) => {
                            let delay = backoff.failed();
                            retrying("Auth event publication", &error, delay);
                            tokio::select! {
                                () = provider_stop.stopped() => break Ok(()),
                                () = tokio::time::sleep(delay) => {}
                            }
                        }
                    }
                }
            });
            let result = tokio::select! {
                result = Box::pin(provider.run()) =>
                    result.map_err(|error| RuntimeError::Platform(error.to_string())),
                result = publications => result,
                result = announced => result,
            };
            // Cancelling intake is not logical shutdown: retained callbacks and
            // publishers may still hold this separate Platform RPC connection.
            // End and join its recovery workers before the host stops NATS.
            let shutdown = owner
                .shutdown_native_runtime()
                .await
                .map_err(|error| RuntimeError::Platform(error.to_string()));
            result.and(shutdown)
        });
        let first = tokio::select! {
            ()=task_stop.stopped()=>Ok(()),
            result=tasks.join_next()=>match result {
                Some(Ok(Err(error)))=>Err(error),
                Some(Err(error))=>Err(RuntimeError::Platform(format!("Auth host task failed: {error}"))),
                Some(Ok(Ok(()))) if task_stop.is_stopped()=>Ok(()),
                _=>Err(RuntimeError::Platform("Auth host task stopped unexpectedly".into())),
            }
        };
        task_stop.stop();
        cancel.cancel();
        let drained = tokio::time::timeout(Duration::from_secs(12), async {
            while let Some(result) = tasks.join_next().await {
                result.map_err(|error| RuntimeError::Platform(error.to_string()))??;
            }
            Ok::<(), RuntimeError>(())
        })
        .await;
        first?;
        drained
            .map_err(|_| RuntimeError::Platform("Auth host shutdown deadline exceeded".into()))?
    }));
    Ok(SubsystemHandle {
        name: SubsystemName::Platform,
        stop,
        join,
        serving: Some(served),
    })
}

/// Logs a failed pass of Auth background `work` that runs again after `delay`:
/// a warning for a failure that can pass, an error for one that recurs until
/// someone fixes its cause.
fn retrying(work: &str, error: &auth::AuthError, delay: Duration) {
    let retry_in_ms = delay.as_millis();
    if error.storage_failure() == crate::storage::Failure::Transient {
        tracing::warn!(work, %error, retry_in_ms, "Auth work failed; it will run again");
    } else {
        tracing::error!(work, %error, retry_in_ms, "Auth work failed; it will run again");
    }
}

pub(crate) fn callout_keys(config: &RuntimeConfig) -> Result<CalloutKeys, RuntimeError> {
    let callout = config
        .resolve_nats_auth_callout()
        .map_err(|error| RuntimeError::Platform(error.to_string()))?;
    let users = &config.secrets.nats.users;
    let jwt = |user: Option<&crate::NatsUser>, name| {
        user.map(|user| user.jwt.clone())
            .ok_or(crate::ConfigError::MissingSecret { name })
    };
    CalloutKeys::from_secrets(
        &callout,
        &jwt(users.auth.as_ref(), "nats.users.auth")?,
        &jwt(users.trellis.as_ref(), "nats.users.trellis")?,
    )
    .map_err(|error| RuntimeError::Platform(error.to_string()))
}

fn advertised_endpoints(
    config: &RuntimeConfig,
    resolved: &ResolvedRuntimeNatsConfig,
    nats_override: Option<&NatsEndpointOverride>,
) -> (Vec<String>, Vec<String>) {
    let native = || {
        config
            .client
            .as_ref()
            .and_then(|value| value.nats_servers.clone())
            .unwrap_or_else(|| resolved.server_urls())
    };
    let websocket = || match config.same_origin_websocket_url() {
        Some(url) => vec![url],
        None => config
            .client
            .as_ref()
            .and_then(|value| value.ws_nats_servers.clone())
            .unwrap_or_default(),
    };
    match nats_override {
        Some(value) => (
            value.advertised_native.clone().unwrap_or_else(native),
            value.advertised_websocket.clone().unwrap_or_else(websocket),
        ),
        None => (native(), websocket()),
    }
}

/// Initialize the Revision 7 administrator and explicitly register the bundled
/// Console as an ordinary public browser client. Existing databases are retained.
///
/// # Errors
/// Returns an error for unavailable custody, migrations, existing administrator
/// initialization, invalid credentials, or normal client-registration rejection.
pub async fn seed_admin_credentials(
    config: &RuntimeConfig,
    username: &str,
    password: &str,
) -> Result<String, RuntimeError> {
    initialize_admin_credentials(config, username, Some(password))
        .await
        .map(|result| result.0)
}

/// Initialize the first administrator using an optional password. Without a
/// password, returns a one-time setup URL on the isolated OAuth origin.
///
/// # Errors
/// Refuses an already initialized installation, invalid credentials, missing
/// custody, or failed atomic account/client initialization.
pub async fn initialize_admin_credentials(
    config: &RuntimeConfig,
    username: &str,
    password: Option<&str>,
) -> Result<(String, Option<String>), RuntimeError> {
    let (config, username, password) = (
        config.clone(),
        username.to_owned(),
        password.map(str::to_owned),
    );
    auth::blocking(move || initialize_admin_credentials_in(&config, &username, password.as_deref()))
        .await
}

fn initialize_admin_credentials_in(
    config: &RuntimeConfig,
    username: &str,
    password: Option<&str>,
) -> Result<(String, Option<String>), RuntimeError> {
    let console_origin = config
        .resolve_console_origin()
        .map_err(|error| RuntimeError::Platform(error.to_string()))?;
    let crate::StorageBackend::Sqlite(storage) = config
        .platform_storage_backend()
        .map_err(|error| RuntimeError::Platform(error.to_string()))?;
    let store = crate::storage::SqliteStore::new(SubsystemName::Platform, storage);
    store
        .migrate()
        .map_err(|error| RuntimeError::Platform(error.to_string()))?;
    let keys = callout_keys(config)?;
    let auth = Arc::new(SqliteAuthorizationStore::open(
        &store,
        config,
        keys.target_account(),
    )?);
    let now = crate::clock::unix_now();
    auth.initialize_issuer(now)
        .map_err(|error| RuntimeError::Platform(error.to_string()))?;
    let storage = auth::OAuthStorage::open_from_config(auth.clone(), config)?;
    let initialized: bool = auth
        .has_administrator()
        .map_err(|error| RuntimeError::Platform(error.to_string()))?;
    if initialized {
        return Err(RuntimeError::Platform(
            "administrator is already initialized; use explicit reset recovery".into(),
        ));
    }
    if let Some(password) = password {
        auth.seed_administrator_and_console(&console_origin, username, password, now)
            .map(|principal| (principal, None))
            .map_err(|error| RuntimeError::Platform(error.to_string()))
    } else {
        storage
            .initialize_local_administrator(&console_origin, username, None, now)
            .map_err(|error| RuntimeError::Platform(error.to_string()))
    }
}

/// The platform database of the installation `config` names, with the
/// JetStream identity it is bound to, read without writing anything.
fn platform_store(
    config: &RuntimeConfig,
) -> Result<(crate::storage::SqliteStore, String), RuntimeError> {
    let crate::StorageBackend::Sqlite(storage) = config
        .platform_storage_backend()
        .map_err(|error| RuntimeError::Platform(error.to_string()))?;
    let store = crate::storage::SqliteStore::new(SubsystemName::Platform, storage);
    if !store.path().exists() {
        return Err(RuntimeError::Platform(format!(
            "{} has no platform database; start the installation once first",
            store.path().display()
        )));
    }
    let identity = store
        .open_read_only()
        .map_err(|error| RuntimeError::Platform(error.to_string()))?
        .query_row(
            "SELECT jetstream_id FROM trellis_platform_store_marker WHERE id=1",
            [],
            |row| row.get::<_, String>(0),
        )
        .map_err(|error| {
            RuntimeError::Platform(format!("read the platform store marker: {error}"))
        })?;
    Ok((store, identity))
}

/// The Auth storage of the installation `config` names in `store`, opened
/// as the server opens it, without running it, or in `copy`, a snapshot of
/// `store`. An import migrates the database it works on first, as a start
/// would; an export only reads it, so it reads one an earlier release made.
fn open_installation(
    config: &RuntimeConfig,
    store: &crate::storage::SqliteStore,
    copy: Option<&crate::storage::SqliteStore>,
    migrate: bool,
) -> Result<auth::OAuthStorage, RuntimeError> {
    if migrate {
        copy.unwrap_or(store)
            .migrate()
            .map_err(|error| RuntimeError::Platform(error.to_string()))?;
    }
    let keys = callout_keys(config)?;
    let auth = Arc::new(match copy {
        Some(copy) => {
            SqliteAuthorizationStore::open_copy(copy, store, config, keys.target_account())?
        }
        None => SqliteAuthorizationStore::open(store, config, keys.target_account())?,
    });
    auth::OAuthStorage::open_from_config(auth, config)
}

/// Connects to the NATS of the installation `config` names and confirms it
/// holds that installation's JetStream, bound to the platform database whose
/// JetStream identity is `identity`, as `trellis-server backup` and a start
/// confirm it. `otherwise` says what going on would do.
async fn installation_broker(
    config: &RuntimeConfig,
    identity: &str,
    otherwise: &str,
) -> Result<async_nats::Client, RuntimeError> {
    let nats = crate::backup::connect(config)
        .await
        .map_err(|error| RuntimeError::Platform(error.to_string()))?;
    crate::backup::confirm_broker(
        config,
        &async_nats::jetstream::new(nats.clone()),
        Some(identity),
        otherwise,
    )
    .await
    .map_err(|error| RuntimeError::BrokerIdentity(error.to_string()))?;
    Ok(nats)
}

/// Write the configuration of the installation `config` names into `out` as
/// the content of an installation export: its users, roles, grants, sign-in
/// policy and providers, apps and their consent, Portal themes, package
/// registries, and every service and device deployment as a service bundle.
/// Secrets are opened with this installation's storage key. The server may
/// run; its NATS must. Returns the export's report.
///
/// # Errors
/// Returns an error when the installation can't be opened, has no
/// administrator yet, or its database or NATS fails.
pub async fn export_installation(
    config: &RuntimeConfig,
    out: &mut dyn std::io::Write,
) -> Result<serde_json::Value, RuntimeError> {
    let (storage, identity) = {
        let config = config.clone();
        auth::blocking(move || {
            let (store, identity) = platform_store(&config)?;
            Ok::<_, RuntimeError>((open_installation(&config, &store, None, false)?, identity))
        })
        .await?
    };
    let nats = installation_broker(
        config,
        &identity,
        "the export would carry another installation's data",
    )
    .await?;
    let scratch = scratch_directory(&storage.authority.custody_directory)?;
    auth::export_installation(&storage, &nats, scratch.path(), out)
        .await
        .map_err(|error| RuntimeError::Platform(error.to_string()))
}

/// Import the installation export content `input` into the installation
/// `config` names, which must be stopped while its NATS runs. Records that
/// existing data is in the way of are skipped and reported, and the rest is
/// imported. With `check`, nothing changes and the report says what the
/// import would do. A deployment's data replaces what NATS already holds
/// under the deployment's names only with `replace_existing`.
///
/// # Errors
/// Returns an error when the content is damaged or of a format this build
/// does not read, or the installation's database or NATS fails.
pub async fn import_installation(
    config: &RuntimeConfig,
    input: &mut (dyn std::io::Read + Send),
    check: bool,
    replace_existing: bool,
) -> Result<serde_json::Value, RuntimeError> {
    // Nothing changes, the database's migration included, until the broker
    // is known to be this installation's.
    let (store, identity) = {
        let config = config.clone();
        auth::blocking(move || platform_store(&config)).await?
    };
    let nats = installation_broker(
        config,
        &identity,
        "the import would load data into another installation's broker",
    )
    .await?;
    let scratch = scratch_directory(store.path())?;
    // A preview works on a copy of the database, migrated as the import
    // would migrate it, so it changes nothing here, schema included.
    let storage = {
        let (config, folder) = (config.clone(), scratch.path().to_owned());
        auth::blocking(move || {
            let copy = check
                .then(|| {
                    store.snapshot_into(
                        &folder.join("platform.sqlite"),
                        crate::storage::SNAPSHOT_PAGES_PER_STEP,
                        crate::storage::SNAPSHOT_STALL_LIMIT,
                    )
                })
                .transpose()
                .map_err(|error| RuntimeError::Platform(error.to_string()))?;
            open_installation(&config, &store, copy.as_ref(), true)
        })
        .await?
    };
    auth::import_installation(
        &storage,
        &nats,
        scratch.path(),
        input,
        check,
        replace_existing,
    )
    .await
    .map_err(|error| RuntimeError::Platform(error.to_string()))
}

/// A directory of this run's own beside `beside`, the platform database or
/// what it keeps next to it, for the encrypted spools of the bundles a run
/// reads and writes and a preview's copy of the database. Each export or
/// import makes a new one, so runs that overlap never share or remove each
/// other's files, and it goes when the run ends.
fn scratch_directory(beside: &std::path::Path) -> Result<tempfile::TempDir, RuntimeError> {
    crate::storage::working_folder_beside(beside, ".installation-").map_err(|error| {
        RuntimeError::Platform(format!(
            "cannot make a working folder beside {}: {error}",
            beside.display()
        ))
    })
}

/// Bucket recording which installation, and which of its platform databases,
/// a JetStream belongs to.
const IDENTITY_BUCKET: &str = "TRELLIS_PLATFORM_IDENTITY";
/// The installation's instance ID.
const INSTALLATION_KEY: &str = "installation";
/// The platform database's JetStream identity.
const STORE_KEY: &str = "store";

/// Reads the broker's identity record: the bucket when it exists, with the
/// installation ID and the platform database's JetStream identity it holds.
/// Opening an existing bucket and reading its keys only reads.
///
/// # Errors
///
/// Returns [`RuntimeError::BrokerIdentity`] when the record can't be read.
pub(crate) async fn read_broker_identity(
    jetstream: &async_nats::jetstream::Context,
) -> Result<
    (
        Option<async_nats::jetstream::kv::Store>,
        Option<String>,
        Option<String>,
    ),
    RuntimeError,
> {
    use async_nats::jetstream::{context::GetStreamErrorKind, ErrorCode};
    let failed = |error: &dyn std::fmt::Display| {
        RuntimeError::BrokerIdentity(format!("cannot read its identity record: {error}"))
    };
    let marker = match jetstream.get_stream(format!("KV_{IDENTITY_BUCKET}")).await {
        Ok(_) => jetstream
            .get_key_value(IDENTITY_BUCKET)
            .await
            .map_err(|error| failed(&error))?,
        Err(error)
            if matches!(
                error.kind(),
                GetStreamErrorKind::JetStream(error)
                    if error.error_code() == ErrorCode::STREAM_NOT_FOUND
            ) =>
        {
            return Ok((None, None, None))
        }
        Err(error) => return Err(failed(&error)),
    };
    let mut recorded = [None, None];
    for (key, value) in [INSTALLATION_KEY, STORE_KEY].into_iter().zip(&mut recorded) {
        *value = marker
            .get(key)
            .await
            .map_err(|error| failed(&error))?
            .map(|value| String::from_utf8_lossy(&value).into_owned());
    }
    let [installation, store] = recorded;
    Ok((Some(marker), installation, store))
}

/// Read-only pre-flight check of built-in participant upgrade compatibility
/// before any live subsystem database is migrated or modified.
///
/// Uses a fast read-only query when no SQL migrations are pending and all
/// installed built-ins match this binary. Only when migrations are pending or
/// a built-in changed does it snapshot and rehearse in a temporary directory.
pub(crate) async fn preflight_builtin_upgrades(
    config: &RuntimeConfig,
    mode: crate::RuntimeMode,
    stores: &crate::storage::RuntimeStores,
    stopping: &StopHandle,
) -> Result<(), RuntimeError> {
    if !mode.subsystems().contains(&SubsystemName::Platform) {
        return Ok(());
    }
    let Ok(platform) = stores.platform().cloned() else {
        return Ok(());
    };
    if !platform.exists() {
        return Ok(());
    }
    let keys = callout_keys(config)?;
    let account = keys.target_account().to_owned();
    let mut builtins = Vec::new();
    for role in LiveProviderRole::roles_for_mode(mode) {
        let (participant, evidence) = builtin_live_provider::builtin_build(role)?;
        let seed = live_provider::load_live_provider_seed(config, role)?;
        builtins.push((participant, evidence, seed));
    }

    enum PreflightError {
        Store(crate::storage::StoreError),
        Auth(auth::AuthError),
        Runtime(RuntimeError),
    }

    impl std::fmt::Display for PreflightError {
        fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            match self {
                Self::Store(error) => error.fmt(formatter),
                Self::Auth(error) => error.fmt(formatter),
                Self::Runtime(error) => error.fmt(formatter),
            }
        }
    }

    impl crate::storage::ClassifiedFailure for PreflightError {
        fn storage_failure(&self) -> trellis_runtime_support::Failure {
            match self {
                Self::Store(error) => error.storage_failure(),
                Self::Auth(error) => error.storage_failure(),
                Self::Runtime(_) => trellis_runtime_support::Failure::Permanent,
            }
        }
    }

    let installed = stores.installed_release();
    until_stored(stopping, "Startup compatibility check", || {
        let (platform, config, account, builtins, installed) = (
            platform.clone(),
            config.clone(),
            account.clone(),
            builtins.clone(),
            installed.clone(),
        );
        async move {
            crate::blocking::spawn(move || -> Result<(), PreflightError> {
                if let Some((migration, reason)) = platform
                    .incompatible_migration()
                    .map_err(PreflightError::Store)?
                {
                    return Err(PreflightError::Store(
                        crate::storage::StoreError::IncompatibleSchema {
                            subsystem: "platform",
                            migration,
                            reason,
                            release: env!("CARGO_PKG_VERSION"),
                            installed,
                        },
                    ));
                }
                let pending = platform
                    .has_pending_migrations()
                    .map_err(PreflightError::Store)?;
                let now = crate::clock::unix_now();
                if !pending {
                    let read_only = platform.open_read_only().map_err(PreflightError::Store)?;
                    if !SqliteAuthorizationStore::builtins_need_upgrade(&read_only, &builtins, now)
                        .map_err(PreflightError::Auth)?
                    {
                        return Ok(());
                    }
                }
                let (_directory, copy) = platform
                    .snapshot_and_migrate(installed)
                    .map_err(PreflightError::Store)?;
                let initialized: bool = copy
                    .open()
                    .map_err(PreflightError::Store)?
                    .query_row(
                        "SELECT EXISTS(SELECT 1 FROM auth_bootstrap_administrator WHERE singleton=1)",
                        [],
                        |row| row.get(0),
                    )
                    .map_err(|error| PreflightError::Auth(error.into()))?;
                if !initialized {
                    return Ok(());
                }
                let store = SqliteAuthorizationStore::open_copy(
                    &copy,
                    &platform,
                    &config,
                    &account,
                )
                .map_err(PreflightError::Runtime)?;
                store
                    .check_builtin_upgrades(builtins, now)
                    .map_err(PreflightError::Auth)?;
                Ok(())
            })
            .await
            .map_err(|error| PreflightError::Runtime(RuntimeError::Platform(error.to_string())))?
        }
    })
    .await
}

/// Confirms read-only that `client`'s JetStream belongs to this installation
/// before the runtime creates or changes anything there: no lease, stream or
/// bucket is touched on a broker that fails this.
///
/// The broker records the installation's instance ID and the JetStream
/// identity of the platform database bound to it. A role running the platform
/// compares both without mutating the database or broker; binding happens once
/// `OwnerGroup::Platform` holds its lease in [`bind_broker`]. A role apart
/// from the platform has no platform database, so it reads the record without
/// writing and compares the instance ID; it waits while the broker has none,
/// until a platform of its installation binds it. Returns `false` when
/// `stopping` ends that wait.
///
/// Resource evidence in the platform database must never be reused against
/// another JetStream, nor this installation's work run on another's broker.
pub(crate) async fn confirm_broker(
    config: &RuntimeConfig,
    stores: &crate::storage::RuntimeStores,
    client: &async_nats::Client,
    stopping: impl Fn() -> bool,
) -> Result<bool, RuntimeError> {
    let refuse = RuntimeError::BrokerIdentity;
    let installation = config
        .auth
        .as_ref()
        .and_then(|auth| auth.instance_id.clone())
        .ok_or_else(|| {
            refuse("auth.instance_id is needed to confirm the broker is this installation's".into())
        })?;
    let jetstream = async_nats::jetstream::new(client.clone());
    let read = || read_broker_identity(&jetstream);
    let other_installation = |bound: &str| {
        refuse(format!(
            "its JetStream belongs to installation {bound}, not this installation \
            {installation}; check [nats] servers and the Trellis NATS user"
        ))
    };

    let Ok(platform) = stores.platform().cloned() else {
        let mut waiting = false;
        loop {
            match read().await?.1 {
                Some(bound) if bound == installation => return Ok(true),
                Some(bound) => return Err(other_installation(&bound)),
                None if stopping() => return Ok(false),
                None => {}
            }
            if !waiting {
                tracing::warn!(
                    %installation,
                    "the NATS broker is not bound to an installation yet; waiting for this \
                    installation's platform to bind it before using it"
                );
                waiting = true;
            }
            tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        }
    };
    let (_marker, bound_installation, store) = read().await?;
    if let Some(other) = &bound_installation {
        if *other != installation {
            return Err(other_installation(other));
        }
    }
    let marker_row = if platform.exists() {
        let marked = platform.clone();
        crate::blocking::spawn(move || -> Result<Option<(String, bool)>, RuntimeError> {
            use rusqlite::OptionalExtension as _;
            let connection = marked.open_read_only().map_err(|error| {
                RuntimeError::Platform(format!("open the platform database: {error}"))
            })?;
            let has_marker: bool = connection
                .query_row(
                    "SELECT EXISTS (SELECT 1 FROM sqlite_master \
                    WHERE type = 'table' AND name = 'trellis_platform_store_marker')",
                    [],
                    |row| row.get(0),
                )
                .map_err(|error| {
                    RuntimeError::Platform(format!("read the platform store marker: {error}"))
                })?;
            if !has_marker {
                return Ok(None);
            }
            connection
                .query_row(
                    "SELECT jetstream_id,jetstream_bound FROM trellis_platform_store_marker \
                    WHERE id=1",
                    [],
                    |row| Ok((row.get::<_, String>(0)?, row.get::<_, bool>(1)?)),
                )
                .optional()
                .map_err(|error| {
                    RuntimeError::Platform(format!("read the platform store marker: {error}"))
                })
        })
        .await
        .map_err(|error| RuntimeError::Platform(error.to_string()))??
    } else {
        None
    };
    match (marker_row, &store) {
        (Some((identity, _)), Some(store)) if *store != identity => {
            return Err(refuse(
                "its JetStream is bound to a different platform database; restore the \
                matching database or JetStream store"
                    .into(),
            ));
        }
        (Some((_, true)), None) => {
            return Err(refuse(
                "the platform database was bound to a JetStream this broker has no record of; \
                restore the matching JetStream store"
                    .into(),
            ));
        }
        (None, Some(_)) => {
            return Err(refuse(
                "its JetStream is bound to a different platform database; restore the \
                matching database or JetStream store"
                    .into(),
            ));
        }
        _ => {}
    }
    Ok(true)
}

/// Binds an unclaimed JetStream broker to the migrated platform database while
/// holding the platform owner lease.
pub(crate) async fn bind_broker(
    config: &RuntimeConfig,
    stores: &crate::storage::RuntimeStores,
    client: &async_nats::Client,
) -> Result<(), RuntimeError> {
    use async_nats::jetstream::kv;
    let Ok(platform) = stores.platform().cloned() else {
        return Ok(());
    };
    let refuse = RuntimeError::BrokerIdentity;
    let failed = |error: &dyn std::fmt::Display| {
        RuntimeError::BrokerIdentity(format!("cannot read its identity record: {error}"))
    };
    let installation = config
        .auth
        .as_ref()
        .and_then(|auth| auth.instance_id.clone())
        .ok_or_else(|| {
            refuse("auth.instance_id is needed to confirm the broker is this installation's".into())
        })?;
    let jetstream = async_nats::jetstream::new(client.clone());
    let other_installation = |bound: &str| {
        refuse(format!(
            "its JetStream belongs to installation {bound}, not this installation \
            {installation}; check [nats] servers and the Trellis NATS user"
        ))
    };
    let marked = platform.clone();
    let (identity, bound) = crate::blocking::spawn(move || {
        marked
            .open()?
            .query_row(
                "SELECT jetstream_id,jetstream_bound FROM trellis_platform_store_marker WHERE id=1",
                [],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, bool>(1)?)),
            )
            .map_err(|error| {
                RuntimeError::Platform(format!("read the platform store marker: {error}"))
            })
    })
    .await
    .map_err(|error| RuntimeError::Platform(error.to_string()))??;
    let (marker, bound_installation, store) = read_broker_identity(&jetstream).await?;
    match (&bound_installation, &store) {
        (Some(other), _) if *other != installation => return Err(other_installation(other)),
        (_, Some(store)) if *store != identity => {
            return Err(refuse(
                "its JetStream is bound to a different platform database; restore the \
                matching database or JetStream store"
                    .into(),
            ))
        }
        (_, None) if bound => {
            return Err(refuse(
                "the platform database was bound to a JetStream this broker has no record of; \
                restore the matching JetStream store"
                    .into(),
            ))
        }
        _ => {}
    }
    let replicas = config.jetstream_replicas();
    if let Some(existing) = &marker {
        let status = existing.status().await.map_err(|error| failed(&error))?;
        if status.info.config.num_replicas != replicas {
            let mut stream_config = status.info.config.clone();
            stream_config.num_replicas = replicas;
            jetstream
                .update_stream(stream_config)
                .await
                .map_err(|error| failed(&error))?;
        }
    }
    if bound && bound_installation.is_some() && store.is_some() {
        return Ok(());
    }
    let marker = match marker {
        Some(marker) => marker,
        None => jetstream
            .create_key_value(kv::Config {
                bucket: IDENTITY_BUCKET.into(),
                storage: async_nats::jetstream::stream::StorageType::File,
                num_replicas: replicas,
                ..Default::default()
            })
            .await
            .map_err(|error| failed(&error))?,
    };
    for (key, value, recorded) in [
        (INSTALLATION_KEY, &installation, &bound_installation),
        (STORE_KEY, &identity, &store),
    ] {
        if recorded.is_some() {
            continue;
        }
        match marker.create(key, value.clone().into()).await {
            Ok(_) => {}
            // Another runtime bound it first; the check below compares.
            Err(error) if error.kind() == kv::CreateErrorKind::AlreadyExists => {}
            Err(error) => return Err(failed(&error)),
        }
        if marker
            .get(key)
            .await
            .map_err(|error| failed(&error))?
            .as_deref()
            != Some(value.as_bytes())
        {
            return Err(refuse(
                "another runtime bound it to a different identity at the same time".into(),
            ));
        }
    }
    if !bound {
        crate::blocking::spawn(move || {
            match platform.open()?.execute(
                "UPDATE trellis_platform_store_marker SET jetstream_bound=1 \
                WHERE id=1 AND jetstream_id=?1",
                [&identity],
            ) {
                Ok(1) => Ok(()),
                Ok(_) => Err(RuntimeError::Platform(
                    "the platform store marker changed while binding the broker".into(),
                )),
                Err(error) => Err(RuntimeError::Platform(format!(
                    "record the broker binding in the platform database: {error}"
                ))),
            }
        })
        .await
        .map_err(|error| RuntimeError::Platform(error.to_string()))??;
    }
    Ok(())
}

/// Purge terminal (`completed`, `failed`, `cancelled`) operation records older
/// than `retention_seconds` from every `KV_trellis_operations_<deployment>`
/// bucket without ever setting bucket-wide `max_age` or touching `pending` /
/// `running` operations.
pub(crate) async fn prune_terminal_operations(
    nats: &async_nats::Client,
    now_unix: i64,
    retention_seconds: u64,
) -> usize {
    use futures_util::TryStreamExt as _;

    const MAX_PURGES_PER_BUCKET_PASS: usize = 500;
    let cutoff = now_unix.saturating_sub(i64::try_from(retention_seconds).unwrap_or(i64::MAX));
    let jetstream = async_nats::jetstream::new(nats.clone());
    let mut stream_names = jetstream.stream_names();
    let mut buckets = Vec::new();
    while let Ok(Some(name)) = stream_names.try_next().await {
        if let Some(bucket) = name.strip_prefix("KV_") {
            if bucket.starts_with("trellis_operations_") {
                buckets.push(bucket.to_owned());
            }
        }
    }
    let mut purged = 0usize;
    for bucket in buckets {
        let Ok(store) = jetstream.get_key_value(&bucket).await else {
            continue;
        };
        let Ok(mut keys) = store.keys().await else {
            continue;
        };
        let mut bucket_purged = 0usize;
        while bucket_purged < MAX_PURGES_PER_BUCKET_PASS {
            let Ok(Some(key)) = keys.try_next().await else {
                break;
            };
            let Ok(Some(entry)) = store.entry(&key).await else {
                continue;
            };
            if entry.operation != async_nats::jetstream::kv::Operation::Put {
                continue;
            }
            let Ok(record) =
                trellis_protocol::operation_record::decode_operation_record(&entry.value)
            else {
                continue;
            };
            if !record.snapshot.state.is_terminal() {
                continue;
            }
            let finished_unix = record
                .snapshot
                .completed_at
                .as_deref()
                .or(record.snapshot.updated_at.as_deref())
                .and_then(|ts| {
                    time::OffsetDateTime::parse(ts, &time::format_description::well_known::Rfc3339)
                        .ok()
                        .map(|dt| dt.unix_timestamp())
                })
                .unwrap_or_else(|| entry.created.unix_timestamp());
            if finished_unix <= cutoff && store.purge(&key).await.is_ok() {
                purged += 1;
                bucket_purged += 1;
            }
        }
    }
    purged
}
