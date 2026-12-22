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
use auth::PostgresAuthorizationStore;
use auth_callout::{AuthCallout, CalloutKeys};
use futures_util::StreamExt as _;

/// Bounded work batches per wake before a worker yields to the next signal.
const EFFECT_DRAIN_TURNS: usize = 64;

pub(crate) async fn start(context: &RuntimeContext) -> Result<SubsystemHandle, RuntimeError> {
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
    let store = Arc::new(
        PostgresAuthorizationStore::open(
            context.pool.clone(),
            &context.config,
            keys.target_account(),
        )
        .await?,
    );
    store.attach_control_nats(context.trellis_nats.clone());
    until_stored(context.stopping(), "Auth startup", || store.writable()).await?;
    let console_origin = context
        .config
        .resolve_console_origin()
        .map_err(|error| RuntimeError::Platform(error.to_string()))?;
    let keep_admin = !context.take_reset_admin();
    let (engine, account_url) = until_stored(context.stopping(), "Auth startup", || {
        let store = store.clone();
        let console_origin = console_origin.clone();
        let cfg = context.config.clone();
        async move {
            let now = crate::clock::unix_now();
            store.initialize_issuer(now).await?;
            let storage = auth::OAuthStorage::open_from_config(store.clone(), &cfg)
                .await
                .map_err(|error| auth::AuthError::Invalid(error.to_string()))?;
            let account_url = if !store.has_administrator().await? {
                storage
                    .initialize_local_administrator(&console_origin, "admin", None, now)
                    .await?
                    .1
            } else {
                storage.reset_local_administrator(now, keep_admin).await?
            };
            auth::tenants::ensure_workspace_tenant_accounts(&storage).await?;
            let engine = auth::OAuthEngine::new(storage).await?;
            Ok::<_, auth::AuthError>((Arc::new(engine), account_url))
        }
    })
    .await?;
    let (material, revocations) = crate::ownership::with_bootstrap_lease(
        &context.leases,
        "bootstrap.broker_reconcile",
        context.stopping(),
        || async {
            let storage = engine.server.store().clone();
            let default_quotas = auth::tenants::default_tenant_quotas(&storage.authority)
                .await
                .map_err(|e| RuntimeError::Platform(e.to_string()))?;
            let workspace_tenants = auth::tenants::list_workspace_tenant_accounts(&storage)
                .await
                .map_err(|e| RuntimeError::Platform(e.to_string()))?;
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
            open_auth_registries(
                context.trellis_nats.clone(),
                context.config.jetstream_replicas(),
            ).await
        },
    )
    .await?
    .ok_or_else(|| RuntimeError::Startup("stopped during Auth bootstrap lease".into()))?;
    if let Some(url) = account_url {
        println!("{}", serde_json::json!({"adminAccountUrl":url}));
    }
    let (native, websocket) =
        advertised_endpoints(&context.config, &nats, context.nats_override.as_ref());
    let advertised: Vec<String> = native.into_iter().chain(websocket).collect();
    let generated_tls =
        crate::tls::serves_generated_certificate(&context.config, context.config.http_transport());
    engine.serve_generated_tls(generated_tls);
    engine.serve_operational(context.trellis_nats.clone());
    let router = auth::oauth::http::router(engine.clone(), advertised);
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
        async move {
            checking
                .check_builtin_upgrades(builtins, crate::clock::unix_now())
                .await
        }
    })
    .await?;
    let provider_seed = live_provider::load_live_provider_seed(
        &context.config,
        live_provider::LiveProviderRole::Platform,
    )?;
    let platform = until_stored(context.stopping(), "Auth startup", || {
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
            None,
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
    let webhooks = Box::pin(webhooks::Webhooks::open(
        engine.server.store().clone(),
        context.pool.clone(),
        auth::postgres::DEFAULT_TENANT_ID.to_owned(),
        context.trellis_nats.clone(),
        published,
        &context.config,
        Arc::clone(&context.shortages),
    ))
    .await?;
    let tenant_cells = crate::tenant_cells::TenantCells::new(
        store.clone(),
        engine.server.store().clone(),
        Arc::downgrade(&engine),
        platform.deployment_id,
        context.started_at,
        context.config.clone(),
        nats.clone(),
        system.clone(),
        callout.registry().clone(),
        Arc::clone(&context.shortages),
        context.leases.clone(),
        context.mode,
    );
    engine.set_tenant_cells(Arc::new(tenant_cells.clone()));
    if let Ok(mut guard) = context.tenant_cells.write() {
        *guard = Some(tenant_cells.clone());
    }
    if let Err(error) = tenant_cells.reconcile().await {
        tracing::warn!(%error, "initial workspace tenant runtime reconciliation failed");
    }
    // Sign-in, the Console, and webhook intake share the single root Trellis listener.
    let combined = router
        .merge(auth::http_dispatch::router(
            store.clone(),
            context.trellis_nats.clone(),
            material.clone(),
            tenant_cells.clone(),
            context.config.public_origin(),
        )?)
        .merge(console::router(&context.config)?)
        .merge(webhooks.router(tenant_cells.clone()));
    context.register_http_router(combined)?;
    let stop = StopHandle::new();
    let task_stop = stop.clone();
    // The platform serves once its service runtime does: until then nothing
    // answers its APIs, and State has no bucket on a new broker.
    let (serving, served) = tokio::sync::oneshot::channel();
    let provider_store = store.clone();
    let outgoing_material = material.clone();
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
        let webhook_changes = store.subscribe_webhook_signal();
        let webhook_runtime = webhooks.clone();
        tasks.spawn(async move { webhook_runtime.run(webhook_changes, webhook_stop).await });
        let control_stop = task_stop.clone();
        let control_store = store.clone();
        let control_nats = provider_operational.clone();
        tasks.spawn(async move {
            let subject = format!("{}.*", auth::postgres::CONTROL_SUBJECT_PREFIX);
            let mut sub = match control_nats.subscribe(subject).await {
                Ok(sub) => sub,
                Err(error) => {
                    tracing::warn!(%error, "could not subscribe to cross-replica control bus; relying on 30s sweep");
                    let mut sweep = tokio::time::interval(Duration::from_secs(30));
                    loop {
                        tokio::select! {
                            () = control_stop.stopped() => return Ok(()),
                            _ = sweep.tick() => {
                                let _ = control_store.refresh_client_origins().await;
                                control_store.invalidate_cached_issuer();
                            }
                        }
                    }
                }
            };
            let mut sweep = tokio::time::interval(Duration::from_secs(30));
            sweep.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    () = control_stop.stopped() => return Ok(()),
                    _ = sweep.tick() => {
                        let _ = control_store.refresh_client_origins().await;
                        control_store.invalidate_cached_issuer();
                    }
                    msg = sub.next() => {
                        let Some(msg) = msg else { return Ok(()); };
                        if let Some(kind) = msg.subject.rsplit('.').next() {
                            control_store.handle_remote_control(kind).await;
                        }
                    }
                }
            }
        });
        let tenant_sync_stop = task_stop.clone();
        let mut tenant_changes = store.subscribe_tenant_signal();
        tasks.spawn(async move {
            let mut sweep = tokio::time::interval(Duration::from_secs(30));
            sweep.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    () = tenant_sync_stop.stopped() => {
                        tenant_cells_runner.stop_all();
                        return Ok(());
                    }
                    _ = sweep.tick() => {}
                    changed = tenant_changes.changed() => {
                        if changed.is_err() {
                            tenant_cells_runner.stop_all();
                            return Ok(());
                        }
                    }
                }
                if let Err(error) = tenant_cells_runner.reconcile().await {
                    tracing::warn!(%error, "workspace tenant runtime reconciliation failed");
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
            let mut queued = store.subscribe_work_signal();
            let mut interval = tokio::time::interval(Duration::from_secs(1));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            // Offline instances are retired, and long-ended ones cleaned up,
            // every five minutes, but not in the first minutes after Auth
            // starts, while processes that were connected reconnect.
            let quiet_until = crate::clock::unix_now() + auth::STARTUP_QUIET_SECONDS;
            let mut next_retirement = 0;
            let mut next_expiry = 0;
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
                                engine.tenant_cells().map(Arc::as_ref),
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
                    let cleaned = engine.server.store().clone();
                    let retire = now >= next_retirement;
                    if now >= next_expiry {
                        store.prune_expired_artifacts(now).await?;
                        store.flush_http_usage().await?;
                        let removed = cleaned
                            .cleanup_expired(now)
                            .await
                            .map_err(|error| auth::AuthError::Invalid(error.to_string()))?;
                        // Expiry is enforced on use. Drain backlogs on the next
                        // tick, but avoid probing idle families every second.
                        next_expiry = now + if removed >= 128 { 1 } else { 60 };
                    }
                    if retire {
                        let retired = store.retire_offline_instances(now, quiet_until).await?;
                        let deleted = store.clean_ended_instances(now).await?;
                        if retired + deleted > 0 {
                            tracing::info!(retired, deleted, "Retired offline instances");
                        }
                        let set_aside = store.prune_set_aside_effects(now).await?;
                        if set_aside > 0 {
                            tracing::info!(set_aside, "Removed expired set-aside Auth effects");
                        }
                        let retained_pruned = store
                            .prune_bounded_retention(now, audit_retention_seconds)
                            .await?;
                        if retained_pruned > 0 {
                            tracing::info!(
                                pruned = retained_pruned,
                                "Pruned expired Auth sessions, authorities, and idempotency rows"
                            );
                        }
                        if let Some(manifest) = auth::audit::archive_and_compact_batch(
                            &store,
                            now,
                            audit_retention_seconds,
                        )
                        .await?
                        {
                            tracing::info!(
                                archive_id = %manifest.archive_id,
                                rows = manifest.row_count,
                                "Archived and compacted expired security audit rows in PostgreSQL"
                            );
                        }
                    }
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
        let outgoing_nats = provider_operational.clone();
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
                            let Some(effect) = event_store
                                .claim_effects(1, crate::clock::unix_now(), 10, true)
                                .await?
                                .into_iter()
                                .next()
                            else {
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
                                // A pending pre-upgrade effect has no signature yet. Keep
                                // its action ID, predecessor fence, event ID and time.
                                // Restore checks the route against the stored descriptor.
                                let mut subject = text(&effect.payload, "subject")?;
                                if let Some(path) =
                                    subject.strip_prefix("events.v1.dHJlbGxpcy5hdXRoQHYx.")
                                {
                                    subject = format!("auth.v1.dHJlbGxpcy5hdXRoQHYx.{path}");
                                }
                                let event = trellis_rs::client::PreparedTrellisEvent::restore(
                                    subject,
                                    serde_json::to_vec(body)?.into(),
                                    text(&effect.payload, "descriptor")?,
                                    text(body, "eventId")?,
                                    text(body, "occurredAt")?,
                                )
                                .map_err(|error| auth::AuthError::Invalid(error.to_string()))?;
                                let target = match effect.tenant_id.as_str() {
                                    "default" | "system" => publisher.clone(),
                                    tid => tenant_cells
                                        .get(tid)
                                        .and_then(|cell| cell.publisher.borrow().clone())
                                        .ok_or(auth::AuthError::Unavailable)?,
                                };
                                target
                                    .publish_prepared(&event)
                                    .await
                                    .map_err(|error| auth::AuthError::Broker(error.to_string()))
                            }
                            .await;
                            let now = crate::clock::unix_now();
                            let settled = match result {
                                Ok(()) => event_store.complete_effect(&effect, now).await,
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
                                    event_store.retry_effect(&effect, now).await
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
                                    let reason = error.to_string();
                                    event_store.set_aside_effect(&effect, &reason, now).await?;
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
            let outgoing = auth::outgoing::run(
                event_store.clone(),
                outgoing_nats,
                owner.clone(),
                outgoing_material.clone(),
            );
            let result = tokio::select! {
                () = Box::pin(outgoing) => Ok(()),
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
    let console_origin = config
        .resolve_console_origin()
        .map_err(|error| RuntimeError::Platform(error.to_string()))?;
    let pool = crate::storage::connect(config)
        .await
        .map_err(|error| RuntimeError::Platform(error.to_string()))?;
    crate::storage::migrate_for_mode(&pool, crate::RuntimeMode::Platform)
        .await
        .map_err(|error| RuntimeError::Platform(error.to_string()))?;
    let keys = callout_keys(config)?;
    let auth =
        Arc::new(PostgresAuthorizationStore::open(pool, config, keys.target_account()).await?);
    let now = crate::clock::unix_now();
    auth.initialize_issuer(now)
        .await
        .map_err(|error| RuntimeError::Platform(error.to_string()))?;
    let storage = auth::OAuthStorage::open_from_config(auth.clone(), config).await?;
    if auth
        .has_administrator()
        .await
        .map_err(|error| RuntimeError::Platform(error.to_string()))?
    {
        return Err(RuntimeError::Platform(
            "administrator is already initialized; use explicit reset recovery".into(),
        ));
    }
    if let Some(password) = password {
        auth.seed_administrator_and_console(&console_origin, username, password, now)
            .await
            .map(|principal| (principal, None))
            .map_err(|error| RuntimeError::Platform(error.to_string()))
    } else {
        storage
            .initialize_local_administrator(&console_origin, username, None, now)
            .await
            .map_err(|error| RuntimeError::Platform(error.to_string()))
    }
}

/// Opens the PostgreSQL pool and reads `trellis_platform.installation.jetstream_id`.
async fn open_platform_pool(
    config: &RuntimeConfig,
    migrate: bool,
) -> Result<(sqlx::PgPool, String), RuntimeError> {
    let pool = crate::storage::connect(config)
        .await
        .map_err(|error| RuntimeError::Platform(error.to_string()))?;
    if migrate {
        crate::storage::migrate_for_mode(&pool, crate::RuntimeMode::Platform)
            .await
            .map_err(|error| RuntimeError::Platform(error.to_string()))?;
    }
    let identity: String =
        sqlx::query_scalar("SELECT jetstream_id FROM trellis_platform.installation WHERE id = 1")
            .fetch_one(&pool)
            .await
            .map_err(|error| {
                RuntimeError::Platform(format!(
                    "read installation jetstream_id (start the installation once first): {error}"
                ))
            })?;
    Ok((pool, identity))
}

async fn open_installation_storage(
    config: &RuntimeConfig,
    pool: sqlx::PgPool,
) -> Result<auth::OAuthStorage, RuntimeError> {
    let keys = callout_keys(config)?;
    let auth =
        Arc::new(PostgresAuthorizationStore::open(pool, config, keys.target_account()).await?);
    auth::OAuthStorage::open_from_config(auth, config).await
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
/// the content of an installation export across all tenants (#257).
pub async fn export_installation(
    config: &RuntimeConfig,
    out: &mut dyn std::io::Write,
) -> Result<serde_json::Value, RuntimeError> {
    let (pool, identity) = open_platform_pool(config, false).await?;
    let storage = open_installation_storage(config, pool).await?;
    let nats = installation_broker(
        config,
        &identity,
        "the export would carry another installation's data",
    )
    .await?;
    let scratch = tempfile::tempdir()
        .map_err(|error| RuntimeError::Platform(format!("create scratch directory: {error}")))?;
    auth::export_installation(&storage, &nats, scratch.path(), out)
        .await
        .map_err(|error| RuntimeError::Platform(error.to_string()))
}

/// Import the installation export content `input` into the installation
/// `config` names, which must be stopped while its NATS runs.
pub async fn import_installation(
    config: &RuntimeConfig,
    input: &mut (dyn std::io::Read + Send),
    check: bool,
    replace_existing: bool,
) -> Result<serde_json::Value, RuntimeError> {
    let (pool, identity) = open_platform_pool(config, !check).await?;
    let nats = installation_broker(
        config,
        &identity,
        "the import would load data into another installation's broker",
    )
    .await?;
    let storage = open_installation_storage(config, pool).await?;
    let scratch = tempfile::tempdir()
        .map_err(|error| RuntimeError::Platform(format!("create scratch directory: {error}")))?;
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
/// using a rolled-back transaction rehearsal.
pub(crate) async fn preflight_builtin_upgrades(
    config: &RuntimeConfig,
    mode: crate::RuntimeMode,
    pool: &sqlx::PgPool,
    _stopping: &StopHandle,
) -> Result<(), RuntimeError> {
    if !mode.subsystems().contains(&SubsystemName::Platform) {
        return Ok(());
    }
    let has_installation: bool = sqlx::query_scalar(
        "SELECT EXISTS ( \
            SELECT 1 FROM information_schema.tables \
            WHERE table_schema = 'trellis_platform' AND table_name = 'installation' \
        )",
    )
    .fetch_one(pool)
    .await
    .map_err(|error| RuntimeError::Platform(format!("inspect installation table: {error}")))?;
    if !has_installation {
        return Ok(());
    }
    let initialized: bool = sqlx::query_scalar(
        "SELECT bootstrap_admin_principal_id IS NOT NULL \
         FROM trellis_platform.installation WHERE id = 1",
    )
    .fetch_optional(pool)
    .await
    .map_err(|error| RuntimeError::Platform(format!("read bootstrap admin state: {error}")))?
    .unwrap_or(false);
    if !initialized {
        return Ok(());
    }
    let keys = callout_keys(config)?;
    let mut builtins = Vec::new();
    for role in LiveProviderRole::roles_for_mode(mode) {
        let (participant, evidence) = builtin_live_provider::builtin_build(role)?;
        let seed = live_provider::load_live_provider_seed(config, role)?;
        builtins.push((participant, evidence, seed));
    }
    let store =
        PostgresAuthorizationStore::open(pool.clone(), config, keys.target_account()).await?;
    store
        .check_builtin_upgrades(builtins, crate::clock::unix_now())
        .await
        .map_err(RuntimeError::from)?;
    Ok(())
}

/// Confirms read-only that `client`'s JetStream belongs to this installation
/// before the runtime creates or changes anything there: no lease, stream or
/// bucket is touched on a broker that fails this.
///
/// The broker records the installation's instance ID and the JetStream
/// identity of the shared PostgreSQL database. Every role checks both.
/// Only the platform may bind a fresh broker. Other roles wait for it,
/// returning `false` when shutdown ends that wait.
///
/// Resource evidence in the platform database must never be reused against
/// another JetStream, nor this installation's work run on another's broker.
pub(crate) async fn confirm_broker(
    config: &RuntimeConfig,
    pool: &sqlx::PgPool,
    mode: crate::RuntimeMode,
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

    let platform = mode.subsystems().contains(&crate::SubsystemName::Platform);
    let mut waiting = false;
    let store = loop {
        let (_, bound, store) = read().await?;
        if let Some(other) = bound {
            if other != installation {
                return Err(other_installation(&other));
            }
            if !platform && store.is_none() {
                return Err(refuse(
                    "the broker has no platform database identity".into(),
                ));
            }
            break store;
        }
        if platform {
            break store;
        }
        if stopping() {
            return Ok(false);
        }
        if !waiting {
            tracing::warn!(%installation, "waiting for the platform to bind the broker");
            waiting = true;
        }
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    };
    let has_table: bool = sqlx::query_scalar(
        "SELECT EXISTS ( \
            SELECT 1 FROM information_schema.tables \
            WHERE table_schema = 'trellis_platform' AND table_name = 'installation' \
        )",
    )
    .fetch_one(pool)
    .await
    .map_err(|error| RuntimeError::Platform(format!("inspect installation table: {error}")))?;
    let marker_row: Option<(String, bool)> = if has_table {
        sqlx::query_as(
            "SELECT jetstream_id, jetstream_bound FROM trellis_platform.installation WHERE id = 1",
        )
        .fetch_optional(pool)
        .await
        .map_err(|error| RuntimeError::Platform(format!("read installation marker: {error}")))?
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

/// Binds an unclaimed JetStream broker to the migrated platform database.
pub(crate) async fn bind_broker(
    config: &RuntimeConfig,
    pool: &sqlx::PgPool,
    client: &async_nats::Client,
) -> Result<(), RuntimeError> {
    use async_nats::jetstream::kv;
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
    let (identity, bound): (String, bool) = sqlx::query_as(
        "SELECT jetstream_id, jetstream_bound FROM trellis_platform.installation WHERE id = 1",
    )
    .fetch_one(pool)
    .await
    .map_err(|error| RuntimeError::Platform(format!("read installation marker: {error}")))?;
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
        let updated = sqlx::query(
            "UPDATE trellis_platform.installation SET jetstream_bound = TRUE \
             WHERE id = 1 AND jetstream_id = $1",
        )
        .bind(&identity)
        .execute(pool)
        .await
        .map_err(|error| {
            RuntimeError::Platform(format!(
                "record the broker binding in the platform database: {error}"
            ))
        })?;
        if updated.rows_affected() != 1 {
            return Err(RuntimeError::Platform(
                "the platform store marker changed while binding the broker".into(),
            ));
        }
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

pub(crate) async fn open_auth_registries(
    nats: async_nats::Client,
    replicas: usize,
) -> Result<
    (
        async_nats::jetstream::kv::Store,
        async_nats::jetstream::kv::Store,
    ),
    RuntimeError,
> {
    let jetstream = async_nats::jetstream::new(nats);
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
        let need_message_ttl = !status.info.config.allow_message_ttl;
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
    Ok((material, revocations))
}
