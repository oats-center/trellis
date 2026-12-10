//! Built-in Jobs admin subsystem.

use std::sync::Arc;
use trellis_rs::__internal::{FromProviderNats as _, RuntimeOwner as _};

use trellis_jobs_runtime::{
    jobs_admin_resources, start_jobs_projector, start_worker_presence_projector,
    JobResourceResolver, JobsAdminResources, JobsProjectorHandle, JobsQuery, JobsStore,
    WorkerPresenceProjectorHandle,
};
use trellis_rs::service::ServerError;

use crate::leases::LeaseManager;
use crate::ownership::run_leased_singleton;
use crate::shutdown::StopHandle;
use crate::supervisor::{RuntimeContext, RuntimeError, SubsystemHandle};
use crate::SubsystemName;

const JOBS_API_ID: &str = "trellis.jobs@v1";
mod resolver;

/// How often unclaimed jobs past retention expire and settled ones are removed.
const RETENTION_INTERVAL: std::time::Duration = std::time::Duration::from_secs(60 * 60);

fn runtime_error(error: ServerError) -> RuntimeError {
    RuntimeError::Nats(error.to_string())
}

struct RuntimeLoops {
    projector: JobsProjectorHandle,
    worker_presence: WorkerPresenceProjectorHandle,
}

impl RuntimeLoops {
    async fn start(
        jobs_runtime: trellis_rs::jobs::JobsRuntime,
        resources: &JobsAdminResources,
        store: JobsStore,
        resolver: Arc<dyn JobResourceResolver>,
    ) -> Result<Self, RuntimeError> {
        let projector = start_jobs_projector(
            jobs_runtime.clone(),
            store.clone(),
            resources.jobs_stream.clone(),
            resolver,
        )
        .await
        .map_err(runtime_error)?;
        let worker_presence = match start_worker_presence_projector(
            jobs_runtime,
            resources.jobs_stream.clone(),
            store,
        )
        .await
        {
            Ok(handle) => handle,
            Err(error) => {
                projector.stop().await;
                return Err(runtime_error(error));
            }
        };
        Ok(Self {
            projector,
            worker_presence,
        })
    }

    async fn stop(self) {
        self.projector.stop().await;
        self.worker_presence.stop().await;
    }

    async fn wait_for_failure(&mut self) -> Result<(), RuntimeError> {
        let (name, result) = tokio::select! {
            result = self.projector.wait() => {
                ("projector", result)
            },
            result = self.worker_presence.wait() => {
                ("worker presence", result)
            },
        };
        match result {
            Ok(()) => Err(RuntimeError::Nats(format!(
                "jobs {name} loop exited unexpectedly"
            ))),
            Err(error) => Err(runtime_error(error)),
        }
    }
}

pub(crate) async fn start(context: &RuntimeContext) -> Result<SubsystemHandle, RuntimeError> {
    let store = JobsStore::new(
        context.pool.clone(),
        trellis_jobs_runtime::DEFAULT_TENANT_ID,
    );
    store
        .projection_id()
        .await
        .map_err(|e| RuntimeError::Nats(e.to_string()))?;
    start_inner(
        store,
        trellis_jobs_runtime::DEFAULT_TENANT_ID.to_string(),
        context.trellis_nats.clone(),
        context.leases.clone(),
        context.config.clone(),
        context
            .live_providers
            .receiver(crate::platform::LiveProviderRole::Jobs),
        Some(Arc::clone(&context.tenant_cells)),
        StopHandle::new(),
    )
    .await
    .map(|(handle, _)| handle)
}

pub(crate) async fn start_for_cell(
    store: JobsStore,
    tenant_id: String,
    nats: async_nats::Client,
    leases: LeaseManager,
    config: crate::RuntimeConfig,
    live_owner: tokio::sync::watch::Receiver<Option<trellis_rs::__internal::LiveProviderOwner>>,
    stop: StopHandle,
) -> Result<(SubsystemHandle, Arc<trellis_rs::service::Router>), RuntimeError> {
    start_inner(
        store, tenant_id, nats, leases, config, live_owner, None, stop,
    )
    .await
}

#[expect(clippy::too_many_arguments)]
async fn start_inner(
    store: JobsStore,
    tenant_id: String,
    nats: async_nats::Client,
    leases: LeaseManager,
    config: crate::RuntimeConfig,
    live_owner: tokio::sync::watch::Receiver<Option<trellis_rs::__internal::LiveProviderOwner>>,
    tenant_cells: Option<Arc<std::sync::RwLock<Option<crate::tenant_cells::TenantCells>>>>,
    stop: StopHandle,
) -> Result<(SubsystemHandle, Arc<trellis_rs::service::Router>), RuntimeError> {
    let task_stop = stop.clone();
    let jobs_runtime = trellis_rs::jobs::JobsRuntime::from_nats(nats.clone());
    let resources = jobs_admin_resources();
    let evidence =
        crate::resource_evidence::ResourceEvidenceReader::new(live_owner.clone(), stop.clone());
    let resolver: Arc<dyn JobResourceResolver> = Arc::new(resolver::AuthJobResourceResolver {
        evidence: evidence.clone(),
        nats: nats.clone(),
        jobs_stream: resources.jobs_stream.clone(),
    });
    let query = JobsQuery::with_store(jobs_runtime.clone(), store.clone(), Arc::clone(&resolver));
    let retention_query = query.clone();
    let mut router = trellis_jobs_runtime::build_router_with_query(query.clone());
    trellis_jobs_runtime::register_jobs_watch_live(
        &mut router,
        jobs_runtime.clone(),
        resources.jobs_stream.clone(),
    );
    let mut console_router = trellis_jobs_runtime::build_router_with_query(query);
    trellis_jobs_runtime::register_jobs_watch_live(
        &mut console_router,
        jobs_runtime.clone(),
        resources.jobs_stream.clone(),
    );
    let console_router = Arc::new(console_router);
    let sampler_store = store.clone();
    let scheduler_store = Arc::new(store.clone());
    let scheduler_runtime = jobs_runtime.clone();
    let scheduler_resolver = Arc::clone(&resolver);
    let history = crate::resources::days(config.jobs_history_retention_days());
    let sampler_nats = nats.clone();
    let context_nats = nats;
    let projector_key = format!("projector.jobs.{tenant_id}");
    let join = tokio_util::task::AbortOnDropHandle::new(tokio::spawn(async move {
        let samplers = crate::telemetry::snapshots::SamplerOwner::start(vec![Box::pin(
            crate::telemetry::snapshots::run_jobs_sampler(
                sampler_store,
                sampler_nats,
                resources.jobs_stream.clone(),
                task_stop.clone(),
            ),
        )]);
        let api_stop = task_stop.clone();
        let api_loop = async move {
            let mut live_owner = live_owner;
            let Some(owner) = crate::platform::await_live_owner(&mut live_owner, &api_stop).await
            else {
                return Ok(());
            };
            let mut router = router;
            history::register(&mut router, evidence, context_nats, owner.clone());
            router.set_live_owner(owner.clone());
            let validator = owner.runtime_validator(JOBS_API_ID);
            let resolver = tenant_cells.map(|cells| {
                crate::tenant_cells::make_builtin_tenant_resolver(
                    cells,
                    owner.clone(),
                    crate::tenant_cells::BuiltinRouterKind::Jobs,
                )
            });
            trellis_rs::__internal::run_builtin_authenticated_router_with_tenant_resolver(
                owner, router, validator, resolver,
            )
            .await
        };
        tokio::pin!(api_loop);

        let projector_stop = task_stop.clone();
        let projector_task = tokio::spawn(async move {
            run_leased_singleton(leases, projector_key, projector_stop, |lease_stop| {
                let jobs_runtime = jobs_runtime.clone();
                let resources = resources.clone();
                let store = store.clone();
                let resolver = Arc::clone(&resolver);
                let retention_query = retention_query.clone();
                async move {
                    let mut loops =
                        RuntimeLoops::start(jobs_runtime, &resources, store, resolver).await?;
                    let retention_loop = async move {
                        let mut ticks = tokio::time::interval(RETENTION_INTERVAL);
                        loop {
                            ticks.tick().await;
                            match retention_query.apply_retention(history).await {
                                Ok(pass) => {
                                    if pass.expired > 0 {
                                        tracing::warn!(
                                            jobs = pass.expired,
                                            "expired jobs no worker claimed within their retention"
                                        );
                                    }
                                    if pass.removed > 0 {
                                        tracing::info!(
                                            jobs = pass.removed,
                                            "removed settled jobs past their retention"
                                        );
                                    }
                                }
                                Err(error) => tracing::warn!(%error, "retrying Jobs retention"),
                            }
                        }
                    };
                    tokio::pin!(retention_loop);
                    let result = tokio::select! {
                        biased;
                        () = lease_stop.stopped() => Ok(()),
                        () = &mut retention_loop => Ok(()),
                        result = loops.wait_for_failure() => result,
                    };
                    loops.stop().await;
                    result
                }
            })
            .await;
        });

        let scheduler_loop = trellis_jobs_runtime::run_scheduler_loop(
            scheduler_runtime,
            scheduler_store,
            scheduler_resolver,
        );
        tokio::pin!(scheduler_loop);
        let result = {
            tokio::select! {
                biased;
                () = task_stop.stopped() => Ok(()),
                () = &mut scheduler_loop => Ok(()),
                result = &mut api_loop => result.map_err(runtime_error),
            }
        };
        task_stop.stop();
        let _ = projector_task.await;
        // Telemetry samplers own their tasks and never own business lifetime.
        samplers.stop().await;
        result
    }));

    Ok((
        SubsystemHandle {
            name: SubsystemName::Jobs,
            stop,
            join,
            serving: None,
        },
        console_router,
    ))
}
mod history;
