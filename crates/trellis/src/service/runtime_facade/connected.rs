use super::durable_events::*;
use super::handle::*;
use super::*;

/// Connected high-level service runtime for one generated service contract.
pub struct ConnectedServiceRuntime<C> {
    pub(super) transfer_tasks: Arc<crate::service::transfer::TransferTasks>,
    pub(super) _transfer_cleanup: crate::service::transfer::TransferTasksCleanup,
    pub(super) client: Arc<TrellisClient>,
    pub(super) binding: CoreBootstrapBinding,
    pub(super) resources: ServiceResourceBindings,
    pub(super) store_handles: BTreeMap<String, StoreHandle>,
    pub(super) event_listeners: SharedDurableEventListeners,
    pub(super) event_failures: mpsc::UnboundedSender<ServiceRuntimeError>,
    pub(super) event_failure_receiver: mpsc::UnboundedReceiver<ServiceRuntimeError>,
    pub(super) auth: LocalAuthVerifier,
    pub(super) _event_listener_cleanup: ServiceEventListenerRegistryCleanup,
    pub(super) router: Router,
    pub(super) provider_deployment_id: String,
    pub(super) operation_executor_id: String,
    pub(super) operation_connection_id: String,
    pub(super) operation_repository: Option<crate::service::KvOperationRepository>,
    pub(super) operation_staging:
        Option<crate::service::resources::backend::BoundStoreResourceClient>,
    pub(super) service_name: String,
    pub(super) registered_subjects: BTreeSet<String>,
    /// Raw subjects other replicas send this instance, such as reconciliation.
    pub(super) peer_routes: Vec<(String, crate::service::provider_ingress::PeerHandler)>,
    pub(super) job_hosts: Vec<WorkerHostHandle>,
    pub(super) event_subscribe_needs: &'static [&'static str],
    /// Live settings, when the participant declares any.
    pub(super) config: Option<crate::service::config::LiveConfig>,
    pub(super) lifecycle: crate::service::lifecycle::ServiceLifecycle,
    pub(super) event_drain: EventDrain,
    /// Whether `run` stops on SIGTERM and Ctrl-C.
    pub(super) handle_signals: bool,
    /// Whether a graceful stop retires the instance: its key lives only in
    /// this process.
    pub(super) retire_on_stop: bool,
    /// For an enrolled instance, where to ask whether its key still exists
    /// while it cannot connect: the origin, trust roots, and seed.
    #[cfg(feature = "http")]
    pub(super) enrolled_key: Option<(String, Vec<std::path::PathBuf>, String)>,
    pub(super) _contract: PhantomData<C>,
}

impl<C> std::fmt::Debug for ConnectedServiceRuntime<C> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConnectedServiceRuntime")
            .field("binding", &self.binding)
            .field("service_name", &self.service_name)
            .field("registered_subjects", &self.registered_subjects)
            .finish_non_exhaustive()
    }
}

impl<C> ConnectedServiceRuntime<C> {
    /// Build a connected runtime from an injected client and bootstrap binding.
    pub(crate) fn from_parts(
        service_name: impl Into<String>,
        client: Arc<TrellisClient>,
        binding: CoreBootstrapBinding,
        api_id: impl Into<String>,
        lifecycle: crate::service::lifecycle::ServiceLifecycle,
    ) -> Self {
        let resources = binding.resource_bindings();
        let event_listeners = SharedDurableEventListeners::default();
        let transfer_tasks = Arc::new(crate::service::transfer::TransferTasks::default());
        let (event_failures, event_failure_receiver) = mpsc::unbounded_channel();
        let api_id = api_id.into();
        let auth =
            LocalAuthVerifier::new(client.authorization_owner().clone(), client.nats(), api_id);
        let mut router = Router::new();
        router.set_live_owner(crate::service::live_router::LiveProviderOwner::new(
            Arc::clone(&client),
        ));
        let provider_deployment_id = client
            .own_deployment_id()
            .expect("connected services always have a deployment assignment");
        router.set_provider_deployment_id(provider_deployment_id.clone());
        let provider_instance_id = client
            .own_instance_id()
            .expect("connected services always have an instance assignment");
        let operation_connection_id = client
            .own_connection_id()
            .expect("connected services always have a logical connection identity");
        router.set_provider_instance_id(provider_instance_id.clone());
        Self {
            transfer_tasks: Arc::clone(&transfer_tasks),
            _transfer_cleanup: crate::service::transfer::TransferTasksCleanup(transfer_tasks),
            client,
            binding,
            resources,
            store_handles: BTreeMap::new(),
            event_listeners: Arc::clone(&event_listeners),
            event_failures,
            event_failure_receiver,
            auth,
            _event_listener_cleanup: ServiceEventListenerRegistryCleanup::new(event_listeners),
            router,
            provider_deployment_id,
            operation_executor_id: trellis_protocol::model::IdKind::Owner.generate(),
            operation_connection_id,
            operation_repository: None,
            operation_staging: None,
            service_name: service_name.into(),
            registered_subjects: BTreeSet::new(),
            peer_routes: Vec::new(),
            job_hosts: Vec::new(),
            event_subscribe_needs: &[],
            config: None,
            lifecycle,
            event_drain: EventDrain::default(),
            handle_signals: true,
            retire_on_stop: false,
            #[cfg(feature = "http")]
            enrolled_key: None,
            _contract: PhantomData,
        }
    }

    /// This service's lifecycle: its phase, whether it serves yet, and a way
    /// to stop it. Take it before [`run`](Self::run), which consumes the runtime.
    #[must_use]
    pub fn lifecycle(&self) -> crate::service::lifecycle::ServiceLifecycle {
        self.lifecycle.clone()
    }

    /// Return the internal Trellis client owned by this runtime.
    pub(crate) fn client(&self) -> &Arc<TrellisClient> {
        &self.client
    }

    /// Settings Trellis keeps for this service, decoded as the generated
    /// `Config` struct. Generated code calls this; services use the generated
    /// `config()` accessor.
    #[must_use]
    pub fn generated_config<T: serde::de::DeserializeOwned + Send + 'static>(
        &self,
    ) -> crate::service::ConfigHandle<T> {
        match &self.config {
            Some(config) => crate::service::ConfigHandle::new(&config.live),
            None => crate::service::ConfigHandle::new(&crate::service::config::Live::detached()),
        }
    }

    /// Health details and checks added to this service's automatic heartbeats.
    ///
    /// Each heartbeat reports the info set here and runs every added check,
    /// so the Console shows the instance's current state.
    pub fn health(&self) -> &crate::client::ServiceHealth {
        self.client.health()
    }

    /// Return the authenticated transport consumed by generated facades.
    #[doc(hidden)]
    pub fn generated_client(&self) -> crate::generated::Client {
        crate::generated::Client::from_client(Arc::clone(&self.client))
    }

    /// Return the parsed core bootstrap binding supplied by service bootstrap.
    pub fn binding(&self) -> &CoreBootstrapBinding {
        &self.binding
    }

    /// Return all typed resource bindings resolved during service bootstrap.
    pub fn resources(&self) -> &ServiceResourceBindings {
        &self.resources
    }

    /// Return an opened generic object-store handle when bootstrap installed the resource.
    #[doc(hidden)]
    pub fn generated_store_handle(&self, name: &str) -> Option<&StoreHandle> {
        self.store_handles.get(name)
    }

    /// Return one KV/state resource binding by contract-local resource name.
    pub fn kv_binding(&self, name: &str) -> Result<&KvResourceBinding, ServerError> {
        self.resources
            .kv
            .get(name)
            .ok_or_else(|| ServerError::MissingResourceBinding {
                service_name: self.service_name().to_string(),
                resource_kind: "kv".to_string(),
                resource_name: name.to_string(),
            })
    }

    /// Open one generated typed KV resource against its installed binding.
    #[doc(hidden)]
    pub async fn generated_kv_handle<T>(
        &self,
        name: &str,
        codec: crate::client::ResourceCodec<T>,
    ) -> Result<KvHandle<T>, ServerError>
    where
        T: crate::generated::Codec + Send + 'static,
    {
        let binding = self.kv_binding(name)?;
        validate_kv_binding(self.service_name(), name, binding)?;
        // The logical handle owns no generation: every KV call acquires a
        // suitable generation for this resource's exact subject family.
        let client = crate::service::resources::backend::BoundKvResourceClient::managed(
            self.client().transport_generations(),
            binding.clone(),
            self.client().timeout_ms(),
        );
        Ok(KvResourceHandle::from_generated(
            name,
            binding.clone(),
            codec,
            client,
            self.client.watch_availability(),
        ))
    }

    /// Return one object-store resource binding by contract-local resource name.
    pub fn store_binding(&self, name: &str) -> Result<&StoreResourceBinding, ServerError> {
        self.resources
            .store
            .get(name)
            .ok_or_else(|| ServerError::MissingResourceBinding {
                service_name: self.service_name().to_string(),
                resource_kind: "store".to_string(),
                resource_name: name.to_string(),
            })
    }

    /// Return the service-private jobs resource binding.
    pub fn jobs_binding(&self) -> Result<&JobsResourceBinding, ServerError> {
        self.resources
            .jobs
            .as_ref()
            .ok_or_else(|| ServerError::MissingResourceBinding {
                service_name: self.service_name().to_string(),
                resource_kind: "jobs".to_string(),
                resource_name: "jobs".to_string(),
            })
    }

    /// Return the Jobs-domain transport used by Trellis infrastructure services.
    pub fn jobs_runtime(&self) -> crate::jobs::JobsRuntime {
        crate::jobs::JobsRuntime::from_client(std::sync::Arc::clone(self.client()))
    }

    /// Return the Event Log domain transport used by Trellis infrastructure.
    pub fn events_runtime(&self) -> crate::service::EventsRuntime {
        crate::service::EventsRuntime::from_client(Arc::clone(self.client()))
    }

    /// Open the platform-provisioned durable operation repository for this deployment.
    pub async fn operation_repository(
        &self,
    ) -> Result<crate::service::KvOperationRepository, ServerError> {
        if let Some(repository) = &self.operation_repository {
            return Ok(repository.clone());
        }
        let bucket = format!("trellis_operations_{}", self.provider_deployment_id);
        // Validate provisioned metadata at connect, but do not retain this
        // initial socket in the logical repository cached by the service.
        async_nats::jetstream::new(self.client.nats())
            .get_key_value(&bucket)
            .await
            .map_err(|error| ServerError::Internal(error.to_string()))?;
        Ok(crate::service::KvOperationRepository::managed(
            self.client.transport_generations(),
            bucket,
            self.client.timeout_ms(),
        ))
    }

    /// Create a typed service-private job for generated participant code.
    #[doc(hidden)]
    pub async fn generated_create_job<D>(
        &self,
        payload: D::Payload,
    ) -> Result<JobRef<D::Payload, D::Result, D::Update>, JobsError>
    where
        D: JobDescriptor,
    {
        self.generated_handle()
            .generated_create_job::<D>(payload)
            .await
    }

    /// Prepare a typed service-private job for a durable outbox for generated
    /// participant code.
    #[doc(hidden)]
    pub fn generated_prepare_job<D>(
        &self,
        payload: D::Payload,
    ) -> Result<crate::jobs::PreparedJobSubmission, JobsError>
    where
        D: JobDescriptor,
    {
        self.generated_handle().generated_prepare_job::<D>(payload)
    }

    /// Return a dispatcher that publishes this service's outboxed events and
    /// submits its outboxed jobs; see [`crate::client::dispatch_outbox_once`].
    pub fn outbox_dispatcher(&self) -> ServiceOutboxDispatcher {
        self.generated_handle().outbox_dispatcher()
    }

    /// Submit a typed service-private job through its key policy for generated
    /// participant code.
    #[doc(hidden)]
    pub async fn generated_submit_job<D>(
        &self,
        payload: D::Payload,
    ) -> Result<crate::jobs::JobSubmitOutcome<D::Payload, D::Result, D::Update>, JobsError>
    where
        D: JobDescriptor,
    {
        self.generated_handle()
            .generated_submit_job::<D>(payload)
            .await
    }

    /// Subscribe to one job's live-only updates for generated participant code.
    #[doc(hidden)]
    pub async fn generated_job_updates<D>(
        &self,
        job_id: &str,
    ) -> Result<
        futures_util::stream::BoxStream<
            'static,
            Result<crate::jobs::JobUpdate<D::Update>, JobsError>,
        >,
        JobsError,
    >
    where
        D: JobDescriptor,
    {
        self.generated_handle()
            .generated_job_updates::<D>(job_id)
            .await
    }

    /// Start one generated service-private job worker and retain its lifecycle.
    #[doc(hidden)]
    pub async fn register_generated_job_worker<D, H, Fut, E>(
        &mut self,
        handler: H,
    ) -> Result<(), ServiceRuntimeError>
    where
        D: JobDescriptor + 'static,
        H: Fn(crate::jobs::ActiveJob<D::Payload, D::Result, D::Update>) -> Fut
            + Clone
            + Send
            + Sync
            + 'static,
        Fut: Future<Output = Result<D::Result, JobProcessError<E>>> + Send + 'static,
        E: ToString + Send + 'static,
    {
        self.register_generated_job_worker_with_concurrency::<D, H, Fut, E>(handler, 1)
            .await
    }

    /// Start generated service-private job workers with local concurrency.
    #[doc(hidden)]
    pub async fn register_generated_job_worker_with_concurrency<D, H, Fut, E>(
        &mut self,
        handler: H,
        concurrency: u32,
    ) -> Result<(), ServiceRuntimeError>
    where
        D: JobDescriptor + 'static,
        H: Fn(crate::jobs::ActiveJob<D::Payload, D::Result, D::Update>) -> Fut
            + Clone
            + Send
            + Sync
            + 'static,
        Fut: Future<Output = Result<D::Result, JobProcessError<E>>> + Send + 'static,
        E: ToString + Send + 'static,
    {
        let mut binding = self.binding.jobs_runtime_binding()?;
        binding
            .jobs
            .queues
            .retain(|queue, _| queue == D::QUEUE_TYPE);
        if binding.jobs.queues.is_empty() {
            return Err(ServiceRuntimeError::MissingJobQueue {
                queue_type: D::QUEUE_TYPE.to_string(),
            });
        }
        let host = start_worker_host_from_client(
            Arc::clone(self.client()),
            binding,
            trellis_protocol::model::IdKind::Owner.generate(),
            |_, _| TrellisJobMetaSource,
            move |active| {
                let handler = handler.clone();
                async move {
                    let active = crate::jobs::internal::typed_active_job::<D>(active)
                        .map_err(|error| JobProcessError::Failed(error.to_string()))?;
                    // A panic fails the job like an unexpected error, and the
                    // worker goes on with the next one.
                    let result = crate::service::request_loop::catch_handler_panic(async {
                        handler(active).await.map_err(|error| match error {
                            JobProcessError::Retryable(error) => {
                                JobProcessError::Retryable(error.to_string())
                            }
                            JobProcessError::Failed(error) => {
                                JobProcessError::Failed(error.to_string())
                            }
                        })
                    })
                    .await
                    .unwrap_or_else(|panic| {
                        Err(JobProcessError::Failed(format!(
                            "job handler panicked: {panic}"
                        )))
                    })?;
                    serde_json::to_value(result)
                        .map_err(|error| JobProcessError::Failed(error.to_string()))
                }
            },
            WorkerHostOptions {
                queue_concurrency: std::collections::BTreeMap::from([(
                    D::QUEUE_TYPE.to_owned(),
                    concurrency,
                )]),
                ..WorkerHostOptions::default()
            },
            self.event_drain.serving(),
        )
        .await?;
        self.job_hosts.push(host);
        Ok(())
    }

    /// Return an event publisher backed by the connected NATS client.
    pub fn event_publisher(&self) -> EventPublisher {
        EventPublisher::new(Arc::clone(self.client()))
    }

    /// Start a descriptor-backed event listener.
    pub async fn listen_event<D, F, Fut>(
        &self,
        handler: F,
        options: ServiceEventListenOptions,
    ) -> Result<ServiceEventListenerHandle, ServiceRuntimeError>
    where
        D: crate::client::EventDescriptor + 'static,
        D::Event: Send + 'static,
        F: Fn(D::Event, ServiceEventListenerContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), ServerError>> + Send + 'static,
    {
        self.generated_handle()
            .listen_event::<D, _, _>(handler, options)
            .await
    }

    /// Open a bound object-store resource client by contract-local resource name.
    pub async fn store_client(&self, name: &str) -> Result<StoreHandle, ServerError> {
        let binding = self.store_binding(name)?;
        validate_store_binding(self.service_name(), name, binding)?;
        // The logical handle owns no generation: every store call acquires a
        // suitable generation for this resource's exact subject family.
        let client = crate::service::resources::backend::BoundStoreResourceClient::managed(
            self.client().transport_generations(),
            binding.clone(),
            self.client().timeout_ms(),
        );
        Ok(StoreResourceHandle::new(
            self.service_name(),
            name,
            binding.clone(),
            client,
            self.client.watch_availability(),
        ))
    }

    /// Return the service instance name used during bootstrap.
    pub fn service_name(&self) -> &str {
        &self.service_name
    }

    /// Return the registered NATS subjects, derived from descriptors.
    pub fn registered_subjects(&self) -> Vec<&str> {
        self.registered_subjects
            .iter()
            .map(String::as_str)
            .collect()
    }

    /// Start a descriptor-backed event listener with an explicit owning API id.
    ///
    /// Use this form for events imported from another participant contract; the
    /// API id is part of the precompiled event descriptor and is required for
    /// exact publisher-permission verification.
    pub async fn listen_event_with_api_id<D, F, Fut>(
        &self,
        event_api_id: &str,
        handler: F,
        options: ServiceEventListenOptions,
    ) -> Result<ServiceEventListenerHandle, ServiceRuntimeError>
    where
        D: crate::client::EventDescriptor + 'static,
        D::Event: Send + 'static,
        F: Fn(D::Event, ServiceEventListenerContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), ServerError>> + Send + 'static,
    {
        self.generated_handle()
            .listen_event_with_api_id::<D, _, _>(event_api_id, handler, options)
            .await
    }

    /// Register one descriptor-backed RPC handler and record its subject.
    pub fn register_rpc<D, F, Fut>(&mut self, handler: F)
    where
        D: RpcDescriptor + 'static,
        F: Fn(ServiceHandlerContext, D::Input) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = HandlerResult<D::Output>> + Send + 'static,
    {
        let handle = self.generated_handle();
        self.router.register_rpc::<D, _, _>(move |request, input| {
            let mut context = ServiceHandlerContext::new(request, handle.clone());
            context.download_allowed = D::DOWNLOAD;
            handler(context, input)
        });
        self.registered_subjects.insert(D::SUBJECT.to_owned());
    }

    /// Register one descriptor-backed live Live handler and record its subject.
    ///
    /// The high-level handler receives the embedded ordinary
    /// [`ServiceHandlerContext`] plus this source scope's cancellation token.
    pub fn register_live<D, F, S>(&mut self, handler: F)
    where
        D: LiveDescriptor + 'static,
        D::Input: Send + 'static,
        F: Fn(ServiceLiveHandlerContext, D::Input) -> S + Send + Sync + 'static,
        S: Stream<Item = Result<D::Event, ServerError>> + Send + 'static,
    {
        let handle = self.generated_handle();
        self.router.register_live::<D, _, _>(move |request, input| {
            handler(
                ServiceLiveHandlerContext {
                    context: ServiceHandlerContext::new(request.request, handle.clone()),
                    cancellation: request.cancellation,
                },
                input,
            )
        });
        let subject = D::SUBJECT.to_owned();
        self.registered_subjects.insert(subject);
    }

    /// Register one operation business handler and record its runtime-owned lifecycle routes.
    ///
    /// Starts accept canonical and explicitly deployment-bound subjects; controls retain their
    /// owner.
    pub fn register_operation_handler<D, F, Fut>(
        &mut self,
        handler: F,
    ) -> crate::service::operations::OperationRegistration<D>
    where
        D: OperationDescriptor + 'static,
        D::Progress: serde::de::DeserializeOwned,
        D::Output: serde::de::DeserializeOwned,
        F: Fn(RequestContext, D::Input, OperationControl<D>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), ServerError>> + Send + 'static,
    {
        let provider = crate::service::operations::RuntimeOperationProvider::new_authenticated(
            crate::service::operations::OperationHandlerRuntime {
                service: self.service_name.clone(),
                deployment_id: self.provider_deployment_id.clone(),
                executor_id: self.operation_executor_id.clone(),
                connection_id: self.operation_connection_id.clone(),
                repository: self
                    .operation_repository
                    .clone()
                    .expect("connected service operation repository"),
                transport: crate::service::operations::OperationTransport::managed(
                    self.client.transport_generations(),
                    self.client.timeout_ms(),
                ),
                service_session_key: self.client.auth().session_key.clone(),
                staging: self
                    .operation_staging
                    .clone()
                    .expect("connected service operation staging store"),
                validator: self.auth.clone(),
            },
            handler,
            self.client
                .participant_id()
                .expect("connected services always have a participant identity"),
            Some(Arc::clone(&self.client)),
        );
        let registration = provider.registration();
        self.router.register_operation_provider::<D, _>(provider);
        let answering = registration.clone();
        self.peer_routes.push((
            registration.reconcile_subject(),
            Arc::new(move |request| {
                let answering = answering.clone();
                Box::pin(async move { answering.answer_reconcile(&request).await })
            }),
        ));
        self.registered_subjects.insert(D::SUBJECT.to_owned());
        // Explicit starts and established controls share the same deployment repository.
        let action = D::KEY
            .split_once(":operation:")
            .expect("generated canonical Operation identity")
            .1;
        let owner_subject = trellis_protocol::derive_bound_operation_subject(
            D::API_ID,
            &self.provider_deployment_id,
            action,
        )
        .expect("generated operation metadata must form a valid owner subject");
        self.registered_subjects.insert(owner_subject.clone());
        self.registered_subjects
            .insert(control_subject(&owner_subject));
        registration
    }

    /// Run registered subjects using the default NATS request loop.
    ///
    /// Generic provider intake follows the connection's current transport
    /// generation: a new generation is fully subscribed before the superseded
    /// one stops accepting new requests, and every accepted callback drains on
    /// the generation that accepted it.
    pub async fn run(self) -> Result<(), ServiceRuntimeError> {
        // A service that cannot start has stopped: whoever waits for it to
        // serve learns that it never will.
        let started = async {
            self.router.validate_operation_schemas()?;
            // A live-capable router must be given its connection's provider
            // owner before it serves any traffic; fail before readiness, not at
            // the first caller.
            self.router.require_live_owner()?;
            let handlers = self.router.operation_recovery_handlers();
            if handlers.is_empty() {
                Ok::<_, ServiceRuntimeError>(None)
            } else {
                use crate::service::operation_repository::OperationRepository as _;
                let repository = self
                    .operation_repository
                    .clone()
                    .expect("connected service operation repository");
                let initial_records = repository.list_nonterminal().await?;
                Ok(Some((repository, handlers, initial_records)))
            }
        };
        let operation_recovery = match started.await {
            Ok(recovery) => recovery,
            Err(error) => {
                self.lifecycle
                    .set(crate::service::lifecycle::ServicePhase::Stopping);
                self.event_drain.begin();
                self.event_drain.hand_back();
                let _ = tokio::time::timeout(Duration::from_secs(5), async {
                    let _ = futures_util::future::join_all(
                        self.job_hosts.into_iter().map(WorkerHostHandle::stop),
                    )
                    .await;
                    self.event_drain.idle().await;
                })
                .await;
                self.transfer_tasks.shutdown().await;
                if !matches!(
                    tokio::time::timeout(
                        Duration::from_secs(5),
                        self.client.shutdown_native_runtime()
                    )
                    .await,
                    Ok(Ok(()))
                ) {
                    self.client.abort_native_runtime();
                }
                self.lifecycle
                    .set(crate::service::lifecycle::ServicePhase::Stopped);
                return Err(error);
            }
        };
        let lifecycle = self.lifecycle.clone();
        lifecycle.attach_health(self.client.health().clone());
        let client = Arc::clone(&self.client);
        let event_drain = self.event_drain.clone();
        let handle_signals = self.handle_signals;
        let retire_on_stop = self.retire_on_stop;
        let mut event_failures = self.event_failure_receiver;
        let subjects: std::sync::Arc<[String]> = self
            .registered_subjects
            .into_iter()
            .collect::<Vec<_>>()
            .into();
        let job_hosts = self.job_hosts;
        let job_drains: Vec<_> = job_hosts
            .iter()
            .map(WorkerHostHandle::drain_handle)
            .collect();
        let manager = self.client.transport_generations();
        let host = std::sync::Arc::new(bootstrap_service_host(
            &self.service_name,
            self.binding.bootstrap_binding(),
            self.router,
            self.auth,
        ));
        let peer_routes: std::sync::Arc<[_]> = self.peer_routes.into();
        // Latching it stops request intake on every generation at once.
        let intake_stop = Arc::new(tokio::sync::watch::channel(false).0);
        let mut recovery_task =
            operation_recovery.map(|(repository, handlers, initial_records)| {
                let transport = crate::service::operations::OperationTransport::managed(
                    manager.clone(),
                    client.timeout_ms(),
                );
                tokio::spawn(crate::service::operations::run_operation_recovery(
                    repository,
                    transport,
                    manager.clone(),
                    handlers,
                    initial_records,
                    intake_stop.subscribe(),
                ))
            });
        let (provider_attached, provider_ready) = tokio::sync::oneshot::channel();
        let (peer_attached, peer_ready) = tokio::sync::oneshot::channel();
        let serve = {
            let provider_stop = Arc::clone(&intake_stop);
            let peer_stop = Arc::clone(&intake_stop);
            async move {
                tokio::try_join!(
                    crate::service::provider_ingress::run_provider_intake(
                        manager.clone(),
                        subjects,
                        host,
                        provider_attached,
                        provider_stop,
                    ),
                    crate::service::provider_ingress::run_peer_intake(
                        manager,
                        peer_routes,
                        peer_attached,
                        peer_stop
                    ),
                )?;
                Ok::<(), ServiceRuntimeError>(())
            }
        };
        let workers = async {
            futures_util::future::try_join_all(job_hosts.into_iter().map(WorkerHostHandle::join))
                .await
                .map_err(ServiceRuntimeError::JobWorker)?;
            Ok::<(), ServiceRuntimeError>(())
        };
        // A current build installs itself when it connects; this one stops
        // rather than linger without authority of its own.
        let owner = self.client.authorization_owner().clone();
        let retired = async move {
            let mut changes = owner.subscribe_changes();
            loop {
                if let Err(tokio::sync::broadcast::error::RecvError::Closed) = changes.recv().await
                {
                    return std::future::pending().await;
                }
                let submit_only = owner.own_authority().is_ok_and(|own| {
                    own.authority()
                        .extensions
                        .get("trellis.nativeParticipant.v1")
                        .and_then(|metadata| metadata["participantDigest"].as_str())
                        == Some("")
                });
                if submit_only {
                    return ServiceRuntimeError::BuildRetired;
                }
            }
        };
        // Serving needs both intakes attached. One that ends without
        // attaching, because the connection closed or the stop came first,
        // leaves the service short of serving. It also waits until the broker
        // has every durable event consumer, so a delivery has somewhere to go.
        let attached = async {
            if provider_ready.await.is_err() || peer_ready.await.is_err() {
                std::future::pending::<()>().await;
            }
            event_drain.attached().await;
        };
        // An enrolled instance that cannot reconnect may have been retired
        // while it was away; its key then never connects again.
        #[cfg(feature = "http")]
        let enrolled_key = self.enrolled_key.clone();
        let mut publication = client.subscribe_transport_publication();
        let ended_identity = async move {
            #[cfg(feature = "http")]
            if let Some((origin, roots, seed)) = enrolled_key {
                loop {
                    if publication.borrow_and_update().is_none() {
                        let reconnected = tokio::time::timeout(
                            Duration::from_secs(5),
                            publication.wait_for(Option::is_some),
                        )
                        .await
                        .map(|reconnected| reconnected.is_ok());
                        if reconnected.is_err() {
                            use crate::service::enrollment::IdentityState;
                            if let Ok(IdentityState::Retired | IdentityState::Removed) =
                                crate::service::enrollment::identity_state(&origin, &roots, &seed)
                                    .await
                            {
                                return ServiceRuntimeError::InstanceRetired;
                            }
                        }
                        continue;
                    }
                    if publication.changed().await.is_err() {
                        break;
                    }
                }
            }
            let _ = &mut publication;
            std::future::pending().await
        };
        let stop_requested = stop_signal(&lifecycle, handle_signals);
        tokio::pin!(
            serve,
            workers,
            retired,
            ended_identity,
            attached,
            stop_requested
        );
        let mut serve_done = false;
        let mut workers_done = false;
        let mut follower: Option<tokio::task::JoinHandle<()>> = None;
        let mut serving = false;
        // Serve until the connection ends, something fails, or a stop arrives.
        let ended = loop {
            tokio::select! {
                result = &mut serve, if !serve_done => {
                    serve_done = true;
                    if result.is_err() || workers_done {
                        break Some(result);
                    }
                    // Intake that ends before it attached means the connection
                    // closed first: this service will never serve.
                    if !serving {
                        break Some(Err(TrellisClientError::TransportUnavailable(
                            "the connection closed before the service could serve".into(),
                        )
                        .into()));
                    }
                }
                result = &mut workers, if !workers_done => {
                    workers_done = true;
                    if result.is_err() || serve_done {
                        break Some(result);
                    }
                }
                () = &mut attached, if !serving => {
                    serving = true;
                    // Jobs and durable deliveries flow from here on, with
                    // requests.
                    event_drain.open();
                    lifecycle.set(crate::service::lifecycle::ServicePhase::Serving);
                    // Every check and derive registered before run() has
                    // run, so the starting revision's outcome is final.
                    if let Some(config) = &self.config {
                        config.live.start();
                    }
                    follower = Some(tokio::spawn(follow_transport(
                        lifecycle.clone(),
                        client.subscribe_transport_publication(),
                    )));
                }
                Some(error) = event_failures.recv() => break Some(Err(error)),
                error = &mut retired => break Some(Err(error)),
                error = &mut ended_identity => break Some(Err(error)),
                () = &mut stop_requested => break None,
            }
        };
        if let Some(follower) = follower {
            follower.abort();
        }
        lifecycle.set(crate::service::lifecycle::ServicePhase::Stopping);
        if let Some(result) = ended {
            intake_stop.send_replace(true);
            for drain in &job_drains {
                drain.drain();
                drain.hand_back();
            }
            event_drain.begin();
            event_drain.hand_back();
            let recovery_abort = recovery_task
                .as_ref()
                .map(tokio::task::JoinHandle::abort_handle);
            let drained_on_error = tokio::time::timeout(Duration::from_secs(5), async {
                if let Some(live) = client.live_manager() {
                    live.end_provider_sessions().await;
                }
                if let Some(recovery) = recovery_task.take() {
                    let _ = recovery.await;
                }
                if !serve_done {
                    let _ = (&mut serve).await;
                }
                if !workers_done {
                    let _ = (&mut workers).await;
                }
                event_drain.idle().await;
            })
            .await;
            if drained_on_error.is_err() {
                if let Some(abort) = recovery_abort {
                    abort.abort();
                }
            }
            self.transfer_tasks.shutdown().await;
            if !matches!(
                tokio::time::timeout(Duration::from_secs(5), client.shutdown_native_runtime())
                    .await,
                Ok(Ok(()))
            ) {
                client.abort_native_runtime();
            }
            lifecycle.set(crate::service::lifecycle::ServicePhase::Stopped);
            return result;
        }

        // A graceful stop. Take no new work anywhere, so the next request,
        // job and delivery go to another instance, and end open Live streams
        // so their callers can open them again there. Then finish the
        // requests, deliveries and jobs already taken, all within the stop
        // timeout.
        let deadline = tokio::time::sleep(lifecycle.stop_timeout());
        intake_stop.send_replace(true);
        for drain in &job_drains {
            drain.drain();
        }
        event_drain.begin();
        let drained = async {
            if let Some(live) = client.live_manager() {
                live.end_provider_sessions().await;
            }
            futures_util::future::join_all(job_drains.iter().map(|drain| drain.idle())).await;
            event_drain.idle().await;
        };
        tokio::pin!(drained, deadline);
        let mut drained_done = false;
        while !(drained_done && serve_done) {
            tokio::select! {
                _result = &mut serve, if !serve_done => {
                    serve_done = true;
                }
                _result = &mut workers, if !workers_done => {
                    workers_done = true;
                }
                () = &mut drained, if !drained_done => drained_done = true,
                () = &mut deadline => {
                    tracing::warn!(
                        timeout_ms = lifecycle.stop_timeout().as_millis() as u64,
                        "Stop timeout reached; handing back what is still running"
                    );
                    break;
                }
            }
        }
        // Hand back whatever is still running, at once, rather than leaving it
        // until its lease or acknowledgement deadline runs out.
        for drain in &job_drains {
            drain.hand_back();
        }
        event_drain.hand_back();
        let recovery_abort = recovery_task
            .as_ref()
            .map(tokio::task::JoinHandle::abort_handle);
        let drained_graceful = tokio::time::timeout(Duration::from_secs(5), async {
            if let Some(recovery) = recovery_task.take() {
                let _ = recovery.await;
            }
            if !workers_done {
                let _ = (&mut workers).await;
            }
            event_drain.idle().await;
        })
        .await;
        if drained_graceful.is_err() {
            if let Some(abort) = recovery_abort {
                abort.abort();
            }
        }
        self.transfer_tasks.shutdown().await;
        if retire_on_stop {
            // The key ends with this process, so its instance could never
            // connect again: retire it rather than leave it offline.
            let subject = trellis_protocol::derive_rpc_subject(
                "trellis.auth@v1",
                "ServiceInstances.RetireOwn",
            )
            .expect("a built-in RPC forms a valid subject");
            let retired = tokio::time::timeout(
                Duration::from_secs(5),
                client.request_json_value(
                    "trellis.auth@v1",
                    trellis_protocol::CatalogActionIdentity {
                        kind: trellis_protocol::ApiSurfaceKind::Rpc,
                        name: "ServiceInstances.RetireOwn".into(),
                        direction: trellis_protocol::PermissionAction::Call,
                    },
                    &subject,
                    &serde_json::json!({}),
                ),
            )
            .await;
            if !matches!(retired, Ok(Ok(_))) {
                tracing::warn!("Could not retire this instance at stop; timed retirement will");
            }
        }
        let closed = client.shutdown_native_runtime().await;
        lifecycle.set(crate::service::lifecycle::ServicePhase::Stopped);
        closed?;
        Ok(())
    }

    /// The seed an enrolling service connects with, whether a graceful stop
    /// retires its instance, and the client when the stored key connected.
    #[cfg(feature = "http")]
    pub(super) async fn enrolled_identity<F, Fut>(
        enrollment: &crate::service::enrollment::Enrollment,
        roots: &[std::path::PathBuf],
        participant: (&str, &str),
        connect_with: &F,
    ) -> Result<(String, bool, Option<TrellisClient>), ServiceRuntimeError>
    where
        F: Fn(String) -> Fut,
        Fut: std::future::Future<Output = Result<TrellisClient, TrellisClientError>>,
    {
        use crate::service::enrollment::{
            enroll, identity_state, new_seed, read_key_file, write_key_file, IdentityState,
            ENROLLMENT_SECRET_ENV,
        };
        let secret = enrollment.secret.clone().or_else(|| {
            std::env::var(ENROLLMENT_SECRET_ENV)
                .ok()
                .map(|secret| secret.trim().to_owned())
                .filter(|secret| !secret.is_empty())
        });
        let enroll_new = || async {
            let secret = secret
                .as_deref()
                .ok_or(ServiceRuntimeError::EnrollmentSecretMissing)?;
            let seed = new_seed()?;
            if let Some(path) = &enrollment.key_file {
                write_key_file(path, &seed)?;
            }
            let title = enrollment
                .title
                .clone()
                .unwrap_or_else(crate::service::enrollment::default_title);
            let instance = enroll(
                &enrollment.origin,
                roots,
                secret,
                &seed,
                participant.0,
                participant.1,
                &title,
            )
            .await?;
            tracing::info!(
                instance_id = instance["instanceId"].as_str().unwrap_or_default(),
                deployment_id = instance["deploymentId"].as_str().unwrap_or_default(),
                title = instance["title"].as_str().unwrap_or_default(),
                "Enrolled as a new instance"
            );
            Ok::<_, ServiceRuntimeError>(seed)
        };
        let Some(path) = &enrollment.key_file else {
            return Ok((enroll_new().await?, true, None));
        };
        let Some(stored) = read_key_file(path)? else {
            return Ok((enroll_new().await?, false, None));
        };
        let mut backoff =
            crate::retry::Backoff::new(Duration::from_secs(1), Duration::from_secs(30));
        loop {
            let error = match connect_with(stored.clone()).await {
                Ok(client) => return Ok((stored, false, Some(client))),
                Err(error) => error,
            };
            match identity_state(&enrollment.origin, roots, &stored).await {
                Ok(IdentityState::Removed) => {
                    return Err(ServiceRuntimeError::InstanceRemoved {
                        key_file: path.clone(),
                    })
                }
                Ok(IdentityState::Retired | IdentityState::Unregistered) => {
                    tracing::info!(
                        key_file = %path.display(),
                        "The stored key cannot connect; enrolling a new instance"
                    );
                    return Ok((enroll_new().await?, false, None));
                }
                state => tracing::warn!(
                    key_file = %path.display(),
                    ?state,
                    %error,
                    "Could not connect with the stored key; retrying"
                ),
            }
            tokio::time::sleep(backoff.failed()).await;
        }
    }

    /// Return a cloneable service handle for generated participant code.
    #[doc(hidden)]
    pub fn generated_handle(&self) -> ServiceHandle {
        ServiceHandle {
            transfer_tasks: Arc::clone(&self.transfer_tasks),
            transport: Default::default(),
            client: Arc::clone(&self.client),
            service_name: Arc::from(self.service_name.as_str()),
            binding: self.binding.clone(),
            resources: self.resources.clone(),
            event_listeners: Arc::clone(&self.event_listeners),
            event_failures: self.event_failures.clone(),
            auth: self.auth.clone(),
            event_subscribe_needs: self.event_subscribe_needs,
            event_drain: self.event_drain.clone(),
        }
    }
}

impl<C: crate::generated::ParticipantDescriptor> ConnectedServiceRuntime<C> {
    /// Connect with generated participant evidence and parse the returned bootstrap binding.
    ///
    /// When this build's participant differs from the revision its instance
    /// runs, the service submits its IDL to Auth and connects again once the
    /// update is installed. An update that asks for new access waits for an
    /// administrator; meanwhile the review link is logged and printed as a QR
    /// code on standard error.
    pub async fn connect(options: ServiceConnectOptions<'_>) -> Result<Self, ServiceRuntimeError> {
        // Connecting is a large state machine; on the heap it leaves the
        // caller's future and stack frames small.
        Box::pin(async move {
            let lifecycle = crate::service::lifecycle::ServiceLifecycle::start(
                options.lifecycle.clone(),
                options.owns_process,
            )
            .await
            .map_err(ServiceRuntimeError::ReadinessProbe)?;
            let connect_with = |seed: String| {
                let options = &options;
                async move {
                    TrellisClient::connect_service_with_contract_with_health_interval(
                        ServiceConnectWithContractOptions {
                            nats_servers: options.nats_servers.clone(),
                            trust: options.trust.clone(),
                            participant_id: C::ID,
                            name: options.name,
                            provisioned_identity_seed_base64url: &seed,
                            timeout_ms: options.timeout_ms,
                        },
                        options.health_heartbeat_interval_ms,
                    )
                    .await
                }
            };
            let (seed, retire_on_stop, mut first) = match &options.identity {
                ServiceIdentity::Seed(seed) => ((*seed).to_owned(), false, None),
                #[cfg(feature = "http")]
                ServiceIdentity::Enroll(enrollment) => {
                    Self::enrolled_identity(
                        enrollment,
                        &options.trust.root_certificates,
                        (C::ID, C::DIGEST),
                        &connect_with,
                    )
                    .await?
                }
            };
            let (client, binding) = loop {
                let client = match first.take() {
                    Some(client) => client,
                    None => Box::pin(connect_with(seed.clone())).await?,
                };
                let binding = parse_bootstrap_binding(&client)?;
                if BootstrapBindingInfo::bootstrap_binding(&binding).digest == C::DIGEST {
                    break (client, binding);
                }
                // Each step of connecting is a large state machine; on the heap
                // they keep this body's debug stack frames small.
                Box::pin(await_service_update::<C>(&client, &lifecycle)).await?;
                client.shutdown_native_runtime().await?;
            };
            // Resource-only services have no default inbound API. Explicit generated
            // routes still supply their real API identity to the shared verifier.
            let api_id = C::IMPLEMENTED_API_IDS.first().copied().unwrap_or_default();
            let mut runtime = Self::from_parts(
                options.name.unwrap_or(C::ID),
                Arc::new(client),
                binding,
                api_id,
                lifecycle.clone(),
            );
            runtime.handle_signals = options.owns_process;
            runtime.retire_on_stop = retire_on_stop;
            #[cfg(feature = "http")]
            if let ServiceIdentity::Enroll(enrollment) = &options.identity {
                runtime.enrolled_key = Some((
                    enrollment.origin.clone(),
                    options.trust.root_certificates.clone(),
                    seed.clone(),
                ));
            }
            runtime.event_subscribe_needs = C::EVENT_SUBSCRIBE_NEEDS;
            if !C::CONFIG_FIELDS.is_empty() {
                let loaded = Box::pin(crate::service::config::load(
                    &runtime.client,
                    C::ID,
                    &|missing| {
                        lifecycle.status(&format!("Waiting for settings: {missing}"));
                    },
                ))
                .await?;
                let instance = runtime.client.own_instance_id()?;
                let waiting = lifecycle.clone();
                runtime.config = Some(crate::service::config::follow(
                    Arc::clone(&runtime.client),
                    C::CONFIG_FIELDS,
                    C::ID,
                    loaded,
                    runtime.provider_deployment_id.clone(),
                    instance,
                    Some(Box::new(move |text| waiting.status(text))),
                ));
            }
            let owner = runtime.client.authorization_owner();
            let authority = owner.own_authority()?;
            let mut implements_operations = false;
            for api_id in C::IMPLEMENTED_API_IDS {
                let certificate = Box::pin(owner.provider_certificate(
                    &runtime.client.nats(),
                    &authority,
                    api_id,
                ))
                .await?;
                implements_operations |= certificate
                    .implemented_actions
                    .iter()
                    .any(|action| action.kind == trellis_protocol::ApiSurfaceKind::Operation);
            }
            if implements_operations {
                runtime.operation_repository = Some(runtime.operation_repository().await?);
                let staging_bucket = format!(
                    "trellis_operation_staging_{}",
                    runtime.provider_deployment_id
                );
                // Validate the runtime-provisioned staging bucket on the initial
                // generation, then acquire a suitable generation per staging call so
                // staging follows cutover instead of pinning one.
                async_nats::jetstream::new(runtime.client.nats().clone())
                    .get_object_store(&staging_bucket)
                    .await
                    .map_err(|error| {
                        ServiceRuntimeError::Server(Box::new(ServerError::Internal(
                            error.to_string(),
                        )))
                    })?;
                runtime.operation_staging = Some(
                    crate::service::resources::backend::BoundStoreResourceClient::managed_current(
                        runtime.client.transport_generations(),
                        staging_bucket,
                        runtime.client.timeout_ms(),
                    ),
                );
            }
            for name in runtime.resources.store.keys().cloned().collect::<Vec<_>>() {
                let handle = runtime.store_client(&name).await?;
                runtime.store_handles.insert(name, handle);
            }
            Ok(runtime)
        })
        .await
    }
}
