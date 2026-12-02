use super::durable_events::*;
use super::*;

/// Cloneable handle to a connected Trellis service runtime.
#[derive(Clone)]
pub struct ServiceHandle {
    pub(super) transfer_tasks: Arc<crate::service::transfer::TransferTasks>,
    pub(super) client: Arc<TrellisClient>,
    pub(super) transport: crate::service::router::GenerationPin,
    pub(super) service_name: Arc<str>,
    pub(super) binding: CoreBootstrapBinding,
    pub(super) resources: ServiceResourceBindings,
    pub(super) event_listeners: SharedDurableEventListeners,
    pub(super) event_failures: mpsc::UnboundedSender<ServiceRuntimeError>,
    pub(super) auth: LocalAuthVerifier,
    pub(super) event_subscribe_needs: &'static [&'static str],
    pub(super) event_drain: EventDrain,
}

impl std::fmt::Debug for ServiceHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ServiceHandle")
            .field("service_name", &self.service_name)
            .field("binding", &self.binding)
            .finish_non_exhaustive()
    }
}

impl ServiceHandle {
    /// Return the authenticated transport used by generated clients.
    pub fn generated_client(&self) -> crate::generated::Client {
        crate::generated::Client::from_client(Arc::clone(&self.client))
    }

    /// Return the authenticated service session's public key.
    pub fn session_key(&self) -> &str {
        &self.client.auth().session_key
    }

    pub(super) fn client(&self) -> &Arc<TrellisClient> {
        &self.client
    }

    /// Move this service's own authority off `issuer_key_id` before that key
    /// is revoked, so the service can still sign the reply that revokes it.
    /// The Trellis runtime uses this for `Issuers.Revoke`.
    ///
    /// # Errors
    ///
    /// Returns [`ServerError::Internal`] when the authority is still signed by
    /// the key after `timeout`.
    #[doc(hidden)]
    pub async fn release_own_issuer(
        &self,
        issuer_key_id: &str,
        timeout: std::time::Duration,
    ) -> Result<(), ServerError> {
        self.client
            .release_issuer(issuer_key_id, timeout)
            .await
            .map_err(|error| ServerError::Internal(error.to_string()))
    }

    /// The issuer key that signed the own authority this service signs its
    /// replies with, or `None` while it holds no usable authority. The
    /// Trellis runtime checks it as `Issuers.Revoke` commits.
    #[doc(hidden)]
    pub fn own_issuer_key_id(&self) -> Option<String> {
        self.client
            .authorization_owner()
            .own_authority()
            .ok()
            .map(|authority| authority.authority().issuer_key_id.clone())
    }

    /// Return the service instance name used during bootstrap.
    pub fn service_name(&self) -> &str {
        &self.service_name
    }

    /// Return the parsed core bootstrap binding supplied by service bootstrap.
    pub fn binding(&self) -> &CoreBootstrapBinding {
        &self.binding
    }

    /// Return all typed resource bindings resolved during service bootstrap.
    pub fn resources(&self) -> &ServiceResourceBindings {
        &self.resources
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

    /// Return an event publisher backed by the connected Trellis client.
    pub fn event_publisher(&self) -> EventPublisher {
        EventPublisher::new(Arc::clone(self.client()))
    }

    /// Create a typed service-private job for generated participant code.
    ///
    /// A key policy that refuses the job fails with [`JobsError::NotEnqueued`].
    #[doc(hidden)]
    pub async fn generated_create_job<D>(
        &self,
        payload: D::Payload,
    ) -> Result<JobRef<D::Payload, D::Result, D::Update>, JobsError>
    where
        D: JobDescriptor,
    {
        let (manager, queue, _lease) = self.job_manager::<D>().await?;
        let job = manager
            .create(D::QUEUE_TYPE, payload)
            .await
            .map_err(|error| match error {
                crate::jobs::JobManagerError::NotEnqueued(error) => {
                    JobsError::NotEnqueued(error.into())
                }
                error => submit_failure(D::QUEUE_TYPE, &error),
            })?;
        Ok(JobRef::from_runtime(
            job,
            self.client().clone(),
            manager.bindings().clone(),
            queue,
            D::UPDATE_SCHEMA,
        ))
    }

    /// Submit a typed service-private job through its queue's key policy for
    /// generated participant code.
    #[doc(hidden)]
    pub async fn generated_submit_job<D>(
        &self,
        payload: D::Payload,
    ) -> Result<crate::jobs::JobSubmitOutcome<D::Payload, D::Result, D::Update>, JobsError>
    where
        D: JobDescriptor,
    {
        use crate::jobs::manager::JobSubmitOutcome as Submitted;
        use crate::jobs::JobSubmitOutcome;
        let (manager, queue, _lease) = self.job_manager::<D>().await?;
        let job_ref = |job| {
            JobRef::from_runtime(
                job,
                self.client().clone(),
                manager.bindings().clone(),
                queue.clone(),
                D::UPDATE_SCHEMA,
            )
        };
        let identity = |id: String| crate::jobs::JobIdentity {
            service: manager.bindings().service_name.clone(),
            job_type: D::QUEUE_TYPE.to_owned(),
            id,
        };
        Ok(
            match manager
                .submit(D::QUEUE_TYPE, payload)
                .await
                .map_err(|error| submit_failure(D::QUEUE_TYPE, &error))?
            {
                Submitted::Accepted { job, key } => JobSubmitOutcome::Accepted {
                    job_ref: job_ref(job),
                    key,
                },
                Submitted::Rejected(error) => JobSubmitOutcome::Rejected(error.into()),
                Submitted::Coalesced {
                    key,
                    existing_job_id,
                    reason,
                } => JobSubmitOutcome::Coalesced {
                    key,
                    existing: identity(existing_job_id),
                    reason,
                },
                Submitted::Replaced {
                    key,
                    replaced_job_id,
                    job,
                } => JobSubmitOutcome::Replaced {
                    key,
                    replaced: identity(replaced_job_id),
                    job_ref: job_ref(job),
                },
            },
        )
    }

    /// Subscribe to one job's live-only updates by ID for generated participant code.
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
        let schema = D::UPDATE_SCHEMA.ok_or_else(|| JobsError::Message {
            message: format!("jobs queue '{}' does not declare updates", D::QUEUE_TYPE),
        })?;
        let (_, queue, _) = self.job_manager::<D>().await?;
        let lease = self
            .client()
            .transport_generations()
            .acquire_application_published()
            .map_err(|error| JobsError::Message {
                message: error.to_string(),
            })?;
        let waiter = crate::jobs::runtime_ref::NatsJobWaiter::new(
            self.client().clone(),
            lease.nats().clone(),
            queue,
            Duration::from_secs(30),
        );
        let updates = waiter.updates(job_id, schema).await?;
        // The stream keeps the transport it subscribed on.
        Ok(Box::pin(updates.map(move |update| {
            let _ = &lease;
            update
        })))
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
        let binding = self
            .binding
            .jobs_runtime_binding()
            .map_err(|error| JobsError::Message {
                message: error.to_string(),
            })?;
        crate::jobs::manager::prepare_submission::<_, String>(
            &TrellisJobMetaSource,
            &binding.jobs,
            D::QUEUE_TYPE,
            payload,
        )
        .map_err(|error| JobsError::Message {
            message: error.to_string(),
        })
    }

    /// Return a dispatcher that publishes this service's outboxed events and
    /// submits its outboxed jobs; see [`crate::client::dispatch_outbox_once`].
    pub fn outbox_dispatcher(&self) -> ServiceOutboxDispatcher {
        ServiceOutboxDispatcher {
            handle: self.clone(),
        }
    }

    pub(super) async fn job_manager<D>(
        &self,
    ) -> Result<
        (
            JobManager<TrellisJobEventPublisher, TrellisJobMetaSource>,
            crate::jobs::JobsQueueBinding,
            crate::client::TransportLease,
        ),
        JobsError,
    >
    where
        D: JobDescriptor,
    {
        self.job_manager_for(D::QUEUE_TYPE).await
    }

    pub(super) async fn job_manager_for(
        &self,
        queue_type: &str,
    ) -> Result<
        (
            JobManager<TrellisJobEventPublisher, TrellisJobMetaSource>,
            crate::jobs::JobsQueueBinding,
            crate::client::TransportLease,
        ),
        JobsError,
    > {
        let binding = self
            .binding
            .jobs_runtime_binding()
            .map_err(|error| JobsError::Message {
                message: error.to_string(),
            })?;
        let queue = binding
            .jobs
            .queues
            .get(queue_type)
            .cloned()
            .ok_or_else(|| JobsError::Message {
                message: format!("missing jobs queue binding '{}'", queue_type),
            })?;
        let lease = self
            .client()
            .acquire_transport(&[], &[], self.client().transport_deadline())
            .await
            .map_err(|error| JobsError::Message {
                message: error.to_string(),
            })?;
        let publisher = TrellisJobEventPublisher::new(lease.nats().clone());
        let manager = if queue.key_concurrency.is_some() {
            let coordinator = crate::jobs::keys::NatsKeyCoordinator::open_for_service(
                lease.nats().clone(),
                &binding.jobs.namespace,
            )
            .await
            .map_err(|error| JobsError::Message {
                message: error.to_string(),
            })?;
            JobManager::new_with_key_coordinator(
                publisher,
                binding.jobs,
                TrellisJobMetaSource,
                Arc::new(coordinator),
            )
        } else {
            JobManager::new(publisher, binding.jobs, TrellisJobMetaSource)
        };
        // The manager publishes on this generation's connection, so the caller
        // holds the lease until its submission has finished.
        Ok((manager, queue, lease))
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
        listen_event_with_bindings::<D, _, _>(self, self.auth.api_id(), handler, options).await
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
        listen_event_with_bindings::<D, _, _>(self, event_api_id, handler, options).await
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

    /// Subscribe and run an upload transfer endpoint backed by the connected NATS client.
    pub async fn spawn_upload_transfer_endpoint_with_progress<C, F>(
        &self,
        session: UploadTransferSession,
        store: C,
        on_progress: F,
    ) -> Result<(), ServerError>
    where
        C: StoreResourceClient,
        F: Fn(OperationTransferProgress) + Send + Sync + 'static,
    {
        let lease = match self.transport.lease() {
            Some(lease) => lease.clone(),
            None => self
                .client()
                .acquire_transport(&[], &[], self.client().transport_deadline())
                .await
                .map_err(|error| ServerError::Internal(error.to_string()))?,
        };
        let completion = spawn_upload_transfer_endpoint_with_progress_and_completion(
            Arc::clone(&self.client),
            session,
            store,
            lease,
            on_progress,
        )
        .await?;
        self.transfer_tasks
            .own(tokio::spawn(async move {
                completion.completed().await.map(|_| ())
            }))
            .await?;
        Ok(())
    }

    /// Subscribe and run an upload transfer endpoint that can be awaited until durable storage.
    pub async fn spawn_upload_transfer_endpoint_with_completion<C>(
        &self,
        session: UploadTransferSession,
        store: C,
    ) -> Result<UploadTransferCompletion, ServerError>
    where
        C: StoreResourceClient,
    {
        let lease = match self.transport.lease() {
            Some(lease) => lease.clone(),
            None => self
                .client()
                .acquire_transport(&[], &[], self.client().transport_deadline())
                .await
                .map_err(|error| ServerError::Internal(error.to_string()))?,
        };
        spawn_upload_transfer_endpoint_with_completion(
            Arc::clone(&self.client),
            session,
            store,
            lease,
        )
        .await
    }

    /// Run a download on the request's accepting generation, retaining it until
    /// completion, cancellation, or expiry. Outside a handler, use the current generation.
    pub async fn spawn_download_transfer_endpoint<C>(
        &self,
        plan: DownloadTransferGrantPlan,
        store: C,
    ) -> Result<(), ServerError>
    where
        C: StoreResourceClient,
    {
        let lease = match self.transport.lease() {
            Some(lease) => lease.clone(),
            None => self
                .client()
                .acquire_transport(&[], &[], self.client().transport_deadline())
                .await
                .map_err(|error| ServerError::Internal(error.to_string()))?,
        };
        let task =
            spawn_download_transfer_endpoint(Arc::clone(&self.client), plan, store, lease).await?;
        self.transfer_tasks.own(task).await?;
        Ok(())
    }

    /// Run a download whose bytes come from `reader`, on the request's
    /// accepting generation, retaining it until completion, cancellation, or
    /// expiry. Plan it with
    /// [`ServiceHandlerContext::plan_stream_download_transfer`].
    pub async fn spawn_stream_download_endpoint<R>(
        &self,
        plan: DownloadTransferGrantPlan,
        reader: R,
    ) -> Result<(), ServerError>
    where
        R: tokio::io::AsyncRead + Unpin + Send + 'static,
    {
        let lease = match self.transport.lease() {
            Some(lease) => lease.clone(),
            None => self
                .client()
                .acquire_transport(&[], &[], self.client().transport_deadline())
                .await
                .map_err(|error| ServerError::Internal(error.to_string()))?,
        };
        let task = crate::service::transfer::spawn_stream_download_endpoint(
            Arc::clone(&self.client),
            plan,
            reader,
            lease,
        )
        .await?;
        self.transfer_tasks.own(task).await?;
        Ok(())
    }
}

/// High-level context for one verified live Live handler invocation.
///
/// Embeds the ordinary [`ServiceHandlerContext`] unchanged and adds the source
/// scope's cancellation token. The token has no authority constructor exposed
/// to applications.
#[derive(Debug, Clone)]
pub struct ServiceLiveHandlerContext {
    /// Ordinary service handler context for this invocation.
    pub context: ServiceHandlerContext,
    /// Cancellation for this Live source scope.
    pub cancellation: crate::live::LiveCancellation,
}

/// Delivers a service's outboxed events and jobs through its own bindings.
#[derive(Clone)]
pub struct ServiceOutboxDispatcher {
    pub(super) handle: ServiceHandle,
}

impl std::fmt::Debug for ServiceOutboxDispatcher {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ServiceOutboxDispatcher")
            .finish_non_exhaustive()
    }
}

impl crate::client::OutboxDispatcher for ServiceOutboxDispatcher {
    type Error = String;

    async fn publish_event(
        &self,
        event: crate::client::PreparedTrellisEvent,
    ) -> Result<(), String> {
        self.handle
            .client()
            .publish_prepared(&event)
            .await
            .map_err(|error| error.to_string())
    }

    async fn dispatch_job(
        &self,
        job: crate::jobs::PreparedJobSubmission,
    ) -> Result<crate::jobs::OutboxJobOutcome, String> {
        use crate::jobs::manager::JobSubmitOutcome as Submitted;
        use crate::jobs::{JobIdentity, JobManagerError, OutboxJobOutcome};
        let job_id = job.job_id().to_owned();
        let queue_type = job.queue().to_owned();
        let binding = self
            .handle
            .binding
            .jobs_runtime_binding()
            .map_err(|error| error.to_string())?;
        if !binding.jobs.queues.contains_key(&queue_type) {
            return Ok(OutboxJobOutcome::Invalid {
                job_id,
                error: format!("this service has no jobs queue '{queue_type}'"),
            });
        }
        let identity = |id: String| JobIdentity {
            service: binding.jobs.service_name.clone(),
            job_type: queue_type.clone(),
            id,
        };
        // A dispatcher that crashed before marking its record comes back with a
        // job that may have finished and freed its key slot. Admitting it again
        // would reserve a slot that no delivery ever clears.
        let keyed = binding.jobs.queues[&queue_type].key_concurrency.is_some();
        let created = keyed
            && crate::jobs::history::read(self.handle.client(), &queue_type, &job_id)
                .await
                .map_err(|error| error.to_string())?
                .iter()
                .any(|(_, event)| event.event_type == crate::jobs::types::JobEventType::Created);
        let (manager, _, _lease) = self
            .handle
            .job_manager_for(&queue_type)
            .await
            .map_err(|error| error.to_string())?;
        let submitted = if created {
            manager.already_admitted(job)
        } else {
            manager.dispatch_prepared(job).await
        };
        Ok(match submitted {
            Ok(Submitted::Accepted { job, key }) => OutboxJobOutcome::Accepted {
                job: identity(job.id),
                key,
            },
            Ok(Submitted::Rejected(error)) => OutboxJobOutcome::Rejected {
                job: identity(job_id),
                error: error.into(),
            },
            Ok(Submitted::Coalesced {
                key,
                existing_job_id,
                ..
            }) => OutboxJobOutcome::Coalesced {
                job: identity(job_id),
                key,
                existing: identity(existing_job_id),
            },
            Ok(Submitted::Replaced {
                key,
                replaced_job_id,
                job,
            }) => OutboxJobOutcome::Replaced {
                job: identity(job.id),
                key,
                replaced: identity(replaced_job_id),
            },
            Err(
                error @ (JobManagerError::InvalidTimestamp { .. }
                | JobManagerError::KeyDerivation(_)
                | JobManagerError::SerializePayload(_)),
            ) => OutboxJobOutcome::Invalid {
                job_id,
                error: error.to_string(),
            },
            Err(error) => return Err(error.to_string()),
        })
    }
}

/// Per-request handler context with request metadata and a cloneable service handle.
#[derive(Debug, Clone)]
pub struct ServiceHandlerContext {
    pub(super) request: RequestContext,
    pub(super) handle: ServiceHandle,
    pub(super) download_allowed: bool,
}

impl ServiceHandlerContext {
    /// Build a handler context from low-level request metadata and a service handle.
    pub fn new(request: RequestContext, mut handle: ServiceHandle) -> Self {
        handle.transport = request.transport.clone();
        Self {
            request,
            handle,
            download_allowed: false,
        }
    }

    /// Return low-level request metadata, including caller and tracing fields.
    pub fn request(&self) -> &RequestContext {
        &self.request
    }

    /// Return the cloneable service handle for outbound calls and bindings.
    pub fn handle(&self) -> &ServiceHandle {
        &self.handle
    }

    /// Plan a download transfer using this request's authenticated caller and service bindings.
    pub fn plan_download_transfer(
        &self,
        store: &str,
        transfer_id: &str,
        expires_at: &str,
        info: crate::service::FileTransferInfo,
    ) -> Result<DownloadTransferGrantPlan, ServerError> {
        self.plan_download(Some(store), transfer_id, expires_at, info)
    }

    /// Plan a download whose bytes come from a provider reader, not a store.
    ///
    /// `info` must declare the exact size and SHA-256 digest the reader will
    /// produce; the grant binds them, and different bytes fail the transfer.
    /// Serve the plan with [`ServiceHandle::spawn_stream_download_endpoint`].
    pub fn plan_stream_download_transfer(
        &self,
        transfer_id: &str,
        expires_at: &str,
        info: crate::service::FileTransferInfo,
    ) -> Result<DownloadTransferGrantPlan, ServerError> {
        self.plan_download(None, transfer_id, expires_at, info)
    }

    pub(super) fn plan_download(
        &self,
        store: Option<&str>,
        transfer_id: &str,
        expires_at: &str,
        info: crate::service::FileTransferInfo,
    ) -> Result<DownloadTransferGrantPlan, ServerError> {
        if !self.download_allowed {
            return Err(ServerError::Internal(
                "RPC descriptor does not declare a download transfer".to_owned(),
            ));
        }
        let session_key = self
            .request
            .caller
            .as_ref()
            .map(|caller| caller.session_public_key.as_str())
            .ok_or_else(|| ServerError::MissingSessionKey {
                subject: self.request.subject.clone(),
            })?;
        crate::service::plan_download_transfer_grant(crate::service::TransferDownloadGrantArgs {
            admission: &self.request,
            service_name: self.handle.service_name(),
            session_key,
            service_session_key: self.handle.session_key(),
            provider_connection_id: &self
                .handle
                .client()
                .own_connection_id()
                .map_err(|error| ServerError::Internal(error.to_string()))?,
            consumer_connection_id: &self
                .request
                .caller
                .as_ref()
                .ok_or_else(|| ServerError::MissingSessionKey {
                    subject: self.request.subject.clone(),
                })?
                .runtime_id,
            resources: self.handle.resources(),
            store,
            transfer_id,
            expires_at,
            max_payload: self.handle.transport.lease().map_or_else(
                || self.handle.client().nats().server_info().max_payload as u64,
                |lease| lease.nats().server_info().max_payload as u64,
            ),
            info,
        })
    }

    /// Consume this context into the low-level request metadata.
    pub fn into_request_context(self) -> RequestContext {
        self.request
    }
}
