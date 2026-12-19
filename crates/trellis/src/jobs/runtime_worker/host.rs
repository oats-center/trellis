use super::loop_exec::*;
use super::*;

/// Start a first-class worker host from a resolved runtime binding.
pub async fn start_worker_host_from_binding<PF, P, MF, M, H, Fut, E>(
    nats: async_nats::Client,
    binding: JobsRuntimeBinding,
    instance_id: String,
    publisher_factory: PF,
    meta_factory: MF,
    handler: H,
    options: WorkerHostOptions,
) -> Result<WorkerHostHandle, WorkerHostError>
where
    PF: Fn() -> P + Clone + Send + Sync + 'static,
    P: JobEventPublisher + Send + Sync + 'static,
    P::Error: std::fmt::Display,
    MF: Fn(&str, u32) -> M + Clone + Send + Sync + 'static,
    M: JobMetaSource + Send + Sync + 'static,
    H: Fn(ActiveJob<P, M>) -> Fut + Clone + Send + Sync + 'static,
    Fut: Future<Output = Result<Value, JobProcessError<E>>> + Send + 'static,
    E: ToString + Send + 'static,
{
    let queue_types = selected_queue_types(&binding, options.queue_types.as_deref())?;
    let queue_concurrency = queue_types
        .iter()
        .map(|queue_type| {
            let concurrency = options
                .queue_concurrency
                .get(queue_type)
                .copied()
                .unwrap_or(1);
            if concurrency == 0 {
                Err(WorkerHostError::InvalidConcurrency {
                    queue_type: queue_type.clone(),
                    concurrency,
                })
            } else {
                Ok((queue_type.clone(), concurrency))
            }
        })
        .collect::<Result<BTreeMap<_, _>, _>>()?;
    for queue_type in &queue_types {
        binding.jobs.queues.get(queue_type).ok_or_else(|| {
            WorkerHostError::MissingQueueBinding {
                queue_type: queue_type.clone(),
            }
        })?;
    }

    let jetstream = jetstream::new(nats.clone());
    let prepared_workers =
        prepare_workers(&jetstream, &binding, &queue_types, &queue_concurrency).await?;

    let cancellation = JobCancellationToken::new();
    let mut heartbeats = Vec::new();
    for queue_type in &queue_types {
        heartbeats.push(
            start_worker_heartbeat_loop(
                nats.clone(),
                WorkerHeartbeatOptions {
                    service: binding.jobs.service_name.clone(),
                    subject_service: binding.jobs.namespace.clone(),
                    job_type: queue_type.clone(),
                    instance_id: instance_id.clone(),
                    concurrency: Some(queue_concurrency[queue_type]),
                    version: options.version.clone(),
                    interval: options.heartbeat_interval,
                },
            )
            .await?,
        );
    }
    let mut workers = Vec::new();
    let cancellation_registry = ActiveJobCancellationRegistry::new();
    for (queue_type, worker_index, queue, lifecycle_stream, consumer) in prepared_workers {
        let worker_nats = nats.clone();
        let worker_publisher = publisher_factory.clone()();
        let worker_meta = meta_factory.clone()(&queue_type, worker_index);
        let worker_handler = handler.clone();
        let worker_cancellation = cancellation.clone();
        let worker_cancellation_registry = cancellation_registry.clone();
        let worker_jobs = binding.jobs.clone();
        let task = tokio::spawn(async move {
            let manager = JobManager::new(worker_publisher, worker_jobs, worker_meta);
            run_prepared_queue_worker_with_cancellation(
                worker_nats,
                WorkerLoopResources {
                    history_client: None,
                    consumer,
                    lifecycle_stream,
                    queue,
                    manager,
                    cancellation: worker_cancellation,
                    cancellation_registry: worker_cancellation_registry,
                    key_coordinator: None,
                    _lease: None,
                    retire: None,
                    stopping: None,
                    single_receive: false,
                },
                worker_handler,
            )
            .await
        });
        workers.push(WorkerTaskHandle {
            queue_type,
            worker_index,
            task,
        });
    }

    Ok(WorkerHostHandle {
        cancellation,
        heartbeats,
        workers,
        intake: None,
        intake_owner: None,
        manager: None,
    })
}

pub(super) fn selected_queue_types(
    binding: &JobsRuntimeBinding,
    requested: Option<&[String]>,
) -> Result<Vec<String>, WorkerHostError> {
    match requested {
        Some(queue_types) => queue_types
            .iter()
            .map(|queue_type| {
                if binding.jobs.queues.contains_key(queue_type) {
                    Ok(queue_type.clone())
                } else {
                    Err(WorkerHostError::MissingQueueBinding {
                        queue_type: queue_type.clone(),
                    })
                }
            })
            .collect(),
        None => {
            let mut queue_types = binding.jobs.queues.keys().cloned().collect::<Vec<_>>();
            queue_types.sort();
            Ok(queue_types)
        }
    }
}

pub(super) fn map_ack_error(error: async_nats::Error) -> RuntimeWorkerError {
    RuntimeWorkerError::Ack(error.to_string())
}

pub(super) async fn ensure_worker_consumer(
    jetstream: &jetstream::Context,
    work_stream: &str,
    queue: &JobsQueueBinding,
) -> Result<consumer::PullConsumer, RuntimeWorkerError> {
    let consumer = jetstream
        .get_consumer_from_stream(&queue.consumer_name, work_stream)
        .await
        .map_err(|error| RuntimeWorkerError::Consumer {
            consumer: queue.consumer_name.clone(),
            subject: queue.work_subject.clone(),
            details: error.to_string(),
        })?;
    if let Some(details) = worker_consumer_mismatch(consumer.cached_info(), queue) {
        return Err(RuntimeWorkerError::Consumer {
            consumer: queue.consumer_name.clone(),
            subject: queue.work_subject.clone(),
            details,
        });
    }
    Ok(consumer)
}

pub(super) fn worker_consumer_mismatch(
    info: &consumer::Info,
    queue: &JobsQueueBinding,
) -> Option<String> {
    let config = &info.config;
    if config.durable_name.as_deref() != Some(queue.consumer_name.as_str()) {
        return Some(format!(
            "stale consumer durable {:?}, expected {:?}",
            config.durable_name, queue.consumer_name
        ));
    }
    if config.filter_subject != queue.work_subject {
        return Some(format!(
            "stale consumer filter subject {:?}, expected {:?}",
            config.filter_subject, queue.work_subject
        ));
    }
    if config.ack_policy != consumer::AckPolicy::Explicit {
        return Some(format!(
            "stale consumer ack policy {:?}, expected explicit",
            config.ack_policy
        ));
    }
    let expected_ack_wait = expected_consumer_ack_wait(queue);
    if config.ack_wait != expected_ack_wait {
        return Some(format!(
            "stale consumer ack wait {:?}, expected {:?}",
            config.ack_wait, expected_ack_wait
        ));
    }
    // Broker delivery must outlive application attempts until the execution owner
    // finishes reconciliation, including after repeated worker crashes.
    if config.max_deliver != -1 {
        return Some(format!(
            "stale consumer max deliver {}, expected unlimited (-1) for \
            execution-owner reconciliation",
            config.max_deliver
        ));
    }
    let expected_backoff = queue
        .backoff_ms
        .iter()
        .copied()
        .map(Duration::from_millis)
        .collect::<Vec<_>>();
    if config.backoff != expected_backoff {
        return Some(format!(
            "stale consumer backoff {:?}, expected {:?}",
            config.backoff, expected_backoff
        ));
    }
    None
}

pub(super) fn expected_consumer_ack_wait(queue: &JobsQueueBinding) -> Duration {
    Duration::from_millis(
        queue
            .backoff_ms
            .iter()
            .copied()
            .min()
            .unwrap_or(queue.ack_wait_ms),
    )
}

pub(super) fn progress_ack_interval(queue: &JobsQueueBinding) -> Duration {
    Duration::from_millis((expected_consumer_ack_wait(queue).as_millis() as u64 / 3).max(1))
}

pub(super) async fn lifecycle_stream(
    jetstream: &jetstream::Context,
) -> Result<stream::Stream<()>, RuntimeWorkerError> {
    jetstream
        .get_stream_no_info(JOBS_STREAM)
        .await
        .map_err(|error| RuntimeWorkerError::LifecycleStream {
            stream: JOBS_STREAM.to_string(),
            details: error.to_string(),
        })
}

pub(super) async fn stream_work_decision(
    lifecycle_stream: &stream::Stream<()>,
    publish_prefix: &str,
    work: &mut Job,
    work_sequence: u64,
    work_event_type: JobEventType,
    history_client: Option<&crate::client::TrellisClient>,
) -> Result<ProjectedWorkDecision, RuntimeWorkerError> {
    let mut transitions = if let Some(client) = history_client {
        crate::jobs::history::read(client, &work.job_type, &work.id, Some(&work.context))
            .await
            .map_err(|error| match error {
                crate::jobs::history::HistoryReadError::Read(details) => {
                    RuntimeWorkerError::LifecycleRead {
                        stream: JOBS_STREAM.into(),
                        subject: format!("{publish_prefix}.{}.*", work.id),
                        details,
                    }
                }
                crate::jobs::history::HistoryReadError::Decode { sequence, details } => {
                    RuntimeWorkerError::LifecycleDecode {
                        stream: JOBS_STREAM.into(),
                        subject: format!("{publish_prefix}.{}.* (seq {sequence})", work.id),
                        details,
                    }
                }
            })?
    } else {
        let canonical = job_event_subject(
            &work.service,
            &work.job_type,
            &work.id,
            JobEventType::Created,
        );
        let mut subjects = vec![
            format!("{publish_prefix}.{}.*", work.id),
            format!(
                "{}.*",
                canonical
                    .rsplit_once('.')
                    .expect("event subject has type")
                    .0
            ),
        ];
        subjects.sort();
        subjects.dedup();
        let mut watermark = 0;
        for subject in &subjects {
            if let Some(last) = latest_lifecycle_message(lifecycle_stream, subject)
                .await
                .map_err(|details| RuntimeWorkerError::LifecycleRead {
                    stream: JOBS_STREAM.to_owned(),
                    subject: subject.clone(),
                    details,
                })?
            {
                watermark = watermark.max(last.sequence);
            }
        }
        // Keep observation volume out of recovery. Scan transition subjects in
        // parallel, then apply the accepted-state fold in broker sequence order.
        let mut scans = FuturesUnordered::new();
        for prefix in subjects {
            let prefix = prefix.strip_suffix(".*").expect("job wildcard subject");
            for event_type in [
                JobEventType::Created,
                JobEventType::Retried,
                JobEventType::Started,
                JobEventType::Retry,
                JobEventType::Completed,
                JobEventType::Failed,
                JobEventType::Cancelled,
                JobEventType::Expired,
                JobEventType::Skipped,
                JobEventType::Stale,
                JobEventType::Dead,
                JobEventType::Dismissed,
            ] {
                let subject = format!("{prefix}.{}", event_type.as_token());
                scans.push(async move {
                    let mut transitions = Vec::new();
                    let mut sequence = 1;
                    while sequence <= watermark {
                        let message = match lifecycle_stream
                            .direct_get_next_for_subject(&subject, Some(sequence))
                            .await
                        {
                            Ok(message) => message,
                            Err(error) if error.kind() == stream::DirectGetErrorKind::NotFound => {
                                break
                            }
                            Err(error) => {
                                return Err(RuntimeWorkerError::LifecycleRead {
                                    stream: JOBS_STREAM.to_string(),
                                    subject: subject.clone(),
                                    details: error.to_string(),
                                })
                            }
                        };
                        sequence = message.sequence + 1;
                        if message.sequence > watermark {
                            break;
                        }
                        let event = serde_json::from_slice::<JobEvent>(&message.payload).map_err(
                            |error| RuntimeWorkerError::LifecycleDecode {
                                stream: JOBS_STREAM.to_string(),
                                subject: subject.clone(),
                                details: error.to_string(),
                            },
                        )?;
                        transitions.push((message.sequence, event));
                    }
                    Ok::<_, RuntimeWorkerError>(transitions)
                });
            }
        }
        let mut transitions = Vec::new();
        while let Some(scan) = scans.next().await {
            transitions.extend(scan?.into_iter().filter(|(_, event)| {
                event.service == work.service
                    && event.job_type == work.job_type
                    && event.job_id == work.id
            }));
        }
        transitions
    };
    transitions.retain(|(_, event)| {
        event.service == work.service && event.job_type == work.job_type && event.job_id == work.id
    });
    transitions.sort_by_key(|(sequence, _)| *sequence);
    let mut current: Option<Job> = None;
    let mut run_sequence = None;
    let mut run_type = JobEventType::Created;
    for (sequence, event) in transitions {
        if matches!(
            event.event_type,
            JobEventType::Progress
                | JobEventType::Logged
                | JobEventType::Heartbeat
                | JobEventType::StaleCompletionIgnored
                | JobEventType::Waiting
                | JobEventType::Resumed
        ) {
            continue;
        }
        let opens_run = (current.is_none() && event.event_type == JobEventType::Created)
            || (event.event_type == JobEventType::Retried
                && current.as_ref().is_some_and(|job| {
                    matches!(
                        job.state,
                        crate::jobs::types::JobState::Failed | crate::jobs::types::JobState::Dead
                    ) && event.previous_state == Some(job.state)
                }));
        current = reduce_job_event(current.as_ref(), &event);
        if opens_run && current.is_some() {
            run_sequence = Some(sequence);
            run_type = event.event_type;
        }
    }
    if run_sequence.is_some()
        && (run_type != work_event_type
            || (run_sequence != Some(work_sequence)
                && (run_type == JobEventType::Retried
                    || !current
                        .as_ref()
                        .is_some_and(|job| crate::jobs::projection::is_terminal(job.state)))))
    {
        return Ok(ProjectedWorkDecision::OldRunAck);
    }
    if let Some(current) = current {
        *work = current;
    }
    Ok(if crate::jobs::projection::is_terminal(work.state) {
        ProjectedWorkDecision::SkipAck
    } else {
        ProjectedWorkDecision::Process
    })
}

pub(super) fn ack_action_for_outcome<TResult>(
    outcome: Option<&JobProcessOutcome<TResult>>,
    backoff_ms: &[u64],
) -> WorkerAckAction {
    match outcome {
        Some(JobProcessOutcome::Retry { tries, .. }) => {
            WorkerAckAction::Nak(Duration::from_millis(retry_delay_ms(*tries, backoff_ms)))
        }
        // Failed cleanup can repeat indefinitely, so its delay grows.
        Some(JobProcessOutcome::Interrupted { tries }) => {
            let attempts = backoff_ms.len() as u64 + 1;
            let doublings = tries.saturating_sub(attempts + 1).min(6) as u32;
            WorkerAckAction::Nak(Duration::from_secs((5_u64 << doublings).min(300)))
        }
        Some(JobProcessOutcome::StaleCompletionIgnored { .. }) => {
            WorkerAckAction::Nak(Duration::from_secs(5))
        }
        Some(JobProcessOutcome::Completed { .. })
        | Some(JobProcessOutcome::Cancelled { .. })
        | Some(JobProcessOutcome::Failed { .. })
        | Some(JobProcessOutcome::Expired { .. })
        | Some(JobProcessOutcome::Dead { .. })
        | Some(JobProcessOutcome::Stale { .. })
        | None => WorkerAckAction::Ack,
    }
}

pub(super) fn retry_delay_ms(delivery: u64, backoff_ms: &[u64]) -> u64 {
    const DEFAULT_BACKOFF_MS: [u64; 4] = [5_000, 30_000, 120_000, 600_000];
    let schedule = if backoff_ms.is_empty() {
        DEFAULT_BACKOFF_MS.as_slice()
    } else {
        backoff_ms
    };
    let index = usize::try_from(delivery.saturating_sub(1)).unwrap_or(usize::MAX);
    schedule
        .get(index)
        .copied()
        .or_else(|| schedule.last().copied())
        .unwrap_or(5_000)
}

pub(super) async fn latest_lifecycle_message(
    lifecycle_stream: &stream::Stream<()>,
    subject: &str,
) -> Result<Option<async_nats::jetstream::message::StreamMessage>, String> {
    match lifecycle_stream.direct_get_last_for_subject(subject).await {
        Ok(message) => Ok(Some(message)),
        Err(error) if error.kind() == stream::DirectGetErrorKind::NotFound => Ok(None),
        Err(error) => Err(format!("read job lifecycle: {error}")),
    }
}

/// One prepared queue worker: its queue identity, lifecycle stream, and durable
/// consumer opened on the receiving generation.
type PreparedWorker = (
    String,
    u32,
    JobsQueueBinding,
    stream::Stream<()>,
    consumer::PullConsumer,
);

/// Open every durable worker consumer for `binding` on one generation's
/// connection. The durable consumer identity is unchanged; only the physical
/// connection it is opened on follows the generation.
pub(super) async fn prepare_workers(
    jetstream: &jetstream::Context,
    binding: &JobsRuntimeBinding,
    queue_types: &[String],
    queue_concurrency: &BTreeMap<String, u32>,
) -> Result<Vec<PreparedWorker>, WorkerHostError> {
    let mut prepared = Vec::new();
    for queue_type in queue_types {
        let queue = binding.jobs.queues.get(queue_type).ok_or_else(|| {
            WorkerHostError::MissingQueueBinding {
                queue_type: queue_type.clone(),
            }
        })?;
        for worker_index in 0..queue_concurrency[queue_type] {
            let lifecycle_stream = lifecycle_stream(jetstream).await.map_err(|error| {
                WorkerHostError::WorkerStartup {
                    queue_type: queue_type.clone(),
                    details: error.to_string(),
                }
            })?;
            let consumer = ensure_worker_consumer(jetstream, &binding.work_stream, queue)
                .await
                .map_err(|error| WorkerHostError::WorkerStartup {
                    queue_type: queue_type.clone(),
                    details: error.to_string(),
                })?;
            prepared.push((
                queue_type.clone(),
                worker_index,
                queue.clone(),
                lifecycle_stream,
                consumer,
            ));
        }
    }
    Ok(prepared)
}

/// Immutable broker sources prepared for one generation. No pull is opened by
/// preparation, and no lifetime lease is retained by the descriptor.
pub(super) struct JobsWorkerIngress {
    generation_id: u64,
    retire: tokio::sync::watch::Sender<bool>,
    queues: BTreeMap<String, (JobsQueueBinding, stream::Stream<()>, consumer::PullConsumer)>,
    key_coordinators: BTreeMap<String, Option<NatsKeyCoordinator>>,
    nats: async_nats::Client,
    // Raw subscriptions hold no generation lease and outlive individual receives.
    cancellation_listeners: std::sync::Mutex<Vec<AbortWorkerTask>>,
    reservations: std::sync::Mutex<usize>,
    drained: tokio::sync::Notify,
    forced: JobCancellationToken,
}

impl JobsWorkerIngress {
    fn retire(&self) {
        let _reservations = self.reservations.lock().unwrap_or_else(|e| e.into_inner());
        self.retire.send_replace(true);
    }

    fn is_finished(&self) -> bool {
        *self.reservations.lock().unwrap_or_else(|e| e.into_inner()) == 0
    }

    /// Stop new intake on every worker and await each accepted job through its
    /// final ack/nak before the leases release.
    async fn shutdown(&self) {
        self.retire();
        loop {
            let notified = self.drained.notified();
            if self.is_finished() {
                return;
            }
            notified.await;
        }
    }

    /// Dispose only this source; forced loss cancels its receiving work without
    /// aborting the persistent slots or borrowing another generation for ack.
    fn dispose(&self) {
        self.retire();
        self.forced.cancel_for_lease_loss();
        self.cancellation_listeners
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
    }
}

/// RAII handle the manager holds for one generation's jobs intake.
///
/// Dropping the handle disposes the ingress even while the owner keeps its own
/// `Arc` for bookkeeping and shutdown, so a failed or cancelled adoption always
/// stops the intake it started without relying on the final `Arc` drop.
pub(super) struct JobsWorkerIngressHandle {
    ingress: Arc<JobsWorkerIngress>,
}

impl Drop for JobsWorkerIngressHandle {
    fn drop(&mut self) {
        self.ingress.dispose();
    }
}

impl GenerationIntakeHandle for JobsWorkerIngressHandle {
    fn retire(&self, _reason: GenerationIntakeRetireReason) {
        self.ingress.retire();
    }

    fn intake_stopped(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            self.ingress.shutdown().await;
        })
    }

    fn dispose(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            // Release the generation's worker intake without awaiting accepted
            // jobs; the graceful path only reaches here after `intake_stopped`.
            self.ingress.dispose();
        })
    }
}

/// First wait after a failed receive; it doubles up to [`WORKER_RETRY_MAX`].
const WORKER_RETRY_MIN: Duration = Duration::from_millis(100);
const WORKER_RETRY_MAX: Duration = Duration::from_secs(5);

/// The logical service job worker host's generation-following intake owner.
///
/// One owner spans the host's whole life: it installs broker-ready durable
/// consumer intake on each adopted generation and retires the previous
/// generation's intake when that generation is superseded, so there is exactly
/// one logical worker host and no per-generation registration of it.
pub(super) struct JobsWorkerIntake<PF, P, MF, M, H, Fut, E>
where
    PF: Fn(async_nats::Client) -> P + Clone + Send + Sync + 'static,
    P: JobEventPublisher + Send + Sync + 'static,
    P::Error: std::fmt::Display,
    MF: Fn(&str, u32) -> M + Clone + Send + Sync + 'static,
    M: JobMetaSource + Send + Sync + 'static,
    H: Fn(ActiveJob<P, M>) -> Fut + Clone + Send + Sync + 'static,
    Fut: Future<Output = Result<Value, JobProcessError<E>>> + Send + 'static,
    E: ToString + Send + 'static,
{
    jobs: Arc<crate::jobs::JobsBinding>,
    work_stream: String,
    queue_types: Vec<String>,
    queue_concurrency: BTreeMap<String, u32>,
    publisher_factory: PF,
    meta_factory: MF,
    handler: H,
    cancellation: JobCancellationToken,
    cancellation_registry: ActiveJobCancellationRegistry,
    /// Fixed slots are the sole per-queue receive and processing budget.
    logical_workers: usize,
    installed: std::sync::Mutex<BTreeMap<u64, Arc<JobsWorkerIngress>>>,
    sources_changed: tokio::sync::Notify,
    tasks: std::sync::Mutex<Vec<tokio::task::JoinHandle<()>>>,
    manager: crate::client::TransportGenerationManager,
    history_client: Arc<crate::client::TrellisClient>,
    /// Set once the host is draining or stopped, so no later candidate can
    /// resurrect it and a job pulled after that goes straight back.
    stopped: Arc<AtomicBool>,
    /// Turns true once the service serves; no slot takes a job before.
    serving: tokio::sync::watch::Receiver<bool>,
    /// The first unexpected worker failure, surfaced to `join`.
    failure: Arc<tokio::sync::Notify>,
    failure_message: Arc<std::sync::Mutex<Option<String>>>,
}

impl<PF, P, MF, M, H, Fut, E> JobsWorkerIntake<PF, P, MF, M, H, Fut, E>
where
    PF: Fn(async_nats::Client) -> P + Clone + Send + Sync + 'static,
    P: JobEventPublisher + Send + Sync + 'static,
    P::Error: std::fmt::Display,
    MF: Fn(&str, u32) -> M + Clone + Send + Sync + 'static,
    M: JobMetaSource + Send + Sync + 'static,
    H: Fn(ActiveJob<P, M>) -> Fut + Clone + Send + Sync + 'static,
    Fut: Future<Output = Result<Value, JobProcessError<E>>> + Send + 'static,
    E: ToString + Send + 'static,
{
    async fn install(
        &self,
        generation: Arc<TransportGeneration>,
    ) -> Result<Arc<JobsWorkerIngress>, WorkerHostError> {
        let lease = generation
            .lease()
            .ok_or_else(|| WorkerHostError::WorkerStartup {
                queue_type: "<all>".to_string(),
                details: "transport generation is closed; jobs intake was not installed"
                    .to_string(),
            })?;
        let nats = lease.nats().clone();
        let jetstream = jetstream::new(nats.clone());
        let mut queues = BTreeMap::new();
        let mut key_coordinators = BTreeMap::new();
        let mut cancellation_listeners = Vec::new();
        for queue_type in &self.queue_types {
            let queue = self.jobs.queues[queue_type].clone();
            let lifecycle = lifecycle_stream(&jetstream).await.map_err(|error| {
                WorkerHostError::WorkerStartup {
                    queue_type: queue_type.clone(),
                    details: error.to_string(),
                }
            })?;
            let consumer = ensure_worker_consumer(&jetstream, &self.work_stream, &queue)
                .await
                .map_err(|error| WorkerHostError::WorkerStartup {
                    queue_type: queue_type.clone(),
                    details: error.to_string(),
                })?;
            let key_coordinator = if queue.key_concurrency.is_some() {
                let coordinator = lease
                    .job_keys(&self.jobs.namespace)
                    .await
                    .map_err(|error| WorkerHostError::WorkerStartup {
                        queue_type: queue_type.clone(),
                        details: error.to_string(),
                    })?;
                Some((*coordinator).clone())
            } else {
                None
            };
            cancellation_listeners.push(
                prepare_cancellation_listener(
                    &nats,
                    &queue,
                    self.cancellation_registry.clone(),
                    self.cancellation.clone(),
                )
                .await
                .map_err(|error| WorkerHostError::WorkerStartup {
                    queue_type: queue_type.clone(),
                    details: error.to_string(),
                })?,
            );
            key_coordinators.insert(queue_type.clone(), key_coordinator);
            queues.insert(queue_type.clone(), (queue, lifecycle, consumer));
        }
        // Every replacement listener is broker-ready before candidate adoption
        // completes. RAII aborts all listeners if preparation fails or is dropped.
        nats.flush()
            .await
            .map_err(|error| WorkerHostError::WorkerStartup {
                queue_type: "<all>".into(),
                details: error.to_string(),
            })?;
        let (retire, _) = tokio::sync::watch::channel(false);
        // Only preparation owns this base lease. The descriptor does not keep its
        // generation alive; each issued receive acquires its own published lease.
        Ok(Arc::new(JobsWorkerIngress {
            generation_id: lease.generation_id(),
            retire,
            queues,
            key_coordinators,
            nats,
            cancellation_listeners: std::sync::Mutex::new(cancellation_listeners),
            reservations: std::sync::Mutex::new(0),
            drained: tokio::sync::Notify::new(),
            forced: JobCancellationToken::new(),
        }))
    }

    fn start_slots(self: &Arc<Self>) {
        let mut tasks = self.tasks.lock().unwrap_or_else(|e| e.into_inner());
        for queue_type in &self.queue_types {
            for worker_index in 0..self.queue_concurrency[queue_type] {
                let owner = Arc::clone(self);
                let queue_type = queue_type.clone();
                // Metadata identity persists across receives and generations.
                let meta = Arc::new((self.meta_factory)(&queue_type, worker_index));
                tasks.push(tokio::spawn(async move {
                    let mut serving = owner.serving.clone();
                    tokio::select! {
                        _ = owner.cancellation.cancelled() => return,
                        result = serving.wait_for(|serving| *serving) => {
                            if result.is_err() {
                                return;
                            }
                        }
                    }
                    let mut publication = owner.manager.subscribe_publication();
                    let mut availability = owner.manager.watch_own_availability();
                    let mut backoff =
                        crate::retry::Backoff::new(WORKER_RETRY_MIN, WORKER_RETRY_MAX);
                    let mut log_limit = crate::retry::LogLimit::default();
                    loop {
                        let changed = owner.sources_changed.notified();
                        if owner.cancellation.is_cancelled() {
                            break;
                        }
                        let published = *publication.borrow_and_update();
                        // Never acquire manager locks with the source map locked.
                        let source = published.and_then(|id| {
                            owner
                                .installed
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .get(&id)
                                .cloned()
                        });
                        let receiving = source.and_then(|source| {
                            let lease = owner.manager.acquire_application_published().ok()?;
                            if Some(lease.generation_id()) != published {
                                return None;
                            }
                            let mut reservations = source
                                .reservations
                                .lock()
                                .unwrap_or_else(|e| e.into_inner());
                            if *source.retire.borrow() || owner.cancellation.is_cancelled() {
                                return None;
                            }
                            *reservations += 1;
                            drop(reservations);
                            Some((JobsWorkerReservation(source), lease))
                        });
                        let Some((reservation, lease)) = receiving else {
                            tokio::select! {
                                _ = owner.cancellation.cancelled() => break,
                                _ = changed => {},
                                result = publication.changed() => {
                                    if result.is_err() { break; }
                                }
                                result = availability.changed() => {
                                    if result.is_err() { break; }
                                }
                            }
                            continue;
                        };
                        let source = &reservation.0;
                        // Lifecycle and update traffic stays on this receive's
                        // transport through final disposition, never current.
                        let manager = JobManager::from_shared(
                            (owner.publisher_factory)(lease.nats().clone()),
                            owner.jobs.clone(),
                            Arc::clone(&meta),
                            None,
                        );
                        let (queue, lifecycle_stream, consumer) =
                            source.queues[&queue_type].clone();
                        let cancellation = JobCancellationToken::new();
                        let forward = {
                            let host = owner.cancellation.clone();
                            let forced = source.forced.clone();
                            let cancellation = cancellation.clone();
                            AbortWorkerTask(tokio::spawn(async move {
                                tokio::select! {
                                    _ = host.cancelled() => {}
                                    _ = forced.cancelled() => {
                                        cancellation.cancel_for_lease_loss();
                                        // A stop still hands the lost work back.
                                        host.cancelled().await;
                                    }
                                }
                                cancellation.cancel_for_shutdown();
                            }))
                        };
                        let result = std::panic::AssertUnwindSafe(
                            run_prepared_queue_worker_with_cancellation(
                                source.nats.clone(),
                                WorkerLoopResources {
                                    history_client: Some(owner.history_client.clone()),
                                    consumer,
                                    lifecycle_stream,
                                    queue,
                                    manager,
                                    cancellation,
                                    cancellation_registry: owner.cancellation_registry.clone(),
                                    key_coordinator: source
                                        .key_coordinators
                                        .get(&queue_type)
                                        .cloned()
                                        .flatten(),
                                    _lease: Some(lease),
                                    retire: Some(source.retire.subscribe()),
                                    stopping: Some(Arc::clone(&owner.stopped)),
                                    single_receive: true,
                                },
                                owner.handler.clone(),
                            ),
                        )
                        .catch_unwind()
                        .await
                        .unwrap_or(Err(RuntimeWorkerError::Panicked));
                        drop(forward);
                        let lease_lost = source.forced.is_lease_lost();
                        // A retiring generation must not wait out this slot's backoff.
                        drop(reservation);
                        let Err(error) = result else {
                            backoff.succeeded();
                            if log_limit.recovered() {
                                tracing::info!(
                                    queue = %queue_type,
                                    slot = worker_index,
                                    "job worker receive recovered",
                                );
                            }
                            continue;
                        };
                        // Physical loss belongs to the receiving work. It may
                        // fail its disposition, but cannot be rebound to current.
                        if lease_lost || owner.cancellation.is_cancelled() {
                            continue;
                        }
                        // The broker can go away at any step of a receive, usually
                        // before the connection reports it. Whatever delivery was
                        // in hand is still unacknowledged, so it comes back.
                        if matches!(
                            error,
                            RuntimeWorkerError::Messages { .. }
                                | RuntimeWorkerError::Ack(_)
                                | RuntimeWorkerError::Process(_)
                                | RuntimeWorkerError::LifecycleRead { .. }
                                | RuntimeWorkerError::KeyCoordinator(_)
                        ) {
                            let retry_delay = backoff.failed();
                            if let Some(suppressed) = log_limit.admit() {
                                tracing::warn!(
                                    queue = %queue_type,
                                    slot = worker_index,
                                    %error,
                                    suppressed,
                                    retry_ms = retry_delay.as_millis() as u64,
                                    "job worker receive failed; retrying",
                                );
                            }
                            tokio::select! {
                                _ = owner.cancellation.cancelled() => break,
                                _ = tokio::time::sleep(retry_delay) => {}
                            }
                            continue;
                        }
                        let mut failure = owner
                            .failure_message
                            .lock()
                            .unwrap_or_else(|e| e.into_inner());
                        if failure.is_none() {
                            *failure =
                                Some(format!("queue {queue_type} slot {worker_index}: {error}"));
                        }
                        owner.failure.notify_one();
                        break;
                    }
                }));
            }
        }
    }
}

pub(super) struct JobsWorkerReservation(Arc<JobsWorkerIngress>);

impl Drop for JobsWorkerReservation {
    fn drop(&mut self) {
        let mut count = self
            .0
            .reservations
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        *count -= 1;
        self.0.drained.notify_waiters();
    }
}

pub(super) struct AbortWorkerTask(pub(super) tokio::task::JoinHandle<()>);

impl Drop for AbortWorkerTask {
    fn drop(&mut self) {
        self.0.abort();
    }
}

impl<PF, P, MF, M, H, Fut, E> GenerationIntake for JobsWorkerIntake<PF, P, MF, M, H, Fut, E>
where
    PF: Fn(async_nats::Client) -> P + Clone + Send + Sync + 'static,
    P: JobEventPublisher + Send + Sync + 'static,
    P::Error: std::fmt::Display,
    MF: Fn(&str, u32) -> M + Clone + Send + Sync + 'static,
    M: JobMetaSource + Send + Sync + 'static,
    H: Fn(ActiveJob<P, M>) -> Fut + Clone + Send + Sync + 'static,
    Fut: Future<Output = Result<Value, JobProcessError<E>>> + Send + 'static,
    E: ToString + Send + 'static,
{
    fn adopt<'a>(
        &'a self,
        generation: Arc<TransportGeneration>,
    ) -> BoxFuture<'a, Result<Box<dyn GenerationIntakeHandle>, TrellisClientError>> {
        Box::pin(async move {
            if self.stopped.load(Ordering::Acquire) {
                return Err(TrellisClientError::TransportUnavailable(
                    "job worker host is stopped".into(),
                ));
            }
            let ingress = tokio::select! {
                biased;
                _ = self.cancellation.cancelled() => {
                    return Err(TrellisClientError::TransportUnavailable(
                        "job worker host is stopped".into(),
                    ));
                }
                result = self.install(generation) => {
                    result.map_err(|error| {
                        TrellisClientError::TransportUnavailable(error.to_string())
                    })?
                }
            };
            // The stopped check and the registration share the `installed` lock
            // with `shutdown`/`retire_now`, so a host stopped under an in-flight
            // adoption can never end up with an undrained late ingress: either it
            // is registered before the drain takes the list, or the check sees
            // the stop and this ingress is retired instead of registered.
            {
                let mut installed = self
                    .installed
                    .lock()
                    .unwrap_or_else(|error| error.into_inner());
                if self.stopped.load(Ordering::Acquire) {
                    drop(installed);
                    ingress.dispose();
                    return Err(TrellisClientError::TransportUnavailable(
                        "job worker host is stopped".into(),
                    ));
                }
                installed
                    .retain(|_, existing| !*existing.retire.borrow() || !existing.is_finished());
                installed.insert(ingress.generation_id, Arc::clone(&ingress));
            }
            self.sources_changed.notify_waiters();
            Ok(Box::new(JobsWorkerIngressHandle { ingress }) as Box<dyn GenerationIntakeHandle>)
        })
    }
}

impl<PF, P, MF, M, H, Fut, E> WorkerIntake for JobsWorkerIntake<PF, P, MF, M, H, Fut, E>
where
    PF: Fn(async_nats::Client) -> P + Clone + Send + Sync + 'static,
    P: JobEventPublisher + Send + Sync + 'static,
    P::Error: std::fmt::Display,
    MF: Fn(&str, u32) -> M + Clone + Send + Sync + 'static,
    M: JobMetaSource + Send + Sync + 'static,
    H: Fn(ActiveJob<P, M>) -> Fut + Clone + Send + Sync + 'static,
    Fut: Future<Output = Result<Value, JobProcessError<E>>> + Send + 'static,
    E: ToString + Send + 'static,
{
    fn shutdown<'a>(&'a self) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            self.retire_now();
            let tasks = std::mem::take(&mut *self.tasks.lock().unwrap_or_else(|e| e.into_inner()));
            for task in tasks {
                let _ = task.await;
            }
            self.installed
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clear();
        })
    }

    fn retire_now(&self) {
        let mut installed = self
            .installed
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        self.stopped.store(true, Ordering::Release);
        self.cancellation.cancel_for_shutdown();
        // Completed generations are dropped so bookkeeping cannot accumulate
        // indefinitely across repeated growth.
        installed.retain(|_, ingress| !ingress.is_finished());
        for ingress in installed.values() {
            ingress.retire();
            ingress
                .cancellation_listeners
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clear();
        }
    }

    fn drain(&self) {
        let installed = self
            .installed
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        // No later generation adopts a draining host either.
        self.stopped.store(true, Ordering::Release);
        for ingress in installed.values() {
            ingress.retire();
        }
    }

    fn idle<'a>(&'a self) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            loop {
                let busy = self
                    .installed
                    .lock()
                    .unwrap_or_else(|error| error.into_inner())
                    .values()
                    .any(|ingress| !ingress.is_finished());
                if !busy {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
    }

    fn failure<'a>(&'a self) -> BoxFuture<'a, Option<WorkerHostError>> {
        Box::pin(async move {
            self.failure.notified().await;
            self.failure_message
                .lock()
                .ok()
                .and_then(|message| message.clone())
                .map(|details| WorkerHostError::WorkerTask {
                    queue_type: "*".to_string(),
                    worker_index: 0,
                    details,
                })
        })
    }

    fn worker_count(&self) -> usize {
        self.logical_workers
    }
}

/// RAII guard for worker-host startup.
///
/// A startup that fails or whose future is dropped before the host is returned
/// detaches the owner and retires the intake it installed, so a failed or
/// cancelled start never leaves worker intake or a registration behind.
pub(super) struct WorkerHostStartupGuard {
    intake: Arc<dyn WorkerIntake>,
    owner: Arc<dyn GenerationIntake>,
    manager: crate::client::TransportGenerationManager,
    /// Every heartbeat started so far. Dropped (aborting each task) if startup
    /// fails or is cancelled; handed to the host only on successful return.
    heartbeats: Vec<WorkerHeartbeatHandle>,
    armed: bool,
}

impl WorkerHostStartupGuard {
    fn push_heartbeat(&mut self, heartbeat: WorkerHeartbeatHandle) {
        self.heartbeats.push(heartbeat);
    }

    /// Disarm and release the started heartbeats to the completed host.
    fn finish(mut self) -> Vec<WorkerHeartbeatHandle> {
        self.armed = false;
        std::mem::take(&mut self.heartbeats)
    }
}

impl Drop for WorkerHostStartupGuard {
    fn drop(&mut self) {
        // After this guard tears down registration, its heartbeat handles drop
        // and abort themselves: failed startup leaves no publishing task behind.
        if self.armed {
            self.intake.retire_now();
            self.manager.detach_intake(&self.owner);
        }
    }
}

/// Start a first-class worker host whose work intake follows the logical
/// connection's current transport generation.
///
/// The host registers one generation-following intake owner: the manager
/// installs broker-ready durable consumer intake on a candidate **before** it
/// becomes the default, and retires the superseded generation's intake so its
/// accepted jobs finish through their final ack. Each queue has exactly its
/// declared number of persistent logical slots. Slots choose the published,
/// safe consumer source only between bounded receives and final dispositions.
/// The publisher factory receives that selected transport; each receive gets an
/// immutable publisher while its slot retains the same metadata source.
/// Slots take no job until `serving` turns true.
#[allow(clippy::too_many_arguments)]
pub async fn start_worker_host_generation_following<PF, P, MF, M, H, Fut, E>(
    client: Arc<crate::client::TrellisClient>,
    binding: JobsRuntimeBinding,
    instance_id: String,
    publisher_factory: PF,
    meta_factory: MF,
    handler: H,
    options: WorkerHostOptions,
    serving: tokio::sync::watch::Receiver<bool>,
) -> Result<WorkerHostHandle, WorkerHostError>
where
    PF: Fn(async_nats::Client) -> P + Clone + Send + Sync + 'static,
    P: JobEventPublisher + Send + Sync + 'static,
    P::Error: std::fmt::Display,
    MF: Fn(&str, u32) -> M + Clone + Send + Sync + 'static,
    M: JobMetaSource + Send + Sync + 'static,
    H: Fn(ActiveJob<P, M>) -> Fut + Clone + Send + Sync + 'static,
    Fut: Future<Output = Result<Value, JobProcessError<E>>> + Send + 'static,
    E: ToString + Send + 'static,
{
    let mut queue_types = selected_queue_types(&binding, options.queue_types.as_deref())?;
    queue_types.sort();
    queue_types.dedup();
    let queue_concurrency = queue_types
        .iter()
        .map(|queue_type| {
            let concurrency = options
                .queue_concurrency
                .get(queue_type)
                .copied()
                .unwrap_or(1);
            if concurrency == 0 {
                Err(WorkerHostError::InvalidConcurrency {
                    queue_type: queue_type.clone(),
                    concurrency,
                })
            } else {
                Ok((queue_type.clone(), concurrency))
            }
        })
        .collect::<Result<BTreeMap<_, _>, _>>()?;
    for queue_type in &queue_types {
        binding.jobs.queues.get(queue_type).ok_or_else(|| {
            WorkerHostError::MissingQueueBinding {
                queue_type: queue_type.clone(),
            }
        })?;
    }

    let cancellation = JobCancellationToken::new();
    let logical_workers: usize = queue_concurrency
        .values()
        .map(|count| *count as usize)
        .sum();
    let owner = Arc::new(JobsWorkerIntake {
        jobs: Arc::new(binding.jobs),
        work_stream: binding.work_stream,
        queue_types: queue_types.clone(),
        queue_concurrency,
        publisher_factory,
        meta_factory,
        handler,
        cancellation: cancellation.clone(),
        cancellation_registry: ActiveJobCancellationRegistry::new(),
        logical_workers,
        installed: std::sync::Mutex::new(BTreeMap::new()),
        sources_changed: tokio::sync::Notify::new(),
        tasks: std::sync::Mutex::new(Vec::new()),
        manager: client.transport_generations(),
        history_client: client.clone(),
        stopped: Arc::new(AtomicBool::new(false)),
        serving,
        failure: Arc::new(tokio::sync::Notify::new()),
        failure_message: Arc::new(std::sync::Mutex::new(None)),
    });
    let generation_owner: Arc<dyn GenerationIntake> =
        Arc::clone(&owner) as Arc<dyn GenerationIntake>;
    let intake: Arc<dyn WorkerIntake> = Arc::clone(&owner) as Arc<dyn WorkerIntake>;
    // Cancellation-safe startup: if this future is dropped or a heartbeat fails
    // before the host is returned, the guard detaches the owner and retires the
    // intake it installed.
    let mut startup = WorkerHostStartupGuard {
        intake: Arc::clone(&intake),
        owner: Arc::clone(&generation_owner),
        manager: client.transport_generations(),
        heartbeats: Vec::new(),
        armed: true,
    };
    owner.start_slots();
    client
        .transport_generations()
        .attach_intake(Arc::clone(&generation_owner))
        .await
        .map_err(|error| WorkerHostError::WorkerStartup {
            queue_type: "<all>".to_string(),
            details: error.to_string(),
        })?;
    for queue_type in &queue_types {
        let heartbeat = crate::jobs::registry::start_managed_worker_heartbeat_loop(
            client.transport_generations(),
            WorkerHeartbeatOptions {
                service: owner.jobs.service_name.clone(),
                subject_service: owner.jobs.namespace.clone(),
                job_type: queue_type.clone(),
                instance_id: instance_id.clone(),
                concurrency: Some(owner.queue_concurrency[queue_type]),
                version: options.version.clone(),
                interval: options.heartbeat_interval,
            },
        )
        .await?;
        startup.push_heartbeat(heartbeat);
    }
    let heartbeats = startup.finish();

    Ok(WorkerHostHandle {
        cancellation,
        heartbeats,
        workers: Vec::new(),
        intake: Some(intake),
        intake_owner: Some(generation_owner),
        manager: Some(client.transport_generations()),
    })
}
