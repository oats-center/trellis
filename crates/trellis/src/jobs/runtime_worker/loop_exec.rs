use super::host::{
    ack_action_for_outcome, map_ack_error, progress_ack_interval, stream_work_decision,
    AbortWorkerTask,
};
use super::*;
use opentelemetry::trace::TraceContextExt as _;
use tracing_opentelemetry::OpenTelemetrySpanExt as _;

pub async fn process_work_payload<P, M, HB, G, C, H, Fut, E>(
    manager: &JobManager<P, M>,
    payload: &[u8],
    cancellation: JobCancellationToken,
    heartbeat: HB,
    terminal_guard: G,
    terminal_cleanup: C,
    handler: H,
) -> Result<Option<JobProcessOutcome<Value>>, RuntimeWorkerError>
where
    P: JobEventPublisher,
    P::Error: std::fmt::Display,
    M: JobMetaSource,
    HB: Fn() -> BoxFuture<'static, Result<(), String>> + Send + Sync + 'static,
    G: Fn(String) -> BoxFuture<'static, Result<TerminalPublishDecision, String>> + Send + Sync,
    C: Fn(String) -> BoxFuture<'static, Result<(), String>> + Send + Sync,
    H: FnOnce(ActiveJob<P, M>) -> Fut,
    Fut: Future<Output = Result<Value, JobProcessError<E>>>,
    E: ToString,
{
    let event = match serde_json::from_slice::<JobEvent>(payload) {
        Ok(event) => event,
        Err(_) => return Ok(None),
    };
    let Some(job) = job_from_work_event(&event) else {
        return Ok(None);
    };

    process_job_with_context_heartbeat_and_terminal_hooks(
        manager,
        job,
        cancellation,
        heartbeat,
        terminal_guard,
        terminal_cleanup,
        handler,
    )
    .await
    .map(Some)
}

pub(super) async fn process_job_with_context_heartbeat_and_terminal_hooks<
    P,
    M,
    HB,
    G,
    C,
    H,
    Fut,
    E,
>(
    manager: &JobManager<P, M>,
    job: Job,
    cancellation: JobCancellationToken,
    heartbeat: HB,
    terminal_guard: G,
    terminal_cleanup: C,
    handler: H,
) -> Result<JobProcessOutcome<Value>, RuntimeWorkerError>
where
    P: JobEventPublisher,
    P::Error: std::fmt::Display,
    M: JobMetaSource,
    HB: Fn() -> BoxFuture<'static, Result<(), String>> + Send + Sync + 'static,
    G: Fn(String) -> BoxFuture<'static, Result<TerminalPublishDecision, String>> + Send + Sync,
    C: Fn(String) -> BoxFuture<'static, Result<(), String>> + Send + Sync,
    H: FnOnce(ActiveJob<P, M>) -> Fut,
    Fut: Future<Output = Result<Value, JobProcessError<E>>>,
    E: ToString,
{
    let route = crate::telemetry::instruments::route_token(
        crate::telemetry::instruments::RouteFamily::Job,
        &job.job_type,
    );
    let observation = crate::telemetry::lifecycle::Observation::start(
        crate::telemetry::instruments::DurationFamily::JobAttempt,
        vec![crate::telemetry::KeyValue::new("trellis.route", route)],
        "interrupted",
    );
    // Each attempt roots locally and links back to the job's creation carrier
    // instead of pretending the original submission is still open. The span is
    // carried with the future; no thread-local guard is held across an await.
    let attempt_span = tracing::info_span!(
        parent: None,
        "trellis.job.attempt",
        "otel.kind" = "consumer",
        "trellis.route" = job.job_type.as_str(),
        "trellis.job.id" = job.id.as_str(),
        "trellis.request.id" = job.context.request_id.as_str(),
        "trellis.job.producer.trace_id" = job.context.trace_id.as_str(),
        "trellis.outcome" = tracing::field::Empty,
    );
    crate::telemetry::propagation::link_span_to_carrier(
        &attempt_span,
        &job.context.traceparent,
        job.context.tracestate.as_deref(),
    );
    let failure_context = (
        job.id.clone(),
        job.service.clone(),
        job.job_type.clone(),
        job.context.request_id.clone(),
        job.context.trace_id.clone(),
    );
    let result = manager
        .process_with_heartbeat_and_terminal_hooks(
            job,
            cancellation,
            heartbeat,
            terminal_guard,
            terminal_cleanup,
            handler,
        )
        .instrument(attempt_span.clone())
        .await
        .map_err(|error| RuntimeWorkerError::Process(error.to_string()));
    let outcome = match &result {
        Ok(JobProcessOutcome::Completed { .. }) => "completed",
        Ok(JobProcessOutcome::Retry { .. }) => "retry",
        Ok(JobProcessOutcome::Failed { .. }) => "failed",
        Ok(JobProcessOutcome::Cancelled { .. }) => "cancelled",
        Ok(JobProcessOutcome::Expired { .. }) => "expired",
        Ok(JobProcessOutcome::Dead { .. }) => "dead",
        Ok(JobProcessOutcome::Stale { .. }) => "stale",
        Ok(JobProcessOutcome::Interrupted { .. }) => "interrupted",
        // A stale completion is an observed lease loss, not a completion.
        Ok(JobProcessOutcome::StaleCompletionIgnored { .. }) => "lease_lost",
        Err(_) => "error",
    };
    attempt_span.record("trellis.outcome", outcome);
    observation.finish(outcome);
    if !matches!(outcome, "retry" | "failed" | "dead" | "error") {
        return result;
    }
    attempt_span.set_status(opentelemetry::trace::Status::error(outcome));
    // The job ID is the reference an operator sees in Console and the CLI.
    let (job_id, service, job_type, request_id, producer_trace_id) = failure_context;
    let context = attempt_span.context();
    let active = context.span();
    let ids = active.span_context();
    let trace_id = if ids.is_valid() {
        ids.trace_id().to_string()
    } else {
        producer_trace_id.clone()
    };
    let span_id = ids.is_valid().then(|| ids.span_id().to_string());
    match &result {
        Ok(JobProcessOutcome::Retry { tries, error }) => tracing::warn!(
            job_id,
            service,
            job_type,
            request_id,
            trace_id,
            span_id,
            producer_trace_id,
            tries,
            error,
            "job attempt failed; it will retry",
        ),
        Ok(JobProcessOutcome::Failed { tries, error }) => tracing::error!(
            job_id,
            service,
            job_type,
            request_id,
            trace_id,
            span_id,
            producer_trace_id,
            tries,
            error,
            "job failed",
        ),
        Ok(JobProcessOutcome::Dead { tries }) => tracing::error!(
            job_id,
            service,
            job_type,
            request_id,
            trace_id,
            span_id,
            producer_trace_id,
            tries,
            "job exhausted attempts and moved to dead-letter queue",
        ),
        Err(error) => tracing::error!(
            job_id,
            service,
            job_type,
            request_id,
            trace_id,
            span_id,
            producer_trace_id,
            %error,
            "job attempt could not be processed",
        ),
        Ok(_) => {}
    }
    result
}

pub(super) struct WorkerLoopResources<P, M>
where
    P: JobEventPublisher,
    M: JobMetaSource,
{
    pub(super) consumer: consumer::PullConsumer,
    pub(super) lifecycle_stream: stream::Stream<()>,
    pub(super) history_client: Option<Arc<crate::client::TrellisClient>>,
    pub(super) queue: JobsQueueBinding,
    pub(super) manager: JobManager<P, M>,
    pub(super) cancellation: JobCancellationToken,
    pub(super) cancellation_registry: ActiveJobCancellationRegistry,
    pub(super) key_coordinator: Option<NatsKeyCoordinator>,
    /// A managed slot's receiving lease, held through bounded pull expiry or
    /// delivery processing and final disposition. Fixed workers need no lease.
    pub(super) _lease: Option<crate::client::TransportLease>,
    /// Signals that this worker must stop accepting **new** intake. An accepted
    /// job always completes through its ack/nak before the worker exits. A fixed
    /// built-in worker has no retire watcher and never spins on a dropped sender.
    pub(super) retire: Option<tokio::sync::watch::Receiver<bool>>,
    /// Set once the host stops taking jobs. A job a pull returns after that is
    /// handed straight back for another instance instead of being run.
    pub(super) stopping: Option<Arc<AtomicBool>>,
    /// Managed slots return after one accounted receive, then select current transport.
    pub(super) single_receive: bool,
}

pub(super) async fn run_prepared_queue_worker_loop<P, M, H, Fut, E>(
    resources: WorkerLoopResources<P, M>,
    handler: H,
) -> Result<(), RuntimeWorkerError>
where
    P: JobEventPublisher + Send + Sync + 'static,
    P::Error: std::fmt::Display,
    M: JobMetaSource + Send + Sync + 'static,
    H: Fn(ActiveJob<P, M>) -> Fut + Clone + Send + Sync + 'static,
    Fut: Future<Output = Result<Value, JobProcessError<E>>> + Send,
    E: ToString + Send,
{
    let WorkerLoopResources {
        consumer,
        lifecycle_stream,
        history_client,
        queue,
        manager,
        cancellation,
        cancellation_registry,
        key_coordinator,
        _lease,
        retire,
        stopping,
        single_receive,
    } = resources;
    let mut received = false;
    'work: loop {
        if single_receive && received {
            break;
        }
        // Retirement stops new intake: an accepted job below always completes
        // through its ack/nak before the loop exits and releases the lease.
        if cancellation.is_cancelled()
            || retire
                .as_ref()
                .is_some_and(|retire| *retire.borrow() || retire.has_changed().is_err())
        {
            break;
        }
        // Once issued, account for this bounded pull even if intake retires or
        // the host stops. This logical slot and its receiving lease stay occupied
        // through any returned message's final disposition; it cannot pull early.
        received = true;
        let mut messages = match consumer
            .batch()
            .max_messages(1)
            .expires(Duration::from_secs(1))
            .messages()
            .await
        {
            Ok(messages) => messages,
            Err(error) => {
                if retire
                    .as_ref()
                    .is_some_and(|retire| *retire.borrow() || retire.has_changed().is_err())
                    || cancellation.is_host_shutdown()
                {
                    break;
                }
                return Err(RuntimeWorkerError::Messages {
                    consumer: queue.consumer_name.clone(),
                    details: error.to_string(),
                });
            }
        };
        let Some(message) = messages.next().await else {
            // Broker expiry is ordinary idle, including for fixed workers.
            continue;
        };
        let message = match message {
            Ok(message) => message,
            Err(error) => {
                // A retired generation's consumer stream ends with a connection
                // error as the physical attachment is retired; that is expected,
                // not a worker fault. On a live worker the same error is the
                // broker going away, which the managed slot rides out.
                if retire
                    .as_ref()
                    .is_some_and(|retire| *retire.borrow() || retire.has_changed().is_err())
                    || cancellation.is_host_shutdown()
                {
                    break;
                }
                return Err(RuntimeWorkerError::Messages {
                    consumer: queue.consumer_name.clone(),
                    details: error.to_string(),
                });
            }
        };
        let payload = message.payload.clone();
        let work_event = serde_json::from_slice::<JobEvent>(&payload);
        let parsed_job = work_event.as_ref().ok().and_then(job_from_work_event);
        let source_sequence = message
            .headers
            .as_ref()
            .and_then(|headers| headers.get("Nats-Stream-Source"))
            .and_then(|source| source.as_str().split_whitespace().nth(1))
            .and_then(|sequence| sequence.parse::<u64>().ok());
        // The broker redelivers a message whose progress ACKs lapsed for an ack
        // wait, as when this process stalls, even while an attempt here still
        // holds it. That attempt acknowledges by stream sequence, so its
        // progress ACKs and disposition cover this delivery too. Running the
        // handler again, or handing the message back, would duplicate it.
        let _receipt = match (
            parsed_job.as_ref(),
            source_sequence.or_else(|| message.info().ok().map(|info| info.stream_sequence)),
        ) {
            (Some(job), Some(sequence)) => {
                let receipt = format!(
                    "{}@{sequence}",
                    job_key(&job.service, &job.job_type, &job.id)
                );
                let Some(receipt) = cancellation_registry.claim_receipt(receipt) else {
                    continue;
                };
                Some(receipt)
            }
            _ => None,
        };
        // A pull already issued when the host began to stop can still return a
        // job; hand it straight back for another instance rather than run it.
        if stopping
            .as_ref()
            .is_some_and(|stopping| stopping.load(Ordering::Acquire))
        {
            message
                .ack_with(AckKind::Nak(None))
                .await
                .map_err(map_ack_error)?;
            break;
        }
        let stream_sequence = match message.info() {
            Ok(info) => {
                u64::try_from(info.delivered).map_err(|error| RuntimeWorkerError::Messages {
                    consumer: queue.consumer_name.clone(),
                    details: format!("invalid delivery attempt metadata: {error}"),
                })?;
                info.stream_sequence
            }
            Err(error) => {
                tracing::warn!(%error, subject = %message.subject, "retrying job with unavailable delivery metadata");
                message
                    .ack_with(AckKind::Nak(Some(Duration::from_secs(5))))
                    .await
                    .map_err(map_ack_error)?;
                continue;
            }
        };
        let work_event = match work_event {
            Ok(event) => event,
            Err(error) => {
                tracing::error!(
                    stream = JOBS_STREAM,
                    subject = %message.subject,
                    queue = %queue.queue_type,
                    %error,
                    "terminating undecodable job work payload",
                );
                message
                    .ack_with(AckKind::Term)
                    .await
                    .map_err(map_ack_error)?;
                continue;
            }
        };
        let mut parsed_job = match parsed_job {
            Some(job) => job,
            None if matches!(
                work_event.event_type,
                JobEventType::Created | JobEventType::Retried
            ) =>
            {
                tracing::error!(
                    stream = JOBS_STREAM,
                    subject = %message.subject,
                    job_id = %work_event.job_id,
                    queue = %queue.queue_type,
                    "terminating invalid job work event",
                );
                message
                    .ack_with(AckKind::Term)
                    .await
                    .map_err(map_ack_error)?;
                continue;
            }
            None => {
                message.ack().await.map_err(map_ack_error)?;
                continue;
            }
        };
        let job_cancellation = JobCancellationToken::new();
        if cancellation.is_host_shutdown() {
            job_cancellation.cancel_for_shutdown();
        } else if cancellation.is_job_cancelled() {
            job_cancellation.cancel();
        } else if cancellation.is_lease_lost() {
            job_cancellation.cancel_for_lease_loss();
        }
        let heartbeat_hook: HeartbeatHook = {
            let heartbeat_message = message.clone();
            Arc::new(move || {
                let heartbeat_message = heartbeat_message.clone();
                Box::pin(async move {
                    heartbeat_message
                        .ack_with(AckKind::Progress)
                        .await
                        .map_err(|error| error.to_string())
                }) as BoxFuture<'static, Result<(), String>>
            })
        };
        // This delivery already occupies a slot. Maintain its broker reservation
        // before awaiting lifecycle reads or keyed admission, not just execution.
        let auto_heartbeat = {
            let heartbeat_interval = progress_ack_interval(&queue);
            let heartbeat_hook = Arc::clone(&heartbeat_hook);
            let job_cancellation = job_cancellation.clone();
            Some(AbortWorkerTask(tokio::spawn(async move {
                let mut interval = tokio::time::interval(heartbeat_interval);
                interval.tick().await;
                loop {
                    interval.tick().await;
                    if heartbeat_hook().await.is_err() {
                        job_cancellation.cancel_for_lease_loss();
                        break;
                    }
                }
            })))
        };
        let job_key = job_key(&parsed_job.service, &parsed_job.job_type, &parsed_job.id);
        let work_sequence = source_sequence.unwrap_or(stream_sequence);
        let decision = match stream_work_decision(
            &lifecycle_stream,
            &queue.publish_prefix,
            &mut parsed_job,
            work_sequence,
            work_event.event_type,
            history_client.as_deref(),
        )
        .await
        {
            Ok(decision) => decision,
            Err(RuntimeWorkerError::LifecycleDecode {
                stream,
                subject,
                details,
            }) => {
                tracing::error!(
                    stream = %stream,
                    subject = %subject,
                    job_id = %parsed_job.id,
                    queue = %queue.queue_type,
                    error = %details,
                    "terminating job with corrupt lifecycle event",
                );
                cancellation_registry.clear_pending(&job_key);
                message
                    .ack_with(AckKind::Term)
                    .await
                    .map_err(map_ack_error)?;
                continue;
            }
            Err(error) => return Err(error),
        };
        if decision == ProjectedWorkDecision::OldRunAck {
            // The newer run shares this job ID. Retire only this old delivery,
            // never its successor's keyed reservation or cancellation state.
            message.ack().await.map_err(map_ack_error)?;
            continue;
        }
        if decision == ProjectedWorkDecision::SkipAck {
            cleanup_queued_key_for_terminal(
                key_coordinator.as_ref(),
                &queue,
                manager.bindings().namespace.as_str(),
                &parsed_job,
                &manager.now_iso(),
            )
            .await?;
            cancellation_registry.clear_pending(&job_key);
            message.ack().await.map_err(map_ack_error)?;
            continue;
        }
        let _cancellation_guard =
            cancellation_registry.register(job_key.clone(), job_cancellation.clone());
        let handler = handler.clone();
        let active_key = loop {
            let active_key = acquire_key_slot_for_work(
                key_coordinator.as_ref(),
                &queue,
                manager.bindings().namespace.as_str(),
                &parsed_job,
                &manager.now_iso(),
                parsed_job.tries.saturating_add(1),
            )
            .await?;
            if queue.key_concurrency.is_none() || active_key.is_some() {
                break active_key;
            }
            message
                .ack_with(AckKind::Progress)
                .await
                .map_err(map_ack_error)?;
            tokio::select! {
                _ = cancellation.cancelled() => {
                    cancellation_registry.clear_pending(&job_key);
                    message.ack_with(AckKind::Nak(Some(Duration::from_secs(5))))
                        .await.map_err(map_ack_error)?;
                    continue 'work;
                }
                _ = tokio::time::sleep(progress_ack_interval(&queue)) => {}
            }
        };
        // The read that admitted this delivery may predate another delivery
        // finishing the job and freeing this slot.
        if let (Some(coordinator), Some(active_key)) =
            (key_coordinator.as_ref(), active_key.as_ref())
        {
            let settled = match stream_work_decision(
                &lifecycle_stream,
                &queue.publish_prefix,
                &mut parsed_job,
                work_sequence,
                work_event.event_type,
                history_client.as_deref(),
            )
            .await
            {
                Ok(settled) => settled,
                Err(RuntimeWorkerError::LifecycleDecode {
                    stream,
                    subject,
                    details,
                }) => {
                    tracing::error!(
                        stream = %stream,
                        subject = %subject,
                        job_id = %parsed_job.id,
                        queue = %queue.queue_type,
                        error = %details,
                        "terminating job with corrupt lifecycle event",
                    );
                    release_key_lease(coordinator, active_key, &manager.now_iso()).await?;
                    cancellation_registry.clear_pending(&job_key);
                    message
                        .ack_with(AckKind::Term)
                        .await
                        .map_err(map_ack_error)?;
                    continue 'work;
                }
                Err(error) => return Err(error),
            };
            if settled != ProjectedWorkDecision::Process {
                release_key_lease(coordinator, active_key, &manager.now_iso()).await?;
                cancellation_registry.clear_pending(&job_key);
                message.ack().await.map_err(map_ack_error)?;
                continue 'work;
            }
        }
        if let Some(active_key) = active_key.as_ref() {
            if active_key.cleanup_required {
                job_cancellation.cancel_for_stale_attempt();
            }
        }
        let forward_cancellation = {
            let outer_cancellation = cancellation.clone();
            let job_cancellation = job_cancellation.clone();
            AbortWorkerTask(tokio::spawn(async move {
                outer_cancellation.cancelled().await;
                if outer_cancellation.is_host_shutdown() {
                    job_cancellation.cancel_for_shutdown();
                } else if outer_cancellation.is_job_cancelled() {
                    job_cancellation.cancel();
                } else if outer_cancellation.is_lease_lost() {
                    job_cancellation.cancel_for_lease_loss();
                }
            }))
        };
        let auto_key_heartbeat = active_key.as_ref().and_then(|active_key| {
            let coordinator = key_coordinator.clone()?;
            let heartbeat_interval = active_key.heartbeat_interval;
            let active_key = active_key.clone();
            let job_cancellation = job_cancellation.clone();
            Some(AbortWorkerTask(tokio::spawn(async move {
                let mut interval = tokio::time::interval(heartbeat_interval);
                interval.tick().await;
                loop {
                    interval.tick().await;
                    match renew_key_lease(&coordinator, &active_key).await {
                        Ok(LeaseMutationOutcome::Renewed { .. }) => {}
                        Ok(LeaseMutationOutcome::Lost { .. })
                        | Ok(LeaseMutationOutcome::Released { .. })
                        | Err(_) => {
                            job_cancellation.cancel_for_lease_loss();
                            break;
                        }
                    }
                }
            })))
        });
        let terminal_guard = {
            let active_key = active_key.clone();
            let key_coordinator = key_coordinator.clone();
            move |terminal_at: String| {
                let active_key = active_key.clone();
                let key_coordinator = key_coordinator.clone();
                Box::pin(async move {
                    let (Some(coordinator), Some(active_key)) = (key_coordinator, active_key)
                    else {
                        return Ok(TerminalPublishDecision::Publish);
                    };
                    match renew_key_lease_at(&coordinator, &active_key, &terminal_at)
                        .await
                        .map_err(|error| error.to_string())?
                    {
                        LeaseMutationOutcome::Renewed { .. } => {
                            Ok(TerminalPublishDecision::Publish)
                        }
                        LeaseMutationOutcome::Lost { .. } => {
                            Ok(TerminalPublishDecision::StaleCompletionIgnored)
                        }
                        LeaseMutationOutcome::Released { .. } => {
                            Ok(TerminalPublishDecision::Publish)
                        }
                    }
                }) as BoxFuture<'static, Result<TerminalPublishDecision, String>>
            }
        };
        let terminal_cleanup = {
            let active_key = active_key.clone();
            let key_coordinator = key_coordinator.clone();
            move |released_at: String| {
                let active_key = active_key.clone();
                let key_coordinator = key_coordinator.clone();
                Box::pin(async move {
                    let (Some(coordinator), Some(active_key)) = (key_coordinator, active_key)
                    else {
                        return Ok(());
                    };
                    release_key_lease(&coordinator, &active_key, &released_at)
                        .await
                        .map(|_| ())
                        .map_err(|error| error.to_string())
                }) as BoxFuture<'static, Result<(), String>>
            }
        };
        let process = process_job_with_context_heartbeat_and_terminal_hooks(
            &manager,
            job_with_active_key_metadata(parsed_job.clone(), active_key.as_ref()),
            job_cancellation,
            {
                let heartbeat_hook = Arc::clone(&heartbeat_hook);
                move || heartbeat_hook()
            },
            terminal_guard,
            terminal_cleanup,
            handler.clone(),
        );
        // A stopping host hands the job back at once rather than wait for a
        // handler that ignores its cancellation. The attempt is dropped, so
        // whatever that handler would return never settles the job.
        let process_result = tokio::select! {
            result = process => Some(result),
            () = cancellation.handed_back() => None,
        };
        if let Some(mut auto_heartbeat) = auto_heartbeat {
            auto_heartbeat.0.abort();
            let _ = (&mut auto_heartbeat.0).await;
        }
        if let Some(mut auto_key_heartbeat) = auto_key_heartbeat {
            auto_key_heartbeat.0.abort();
            let _ = (&mut auto_key_heartbeat.0).await;
        }
        let mut forward_cancellation = forward_cancellation;
        forward_cancellation.0.abort();
        let _ = (&mut forward_cancellation.0).await;
        let Some(process_result) = process_result else {
            // Best effort: a key lease left behind expires on its own.
            if let (Some(coordinator), Some(active_key)) =
                (key_coordinator.as_ref(), active_key.as_ref())
            {
                let _ = release_key_lease(coordinator, active_key, &manager.now_iso()).await;
            }
            // A delivery whose lease was lost went with its connection, and
            // the broker sends it again; any other goes back now.
            if !cancellation.is_lease_lost() {
                message
                    .ack_with(AckKind::Nak(None))
                    .await
                    .map_err(map_ack_error)?;
            }
            continue 'work;
        };
        let process_result = process_result?;
        if matches!(
            process_result,
            JobProcessOutcome::Expired { .. }
                | JobProcessOutcome::Dead { .. }
                | JobProcessOutcome::Stale { .. }
        ) {
            cleanup_queued_key_for_terminal(
                key_coordinator.as_ref(),
                &queue,
                manager.bindings().namespace.as_str(),
                &parsed_job,
                &manager.now_iso(),
            )
            .await?;
        }
        // A stopping host hands an interrupted job straight back, so another
        // instance runs it now rather than after the interruption delay.
        let handed_back = cancellation.is_host_shutdown()
            && matches!(process_result, JobProcessOutcome::Interrupted { .. });
        match ack_action_for_outcome(Some(&process_result), &queue.backoff_ms) {
            WorkerAckAction::Nak(_) if handed_back => message
                .ack_with(AckKind::Nak(None))
                .await
                .map_err(map_ack_error)?,
            WorkerAckAction::Ack => message.ack().await.map_err(map_ack_error)?,
            WorkerAckAction::Nak(delay) => message
                .ack_with(AckKind::Nak(Some(delay)))
                .await
                .map_err(map_ack_error)?,
        }
    }

    Ok(())
}

pub(super) async fn run_prepared_queue_worker_with_cancellation<P, M, H, Fut, E>(
    nats: async_nats::Client,
    mut resources: WorkerLoopResources<P, M>,
    handler: H,
) -> Result<(), RuntimeWorkerError>
where
    P: JobEventPublisher + Send + Sync + 'static,
    P::Error: std::fmt::Display,
    M: JobMetaSource + Send + Sync + 'static,
    H: Fn(ActiveJob<P, M>) -> Fut + Clone + Send + Sync + 'static,
    Fut: Future<Output = Result<Value, JobProcessError<E>>> + Send,
    E: ToString + Send,
{
    // Managed single receives use their prepared source's persistent listeners.
    let cancellation_task = if resources.single_receive {
        None
    } else {
        Some(
            prepare_cancellation_listener(
                &nats,
                &resources.queue,
                resources.cancellation_registry.clone(),
                resources.cancellation.clone(),
            )
            .await?,
        )
    };

    if resources.key_coordinator.is_none() {
        resources.key_coordinator = key_coordinator_for_queue(
            nats.clone(),
            resources.manager.bindings().namespace.as_str(),
            &resources.queue,
        )
        .await?;
    }
    // Keep the large generic loop off the surrounding worker poll frames.
    let result = Box::pin(run_prepared_queue_worker_loop(resources, handler)).await;
    drop(cancellation_task);
    result
}

pub(super) async fn prepare_cancellation_listener(
    nats: &async_nats::Client,
    queue: &JobsQueueBinding,
    cancellation_registry: ActiveJobCancellationRegistry,
    host_cancellation: JobCancellationToken,
) -> Result<AbortWorkerTask, RuntimeWorkerError> {
    let cancellation_subject = format!("{}.*.cancelled", queue.publish_prefix);
    let mut cancellation_subscriber =
        nats.subscribe(cancellation_subject.clone())
            .await
            .map_err(|error| RuntimeWorkerError::CancellationSubscription {
                subject: cancellation_subject.clone(),
                details: error.to_string(),
            })?;
    Ok(AbortWorkerTask(tokio::spawn(async move {
        loop {
            let message = tokio::select! {
                _ = host_cancellation.cancelled() => break,
                message = cancellation_subscriber.next() => message,
            };
            let Some(message) = message else { break };
            let Ok(event) = serde_json::from_slice::<JobEvent>(&message.payload) else {
                continue;
            };
            if event.event_type != JobEventType::Cancelled {
                continue;
            }
            let key = job_key(&event.service, &event.job_type, &event.job_id);
            cancellation_registry.cancel(&key);
        }
    })))
}

pub(super) async fn key_coordinator_for_queue(
    nats: async_nats::Client,
    namespace: &str,
    queue: &JobsQueueBinding,
) -> Result<Option<NatsKeyCoordinator>, RuntimeWorkerError> {
    if queue.key_concurrency.is_none() {
        return Ok(None);
    }
    NatsKeyCoordinator::open_for_service(nats, namespace)
        .await
        .map(Some)
        .map_err(|error| RuntimeWorkerError::KeyCoordinator(error.to_string()))
}

pub(super) async fn acquire_key_slot_for_work(
    coordinator: Option<&NatsKeyCoordinator>,
    queue: &JobsQueueBinding,
    namespace: &str,
    job: &Job,
    started_at: &str,
    tries: u64,
) -> Result<Option<ActiveKeyLease>, RuntimeWorkerError> {
    let Some(coordinator) = coordinator else {
        return Ok(None);
    };
    let Some(key_concurrency) = queue.key_concurrency.as_ref() else {
        return Ok(None);
    };
    let policy = key_policy_for_job(queue, key_concurrency, namespace, job)?;
    let lease_expires_at = add_millis(started_at, key_concurrency.heartbeat_ttl_ms)
        .map_err(RuntimeWorkerError::KeyCoordinator)?;
    let input = AcquireSlotInput {
        job_id: job.id.clone(),
        slot_token: trellis_protocol::model::IdKind::Owner.generate(),
        instance_id: "rust-worker".to_string(),
        started_at: started_at.to_string(),
        lease_expires_at,
        tries,
        context: job.context.clone(),
    };
    let outcome = coordinator
        .acquire(policy.clone(), input)
        .await
        .map_err(|error| RuntimeWorkerError::KeyCoordinator(error.to_string()))?;
    record_lease_event(
        "acquire",
        match &outcome {
            AcquireSlotOutcome::Acquired { .. } => "ok",
            AcquireSlotOutcome::Blocked { .. } => "conflict",
        },
    );
    match outcome {
        AcquireSlotOutcome::Acquired {
            state,
            slot,
            stale_slots: _,
        } => Ok(Some(ActiveKeyLease {
            policy,
            slot: *slot,
            heartbeat_interval: Duration::from_millis(key_concurrency.heartbeat_interval_ms),
            heartbeat_ttl_ms: key_concurrency.heartbeat_ttl_ms,
            cleanup_required: state.cleanup_pending.contains(&job.id),
            stale_takeover_count: state.stale_takeover_count,
        })),
        AcquireSlotOutcome::Blocked { .. } => Ok(None),
    }
}

pub(super) async fn renew_key_lease(
    coordinator: &NatsKeyCoordinator,
    active_key: &ActiveKeyLease,
) -> Result<LeaseMutationOutcome, RuntimeWorkerError> {
    let heartbeat_at = OffsetDateTime::now_utc()
        .format(&Rfc3339)
        .map_err(|error| RuntimeWorkerError::KeyCoordinator(error.to_string()))?;
    let outcome = renew_key_lease_at(coordinator, active_key, &heartbeat_at).await?;
    record_lease_event(
        "renew",
        match &outcome {
            LeaseMutationOutcome::Renewed { .. } => "ok",
            LeaseMutationOutcome::Lost { .. } => "lost",
            LeaseMutationOutcome::Released { .. } => "ok",
        },
    );
    Ok(outcome)
}

pub(super) async fn renew_key_lease_at(
    coordinator: &NatsKeyCoordinator,
    active_key: &ActiveKeyLease,
    heartbeat_at: &str,
) -> Result<LeaseMutationOutcome, RuntimeWorkerError> {
    let lease_expires_at = add_millis(heartbeat_at, active_key.heartbeat_ttl_ms)
        .map_err(RuntimeWorkerError::KeyCoordinator)?;
    coordinator
        .update_key(&active_key.policy, {
            let active_key = active_key.clone();
            let heartbeat_at = heartbeat_at.to_string();
            move |current| match current {
                Some(state) => renew_active_slot(
                    state,
                    &active_key.slot.job_id,
                    &active_key.slot.slot_token,
                    &heartbeat_at,
                    &lease_expires_at,
                ),
                None => LeaseMutationOutcome::Lost {
                    state: new_key_state(&active_key.policy, &heartbeat_at),
                },
            }
        })
        .await
        .map_err(|error| RuntimeWorkerError::KeyCoordinator(error.to_string()))
}

pub(super) async fn cleanup_queued_key_for_terminal(
    coordinator: Option<&NatsKeyCoordinator>,
    queue: &JobsQueueBinding,
    namespace: &str,
    job: &Job,
    removed_at: &str,
) -> Result<(), RuntimeWorkerError> {
    let Some(coordinator) = coordinator else {
        return Ok(());
    };
    let Some(key_concurrency) = queue.key_concurrency.as_ref() else {
        return Ok(());
    };
    let policy = key_policy_for_job(queue, key_concurrency, namespace, job)?;
    coordinator
        .update_key(&policy, {
            let policy = policy.clone();
            let job_id = job.id.clone();
            let removed_at = removed_at.to_string();
            move |current| {
                let Some(mut state) = current else {
                    return QueueMutationOutcome::Missing {
                        state: new_key_state(&policy, &removed_at),
                    };
                };
                state.queued.retain(|entry| entry.job_id != job_id);
                state.active.retain(|slot| slot.job_id != job_id);
                state.cleanup_pending.retain(|id| id != &job_id);
                state.updated_at = removed_at.clone();
                QueueMutationOutcome::Removed { state }
            }
        })
        .await
        .map(|_| ())
        .map_err(|error| RuntimeWorkerError::KeyCoordinator(error.to_string()))
}

pub(super) fn job_with_active_key_metadata(
    mut job: Job,
    active_key: Option<&ActiveKeyLease>,
) -> Job {
    let Some(active_key) = active_key else {
        return job;
    };
    job.concurrency = Some(JobConcurrency {
        key: active_key.policy.key.clone(),
        key_hash: active_key.policy.key_hash(),
        instance_id: Some(active_key.slot.instance_id.clone()),
        slot_token: Some(active_key.slot.slot_token.clone()),
        heartbeat_at: Some(active_key.slot.heartbeat_at.clone()),
        lease_expires_at: Some(active_key.slot.lease_expires_at.clone()),
        stale_takeover_count: Some(active_key.stale_takeover_count),
    });
    job
}

pub(super) async fn release_key_lease(
    coordinator: &NatsKeyCoordinator,
    active_key: &ActiveKeyLease,
    released_at: &str,
) -> Result<LeaseMutationOutcome, RuntimeWorkerError> {
    let outcome = coordinator
        .update_key(&active_key.policy, {
            let active_key = active_key.clone();
            let released_at = released_at.to_string();
            move |current| match current {
                Some(state) => release_active_slot(
                    state,
                    &active_key.slot.job_id,
                    &active_key.slot.slot_token,
                    &released_at,
                ),
                None => LeaseMutationOutcome::Lost {
                    state: new_key_state(&active_key.policy, &released_at),
                },
            }
        })
        .await
        .map_err(|error| RuntimeWorkerError::KeyCoordinator(error.to_string()))?;
    record_lease_event(
        "release",
        match &outcome {
            LeaseMutationOutcome::Released { .. } => "ok",
            LeaseMutationOutcome::Lost { .. } => "lost",
            LeaseMutationOutcome::Renewed { .. } => "ok",
        },
    );
    Ok(outcome)
}

/// Records one completed keyed job lease action with its bounded outcome.
pub(super) fn record_lease_event(action: &'static str, outcome: &'static str) {
    crate::telemetry::instruments::add_counter(
        crate::telemetry::instruments::CounterFamily::JobLeaseEvents,
        1,
        &[
            crate::telemetry::KeyValue::new("trellis.action", action),
            crate::telemetry::KeyValue::new("trellis.outcome", outcome),
        ],
    );
}

pub(super) fn key_policy_for_job(
    queue: &JobsQueueBinding,
    key_concurrency: &JobKeyConcurrencyBinding,
    namespace: &str,
    job: &Job,
) -> Result<JobKeyPolicy, RuntimeWorkerError> {
    let derived = derive_job_key(&job.payload, &key_concurrency.key)
        .map_err(|error| RuntimeWorkerError::KeyCoordinator(error.to_string()))?;
    let queue_depth = queue.queue.as_ref();
    Ok(JobKeyPolicy {
        service: namespace.to_string(),
        job_type: job.job_type.clone(),
        key: derived.key,
        key_hash: derived.key_hash,
        max_active: key_concurrency.max_active,
        max_queued_per_key: queue_depth.map_or(0, |queue| queue.max_queued_per_key),
        when_full: queue_depth.map_or(JobQueueWhenFull::Reject, |queue| queue.when_full.clone()),
        stale_policy: key_concurrency.stale_policy.clone(),
    })
}

pub(super) fn add_millis(timestamp: &str, millis: u64) -> Result<String, String> {
    let parsed = OffsetDateTime::parse(timestamp, &Rfc3339).map_err(|error| error.to_string())?;
    let offset = TimeDuration::milliseconds(i64::try_from(millis).unwrap_or(i64::MAX));
    (parsed + offset)
        .format(&Rfc3339)
        .map_err(|error| error.to_string())
}
