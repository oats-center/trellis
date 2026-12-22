use std::time::Instant;

use super::handle::*;
use super::*;

/// Resolve on the first SIGTERM or Ctrl-C, or when the lifecycle is asked to
/// stop. After a signal, a second one ends the process at once.
pub(super) async fn stop_signal(
    lifecycle: &crate::service::lifecycle::ServiceLifecycle,
    signals: bool,
) {
    if !signals {
        lifecycle.stop_requested().await;
        return;
    }
    #[cfg(unix)]
    let terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate());
    #[cfg(unix)]
    let terminated = async {
        match terminate {
            Ok(mut terminate) => {
                terminate.recv().await;
            }
            Err(_) => std::future::pending().await,
        }
    };
    #[cfg(not(unix))]
    let terminated = std::future::pending::<()>();
    let signalled = tokio::select! {
        () = terminated => true,
        result = tokio::signal::ctrl_c() => result.is_ok(),
        () = lifecycle.stop_requested() => false,
    };
    if signalled {
        tokio::spawn(async {
            #[cfg(unix)]
            if let Ok(mut terminate) =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            {
                tokio::select! {
                    _ = terminate.recv() => std::process::exit(143),
                    _ = tokio::signal::ctrl_c() => std::process::exit(130),
                }
            }
            let _ = tokio::signal::ctrl_c().await;
            std::process::exit(130);
        });
    }
}

/// Report serving while the connection has a current generation, and
/// connecting while it is recovering one.
pub(super) async fn follow_transport(
    lifecycle: crate::service::lifecycle::ServiceLifecycle,
    mut publication: tokio::sync::watch::Receiver<Option<u64>>,
) {
    use crate::service::lifecycle::ServicePhase;
    loop {
        let current = *publication.borrow_and_update();
        match (lifecycle.phase(), current) {
            (ServicePhase::Serving, None) => lifecycle.set(ServicePhase::Connecting),
            (ServicePhase::Connecting, Some(_)) => lifecycle.set(ServicePhase::Serving),
            _ => {}
        }
        if publication.changed().await.is_err() {
            return;
        }
    }
}

/// Submit this build's IDL and wait until Auth installs it for this instance.
pub(super) async fn await_service_update<C: crate::generated::ParticipantDescriptor>(
    client: &TrellisClient,
    lifecycle: &crate::service::lifecycle::ServiceLifecycle,
) -> Result<(), ServiceRuntimeError> {
    const API: &str = "trellis.auth@v1";
    let action = |name: &str| trellis_protocol::CatalogActionIdentity {
        kind: trellis_protocol::ApiSurfaceKind::Rpc,
        name: name.into(),
        direction: trellis_protocol::PermissionAction::Call,
    };
    let evidence = serde_json::to_value(C::package_evidence()).map_err(|error| {
        ServiceRuntimeError::Server(Box::new(ServerError::Internal(error.to_string())))
    })?;
    let body = serde_json::json!({ "participantId": C::ID, "packageEvidence": evidence });
    let subject = |name: &str| {
        trellis_protocol::derive_rpc_subject(API, name).map_err(|error| {
            ServiceRuntimeError::Server(Box::new(ServerError::Internal(error.to_string())))
        })
    };
    let submit_subject = subject("ServiceUpdates.Submit")?;
    let status_subject = subject("ServiceUpdates.Status")?;
    let submit =
        || client.request_json_value(API, action("ServiceUpdates.Submit"), &submit_subject, &body);
    let waited = async {
        let mut update = submit().await?["update"].take();
        let mut shown = None;
        let mut backoff = crate::retry::Backoff::new(
            std::time::Duration::from_secs(1),
            std::time::Duration::from_secs(15),
        );
        loop {
            let review_url = update["reviewUrl"].as_str().map(str::to_owned);
            let deployment = update["deploymentId"]
                .as_str()
                .unwrap_or_default()
                .to_owned();
            match update["state"].as_str() {
                Some("applied") => return Ok(()),
                Some("rejected") => {
                    return Err(ServiceRuntimeError::UpdateRejected {
                        review: review_url
                            .unwrap_or_else(|| format!("trellis svc {deployment} updates")),
                    })
                }
                Some("superseded") => {
                    update = submit().await?["update"].take();
                    continue;
                }
                _ => {}
            }
            let update_id = update["updateId"].as_str().unwrap_or_default().to_owned();
            if shown.as_deref() != Some(update_id.as_str()) {
                lifecycle.status(&format!(
                    "Waiting for approval: {}",
                    review_url
                        .clone()
                        .unwrap_or_else(|| format!("trellis svc {deployment} approve"))
                ));
                tracing::warn!(
                    participant = C::ID,
                    review_url,
                    "This build asks for new access; waiting for an administrator to approve it"
                );
                match &review_url {
                Some(review_url) => {
                    let qr = qrcode::QrCode::new(review_url.as_bytes())
                        .map(|code| {
                            code.render::<qrcode::render::unicode::Dense1x2>()
                                .quiet_zone(true)
                                .build()
                        })
                        .unwrap_or_default();
                    eprintln!(
                        "\n{} needs an administrator to approve its update.\nOpen {review_url}\nor scan:\n{qr}",
                        C::ID
                    );
                }
                None => eprintln!(
                    "\n{} needs an administrator to approve its update with\n  trellis svc {deployment} approve",
                    C::ID
                ),
            }
                shown = Some(update_id);
            }
            tokio::time::sleep(backoff.failed()).await;
            update = client
                .request_json_value(
                    API,
                    action("ServiceUpdates.Status"),
                    &status_subject,
                    &serde_json::json!({ "updateId": update["updateId"] }),
                )
                .await?["update"]
                .take();
        }
    };
    match waited.await {
        // Approval retires this session, sometimes before Submit's reply
        // arrives, and its replacement may not be admitted yet.
        // Connecting again shows whether the update installed; if not,
        // Submit returns the same update.
        Err(ServiceRuntimeError::Client(error)) if connection_was_replaced(&error) => Ok(()),
        result => result,
    }
}

/// A failed job submission to `queue_type` as service code sees it: a
/// refusal for lack of room names the queue, and anything else is a message.
pub(super) fn submit_failure<E: std::fmt::Display>(
    queue_type: &str,
    error: &crate::jobs::JobManagerError<E>,
) -> JobsError {
    let message = error.to_string();
    crate::client::ResourceExhausted::from_text("jobs", queue_type, &message)
        .map_or(JobsError::Message { message }, JobsError::ResourceExhausted)
}

pub(super) fn parse_bootstrap_binding(
    client: &TrellisClient,
) -> Result<CoreBootstrapBinding, ServiceRuntimeError> {
    client
        .service_bootstrap_binding()
        .cloned()
        .ok_or(ServiceRuntimeError::MissingBootstrapBinding)
}

/// Whether a participant's declared Event Subscribe needs authorize ephemeral
/// delivery for one event. A declared durable consumer is not included.
#[must_use]
pub(crate) fn ephemeral_event_authorized(needs: &[&str], event_name: &str) -> bool {
    let need = format!("event:{event_name}");
    needs.contains(&need.as_str())
}

pub(super) fn service_event_context_from_headers(
    mode: ServiceEventListenerMode,
    group: Option<String>,
    headers: Option<&HeaderMap>,
    publisher: Option<ServiceEventPublisherContext>,
) -> ServiceEventListenerContext {
    let headers = headers.cloned().unwrap_or_default();
    ServiceEventListenerContext {
        mode,
        group,
        id: headers
            .get("Nats-Msg-Id")
            .map(|value| value.as_str().to_string()),
        time: headers
            .get("Trellis-Event-Time")
            .map(|value| value.as_str().to_string()),
        traceparent: headers
            .get("traceparent")
            .map(|value| value.as_str().to_string()),
        headers,
        publisher,
    }
}

pub(super) async fn listen_event_with_bindings<D, F, Fut>(
    service: &ServiceHandle,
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
    let client = &service.client;
    let auth = service.auth.clone();
    let bindings = &service.resources().event_consumers;
    let event_listeners = Arc::clone(&service.event_listeners);
    let failures = service.event_failures.clone();
    let event_api_id = event_api_id.to_owned();
    let event_name = D::KEY
        .split_once('.')
        .map_or(D::KEY, |(_, name)| name)
        .to_owned();
    let publish_action = trellis_protocol::CatalogActionIdentity {
        kind: trellis_protocol::ApiSurfaceKind::Event,
        name: event_name.clone(),
        direction: trellis_protocol::PermissionAction::Publish,
    };
    let route = crate::telemetry::instruments::route_token(
        crate::telemetry::instruments::RouteFamily::Consumer,
        &event_name,
    );
    if options.mode == ServiceEventListenerMode::Ephemeral {
        // A declared durable consumer grants Consume authority only. Raw
        // ephemeral observation needs its own Event Subscribe need; fail fast
        // rather than sitting on a subscription the broker will not deliver to.
        if !ephemeral_event_authorized(service.event_subscribe_needs, &event_name) {
            return Err(ServiceRuntimeError::Client(
                TrellisClientError::EventSubscriptionProtocol(format!(
                    "ephemeral event delivery for '{event_name}' requires an Event \
                    Subscribe authority; a declared consumer grants durable delivery only"
                )),
            ));
        }
        let subject = client.descriptor_subject(D::SUBSCRIBE_SUBJECT);
        let generations = client.transport_generations();
        let mut publication = generations.subscribe_publication();
        let timeout = Duration::from_millis(client.timeout_ms());
        let deadline = Instant::now() + timeout;
        let lease = client
            .acquire_transport(&[], std::slice::from_ref(&subject), deadline)
            .await?;
        let now_seconds = time::OffsetDateTime::now_utc().unix_timestamp();
        if !lease.covers_subscribe(&subject, now_seconds)? {
            return Err(ServiceRuntimeError::Client(
                TrellisClientError::AuthorizationUnavailable(format!(
                    "ephemeral event delivery for '{event_name}' is not authorized by current transport policy"
                )),
            ));
        }
        let events = tokio::time::timeout(
            deadline.saturating_duration_since(Instant::now()),
            crate::client::broadcast::EventInbox::subscribe(lease.nats(), &subject),
        )
        .await
        .map_err(|_| TrellisClientError::Timeout)?
        .map_err(|error| TrellisClientError::NatsRequest(error.to_string()))?;
        tokio::time::timeout(
            deadline.saturating_duration_since(Instant::now()),
            lease.nats().flush(),
        )
        .await
        .map_err(|_| TrellisClientError::Timeout)?
        .map_err(|error| TrellisClientError::NatsRequest(error.to_string()))?;
        let owner = client.authorization_owner().clone();
        let verifier = crate::service::LocalAuthVerifier::new(
            owner.clone(),
            lease.nats().clone(),
            &event_api_id,
        );
        let publish_action = publish_action.clone();
        let task = tokio::spawn(async move {
            let mut active = Some((lease, events, verifier));
            let mut backoff =
                crate::retry::Backoff::new(Duration::from_millis(250), Duration::from_secs(10));
            let mut log_limit = crate::retry::LogLimit::default();
            let mut reattaching = false;
            let mut history = crate::client::broadcast::BroadcastHistory::default();

            loop {
                if generations.terminal().is_some() {
                    return;
                }
                if active.is_none() {
                    let deadline = Instant::now() + timeout;
                    let acquired = tokio::select! {
                        result = generations.acquire_for(
                            &[],
                            std::slice::from_ref(&subject),
                            deadline,
                        ) => result,
                        _ = generations.wait_terminal() => return,
                    };
                    let lease = match acquired {
                        Ok(lease) => lease,
                        Err(error) => {
                            if generations.terminal().is_some() {
                                return;
                            }
                            if let Some(held) = log_limit.admit() {
                                tracing::warn!(
                                    event = %event_name,
                                    subject = %subject,
                                    held,
                                    error = %error,
                                    "ephemeral event subscription reattach failed; retrying"
                                );
                            }
                            if generations
                                .pace_or_terminal(backoff.failed())
                                .await
                                .is_some()
                            {
                                return;
                            }
                            continue;
                        }
                    };
                    let now_seconds = time::OffsetDateTime::now_utc().unix_timestamp();
                    match lease.covers_subscribe(&subject, now_seconds) {
                        Ok(true) => {}
                        Ok(false) => {
                            let gen_id = lease.generation_id();
                            drop(lease);
                            if let Some(held) = log_limit.admit() {
                                tracing::warn!(
                                    event = %event_name,
                                    subject = %subject,
                                    generation_id = gen_id,
                                    held,
                                    "ephemeral event authority unavailable on current generation; waiting for authorized generation"
                                );
                            }
                            loop {
                                if *publication.borrow_and_update() != Some(gen_id) {
                                    break;
                                }
                                tokio::select! {
                                    changed = publication.changed() => {
                                        if changed.is_err() {
                                            return;
                                        }
                                    }
                                    _ = generations.wait_terminal() => return,
                                }
                            }
                            continue;
                        }
                        Err(error) => {
                            drop(lease);
                            if let Some(held) = log_limit.admit() {
                                tracing::warn!(
                                    event = %event_name,
                                    subject = %subject,
                                    held,
                                    error = %error,
                                    "ephemeral event policy check failed; retrying"
                                );
                            }
                            if generations
                                .pace_or_terminal(backoff.failed())
                                .await
                                .is_some()
                            {
                                return;
                            }
                            continue;
                        }
                    }
                    let subscribed = async {
                        let events = tokio::time::timeout(
                            deadline.saturating_duration_since(Instant::now()),
                            crate::client::broadcast::EventInbox::subscribe(lease.nats(), &subject),
                        )
                        .await
                        .map_err(|_| TrellisClientError::Timeout)?
                        .map_err(|error| TrellisClientError::NatsRequest(error.to_string()))?;
                        tokio::time::timeout(
                            deadline.saturating_duration_since(Instant::now()),
                            lease.nats().flush(),
                        )
                        .await
                        .map_err(|_| TrellisClientError::Timeout)?
                        .map_err(|error| TrellisClientError::NatsRequest(error.to_string()))?;
                        Ok::<_, TrellisClientError>(events)
                    }
                    .await;
                    let events = match subscribed {
                        Ok(events) => events,
                        Err(error) => {
                            drop(lease);
                            if generations.terminal().is_some() {
                                return;
                            }
                            if let Some(held) = log_limit.admit() {
                                tracing::warn!(
                                    event = %event_name,
                                    subject = %subject,
                                    held,
                                    error = %error,
                                    "ephemeral event subscription setup failed; retrying"
                                );
                            }
                            if generations
                                .pace_or_terminal(backoff.failed())
                                .await
                                .is_some()
                            {
                                return;
                            }
                            continue;
                        }
                    };
                    backoff.succeeded();
                    if reattaching && log_limit.recovered() {
                        tracing::info!(
                            event = %event_name,
                            subject = %subject,
                            generation_id = lease.generation_id(),
                            "ephemeral event subscription reattached after transport recovery"
                        );
                    }
                    reattaching = false;
                    let verifier = crate::service::LocalAuthVerifier::new(
                        owner.clone(),
                        lease.nats().clone(),
                        &event_api_id,
                    );
                    active = Some((lease, events, verifier));
                }

                let Some((lease, events, event_auth)) = active.as_mut() else {
                    continue;
                };
                let gen_id = lease.generation_id();
                if (*publication.borrow_and_update()).is_some_and(|id| id != gen_id) {
                    active = None;
                    reattaching = true;
                    continue;
                }

                let mut message = tokio::select! {
                    message = events.next() => match message {
                        Some(message) => message,
                        None => {
                            active = None;
                            reattaching = true;
                            continue;
                        }
                    },
                    () = lease.wait_lost() => {
                        active = None;
                        reattaching = true;
                        continue;
                    }
                    changed = publication.changed() => {
                        if changed.is_err() {
                            return;
                        }
                        if (*publication.borrow_and_update()).is_some_and(|id| id != gen_id) {
                            active = None;
                            reattaching = true;
                        }
                        continue;
                    }
                    _ = generations.wait_terminal() => return,
                };

                let observation = crate::telemetry::lifecycle::Observation::start(
                    crate::telemetry::instruments::DurationFamily::EventProcess,
                    vec![crate::telemetry::KeyValue::new("trellis.route", route)],
                    "cancelled",
                );
                let publisher = match history
                    .verify(event_auth, &mut message, &event_api_id, &publish_action)
                    .await
                {
                    Ok(publisher) => publisher,
                    Err(error) => {
                        observation.finish(match &error {
                            crate::service::EventVerificationFailure::Retryable(_) => "unavailable",
                            crate::service::EventVerificationFailure::Rejected(_) => "invalid",
                        });
                        if let Some(held) = log_limit.admit() {
                            tracing::warn!(subject=%message.subject,error=%error.message(),held,"Event auth validation failed");
                        }
                        continue;
                    }
                };
                let context = service_event_context_from_headers(
                    ServiceEventListenerMode::Ephemeral,
                    None,
                    message.headers.as_ref(),
                    Some(publisher),
                );
                let event = match serde_json::from_slice::<D::Event>(&message.payload) {
                    Ok(event) => event,
                    Err(error) => {
                        observation.finish("invalid");
                        let trace_id = context
                            .traceparent
                            .as_deref()
                            .and_then(crate::service::request_loop::trace_id_from_traceparent);
                        tracing::error!(
                            event_id = context.id.as_deref(),
                            event = %event_name,
                            subject = %message.subject,
                            trace_id,
                            %error,
                            "dropping undecodable ephemeral event",
                        );
                        continue;
                    }
                };
                let attempt_span = tracing::info_span!(parent: None, "trellis.event.attempt.start", "trellis.route" = route);
                if let Some(headers) = message.headers.as_ref() {
                    let pairs: Vec<_> = headers
                        .iter()
                        .flat_map(|(name, values)| {
                            values
                                .iter()
                                .map(move |value| (name.to_string(), value.as_str().to_owned()))
                        })
                        .collect();
                    let carrier = crate::telemetry::propagation::extract_context(&pairs);
                    let linked = carrier.span().span_context().clone();
                    if linked.is_valid() {
                        attempt_span.add_link(linked);
                    }
                }
                let attempt_context = opentelemetry::Context::new()
                    .with_remote_span_context(attempt_span.context().span().span_context().clone());
                drop(attempt_span);
                // A panic is this event's failure, as an error is.
                let handled = crate::service::request_loop::catch_handler_panic(
                    async { handler(event, context.clone()).await }.with_context(attempt_context),
                )
                .await
                .unwrap_or_else(|panic| {
                    Err(ServerError::Internal(format!(
                        "event handler panicked: {panic}"
                    )))
                });
                if let Err(error) = handled {
                    // An ephemeral delivery is never redelivered: its
                    // failure is logged once and the listener goes on
                    // with the next event, as in TypeScript.
                    observation.finish("error");
                    let trace_id = context
                        .traceparent
                        .as_deref()
                        .and_then(crate::service::request_loop::trace_id_from_traceparent);
                    tracing::warn!(
                        event_id = context.id.as_deref(),
                        event = %event_name,
                        subject = %message.subject,
                        trace_id,
                        %error,
                        "event handler failed",
                    );
                    continue;
                }
                observation.finish("ok");
            }
        });
        return Ok(ServiceEventListenerHandle::new(
            Some(task.abort_handle()),
            None,
        ));
    }

    let subject = client.descriptor_subject(D::SUBSCRIBE_SUBJECT);
    let (group, binding) =
        resolve_event_consumer_binding(bindings, &subject, options.group.as_deref())?;
    validate_event_listener_concurrency(&group, binding.concurrency, None)?;
    let key = DurableEventListenerKey {
        stream: binding.stream.clone(),
        durable_name: binding.consumer_name.clone(),
    };
    let context = ServiceEventListenerContext {
        mode: ServiceEventListenerMode::Durable,
        group: Some(group),
        id: None,
        time: None,
        traceparent: None,
        headers: HeaderMap::new(),
        publisher: None,
    };
    let handler = Arc::new(handler);
    let handler_id = SERVICE_EVENT_HANDLER_ID.fetch_add(1, Ordering::Relaxed);
    let handler: SharedEventHandler = Arc::new(move |payload, context| {
        let handler = Arc::clone(&handler);
        let event = serde_json::from_slice::<D::Event>(&payload)
            .map_err(TrellisClientError::from)
            .map_err(ServiceRuntimeError::from);
        Box::pin(async move {
            let event = event?;
            // A panic is this delivery's failure, as an error is: it is
            // logged and the delivery is tried again.
            crate::service::request_loop::catch_handler_panic(async {
                handler(event, context.clone()).await
            })
            .await
            .unwrap_or_else(|panic| {
                Err(ServerError::Internal(format!(
                    "event handler panicked: {panic}"
                )))
            })
            .map_err(|source| ServiceRuntimeError::EventHandler {
                source: Box::new(source),
                context: Box::new(context),
            })
        })
    });

    let mut listeners = lock_service_event_listeners(&event_listeners);
    if let Some(listener) = listeners.get_mut(&key) {
        validate_event_listener_concurrency(
            context.group.as_deref().expect("durable listener group"),
            binding.concurrency,
            Some(listener.concurrency),
        )?;
        for (pattern, registration) in &listener.registrations {
            if event_patterns_overlap(pattern, &subject)
                && (pattern != &subject
                    || registration.event_api_id != event_api_id
                    || registration.event_name != event_name
                    || registration.publish_action != publish_action)
            {
                return Err(TrellisClientError::EventSubscriptionProtocol(format!(
                    "event registration '{subject}' overlaps '{pattern}'"
                ))
                .into());
            }
        }
        listener
            .registrations
            .entry(subject.clone())
            .or_insert_with(|| EventRegistration {
                event_api_id: event_api_id.clone(),
                event_name: event_name.clone(),
                publish_action: publish_action.clone(),
                handlers: BTreeMap::new(),
            })
            .handlers
            .insert(handler_id, handler);
        return Ok(ServiceEventListenerHandle::new(
            None,
            Some(ServiceEventListenerRegistration {
                event_listeners: Arc::clone(&event_listeners),
                key,
                subject,
                handler_id,
            }),
        ));
    }

    let subscribe_options = EventSubscribeOptions {
        stream: Some(binding.stream.clone()),
        mode: EventSubscriptionMode::Durable,
        replay: EventReplayPolicy::New,
        durable_name: Some(binding.consumer_name.clone()),
    };
    let pull_abort_handles = (0..binding.concurrency)
        .map(|_| {
            let pull = run_durable_event_pull_loop(
                Arc::clone(client),
                auth.clone(),
                Arc::clone(&event_listeners),
                service.event_drain.clone(),
                service.event_drain.attaching(),
                DurableEventPullConfig {
                    key: key.clone(),
                    subscribe_options: subscribe_options.clone(),
                    replay_subscribe_options: EventSubscribeOptions {
                        stream: Some(binding.replay_binding.stream.clone()),
                        mode: EventSubscriptionMode::Durable,
                        replay: EventReplayPolicy::New,
                        durable_name: Some(binding.replay_binding.consumer_name.clone()),
                    },
                    context: context.clone(),
                    ack_wait: Duration::from_millis(binding.ack_wait_ms.unsigned_abs()),
                    backoff: binding
                        .backoff_ms
                        .iter()
                        .map(|delay| Duration::from_millis(delay.unsigned_abs()))
                        .collect(),
                    max_deliver: binding.max_deliver.unsigned_abs(),
                    resource_id: binding.resource_id.clone(),
                },
            );
            let failures = failures.clone();
            tokio::spawn(async move {
                if let Err(error) = pull.await {
                    let _ = failures.send(error);
                }
            })
            .abort_handle()
        })
        .collect();
    listeners.insert(
        key.clone(),
        SharedDurableEventListener {
            registrations: BTreeMap::from([(
                subject.clone(),
                EventRegistration {
                    event_api_id,
                    event_name,
                    publish_action,
                    handlers: BTreeMap::from([(handler_id, handler)]),
                },
            )]),
            concurrency: binding.concurrency,
            pull_abort_handles,
        },
    );
    drop(listeners);

    Ok(ServiceEventListenerHandle::new(
        None,
        Some(ServiceEventListenerRegistration {
            event_listeners,
            key,
            subject,
            handler_id,
        }),
    ))
}

pub(super) fn validate_event_listener_concurrency(
    group: &str,
    requested: u32,
    existing: Option<u32>,
) -> Result<(), ServiceRuntimeError> {
    if requested == 0 {
        return Err(ServiceRuntimeError::InvalidEventListenerConcurrency {
            group: group.to_string(),
            concurrency: requested,
        });
    }
    if let Some(existing) = existing.filter(|existing| *existing != requested) {
        return Err(ServiceRuntimeError::EventListenerConcurrencyMismatch {
            group: group.to_string(),
            existing,
            requested,
        });
    }
    Ok(())
}

pub(super) fn lock_service_event_listeners(
    event_listeners: &SharedDurableEventListeners,
) -> std::sync::MutexGuard<'_, BTreeMap<DurableEventListenerKey, SharedDurableEventListener>> {
    event_listeners
        .lock()
        .unwrap_or_else(|error| error.into_inner())
}

pub(super) fn remove_service_event_listener_registration(
    registration: ServiceEventListenerRegistration,
) {
    let mut listeners = lock_service_event_listeners(&registration.event_listeners);
    let Some(listener) = listeners.get_mut(&registration.key) else {
        return;
    };
    if let Some(event) = listener.registrations.get_mut(&registration.subject) {
        event.handlers.remove(&registration.handler_id);
        if event.handlers.is_empty() {
            listener.registrations.remove(&registration.subject);
        }
    }
    if listener.registrations.is_empty() {
        if let Some(listener) = listeners.remove(&registration.key) {
            for handle in listener.pull_abort_handles {
                handle.abort();
            }
        }
    }
}

pub(super) fn remove_service_event_listeners(event_listeners: &SharedDurableEventListeners) {
    let listeners = std::mem::take(&mut *lock_service_event_listeners(event_listeners));
    for (_, listener) in listeners {
        for handle in listener.pull_abort_handles {
            handle.abort();
        }
    }
}

pub(super) enum DurableRetryOutcome {
    Continue,
    Stop,
}

pub(super) async fn wait_durable_retry(
    drain: &EventDrain,
    manager: &crate::client::TransportGenerationManager,
    backoff: &mut crate::retry::Backoff,
    log_limit: &mut crate::retry::LogLimit,
    consumer: &str,
    error: &TrellisClientError,
    phase: &str,
) -> Result<DurableRetryOutcome, ServiceRuntimeError> {
    let delay = backoff.failed();
    if let Some(suppressed) = log_limit.admit() {
        tracing::warn!(
            %consumer,
            %phase,
            %error,
            suppressed,
            retry_ms = delay.as_millis() as u64,
            "durable event consumer unavailable; retrying",
        );
    }
    tokio::select! {
        biased;
        () = drain.draining() => Ok(DurableRetryOutcome::Stop),
        cause = manager.pace_or_terminal(delay) => match cause {
            Some(cause) => Err(cause.client_error().into()),
            None => Ok(DurableRetryOutcome::Continue),
        }
    }
}

pub(super) async fn run_durable_event_pull_loop(
    client: Arc<TrellisClient>,
    auth: LocalAuthVerifier,
    event_listeners: SharedDurableEventListeners,
    drain: EventDrain,
    attaching: AttachingGuard,
    config: DurableEventPullConfig,
) -> Result<(), ServiceRuntimeError> {
    // Counted while it runs, so a stopping service knows when its deliveries
    // are settled.
    let _running = drain.enter();
    let manager = client.transport_generations();
    // Initial 100 ms backoff matches consumer provisioning cadence and caps at 30 s.
    let mut attach_backoff = crate::retry::Backoff::new(
        Duration::from_millis(DURABLE_EVENT_CONSUMER_RETRY_MS),
        Duration::from_secs(30),
    );
    let mut attach_log_limit = crate::retry::LogLimit::default();
    // The service serves only once the broker has this loop's consumers, the
    // original and the replay one; until then a delivery has nowhere to go.
    let consumers = [&config.subscribe_options, &config.replay_subscribe_options];
    loop {
        if drain.is_draining() {
            return Ok(());
        }
        let found = async {
            let lease = client
                .acquire_transport(&[], &[], client.transport_deadline())
                .await?;
            let jetstream = async_nats::jetstream::new(lease.nats().clone());
            for options in consumers {
                let (Some(stream), Some(name)) = (&options.stream, &options.durable_name) else {
                    continue;
                };
                use async_nats::jetstream::consumer::pull;
                let lookup = jetstream.get_consumer_from_stream::<pull::Config, _, _>(name, stream);
                tokio::time::timeout(Duration::from_millis(client.timeout_ms()), lookup)
                    .await
                    .map_err(|_| TrellisClientError::Timeout)?
                    .map_err(|error| TrellisClientError::NatsRequest(error.to_string()))?;
            }
            Ok::<(), TrellisClientError>(())
        }
        .await;
        match found {
            Ok(()) => {
                if attach_log_limit.recovered() {
                    tracing::info!(
                        consumer = %config.key.durable_name,
                        "durable event consumer attached",
                    );
                }
                break;
            }
            Err(error)
                if is_missing_durable_event_consumer_error(&error)
                    || durable_event_transport_error_is_retryable(&error) =>
            {
                match wait_durable_retry(
                    &drain,
                    &manager,
                    &mut attach_backoff,
                    &mut attach_log_limit,
                    &config.key.durable_name,
                    &error,
                    "attach",
                )
                .await
                {
                    Ok(DurableRetryOutcome::Stop) => return Ok(()),
                    Ok(DurableRetryOutcome::Continue) => {}
                    Err(terminal) => {
                        attaching.failed();
                        return Err(terminal);
                    }
                }
            }
            Err(error) => {
                attaching.failed();
                return Err(error.into());
            }
        }
    }
    drop(attaching);
    // A delivery waits until the service serves; one that stops first takes
    // none.
    if !drain.wait_serving().await {
        return Ok(());
    }
    let mut replay = false;
    let mut probe_original = false;
    let mut original_consumer_opened = false;
    // Initial 100 ms backoff preserves fast transient recovery and caps at 30 s.
    let mut retry_backoff = crate::retry::Backoff::new(
        Duration::from_millis(DURABLE_EVENT_CONSUMER_RETRY_MS),
        Duration::from_secs(30),
    );
    let mut retry_log_limit = crate::retry::LogLimit::default();
    // Transient transport recovery is paced by the logical connection, not an
    // arbitrary per-loop window: the durable intake keeps consuming while a
    // usable generation returns, and stops only on an authoritative logical
    // terminal cause. Application errors and a missing durable consumer keep
    // their own fail-fast paths below.
    let mut settle_failure: Option<TrellisClientError> = None;
    // A message-settle transport failure (ack/nak/term/progress) enters the same
    // paced recovery instead of tearing down the service runtime; a permanent
    // protocol failure still propagates. Application handler failures are handled
    // inline below and never re-run here.
    macro_rules! settle {
        ($label:lifetime, $operation:expr) => {
            match $operation {
                Ok(value) => value,
                Err(error) => {
                    if durable_event_transport_error_is_retryable(&error) {
                        settle_failure = Some(error);
                        break $label;
                    }
                    return Err(error.into());
                }
            }
        };
    }
    loop {
        // A stopping service fetches no more deliveries.
        if drain.is_draining() {
            return Ok(());
        }
        let is_replay = replay;
        // Alternate when both cursors are busy. After draining replay,
        // park only on originals, never on the empty replay cursor.
        let skip_empty = is_replay || probe_original;
        replay = !replay;
        probe_original = false;
        let (messages, auth) = match async {
            let lease = client
                .acquire_transport(&[], &[], client.transport_deadline())
                .await?;
            let verifier = LocalAuthVerifier::new(
                client.authorization_owner().clone(),
                lease.nats().clone(),
                auth.api_id(),
            );
            let messages = client
                .event_messages_with_transport::<serde_json::Value>(
                    lease,
                    if is_replay {
                        config.replay_subscribe_options.clone()
                    } else {
                        config.subscribe_options.clone()
                    },
                    None,
                    Some(1),
                    skip_empty,
                )
                .await?;
            Ok::<_, TrellisClientError>((messages, verifier))
        }
        .await
        {
            Ok(messages) => messages,
            Err(error)
                if missing_durable_event_consumer_is_retryable(
                    &error,
                    is_replay,
                    original_consumer_opened,
                ) || durable_event_transport_error_is_retryable(&error) =>
            {
                match wait_durable_retry(
                    &drain,
                    &manager,
                    &mut retry_backoff,
                    &mut retry_log_limit,
                    &config.key.durable_name,
                    &error,
                    "open",
                )
                .await?
                {
                    DurableRetryOutcome::Stop => return Ok(()),
                    DurableRetryOutcome::Continue => continue,
                }
            }
            Err(error) => return Err(error.into()),
        };
        if !is_replay {
            original_consumer_opened = true;
        }
        let mut messages = messages.take(1);

        'batch: loop {
            // The bounded pull owns its subscription until the broker completes
            // delivery or expiry; a local timer must not abandon an issued pull.
            let Some(result) = messages.next().await else {
                retry_backoff.succeeded();
                if retry_log_limit.recovered() {
                    tracing::info!(
                        consumer = %config.key.durable_name,
                        "durable event consumer recovered",
                    );
                }
                break;
            };
            let message = match result {
                Ok(message) => {
                    probe_original = is_replay;
                    retry_backoff.succeeded();
                    if retry_log_limit.recovered() {
                        tracing::info!(
                            consumer = %config.key.durable_name,
                            "durable event consumer recovered",
                        );
                    }
                    message
                }
                Err(error)
                    if missing_durable_event_consumer_is_retryable(
                        &error,
                        is_replay,
                        original_consumer_opened,
                    ) || durable_event_transport_error_is_retryable(&error) =>
                {
                    match wait_durable_retry(
                        &drain,
                        &manager,
                        &mut retry_backoff,
                        &mut retry_log_limit,
                        &config.key.durable_name,
                        &error,
                        "receive",
                    )
                    .await?
                    {
                        DurableRetryOutcome::Stop => return Ok(()),
                        DurableRetryOutcome::Continue => break,
                    }
                }
                Err(error) => return Err(error.into()),
            };
            // A pull already issued when the stop began can still return a
            // delivery; give it straight back for another instance.
            if drain.is_draining() {
                let _ = message.nak_after(Duration::ZERO).await;
                return Ok(());
            }
            let mut replay_envelope = if is_replay {
                match serde_json::from_slice::<ConsumerReplayEnvelope>(message.payload()) {
                    Ok(envelope) => Some(envelope),
                    Err(error) => {
                        tracing::error!(
                            consumer = %config.key.durable_name,
                            subject = %message.subject(),
                            stream_sequence = message.stream_sequence().ok(),
                            %error,
                            "terminating malformed durable replay envelope",
                        );
                        settle!('batch, message.term().await);
                        continue;
                    }
                }
            } else {
                None
            };
            let mut trusted_replay_publication = None;
            if let Some(envelope) = &mut replay_envelope {
                if envelope.resource_id != config.resource_id
                    || envelope.original_record_sequence == 0
                {
                    settle!('batch, message.nak_after(Duration::ZERO).await);
                    continue;
                }
                let generation = envelope.generation;
                let reject_replay = async |reason: &str| {
                    crate::generated::Client::from_client(Arc::clone(&client))
                        .call::<ConsumerReportDelivery>(&ConsumerDeliveryReport {
                            resource_id: config.resource_id.clone(),
                            source_stream: config
                                .replay_subscribe_options
                                .stream
                                .clone()
                                .unwrap_or_default(),
                            source_sequence: message.stream_sequence()?.to_string(),
                            delivery_count: message.delivery_count(),
                            delivery_proof: message.delivery_proof()?,
                            replay_generation: Some(generation),
                            outcome: "unreplayable".into(),
                            error: Some(reason.into()),
                        })
                        .await
                        .map_err(|error| {
                            TrellisClientError::EventSubscriptionProtocol(error.to_string())
                        })?;
                    message.term().await
                };
                let inspected = match crate::generated::Client::from_client(Arc::clone(&client))
                    .call::<ConsumerDeadLetterInspect>(&ConsumerDeadLetterInspectInput {
                        resource_id: config.resource_id.clone(),
                        dead_letter_id: envelope.dead_letter_id.clone(),
                    })
                    .await
                {
                    Ok(inspected) => inspected,
                    Err(error) => {
                        tracing::warn!(error = %error, "Replay state inspection unavailable");
                        let delivery = message.delivery_count();
                        let delay = config
                            .backoff
                            .get(delivery.saturating_sub(1) as usize)
                            .or_else(|| config.backoff.last())
                            .copied()
                            .unwrap_or(config.ack_wait);
                        settle!('batch, message.nak_after(delay).await);
                        continue;
                    }
                };
                let detail = inspected.get("deadLetter").unwrap_or(&inspected);
                let dead_letter = detail.get("deadLetter").unwrap_or(detail);
                trusted_replay_publication = detail
                    .get("originalPublishedAt")
                    .and_then(serde_json::Value::as_str)
                    .zip(dead_letter.get("originalSequence"))
                    .and_then(|(published_at, sequence)| {
                        serde_json::from_value::<trellis_protocol::U64s>(sequence.clone())
                            .ok()
                            .map(
                                |stream_sequence| trellis_protocol::OriginalEventPublication {
                                    published_at: published_at.to_owned(),
                                    stream_sequence,
                                },
                            )
                    });
                let projected_generation = dead_letter.get("generation").and_then(|value| {
                    value
                        .as_u64()
                        .or_else(|| value.as_str().and_then(|value| value.parse().ok()))
                });
                if projected_generation.is_none_or(|generation| generation < envelope.generation) {
                    settle!(
                        'batch,
                        message
                            .nak_after(Duration::from_millis(DURABLE_EVENT_CONSUMER_RETRY_MS))
                            .await
                    );
                    continue;
                }
                if projected_generation != Some(envelope.generation)
                    || !matches!(
                        dead_letter.get("state").and_then(serde_json::Value::as_str),
                        Some("replayPending" | "replaying")
                    )
                {
                    settle!('batch, message.ack().await);
                    continue;
                }
                // The signed inspection binds provenance to the retained bytes. A replay
                // envelope alone cannot substitute another event under this timestamp.
                let retained = detail
                    .get("originalSubject")
                    .and_then(serde_json::Value::as_str)
                    .zip(
                        detail
                            .get("originalPayload")
                            .and_then(serde_json::Value::as_str),
                    )
                    .zip(detail.get("originalHeaders").cloned());
                let Some(((subject, payload), headers)) = retained else {
                    if let Err(error) = reject_replay("retained event fields unavailable").await {
                        tracing::warn!(%error, "Replay terminal report unavailable");
                        settle!('batch, message.nak_after(Duration::from_secs(5)).await);
                    }
                    continue;
                };
                let (Ok(payload), Ok(headers)) = (
                    STANDARD.decode(payload),
                    serde_json::from_value::<BTreeMap<String, String>>(headers),
                ) else {
                    if let Err(error) = reject_replay("retained event encoding invalid").await {
                        tracing::warn!(%error, "Replay terminal report unavailable");
                        settle!('batch, message.nak_after(Duration::from_secs(5)).await);
                    }
                    continue;
                };
                envelope.original_subject = subject.to_owned();
                envelope.original_payload_bytes = payload;
                envelope.original_headers = headers
                    .into_iter()
                    .map(|(name, value)| (name, vec![value]))
                    .collect();
            }
            let effective_subject = replay_envelope.as_ref().map_or_else(
                || message.subject(),
                |envelope| envelope.original_subject.as_str(),
            );
            let registration = lock_service_event_listeners(&event_listeners)
                .get(&config.key)
                .and_then(|listener| {
                    listener
                        .registrations
                        .iter()
                        .find(|(pattern, _)| event_patterns_overlap(pattern, effective_subject))
                        .map(|(_, registration)| registration.clone())
                });
            let Some(registration) = registration else {
                tracing::warn!(subject = %message.subject(), "No registered event handler; retaining message for redelivery");
                settle!('batch, message.nak_after(Duration::from_secs(5)).await);
                continue;
            };
            let mut replay_headers = HeaderMap::new();
            if let Some(envelope) = &replay_envelope {
                for (name, values) in &envelope.original_headers {
                    for value in values {
                        replay_headers.append(name.as_str(), value.as_str());
                    }
                }
            }
            let effective_payload = replay_envelope.as_ref().map_or_else(
                || message.payload(),
                |envelope| envelope.original_payload_bytes.as_slice(),
            );
            let effective_headers = replay_envelope
                .as_ref()
                .map_or_else(|| message.headers(), |_| Some(&replay_headers));
            let route = crate::telemetry::instruments::route_token(
                crate::telemetry::instruments::RouteFamily::Consumer,
                &registration.event_name,
            );
            let mut observations: Vec<_> = registration
                .handlers
                .values()
                .map(|_| {
                    crate::telemetry::lifecycle::Observation::start(
                        crate::telemetry::instruments::DurationFamily::EventProcess,
                        vec![crate::telemetry::KeyValue::new("trellis.route", route)],
                        "cancelled",
                    )
                })
                .collect();
            let publisher = match async {
                let original_publication = if replay_envelope.is_some() {
                    trusted_replay_publication.ok_or_else(|| {
                        crate::service::EventVerificationFailure::retryable(
                            "original broker publication metadata unavailable",
                        )
                    })?
                } else {
                    message.original_publication().map_err(|error| {
                        crate::service::EventVerificationFailure::retryable(error.to_string())
                    })?
                };
                let status = auth.historical_status(effective_headers).await?;
                auth.verify_event(
                    effective_subject,
                    effective_payload,
                    effective_headers,
                    &registration.event_api_id,
                    &registration.publish_action,
                    Some((&original_publication, &status)),
                )
                .await
            }
            .await
            {
                Ok(publisher) => publisher,
                Err(error) => {
                    tracing::warn!(
                        subject = %message.subject(),
                        error = %error.message(),
                        "Event auth validation failed"
                    );
                    match error {
                        crate::service::EventVerificationFailure::Retryable(_) => {
                            let delivery = message.delivery_count();
                            let delay = config
                                .backoff
                                .get(delivery.saturating_sub(1) as usize)
                                .or_else(|| config.backoff.last())
                                .copied()
                                .unwrap_or(config.ack_wait);
                            let result = message.nak_after(delay).await;
                            for observation in observations.drain(..) {
                                observation.finish(if result.is_ok() {
                                    "unavailable"
                                } else {
                                    "error"
                                });
                            }
                            settle!('batch, result);
                        }
                        crate::service::EventVerificationFailure::Rejected(_) => {
                            if let Some(envelope) = &replay_envelope {
                                settle!('batch, message.ack_progress().await);
                                let report = ConsumerDeliveryReport {
                                    resource_id: config.resource_id.clone(),
                                    source_stream: config
                                        .replay_subscribe_options
                                        .stream
                                        .clone()
                                        .unwrap_or_default(),
                                    source_sequence: message.stream_sequence()?.to_string(),
                                    delivery_count: message.delivery_count(),
                                    delivery_proof: message.delivery_proof()?,
                                    replay_generation: Some(envelope.generation),
                                    outcome: "unreplayable".to_owned(),
                                    error: Some(error.message().to_owned()),
                                };
                                if let Err(error) =
                                    crate::generated::Client::from_client(Arc::clone(&client))
                                        .call::<ConsumerReportDelivery>(&report)
                                        .await
                                {
                                    tracing::warn!(%error, consumer = %config.key.durable_name, "Replay delivery report unavailable");
                                    for observation in observations.drain(..) {
                                        observation.finish("error");
                                    }
                                    continue;
                                }
                                let result = message.term().await;
                                for observation in observations.drain(..) {
                                    observation.finish(if result.is_ok() {
                                        "invalid"
                                    } else {
                                        "error"
                                    });
                                }
                                settle!('batch, result);
                            } else {
                                let result = message.term().await;
                                for observation in observations.drain(..) {
                                    observation.finish(if result.is_ok() {
                                        "invalid"
                                    } else {
                                        "error"
                                    });
                                }
                                settle!('batch, result);
                            }
                        }
                    }
                    continue;
                }
            };
            let attempt_span = tracing::info_span!(parent: None, "trellis.event.attempt.start", "trellis.route" = route);
            if let Some(headers) = effective_headers {
                let pairs: Vec<_> = headers
                    .iter()
                    .flat_map(|(name, values)| {
                        values
                            .iter()
                            .map(move |value| (name.to_string(), value.as_str().to_owned()))
                    })
                    .collect();
                let carrier = crate::telemetry::propagation::extract_context(&pairs);
                let linked = carrier.span().span_context().clone();
                if linked.is_valid() {
                    attempt_span.add_link(linked);
                }
            }
            let attempt_context = opentelemetry::Context::new()
                .with_remote_span_context(attempt_span.context().span().span_context().clone());
            drop(attempt_span);
            let mut handled = true;
            let delivery = message.delivery_count();
            let effective_wait = config
                .backoff
                .get(delivery.saturating_sub(1) as usize)
                .or_else(|| config.backoff.last())
                .copied()
                .unwrap_or(config.ack_wait);
            let progress_interval = durable_event_progress_interval(effective_wait);
            let mut completed: Vec<crate::telemetry::lifecycle::Observation> = Vec::new();
            let mut observations = observations.into_iter();
            for handler in registration.handlers.values() {
                let observation = observations.next().expect("one observation per handler");
                let context = service_event_context_from_headers(
                    config.context.mode,
                    config.context.group.clone(),
                    effective_headers,
                    Some(publisher.clone()),
                );
                let future =
                    async { handler(Bytes::copy_from_slice(effective_payload), context).await }
                        .with_context(attempt_context.clone());
                tokio::pin!(future);
                let mut progress = tokio::time::interval(progress_interval);
                progress.tick().await;
                let result = loop {
                    tokio::select! {
                        result = &mut future => break result,
                        () = drain.hand_back_requested() => {
                            // Past the stop timeout: hand the delivery back now
                            // instead of leaving it to its acknowledgement deadline.
                            let _ = message.nak_after(Duration::ZERO).await;
                            return Ok(());
                        }
                        _ = progress.tick() => {
                            // A progress-ack transport failure must never drop the
                            // in-flight handler: it is already-accepted work. Record
                            // the recovery need and keep waiting for the handler to
                            // finish before the batch is re-opened.
                            if let Err(error) = message.ack_progress().await {
                                if durable_event_transport_error_is_retryable(&error) {
                                    settle_failure = Some(error);
                                } else {
                                    return Err(error.into());
                                }
                            }
                        }
                    }
                };
                if let Err(error) = &result {
                    // The event's own ID, which publishers send as
                    // `Nats-Msg-Id`, is the reference an operator sees in a
                    // dead letter; the trace is the publisher's, else this
                    // attempt's when it is traced.
                    let header = |name: &str| {
                        effective_headers
                            .and_then(|headers| headers.get(name))
                            .map(|value| value.as_str().to_owned())
                    };
                    let event_id = header("Nats-Msg-Id");
                    let trace_id = header("traceparent")
                        .and_then(|traceparent| {
                            crate::service::request_loop::trace_id_from_traceparent(&traceparent)
                                .map(str::to_owned)
                        })
                        .or_else(|| {
                            let context = attempt_context.span().span_context().clone();
                            context.is_valid().then(|| context.trace_id().to_string())
                        });
                    tracing::warn!(
                        event_id = event_id.as_deref(),
                        event = %registration.event_name,
                        consumer = %config.key.durable_name,
                        stream_sequence = message.stream_sequence().ok(),
                        delivery,
                        max_deliver = config.max_deliver,
                        trace_id = trace_id.as_deref(),
                        publisher_deployment = publisher.deployment_id.as_deref(),
                        publisher_instance = publisher.instance_id.as_deref(),
                        %error,
                        "event handler failed",
                    );
                    if delivery >= config.max_deliver {
                        // Exhaustion belongs to the broker advisory path; never ACK a failed
                        // delivery.
                        let result = message.nak_after(Duration::ZERO).await;
                        for earlier in completed.drain(..) {
                            earlier.finish("ok");
                        }
                        observation.finish(if result.is_ok() { "exhausted" } else { "error" });
                        settle!('batch, result);
                        handled = false;
                        break;
                    }
                    let delay = config
                        .backoff
                        .get(delivery.saturating_sub(1) as usize)
                        .or_else(|| config.backoff.last())
                        .copied()
                        .unwrap_or(Duration::ZERO);
                    let result = message.nak_after(delay).await;
                    for earlier in completed.drain(..) {
                        earlier.finish("ok");
                    }
                    observation.finish(if result.is_ok() { "retry" } else { "error" });
                    settle!('batch, result);
                    handled = false;
                    break;
                }
                completed.push(observation);
            }
            for uncalled in observations {
                uncalled.discard();
            }
            if !handled {
                continue;
            }
            if let Some(envelope) = &replay_envelope {
                settle!('batch, message.ack_progress().await);
                let report = ConsumerDeliveryReport {
                    resource_id: config.resource_id.clone(),
                    source_stream: config
                        .replay_subscribe_options
                        .stream
                        .clone()
                        .unwrap_or_default(),
                    source_sequence: message.stream_sequence()?.to_string(),
                    delivery_count: delivery,
                    delivery_proof: message.delivery_proof()?,
                    replay_generation: Some(envelope.generation),
                    outcome: "succeeded".to_owned(),
                    error: None,
                };
                if let Err(error) = crate::generated::Client::from_client(Arc::clone(&client))
                    .call::<ConsumerReportDelivery>(&report)
                    .await
                {
                    tracing::warn!(%error, consumer = %config.key.durable_name, "Replay delivery report unavailable");
                    for observation in completed {
                        observation.finish("error");
                    }
                    continue;
                }
            }
            let ack = message.ack().await;
            for observation in completed {
                observation.finish(if ack.is_ok() { "ok" } else { "error" });
            }
            settle!('batch, ack);
        }

        // A settle that failed on the transport is a paced recovery condition:
        // re-open the durable consumer on the current generation and let the
        // broker redeliver the unacknowledged message. A permanent error already
        // returned; only an authoritative logical terminal ends the loop.
        if let Some(error) = settle_failure.take() {
            if let DurableRetryOutcome::Stop = wait_durable_retry(
                &drain,
                &manager,
                &mut retry_backoff,
                &mut retry_log_limit,
                &config.key.durable_name,
                &error,
                "settle",
            )
            .await?
            {
                return Ok(());
            }
        }
    }
}

pub(super) fn durable_event_progress_interval(effective_wait: Duration) -> Duration {
    Duration::from_millis((effective_wait.as_millis() as u64 / 3).max(1))
}

pub(super) fn resolve_event_consumer_binding(
    bindings: &BTreeMap<String, crate::service::EventConsumerResourceBinding>,
    subject: &str,
    group: Option<&str>,
) -> Result<(String, crate::service::EventConsumerResourceBinding), ServiceRuntimeError> {
    if let Some(group) = group {
        let binding =
            bindings
                .get(group)
                .ok_or_else(|| ServiceRuntimeError::EventConsumerGroupNotFound {
                    group: group.to_string(),
                })?;
        if !binding
            .filter_subjects
            .iter()
            .any(|filter_subject| filter_subject == subject)
        {
            return Err(ServiceRuntimeError::EventConsumerGroupSubjectMismatch {
                group: group.to_string(),
                subject: subject.to_string(),
            });
        }
        return Ok((group.to_string(), binding.clone()));
    }

    let matches = bindings
        .iter()
        .filter(|(_, binding)| {
            binding
                .filter_subjects
                .iter()
                .any(|filter_subject| filter_subject == subject)
        })
        .collect::<Vec<_>>();
    match matches.as_slice() {
        [] => Err(ServiceRuntimeError::MissingEventConsumerGroup {
            subject: subject.to_string(),
        }),
        [(group, binding)] => Ok(((*group).clone(), (*binding).clone())),
        _ => Err(ServiceRuntimeError::AmbiguousEventConsumerGroup {
            subject: subject.to_string(),
            groups: matches.iter().map(|(group, _)| (*group).clone()).collect(),
        }),
    }
}

pub(super) fn is_missing_durable_event_consumer_error(error: &TrellisClientError) -> bool {
    let TrellisClientError::NatsRequest(message) = error else {
        return false;
    };

    let message = message.to_ascii_lowercase();
    message.contains("consumer not found")
        || message.contains("consumer does not exist")
        || message.contains("no consumer")
        || message.contains("consumer is paused")
        || message.contains("consumer paused")
}

pub(super) fn missing_durable_event_consumer_is_retryable(
    error: &TrellisClientError,
    is_replay: bool,
    original_consumer_opened: bool,
) -> bool {
    is_missing_durable_event_consumer_error(error) && (is_replay || !original_consumer_opened)
}

/// Whether a durable event intake error is a transient transport condition.
///
/// A revoked or refreshing authorization context, a suspended transport, a
/// recovering generation, and a raw NATS transport/request failure are all
/// transient for a generation-following intake loop: it must keep consuming
/// rather than tear down the whole service runtime. Such a recoverable outage is
/// paced indefinitely until the logical connection latches an authoritative
/// terminal cause; individual operation callers retain their own deadlines.
///
/// The class matches the client's transport-`unavailable` outcome
/// classification. Non-transport errors stay terminal: an uninstalled bootstrap
/// context, protocol/codec failures, and a misconfigured subscription. A
/// missing or paused durable consumer has its own guard and is not folded in.
pub(super) fn durable_event_transport_error_is_retryable(error: &TrellisClientError) -> bool {
    !is_missing_durable_event_consumer_error(error) && connection_was_replaced(error)
}

/// A retired session is replaced by fresh admission under the same credential;
/// the logical connection decides whether that can recover.
pub(super) fn connection_was_replaced(error: &TrellisClientError) -> bool {
    matches!(
        error,
        TrellisClientError::AuthorizationUnavailable(_)
            | TrellisClientError::TransportUnavailable(_)
            | TrellisClientError::Nats(_)
            | TrellisClientError::NatsConnect(_)
            | TrellisClientError::NatsRequest(_)
            | TrellisClientError::Timeout
            | TrellisClientError::Protocol(trellis_protocol::ProtocolError::Authorization {
                code: trellis_protocol::AuthorizationErrorCode::SessionRevoked,
                ..
            })
    )
}
