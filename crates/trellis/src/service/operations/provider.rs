use super::control::*;
use super::*;

impl<D, F, V> RuntimeOperationProvider<D, F, V>
where
    D: OperationDescriptor + 'static,
{
    pub(crate) fn new_authenticated(
        runtime: OperationHandlerRuntime<V>,
        handler: F,
        provider_participant_id: String,
        publisher: Option<Arc<crate::client::TrellisClient>>,
    ) -> Self {
        Self {
            service: runtime.service,
            provider_participant_id,
            deployment_id: runtime.deployment_id,
            executor_id: runtime.executor_id,
            connection_id: runtime.connection_id,
            repository: runtime.repository,
            mutation_gate: Arc::new(Mutex::new(())),
            active: Arc::default(),
            next_update_sequence: Arc::new(AtomicU64::new(1)),
            schemas: Arc::new(
                crate::service::schema_validation::PreparedOperationSchemas::new::<D>(),
            ),
            handler: Arc::new(handler),
            transport: runtime.transport,
            service_session_key: runtime.service_session_key,
            staging: runtime.staging,
            validator: runtime.validator,
            publisher,
            _descriptor: PhantomData,
        }
    }

    /// This provider's owner-side controls.
    pub(crate) fn registration(&self) -> OperationRegistration<D> {
        let action = D::KEY
            .split_once(":operation:")
            .expect("generated canonical Operation identity")
            .1;
        let base = trellis_protocol::derive_bound_operation_subject(
            D::API_ID,
            &self.deployment_id,
            action,
        )
        .expect("generated operation metadata must form a valid owner subject");
        OperationRegistration {
            active: Arc::clone(&self.active),
            repository: self.repository.clone(),
            transport: self.transport.clone(),
            deployment_id: self.deployment_id.clone(),
            connection_id: self.connection_id.clone(),
            reconcile_prefix: format!("{base}.reconcile"),
        }
    }

    pub(super) fn authorize_record(
        deployment_id: &str,
        context: &RequestContext,
        record: &DurableOperationRecord,
        action: PermissionAction,
    ) -> Result<(), ServerError> {
        let caller = context
            .caller
            .as_ref()
            .ok_or_else(|| ServerError::RequestDenied {
                subject: context.subject.clone(),
                session_key: context.session_key.clone().unwrap_or_default(),
            })?;
        let name = D::KEY
            .split_once(":operation:")
            .expect("generated canonical Operation identity")
            .1;
        let permission_matches = context
            .required_permission
            .as_ref()
            .is_some_and(|permission| {
                permission.api == D::API_ID
                    && permission.surface == ApiSurfaceKind::Operation
                    && permission.name == name
                    && permission.action == action
            });
        if record.api_id == D::API_ID
            && record.operation == D::KEY
            && record.deployment_id == deployment_id
            && !record.creator_principal_id.is_empty()
            && caller.principal_id == record.creator_principal_id
            && caller.binding == record.creator_binding
            && permission_matches
        {
            Ok(())
        } else {
            Err(ServerError::RequestDenied {
                subject: context.subject.clone(),
                session_key: caller.session_public_key.clone(),
            })
        }
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "resumption restores one runtime-owned handle"
    )]
    pub(super) async fn resume<Fut>(
        service: String,
        deployment_id: String,
        fence: OwnerFence,
        repository: KvOperationRepository,
        mutation_gate: Arc<Mutex<()>>,
        active: ActiveExecutions<D>,
        handler: Arc<F>,
        support: SupportTransport,
        staging: BoundStoreResourceClient,
        publisher: Option<Arc<crate::client::TrellisClient>>,
        update_subject: String,
        next_update_sequence: Arc<AtomicU64>,
        schemas: Arc<crate::service::schema_validation::PreparedOperationSchemas>,
        claimed: crate::service::RevisionedOperationRecord,
        upload_stream: Option<crate::service::transfer::OperationUploadStream>,
    ) -> Result<(), ServerError>
    where
        D::Input: DeserializeOwned,
        D::Progress: DeserializeOwned,
        D::Output: DeserializeOwned,
        F: Fn(RequestContext, D::Input, OperationControl<D>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), ServerError>> + Send + 'static,
    {
        schemas.get()?;
        let claimed = admit_operation_execution::<D>(
            &repository,
            &mutation_gate,
            &fence,
            &deployment_id,
            &claimed.record.invocation_id,
        )
        .await?
        .ok_or_else(|| ServerError::Internal("operation owner fence is stale".to_owned()))?;
        let mut cancellation = repository.watch(&claimed.record.invocation_id).await?;
        let input = serde_json::from_value(claimed.record.input.clone())?;
        let route = crate::telemetry::instruments::route_token(
            crate::telemetry::instruments::RouteFamily::Operation,
            &format!("{}:{}", D::API_ID, D::KEY),
        );
        tokio::spawn(async move {
            // Final entry admission after asynchronous setup: the captured fence,
            // identity, lease, and nonterminal state must still hold immediately
            // before user code runs. The mutation gate only fences this check.
            let admitted = admit_operation_execution::<D>(
                &repository,
                &mutation_gate,
                &fence,
                &deployment_id,
                &claimed.record.invocation_id,
            )
            .await
            .ok()
            .flatten();
            let Some(admitted) = admitted else {
                return;
            };
            let operation_id = claimed.record.invocation_id.clone();
            let cancellation_requested = admitted.record.cancellation_requested;
            // One telemetry-only terminal witness for this acquired execution.
            let witness = Arc::new(TerminalWitness::default());
            let (cancel_sender, cancel_receiver) = tokio::sync::watch::channel(
                cancellation_requested.then_some(OperationCancellationReason::Requested),
            );
            let deferred = Arc::new(AtomicBool::new(false));
            let operation_ref = OperationRefData {
                id: operation_id.clone(),
                deployment_id: claimed.record.deployment_id.clone(),
                service,
                operation: D::KEY.to_owned(),
            };
            // Every handle to this execution shares its fence, witness and
            // cancellation; only the first entry gets the live upload.
            let make_control: Arc<dyn Fn() -> OperationControl<D> + Send + Sync> = {
                let durable = DurableOperationControl {
                    repository: repository.clone(),
                    fence: fence.clone(),
                    mutation_gate: Arc::clone(&mutation_gate),
                    witness: Arc::clone(&witness),
                };
                let support = support.clone();
                let deferred = Arc::clone(&deferred);
                let cancel_receiver = cancel_receiver.clone();
                Arc::new(move || OperationControl {
                    operation_ref: operation_ref.clone(),
                    durable: durable.clone(),
                    nats: support.nats.clone(),
                    _lease: support.lease.clone(),
                    staging: staging.clone(),
                    publisher: publisher.clone(),
                    update_subject: update_subject.clone(),
                    next_update_sequence: Arc::clone(&next_update_sequence),
                    schemas: Arc::clone(&schemas),
                    cancellation: OperationCancellation {
                        receiver: cancel_receiver.clone(),
                    },
                    upload_stream: std::sync::Mutex::new(None),
                    deferred: Arc::clone(&deferred),
                    _descriptor: PhantomData,
                })
            };
            let (reentry_sender, mut reentries) = tokio::sync::mpsc::unbounded_channel();
            let _registered = ActiveExecutionGuard::register(
                &active,
                &operation_id,
                fence.owner_epoch,
                ActiveExecution {
                    owner_epoch: fence.owner_epoch,
                    control: Arc::clone(&make_control),
                    reentry: reentry_sender,
                },
            );
            let run_handler = |record: &DurableOperationRecord, input: D::Input, upload| {
                let control = make_control();
                if let Some(upload) = upload {
                    *control
                        .upload_stream
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(upload);
                }
                deferred.store(false, Ordering::SeqCst);
                let context = RequestContext {
                    resuming: record.owner_epoch > 1,
                    operation_progress: record.snapshot.progress.clone(),
                    session_key: Some(record.caller_session_key.clone()),
                    caller: record.caller.clone(),
                    ..RequestContext::default()
                };
                // A panic in the handler fails this execution like an error
                // would, so the caller gets its reference and the provider
                // goes on.
                let handler = Arc::clone(&handler);
                Box::pin(async move {
                    crate::service::request_loop::catch_handler_panic(async move {
                        handler(context, input, control).await
                    })
                    .await
                    .unwrap_or_else(|panic| {
                        Err(ServerError::Internal(format!(
                            "operation handler panicked: {panic}"
                        )))
                    })
                })
            };
            // One acquired execution observation; it ends with the attempt's
            // lifecycle disposition and never creates a lifetime-long span.
            let observation = crate::telemetry::lifecycle::Observation::start_counted(
                crate::telemetry::instruments::DurationFamily::OperationExecution,
                crate::telemetry::instruments::UpDownFamily::OperationActive,
                vec![crate::telemetry::KeyValue::new("trellis.route", route)],
                "interrupted",
            );
            // A short execution-start span roots locally and links back to the
            // operation's creation carrier when one was retained.
            let start_span = tracing::info_span!(
                "trellis.operation.execute.start",
                "trellis.route" = route,
                "trellis.outcome" = tracing::field::Empty,
            );
            if let Some(carrier) = admitted.record.telemetry.as_ref() {
                crate::telemetry::propagation::link_span_to_carrier(
                    &start_span,
                    &carrier.traceparent,
                    carrier.tracestate.as_deref(),
                );
            }
            start_span.record("trellis.outcome", "admitted");
            // The short execution-start span closes here; stream lifetime is
            // not attributed to it.
            drop(start_span);
            let mut heartbeat = tokio::time::interval(std::time::Duration::from_secs(10));
            heartbeat.tick().await;
            let mut execution = Some(run_handler(&admitted.record, input, upload_stream));
            // Reconciliations answered when the current entry returns, and those
            // that arrived during it and need another.
            let mut answering: Vec<oneshot::Sender<Result<(), String>>> = Vec::new();
            let mut waiting: Vec<oneshot::Sender<Result<(), String>>> = Vec::new();
            let mut renewal_due = false;
            let mut cancellation_started = cancellation_requested.then(std::time::Instant::now);
            let outcome = loop {
                tokio::select! {
                    Some(result) = futures_util::future::OptionFuture::from(execution.as_mut()) => {
                        execution = None;
                        let current = repository
                            .get(&operation_id)
                            .await
                            .ok()
                            .flatten();
                        let cancellation_requested = current
                            .as_ref()
                            .is_some_and(|current| current.record.cancellation_requested);
                        // A deferring handler keeps ownership: the lease stays
                        // renewed until `control` writes a terminal state or a
                        // reconciliation enters the handler again.
                        if result.is_ok()
                            && deferred.load(Ordering::SeqCst)
                            && witness.get().is_none()
                            && !cancellation_requested
                        {
                            for answer in answering.drain(..) {
                                let _ = answer.send(Ok(()));
                            }
                            if !waiting.is_empty() {
                                let Some(current) = current else {
                                    break "error";
                                };
                                let stored = current.record.input.clone();
                                let Ok(input) = serde_json::from_value(stored) else {
                                    break "error";
                                };
                                answering.append(&mut waiting);
                                execution = Some(run_handler(&current.record, input, None));
                            }
                            continue;
                        }
                        // Telemetry attributes the durable result of the final
                        // fenced mutation, never the handler's return value: a
                        // handler that returns Ok(()) without a committed
                        // terminal snapshot is not a completed operation.
                        let mut durable = if cancellation_requested {
                            if let Err(error) = &result {
                                tracing::error!(%error, "operation cancellation cleanup failed; intent retained for recovery");
                                witness.get().unwrap_or("interrupted")
                            } else {
                                match finalize_cancellation::<D>(
                                    &repository,
                                    &fence,
                                    &mutation_gate,
                                    &operation_id,
                                    Some(&witness),
                                )
                                .await
                                {
                                    Ok(_) => witness.get().unwrap_or("interrupted"),
                                    Err(error) => {
                                        tracing::warn!(%error, "operation cancellation persistence failed");
                                        "error"
                                    }
                                }
                            }
                        } else if let Err(error) = &result {
                            // The caller gets these IDs instead of the failure text.
                            let error_id = crate::service::request_loop::error_id();
                            let trace_id = admitted.record.telemetry.as_ref().and_then(|carrier| {
                                let parent = &carrier.traceparent;
                                crate::service::request_loop::trace_id_from_traceparent(parent)
                                    .map(str::to_owned)
                            });
                            let record = &admitted.record;
                            let caller_session = record
                                .caller
                                .as_ref()
                                .map(|caller| caller.authorization_session_id.as_str());
                            tracing::error!(
                                error_id = %error_id,
                                operation_id = %operation_id,
                                trace_id = trace_id.as_deref(),
                                route = %record.operation,
                                api = %record.api_id,
                                caller_principal = %record.creator_principal_id,
                                caller_session,
                                error_type = "OperationHandlerError",
                                %error,
                                "operation failed",
                            );
                            let mut fields = serde_json::Map::new();
                            fields.insert("id".to_owned(), Value::String(error_id));
                            if let Some(trace_id) = trace_id {
                                fields.insert("traceId".to_owned(), Value::String(trace_id));
                            }
                            match durable_snapshot_update::<D>(
                                &repository,
                                &fence,
                                &mutation_gate,
                                &operation_id,
                                SnapshotUpdate {
                                    state: OperationState::Failed,
                                    progress: None,
                                    output: None,
                                    error: Some(OperationError {
                                        error_type: "OperationHandlerError".to_owned(),
                                        message: "An unexpected error has occurred".to_owned(),
                                        fields: Box::new(fields),
                                    }),
                                    cancellation_requested: false,
                                },
                                Some(&witness),
                            )
                            .await
                            {
                                Ok(_) => witness.get().unwrap_or("interrupted"),
                                Err(error) => {
                                    tracing::warn!(%error, "operation failure persistence failed");
                                    "error"
                                }
                            }
                        } else {
                            // The handler returned success; only this
                            // execution's own confirmed terminal persistence
                            // makes it a completed/failed/cancelled outcome.
                            witness.get().unwrap_or("interrupted")
                        };
                        // Cancellation may commit after the read above. Only a
                        // successful cleanup may finalize it under this fence;
                        // a failed handler leaves the intent for recovery.
                        if result.is_ok()
                            && witness.get().is_none()
                            && repository
                                .get(&operation_id)
                                .await
                                .ok()
                                .flatten()
                                .is_some_and(|current| current.record.cancellation_requested)
                        {
                            durable = match finalize_cancellation::<D>(
                                &repository,
                                &fence,
                                &mutation_gate,
                                &operation_id,
                                Some(&witness),
                            )
                            .await
                            {
                                Ok(_) => witness.get().unwrap_or("interrupted"),
                                Err(error) => {
                                    tracing::warn!(%error, "operation cancellation persistence failed");
                                    "error"
                                }
                            };
                        }
                        if durable == "cancelled" {
                            crate::telemetry::instruments::record_family_duration(
                    crate::telemetry::instruments::DurationFamily::OperationCancellationCleanup,
                    cancellation_started.unwrap_or_else(std::time::Instant::now).elapsed(),
                    &[crate::telemetry::KeyValue::new("trellis.route", route)],
                        );
                        }
                        break durable;
                    }
                    Some(answer) = reentries.recv() => {
                        if execution.is_some() {
                            waiting.push(answer);
                            continue;
                        }
                        let current = match repository.get(&operation_id).await {
                            Ok(Some(current)) if fence.matches(&current.record) => current,
                            Ok(_) => {
                                let _ = answer.send(Err("operation owner changed before reconciliation".to_owned()));
                                continue;
                            }
                            Err(error) => {
                                let _ = answer.send(Err(error.to_string()));
                                continue;
                            }
                        };
                        match serde_json::from_value(current.record.input.clone()) {
                            Ok(input) => {
                                answering.push(answer);
                                execution = Some(run_handler(&current.record, input, None));
                            }
                            Err(error) => {
                                let _ = answer.send(Err(error.to_string()));
                            }
                        }
                    }
                    changed = cancellation.next() => {
                        match changed {
                            Some(Ok(current)) if !fence.matches(&current.record) => {
                                // A retired fence also fails to match.
                                cancel_sender.send_replace(Some(if fence.is_retired() {
                                    OperationCancellationReason::ServiceStopping
                                } else {
                                    OperationCancellationReason::OwnershipLost
                                }));
                                if let Some(execution) = execution.take() {
                                    let _ = execution.await;
                                }
                                break if fence.is_retired() { "interrupted" } else { "lease_lost" };
                            }
                            // A deferred operation ends once `control` writes
                            // its terminal state.
                            Some(Ok(current))
                                if execution.is_none()
                                    && current.record.snapshot.state.is_terminal() =>
                            {
                                break witness.get().unwrap_or("interrupted");
                            }
                            Some(Ok(current)) if current.record.cancellation_requested => {
                                cancellation_started.get_or_insert_with(std::time::Instant::now);
                                cancel_sender
                                    .send_replace(Some(OperationCancellationReason::Requested));
                                // A deferred operation has no handler left to
                                // see this: enter it again to clean up. Its
                                // return then settles the cancellation.
                                if execution.is_none() {
                                    let stored = current.record.input.clone();
                                    let Ok(input) = serde_json::from_value(stored) else {
                                        break "error";
                                    };
                                    execution = Some(run_handler(&current.record, input, None));
                                }
                            }
                            Some(Ok(_)) => {}
                            Some(Err(error)) => {
                                cancel_sender.send_replace(Some(
                                    OperationCancellationReason::ServiceStopping,
                                ));
                                tracing::warn!(%error, "operation cancellation watch failed");
                                if let Some(execution) = execution.take() {
                                    let _ = execution.await;
                                }
                                break "error";
                            }
                            None => {
                                cancel_sender.send_replace(Some(
                                    OperationCancellationReason::ServiceStopping,
                                ));
                                if let Some(execution) = execution.take() {
                                    let _ = execution.await;
                                }
                                break "interrupted";
                            }
                        }
                    }
                    () = fence.retired() => {
                        // Authoritative state became unreadable: stop the
                        // handler and never renew or write with this fence.
                        cancel_sender
                            .send_replace(Some(OperationCancellationReason::ServiceStopping));
                        if let Some(execution) = execution.take() {
                            let _ = execution.await;
                        }
                        break "interrupted";
                    }
                    _ = heartbeat.tick(), if !renewal_due => {
                        renewal_due = true;
                    }
                    guard = mutation_gate.lock(), if renewal_due => {
                        renewal_due = false;
                        let renewed = {
                            let _guard = guard;
                            let now = now_ms();
                            repository
                                .renew(
                                    &operation_id,
                                    &fence.executor_id,
                                    fence.owner_epoch,
                                    now,
                                    now + 30_000,
                                )
                                .await
                        };
                        record_ownership_event("renew", renewed.is_ok());
                        if renewed.is_err() {
                            cancel_sender
                                .send_replace(Some(OperationCancellationReason::OwnershipLost));
                            if let Some(execution) = execution.take() {
                                let _ = execution.await;
                            }
                            break "lease_lost";
                        }
                    }
                }
            };
            // Every reconciliation waiting on this execution sees its end.
            for answer in answering.into_iter().chain(waiting) {
                let _ = answer.send(Ok(()));
            }
            observation.finish(outcome);
        });
        Ok(())
    }
}
