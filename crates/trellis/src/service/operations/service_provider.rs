use super::control::*;
use super::*;

impl<D, F, Fut, V> ServiceOperationProvider<D> for RuntimeOperationProvider<D, F, V>
where
    D: OperationDescriptor + 'static,
    D::Progress: DeserializeOwned,
    D::Output: DeserializeOwned,
    F: Fn(RequestContext, D::Input, OperationControl<D>) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<(), ServerError>> + Send + 'static,
    V: RequestValidator + Clone + 'static,
{
    fn validate_schemas(&self) -> Result<(), ServerError> {
        self.schemas.get().map(|_| ())
    }

    fn recover_records(
        &self,
        support: SupportTransport,
        records: Arc<[RevisionedOperationRecord]>,
    ) {
        for record in records.iter() {
            if record.record.deployment_id != self.deployment_id
                || record.record.api_id != D::API_ID
                || record.record.operation != D::KEY
                || record.record.creator_principal_id.is_empty()
                || record.record.caller.as_ref().is_none_or(|caller| {
                    caller.principal_id != record.record.creator_principal_id
                        || caller.binding != record.record.creator_binding
                })
                || record
                    .record
                    .lease_expires_at_ms
                    .is_some_and(|expiry| expiry > now_ms())
            {
                continue;
            }
            if D::UPLOAD && !record.record.cancellation_requested {
                let Some(upload) = record.record.transfer.as_ref().and_then(|value| {
                    serde_json::from_value::<DurableOperationUpload>(value.clone()).ok()
                }) else {
                    continue;
                };
                if upload.state == "invalid" {
                    continue;
                }
            }
            let operation_id = record.record.invocation_id.clone();
            let repository = self.repository.clone();
            let deployment_id_for_resume = self.deployment_id.clone();
            let executor_id = self.executor_id.clone();
            let connection_id = self.connection_id.clone();
            let service = self.service.clone();
            let mutation_gate = Arc::clone(&self.mutation_gate);
            let active = Arc::clone(&self.active);
            let handler = Arc::clone(&self.handler);
            let support = support.clone();
            let publisher = self.publisher.clone();
            let update_subject = operation_update_subject::<D>(&self.deployment_id, &operation_id);
            let next_update_sequence = Arc::clone(&self.next_update_sequence);
            let schemas = Arc::clone(&self.schemas);
            let staging = self.staging.clone();
            tokio::spawn(async move {
                let repository = match repository.pinned(support.lease.as_ref()).await {
                    Ok(repository) => repository,
                    Err(error) => {
                        tracing::warn!(%error, %operation_id, "operation recovery repository unavailable");
                        return;
                    }
                };
                let now = now_ms();
                let claim = repository
                    .claim_for_connection(
                        &operation_id,
                        &executor_id,
                        &connection_id,
                        now,
                        now + 30_000,
                    )
                    .await;
                record_ownership_event("claim", claim.is_ok());
                if let Ok(claimed) = claim {
                    let reconciled = async {
                        if D::STREAM && !claimed.record.cancellation_requested {
                            // Its bytes went to the lost execution.
                            let fence = OwnerFence::from(&claimed.record)?;
                            fail_interrupted_stream::<D>(
                                &repository,
                                &fence,
                                &mutation_gate,
                                &operation_id,
                            )
                            .await?;
                            return Ok(None);
                        }
                        if !D::UPLOAD || claimed.record.transfer.is_none() {
                            return Ok(Some(claimed));
                        }
                        let upload: DurableOperationUpload = serde_json::from_value(
                            claimed.record.transfer.clone().ok_or_else(|| {
                                ServerError::Internal(
                                    "operation upload staging state is missing".to_owned(),
                                )
                            })?,
                        )?;
                        if upload.state == "committed" {
                            let objects = staging.list_objects().await?;
                            let committed = objects.into_iter().any(|object| {
                                object.key == upload.staging_key
                                    && Some(object.size) == upload.size
                                    && object
                                        .digest
                                        .as_deref()
                                        .zip(upload.digest.as_deref())
                                        .is_some_and(|(digest, expected)| {
                                            crate::service::transfer::transfer_digests_match(
                                                digest, expected,
                                            )
                                        })
                            });
                            if committed {
                                return Ok(Some(claimed));
                            }
                            return Err(ServerError::Internal(
                                "committed operation upload metadata does not match staging"
                                    .to_owned(),
                            ));
                        }
                        let fence = OwnerFence::from(&claimed.record)?;
                        settle_operation_upload(
                            &repository,
                            &fence,
                            &mutation_gate,
                            &operation_id,
                            &staging,
                            &upload.staging_key,
                        )
                        .await
                    }
                    .await;
                    let claimed = match reconciled {
                        Ok(Some(claimed)) => claimed,
                        Ok(None) => return,
                        Err(error) => {
                            tracing::error!(%error, %operation_id, "operation upload recovery failed");
                            return;
                        }
                    };
                    let fence = match OwnerFence::from(&claimed.record) {
                        Ok(fence) => fence,
                        Err(error) => {
                            tracing::error!(%error, %operation_id, "operation upload recovery fence is invalid");
                            return;
                        }
                    };
                    if let Err(error) = Self::resume(
                        service,
                        deployment_id_for_resume,
                        fence,
                        repository,
                        mutation_gate,
                        Arc::clone(&active),
                        handler,
                        support,
                        staging,
                        publisher,
                        update_subject,
                        next_update_sequence,
                        schemas,
                        claimed,
                        None,
                    )
                    .await
                    {
                        tracing::error!(%error, %operation_id, "operation recovery failed");
                    }
                }
            });
        }
    }

    fn start(&self, context: RequestContext, input: D::Input) -> AcceptedOperationFuture<D> {
        self.start_invocation(
            context,
            trellis_protocol::model::IdKind::Operation.generate(),
            input,
            None,
        )
    }

    fn start_invocation(
        &self,
        context: RequestContext,
        invocation_id: String,
        input: D::Input,
        cancelled_admission: Option<Bytes>,
    ) -> AcceptedOperationFuture<D> {
        let service = self.service.clone();
        let deployment_id = self.deployment_id.clone();
        let executor_id = self.executor_id.clone();
        let connection_id = self.connection_id.clone();
        let repository = self.repository.clone();
        let mutation_gate = Arc::clone(&self.mutation_gate);
        let active = Arc::clone(&self.active);
        let handler = Arc::clone(&self.handler);
        let publisher = self.publisher.clone();
        let service_session_key = self.service_session_key.clone();
        let staging = self.staging.clone();
        let validator = self.validator.clone();
        let next_update_sequence = Arc::clone(&self.next_update_sequence);
        let schemas = Arc::clone(&self.schemas);
        let update_subject = operation_update_subject::<D>(&deployment_id, &invocation_id);
        Box::pin(async move {
            let cancellation_requested = cancelled_admission.is_some();
            if let Some(payload) = cancelled_admission {
                if !D::CANCELABLE {
                    return Err(ServerError::Internal(
                        "operation is not cancelable".to_owned(),
                    ));
                }
                // Invoke was verified by the authenticated router. Verify Cancel
                // against the same proof and raw payload before any durable write.
                let cancel_context = RequestContext {
                    required_capabilities: Some(
                        D::CANCEL_CAPABILITIES
                            .iter()
                            .map(|capability| (*capability).to_owned())
                            .collect(),
                    ),
                    required_permission: Some(crate::service::RoutePermission {
                        api: D::API_ID.to_owned(),
                        surface: ApiSurfaceKind::Operation,
                        name: D::KEY
                            .split_once(":operation:")
                            .expect("generated canonical Operation identity")
                            .1
                            .to_owned(),
                        action: PermissionAction::Cancel,
                        signal: None,
                    }),
                    ..context.clone()
                };
                if !validator
                    .validate(&context.subject, &payload, &cancel_context)
                    .await?
                    .allowed
                {
                    return Err(ServerError::RequestDenied {
                        subject: context.subject.clone(),
                        session_key: context.session_key.clone().unwrap_or_default(),
                    });
                }
            }
            // Accepted executions pin the exact generation that accepted the
            // start; support traffic stays on it until completion or real loss.
            let support = SupportTransport::accepting(&context)?;
            let repository = repository.pinned(support.lease.as_ref()).await?;
            let caller = context.caller.as_ref().ok_or_else(|| {
                ServerError::Internal("operation start is missing verified caller".to_owned())
            })?;
            let input_value = serde_json::to_value(&input)?;
            let digest = operation_invocation_digest(
                D::API_ID,
                D::KEY,
                &caller.principal_id,
                &caller.binding,
                &input_value,
            )?;
            let timestamp = now_timestamp();
            let upload = if D::UPLOAD && !cancellation_requested {
                Some(DurableOperationUpload {
                    // A stream stages nothing; its bytes go to the handler.
                    staging_key: if D::STREAM {
                        String::new()
                    } else {
                        format!("operation-{invocation_id}")
                    },
                    state: if D::STREAM { "streaming" } else { "pending" }.to_owned(),
                    file_info: None,
                    grant: operation_upload_grant::<D>(
                        &service,
                        &service_session_key,
                        &connection_id,
                        caller,
                        support.nats.server_info().max_payload as u64,
                        None,
                    )?,
                    size: None,
                    digest: None,
                    updated_at: None,
                    content_type: None,
                })
            } else {
                None
            };
            let created = repository
                .create(DurableOperationRecord {
                    invocation_id: invocation_id.clone(),
                    invocation_digest: digest,
                    api_id: D::API_ID.to_owned(),
                    operation: D::KEY.to_owned(),
                    deployment_id: deployment_id.clone(),
                    creator_principal_id: caller.principal_id.clone(),
                    creator_binding: caller.binding.clone(),
                    caller_session_key: caller.session_public_key.clone(),
                    caller: Some(caller.clone()),
                    input: input_value,
                    snapshot: OperationSnapshot {
                        id: Some(invocation_id.clone()),
                        service: Some(service.clone()),
                        operation: Some(D::KEY.to_owned()),
                        revision: 1,
                        state: OperationState::Pending,
                        created_at: Some(timestamp.clone()),
                        updated_at: Some(timestamp),
                        ..OperationSnapshot::default()
                    },
                    revision: 1,
                    owner_executor_id: None,
                    owner_connection_id: None,
                    owner_epoch: 0,
                    lease_expires_at_ms: None,
                    cancellation_requested,
                    cancellation_requested_at: cancellation_requested.then(now_timestamp),
                    next_signal_sequence: 1,
                    update_sequence: 0,
                    signals: Vec::new(),
                    transfer: upload.as_ref().map(serde_json::to_value).transpose()?,
                    // Diagnostic creation carrier; omitted when no valid
                    // caller context exists and never part of the digest.
                    telemetry: match context.traceparent.as_ref() {
                        Some(parent) => crate::telemetry::propagation::TraceCarrier::new(
                            parent.clone(),
                            context.tracestate.clone(),
                        ),
                        None => crate::telemetry::propagation::TraceCarrier::capture(),
                    }
                    .map(|carrier| {
                        crate::service::operation_repository::OperationTraceCarrier {
                            traceparent: carrier.traceparent,
                            tracestate: carrier.tracestate,
                        }
                    }),
                })
                .await?;
            if created.record.snapshot.state.is_terminal() {
                return Ok(AcceptedOperation {
                    kind: "accepted".to_owned(),
                    operation_ref: OperationRefData {
                        id: invocation_id,
                        deployment_id: created.record.deployment_id.clone(),
                        service,
                        operation: D::KEY.to_owned(),
                    },
                    snapshot: typed_snapshot(created.record.snapshot)?,
                    transfer: None,
                });
            }
            let now = now_ms();
            if created
                .record
                .lease_expires_at_ms
                .is_some_and(|expires| expires > now)
            {
                let transfer = created
                    .record
                    .transfer
                    .clone()
                    .map(serde_json::from_value::<DurableOperationUpload>)
                    .transpose()?
                    .filter(|upload| {
                        !matches!(upload.state.as_str(), "committed" | "streamed")
                            && !created.record.cancellation_requested
                    })
                    .map(|upload| upload.grant);
                return Ok(AcceptedOperation {
                    kind: "accepted".to_owned(),
                    operation_ref: OperationRefData {
                        id: invocation_id,
                        deployment_id: created.record.deployment_id.clone(),
                        service,
                        operation: D::KEY.to_owned(),
                    },
                    snapshot: typed_snapshot(created.record.snapshot)?,
                    transfer,
                });
            }
            let claimed = repository
                .claim_for_connection(
                    &invocation_id,
                    &executor_id,
                    &connection_id,
                    now,
                    now + 30_000,
                )
                .await;
            record_ownership_event("claim", claimed.is_ok());
            let claimed = match claimed {
                Ok(claimed) => claimed,
                Err(error) => {
                    let current = repository.get(&invocation_id).await?;
                    if let Some(current) = current.filter(|current| {
                        current.record.snapshot.state.is_terminal()
                            || current
                                .record
                                .lease_expires_at_ms
                                .is_some_and(|expiry| expiry > now_ms())
                    }) {
                        let transfer = current
                            .record
                            .transfer
                            .clone()
                            .map(serde_json::from_value::<DurableOperationUpload>)
                            .transpose()?
                            .filter(|upload| {
                                !matches!(upload.state.as_str(), "committed" | "streamed")
                                    && !current.record.cancellation_requested
                            })
                            .map(|upload| upload.grant);
                        return Ok(AcceptedOperation {
                            kind: "accepted".to_owned(),
                            operation_ref: OperationRefData {
                                id: invocation_id,
                                deployment_id: current.record.deployment_id.clone(),
                                service,
                                operation: D::KEY.to_owned(),
                            },
                            snapshot: typed_snapshot(current.record.snapshot)?,
                            transfer,
                        });
                    }
                    return Err(error);
                }
            };
            let fence = OwnerFence::from(&claimed.record)?;
            if D::STREAM && !claimed.record.cancellation_requested {
                let upload: DurableOperationUpload =
                    serde_json::from_value(claimed.record.transfer.clone().ok_or_else(|| {
                        ServerError::Internal("operation stream state is missing".to_owned())
                    })?)?;
                let operation_ref = OperationRefData {
                    id: invocation_id.clone(),
                    deployment_id: claimed.record.deployment_id.clone(),
                    service: service.clone(),
                    operation: D::KEY.to_owned(),
                };
                // A stream's bytes went to the execution that accepted it; a
                // reclaimed execution has nothing to replay, so it fails and
                // the caller starts a new Operation.
                if claimed.record.owner_epoch > 1 || upload.state != "streaming" {
                    let snapshot = fail_interrupted_stream::<D>(
                        &repository,
                        &fence,
                        &mutation_gate,
                        &invocation_id,
                    )
                    .await?;
                    return Ok(AcceptedOperation {
                        kind: "accepted".to_owned(),
                        operation_ref,
                        snapshot,
                        transfer: None,
                    });
                }
                durable_snapshot_update::<D>(
                    &repository,
                    &fence,
                    &mutation_gate,
                    &invocation_id,
                    SnapshotUpdate {
                        state: OperationState::Running,
                        progress: None,
                        output: None,
                        error: None,
                        cancellation_requested: false,
                    },
                    None,
                )
                .await?;
                let grant = upload.grant.clone();
                let plan = UploadTransferGrantPlan {
                    admission: context.clone(),
                    grant: grant.clone(),
                    store_alias: "__stream".to_owned(),
                    store: String::new(),
                    key: format!("operation-{invocation_id}"),
                };
                let (progress_sender, progress_receiver) = watch::channel(None);
                let checkpoint_bytes = Arc::new(AtomicU64::new(0));
                let (stop_progress, stop_receiver) = oneshot::channel();
                let progress_worker = coalesce_operation_upload_progress(
                    repository.clone(),
                    fence.clone(),
                    Arc::clone(&mutation_gate),
                    invocation_id.clone(),
                    progress_receiver,
                    stop_receiver,
                    Arc::clone(&checkpoint_bytes),
                );
                let (mut completion, stream) =
                    crate::service::transfer::spawn_stream_upload_endpoint(
                        publisher.clone().ok_or_else(|| {
                            ServerError::Internal(
                                "operation stream is missing its signing client".to_owned(),
                            )
                        })?,
                        UploadTransferSession::new(plan, now_timestamp()),
                        support.lease.clone().ok_or_else(|| {
                            ServerError::Internal(
                                "operation stream is missing its accepting generation".to_owned(),
                            )
                        })?,
                        move |progress| {
                            progress_sender.send_if_modified(|latest| {
                                if latest.as_ref().is_some_and(
                                    |previous: &(
                                        OperationTransferProgress,
                                        tokio::time::Instant,
                                    )| {
                                        previous.0.transferred_bytes >= progress.transferred_bytes
                                    },
                                ) {
                                    return false;
                                }
                                let pending_since = latest
                                    .as_ref()
                                    .filter(|previous| {
                                        previous.0.transferred_bytes
                                            > checkpoint_bytes.load(Ordering::Relaxed)
                                    })
                                    .map_or_else(tokio::time::Instant::now, |previous| previous.1);
                                *latest = Some((progress, pending_since));
                                true
                            });
                        },
                    )
                    .await?;
                let cancellation = completion
                    .cancellation
                    .take()
                    .expect("stream cancellation owner");
                let mut cancellation_updates = repository.watch(&invocation_id).await?;
                let persist_repository = repository.clone();
                let persist_fence = fence.clone();
                let persist_gate = Arc::clone(&mutation_gate);
                let persist_id = invocation_id.clone();
                let monitor_fence = fence.clone();
                let task_id = invocation_id.clone();
                tokio::spawn(async move {
                    let (final_progress_sender, final_progress_receiver) = oneshot::channel();
                    let completion = completion.completed_after(move |info| async move {
                        let _ = stop_progress.send(());
                        let progress = final_progress_receiver
                            .await
                            .map_err(|error| ServerError::Internal(error.to_string()))??;
                        persist_operation_upload(
                            persist_repository,
                            persist_fence,
                            persist_gate,
                            persist_id,
                            info,
                            progress,
                        )
                        .await
                    });
                    let monitor = async move {
                        while let Some(update) = cancellation_updates.next().await {
                            if update.as_ref().map_or(true, |update| {
                                update.record.cancellation_requested
                                    || update.record.snapshot.state.is_terminal()
                                    || !monitor_fence.matches(&update.record)
                            }) {
                                let _ = cancellation.send(());
                                return;
                            }
                        }
                        let _ = cancellation.send(());
                    };
                    let completed = async move {
                        let (result, ()) = tokio::join!(completion, async move {
                            let _ = final_progress_sender.send(progress_worker.await);
                        });
                        result
                    };
                    tokio::pin!(completed);
                    let result = tokio::select! {
                        result = &mut completed => result,
                        () = monitor => completed.await,
                    };
                    // The handler observes a failed stream as a read error.
                    if let Err(error) = result {
                        tracing::warn!(%error, operation_id = %task_id, "operation stream endpoint failed");
                    }
                });
                let claimed = repository.get(&invocation_id).await?.ok_or_else(|| {
                    ServerError::OperationNotFound {
                        operation_id: invocation_id.clone(),
                    }
                })?;
                let accepted = AcceptedOperation {
                    kind: "accepted".to_owned(),
                    operation_ref,
                    snapshot: typed_snapshot(claimed.record.snapshot.clone())?,
                    transfer: Some(grant),
                };
                // The handler starts now and consumes bytes as they arrive.
                Self::resume(
                    service,
                    deployment_id,
                    fence,
                    repository,
                    mutation_gate,
                    Arc::clone(&active),
                    handler,
                    support,
                    staging,
                    publisher,
                    update_subject,
                    next_update_sequence,
                    schemas,
                    claimed,
                    Some(stream),
                )
                .await?;
                return Ok(accepted);
            }
            if D::UPLOAD && !claimed.record.cancellation_requested {
                let mut upload: DurableOperationUpload =
                    serde_json::from_value(claimed.record.transfer.clone().ok_or_else(|| {
                        ServerError::Internal(
                            "operation upload staging state is missing".to_owned(),
                        )
                    })?)?;
                if upload.state == "committed" {
                    durable_snapshot_update::<D>(
                        &repository,
                        &fence,
                        &mutation_gate,
                        &invocation_id,
                        SnapshotUpdate {
                            state: OperationState::Running,
                            progress: None,
                            output: None,
                            error: None,
                            cancellation_requested: false,
                        },
                        None,
                    )
                    .await?;
                    let claimed = repository.get(&invocation_id).await?.ok_or_else(|| {
                        ServerError::OperationNotFound {
                            operation_id: invocation_id.clone(),
                        }
                    })?;
                    let accepted = AcceptedOperation {
                        kind: "accepted".to_owned(),
                        operation_ref: OperationRefData {
                            id: invocation_id,
                            deployment_id: claimed.record.deployment_id.clone(),
                            service: service.clone(),
                            operation: D::KEY.to_owned(),
                        },
                        snapshot: typed_snapshot(claimed.record.snapshot.clone())?,
                        transfer: None,
                    };
                    Self::resume(
                        service,
                        deployment_id,
                        fence,
                        repository,
                        mutation_gate,
                        Arc::clone(&active),
                        handler,
                        support.clone(),
                        staging.clone(),
                        publisher.clone(),
                        update_subject.clone(),
                        Arc::clone(&next_update_sequence),
                        Arc::clone(&schemas),
                        claimed,
                        None,
                    )
                    .await?;
                    return Ok(accepted);
                }

                let previous_staging_key =
                    (upload.state != "pending").then(|| upload.staging_key.clone());
                if upload.state != "pending" {
                    upload.grant = operation_upload_grant::<D>(
                        &service,
                        &service_session_key,
                        &connection_id,
                        caller,
                        support.nats.server_info().max_payload as u64,
                        upload.content_type.clone(),
                    )?;
                    upload.staging_key =
                        format!("operation-{invocation_id}-{}", upload.grant.transfer_id);
                    upload.size = None;
                    upload.digest = None;
                    upload.updated_at = None;
                }
                upload.state = "uploading".to_owned();
                let mut staged = claimed.record;
                staged.snapshot.transfer = None;
                staged.snapshot.revision += 1;
                staged.snapshot.updated_at = Some(now_timestamp());
                staged.revision += 1;
                staged.transfer = Some(serde_json::to_value(&upload)?);
                let fence = OwnerFence::from(&staged)?;
                let staged = repository
                    .compare_exchange(
                        claimed.revision,
                        &fence.executor_id,
                        fence.owner_epoch,
                        staged,
                    )
                    .await?;
                if let Some(previous_staging_key) = previous_staging_key {
                    if staging
                        .list_objects()
                        .await?
                        .into_iter()
                        .any(|object| object.key == previous_staging_key)
                    {
                        staging.delete(&previous_staging_key).await?;
                    }
                }
                let grant = upload.grant.clone();
                let plan = UploadTransferGrantPlan {
                    admission: context.clone(),
                    grant: grant.clone(),
                    store_alias: "__operations".to_owned(),
                    store: format!("trellis_operation_staging_{}", staged.record.deployment_id),
                    key: upload.staging_key.clone(),
                };
                let (progress_sender, progress_receiver) = watch::channel(None);
                let checkpoint_bytes = Arc::new(AtomicU64::new(0));
                let (stop_progress, stop_receiver) = oneshot::channel();
                let (final_progress_sender, final_progress_receiver) = oneshot::channel();
                let progress_worker = coalesce_operation_upload_progress(
                    repository.clone(),
                    fence.clone(),
                    Arc::clone(&mutation_gate),
                    invocation_id.clone(),
                    progress_receiver,
                    stop_receiver,
                    Arc::clone(&checkpoint_bytes),
                );
                // The acknowledgement task below owns `support` (and its accepting
                // generation lease) until the durable transfer completes, so the
                // upload's physical exchange stays pinned to the accepting
                // generation for its whole lifetime.
                let completion =
                    crate::service::transfer::spawn_upload_transfer_endpoint_with_progress_and_completion(
                        publisher.clone().ok_or_else(|| {
                            ServerError::Internal(
                                "operation upload is missing its signing client".to_owned(),
                            )
                        })?,
                        UploadTransferSession::new(plan, now_timestamp()),
                        staging.clone(),
                        support.lease.clone().ok_or_else(|| {
                            ServerError::Internal(
                                "operation upload is missing its accepting generation".to_owned(),
                            )
                        })?,
                        move |progress| {
                            progress_sender.send_if_modified(|latest| {
                                if latest.as_ref().is_some_and(
                                    |previous: &(
                                        OperationTransferProgress,
                                        tokio::time::Instant,
                                    )| {
                                        previous.0.transferred_bytes >= progress.transferred_bytes
                                    },
                                ) {
                                    return false;
                                }
                                let pending_since = latest
                                    .as_ref()
                                    .filter(|previous| {
                                        previous.0.transferred_bytes
                                            > checkpoint_bytes.load(Ordering::Relaxed)
                                    })
                                    .map_or_else(tokio::time::Instant::now, |previous| previous.1);
                                *latest = Some((progress, pending_since));
                                true
                            });
                        },
                    )
                    .await?;
                let operation_id = invocation_id.clone();
                let service_for_resume = service.clone();
                let deployment_id_for_resume = deployment_id.clone();
                let repository_for_completion = repository.clone();
                let fence_for_completion = fence.clone();
                let gate_for_completion = Arc::clone(&mutation_gate);
                let active_for_completion = Arc::clone(&active);
                let heartbeat_repository = repository.clone();
                let heartbeat_fence = fence.clone();
                let heartbeat_operation_id = operation_id.clone();
                let heartbeat_gate = Arc::clone(&mutation_gate);
                let mut cancellation_updates =
                    repository_for_completion.watch(&operation_id).await?;
                let heartbeat =
                    tokio_util::task::AbortOnDropHandle::new(tokio::spawn(async move {
                        let mut interval =
                            tokio::time::interval(std::time::Duration::from_secs(10));
                        interval.tick().await;
                        loop {
                            interval.tick().await;
                            let _guard = heartbeat_gate.lock().await;
                            if heartbeat_fence.is_retired() {
                                return;
                            }
                            let now = now_ms();
                            if heartbeat_repository
                                .renew(
                                    &heartbeat_operation_id,
                                    &heartbeat_fence.executor_id,
                                    heartbeat_fence.owner_epoch,
                                    now,
                                    now + 30_000,
                                )
                                .await
                                .is_err()
                            {
                                return;
                            }
                        }
                    }));
                let acknowledgement_repository = repository_for_completion.clone();
                let acknowledgement_fence = fence_for_completion.clone();
                let acknowledgement_gate = Arc::clone(&gate_for_completion);
                let acknowledgement_operation_id = operation_id.clone();
                let staging_key_for_completion = upload.staging_key.clone();
                let mut completion = completion;
                let cancellation = completion
                    .cancellation
                    .take()
                    .expect("upload cancellation owner");
                tokio::spawn(async move {
                    let completion = completion.completed_after(move |info| async move {
                        let _ = stop_progress.send(());
                        let progress = final_progress_receiver
                            .await
                            .map_err(|error| ServerError::Internal(error.to_string()))??;
                        persist_operation_upload(
                            acknowledgement_repository,
                            acknowledgement_fence,
                            acknowledgement_gate,
                            acknowledgement_operation_id,
                            info,
                            progress,
                        )
                        .await
                    });
                    // Both futures belong to this upload task. No detached per-frame
                    // work can race the final fenced mutation or outlive completion.
                    let cancellation_fence = fence_for_completion.clone();
                    let monitor = async move {
                        while let Some(update) = cancellation_updates.next().await {
                            if update.as_ref().map_or(true, |update| {
                                update.record.cancellation_requested
                                    || !cancellation_fence.matches(&update.record)
                            }) {
                                let _ = cancellation.send(());
                                return;
                            }
                        }
                        let _ = cancellation.send(());
                    };
                    let completed = async move {
                        let (result, ()) = tokio::join!(completion, async move {
                            let _ = final_progress_sender.send(progress_worker.await);
                        });
                        result
                    };
                    tokio::pin!(completed);
                    let result = tokio::select! {
                        result = &mut completed => result,
                        () = monitor => completed.await,
                    };
                    if let Err(error) = result {
                        tracing::warn!(%error, %operation_id, "operation upload endpoint completion failed");
                    }
                    // The durable transaction, not delivery of the client reply,
                    // decides whether execution is runnable. The same path also
                    // removes uncommitted backend output after cancellation.
                    match settle_operation_upload(
                        &repository_for_completion,
                        &fence_for_completion,
                        &gate_for_completion,
                        &operation_id,
                        &staging,
                        &staging_key_for_completion,
                    )
                    .await
                    {
                        Ok(Some(claimed)) => {
                            let resumed = Self::resume(
                                service_for_resume,
                                deployment_id_for_resume,
                                fence_for_completion.clone(),
                                repository_for_completion.clone(),
                                Arc::clone(&gate_for_completion),
                                Arc::clone(&active_for_completion),
                                handler,
                                support.clone(),
                                staging.clone(),
                                publisher.clone(),
                                update_subject.clone(),
                                Arc::clone(&next_update_sequence),
                                Arc::clone(&schemas),
                                claimed,
                                None,
                            )
                            .await;
                            if let Err(error) = resumed {
                                tracing::error!(%error, %operation_id, "committed operation upload handler admission failed");
                                heartbeat.abort();
                                let _guard = gate_for_completion.lock().await;
                                let release = async {
                                    let Some(current) =
                                        repository_for_completion.get(&operation_id).await?
                                    else {
                                        return Ok::<(), ServerError>(());
                                    };
                                    if !fence_for_completion.matches(&current.record)
                                        || current.record.snapshot.state.is_terminal()
                                    {
                                        return Ok(());
                                    }
                                    // Lease renewal owns lease-only changes and
                                    // preserves the snapshot, including a pending
                                    // cancellation. Shorten the real lease to the
                                    // next millisecond instead of a forbidden
                                    // nonterminal domain mutation.
                                    let now = now_ms();
                                    repository_for_completion
                                        .renew(
                                            &operation_id,
                                            &fence_for_completion.executor_id,
                                            fence_for_completion.owner_epoch,
                                            now,
                                            now + 1,
                                        )
                                        .await?;
                                    Ok(())
                                }
                                .await;
                                if let Err(error) = release {
                                    tracing::error!(%error, %operation_id, "operation upload owner release failed");
                                }
                            }
                        }
                        Ok(None) => {}
                        Err(error) => {
                            tracing::error!(%error, %operation_id, "operation upload settlement failed")
                        }
                    }
                    heartbeat.abort();
                });
                return Ok(AcceptedOperation {
                    kind: "accepted".to_owned(),
                    operation_ref: OperationRefData {
                        id: invocation_id,
                        deployment_id: staged.record.deployment_id.clone(),
                        service,
                        operation: D::KEY.to_owned(),
                    },
                    snapshot: typed_snapshot(staged.record.snapshot)?,
                    transfer: Some(grant),
                });
            }
            if !claimed.record.cancellation_requested {
                let running = durable_snapshot_update::<D>(
                    &repository,
                    &fence,
                    &mutation_gate,
                    &invocation_id,
                    SnapshotUpdate {
                        state: OperationState::Running,
                        progress: None,
                        output: None,
                        error: None,
                        cancellation_requested: false,
                    },
                    None,
                )
                .await;
                if let Err(error) = running {
                    let current = repository.get(&invocation_id).await?;
                    if !current.is_some_and(|current| {
                        current.record.cancellation_requested && fence.matches(&current.record)
                    }) {
                        return Err(error);
                    }
                }
            }
            let claimed = repository.get(&invocation_id).await?.ok_or_else(|| {
                ServerError::OperationNotFound {
                    operation_id: invocation_id.clone(),
                }
            })?;
            let accepted = AcceptedOperation {
                kind: "accepted".to_owned(),
                operation_ref: OperationRefData {
                    id: invocation_id,
                    deployment_id: claimed.record.deployment_id.clone(),
                    service: service.clone(),
                    operation: D::KEY.to_owned(),
                },
                snapshot: typed_snapshot(claimed.record.snapshot.clone())?,
                transfer: None,
            };
            Self::resume(
                service,
                deployment_id,
                fence,
                repository,
                mutation_gate,
                Arc::clone(&active),
                handler,
                support,
                staging,
                publisher,
                update_subject,
                next_update_sequence,
                schemas,
                claimed,
                None,
            )
            .await?;
            Ok(accepted)
        })
    }

    fn get(&self, context: RequestContext, operation_id: String) -> OperationSnapshotFuture<D> {
        let repository = self.repository.clone();
        let deployment_id = self.deployment_id.clone();
        Box::pin(async move {
            let support = SupportTransport::accepting(&context)?;
            let repository = repository.pinned(support.lease.as_ref()).await?;
            let record = repository
                .get(&operation_id)
                .await?
                .ok_or(ServerError::OperationNotFound { operation_id })?;
            Self::authorize_record(
                &deployment_id,
                &context,
                &record.record,
                PermissionAction::Observe,
            )?;
            typed_snapshot(record.record.snapshot)
        })
    }

    fn wait(&self, context: RequestContext, operation_id: String) -> OperationSnapshotFuture<D> {
        let repository = self.repository.clone();
        let deployment_id = self.deployment_id.clone();
        Box::pin(async move {
            let support = SupportTransport::accepting(&context)?;
            let repository = repository.pinned(support.lease.as_ref()).await?;
            let mut watch = repository.watch(&operation_id).await?;
            while let Some(record) = watch.next().await {
                let record = record?;
                Self::authorize_record(
                    &deployment_id,
                    &context,
                    &record.record,
                    PermissionAction::Observe,
                )?;
                let snapshot = record.record.snapshot;
                if snapshot.state.is_terminal() {
                    return typed_snapshot(snapshot);
                }
            }
            Err(ServerError::Internal(
                "operation watch closed before terminal state".to_owned(),
            ))
        })
    }

    fn watch(
        &self,
        context: RequestContext,
        operation_id: String,
    ) -> OperationLiveWatch<D::Progress, D::Update, D::Output> {
        let repository = self.repository.clone();
        let deployment_id = self.deployment_id.clone();
        let validator = self.validator.clone();
        let provider_participant_id = self.provider_participant_id.clone();
        let update_subject = operation_update_subject::<D>(&deployment_id, &operation_id);
        let schemas = Arc::clone(&self.schemas);
        Box::pin(
            stream::once(async move {
                let schemas = Arc::clone(schemas.get()?);
                let support = SupportTransport::accepting(&context)?;
                let repository = repository.pinned(support.lease.as_ref()).await?;
                let updates = support
                    .nats
                    .subscribe(update_subject)
                    .await
                    .map_err(|error| ServerError::Internal(error.to_string()))?;
                support
                    .nats
                    .flush()
                    .await
                    .map_err(|error| ServerError::Internal(error.to_string()))?;
                let record = repository.get(&operation_id).await?.ok_or_else(|| {
                    ServerError::OperationNotFound {
                        operation_id: operation_id.clone(),
                    }
                })?;
                Self::authorize_record(
                    &deployment_id,
                    &context,
                    &record.record,
                    PermissionAction::Observe,
                )?;
                Ok((
                    repository.watch(&operation_id).await?,
                    updates,
                    operation_id,
                    deployment_id,
                    context,
                    repository,
                    validator,
                    provider_participant_id,
                    support.lease,
                    schemas,
                ))
            })
            .flat_map(|result| match result {
                Ok((
                    durable,
                    updates,
                    update_operation_id,
                    deployment_id,
                    context,
                    repository,
                    validator,
                    provider_participant_id,
                    observation_lease,
                    schemas,
                )) => {
                    let update_deployment_id = deployment_id.clone();
                    let (terminal_tx, terminal_rx) = tokio::sync::oneshot::channel();
                    let terminal_tx = Some(terminal_tx);
                    stream::select(
                stream::unfold(
                    (durable, false, terminal_tx, deployment_id, context),
                    |(mut durable, stopped, mut terminal_tx, deployment_id, context)| async move {
                        if stopped {
                            return None;
                        }
                        let record = durable.next().await?;
                        let mut stopped = record
                            .as_ref()
                            .is_ok_and(|record| record.record.snapshot.state.is_terminal());
                        let result = record
                            .and_then(|record| {
                                Self::authorize_record(
                                    &deployment_id,
                                    &context,
                                    &record.record,
                                    PermissionAction::Observe,
                                )?;
                                typed_snapshot(record.record.snapshot)
                            })
                            .map(OperationLiveEvent::Snapshot);
                        stopped |= result.is_err();
                        if stopped {
                            if let Some(terminal_tx) = terminal_tx.take() {
                                let _ = terminal_tx.send(());
                            }
                        }
                        Some((
                            result,
                            (durable, stopped, terminal_tx, deployment_id, context),
                        ))
                    },
                ),
                stream::unfold(
                    (
                        updates,
                        update_operation_id,
                        repository,
                        update_deployment_id,
                        validator,
                        provider_participant_id,
                        observation_lease,
                        schemas,
                    ),
                    move |(
                        mut updates,
                        update_operation_id,
                        repository,
                        update_deployment_id,
                        validator,
                        provider_participant_id,
                        observation_lease,
                        schemas,
                    )| async move {
                        loop {
                            let message = updates.next().await?;
                            let Some(reply_to) = message.reply.as_ref().map(ToString::to_string)
                            else {
                                continue;
                            };
                            let Some(session_request) = message
                                .headers
                                .as_ref()
                                .and_then(|headers| headers.get("Trellis-Session-Request"))
                                .and_then(|value| {
                                    serde_json::from_str::<trellis_protocol::SessionRequest>(
                                        value.as_str(),
                                    )
                                    .ok()
                                })
                            else {
                                continue;
                            };
                            if session_request.api_id != D::API_ID
                                || session_request.action
                                    != D::KEY
                                        .split_once(":operation:")
                                        .expect("generated canonical Operation identity")
                                        .1
                            {
                                continue;
                            }
                            let request = RequestContext {
                                session_request: Some(session_request),
                                subject: message.subject.to_string(),
                                reply_to: Some(reply_to),
                                session_key: message
                                    .headers
                                    .as_ref()
                                    .and_then(|headers| headers.get("session-key"))
                                    .map(|value| value.as_str().to_owned()),
                                proof: message
                                    .headers
                                    .as_ref()
                                    .and_then(|headers| headers.get("proof"))
                                    .map(|value| value.as_str().to_owned()),
                                authorization_context: message
                                    .headers
                                    .as_ref()
                                    .and_then(|headers| headers.get("authorization-context"))
                                    .map(|value| value.as_str().to_owned()),
                                iat: message
                                    .headers
                                    .as_ref()
                                    .and_then(|headers| headers.get("iat"))
                                    .and_then(|value| value.as_str().parse().ok()),
                                request_id: message
                                    .headers
                                    .as_ref()
                                    .and_then(|headers| headers.get("request-id"))
                                    .map(|value| value.as_str().to_owned()),
                                ..RequestContext::default()
                            };
                            let Ok(validation) = validator
                                .validate_possession(&request.subject, &message.payload, &request)
                                .await
                            else {
                                continue;
                            };
                            let Some(caller) = validation.caller.filter(|_| validation.allowed)
                            else {
                                continue;
                            };
                            if !matches!(
                                &caller.binding,
                                SessionBinding::Service { participant_id, deployment_id, .. }
                                    | SessionBinding::Device { participant_id, deployment_id, .. }
                                    if participant_id == &provider_participant_id
                                        && deployment_id == &update_deployment_id
                            ) {
                                continue;
                            }
                            let Ok(envelope) =
                                serde_json::from_slice::<OperationUpdateEnvelope>(&message.payload)
                            else {
                                continue;
                            };
                            let Ok(epoch) = envelope.owner_epoch.parse::<u64>() else {
                                continue;
                            };
                            let Ok(sequence) = envelope.sequence.parse::<u64>() else {
                                continue;
                            };
                            if epoch == 0
                                || sequence == 0
                                || epoch.to_string() != envelope.owner_epoch
                                || sequence.to_string() != envelope.sequence
                            {
                                continue;
                            }
                            let Ok(Some(current)) = repository.get(&update_operation_id).await
                            else {
                                continue;
                            };
                            if envelope.operation_id != update_operation_id
                                || envelope.api_id != D::API_ID
                                || envelope.operation != D::KEY
                                || envelope.deployment_id != update_deployment_id
                                || current.record.owner_epoch != epoch
                                || current.record.owner_executor_id.as_deref()
                                    != Some(&envelope.owner_executor_id)
                                || current.record.owner_connection_id.as_deref()
                                    != Some(&envelope.owner_connection_id)
                                || caller.runtime_id != envelope.owner_connection_id
                                || current
                                    .record
                                    .lease_expires_at_ms
                                    .is_none_or(|expiry| expiry <= now_ms())
                                || current.record.snapshot.state.is_terminal()
                                || current.record.cancellation_requested
                                || current.record.api_id != D::API_ID
                                || current.record.operation != D::KEY
                                || current.record.deployment_id != update_deployment_id
                            {
                                continue;
                            }
                            if schemas
                                .update
                                .as_ref()
                                .is_none_or(|schema| schema.validate(&envelope.update).is_err())
                            {
                                continue;
                            }
                            let result = serde_json::from_value(envelope.update)
                                .map(|update| {
                                    OperationLiveEvent::Update(
                                        crate::client::OperationUpdateEvent {
                                            operation_id: update_operation_id.clone(),
                                            sequence,
                                            timestamp: envelope.occurred_at,
                                            update,
                                        },
                                    )
                                })
                                .map_err(ServerError::from);
                            return Some((
                                result,
                                (
                                    updates,
                                    update_operation_id,
                                    repository,
                                    update_deployment_id,
                                    validator,
                                    provider_participant_id,
                                    observation_lease,
                                    schemas,
                                ),
                            ));
                        }
                    },
                )
                .take_until(terminal_rx),
                    )
                    .boxed()
                }
                Err(error) => stream::once(async move { Err(error) }).boxed(),
            }),
        )
    }

    fn cancel(&self, context: RequestContext, operation_id: String) -> OperationSnapshotFuture<D> {
        let repository = self.repository.clone();
        let gate = Arc::clone(&self.mutation_gate);
        let deployment_id = self.deployment_id.clone();
        Box::pin(async move {
            let support = SupportTransport::accepting(&context)?;
            let repository = repository.pinned(support.lease.as_ref()).await?;
            let _guard = gate.lock().await;
            let current = repository.get(&operation_id).await?.ok_or_else(|| {
                ServerError::OperationNotFound {
                    operation_id: operation_id.clone(),
                }
            })?;
            Self::authorize_record(
                &deployment_id,
                &context,
                &current.record,
                PermissionAction::Cancel,
            )?;
            if current.record.snapshot.state.is_terminal() {
                if current.record.cancellation_requested {
                    return typed_snapshot(current.record.snapshot);
                }
                return Err(operation_terminal_error(&current.record));
            }
            let mut record = current.record;
            if !record.cancellation_requested {
                record.revision += 1;
                record.cancellation_requested = true;
                record.cancellation_requested_at = Some(now_timestamp());
                record.snapshot.updated_at = Some(now_timestamp());
                record.snapshot.revision = record.revision;
                return typed_snapshot(
                    repository
                        .compare_record_exchange(current.revision, record)
                        .await?
                        .record
                        .snapshot,
                );
            }
            typed_snapshot(record.snapshot)
        })
    }

    fn signal(
        &self,
        context: RequestContext,
        operation_id: String,
        signal: String,
        input: Option<Value>,
    ) -> OperationSignalFuture<D> {
        let repository = self.repository.clone();
        let gate = Arc::clone(&self.mutation_gate);
        let deployment_id = self.deployment_id.clone();
        Box::pin(async move {
            let support = SupportTransport::accepting(&context)?;
            let repository = repository.pinned(support.lease.as_ref()).await?;
            let _guard = gate.lock().await;
            let current = repository.get(&operation_id).await?.ok_or_else(|| {
                ServerError::OperationNotFound {
                    operation_id: operation_id.clone(),
                }
            })?;
            Self::authorize_record(
                &deployment_id,
                &context,
                &current.record,
                PermissionAction::Control,
            )?;
            if context
                .required_permission
                .as_ref()
                .and_then(|permission| permission.signal.as_deref())
                != Some(&signal)
            {
                return Err(ServerError::RequestDenied {
                    subject: context.subject.clone(),
                    session_key: context.session_key.clone().unwrap_or_default(),
                });
            }
            if current.record.snapshot.state.is_terminal() {
                return Err(operation_terminal_error(&current.record));
            }
            let mut record = current.record;
            let request_id = context
                .request_id
                .unwrap_or_else(|| trellis_protocol::model::IdKind::Request.generate());
            if let Some(existing) = record
                .signals
                .iter()
                .find(|accepted| accepted.request_id == request_id)
            {
                let payload = serde_json::to_value(&input)?;
                if existing.name != signal || existing.payload != payload {
                    return Err(ServerError::OperationIdempotencyConflict {
                        kind: "signal",
                        request_id,
                    });
                }
                return Ok(OperationSignalAccepted {
                    kind: "signal-accepted".to_owned(),
                    operation_id,
                    signal: existing.name.clone(),
                    signal_sequence: existing.sequence,
                    accepted_at: existing.accepted_at.clone(),
                    snapshot: typed_snapshot(record.snapshot)?,
                });
            }
            let sequence = record.next_signal_sequence;
            record.next_signal_sequence += 1;
            record.revision += 1;
            record.signals.push(DurableOperationSignal {
                sequence,
                request_id,
                name: signal.clone(),
                payload: serde_json::to_value(&input)?,
                accepted_at: now_timestamp(),
                acknowledged: false,
            });
            let updated = repository
                .compare_record_exchange(current.revision, record)
                .await?;
            Ok(OperationSignalAccepted {
                kind: "signal-accepted".to_owned(),
                operation_id,
                signal,
                signal_sequence: sequence,
                accepted_at: now_timestamp(),
                snapshot: typed_snapshot(updated.record.snapshot)?,
            })
        })
    }
}
