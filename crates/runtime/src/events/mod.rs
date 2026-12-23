//! Built-in Events subsystem.

use std::sync::Arc;
use trellis_rs::__internal::{FromProviderNats as _, RuntimeOwner as _};

use trellis_events_runtime::{
    secure_consumer_routes, start_dead_letter_projector, start_events_projector,
    start_exhaustion_advisory_loop, start_replay_dispatcher, ConsumerBinding,
    ConsumerBindingResolver, DeadLetterJournal, DeliveryReporter, EventsManagement, EventsQuery,
    EventsStore, ManagementAction, VerifiedEventPublisher,
};
use trellis_protocol::{ApiSurfaceKind, PermissionAction};
use trellis_rs::service::{RequestContext, ServerError};
use trellis_runtime_apis::apis::trellis_events_v1 as events;

use crate::leases::LeaseManager;
use crate::ownership::run_leased_singleton;
use crate::shutdown::StopHandle;
use crate::supervisor::{RuntimeContext, RuntimeError, SubsystemHandle};
use crate::SubsystemName;

#[derive(Clone)]
pub(crate) struct ConsumerBindingReader {
    evidence: crate::resource_evidence::ResourceEvidenceReader,
}

impl ConsumerBindingReader {
    pub(crate) async fn read(&self) -> Result<Vec<ConsumerBinding>, String> {
        use trellis_runtime_apis::types::{
            AuthResourceBindingsQueryRequest, AuthResourceEvidenceKind,
        };
        let rows = self
            .evidence
            .query(AuthResourceBindingsQueryRequest {
                kind: AuthResourceEvidenceKind::EventConsumer,
                instance_id: None,
                owner_id: None,
                participant_id: None,
                local_name: None,
                resource_id: None,
                page: None,
                extra: Default::default(),
            })
            .await?;
        Ok(rows
            .into_iter()
            .filter(|row| row.resource_bindings_digest.is_some())
            .filter_map(|row| {
                let binding = row.event_consumer?;
                Some(ConsumerBinding {
                    resource_id: row.resource_id.to_string(),
                    owner_kind: "deployment".into(),
                    owner_id: row.owner_id.to_string(),
                    participant_id: row.participant_id,
                    local_name: row.local_name,
                    stream: binding.stream,
                    consumer_name: binding.consumer,
                    filter_subjects: binding.filter_subjects,
                    replay_consumer_name: binding.replay_consumer,
                })
            })
            .collect())
    }
}

impl ConsumerBindingResolver for ConsumerBindingReader {
    fn by_resource<'a>(
        &'a self,
        resource_id: &'a str,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Option<ConsumerBinding>, String>> + Send + 'a>,
    > {
        let resource_id = resource_id.to_owned();
        Box::pin(async move {
            Ok(self
                .read()
                .await?
                .into_iter()
                .find(|binding| binding.resource_id == resource_id))
        })
    }

    fn by_consumer<'a>(
        &'a self,
        stream: &'a str,
        consumer_name: &'a str,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Option<ConsumerBinding>, String>> + Send + 'a>,
    > {
        let physical = (stream.to_owned(), consumer_name.to_owned());
        Box::pin(async move {
            Ok(self.read().await?.into_iter().find(|binding| {
                (physical.0 == binding.stream && physical.1 == binding.consumer_name)
                    || (physical.0 == trellis_events_runtime::REPLAY_STREAM
                        && physical.1 == binding.replay_consumer_name)
            }))
        })
    }

    fn all(
        &self,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Vec<ConsumerBinding>, String>> + Send + '_>,
    > {
        Box::pin(self.read())
    }
}

/// How often recorded events and settled dead letters past retention are removed.
const RETENTION_INTERVAL: std::time::Duration = std::time::Duration::from_secs(60 * 60);

fn runtime_error(error: ServerError) -> RuntimeError {
    RuntimeError::Nats(error.to_string())
}

fn events_forbidden(message: impl Into<String>) -> ServerError {
    ServerError::DeclaredRpc(trellis_rs::service::DeclaredRpcError::new(
        "Forbidden",
        message,
        [("code", serde_json::json!("forbidden"))],
    ))
}

pub(crate) async fn start(context: &RuntimeContext) -> Result<SubsystemHandle, RuntimeError> {
    let store = EventsStore::new(
        context.pool.clone(),
        trellis_events_runtime::DEFAULT_TENANT_ID,
    );
    store
        .projection_id()
        .await
        .map_err(|e| RuntimeError::Nats(e.to_string()))?;
    start_inner(
        store,
        trellis_events_runtime::DEFAULT_TENANT_ID.to_string(),
        context.trellis_nats.clone(),
        context.leases.clone(),
        context.config.clone(),
        context
            .live_providers
            .receiver(crate::platform::LiveProviderRole::Events),
        Some(Arc::clone(&context.tenant_cells)),
        StopHandle::new(),
    )
    .await
    .map(|(handle, _)| handle)
}

pub(crate) async fn start_for_cell(
    store: EventsStore,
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
    store: EventsStore,
    tenant_id: String,
    nats: async_nats::Client,
    leases: LeaseManager,
    config: crate::RuntimeConfig,
    live_owner: tokio::sync::watch::Receiver<Option<trellis_rs::__internal::LiveProviderOwner>>,
    tenant_cells: Option<Arc<std::sync::RwLock<Option<crate::tenant_cells::TenantCells>>>>,
    stop: StopHandle,
) -> Result<(SubsystemHandle, Arc<trellis_rs::service::Router>), RuntimeError> {
    let task_stop = stop.clone();
    let events_runtime = trellis_rs::service::EventsRuntime::from_nats(nats.clone());
    let evidence =
        crate::resource_evidence::ResourceEvidenceReader::new(live_owner.clone(), stop.clone());
    let consumer_telemetry = ConsumerBindingReader {
        evidence: evidence.clone(),
    };
    let resolver: Arc<dyn ConsumerBindingResolver> = Arc::new(consumer_telemetry.clone());
    let query = EventsQuery::new(store.clone(), events_runtime.clone(), Arc::clone(&resolver));
    let mut router = trellis_events_runtime::build_router_with_query(query.clone());
    let event_owner = live_owner.clone();
    let event_stop = task_stop.clone();
    let event_verifier = Arc::new(
        move |input: trellis_events_runtime::EventAuthorizationInput| {
            let mut owner = event_owner.clone();
            let stop = event_stop.clone();
            Box::pin(async move {
                use trellis_rs::service::EventVerificationFailure;
                let owner = crate::platform::await_live_owner(&mut owner, &stop)
                    .await
                    .ok_or_else(|| {
                        EventVerificationFailure::Retryable(("Events provider stopped").into())
                    })?;
                let headers = input.headers.as_ref().ok_or_else(|| {
                    EventVerificationFailure::Rejected(("missing event headers").into())
                })?;
                let header = |name: &str| {
                    headers
                        .get(name)
                        .map(|value| value.as_str())
                        .ok_or_else(|| {
                            EventVerificationFailure::Rejected(
                                ("missing event proof header").into(),
                            )
                        })
                };
                let event: trellis_protocol::SessionEvent =
                    serde_json::from_str(header("Trellis-Session-Event")?).map_err(|_| {
                        EventVerificationFailure::Rejected(("invalid event transcript").into())
                    })?;
                let descriptor = trellis_protocol::decode_event_descriptor_identity(header(
                    "Trellis-Event-Descriptor",
                )?)
                .map_err(|_| {
                    EventVerificationFailure::Rejected(("invalid event descriptor").into())
                })?;
                trellis_protocol::validate_event_descriptor_subject(&descriptor, &input.subject)
                    .map_err(|_| {
                        EventVerificationFailure::Rejected(
                            "event subject differs from descriptor".into(),
                        )
                    })?;
                if event.subject != input.subject
                    || descriptor.api_id() != event.api_id
                    || descriptor.event_name() != event.action
                    || header("authorization-context")? != event.authority_digest
                    || header("Nats-Msg-Id")? != event.event_id
                    || header("Trellis-Event-Time")? != event.event_time
                {
                    return Err(EventVerificationFailure::Rejected(
                        ("event headers differ from signed transcript").into(),
                    ));
                }
                let proof =
                    trellis_protocol::SessionEventProof::parse(header("proof")?).map_err(|_| {
                        EventVerificationFailure::Rejected(("invalid event proof").into())
                    })?;
                let authority_owner = owner.runtime_authorization_owner();
                let transport = owner.runtime_nats();
                let status = authority_owner
                    .historical_status(&transport, &event.authority_digest)
                    .await
                    .map_err(|error| EventVerificationFailure::Retryable(error.to_string()))?;
                // This reply is signed for the publisher's exact session. A
                // superseded session can lack a cutoff even before pruning.
                // Never grant publisher identity without that evidence.
                use trellis_protocol::{
                    AuthorizationSessionState, IssuerMetadataResult, IssuerMetadataValue,
                };
                let missing_cutoff = match status.value() {
                    Some(IssuerMetadataValue::Status(session)) => {
                        session.state != AuthorizationSessionState::Active
                            && session.revocation.is_none()
                    }
                    _ => matches!(status.result(), IssuerMetadataResult::Missing),
                };
                if missing_cutoff {
                    return Err(EventVerificationFailure::Rejected(
                        trellis_events_runtime::AUTH_UNAVAILABLE.into(),
                    ));
                }
                let action = trellis_protocol::CatalogActionIdentity {
                    kind: ApiSurfaceKind::Event,
                    name: event.action.clone(),
                    direction: PermissionAction::Publish,
                };
                let verified = authority_owner
                    .verify_historical_event(
                        &transport,
                        trellis_rs::client::HistoricalEventVerificationInput {
                            event: &event,
                            payload: &input.payload,
                            proof: &proof,
                            action: &action,
                            original_publication: &input.original_publication,
                            status: &status,
                        },
                    )
                    .await
                    .map_err(|error| match error {
                        trellis_rs::client::TrellisClientError::AuthorizationUnavailable(_) => {
                            EventVerificationFailure::Retryable(error.to_string())
                        }
                        _ => EventVerificationFailure::Rejected(error.to_string()),
                    })?;
                let authority = verified.authority().authority();
                if header("session-key")? != authority.session_public_key {
                    return Err(EventVerificationFailure::Rejected(
                        ("event session key differs from authority").into(),
                    ));
                }
                let (kind, participant_id, deployment_id, instance_id) = match &authority.binding {
                    trellis_protocol::SessionBinding::Service {
                        participant_id,
                        deployment_id,
                        instance_id,
                    } => (
                        "service",
                        participant_id.clone(),
                        Some(deployment_id.clone()),
                        Some(instance_id.clone()),
                    ),
                    trellis_protocol::SessionBinding::Device {
                        participant_id,
                        deployment_id,
                        instance_id,
                        ..
                    } => (
                        "device",
                        participant_id.clone(),
                        Some(deployment_id.clone()),
                        Some(instance_id.clone()),
                    ),
                    trellis_protocol::SessionBinding::Browser { client_id, .. }
                    | trellis_protocol::SessionBinding::Native { client_id, .. } => {
                        ("user", client_id.clone(), None, None)
                    }
                };
                Ok(VerifiedEventPublisher {
                    kind: kind.into(),
                    participant_id,
                    deployment_id,
                    instance_id,
                    principal_id: authority.principal_id.clone(),
                    connection_id: authority.authorization_session_id.clone(),
                    login_session_id: authority.login_session_id.clone(),
                    context_digest: event.authority_digest.clone(),
                    owner_contract_id: event.api_id.clone(),
                    owner_event_name: event.action.clone(),
                })
            })
                as std::pin::Pin<
                    Box<
                        dyn std::future::Future<
                                Output = Result<
                                    VerifiedEventPublisher,
                                    trellis_rs::service::EventVerificationFailure,
                                >,
                            > + Send,
                    >,
                >
        },
    );
    trellis_events_runtime::register_events_watch_live(
        &mut router,
        events_runtime.clone(),
        event_verifier.clone(),
    );
    let journal = DeadLetterJournal::open(nats.clone())
        .await
        .map_err(|error| RuntimeError::Nats(error.to_string()))?;
    let delivery = DeliveryReporter::new(
        nats.clone(),
        journal.clone(),
        Arc::clone(&resolver),
        event_verifier.clone(),
    );
    let management_owner = live_owner.clone();
    let management_stop = task_stop.clone();
    let management_evidence = evidence;
    let management_resolver = Arc::clone(&resolver);
    let authorizer = Arc::new(
        move |request: RequestContext,
              resource_id: String,
              action: ManagementAction,
              method: &'static str| {
            let mut owner = management_owner.clone();
            let stop = management_stop.clone();
            let evidence = management_evidence.clone();
            let resolver = Arc::clone(&management_resolver);
            Box::pin(async move {
                let verified = request
                    .verified_request()
                    .ok_or_else(|| events_forbidden("verified request is missing"))?;
                let caller = request
                    .caller
                    .as_ref()
                    .ok_or_else(|| events_forbidden("verified caller is missing"))?;
                let owner = crate::platform::await_live_owner(&mut owner, &stop)
                    .await
                    .ok_or_else(|| ServerError::Internal("Events provider stopped".into()))?;
                let authority_owner = owner.runtime_authorization_owner();
                let transport = owner.runtime_nats();
                let authority = authority_owner
                    .resolve_authority(&transport, &caller.authority_digest)
                    .await
                    .map_err(|_| events_forbidden("Events authority unavailable"))?;
                if !resource_id.is_empty() {
                    let binding = resolver
                        .by_resource(&resource_id)
                        .await
                        .map_err(ServerError::Internal)?
                        .ok_or_else(|| events_forbidden("Consumer resource is unavailable"))?;
                    let owns_binding = match &caller.binding {
                        trellis_protocol::SessionBinding::Service {
                            participant_id,
                            deployment_id,
                            ..
                        }
                        | trellis_protocol::SessionBinding::Device {
                            participant_id,
                            deployment_id,
                            ..
                        } => {
                            binding.owner_kind == "deployment"
                                && participant_id == &binding.participant_id
                                && deployment_id == &binding.owner_id
                        }
                        _ => false,
                    };
                    if owns_binding && action != ManagementAction::Control {
                        use trellis_runtime_apis::types::{
                            AuthResourceBindingsQueryRequest, AuthResourceEvidenceKind,
                        };
                        let records = evidence
                            .query(AuthResourceBindingsQueryRequest {
                                kind: AuthResourceEvidenceKind::EventConsumer,
                                instance_id: Some(match &caller.binding {
                                    trellis_protocol::SessionBinding::Service {
                                        instance_id,
                                        ..
                                    }
                                    | trellis_protocol::SessionBinding::Device {
                                        instance_id,
                                        ..
                                    } => instance_id.parse().map_err(|_| {
                                        events_forbidden("Consumer instance is unavailable")
                                    })?,
                                    _ => {
                                        return Err(events_forbidden(
                                            "Consumer instance is unavailable",
                                        ))
                                    }
                                }),
                                owner_id: Some(binding.owner_id.parse().map_err(|_| {
                                    events_forbidden("Consumer owner is unavailable")
                                })?),
                                participant_id: Some(binding.participant_id.clone()),
                                local_name: Some(binding.local_name.clone()),
                                resource_id: Some(resource_id.clone().into()),
                                page: None,
                                extra: Default::default(),
                            })
                            .await
                            .map_err(ServerError::Internal)?;
                        let digest = records
                            .into_iter()
                            .find_map(|row| row.resource_bindings_digest)
                            .ok_or_else(|| events_forbidden("Consumer resource is unavailable"))?;
                        if verified
                            .authority()
                            .authority()
                            .resource_bindings_digest
                            .as_deref()
                            == Some(digest.as_ref())
                        {
                            authority_owner
                                .assert_current(&authority)
                                .map_err(|_| events_forbidden("Events authority unavailable"))?;
                            return Ok(());
                        }
                    }
                }
                if action == ManagementAction::Consume {
                    return Err(events_forbidden(
                        "Consumer delivery reporting requires exact Consume authority",
                    ));
                }
                // The implicit runtime capability may inspect only the exact
                // owned binding above. It must not become global DLQ access via
                // the generic action-capability fallback.
                if method == "DeadLetters.Inspect"
                    && !authority.authority().capabilities.iter().any(|capability| {
                        capability.capability_id == "trellis.events.v1:deadLetters.inspect"
                    })
                {
                    return Err(events_forbidden(
                        "Consumer inspection requires ownership or management authority",
                    ));
                }
                let call = trellis_protocol::CatalogActionIdentity {
                    kind: ApiSurfaceKind::Rpc,
                    name: method.into(),
                    direction: PermissionAction::Call,
                };
                authority_owner
                    .authorize_action(&transport, &authority, events::API_ID, &call)
                    .await
                    .map_err(|_| events_forbidden("Events management permission denied"))?;
                Ok(())
            })
                as std::pin::Pin<
                    Box<dyn std::future::Future<Output = Result<(), ServerError>> + Send>,
                >
        },
    );
    secure_consumer_routes(&mut router, query.clone(), authorizer.clone());
    EventsManagement::new(store.clone(), journal.clone(), delivery.clone(), authorizer)
        .register(&mut router);
    let mut console_router = trellis_events_runtime::build_router_with_query(query.clone());
    trellis_events_runtime::register_events_watch_live(
        &mut console_router,
        events_runtime.clone(),
        event_verifier.clone(),
    );
    let console_authorizer = Arc::new(
        move |request: RequestContext,
              _resource_id: String,
              action: ManagementAction,
              method: &'static str| {
            Box::pin(async move {
                let verified = request
                    .verified_request()
                    .ok_or_else(|| events_forbidden("verified request is missing"))?;
                if action == ManagementAction::Consume {
                    return Err(events_forbidden(
                        "Consumer delivery reporting requires exact Consume authority",
                    ));
                }
                let caps = &verified.authority().authority().capabilities;
                let required = match method {
                    "DeadLetters.Inspect" => "trellis.events.v1:deadLetters.inspect",
                    "DeadLetters.Query"
                    | "DeadLetters.Summary"
                    | "Consumers.List"
                    | "Consumers.Get" => "trellis.events.v1:events.read",
                    _ => "trellis.events.v1:events.manage",
                };
                if !caps.iter().any(|c| c.capability_id == required) {
                    return Err(events_forbidden("Events management permission denied"));
                }
                Ok(())
            })
                as std::pin::Pin<
                    Box<dyn std::future::Future<Output = Result<(), ServerError>> + Send>,
                >
        },
    );
    secure_consumer_routes(&mut console_router, query, console_authorizer.clone());
    EventsManagement::new(
        store.clone(),
        journal.clone(),
        delivery.clone(),
        console_authorizer,
    )
    .register(&mut console_router);
    let console_router = Arc::new(console_router);
    let consumer_runtime = events_runtime.clone();
    let history = crate::resources::days(config.events_history_retention_days());
    let dead_letter_days = crate::resources::days(config.dead_letter_retention_days());
    let sampler_store = store.clone();
    let projector_key = format!("projector.events.{tenant_id}");
    let join = tokio_util::task::AbortOnDropHandle::new(tokio::spawn(async move {
        let samplers = crate::telemetry::snapshots::SamplerOwner::start(vec![
            Box::pin(crate::telemetry::snapshots::run_events_sampler(
                sampler_store.clone(),
                task_stop.clone(),
            )),
            Box::pin(crate::telemetry::snapshots::run_consumer_sampler(
                consumer_runtime,
                consumer_telemetry,
                sampler_store,
                task_stop.clone(),
            )),
        ]);

        let projector_stop = task_stop.clone();
        let projector_task = tokio::spawn(async move {
            run_leased_singleton(leases, projector_key, projector_stop, |lease_stop| {
                let events_runtime = events_runtime.clone();
                let nats = nats.clone();
                let store = store.clone();
                let event_verifier = Arc::clone(&event_verifier);
                let journal = journal.clone();
                let delivery = delivery.clone();
                async move {
                    let mut projector =
                        start_events_projector(events_runtime, store.clone(), event_verifier)
                            .await
                            .map_err(runtime_error)?;
                    let mut dead_letter_projector =
                        match start_dead_letter_projector(nats.clone(), store.clone()).await {
                            Ok(handle) => handle,
                            Err(error) => {
                                projector.stop().await;
                                return Err(runtime_error(error));
                            }
                        };
                    let mut replay_dispatcher =
                        match start_replay_dispatcher(nats.clone(), journal.clone()).await {
                            Ok(handle) => handle,
                            Err(error) => {
                                dead_letter_projector.stop().await;
                                projector.stop().await;
                                return Err(runtime_error(error));
                            }
                        };
                    let mut advisories = match start_exhaustion_advisory_loop(
                        nats,
                        crate::resources::JOBS_ADVISORIES_STREAM,
                        delivery,
                        store.clone(),
                    )
                    .await
                    {
                        Ok(handle) => handle,
                        Err(error) => {
                            replay_dispatcher.stop().await;
                            dead_letter_projector.stop().await;
                            projector.stop().await;
                            return Err(runtime_error(error));
                        }
                    };
                    let retention_store = store;
                    let retention_journal = journal;
                    let retention_loop = async move {
                        let mut ticks = tokio::time::interval(RETENTION_INTERVAL);
                        loop {
                            ticks.tick().await;
                            match trellis_events_runtime::apply_retention(
                                &retention_store,
                                &retention_journal,
                                history,
                                dead_letter_days,
                            )
                            .await
                            {
                                Ok(pass) if pass != Default::default() => tracing::info!(
                                    events = pass.events,
                                    dead_letters = pass.dead_letters,
                                    "removed Events history past its retention"
                                ),
                                Ok(_) => {}
                                Err(error) => tracing::warn!(%error, "retrying Events retention"),
                            }
                        }
                    };
                    tokio::pin!(retention_loop);
                    let result = tokio::select! {
                        biased;
                        () = lease_stop.stopped() => Ok(()),
                        () = &mut retention_loop => Ok(()),
                        result = projector.wait() => match result {
                            Ok(()) => Err(RuntimeError::Nats("Events projector loop exited unexpectedly".into())),
                            Err(error) => Err(runtime_error(error)),
                        },
                        result = dead_letter_projector.wait() => match result {
                            Ok(()) => Err(RuntimeError::Nats("dead-letter projector loop exited unexpectedly".into())),
                            Err(error) => Err(runtime_error(error)),
                        },
                        result = replay_dispatcher.wait() => match result {
                            Ok(()) => Err(RuntimeError::Nats("replay dispatcher loop exited unexpectedly".into())),
                            Err(error) => Err(runtime_error(error)),
                        },
                        result = advisories.wait() => match result {
                            Ok(()) => Err(RuntimeError::Nats("Consumer advisory loop exited unexpectedly".into())),
                            Err(error) => Err(runtime_error(error)),
                        },
                    };
                    projector.stop().await;
                    dead_letter_projector.stop().await;
                    replay_dispatcher.stop().await;
                    advisories.stop().await;
                    result
                }
            })
            .await;
        });

        let api_stop = task_stop.clone();
        let api_loop = async move {
            let mut live_owner = live_owner;
            let Some(owner) = crate::platform::await_live_owner(&mut live_owner, &api_stop).await
            else {
                return Ok(());
            };
            let mut router = router;
            router.set_live_owner(owner.clone());
            let validator = owner.runtime_validator(events::API_ID);
            let resolver = tenant_cells.map(|cells| {
                crate::tenant_cells::make_builtin_tenant_resolver(
                    cells,
                    owner.clone(),
                    crate::tenant_cells::BuiltinRouterKind::Events,
                )
            });
            trellis_rs::__internal::run_builtin_authenticated_router_with_tenant_resolver(
                owner, router, validator, resolver,
            )
            .await
        };
        tokio::pin!(api_loop);
        let result = {
            tokio::select! {
                biased;
                () = task_stop.stopped() => Ok(()),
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
            name: SubsystemName::Events,
            stop,
            join,
            serving: None,
        },
        console_router,
    ))
}
