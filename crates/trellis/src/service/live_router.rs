//! Router integration for live Live and Operation watch routes.
//!
//! A live-capable Live or Operation watch route answers one bounded opening
//! request with a signed offer and hands ownership of the reservation to the
//! connection's live session manager. It never enters an infinite reply loop
//! and never starts a domain source before the delivery-path challenge round
//! trip completes.
//!
use bytes::Bytes;
use futures_util::StreamExt;

use trellis_protocol::{
    ApiSurfaceKind, CatalogActionIdentity, LiveErrorCode, LiveOfferLimits, LiveOpenKind,
    LiveSessionKind, PermissionAction, OPEN_RESERVATION_MS,
};

use crate::client::TrellisClient;
use crate::live::authority::{
    LiveAction, LiveAuthorityGuard, LiveGuardRequirement, PinnedPeerIdentity,
};
use crate::live::deadlines::LiveDeadlines;
use crate::live::manager::LiveSessionManager;
use crate::live::provider_engine::{ProviderOpenRequest, ProviderSessionRecord, SourceItem};
use crate::service::error::{ServerError, ValidationIssue};
use crate::service::request_loop::LivePreparedResponse;
use crate::service::router::RequestContext;

/// One connection owner that can serve live reservations for its routes.
///
/// The router holds a strong client reference so the live provider path shares
/// the exact authenticated connection, provider cache, and signing identity of
/// the service that registered the route.
#[derive(Clone)]
pub struct LiveProviderOwner {
    client: std::sync::Arc<TrellisClient>,
}

impl LiveProviderOwner {
    /// Construct one live provider owner from a connected client.
    #[must_use]
    pub(crate) fn new(client: std::sync::Arc<TrellisClient>) -> Self {
        Self { client }
    }

    /// Return the owning client.
    #[must_use]
    pub(crate) fn client(&self) -> &std::sync::Arc<TrellisClient> {
        &self.client
    }

    /// Return the connection's live manager.
    ///
    /// # Errors
    ///
    /// Returns an error when the connection has no live manager.
    pub(crate) fn manager(&self) -> Result<&std::sync::Arc<LiveSessionManager>, ServerError> {
        self.client.live_manager().ok_or_else(|| {
            ServerError::Internal(
                "live session manager is unavailable for this connection".to_owned(),
            )
        })
    }
}

/// The action-specific data signed into the logical opening identity.
pub(crate) enum SessionSource {
    Live(serde_json::Value),
    Operation {
        operation_id: String,
        include_updates: bool,
    },
}

/// Verified opening shared by standalone Lives and Operation watches.
pub(crate) struct SessionOpenRequest {
    pub request: RequestContext,
    pub base_subject: String,
    pub opening: LiveOpeningMeta,
    pub api_id: &'static str,
    pub key: &'static str,
    pub source: SessionSource,
    pub cancellation: crate::live::LiveCancellation,
}

/// Parse and validate one Live opening body.
///
/// # Errors
///
/// Returns a validation error for a malformed envelope, an unsupported
/// protocol, or an invalid native input codec value.
pub(crate) fn parse_live_open<TInput>(payload: &[u8]) -> Result<LiveOpening<TInput>, ServerError>
where
    TInput: crate::generated::Codec,
{
    trellis_protocol::validate_open_body(payload).map_err(|error| ServerError::Validation {
        issues: Box::new(vec![ValidationIssue {
            path: String::new(),
            message: error.to_string(),
        }]),
    })?;
    let value: serde_json::Value =
        serde_json::from_slice(payload).map_err(|error| ServerError::Validation {
            issues: Box::new(vec![ValidationIssue {
                path: String::new(),
                message: format!("Invalid JSON: {error}"),
            }]),
        })?;
    if value.get("format").and_then(|format| format.as_str())
        != Some(trellis_protocol::LIVE_VERSION)
    {
        return Err(ServerError::Validation {
            issues: Box::new(vec![ValidationIssue {
                path: "/format".to_owned(),
                message: "unsupported live protocol version".to_owned(),
            }]),
        });
    }
    if value.get("type").and_then(|kind| kind.as_str()) != Some("open") {
        return Err(ServerError::Validation {
            issues: Box::new(vec![ValidationIssue {
                path: "/type".to_owned(),
                message: "live opening must carry the open discriminator".to_owned(),
            }]),
        });
    }
    let open_id = value
        .get("openId")
        .and_then(|open_id| open_id.as_str())
        .ok_or_else(|| ServerError::Validation {
            issues: Box::new(vec![ValidationIssue {
                path: "/openId".to_owned(),
                message: "live opening omitted its open id".to_owned(),
            }]),
        })?;
    trellis_protocol::parse_nonce(
        open_id,
        trellis_protocol::model::TokenKind::LiveOpen,
        ["openId"],
    )
    .map_err(|error| ServerError::Validation {
        issues: Box::new(vec![ValidationIssue {
            path: "/openId".to_owned(),
            message: error.to_string(),
        }]),
    })?;
    let receive_max_payload_bytes = value
        .get("receiveMaxPayloadBytes")
        .and_then(|limit| limit.as_u64())
        .ok_or_else(|| ServerError::Validation {
            issues: Box::new(vec![ValidationIssue {
                path: "/receiveMaxPayloadBytes".to_owned(),
                message: "live opening omitted its receive payload limit".to_owned(),
            }]),
        })?;
    let input_value = value
        .get("input")
        .cloned()
        .ok_or_else(|| ServerError::Validation {
            issues: Box::new(vec![ValidationIssue {
                path: "/input".to_owned(),
                message: "live opening omitted its native input".to_owned(),
            }]),
        })?;
    let input = TInput::decode(input_value).map_err(|error| ServerError::Validation {
        issues: Box::new(vec![ValidationIssue {
            path: "/input".to_owned(),
            message: error.to_string(),
        }]),
    })?;
    Ok(LiveOpening {
        open_id: open_id.to_owned(),
        receive_max_payload_bytes,
        input,
    })
}

/// One parsed Live opening.
pub(crate) struct LiveOpening<TInput> {
    pub open_id: String,
    pub receive_max_payload_bytes: u64,
    pub input: TInput,
}

/// Protocol metadata of one parsed Live opening, independent of the native
/// input so the decoded input can move into the delayed source factory.
pub(crate) struct LiveOpeningMeta {
    pub open_id: String,
    pub receive_max_payload_bytes: u64,
}

/// Parse and validate one Operation watch opening body.
///
/// # Errors
///
/// Returns a validation error for a malformed envelope, an unsupported
/// protocol, or an invalid observation nonce.
pub(crate) fn parse_operation_watch_open(
    payload: &[u8],
) -> Result<OperationWatchOpening, ServerError> {
    trellis_protocol::validate_open_body(payload).map_err(|error| ServerError::Validation {
        issues: Box::new(vec![ValidationIssue {
            path: String::new(),
            message: error.to_string(),
        }]),
    })?;
    let open: trellis_protocol::OperationWatchOpen =
        serde_json::from_slice(payload).map_err(|error| ServerError::Validation {
            issues: Box::new(vec![ValidationIssue {
                path: String::new(),
                message: format!("Invalid JSON: {error}"),
            }]),
        })?;
    if open.observation.format != trellis_protocol::LIVE_VERSION {
        return Err(ServerError::Validation {
            issues: Box::new(vec![ValidationIssue {
                path: "/observation/format".to_owned(),
                message: "unsupported live protocol version".to_owned(),
            }]),
        });
    }
    if open.observation.kind != LiveOpenKind::Open {
        return Err(ServerError::Validation {
            issues: Box::new(vec![ValidationIssue {
                path: "/observation/type".to_owned(),
                message: "operation watch opening must carry the open discriminator".to_owned(),
            }]),
        });
    }
    trellis_protocol::parse_nonce(
        &open.observation.open_id,
        trellis_protocol::model::TokenKind::LiveOpen,
        ["openId"],
    )
    .map_err(|error| ServerError::Validation {
        issues: Box::new(vec![ValidationIssue {
            path: "/observation/openId".to_owned(),
            message: error.to_string(),
        }]),
    })?;
    if open.operation_id.is_empty() {
        return Err(ServerError::Validation {
            issues: Box::new(vec![ValidationIssue {
                path: "/operationId".to_owned(),
                message: "operation watch omitted its durable operation id".to_owned(),
            }]),
        });
    }
    Ok(OperationWatchOpening {
        open_id: open.observation.open_id,
        receive_max_payload_bytes: open.observation.receive_max_payload_bytes,
        operation_id: open.operation_id,
        include_updates: open.include_updates.unwrap_or(false),
    })
}

/// One parsed Operation watch opening.
pub(crate) struct OperationWatchOpening {
    pub open_id: String,
    pub receive_max_payload_bytes: u64,
    pub operation_id: String,
    pub include_updates: bool,
}

/// Adapt one generated Live handler stream into the engine's source items.
///
/// Each encoded event is emitted as one application value and a normal stream
/// completion becomes the engine's explicit `End` item. A handler's error or
/// panic is logged once through `failure`, and the session ends with only its
/// reference, as an RPC caller gets for an unexpected failure.
pub(crate) fn source_from_handler<TEvent, S>(
    stream: S,
    failure: LiveFailureLog,
    delivery: crate::generated::LiveDelivery,
) -> std::pin::Pin<Box<dyn futures_util::Stream<Item = Result<SourceItem, String>> + Send>>
where
    TEvent: crate::generated::Codec + 'static,
    S: futures_util::Stream<Item = Result<TEvent, ServerError>> + Send + 'static,
{
    Box::pin(
        std::panic::AssertUnwindSafe(stream)
            .catch_unwind()
            .map(move |item| match item {
                Ok(Ok(event)) => crate::generated::Codec::encode(&event)
                    .map(|value| SourceItem::Value(value, delivery))
                    .map_err(|error| failure.log(&format!("live event encoding failed: {error}"))),
                Ok(Err(error)) => Err(failure.log(&error.to_string())),
                Err(panic) => Err(failure.log(&format!(
                    "live handler panicked: {}",
                    super::request_loop::panic_message(&*panic)
                ))),
            }),
    )
}

/// Where a Live handler failed, for its one log line.
#[derive(Clone, Debug, Default)]
pub(crate) struct LiveFailureLog {
    route: String,
    request_id: Option<String>,
    trace_id: Option<String>,
    caller_principal: Option<String>,
    caller_session: Option<String>,
}

impl LiveFailureLog {
    /// The fields of a Live opened with `context` on `route`.
    pub(crate) fn new(route: &str, context: &RequestContext) -> Self {
        Self {
            route: route.to_owned(),
            request_id: context.request_id.clone(),
            trace_id: context
                .traceparent
                .as_deref()
                .and_then(super::request_loop::trace_id_from_traceparent)
                .map(str::to_owned),
            caller_principal: context
                .caller
                .as_ref()
                .map(|caller| caller.principal_id.clone()),
            caller_session: context
                .caller
                .as_ref()
                .map(|caller| caller.authorization_session_id.clone()),
        }
    }

    /// Log one failure under a new error ID and return the session's end
    /// message: the reference, without the failure's text.
    pub(crate) fn log(&self, error: &str) -> String {
        let id = super::request_loop::error_id();
        tracing::error!(
            error_id = %id,
            request_id = self.request_id.as_deref(),
            trace_id = self.trace_id.as_deref(),
            route = %self.route,
            caller_principal = self.caller_principal.as_deref(),
            caller_session = self.caller_session.as_deref(),
            error_type = "UnexpectedError",
            error,
            "request failed",
        );
        format!("An unexpected error has occurred. Reference: {id}")
    }
}

/// Adapt one Operation watch frame stream into the engine's source items.
///
/// Each snapshot or update JSON object is emitted as one application value and
/// a normal stream completion becomes the engine's explicit `End` item.
pub(crate) fn source_from_watch_frames<S>(
    stream: S,
) -> std::pin::Pin<Box<dyn futures_util::Stream<Item = Result<SourceItem, String>> + Send>>
where
    S: futures_util::Stream<Item = Result<Bytes, ServerError>> + Send + 'static,
{
    Box::pin(stream.map(|item| {
        match item {
            Ok(frame) => serde_json::from_slice(&frame)
                .map(|value| SourceItem::Value(value, crate::generated::LiveDelivery::Ordered))
                .map_err(|error| error.to_string()),
            Err(error) => Err(error.to_string()),
        }
    }))
}

/// Reserve one Live session, publish its activation challenge task, and build
/// the signed offer reply.
///
/// # Errors
///
/// Returns a setup error when the manager is unavailable, the transport epoch
/// changed, admission is exhausted, or the offer cannot be authenticated.
pub(crate) async fn reserve_session<F>(
    client: &TrellisClient,
    lease: crate::client::TransportLease,
    manager: &std::sync::Arc<LiveSessionManager>,
    request: SessionOpenRequest,
    source_factory: F,
) -> Result<LivePreparedResponse, ServerError>
where
    F: FnOnce() -> std::pin::Pin<
            Box<dyn futures_util::Stream<Item = Result<SourceItem, String>> + Send>,
        > + Send
        + 'static,
{
    let context = &request.request;
    let opening = &request.opening;
    let operation = matches!(request.source, SessionSource::Operation { .. });
    let kind = if operation {
        LiveSessionKind::Operation
    } else {
        LiveSessionKind::Standalone
    };
    manager.is_available().map_err(|unavailable| {
        ServerError::Internal(format!("live manager unavailable: {unavailable:?}"))
    })?;
    let caller = context
        .caller
        .as_ref()
        .ok_or_else(|| ServerError::RequestDenied {
            subject: context.subject.clone(),
            session_key: context.session_key.clone().unwrap_or_default(),
        })?;
    let request_id = context.request_id.clone().ok_or_else(|| {
        ServerError::Internal(
            if operation {
                "operation watch request is missing a request id"
            } else {
                "live request is missing a request id"
            }
            .to_owned(),
        )
    })?;
    let own_authority = client
        .authorization_owner()
        .own_authority()
        .map_err(|error| ServerError::Internal(error.to_string()))?;
    let own_context_digest = own_authority.digest().to_owned();

    let consumer = PinnedPeerIdentity {
        connection_id: caller.runtime_id.clone(),
        session_key: caller.session_public_key.clone(),
        principal_id: caller.principal_id.clone(),
        binding: caller.binding.clone(),
    };
    let identity = match &request.source {
        SessionSource::Live(_) => CatalogActionIdentity {
            kind: ApiSurfaceKind::Live,
            name: request
                .key
                .split_once('.')
                .map_or(request.key, |(_, name)| name)
                .to_owned(),
            direction: PermissionAction::Subscribe,
        },
        SessionSource::Operation { .. } => CatalogActionIdentity {
            kind: ApiSurfaceKind::Operation,
            name: request
                .key
                .split_once(":operation:")
                .expect("generated canonical Operation identity")
                .1
                .to_owned(),
            direction: PermissionAction::Observe,
        },
    };
    let observer_action = LiveAction {
        api_id: request.api_id.to_owned(),
        identity,
    };
    let own_guard = LiveAuthorityGuard::retain(
        client.authorization_owner(),
        lease.nats(),
        &own_context_digest,
        LiveGuardRequirement::PeerProvider {
            expected: client
                .own_pinned_identity()
                .map_err(|error| ServerError::Internal(error.to_string()))?,
            action: observer_action.clone(),
        },
    )
    .await
    .map_err(|lost| ServerError::Internal(format!("provider authority unavailable: {lost:?}")))?;
    let caller_guard = LiveAuthorityGuard::retain(
        client.authorization_owner(),
        lease.nats(),
        &caller.authority_digest,
        LiveGuardRequirement::Observer(observer_action),
    )
    .await
    .map_err(|lost| ServerError::Internal(format!("caller authority unavailable: {lost:?}")))?;
    let offer_limit = opening
        .receive_max_payload_bytes
        .min(lease.nats().max_payload() as u64);
    let negotiated = trellis_protocol::negotiate_max_data_body_bytes(
        opening.receive_max_payload_bytes,
        lease.nats().max_payload() as u64,
    )
    .map_err(|error| ServerError::Validation {
        issues: Box::new(vec![ValidationIssue {
            path: if operation {
                "/observation/receiveMaxPayloadBytes"
            } else {
                "/receiveMaxPayloadBytes"
            }
            .to_owned(),
            message: error.to_string(),
        }]),
    })?;
    let (live_input, operation_id, include_updates) = match request.source {
        SessionSource::Live(input) => (Some(input), None, None),
        SessionSource::Operation {
            operation_id,
            include_updates,
        } => (None, Some(operation_id), Some(include_updates)),
    };
    let canonical_open_hash =
        trellis_protocol::logical_open_hash(&trellis_protocol::LogicalOpenIdentity {
            kind,
            base_subject: request.base_subject.clone(),
            open_id: opening.open_id.clone(),
            consumer_connection_id: consumer.connection_id.clone(),
            consumer_session_key: trellis_protocol::encode_subject_token(&consumer.session_key),
            consumer_principal_id: consumer.principal_id.clone(),
            consumer_binding: consumer.binding.clone(),
            receive_max_payload_bytes: opening.receive_max_payload_bytes,
            live_input,
            operation_id,
            include_updates,
        })
        .map_err(|error| ServerError::Internal(error.to_string()))?;
    let now_ms = crate::client::now_iat_seconds() * 1_000;
    let open_request = ProviderOpenRequest {
        kind,
        base_subject: request.base_subject.clone(),
        open_id: opening.open_id.clone(),
        consumer: consumer.clone(),
        consumer_max_payload_bytes: opening.receive_max_payload_bytes,
        canonical_open_hash,
    };
    let (session, permit) =
        match ProviderSessionRecord::reserve(manager, &open_request, now_ms).await {
            Ok(reserved) => reserved,
            Err(code) => {
                return refuse_open(
                    client,
                    manager,
                    &own_context_digest,
                    context,
                    &opening.open_id,
                    &request_id,
                    code,
                );
            }
        };
    let limits = LiveOfferLimits {
        max_data_body_bytes: negotiated,
        window_frames: trellis_protocol::WINDOW_FRAMES,
        window_bytes: trellis_protocol::WINDOW_BYTES,
        reservation_ms: OPEN_RESERVATION_MS,
        heartbeat_interval_ms: trellis_protocol::HEARTBEAT_INTERVAL_MS,
        peer_inactivity_ms: trellis_protocol::PEER_INACTIVITY_MS,
        consumer_stall_ms: trellis_protocol::CONSUMER_STALL_MS,
    };
    let challenge = crate::live::provider::ChallengeState {
        challenge_id: trellis_protocol::generate_nonce(
            trellis_protocol::model::TokenKind::LiveChallenge,
        )
        .map_err(|error| ServerError::Internal(error.to_string()))?,
        last_sent_seq: 0,
    };
    let now = tokio::time::Instant::now();
    let mut deadlines = LiveDeadlines::reserved(now);
    deadlines.begin_activating(now, challenge.challenge_id.clone());
    *session
        .challenge
        .lock()
        .map_err(|_| ServerError::Internal("live challenge lock poisoned".into()))? =
        Some(challenge.clone());
    let mut telemetry = crate::live::telemetry::LiveTelemetryOwner::new_prepared(
        session.kind,
        crate::live::telemetry::LiveSide::Provider,
    );
    telemetry.activating();
    let nats = lease.nats().clone();
    let record = std::sync::Arc::new(ProviderSessionRecord {
        session: std::sync::Arc::clone(&session),
        manager: std::sync::Arc::downgrade(manager),
        permit: std::sync::Mutex::new(Some(permit)),
        own_guard,
        caller_guard: std::sync::Arc::new(caller_guard),
        source_factory: std::sync::Mutex::new(Some(Box::new(source_factory))),
        cleanup: std::sync::Mutex::new(Vec::new()),
        terminal: std::sync::Mutex::new(None),
        cancellation: request.cancellation,
        source_started: std::sync::atomic::AtomicBool::new(false),
        max_data_body_bytes: negotiated,
        deadlines: std::sync::Mutex::new(deadlines),
        deadline_notify: tokio::sync::Notify::new(),
        finished: std::sync::atomic::AtomicBool::new(false),
        telemetry: std::sync::Mutex::new(telemetry),
        output_lane: tokio::sync::Mutex::default(),
        source_task: std::sync::Mutex::new(None),
        cleanup_driver_started: std::sync::atomic::AtomicBool::new(false),
        close_handoff: Default::default(),
        control_receipt: std::sync::Mutex::new(None),
        end_sent: std::sync::atomic::AtomicBool::new(false),
        _generation_lease: Some(lease),
    });
    let offer = record
        .offer_body(
            &request_id,
            &client
                .own_pinned_identity()
                .map_err(|error| ServerError::Internal(error.to_string()))?,
            &consumer,
            limits,
        )
        .map_err(|code| ServerError::Internal(format!("offer build failed: {code:?}")))?;
    // Authenticate the exact offer bytes with the provider's live proof.
    let mut headers = crate::service::live_router::sign_live_offer(
        client.auth(),
        &own_context_digest,
        &context.reply_to.clone().unwrap_or_default(),
        &offer,
    )
    .map_err(|error| ServerError::Internal(error.to_string()))?;
    // The signed context digest commits to both records. Reserve space
    // for proof headers and keep large records in the registry.
    if let Some((authority, certificate)) = client
        .authorization_owner()
        .offer_material(&own_authority, request.api_id)
    {
        use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
        let mut remaining = offer_limit.saturating_sub(offer.len() as u64 + 1024);
        for (name, bytes) in [
            ("trellis-live-authority", authority),
            ("trellis-live-certificate", certificate),
        ] {
            if bytes.len() <= 24 * 1024 {
                let encoded = URL_SAFE_NO_PAD.encode(bytes);
                if encoded.len() as u64 <= remaining {
                    remaining -= encoded.len() as u64;
                    headers.insert(name, encoded.as_str());
                }
            }
        }
    }
    // reserve() already installed and flushed the shared owner control route.
    // Make the reservation addressable and arm expiry before either publication.
    manager.insert_provider_session(session.session_id.clone(), std::sync::Arc::clone(&record));
    spawn_session_drivers(nats.clone(), std::sync::Arc::clone(&record));
    if let Err(code) =
        crate::live::provider_engine::publish_challenge(&record, &nats, &challenge).await
    {
        record.begin_close(tokio::time::Instant::now());
        record.spawn_close_driver(nats);
        return Err(ServerError::Internal(format!(
            "live challenge failed: {code:?}"
        )));
    }
    Ok(LivePreparedResponse {
        offer,
        headers,
        manager: std::sync::Arc::clone(manager),
        request_id,
    })
}

/// Spawn the per-session monotonic timer that owns live deadline policy.
///
/// Owner-control messages are drained by the route dispatcher; this task only
/// evaluates the session's deadline owner, so it has no fixed polling period
/// and no relation to the cleanup grace constant.
fn spawn_session_drivers(nats: async_nats::Client, record: std::sync::Arc<ProviderSessionRecord>) {
    tokio::spawn(async move {
        let mut own_changes = record.own_guard.subscribe_changes();
        let mut caller_changes = record.caller_guard.subscribe_changes();
        loop {
            let next = earliest_deadline(record.next_deadline(), record.guard_deadline());
            tokio::select! {
                () = async {
                    match next {
                        Some(deadline) => tokio::time::sleep_until(deadline).await,
                        None => std::future::pending::<()>().await,
                    }
                } => {}
                () = record.deadline_notify.notified() => continue,
                () = record.cancellation.cancelled() => return,
                // Quiet sessions fence on revocation/coverage/epoch changes and
                // on guard expiry without waiting for the next frame.
                _ = own_changes.recv() => {}
                _ = caller_changes.recv() => {}
            }
            if let Some(lost) = record.reconcile_authority().await {
                record.commit_end(crate::live::manager::authority_end(&lost));
                record.begin_close(tokio::time::Instant::now());
                record.spawn_close_driver(nats.clone());
                return;
            }
            if record.evaluate_deadlines(&nats).await {
                return;
            }
        }
    });
}

/// Return the earlier of two optional monotonic deadlines.
fn earliest_deadline(
    first: Option<tokio::time::Instant>,
    second: Option<tokio::time::Instant>,
) -> Option<tokio::time::Instant> {
    match (first, second) {
        (Some(first), Some(second)) => Some(first.min(second)),
        (Some(deadline), None) | (None, Some(deadline)) => Some(deadline),
        (None, None) => None,
    }
}

/// Answer one opening the provider cannot reserve with the signed `open-error`.
///
/// A full provider refuses with the protocol's typed code, so the caller can
/// tell a bound it may retry, possibly on another replica, from a provider
/// fault. Nothing is reserved; the reply carries no session.
///
/// # Errors
///
/// Returns an error when the refusal cannot be encoded or signed.
fn refuse_open(
    client: &TrellisClient,
    manager: &std::sync::Arc<LiveSessionManager>,
    own_context_digest: &str,
    context: &RequestContext,
    open_id: &str,
    request_id: &str,
    code: LiveErrorCode,
) -> Result<LivePreparedResponse, ServerError> {
    let refusal = trellis_protocol::LiveOpenError {
        format: trellis_protocol::LIVE_VERSION.to_owned(),
        kind: trellis_protocol::LiveOfferKind::OpenError,
        open_id: Some(open_id.to_owned()),
        request_id: request_id.to_owned(),
        code,
        message: format!("live opening refused: {}", code.as_str()),
    };
    let body = Bytes::from(
        serde_json::to_vec(&refusal).map_err(|error| ServerError::Internal(error.to_string()))?,
    );
    let headers = sign_live_offer(
        client.auth(),
        own_context_digest,
        context.reply_to.as_deref().unwrap_or_default(),
        &body,
    )
    .map_err(|error| ServerError::Internal(error.to_string()))?;
    Ok(LivePreparedResponse {
        offer: body,
        headers,
        manager: std::sync::Arc::clone(manager),
        request_id: request_id.to_owned(),
    })
}

/// Sign one provider-origin message with the provider's live proof.
///
/// # Errors
///
/// Returns an error when the proof cannot be built.
pub(crate) fn sign_live_offer(
    auth: &crate::client::SessionAuth,
    context_digest: &str,
    subject: &str,
    body: &[u8],
) -> Result<async_nats::HeaderMap, trellis_protocol::ProtocolError> {
    let proof = trellis_protocol::sign_live_server_proof(
        context_digest,
        subject,
        body,
        auth.live_signing_key(),
    )?;
    let mut headers = async_nats::HeaderMap::new();
    headers.insert("authorization-context", context_digest);
    headers.insert("session-key", auth.session_key.as_str());
    headers.insert("trellis-live-proof", proof.as_str());
    Ok(headers)
}
