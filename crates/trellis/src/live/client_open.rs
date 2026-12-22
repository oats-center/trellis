//! Client-side live open: bounded opening request, signed-offer verification,
//! prepared handle installation, activation, and the data/control pump.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures_util::StreamExt;
use trellis_protocol::live::{LiveDelivery, ACK_FRAME_THRESHOLD};
use trellis_protocol::{
    derive_live_data_subject, CatalogActionIdentity, LiveControl, LiveErrorCode, LiveFrame,
    LiveOffer, LiveOfferKind, LiveSessionKind, OPEN_RESERVATION_MS,
};

use crate::client::{AuthorizationOwner, TransportLease, TrellisClientError};

use super::authority::{LiveAction, LiveAuthorityGuard, LiveGuardRequirement, PinnedPeerIdentity};
use super::deadlines::{DeadlineAction, LiveDeadlines};
use super::subscription::{
    authority_failure, consumer_failure, end_ack_control, pulse_control, ConsumerControl,
    ConsumerCore, ConsumerPhase,
};
use super::types::{
    CloseCleanupState, CloseRemoteState, LiveCancellation, LiveCloseReceipt, LiveEnd, LiveEndReason,
};

/// Inputs for one client-side live open.
pub(crate) struct ClientOpen<'a> {
    pub kind: LiveSessionKind,
    pub api_id: &'a str,
    /// Canonical generated route the signed offer must echo.
    pub base_subject: &'a str,
    /// NATS subject the opening request is published on.
    ///
    /// Live observations publish on `base_subject`. Operation watch publishes on the
    /// operation control subject while the offer still binds `base_subject`.
    pub publish_subject: &'a str,
    pub body: Bytes,
    pub open_id: String,
    pub receive_max_payload_bytes: u64,
    /// Exact descriptor-derived Subscribe or Observe permission the remote
    /// provider's installed participant must hold for this route.
    pub action: CatalogActionIdentity,
}

/// One verified prepared observation, before its first iteration.
pub(crate) struct PreparedClientSession {
    pub verified: VerifiedOffer,
    ingress: OpeningSubscription,
    refusal: crate::client::SubscriptionRefusal,
    permit: super::manager::ConsumerPermit,
}

/// The subscription is scoped to a single random opening. While awaiting the
/// offer or first poll, drain the transport but retain only a bounded number
/// of small control candidates. The ordinary pump authenticates them in order.
struct OpeningSubscription {
    subscription: async_nats::Subscriber,
    pending: Vec<async_nats::Message>,
}

impl OpeningSubscription {
    async fn buffer_until<F: std::future::Future>(&mut self, ready: F) -> F::Output {
        tokio::pin!(ready);
        loop {
            tokio::select! {
                biased;
                result = &mut ready => return result,
                Some(frame) = self.subscription.next() => {
                    if self.pending.len() < 8
                        && frame.payload.first() == Some(&b'{')
                        && frame.payload.len() <= trellis_protocol::MAX_CONTROL_BODY_BYTES
                        && frame.length <= 2 * trellis_protocol::MAX_CONTROL_BODY_BYTES
                    {
                        self.pending.push(frame);
                    }
                }
            }
        }
    }
}

pub(crate) struct VerifiedOffer {
    pub offer: LiveOffer,
    pub peer: PinnedPeerIdentity,
    pub provider_key: ed25519_dalek::VerifyingKey,
    pub max_data_body_bytes: u64,
    pub context_digest: String,
    /// Absolute local opening/reservation deadline started before the opening
    /// exchange. It does not restart when the first poll runs.
    pub deadline: tokio::time::Instant,
    /// Retained peer-provider authority established during verification.
    pub provider_guard: LiveAuthorityGuard,
    /// The generation pinned for this observation's whole lifetime.
    pub lease: TransportLease,
}

/// Outcome of one complete client open.
pub(crate) enum ClientOpenOutcome {
    Live(PreparedClientSession),
    Operation(PreparedClientSession),
}

/// Perform one bounded opening exchange and verify the signed offer.
///
/// # Errors
///
/// Returns a setup error for an incompatible peer, invalid offer, mismatched
/// identity/limits, or a lost opening reply. No prepared handle is returned.
pub(crate) async fn open_client_session(
    client: &crate::client::TrellisClient,
    provider: &AuthorizationOwner,
    open: ClientOpen<'_>,
    lease: TransportLease,
    request_deadline: std::time::Instant,
) -> Result<PreparedClientSession, TrellisClientError> {
    // The caller's transport budget started before acquisition, so the opening
    // exchange is a request bounded by the caller's timeout, with the
    // acquisition time charged against it. The prepared session keeps the full
    // reservation from that same start: a handle first iterated after the
    // caller's timeout still activates.
    let request_deadline = tokio::time::Instant::from_std(request_deadline);
    let caller_start = request_deadline
        .checked_sub(Duration::from_millis(client.timeout_ms()))
        .unwrap_or(request_deadline);
    let reservation_deadline = caller_start + reservation_budget();
    let deadline = request_deadline.min(reservation_deadline);
    let step_timeout = || {
        deadline
            .min(tokio::time::Instant::now() + Duration::from_millis(client.timeout_ms().max(1)))
    };
    let consumer = client.own_pinned_identity()?;
    let consumer_digest = client
        .authorization_owner()
        .own_authority()?
        .digest()
        .to_owned();
    let subject = open.publish_subject.to_owned();
    let reply = format!(
        "{}.{}",
        client.inbox_prefix(),
        LIVE_INBOX_COUNTER.fetch_add(1, Ordering::Relaxed)
    );
    let authority = provider.own_authority()?;
    let api = authority
        .authority()
        .apis
        .iter()
        .find(|api| api.api_id == open.api_id)
        .ok_or_else(|| {
            TrellisClientError::AuthorizationUnavailable("live API unavailable".into())
        })?;
    let request_id = crate::client::new_request_id();
    let request = trellis_protocol::SessionRequest {
        authority_digest: consumer_digest.clone(),
        api_id: open.api_id.to_owned(),
        api_generation: api.generation,
        accepted_revision: api.accepted_revision,
        action: open.action.name.clone(),
        subject: subject.clone(),
        reply_subject: Some(reply.clone()),
        request_id: request_id.clone(),
        issued_at: crate::client::now_iat_seconds() as i64,
    };
    let (proof, _) = client
        .auth_handle()
        .create_request_proof(&request, &open.body)?;
    let mut headers = async_nats::HeaderMap::new();
    headers.insert(
        "Trellis-Session-Request",
        serde_json::to_string(&request)?.as_str(),
    );
    headers.insert(super::CONTEXT_HEADER, consumer_digest.as_str());
    headers.insert(super::SESSION_HEADER, consumer.session_key.as_str());
    headers.insert("proof", proof.as_str());
    headers.insert("request-id", request_id.as_str());
    headers.insert("iat", request.issued_at.to_string().as_str());
    headers.insert(
        "Trellis-Api-Generation",
        request.api_generation.get().to_string().as_str(),
    );
    headers.insert(
        "Trellis-Accepted-Revision",
        request.accepted_revision.get().to_string().as_str(),
    );
    // The signed request already pins this public record by digest. Leave
    // room for proof headers and use the registry for larger authorities.
    if open.kind == LiveSessionKind::Standalone && authority.digest() == consumer_digest {
        use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
        let bytes = serde_json::to_vec(authority.signed())?;
        if bytes.len() <= 24 * 1024 {
            let hint = URL_SAFE_NO_PAD.encode(bytes);
            let remaining = lease
                .nats()
                .max_payload()
                .saturating_sub(open.body.len() + 4096);
            if hint.len() <= remaining {
                headers.insert("trellis-live-authority", hint.as_str());
            }
        }
    }
    let manager = client.live_manager().ok_or_else(|| {
        TrellisClientError::Bootstrap("live manager is unavailable for this connection".into())
    })?;
    let permit = manager.clone().admit_consumer().map_err(|code| {
        TrellisClientError::Live(super::types::LiveStreamError::new(
            code,
            format!("local live admission rejected: {}", code.as_str()),
        ))
    })?;
    // The broker processes SUB before OPEN on the same leased connection.
    // Register first so even an immediate refusal survives the offer exchange.
    let route =
        trellis_protocol::derive_live_data_subscription(&consumer.connection_id, &open.open_id)
            .map_err(|error| TrellisClientError::LiveProtocol(error.to_string()))?;
    let refusal = lease.watch_subscription_refusal(&route);
    let subscription = tokio::time::timeout_at(step_timeout(), lease.nats().subscribe(route))
        .await
        .map_err(|_| TrellisClientError::Timeout)?
        .map_err(|error| TrellisClientError::NatsRequest(error.to_string()))?;
    let mut ingress = OpeningSubscription {
        subscription,
        pending: Vec::new(),
    };
    let verified = ingress
        .buffer_until(async {
            let mut subscriber =
                tokio::time::timeout_at(step_timeout(), lease.nats().subscribe(reply.clone()))
                    .await
                    .map_err(|_| TrellisClientError::Timeout)?
                    .map_err(|error| TrellisClientError::NatsRequest(error.to_string()))?;
            // The opening is sent again only when the broker reports that no provider
            // received it, as for requests.
            let wait_until = tokio::time::Instant::now() + crate::client::SERVICE_AVAILABILITY_WAIT;
            // Cover the provider's brief resubscription window before backing
            // off. Each retry requires an explicit broker NO_RESPONDERS reply.
            // Check more frequently while intake is returning. Space the later
            // retries out to keep eight pauses and 320 ms of total sleep.
            let mut short_retries = [20, 20, 20, 20, 60, 60, 60, 60].into_iter();
            let mut pause =
                crate::retry::Backoff::new(Duration::from_millis(80), Duration::from_secs(1));
            let response = loop {
                // Signing, subscribing, or a late resend wakeup can run past the
                // deadline, and the timeouts poll the send before their timer. An
                // opening sent then would reserve a provider session for a caller
                // that has already been told it timed out, so it is not sent.
                if tokio::time::Instant::now() >= deadline {
                    return Err(TrellisClientError::Timeout);
                }
                tokio::time::timeout_at(
                    step_timeout(),
                    lease.nats().publish_with_reply_and_headers(
                        subject.clone(),
                        reply.clone(),
                        headers.clone(),
                        open.body.clone(),
                    ),
                )
                .await
                .map_err(|_| TrellisClientError::Timeout)?
                .map_err(|error| TrellisClientError::NatsRequest(error.to_string()))?;
                let response = tokio::time::timeout_at(step_timeout(), subscriber.next())
                    .await
                    .map_err(|_| TrellisClientError::Timeout)?
                    .ok_or(TrellisClientError::Timeout)?;
                if response.status != Some(async_nats::StatusCode::NO_RESPONDERS) {
                    break response;
                }
                let delay = match short_retries.next() {
                    Some(ms) => Duration::from_millis(ms),
                    None => pause.failed(),
                };
                let retry_at = tokio::time::Instant::now() + delay;
                if retry_at >= wait_until.min(deadline) {
                    break response;
                }
                tokio::time::sleep_until(retry_at).await;
            };

            verify_offer(
                provider,
                &open,
                &request_id,
                &response,
                reservation_deadline,
                &consumer,
                &consumer_digest,
                lease,
            )
            .await
        })
        .await?;
    Ok(PreparedClientSession {
        verified,
        ingress,
        refusal,
        permit,
    })
}

#[allow(clippy::too_many_arguments)]
async fn verify_offer(
    provider: &AuthorizationOwner,
    open: &ClientOpen<'_>,
    request_id: &str,
    response: &async_nats::Message,
    deadline: tokio::time::Instant,
    consumer: &PinnedPeerIdentity,
    consumer_digest: &str,
    transport_lease: TransportLease,
) -> Result<VerifiedOffer, TrellisClientError> {
    if response.status == Some(async_nats::StatusCode::NO_RESPONDERS) {
        return Err(crate::client::ServiceUnavailableError.into());
    }
    if let Some(status) = response.status {
        return Err(TrellisClientError::LiveProtocol(format!(
            "unexpected live opening response status: {status}"
        )));
    }
    trellis_protocol::validate_control_body(&response.payload)
        .map_err(|error| TrellisClientError::LiveProtocol(error.to_string()))?;
    let value: serde_json::Value = serde_json::from_slice(&response.payload)
        .map_err(|error| TrellisClientError::LiveProtocol(error.to_string()))?;
    let kind = value.get("type").and_then(|kind| kind.as_str());
    if kind != Some("offer") {
        // A signed open-error or any non-offer body is a setup failure; it is
        // never interpreted as a session offer.
        let code = value
            .get("code")
            .and_then(|code| code.as_str())
            .or_else(|| value.get("type").and_then(|kind| kind.as_str()))
            .unwrap_or("invalid_request");
        return Err(TrellisClientError::LiveProtocol(format!(
            "live open rejected with '{code}': {value}"
        )));
    }
    let offer: LiveOffer = serde_json::from_value(value)
        .map_err(|error| TrellisClientError::LiveProtocol(error.to_string()))?;
    if offer.kind != LiveOfferKind::Offer {
        return Err(TrellisClientError::LiveProtocol(
            "live open response is not an offer".into(),
        ));
    }
    if offer.open_id != open.open_id {
        return Err(TrellisClientError::LiveProtocol(
            "offer answers a different logical open".into(),
        ));
    }
    // The offer must carry the provider's current context and a proof that
    // binds this exact response subject and raw bytes.
    let context_digest = response
        .headers
        .as_ref()
        .and_then(|headers| headers.get(super::CONTEXT_HEADER))
        .map(ToString::to_string)
        .ok_or_else(|| {
            TrellisClientError::LiveProtocol("offer omitted its authorization context".into())
        })?;
    let session_key = response
        .headers
        .as_ref()
        .and_then(|headers| headers.get(super::SESSION_HEADER))
        .map(ToString::to_string)
        .ok_or_else(|| TrellisClientError::LiveProtocol("offer omitted its signer".into()))?;
    let proof = response
        .headers
        .as_ref()
        .and_then(|headers| headers.get(super::PROOF_HEADER))
        .map(ToString::to_string)
        .ok_or_else(|| TrellisClientError::LiveProtocol("offer omitted its proof".into()))?;
    trellis_protocol::verify_live_server_proof_encoded(
        &trellis_protocol::LiveServerProof::parse(proof)
            .map_err(|error| TrellisClientError::LiveProtocol(error.to_string()))?,
        &context_digest,
        response.subject.as_str(),
        &response.payload,
        &session_key,
    )
    .map_err(|error| TrellisClientError::LiveProtocol(error.to_string()))?;
    let hint = |name: &'static str| -> Result<Option<Vec<u8>>, TrellisClientError> {
        use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
        let Some(headers) = &response.headers else {
            return Ok(None);
        };
        let mut values = headers.get_all(name);
        let Some(value) = values.next() else {
            return Ok(None);
        };
        if values.next().is_some() || value.as_str().len() > 32 * 1024 {
            return Err(TrellisClientError::LiveProtocol(
                "invalid offer evidence header".into(),
            ));
        }
        URL_SAFE_NO_PAD
            .decode(value.as_str())
            .map(Some)
            .map_err(|error| TrellisClientError::LiveProtocol(error.to_string()))
    };
    let lease = provider
        .resolve_offer_authority(
            transport_lease.nats(),
            &context_digest,
            open.api_id,
            hint("trellis-live-authority")?.as_deref(),
            hint("trellis-live-certificate")?.as_deref(),
        )
        .await
        .map_err(|error| TrellisClientError::LiveProtocol(error.to_string()))?;
    let peer = PinnedPeerIdentity::from_authority(&lease);
    if peer.session_key != session_key {
        return Err(TrellisClientError::LiveProtocol(
            "offer context does not bind the signing session key".into(),
        ));
    }
    if trellis_protocol::encode_subject_token(&session_key) != offer.provider.session_key {
        return Err(TrellisClientError::LiveProtocol(
            "offer signer does not match its advertised identity".into(),
        ));
    }
    if offer.request_id != request_id {
        return Err(TrellisClientError::LiveProtocol(
            "offer answers a different opening request".into(),
        ));
    }
    // The exact subjects must recompute from this session's identities.
    let expected_data = derive_live_data_subject(
        &offer.provider.connection_id,
        &offer.consumer.connection_id,
        &open.open_id,
        &offer.session_id,
    )
    .map_err(|error| TrellisClientError::LiveProtocol(error.to_string()))?;
    if expected_data != offer.data_subject {
        return Err(TrellisClientError::LiveProtocol(
            "offer data subject is not canonical for this session".into(),
        ));
    }
    let expected_control = trellis_protocol::derive_live_observe_subject(
        &offer.base_subject,
        &offer.provider.connection_id,
        &offer.session_id,
    )
    .map_err(|error| TrellisClientError::LiveProtocol(error.to_string()))?;
    if expected_control != offer.control_subject {
        return Err(TrellisClientError::LiveProtocol(
            "offer control subject is not canonical for this session".into(),
        ));
    }
    // Authenticate the responding provider; the opening route is canonical and
    // carries no caller-selected deployment.
    let certificate = provider
        .authorize_provider(transport_lease.nats(), &lease, open.api_id, &open.action)
        .await?;
    verify_offer_claims(
        open,
        &offer,
        &certificate.deployment_id,
        &peer,
        consumer,
        consumer_digest,
    )?;
    let negotiated = trellis_protocol::negotiate_max_data_body_bytes(
        open.receive_max_payload_bytes,
        transport_lease.nats().max_payload() as u64,
    )
    .map_err(|error| TrellisClientError::LiveProtocol(error.to_string()))?;
    if offer.limits.window_frames != trellis_protocol::WINDOW_FRAMES
        || offer.limits.window_bytes != trellis_protocol::WINDOW_BYTES
    {
        return Err(TrellisClientError::LiveProtocol(
            "offer window does not match protocol limits".into(),
        ));
    }
    if offer.limits.max_data_body_bytes > negotiated {
        return Err(TrellisClientError::LiveProtocol(
            "offer exceeds the negotiated data body limit".into(),
        ));
    }
    if offer.kind != LiveOfferKind::Offer {
        return Err(TrellisClientError::LiveProtocol(
            "unsupported live offer kind".into(),
        ));
    }
    // Retain the remote observer/provider evidence for the whole session, not
    // just for the opening exchange. Every later frame must still satisfy it.
    let provider_guard = LiveAuthorityGuard::retain(
        provider,
        transport_lease.nats(),
        &context_digest,
        LiveGuardRequirement::PeerProvider {
            expected: peer.clone(),
            action: LiveAction {
                api_id: open.api_id.to_owned(),
                identity: open.action.clone(),
            },
        },
    )
    .await
    .map_err(|lost| {
        TrellisClientError::AuthorizationUnavailable(format!("provider guard: {lost:?}"))
    })?;
    Ok(VerifiedOffer {
        max_data_body_bytes: offer.limits.max_data_body_bytes,
        offer,
        peer,
        provider_key: *lease.session_verifying_key(),
        context_digest,
        deadline,
        provider_guard,
        lease: transport_lease,
    })
}

/// Install one prepared Live observation as an owned public handle.
///
/// The handle owns the caller's prepared state and the exact data
/// subscription; the first poll starts activation and the pump.
///
/// # Errors
///
/// Returns a setup error when the consumer admission bound is reached.
pub(crate) async fn install_live_handle<D>(
    client: &crate::client::TrellisClient,
    prepared: PreparedClientSession,
) -> Result<crate::live::subscription::LiveSubscription<D::Event>, TrellisClientError>
where
    D: crate::generated::LiveDescriptor,
    D::Event: crate::generated::Codec + Send + 'static,
{
    install_prepared_handle(client, prepared, D::DELIVERY, |value| {
        <D::Event as crate::generated::Codec>::decode(value)
            .map(Some)
            .map_err(|error| TrellisClientError::Codec(error.to_string()))
    })
    .await
}

/// Install one prepared Operation watch observation as an owned public handle.
///
/// Data frames are JSON snapshot/event envelopes decoded by `decode`. A `None`
/// result skips the frame (keepalive) after releasing credit.
///
/// # Errors
///
/// Returns a setup error when the consumer admission bound is reached.
pub(crate) async fn install_operation_watch_handle<T, F>(
    client: &crate::client::TrellisClient,
    prepared: PreparedClientSession,
    decode: F,
) -> Result<crate::live::subscription::LiveSubscription<T>, TrellisClientError>
where
    T: Send + 'static,
    F: Fn(serde_json::Value) -> Result<Option<T>, TrellisClientError> + Send + 'static,
{
    install_prepared_handle(client, prepared, LiveDelivery::Ordered, decode).await
}

async fn install_prepared_handle<T, F>(
    client: &crate::client::TrellisClient,
    prepared: PreparedClientSession,
    delivery: LiveDelivery,
    decode: F,
) -> Result<crate::live::subscription::LiveSubscription<T>, TrellisClientError>
where
    T: Send + 'static,
    F: Fn(serde_json::Value) -> Result<Option<T>, TrellisClientError> + Send + 'static,
{
    let PreparedClientSession {
        verified: prepared,
        ingress,
        refusal,
        permit,
    } = prepared;
    if tokio::time::Instant::now() >= prepared.deadline {
        return Err(TrellisClientError::Timeout);
    }
    // The observation pins the generation the opening exchange already acquired;
    // its control and data pump use that exact physical attachment, so a loss of
    // any other generation never affects this session.
    let nats = prepared.lease.nats().clone();
    let core = Arc::new(ConsumerCore::new(
        prepared.offer.session_id.clone(),
        prepared.offer.session_kind,
        delivery,
    ));
    core.set_phase(ConsumerPhase::Prepared);
    let provider_guard = std::sync::Arc::new(prepared.provider_guard);
    // One shared slot owns the consumer's provider-context guard: the running
    // session keeps it, and the subscription clears it on the terminal outcome so
    // a retained closed handle cannot pin provider evidence.
    let provider_guard_slot: crate::live::subscription::ProviderGuardSlot = std::sync::Arc::new(
        std::sync::Mutex::new(Some(std::sync::Arc::clone(&provider_guard))),
    );
    let control = Arc::new(ConsumerControl {
        nats: nats.clone(),
        auth: client.auth_handle(),
        owner: client.authorization_owner().clone(),
        action: provider_guard
            .action()
            .ok_or_else(|| TrellisClientError::LiveProtocol("provider action missing".into()))?
            .clone(),
        inbox_prefix: client.inbox_prefix().to_owned(),
        session_id: prepared.offer.session_id.clone(),
        control_subject: prepared.offer.control_subject.clone(),
        provider_key: prepared.provider_key,
        pinned_identity: prepared.peer.clone(),
        provider_guard: std::sync::Arc::clone(&provider_guard_slot),
        close_started: std::sync::atomic::AtomicBool::new(false),
        last_control_seq: std::sync::atomic::AtomicU64::new(0),
    });
    let cancellation = LiveCancellation::new();
    // The pump owns an independent lease for its whole task lifetime, and the
    // handle's close-work slot holds the other owner. An explicit close or drop
    // atomically takes the slot into the exchange that owns it; the pump's
    // terminal cleanup clears only a leftover slot, so it can never steal an
    // in-flight exchange's lease.
    let pump_lease = prepared.lease.clone();
    let close_slot = Arc::new(std::sync::Mutex::new(Some(prepared.lease)));
    let pump = ConsumerPump::new(
        core.clone(),
        control.clone(),
        cancellation.clone(),
        prepared.max_data_body_bytes,
        prepared.deadline,
        provider_guard.clone(),
        permit,
    );
    let drain = pump.spawn(
        ingress,
        refusal,
        prepared.offer.data_subject.clone(),
        pump_lease,
        close_slot.clone(),
        decode,
    );
    Ok(crate::live::subscription::LiveSubscription::new(
        core,
        drain,
        control,
        cancellation,
        provider_guard_slot,
        close_slot,
    ))
}

/// Reject an offer whose route or session kind does not match the open.
/// Verify every advertised claim in a parsed, proof-verified live offer against
/// the authenticated provider certificate and the opener's pinned local
/// identity. This is the production decision; its tests call the same function.
pub(crate) fn verify_offer_claims(
    open: &ClientOpen<'_>,
    offer: &LiveOffer,
    certified_provider_deployment_id: &str,
    peer: &PinnedPeerIdentity,
    consumer: &PinnedPeerIdentity,
    consumer_digest: &str,
) -> Result<(), TrellisClientError> {
    verify_offer_identity(open, offer)?;
    // The certificate independently proves that the responding deployment
    // implements this action; the offered deployment is only a checked claim.
    if certified_provider_deployment_id != offer.provider.deployment_id {
        return Err(TrellisClientError::LiveProtocol(
            "offer provider deployment does not match its certificate".into(),
        ));
    }
    // Every advertised provider field must match the verified signed context; a
    // valid signature does not authorize silently changing them later.
    if peer.connection_id != offer.provider.connection_id
        || peer.principal_id != offer.provider.principal_id
        || peer.participant_id() != offer.provider.participant_id
        || peer.deployment_id().unwrap_or("") != offer.provider.deployment_id
        || peer.instance_id().unwrap_or("") != offer.provider.instance_id
    {
        return Err(TrellisClientError::LiveProtocol(
            "offer provider tuple does not match its verified context".into(),
        ));
    }
    // The offered consumer tuple must be this opener's actual current local
    // identity, resolved before the offer was accepted.
    if consumer_digest.is_empty()
        || consumer.connection_id != offer.consumer.connection_id
        || consumer.principal_id != offer.consumer.principal_id
        || consumer.binding != offer.consumer.binding
        || trellis_protocol::encode_subject_token(&consumer.session_key)
            != offer.consumer.session_key
    {
        return Err(TrellisClientError::LiveProtocol(
            "offer consumer does not match the opening caller".into(),
        ));
    }
    Ok(())
}

fn verify_offer_identity(
    open: &ClientOpen<'_>,
    offer: &LiveOffer,
) -> Result<(), TrellisClientError> {
    if offer.base_subject != open.base_subject {
        return Err(TrellisClientError::LiveProtocol(
            "offer base subject does not match the opening route".into(),
        ));
    }
    if offer.session_kind != open.kind {
        return Err(TrellisClientError::LiveProtocol(
            "offer session kind does not match the opening kind".into(),
        ));
    }
    Ok(())
}

/// Build one `open-error`-shaped setup failure from a raw body.
#[must_use]
pub(crate) fn open_error_from_body(body: &[u8]) -> Option<String> {
    let value: serde_json::Value = serde_json::from_slice(body).ok()?;
    value
        .get("code")
        .and_then(|code| code.as_str())
        .map(str::to_owned)
}

/// Return the opening reservation budget.
#[must_use]
pub(crate) fn reservation_budget() -> Duration {
    Duration::from_millis(OPEN_RESERVATION_MS)
}

/// Sleep until an optional deadline; wait forever when none is scheduled.
async fn wait_until(deadline: Option<tokio::time::Instant>) {
    match deadline {
        // A threshold crossing is already due. Sleeping would round it
        // up to a timer tick, even with a full receive queue.
        Some(deadline) if deadline <= tokio::time::Instant::now() => {}
        Some(deadline) => tokio::time::sleep_until(deadline).await,
        None => std::future::pending().await,
    }
}

/// Convert a retained guard's wall-clock expiry into a monotonic wake.
///
/// Signed authorization validity uses the existing wall-clock policy; only the
/// local wake is monotonic.
fn guard_deadline(guard: &LiveAuthorityGuard) -> tokio::time::Instant {
    let expires_at = guard.expires_at_seconds();
    let now = crate::client::now_iat_seconds() as i64;
    let remaining = expires_at.saturating_sub(now).max(0) as u64;
    tokio::time::Instant::now() + Duration::from_secs(remaining)
}

/// Releases the consumer session when the pump task actually exits.
struct PumpCleanup<T>(Arc<ConsumerCore<T>>, super::subscription::ProviderGuardSlot);

impl<T> Drop for PumpCleanup<T> {
    fn drop(&mut self) {
        if self.0.committed_end().is_some_and(|end| end.is_complete()) {
            if let Ok(mut slot) = self.1.lock() {
                slot.take();
            }
        }
        self.0.cleanup_finished();
    }
}

/// One live data pump over a verified prepared session.
pub(crate) struct ConsumerPump<T> {
    core: Arc<ConsumerCore<T>>,
    control: Arc<ConsumerControl>,
    cancellation: LiveCancellation,
    max_data_body_bytes: u64,
    /// Absolute opening/reservation deadline; activation must beat it.
    deadline: tokio::time::Instant,
    /// Retained provider authority, checked on admission and on change events.
    guard: Arc<LiveAuthorityGuard>,
    /// Consumer admission retained until this pump settles.
    permit: Option<super::manager::ConsumerPermit>,
}

/// Holds the pump's own generation lease and, on task exit, clears only a
/// leftover handle close-work slot. If an exchange already took the slot it
/// owns its own lease, so this never steals that ownership.
struct PumpLease {
    slot: Arc<std::sync::Mutex<Option<TransportLease>>>,
    _lease: TransportLease,
}

impl Drop for PumpLease {
    fn drop(&mut self) {
        if let Ok(mut slot) = self.slot.lock() {
            slot.take();
        }
    }
}

impl<T> ConsumerPump<T> {
    /// Create one pump for a prepared session.
    #[must_use]
    pub(crate) fn new(
        core: Arc<ConsumerCore<T>>,
        control: Arc<ConsumerControl>,
        cancellation: LiveCancellation,
        max_data_body_bytes: u64,
        deadline: tokio::time::Instant,
        guard: Arc<LiveAuthorityGuard>,
        permit: super::manager::ConsumerPermit,
    ) -> Self {
        Self {
            core,
            control,
            cancellation,
            max_data_body_bytes,
            deadline,
            guard,
            permit: Some(permit),
        }
    }

    /// Run activation then the data/control loop until a terminal outcome.
    ///
    /// The consumer becomes ACTIVE only after a matching pulse acknowledgement
    /// verifies; ordinary data or a stale challenge never renews liveness. The
    /// monotonic deadline owner supplies peer, credit and draining deadlines.
    ///
    /// # Errors
    ///
    /// Never returns an error: every failure commits one terminal outcome on
    /// the consumer core so the application sees exactly one diagnosis.
    fn spawn<F>(
        self,
        mut ingress: OpeningSubscription,
        mut refusal: crate::client::SubscriptionRefusal,
        data_subject: String,
        lease: TransportLease,
        close_slot: Arc<std::sync::Mutex<Option<TransportLease>>>,
        decode: F,
    ) -> tokio::task::JoinHandle<()>
    where
        T: Send + 'static,
        F: Fn(serde_json::Value) -> Result<Option<T>, TrellisClientError> + Send + 'static,
    {
        tokio::spawn(async move {
            // The pump releases its independent lease and any leftover handle
            // slot when this task ends, so a naturally terminal session frees
            // the generation even while the application retains the handle.
            let _pump_lease = PumpLease {
                slot: close_slot,
                _lease: lease,
            };
            // Actual local cleanup completion is this task's exit, including
            // every early return and the aborted-by-Drop path.
            let _cleanup = PumpCleanup(
                Arc::clone(&self.core),
                Arc::clone(&self.control.provider_guard),
            );
            let mut guard_changes = self.guard.subscribe_changes();
            // A prepared handle keeps an active deadline and admission even
            // when the application never iterates it: the reservation starts
            // before the opening exchange and does not restart here.
            let started = ingress
                .buffer_until(async {
                    tokio::select! {
                        biased;
                        _ = self.cancellation.cancelled() => false,
                        () = refusal.refused() => {
                            self.core.commit_end(consumer_failure(
                                LiveErrorCode::Disconnected,
                                "live data subscription failed: the broker refused it",
                            ));
                            false
                        }
                        _ = tokio::time::sleep_until(self.deadline) => {
                            self.core.commit_end(consumer_failure(
                                LiveErrorCode::SetupTimeout,
                                "live prepared session expired before activation",
                            ));
                            false
                        }
                        _ = self.core.start.notified() => true,
                    }
                })
                .await;
            if !started {
                self.core.wake();
                return;
            }
            let session_id = self.core.session_id.clone();
            let mut deadlines = LiveDeadlines::prepared_until(self.deadline);
            self.core.set_phase(ConsumerPhase::Activating);
            if let Err(lost) = self.guard.reconcile().await {
                self.core.commit_end(authority_failure(&lost));
                return;
            }
            let reservation_deadline = self.deadline;
            let subscription = futures_util::stream::iter(ingress.pending)
                .chain(ingress.subscription)
                .filter(move |message| {
                    std::future::ready(message.subject.as_str() == data_subject)
                });

            // Independent sessions already give a busy executor work. For a
            // lightly loaded connection, overlap at most four small proofs.
            // Buffered preserves order, including controls. Dropping the pump
            // aborts outstanding tasks. Neither path admits data speculatively.
            let workers = tokio::runtime::Handle::current().metrics().num_workers();
            let parallel = self
                .permit
                .as_ref()
                .is_some_and(|p| p.can_parallelize(workers));
            let control = Arc::clone(&self.control);
            let limit = self.max_data_body_bytes;
            let subscription = if parallel {
                futures_util::future::Either::Left(
                    subscription
                        .map(move |message| {
                            if message.payload.len() > 4096
                                || !matches!(message.payload.first(), Some(b'D' | b'G'))
                            {
                                return futures_util::future::Either::Left(
                                    futures_util::future::ready(Ok((message, None))),
                                );
                            }
                            let control = Arc::clone(&control);
                            let check = tokio::spawn(async move {
                                let frame = authenticate_frame(&control, &message, limit);
                                (message, Some(frame))
                            });
                            futures_util::future::Either::Right(
                                tokio_util::task::AbortOnDropHandle::new(check),
                            )
                        })
                        .buffered(4),
                )
            } else {
                futures_util::future::Either::Right(subscription.map(|message| Ok((message, None))))
            };
            let subscription = subscription.peekable();
            tokio::pin!(subscription);
            // Losing a select to DATA leaves these waits registered. The
            // subscription, cancellation token and timer live for the pump.
            let refused = refusal.refused();
            let cancelled = self.cancellation.cancelled();
            let timer = tokio::time::sleep_until(reservation_deadline);
            tokio::pin!(refused, cancelled, timer);
            let mut last_received: u64 = 0;
            let mut last_credit_sent: u64 = 0;
            let mut last_large_frame = 0;
            let mut waiting_challenge: Option<String> = None;
            // The provider re-sends an unanswered challenge unchanged, so one
            // can arrive again after this pump answered it. Every control
            // sequence must reach the provider in order, and it consumes a
            // sequence only for a control it accepts, so a copy is answered
            // with the same logical pulse, never a new one: a second pulse for
            // the challenge would be refused without consuming its sequence
            // and leave every later control a gap. The flag records whether
            // the provider acknowledged this pulse.
            let mut answered: Option<(LiveControl, bool)> = None;
            let mut activation = None;
            loop {
                if self.core.committed_end().is_some() {
                    return;
                }
                if matches!(self.core.phase(), ConsumerPhase::Draining) {
                    // The data subscription and peer pulse work are stopped;
                    // only the bounded local drain and its stall deadline
                    // remain. Local handoff progress re-arms that clock.
                    let ended = self.core.end_notify.notified();
                    if self.core.is_closed() || self.core.drain_complete().is_some() {
                        return;
                    }
                    let next = deadlines.next_due();
                    tokio::select! {
                        biased;
                        _ = &mut cancelled => {
                            self.core.discard_queue();
                            self.core.commit_end(LiveEnd::new(LiveEndReason::Cancelled, None));
                            return;
                        }
                        _ = ended => return,
                        _ = self.core.credit_notify.notified() => {
                            let consumed = self.core.consumed_seq();
                            if consumed > last_credit_sent {
                                deadlines.note_stall_reset(tokio::time::Instant::now());
                                last_credit_sent = consumed;
                            }
                        }
                        _ = wait_until(next) => {
                            let now = tokio::time::Instant::now();
                            if deadlines.evaluate(now) == Some(DeadlineAction::ConsumerStalled) {
                                self.core.discard_queue();
                                self.core.commit_end(consumer_failure(
                                    LiveErrorCode::ConsumerSlow,
                                    "live draining queue was not consumed",
                                ));
                                return;
                            }
                        }
                    }
                    continue;
                }
                if let Some(challenge_id) = waiting_challenge.take() {
                    if activation.is_some() {
                        // The outstanding pulse already answers this retry.
                        continue;
                    }
                    if let Err(lost) = self.guard.reconcile().await {
                        self.core.discard_queue();
                        self.core.commit_end(authority_failure(&lost));
                        return;
                    }
                    let pulse = match &answered {
                        Some((LiveControl::Pulse(pulse), true))
                            if pulse.challenge_id == challenge_id =>
                        {
                            continue;
                        }
                        Some((pulse @ LiveControl::Pulse(previous), false))
                            if previous.challenge_id == challenge_id =>
                        {
                            pulse.clone()
                        }
                        _ => pulse_control(
                            &session_id,
                            self.control.next_control_seq(),
                            &challenge_id,
                            self.core.received_seq(),
                            self.core.consumed_seq(),
                        ),
                    };
                    let control_seq = pulse.control_seq().get();
                    answered = Some((pulse.clone(), false));
                    if matches!(self.core.phase(), ConsumerPhase::Activating) {
                        let control = Arc::clone(&self.control);
                        activation = Some(Box::pin(async move {
                            control.send_control(&pulse, control_seq).await
                        }));
                        continue;
                    }
                    let ack = tokio::select! {
                        _ = &mut cancelled => {
                            self.core.discard_queue();
                            self.core.commit_end(LiveEnd::new(
                                LiveEndReason::Cancelled,
                                None,
                            ));
                            return;
                        }
                        result = self.control.send_control(&pulse, control_seq) =>
                            result,
                    };
                    if ack.is_ok_and(|ack| ack.state == trellis_protocol::LiveSessionState::Active)
                    {
                        answered = Some((pulse, true));
                        deadlines.fresh_round_trip(tokio::time::Instant::now(), false);
                    }
                    continue;
                }
                // A sampling window can fill before the regular threshold.
                // A waiting latest snapshot needs prompt credit. Keep best
                // effort batched even when full: refilling on every handoff
                // keeps a slow reader permanently one full window behind.
                let consumed = self.core.consumed_seq();
                let unreported = consumed - last_credit_sent;
                // Both ends know the whole window, so half of it in readings or
                // bytes is enough. Never advance credit past the application.
                if (unreported >= ACK_FRAME_THRESHOLD
                    || self.core.byte_credit_due()
                    || last_large_frame > last_credit_sent
                    || self.core.sample_window.is_some_and(|window| {
                        consumed - last_credit_sent >= window.div_ceil(2)
                            || (self.core.coalesce
                                && self.core.received_seq() - last_credit_sent >= window)
                    }))
                    && consumed > last_credit_sent
                {
                    deadlines.prompt_credit(tokio::time::Instant::now());
                }
                let expiry = guard_deadline(&self.guard);
                let next = deadlines.next_due().map_or(expiry, |due| due.min(expiry));
                if next != timer.deadline() {
                    timer.as_mut().reset(next);
                }
                let activating = activation.is_some();
                tokio::select! {
                    // Bound control work ahead of an always-ready DATA stream.
                    biased;
                    _ = &mut cancelled => {
                        self.core.discard_queue();
                        self.core.commit_end(LiveEnd::new(LiveEndReason::Cancelled, None));
                        return;
                    }
                    _ = self.core.credit_notify.notified() => {
                        let consumed = self.core.consumed_seq();
                        if consumed > last_credit_sent {
                            // Arm the maximum delay. The loop checks the
                            // cumulative threshold against ready DATA.
                            deadlines.note_consumption(tokio::time::Instant::now(), 0);
                        }
                    }
                    _ = guard_changes.recv() => {
                        if let Err(lost) = self.guard.reconcile().await {
                            self.core.discard_queue();
                            self.core.commit_end(authority_failure(&lost));
                            return;
                        }
                    }
                    _ = async {
                        // Threshold credit is already due. Do not round it up
                        // to the runtime's next timer tick.
                        if next > tokio::time::Instant::now() {
                            timer.as_mut().await;
                        }
                    } => {
                        let now = tokio::time::Instant::now();
                        if let Err(lost) = self.guard.reconcile().await {
                            self.core.discard_queue();
                            self.core.commit_end(authority_failure(&lost));
                            return;
                        }
                        match deadlines.evaluate(now) {
                            Some(DeadlineAction::ReservationExpired) => {
                                self.core.commit_end(consumer_failure(
                                    LiveErrorCode::SetupTimeout,
                                    "live activation did not complete within the reservation",
                                ));
                                return;
                            }
                            Some(DeadlineAction::PeerInactive) => {
                                self.core.commit_end(consumer_failure(
                                    LiveErrorCode::PeerLost,
                                    "live provider silent past the inactivity bound",
                                ));
                                return;
                            }
                            Some(DeadlineAction::CreditDue) => {
                                deadlines.credit_sent();
                                let consumed = self.core.consumed_seq();
                                if consumed <= last_credit_sent {
                                    continue;
                                }
                                let received = self.core.received_seq();
                                if self.control.send_credit(received, consumed).await.is_err() {
                                    deadlines.note_consumption(now, 0);
                                    continue;
                                }
                                tracing::trace!(
                                    target: "trellis::live::flow",
                                    consumed, received, "credit_published"
                                );
                                last_credit_sent = consumed;
                                if self.core.mark_credit_sent(consumed) != 0 {
                                    deadlines.note_consumption(now, 0);
                                }
                                tokio::task::yield_now().await;
                            }
                            _ => {}
                        }
                    }
                    () = &mut refused => {
                        self.core.commit_end(consumer_failure(
                            LiveErrorCode::Disconnected,
                            "live data subscription failed: the broker refused it",
                        ));
                        return;
                    }
                    ack = async {
                        match &mut activation {
                            Some(pulse) => pulse.await,
                            None => std::future::pending().await,
                        }
                    } => {
                        activation = None;
                        let now = tokio::time::Instant::now();
                        // Loss of the pulse or its reply is ambiguous. Retry
                        // the same logical control with a fresh request proof.
                        if now < reservation_deadline
                            && matches!(ack, Err(TrellisClientError::Timeout))
                        {
                            if let Some((LiveControl::Pulse(pulse), false)) = &answered {
                                waiting_challenge = Some(pulse.challenge_id.clone());
                                continue;
                            }
                        }
                        if now >= reservation_deadline
                            || !ack.is_ok_and(|ack| {
                                ack.state == trellis_protocol::LiveSessionState::Active
                            })
                        {
                            self.core.commit_end(consumer_failure(
                                LiveErrorCode::SetupTimeout, "live activation was not confirmed",
                            ));
                            return;
                        }
                        if let Some((_, acknowledged)) = &mut answered {
                            *acknowledged = true;
                        }
                        deadlines.commit_active(now, false);
                        self.core.set_phase(ConsumerPhase::Active);
                    }
                    message = async {
                        // A signed END can interrupt the pulse wait. Leave DATA
                        // in order until the matching active ack is verified.
                        if activating {
                            if let Some(Ok((msg, _))) = subscription.as_mut().peek().await {
                                if msg.payload.first() != Some(&b'{') {
                                    std::future::pending::<()>().await;
                                }
                            }
                        }
                        subscription.next().await
                    } => {
                        // Frames already received are read before the end.
                        let Some(message) = message else {
                            self.core.commit_end(consumer_failure(
                                LiveErrorCode::Disconnected,
                                "live data subscription failed: it ended",
                            ));
                            return;
                        };
                        tracing::trace!(
                            target: "trellis::live::flow",
                            expected = last_received.saturating_add(1), "frame_received"
                        );
                        let Ok((message, checked)) = message else {
                            self.core.commit_end(consumer_failure(
                                LiveErrorCode::ProtocolError, "live verification task stopped",
                            ));
                            return;
                        };
                        // Incoming-frame admission performs a local current-state
                        // check before any frame influences state.
                        if let Err(lost) = self.guard.reconcile().await {
                            self.core.discard_queue();
                            self.core.commit_end(authority_failure(&lost));
                            return;
                        }
                        // Frames must authenticate against the pinned provider
                        // before they influence state; garbage is discarded.
                        let (frame, context) = match checked.unwrap_or_else(|| {
                            authenticate_frame(&self.control, &message, limit)
                        }) {
                            Ok(frame) => frame,
                            Err(reason) => {
                                if let Ok(telemetry) = self.core.telemetry.lock() {
                                    telemetry.rejection(reason);
                                }
                                continue;
                            }
                        };
                        if let VerifiedFrame::Data(data) = &frame {
                            // A replay must not replace coverage or release credit.
                            if data.first <= last_received
                                || (data.values.len() > 1 && !self.core.allow_groups)
                            {
                                continue;
                            }
                        }
                        // Replace coverage only in receive order, after proof verification.
                        if self.guard.context_digest() != context {
                            let Ok(candidate) = self.guard.prepare_replacement(&context).await
                            else {
                                continue;
                            };
                            if self.guard.commit_replacement(candidate).is_err() {
                                continue;
                            }
                        }
                        if let Ok(telemetry) = self.core.telemetry.lock() {
                            telemetry.frame(
                                if matches!(frame, VerifiedFrame::Data(_)) {
                                    super::telemetry::LiveFrameClass::Data
                                } else {
                                    super::telemetry::LiveFrameClass::Control
                                },
                                super::telemetry::LiveDirection::Receive,
                            );
                        }
                        match frame {
                            VerifiedFrame::Data(data) => {
                                let seq = data.first;
                                if seq != last_received + 1 {
                                    self.core.commit_end(consumer_failure(
                                        LiveErrorCode::DeliveryGap,
                                        "live delivery sequence gap",
                                    ));
                                    return;
                                }
                                // Validate every member before exposing any of this proof.
                                let decoded = data.values.into_iter()
                                    .map(&decode)
                                    .collect::<Result<Vec<_>, _>>();
                                let decoded = match decoded {
                                    Ok(decoded) => decoded,
                                    Err(error) => {
                                        self.core.commit_end(consumer_failure(
                                            LiveErrorCode::ProtocolError,
                                            error.to_string(),
                                        ));
                                        return;
                                    }
                                };
                                last_received += decoded.len() as u64;
                                // A large publication leaves little room for the next.
                                if data.charge * 16 > trellis_protocol::WINDOW_BYTES {
                                    last_large_frame = last_received;
                                }
                                // Filtered keepalives keep their slots in order.
                                if !self.core.admit_group(decoded.into_iter(), data.charge) {
                                    self.core.commit_end(consumer_failure(
                                        LiveErrorCode::ConsumerSlow,
                                        "bounded live ingress exceeded",
                                    ));
                                    return;
                                }
                                tracing::trace!(
                                    target: "trellis::live::flow",
                                    seq = last_received, "data_admitted"
                                );
                                // On a shared runtime a ready queue can monopolize the
                                // thread. Let the application actually consume a prefix
                                // before we fill the entire window.
                                if (seq - 1) / 8 != last_received / 8
                                    && last_received - self.core.consumed_seq() >= 8
                                {
                                    tokio::task::yield_now().await;
                                }
                            }
                            VerifiedFrame::Challenge(challenge) => {
                                if challenge.last_sent_seq.get() > self.core.received_seq() {
                                    self.core.commit_end(consumer_failure(
                                        LiveErrorCode::DeliveryGap,
                                        "live challenge referred to unreceived data",
                                    ));
                                    return;
                                }
                                // A provider retries the same challenge until answered.
                                waiting_challenge = Some(challenge.challenge_id);
                            }
                            VerifiedFrame::End(end) => {
                                if end.final_seq.get() != self.core.received_seq() {
                                    self.core.commit_end(consumer_failure(
                                        LiveErrorCode::DeliveryGap,
                                        "live end did not follow the complete sequence",
                                    ));
                                    return;
                                }
                                // Snapshot the transport cursors before the reader drains.
                                let control_seq = self.control.next_control_seq();
                                let ack = end_ack_control(
                                    &session_id,
                                    control_seq,
                                    end.final_seq.get(),
                                    self.core.received_seq(),
                                    self.core.consumed_seq(),
                                );
                                let end = match &end.terminal.error {
                                    Some(error) => LiveEnd::new(
                                        end.terminal.reason,
                                        Some(std::sync::Arc::new(
                                            super::types::LiveStreamError::new(
                                                error.code,
                                                error.message.clone(),
                                            ),
                                        )),
                                    ),
                                    None => LiveEnd::new(end.terminal.reason, None),
                                };
                                if !end.is_complete() {
                                    self.core.commit_end(end);
                                    let _ = self.control.send_control(&ack, control_seq).await;
                                    return;
                                }
                                // The verified END and the local queue decide completion.
                                // Keep the pump's permit and generation until cleanup settles.
                                self.core.set_phase(ConsumerPhase::Draining);
                                self.core.set_pending_end(end.clone());
                                last_credit_sent = self.core.consumed_seq();
                                deadlines.begin_draining();
                                deadlines.data_admitted(tokio::time::Instant::now());
                                let _ = self.core.drain_complete();
                                let response = tokio::time::timeout(
                                    super::subscription::close_exchange(),
                                    self.control.send_control(&ack, control_seq),
                                ).await;
                                use trellis_protocol::{CleanupStatus, LiveSessionState};
                                let (remote, cleanup) = match response {
                                    Ok(Ok(reply)) if reply.state == LiveSessionState::Closed => {
                                        let cleanup = match reply.cleanup {
                                            Some(CleanupStatus::Complete) => {
                                                CloseCleanupState::Complete
                                            }
                                            Some(CleanupStatus::Incomplete) => {
                                                CloseCleanupState::Incomplete
                                            }
                                            None => CloseCleanupState::Unknown,
                                        };
                                        (CloseRemoteState::Confirmed, cleanup)
                                    }
                                    _ => (
                                        CloseRemoteState::Unconfirmed,
                                        CloseCleanupState::Unknown,
                                    ),
                                };
                                let receipt = LiveCloseReceipt::new(end, remote, cleanup);
                                let _ = self.core.end_receipt.set(receipt);
                            }
                        }
                    }
                }
            }
        })
    }
}

// Keep verified DATA in its native compact representation. Its signed
// subject already binds the session, so the pump needs only the sequence
// and owned value. Control frames retain their validated wire fields.
enum VerifiedFrame {
    Data(super::compact::Data),
    Challenge(trellis_protocol::LiveChallengeFrame),
    End(trellis_protocol::LiveEndFrame),
}

fn authenticate_frame(
    control: &ConsumerControl,
    message: &async_nats::Message,
    limit: u64,
) -> Result<(VerifiedFrame, String), super::telemetry::LiveRejection> {
    use super::telemetry::LiveRejection::{InvalidProtocol, InvalidSignature};
    if matches!(message.payload.first(), Some(b'D' | b'G')) {
        use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
        let bytes = &message.payload;
        if bytes.len() <= super::DATA_PREFIX_BYTES + super::DATA_TRAILER_BYTES
            || bytes.len() as u64 > limit
            || message.headers.is_some()
        {
            return Err(InvalidProtocol);
        }
        let (signed, trailer) = bytes.split_at(bytes.len() - super::DATA_TRAILER_BYTES);
        let context: &[u8; 32] = trailer[..32].try_into().map_err(|_| InvalidSignature)?;
        // Subscription and proof bind the exact session-specific delivery subject.
        let digest = trellis_protocol::live::live_server_proof_digest_bytes(
            context,
            &message.subject,
            signed,
        )
        .map_err(|_| InvalidSignature)?;
        let signature =
            ed25519_dalek::Signature::from_slice(&trailer[32..]).map_err(|_| InvalidSignature)?;
        control
            .provider_key
            .verify_strict(&digest, &signature)
            .map_err(|_| InvalidSignature)?;
        return Ok((
            VerifiedFrame::Data(super::compact::decode_data(signed, limit).ok_or(InvalidProtocol)?),
            URL_SAFE_NO_PAD.encode(context),
        ));
    }
    // Only CHALLENGE and END use the JSON envelope and NATS proof headers.
    let frame =
        trellis_protocol::parse_live_frame(&message.payload, 0).map_err(|_| InvalidProtocol)?;
    let Some(headers) = message.headers.as_ref() else {
        return Err(InvalidSignature);
    };
    let (Some(context_digest), Some(session_key), Some(proof)) = (
        headers.get(super::CONTEXT_HEADER),
        headers.get(super::SESSION_HEADER),
        headers.get(super::PROOF_HEADER),
    ) else {
        return Err(InvalidSignature);
    };
    if session_key.as_str() != control.pinned_identity.session_key {
        return Err(InvalidSignature);
    }
    // The session id binds every frame to this observation.
    if frame.session_id() != control.session_id {
        return Err(InvalidSignature);
    }
    let Ok(proof) = trellis_protocol::LiveServerProof::parse(proof.as_str()) else {
        return Err(InvalidSignature);
    };
    // The exact provider context is resolved and verified asynchronously by
    // the pump before it inspects frame state; this synchronous pre-check only
    // rejects frames that cannot be authentic at all.
    trellis_protocol::verify_live_server_proof(
        &proof,
        context_digest.as_str(),
        &message.subject,
        &message.payload,
        &control.provider_key,
    )
    .map_err(|_| InvalidSignature)?;
    let control_frame = match frame {
        LiveFrame::Challenge(challenge) => VerifiedFrame::Challenge(challenge),
        LiveFrame::End(end) => VerifiedFrame::End(end),
        LiveFrame::Data(_) => return Err(InvalidProtocol),
    };
    Ok((control_frame, context_digest.as_str().to_owned()))
}

/// One counter for every Live reply inbox under the client's prefix, openings
/// and controls alike, so no control reply can reach a later opening.
pub(crate) static LIVE_INBOX_COUNTER: AtomicU64 = AtomicU64::new(1);

#[cfg(test)]
mod tests {
    use super::{verify_offer_claims, verify_offer_identity, ClientOpen};
    use bytes::Bytes;
    use trellis_protocol::{
        LiveOffer, LiveOfferConsumer, LiveOfferKind, LiveOfferLimits, LiveOfferProvider,
        LiveSessionKind, HEARTBEAT_INTERVAL_MS, OPEN_RESERVATION_MS, PEER_INACTIVITY_MS,
        WINDOW_BYTES, WINDOW_FRAMES,
    };

    fn offer(kind: LiveSessionKind, base_subject: &str) -> LiveOffer {
        LiveOffer {
            format: trellis_protocol::LIVE_VERSION.into(),
            kind: LiveOfferKind::Offer,
            session_kind: kind,
            open_id: "open".into(),
            request_id: "req".into(),
            session_id: "session".into(),
            base_subject: base_subject.into(),
            data_subject: "live.v1.data.A.B.C".into(),
            control_subject: format!("{base_subject}.observe.A.C"),
            provider: LiveOfferProvider {
                connection_id: "P".into(),
                session_key: "K".into(),
                principal_id: "pr".into(),
                participant_id: "pa".into(),
                deployment_id: "dep".into(),
                instance_id: "inst".into(),
            },
            consumer: LiveOfferConsumer {
                connection_id: "C".into(),
                session_key: "KC".into(),
                principal_id: "pru".into(),
                binding: trellis_protocol::SessionBinding::Browser {
                    client_id: "app".into(),
                    origin: "https://app.example".into(),
                },
            },
            limits: LiveOfferLimits {
                max_data_body_bytes: 1_044_480,
                window_frames: WINDOW_FRAMES,
                window_bytes: WINDOW_BYTES,
                reservation_ms: OPEN_RESERVATION_MS,
                heartbeat_interval_ms: HEARTBEAT_INTERVAL_MS,
                peer_inactivity_ms: PEER_INACTIVITY_MS,
                consumer_stall_ms: trellis_protocol::CONSUMER_STALL_MS,
            },
        }
    }

    fn open<'a>(
        kind: LiveSessionKind,
        base_subject: &'a str,
        publish_subject: &'a str,
    ) -> ClientOpen<'a> {
        ClientOpen {
            kind,
            api_id: "api@v1",
            base_subject,
            publish_subject,
            body: Bytes::new(),
            open_id: "open".into(),
            receive_max_payload_bytes: 1024,
            action: trellis_protocol::CatalogActionIdentity {
                kind: trellis_protocol::ApiSurfaceKind::Live,
                name: "Watch".into(),
                direction: trellis_protocol::PermissionAction::Subscribe,
            },
        }
    }

    #[test]
    fn live_open_publishes_on_the_same_base_subject() {
        let base = "live.v1.route.YXBpQHYx.Watch";
        let open = open(LiveSessionKind::Standalone, base, base);
        verify_offer_identity(&open, &offer(LiveSessionKind::Standalone, base))
            .expect("live offer");
    }

    #[test]
    fn operation_watch_offer_binds_the_operation_route_not_control() {
        let base = "operation.v1.YXBpQHYx.ZGVw.Refund";
        let publish = "operation.v1.YXBpQHYx.ZGVw.Refund.control";
        let open = open(LiveSessionKind::Operation, base, publish);
        verify_offer_identity(&open, &offer(LiveSessionKind::Operation, base))
            .expect("operation watch offer");
    }

    #[test]
    fn operation_watch_rejects_control_subject_as_offer_base() {
        let base = "operation.v1.YXBpQHYx.ZGVw.Refund";
        let publish = "operation.v1.YXBpQHYx.ZGVw.Refund.control";
        let open = open(LiveSessionKind::Operation, base, publish);
        let error = verify_offer_identity(&open, &offer(LiveSessionKind::Operation, publish))
            .expect_err("control is not the offer base");
        assert!(error.to_string().contains("base subject"));
    }

    #[test]
    fn operation_watch_rejects_live_session_kind() {
        let base = "operation.v1.YXBpQHYx.ZGVw.Refund";
        let open = open(
            LiveSessionKind::Operation,
            base,
            "operation.v1.YXBpQHYx.ZGVw.Refund.control",
        );
        let error = verify_offer_identity(&open, &offer(LiveSessionKind::Standalone, base))
            .expect_err("kind must match");
        assert!(error.to_string().contains("session kind"));
    }

    fn consumer_identity() -> super::PinnedPeerIdentity {
        super::PinnedPeerIdentity {
            connection_id: "C".into(),
            session_key: "consumer".into(),
            principal_id: "pru".into(),
            binding: trellis_protocol::SessionBinding::Browser {
                client_id: "app".into(),
                origin: "https://app.example".into(),
            },
        }
    }

    fn provider_identity() -> super::PinnedPeerIdentity {
        super::PinnedPeerIdentity {
            connection_id: "P".into(),
            session_key: "K".into(),
            principal_id: "pr".into(),
            binding: trellis_protocol::SessionBinding::Service {
                participant_id: "pa".into(),
                deployment_id: "dep".into(),
                instance_id: "inst".into(),
            },
        }
    }

    fn signed_offer(kind: LiveSessionKind, base: &str) -> LiveOffer {
        let mut offer = offer(kind, base);
        offer.consumer.session_key = trellis_protocol::encode_subject_token("consumer");
        offer
    }

    #[test]
    fn offer_deployment_must_match_authenticated_certificate() {
        let base = "live.v1.route.YXBpQHYx.Watch";
        let open = open(LiveSessionKind::Standalone, base, base);
        let error = verify_offer_claims(
            &open,
            &signed_offer(LiveSessionKind::Standalone, base),
            "dep-other",
            &provider_identity(),
            &consumer_identity(),
            "digest",
        )
        .expect_err("certified deployment must match");
        assert!(matches!(
            error,
            crate::client::TrellisClientError::LiveProtocol(_)
        ));
    }

    #[test]
    fn offer_with_a_mutated_provider_tuple_is_rejected() {
        let base = "live.v1.route.YXBpQHYx.Watch";
        let open = open(LiveSessionKind::Standalone, base, base);
        let mut mutated = provider_identity();
        if let trellis_protocol::SessionBinding::Service { instance_id, .. } = &mut mutated.binding
        {
            *instance_id = "inst-mutated".into();
        }
        let error = verify_offer_claims(
            &open,
            &signed_offer(LiveSessionKind::Standalone, base),
            "dep",
            &mutated,
            &consumer_identity(),
            "digest",
        )
        .expect_err("mutated provider tuple must be rejected");
        assert!(error.to_string().contains("verified context"));
    }

    #[test]
    fn offer_with_a_mutated_consumer_tuple_is_rejected() {
        let base = "live.v1.route.YXBpQHYx.Watch";
        let open = open(LiveSessionKind::Standalone, base, base);
        let mut mutated = consumer_identity();
        mutated.principal_id = "other".into();
        let error = verify_offer_claims(
            &open,
            &signed_offer(LiveSessionKind::Standalone, base),
            "dep",
            &provider_identity(),
            &mutated,
            "digest",
        )
        .expect_err("mutated consumer tuple must be rejected");
        assert!(error.to_string().contains("opening caller"));
    }

    #[test]
    fn certified_provider_and_browser_consumer_are_accepted() {
        let base = "live.v1.route.YXBpQHYx.Watch";
        let open = open(LiveSessionKind::Standalone, base, base);
        verify_offer_claims(
            &open,
            &signed_offer(LiveSessionKind::Standalone, base),
            "dep",
            &provider_identity(),
            &consumer_identity(),
            "digest",
        )
        .expect("the certified provider's complete offer is accepted");
    }
}
