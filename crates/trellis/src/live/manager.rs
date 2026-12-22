//! Per-connection live-session ownership and admission.
//!
//! One manager exists per actual authenticated NATS connection owner. Generated
//! facades borrow it; separate connections receive separate managers. The
//! manager owns ephemeral session records, admission permits, owner-control
//! registrations and closed receipts in memory. There is no session database,
//! KV entry or central relay.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock, Weak};

use futures_util::StreamExt;

use trellis_protocol::{
    derive_live_observe_wildcard_subject, LiveEndReason, LiveErrorCode, LiveSessionKind,
    MAX_CONSUMER_SESSIONS, MAX_PROVIDER_SESSIONS, MAX_PROVIDER_SESSIONS_PER_CALLER, MAX_TOMBSTONES,
    TOMBSTONE_MS,
};

use super::authority::{LiveAuthorityGuard, LiveAuthorityLost};
use super::provider_engine::ProviderSessionRecord;
use super::types::{
    CloseCleanupState, CloseRemoteState, LiveCloseReceipt, LiveEnd, LiveStreamError,
};
use crate::client::{SessionAuth, TransportGeneration};

/// One retained closed-session receipt for idempotent control handling.
#[derive(Clone, Debug)]
pub(crate) struct ClosedReceipt {
    pub session_id: String,
    pub owner_token: String,
    pub base_subject: String,
    pub reason: LiveEndReason,
    /// Bounded terminal error code, when the committed end carried one.
    pub error_code: Option<LiveErrorCode>,
    pub cleanup: CloseCleanupState,
    pub final_seq: u64,
    pub end_published: bool,
    pub expires_at_ms: u64,
}

/// The manager's current physical attachment: one exact NATS socket paired with
/// the immutable identity of the transport generation it belongs to. The pair
/// is always read under one lock, so a caller never observes a socket with the
/// wrong generation's identity. Its weak lease source pins only received work,
/// never the registration's lifetime.
#[derive(Clone)]
struct LiveAttachment {
    nats: async_nats::Client,
    generation_id: u64,
    generation: Weak<TransportGeneration>,
}

/// One owner-control registration for an exact route.
pub(crate) struct OwnerControlRegistration {
    pub base_subject: String,
    pub provider_connection_id: String,
    pub wildcard_subject: String,
    /// The receiving generation's immutable identity. Distinct generations get
    /// distinct ids, so the same route can have one live control per receiving
    /// generation; a superseded generation's control is preserved until its
    /// socket closes.
    pub generation_id: u64,
    pub dispatcher: Option<tokio::task::JoinHandle<()>>,
}

/// Admission counters for provider reservations.
struct ProviderAdmission {
    total: usize,
    per_caller: HashMap<String, usize>,
}

impl ProviderAdmission {
    fn new() -> Self {
        Self {
            total: 0,
            per_caller: HashMap::new(),
        }
    }

    fn admit(&mut self, caller_key: &str) -> Result<(), LiveErrorCode> {
        if self.total >= MAX_PROVIDER_SESSIONS {
            return Err(LiveErrorCode::ResourceExhausted);
        }
        let entry = self.per_caller.entry(caller_key.to_owned()).or_insert(0);
        if *entry >= MAX_PROVIDER_SESSIONS_PER_CALLER {
            return Err(LiveErrorCode::ResourceExhausted);
        }
        self.total += 1;
        *entry += 1;
        Ok(())
    }

    fn release(&mut self, caller_key: &str) {
        self.total = self.total.saturating_sub(1);
        if let Some(entry) = self.per_caller.get_mut(caller_key) {
            *entry = entry.saturating_sub(1);
            if *entry == 0 {
                self.per_caller.remove(caller_key);
            }
        }
    }
}

/// Reasons the manager itself is unavailable.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ManagerUnavailable {
    /// The manager has been stopped by connection shutdown.
    Stopped,
    /// The manager is suspended or its current attachment is not connected.
    EpochChanged,
}

impl ManagerUnavailable {
    pub(crate) const fn end_reason(self) -> LiveEndReason {
        match self {
            Self::Stopped => LiveEndReason::LocalShutdown,
            Self::EpochChanged => LiveEndReason::Disconnected,
        }
    }
}

/// One live session manager for an actual authenticated connection owner.
pub struct LiveSessionManager {
    /// The current attachment socket and its generation identity. It follows the
    /// generation manager's current generation (swapped by [`Self::rebind`])
    /// instead of pinning the initial connection, so a superseded baseline does
    /// not strand live observation.
    attachment: std::sync::Mutex<LiveAttachment>,
    auth: Arc<SessionAuth>,
    owner: crate::client::AuthorizationOwner,
    provider_connection_id: String,
    stopped: AtomicBool,
    suspended: AtomicBool,
    generation: AtomicU64,
    provider_admission: Mutex<ProviderAdmission>,
    consumer_sessions: AtomicU64,
    tombstones: Mutex<Vec<ClosedReceipt>>,
    /// Serializes owner-control installation so concurrent opens and rebinds for
    /// one route on one generation coalesce into exactly one subscription. It is
    /// an async lock, so no synchronous guard is held across an await.
    control_install: tokio::sync::Mutex<()>,
    owner_controls: RwLock<Vec<OwnerControlRegistration>>,
    /// Caller-authority guards retained for the receipt window, keyed by
    /// session id, so a closed session's control retry can be authenticated.
    closed_guards: Mutex<HashMap<String, Arc<LiveAuthorityGuard>>>,
    /// Provider sessions owned by this manager, keyed by session id.
    provider_sessions: Mutex<HashMap<String, Arc<ProviderSessionRecord>>>,
}

/// Inputs for one provider control-handling loop.
pub struct OwnerControlLoop {
    /// Exact owner-directed wildcard subscription for this provider connection.
    pub subscription: async_nats::Subscriber,
    /// The manager that owns this provider's reserved sessions.
    pub manager: Arc<LiveSessionManager>,
}

impl LiveSessionManager {
    /// Create one manager for an authenticated connection owner.
    #[must_use]
    pub(crate) fn new(
        nats: async_nats::Client,
        generation_id: u64,
        generation: Weak<TransportGeneration>,
        auth: Arc<SessionAuth>,
        owner: crate::client::AuthorizationOwner,
        provider_connection_id: String,
    ) -> Arc<Self> {
        Arc::new(Self {
            attachment: std::sync::Mutex::new(LiveAttachment {
                nats,
                generation_id,
                generation,
            }),
            auth,
            owner,
            provider_connection_id,
            stopped: AtomicBool::new(false),
            suspended: AtomicBool::new(false),
            generation: AtomicU64::new(1),
            provider_admission: Mutex::new(ProviderAdmission::new()),
            consumer_sessions: AtomicU64::new(0),
            tombstones: Mutex::new(Vec::new()),
            control_install: tokio::sync::Mutex::new(()),
            owner_controls: RwLock::new(Vec::new()),
            closed_guards: Mutex::new(HashMap::new()),
            provider_sessions: Mutex::new(HashMap::new()),
        })
    }

    /// Return the provider's logical runtime connection id.
    #[must_use]
    pub(crate) fn provider_connection_id(&self) -> &str {
        &self.provider_connection_id
    }

    /// Fence old sessions after transport loss; new opens wait for [`Self::resume`].
    pub(crate) fn suspend(&self) {
        self.suspended.store(true, Ordering::Release);
        self.generation.fetch_add(1, Ordering::AcqRel);
        if let Ok(sessions) = self.provider_sessions.lock() {
            for record in sessions.values() {
                record.cancellation.cancel();
            }
        }
    }

    /// Permit new sessions on the current transport attachment.
    pub(crate) fn resume(&self) {
        self.suspended.store(false, Ordering::Release);
    }

    /// Return whether the manager still accepts new opens.
    pub(crate) fn is_available(&self) -> Result<(), ManagerUnavailable> {
        if self.stopped.load(Ordering::Acquire) {
            return Err(ManagerUnavailable::Stopped);
        }
        if self.suspended.load(Ordering::Acquire)
            || self.current_nats().connection_state() != async_nats::connection::State::Connected
        {
            return Err(ManagerUnavailable::EpochChanged);
        }
        Ok(())
    }

    /// Reserve one provider admission permit.
    ///
    /// # Errors
    ///
    /// Returns [`trellis_protocol::LiveErrorCode::ResourceExhausted`] when the
    /// combined or per-caller bound is reached.
    pub(crate) fn admit_provider(
        self: &Arc<Self>,
        consumer_connection_id: &str,
        consumer_session_key: &str,
    ) -> Result<ProviderPermit, LiveErrorCode> {
        let caller_key = format!("{consumer_connection_id}:{consumer_session_key}");
        self.provider_admission
            .lock()
            .map_err(|_| LiveErrorCode::ResourceExhausted)?
            .admit(&caller_key)?;
        Ok(ProviderPermit {
            manager: Arc::downgrade(self),
            caller_key,
        })
    }

    /// Reserve one consumer session permit.
    ///
    /// # Errors
    ///
    /// Returns [`trellis_protocol::LiveErrorCode::ResourceExhausted`] when the
    /// consumer bound is reached.
    pub(crate) fn admit_consumer(self: &Arc<Self>) -> Result<ConsumerPermit, LiveErrorCode> {
        loop {
            let current = self.consumer_sessions.load(Ordering::Acquire);
            if current as usize >= MAX_CONSUMER_SESSIONS {
                return Err(LiveErrorCode::ResourceExhausted);
            }
            if self
                .consumer_sessions
                .compare_exchange(current, current + 1, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                return Ok(ConsumerPermit {
                    manager: Arc::downgrade(self),
                });
            }
        }
    }

    /// Install the nonqueued owner-control subscription for one exact route.
    ///
    /// The subscription carries no queue group so the exact provider that
    /// accepted a session handles its controls; another replica must not
    /// consume them. The control is installed on the manager's current
    /// attachment and deduplicated by that attachment's immutable generation
    /// identity, so a superseded generation's control is never mistaken for the
    /// current one.
    ///
    /// # Errors
    ///
    /// Returns a transport error when the subscription cannot be installed or
    /// flushed.
    pub(crate) async fn register_owner_control(
        self: &Arc<Self>,
        base_subject: &str,
    ) -> Result<(), async_nats::Error> {
        let attachment = self.current_attachment();
        let wildcard =
            derive_live_observe_wildcard_subject(base_subject, &self.provider_connection_id)
                .map_err(|error| {
                    async_nats::Error::from(Box::new(std::io::Error::new(
                        std::io::ErrorKind::InvalidInput,
                        error.to_string(),
                    ))
                        as Box<dyn std::error::Error + Send + Sync>)
                })?;
        self.ensure_owner_control(base_subject, wildcard, attachment)
            .await
    }

    /// Ensure exactly one owner-control subscription for one route on one
    /// attachment, coalescing concurrent callers. The subscription is installed
    /// and flushed before its registration becomes visible, so a caller that
    /// observes a registration is guaranteed a live subscription. The
    /// dispatcher keeps the *receiving* socket, so a control for a session
    /// accepted on a superseded generation is answered on the socket it arrived
    /// on, never through a global current pointer, and a superseded generation's
    /// control is never touched by a rebind. Each received exchange leases that
    /// exact generation through its signed reply handoff, including receipts.
    async fn ensure_owner_control(
        self: &Arc<Self>,
        base_subject: &str,
        wildcard: String,
        attachment: LiveAttachment,
    ) -> Result<(), async_nats::Error> {
        let _installing = self.control_install.lock().await;
        {
            let controls = self
                .owner_controls
                .read()
                .map_err(|_| std::io::Error::other("owner control lock poisoned"))?;
            if controls.iter().any(|registration| {
                registration.generation_id == attachment.generation_id
                    && registration.base_subject == base_subject
            }) {
                return Ok(());
            }
        }
        let mut subscription = attachment.nats.subscribe(wildcard.clone()).await?;
        attachment.nats.flush().await?;
        let manager = Arc::clone(self);
        let receiving = attachment.nats;
        let generation = attachment.generation;
        let generation_id = attachment.generation_id;
        let dispatcher = tokio::spawn(async move {
            while let Some(message) = subscription.next().await {
                if manager.stopped.load(Ordering::Acquire) {
                    return;
                }
                // Admit already-received work on this exact attachment before
                // proof verification can yield. The weak source does not pin
                // idle controls; lease admission races disposal under its fence.
                let Some(lease) = generation
                    .upgrade()
                    .and_then(|generation| generation.lease())
                else {
                    continue;
                };
                let Some(session_id) = message.subject.rsplit('.').next().map(str::to_owned) else {
                    continue;
                };
                let record = manager.provider_session(&session_id);
                if message.payload.first() == Some(&b'C') {
                    if let Some(record) = record {
                        record.dispatch_credit(&message).await;
                    }
                } else if let Some(record) = record {
                    record.dispatch_control(&receiving, message, lease).await;
                } else {
                    manager.dispatch_closed_receipt(&receiving, &message).await;
                    drop(lease);
                }
            }
        });
        self.owner_controls
            .write()
            .map_err(|_| std::io::Error::other("owner control lock poisoned"))?
            .push(OwnerControlRegistration {
                base_subject: base_subject.to_owned(),
                provider_connection_id: self.provider_connection_id.clone(),
                wildcard_subject: wildcard,
                generation_id,
                dispatcher: Some(dispatcher),
            });
        Ok(())
    }

    /// Record one closed-session receipt and its caller guard in the bounded
    /// LRU shared by both maps.
    pub(crate) fn insert_receipt(
        &self,
        receipt: ClosedReceipt,
        caller_guard: Arc<LiveAuthorityGuard>,
    ) {
        let Ok(mut tombstones) = self.tombstones.lock() else {
            return;
        };
        tombstones.retain(|existing| existing.session_id != receipt.session_id);
        let session_id = receipt.session_id.clone();
        tombstones.push(receipt);
        if tombstones.len() > MAX_TOMBSTONES {
            let evicted = tombstones.remove(0);
            if let Ok(mut guards) = self.closed_guards.lock() {
                guards.remove(&evicted.session_id);
            }
        }
        drop(tombstones);
        if let Ok(mut guards) = self.closed_guards.lock() {
            guards.insert(session_id, caller_guard);
        }
    }

    /// Find one retained receipt if it has not expired.
    #[must_use]
    pub(crate) fn receipt(&self, session_id: &str, now_ms: u64) -> Option<ClosedReceipt> {
        let Ok(tombstones) = self.tombstones.lock() else {
            return None;
        };
        tombstones
            .iter()
            .find(|receipt| receipt.session_id == session_id && receipt.expires_at_ms > now_ms)
            .cloned()
    }

    /// Return the retained caller guard for one receipt window, if unexpired.
    #[must_use]
    pub(crate) fn receipt_guard(
        &self,
        session_id: &str,
        now_ms: u64,
    ) -> Option<Arc<LiveAuthorityGuard>> {
        self.receipt(session_id, now_ms)?;
        self.closed_guards
            .lock()
            .ok()
            .and_then(|guards| guards.get(session_id).cloned())
    }

    /// Answer one control retry for a closed session from its receipt.
    ///
    /// The request is authenticated through the receipt window's retained
    /// caller guard before anything is signed or published. Only close/end-ack
    /// retries receive a closed acknowledgement; other controls receive a
    /// bounded `session_not_found`.
    pub(crate) async fn dispatch_closed_receipt(
        &self,
        nats: &async_nats::Client,
        message: &async_nats::Message,
    ) {
        let Some(reply) = message.reply.clone() else {
            return;
        };
        let Some(headers) = message.headers.as_ref() else {
            return;
        };
        let Ok(control) = trellis_protocol::parse_live_control(&message.payload) else {
            return;
        };
        let now_ms = crate::client::now_iat_seconds() * 1_000;
        let Some(guard) = self.receipt_guard(control.session_id(), now_ms) else {
            return;
        };
        if guard
            .verify_control_request(
                message.subject.as_str(),
                reply.as_str(),
                &message.payload,
                headers,
            )
            .await
            .is_err()
        {
            return;
        }
        let Some(receipt) = self.receipt(control.session_id(), now_ms) else {
            return;
        };
        let request_id = headers
            .get("request-id")
            .map_or_else(String::new, ToString::to_string);
        let expected = trellis_protocol::derive_live_observe_subject(
            &receipt.base_subject,
            self.provider_connection_id(),
            &receipt.session_id,
        );
        if expected.as_deref().ok() != Some(message.subject.as_str()) {
            return;
        }
        let rejection = match &control {
            trellis_protocol::LiveControl::EndAck(_) if !receipt.end_published => {
                Some(LiveErrorCode::InvalidRequest)
            }
            trellis_protocol::LiveControl::EndAck(ack)
                if ack.final_seq.get() != receipt.final_seq
                    || ack.received_seq != ack.final_seq =>
            {
                Some(LiveErrorCode::InvalidCursor)
            }
            trellis_protocol::LiveControl::Close(_) | trellis_protocol::LiveControl::EndAck(_) => {
                None
            }
            _ => Some(LiveErrorCode::SessionNotFound),
        };
        let body = if let Some(code) = rejection {
            serde_json::to_vec(&trellis_protocol::LiveControlError {
                format: trellis_protocol::LIVE_VERSION.to_owned(),
                kind: trellis_protocol::LiveOfferKind::ControlError,
                session_id: receipt.session_id.clone(),
                control_seq: control.control_seq(),
                request_id,
                code,
            })
            .ok()
        } else {
            let ack = trellis_protocol::LiveControlAck {
                format: trellis_protocol::LIVE_VERSION.to_owned(),
                kind: trellis_protocol::LiveOfferKind::ControlAck,
                session_id: receipt.session_id.clone(),
                control_seq: control.control_seq(),
                request_id,
                action: match &control {
                    trellis_protocol::LiveControl::Close(_) => {
                        trellis_protocol::LiveControlAckAction::Close
                    }
                    _ => trellis_protocol::LiveControlAckAction::EndAck,
                },
                state: trellis_protocol::LiveSessionState::Closed,
                accepted_received_seq: control
                    .received_seq()
                    .unwrap_or(trellis_protocol::U64s::new(0)),
                accepted_consumed_seq: control
                    .consumed_seq()
                    .unwrap_or(trellis_protocol::U64s::new(0)),
                terminal: Some(trellis_protocol::WireTerminal {
                    reason: receipt.reason,
                    error: receipt
                        .error_code
                        .map(|code| trellis_protocol::WireTerminalError {
                            code,
                            message: String::new(),
                            trace_id: None,
                        }),
                }),
                cleanup: Some(match receipt.cleanup {
                    CloseCleanupState::Complete => trellis_protocol::CleanupStatus::Complete,
                    _ => trellis_protocol::CleanupStatus::Incomplete,
                }),
            };
            serde_json::to_vec(&ack).ok()
        };
        let Some(body) = body else {
            return;
        };
        let Ok(headers) =
            self.signed_reply_headers(&mut async_nats::HeaderMap::new(), reply.as_str(), &body)
        else {
            return;
        };
        let _ = nats
            .publish_with_headers(reply, headers, bytes::Bytes::from(body))
            .await;
    }

    /// Append the raw current authority digest and the independent DATA signature.
    pub(super) fn seal_data(&self, subject: &str, body: &mut Vec<u8>) -> Result<(), LiveErrorCode> {
        use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
        use ed25519_dalek::Signer as _;
        let authority = self
            .owner
            .own_authority()
            .map_err(|_| LiveErrorCode::AuthorizationUnavailable)?;
        let mut context = [0; 32];
        if URL_SAFE_NO_PAD.decode_slice(authority.digest(), &mut context) != Ok(32) {
            return Err(LiveErrorCode::AuthorizationUnavailable);
        }
        let digest =
            trellis_protocol::live::live_server_proof_digest_bytes(&context, subject, body)
                .map_err(|_| LiveErrorCode::AuthorizationUnavailable)?;
        let proof = self.auth.live_signing_key().sign(&digest);
        body.extend_from_slice(&context);
        body.extend_from_slice(&proof.to_bytes());
        Ok(())
    }

    /// Sign one provider reply with the manager's current retained context.
    pub(super) fn signed_reply_headers(
        &self,
        template: &mut async_nats::HeaderMap,
        subject: &str,
        body: &[u8],
    ) -> Result<async_nats::HeaderMap, LiveErrorCode> {
        let authority = self
            .owner
            .own_authority()
            .map_err(|_| LiveErrorCode::AuthorizationUnavailable)?;
        let digest = authority.digest();
        if digest.is_empty() {
            return Err(LiveErrorCode::AuthorizationUnavailable);
        }
        let proof = trellis_protocol::sign_live_server_proof(
            digest,
            subject,
            body,
            self.auth.live_signing_key(),
        )
        .map_err(|_| LiveErrorCode::AuthorizationUnavailable)?;
        // The manager owns a fixed signing key. A renewal can replace its
        // context while a frame waits for credit. Use the digest just signed.
        if template.get(super::CONTEXT_HEADER).map(|v| v.as_str()) != Some(digest) {
            template.insert(super::CONTEXT_HEADER, digest);
            template.insert(super::SESSION_HEADER, self.auth.session_key.as_str());
        }
        // async-nats owns each queued map. Never cache the per-message proof.
        let mut headers = template.clone();
        headers.insert(super::PROOF_HEADER, proof.as_str());
        Ok(headers)
    }

    /// Stop the manager: fence new opens and release owner-control registrations.
    pub(crate) fn stop(&self) {
        self.stopped.store(true, Ordering::Release);
        self.generation.fetch_add(1, Ordering::AcqRel);
        if let Ok(mut controls) = self.owner_controls.write() {
            for registration in controls.drain(..) {
                if let Some(dispatcher) = registration.dispatcher {
                    dispatcher.abort();
                }
            }
        }
    }

    /// Fence then close every live session within one five-second budget.
    pub(crate) async fn shutdown(&self) {
        self.stop();
        let sessions = self
            .provider_sessions
            .lock()
            .map(|mut sessions| {
                sessions
                    .drain()
                    .map(|(_, record)| record)
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        let _ = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            futures_util::future::join_all(sessions.iter().map(|record| async {
                record.cancellation.cancel();
                record.begin_close(tokio::time::Instant::now());
                let cleanup = record.run_owned_cleanup().await;
                record
                    .finish_closed(tokio::time::Instant::now(), cleanup)
                    .await;
            })),
        )
        .await;
    }

    /// End every provider session with `local_shutdown`, telling each consumer,
    /// so a stopping service's callers can open their streams again elsewhere.
    pub(crate) async fn end_provider_sessions(&self) {
        let sessions = self
            .provider_sessions
            .lock()
            .map(|sessions| sessions.values().cloned().collect::<Vec<_>>())
            .unwrap_or_default();
        let nats = self.current_nats();
        futures_util::future::join_all(sessions.iter().map(|record| {
            let nats = nats.clone();
            async move {
                let end = LiveEnd::new(LiveEndReason::LocalShutdown, None);
                let terminal = super::provider::terminal_from_end(&end);
                let _ = super::provider_engine::publish_end(record, &nats, terminal).await;
                record.commit_end(end);
                record.begin_close(tokio::time::Instant::now());
                record.spawn_close_driver(nats);
            }
        }))
        .await;
    }

    /// Return the manager's current generation.
    #[must_use]
    pub(crate) fn generation(&self) -> u64 {
        self.generation.load(Ordering::Acquire)
    }

    /// Register one reserved provider session owned by this manager.
    pub(crate) fn insert_provider_session(
        &self,
        session_id: String,
        record: Arc<ProviderSessionRecord>,
    ) {
        if let Ok(mut sessions) = self.provider_sessions.lock() {
            sessions.insert(session_id, record);
        }
    }

    /// Look up one provider session by id.
    #[must_use]
    pub(crate) fn provider_session(&self, session_id: &str) -> Option<Arc<ProviderSessionRecord>> {
        self.provider_sessions
            .lock()
            .ok()
            .and_then(|sessions| sessions.get(session_id).cloned())
    }

    /// Remove one provider session after its terminal receipt is recorded.
    pub(crate) fn remove_provider_session(&self, session_id: &str) {
        if let Ok(mut sessions) = self.provider_sessions.lock() {
            sessions.remove(session_id);
        }
    }

    /// Return the current attachment socket for owned dispatch and controls.
    fn current_nats(&self) -> async_nats::Client {
        self.current_attachment().nats
    }

    /// Return the current attachment's coherent `(socket, generation identity)`
    /// snapshot under one lock.
    fn current_attachment(&self) -> LiveAttachment {
        self.attachment
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .clone()
    }

    /// Re-point NEW work at a new physical attachment while preserving every
    /// receiving generation's existing owner controls.
    ///
    /// Invoked when the generation manager publishes a new current generation.
    /// The logical registry, sessions, and receipts are preserved. This only ADDS
    /// the new generation's control subscriptions; it never aborts a superseded
    /// generation's controls, because a session or receipt accepted on that
    /// generation must keep receiving its controls through that generation's
    /// retirement. Those subscriptions end when their socket closes and never pin
    /// the generation (Live holds no generation lease on the attachment here).
    pub(crate) fn rebind(
        self: &Arc<Self>,
        nats: async_nats::Client,
        generation_id: u64,
        generation: Weak<TransportGeneration>,
    ) {
        let attachment = LiveAttachment {
            nats,
            generation_id,
            generation,
        };
        {
            let mut current = self
                .attachment
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            *current = attachment.clone();
        }
        self.suspended.store(false, Ordering::Release);
        let subjects: Vec<(String, String)> = match self.owner_controls.read() {
            Ok(controls) => controls
                .iter()
                .filter(|registration| registration.generation_id != generation_id)
                .map(|registration| {
                    (
                        registration.base_subject.clone(),
                        registration.wildcard_subject.clone(),
                    )
                })
                .collect(),
            Err(_) => return,
        };
        let mut seen = std::collections::BTreeSet::new();
        for (base_subject, wildcard) in subjects {
            if !seen.insert(base_subject.clone()) {
                continue;
            }
            let manager = Arc::clone(self);
            let attachment = attachment.clone();
            tokio::spawn(async move {
                if let Err(error) = manager
                    .ensure_owner_control(&base_subject, wildcard, attachment)
                    .await
                {
                    tracing::warn!(
                        %error,
                        %base_subject,
                        "failed to add live owner control for the current attachment"
                    );
                }
            });
        }
    }

    /// Return the cloneable transport handle for this manager.
    #[must_use]
    pub(crate) fn nats_handle(&self) -> async_nats::Client {
        self.current_nats()
    }

    /// Return the retained authorization cache for provider guards.
    #[must_use]
    pub(crate) fn authorization_owner(&self) -> &crate::client::AuthorizationOwner {
        &self.owner
    }

    /// Include callers and providers when sharing a transport with bulk data.
    pub(crate) fn has_active_sessions(&self) -> bool {
        self.consumer_sessions.load(Ordering::Acquire) != 0
            || self
                .provider_admission
                .lock()
                .is_ok_and(|admission| admission.total != 0)
    }

    /// Count currently retained provider sessions.
    #[must_use]
    pub(crate) fn provider_session_count(&self) -> usize {
        self.provider_sessions
            .lock()
            .map_or(0, |sessions| sessions.len())
    }
}

/// Permit for one provider reservation; releases its admission slot on drop.
pub(crate) struct ProviderPermit {
    manager: std::sync::Weak<LiveSessionManager>,
    caller_key: String,
}

impl Drop for ProviderPermit {
    fn drop(&mut self) {
        if let Some(manager) = self.manager.upgrade() {
            if let Ok(mut admission) = manager.provider_admission.lock() {
                admission.release(&self.caller_key);
            }
        }
    }
}

/// Permit for one consumer session; releases its slot on drop.
pub(crate) struct ConsumerPermit {
    manager: std::sync::Weak<LiveSessionManager>,
}

impl ConsumerPermit {
    /// A scheduling hint only. Admission and credit never depend on this snapshot.
    pub(super) fn can_parallelize(&self, workers: usize) -> bool {
        workers > 1
            && self.manager.upgrade().is_some_and(|manager| {
                manager.consumer_sessions.load(Ordering::Relaxed) < workers as u64
            })
    }
}

impl Drop for ConsumerPermit {
    fn drop(&mut self) {
        if let Some(manager) = self.manager.upgrade() {
            manager.consumer_sessions.fetch_sub(1, Ordering::AcqRel);
        }
    }
}

/// Map one authority loss into a terminal outcome with its bounded error.
#[must_use]
pub(crate) fn authority_end(lost: &LiveAuthorityLost) -> LiveEnd {
    let reason = lost.clone().end_reason();
    let code = match lost {
        LiveAuthorityLost::TransportUnavailable => LiveErrorCode::Disconnected,
        LiveAuthorityLost::EpochChanged => LiveErrorCode::Disconnected,
        LiveAuthorityLost::CoverageLost | LiveAuthorityLost::CoverageUnknown => {
            LiveErrorCode::AuthorizationUnavailable
        }
        LiveAuthorityLost::Revoked => LiveErrorCode::AuthorizationRevoked,
        LiveAuthorityLost::Expired => LiveErrorCode::AuthorizationExpired,
        LiveAuthorityLost::IdentityChanged | LiveAuthorityLost::BindingChanged => {
            LiveErrorCode::BindingChanged
        }
        LiveAuthorityLost::PermissionLost => LiveErrorCode::PermissionDenied,
    };
    LiveEnd::new(
        reason,
        Some(Arc::new(LiveStreamError::new(code, lost_message(lost)))),
    )
}

fn lost_message(lost: &LiveAuthorityLost) -> &'static str {
    match lost {
        LiveAuthorityLost::TransportUnavailable => "local transport is not usable",
        LiveAuthorityLost::EpochChanged => "local transport epoch changed",
        LiveAuthorityLost::CoverageLost => "exact revocation coverage is no longer retained",
        LiveAuthorityLost::Revoked => "authorization context was revoked",
        LiveAuthorityLost::CoverageUnknown => "revocation coverage is unknown",
        LiveAuthorityLost::Expired => "authorization context expired",
        LiveAuthorityLost::IdentityChanged => "pinned provider identity changed",
        LiveAuthorityLost::BindingChanged => "installed API binding changed",
        LiveAuthorityLost::PermissionLost => "required permission is no longer granted",
    }
}

/// Build one close receipt from a terminal outcome and remote states.
#[must_use]
pub(crate) fn close_receipt(
    end: LiveEnd,
    remote: CloseRemoteState,
    cleanup: CloseCleanupState,
) -> LiveCloseReceipt {
    LiveCloseReceipt::new(end, remote, cleanup)
}

/// Return whether one session kind uses the Operation control route.
#[must_use]
pub(crate) fn kind_uses_operation_control(kind: LiveSessionKind) -> bool {
    matches!(kind, LiveSessionKind::Operation)
}

/// Tombstone expiry for one receipt recorded now.
#[must_use]
pub(crate) fn receipt_expiry(now_ms: u64) -> u64 {
    now_ms.saturating_add(TOMBSTONE_MS)
}
