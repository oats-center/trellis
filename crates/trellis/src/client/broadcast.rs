//! Signed, non-retained publications on a runtime-bound route.
use super::{EventDescriptor, TrellisClient, TrellisClientError};
use crate::service::{EventVerificationFailure, LocalAuthVerifier, ServiceEventPublisherContext};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use futures_util::StreamExt;
use std::{collections::HashMap, sync::Arc};
use time::{format_description::well_known::Rfc3339, OffsetDateTime};
use tokio::sync::{mpsc, OwnedSemaphorePermit, Semaphore};
use tokio_util::task::AbortOnDropHandle;
use trellis_protocol::{CatalogActionIdentity, SessionEvent, U64s};

const SIGNATURE: usize = 84;
const SEQUENCE: usize = 148;
const BODY: usize = 156;

fn timestamp(seconds: i64) -> Option<String> {
    Some(
        OffsetDateTime::from_unix_timestamp(seconds)
            .ok()?
            .format(&Rfc3339)
            .ok()?
            .replace('Z', ".000Z"),
    )
}

impl TrellisClient {
    pub(super) async fn broadcast<D: EventDescriptor>(
        &self,
        reading: &D::Event,
    ) -> Result<(), TrellisClientError> {
        let deadline = self.transport_deadline();
        let action = CatalogActionIdentity {
            kind: trellis_protocol::ApiSurfaceKind::Event,
            direction: trellis_protocol::PermissionAction::Publish,
            name: D::KEY
                .split_once('.')
                .map_or(D::KEY, |(_, name)| name)
                .to_owned(),
        };
        let base = trellis_protocol::derive_broadcast_subject(D::API_ID, &action.name)?;
        if base != D::SUBJECT {
            return Err(TrellisClientError::Codec(
                "invalid broadcast descriptor".into(),
            ));
        }
        let codec = |error: String| TrellisClientError::Codec(error);
        let value = crate::generated::Codec::encode(reading).map_err(|e| codec(e.to_string()))?;
        let mut frame = vec![0u8; BODY];
        serde_json::to_writer(&mut frame, &value)?;
        let owner = self.authorization_owner();
        let subject = format!("{base}.{}", owner.own_authority()?.authority().runtime_id);
        let lease = self
            .acquire_transport(std::slice::from_ref(&subject), &[], deadline)
            .await?;
        let sequence = self
            .broadcast_sequences
            .lock()
            .map_err(|_| codec("broadcast sequence unavailable".into()))?
            .entry(D::SUBJECT)
            .or_default()
            .clone();
        // Signing and enqueueing share the sequence lock, including concurrent callers.
        let mut next = sequence.lock().await;
        let seq = next
            .checked_add(1)
            .ok_or_else(|| codec("broadcast sequence exhausted".into()))?;
        frame[SEQUENCE..BODY].copy_from_slice(&seq.to_be_bytes());
        let id = trellis_protocol::model::IdKind::Event.generate();
        frame[56..SIGNATURE].copy_from_slice(id.as_bytes());
        loop {
            let (authority, _) = owner
                .authorize_own_action(lease.nats(), D::API_ID, &action)
                .await?;
            let api = authority
                .authority()
                .apis
                .iter()
                .find(|api| api.api_id == D::API_ID)
                .ok_or_else(|| {
                    TrellisClientError::AuthorizationUnavailable("missing broadcast API".into())
                })?;
            let issued_at = OffsetDateTime::now_utc().unix_timestamp();
            let event = SessionEvent {
                authority_digest: authority.digest().to_owned(),
                api_id: D::API_ID.to_owned(),
                api_generation: api.generation,
                accepted_revision: api.accepted_revision,
                action: action.name.clone(),
                subject: subject.clone(),
                event_id: id.clone(),
                event_time: timestamp(issued_at)
                    .ok_or_else(|| codec("invalid broadcast time".into()))?,
                issued_at,
            };
            URL_SAFE_NO_PAD
                .decode_slice(authority.digest(), &mut frame[..32])
                .map_err(|e| codec(e.to_string()))?;
            frame[32..40].copy_from_slice(&api.generation.get().to_be_bytes());
            frame[40..48].copy_from_slice(&api.accepted_revision.get().to_be_bytes());
            frame[48..56].copy_from_slice(&issued_at.to_be_bytes());
            let proof = self.auth().create_event_proof(&event, &frame[SEQUENCE..])?;
            URL_SAFE_NO_PAD
                .decode_slice(proof.as_str(), &mut frame[SIGNATURE..SEQUENCE])
                .map_err(|e| codec(e.to_string()))?;
            if owner.replaced(&authority) {
                continue;
            }
            owner.assert_current(&authority)?;
            if std::time::Instant::now() >= deadline {
                return Err(TrellisClientError::Timeout);
            }
            *next = seq;
            return lease
                .nats()
                .publish(subject, frame.into())
                .await
                .map_err(|e| TrellisClientError::NatsRequest(e.to_string()));
        }
    }
}

// Ordinary Events keep the transport's delivery policy. A Broadcast must
// keep draining even while verification or application code is stalled.
pub(crate) enum EventInbox {
    Events(async_nats::Subscriber),
    Broadcast {
        pending: mpsc::Receiver<(async_nats::Message, OwnedSemaphorePermit)>,
        _pump: AbortOnDropHandle<()>,
    },
}

impl EventInbox {
    pub(crate) async fn subscribe(
        nc: &async_nats::Client,
        subject: &str,
    ) -> Result<Self, async_nats::SubscribeError> {
        let mut input = nc.subscribe(subject.to_owned()).await?;
        if !subject.starts_with("broadcast.v1.") {
            return Ok(Self::Events(input));
        }
        let (tx, pending) = mpsc::channel(64);
        let bytes = Arc::new(Semaphore::new(8 * 1024 * 1024));
        let subject = subject.to_owned();
        let pump = tokio::spawn(async move {
            let mut warnings = crate::retry::LogLimit::default();
            while let Some(mut msg) = input.next().await {
                if msg.headers.is_some() || msg.payload.len() <= BODY {
                    continue;
                }
                let size = msg.payload.len();
                if let Ok(slot) = tx.try_reserve() {
                    if let Ok(permit) = bytes
                        .clone()
                        .try_acquire_many_owned(u32::try_from(size).unwrap_or(u32::MAX))
                    {
                        // A slice of a transport read can pin unrelated frames.
                        msg.payload = bytes::Bytes::copy_from_slice(&msg.payload);
                        slot.send((msg, permit));
                        continue;
                    }
                }
                if tx.is_closed() {
                    break;
                }
                if let Some(held) = warnings.admit() {
                    tracing::warn!(%subject, size, held, "Broadcast inbox full, dropped incoming message");
                }
            }
        });
        Ok(Self::Broadcast {
            pending,
            _pump: AbortOnDropHandle::new(pump),
        })
    }

    pub(crate) async fn next(&mut self) -> Option<async_nats::Message> {
        match self {
            Self::Events(input) => input.next().await,
            Self::Broadcast { pending, .. } => pending.recv().await.map(|(msg, _)| msg),
        }
    }
}

#[derive(Default)]
pub(crate) struct BroadcastHistory {
    publishers: HashMap<String, (u64, i64)>,
}

impl BroadcastHistory {
    // The two ephemeral entry points (stream and service handler) share this
    // boundary. Preserve the watermark through transport reattachment.
    pub(crate) async fn verify(
        &mut self,
        verifier: &LocalAuthVerifier,
        message: &mut async_nats::Message,
        api: &str,
        action: &CatalogActionIdentity,
    ) -> Result<ServiceEventPublisherContext, EventVerificationFailure> {
        let subject = message.subject.as_str();
        if !subject.starts_with("broadcast.v1.") {
            return verifier
                .verify_event(
                    subject,
                    &message.payload,
                    message.headers.as_ref(),
                    api,
                    action,
                    None,
                )
                .await;
        }
        let invalid = || EventVerificationFailure::rejected("invalid broadcast");
        let frame = &message.payload;
        if frame.len() <= BODY || message.headers.is_some() {
            return Err(invalid());
        }
        let (_, runtime) = subject.rsplit_once('.').ok_or_else(invalid)?;
        let number = |start: usize| -> Result<u64, EventVerificationFailure> {
            Ok(u64::from_be_bytes(
                frame[start..start + 8].try_into().map_err(|_| invalid())?,
            ))
        };
        let issued_at = i64::try_from(number(48)?).map_err(|_| invalid())?;
        let seq = number(SEQUENCE)?;
        let event = SessionEvent {
            authority_digest: URL_SAFE_NO_PAD.encode(&frame[..32]),
            api_id: api.to_owned(),
            api_generation: U64s::new(number(32)?),
            accepted_revision: U64s::new(number(40)?),
            action: action.name.clone(),
            subject: subject.to_owned(),
            event_id: std::str::from_utf8(&frame[56..SIGNATURE])
                .map_err(|_| invalid())?
                .to_owned(),
            event_time: timestamp(issued_at).ok_or_else(invalid)?,
            issued_at,
        };
        let mut headers = async_nats::HeaderMap::new();
        headers.insert(
            "Trellis-Session-Event",
            serde_json::to_string(&event).map_err(|_| invalid())?,
        );
        headers.insert("proof", URL_SAFE_NO_PAD.encode(&frame[SIGNATURE..SEQUENCE]));
        headers.insert("Nats-Msg-Id", event.event_id.as_str());
        headers.insert("Trellis-Event-Time", event.event_time.as_str());
        let caller = verifier
            .verify_event(
                subject,
                &frame[SEQUENCE..],
                Some(&headers),
                api,
                action,
                None,
            )
            .await?;
        let policy = verifier.broadcast_policy();
        if self.publishers.len() >= policy.maximum_entries {
            self.publishers
                .retain(|_, (_, until)| *until >= policy.now_unix_seconds);
            if self.publishers.len() >= policy.maximum_entries
                && !self.publishers.contains_key(runtime)
            {
                return Err(invalid());
            }
        }
        let record = self.publishers.entry(runtime.to_owned()).or_default();
        if seq <= record.0 {
            return Err(invalid());
        }
        record.0 = seq;
        record.1 = record
            .1
            .max(issued_at.saturating_add(i64::from(policy.allowed_clock_skew_seconds)));
        message.payload = frame.slice(BODY..);
        message.headers = Some(headers);
        Ok(caller)
    }
}
