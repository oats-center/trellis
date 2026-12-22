//! Runtime authentication around the canonical, transport-neutral Transfer protocol.

use async_nats::{HeaderMap, Message};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use bytes::Bytes;
use sha2::{Digest as _, Sha256};
use trellis_protocol::transfer::*;
use trellis_protocol::*;

use super::{ServerError, TransferIdentity};
use crate::{
    client::{AuthorizationOwner, SessionAuth, TrellisClient},
    live::authority::{LiveAction, LiveAuthorityGuard, LiveGuardRequirement, PinnedPeerIdentity},
};

pub(crate) fn error(value: impl std::fmt::Display) -> ServerError {
    ServerError::Internal(value.to_string())
}

pub(crate) fn header(headers: &HeaderMap, name: &str) -> Result<String, ServerError> {
    let mut values = headers.get_all(name);
    let value = values
        .next()
        .ok_or_else(|| error(format!("missing transfer header {name}")))?
        .to_string();
    if value.is_empty() || values.next().is_some() {
        return Err(error(format!("ambiguous transfer header {name}")));
    }
    Ok(value)
}

pub(crate) fn descriptor(
    message: &Message,
    id: &str,
    direction: TransferDirection,
) -> Result<TransferFrameDescriptor, ServerError> {
    let headers = message
        .headers
        .as_ref()
        .ok_or_else(|| error("transfer headers missing"))?;
    let sequence = U64s::new(
        parse_transfer_counter(&header(headers, TRANSFER_SEQUENCE_HEADER)?).map_err(error)?,
    );
    let kind = match header(headers, TRANSFER_CONTROL_HEADER)?.as_str() {
        "data" => TransferFrameKind::Data,
        "complete" => TransferFrameKind::Complete,
        "eof" => TransferFrameKind::Eof,
        "control" => TransferFrameKind::Control,
        "signal" => TransferFrameKind::Signal,
        _ => return Err(error("invalid transfer frame kind")),
    };
    let terminal = if kind == TransferFrameKind::Eof {
        Some(
            parse_transfer_terminal(header(headers, TRANSFER_TERMINAL_HEADER)?.as_bytes())
                .map_err(error)?,
        )
    } else {
        if headers.get_all(TRANSFER_TERMINAL_HEADER).next().is_some() {
            return Err(error("unexpected transfer terminal descriptor"));
        }
        None
    };
    let descriptor = TransferFrameDescriptor {
        transfer_id: id.into(),
        direction,
        sequence,
        kind,
        terminal,
    };
    descriptor.validate(&message.payload).map_err(error)?;
    Ok(descriptor)
}

// Authenticate a signed sequence gap even when the missing bytes prevent us
// from computing that prefix. In-order DATA additionally goes through candidate_prefix.
fn proof_body<'a>(
    headers: &HeaderMap,
    kind: TransferFrameKind,
    payload: &'a [u8],
) -> Result<std::borrow::Cow<'a, [u8]>, ServerError> {
    if kind != TransferFrameKind::Data {
        if headers.get(TRANSFER_PREFIX_HEADER).is_some() {
            return Err(error("unexpected transfer prefix"));
        }
        return Ok(std::borrow::Cow::Borrowed(payload));
    }
    let encoded = header(headers, TRANSFER_PREFIX_HEADER)?;
    if encoded.len() != 64 {
        return Err(error("invalid transfer prefix"));
    }
    Ok(std::borrow::Cow::Owned(
        URL_SAFE_NO_PAD.decode(encoded).map_err(error)?,
    ))
}

// Match the bytes before request verification can consume replay state or
// commit authority renewal. The caller installs this state only after admission.
pub(crate) fn candidate_prefix(
    message: &Message,
    descriptor: &TransferFrameDescriptor,
    expected_sequence: u64,
    offset: u64,
    hasher: &Sha256,
) -> Result<Option<Sha256>, ServerError> {
    if descriptor.kind != TransferFrameKind::Data || descriptor.sequence.get() != expected_sequence
    {
        return Ok(None);
    }
    let headers = message
        .headers
        .as_ref()
        .ok_or_else(|| error("missing transfer headers"))?;
    let signed = header(headers, TRANSFER_PREFIX_HEADER)?;
    let mut next = hasher.clone();
    next.update(&message.payload);
    let expected = transfer_data_prefix(
        offset,
        message.payload.len() as u64,
        next.clone().finalize().into(),
    );
    if URL_SAFE_NO_PAD.encode(expected) != signed {
        return Err(error("transfer DATA prefix mismatch"));
    }
    Ok(Some(next))
}

pub(crate) fn frame_headers(
    descriptor: &TransferFrameDescriptor,
) -> Result<HeaderMap, ServerError> {
    let mut headers = HeaderMap::new();
    headers.insert(
        TRANSFER_SEQUENCE_HEADER,
        descriptor.sequence.get().to_string().as_str(),
    );
    headers.insert(
        TRANSFER_CONTROL_HEADER,
        match descriptor.kind {
            TransferFrameKind::Data => "data",
            TransferFrameKind::Complete => "complete",
            TransferFrameKind::Eof => "eof",
            TransferFrameKind::Control => "control",
            TransferFrameKind::Signal => "signal",
        },
    );
    if let Some(terminal) = &descriptor.terminal {
        headers.insert(
            TRANSFER_TERMINAL_HEADER,
            serde_json::to_string(terminal).map_err(error)?.as_str(),
        );
    }
    Ok(headers)
}

pub(crate) fn caller_headers(
    client: &TrellisClient,
    action: &LiveAction,
    subject: &str,
    signal: &str,
    descriptor: &TransferFrameDescriptor,
    proof_body: &[u8],
) -> Result<HeaderMap, ServerError> {
    let compact = transfer_frame_digest(descriptor, proof_body).map_err(error)?;
    let owner = client.authorization_owner();
    let authority = owner.own_authority().map_err(error)?;
    owner.assert_current(&authority).map_err(error)?;
    let api = authority
        .authority()
        .apis
        .iter()
        .find(|api| api.api_id == action.api_id)
        .ok_or_else(|| error("transfer origin API unavailable"))?;
    let request = SessionRequest {
        authority_digest: authority.digest().to_owned(),
        api_id: action.api_id.clone(),
        api_generation: api.generation,
        accepted_revision: api.accepted_revision,
        action: action.identity.name.clone(),
        subject: subject.to_owned(),
        reply_subject: Some(signal.to_owned()),
        request_id: crate::client::new_request_id(),
        issued_at: crate::client::now_iat_seconds() as i64,
    };
    let auth = client.auth_handle();
    let (proof, _) = auth
        .create_request_proof(&request, &compact)
        .map_err(error)?;
    let mut headers = HeaderMap::new();
    if descriptor.kind == TransferFrameKind::Data {
        headers.insert(
            TRANSFER_PREFIX_HEADER,
            URL_SAFE_NO_PAD.encode(proof_body).as_str(),
        );
    }
    headers.insert("authorization-context", request.authority_digest.as_str());
    headers.insert("session-key", auth.session_key.as_str());
    headers.insert("proof", proof.as_str());
    headers.insert("request-id", request.request_id.as_str());
    headers.insert("iat", request.issued_at.to_string().as_str());
    headers.insert(
        "Trellis-Api-Generation",
        request.api_generation.get().to_string().as_str(),
    );
    headers.insert(
        "Trellis-Accepted-Revision",
        request.accepted_revision.get().to_string().as_str(),
    );
    for (name, values) in frame_headers(descriptor)?.iter() {
        for value in values {
            headers.append(name.clone(), value.clone());
        }
    }
    Ok(headers)
}

/// Retained peer evidence with immutable identity and authenticated originating action.
pub(crate) struct TransferPeer {
    pub(crate) guard: LiveAuthorityGuard,
    owner: AuthorizationOwner,
    transport: async_nats::Client,
    expected: TransferIdentity,
    initial_authority: std::sync::Arc<VerifiedSessionAuthority>,
    action: LiveAction,
}

impl TransferPeer {
    pub(crate) async fn retain(
        owner: &AuthorizationOwner,
        transport: &async_nats::Client,
        digest: &str,
        expected: &TransferIdentity,
        action: &LiveAction,
        provider: bool,
    ) -> Result<Self, ServerError> {
        let authority = owner
            .resolve_authority(transport, digest)
            .await
            .map_err(error)?;
        let identity = PinnedPeerIdentity::from_authority(&authority);
        let requirement = if provider {
            LiveGuardRequirement::PeerProvider {
                expected: identity,
                action: action.clone(),
            }
        } else {
            LiveGuardRequirement::Observer(action.clone())
        };
        let guard = LiveAuthorityGuard::retain(owner, transport, digest, requirement)
            .await
            .map_err(|e| error(format!("transfer authority: {e:?}")))?;
        if guard.identity().connection_id != expected.connection_id
            || guard.identity().session_key != expected.session_key
        {
            return Err(error("transfer peer identity mismatch"));
        }
        Ok(Self {
            guard,
            owner: owner.clone(),
            transport: transport.clone(),
            expected: expected.clone(),
            initial_authority: authority.verified(),
            action: action.clone(),
        })
    }

    pub(crate) async fn verify_caller(
        &self,
        message: &Message,
        descriptor: &TransferFrameDescriptor,
        provider_id: &str,
        signal_subject: &str,
    ) -> Result<(), ServerError> {
        let _charge =
            super::telemetry::Charge::new(message.payload.len(), descriptor.direction, "provider");
        let headers = message
            .headers
            .as_ref()
            .ok_or_else(|| error("transfer headers missing"))?;
        let subject_kind = match descriptor.kind {
            TransferFrameKind::Control => TransferSubjectKind::Control,
            TransferFrameKind::Data | TransferFrameKind::Complete
                if descriptor.direction == TransferDirection::Send =>
            {
                TransferSubjectKind::UploadData
            }
            _ => return Err(error("invalid caller transfer frame kind")),
        };
        let expected_subject = derive_transfer_subject(
            subject_kind,
            provider_id,
            &self.expected.connection_id,
            &descriptor.transfer_id,
        )
        .map_err(error)?;
        let expected_signal = derive_transfer_subject(
            TransferSubjectKind::Signal,
            provider_id,
            &self.expected.connection_id,
            &descriptor.transfer_id,
        )
        .map_err(error)?;
        if message.subject.as_str() != expected_subject || signal_subject != expected_signal {
            return Err(error("transfer caller subject mismatch"));
        }
        if message.reply.as_deref() != Some(signal_subject)
            || header(headers, "session-key")? != self.expected.session_key
        {
            return Err(error("transfer caller boundary mismatch"));
        }
        let digest = header(headers, "authorization-context")?;
        // Immutable retained material needs replacement validation only when
        // its signed content address changes. Current coverage, revocation,
        // expiry and issuer trust are still checked before and after the proof.
        let candidate = if self.guard.context_digest() == digest {
            self.guard
                .check_now()
                .map_err(|e| error(format!("transfer authority: {e:?}")))?;
            None
        } else {
            Some(
                self.guard
                    .prepare_replacement(&digest)
                    .await
                    .map_err(|e| error(format!("transfer authority: {e:?}")))?,
            )
        };
        // Only reuse the immutable signed API coordinates. verify_request
        // still checks current caller and provider policy and consumes replay state.
        let replacement;
        let authority = if digest == self.initial_authority.digest() {
            &*self.initial_authority
        } else {
            replacement = self
                .owner
                .resolve_authority(&self.transport, &digest)
                .await
                .map_err(error)?;
            &*replacement
        };
        let api = authority
            .authority()
            .apis
            .iter()
            .find(|api| api.api_id == self.action.api_id)
            .ok_or_else(|| error("transfer origin API unavailable"))?;
        let compact = transfer_frame_digest(
            descriptor,
            &proof_body(headers, descriptor.kind, &message.payload)?,
        )
        .map_err(error)?;
        let proof = SessionRequestProof::parse(header(headers, "proof")?).map_err(error)?;
        let request_id = header(headers, "request-id")?;
        let request = SessionRequest {
            authority_digest: digest,
            api_id: self.action.api_id.clone(),
            api_generation: api.generation,
            accepted_revision: api.accepted_revision,
            action: self.action.identity.name.clone(),
            subject: message.subject.to_string(),
            reply_subject: Some(signal_subject.to_owned()),
            issued_at: header(headers, "iat")?.parse().map_err(error)?,
            request_id,
        };
        let verified = self
            .owner
            .verify_request(
                &self.transport,
                &request,
                &compact,
                &proof,
                &self.action.identity,
            )
            .await
            .map_err(error)?;
        if verified.caller().runtime_id != self.expected.connection_id
            || verified.caller().session_public_key != self.expected.session_key
        {
            return Err(error("transfer caller identity mismatch"));
        }
        if let Some(candidate) = candidate {
            self.guard
                .commit_replacement(candidate)
                .map_err(|e| error(format!("transfer authority: {e:?}")))?;
        }
        self.guard
            .check_now()
            .map_err(|e| error(format!("transfer authority: {e:?}")))?;
        super::telemetry::frame(
            descriptor,
            super::telemetry::header_bytes(headers),
            &message.payload,
            "provider",
        );
        Ok(())
    }

    pub(crate) async fn verify_provider(
        &self,
        message: &Message,
        descriptor: &TransferFrameDescriptor,
    ) -> Result<(), ServerError> {
        let _charge =
            super::telemetry::Charge::new(message.payload.len(), descriptor.direction, "client");
        let headers = message
            .headers
            .as_ref()
            .ok_or_else(|| error("transfer headers missing"))?;
        if message.reply.is_some() || header(headers, "session-key")? != self.expected.session_key {
            return Err(error("transfer provider identity mismatch"));
        }
        let digest = header(headers, "authorization-context")?;
        let candidate = if self.guard.context_digest() == digest {
            self.guard
                .check_now()
                .map_err(|e| error(format!("transfer authority: {e:?}")))?;
            None
        } else {
            Some(
                self.guard
                    .prepare_replacement(&digest)
                    .await
                    .map_err(|e| error(format!("transfer authority: {e:?}")))?,
            )
        };
        let proof =
            TransferServerProof::parse(header(headers, TRANSFER_PROOF_HEADER)?).map_err(error)?;
        verify_transfer_server_proof(
            &proof,
            &digest,
            message.subject.as_str(),
            descriptor,
            &proof_body(headers, descriptor.kind, &message.payload)?,
            self.initial_authority.session_verifying_key(),
        )
        .map_err(error)?;
        if let Some(candidate) = candidate {
            self.guard
                .commit_replacement(candidate)
                .map_err(|e| error(format!("transfer authority: {e:?}")))?;
        }
        self.guard
            .check_now()
            .map_err(|e| error(format!("transfer authority: {e:?}")))?;
        super::telemetry::frame(
            descriptor,
            super::telemetry::header_bytes(headers),
            &message.payload,
            "client",
        );
        Ok(())
    }
}

pub(crate) async fn publish_provider(
    nats: &async_nats::Client,
    auth: &SessionAuth,
    local: &LiveAuthorityGuard,
    subject: &str,
    descriptor: &TransferFrameDescriptor,
    payload: Bytes,
    prefix: Option<[u8; 48]>,
) -> Result<(), ServerError> {
    local
        .reconcile()
        .await
        .map_err(|e| error(format!("transfer local authority: {e:?}")))?;
    let digest = local.context_digest();
    let proof = sign_transfer_server_proof(
        &digest,
        subject,
        descriptor,
        prefix
            .as_ref()
            .map_or(payload.as_ref(), |value| value.as_slice()),
        auth.live_signing_key(),
    )
    .map_err(error)?;
    let mut headers = frame_headers(descriptor)?;
    if let Some(prefix) = prefix {
        headers.insert(
            TRANSFER_PREFIX_HEADER,
            URL_SAFE_NO_PAD.encode(prefix).as_str(),
        );
    }
    headers.insert("authorization-context", digest.as_str());
    headers.insert("session-key", auth.session_key.as_str());
    headers.insert(TRANSFER_PROOF_HEADER, proof.as_str());
    let counted = payload.clone();
    let header_bytes = super::telemetry::header_bytes(&headers);
    nats.publish_with_headers(subject.to_owned(), headers, payload)
        .await
        .map_err(error)?;
    super::telemetry::frame(descriptor, header_bytes, &counted, "provider");
    Ok(())
}

pub(crate) async fn publish_signal(
    nats: &async_nats::Client,
    client: &TrellisClient,
    local: &LiveAuthorityGuard,
    subject: &str,
    direction: TransferDirection,
    signal: TransferSignal,
) -> Result<(), ServerError> {
    let descriptor = TransferFrameDescriptor {
        transfer_id: signal.transfer_id().into(),
        direction,
        sequence: U64s::new(0),
        kind: TransferFrameKind::Signal,
        terminal: None,
    };
    publish_provider(
        nats,
        client.auth(),
        local,
        subject,
        &descriptor,
        Bytes::from(serde_json::to_vec(&signal).map_err(error)?),
        None,
    )
    .await
}

pub(crate) async fn authority_failure(local: &TransferPeer, peer: &TransferPeer) -> ServerError {
    loop {
        let deadline = local
            .guard
            .expires_at_seconds()
            .min(peer.guard.expires_at_seconds());
        let remaining = deadline.saturating_sub(time::OffsetDateTime::now_utc().unix_timestamp());
        tokio::time::sleep(std::time::Duration::from_secs(remaining.max(0) as u64)).await;
        if let Err(failure) = local.guard.reconcile().await {
            return error(format!("transfer local authority expired: {failure:?}"));
        }
        if let Err(failure) = peer.guard.check_now() {
            return error(format!("transfer peer authority expired: {failure:?}"));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejected_data_cannot_change_the_prefix_for_the_next_admission() {
        let descriptor = TransferFrameDescriptor {
            transfer_id: "TR070W3GE1R70W3GE1R70W3GE1R7".into(),
            kind: TransferFrameKind::Data,
            sequence: U64s::new(2),
            direction: TransferDirection::Send,
            terminal: None,
        };
        let hash = Sha256::new_with_prefix(b"abc");
        let expected = Sha256::digest(b"abcdef");
        let mut headers = frame_headers(&descriptor).unwrap();
        let signed = URL_SAFE_NO_PAD.encode(transfer_data_prefix(3, 3, expected.into()));
        headers.insert(TRANSFER_PREFIX_HEADER, signed.as_str());
        let mut frame = Message {
            subject: "upload".into(),
            reply: None,
            payload: Bytes::from_static(b"def"),
            headers: Some(headers),
            status: None,
            description: None,
            length: 3,
        };
        // Same complete bytes, different split. A digest alone cannot detect this.
        frame.payload = Bytes::from_static(b"cdef");
        assert!(
            candidate_prefix(&frame, &descriptor, 2, 2, &Sha256::new_with_prefix(b"ab")).is_err()
        );
        frame.payload = Bytes::from_static(b"deg");
        assert!(candidate_prefix(&frame, &descriptor, 2, 3, &hash).is_err());
        frame.payload = Bytes::from_static(b"def");
        assert!(
            candidate_prefix(&frame, &descriptor, 2, 3, &Sha256::new_with_prefix(b"xyz")).is_err()
        );
        let admitted = candidate_prefix(&frame, &descriptor, 2, 3, &hash)
            .unwrap()
            .unwrap();
        assert_eq!(admitted.finalize(), expected);
        frame
            .headers
            .as_mut()
            .unwrap()
            .append(TRANSFER_PREFIX_HEADER, signed.as_str());
        assert!(candidate_prefix(&frame, &descriptor, 2, 3, &hash).is_err());
    }
}
