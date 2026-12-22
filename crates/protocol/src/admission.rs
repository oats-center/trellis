//! Short-lived transport admission credentials. These authenticate a runtime
//! key; current application authority is compiled by Auth at connection admission.

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use ed25519_dalek::{Signature, Signer as _, SigningKey, VerifyingKey};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};

use crate::authorization::{authorization_error, signed_json_digest};
use crate::{AuthorityIssuerKey, AuthorityIssuerState, AuthorizationErrorCode, ProtocolError};

/// Derive the socket selector from the NKey and the broker challenge signed
/// during CONNECT. This is a public identifier, never evidence of admission.
pub fn admission_attachment_id(nkey: &str, nonce: &[u8]) -> String {
    let digest = Sha256::new()
        .chain_update(b"trellis.auth.attachment\0")
        .chain_update(nkey.as_bytes())
        .chain_update(b"\0")
        .chain_update(nonce)
        .finalize();
    let mut bytes = [0; 16];
    bytes.copy_from_slice(&digest[..16]);
    format!(
        "{}{}",
        crate::model::IdKind::Attachment.prefix(),
        ulid::Ulid::from_bytes(bytes)
    )
}

/// Signature domain for the OAuth token-response admission extension.
pub const OAUTH_ADMISSION_FORMAT_V1: &str = "trellis.oauth-admission.v1";

/// Provisioned identities authenticate transport admission independently of OAuth and HTTP.
pub const PROVISIONED_ADMISSION_FORMAT_V1: &str = "trellis.provisioned-admission.v1";

/// Scheme-tagged transport public key bound to a short-lived admission credential.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(
    tag = "scheme",
    rename_all = "kebab-case",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
#[non_exhaustive]
pub enum TransportPublicKey {
    /// Ephemeral NATS User NKey (Ed25519 in NKey base32 encoding).
    NkeyEd25519 {
        /// Canonical `U...` public NKey string.
        public_key: String,
    },
    /// Raw Ed25519 public key (canonical 32-byte unpadded base64url).
    Ed25519 {
        /// Canonical unpadded base64url Ed25519 public key.
        public_key: String,
    },
    /// X.509 mTLS certificate SHA-256 thumbprint (canonical 32-byte unpadded base64url).
    Mtls {
        /// Canonical unpadded base64url SHA-256 certificate thumbprint.
        thumbprint_sha256: String,
    },
}

impl TransportPublicKey {
    /// Construct an `nkey-ed25519` transport public key.
    pub fn nkey_ed25519(public_key: impl Into<String>) -> Self {
        Self::NkeyEd25519 {
            public_key: public_key.into(),
        }
    }

    /// Construct an `ed25519` transport public key.
    pub fn ed25519(public_key: impl Into<String>) -> Self {
        Self::Ed25519 {
            public_key: public_key.into(),
        }
    }

    /// Construct an `mtls` SHA-256 certificate thumbprint transport public key.
    pub fn mtls(thumbprint_sha256: impl Into<String>) -> Self {
        Self::Mtls {
            thumbprint_sha256: thumbprint_sha256.into(),
        }
    }

    /// Return the `U...` public key when this transport key uses `nkey-ed25519`.
    pub fn as_nkey_ed25519(&self) -> Option<&str> {
        match self {
            Self::NkeyEd25519 { public_key } => Some(public_key),
            Self::Ed25519 { .. } | Self::Mtls { .. } => None,
        }
    }

    /// Validate canonical encoding and cryptographic well-formedness for this scheme.
    pub fn validate(&self) -> Result<(), ProtocolError> {
        match self {
            Self::NkeyEd25519 { public_key } => {
                let key = nkeys::KeyPair::from_public_key(public_key).map_err(|_| invalid())?;
                if key.key_pair_type() != nkeys::KeyPairType::User
                    || key.public_key() != *public_key
                {
                    return Err(invalid());
                }
                let (_, raw) = nkeys::from_public_key(public_key).map_err(|_| invalid())?;
                let verifying = VerifyingKey::from_bytes(&raw).map_err(|_| invalid())?;
                if verifying.is_weak() {
                    return Err(invalid());
                }
                Ok(())
            }
            Self::Ed25519 { public_key } => {
                let raw = canonical::<32>(public_key)?;
                let verifying = VerifyingKey::from_bytes(&raw).map_err(|_| invalid())?;
                if verifying.is_weak() {
                    return Err(invalid());
                }
                Ok(())
            }
            Self::Mtls { thumbprint_sha256 } => {
                canonical::<32>(thumbprint_sha256)?;
                Ok(())
            }
        }
    }
}

/// Direct service/device admission, signed by the installed identity key.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ProvisionedAdmission {
    /// Exact protocol format and signature domain.
    pub format: String,
    /// Selected Trellis installation.
    pub trellis_instance_id: String,
    /// Selected application transport audience.
    pub transport_audience: String,
    /// Installed identity-key identifier, never asserted public-key bytes.
    pub credential_id: String,
    /// Fresh process runtime nonce.
    pub runtime_id: String,
    /// Fresh ephemeral transport public key bound to this session.
    pub transport_public_key: TransportPublicKey,
    /// Unix issuance time.
    pub issued_at: i64,
    /// Short Unix expiry, at most sixty seconds after issuance.
    pub expires_at: i64,
}

/// Signed direct CONNECT credential; never a reusable bearer credential.
#[derive(Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SignedProvisionedAdmission {
    /// Authenticated CONNECT binding.
    pub credential: ProvisionedAdmission,
    /// Canonical Ed25519 signature by the installed identity key.
    pub signature: String,
}

impl ProvisionedAdmission {
    fn digest(&self) -> Result<[u8; 32], ProtocolError> {
        if self.format != PROVISIONED_ADMISSION_FORMAT_V1
            || self.transport_audience.is_empty()
            || self.transport_audience.len() > 256
            || self.transport_audience.trim() != self.transport_audience
            || self
                .transport_audience
                .chars()
                .any(|character| character.is_ascii_control())
            || self.issued_at < 0
            || self.expires_at <= self.issued_at
            || self.expires_at.saturating_sub(self.issued_at) > 60
        {
            return Err(invalid());
        }
        crate::model::parse_id(
            &self.trellis_instance_id,
            &[crate::model::IdKind::Installation],
        )
        .map_err(|_| invalid())?;
        canonical::<32>(&self.credential_id)?;
        canonical::<16>(&self.runtime_id)?;
        self.transport_public_key.validate()?;
        signed_json_digest(PROVISIONED_ADMISSION_FORMAT_V1, self)
    }
}

/// Sign a short-lived CONNECT proof with the provisioned identity key.
pub fn sign_provisioned_admission(
    credential: ProvisionedAdmission,
    identity_key: &SigningKey,
) -> Result<SignedProvisionedAdmission, ProtocolError> {
    let digest = credential.digest()?;
    Ok(SignedProvisionedAdmission {
        credential,
        signature: URL_SAFE_NO_PAD.encode(identity_key.sign(&digest).to_bytes()),
    })
}

/// Verify installed identity possession, selected scope, runtime key and time.
pub fn verify_provisioned_admission(
    bytes: &[u8],
    identity_public_key: &str,
    instance: &str,
    transport_audience: &str,
    transport_public_key: &TransportPublicKey,
    now: i64,
) -> Result<SignedProvisionedAdmission, ProtocolError> {
    if bytes.is_empty() || bytes.len() > 64 * 1024 {
        return Err(invalid());
    }
    let signed: SignedProvisionedAdmission = serde_json::from_slice(bytes)?;
    let body = &signed.credential;
    let digest = body.digest()?;
    if body.trellis_instance_id != instance
        || body.transport_audience != transport_audience
        || body.transport_public_key != *transport_public_key
        || body.issued_at > now.saturating_add(5)
        || body.expires_at <= now
    {
        return Err(invalid());
    }
    VerifyingKey::from_bytes(&canonical::<32>(identity_public_key)?)
        .map_err(|_| invalid())?
        .verify_strict(
            &digest,
            &Signature::from_bytes(&canonical::<64>(&signed.signature)?),
        )
        .map_err(|_| invalid())?;
    Ok(signed)
}

#[cfg(test)]
mod attachment_proof_tests {
    use super::*;

    #[test]
    fn exact_socket_proof_rejects_noncanonical_identity_and_expired_request() {
        let key = SigningKey::from_bytes(&[37; 32]);
        let public = URL_SAFE_NO_PAD.encode(key.verifying_key().as_bytes());
        let subject = admission_get_subject(&public).unwrap();
        let reply = format!("{}.reply", admission_inbox_prefix(&public).unwrap());
        let request = AdmissionGet {
            trellis_instance_id: "IN01JY0000000000000000000001".into(),
            runtime_id: URL_SAFE_NO_PAD.encode([8; 16]),
            session_public_key: public,
            attachment_id: "AT01JY0000000000000000000002".into(),
            request_nonce: URL_SAFE_NO_PAD.encode([7; 16]),
            issued_at: 100,
        };
        let signed = sign_admission_get(request.clone(), &subject, &reply, &key).unwrap();
        verify_admission_get(&signed, &subject, &reply, &request.trellis_instance_id, 100).unwrap();
        assert!(
            verify_admission_get(&signed, &subject, &reply, &request.trellis_instance_id, 131)
                .is_err()
        );
        for attachment in [
            "",
            "01jy0000000000000000000002",
            "00000000-0000-0000-0000-000000000002",
        ] {
            assert!(sign_admission_get(
                AdmissionGet {
                    attachment_id: attachment.into(),
                    ..request.clone()
                },
                &subject,
                &reply,
                &key
            )
            .is_err());
        }
        let mut swapped = signed;
        swapped.request.request_nonce = URL_SAFE_NO_PAD.encode([9; 16]);
        assert!(verify_admission_get(
            &swapped,
            &subject,
            &reply,
            &request.trellis_instance_id,
            100
        )
        .is_err());
    }
    #[test]
    fn unsigned_size_check_matches_the_signed_reply() {
        let key = SigningKey::from_bytes(&[37; 32]);
        let public = URL_SAFE_NO_PAD.encode(key.verifying_key().as_bytes());
        let response = AdmissionContext {
            format: crate::ADMISSION_GET_DOMAIN_V1.into(),
            issuer_key_id: URL_SAFE_NO_PAD.encode(Sha256::digest(key.verifying_key().as_bytes())),
            trellis_instance_id: "IN01JY0000000000000000000001".into(),
            transport_audience: "A".into(),
            runtime_id: URL_SAFE_NO_PAD.encode([8; 16]),
            request_nonce: URL_SAFE_NO_PAD.encode([7; 16]),
            request_subject: admission_get_subject(&public).unwrap(),
            reply_subject: format!("{}.reply", admission_inbox_prefix(&public).unwrap()),
            session_authority: "{}".into(),
            registry: serde_json::json!({ "attachmentId": "AT01JY0000000000000000000002" }),
            issued_at: 100,
            expires_at: 130,
        };
        let unsigned = serde_json::to_vec(&response).unwrap().len();
        let signed = sign_admission_context(response, &key).unwrap();
        assert_eq!(
            serde_json::to_vec(&signed).unwrap().len(),
            unsigned + SIGNED_ENVELOPE_BYTES
        );
    }
}

/// Private inbox namespace derived from the ephemeral session key.
pub fn admission_inbox_prefix(session_public_key: &str) -> Result<String, ProtocolError> {
    let key = canonical::<32>(session_public_key)?;
    Ok(format!(
        "_INBOX.trellis.{}",
        URL_SAFE_NO_PAD.encode(Sha256::digest(key))
    ))
}

/// Maximum signed own-context reply, including exact context and public registry.
pub const MAX_ADMISSION_RESPONSE_BYTES: usize = 2 * 1024 * 1024;

/// Ephemeral-key proof for the already admitted runtime's first context lookup.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AdmissionGet {
    /// Selected installation, authenticated again in the issuer reply.
    pub trellis_instance_id: String,
    /// Exact runtime nonce certified during admission.
    pub runtime_id: String,
    /// Canonical ephemeral Ed25519 public key, not a durable identity assertion.
    pub session_public_key: String,
    /// Exact physical socket attachment certified by the broker at CONNECT.
    pub attachment_id: String,
    /// Fresh canonical random 128-bit reply-correlation nonce.
    pub request_nonce: String,
    /// Unix signing time in seconds.
    pub issued_at: i64,
}

/// Bound request proof. Actual NATS subject and reply are transcript inputs.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SignedAdmissionGet {
    /// Exact requested runtime and nonce.
    pub request: AdmissionGet,
    /// Canonical Ed25519 signature over the domain-separated request transcript.
    pub signature: String,
}

/// Issuer-signed context installation response; no responder identity is trusted.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AdmissionContext {
    /// Exact proof domain and wire format.
    pub format: String,
    /// Pinned issuer lookup identity.
    pub issuer_key_id: String,
    /// Selected installation.
    pub trellis_instance_id: String,
    /// Selected transport audience.
    pub transport_audience: String,
    /// Ephemeral runtime owning the admitted attachment.
    pub runtime_id: String,
    /// Authenticated request nonce.
    pub request_nonce: String,
    /// Actual request subject.
    pub request_subject: String,
    /// Actual request reply inbox.
    pub reply_subject: String,
    /// Exact immutable UTF-8 signed context bytes, not a reconstructed projection.
    pub session_authority: String,
    /// Public signed catalog/provider/issuer material needed for installation.
    pub registry: serde_json::Value,
    /// Unix issuance seconds.
    pub issued_at: i64,
    /// Exclusive bounded installation-response deadline.
    pub expires_at: i64,
}

/// Signed own-context reply, verified before ordinary application I/O can resume.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SignedAdmissionContext {
    /// Exact reply contents.
    pub response: AdmissionContext,
    /// Canonical issuer Ed25519 signature.
    pub signature: String,
}

/// Derive the only own-introspection subject allowed to this ephemeral key.
pub fn admission_get_subject(session_public_key: &str) -> Result<String, ProtocolError> {
    let key = canonical::<32>(session_public_key)?;
    Ok(format!(
        "trellis.auth.admission.{}.get",
        URL_SAFE_NO_PAD.encode(Sha256::digest(key))
    ))
}

fn admission_get_digest(
    request: &AdmissionGet,
    subject: &str,
    reply: &str,
) -> Result<[u8; 32], ProtocolError> {
    canonical::<16>(&request.runtime_id)?;
    crate::authorization::validate_id(
        &request.attachment_id,
        "attachmentId",
        &[crate::model::IdKind::Attachment],
    )?;
    canonical::<16>(&request.request_nonce)?;
    if request.trellis_instance_id.is_empty()
        || request.trellis_instance_id.len() > 256
        || request.issued_at < 0
        || admission_get_subject(&request.session_public_key)? != subject
        || !reply.starts_with(&format!(
            "{}.",
            admission_inbox_prefix(&request.session_public_key)?
        ))
        || reply.is_empty()
        || reply.len() > 512
        || reply.split('.').any(|token| {
            token.is_empty() || token.contains(['*', '>']) || token.chars().any(char::is_whitespace)
        })
    {
        return Err(invalid());
    }
    signed_json_digest(
        crate::ADMISSION_GET_DOMAIN_V1,
        &serde_json::to_value((subject, reply, request)).map_err(|_| invalid())?,
    )
}

/// Sign a first-context request with the same key that proved the NATS nonce.
pub fn sign_admission_get(
    request: AdmissionGet,
    subject: &str,
    reply: &str,
    signer: &SigningKey,
) -> Result<SignedAdmissionGet, ProtocolError> {
    if URL_SAFE_NO_PAD.encode(signer.verifying_key().as_bytes()) != request.session_public_key {
        return Err(invalid());
    }
    let digest = admission_get_digest(&request, subject, reply)?;
    Ok(SignedAdmissionGet {
        request,
        signature: URL_SAFE_NO_PAD.encode(signer.sign(&digest).to_bytes()),
    })
}

/// Verify actual subject/reply, selected runtime, possession, and a 30-second window.
pub fn verify_admission_get(
    request: &SignedAdmissionGet,
    subject: &str,
    reply: &str,
    instance: &str,
    now: i64,
) -> Result<(), ProtocolError> {
    if request.request.trellis_instance_id != instance
        || request.request.issued_at > now.saturating_add(5)
        || now.saturating_sub(request.request.issued_at) > 30
    {
        return Err(invalid());
    }
    let digest = admission_get_digest(&request.request, subject, reply)?;
    let key = VerifyingKey::from_bytes(&canonical::<32>(&request.request.session_public_key)?)
        .map_err(|_| invalid())?;
    key.verify_strict(
        &digest,
        &Signature::from_bytes(&canonical::<64>(&request.signature)?),
    )
    .map_err(|_| invalid())
}

/// Bytes a signature adds around a reply: `{"response":…,"signature":"…"}`
/// with an 86-character base64url Ed25519 signature.
const SIGNED_ENVELOPE_BYTES: usize = r#"{"response":,"signature":""}"#.len() + 86;

/// Check an unsigned reply against every limit that signing enforces, without
/// canonicalizing or signing it. The installation uses this to reject an
/// authority whose first reply could never be delivered.
pub fn check_admission_context(response: &AdmissionContext) -> Result<(), ProtocolError> {
    validate_admission_context(response)?;
    let bytes = serde_json::to_vec(response).map_err(|_| invalid())?.len();
    if bytes.saturating_add(SIGNED_ENVELOPE_BYTES) > MAX_ADMISSION_RESPONSE_BYTES {
        return Err(invalid());
    }
    Ok(())
}

fn validate_admission_context(response: &AdmissionContext) -> Result<(), ProtocolError> {
    canonical::<16>(&response.runtime_id)?;
    canonical::<16>(&response.request_nonce)?;
    if response.format != crate::ADMISSION_GET_DOMAIN_V1
        || response.issuer_key_id.is_empty()
        || response.trellis_instance_id.is_empty()
        || response.transport_audience.is_empty()
        || response.transport_audience.len() > 1024
        || response.transport_audience.trim() != response.transport_audience
        || response
            .transport_audience
            .chars()
            .any(|character| character.is_ascii_control())
        || response.issued_at < 0
        || response.expires_at <= response.issued_at
        || response.expires_at - response.issued_at > 30
        || response.session_authority.is_empty()
        || response.session_authority.len() > crate::MAX_SESSION_AUTHORITY_BYTES
    {
        return Err(invalid());
    }
    Ok(())
}

fn admission_context_digest(response: &AdmissionContext) -> Result<[u8; 32], ProtocolError> {
    validate_admission_context(response)?;
    let value = serde_json::to_value(response).map_err(|_| invalid())?;
    if serde_json::to_vec(&value).map_err(|_| invalid())?.len() > MAX_ADMISSION_RESPONSE_BYTES {
        return Err(invalid());
    }
    signed_json_digest(crate::ADMISSION_GET_DOMAIN_V1, &value)
}

/// Sign exact committed context bytes and public registry for a proven request.
pub fn sign_admission_context(
    response: AdmissionContext,
    signer: &SigningKey,
) -> Result<SignedAdmissionContext, ProtocolError> {
    if response.issuer_key_id
        != URL_SAFE_NO_PAD.encode(Sha256::digest(signer.verifying_key().as_bytes()))
    {
        return Err(invalid());
    }
    check_admission_context(&response)?;
    let digest = admission_context_digest(&response)?;
    Ok(SignedAdmissionContext {
        response,
        signature: URL_SAFE_NO_PAD.encode(signer.sign(&digest).to_bytes()),
    })
}

/// Verify an installation reply against the pinned issuer and original request.
pub fn verify_admission_context(
    bytes: &[u8],
    issuer: &AuthorityIssuerKey,
    request: &AdmissionGet,
    subject: &str,
    reply: &str,
    transport_audience: &str,
    now: i64,
) -> Result<SignedAdmissionContext, ProtocolError> {
    if bytes.is_empty() || bytes.len() > MAX_ADMISSION_RESPONSE_BYTES {
        return Err(invalid());
    }
    admission_get_digest(request, subject, reply)?;
    let signed: SignedAdmissionContext = serde_json::from_slice(bytes).map_err(|_| invalid())?;
    let response = &signed.response;
    if issuer.state != AuthorityIssuerState::Active
        || response.issuer_key_id != issuer.key_id
        || response.trellis_instance_id != request.trellis_instance_id
        || response.transport_audience != transport_audience
        || response.runtime_id != request.runtime_id
        || response.request_nonce != request.request_nonce
        || response
            .registry
            .get("attachmentId")
            .and_then(serde_json::Value::as_str)
            != Some(request.attachment_id.as_str())
        || response.request_subject != subject
        || response.reply_subject != reply
        || response.issued_at > now.saturating_add(5)
        || response.expires_at <= now
    {
        return Err(invalid());
    }
    let digest = admission_context_digest(response)?;
    issuer
        .verifying_key()?
        .verify_strict(
            &digest,
            &Signature::from_bytes(&canonical::<64>(&signed.signature)?),
        )
        .map_err(|_| invalid())?;
    let context = crate::parse_session_authority(
        response.session_authority.as_bytes(),
        crate::MAX_SESSION_AUTHORITY_BYTES,
    )?;
    if context.unsigned.runtime_id != request.runtime_id
        || context.unsigned.session_public_key != request.session_public_key
        || context.unsigned.trellis_instance_id != request.trellis_instance_id
        || context.unsigned.transport_audience != transport_audience
        || response.expires_at > context.unsigned.expires_at
    {
        return Err(invalid());
    }
    Ok(signed)
}

/// User app binding certified by Auth, never an asserted NATS permission set.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "bindingKind", rename_all = "camelCase", deny_unknown_fields)]
pub enum OAuthAdmissionBinding {
    /// Browser State and consent identity at the approved callback origin.
    Browser {
        /// Exact approved app origin.
        #[serde(rename = "browserOrigin")]
        browser_origin: String,
    },
    /// Native consent identity bound to the durable DPoP key.
    Native {
        /// RFC 7638 P-256 key thumbprint.
        #[serde(rename = "nativeDpopJkt")]
        native_dpop_jkt: String,
    },
}

/// Immutable Auth-certified association of an OAuth grant and an ephemeral key.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OAuthAdmission {
    /// Exact accepted wire format and signature domain.
    pub format: String,
    /// Pinned issuer lookup identity, not a trust anchor.
    pub issuer_key_id: String,
    /// Selected installation.
    pub trellis_instance_id: String,
    /// Selected transport audience.
    pub transport_audience: String,
    /// Authoritative OAuth authorization.
    pub oauth_grant_id: String,
    /// Engine-owned rotating refresh family.
    pub refresh_family_id: String,
    /// Authoritative user login.
    pub login_session_id: String,
    /// Stable user identity.
    pub principal_id: String,
    /// Approved client identity.
    pub client_id: String,
    /// Approved browser or native binding.
    pub binding: OAuthAdmissionBinding,
    /// RFC 7638 durable P-256 key thumbprint.
    pub persistent_dpop_jkt: String,
    /// Canonical 128-bit runtime nonce.
    pub runtime_id: String,
    /// Scheme-tagged ephemeral transport public key bound to this admission.
    pub transport_public_key: TransportPublicKey,
    /// Unix issuance seconds.
    pub issued_at: i64,
    /// Inclusive Unix validity start.
    pub not_before: i64,
    /// Exclusive Unix validity end.
    pub expires_at: i64,
}

/// Signed OAuth admission credential, kept in process memory only.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SignedOAuthAdmission {
    /// Authenticated fields.
    pub credential: OAuthAdmission,
    /// Canonical base64url Ed25519 signature.
    pub signature: String,
}

fn invalid() -> ProtocolError {
    authorization_error(
        AuthorizationErrorCode::InvalidFormat,
        [],
        "invalid OAuth admission",
    )
}

fn canonical<const N: usize>(value: &str) -> Result<[u8; N], ProtocolError> {
    let bytes: [u8; N] = URL_SAFE_NO_PAD
        .decode(value)
        .map_err(|_| invalid())?
        .try_into()
        .map_err(|_| invalid())?;
    if URL_SAFE_NO_PAD.encode(bytes) != value {
        return Err(invalid());
    }
    Ok(bytes)
}

impl OAuthAdmission {
    fn validate(&self) -> Result<(), ProtocolError> {
        if self.format != OAUTH_ADMISSION_FORMAT_V1
            || self.client_id.is_empty()
            || self.client_id.len() > 2048
            || self.refresh_family_id.is_empty()
            || self.refresh_family_id.len() > 256
            || self.transport_audience.is_empty()
            || self.transport_audience.len() > 1024
            || self.transport_audience.trim() != self.transport_audience
            || self
                .transport_audience
                .chars()
                .any(|character| character.is_ascii_control())
            || self.issued_at < 0
            || self.not_before < self.issued_at
            || self.expires_at <= self.not_before
        {
            return Err(invalid());
        }
        for id in [
            &self.trellis_instance_id,
            &self.oauth_grant_id,
            &self.login_session_id,
            &self.principal_id,
        ] {
            crate::model::Ulid::parse(id).map_err(|_| invalid())?;
        }
        canonical::<32>(&self.issuer_key_id)?;
        canonical::<32>(&self.persistent_dpop_jkt)?;
        canonical::<16>(&self.runtime_id)?;
        self.transport_public_key.validate()?;
        match &self.binding {
            OAuthAdmissionBinding::Native { native_dpop_jkt }
                if native_dpop_jkt == &self.persistent_dpop_jkt => {}
            OAuthAdmissionBinding::Browser { browser_origin } => {
                let origin = url::Url::parse(browser_origin).map_err(|_| invalid())?;
                let loopback =
                    matches!(origin.host_str(), Some("localhost" | "127.0.0.1" | "[::1]"));
                if origin.origin().ascii_serialization() != *browser_origin
                    || (origin.scheme() != "https" && !(loopback && origin.scheme() == "http"))
                {
                    return Err(invalid());
                }
            }
            _ => return Err(invalid()),
        }
        Ok(())
    }
}

/// Sign a grant-to-runtime association using the current Auth issuer.
pub fn sign_oauth_admission(
    credential: OAuthAdmission,
    issuer: &SigningKey,
) -> Result<SignedOAuthAdmission, ProtocolError> {
    credential.validate()?;
    let digest = URL_SAFE_NO_PAD.encode(Sha256::digest(issuer.verifying_key().as_bytes()));
    if credential.issuer_key_id != digest {
        return Err(invalid());
    }
    let signature = URL_SAFE_NO_PAD.encode(
        issuer
            .sign(&signed_json_digest(OAUTH_ADMISSION_FORMAT_V1, &credential)?)
            .to_bytes(),
    );
    Ok(SignedOAuthAdmission {
        credential,
        signature,
    })
}

/// Decode and verify an admission credential against selected, pinned trust.
/// Current login/grant/family policy must still be checked by Auth afterwards.
pub fn verify_oauth_admission(
    bytes: &[u8],
    issuer: &AuthorityIssuerKey,
    instance: &str,
    transport_audience: &str,
    transport_public_key: &TransportPublicKey,
    now: i64,
    maximum_lifetime_seconds: u32,
) -> Result<SignedOAuthAdmission, ProtocolError> {
    if bytes.len() > 16 * 1024 || maximum_lifetime_seconds == 0 {
        return Err(invalid());
    }
    let signed: SignedOAuthAdmission = serde_json::from_slice(bytes)?;
    let body = &signed.credential;
    body.validate()?;
    if issuer.state != AuthorityIssuerState::Active
        || body.issuer_key_id != issuer.key_id
        || body.trellis_instance_id != instance
        || body.transport_audience != transport_audience
        || body.transport_public_key != *transport_public_key
        || now.saturating_add(5) < body.not_before
        || now >= body.expires_at
        || body.expires_at - body.not_before > i64::from(maximum_lifetime_seconds)
    {
        return Err(authorization_error(
            AuthorizationErrorCode::ScopeMismatch,
            [],
            "OAuth admission outside selected scope or validity",
        ));
    }
    issuer
        .verifying_key()?
        .verify_strict(
            &signed_json_digest(OAUTH_ADMISSION_FORMAT_V1, body)?,
            &Signature::from_bytes(&canonical::<64>(&signed.signature)?),
        )
        .map_err(|_| {
            authorization_error(
                AuthorizationErrorCode::InvalidSignature,
                [],
                "invalid admission signature",
            )
        })?;
    Ok(signed)
}
