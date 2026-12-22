//! Bounded public material reads. Trust, caching and revocations belong to the
//! connected authority owner, not to individual reads or per-context watchers.

use async_nats::jetstream;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use trellis_protocol::{
    parse_session_authority, AuthenticatedCatalog, AuthenticatedProviderCertificate,
    SignedCatalogSnapshot, SignedIssuerRotation, SignedProviderCertificate, SignedSessionAuthority,
    VerifiedSessionAuthority, MAX_ADMISSION_RESPONSE_BYTES, MAX_SESSION_AUTHORITY_BYTES,
};

use super::super::TrellisClientError;

pub(crate) const MATERIAL_BUCKET: &str = "TRELLIS_AUTH_MATERIAL";
pub(crate) const REVOCATION_BUCKET: &str = "TRELLIS_AUTH_REVOCATIONS";

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) enum MaterialKind {
    Authority,
    Catalog,
    Provider,
}

/// Immutable bytes decoded and content-address checked, but not issuer-trusted.
#[derive(Clone, Debug)]
pub(crate) enum UnverifiedMaterial {
    Authority(Box<SignedSessionAuthority>),
    Catalog(SignedCatalogSnapshot),
    Provider(SignedProviderCertificate),
}

/// Material the authority owner authenticated once against its issuer; each
/// use rechecks only issuer revocation, trust scope and validity time.
#[derive(Clone, Debug)]
pub(crate) enum RegistryMaterial {
    Authority {
        signed: Box<SignedSessionAuthority>,
        // Only a successful live verification can fill this slot. Retained
        // events still require their own authenticated publication cutoff.
        live: tokio::sync::OnceCell<std::sync::Arc<VerifiedSessionAuthority>>,
    },
    Catalog(std::sync::Arc<AuthenticatedCatalog>),
    Provider(std::sync::Arc<AuthenticatedProviderCertificate>),
}

impl UnverifiedMaterial {
    pub(crate) fn issuer_key_id(&self) -> &str {
        match self {
            Self::Authority(authority) => &authority.unsigned.issuer_key_id,
            Self::Catalog(catalog) => &catalog.issuer_key_id,
            Self::Provider(certificate) => &certificate.issuer_key_id,
        }
    }
}

/// Stateless network adapter. Each read uses the owner's leased attachment;
/// a resolver cannot accidentally retain a superseded physical connection.
#[derive(Clone, Debug, Default)]
pub(crate) struct AuthorizationRegistryReader;

impl AuthorizationRegistryReader {
    pub(crate) async fn material(
        client: &async_nats::Client,
        kind: MaterialKind,
        digest: &str,
        inline: Option<&[u8]>,
    ) -> Result<Option<UnverifiedMaterial>, TrellisClientError> {
        let decoded = URL_SAFE_NO_PAD.decode(digest).map_err(|_| {
            TrellisClientError::AuthorizationUnavailable("invalid material digest".into())
        })?;
        if decoded.len() != 32 || URL_SAFE_NO_PAD.encode(decoded) != digest {
            return Err(TrellisClientError::AuthorizationUnavailable(
                "invalid material digest".into(),
            ));
        }
        let (prefix, maximum_bytes) = match kind {
            MaterialKind::Authority => ("context", MAX_SESSION_AUTHORITY_BYTES),
            MaterialKind::Catalog => ("api", MAX_ADMISSION_RESPONSE_BYTES),
            MaterialKind::Provider => ("provider", MAX_ADMISSION_RESPONSE_BYTES),
        };
        let fetched;
        let bytes = if let Some(bytes) = inline {
            bytes
        } else {
            let Some(value) =
                Self::read(client, &format!("{prefix}.{digest}"), maximum_bytes).await?
            else {
                return Ok(None);
            };
            fetched = value;
            &fetched
        };
        let material = match kind {
            MaterialKind::Authority => UnverifiedMaterial::Authority(Box::new(
                parse_session_authority(bytes, maximum_bytes)?,
            )),
            MaterialKind::Catalog => UnverifiedMaterial::Catalog(serde_json::from_slice(bytes)?),
            MaterialKind::Provider => UnverifiedMaterial::Provider(serde_json::from_slice(bytes)?),
        };
        let actual = match &material {
            UnverifiedMaterial::Authority(authority) => authority.digest()?,
            UnverifiedMaterial::Catalog(catalog) => catalog.digest()?,
            UnverifiedMaterial::Provider(certificate) => certificate.digest()?,
        };
        if actual != digest {
            return Err(TrellisClientError::AuthorizationUnavailable(
                "verification material digest mismatch".into(),
            ));
        }
        Ok(Some(material))
    }

    pub(crate) async fn rotation(
        client: &async_nats::Client,
        sequence: u64,
    ) -> Result<Option<SignedIssuerRotation>, TrellisClientError> {
        Self::read(
            client,
            &format!("rotation.{sequence}"),
            MAX_SESSION_AUTHORITY_BYTES,
        )
        .await?
        .map(|bytes| serde_json::from_slice(&bytes).map_err(TrellisClientError::from))
        .transpose()
    }

    async fn read(
        client: &async_nats::Client,
        key: &str,
        maximum_bytes: usize,
    ) -> Result<Option<Vec<u8>>, TrellisClientError> {
        // Bind the known material stream locally on the lease's socket.
        // A Stream owns its Client, so retaining it on the shared authority
        // owner would pin a superseded generation. No STREAM.INFO is needed.
        let stream = jetstream::new(client.clone())
            .get_stream_no_info(format!("KV_{MATERIAL_BUCKET}"))
            .await
            .map_err(|_| {
                TrellisClientError::AuthorizationUnavailable(
                    "verification registry unavailable".into(),
                )
            })?;
        let subject = format!("$KV.{MATERIAL_BUCKET}.{key}");
        let message = match stream.get_last_raw_message_by_subject(&subject).await {
            Ok(message) => message,
            Err(error)
                if error.kind() == jetstream::stream::LastRawMessageErrorKind::NoMessageFound =>
            {
                return Ok(None);
            }
            Err(_) => {
                return Err(TrellisClientError::AuthorizationUnavailable(
                    "verification registry read failed".into(),
                ))
            }
        };
        if message.subject.as_str() != subject {
            return Err(TrellisClientError::AuthorizationUnavailable(
                "verification registry subject mismatch".into(),
            ));
        }
        // Preserve KV deletion semantics when reading the underlying stream.
        if matches!(
            message.headers.get("KV-Operation").map(|v| v.as_str()),
            Some("DEL" | "PURGE")
        ) || message
            .headers
            .get(async_nats::header::NATS_MARKER_REASON)
            .is_some()
        {
            return Ok(None);
        }
        if message.payload.is_empty() || message.payload.len() > maximum_bytes {
            return Err(TrellisClientError::AuthorizationUnavailable(
                "verification material exceeds size budget".into(),
            ));
        }
        Ok(Some(message.payload.to_vec()))
    }
}
