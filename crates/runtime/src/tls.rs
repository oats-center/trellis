//! Inspection of installation TLS certificates for operator and user warnings.

pub use trellis_bootstrap::{inspect_certificate, CertificateError, CertificateSummary};

/// Certificate identities reported while serving Trellis-generated TLS.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct GeneratedTlsNotice {
    /// The installation CA users must trust.
    pub ca: CertificateSummary,
    /// The application listener's current leaf certificate.
    pub leaf: Option<CertificateSummary>,
}

impl GeneratedTlsNotice {
    /// Reads the generated CA named by `config` and the leaf `transport` serves.
    ///
    /// Returns `None` when the installation does not use Trellis-generated TLS.
    ///
    /// # Errors
    ///
    /// Returns [`CertificateError`] when a configured certificate cannot be read.
    pub fn from_config(
        config: &crate::RuntimeConfig,
        transport: &crate::ListenerTransport,
    ) -> Result<Option<Self>, CertificateError> {
        let Some(ca) = config
            .tls
            .as_ref()
            .and_then(|tls| tls.generated_ca_certificate.as_deref())
        else {
            return Ok(None);
        };
        let leaf = match transport {
            crate::ListenerTransport::Tls {
                certificate_chain, ..
            } => Some(inspect_certificate(certificate_chain)?),
            _ => None,
        };
        Ok(Some(Self {
            ca: inspect_certificate(ca)?,
            leaf,
        }))
    }

    /// Logs the always-on operator warning for a private generated CA.
    pub fn warn(&self) {
        let format = time::format_description::well_known::Rfc3339;
        let leaf_expires = self
            .leaf
            .as_ref()
            .and_then(|leaf| leaf.not_after.format(&format).ok());
        tracing::warn!(
            security_event = "generated_tls_in_use",
            ca_sha256_fingerprint = %self.ca.sha256_fingerprint,
            leaf_not_after = leaf_expires.as_deref().unwrap_or("not served by this listener"),
            "Trellis is serving certificates it generated itself, which suit \
            development only. Browsers and clients ask before accepting them; \
            accept only if the issuing CA has this fingerprint. Trellis renews \
            the certificate itself before it expires."
        );
    }
}

/// Whether `transport` serves a certificate issued by the Trellis-generated
/// installation CA, so browser users see the not-for-production banner.
pub(crate) fn serves_generated_certificate(
    config: &crate::RuntimeConfig,
    transport: &crate::ListenerTransport,
) -> bool {
    config
        .tls
        .as_ref()
        .is_some_and(|tls| tls.generated_ca_certificate.is_some())
        && matches!(transport, crate::ListenerTransport::Tls { .. })
}

/// PostgreSQL advisory transaction lock key for coordinating generated TLS across replicas.
const GENERATED_TLS_LOCK_KEY: i64 = 0x5452_454c_544c_5301;

/// Synchronizes `generated` installation TLS material through `trellis_platform.installation`
/// so all active-active replicas serve the exact same generated CA and leaf certificate.
///
/// The private keys are stored AEAD-sealed in PostgreSQL (`sealed_ca_private_key`,
/// `sealed_leaf_private_key`) and re-sealed automatically by `rotate-storage-key`.
pub(crate) async fn sync_generated_tls_from_postgres(
    store: &crate::platform::auth::PostgresAuthorizationStore,
    tls_dir: &std::path::Path,
    ca_name: &str,
    hosts: &[String],
    renew_within: time::Duration,
) -> Result<(), crate::supervisor::RuntimeError> {
    use crate::platform::auth::queries::installation::{
        load_generated_tls, store_generated_tls, StoredGeneratedTls,
    };

    let mut normalized_hosts = hosts.to_vec();
    normalized_hosts.sort();
    normalized_hosts.dedup();
    let wanted_hosts_json = serde_json::json!(normalized_hosts);
    let now = crate::clock::unix_now();
    let renew_cutoff = now.saturating_add(renew_within.whole_seconds());

    let tls_dir_owned = tls_dir.to_path_buf();
    let winning = store
        .transaction(
            "sync_generated_tls",
            |tx: &mut crate::platform::auth::postgres::PgTx<'_>| {
                let wanted_hosts_json = wanted_hosts_json.clone();
                let ca_name = ca_name.to_owned();
                let normalized_hosts = normalized_hosts.clone();
                let tls_dir_owned = tls_dir_owned.clone();
                Box::pin(async move {
                    sqlx::query("SELECT pg_advisory_xact_lock($1)")
                        .bind(GENERATED_TLS_LOCK_KEY)
                        .execute(tx.conn())
                        .await?;
                    let existing = load_generated_tls(tx.conn()).await?;
                    let temp = tempfile::tempdir()
                        .map_err(|_| crate::platform::auth::AuthError::Unavailable)?;
                    if let Some(stored) = &existing {
                        if stored.tls_hosts_json == wanted_hosts_json
                            && stored.tls_ca_not_after > renew_cutoff
                        {
                            let leaf_key = String::from_utf8(store.unseal_bytes(
                                "generated_tls_leaf",
                                "installation",
                                &stored.sealed_leaf_private_key,
                            )?)
                            .map_err(|_| crate::platform::auth::AuthError::Unavailable)?;
                            if stored.tls_leaf_not_after > renew_cutoff {
                                return Ok((
                                    stored.ca_certificate_pem.clone(),
                                    stored.leaf_certificate_pem.clone(),
                                    leaf_key,
                                ));
                            }
                            // The issuer checks SAN continuity against the previous leaf.
                            // A missing leaf would cause a fresh trust root to be issued.
                            let ca_key = store.unseal_bytes(
                                "generated_tls_ca",
                                "installation",
                                &stored.sealed_ca_private_key,
                            )?;
                            for (name, bytes) in [
                                ("ca.crt", stored.ca_certificate_pem.as_bytes()),
                                ("ca.key", ca_key.as_slice()),
                                ("trellis.crt", stored.leaf_certificate_pem.as_bytes()),
                                ("trellis.key", leaf_key.as_bytes()),
                            ] {
                                trellis_bootstrap::write_private_file(
                                    temp.path().join(name),
                                    bytes,
                                )
                                .map_err(|_| crate::platform::auth::AuthError::Unavailable)?;
                            }
                        }
                    } else {
                        for name in ["ca.crt", "ca.key", "trellis.crt", "trellis.key"] {
                            let src = tls_dir_owned.join(name);
                            if src.is_file() {
                                std::fs::copy(&src, temp.path().join(name))
                                    .map_err(|_| crate::platform::auth::AuthError::Unavailable)?;
                            }
                        }
                    }
                    let generated = trellis_bootstrap::ensure_generated_tls(
                        temp.path(),
                        &ca_name,
                        &normalized_hosts,
                        renew_within,
                    )
                    .map_err(|e| crate::platform::auth::AuthError::Invalid(e.to_string()))?;

                    let ca_pem = std::fs::read_to_string(&generated.ca_certificate)
                        .map_err(|_| crate::platform::auth::AuthError::Unavailable)?;
                    let ca_key_pem = std::fs::read_to_string(temp.path().join("ca.key"))
                        .map_err(|_| crate::platform::auth::AuthError::Unavailable)?;
                    let leaf_pem = std::fs::read_to_string(&generated.certificate_chain)
                        .map_err(|_| crate::platform::auth::AuthError::Unavailable)?;
                    let leaf_key_pem = std::fs::read_to_string(&generated.private_key)
                        .map_err(|_| crate::platform::auth::AuthError::Unavailable)?;
                    let ca_summary = inspect_certificate(&generated.ca_certificate)
                        .map_err(|e| crate::platform::auth::AuthError::Invalid(e.to_string()))?;

                    let sealed_ca_key = store.seal_bytes(
                        "generated_tls_ca",
                        "installation",
                        ca_key_pem.as_bytes(),
                    )?;
                    let sealed_leaf_key = store.seal_bytes(
                        "generated_tls_leaf",
                        "installation",
                        leaf_key_pem.as_bytes(),
                    )?;
                    let stored = StoredGeneratedTls {
                        ca_certificate_pem: ca_pem.clone(),
                        sealed_ca_private_key: sealed_ca_key,
                        leaf_certificate_pem: leaf_pem.clone(),
                        sealed_leaf_private_key: sealed_leaf_key,
                        tls_hosts_json: wanted_hosts_json,
                        tls_leaf_not_after: generated.not_after.unix_timestamp(),
                        tls_ca_not_after: ca_summary.not_after.unix_timestamp(),
                        tls_revision: existing.map_or(1, |s| s.tls_revision),
                    };
                    store_generated_tls(tx.conn(), &stored, now).await?;
                    Ok((ca_pem, leaf_pem, leaf_key_pem))
                })
            },
        )
        .await
        .map_err(|e| crate::supervisor::RuntimeError::Platform(e.to_string()))?;

    let (ca_pem, leaf_pem, leaf_key_pem) = winning;
    std::fs::create_dir_all(tls_dir)
        .map_err(|e| crate::supervisor::RuntimeError::Platform(e.to_string()))?;
    write_tls_file(&tls_dir.join("ca.crt"), &ca_pem, false)?;
    write_tls_file(&tls_dir.join("trellis.key"), &leaf_key_pem, true)?;
    write_tls_file(&tls_dir.join("trellis.crt"), &leaf_pem, false)?;
    Ok(())
}

fn write_tls_file(
    path: &std::path::Path,
    content: &str,
    private: bool,
) -> Result<(), crate::supervisor::RuntimeError> {
    use std::io::Write as _;
    if std::fs::read(path).is_ok_and(|current| current == content.as_bytes()) {
        return Ok(());
    }
    let write = || -> std::io::Result<()> {
        let mut file =
            tempfile::NamedTempFile::new_in(path.parent().unwrap_or(std::path::Path::new(".")))?;
        file.write_all(content.as_bytes())?;
        #[cfg(unix)]
        if !private {
            use std::os::unix::fs::PermissionsExt as _;
            file.as_file()
                .set_permissions(std::fs::Permissions::from_mode(0o644))?;
        }
        file.persist(path)?;
        Ok(())
    };
    write().map_err(|e| crate::supervisor::RuntimeError::Platform(e.to_string()))
}
