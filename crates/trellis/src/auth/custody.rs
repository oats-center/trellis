//! Pluggable native OAuth credential custody contract and built-in disk and
//! in-memory implementations.
//!
//! Private DPoP signing keys are never exposed by [`NativeOAuthCustodyLease`].

use std::{
    io,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use p256::ecdsa::{signature::Signer, Signature, SigningKey};

use crate::client::RuntimeAuthorizationTrust;

use super::oauth_store::{
    NativeCredentialLease, NativeCredentialScope, NativeOAuthGrant, NativeRetainedAdmission,
};

/// Exclusive lease over one native OAuth credential family.
///
/// Implementations must hold exclusive ownership across read, token exchange,
/// and commit; durably persist the spent marker before [`Self::begin_rotation`]
/// returns; and never expose private DPoP signing material.
pub trait NativeOAuthCustodyLease: Send {
    /// Exact selected identity for this locked credential.
    fn scope(&self) -> &NativeCredentialScope;

    /// Restore previously persisted installation trust, or pin `initial` on first use.
    fn restore_trust(
        &mut self,
        initial: &RuntimeAuthorizationTrust,
    ) -> io::Result<RuntimeAuthorizationTrust>;

    /// Persist authenticated same-installation successor trust without lowering the floor.
    fn retain_trust(&mut self, trust: &RuntimeAuthorizationTrust) -> io::Result<()>;

    /// Public RFC 7517 P-256 JWK (`kty`, `crv`, `x`, `y` only; never includes `d`).
    fn public_jwk(&self) -> serde_json::Value;

    /// Sign a DPoP JWS signing input and return the 64-byte IEEE P1363 signature (`r || s`).
    fn sign_dpop(&self, signing_input: &[u8]) -> [u8; 64];

    /// Durably mark the current refresh token spent before network I/O and return it.
    fn begin_rotation(&mut self) -> io::Result<String>;

    /// Clear the spent marker after a rotation was refused before the issuer consumed it.
    fn abandon_rotation(&mut self) -> io::Result<()>;

    /// Durably retain an unsubmitted successor refresh token and clear the spent marker.
    fn retain_rotated_token(&mut self, token: String) -> io::Result<()>;

    /// Atomically install a verified OAuth grant without allowing principal switches.
    fn install(&mut self, grant: NativeOAuthGrant) -> io::Result<()>;

    /// Return the latest retained short-lived admission if no rotation is unresolved.
    fn retained_admission(&self) -> Option<NativeRetainedAdmission> {
        None
    }

    /// Atomically install a verified OAuth grant alongside its short-lived admission.
    fn install_admitted(
        &mut self,
        grant: NativeOAuthGrant,
        admission: NativeRetainedAdmission,
    ) -> io::Result<()> {
        let _ = admission;
        self.install(grant)
    }
}

/// Acquisition factory for exclusive [`NativeOAuthCustodyLease`] instances.
pub trait NativeOAuthCustody: Send + Sync {
    /// Acquire exclusive custody for `scope`, failing with [`io::ErrorKind::WouldBlock`]
    /// when another holder already owns the credential family.
    fn acquire(&self, scope: NativeCredentialScope)
        -> io::Result<Box<dyn NativeOAuthCustodyLease>>;
}

impl<T: NativeOAuthCustody + ?Sized> NativeOAuthCustody for Arc<T> {
    fn acquire(
        &self,
        scope: NativeCredentialScope,
    ) -> io::Result<Box<dyn NativeOAuthCustodyLease>> {
        (**self).acquire(scope)
    }
}

impl NativeOAuthCustodyLease for NativeCredentialLease {
    fn scope(&self) -> &NativeCredentialScope {
        NativeCredentialLease::scope(self)
    }

    fn restore_trust(
        &mut self,
        initial: &RuntimeAuthorizationTrust,
    ) -> io::Result<RuntimeAuthorizationTrust> {
        NativeCredentialLease::restore_trust(self, initial)
    }

    fn retain_trust(&mut self, trust: &RuntimeAuthorizationTrust) -> io::Result<()> {
        NativeCredentialLease::retain_trust(self, trust)
    }

    fn public_jwk(&self) -> serde_json::Value {
        NativeCredentialLease::public_jwk(self)
    }

    fn sign_dpop(&self, signing_input: &[u8]) -> [u8; 64] {
        NativeCredentialLease::sign_dpop(self, signing_input)
    }

    fn begin_rotation(&mut self) -> io::Result<String> {
        NativeCredentialLease::begin_rotation(self)
    }

    fn abandon_rotation(&mut self) -> io::Result<()> {
        NativeCredentialLease::abandon_rotation(self)
    }

    fn retain_rotated_token(&mut self, token: String) -> io::Result<()> {
        NativeCredentialLease::retain_rotated_token(self, token)
    }

    fn install(&mut self, grant: NativeOAuthGrant) -> io::Result<()> {
        NativeCredentialLease::install(self, grant)
    }

    fn retained_admission(&self) -> Option<NativeRetainedAdmission> {
        NativeCredentialLease::retained_admission(self)
    }

    fn install_admitted(
        &mut self,
        grant: NativeOAuthGrant,
        admission: NativeRetainedAdmission,
    ) -> io::Result<()> {
        NativeCredentialLease::install_admitted(self, grant, admission)
    }
}

/// Persistent owner-only disk custody backed by [`NativeCredentialLease`] with
/// non-blocking exclusive cross-process locking (`0o700` dir, `0o600` files,
/// symlink refusal, atomic fsync-rename commits).
#[derive(Clone, Debug)]
pub struct FileNativeOAuthCustody {
    directory: PathBuf,
}

impl FileNativeOAuthCustody {
    /// Create a persistent disk custody rooted at an absolute owner-only `directory`.
    pub fn new(directory: impl Into<PathBuf>) -> Self {
        Self {
            directory: directory.into(),
        }
    }

    /// Resolve the default per-user state directory for `app_name`
    /// (`$XDG_STATE_HOME/<app>/oauth` on Linux, `~/Library/Application Support/<app>/oauth`
    /// on macOS, `%LOCALAPPDATA%\<app>\oauth` on Windows).
    pub fn default_directory(app_name: &str) -> io::Result<PathBuf> {
        let clean = app_name.trim();
        if clean.is_empty()
            || clean == "."
            || clean == ".."
            || clean.contains('/')
            || clean.contains('\\')
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "app_name must be a single path segment",
            ));
        }
        #[cfg(target_os = "macos")]
        {
            let home = std::env::var_os("HOME").ok_or_else(|| {
                io::Error::new(io::ErrorKind::NotFound, "HOME environment variable unset")
            })?;
            return Ok(PathBuf::from(home)
                .join("Library")
                .join("Application Support")
                .join(clean)
                .join("oauth"));
        }
        #[cfg(target_os = "windows")]
        {
            let local = std::env::var_os("LOCALAPPDATA").ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::NotFound,
                    "LOCALAPPDATA environment variable unset",
                )
            })?;
            return Ok(PathBuf::from(local).join(clean).join("oauth"));
        }
        #[cfg(all(not(target_os = "macos"), not(target_os = "windows")))]
        {
            let base =
                if let Some(xdg) = std::env::var_os("XDG_STATE_HOME").filter(|v| !v.is_empty()) {
                    PathBuf::from(xdg)
                } else {
                    let home = std::env::var_os("HOME").ok_or_else(|| {
                        io::Error::new(io::ErrorKind::NotFound, "HOME environment variable unset")
                    })?;
                    PathBuf::from(home).join(".local").join("state")
                };
            Ok(base.join(clean).join("oauth"))
        }
    }

    /// Return the configured custody directory.
    pub fn directory(&self) -> &Path {
        &self.directory
    }
}

impl NativeOAuthCustody for FileNativeOAuthCustody {
    fn acquire(
        &self,
        scope: NativeCredentialScope,
    ) -> io::Result<Box<dyn NativeOAuthCustodyLease>> {
        let lease = NativeCredentialLease::try_lock(&self.directory, scope)?;
        Ok(Box::new(lease))
    }
}

struct MemoryState {
    scope: NativeCredentialScope,
    signing_key: SigningKey,
    trust: Option<RuntimeAuthorizationTrust>,
    grant: Option<NativeOAuthGrant>,
    admission: Option<NativeRetainedAdmission>,
    recovery_required: bool,
    leased: bool,
}

/// Process-local in-memory custody for a single credential family.
///
/// Nothing is written to disk. Retaining an `Arc<MemoryNativeOAuthCustody>`
/// allows fresh sessions in the same process to resume after the previous
/// lease drops while rejecting concurrent acquisition with [`io::ErrorKind::WouldBlock`].
#[derive(Default)]
pub struct MemoryNativeOAuthCustody {
    state: Arc<Mutex<Option<MemoryState>>>,
}

impl MemoryNativeOAuthCustody {
    /// Create a new empty process-local custody.
    pub fn new() -> Self {
        Self::default()
    }
}

struct MemoryNativeOAuthLease {
    scope: NativeCredentialScope,
    state: Arc<Mutex<Option<MemoryState>>>,
}

impl Drop for MemoryNativeOAuthLease {
    fn drop(&mut self) {
        if let Ok(mut guard) = self.state.lock() {
            if let Some(ref mut inner) = *guard {
                inner.leased = false;
            }
        }
    }
}

impl NativeOAuthCustody for MemoryNativeOAuthCustody {
    fn acquire(
        &self,
        scope: NativeCredentialScope,
    ) -> io::Result<Box<dyn NativeOAuthCustodyLease>> {
        let mut guard = self
            .state
            .lock()
            .map_err(|_| io::Error::other("memory custody poisoned"))?;
        match guard.as_mut() {
            Some(existing) => {
                if serde_json::to_vec(&existing.scope).map_err(io::Error::other)?
                    != serde_json::to_vec(&scope).map_err(io::Error::other)?
                {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "OAuth credential scope mismatch",
                    ));
                }
                if existing.leased {
                    return Err(io::Error::new(
                        io::ErrorKind::WouldBlock,
                        "credential already connected",
                    ));
                }
                existing.leased = true;
            }
            None => {
                let signing_key = SigningKey::from_slice(&rand::random::<[u8; 32]>())
                    .map_err(|_| io::Error::other("cannot generate DPoP key"))?;
                *guard = Some(MemoryState {
                    scope: scope.clone(),
                    signing_key,
                    trust: None,
                    grant: None,
                    admission: None,
                    recovery_required: false,
                    leased: true,
                });
            }
        }
        Ok(Box::new(MemoryNativeOAuthLease {
            scope,
            state: Arc::clone(&self.state),
        }))
    }
}

fn validate_trust_replacement(
    scope: &NativeCredentialScope,
    existing: Option<&RuntimeAuthorizationTrust>,
    trust: &RuntimeAuthorizationTrust,
) -> io::Result<()> {
    if trust.instance_id != scope.instance_id
        || trust.account != scope.account
        || trust.issuer.state != trellis_protocol::AuthorityIssuerState::Active
        || trust.issuer.verifying_key().is_err()
        || existing.is_some_and(|stored| {
            trust.rotation_sequence < stored.rotation_sequence
                || (trust.rotation_sequence == stored.rotation_sequence
                    && trust.issuer != stored.issuer)
        })
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid credential trust replacement",
        ));
    }
    Ok(())
}

impl MemoryNativeOAuthLease {
    fn install_with_admission(
        &mut self,
        grant: NativeOAuthGrant,
        admission: Option<NativeRetainedAdmission>,
    ) -> io::Result<()> {
        let mut guard = self
            .state
            .lock()
            .map_err(|_| io::Error::other("memory custody poisoned"))?;
        let inner = guard
            .as_mut()
            .ok_or_else(|| io::Error::other("memory custody uninitialized"))?;
        if grant.refresh_token.is_empty()
            || grant.refresh_token.len() > 16 * 1024
            || [
                &grant.principal_id,
                &grant.oauth_grant_id,
                &grant.login_session_id,
            ]
            .iter()
            .any(|v| v.is_empty() || v.len() > 4096)
            || inner
                .grant
                .as_ref()
                .is_some_and(|old| old.principal_id != grant.principal_id)
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "OAuth credential identity mismatch",
            ));
        }
        if let Some(admission) = admission {
            inner.admission = Some(admission);
        }
        inner.grant = Some(grant);
        inner.recovery_required = false;
        Ok(())
    }
}

impl NativeOAuthCustodyLease for MemoryNativeOAuthLease {
    fn scope(&self) -> &NativeCredentialScope {
        &self.scope
    }

    fn restore_trust(
        &mut self,
        initial: &RuntimeAuthorizationTrust,
    ) -> io::Result<RuntimeAuthorizationTrust> {
        let mut guard = self
            .state
            .lock()
            .map_err(|_| io::Error::other("memory custody poisoned"))?;
        let inner = guard
            .as_mut()
            .ok_or_else(|| io::Error::other("memory custody uninitialized"))?;
        if inner.trust.is_none() {
            validate_trust_replacement(&inner.scope, None, initial)?;
            inner.trust = Some(initial.clone());
        }
        let stored = inner
            .trust
            .as_ref()
            .ok_or_else(|| io::Error::other("credential trust missing"))?;
        Ok(RuntimeAuthorizationTrust {
            instance_id: stored.instance_id.clone(),
            account: stored.account.clone(),
            issuer: stored.issuer.clone(),
            rotation_sequence: stored.rotation_sequence,
            root_certificates: initial.root_certificates.clone(),
            nats_server_name: initial.nats_server_name.clone(),
            nats_sentinel: stored
                .nats_sentinel
                .clone()
                .or_else(|| initial.nats_sentinel.clone()),
        })
    }

    fn retain_trust(&mut self, trust: &RuntimeAuthorizationTrust) -> io::Result<()> {
        let mut guard = self
            .state
            .lock()
            .map_err(|_| io::Error::other("memory custody poisoned"))?;
        let inner = guard
            .as_mut()
            .ok_or_else(|| io::Error::other("memory custody uninitialized"))?;
        validate_trust_replacement(&inner.scope, inner.trust.as_ref(), trust)?;
        inner.trust = Some(trust.clone());
        Ok(())
    }

    fn public_jwk(&self) -> serde_json::Value {
        let guard = self.state.lock().expect("memory custody poisoned");
        let inner = guard.as_ref().expect("memory custody uninitialized");
        let point = inner.signing_key.verifying_key().to_sec1_point(false);
        let bytes = point.as_bytes();
        serde_json::json!({
            "kty": "EC",
            "crv": "P-256",
            "x": URL_SAFE_NO_PAD.encode(&bytes[1..33]),
            "y": URL_SAFE_NO_PAD.encode(&bytes[33..65]),
        })
    }

    fn sign_dpop(&self, signing_input: &[u8]) -> [u8; 64] {
        let guard = self.state.lock().expect("memory custody poisoned");
        let inner = guard.as_ref().expect("memory custody uninitialized");
        let signature: Signature = inner.signing_key.sign(signing_input);
        signature.to_bytes().into()
    }

    fn begin_rotation(&mut self) -> io::Result<String> {
        let mut guard = self
            .state
            .lock()
            .map_err(|_| io::Error::other("memory custody poisoned"))?;
        let inner = guard
            .as_mut()
            .ok_or_else(|| io::Error::other("memory custody uninitialized"))?;
        if inner.recovery_required {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "OAuth recovery required",
            ));
        }
        let token = inner
            .grant
            .as_ref()
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "OAuth login required"))?
            .refresh_token
            .clone();
        inner.recovery_required = true;
        Ok(token)
    }

    fn abandon_rotation(&mut self) -> io::Result<()> {
        let mut guard = self
            .state
            .lock()
            .map_err(|_| io::Error::other("memory custody poisoned"))?;
        let inner = guard
            .as_mut()
            .ok_or_else(|| io::Error::other("memory custody uninitialized"))?;
        if !inner.recovery_required || inner.grant.is_none() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "no OAuth rotation to abandon",
            ));
        }
        inner.recovery_required = false;
        Ok(())
    }

    fn retain_rotated_token(&mut self, token: String) -> io::Result<()> {
        let mut guard = self
            .state
            .lock()
            .map_err(|_| io::Error::other("memory custody poisoned"))?;
        let inner = guard
            .as_mut()
            .ok_or_else(|| io::Error::other("memory custody uninitialized"))?;
        let grant = inner
            .grant
            .as_mut()
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "OAuth login required"))?;
        if !inner.recovery_required
            || token.is_empty()
            || token.len() > 16 * 1024
            || token == grant.refresh_token
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid OAuth refresh successor",
            ));
        }
        grant.refresh_token = token;
        inner.recovery_required = false;
        Ok(())
    }

    fn install(&mut self, grant: NativeOAuthGrant) -> io::Result<()> {
        self.install_with_admission(grant, None)
    }

    fn retained_admission(&self) -> Option<NativeRetainedAdmission> {
        let guard = self.state.lock().ok()?;
        let inner = guard.as_ref()?;
        if inner.recovery_required || inner.grant.is_none() {
            return None;
        }
        inner.admission.clone()
    }

    fn install_admitted(
        &mut self,
        grant: NativeOAuthGrant,
        admission: NativeRetainedAdmission,
    ) -> io::Result<()> {
        self.install_with_admission(grant, Some(admission))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use p256::ecdsa::{signature::Verifier as _, VerifyingKey};
    use sha2::{Digest as _, Sha256};

    fn test_scope() -> NativeCredentialScope {
        NativeCredentialScope {
            issuer: "http://127.0.0.1:4321".to_owned(),
            instance_id: trellis_protocol::model::IdKind::Installation.generate(),
            account: nkeys::KeyPair::new_account().public_key(),
            client_id: "native-client".to_owned(),
            credential_handle: ulid::Ulid::generate(),
        }
    }

    fn test_trust(scope: &NativeCredentialScope) -> RuntimeAuthorizationTrust {
        let key = ed25519_dalek::SigningKey::from_bytes(&[7u8; 32]);
        let public_bytes = key.verifying_key().to_bytes();
        RuntimeAuthorizationTrust {
            instance_id: scope.instance_id.clone(),
            account: scope.account.clone(),
            issuer: trellis_protocol::AuthorityIssuerKey {
                key_id: URL_SAFE_NO_PAD.encode(Sha256::digest(public_bytes)),
                public_key: URL_SAFE_NO_PAD.encode(public_bytes),
                state: trellis_protocol::AuthorityIssuerState::Active,
            },
            rotation_sequence: 0,
            root_certificates: Vec::new(),
            nats_server_name: None,
            nats_sentinel: None,
        }
    }

    #[test]
    fn memory_custody_enforces_exclusive_lock_fencing_signing_and_atomic_admission() {
        let custody = Arc::new(MemoryNativeOAuthCustody::new());
        let scope = test_scope();
        let trust = test_trust(&scope);

        let mut lease = custody.acquire(scope.clone()).unwrap();
        assert_eq!(
            custody.acquire(scope.clone()).err().unwrap().kind(),
            io::ErrorKind::WouldBlock
        );

        let jwk = lease.public_jwk();
        assert!(jwk.get("d").is_none());
        let x = URL_SAFE_NO_PAD.decode(jwk["x"].as_str().unwrap()).unwrap();
        let y = URL_SAFE_NO_PAD.decode(jwk["y"].as_str().unwrap()).unwrap();
        let mut sec1 = vec![0x04u8];
        sec1.extend_from_slice(&x);
        sec1.extend_from_slice(&y);
        let verifying = VerifyingKey::from_sec1_bytes(&sec1).unwrap();
        let sig_bytes = lease.sign_dpop(b"dpop-signing-input");
        let sig = Signature::from_slice(&sig_bytes).unwrap();
        verifying.verify(b"dpop-signing-input", &sig).unwrap();

        lease.restore_trust(&trust).unwrap();
        let original_admission = NativeRetainedAdmission {
            runtime_id: "rt-orig".to_owned(),
            session_seed: "seed-orig".to_owned(),
            admission: "adm-orig".to_owned(),
            authorization_details: serde_json::json!([]),
        };
        lease
            .install_admitted(
                NativeOAuthGrant {
                    principal_id: "U01TEST".to_owned(),
                    oauth_grant_id: "OG01TEST".to_owned(),
                    login_session_id: "SE01TEST".to_owned(),
                    refresh_token: "rt-1".to_owned(),
                },
                original_admission,
            )
            .unwrap();

        // A rejected account switch must NOT overwrite the retained admission!
        let rejected_admission = NativeRetainedAdmission {
            runtime_id: "rt-other".to_owned(),
            session_seed: "seed-other".to_owned(),
            admission: "adm-other".to_owned(),
            authorization_details: serde_json::json!([]),
        };
        assert_eq!(
            lease
                .install_admitted(
                    NativeOAuthGrant {
                        principal_id: "U02OTHER".to_owned(),
                        oauth_grant_id: "OG02OTHER".to_owned(),
                        login_session_id: "SE02OTHER".to_owned(),
                        refresh_token: "rt-other".to_owned(),
                    },
                    rejected_admission,
                )
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidInput
        );
        assert_eq!(lease.retained_admission().unwrap().admission, "adm-orig");

        assert_eq!(lease.begin_rotation().unwrap(), "rt-1");
        drop(lease);

        let mut reopened = custody.acquire(scope).unwrap();
        assert_eq!(
            reopened.begin_rotation().unwrap_err().kind(),
            io::ErrorKind::PermissionDenied
        );
        reopened.abandon_rotation().unwrap();
        assert_eq!(reopened.begin_rotation().unwrap(), "rt-1");
        reopened.retain_rotated_token("rt-2".to_owned()).unwrap();
        assert_eq!(reopened.begin_rotation().unwrap(), "rt-2");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn file_custody_enforces_non_blocking_lock_and_open_with_custody() {
        let dir = tempfile::tempdir().unwrap();
        let custody = FileNativeOAuthCustody::new(dir.path().join("oauth"));
        let scope = test_scope();
        let trust = test_trust(&scope);

        let client = crate::auth::NativeOAuthClient::open_with_custody(
            custody.clone(),
            scope.clone(),
            trust.clone(),
        )
        .await
        .unwrap();
        assert_eq!(
            custody.acquire(scope).err().unwrap().kind(),
            io::ErrorKind::WouldBlock
        );
        drop(client);
    }
}
