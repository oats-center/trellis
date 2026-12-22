//! PostgreSQL 17+ `sqlx` platform authorization store (`trellis_platform.*`).
//!
//! Replaces `SqliteAuthorizationStore`: all reads and writes run natively
//! `async` on a single shared `sqlx::PgPool` per replica, Platform mutations
//! run at `SERIALIZABLE` isolation with automatic `40001`/`40P01` retry, and
//! post-commit wake hints fan out locally and across replicas via NATS pub/sub.

use std::collections::BTreeSet;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, Mutex, OnceLock, RwLock};
use std::time::Duration;

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use ed25519_dalek::SigningKey;
use ring::aead::{Aad, LessSafeKey, Nonce, UnboundKey, AES_256_GCM};
use ring::rand::{SecureRandom as _, SystemRandom};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use sqlx::{PgConnection, PgPool, Transaction};
use trellis_protocol::{
    canonicalize_json, AuthorityIssuerKey, AuthorityIssuerState, ProtocolError,
};
use trellis_runtime_support::postgres::{classify_sqlx_error, is_retryable_serialization};
use trellis_runtime_support::{Backoff, Failure, LogLimit};

/// NATS subject prefix for cross-replica active-active control and wake signals.
pub(crate) const CONTROL_SUBJECT_PREFIX: &str = "trellis.internal.control.v1";

/// Default workspace tenant ID.
pub(crate) const DEFAULT_TENANT_ID: &str = "default";

/// System tenant ID for built-in Trellis control-plane APIs, participants, and admin roles.
pub(crate) const SYSTEM_TENANT_ID: &str = "system";

/// Errors returned by platform authorization storage and policy operations.
#[derive(Debug, thiserror::Error)]
pub(crate) enum AuthError {
    /// The caller named something that doesn't exist; the detail names its
    /// kind and ID, as in "no user <id>".
    #[error("not found: {0}")]
    NotFound(String),
    /// A record that exists but is outside the caller's scope. Callers are
    /// answered exactly as for [`AuthError::NotFound`] with the same detail;
    /// only the log has the second field, which says why.
    #[error("not found: {0} ({1})")]
    Hidden(String, &'static str),
    /// Someone else changed the target since the caller read it, or a retry
    /// reused an idempotency key for a different request.
    #[error("conflict: {0}")]
    Conflict(String),
    /// An administrator linked an OIDC sign-in that another account has.
    #[error("identity linked to another user")]
    IdentityTaken,
    /// A caller-chosen ID that something else has or had.
    #[error("already in use: {0}")]
    InUse(String),
    #[error("not authorized")]
    Denied,
    /// Denied, with what the caller would need, such as a capability.
    #[error("not authorized: {0}")]
    DeniedNeeding(String),
    #[error("required authority unavailable")]
    RequiredMissing,
    #[error("displayed consent changed")]
    ConsentChanged,
    #[error("provisional client budget exhausted")]
    ResourceLimit,
    #[error("authorization session retired")]
    Retired,
    /// The caller asked too often; the detail says what and when to retry.
    #[error("rate limited: {0}")]
    RateLimited(String),
    #[error("invalid authored input: {0}")]
    Invalid(String),
    #[error("authorization storage failure: {0}")]
    Storage(#[from] sqlx::Error),
    #[error("authorization encoding failure: {0}")]
    Json(#[from] serde_json::Error),
    #[error("authorization protocol failure: {0}")]
    Protocol(#[from] ProtocolError),
    #[error("authorization writer unavailable")]
    Unavailable,
    #[error("authorization broker effect failed: {0}")]
    Broker(String),
}

impl AuthError {
    /// Classifies this failure for background retry loops.
    pub(crate) fn storage_failure(&self) -> Failure {
        match self {
            Self::Storage(error) => classify_sqlx_error(error),
            Self::Broker(_) | Self::Unavailable => Failure::Transient,
            _ => Failure::Permanent,
        }
    }

    /// Returns `true` when this error wraps a retryable PostgreSQL serialization
    /// failure (`40001`) or deadlock (`40P01`).
    pub(crate) fn is_retryable_tx_conflict(&self) -> bool {
        matches!(self, Self::Storage(err) if is_retryable_serialization(err))
    }
}

impl From<AuthError> for crate::supervisor::RuntimeError {
    fn from(error: AuthError) -> Self {
        Self::Platform(error.to_string())
    }
}

/// Platform authorization settings shared across replicas.
#[derive(Clone, Debug)]
pub(crate) struct AuthSettings {
    pub(crate) avatar_external_fetch_enabled: bool,
    pub(crate) administration: crate::config::AdministrationConfig,
    pub(crate) instance_id: String,
    pub(crate) account: String,
    /// Sign-in's issuer: the single root Trellis origin.
    pub(crate) oauth_issuer: String,
    /// Origin that serves the Console, for links administrators open; absent
    /// when the Console is turned off, which also refuses its client.
    pub(crate) console_origin: Option<String>,
    /// The NATS sentinel user's JWT clients connect with before the callout.
    pub(crate) nats_sentinel: Option<String>,
    pub(crate) authority_lifetime_seconds: u32,
    pub(crate) clock_skew_seconds: u32,
    pub(crate) oauth_admission_lifetime_seconds: u32,
    /// Seconds a rotated-in issuer key is announced before it signs.
    pub(crate) issuer_activation_delay_seconds: u32,
    pub(crate) login_lifetime_seconds: u32,
    pub(crate) enforcement_page_size: usize,
    pub(crate) jetstream_replicas: usize,
}

impl AuthSettings {
    /// The origin sign-in's cookies and pages belong to.
    pub(crate) fn oauth_origin(&self) -> String {
        url::Url::parse(&self.oauth_issuer)
            .map(|issuer| issuer.origin().ascii_serialization())
            .unwrap_or_default()
    }

    /// Whether the issuer is an exact canonical root origin (no `/t/<tenant>` prefix).
    pub(crate) fn canonical_issuer(&self) -> bool {
        let origin = self.oauth_origin();
        !origin.is_empty() && !origin.ends_with("://null") && self.oauth_issuer == origin
    }

    /// Whether `origin` is sign-in's own and so can't hold an application's callback.
    pub(crate) fn reserves_origin(&self, origin: &str) -> bool {
        origin == self.oauth_origin()
    }
}

/// Aggregate mutation identity; replay returns the committed result, not effects.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Mutation {
    pub(crate) actor: String,
    pub(crate) request_id: String,
    pub(crate) request_digest: String,
    /// The caller's authorization session when an authenticated RPC made this mutation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) session: Option<String>,
}

/// Post-commit wake-up & cache-invalidation hints collected during a transaction
/// and emitted ONLY after `COMMIT` succeeds (locally and over NATS pub/sub).
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct WakeHints {
    pub(crate) clients_changed: bool,
    pub(crate) work_queued: bool,
    pub(crate) webhooks_changed: bool,
    pub(crate) tenants_changed: bool,
    pub(crate) issuer_changed: bool,
    pub(crate) oidc_changed: bool,
    pub(crate) config_changed: bool,
}

impl WakeHints {
    pub(crate) fn merge(&mut self, other: Self) {
        self.clients_changed |= other.clients_changed;
        self.work_queued |= other.work_queued;
        self.webhooks_changed |= other.webhooks_changed;
        self.tenants_changed |= other.tenants_changed;
        self.issuer_changed |= other.issuer_changed;
        self.oidc_changed |= other.oidc_changed;
        self.config_changed |= other.config_changed;
    }
}

#[derive(Clone, Debug)]
pub(crate) struct PendingAuditEvent {
    pub(crate) audit_id: String,
    pub(crate) actor_principal_id: Option<String>,
    pub(crate) kind: String,
    pub(crate) target_id: String,
    pub(crate) created_at: i64,
}

/// Active `SERIALIZABLE` PostgreSQL transaction with retry-safe post-commit
/// wake hints and audit event buffer.
///
/// The `'env` lifetime is covariant and binds the enclosing caller scope so
/// higher-ranked transaction closures (`for<'a> FnMut(&'a mut PgTx<'env>)`)
/// automatically carry the implied bound `'env: 'a` and can capture borrowed
/// references from the caller without requiring `'static`.
pub(crate) struct PgTx<'env> {
    tx: Option<Transaction<'static, sqlx::Postgres>>,
    pub(crate) wake: WakeHints,
    pub(crate) pending_audit: Vec<PendingAuditEvent>,
    _env: std::marker::PhantomData<&'env ()>,
}

impl<'env> PgTx<'env> {
    pub(crate) fn new(tx: Transaction<'static, sqlx::Postgres>) -> Self {
        Self {
            tx: Some(tx),
            wake: WakeHints::default(),
            pending_audit: Vec::new(),
            _env: std::marker::PhantomData,
        }
    }

    pub(crate) fn into_parts(
        self,
    ) -> (
        Transaction<'static, sqlx::Postgres>,
        WakeHints,
        Vec<PendingAuditEvent>,
    ) {
        (
            self.tx.expect("PgTx transaction present"),
            self.wake,
            self.pending_audit,
        )
    }

    /// Runs a nested closure inside this open transaction with a fresh, narrower
    /// `'inner` lifetime so the closure can capture locals created inside an
    /// outer transaction closure.
    pub(crate) async fn scope<'inner, T, F>(&mut self, op: F) -> Result<T, AuthError>
    where
        F: for<'a> FnOnce(
                &'a mut PgTx<'inner>,
            )
                -> Pin<Box<dyn Future<Output = Result<T, AuthError>> + Send + 'a>>
            + 'inner,
    {
        let raw_tx = self.tx.take().expect("PgTx transaction present");
        let mut child = PgTx::<'inner>::new(raw_tx);
        let outcome = op(&mut child).await;
        let (raw_tx, wake, pending_audit) = child.into_parts();
        self.tx = Some(raw_tx);
        self.wake.merge(wake);
        self.pending_audit.extend(pending_audit);
        outcome
    }

    /// Underlying `PgConnection` for `sqlx` queries inside this transaction.
    pub(crate) fn conn(&mut self) -> &mut PgConnection {
        self.tx.as_mut().expect("PgTx transaction present")
    }

    /// Marks that post-commit or enforcement work was queued.
    pub(crate) fn mark_work_queued(&mut self) {
        self.wake.work_queued = true;
    }

    /// Marks that OAuth or CIMD client redirect origins changed.
    pub(crate) fn mark_clients_changed(&mut self) {
        self.wake.clients_changed = true;
    }

    /// Marks that webhook endpoints, URLs, deployments, or config changed.
    pub(crate) fn mark_webhooks_changed(&mut self) {
        self.wake.webhooks_changed = true;
    }

    /// Marks that `tenants` changed (reloads tenant NATS connections & callout cache).
    pub(crate) fn mark_tenants_changed(&mut self) {
        self.wake.tenants_changed = true;
    }

    /// Marks that authorization issuers rotated or changed.
    pub(crate) fn mark_issuer_changed(&mut self) {
        self.wake.issuer_changed = true;
    }

    /// Marks that OIDC providers changed (evicts per-replica discovery caches).
    pub(crate) fn mark_oidc_changed(&mut self) {
        self.wake.oidc_changed = true;
    }

    /// Marks that config revisions or secrets changed.
    pub(crate) fn mark_config_changed(&mut self) {
        self.wake.config_changed = true;
    }
}

#[derive(Serialize, Deserialize)]
struct SealedBlob {
    #[serde(rename = "keyId", default, skip_serializing_if = "Option::is_none")]
    key_id: Option<String>,
    nonce: String,
    ciphertext: String,
}

struct SealKeyring {
    stamp: Option<(std::time::SystemTime, u64)>,
    primary_key_id: String,
    primary: LessSafeKey,
    previous: Vec<(String, LessSafeKey)>,
}

impl SealKeyring {
    pub(crate) fn new(
        primary_bytes: &[u8; 32],
        previous_bytes: &[[u8; 32]],
    ) -> Result<Self, AuthError> {
        let primary_key_id = storage_key_id(primary_bytes);
        let primary = LessSafeKey::new(
            UnboundKey::new(&AES_256_GCM, primary_bytes).map_err(|_| AuthError::Unavailable)?,
        );
        let mut previous = Vec::with_capacity(previous_bytes.len());
        for bytes in previous_bytes {
            let key = LessSafeKey::new(
                UnboundKey::new(&AES_256_GCM, bytes).map_err(|_| AuthError::Unavailable)?,
            );
            previous.push((storage_key_id(bytes), key));
        }
        Ok(Self {
            stamp: None,
            primary_key_id,
            primary,
            previous,
        })
    }

    pub(crate) fn seal_bytes(
        &self,
        kind: &str,
        key: &str,
        plaintext: &[u8],
    ) -> Result<Vec<u8>, AuthError> {
        let mut nonce = [0u8; 12];
        SystemRandom::new()
            .fill(&mut nonce)
            .map_err(|_| AuthError::Unavailable)?;
        let associated = format!("{kind}:{key}");
        let mut buf = plaintext.to_vec();
        self.primary
            .seal_in_place_append_tag(
                Nonce::assume_unique_for_key(nonce),
                Aad::from(associated.as_bytes()),
                &mut buf,
            )
            .map_err(|_| AuthError::Unavailable)?;
        let blob = SealedBlob {
            key_id: Some(self.primary_key_id.clone()),
            nonce: URL_SAFE_NO_PAD.encode(nonce),
            ciphertext: URL_SAFE_NO_PAD.encode(buf),
        };
        Ok(serde_json::to_vec(&blob)?)
    }

    pub(crate) fn unseal_bytes(
        &self,
        kind: &str,
        key: &str,
        sealed: &[u8],
    ) -> Result<Vec<u8>, AuthError> {
        let blob: SealedBlob = serde_json::from_slice(sealed)?;
        let nonce: [u8; 12] = URL_SAFE_NO_PAD
            .decode(&blob.nonce)
            .map_err(|_| AuthError::Unavailable)?
            .try_into()
            .map_err(|_| AuthError::Unavailable)?;
        let ciphertext = URL_SAFE_NO_PAD
            .decode(&blob.ciphertext)
            .map_err(|_| AuthError::Unavailable)?;
        let associated = format!("{kind}:{key}");
        for (id, candidate) in std::iter::once((&self.primary_key_id, &self.primary))
            .chain(self.previous.iter().map(|(id, k)| (id, k)))
        {
            if blob.key_id.as_ref().is_some_and(|expected| expected != id) {
                continue;
            }
            let mut buf = ciphertext.clone();
            if let Ok(plain) = candidate.open_in_place(
                Nonce::assume_unique_for_key(nonce),
                Aad::from(associated.as_bytes()),
                &mut buf,
            ) {
                return Ok(plain.to_vec());
            }
        }
        Err(AuthError::Unavailable)
    }
}

pub(crate) fn storage_key_id(key: &[u8; 32]) -> String {
    let digest = Sha256::digest(key);
    URL_SAFE_NO_PAD.encode(&digest[..16])
}

fn file_stamp_from_metadata(meta: &std::fs::Metadata) -> Option<(std::time::SystemTime, u64)> {
    let modified = meta.modified().ok()?;
    #[cfg(unix)]
    let id = {
        use std::os::unix::fs::MetadataExt as _;
        meta.ino()
    };
    #[cfg(not(unix))]
    let id = meta.len();
    Some((modified, id))
}

/// OAuth artifacts and platform secrets follow the same atomic key-file
/// replacements. Serialize reloads so a slow reader cannot reinstall an old key.
#[derive(Clone)]
pub(crate) struct StorageKeys {
    ring: Arc<RwLock<SealKeyring>>,
    pub(super) path: Option<std::path::PathBuf>,
}

impl StorageKeys {
    pub(super) fn new(primary: &[u8; 32], previous: &[[u8; 32]]) -> Result<Self, AuthError> {
        Ok(Self {
            ring: Arc::new(RwLock::new(SealKeyring::new(primary, previous)?)),
            path: None,
        })
    }

    fn current(&self) -> Result<std::sync::RwLockReadGuard<'_, SealKeyring>, AuthError> {
        let ring = self.ring.read().map_err(|_| AuthError::Unavailable)?;
        let Some(path) = &self.path else {
            return Ok(ring);
        };
        let stamp = std::fs::metadata(path)
            .ok()
            .and_then(|meta| file_stamp_from_metadata(&meta))
            .ok_or(AuthError::Unavailable)?;
        if ring.stamp == Some(stamp) {
            return Ok(ring);
        }
        drop(ring);
        {
            use std::io::Read as _;
            let mut ring = self.ring.write().map_err(|_| AuthError::Unavailable)?;
            let mut file = std::fs::File::open(path).map_err(|_| AuthError::Unavailable)?;
            let stamp = file
                .metadata()
                .ok()
                .and_then(|meta| file_stamp_from_metadata(&meta))
                .ok_or(AuthError::Unavailable)?;
            if ring.stamp != Some(stamp) {
                let mut raw = String::new();
                file.read_to_string(&mut raw)
                    .map_err(|_| AuthError::Unavailable)?;
                let secrets: crate::config::Secrets =
                    toml::from_str(&raw).map_err(|_| AuthError::Unavailable)?;
                let decode = |key: &str| {
                    decode_custody_key(key, "oauth_storage_key").map_err(|_| AuthError::Unavailable)
                };
                let primary = decode(
                    secrets
                        .oauth_storage_key
                        .as_deref()
                        .ok_or(AuthError::Unavailable)?,
                )?;
                let previous = secrets
                    .previous_oauth_storage_keys
                    .iter()
                    .map(|key| decode(key))
                    .collect::<Result<Vec<_>, _>>()?;
                *ring = SealKeyring::new(&primary, &previous)?;
                ring.stamp = Some(stamp);
            }
        }
        self.ring.read().map_err(|_| AuthError::Unavailable)
    }

    pub(super) fn primary_key_id(&self) -> Result<String, AuthError> {
        Ok(self.current()?.primary_key_id.clone())
    }

    pub(super) fn seal(
        &self,
        kind: &str,
        key: &str,
        plaintext: &[u8],
    ) -> Result<Vec<u8>, AuthError> {
        self.current()?.seal_bytes(kind, key, plaintext)
    }

    pub(super) fn unseal(
        &self,
        kind: &str,
        key: &str,
        sealed: &[u8],
    ) -> Result<Vec<u8>, AuthError> {
        // In-flight transactions may still see ciphertext from before retirement.
        let ring = self.ring.read().map_err(|_| AuthError::Unavailable)?;
        match ring.unseal_bytes(kind, key, sealed) {
            Err(AuthError::Unavailable) if self.path.is_some() => {
                drop(ring);
                self.current()?.unseal_bytes(kind, key, sealed)
            }
            result => result,
        }
    }
}

struct SharedState {
    signer: SigningKey,
    current_key: Mutex<Option<(String, SigningKey)>>,
    client_origins: RwLock<Arc<BTreeSet<String>>>,
    work_signal: tokio::sync::watch::Sender<u64>,
    webhook_signal: tokio::sync::watch::Sender<u64>,
    tenant_signal: tokio::sync::watch::Sender<u64>,
    issuer_signal: tokio::sync::watch::Sender<u64>,
    oidc_signal: tokio::sync::watch::Sender<u64>,
    config_signal: tokio::sync::watch::Sender<u64>,
    control_nats: OnceLock<async_nats::Client>,
    avatar_signer: OnceLock<Arc<super::avatars::AvatarSigner>>,
    published_rotation: AtomicU64,
    http_usage: Mutex<std::collections::HashMap<(String, String), i64>>,
}

/// PostgreSQL-backed authoritative platform & auth store shared across active-active replicas.
#[derive(Clone)]
pub(crate) struct PostgresAuthorizationStore {
    pool: PgPool,
    tenant_id: String,
    shared: Arc<SharedState>,
    pub(super) transport_catalogs: Arc<super::transport::TransportCatalogs>,
    pub(super) dispatcher: Arc<super::http_dispatch::Dispatcher>,
    pub(super) keys: StorageKeys,
    pub(crate) settings: AuthSettings,
}

impl std::fmt::Debug for PostgresAuthorizationStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PostgresAuthorizationStore")
            .field("tenant_id", &self.tenant_id)
            .field("settings", &self.settings)
            .finish_non_exhaustive()
    }
}

impl PostgresAuthorizationStore {
    /// Opens a PostgreSQL authorization store against an already-migrated `PgPool`.
    pub(crate) async fn open(
        pool: PgPool,
        config: &crate::RuntimeConfig,
        account: &str,
    ) -> Result<Self, crate::supervisor::RuntimeError> {
        use crate::supervisor::RuntimeError;
        let authorization = config
            .resolve_authorization()
            .map_err(|error| RuntimeError::Platform(error.to_string()))?;
        let console_origin = config
            .resolve_console_origin()
            .map_err(|error| RuntimeError::Platform(error.to_string()))?;
        let instance_id = config
            .auth
            .as_ref()
            .and_then(|auth| auth.instance_id.clone())
            .ok_or_else(|| RuntimeError::Platform("auth.instance_id is required".into()))?;
        let signer = SigningKey::from_bytes(&issuer_signing_key(config)?);
        let storage_key = oauth_storage_key(config)?;
        let mut previous_keys = Vec::new();
        for encoded in &config.secrets.previous_oauth_storage_keys {
            previous_keys.push(decode_custody_key(
                encoded,
                "previous_oauth_storage_keys in secrets.toml",
            )?);
        }
        let settings = AuthSettings {
            avatar_external_fetch_enabled: config
                .auth
                .as_ref()
                .and_then(|auth| auth.avatar.as_ref())
                .is_none_or(|avatar| avatar.external_fetch_enabled),
            administration: config
                .auth
                .as_ref()
                .map(|auth| auth.administration)
                .unwrap_or_default(),
            instance_id,
            account: account.into(),
            oauth_issuer: config.public_origin(),
            console_origin: config.console_enabled().then_some(console_origin),
            nats_sentinel: config.secrets.nats.auth_callout.sentinel_jwt.clone(),
            authority_lifetime_seconds: u32::try_from(authorization.context_lifetime_seconds)
                .map_err(|_| {
                    RuntimeError::Platform("authorization lifetime exceeds supported range".into())
                })?,
            clock_skew_seconds: u32::try_from(authorization.allowed_clock_skew_seconds).map_err(
                |_| {
                    RuntimeError::Platform(
                        "authorization clock skew exceeds supported range".into(),
                    )
                },
            )?,
            oauth_admission_lifetime_seconds: authorization
                .oauth_admission_lifetime_seconds
                .try_into()
                .map_err(|_| {
                    RuntimeError::Platform(
                        "OAuth admission lifetime exceeds supported range".into(),
                    )
                })?,
            issuer_activation_delay_seconds: authorization
                .issuer_activation_delay_seconds
                .try_into()
                .map_err(|_| {
                    RuntimeError::Platform("issuer activation delay exceeds supported range".into())
                })?,
            login_lifetime_seconds: 86_400,
            enforcement_page_size: 128,
            jetstream_replicas: config.jetstream_replicas(),
        };
        let mut store =
            Self::from_pool_with_keys(pool, signer, storage_key, &previous_keys, settings)
                .await
                .map_err(|error| RuntimeError::Platform(error.to_string()))?;
        store.keys.path.clone_from(&config.secrets_path);
        Ok(store)
    }

    /// Constructs a store from an already-migrated `PgPool`, initial issuer signer, and settings
    /// (deriving a deterministic storage key from the signer when no explicit key is passed).
    #[cfg(test)]
    pub(crate) async fn from_pool(
        pool: PgPool,
        signer: SigningKey,
        settings: AuthSettings,
    ) -> Result<Self, AuthError> {
        let derived_key: [u8; 32] = Sha256::digest(signer.to_bytes()).into();
        Self::from_pool_with_keys(pool, signer, derived_key, &[], settings).await
    }

    /// Constructs a store from an already-migrated `PgPool`, issuer signer, storage keyring, and
    /// settings.
    pub(crate) async fn from_pool_with_keys(
        pool: PgPool,
        signer: SigningKey,
        storage_key: [u8; 32],
        previous_storage_keys: &[[u8; 32]],
        settings: AuthSettings,
    ) -> Result<Self, AuthError> {
        let origin = url::Url::parse(&settings.oauth_issuer)
            .map_err(|_| AuthError::Invalid("invalid OAuth origin".into()))?;
        let loopback = matches!(origin.host_str(), Some("localhost" | "127.0.0.1" | "[::1]"));
        if !settings.canonical_issuer()
            || (origin.scheme() != "https" && !(origin.scheme() == "http" && loopback))
        {
            return Err(AuthError::Invalid("unsafe OAuth origin".into()));
        }
        if settings.authority_lifetime_seconds == 0
            || settings.login_lifetime_seconds == 0
            || !(1..=256).contains(&settings.enforcement_page_size)
            || settings.instance_id.is_empty()
            || settings.account.is_empty()
        {
            return Err(AuthError::Invalid(
                "invalid authority limits or scope".into(),
            ));
        }

        let keys = StorageKeys::new(&storage_key, previous_storage_keys)?;
        let origins = super::queries::oauth::load_client_origins(&pool).await?;
        let shared = Arc::new(SharedState {
            signer,
            current_key: Mutex::new(None),
            client_origins: RwLock::new(Arc::new(origins)),
            work_signal: tokio::sync::watch::Sender::new(0),
            webhook_signal: tokio::sync::watch::Sender::new(0),
            tenant_signal: tokio::sync::watch::Sender::new(0),
            issuer_signal: tokio::sync::watch::Sender::new(0),
            oidc_signal: tokio::sync::watch::Sender::new(0),
            config_signal: tokio::sync::watch::Sender::new(0),
            control_nats: OnceLock::new(),
            avatar_signer: OnceLock::new(),
            published_rotation: AtomicU64::new(0),
            http_usage: Default::default(),
        });
        Ok(Self {
            pool,
            tenant_id: DEFAULT_TENANT_ID.to_string(),
            shared,
            transport_catalogs: Default::default(),
            dispatcher: Arc::new(super::http_dispatch::Dispatcher::new()?),
            keys,
            settings,
        })
    }

    /// Returns a cheap tenant-scoped view sharing the same `PgPool`, caches, and control signals.
    #[must_use]
    pub(crate) fn for_tenant(&self, tenant_id: impl Into<String>) -> Self {
        Self {
            pool: self.pool.clone(),
            tenant_id: tenant_id.into(),
            shared: Arc::clone(&self.shared),
            transport_catalogs: Arc::clone(&self.transport_catalogs),
            dispatcher: self.dispatcher.clone(),
            keys: self.keys.clone(),
            settings: self.settings.clone(),
        }
    }

    /// Underlying PostgreSQL connection pool.
    #[must_use]
    pub(crate) fn pool(&self) -> &PgPool {
        &self.pool
    }

    /// Tenant scope of this store handle (`"default"` by default).
    #[must_use]
    pub(crate) fn tenant_id(&self) -> &str {
        &self.tenant_id
    }

    /// Initial Ed25519 signing key from `secrets.toml`.
    #[cfg(test)]
    #[must_use]
    pub(crate) fn initial_signer(&self) -> &SigningKey {
        &self.shared.signer
    }

    /// Initial issuer public key metadata.
    #[must_use]
    pub(crate) fn initial_issuer(&self) -> AuthorityIssuerKey {
        issuer_key(&self.shared.signer)
    }

    /// Attaches the NATS client used to broadcast post-commit control/wake signals across replicas.
    pub(crate) fn attach_control_nats(&self, client: async_nats::Client) {
        let _ = self.shared.control_nats.set(client);
    }

    /// Cached set of allowed OAuth/CIMD redirect origins for CORS.
    #[must_use]
    pub(crate) fn client_origins(&self) -> Arc<BTreeSet<String>> {
        self.shared
            .client_origins
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /// Whether `origin` is registered by an active OAuth client or cached CIMD client.
    #[must_use]
    pub(crate) fn allows_client_origin(&self, origin: &str) -> bool {
        self.client_origins().contains(origin)
    }

    /// Seals plaintext bytes with the installation's `oauth_storage_key` AEAD keyring.
    pub(crate) fn seal_bytes(
        &self,
        kind: &str,
        key: &str,
        plaintext: &[u8],
    ) -> Result<Vec<u8>, AuthError> {
        self.keys.seal(kind, key, plaintext)
    }

    /// Unseals AEAD-protected bytes with the installation's primary or previous
    /// `oauth_storage_key`s.
    pub(crate) fn unseal_bytes(
        &self,
        kind: &str,
        key: &str,
        sealed: &[u8],
    ) -> Result<Vec<u8>, AuthError> {
        self.keys.unseal(kind, key, sealed)
    }

    /// Seals a 32-byte successor issuer private seed for DB persistence in `authorization_issuers`.
    pub(crate) fn seal_issuer_seed(
        &self,
        key_id: &str,
        seed: &[u8; 32],
    ) -> Result<Vec<u8>, AuthError> {
        self.seal_bytes("issuer_seed", key_id, seed)
    }

    /// Loads the currently active issuer's Ed25519 signing key from DB (or initial `secrets.toml`
    /// seed).
    pub(crate) async fn current_signer(
        &self,
        conn: &mut PgConnection,
    ) -> Result<SigningKey, AuthError> {
        let row = super::queries::installation::current_active_issuer_seed(conn).await?;
        let (key_id, sealed_seed) = row.ok_or(AuthError::Denied)?;
        if key_id == self.initial_issuer().key_id {
            return Ok(self.shared.signer.clone());
        }
        {
            let cached = self
                .shared
                .current_key
                .lock()
                .map_err(|_| AuthError::Unavailable)?;
            if let Some((cached_id, key)) = cached.as_ref() {
                if cached_id == &key_id {
                    return Ok(key.clone());
                }
            }
        }
        let sealed_seed = sealed_seed.ok_or_else(|| {
            tracing::error!(%key_id, "active rotated issuer is missing sealed_private_seed in PostgreSQL");
            AuthError::Unavailable
        })?;
        let plain = self.unseal_bytes("issuer_seed", &key_id, &sealed_seed)?;
        let seed_bytes: [u8; 32] = plain.try_into().map_err(|_| AuthError::Denied)?;
        let key = SigningKey::from_bytes(&seed_bytes);
        if URL_SAFE_NO_PAD.encode(Sha256::digest(key.verifying_key().as_bytes())) != key_id {
            return Err(AuthError::Denied);
        }
        let mut cached = self
            .shared
            .current_key
            .lock()
            .map_err(|_| AuthError::Unavailable)?;
        *cached = Some((key_id, key.clone()));
        Ok(key)
    }

    /// Returns the currently active issuer public key metadata.
    pub(crate) async fn current_issuer(
        &self,
        conn: &mut PgConnection,
    ) -> Result<AuthorityIssuerKey, AuthError> {
        Ok(issuer_key(&self.current_signer(conn).await?))
    }

    /// Returns the currently active issuer public key metadata using the pool.
    #[cfg(test)]
    pub(crate) async fn issuer(&self) -> Result<AuthorityIssuerKey, AuthError> {
        let mut conn = self.pool.acquire().await?;
        self.current_issuer(&mut conn).await
    }

    /// Trusted startup initializes only a new key. An existing pin cannot be
    /// replaced by configuring an unrelated private key on the next restart.
    pub(crate) async fn initialize_issuer(&self, now: i64) -> Result<(), AuthError> {
        let initial = self.initial_issuer();
        self.transaction("initialize_issuer", |tx| {
            let initial = initial.clone();
            Box::pin(async move {
                if super::queries::installation::has_current_issuer(tx.conn()).await? {
                    self.current_signer(tx.conn()).await.map(|_| ())
                } else {
                    let count = super::queries::installation::count_issuers(tx.conn()).await?;
                    if count != 0 {
                        return Err(AuthError::Conflict(
                            "Auth has issuer keys but none is current".into(),
                        ));
                    }
                    super::queries::installation::insert_initial_issuer(
                        tx.conn(),
                        &initial.key_id,
                        &initial.public_key,
                        now,
                    )
                    .await?;
                    Ok(())
                }
            })
        })
        .await
    }

    /// Captures the configured native trust pin and its persisted rotation position.
    pub(crate) async fn runtime_authorization_trust(
        &self,
    ) -> Result<trellis_rs::client::RuntimeAuthorizationTrust, AuthError> {
        let mut conn = self.pool.acquire().await?;
        let issuer = self.current_issuer(&mut conn).await?;
        let (is_current, rotation_sequence) = super::queries::installation::runtime_trust_state(
            &mut conn,
            &self.tenant_id,
            &issuer.key_id,
            &issuer.public_key,
            &self.settings.instance_id,
            &self.settings.account,
        )
        .await?;
        if !is_current {
            return Err(AuthError::Denied);
        }
        Ok(trellis_rs::client::RuntimeAuthorizationTrust {
            instance_id: self.settings.instance_id.clone(),
            account: self.settings.account.clone(),
            issuer,
            rotation_sequence,
            root_certificates: Vec::new(),
            nats_server_name: None,
            nats_sentinel: self.settings.nats_sentinel.clone(),
        })
    }

    /// Verifies that the PostgreSQL pool can execute a write transaction.
    pub(crate) async fn writable(&self) -> Result<(), AuthError> {
        let mut tx = self.pool.begin().await?;
        sqlx::query("SELECT 1").execute(&mut *tx).await?;
        tx.rollback().await?;
        Ok(())
    }

    /// Runs `operation` in a transaction that is always rolled back (dry-run validation).
    pub(crate) async fn rehearse<'env, T, F>(&self, operation: F) -> Result<T, AuthError>
    where
        F: for<'a> FnOnce(
                &'a mut PgTx<'env>,
            )
                -> Pin<Box<dyn Future<Output = Result<T, AuthError>> + Send + 'a>>
            + 'env,
    {
        let raw_tx = self.pool.begin().await?;
        let mut pg_tx = PgTx::<'env>::new(raw_tx);
        let result = operation(&mut pg_tx).await;
        let (raw_tx, _, _) = pg_tx.into_parts();
        let _ = raw_tx.rollback().await;
        result
    }

    /// Reads any previously recorded idempotent mutation result before external side effects.
    pub(crate) async fn recorded<T: DeserializeOwned>(
        &self,
        identity: &Mutation,
        purpose: &str,
    ) -> Result<Option<T>, AuthError> {
        let mut conn = self.pool.acquire().await?;
        let prev = super::queries::outbox::find_idempotency_result(
            &mut conn,
            &self.tenant_id,
            purpose,
            &identity.actor,
            &identity.request_id,
        )
        .await?;
        prev.map(|(prev_digest, prev_result)| {
            if prev_digest != identity.request_digest {
                return Err(reused_idempotency_key(identity));
            }
            Ok(serde_json::from_value(prev_result)?)
        })
        .transpose()
    }

    /// Runs an idempotent mutation inside an already-open `PgTx`.
    pub(crate) async fn mutate_in_transaction<'inner, I, R, F>(
        &self,
        tx: &mut PgTx<'_>,
        identity: &Mutation,
        purpose: &str,
        input: &I,
        now: i64,
        operation: F,
    ) -> Result<R, AuthError>
    where
        I: Serialize,
        R: Serialize + DeserializeOwned,
        F: for<'a> FnOnce(
                &'a mut PgTx<'inner>,
            )
                -> Pin<Box<dyn Future<Output = Result<R, AuthError>> + Send + 'a>>
            + 'inner,
    {
        if trellis_protocol::model::Ulid::parse(&identity.request_id).is_err() {
            return Err(AuthError::Invalid("idempotencyKey must be a ULID".into()));
        }
        if identity.actor.is_empty() {
            return Err(AuthError::Invalid("mutation has no actor".into()));
        }
        let input_canonical = json(input)?;
        if identity.request_digest != text_digest(&input_canonical) {
            return Err(AuthError::Invalid(
                "mutation digest does not match its input".into(),
            ));
        }
        let input_value: serde_json::Value = serde_json::from_str(&input_canonical)?;
        let audit_tenant_id = input_value
            .get("tenantId")
            .and_then(serde_json::Value::as_str)
            .unwrap_or(&self.tenant_id)
            .to_string();
        let tenant_id = if purpose.starts_with("tenants.") || purpose.starts_with("rpc.tenants.") {
            self.tenant_id.clone()
        } else {
            audit_tenant_id.clone()
        };
        if let Some((prev_digest, prev_result)) = super::queries::outbox::find_idempotency_result(
            tx.conn(),
            &tenant_id,
            purpose,
            &identity.actor,
            &identity.request_id,
        )
        .await?
        {
            if prev_digest != identity.request_digest {
                return Err(reused_idempotency_key(identity));
            }
            return Ok(serde_json::from_value(prev_result)?);
        }
        let result = tx.scope(operation).await?;
        let result_value = serde_json::to_value(&result)?;
        let scope_key = digest(&(purpose, &tenant_id, &identity.actor, &identity.request_id))?;
        super::queries::outbox::insert_idempotency_result(
            tx.conn(),
            &scope_key,
            &tenant_id,
            purpose,
            &identity.actor,
            &identity.request_id,
            &identity.request_digest,
            &result_value,
            now,
            now.saturating_add(2_592_000),
        )
        .await?;
        let audit_id = trellis_protocol::model::IdKind::Audit.generate();
        super::queries::audit::insert_audit_entry(
            tx.conn(),
            &audit_id,
            Some(&audit_tenant_id),
            Some(&identity.actor),
            purpose,
            &identity.request_id,
            &input_value,
            now,
        )
        .await?;
        tx.pending_audit.push(PendingAuditEvent {
            audit_id,
            actor_principal_id: Some(identity.actor.clone()),
            kind: purpose.to_string(),
            target_id: identity.request_id.clone(),
            created_at: now,
        });
        Ok(result)
    }

    /// Reloads `client_origins` from PostgreSQL (called on local/remote `clients_changed` or 30s
    /// sweep).
    pub(crate) async fn refresh_client_origins(&self) -> Result<(), AuthError> {
        let origins = super::queries::oauth::load_client_origins(&self.pool).await?;
        *self
            .shared
            .client_origins
            .write()
            .unwrap_or_else(|e| e.into_inner()) = Arc::new(origins);
        Ok(())
    }

    /// Clears the cached active issuer signer (called on `issuer_changed` broadcast or rotation).
    pub(crate) fn invalidate_cached_issuer(&self) {
        *self
            .shared
            .current_key
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = None;
    }

    pub(crate) fn subscribe_work_signal(&self) -> tokio::sync::watch::Receiver<u64> {
        self.shared.work_signal.subscribe()
    }

    pub(crate) fn work_signal(&self) -> tokio::sync::watch::Receiver<u64> {
        self.subscribe_work_signal()
    }

    /// Enqueues enforcement work for a policy change in the default tenant scope.
    pub(super) async fn policy_changed(
        tx: &mut PgTx<'_>,
        scope: &super::EnforcementScope,
        now: i64,
    ) -> Result<String, AuthError> {
        super::revocation::enqueue_scope(tx, DEFAULT_TENANT_ID, scope, now).await
    }

    pub(super) fn wake_outgoing(&self) {
        self.shared
            .webhook_signal
            .send_modify(|n| *n = n.wrapping_add(1));
    }

    pub(crate) fn subscribe_webhook_signal(&self) -> tokio::sync::watch::Receiver<u64> {
        self.shared.webhook_signal.subscribe()
    }

    pub(crate) fn subscribe_tenant_signal(&self) -> tokio::sync::watch::Receiver<u64> {
        self.shared.tenant_signal.subscribe()
    }

    pub(super) fn avatar_signer(&self) -> &OnceLock<Arc<super::avatars::AvatarSigner>> {
        &self.shared.avatar_signer
    }

    pub(super) fn note_http_use(&self, tenant: &str, key: &str, now: i64) {
        if let Ok(mut usage) = self.shared.http_usage.lock() {
            if usage.len() < 65536 {
                let latest = usage.entry((tenant.into(), key.into())).or_insert(now);
                *latest = (*latest).max(now);
            }
        }
    }

    pub(crate) async fn flush_http_usage(&self) -> Result<(), AuthError> {
        let samples = std::mem::take(
            &mut *self
                .shared
                .http_usage
                .lock()
                .map_err(|_| AuthError::Unavailable)?,
        );
        let rows = samples
            .into_iter()
            .map(|((tenant, key), at)| serde_json::json!({"tenant":tenant,"key":key,"at":at}))
            .collect::<Vec<_>>();
        for page in rows.chunks(500) {
            sqlx::query(
                "UPDATE trellis_platform.http_keys k SET last_used_at=GREATEST(k.last_used_at,s.at)
            FROM jsonb_to_recordset($1) AS s(tenant text,key text,at bigint)
            WHERE k.tenant_id=s.tenant AND k.key_id=s.key",
            )
            .bind(sqlx::types::Json(page))
            .execute(self.pool())
            .await?;
        }
        Ok(())
    }

    pub(crate) fn published_rotation(&self) -> &AtomicU64 {
        &self.shared.published_rotation
    }

    /// Executes an async `SERIALIZABLE` PostgreSQL transaction with automatic
    /// `40001`/`40P01` retry. Flushes audit events and wake hints only after commit.
    pub(crate) async fn transaction<'env, T, F>(
        &self,
        op_name: &'static str,
        mut body: F,
    ) -> Result<T, AuthError>
    where
        F: for<'a> FnMut(
                &'a mut PgTx<'env>,
            )
                -> Pin<Box<dyn Future<Output = Result<T, AuthError>> + Send + 'a>>
            + 'env,
    {
        let mut backoff = Backoff::new(Duration::from_millis(5), Duration::from_millis(250));
        let mut log_limit = LogLimit::new(Duration::from_secs(10));
        let mut attempts: u32 = 0;
        let started = std::time::Instant::now();

        let (value, wake, pending_audit) = loop {
            attempts = attempts.saturating_add(1);
            let retry_elapsed = if attempts > 1 {
                started.elapsed()
            } else {
                Duration::ZERO
            };
            let raw_tx = self
                .pool
                .begin_with("BEGIN ISOLATION LEVEL SERIALIZABLE")
                .await?;
            let mut pg_tx = PgTx::<'env>::new(raw_tx);
            let outcome = body(&mut pg_tx).await;
            let (raw_tx, wake, pending_audit) = pg_tx.into_parts();
            match outcome {
                Ok(value) => match raw_tx.commit().await {
                    Ok(()) => {
                        tracing::debug!(
                            op = op_name,
                            attempts,
                            elapsed_us = started.elapsed().as_micros() as u64,
                            retry_us = retry_elapsed.as_micros() as u64,
                            "platform transaction committed"
                        );
                        if log_limit.recovered() {
                            tracing::info!(
                                op = op_name,
                                attempts,
                                retry_us = retry_elapsed.as_micros() as u64,
                                "serializable platform transaction succeeded after retry"
                            );
                        }
                        break (value, wake, pending_audit);
                    }
                    Err(err) if is_retryable_serialization(&err) && attempts < 32 => {
                        let delay = backoff.failed();
                        if let Some(held) = log_limit.admit() {
                            tracing::warn!(
                                op = op_name,
                                attempts,
                                held,
                                delay_ms = delay.as_millis() as u64,
                                error = %err,
                                "retrying serializable platform transaction after commit conflict"
                            );
                        }
                        tokio::time::sleep(delay).await;
                    }
                    Err(err) => return Err(err.into()),
                },
                Err(err) if err.is_retryable_tx_conflict() && attempts < 32 => {
                    let _ = raw_tx.rollback().await;
                    let delay = backoff.failed();
                    if let Some(held) = log_limit.admit() {
                        tracing::warn!(
                            op = op_name,
                            attempts,
                            held,
                            delay_ms = delay.as_millis() as u64,
                            error = %err,
                            "retrying serializable platform transaction after conflict"
                        );
                    }
                    tokio::time::sleep(delay).await;
                }
                Err(err) => {
                    let _ = raw_tx.rollback().await;
                    return Err(err);
                }
            }
        };

        self.apply_post_commit(wake, pending_audit).await;
        Ok(value)
    }

    /// Executes an idempotent `SERIALIZABLE` Platform mutation with automatic
    /// `40001`/`40P01` retry and audit log recording (carrying `tenant_id` for #270).
    pub(crate) async fn mutate<'env, I, R, F>(
        &self,
        purpose: &'static str,
        identity: &Mutation,
        input: &I,
        now: i64,
        mut operation: F,
    ) -> Result<R, AuthError>
    where
        I: Serialize + Sync,
        R: Serialize + DeserializeOwned,
        F: for<'a> FnMut(
                &'a mut PgTx<'env>,
            )
                -> Pin<Box<dyn Future<Output = Result<R, AuthError>> + Send + 'a>>
            + 'env,
    {
        if trellis_protocol::model::Ulid::parse(&identity.request_id).is_err() {
            return Err(AuthError::Invalid("idempotencyKey must be a ULID".into()));
        }
        if identity.actor.is_empty() {
            return Err(AuthError::Invalid("mutation has no actor".into()));
        }
        let input_canonical = json(input)?;
        if identity.request_digest != text_digest(&input_canonical) {
            return Err(AuthError::Invalid(
                "mutation digest does not match its input".into(),
            ));
        }
        let input_value: serde_json::Value = serde_json::from_str(&input_canonical)?;
        let audit_tenant_id = input_value
            .get("tenantId")
            .and_then(serde_json::Value::as_str)
            .unwrap_or(&self.tenant_id)
            .to_string();
        let tenant_id = if purpose.starts_with("tenants.") || purpose.starts_with("rpc.tenants.") {
            self.tenant_id.clone()
        } else {
            audit_tenant_id.clone()
        };
        let scope_key = digest(&(purpose, &tenant_id, &identity.actor, &identity.request_id))?;

        let mut backoff = Backoff::new(Duration::from_millis(5), Duration::from_millis(250));
        let mut log_limit = LogLimit::new(Duration::from_secs(10));
        let mut attempts: u32 = 0;

        let (result, wake, pending_audit) = loop {
            attempts = attempts.saturating_add(1);
            let raw_tx = self
                .pool
                .begin_with("BEGIN ISOLATION LEVEL SERIALIZABLE")
                .await?;
            let mut pg_tx = PgTx::<'env>::new(raw_tx);
            let outcome = async {
                if let Some((prev_digest, prev_result)) =
                    super::queries::outbox::find_idempotency_result(
                        pg_tx.conn(),
                        &tenant_id,
                        purpose,
                        &identity.actor,
                        &identity.request_id,
                    )
                    .await?
                {
                    if prev_digest != identity.request_digest {
                        return Err(reused_idempotency_key(identity));
                    }
                    let decoded: R = serde_json::from_value(prev_result)?;
                    return Ok((decoded, true));
                }

                let result = operation(&mut pg_tx).await?;
                let result_value = serde_json::to_value(&result)?;
                super::queries::outbox::insert_idempotency_result(
                    pg_tx.conn(),
                    &scope_key,
                    &tenant_id,
                    purpose,
                    &identity.actor,
                    &identity.request_id,
                    &identity.request_digest,
                    &result_value,
                    now,
                    now.saturating_add(2_592_000),
                )
                .await?;

                let audit_id = trellis_protocol::model::IdKind::Audit.generate();
                super::queries::audit::insert_audit_entry(
                    pg_tx.conn(),
                    &audit_id,
                    Some(&audit_tenant_id),
                    Some(&identity.actor),
                    purpose,
                    &identity.request_id,
                    &input_value,
                    now,
                )
                .await?;

                pg_tx.pending_audit.push(PendingAuditEvent {
                    audit_id,
                    actor_principal_id: Some(identity.actor.clone()),
                    kind: purpose.to_string(),
                    target_id: identity.request_id.clone(),
                    created_at: now,
                });
                Ok((result, false))
            }
            .await;
            let (raw_tx, wake, pending_audit) = pg_tx.into_parts();
            match outcome {
                Ok((value, replayed)) => match raw_tx.commit().await {
                    Ok(()) => {
                        if replayed {
                            break (value, WakeHints::default(), Vec::new());
                        }
                        break (value, wake, pending_audit);
                    }
                    Err(err) if is_retryable_serialization(&err) && attempts < 32 => {
                        let delay = backoff.failed();
                        if let Some(held) = log_limit.admit() {
                            tracing::warn!(
                                op = purpose,
                                attempts,
                                held,
                                delay_ms = delay.as_millis() as u64,
                                error = %err,
                                "retrying serializable platform mutation after commit conflict"
                            );
                        }
                        tokio::time::sleep(delay).await;
                    }
                    Err(err) => return Err(err.into()),
                },
                Err(err) if err.is_retryable_tx_conflict() && attempts < 32 => {
                    let _ = raw_tx.rollback().await;
                    let delay = backoff.failed();
                    if let Some(held) = log_limit.admit() {
                        tracing::warn!(
                            op = purpose,
                            attempts,
                            held,
                            delay_ms = delay.as_millis() as u64,
                            error = %err,
                            "retrying serializable platform mutation after conflict"
                        );
                    }
                    tokio::time::sleep(delay).await;
                }
                Err(err) => {
                    let _ = raw_tx.rollback().await;
                    return Err(err);
                }
            }
        };

        self.apply_post_commit(wake, pending_audit).await;
        Ok(result)
    }

    /// Applies post-commit audit notifications, local watch bumps, and NATS control broadcasts.
    pub(crate) async fn apply_post_commit(
        &self,
        wake: WakeHints,
        pending_audit: Vec<PendingAuditEvent>,
    ) {
        for event in pending_audit {
            super::audit::emit_post_commit_audit(
                &event.audit_id,
                event.actor_principal_id.as_deref(),
                &event.kind,
                &event.target_id,
                event.created_at,
            );
        }
        if wake.clients_changed {
            let _ = self.refresh_client_origins().await;
            self.broadcast_control("clients_changed").await;
        }
        if wake.work_queued {
            self.shared
                .work_signal
                .send_modify(|n| *n = n.wrapping_add(1));
            self.broadcast_control("work_queued").await;
        }
        if wake.webhooks_changed {
            self.shared
                .webhook_signal
                .send_modify(|n| *n = n.wrapping_add(1));
            self.broadcast_control("webhooks_changed").await;
        }
        if wake.tenants_changed {
            self.shared
                .tenant_signal
                .send_modify(|n| *n = n.wrapping_add(1));
            self.broadcast_control("tenants_changed").await;
        }
        if wake.issuer_changed {
            self.invalidate_cached_issuer();
            self.shared
                .issuer_signal
                .send_modify(|n| *n = n.wrapping_add(1));
            self.broadcast_control("issuer_changed").await;
        }
        if wake.oidc_changed {
            self.shared
                .oidc_signal
                .send_modify(|n| *n = n.wrapping_add(1));
            self.broadcast_control("oidc_changed").await;
        }
        if wake.config_changed {
            self.shared
                .config_signal
                .send_modify(|n| *n = n.wrapping_add(1));
            self.broadcast_control("config_changed").await;
        }
    }

    async fn broadcast_control(&self, kind: &str) {
        if let Some(nats) = self.shared.control_nats.get() {
            let subject = format!("{CONTROL_SUBJECT_PREFIX}.{kind}");
            let _ = nats.publish(subject, bytes::Bytes::new()).await;
        }
    }

    /// Handles a control broadcast received from another replica over NATS.
    pub(crate) async fn handle_remote_control(&self, kind: &str) {
        match kind {
            "clients_changed" => {
                let _ = self.refresh_client_origins().await;
            }
            "work_queued" => {
                self.shared
                    .work_signal
                    .send_modify(|n| *n = n.wrapping_add(1));
            }
            "webhooks_changed" => {
                self.shared
                    .webhook_signal
                    .send_modify(|n| *n = n.wrapping_add(1));
            }
            "tenants_changed" => {
                self.shared
                    .tenant_signal
                    .send_modify(|n| *n = n.wrapping_add(1));
            }
            "issuer_changed" => {
                self.invalidate_cached_issuer();
                self.shared
                    .issuer_signal
                    .send_modify(|n| *n = n.wrapping_add(1));
            }
            "oidc_changed" => {
                self.shared
                    .oidc_signal
                    .send_modify(|n| *n = n.wrapping_add(1));
            }
            "config_changed" => {
                self.shared
                    .config_signal
                    .send_modify(|n| *n = n.wrapping_add(1));
            }
            _ => {}
        }
    }
}

/// `target`, such as "user <id>", changed after the caller read it at `revision`.
pub(super) fn changed_since(target: &str, revision: impl std::fmt::Display) -> AuthError {
    AuthError::Conflict(format!(
        "{target} changed since revision {revision}; reload and try again"
    ))
}

/// Check a write against `target`'s stored revision, `None` when it doesn't exist yet.
pub(super) fn expect_revision(
    target: &str,
    current: Option<u64>,
    expected: u64,
) -> Result<(), AuthError> {
    match (current, expected) {
        (None, 0) => Ok(()),
        (Some(current), expected) if current == expected => Ok(()),
        (None, _) => Err(AuthError::NotFound(format!("no {target}"))),
        (Some(_), 0) => Err(AuthError::Invalid(format!(
            "{target} already exists; edit it instead"
        ))),
        (Some(_), expected) => Err(changed_since(target, expected)),
    }
}

fn reused_idempotency_key(identity: &Mutation) -> AuthError {
    AuthError::Conflict(format!(
        "idempotency key {} was already used for a different request; send this one with a \
        new key",
        identity.request_id
    ))
}

pub(super) fn json(value: &impl Serialize) -> Result<String, AuthError> {
    Ok(canonicalize_json(&serde_json::to_value(value)?)?)
}

pub(crate) fn digest(value: &impl Serialize) -> Result<String, AuthError> {
    Ok(text_digest(&json(value)?))
}

/// Content address of already canonical JSON text.
pub(super) fn text_digest(canonical: &str) -> String {
    URL_SAFE_NO_PAD.encode(Sha256::digest(canonical.as_bytes()))
}

pub(super) fn decode<T: DeserializeOwned>(value: &str) -> Result<T, AuthError> {
    Ok(serde_json::from_str(value)?)
}

/// The wire timestamp for a stored Unix-seconds instant.
pub(super) fn timestamp(seconds: i64) -> Result<trellis_rs::generated::Timestamp, AuthError> {
    trellis_rs::generated::Timestamp::from_unix_seconds(seconds).map_err(|_| AuthError::Unavailable)
}

/// The active issuer key that `signer` signs for.
pub(super) fn issuer_key(signer: &SigningKey) -> AuthorityIssuerKey {
    let key = signer.verifying_key();
    AuthorityIssuerKey {
        key_id: URL_SAFE_NO_PAD.encode(Sha256::digest(key.as_bytes())),
        public_key: URL_SAFE_NO_PAD.encode(key.as_bytes()),
        state: AuthorityIssuerState::Active,
    }
}

/// Decodes a canonical base64url 32-byte key; `name` says which key in errors.
pub(crate) fn decode_custody_key(
    encoded: &str,
    name: &str,
) -> Result<[u8; 32], crate::supervisor::RuntimeError> {
    let invalid =
        |reason: &str| crate::supervisor::RuntimeError::Platform(format!("{name} {reason}"));
    let encoded = encoded.trim();
    let bytes = URL_SAFE_NO_PAD
        .decode(encoded)
        .map_err(|_| invalid("is not base64url"))?;
    if URL_SAFE_NO_PAD.encode(&bytes) != encoded {
        return Err(invalid("is not canonical base64url"));
    }
    bytes
        .try_into()
        .map_err(|_| invalid("must contain exactly 32 bytes"))
}

/// The authorization issuer's signing seed from `secrets.toml`.
pub(crate) fn issuer_signing_key(
    config: &crate::RuntimeConfig,
) -> Result<[u8; 32], crate::supervisor::RuntimeError> {
    let seed = crate::config::secrets_require(
        config.secrets.authorization_issuer_seed.as_ref(),
        "authorization_issuer_seed",
    )?;
    decode_custody_key(seed, "authorization_issuer_seed in secrets.toml")
}

/// The OAuth storage sealing key from `secrets.toml`.
pub(crate) fn oauth_storage_key(
    config: &crate::RuntimeConfig,
) -> Result<[u8; 32], crate::supervisor::RuntimeError> {
    let key = crate::config::secrets_require(
        config.secrets.oauth_storage_key.as_ref(),
        "oauth_storage_key",
    )?;
    decode_custody_key(key, "oauth_storage_key in secrets.toml")
}
