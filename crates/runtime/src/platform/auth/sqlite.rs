use std::{
    path::PathBuf,
    sync::{Arc, Mutex},
};

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use ed25519_dalek::SigningKey;
use ref_cast::RefCast;
use rusqlite::{params, CachedStatement, OptionalExtension, Params, Row, TransactionBehavior};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use trellis_protocol::{
    canonicalize_json, AuthorityIssuerKey, AuthorityIssuerState, ProtocolError,
};

use super::revocation::{enqueue_scope, EnforcementScope};

/// Auth's view of its SQLite connection.
///
/// Every statement Auth runs is constant text, so `query_row`, `execute`, and
/// `prepare` go through the connection's prepared-statement cache instead of
/// parsing and planning the SQL again on each call. Everything else is the
/// ordinary rusqlite connection.
#[derive(RefCast)]
#[repr(transparent)]
pub(crate) struct Connection(rusqlite::Connection);

/// Covers the distinct statements of one busy path, such as admission, with room to spare.
const STATEMENT_CACHE_CAPACITY: usize = 256;

impl Connection {
    pub(crate) fn new(connection: &rusqlite::Connection) -> &Self {
        Self::ref_cast(connection)
    }

    pub(crate) fn query_row<T, P: Params, F: FnOnce(&Row<'_>) -> rusqlite::Result<T>>(
        &self,
        sql: &str,
        params: P,
        row: F,
    ) -> rusqlite::Result<T> {
        self.0.prepare_cached(sql)?.query_row(params, row)
    }

    pub(crate) fn execute<P: Params>(&self, sql: &str, params: P) -> rusqlite::Result<usize> {
        self.0.prepare_cached(sql)?.execute(params)
    }

    pub(crate) fn prepare(&self, sql: &str) -> rusqlite::Result<CachedStatement<'_>> {
        self.0.prepare_cached(sql)
    }
}

impl std::ops::Deref for Connection {
    type Target = rusqlite::Connection;

    fn deref(&self) -> &rusqlite::Connection {
        &self.0
    }
}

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
    /// reused an idempotency key for a different request. The detail says
    /// what changed and that the caller should reload and try again.
    #[error("conflict: {0}")]
    Conflict(String),
    /// An administrator linked an OIDC sign-in that another account has.
    #[error("identity linked to another user")]
    IdentityTaken,
    /// A caller-chosen ID that something else has or had. The detail names
    /// the ID and what holds it.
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
    Storage(#[from] rusqlite::Error),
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
    /// What this failure calls for in background work: a broker or writer that
    /// is unavailable can pass, as can a transient SQLite failure; a database
    /// that is unusable stops Auth; anything else fails the same way again
    /// (see [`crate::storage::Failure`]).
    pub(crate) fn storage_failure(&self) -> crate::storage::Failure {
        use crate::storage::Failure;
        match self {
            Self::Storage(error) => crate::storage::sqlite_failure(error),
            Self::Broker(_) | Self::Unavailable => Failure::Transient,
            _ => Failure::Permanent,
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct AuthSettings {
    pub(crate) avatar_external_fetch_enabled: bool,
    pub(crate) administration: crate::config::AdministrationConfig,
    pub(crate) instance_id: String,
    pub(crate) account: String,
    /// Sign-in's issuer: the Trellis origin.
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
    pub(crate) jobs_db_path: Option<std::path::PathBuf>,
}

impl AuthSettings {
    /// The origin sign-in's cookies and pages belong to.
    pub(crate) fn oauth_origin(&self) -> String {
        url::Url::parse(&self.oauth_issuer)
            .map(|issuer| issuer.origin().ascii_serialization())
            .unwrap_or_default()
    }

    /// Whether the issuer is either an exact origin or a canonical `/t/<tenant>`
    /// path-prefixed tenant issuer on that origin, with nothing a client could
    /// read differently.
    pub(crate) fn canonical_issuer(&self) -> bool {
        let origin = self.oauth_origin();
        if origin.is_empty() || origin.ends_with("://null") {
            return false;
        }
        if self.oauth_issuer == origin {
            return true;
        }
        self.oauth_issuer
            .strip_prefix(&origin)
            .and_then(|rest| rest.strip_prefix("/t/"))
            .is_some_and(|slug| super::tenants::validate_tenant_id(slug).is_ok())
    }

    /// Whether `origin` is sign-in's own and so can't hold an application's
    /// callback.
    pub(crate) fn reserves_origin(&self, origin: &str) -> bool {
        origin == self.oauth_origin()
    }
}

/// Auth's existing platform database owns all policy and effect transactions.
pub(crate) struct SqliteAuthorizationStore {
    /// Reached only through `writer`, which enforces the blocking-pool rule.
    connection: Mutex<crate::blocking::OffloadConnection>,
    /// A read-only connection to the same WAL database, so reads neither wait
    /// for nor delay the writer. Without WAL, reads share the writer.
    reader: Option<Mutex<crate::blocking::OffloadConnection>>,
    pub(super) signer: SigningKey,
    pub(crate) custody_directory: PathBuf,
    current_key: Mutex<Option<(String, SigningKey)>>,
    /// Origins of every usable client's redirect URIs, answered from memory
    /// for CORS and rebuilt after any commit that changed a client row.
    client_origins: std::sync::RwLock<Arc<std::collections::BTreeSet<String>>>,
    /// Set by SQLite's update hook when a statement writes a client table.
    clients_changed: Arc<std::sync::atomic::AtomicBool>,
    /// Set by SQLite's update hook when a statement queues enforcement or effect work.
    work_queued: Arc<std::sync::atomic::AtomicBool>,
    /// Bumped after each commit that queued work, waking the effect workers.
    work_signal: tokio::sync::watch::Sender<u64>,
    /// Set by SQLite's update hook when a statement writes a table webhook intake reads.
    webhooks_changed: Arc<std::sync::atomic::AtomicBool>,
    /// Bumped after each commit that changed what webhook intake serves.
    webhook_signal: tokio::sync::watch::Sender<u64>,
    /// Set by SQLite's update hook when a statement writes `auth_tenants`.
    tenants_changed: Arc<std::sync::atomic::AtomicBool>,
    /// Bumped after each commit that mutated `auth_tenants`.
    tenant_signal: tokio::sync::watch::Sender<u64>,
    pub(super) avatar_signer: std::sync::OnceLock<Arc<super::avatars::AvatarSigner>>,
    /// The issuer chain is in the material registry up to this rotation
    /// sequence; see `publish_issuer_chain`.
    pub(super) published_rotation: std::sync::atomic::AtomicU64,
    /// Deployments whose Operation storage is being prepared, with how many
    /// preparations are under way; see `framework_storage`.
    pub(super) preparing_operations: Mutex<std::collections::BTreeMap<String, usize>>,
    pub(crate) settings: AuthSettings,
}

impl std::fmt::Debug for SqliteAuthorizationStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SqliteAuthorizationStore")
            .field("settings", &self.settings)
            .finish_non_exhaustive()
    }
}

/// Aggregate mutation identity; replay returns the committed result, not effects.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Mutation {
    pub(crate) actor: String,
    pub(crate) request_id: String,
    pub(crate) request_digest: String,
    /// The caller's authorization session when an authenticated RPC made this
    /// mutation. A revocation covering it holds back only that session's own
    /// connection kicks briefly, so the caller still receives and verifies the
    /// reply.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) session: Option<String>,
}

/// `target`, such as "user <id>", changed after the caller read it at
/// `revision`.
pub(super) fn changed_since(target: &str, revision: impl std::fmt::Display) -> AuthError {
    AuthError::Conflict(format!(
        "{target} changed since revision {revision}; reload and try again"
    ))
}

/// Check a write against `target`'s stored revision, `None` when it doesn't
/// exist yet. An `expected` revision of 0 creates it.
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

/// A retry that reused `identity`'s idempotency key for a different request.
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

impl crate::storage::ClassifiedFailure for AuthError {
    fn storage_failure(&self) -> crate::storage::Failure {
        AuthError::storage_failure(self)
    }
}

impl From<AuthError> for crate::supervisor::RuntimeError {
    fn from(error: AuthError) -> Self {
        Self::Platform(error.to_string())
    }
}

/// Run synchronous Auth storage work on Tokio's blocking pool.
///
/// Every store call takes the connection mutex and can wait behind password
/// hashing or IDL compilation, so async code reaches the store only through here.
/// Polled outside a Tokio runtime there is no async worker to protect, and the
/// work runs inline.
pub(crate) async fn blocking<T, E>(
    work: impl FnOnce() -> Result<T, E> + Send + 'static,
) -> Result<T, E>
where
    T: Send + 'static,
    E: From<AuthError> + Send + 'static,
{
    if tokio::runtime::Handle::try_current().is_err() {
        return work();
    }
    crate::blocking::spawn(work).await.unwrap_or_else(|error| {
        tracing::error!(%error, "Auth storage task failed");
        Err(AuthError::Unavailable.into())
    })
}

/// A locked write connection.
pub(crate) struct Writer<'a>(std::sync::MutexGuard<'a, crate::blocking::OffloadConnection>);

impl std::ops::Deref for Writer<'_> {
    type Target = rusqlite::Connection;

    fn deref(&self) -> &rusqlite::Connection {
        &self.0
    }
}

impl std::ops::DerefMut for Writer<'_> {
    fn deref_mut(&mut self) -> &mut rusqlite::Connection {
        &mut self.0
    }
}

/// A locked read connection.
pub(crate) struct Reader<'a>(std::sync::MutexGuard<'a, crate::blocking::OffloadConnection>);

impl std::ops::Deref for Reader<'_> {
    type Target = Connection;

    fn deref(&self) -> &Connection {
        Connection::new(&self.0)
    }
}

/// Open a read-only companion connection when the database runs in WAL mode;
/// in any other journal mode a reader would block the writer's commits.
fn open_reader(
    connection: &rusqlite::Connection,
) -> Result<Option<rusqlite::Connection>, AuthError> {
    let Some(path) = connection.path().filter(|path| !path.is_empty()) else {
        return Ok(None);
    };
    let mode: String = connection.query_row("PRAGMA journal_mode", [], |row| row.get(0))?;
    if !mode.eq_ignore_ascii_case("wal") {
        return Ok(None);
    }
    let reader = rusqlite::Connection::open_with_flags(
        path,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    // The reader waits for a lock as long as the configured writer does.
    let busy_timeout: u64 = connection.query_row("PRAGMA busy_timeout", [], |row| row.get(0))?;
    reader.busy_timeout(std::time::Duration::from_millis(busy_timeout))?;
    reader.set_prepared_statement_cache_capacity(STATEMENT_CACHE_CAPACITY);
    Ok(Some(reader))
}

/// Origins of active registered clients' and validated CIMD clients' redirect URIs.
fn client_origins_in(
    connection: &Connection,
) -> Result<std::collections::BTreeSet<String>, AuthError> {
    let mut statement = connection.prepare(
        "SELECT j.value FROM auth_oauth_clients c,\
        json_each(c.redirect_uris_json) j \
        WHERE c.state='active' \
        UNION ALL SELECT j.value \
        FROM auth_cimd_clients c,json_each(c.metadata_json,'$.redirect_uris') \
        j \
        WHERE NOT EXISTS(SELECT 1 \
        FROM auth_oauth_clients r \
        WHERE r.client_id=c.client_id)",
    )?;
    let uris = statement.query_map([], |row| row.get::<_, String>(0))?;
    let mut origins = std::collections::BTreeSet::new();
    for uri in uris {
        if let Ok(uri) = url::Url::parse(&uri?) {
            origins.insert(uri.origin().ascii_serialization());
        }
    }
    Ok(origins)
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

pub(crate) fn read_custody_key(
    path: &std::path::Path,
) -> Result<[u8; 32], crate::supervisor::RuntimeError> {
    use crate::supervisor::RuntimeError;
    use std::io::Read as _;
    let invalid =
        |reason: &str| RuntimeError::Platform(format!("custody key '{}' {reason}", path.display()));
    let unreadable = |error: std::io::Error| invalid(&format!("cannot be read: {error}"));
    let metadata = std::fs::symlink_metadata(path).map_err(unreadable)?;
    if !metadata.is_file() {
        return Err(invalid("must be a regular file"));
    }
    let mut options = std::fs::OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        options.custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC | libc::O_NONBLOCK);
    }
    let file = options.open(path).map_err(unreadable)?;
    let opened = file.metadata().map_err(unreadable)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt as _;
        // SAFETY: geteuid has no arguments or borrowed memory.
        let owner = unsafe { libc::geteuid() };
        if opened.mode() & 0o077 != 0 || opened.uid() != owner {
            return Err(invalid(
                "must be owned by this user without group or world access",
            ));
        }
    }
    if !opened.is_file() || opened.len() > 128 {
        return Err(invalid("must be a regular file"));
    }
    let mut encoded = String::new();
    file.take(128)
        .read_to_string(&mut encoded)
        .map_err(unreadable)?;
    decode_custody_key(&encoded, &format!("custody key '{}'", path.display()))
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

impl SqliteAuthorizationStore {
    /// Open the normally migrated platform database using provisioned custody.
    /// Startup never creates signing or OAuth-storage keys.
    pub(crate) fn open(
        store: &crate::storage::SqliteStore,
        config: &crate::RuntimeConfig,
        account: &str,
    ) -> Result<Self, crate::supervisor::RuntimeError> {
        Self::from_configured_connection(store.open()?, config, account, store)
    }

    pub(crate) fn open_read_only(
        store: &crate::storage::SqliteStore,
        config: &crate::RuntimeConfig,
        account: &str,
    ) -> Result<Self, crate::supervisor::RuntimeError> {
        Self::from_configured_connection(store.open_read_only()?, config, account, store)
    }

    /// Opens `copy`, a snapshot of the installation's database `store`, with
    /// the issuer custody that belongs beside `store`, which it only reads.
    pub(crate) fn open_copy(
        copy: &crate::storage::SqliteStore,
        store: &crate::storage::SqliteStore,
        config: &crate::RuntimeConfig,
        account: &str,
    ) -> Result<Self, crate::supervisor::RuntimeError> {
        Self::from_configured_connection(copy.open()?, config, account, store)
    }

    fn from_configured_connection(
        connection: rusqlite::Connection,
        config: &crate::RuntimeConfig,
        account: &str,
        store: &crate::storage::SqliteStore,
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
            jobs_db_path: config
                .jobs_storage_backend()
                .ok()
                .map(|crate::config::StorageBackend::Sqlite(storage)| storage.path),
        };
        // Successor custody follows the writable, persistent Auth database, not
        // the provisioned seed that may live on a read-only configuration mount.
        let custody_directory = store.path().with_extension("issuer-keys");
        let store = Self::from_connection(connection, signer, settings, custody_directory)
            .map_err(|error| RuntimeError::Platform(error.to_string()))?;
        let initialized: bool = store
            .writer()
            .map_err(|_| RuntimeError::Platform("authorization writer unavailable".into()))?
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM auth_authorization_issuers)",
                [],
                |row| row.get(0),
            )
            .map_err(|error| RuntimeError::Platform(error.to_string()))?;
        if initialized {
            store.issuer().map_err(|error| {
                RuntimeError::Platform(format!(
                    "cannot load committed authorization issuer custody from '{}': {error}; \
                    restore the matching signing-key backup",
                    store.custody_directory.display()
                ))
            })?;
        }
        Ok(store)
    }

    /// Takes an ordinarily initialized platform connection. Initialization and
    /// schema checks remain owned by the normal storage migration runner.
    pub(crate) fn from_connection(
        mut connection: rusqlite::Connection,
        signer: SigningKey,
        settings: AuthSettings,
        custody_directory: PathBuf,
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
        connection.pragma_update(None, "foreign_keys", true)?;
        connection.set_prepared_statement_cache_capacity(STATEMENT_CACHE_CAPACITY);
        let clients_changed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let work_queued = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let webhooks_changed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let tenants_changed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let (changed, queued) = (Arc::clone(&clients_changed), Arc::clone(&work_queued));
        let webhooks = Arc::clone(&webhooks_changed);
        let tenants = Arc::clone(&tenants_changed);
        connection.update_hook(Some(
            move |action: rusqlite::hooks::Action, _: &str, table: &str, _: i64| match table {
                "auth_oauth_clients" | "auth_cimd_clients" => {
                    changed.store(true, std::sync::atomic::Ordering::Release);
                }
                "auth_tenants" => {
                    tenants.store(true, std::sync::atomic::Ordering::Release);
                }
                "auth_webhook_endpoints"
                | "auth_webhook_urls"
                | "auth_webhook_settings"
                | "auth_deployments"
                | "auth_deployment_bindings"
                | "auth_config_revisions"
                | "auth_config_secret_generations" => {
                    webhooks.store(true, std::sync::atomic::Ordering::Release);
                }
                "auth_enforcement_work" | "auth_post_commit_actions"
                    if action == rusqlite::hooks::Action::SQLITE_INSERT =>
                {
                    queued.store(true, std::sync::atomic::Ordering::Release);
                }
                _ => {}
            },
        ))?;
        let client_origins = client_origins_in(Connection::new(&connection))?;
        let reader = open_reader(&connection)?
            .map(crate::blocking::OffloadConnection::new)
            .map(Mutex::new);
        Ok(Self {
            connection: Mutex::new(crate::blocking::OffloadConnection::new(connection)),
            reader,
            signer,
            custody_directory,
            current_key: Mutex::new(None),
            client_origins: std::sync::RwLock::new(Arc::new(client_origins)),
            clients_changed,
            work_queued,
            work_signal: tokio::sync::watch::Sender::new(0),
            webhooks_changed,
            webhook_signal: tokio::sync::watch::Sender::new(0),
            tenants_changed,
            tenant_signal: tokio::sync::watch::Sender::new(0),
            avatar_signer: std::sync::OnceLock::new(),
            published_rotation: std::sync::atomic::AtomicU64::new(0),
            preparing_operations: Mutex::default(),
            settings,
        })
    }

    fn initial_issuer(&self) -> AuthorityIssuerKey {
        issuer_key(&self.signer)
    }

    pub(crate) fn issuer(&self) -> Result<AuthorityIssuerKey, AuthError> {
        let connection = self.writer()?;
        self.current_issuer(Connection::new(&connection))
    }

    pub(crate) fn audit_archive_directory(&self) -> std::path::PathBuf {
        self.custody_directory.with_extension("audit-archives")
    }

    /// Clones the initial Ed25519 issuer signer and custody directory path so
    /// per-tenant [`SqliteAuthorizationStore`] cells share installation issuer custody.
    pub(crate) fn clone_signer_and_custody(&self) -> (SigningKey, PathBuf) {
        (self.signer.clone(), self.custody_directory.clone())
    }

    /// Mirrors committed issuer and rotation rows from `source` (`root_store`)
    /// into this tenant cell's `platform.sqlite` so all tenant cells verify and
    /// sign with the installation's authoritative issuer chain.
    pub(crate) fn sync_issuers_from(
        &self,
        source: &SqliteAuthorizationStore,
    ) -> Result<(), AuthError> {
        let (issuers, rotations) = source.read(|conn| {
            let mut stmt = conn.prepare(
                "SELECT key_id, public_key, is_current, state, activated_at, retired_at, \
                        maximum_acceptance_deadline, created_at, revoked_at \
                 FROM auth_authorization_issuers ORDER BY created_at ASC",
            )?;
            let issuers = stmt
                .query_map([], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, i64>(2)?,
                        row.get::<_, String>(3)?,
                        row.get::<_, i64>(4)?,
                        row.get::<_, Option<i64>>(5)?,
                        row.get::<_, i64>(6)?,
                        row.get::<_, i64>(7)?,
                        row.get::<_, Option<i64>>(8)?,
                    ))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let mut rstmt = conn.prepare(
                "SELECT sequence, previous_key_id, next_key_id, trellis_instance_id, \
                        transport_audience, signed_bytes, activated_at \
                 FROM auth_issuer_rotations ORDER BY sequence ASC",
            )?;
            let rotations = rstmt
                .query_map([], |row| {
                    Ok((
                        row.get::<_, i64>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                        row.get::<_, String>(3)?,
                        row.get::<_, String>(4)?,
                        row.get::<_, Vec<u8>>(5)?,
                        row.get::<_, i64>(6)?,
                    ))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok((issuers, rotations))
        })?;
        self.transaction(|conn| {
            // Clear current flag before upserting so unique partial index never conflicts.
            conn.execute(
                "UPDATE auth_authorization_issuers SET is_current = 0 WHERE is_current = 1",
                [],
            )?;
            for (
                key_id,
                public_key,
                is_current,
                state,
                activated_at,
                retired_at,
                max_deadline,
                created_at,
                revoked_at,
            ) in &issuers
            {
                let exists: bool = conn.query_row(
                    "SELECT EXISTS(SELECT 1 FROM auth_authorization_issuers WHERE key_id=?1)",
                    [key_id],
                    |row| row.get(0),
                )?;
                if !exists {
                    conn.execute(
                        "INSERT INTO auth_authorization_issuers(\
                         key_id,public_key,is_current,state,activated_at,retired_at,\
                         maximum_acceptance_deadline,created_at,revoked_at) \
                         VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9)",
                        params![
                            key_id,
                            public_key,
                            is_current,
                            state,
                            activated_at,
                            retired_at,
                            max_deadline,
                            created_at,
                            revoked_at
                        ],
                    )?;
                } else {
                    conn.execute(
                        "UPDATE auth_authorization_issuers \
                         SET is_current=?2, state=?3, retired_at=COALESCE(retired_at,?4), \
                             maximum_acceptance_deadline=MAX(maximum_acceptance_deadline,?5), \
                             revoked_at=COALESCE(revoked_at,?6) \
                         WHERE key_id=?1",
                        params![
                            key_id,
                            is_current,
                            state,
                            retired_at,
                            max_deadline,
                            revoked_at
                        ],
                    )?;
                }
            }
            for (seq, prev, next, instance_id, audience, signed_bytes, activated_at) in &rotations {
                conn.execute(
                    "INSERT OR IGNORE INTO auth_issuer_rotations(\
                     sequence,previous_key_id,next_key_id,trellis_instance_id,\
                     transport_audience,signed_bytes,activated_at) \
                     VALUES(?1,?2,?3,?4,?5,?6,?7)",
                    params![
                        seq,
                        prev,
                        next,
                        instance_id,
                        audience,
                        signed_bytes,
                        activated_at
                    ],
                )?;
            }
            Ok(())
        })
    }

    /// Mirrors a global user principal (and optional active login session) from
    /// `source` (`root_store`) into this tenant cell's `platform.sqlite` so
    /// role assignments, grants, and OAuth sessions satisfy local FKs.
    pub(crate) fn sync_user_from(
        &self,
        source: &SqliteAuthorizationStore,
        principal_id: &str,
        login_session_id: Option<&str>,
    ) -> Result<(), AuthError> {
        type PrincipalSyncRow = (String, String, i64, i64, i64, Option<i64>, Option<i64>);
        let user = source.read(|conn| {
            let principal: Option<PrincipalSyncRow> = conn
                .query_row(
                    "SELECT kind, state, created_at, updated_at, version, disabled_at, revoked_at \
                     FROM auth_principals WHERE principal_id=?1",
                    [principal_id],
                    |row| {
                        Ok((
                            row.get(0)?,
                            row.get(1)?,
                            row.get(2)?,
                            row.get(3)?,
                            row.get(4)?,
                            row.get(5)?,
                            row.get(6)?,
                        ))
                    },
                )
                .optional()?;
            let login = if let Some(login_id) = login_session_id {
                conn.query_row(
                    "SELECT login_session_id, principal_id, method, provider_id, upstream_issuer, \
                            upstream_subject, verified_claims_json, verified_roles_json, \
                            observed_at, observation_order, fresh_until, expires_at, created_at, \
                            revoked_at, revision \
                     FROM auth_login_sessions WHERE login_session_id=?1 AND principal_id=?2",
                    params![login_id, principal_id],
                    |row| {
                        Ok((
                            row.get::<_, String>(0)?,
                            row.get::<_, String>(1)?,
                            row.get::<_, String>(2)?,
                            row.get::<_, Option<String>>(3)?,
                            row.get::<_, Option<String>>(4)?,
                            row.get::<_, Option<String>>(5)?,
                            row.get::<_, Option<String>>(6)?,
                            row.get::<_, String>(7)?,
                            row.get::<_, i64>(8)?,
                            row.get::<_, i64>(9)?,
                            row.get::<_, Option<i64>>(10)?,
                            row.get::<_, i64>(11)?,
                            row.get::<_, i64>(12)?,
                            row.get::<_, Option<i64>>(13)?,
                            row.get::<_, i64>(14)?,
                        ))
                    },
                )
                .optional()?
            } else {
                None
            };
            Ok((principal, login))
        })?;
        let Some((kind, state, created_at, updated_at, version, disabled_at, revoked_at)) = user.0
        else {
            return Err(AuthError::NotFound(format!("user {principal_id}")));
        };
        self.transaction(|conn| {
            conn.execute(
                "INSERT INTO auth_principals(\
                 principal_id,kind,state,created_at,updated_at,version,disabled_at,revoked_at) \
                 VALUES(?1,?2,?3,?4,?5,?6,?7,?8) \
                 ON CONFLICT(principal_id) DO UPDATE SET \
                 state=excluded.state, updated_at=excluded.updated_at, \
                 version=excluded.version, disabled_at=excluded.disabled_at, \
                 revoked_at=excluded.revoked_at",
                params![
                    principal_id,
                    kind,
                    state,
                    created_at,
                    updated_at,
                    version,
                    disabled_at,
                    revoked_at
                ],
            )?;
            if let Some((
                login_id,
                pid,
                method,
                provider_id,
                upstream_issuer,
                upstream_subject,
                verified_claims,
                verified_roles,
                observed_at,
                observation_order,
                fresh_until,
                expires_at,
                l_created_at,
                l_revoked_at,
                l_revision,
            )) = user.1
            {
                conn.execute(
                    "INSERT INTO auth_login_sessions(\
                     login_session_id,principal_id,method,provider_id,upstream_issuer,\
                     upstream_subject,verified_claims_json,verified_roles_json,observed_at,\
                     observation_order,fresh_until,expires_at,created_at,revoked_at,revision) \
                     VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15) \
                     ON CONFLICT(login_session_id) DO UPDATE SET \
                     revoked_at=excluded.revoked_at, revision=excluded.revision",
                    params![
                        login_id,
                        pid,
                        method,
                        provider_id,
                        upstream_issuer,
                        upstream_subject,
                        verified_claims,
                        verified_roles,
                        observed_at,
                        observation_order,
                        fresh_until,
                        expires_at,
                        l_created_at,
                        l_revoked_at,
                        l_revision
                    ],
                )?;
            }
            Ok(())
        })
    }

    pub(super) fn current_issuer(
        &self,
        connection: &Connection,
    ) -> Result<AuthorityIssuerKey, AuthError> {
        Ok(issuer_key(&self.current_signer(connection)?))
    }

    /// Capture the configured native trust pin and its persisted rotation position.
    pub(crate) fn runtime_authorization_trust(
        &self,
    ) -> Result<trellis_rs::client::RuntimeAuthorizationTrust, AuthError> {
        let connection = self.writer()?;
        let connection = Connection::new(&connection);
        let issuer = self.current_issuer(connection)?;
        let (current, rotation_sequence): (bool, u64) = connection.query_row(
            "SELECT EXISTS(SELECT 1 \
            FROM auth_authorization_issuers \
            WHERE key_id=?1 AND public_key=?2 \
            AND is_current=1 AND state='active' \
            AND revoked_at IS NULL), coalesce((SELECT sequence \
            FROM auth_issuer_rotations \
            WHERE next_key_id=?1 \
            AND trellis_instance_id=?3 \
            AND transport_audience=?4),0)",
            params![
                issuer.key_id,
                issuer.public_key,
                self.settings.instance_id,
                self.settings.account
            ],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        if !current {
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

    pub(super) fn transaction<T>(
        &self,
        operation: impl FnOnce(&Connection) -> Result<T, AuthError>,
    ) -> Result<T, AuthError> {
        let mut connection = self.writer()?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        clear_pending_audit_events();
        let result = match operation(Connection::new(&transaction)) {
            Ok(value) => value,
            Err(error) => {
                clear_pending_audit_events();
                return Err(error);
            }
        };
        if let Err(error) = transaction.commit() {
            clear_pending_audit_events();
            return Err(error.into());
        }
        flush_pending_audit_events();
        self.after_commit(&connection);
        Ok(result)
    }

    /// Takes the database's write lock and gives it back, to learn whether
    /// another connection holds it.
    ///
    /// # Errors
    /// Fails as a write would, such as with "database is locked".
    pub(crate) fn writable(&self) -> Result<(), AuthError> {
        self.rehearse(|_| Ok(()))
    }

    /// Runs `operation` in a write transaction that's always rolled back,
    /// to learn whether it would succeed without keeping what it did.
    pub(super) fn rehearse<T>(
        &self,
        operation: impl FnOnce(&Connection) -> Result<T, AuthError>,
    ) -> Result<T, AuthError> {
        let mut connection = self.writer()?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        clear_pending_audit_events();
        // Dropping the transaction rolls it back.
        let result = operation(Connection::new(&transaction));
        clear_pending_audit_events();
        result
    }

    /// `transaction` for async callers, run on the blocking pool.
    pub(crate) async fn transaction_blocking<T: Send + 'static>(
        self: &Arc<Self>,
        operation: impl FnOnce(&Connection) -> Result<T, AuthError> + Send + 'static,
    ) -> Result<T, AuthError> {
        let store = Arc::clone(self);
        blocking(move || store.transaction(operation)).await
    }

    /// Refresh state derived from committed rows. Runs while the committing
    /// caller still holds the connection, so no other write can interleave.
    pub(super) fn after_commit(&self, connection: &rusqlite::Connection) {
        use std::sync::atomic::Ordering;
        if self.work_queued.swap(false, Ordering::AcqRel) {
            self.work_signal
                .send_modify(|generation| *generation = generation.wrapping_add(1));
        }
        if self.webhooks_changed.swap(false, Ordering::AcqRel) {
            self.webhook_signal
                .send_modify(|generation| *generation = generation.wrapping_add(1));
        }
        if self.tenants_changed.swap(false, Ordering::AcqRel) {
            self.tenant_signal
                .send_modify(|generation| *generation = generation.wrapping_add(1));
        }
        if !self.clients_changed.swap(false, Ordering::AcqRel) {
            return;
        }
        match client_origins_in(Connection::new(connection)) {
            Ok(origins) => match self.client_origins.write() {
                Ok(mut current) => *current = Arc::new(origins),
                Err(_) => self.clients_changed.store(true, Ordering::Release),
            },
            Err(error) => {
                tracing::error!(%error, "cannot refresh OAuth client origins");
                self.clients_changed.store(true, Ordering::Release);
            }
        }
    }

    /// Changes whenever a commit changes an endpoint, a deployment, or the
    /// settings webhook verifiers read.
    pub(crate) fn webhook_signal(&self) -> tokio::sync::watch::Receiver<u64> {
        self.webhook_signal.subscribe()
    }

    /// Changes whenever a commit mutates `auth_tenants`.
    pub(crate) fn tenant_signal(&self) -> tokio::sync::watch::Receiver<u64> {
        self.tenant_signal.subscribe()
    }

    /// Changes whenever a commit queues enforcement or effect work.
    pub(crate) fn work_signal(&self) -> tokio::sync::watch::Receiver<u64> {
        self.work_signal.subscribe()
    }

    /// Whether `origin` serves a redirect URI of a usable client.
    pub(crate) fn allows_client_origin(&self, origin: &str) -> bool {
        self.client_origins
            .read()
            .is_ok_and(|origins| origins.contains(origin))
    }

    /// A consistent snapshot for work that never writes. It takes no write
    /// lock, so it does not wait for or delay writers.
    pub(crate) fn read<T>(
        &self,
        operation: impl FnOnce(&Connection) -> Result<T, AuthError>,
    ) -> Result<T, AuthError> {
        let mut connection = self.reader()?;
        let transaction = connection
            .0
            .transaction_with_behavior(TransactionBehavior::Deferred)?;
        operation(Connection::new(&transaction))
    }

    /// The writer connection. Every write and every transaction locks it here.
    pub(super) fn writer(&self) -> Result<Writer<'_>, AuthError> {
        crate::blocking::assert_off_async_workers();
        self.connection
            .lock()
            .map(Writer)
            .map_err(|_| AuthError::Unavailable)
    }

    /// The connection for a single read-only statement outside a transaction.
    pub(super) fn reader(&self) -> Result<Reader<'_>, AuthError> {
        crate::blocking::assert_off_async_workers();
        self.reader
            .as_ref()
            .unwrap_or(&self.connection)
            .lock()
            .map(Reader)
            .map_err(|_| AuthError::Unavailable)
    }

    pub(super) fn current_signer(&self, connection: &Connection) -> Result<SigningKey, AuthError> {
        let current: Option<String> = connection
            .query_row(
                "SELECT key_id FROM auth_authorization_issuers \
                WHERE is_current=1 AND state='active' \
                AND revoked_at IS NULL",
                [],
                |row| row.get(0),
            )
            .optional()?;
        let current = current.ok_or(AuthError::Denied)?;
        if current == self.initial_issuer().key_id {
            return Ok(self.signer.clone());
        }
        let mut cached = self
            .current_key
            .lock()
            .map_err(|_| AuthError::Unavailable)?;
        if let Some((key_id, key)) = cached.as_ref() {
            if key_id == &current {
                return Ok(key.clone());
            }
        }
        // Persisted IDs are content addresses, never arbitrary filesystem paths.
        let bytes = URL_SAFE_NO_PAD
            .decode(&current)
            .map_err(|_| AuthError::Denied)?;
        if bytes.len() != 32 || URL_SAFE_NO_PAD.encode(&bytes) != current {
            return Err(AuthError::Denied);
        }
        let metadata = std::fs::symlink_metadata(&self.custody_directory)
            .map_err(|_| AuthError::Unavailable)?;
        if !metadata.is_dir() {
            return Err(AuthError::Denied);
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            if metadata.permissions().mode() & 0o077 != 0 {
                return Err(AuthError::Denied);
            }
        }
        let key = SigningKey::from_bytes(
            &read_custody_key(&self.custody_directory.join(format!("{current}.key")))
                .map_err(|error| {
                    tracing::error!(%error, key_id = %current, "cannot load committed issuer signing custody");
                    AuthError::Unavailable
                })?,
        );
        if URL_SAFE_NO_PAD.encode(Sha256::digest(key.verifying_key().as_bytes())) != current {
            return Err(AuthError::Denied);
        }
        *cached = Some((current, key.clone()));
        Ok(key)
    }

    pub(super) fn persist_successor(&self, key_id: &str, seed: &[u8; 32]) -> Result<(), AuthError> {
        use std::{fs, io::Write};
        let write = || -> std::io::Result<()> {
            let mut directory = fs::DirBuilder::new();
            #[cfg(unix)]
            {
                use std::os::unix::fs::DirBuilderExt;
                directory.mode(0o700);
            }
            match directory.create(&self.custody_directory) {
                Ok(()) => {
                    #[cfg(unix)]
                    fs::File::open(
                        self.custody_directory
                            .parent()
                            .ok_or_else(|| std::io::Error::other("missing custody parent"))?,
                    )?
                    .sync_all()?;
                }
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
                Err(error) => return Err(error),
            }
            let metadata = fs::symlink_metadata(&self.custody_directory)?;
            if !metadata.is_dir() {
                return Err(std::io::Error::other("unsafe issuer custody directory"));
            }
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                if metadata.permissions().mode() & 0o077 != 0 {
                    return Err(std::io::Error::other(
                        "issuer custody directory is not private",
                    ));
                }
            }
            let mut options = fs::OpenOptions::new();
            options.write(true).create_new(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                options.mode(0o600);
            }
            let mut file = options.open(self.custody_directory.join(format!("{key_id}.key")))?;
            writeln!(file, "{}", URL_SAFE_NO_PAD.encode(seed))?;
            file.sync_all()?;
            #[cfg(unix)]
            fs::File::open(&self.custody_directory)?.sync_all()?;
            Ok(())
        };
        write().map_err(|error| {
            tracing::error!(%error, key_id, "cannot persist successor issuer signing custody");
            AuthError::Unavailable
        })
    }

    /// The result already recorded for `identity` under `purpose`, read
    /// before work outside the store that a retry of a completed request must
    /// not repeat. A different request under the same key is a conflict. The
    /// later [`Self::mutate`] still rechecks inside its transaction.
    pub(super) fn recorded<T: DeserializeOwned>(
        &self,
        identity: &Mutation,
        purpose: &str,
    ) -> Result<Option<T>, AuthError> {
        self.read(|connection| {
            let previous: Option<(String, String)> = connection
                .query_row(
                    "SELECT request_digest,result_json \
                    FROM auth_idempotency_results \
                    WHERE purpose=?1 AND signer_id=?2 \
                    AND request_id=?3",
                    params![purpose, identity.actor, identity.request_id],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .optional()?;
            previous
                .map(|(previous_digest, result)| {
                    if previous_digest != identity.request_digest {
                        return Err(reused_idempotency_key(identity));
                    }
                    decode(&result)
                })
                .transpose()
        })
    }

    pub(super) fn mutate<T: Serialize + DeserializeOwned>(
        &self,
        identity: &Mutation,
        purpose: &str,
        input: &impl Serialize,
        now: i64,
        operation: impl FnOnce(&Connection) -> Result<T, AuthError>,
    ) -> Result<T, AuthError> {
        self.transaction(|connection| {
            self.mutate_in_transaction(connection, identity, purpose, input, now, operation)
        })
    }

    pub(super) fn mutate_in_transaction<T: Serialize + DeserializeOwned>(
        &self,
        connection: &Connection,
        identity: &Mutation,
        purpose: &str,
        input: &impl Serialize,
        now: i64,
        operation: impl FnOnce(&Connection) -> Result<T, AuthError>,
    ) -> Result<T, AuthError> {
        if trellis_protocol::model::Ulid::parse(&identity.request_id).is_err() {
            return Err(AuthError::Invalid("idempotencyKey must be a ULID".into()));
        }
        if identity.actor.is_empty() {
            return Err(AuthError::Invalid("mutation has no actor".into()));
        }
        if identity.request_digest != digest(input)? {
            return Err(AuthError::Invalid(
                "mutation digest does not match its input".into(),
            ));
        }
        let previous: Option<(String, String)> = connection
            .query_row(
                "SELECT request_digest,result_json \
                FROM auth_idempotency_results \
                WHERE purpose=?1 AND signer_id=?2 \
                AND request_id=?3",
                params![purpose, identity.actor, identity.request_id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        if let Some((previous_digest, result)) = previous {
            if previous_digest != identity.request_digest {
                return Err(reused_idempotency_key(identity));
            }
            return decode(&result);
        }
        let result = operation(connection)?;
        connection.execute(
            "INSERT INTO auth_idempotency_results(scope_key,purpose,signer_id,\
            request_id,request_digest,result_json,created_at,expires_at) \
            VALUES(?1,?2,?3,?4,?5,?6,?7,?8)",
            params![
                digest(&(purpose, &identity.actor, &identity.request_id))?,
                purpose,
                identity.actor,
                identity.request_id,
                identity.request_digest,
                json(&result)?,
                now,
                now.saturating_add(2_592_000)
            ],
        )?;
        let audit_id = trellis_protocol::model::IdKind::Audit.generate();
        let input_json = json(input)?;
        let audit_tenant_id: Option<String> =
            serde_json::from_str::<serde_json::Value>(&input_json)
                .ok()
                .and_then(|value| {
                    value
                        .get("tenantId")
                        .and_then(serde_json::Value::as_str)
                        .map(str::to_owned)
                })
                .or_else(|| {
                    self.settings
                        .oauth_issuer
                        .rsplit_once("/t/")
                        .map(|(_, slug)| slug.to_owned())
                });
        connection.execute(
            "INSERT INTO auth_security_audit(audit_id,actor_principal_id,kind,\
            target_id,data_json,created_at,tenant_id) \
            VALUES(?1,?2,?3,?4,?5,?6,?7)",
            params![
                audit_id,
                identity.actor,
                purpose,
                identity.request_id,
                input_json,
                now,
                audit_tenant_id
            ],
        )?;
        queue_pending_audit_event(PendingAuditEvent {
            audit_id,
            actor_principal_id: Some(identity.actor.clone()),
            kind: purpose.to_string(),
            target_id: identity.request_id.clone(),
            created_at: now,
        });
        Ok(result)
    }

    /// Trusted startup initializes only a new key. An existing pin cannot be
    /// replaced by configuring an unrelated private key on the next restart.
    pub(crate) fn initialize_issuer(&self, now: i64) -> Result<(), AuthError> {
        self.transaction(|connection| {
            let current: Option<String> = connection
                .query_row(
                    "SELECT key_id FROM auth_authorization_issuers WHERE is_current=1",
                    [],
                    |row| row.get(0),
                )
                .optional()?;
            let issuer = self.initial_issuer();
            match current {
                Some(_) => self.current_signer(connection).map(|_| ()),
                None => {
                    let count: i64 = connection.query_row(
                        "SELECT count(*) FROM auth_authorization_issuers",
                        [],
                        |row| row.get(0),
                    )?;
                    if count != 0 {
                        return Err(AuthError::Conflict(
                            "Auth has issuer keys but none is current".into(),
                        ));
                    }
                    connection.execute(
                        "INSERT INTO auth_authorization_issuers(key_id,public_key,is_current,\
                        state,activated_at,maximum_acceptance_deadline,created_at) \
                        VALUES(?1,?2,1,'active',?3,?3,?3)",
                        params![issuer.key_id, issuer.public_key, now],
                    )?;
                    Ok(())
                }
            }
        })
    }

    pub(super) fn policy_changed(
        connection: &Connection,
        scope: &EnforcementScope,
        now: i64,
    ) -> Result<String, AuthError> {
        enqueue_scope(connection, scope, now)
    }
}

struct PendingAuditEvent {
    audit_id: String,
    actor_principal_id: Option<String>,
    kind: String,
    target_id: String,
    created_at: i64,
}

std::thread_local! {
    static PENDING_AUDIT_EVENTS: std::cell::RefCell<Vec<PendingAuditEvent>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

fn queue_pending_audit_event(event: PendingAuditEvent) {
    PENDING_AUDIT_EVENTS.with(|events| events.borrow_mut().push(event));
}

fn clear_pending_audit_events() {
    PENDING_AUDIT_EVENTS.with(|events| events.borrow_mut().clear());
}

fn flush_pending_audit_events() {
    let drained = PENDING_AUDIT_EVENTS.with(|events| std::mem::take(&mut *events.borrow_mut()));
    for event in drained {
        super::audit::emit_post_commit_audit(
            &event.audit_id,
            event.actor_principal_id.as_deref(),
            &event.kind,
            &event.target_id,
            event.created_at,
        );
    }
}
