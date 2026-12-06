//! Moving one service deployment to another installation.
//!
//! See `design/auth/service-export.md`. `Deployments.Export` reads a service
//! deployment, its installed build, instances, enrollment secrets, settings
//! with their secrets opened, webhook endpoints, and the data of its KV
//! buckets, stores and unfinished jobs into one bundle, and changes nothing.
//! The bundle waits, encrypted with a key held only in memory, until its
//! exporter downloads it with `Deployments.Exports.Download`. The CLI
//! encrypts it with the operator's passphrase as it arrives, so the
//! passphrase never reaches Auth.
//!
//! `Deployments.Import` receives the same content as its byte stream, spools
//! it encrypted the same way, and checks every part against the manifest
//! before it changes anything. It then commits the deployment under its own
//! ID, with its instances' public keys, its settings sealed with this
//! installation's storage key, and its resources recorded as pending, and
//! afterwards loads their data. Running the bundle again finishes an import
//! that stopped while loading, loading all of its data again; what that
//! replaces in NATS is listed first and replaced only with approval.
//!
//! The content is a sequence of named entries, each sent as length-prefixed
//! chunks so that a stream snapshot of unknown size can be written as it is
//! read; `manifest.json` comes last and names every other entry with its size
//! and SHA-256.

use crate::platform::auth::rpc::{requested_id, DEPLOYMENT_KINDS};
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::str::FromStr as _;
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use async_nats::header::{HeaderName, HeaderValue};
use async_nats::jetstream::{consumer, context::GetStreamErrorKind, stream, ErrorCode};
use base64::engine::general_purpose::{URL_SAFE, URL_SAFE_NO_PAD};
use base64::Engine as _;
use bytes::BytesMut;
use futures_util::StreamExt as _;
use ring::aead::{Aad, LessSafeKey, Nonce, UnboundKey, CHACHA20_POLY1305};
use ring::rand::{SecureRandom as _, SystemRandom};
use rusqlite::{params, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest as _, Sha256};
use time::format_description::well_known::Rfc3339;
use time::OffsetDateTime;
use tokio::io::{AsyncBufReadExt as _, AsyncRead, AsyncReadExt as _};
use trellis_protocol::model::IdKind;
use trellis_rs::generated::{ParticipantDescriptor, SerializableErrorData, TrellisError};
use trellis_rs::service::{FileTransferInfo, OperationControl, RequestContext, ServerError};
use trellis_runtime_apis::apis::trellis_auth_v1::{errors, operations, rpc, Provider};
use zeroize::Zeroize as _;

use super::access_records::{AccessDocument, AccessOutcome};
use super::config::BundledSettings;
use super::rpc::{caller, rpc_error};
use super::sqlite::{decode, digest, Connection};
use super::{
    blocking, Administration, AuthError, Mutation, OAuthEngine, OAuthStorage,
    SqliteAuthorizationStore,
};

/// The container format this build writes and reads: how entries and the
/// manifest are framed. Frozen at 1 for the first release (0.100.0): changes
/// require human review and explicit approval, and after 0.100.0 must retain
/// automatic conversion and backwards compatibility unless breakage is
/// explicitly approved. See `design/auth/service-export.md`.
const FORMAT: u32 = 1;
/// The first bytes of the content, before the format number.
const MAGIC: &[u8; 16] = b"TRELLIS-SERVICE\n";
/// Bytes per spool chunk and per content chunk this build writes.
const CHUNK: usize = 64 * 1024;
/// The largest content chunk accepted.
const MAX_CHUNK: usize = 1 << 20;
/// The largest JSON entry an import holds in memory. Only the fixed set of
/// documents is accepted, so this bounds them all together too.
const MAX_DOCUMENT: usize = 16 << 20;
/// The most entries a bundle may have: its documents, its jobs, and one
/// logical stream per KV bucket or store.
const MAX_ENTRIES: usize = 1_024;
/// The longest line of `jobs.jsonl`: one logical lifecycle event in JSON.
const MAX_JOB_LINE: usize = 8 << 20;
/// Largest serialized JSON record header in `.kv` / `.store` streams.
const MAX_RECORD_HEADER: usize = 64 * 1024;
/// Maximum value payload size accepted for a single KV entry.
const MAX_KV_VALUE: u64 = 64 << 20;
/// Maximum store key length (matches storage backend path bounds).
const MAX_STORE_KEY: usize = 4_096;
/// Chunk size used when publishing object data into JetStream Object Store.
const STORE_CHUNK_BYTES: usize = 128 * 1024;
/// Pipelined JetStream ACK window for KV and Job imports.
const INFLIGHT_KV: usize = 64;
/// Pipelined JetStream ACK window for Object Store chunk uploads.
const INFLIGHT_STORE_CHUNKS: usize = 8;
/// How long a finished export waits for its download, in seconds.
const EXPORT_LIFETIME: i64 = 3_600;
/// Minimum free filesystem bytes required to start or keep writing a spool.
const MIN_SPOOL_FREE_BYTES: u64 = 128 << 20;
/// Interval at which free filesystem space is re-checked while receiving a bundle.
const SPOOL_SPACE_CHECK_INTERVAL: u64 = 16 << 20;
/// Bounded channel capacity between async producers and the blocking spool writer.
const SPOOL_CHANNEL_CAPACITY: usize = 8;
/// Job lifecycle events after which a run does nothing more.
const SETTLED: [&str; 8] = [
    "completed",
    "failed",
    "cancelled",
    "expired",
    "skipped",
    "stale",
    "dead",
    "dismissed",
];

/// Register the export and import Operations and the export download.
pub(super) fn register<P: ParticipantDescriptor>(
    provider: &mut Provider<'_, P>,
    engine: Arc<OAuthEngine>,
    operational: async_nats::Client,
) {
    let directory = engine
        .server
        .store()
        .authority
        .custody_directory
        .with_extension("bundles");
    // Spools hold keys only in memory, so those left by an earlier run can
    // never be read again.
    let _ = std::fs::remove_dir_all(&directory);
    let exports = Arc::new(Exports {
        directory,
        finished: Mutex::default(),
        export_slots: tokio::sync::Semaphore::new(2),
        import_slots: tokio::sync::Semaphore::new(2),
    });
    let sweep_exports: Weak<Exports> = Arc::downgrade(&exports);
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(60));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        interval.tick().await;
        loop {
            interval.tick().await;
            let Some(exports) = sweep_exports.upgrade() else {
                break;
            };
            exports.sweep_expired(crate::clock::unix_now());
        }
    });
    let (export_engine, export_nats, export_spools) = (
        Arc::clone(&engine),
        operational.clone(),
        Arc::clone(&exports),
    );
    let _ =
        provider.register_deployments_export(move |context, input, operation| {
            let (engine, nats, exports) = (
                Arc::clone(&export_engine),
                export_nats.clone(),
                Arc::clone(&export_spools),
            );
            async move {
                let result = export(&engine, &nats, &exports, &context, &input, &operation).await;
                match result {
                    Ok(output) => operation.complete(output).await.map(|_| ()),
                    Err(error) => operation
                        .fail(
                            failure(&error, |kind, data| match kind {
                                Kind::Auth => operations::DeploymentsExportError::AuthError(
                                    errors::AuthError { error: data },
                                ),
                                Kind::Validation => {
                                    operations::DeploymentsExportError::ValidationError(
                                        errors::ValidationError { error: data },
                                    )
                                }
                                Kind::Unexpected => {
                                    operations::DeploymentsExportError::UnexpectedError(
                                        errors::UnexpectedError { error: data },
                                    )
                                }
                            })
                            .into_provider_failure(),
                        )
                        .await
                        .map(|_| ()),
                }
            }
        });
    let (download_engine, download_exports) = (Arc::clone(&engine), Arc::clone(&exports));
    provider.register_deployments_exports_download(move |context, input| {
        let (engine, exports) = (Arc::clone(&download_engine), Arc::clone(&download_exports));
        async move {
            let actor =
                caller(&context, Some(Administration::ManagePrincipals)).map_err(rpc_error)?;
            let _ =
                caller(&context, Some(Administration::ManageConfigSecrets)).map_err(rpc_error)?;
            {
                let actor = actor.clone();
                engine
                    .server
                    .store()
                    .authority
                    .transaction_blocking(move |connection| require_operator(connection, &actor))
                    .await
                    .map_err(rpc_error)?;
            }
            let export_id = requested_id(&input.export_id, &[IdKind::Export]).map_err(rpc_error)?;
            let now = crate::clock::unix_now();
            let (requires_platform, spool, size, content_digest) =
                exports.finished(&export_id, &actor, now).ok_or_else(|| {
                    rpc_error(AuthError::NotFound(format!(
                        "no finished export {export_id}; exports wait an hour for their download"
                    )))
                })?;
            if requires_platform {
                let _ =
                    caller(&context, Some(Administration::ManagePlatform)).map_err(rpc_error)?;
                let actor = actor.clone();
                engine
                    .server
                    .store()
                    .authority
                    .transaction_blocking(move |connection| {
                        SqliteAuthorizationStore::require_administration(
                            connection,
                            &actor,
                            Administration::ManagePlatform,
                        )
                    })
                    .await
                    .map_err(rpc_error)?;
            }
            let format = &time::format_description::well_known::Rfc3339;
            let at = |seconds: i64| {
                time::OffsetDateTime::from_unix_timestamp(seconds)
                    .ok()
                    .and_then(|at| at.format(format).ok())
                    .unwrap_or_default()
            };
            let plan = context.plan_stream_download_transfer(
                &trellis_rs::service::generate_transfer_id()
                    .map_err(|error| ServerError::Internal(error.to_string()))?,
                &at(now + EXPORT_LIFETIME),
                FileTransferInfo {
                    key: format!("{export_id}.content"),
                    size,
                    updated_at: at(now),
                    digest: format!("SHA-256={content_digest}"),
                    content_type: Some("application/octet-stream".into()),
                    metadata: BTreeMap::new(),
                },
            )?;
            let grant = plan.grant.clone();
            context
                .handle()
                .spawn_stream_download_endpoint(plan, spool_reader(spool))
                .await?;
            Ok(rpc::DeploymentsExportsDownloadOutput {
                response: serde_json::from_value(
                    json!({ "exportId": export_id, "size": size.to_string() }),
                )
                .map_err(|error| ServerError::Internal(error.to_string()))?,
                transfer: Some(grant),
            })
        }
    });
    let (import_engine, import_nats, import_exports) = (engine, operational, exports);
    let _ =
        provider.register_deployments_import(move |context, input, operation| {
            let (engine, nats, exports) = (
                Arc::clone(&import_engine),
                import_nats.clone(),
                Arc::clone(&import_exports),
            );
            async move {
                let result = import(&engine, &nats, &exports, &context, &input, &operation).await;
                match result {
                    Ok(output) => operation.complete(output).await.map(|_| ()),
                    Err(error) => operation
                        .fail(
                            failure(&error, |kind, data| match kind {
                                Kind::Auth => operations::DeploymentsImportError::AuthError(
                                    errors::AuthError { error: data },
                                ),
                                Kind::Validation => {
                                    operations::DeploymentsImportError::ValidationError(
                                        errors::ValidationError { error: data },
                                    )
                                }
                                Kind::Unexpected => {
                                    operations::DeploymentsImportError::UnexpectedError(
                                        errors::UnexpectedError { error: data },
                                    )
                                }
                            })
                            .into_provider_failure(),
                        )
                        .await
                        .map(|_| ()),
                }
            }
        });
}

/// Which declared error a failure is.
enum Kind {
    Auth,
    Validation,
    Unexpected,
}

/// The declared error an Operation fails with, in the words an RPC uses.
fn failure<E>(error: &AuthError, wrap: impl FnOnce(Kind, SerializableErrorData) -> E) -> E {
    let error_id = IdKind::ErrorReference.generate();
    let (kind, code, message) = match error {
        AuthError::NotFound(detail) | AuthError::Hidden(detail, _) => {
            (Kind::Auth, "not_found", detail.clone())
        }
        AuthError::Conflict(detail) => (Kind::Auth, "revision_conflict", detail.clone()),
        AuthError::Denied => (Kind::Auth, "access_denied", "Not authorized".to_owned()),
        AuthError::DeniedNeeding(detail) => (
            Kind::Auth,
            "access_denied",
            format!("Not authorized: {detail}"),
        ),
        AuthError::RateLimited(detail) => (Kind::Auth, "rate_limited", detail.clone()),
        AuthError::Invalid(detail) => (Kind::Validation, "invalid_request", detail.clone()),
        AuthError::ResourceLimit => (
            Kind::Auth,
            "resource_limit",
            "Resource limit reached".to_owned(),
        ),
        AuthError::Unavailable | AuthError::Broker(_) => {
            tracing::error!(error_id = %error_id, %error, "service bundle operation failed");
            (
                Kind::Unexpected,
                "temporarily_unavailable",
                "Temporarily unavailable".to_owned(),
            )
        }
        error => {
            tracing::error!(error_id = %error_id, %error, "service bundle operation failed");
            (
                Kind::Unexpected,
                "server_error",
                "Request failed".to_owned(),
            )
        }
    };
    let error_type = match kind {
        Kind::Auth => errors::AuthError::TYPE,
        Kind::Validation => errors::ValidationError::TYPE,
        Kind::Unexpected => errors::UnexpectedError::TYPE,
    };
    wrap(
        kind,
        SerializableErrorData {
            id: error_id,
            error_type: error_type.to_owned(),
            message,
            context: None,
            trace_id: None,
            extra: [("code".to_owned(), Value::String(code.to_owned()))]
                .into_iter()
                .collect(),
        },
    )
}

/// The caller of an Operation, who must hold both `users.manage` and
/// `config.manageSecrets` in the session that started it.
fn operator(context: &RequestContext) -> Result<String, AuthError> {
    if context.resuming {
        // Neither the bytes being exported nor those being imported survive
        // a restart of Auth.
        return Err(AuthError::Invalid(
            "Trellis restarted while this ran; run it again".into(),
        ));
    }
    let caller = context.caller.as_ref().ok_or(AuthError::Denied)?;
    for administration in [
        Administration::ManagePrincipals,
        Administration::ManageConfigSecrets,
    ] {
        if !caller.holds(administration.capability_id()) {
            return Err(AuthError::DeniedNeeding(format!(
                "moving a service needs {}",
                administration.capability_id()
            )));
        }
    }
    Ok(caller.principal_id.clone())
}

/// Hold both capabilities in current policy, as well as in the session.
fn require_operator(connection: &Connection, actor: &str) -> Result<(), AuthError> {
    for administration in [
        Administration::ManagePrincipals,
        Administration::ManageConfigSecrets,
    ] {
        SqliteAuthorizationStore::require_administration(connection, actor, administration)?;
    }
    Ok(())
}

fn rfc3339(seconds: i64) -> String {
    crate::platform::webhooks::rfc3339(seconds.saturating_mul(1_000))
}

fn io(error: std::io::Error) -> AuthError {
    AuthError::Broker(format!("service bundle spool: {error}"))
}

fn broker(error: impl std::fmt::Display) -> AuthError {
    AuthError::Broker(error.to_string())
}

fn damaged(detail: impl std::fmt::Display) -> AuthError {
    AuthError::Invalid(format!("the bundle is damaged: {detail}"))
}

// ---------------------------------------------------------------------------
// Spools: temporary files encrypted with a key that exists only in memory.

/// A temporary file that is deleted when dropped.
pub(super) struct Spool {
    path: PathBuf,
    key: [u8; 32],
}

impl Drop for Spool {
    fn drop(&mut self) {
        self.key.zeroize();
        let _ = std::fs::remove_file(&self.path);
    }
}

fn spool_key(key: &[u8; 32]) -> LessSafeKey {
    LessSafeKey::new(UnboundKey::new(&CHACHA20_POLY1305, key).expect("32-byte key"))
}

fn spool_nonce(counter: u64) -> Nonce {
    let mut nonce = [0; 12];
    nonce[4..].copy_from_slice(&counter.to_be_bytes());
    Nonce::assume_unique_for_key(nonce)
}

impl Spool {
    /// A new, empty spool in `directory`, and the writer that fills it.
    pub(super) fn create(directory: &Path) -> Result<(Arc<Self>, SpoolWriter), AuthError> {
        let mut builder = std::fs::DirBuilder::new();
        builder.recursive(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt as _;
            builder.mode(0o700);
        }
        builder.create(directory).map_err(io)?;
        let mut key = [0; 32];
        SystemRandom::new()
            .fill(&mut key)
            .map_err(|_| AuthError::Unavailable)?;
        let path = directory.join(ulid::Ulid::generate().to_string());
        let mut options = std::fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt as _;
            options.mode(0o600);
        }
        let file = options.open(&path).map_err(io)?;
        let spool = Arc::new(Self { path, key });
        let writer = SpoolWriter {
            file: std::io::BufWriter::new(file),
            key: spool_key(&key),
            counter: 0,
            pending: Vec::with_capacity(2 * CHUNK),
            hash: Sha256::new(),
            size: 0,
        };
        Ok((spool, writer))
    }

    pub(super) fn reader(&self) -> Result<SpoolReader, AuthError> {
        Ok(SpoolReader {
            file: std::io::BufReader::new(std::fs::File::open(&self.path).map_err(io)?),
            key: spool_key(&self.key),
            counter: 0,
            buffer: Vec::new(),
            position: 0,
            finished: false,
        })
    }
}

/// Encrypts what is written to a spool, chunk by chunk, and hashes it.
pub(super) struct SpoolWriter {
    file: std::io::BufWriter<std::fs::File>,
    key: LessSafeKey,
    counter: u64,
    pending: Vec<u8>,
    hash: Sha256,
    size: u64,
}

impl SpoolWriter {
    fn seal(&mut self, length: usize, last: bool) -> std::io::Result<()> {
        let mut chunk: Vec<u8> = self.pending.drain(..length).collect();
        self.key
            .seal_in_place_append_tag(
                spool_nonce(self.counter),
                Aad::from([u8::from(last)]),
                &mut chunk,
            )
            .map_err(|_| std::io::Error::other("spool sealing failed"))?;
        self.counter += 1;
        self.file.write_all(&[u8::from(last)])?;
        self.file
            .write_all(&u32::try_from(chunk.len()).unwrap_or(u32::MAX).to_be_bytes())?;
        self.file.write_all(&chunk)
    }

    /// Seal the last chunk. Returns the plaintext size and its SHA-256, in
    /// unpadded base64url.
    pub(super) fn finish(mut self) -> Result<(u64, String), AuthError> {
        let length = self.pending.len();
        self.seal(length, true).map_err(io)?;
        self.file.flush().map_err(io)?;
        self.file.get_ref().sync_all().map_err(io)?;
        Ok((self.size, URL_SAFE_NO_PAD.encode(self.hash.finalize())))
    }
}

impl Write for SpoolWriter {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        self.hash.update(data);
        self.size += data.len() as u64;
        self.pending.extend_from_slice(data);
        // The last chunk is sealed by `finish`, so a full one waits until
        // more follows it.
        while self.pending.len() > CHUNK {
            self.seal(CHUNK, false)?;
        }
        Ok(data.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Decrypts a spool as it is read.
pub(super) struct SpoolReader {
    file: std::io::BufReader<std::fs::File>,
    key: LessSafeKey,
    counter: u64,
    buffer: Vec<u8>,
    position: usize,
    finished: bool,
}

impl Read for SpoolReader {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        while self.position == self.buffer.len() {
            if self.finished {
                return Ok(0);
            }
            let mut header = [0; 5];
            self.file.read_exact(&mut header)?;
            let last = header[0] == 1;
            let length = u32::from_be_bytes([header[1], header[2], header[3], header[4]]) as usize;
            if length > CHUNK + 16 {
                return Err(std::io::Error::other("spool chunk too long"));
            }
            self.buffer.resize(length, 0);
            self.file.read_exact(&mut self.buffer)?;
            let plain = self
                .key
                .open_in_place(
                    spool_nonce(self.counter),
                    Aad::from([u8::from(last)]),
                    &mut self.buffer,
                )
                .map_err(|_| std::io::Error::other("spool chunk does not authenticate"))?
                .len();
            self.buffer.truncate(plain);
            self.counter += 1;
            self.position = 0;
            self.finished = last;
        }
        let count = out.len().min(self.buffer.len() - self.position);
        out[..count].copy_from_slice(&self.buffer[self.position..self.position + count]);
        self.position += count;
        Ok(count)
    }
}

/// An async reader of a spool's plaintext, decrypted on the blocking pool.
pub(super) fn spool_reader(spool: Arc<Spool>) -> tokio::io::DuplexStream {
    checked_spool_reader(spool).0
}

/// An async reader of a spool's plaintext paired with a completion signal that
/// reports any producer open/read I/O error instead of letting it look like EOF.
fn checked_spool_reader(
    spool: Arc<Spool>,
) -> (
    tokio::io::DuplexStream,
    tokio::sync::oneshot::Receiver<Result<u64, String>>,
) {
    let (reader, mut writer) = tokio::io::duplex(4 * CHUNK);
    let (done_tx, done_rx) = tokio::sync::oneshot::channel();
    let handle = tokio::runtime::Handle::current();
    tokio::task::spawn_blocking(move || {
        use tokio::io::AsyncWriteExt as _;
        let mut source = match spool.reader() {
            Ok(source) => source,
            Err(error) => {
                tracing::warn!(%error, "cannot open an export's spool");
                let _ = done_tx.send(Err(error.to_string()));
                return;
            }
        };
        let mut buffer = vec![0; CHUNK];
        let mut total = 0u64;
        loop {
            match source.read(&mut buffer) {
                Ok(0) => break,
                Ok(read) => {
                    total = total.saturating_add(read as u64);
                    if handle.block_on(writer.write_all(&buffer[..read])).is_err() {
                        let _ = done_tx.send(Err("spool consumer closed early".into()));
                        return;
                    }
                }
                Err(error) => {
                    tracing::warn!(%error, "cannot read an export's spool");
                    let _ = done_tx.send(Err(error.to_string()));
                    return;
                }
            }
        }
        if let Err(error) = handle.block_on(writer.shutdown()) {
            let _ = done_tx.send(Err(error.to_string()));
            return;
        }
        let _ = done_tx.send(Ok(total));
    });
    (reader, done_rx)
}

async fn finish_spool_read(
    done: tokio::sync::oneshot::Receiver<Result<u64, String>>,
    context: &str,
) -> Result<u64, AuthError> {
    match done.await {
        Ok(Ok(bytes)) => Ok(bytes),
        Ok(Err(message)) => Err(io(std::io::Error::other(format!(
            "{context}: spool read failed: {message}"
        )))),
        Err(_) => Err(io(std::io::Error::other(format!(
            "{context}: spool reader terminated unexpectedly"
        )))),
    }
}

/// Compute the NATS `Nats-TTL` header value for an entry expiring at `expires_at`.
///
/// Uses whole-second floor so repeated moves strictly never round expiry forward.
/// Returns `None` when fewer than 1 second remains (NATS JetStream rejects
/// sub-second `Nats-TTL` headers, and rounding up to `1s` would extend expiry).
fn remaining_ttl_header_until(
    expires_at: OffsetDateTime,
    now_utc: OffsetDateTime,
) -> Option<String> {
    let remaining_secs = (expires_at - now_utc).whole_seconds();
    if remaining_secs <= 0 {
        return None;
    }
    Some(format!("{remaining_secs}s"))
}

enum SpoolWriteMsg {
    Data(Vec<u8>),
    Finish,
}

/// Offloads spool file creation, chunk sealing, flushing, and `sync_all()` to
/// the blocking pool while async producers feed bounded `CHUNK`-sized batches.
struct AsyncSpoolWriter {
    tx: Option<tokio::sync::mpsc::Sender<SpoolWriteMsg>>,
    task: Option<tokio::task::JoinHandle<Result<(u64, String), AuthError>>>,
    pending: Vec<u8>,
    size: u64,
}

impl AsyncSpoolWriter {
    async fn create(directory: PathBuf) -> Result<(Arc<Spool>, Self), AuthError> {
        let (spool, writer) = blocking(move || Spool::create(&directory)).await?;
        let (tx, mut rx) = tokio::sync::mpsc::channel(SPOOL_CHANNEL_CAPACITY);
        let task = tokio::task::spawn_blocking(move || {
            let mut writer = writer;
            while let Some(message) = rx.blocking_recv() {
                match message {
                    SpoolWriteMsg::Data(chunk) => writer.write_all(&chunk).map_err(io)?,
                    SpoolWriteMsg::Finish => return writer.finish(),
                }
            }
            Err(AuthError::Unavailable)
        });
        Ok((
            spool,
            Self {
                tx: Some(tx),
                task: Some(task),
                pending: Vec::with_capacity(CHUNK),
                size: 0,
            },
        ))
    }

    async fn send(&mut self, message: SpoolWriteMsg) -> Result<(), AuthError> {
        let Some(tx) = self.tx.as_ref() else {
            return Err(AuthError::Unavailable);
        };
        if tx.send(message).await.is_ok() {
            return Ok(());
        }
        drop(self.tx.take());
        match self.task.take() {
            Some(task) => match task.await {
                Ok(Err(error)) => Err(error),
                Ok(Ok(_)) | Err(_) => Err(AuthError::Unavailable),
            },
            None => Err(AuthError::Unavailable),
        }
    }

    async fn write_all(&mut self, mut data: &[u8]) -> Result<(), AuthError> {
        self.size = self
            .size
            .checked_add(data.len() as u64)
            .ok_or(AuthError::Unavailable)?;
        while !data.is_empty() {
            if self.pending.is_empty() && data.len() >= CHUNK {
                let (head, rest) = data.split_at(CHUNK);
                self.send(SpoolWriteMsg::Data(head.to_vec())).await?;
                data = rest;
            } else {
                let take = (CHUNK - self.pending.len()).min(data.len());
                self.pending.extend_from_slice(&data[..take]);
                data = &data[take..];
                if self.pending.len() == CHUNK {
                    let batch = std::mem::replace(&mut self.pending, Vec::with_capacity(CHUNK));
                    self.send(SpoolWriteMsg::Data(batch)).await?;
                }
            }
        }
        Ok(())
    }

    async fn finish(mut self) -> Result<(u64, String), AuthError> {
        if !self.pending.is_empty() {
            let tail = std::mem::take(&mut self.pending);
            self.send(SpoolWriteMsg::Data(tail)).await?;
        }
        self.send(SpoolWriteMsg::Finish).await?;
        drop(self.tx.take());
        match self.task.take() {
            Some(task) => task.await.map_err(|_| AuthError::Unavailable)?,
            None => Err(AuthError::Unavailable),
        }
    }
}

async fn ensure_spool_space(directory: &Path, required: u64) -> Result<(), AuthError> {
    let path = directory.to_path_buf();
    let free = blocking(move || {
        let mut probe = path.as_path();
        while !probe.exists() {
            let Some(parent) = probe.parent() else {
                return Ok::<_, AuthError>(None);
            };
            if parent.as_os_str().is_empty() {
                probe = Path::new(".");
                break;
            }
            probe = parent;
        }
        Ok(super::diagnostics::file_system_space(probe).map(|(free, _)| free))
    })
    .await?;
    if let Some(free) = free {
        if free < required {
            tracing::warn!(
                free,
                required,
                "insufficient disk space for service bundle spool"
            );
            return Err(AuthError::ResourceLimit);
        }
    }
    Ok(())
}

/// Exports waiting for their download.
struct Exports {
    directory: PathBuf,
    finished: Mutex<BTreeMap<String, FinishedExport>>,
    export_slots: tokio::sync::Semaphore,
    import_slots: tokio::sync::Semaphore,
}

struct FinishedExport {
    actor: String,
    requires_platform: bool,
    spool: Arc<Spool>,
    size: u64,
    digest: String,
    expires_at: i64,
}

impl Exports {
    fn keep(&self, export_id: String, export: FinishedExport, now: i64) {
        let mut finished = self
            .finished
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        finished.retain(|_, export| export.expires_at > now);
        finished.insert(export_id, export);
    }

    fn sweep_expired(&self, now: i64) {
        let mut finished = self
            .finished
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        finished.retain(|_, export| export.expires_at > now);
    }

    /// Whether the export requires `platform.manage`, along with the spool,
    /// size, and digest of `actor`'s unexpired export.
    fn finished(
        &self,
        export_id: &str,
        actor: &str,
        now: i64,
    ) -> Option<(bool, Arc<Spool>, u64, String)> {
        let mut finished = self
            .finished
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        finished.retain(|_, export| export.expires_at > now);
        finished
            .get(export_id)
            .filter(|export| export.actor == actor)
            .map(|export| {
                (
                    export.requires_platform,
                    Arc::clone(&export.spool),
                    export.size,
                    export.digest.clone(),
                )
            })
    }
}

// ---------------------------------------------------------------------------
// The bundle's content: named entries of length-prefixed chunks.

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Manifest {
    format: u32,
    trellis_version: String,
    export_id: String,
    exported_at: i64,
    source_installation_id: String,
    source_origin: String,
    deployment_id: String,
    entries: Vec<ManifestEntry>,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ManifestEntry {
    name: String,
    size: u64,
    /// Lowercase hex.
    sha256: String,
}

/// Writes the content's entries into an async spool.
struct AsyncContentWriter {
    spool: AsyncSpoolWriter,
    entries: Vec<ManifestEntry>,
}

impl AsyncContentWriter {
    async fn new(mut spool: AsyncSpoolWriter) -> Result<Self, AuthError> {
        spool.write_all(MAGIC).await?;
        spool.write_all(&FORMAT.to_be_bytes()).await?;
        Ok(Self {
            spool,
            entries: Vec::new(),
        })
    }

    async fn begin(&mut self, name: &str) -> Result<AsyncEntryWriter<'_>, AuthError> {
        let length = u16::try_from(name.len()).map_err(|_| AuthError::Unavailable)?;
        self.spool.write_all(&length.to_be_bytes()).await?;
        self.spool.write_all(name.as_bytes()).await?;
        Ok(AsyncEntryWriter {
            spool: &mut self.spool,
            hash: Sha256::new(),
            size: 0,
        })
    }

    async fn end(&mut self, name: &str, (size, sha256): (u64, String)) -> Result<(), AuthError> {
        self.spool.write_all(&0u32.to_be_bytes()).await?;
        self.entries.push(ManifestEntry {
            name: name.to_owned(),
            size,
            sha256,
        });
        Ok(())
    }

    async fn document(&mut self, name: &str, value: &impl Serialize) -> Result<(), AuthError> {
        let bytes = serde_json::to_vec(value)?;
        let mut entry = self.begin(name).await?;
        entry.write_all(&bytes).await?;
        let written = entry.done();
        self.end(name, written).await
    }
}

/// Frames one entry's bytes as they are written, and hashes them.
struct AsyncEntryWriter<'a> {
    spool: &'a mut AsyncSpoolWriter,
    hash: Sha256,
    size: u64,
}

impl AsyncEntryWriter<'_> {
    async fn write_all(&mut self, data: &[u8]) -> Result<(), AuthError> {
        for chunk in data.chunks(CHUNK) {
            self.spool
                .write_all(&u32::try_from(chunk.len()).unwrap_or(0).to_be_bytes())
                .await?;
            self.spool.write_all(chunk).await?;
            self.hash.update(chunk);
            self.size += chunk.len() as u64;
        }
        Ok(())
    }

    fn done(self) -> (u64, String) {
        (self.size, hex(&self.hash.finalize()))
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

// ---------------------------------------------------------------------------
// The documents a bundle holds.

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
#[serde(deny_unknown_fields)]
struct DeploymentDocument {
    deployment_id: String,
    title: String,
    participant_id: String,
    /// `active` or `disabled`: an import keeps a disabled deployment off.
    state: String,
    expires_at: Option<i64>,
    instance_policy: Option<InstancePolicy>,
    webhooks: Vec<WebhookEndpoint>,
    webhook_settings: Vec<WebhookSetting>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    schedules: Vec<trellis_jobs_runtime::ExportedScheduleState>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
#[serde(deny_unknown_fields)]
struct InstancePolicy {
    retire_offline: Option<bool>,
    retire_offline_after: Option<i64>,
    retire_provisioned: Option<bool>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
#[serde(deny_unknown_fields)]
struct WebhookEndpoint {
    endpoint: String,
    service_name: String,
    enabled: bool,
    created_at: i64,
    urls: Vec<WebhookUrl>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
#[serde(deny_unknown_fields)]
struct WebhookUrl {
    url_id: String,
    current: bool,
    created_at: i64,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
#[serde(deny_unknown_fields)]
struct WebhookSetting {
    endpoint: String,
    setting: String,
    value: i64,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
#[serde(deny_unknown_fields)]
struct InstancesDocument {
    instances: Vec<BundledInstance>,
    enrollment_secrets: Vec<BundledEnrollmentSecret>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
#[serde(deny_unknown_fields)]
struct BundledInstance {
    instance_id: String,
    principal_id: String,
    title: String,
    /// `active` or `disabled`.
    state: String,
    identity_public_key: String,
    enrollment_secret_id: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
#[serde(deny_unknown_fields)]
struct BundledEnrollmentSecret {
    secret_id: String,
    title: String,
    /// The SHA-256 of the secret's text; the text was never stored.
    secret_hash: String,
    expires_at: Option<i64>,
    max_instances: i64,
    enrollments_per_hour: i64,
    current_build_only: bool,
    created_at: i64,
    created_by: String,
    updated_at: i64,
    revision: i64,
    last_used_at: Option<i64>,
    revoked_at: Option<i64>,
}

#[derive(Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
#[serde(deny_unknown_fields)]
struct SettingsDocument {
    deployment: Option<BundledSettings>,
    instances: BTreeMap<String, BundledSettings>,
}

/// Backend-neutral logical serialization tag for a bundled resource stream.
#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
enum ResourceEncoding {
    #[serde(rename = "logical-kv-v1")]
    LogicalKvV1,
    #[serde(rename = "logical-store-v1")]
    LogicalStoreV1,
    #[serde(rename = "logical-jobs-v1")]
    LogicalJobsV1,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct BundledResourceConfig {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    history: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    ttl_ms: Option<i64>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct BundledResource {
    /// `kv`, `store` or `job`.
    kind: String,
    name: String,
    resource_id: String,
    allocation_id: String,
    encoding: ResourceEncoding,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    entry: Option<String>,
    #[serde(default)]
    config: BundledResourceConfig,
    messages: u64,
    bytes: u64,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
enum KvEntryOperation {
    Put,
    Delete,
    Purge,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct KvEntryHeader {
    key: String,
    operation: KvEntryOperation,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    revision: Option<String>,
    created_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    expires_at: Option<String>,
    size: u64,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct StoreObjectHeader {
    key: String,
    size: u64,
    sha256: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    modified_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    description: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    metadata: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    headers: BTreeMap<String, Vec<String>>,
}

/// One logical job lifecycle event, queued into the target runtime on import.
#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct JobEventRecord {
    queue: String,
    job_id: String,
    event: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    message_id: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    headers: Vec<(String, String)>,
    payload: Value,
}

const DEPLOYMENT: &str = "deployment.json";
const EVIDENCE: &str = "evidence.json";
const INSTANCES: &str = "instances.json";
const SETTINGS: &str = "settings.json";
const RESOURCES: &str = "resources.json";
const REPORT: &str = "report.json";
const ACCESS: &str = "access.json";
const JOBS: &str = "jobs.jsonl";
const MANIFEST: &str = "manifest.json";

// ---------------------------------------------------------------------------
// Export.

/// Everything an export reads from the Auth database, in one transaction.
struct ExportPlan {
    deployment: DeploymentDocument,
    evidence: Value,
    instances: InstancesDocument,
    settings: SettingsDocument,
    /// `(kind, name, resource ID, allocation ID, physical ID)` of each ready resource.
    resources: Vec<(String, String, String, String, String)>,
    access: AccessDocument,
    operations: bool,
    requires_platform: bool,
}

fn read_export(
    connection: &Connection,
    storage: &OAuthStorage,
    actor: &str,
    deployment_id: &str,
    devices: bool,
) -> Result<ExportPlan, AuthError> {
    require_operator(connection, actor)?;
    let (title, participant, kind, state, expires_at): (
        String,
        String,
        String,
        String,
        Option<i64>,
    ) = connection
        .query_row(
            "SELECT title,participant_id,participant_kind,state,expires_at \
            FROM auth_deployments WHERE deployment_id=?1",
            [deployment_id],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                ))
            },
        )
        .optional()?
        .ok_or_else(|| AuthError::NotFound(format!("no deployment {deployment_id}")))?;
    if state == "revoked" {
        return Err(AuthError::NotFound(format!(
            "deployment {deployment_id} was removed"
        )));
    }
    if kind != "service" && !(devices && kind == "device") {
        return Err(AuthError::Invalid(
            "only services are exported; a device moves by activating it again".into(),
        ));
    }
    if participant.starts_with("trellis.") {
        return Err(AuthError::Invalid(
            "Trellis's own services belong to their installation and are not exported".into(),
        ));
    }
    let (revision, provided, required, optional): (u64, String, String, String) = connection
        .query_row(
            "SELECT installed_revision,provided_apis_json,required_capabilities_json,\
            optional_capabilities_json FROM auth_deployment_bindings WHERE deployment_id=?1",
            [deployment_id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )?;
    let required: Vec<String> = decode(&required)?;
    let optional: Vec<String> = decode(&optional)?;
    // Whoever holds the bundle can create a deployment with what this one holds.
    let mut requires_platform = false;
    for capability in required.iter().chain(&optional) {
        if super::administration::administrative(connection, capability)? {
            requires_platform = true;
            break;
        }
    }
    if requires_platform {
        SqliteAuthorizationStore::require_administration(
            connection,
            actor,
            Administration::ManagePlatform,
        )?;
    }
    let evidence: String = connection.query_row(
        "SELECT projection_json FROM auth_installed_participants \
        WHERE participant_id=?1 AND revision=?2",
        params![participant, revision],
        |row| row.get(0),
    )?;
    let instance_policy = connection
        .query_row(
            "SELECT retire_offline,retire_offline_after,retire_provisioned \
            FROM auth_deployment_instance_policies WHERE deployment_id=?1",
            [deployment_id],
            |row| {
                Ok(InstancePolicy {
                    retire_offline: row.get(0)?,
                    retire_offline_after: row.get(1)?,
                    retire_provisioned: row.get(2)?,
                })
            },
        )
        .optional()?;
    let mut statement = connection.prepare(
        "SELECT endpoint,service_name,enabled,created_at FROM auth_webhook_endpoints \
        WHERE deployment_id=?1 ORDER BY endpoint",
    )?;
    let mut webhooks = statement
        .query_map([deployment_id], |row| {
            Ok(WebhookEndpoint {
                endpoint: row.get(0)?,
                service_name: row.get(1)?,
                enabled: row.get(2)?,
                created_at: row.get(3)?,
                urls: Vec::new(),
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for webhook in &mut webhooks {
        let mut statement = connection.prepare(
            "SELECT url_id,current,created_at FROM auth_webhook_urls \
            WHERE deployment_id=?1 AND endpoint=?2 ORDER BY created_at,url_id",
        )?;
        webhook.urls = statement
            .query_map(params![deployment_id, webhook.endpoint], |row| {
                Ok(WebhookUrl {
                    url_id: row.get(0)?,
                    current: row.get(1)?,
                    created_at: row.get(2)?,
                })
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
    }
    let mut statement = connection.prepare(
        "SELECT endpoint,setting,value FROM auth_webhook_settings WHERE deployment_id=?1 \
        ORDER BY endpoint,setting",
    )?;
    let webhook_settings = statement
        .query_map([deployment_id], |row| {
            Ok(WebhookSetting {
                endpoint: row.get(0)?,
                setting: row.get(1)?,
                value: row.get(2)?,
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    // Retired and removed instances stay behind; so does any instance whose
    // key was never registered, which no process can connect as.
    let mut statement = connection.prepare(
        "SELECT i.instance_id,i.principal_id,i.title,i.state,p.identity_public_key,\
        i.enrollment_secret_id FROM auth_instances i \
        JOIN auth_provisioned_identities p ON p.instance_id=i.instance_id AND p.state='active' \
        WHERE i.deployment_id=?1 AND i.state IN ('active','disabled') ORDER BY i.instance_id",
    )?;
    let instances = statement
        .query_map([deployment_id], |row| {
            Ok(BundledInstance {
                instance_id: row.get(0)?,
                principal_id: row.get(1)?,
                title: row.get(2)?,
                state: row.get(3)?,
                identity_public_key: row.get(4)?,
                enrollment_secret_id: row.get(5)?,
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut statement = connection.prepare(
        "SELECT secret_id,title,secret_hash,expires_at,max_instances,enrollments_per_hour,\
        current_build_only,created_at,created_by,updated_at,revision,last_used_at,revoked_at \
        FROM auth_enrollment_secrets WHERE deployment_id=?1 ORDER BY secret_id",
    )?;
    let enrollment_secrets = statement
        .query_map([deployment_id], |row| {
            Ok(BundledEnrollmentSecret {
                secret_id: row.get(0)?,
                title: row.get(1)?,
                secret_hash: row.get(2)?,
                expires_at: row.get(3)?,
                max_instances: row.get(4)?,
                enrollments_per_hour: row.get(5)?,
                current_build_only: row.get(6)?,
                created_at: row.get(7)?,
                created_by: row.get(8)?,
                updated_at: row.get(9)?,
                revision: row.get(10)?,
                last_used_at: row.get(11)?,
                revoked_at: row.get(12)?,
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut settings = SettingsDocument {
        deployment: super::config::export_settings(connection, storage, deployment_id, None)?,
        instances: BTreeMap::new(),
    };
    for instance in &instances {
        if let Some(overrides) = super::config::export_settings(
            connection,
            storage,
            deployment_id,
            Some(&instance.instance_id),
        )? {
            settings
                .instances
                .insert(instance.instance_id.clone(), overrides);
        }
    }
    let mut statement = connection.prepare(
        "SELECT kind,local_name,resource_id,allocation_id,physical_id FROM auth_resources \
        WHERE owner_kind='deployment' AND owner_id=?1 AND participant_id=?2 AND state='ready' \
        ORDER BY kind,local_name",
    )?;
    let resources = statement
        .query_map(params![deployment_id, participant], |row| {
            Ok((
                row.get(0)?,
                row.get(1)?,
                row.get(2)?,
                row.get(3)?,
                row.get::<_, Option<String>>(4)?.unwrap_or_default(),
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let provided: Vec<super::authorization_sessions::ProviderImplementation> = decode(&provided)?;
    let apis: Vec<String> = provided.into_iter().map(|api| api.api_id).collect();
    let access =
        super::access_records::read_access(connection, Some(&apis), crate::clock::unix_now())?;
    let operations: bool = connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM auth_resource_binding_evidence WHERE owner_kind='deployment' \
        AND owner_id=?1 AND resource_kind='framework_operation')",
        [deployment_id],
        |row| row.get(0),
    )?;
    let schedules = match storage.authority.settings.jobs_db_path.as_ref() {
        Some(path) => match path.try_exists() {
            Ok(true) => {
                let jobs_store =
                    trellis_jobs_runtime::SqliteJobsStore::open(path, Duration::from_secs(5))
                        .map_err(|error| {
                            AuthError::Broker(format!(
                                "failed to open Jobs schedule store for export: {error}"
                            ))
                        })?;
                jobs_store
                    .export_deployment_schedules(deployment_id)
                    .map_err(|error| {
                        AuthError::Broker(format!(
                            "failed to export job schedules for deployment {deployment_id}: {error}"
                        ))
                    })?
            }
            Ok(false) => Vec::new(),
            Err(error) => {
                return Err(AuthError::Broker(format!(
                    "failed to check Jobs schedule store for export: {error}"
                )));
            }
        },
        None => Vec::new(),
    };
    Ok(ExportPlan {
        deployment: DeploymentDocument {
            deployment_id: deployment_id.to_owned(),
            title,
            participant_id: participant,
            state,
            expires_at,
            instance_policy,
            webhooks,
            webhook_settings,
            schedules,
        },
        evidence: decode(&evidence)?,
        instances: InstancesDocument {
            instances,
            enrollment_secrets,
        },
        settings,
        resources,
        access,
        operations,
        requires_platform,
    })
}

/// The URLs of a bundle's webhook endpoints at `origin`.
fn webhook_urls(document: &DeploymentDocument, origin: &str) -> Vec<Value> {
    document
        .webhooks
        .iter()
        .flat_map(|webhook| {
            webhook.urls.iter().map(move |url| {
                let path = format!("/webhooks/{}/{}", webhook.service_name, url.url_id);
                json!({
                    "endpoint": webhook.endpoint,
                    "path": path,
                    "url": format!("{}{path}", origin.trim_end_matches('/')),
                })
            })
        })
        .collect()
}

/// How many messages a stream holds, and whether it exists.
async fn stream_messages(jetstream: &async_nats::jetstream::Context, name: &str) -> Option<u64> {
    let mut stream = jetstream.get_stream(name).await.ok()?;
    stream.info().await.ok().map(|info| info.state.messages)
}

async fn export(
    engine: &Arc<OAuthEngine>,
    nats: &async_nats::Client,
    exports: &Exports,
    context: &RequestContext,
    input: &operations::DeploymentsExportInput,
    operation: &OperationControl<
        trellis_rs::generated::OperationAdapter<operations::DeploymentsExport>,
    >,
) -> Result<operations::DeploymentsExportOutput, AuthError> {
    let actor = operator(context)?;
    let _slot = exports.export_slots.try_acquire().map_err(|_| {
        AuthError::RateLimited("too many concurrent service exports; try again shortly".into())
    })?;
    let deployment_id = requested_id(&input.deployment_id, DEPLOYMENT_KINDS)?;
    let root_storage = engine.server.store().clone();
    let root_store = Arc::clone(&root_storage.authority);
    let req_tid = super::rpc::requested_tenant(None, &input.extra).map(str::to_owned);
    let target = {
        let root_store = Arc::clone(&root_store);
        let engine = Arc::clone(engine);
        let nats = nats.clone();
        let actor = actor.clone();
        blocking(move || {
            root_store.transaction(|conn| require_operator(conn, &actor))?;
            super::rpc::resolve_operator_tenant(
                &root_store,
                &engine,
                &nats,
                &actor,
                req_tid.as_deref(),
                Administration::ManagePrincipals,
            )
        })
        .await?
    };
    let storage = target
        .cell
        .as_ref()
        .map(|cell| cell.storage.clone())
        .unwrap_or(root_storage);
    let store = Arc::clone(&storage.authority);
    let target_nats = &target.nats;
    let delegated = target
        .cell
        .is_some()
        .then(|| (actor.clone(), target.is_system_admin));
    let exported_at = crate::clock::unix_now();
    let session_holds_platform = context
        .caller
        .as_ref()
        .is_some_and(|caller| caller.holds(Administration::ManagePlatform.capability_id()));
    let progress = |step: &str, bytes: u64| {
        let step = step.to_owned();
        async move {
            let progress: operations::DeploymentsExportProgress =
                serde_json::from_value(json!({ "step": step, "bytes": bytes.to_string() }))?;
            operation
                .progress(progress)
                .await
                .map(|_| ())
                .map_err(|error| AuthError::Broker(error.to_string()))
        }
    };
    let exported = export_content_inner(
        &storage,
        target_nats,
        &exports.directory,
        &actor,
        &deployment_id,
        false,
        Some(session_holds_platform),
        delegated,
        &progress,
    )
    .await?;
    let (export_id, spool, size, content_digest, report, requires_platform) = (
        exported.export_id,
        exported.spool,
        exported.size,
        exported.digest,
        exported.report,
        exported.requires_platform,
    );
    let audit = json!({
        "exportId": export_id,
        "contentDigest": content_digest,
        "size": size,
        "instances": exported.instances,
        "secrets": exported.secrets,
        "resources": report["resources"],
    });
    {
        let (actor, deployment_id) = (actor.clone(), deployment_id.clone());
        store
            .transaction_blocking(move |connection| {
                connection.execute(
                    "INSERT INTO auth_security_audit(audit_id,actor_principal_id,kind,\
                    target_id,data_json,created_at) VALUES(?1,?2,'deployment.exported',?3,?4,?5)",
                    params![
                        trellis_protocol::model::IdKind::Audit.generate(),
                        actor,
                        deployment_id,
                        audit.to_string(),
                        exported_at
                    ],
                )?;
                Ok(())
            })
            .await?;
    }
    let expires_at = crate::clock::unix_now() + EXPORT_LIFETIME;
    exports.keep(
        export_id.clone(),
        FinishedExport {
            actor,
            requires_platform,
            spool,
            size,
            digest: content_digest,
            expires_at,
        },
        exported_at,
    );
    Ok(serde_json::from_value(json!({
        "exportId": export_id,
        "size": size.to_string(),
        "expiresAt": rfc3339(expires_at),
        "report": report,
    }))?)
}

/// The content of one deployment's bundle, written to a spool.
pub(super) struct ExportedContent {
    pub(super) spool: Arc<Spool>,
    pub(super) size: u64,
    pub(super) digest: String,
    pub(super) report: Value,
    export_id: String,
    instances: usize,
    secrets: BTreeSet<String>,
    requires_platform: bool,
}

/// Read deployment `deployment_id` into new bundle content in a spool in
/// `directory`, as `actor`, telling `progress` how far it has come. With
/// `devices`, a device deployment is read too, as an installation export
/// does.
pub(super) async fn export_content<F, Fut>(
    storage: &OAuthStorage,
    nats: &async_nats::Client,
    directory: &Path,
    actor: &str,
    deployment_id: &str,
    devices: bool,
    progress: &F,
) -> Result<ExportedContent, AuthError>
where
    F: Fn(&str, u64) -> Fut,
    Fut: std::future::Future<Output = Result<(), AuthError>>,
{
    export_content_inner(
        storage,
        nats,
        directory,
        actor,
        deployment_id,
        devices,
        None,
        None,
        progress,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn export_content_inner<F, Fut>(
    storage: &OAuthStorage,
    nats: &async_nats::Client,
    directory: &Path,
    actor: &str,
    deployment_id: &str,
    devices: bool,
    session_holds_platform: Option<bool>,
    delegated: Option<(String, bool)>,
    progress: &F,
) -> Result<ExportedContent, AuthError>
where
    F: Fn(&str, u64) -> Fut,
    Fut: std::future::Future<Output = Result<(), AuthError>>,
{
    let store = Arc::clone(&storage.authority);
    let exported_at = crate::clock::unix_now();
    let deployment_id = deployment_id.to_owned();
    let plan = {
        let (storage, actor, deployment_id) =
            (storage.clone(), actor.to_owned(), deployment_id.clone());
        blocking(move || {
            let run = || {
                storage.authority.transaction(|connection| {
                    read_export(connection, &storage, &actor, &deployment_id, devices)
                })
            };
            if let Some((a, sys)) = delegated {
                super::administration::with_delegated_tenant_auth(
                    &a,
                    Administration::ManagePrincipals.capability_id(),
                    sys,
                    run,
                )
            } else {
                run()
            }
        })
        .await?
    };
    if plan.requires_platform && session_holds_platform == Some(false) {
        return Err(AuthError::DeniedNeeding(format!(
            "exporting an administrative service needs {}",
            Administration::ManagePlatform.capability_id()
        )));
    }
    let jetstream = async_nats::jetstream::new(nats.clone());
    let mut estimated = 0u64;
    for (kind, _, _, _, physical) in &plan.resources {
        let stream_name = match kind.as_str() {
            "kv" => format!("KV_{physical}"),
            "store" => format!("OBJ_{physical}"),
            _ => continue,
        };
        if let Ok(mut stream) = jetstream.get_stream(&stream_name).await {
            if let Ok(info) = stream.info().await {
                estimated = estimated.saturating_add(info.state.bytes);
            }
        }
    }
    ensure_spool_space(
        directory,
        estimated
            .saturating_add(estimated / 10)
            .saturating_add(MIN_SPOOL_FREE_BYTES),
    )
    .await?;
    progress("reading the service's data", 0).await?;
    let (spool, writer) = AsyncSpoolWriter::create(directory.to_path_buf()).await?;
    let mut content = AsyncContentWriter::new(writer).await?;
    content.document(DEPLOYMENT, &plan.deployment).await?;
    content.document(EVIDENCE, &plan.evidence).await?;
    content.document(INSTANCES, &plan.instances).await?;
    content.document(SETTINGS, &plan.settings).await?;
    let mut resources = Vec::new();
    let mut left_behind = vec![
        "job history and finished jobs".to_owned(),
        "earlier settings revisions".to_owned(),
        "webhook request records".to_owned(),
        "users, and roles and grants that name none of the service's APIs".to_owned(),
        "remembered consent".to_owned(),
        "audit records".to_owned(),
    ];
    // Each job queue's `(resources index, name, publish prefix)`.
    let mut queues = Vec::new();
    for (kind, name, resource_id, allocation_id, physical) in &plan.resources {
        match kind.as_str() {
            "kv" => {
                let entry_name = format!("resources/{resource_id}.kv");
                progress(&format!("copying kv {name}"), content.spool.size).await?;
                let mut entry = content.begin(&entry_name).await?;
                let (history, ttl_ms, messages, bytes) =
                    Box::pin(export_kv_stream(nats, physical, &mut entry)).await?;
                let written = entry.done();
                content.end(&entry_name, written).await?;
                resources.push(BundledResource {
                    kind: kind.clone(),
                    name: name.clone(),
                    resource_id: resource_id.clone(),
                    allocation_id: allocation_id.clone(),
                    encoding: ResourceEncoding::LogicalKvV1,
                    entry: Some(entry_name),
                    config: BundledResourceConfig {
                        history: Some(history),
                        ttl_ms: Some(ttl_ms),
                    },
                    messages,
                    bytes,
                });
            }
            "store" => {
                let entry_name = format!("resources/{resource_id}.store");
                progress(&format!("copying store {name}"), content.spool.size).await?;
                let mut entry = content.begin(&entry_name).await?;
                let (ttl_ms, messages, bytes) =
                    Box::pin(export_store_stream(nats, physical, &mut entry)).await?;
                let written = entry.done();
                content.end(&entry_name, written).await?;
                resources.push(BundledResource {
                    kind: kind.clone(),
                    name: name.clone(),
                    resource_id: resource_id.clone(),
                    allocation_id: allocation_id.clone(),
                    encoding: ResourceEncoding::LogicalStoreV1,
                    entry: Some(entry_name),
                    config: BundledResourceConfig {
                        history: None,
                        ttl_ms: Some(ttl_ms),
                    },
                    messages,
                    bytes,
                });
            }
            "job" => {
                let physical: Value = serde_json::from_str(physical)?;
                let prefix = physical["publish_prefix"]
                    .as_str()
                    .ok_or(AuthError::Unavailable)?
                    .to_owned();
                queues.push((resources.len(), name.clone(), prefix));
                resources.push(BundledResource {
                    kind: kind.clone(),
                    name: name.clone(),
                    resource_id: resource_id.clone(),
                    allocation_id: allocation_id.clone(),
                    encoding: ResourceEncoding::LogicalJobsV1,
                    entry: Some(JOBS.to_owned()),
                    config: BundledResourceConfig::default(),
                    messages: 0,
                    bytes: 0,
                });
            }
            "consumer" | "webhook" => {
                let physical: Value = serde_json::from_str(physical)?;
                if let (Some(stream), Some(consumer)) =
                    (physical["stream"].as_str(), physical["consumer"].as_str())
                {
                    let pending = match jetstream.get_stream(stream).await {
                        Ok(stream) => stream
                            .consumer_info(consumer)
                            .await
                            .map(|info| info.num_pending)
                            .unwrap_or(0),
                        Err(_) => 0,
                    };
                    if pending > 0 {
                        left_behind.push(format!(
                            "{pending} events {} {name} had not processed yet; it starts with \
                            new events",
                            if kind == "webhook" {
                                "webhook endpoint"
                            } else {
                                "consumer"
                            }
                        ));
                    }
                }
            }
            _ => {}
        }
    }
    if !queues.is_empty() {
        progress("copying waiting jobs", content.spool.size).await?;
        let mut entry = content.begin(JOBS).await?;
        for (index, queue, prefix) in &queues {
            let (jobs, bytes) =
                Box::pin(copy_unfinished_jobs(nats, queue, prefix, &mut entry)).await?;
            resources[*index].messages = jobs;
            resources[*index].bytes = bytes;
        }
        let written = entry.done();
        content.end(JOBS, written).await?;
    }
    if plan.operations {
        left_behind.push("the service's Operations, open and finished".to_owned());
    }
    if !plan.deployment.webhooks.is_empty() {
        let intake = crate::platform::webhooks::stream_name(&deployment_id);
        if let Some(waiting) = stream_messages(&jetstream, &intake)
            .await
            .filter(|count| *count > 0)
        {
            left_behind.push(format!(
                "{waiting} webhook requests waiting in the intake stream"
            ));
        }
    }
    content.document(RESOURCES, &resources).await?;
    content.document(ACCESS, &plan.access).await?;
    let settings = store.settings.clone();
    let origin = settings.oauth_origin();
    let report = json!({
        "deploymentId": deployment_id,
        "title": plan.deployment.title,
        "participantId": plan.deployment.participant_id,
        "sourceInstallationId": settings.instance_id,
        "sourceOrigin": origin,
        "contentDigest": "",
        "exportedAt": rfc3339(exported_at),
        "instances": plan.instances.instances.iter().map(|instance| json!({
            "instanceId": instance.instance_id,
            "title": instance.title,
            "state": instance.state,
            "identityPublicKey": instance.identity_public_key,
        })).collect::<Vec<_>>(),
        "enrollmentSecrets": plan.instances.enrollment_secrets.len().to_string(),
        "resources": resources.iter().map(|resource| json!({
            "kind": resource.kind,
            "name": resource.name,
            "messages": resource.messages.to_string(),
            "bytes": resource.bytes.to_string(),
        })).collect::<Vec<_>>(),
        "webhooks": webhook_urls(&plan.deployment, &origin),
        "roles": plan.access.roles.iter().map(|role| json!({
            "roleId": role.role_id,
            "name": role.title,
            "capabilities": role.capabilities,
            "members": role.members.len().to_string(),
        })).collect::<Vec<_>>(),
        "grants": plan.access.grants.iter().fold(
            BTreeMap::<&str, u64>::new(),
            |mut counts, grant| {
                *counts.entry(grant.capability.as_str()).or_default() += 1;
                counts
            },
        ).into_iter().map(|(capability, users)| json!({
            "capability": capability,
            "users": users.to_string(),
        })).collect::<Vec<_>>(),
        "leftBehind": left_behind,
    });
    content.document(REPORT, &report).await?;
    let export_id = IdKind::Export.generate();
    let manifest = Manifest {
        format: FORMAT,
        trellis_version: env!("CARGO_PKG_VERSION").to_owned(),
        export_id: export_id.clone(),
        exported_at,
        source_installation_id: settings.instance_id.clone(),
        source_origin: origin,
        deployment_id: deployment_id.clone(),
        entries: content.entries.clone(),
    };
    let manifest_bytes = serde_json::to_vec(&manifest)?;
    // The manifest is not listed in itself, so it ends without `end`.
    let mut entry = content.begin(MANIFEST).await?;
    entry.write_all(&manifest_bytes).await?;
    entry.done();
    content.spool.write_all(&0u32.to_be_bytes()).await?;
    let (size, content_digest) = content.spool.finish().await?;
    let mut report = report;
    report["contentDigest"] = Value::String(content_digest.clone());
    Ok(ExportedContent {
        spool,
        size,
        digest: content_digest,
        report,
        export_id,
        instances: plan.instances.instances.len(),
        secrets: plan
            .settings
            .deployment
            .iter()
            .chain(plan.settings.instances.values())
            .flat_map(|settings| settings.secrets.keys().cloned())
            .collect(),
        requires_platform: plan.requires_platform,
    })
}

fn is_max_bytes_boundary(error: &impl std::fmt::Display) -> bool {
    error.to_string().eq_ignore_ascii_case(
        "error while processing messages from the stream: 409, Some(\"Message Size Exceeds MaxBytes\")",
    )
}

fn batch_byte_limit(nats: &async_nats::Client) -> usize {
    nats.server_info()
        .max_payload
        .saturating_add(8 * 1024)
        .max(4 << 20)
}

async fn write_record_header(
    out: &mut AsyncEntryWriter<'_>,
    header: &impl Serialize,
) -> Result<(), AuthError> {
    let encoded = serde_json::to_vec(header)?;
    if encoded.len() > MAX_RECORD_HEADER {
        return Err(AuthError::Invalid(
            "service bundle record header exceeds limit".into(),
        ));
    }
    out.write_all(&(encoded.len() as u32).to_be_bytes()).await?;
    out.write_all(&encoded).await
}

fn format_rfc3339(timestamp: OffsetDateTime) -> Result<String, AuthError> {
    timestamp
        .format(&Rfc3339)
        .map_err(|_| AuthError::Unavailable)
}

/// Pulls matching messages from a stream in sequence order using a short-lived
/// ephemeral pull consumer and deletes it when closed.
struct StreamPuller<'a> {
    stream: &'a stream::Stream,
    reader: consumer::Consumer<consumer::pull::Config>,
    max_messages: usize,
    max_bytes: Option<usize>,
    until: u64,
    last: u64,
    done: bool,
}

impl<'a> StreamPuller<'a> {
    async fn open(
        stream: &'a stream::Stream,
        filter_subject: String,
        deliver_policy: consumer::DeliverPolicy,
        headers_only: bool,
        max_messages: usize,
        max_bytes: Option<usize>,
        until: u64,
    ) -> Result<Self, AuthError> {
        let mut reader = stream
            .create_consumer(consumer::pull::Config {
                filter_subject,
                deliver_policy,
                ack_policy: consumer::AckPolicy::None,
                headers_only,
                inactive_threshold: Duration::from_secs(60),
                ..Default::default()
            })
            .await
            .map_err(broker)?;
        let done = if until == 0 {
            true
        } else {
            reader.info().await.map_err(broker)?.num_pending == 0
        };
        Ok(Self {
            stream,
            reader,
            max_messages,
            max_bytes,
            until,
            last: 0,
            done,
        })
    }

    async fn next_batch(
        &mut self,
    ) -> Result<Option<Vec<async_nats::jetstream::Message>>, AuthError> {
        if self.done || self.last >= self.until {
            return Ok(None);
        }
        let mut fetch = self
            .reader
            .fetch()
            .max_messages(self.max_messages)
            .expires(Duration::from_secs(5));
        if let Some(limit) = self.max_bytes {
            fetch = fetch.max_bytes(limit);
        }
        let mut batch = fetch.messages().await.map_err(broker)?;
        let mut received = Vec::new();
        let mut saw_zero_pending = false;
        while let Some(item) = batch.next().await {
            let message = match item {
                Ok(message) => message,
                Err(error) if !received.is_empty() && is_max_bytes_boundary(&error) => break,
                Err(error) => return Err(broker(error)),
            };
            let info = message.info().map_err(broker)?;
            if info.stream_sequence > self.until {
                self.done = true;
                break;
            }
            self.last = info.stream_sequence;
            saw_zero_pending = info.pending == 0;
            received.push(message);
        }
        if received.is_empty() {
            if !self.done {
                if self.reader.info().await.map_err(broker)?.num_pending == 0 {
                    self.done = true;
                    return Ok(None);
                }
                return Err(AuthError::Broker(
                    "the JetStream pull consumer stopped sending messages".into(),
                ));
            }
            return Ok(None);
        }
        if self.last >= self.until || saw_zero_pending {
            self.done = true;
        }
        Ok(Some(received))
    }

    async fn close(self) {
        let _ = self
            .stream
            .delete_consumer(&self.reader.cached_info().name)
            .await;
    }
}

/// Streams every retained KV revision (puts, deletes, and purges) in sequence
/// order as `[u32 BE header_len][KvEntryHeader JSON][raw value bytes]`.
async fn export_kv_stream(
    nats: &async_nats::Client,
    physical: &str,
    out: &mut AsyncEntryWriter<'_>,
) -> Result<(i64, i64, u64, u64), AuthError> {
    let jetstream = async_nats::jetstream::new(nats.clone());
    let stream_name = format!("KV_{physical}");
    let stream = jetstream.get_stream(&stream_name).await.map_err(broker)?;
    let info = stream.cached_info().clone();
    let history = info.config.max_messages_per_subject.max(1);
    let ttl_ms =
        i64::try_from(info.config.max_age.as_millis()).map_err(|_| AuthError::Unavailable)?;
    if info.state.messages == 0 {
        return Ok((history, ttl_ms, 0, 0));
    }
    let subject_prefix = format!("$KV.{physical}.");
    let mut messages = 0u64;
    let mut bytes = 0u64;
    let mut puller = StreamPuller::open(
        &stream,
        format!("{subject_prefix}>"),
        consumer::DeliverPolicy::All,
        false,
        512,
        Some(batch_byte_limit(nats)),
        info.state.last_sequence,
    )
    .await?;
    let result = async {
        while let Some(batch) = puller.next_batch().await? {
            for message in batch {
                let msg_info = message.info().map_err(broker)?;
                let key = message
                    .subject
                    .strip_prefix(&subject_prefix)
                    .ok_or_else(|| {
                        AuthError::Broker(format!(
                            "KV stream {stream_name} holds unexpected subject {}",
                            message.subject
                        ))
                    })?
                    .to_owned();
                let operation = match message
                    .headers
                    .as_ref()
                    .and_then(|headers| headers.get("KV-Operation"))
                    .map(|value| value.as_str())
                {
                    Some("DEL") => KvEntryOperation::Delete,
                    Some("PURGE") => KvEntryOperation::Purge,
                    Some("PUT") => KvEntryOperation::Put,
                    Some(other) => {
                        return Err(AuthError::Broker(format!(
                            "KV stream {stream_name} has unsupported KV-Operation {other:?}"
                        )));
                    }
                    None => match message
                        .headers
                        .as_ref()
                        .and_then(|headers| headers.get("Nats-Marker-Reason"))
                        .map(|value| value.as_str())
                    {
                        Some("MaxAge" | "Purge") => KvEntryOperation::Purge,
                        Some("Remove") => KvEntryOperation::Delete,
                        Some(other) => {
                            return Err(AuthError::Broker(format!(
                                "KV stream {stream_name} has unsupported marker reason {other:?}"
                            )));
                        }
                        None => KvEntryOperation::Put,
                    },
                };
                let payload: &[u8] = if operation == KvEntryOperation::Put {
                    &message.payload
                } else {
                    &[]
                };
                let explicit_ttl_ns = message
                    .headers
                    .as_ref()
                    .and_then(|headers| headers.get("Nats-TTL"))
                    .and_then(|value| parse_nats_ttl_ns(value.as_str()));
                let effective_ttl = explicit_ttl_ns
                    .map(time::Duration::nanoseconds)
                    .or_else(|| (ttl_ms > 0).then(|| time::Duration::milliseconds(ttl_ms)));
                let expires_at = effective_ttl
                    .and_then(|dur| msg_info.published.checked_add(dur))
                    .map(format_rfc3339)
                    .transpose()?;
                let header = KvEntryHeader {
                    key,
                    operation,
                    revision: Some(msg_info.stream_sequence.to_string()),
                    created_at: format_rfc3339(msg_info.published)?,
                    expires_at,
                    size: payload.len() as u64,
                };
                write_record_header(out, &header).await?;
                if !payload.is_empty() {
                    out.write_all(payload).await?;
                }
                messages += 1;
                bytes += payload.len() as u64;
            }
        }
        Ok(())
    }
    .await;
    puller.close().await;
    result?;
    Ok((history, ttl_ms, messages, bytes))
}

fn decode_object_sha256(digest: Option<&str>, stream_name: &str) -> Result<[u8; 32], AuthError> {
    let encoded = digest
        .and_then(|value| value.strip_prefix("SHA-256="))
        .ok_or_else(|| {
            AuthError::Broker(format!("object store {stream_name} is missing SHA-256"))
        })?;
    let bytes = URL_SAFE
        .decode(encoded)
        .or_else(|_| URL_SAFE_NO_PAD.decode(encoded))
        .map_err(|_| {
            AuthError::Broker(format!("object store {stream_name} has invalid SHA-256"))
        })?;
    bytes
        .try_into()
        .map_err(|_| AuthError::Broker(format!("object store {stream_name} has invalid SHA-256")))
}

/// Streams every live object in `OBJ_{physical}` in deterministic key order as
/// `[u32 BE header_len][StoreObjectHeader JSON][raw object bytes]`.
async fn export_store_stream(
    nats: &async_nats::Client,
    physical: &str,
    out: &mut AsyncEntryWriter<'_>,
) -> Result<(i64, u64, u64), AuthError> {
    use async_nats::jetstream::object_store::ObjectInfo;
    let jetstream = async_nats::jetstream::new(nats.clone());
    let stream_name = format!("OBJ_{physical}");
    let stream = jetstream.get_stream(&stream_name).await.map_err(broker)?;
    let info = stream.cached_info().clone();
    let ttl_ms =
        i64::try_from(info.config.max_age.as_millis()).map_err(|_| AuthError::Unavailable)?;
    if info.state.messages == 0 {
        return Ok((ttl_ms, 0, 0));
    }
    let mut live_objects: BTreeMap<String, (ObjectInfo, [u8; 32])> = BTreeMap::new();
    let mut puller = StreamPuller::open(
        &stream,
        format!("$O.{physical}.M.>"),
        consumer::DeliverPolicy::LastPerSubject,
        false,
        256,
        Some(batch_byte_limit(nats)),
        u64::MAX,
    )
    .await?;
    let collect_meta = async {
        while let Some(batch) = puller.next_batch().await? {
            for message in batch {
                let obj: ObjectInfo =
                    serde_json::from_slice(&message.payload).map_err(|error| {
                        AuthError::Broker(format!(
                            "invalid object metadata in {stream_name}: {error}"
                        ))
                    })?;
                if obj.deleted {
                    live_objects.remove(&obj.name);
                    continue;
                }
                if obj.bucket != physical
                    || obj.name.is_empty()
                    || obj.options.as_ref().is_some_and(|opts| opts.link.is_some())
                    || obj.nuid.is_empty()
                    || obj
                        .nuid
                        .chars()
                        .any(|c| c.is_whitespace() || matches!(c, '.' | '*' | '>'))
                    || (obj.size == 0) != (obj.chunks == 0)
                {
                    return Err(AuthError::Broker(format!(
                        "unsupported or corrupt object metadata {:?} in {stream_name}",
                        obj.name
                    )));
                }
                let sha256 = decode_object_sha256(obj.digest.as_deref(), &stream_name)?;
                live_objects.insert(obj.name.clone(), (obj, sha256));
            }
        }
        Ok(())
    }
    .await;
    puller.close().await;
    collect_meta?;
    let mut objects = 0u64;
    let mut total_bytes = 0u64;
    let chunk_byte_limit = Some(batch_byte_limit(nats));
    for (key, (obj, expected_sha256)) in live_objects {
        let mut headers = BTreeMap::new();
        if let Some(map) = &obj.headers {
            for (name, values) in map.iter() {
                let collected: Vec<String> = values
                    .iter()
                    .map(|value| value.as_str().to_owned())
                    .collect();
                if !collected.is_empty() {
                    headers.insert(name.to_string(), collected);
                }
            }
        }
        let header = StoreObjectHeader {
            key,
            size: u64::try_from(obj.size).map_err(|_| AuthError::Unavailable)?,
            sha256: hex(&expected_sha256),
            modified_at: obj.modified.map(format_rfc3339).transpose()?,
            description: obj.description,
            metadata: obj.metadata.into_iter().collect(),
            headers,
        };
        write_record_header(out, &header).await?;
        if obj.size == 0 {
            if Sha256::digest([]).as_slice() != expected_sha256 {
                return Err(AuthError::Broker(format!(
                    "empty object {:?} digest mismatch in {stream_name}",
                    header.key
                )));
            }
        } else {
            let mut received_chunks = 0usize;
            let mut received_bytes = 0usize;
            let mut hasher = Sha256::new();
            let mut chunk_puller = StreamPuller::open(
                &stream,
                format!("$O.{physical}.C.{}", obj.nuid),
                consumer::DeliverPolicy::All,
                false,
                100,
                chunk_byte_limit,
                u64::MAX,
            )
            .await?;
            let copy_chunks = async {
                while let Some(batch) = chunk_puller.next_batch().await? {
                    for message in batch {
                        received_chunks += 1;
                        received_bytes = received_bytes
                            .checked_add(message.payload.len())
                            .ok_or(AuthError::Unavailable)?;
                        if received_chunks > obj.chunks || received_bytes > obj.size {
                            return Err(AuthError::Broker(format!(
                                "object {:?} in {stream_name} exceeded declared chunks/size",
                                header.key
                            )));
                        }
                        hasher.update(&message.payload);
                        out.write_all(&message.payload).await?;
                    }
                }
                Ok(())
            }
            .await;
            chunk_puller.close().await;
            copy_chunks?;
            if received_chunks != obj.chunks
                || received_bytes != obj.size
                || hasher.finalize().as_slice() != expected_sha256
            {
                return Err(AuthError::Broker(format!(
                    "object {:?} in {stream_name} failed integrity verification",
                    header.key
                )));
            }
        }
        objects += 1;
        total_bytes += header.size;
    }
    Ok((ttl_ms, objects, total_bytes))
}

/// Writes the lifecycle events of each job under `prefix` whose last run
/// has not settled into `out`, oldest first, as JSON lines. Returns how many
/// such jobs there are and how many bytes were written.
async fn copy_unfinished_jobs(
    nats: &async_nats::Client,
    queue: &str,
    prefix: &str,
    out: &mut AsyncEntryWriter<'_>,
) -> Result<(u64, u64), AuthError> {
    let jetstream = async_nats::jetstream::new(nats.clone());
    let stream = jetstream
        .get_stream(crate::resources::JOBS_STREAM)
        .await
        .map_err(broker)?;
    let filter_subject = format!("{prefix}.>");
    let mut unfinished = BTreeSet::new();
    let mut header_puller = StreamPuller::open(
        &stream,
        filter_subject.clone(),
        consumer::DeliverPolicy::All,
        true,
        256,
        None,
        u64::MAX,
    )
    .await?;
    let scan_headers = async {
        while let Some(batch) = header_puller.next_batch().await? {
            for message in batch {
                if let Some((job, event)) = message
                    .subject
                    .strip_prefix(prefix)
                    .and_then(|rest| rest.strip_prefix('.'))
                    .and_then(|rest| rest.split_once('.'))
                {
                    if event == "created" || event == "retried" {
                        unfinished.insert(job.to_owned());
                    } else if SETTLED.contains(&event) {
                        unfinished.remove(job);
                    }
                }
            }
        }
        Ok::<_, AuthError>(header_puller.last)
    }
    .await;
    header_puller.close().await;
    let last = scan_headers?;
    if unfinished.is_empty() || last == 0 {
        return Ok((0, 0));
    }
    let mut bytes = 0u64;
    let mut body_puller = StreamPuller::open(
        &stream,
        filter_subject,
        consumer::DeliverPolicy::All,
        false,
        256,
        Some(batch_byte_limit(nats)),
        last,
    )
    .await?;
    let copy_events = async {
        while let Some(batch) = body_puller.next_batch().await? {
            for message in batch {
                let Some((job, event)) = message
                    .subject
                    .strip_prefix(prefix)
                    .and_then(|rest| rest.strip_prefix('.'))
                    .and_then(|rest| rest.split_once('.'))
                else {
                    continue;
                };
                if !unfinished.contains(job) {
                    continue;
                }
                let mut message_id = None;
                let mut headers = Vec::new();
                for (name, values) in message.headers.iter().flat_map(|headers| headers.iter()) {
                    let key = name.to_string();
                    if key.eq_ignore_ascii_case("Nats-Msg-Id") {
                        if message_id.is_none() {
                            message_id =
                                values.iter().next().map(|value| value.as_str().to_owned());
                        }
                    } else if !key.to_ascii_lowercase().starts_with("nats-") {
                        for value in values.iter() {
                            headers.push((key.clone(), value.as_str().to_owned()));
                        }
                    }
                }
                let payload: Value = serde_json::from_slice(&message.payload).map_err(|error| {
                    AuthError::Broker(format!("unfinished job payload on queue {queue}: {error}"))
                })?;
                if !payload.is_object() {
                    return Err(AuthError::Broker(format!(
                        "unfinished job payload on queue {queue} is not a JSON object"
                    )));
                }
                let mut line = serde_json::to_vec(&JobEventRecord {
                    queue: queue.to_owned(),
                    job_id: job.to_owned(),
                    event: event.to_owned(),
                    message_id,
                    headers,
                    payload,
                })?;
                line.push(b'\n');
                out.write_all(&line).await?;
                bytes += line.len() as u64;
            }
        }
        Ok(())
    }
    .await;
    body_puller.close().await;
    copy_events?;
    Ok((unfinished.len() as u64, bytes))
}

// ---------------------------------------------------------------------------
// Import.

/// A bundle's content, received and checked against its manifest.
struct Received {
    manifest: Manifest,
    documents: BTreeMap<String, Vec<u8>>,
    spools: BTreeMap<String, Arc<Spool>>,
    digest: String,
    size: u64,
}

/// Reads exactly `buffer.len()` bytes, hashing them; `false` at a clean end.
async fn read_part(
    stream: &mut (impl AsyncRead + Unpin),
    hash: &mut Sha256,
    buffer: &mut [u8],
    end_allowed: bool,
) -> Result<bool, AuthError> {
    let mut filled = 0;
    while filled < buffer.len() {
        let read = stream
            .read(&mut buffer[filled..])
            .await
            .map_err(|error| AuthError::Invalid(format!("the bundle did not arrive: {error}")))?;
        if read == 0 {
            if filled == 0 && end_allowed {
                return Ok(false);
            }
            return Err(damaged("it ends partway through"));
        }
        filled += read;
    }
    hash.update(&buffer[..]);
    Ok(true)
}

async fn receive(
    stream: &mut (impl AsyncRead + Unpin),
    directory: &Path,
) -> Result<Received, AuthError> {
    ensure_spool_space(directory, MIN_SPOOL_FREE_BYTES).await?;
    let mut hash = Sha256::new();
    let mut size = 0u64;
    let mut next_space_check = SPOOL_SPACE_CHECK_INTERVAL;
    let mut header = [0; 20];
    read_part(stream, &mut hash, &mut header, false).await?;
    if &header[..16] != MAGIC {
        return Err(damaged("it is not a Trellis service bundle"));
    }
    let format = u32::from_be_bytes([header[16], header[17], header[18], header[19]]);
    if format == 0 {
        return Err(damaged("it has container format 0"));
    }
    if format > FORMAT {
        return Err(AuthError::Invalid(format!(
            "the bundle has container format {format}, and this Trellis {} reads format \
            {FORMAT}; a later release made it, so import it into that release or a later one",
            env!("CARGO_PKG_VERSION")
        )));
    }
    size += 20;
    let mut documents = BTreeMap::new();
    let mut spools = BTreeMap::new();
    let mut received: Vec<ManifestEntry> = Vec::new();
    let mut manifest = None;
    let mut unknown = None;
    let mut chunk = Vec::new();
    loop {
        let mut length = [0; 2];
        if !read_part(stream, &mut hash, &mut length, true).await? {
            break;
        }
        if manifest.is_some() {
            return Err(damaged("entries follow its manifest"));
        }
        let mut name = vec![0; usize::from(u16::from_be_bytes(length))];
        read_part(stream, &mut hash, &mut name, false).await?;
        let name = String::from_utf8(name).map_err(|_| damaged("an entry name is not text"))?;
        // The entries this build writes: each document once, the jobs, and a
        // logical `.kv` / `.store` stream named after a resource ID. Any other
        // entry is damage, refused once the manifest has said which release
        // made the bundle.
        let resource_entry = name.strip_prefix("resources/").and_then(|rest| {
            rest.strip_suffix(".kv")
                .or_else(|| rest.strip_suffix(".store"))
        });
        if resource_entry.is_some_and(|resource| {
            resource.len() != 43
                || !resource
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
        }) || received.iter().any(|entry| entry.name == name)
        {
            return Err(damaged(format!("entry name {name:?}")));
        }
        let document = [
            DEPLOYMENT, EVIDENCE, INSTANCES, SETTINGS, RESOURCES, ACCESS, REPORT, MANIFEST,
        ]
        .contains(&name.as_str());
        let read = document || resource_entry.is_some() || name == JOBS;
        if !read && unknown.is_none() {
            unknown = Some(name.clone());
        }
        if received.len() == MAX_ENTRIES {
            return Err(damaged(format!("it has more than {MAX_ENTRIES} entries")));
        }
        size += 2 + name.len() as u64;
        let mut kept = Vec::new();
        let mut spooled = if document || !read {
            None
        } else {
            Some(AsyncSpoolWriter::create(directory.to_path_buf()).await?)
        };
        let mut entry_hash = Sha256::new();
        let mut entry_size = 0u64;
        loop {
            let mut length = [0; 4];
            read_part(stream, &mut hash, &mut length, false).await?;
            size += 4;
            let length = u32::from_be_bytes(length) as usize;
            if length == 0 {
                break;
            }
            if length > MAX_CHUNK {
                return Err(damaged(format!("a chunk of {name} is too long")));
            }
            chunk.resize(length, 0);
            read_part(stream, &mut hash, &mut chunk, false).await?;
            size += length as u64;
            if size >= next_space_check {
                ensure_spool_space(directory, MIN_SPOOL_FREE_BYTES).await?;
                next_space_check = size.saturating_add(SPOOL_SPACE_CHECK_INTERVAL);
            }
            entry_hash.update(&chunk);
            entry_size += length as u64;
            match &mut spooled {
                Some((_, writer)) => writer.write_all(&chunk).await?,
                None if !read => {}
                None => {
                    if kept.len() + chunk.len() > MAX_DOCUMENT {
                        return Err(damaged(format!("{name} is too large")));
                    }
                    kept.extend_from_slice(&chunk);
                }
            }
        }
        let sha256 = hex(&entry_hash.finalize());
        if name == MANIFEST {
            let read = serde_json::from_slice::<Manifest>(&kept)
                .map_err(|error| damaged(format!("its manifest: {error}")))?;
            // A bundle of another release is refused for that, before what
            // it holds is checked against what this release writes.
            importable(
                &read.trellis_version,
                env!("CARGO_PKG_VERSION"),
                "the bundle",
            )?;
            manifest = Some(read);
            continue;
        }
        match spooled {
            Some((spool, writer)) => {
                writer.finish().await?;
                spools.insert(name.clone(), spool);
            }
            None if !read => {}
            None => {
                documents.insert(name.clone(), kept);
            }
        }
        received.push(ManifestEntry {
            name,
            size: entry_size,
            sha256,
        });
    }
    let manifest = manifest.ok_or_else(|| damaged("it has no manifest"))?;
    if manifest.format != format {
        return Err(damaged("its manifest names another format"));
    }
    if let Some(name) = unknown {
        return Err(damaged(format!(
            "it has an entry {name:?} no Trellis writes"
        )));
    }
    let mut listed = manifest.entries.clone();
    listed.sort_by(|left, right| left.name.cmp(&right.name));
    received.sort_by(|left, right| left.name.cmp(&right.name));
    if listed != received {
        let wrong = listed
            .iter()
            .chain(&received)
            .find(|entry| !listed.contains(entry) || !received.contains(entry))
            .map_or_else(String::new, |entry| entry.name.clone());
        return Err(damaged(format!(
            "{wrong} does not match the SHA-256 its manifest gives"
        )));
    }
    Ok(Received {
        manifest,
        documents,
        spools,
        digest: URL_SAFE_NO_PAD.encode(hash.finalize()),
        size,
    })
}

/// The documents an import reads, parsed.
pub(super) struct Bundle {
    received: Received,
    deployment: DeploymentDocument,
    evidence: trellis_idl::PackageEvidence,
    instances: InstancesDocument,
    settings: SettingsDocument,
    resources: Vec<BundledResource>,
    access: AccessDocument,
    report: Value,
}

/// The JSON document `name`.
fn document_value(received: &Received, name: &str) -> Result<Value, AuthError> {
    let bytes = received
        .documents
        .get(name)
        .ok_or_else(|| damaged(format!("it has no {name}")))?;
    serde_json::from_slice(bytes).map_err(|error| damaged(format!("{name}: {error}")))
}

/// `value` read as `T`, refused as damaged naming the field of document
/// `name` that does not fit.
pub(super) fn decoded<T: serde::de::DeserializeOwned>(
    value: Value,
    name: &str,
) -> Result<T, AuthError> {
    serde_path_to_error::deserialize(value).map_err(|error| {
        let path = error.path().to_string();
        if path == "." {
            damaged(format!("{name}: {}", error.inner()))
        } else {
            damaged(format!("{name}: field {path}: {}", error.inner()))
        }
    })
}

/// The document `name` as this build reads it. A field this build does not
/// write is refused as damage.
fn document<T: serde::de::DeserializeOwned>(
    received: &Received,
    name: &str,
) -> Result<T, AuthError> {
    decoded(document_value(received, name)?, name)
}

/// Refuse what `made_by`, the Trellis release that wrote it, wrote when
/// release `here` does not import it: one a later release made, and one an
/// earlier release candidate made. A release imports its own exports and
/// every earlier stable release's, so the promise starts at the first stable
/// release, 0.100.0; every release before it is a candidate. `what` names it.
pub(super) fn importable(made_by: &str, here: &str, what: &str) -> Result<(), AuthError> {
    let release = |text: &str| {
        semver::Version::parse(text).map(|mut version| {
            version.build = semver::BuildMetadata::EMPTY;
            version
        })
    };
    let made = release(made_by).map_err(|_| {
        AuthError::Invalid(format!(
            "{what} names {made_by:?} as the Trellis release that made it, which is not a \
            release"
        ))
    })?;
    let running = release(here).expect("this build's version is a release");
    if made > running {
        return Err(AuthError::Invalid(format!(
            "{what} was made by Trellis {made_by}, and this is Trellis {here}; import it into \
            Trellis {made_by} or later"
        )));
    }
    if made < running && !made.pre.is_empty() {
        return Err(AuthError::Invalid(format!(
            "{what} was made by Trellis {made_by}, a release candidate before this Trellis \
            {here}; release candidates don't import each other's exports, so import it into \
            Trellis {made_by}"
        )));
    }
    Ok(())
}

fn parse(received: Received) -> Result<Bundle, AuthError> {
    let deployment: DeploymentDocument = document(&received, DEPLOYMENT)?;
    if deployment.deployment_id != received.manifest.deployment_id {
        return Err(damaged("its manifest names another deployment"));
    }
    let report = document_value(&received, REPORT)?;
    if !report.is_object() {
        return Err(damaged(format!("{REPORT} is not a JSON object")));
    }
    let access = document(&received, ACCESS)?;
    let evidence = document(&received, EVIDENCE)?;
    let instances = document(&received, INSTANCES)?;
    let settings = document(&received, SETTINGS)?;
    let resources = document(&received, RESOURCES)?;
    Ok(Bundle {
        evidence,
        instances,
        settings,
        resources,
        access,
        report,
        deployment,
        received,
    })
}

/// The bucket a KV or store resource is, from its resource and allocation IDs.
fn bucket(resource: &BundledResource) -> String {
    format!(
        "TRELLIS_RESOURCE_{}_{}",
        resource.resource_id, resource.allocation_id
    )
}

/// The stream a KV or store resource is mapped to in JetStream.
fn resource_stream(resource: &BundledResource) -> String {
    let bucket = bucket(resource);
    if resource.kind == "kv" {
        format!("KV_{bucket}")
    } else {
        format!("OBJ_{bucket}")
    }
}

/// The subject prefix of a job queue's lifecycle messages.
fn job_prefix(deployment_id: &str, resource: &BundledResource) -> Result<String, AuthError> {
    Ok(format!(
        "trellis.jobs.{}.{}_{}",
        digest(&("jobs", deployment_id))?,
        resource.name,
        resource.allocation_id
    ))
}

/// Parse and validate one `JobEventRecord` line into its NATS publish headers
/// and serialized JSON payload bytes.
fn job_event_record(
    line: &[u8],
) -> Result<(JobEventRecord, async_nats::HeaderMap, Vec<u8>), AuthError> {
    let record: JobEventRecord =
        serde_json::from_slice(line).map_err(|error| damaged(format!("{JOBS}: {error}")))?;
    if !record.payload.is_object() {
        return Err(damaged(format!(
            "{JOBS}: a waiting job's payload must be a JSON object"
        )));
    }
    let mut headers = async_nats::HeaderMap::new();
    for (name, value) in &record.headers {
        let refuse = || damaged(format!("{JOBS}: a waiting job's header {name:?}"));
        if name.to_ascii_lowercase().starts_with("nats-") {
            return Err(refuse());
        }
        headers.append(
            HeaderName::from_str(name).map_err(|_| refuse())?,
            HeaderValue::from_str(value).map_err(|_| refuse())?,
        );
    }
    if let Some(message_id) = &record.message_id {
        if message_id.is_empty() {
            return Err(damaged(format!("{JOBS}: empty messageId")));
        }
        let value = HeaderValue::from_str(message_id)
            .map_err(|_| damaged(format!("{JOBS}: invalid messageId")))?;
        headers.insert("Nats-Msg-Id", value);
    }
    let payload = serde_json::to_vec(&record.payload)?;
    Ok((record, headers, payload))
}

/// One subject token an export writes: letters, digits, `-` and `_`.
fn token(text: &str) -> bool {
    !text.is_empty()
        && text
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
}

fn parse_rfc3339(text: &str) -> Option<OffsetDateTime> {
    OffsetDateTime::parse(text, &Rfc3339).ok()
}

fn valid_kv_key(key: &str) -> bool {
    !key.is_empty()
        && key.len() <= MAX_STORE_KEY
        && !key.split('.').any(str::is_empty)
        && key
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'/' | b'_' | b'=' | b'.'))
}

fn decode_sha256_hex(text: &str) -> Option<[u8; 32]> {
    if text.len() != 64 {
        return None;
    }
    let mut out = [0u8; 32];
    let (pairs, _) = text.as_bytes().as_chunks::<2>();
    for (idx, pair) in pairs.iter().enumerate() {
        let nibble = |byte: u8| match byte {
            b'0'..=b'9' => Some(byte - b'0'),
            b'a'..=b'f' => Some(byte - b'a' + 10),
            _ => None,
        };
        out[idx] = (nibble(pair[0])? << 4) | nibble(pair[1])?;
    }
    Some(out)
}

fn read_record_header<R: Read, H: serde::de::DeserializeOwned>(
    reader: &mut R,
    scratch: &mut Vec<u8>,
    context: &str,
) -> Result<Option<H>, AuthError> {
    let mut length = [0u8; 4];
    let mut filled = 0;
    while filled < 4 {
        let read = reader.read(&mut length[filled..]).map_err(io)?;
        if read == 0 {
            if filled == 0 {
                return Ok(None);
            }
            return Err(damaged(format!(
                "{context}: truncated record header length"
            )));
        }
        filled += read;
    }
    let header_len = u32::from_be_bytes(length) as usize;
    if header_len == 0 || header_len > MAX_RECORD_HEADER {
        return Err(damaged(format!(
            "{context}: invalid record header size {header_len}"
        )));
    }
    scratch.resize(header_len, 0);
    reader.read_exact(scratch).map_err(|error| {
        if error.kind() == std::io::ErrorKind::UnexpectedEof {
            damaged(format!("{context}: truncated record header"))
        } else {
            io(error)
        }
    })?;
    serde_json::from_slice(scratch)
        .map(Some)
        .map_err(|error| damaged(format!("{context}: {error}")))
}

fn stream_exact_sync(
    reader: &mut impl Read,
    scratch: &mut Vec<u8>,
    mut remaining: u64,
    mut hasher: Option<&mut Sha256>,
    context: &str,
) -> Result<(), AuthError> {
    if scratch.len() < CHUNK {
        scratch.resize(CHUNK, 0);
    }
    while remaining > 0 {
        let count = usize::try_from(remaining).map_or(CHUNK, |n| n.min(CHUNK));
        reader.read_exact(&mut scratch[..count]).map_err(|error| {
            if error.kind() == std::io::ErrorKind::UnexpectedEof {
                damaged(format!("{context}: truncated record payload"))
            } else {
                io(error)
            }
        })?;
        if let Some(hasher) = hasher.as_deref_mut() {
            hasher.update(&scratch[..count]);
        }
        remaining -= count as u64;
    }
    Ok(())
}

fn validate_kv_stream(resource: &BundledResource, spool: &Spool) -> Result<(), AuthError> {
    let context = format!("kv {}", resource.name);
    let mut reader = std::io::BufReader::new(spool.reader()?);
    let mut scratch = Vec::with_capacity(CHUNK);
    let mut count = 0u64;
    let mut bytes = 0u64;
    while let Some(header) =
        read_record_header::<_, KvEntryHeader>(&mut reader, &mut scratch, &context)?
    {
        if !valid_kv_key(&header.key) {
            return Err(damaged(format!("{context}: invalid key {:?}", header.key)));
        }
        if parse_rfc3339(&header.created_at).is_none() {
            return Err(damaged(format!("{context}: invalid timestamp")));
        }
        if let Some(revision) = &header.revision {
            if revision.is_empty()
                || revision.len() > 256
                || revision.bytes().any(|byte| byte.is_ascii_control())
            {
                return Err(damaged(format!("{context}: invalid revision token")));
            }
        }
        match header.operation {
            KvEntryOperation::Put => {
                if header.size > MAX_KV_VALUE {
                    return Err(damaged(format!(
                        "{context}: KV value exceeds {MAX_KV_VALUE} bytes"
                    )));
                }
            }
            KvEntryOperation::Delete | KvEntryOperation::Purge => {
                if header.size != 0 {
                    return Err(damaged(format!("{context}: non-empty tombstone payload")));
                }
            }
        }
        stream_exact_sync(&mut reader, &mut scratch, header.size, None, &context)?;
        count += 1;
        bytes = bytes
            .checked_add(header.size)
            .ok_or_else(|| damaged(format!("{context}: byte total overflow")))?;
    }
    if count != resource.messages || bytes != resource.bytes {
        return Err(damaged(format!(
            "{context}: stream totals do not match resources.json"
        )));
    }
    Ok(())
}

fn validate_store_stream(resource: &BundledResource, spool: &Spool) -> Result<(), AuthError> {
    let context = format!("store {}", resource.name);
    let mut reader = std::io::BufReader::new(spool.reader()?);
    let mut scratch = Vec::with_capacity(CHUNK);
    let mut keys = BTreeSet::new();
    let mut count = 0u64;
    let mut total_bytes = 0u64;
    while let Some(header) =
        read_record_header::<_, StoreObjectHeader>(&mut reader, &mut scratch, &context)?
    {
        if header.key.is_empty() || header.key.len() > MAX_STORE_KEY || header.key.contains('\0') {
            return Err(damaged(format!(
                "{context}: invalid object key {:?}",
                header.key
            )));
        }
        if !keys.insert(header.key.clone()) {
            return Err(damaged(format!(
                "{context}: duplicate object key {:?}",
                header.key
            )));
        }
        let expected = decode_sha256_hex(&header.sha256)
            .ok_or_else(|| damaged(format!("{context}: invalid object SHA-256")))?;
        if let Some(modified) = &header.modified_at {
            if parse_rfc3339(modified).is_none() {
                return Err(damaged(format!("{context}: invalid object timestamp")));
            }
        }
        for (name, values) in &header.headers {
            HeaderName::from_str(name)
                .map_err(|_| damaged(format!("{context}: invalid object header {name:?}")))?;
            for value in values {
                HeaderValue::from_str(value)
                    .map_err(|_| damaged(format!("{context}: invalid object header value")))?;
            }
        }
        let mut hasher = Sha256::new();
        stream_exact_sync(
            &mut reader,
            &mut scratch,
            header.size,
            Some(&mut hasher),
            &context,
        )?;
        if hasher.finalize().as_slice() != expected {
            return Err(damaged(format!(
                "{context}: object {:?} failed SHA-256 verification",
                header.key
            )));
        }
        count += 1;
        total_bytes = total_bytes
            .checked_add(header.size)
            .ok_or_else(|| damaged(format!("{context}: byte total overflow")))?;
    }
    if count != resource.messages || total_bytes != resource.bytes {
        return Err(damaged(format!(
            "{context}: stream totals do not match resources.json"
        )));
    }
    Ok(())
}

/// Refuse a bundle that names anything outside the deployment it creates.
///
/// Every resource ID, allocation, stream configuration, webhook URL ID, job
/// event record, and logical KV/store record an import creates or loads is
/// derived from the deployment's ID and its build's declarations as this
/// installation compiles them, and every logical stream in the bundle is
/// streamed and checksum-verified here before `--check` reports or a real
/// import writes anything. Runs on the blocking pool.
fn validate(bundle: &Bundle, devices: bool) -> Result<Vec<String>, AuthError> {
    let deployment = &bundle.deployment;
    let deployment_id = deployment.deployment_id.as_str();
    let participant_id = deployment.participant_id.as_str();
    // An ID of one of `kinds`, with its kind's prefix.
    let ulid =
        |text: &str, kinds: &[IdKind]| trellis_protocol::model::parse_id(text, kinds).is_ok();
    if !ulid(&bundle.received.manifest.export_id, &[IdKind::Export]) {
        return Err(damaged("its manifest export ID is not an export ID"));
    }
    let (deployment_kind, instance_kind) = if devices {
        (
            &[IdKind::ServiceDeployment, IdKind::DeviceDeployment][..],
            &[IdKind::ServiceInstance, IdKind::DeviceInstance][..],
        )
    } else {
        (
            &[IdKind::ServiceDeployment][..],
            &[IdKind::ServiceInstance][..],
        )
    };
    if !ulid(deployment_id, deployment_kind) {
        return Err(damaged("its deployment ID is not a deployment ID"));
    }
    if !matches!(deployment.state.as_str(), "active" | "disabled") {
        return Err(damaged(format!(
            "its deployment has an unknown state {}",
            deployment.state
        )));
    }
    if participant_id.starts_with("trellis.") {
        return Err(AuthError::Invalid(
            "Trellis's own services belong to their installation and are not imported".into(),
        ));
    }
    let graph = trellis_idl::compile_evidence(bundle.evidence.clone())
        .map_err(|error| AuthError::Invalid(error.to_string()))?;
    let participant = graph
        .root_package()
        .participants()
        .values()
        .find(|participant| participant.identity().as_str() == participant_id)
        .ok_or_else(|| damaged(format!("its build has no participant {participant_id}")))?;
    if participant.kind() != trellis_idl::ParticipantKind::Service
        && !(devices && participant.kind() == trellis_idl::ParticipantKind::Device)
    {
        return Err(damaged("its build is not a service"));
    }
    let needs = graph
        .participant_needs(participant.identity())
        .ok_or_else(|| damaged(format!("its build has no participant {participant_id}")))?;
    let used_capabilities: Vec<String> = needs
        .required_capabilities()
        .iter()
        .chain(needs.optional_capabilities().iter())
        .map(ToString::to_string)
        .collect();
    let definition = |name: &str| {
        participant
            .resources()
            .iter()
            .find(|(declared, _)| declared.as_str() == name)
            .map(|(_, definition)| definition)
    };
    let mut secrets = BTreeSet::new();
    for secret in &bundle.instances.enrollment_secrets {
        if !ulid(&secret.secret_id, &[IdKind::EnrollmentSecret])
            || !secrets.insert(secret.secret_id.as_str())
        {
            return Err(damaged(format!("enrollment secret {}", secret.secret_id)));
        }
    }
    let mut instances = BTreeSet::new();
    for instance in &bundle.instances.instances {
        if !ulid(&instance.instance_id, instance_kind)
            || !ulid(&instance.principal_id, &[IdKind::InstancePrincipal])
            || !instances.insert(instance.instance_id.as_str())
            || !matches!(instance.state.as_str(), "active" | "disabled")
            || instance
                .enrollment_secret_id
                .as_deref()
                .is_some_and(|secret| !secrets.contains(secret))
        {
            return Err(damaged(format!("instance {}", instance.instance_id)));
        }
    }
    let mut endpoints = BTreeSet::new();
    for webhook in &deployment.webhooks {
        if !matches!(
            definition(&webhook.endpoint),
            Some(trellis_idl::ResourceDefinition::Webhook { .. })
        ) || !endpoints.insert(webhook.endpoint.as_str())
            || super::webhooks::service_name(&webhook.service_name) != webhook.service_name
        {
            return Err(damaged(format!("webhook endpoint {}", webhook.endpoint)));
        }
        for url in &webhook.urls {
            if trellis_protocol::model::parse_token(
                &url.url_id,
                trellis_protocol::model::TokenKind::WebhookUrl,
            )
            .is_err()
            {
                return Err(damaged(format!(
                    "a URL of webhook endpoint {}",
                    webhook.endpoint
                )));
            }
        }
    }
    for setting in &deployment.webhook_settings {
        let known = serde_json::from_value(Value::String(setting.setting.clone()))
            .ok()
            .and_then(|known| super::webhooks::setting_name(&known).ok());
        let fits = match known {
            Some((name, true)) => {
                name == setting.setting && setting.endpoint == super::webhooks::DEPLOYMENT_WIDE
            }
            Some((name, false)) => {
                name == setting.setting && endpoints.contains(setting.endpoint.as_str())
            }
            None => false,
        };
        if !fits {
            return Err(damaged(format!("webhook setting {}", setting.setting)));
        }
    }
    let mut resources = BTreeSet::new();
    let mut entries = BTreeSet::new();
    let mut queues = BTreeSet::new();
    for resource in &bundle.resources {
        let expected = digest(&(
            "deployment",
            deployment_id,
            participant_id,
            resource.kind.as_str(),
            resource.name.as_str(),
        ))?;
        let refuse = || damaged(format!("resource {} {}", resource.kind, resource.name));
        if expected != resource.resource_id
            || trellis_protocol::model::parse_id(
                &resource.allocation_id,
                &[trellis_protocol::model::IdKind::Allocation],
            )
            .is_err()
            || !resources.insert(resource.resource_id.as_str())
        {
            return Err(refuse());
        }
        match (definition(&resource.name), resource.kind.as_str()) {
            (
                Some(trellis_idl::ResourceDefinition::Kv {
                    history: decl_history,
                    ttl_ms: decl_ttl,
                    ..
                }),
                "kv",
            ) => {
                let entry = format!("resources/{}.kv", resource.resource_id);
                let decl_history = i64::try_from(*decl_history).map_err(|_| refuse())?;
                let decl_ttl = i64::try_from(*decl_ttl).map_err(|_| refuse())?;
                let history_ok = resource
                    .config
                    .history
                    .is_some_and(|h| (1..=64).contains(&h) && h <= decl_history);
                let ttl_ok = resource
                    .config
                    .ttl_ms
                    .is_some_and(|t| t >= 0 && (decl_ttl == 0 || (t > 0 && t <= decl_ttl)));
                let Some(spool) = bundle.received.spools.get(&entry) else {
                    return Err(refuse());
                };
                if resource.encoding != ResourceEncoding::LogicalKvV1
                    || resource.entry.as_deref() != Some(entry.as_str())
                    || !history_ok
                    || !ttl_ok
                {
                    return Err(refuse());
                }
                validate_kv_stream(resource, spool)?;
                entries.insert(entry);
            }
            (
                Some(trellis_idl::ResourceDefinition::Store {
                    ttl_ms: decl_ttl, ..
                }),
                "store",
            ) => {
                let entry = format!("resources/{}.store", resource.resource_id);
                let decl_ttl = i64::try_from(*decl_ttl).map_err(|_| refuse())?;
                let ttl_ok = resource
                    .config
                    .ttl_ms
                    .is_some_and(|t| t >= 0 && (decl_ttl == 0 || (t > 0 && t <= decl_ttl)));
                let Some(spool) = bundle.received.spools.get(&entry) else {
                    return Err(refuse());
                };
                if resource.encoding != ResourceEncoding::LogicalStoreV1
                    || resource.entry.as_deref() != Some(entry.as_str())
                    || resource.config.history.is_some()
                    || !ttl_ok
                {
                    return Err(refuse());
                }
                validate_store_stream(resource, spool)?;
                entries.insert(entry);
            }
            (Some(trellis_idl::ResourceDefinition::Job { .. }), "job") => {
                if resource.encoding != ResourceEncoding::LogicalJobsV1
                    || resource.entry.as_deref() != Some(JOBS)
                    || resource.config != BundledResourceConfig::default()
                {
                    return Err(refuse());
                }
                let _ = job_prefix(deployment_id, resource)?;
                queues.insert(resource.name.as_str());
                entries.insert(JOBS.to_owned());
            }
            _ => {
                return Err(damaged(format!(
                    "its build declares no {} {}",
                    resource.kind, resource.name
                )));
            }
        }
    }
    if let Some(name) = bundle
        .received
        .spools
        .keys()
        .find(|name| !entries.contains(*name))
    {
        return Err(damaged(format!("{name} belongs to no resource")));
    }
    if queues.is_empty() {
        return Ok(used_capabilities);
    }
    let Some(jobs) = bundle.received.spools.get(JOBS) else {
        return Err(damaged(format!("it has no {JOBS}")));
    };
    let mut lines = std::io::BufReader::new(jobs.reader()?);
    let mut line = Vec::new();
    loop {
        line.clear();
        let read = std::io::BufRead::read_until(
            &mut std::io::Read::take(&mut lines, MAX_JOB_LINE as u64 + 1),
            b'\n',
            &mut line,
        )
        .map_err(io)?;
        if read == 0 {
            return Ok(used_capabilities);
        }
        if line.last() != Some(&b'\n') {
            return Err(damaged(format!(
                "{JOBS} has a line over {MAX_JOB_LINE} bytes"
            )));
        }
        let (record, ..) = job_event_record(&line)?;
        if !queues.contains(record.queue.as_str())
            || !token(&record.job_id)
            || !token(&record.event)
        {
            return Err(damaged(format!(
                "a waiting job names {} on queue {}, which is not one of the service's queues",
                record.job_id, record.queue
            )));
        }
    }
}

/// Why this installation cannot take the bundle, naming what is in the way.
fn conflicts(connection: &Connection, bundle: &Bundle) -> Result<(), AuthError> {
    let deployment = &bundle.deployment;
    let refuse = |detail: String| Err(AuthError::Conflict(detail));
    if let Some(title) = connection
        .query_row(
            "SELECT title FROM auth_deployments WHERE deployment_id=?1",
            [&deployment.deployment_id],
            |row| row.get::<_, String>(0),
        )
        .optional()?
    {
        return refuse(format!(
            "deployment {} ({title}) already exists in this installation, and an import \
            never replaces a deployment",
            deployment.deployment_id
        ));
    }
    if let Some((existing, title)) = connection
        .query_row(
            "SELECT deployment_id,title FROM auth_deployments \
            WHERE participant_id=?1 AND state!='revoked'",
            [&deployment.participant_id],
            |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
        )
        .optional()?
    {
        return refuse(format!(
            "{} is already deployed here as deployment {existing} ({title})",
            deployment.participant_id
        ));
    }
    for instance in &bundle.instances.instances {
        let key = super::deployments::identity_key_id(&instance.identity_public_key)?;
        let taken: bool = connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM auth_instances WHERE instance_id=?1) \
            OR EXISTS(SELECT 1 FROM auth_principals WHERE principal_id=?2) \
            OR EXISTS(SELECT 1 FROM auth_provisioned_identities \
            WHERE identity_key_id=?3 OR identity_public_key=?4) \
            OR EXISTS(SELECT 1 FROM auth_identity_tombstones WHERE identity_key_id=?3)",
            params![
                instance.instance_id,
                instance.principal_id,
                key,
                instance.identity_public_key
            ],
            |row| row.get(0),
        )?;
        if taken {
            return refuse(format!(
                "instance {} ({}) or its identity key is already registered in this installation",
                instance.instance_id, instance.title
            ));
        }
    }
    for secret in &bundle.instances.enrollment_secrets {
        let taken: bool = connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM auth_enrollment_secrets \
            WHERE secret_id=?1 OR secret_hash=?2)",
            params![secret.secret_id, secret.secret_hash],
            |row| row.get(0),
        )?;
        if taken {
            return refuse(format!(
                "enrollment secret {} ({}) is already registered in this installation",
                secret.secret_id, secret.title
            ));
        }
    }
    for webhook in &deployment.webhooks {
        for url in &webhook.urls {
            let taken: bool = connection.query_row(
                "SELECT EXISTS(SELECT 1 FROM auth_webhook_urls WHERE url_id=?1)",
                [&url.url_id],
                |row| row.get(0),
            )?;
            if taken {
                return refuse(format!(
                    "the URL of webhook endpoint {} is already in use in this installation",
                    webhook.endpoint
                ));
            }
        }
    }
    Ok(())
}

/// Commit the deployment, everything Auth keeps for it, and its resources as
/// pending, in the caller's transaction.
/// With `installation`, the bundle is one part of an installation import: a
/// device deployment is allowed, and the access it carries is left to the
/// installation import, which recreates every role and grant at once.
#[allow(clippy::too_many_arguments)] // One call site each; a struct would only rename them.
fn apply(
    connection: &Connection,
    storage: &OAuthStorage,
    bundle: &Bundle,
    input: &operations::DeploymentsImportInput,
    actor: &str,
    now: i64,
    installation: bool,
) -> Result<AccessOutcome, AuthError> {
    let store = &storage.authority;
    require_operator(connection, actor)?;
    conflicts(connection, bundle)?;
    let deployment = &bundle.deployment;
    let deployment_id = deployment.deployment_id.as_str();
    let participant_id = deployment.participant_id.as_str();
    let identity = Mutation {
        actor: actor.to_owned(),
        request_id: trellis_protocol::model::IdKind::Request.generate(),
        request_digest: digest(&bundle.received.digest)?,
        session: None,
    };
    super::service_updates::accept_participant_apis(
        connection,
        store,
        &identity,
        &bundle.evidence,
        participant_id,
        now,
    )?;
    let provisioning = super::rpc_deployments::deployment_input(
        connection,
        &serde_json::from_value(serde_json::to_value(&bundle.evidence)?)?,
        participant_id,
        json!({}),
    )?;
    let graph = trellis_idl::compile_evidence(bundle.evidence.clone())
        .map_err(|error| AuthError::Invalid(error.to_string()))?;
    let participant = graph
        .root_package()
        .participants()
        .values()
        .find(|participant| participant.identity().as_str() == participant_id)
        .ok_or_else(|| damaged(format!("its build has no participant {participant_id}")))?;
    let kind = match participant.kind() {
        trellis_idl::ParticipantKind::Service => "service",
        trellis_idl::ParticipantKind::Device if installation => "device",
        _ => return Err(damaged("its build is not a service")),
    };
    super::service_updates::require_sharing_acknowledged(
        super::service_updates::shared_apis_of(
            connection,
            "",
            provisioning.expected_api_generations.keys().cloned(),
        )?,
        input.acknowledge_shared_apis,
    )?;
    super::service_updates::require_webhooks_acknowledged(
        super::service_updates::unauthenticated_webhooks(participant),
        input.acknowledge_unauthenticated_webhooks,
    )?;
    connection.execute(
        "INSERT INTO auth_deployments(deployment_id,participant_id,participant_kind,state,\
        expires_at,title,imported_at,importing,import_digest) \
        VALUES(?1,?2,?5,'active',?3,?4,?6,1,?7)",
        params![
            deployment_id,
            participant_id,
            deployment.expires_at,
            deployment.title,
            kind,
            now,
            bundle.received.digest
        ],
    )?;
    SqliteAuthorizationStore::install_deployment_in_transaction(
        connection,
        actor,
        &provisioning,
        Some(deployment_id),
        &deployment.title,
        now,
    )?;
    if let Some(policy) = &deployment.instance_policy {
        connection.execute(
            "INSERT INTO auth_deployment_instance_policies(deployment_id,retire_offline,\
            retire_offline_after,retire_provisioned,revision) VALUES(?1,?2,?3,?4,1)",
            params![
                deployment_id,
                policy.retire_offline,
                policy.retire_offline_after,
                policy.retire_provisioned
            ],
        )?;
    }
    for secret in &bundle.instances.enrollment_secrets {
        connection.execute(
            "INSERT INTO auth_enrollment_secrets(secret_id,deployment_id,title,secret_hash,\
            expires_at,max_instances,enrollments_per_hour,current_build_only,created_at,\
            created_by,updated_at,revision,last_used_at,revoked_at) \
            VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14)",
            params![
                secret.secret_id,
                deployment_id,
                secret.title,
                secret.secret_hash,
                secret.expires_at,
                secret.max_instances,
                secret.enrollments_per_hour,
                secret.current_build_only,
                secret.created_at,
                secret.created_by,
                secret.updated_at,
                secret.revision,
                secret.last_used_at,
                secret.revoked_at
            ],
        )?;
    }
    for instance in &bundle.instances.instances {
        SqliteAuthorizationStore::provision_instance_in_transaction(
            connection,
            deployment_id,
            Some(&instance.identity_public_key),
            &instance.title,
            Some((&instance.principal_id, &instance.instance_id)),
            now,
        )?;
        connection.execute(
            "UPDATE auth_instances SET enrollment_secret_id=?2 WHERE instance_id=?1",
            params![instance.instance_id, instance.enrollment_secret_id],
        )?;
        if instance.state == "disabled" {
            connection.execute(
                "UPDATE auth_instances SET state='disabled' WHERE instance_id=?1",
                [&instance.instance_id],
            )?;
            connection.execute(
                "UPDATE auth_principals SET state='disabled',disabled_at=?2 WHERE principal_id=?1",
                params![instance.principal_id, now],
            )?;
        }
    }
    if let Some(settings) = &bundle.settings.deployment {
        super::config::import_settings(
            connection,
            storage,
            deployment_id,
            None,
            settings,
            actor,
            now,
        )?;
    }
    for (instance, settings) in &bundle.settings.instances {
        if !bundle
            .instances
            .instances
            .iter()
            .any(|bundled| &bundled.instance_id == instance)
        {
            return Err(damaged(format!(
                "settings name an unknown instance {instance}"
            )));
        }
        super::config::import_settings(
            connection,
            storage,
            deployment_id,
            Some(instance),
            settings,
            actor,
            now,
        )?;
    }
    for webhook in &deployment.webhooks {
        connection.execute(
            "INSERT INTO auth_webhook_endpoints(deployment_id,endpoint,service_name,enabled,\
            created_at) VALUES(?1,?2,?3,?4,?5)",
            params![
                deployment_id,
                webhook.endpoint,
                webhook.service_name,
                webhook.enabled,
                webhook.created_at
            ],
        )?;
        for url in &webhook.urls {
            connection.execute(
                "INSERT INTO auth_webhook_urls(url_id,deployment_id,endpoint,current,created_at) \
                VALUES(?1,?2,?3,?4,?5)",
                params![
                    url.url_id,
                    deployment_id,
                    webhook.endpoint,
                    url.current,
                    url.created_at
                ],
            )?;
        }
    }
    for setting in &deployment.webhook_settings {
        connection.execute(
            "INSERT INTO auth_webhook_settings(deployment_id,endpoint,setting,value) \
            VALUES(?1,?2,?3,?4)",
            params![
                deployment_id,
                setting.endpoint,
                setting.setting,
                setting.value
            ],
        )?;
    }
    // The resource and allocation IDs name the streams, so keeping both keeps
    // every KV revision and job subject as it was.
    let binding_revision: u64 = connection.query_row(
        "SELECT revision FROM auth_deployment_bindings WHERE deployment_id=?1",
        [deployment_id],
        |row| row.get(0),
    )?;
    // `validate` checked each resource against the build and the deployment.
    for resource in &bundle.resources {
        connection.execute(
            "INSERT INTO auth_resources(resource_id,allocation_id,owner_kind,owner_id,\
            participant_id,kind,local_name,commitment_json,state,binding_revision,revision,\
            created_at,updated_at,physical_id) \
            VALUES(?1,?2,'deployment',?3,?4,?5,?6,'{}','pending',?7,1,?8,?8,?9)",
            params![
                resource.resource_id,
                resource.allocation_id,
                deployment_id,
                participant_id,
                resource.kind,
                resource.name,
                binding_revision,
                now,
                bucket(resource)
            ],
        )?;
    }
    // A deployment its administrators turned off stays off here, once its
    // instances, which only an active deployment takes, are recorded.
    if deployment.state == "disabled" {
        connection.execute(
            "UPDATE auth_deployments SET state='disabled' WHERE deployment_id=?1",
            [deployment_id],
        )?;
    }
    // The roles and grants that gave people the service's APIs. One that
    // cannot be recreated here is reported and the rest still applies.
    let access = if !installation {
        super::access_records::recreate(
            connection,
            &identity,
            &bundle.access,
            &BTreeMap::new(),
            now,
        )?
    } else {
        AccessOutcome::default()
    };
    connection.execute(
        "INSERT INTO auth_security_audit(audit_id,actor_principal_id,kind,target_id,data_json,\
        created_at) VALUES(?1,?2,'deployment.imported',?3,?4,?5)",
        params![
            trellis_protocol::model::IdKind::Audit.generate(),
            actor,
            deployment_id,
            json!({
                "contentDigest": bundle.received.digest,
                "sourceInstallationId": bundle.received.manifest.source_installation_id,
                "sourceOrigin": bundle.received.manifest.source_origin,
                "instances": bundle.instances.instances.len(),
                "secrets": bundle.settings.deployment.iter()
                    .chain(bundle.settings.instances.values())
                    .flat_map(|settings| settings.secrets.keys().cloned())
                    .collect::<BTreeSet<_>>(),
            })
            .to_string(),
            now
        ],
    )?;
    Ok(access)
}

async fn import(
    engine: &Arc<OAuthEngine>,
    nats: &async_nats::Client,
    exports: &Exports,
    context: &RequestContext,
    input: &operations::DeploymentsImportInput,
    operation: &OperationControl<
        trellis_rs::generated::OperationAdapter<operations::DeploymentsImport>,
    >,
) -> Result<operations::DeploymentsImportOutput, AuthError> {
    let actor = operator(context)?;
    let root_storage = engine.server.store().clone();
    let root_store = Arc::clone(&root_storage.authority);
    let req_tid = super::rpc::requested_tenant(None, &input.extra).map(str::to_owned);
    let target = {
        let root_store = Arc::clone(&root_store);
        let engine = Arc::clone(engine);
        let nats = nats.clone();
        let actor = actor.clone();
        blocking(move || {
            root_store.transaction(|connection| require_operator(connection, &actor))?;
            super::rpc::resolve_operator_tenant(
                &root_store,
                &engine,
                &nats,
                &actor,
                req_tid.as_deref(),
                Administration::ManagePrincipals,
            )
        })
        .await?
    };
    let _slot = exports.import_slots.try_acquire().map_err(|_| {
        AuthError::RateLimited("too many concurrent service imports; try again shortly".into())
    })?;
    let progress = |step: &str, bytes: u64| {
        let step = step.to_owned();
        async move {
            let progress: operations::DeploymentsImportProgress =
                serde_json::from_value(json!({ "step": step, "bytes": bytes.to_string() }))?;
            operation
                .progress(progress)
                .await
                .map(|_| ())
                .map_err(|error| AuthError::Broker(error.to_string()))
        }
    };
    let mut stream = operation
        .take_upload_stream()
        .ok_or_else(|| AuthError::Invalid("send the bundle with the import".into()))?;
    progress("receiving the bundle", 0).await?;
    let cancellation = operation.cancellation();
    let received = tokio::select! {
        received = receive(&mut stream, &exports.directory) => received?,
        _ = cancellation.cancelled() => {
            return Err(AuthError::Invalid("the import was cancelled before the bundle arrived".into()));
        }
    };
    operation
        .upload()
        .await
        .map_err(|error| AuthError::Invalid(format!("the bundle did not arrive: {error}")))?;
    let bundle = parse(received)?;
    let storage = target
        .cell
        .as_ref()
        .map(|cell| cell.storage.clone())
        .unwrap_or(root_storage);
    let store = Arc::clone(&storage.authority);
    let nats = &target.nats;
    let delegated = target
        .cell
        .is_some()
        .then(|| (actor.clone(), target.is_system_admin));
    let origin = store.settings.oauth_origin();
    let mut report = bundle.report.clone();
    report["contentDigest"] = Value::String(bundle.received.digest.clone());
    report["webhooks"] = Value::Array(webhook_urls(&bundle.deployment, &origin));
    let output = |applied: bool, resumed: bool, replaces: &[Value], report: &Value| {
        serde_json::from_value(json!({
            "applied": applied,
            "resumed": resumed,
            "replaces": replaces,
            "report": report,
        }))
        .map_err(AuthError::from)
    };
    let deployment_id = bundle.deployment.deployment_id.clone();
    // The report goes back as the Operation's output, so a bundle whose
    // report could not is refused before anything changes.
    if let Err(error) =
        decoded::<trellis_runtime_apis::types::AuthServiceBundleReport>(report.clone(), REPORT)
    {
        return Err(refused(&store, &actor, &deployment_id, error).await);
    }
    let check = input.check == Some(true);
    let approved = input.replace_existing == Some(true);
    let bundle = Arc::new(bundle);
    // Before anything changes, and again for an attempt that goes on with an
    // earlier one.
    let checked = Arc::clone(&bundle);
    let used_capabilities = match blocking(move || validate(&checked, false)).await {
        Ok(capabilities) => capabilities,
        Err(error) => return Err(refused(&store, &actor, &deployment_id, error).await),
    };
    let needs_platform = {
        let check_actor = actor.clone();
        let delegated_check = delegated.clone();
        let store_check = Arc::clone(&store);
        let attempt = blocking(move || {
            let run = || {
                store_check.transaction(|connection| {
                    let mut needs_platform = false;
                    for capability in &used_capabilities {
                        if super::administration::administrative(connection, capability)? {
                            needs_platform = true;
                            break;
                        }
                    }
                    if needs_platform {
                        SqliteAuthorizationStore::require_administration(
                            connection,
                            &check_actor,
                            Administration::ManagePlatform,
                        )?;
                    }
                    Ok(needs_platform)
                })
            };
            if let Some((a, sys)) = delegated_check {
                super::administration::with_delegated_tenant_auth(
                    &a,
                    Administration::ManagePrincipals.capability_id(),
                    sys,
                    run,
                )
            } else {
                run()
            }
        })
        .await;
        match attempt {
            Ok(needs) => needs,
            Err(error) => {
                return Err(if check {
                    error
                } else {
                    refused(&store, &actor, &deployment_id, error).await
                });
            }
        }
    };
    if needs_platform
        && !context
            .caller
            .as_ref()
            .is_some_and(|caller| caller.holds(Administration::ManagePlatform.capability_id()))
    {
        let error = AuthError::DeniedNeeding(format!(
            "moving a service that uses administrative capabilities needs {}",
            Administration::ManagePlatform.capability_id()
        ));
        return Err(if check {
            error
        } else {
            refused(&store, &actor, &deployment_id, error).await
        });
    }
    // An import of this deployment that stopped before its data loaded goes
    // on: its records are here, and its data loads again from the bundle
    // they came from, and from no other.
    let resuming = {
        let deployment_id = deployment_id.clone();
        store
            .transaction_blocking(move |connection| importing(connection, &deployment_id))
            .await?
    };
    if let Err(error) = same_import(&deployment_id, resuming.as_deref(), &bundle) {
        return Err(refused(&store, &actor, &deployment_id, error).await);
    }
    let resuming = resuming.is_some();
    if !resuming {
        // What the Auth database names is reported before what NATS holds,
        // so an existing deployment is named rather than one of its streams.
        let checked = Arc::clone(&bundle);
        if let Err(error) = store
            .transaction_blocking(move |connection| conflicts(connection, &checked))
            .await
        {
            return Err(refused(&store, &actor, &deployment_id, error).await);
        }
    }
    let replaces = existing(nats, &bundle).await?;
    if !check && !approved && !replaces.is_empty() {
        return output(false, resuming, &replaces, &report);
    }
    if !resuming {
        let now = crate::clock::unix_now();
        let attempt = {
            let (storage, bundle, input, actor, delegated_apply) = (
                storage.clone(),
                Arc::clone(&bundle),
                input.clone(),
                actor.clone(),
                delegated.clone(),
            );
            blocking(move || {
                let run = || {
                    let tx = |connection: &Connection| {
                        apply(connection, &storage, &bundle, &input, &actor, now, false)
                    };
                    if check {
                        storage.authority.rehearse(tx)
                    } else {
                        storage.authority.transaction(tx)
                    }
                };
                if let Some((a, sys)) = delegated_apply {
                    super::administration::with_delegated_tenant_auth(
                        &a,
                        Administration::ManagePrincipals.capability_id(),
                        sys,
                        run,
                    )
                } else {
                    run()
                }
            })
            .await
        };
        match attempt {
            Ok(access) => report["access"] = serde_json::to_value(&access)?,
            Err(error) if check => return Err(error),
            Err(error) => return Err(refused(&store, &actor, &deployment_id, error).await),
        }
    }
    if check {
        return output(false, resuming, &replaces, &report);
    }
    load(&store, nats, &bundle, approved, &mut report, &progress).await?;
    output(true, resuming, &replaces, &report)
}

/// The content digest of the bundle `deployment_id` was imported from, when
/// that import has not loaded its data yet.
fn importing(connection: &Connection, deployment_id: &str) -> Result<Option<String>, AuthError> {
    Ok(connection
        .query_row(
            "SELECT import_digest FROM auth_deployments WHERE deployment_id=?1 \
            AND importing=1",
            [deployment_id],
            |row| row.get(0),
        )
        .optional()?
        .flatten())
}

/// Refuse `bundle` when `deployment_id` waits on an import, whose bundle has
/// the content digest `pending`, from another bundle: its records came from
/// that one, so only that one finishes it.
fn same_import(
    deployment_id: &str,
    pending: Option<&str>,
    bundle: &Bundle,
) -> Result<(), AuthError> {
    match pending {
        Some(pending) if pending != bundle.received.digest => Err(AuthError::Conflict(format!(
            "deployment {deployment_id} was imported from another bundle, whose data has not \
            loaded yet; import that same bundle again to finish it"
        ))),
        _ => Ok(()),
    }
}

/// Whether the stream `name` exists.
async fn stream_exists(
    jetstream: &async_nats::jetstream::Context,
    name: &str,
) -> Result<bool, AuthError> {
    match jetstream.get_stream(name).await {
        Ok(_) => Ok(true),
        Err(error)
            if matches!(
                error.kind(),
                GetStreamErrorKind::JetStream(error)
                    if error.error_code() == ErrorCode::STREAM_NOT_FOUND
            ) =>
        {
            Ok(false)
        }
        Err(error) => Err(broker(error)),
    }
}

/// What loading `bundle` would replace: each KV or store stream it creates
/// that exists, and each of its queues with messages in the Jobs stream when
/// it carries waiting jobs. Every one is named from the deployment's own
/// resource and allocation IDs, which `validate` checked, so whatever is
/// there belongs to this deployment: an earlier attempt of the import left
/// it, or the deployment's earlier life here did.
async fn existing(nats: &async_nats::Client, bundle: &Bundle) -> Result<Vec<Value>, AuthError> {
    let jetstream = async_nats::jetstream::new(nats.clone());
    let mut found = Vec::new();
    for resource in &bundle.resources {
        if matches!(resource.kind.as_str(), "kv" | "store") {
            let stream = resource_stream(resource);
            if stream_exists(&jetstream, &stream).await? {
                found.push(json!({ "stream": stream }));
            }
        }
    }
    if bundle.received.spools.contains_key(JOBS) {
        let jobs = jetstream
            .get_stream(crate::resources::JOBS_STREAM)
            .await
            .map_err(broker)?;
        for resource in bundle
            .resources
            .iter()
            .filter(|resource| resource.kind == "job")
        {
            let subjects = format!(
                "{}.>",
                job_prefix(&bundle.deployment.deployment_id, resource)?
            );
            let mut held = jobs.info_with_subjects(&subjects).await.map_err(broker)?;
            if held.next().await.transpose().map_err(broker)?.is_some() {
                found.push(json!({
                    "stream": crate::resources::JOBS_STREAM,
                    "subjects": subjects,
                }));
            }
        }
    }
    Ok(found)
}

/// Load the data of `bundle`, whose records an import committed, once an
/// instance can run it: each KV and store stream, then its waiting jobs,
/// then the resources prepared and the import ended in one transaction.
/// What [`existing`] finds is replaced only with `replace`. Every attempt
/// loads everything again. `report` gains what is left to do.
async fn load<F, Fut>(
    store: &Arc<SqliteAuthorizationStore>,
    nats: &async_nats::Client,
    bundle: &Bundle,
    replace: bool,
    report: &mut Value,
    progress: &F,
) -> Result<(), AuthError>
where
    F: Fn(&str, u64) -> Fut,
    Fut: std::future::Future<Output = Result<(), AuthError>>,
{
    let deployment_id = bundle.deployment.deployment_id.clone();
    // The data is loaded for an instance that can run now, as this
    // installation has it: one provisioned or enabled after an earlier
    // attempt counts, so running the bundle again finishes the import.
    let active: bool = {
        let deployment_id = deployment_id.clone();
        store
            .transaction_blocking(move |connection| can_run(connection, &deployment_id))
            .await?
    };
    // Whether everything the bundle carries is here now; until then running
    // the same import again goes on with it.
    report["complete"] = Value::Bool(active);
    if !active {
        if let Some(left_behind) = report["leftBehind"].as_array_mut() {
            left_behind.push(Value::String(
                "the deployment has no instance that can run here yet, so its data and \
                waiting jobs wait in the bundle; once an instance is provisioned or enabled, \
                run the import again"
                    .to_owned(),
            ));
        }
        return Ok(());
    }
    let jetstream = async_nats::jetstream::new(nats.clone());
    let in_the_way = |what: String| {
        AuthError::Conflict(format!(
            "{what} already exists in this installation's NATS; run the import again with \
            approval to replace it with the bundle's data"
        ))
    };
    let now_utc = OffsetDateTime::from_unix_timestamp(crate::clock::unix_now())
        .unwrap_or_else(|_| OffsetDateTime::now_utc());
    for resource in &bundle.resources {
        if !matches!(resource.kind.as_str(), "kv" | "store") {
            continue;
        }
        let Some(entry) = &resource.entry else {
            return Err(damaged(format!(
                "resource {} {} has no stream entry",
                resource.kind, resource.name
            )));
        };
        let stream = resource_stream(resource);
        progress(
            &format!("loading {} {}", resource.kind, resource.name),
            bundle.received.size,
        )
        .await?;
        if stream_exists(&jetstream, &stream).await? {
            if !replace {
                return Err(in_the_way(format!("stream {stream}")));
            }
            jetstream.delete_stream(&stream).await.map_err(broker)?;
        }
        let spool = bundle
            .received
            .spools
            .get(entry)
            .ok_or_else(|| damaged(format!("it has no {entry}")))?;
        Box::pin(create_resource_stream(
            &jetstream,
            resource,
            &stream,
            store.settings.jetstream_replicas,
        ))
        .await?;
        if resource.kind == "kv" {
            Box::pin(import_kv_stream(
                &jetstream,
                resource,
                Arc::clone(spool),
                now_utc,
            ))
            .await?;
        } else {
            Box::pin(import_store_stream(
                &jetstream,
                resource,
                Arc::clone(spool),
                now_utc,
            ))
            .await?;
        }
    }
    // Waiting jobs go in before the resources are prepared, so no instance
    // runs while they are queued. The queues' messages an earlier attempt
    // published go first, and the work the Jobs stream gave them.
    if let Some(spool) = bundle.received.spools.get(JOBS) {
        progress("queueing waiting jobs", bundle.received.size).await?;
        let (jobs, work) = (
            jetstream
                .get_stream(crate::resources::JOBS_STREAM)
                .await
                .map_err(broker)?,
            jetstream
                .get_stream(crate::resources::JOBS_WORK_STREAM)
                .await
                .map_err(broker)?,
        );
        for resource in bundle
            .resources
            .iter()
            .filter(|resource| resource.kind == "job")
        {
            let prefix = job_prefix(&deployment_id, resource)?;
            let subjects = format!("{prefix}.>");
            let mut held = jobs.info_with_subjects(&subjects).await.map_err(broker)?;
            if held.next().await.transpose().map_err(broker)?.is_some() {
                if !replace {
                    return Err(in_the_way(format!(
                        "{subjects} in stream {}",
                        crate::resources::JOBS_STREAM
                    )));
                }
                jobs.purge().filter(&subjects).await.map_err(broker)?;
            }
            if replace {
                let queue = prefix.replacen("trellis.jobs.", "trellis.work.", 1);
                work.purge().filter(queue).await.map_err(broker)?;
            }
        }
        Box::pin(import_jobs_stream(
            &jetstream,
            &deployment_id,
            replace,
            &bundle.resources,
            Arc::clone(spool),
        ))
        .await?;
    }
    if !bundle.deployment.schedules.is_empty() {
        if let Some(jobs_db_path) = store.settings.jobs_db_path.clone() {
            let dep_id = deployment_id.clone();
            let service_id = bundle.deployment.participant_id.clone();
            let schedules = bundle.deployment.schedules.clone();
            let now_ms = crate::clock::unix_now() * 1_000;
            blocking(move || {
                let jobs_store = trellis_jobs_runtime::SqliteJobsStore::open(
                    &jobs_db_path,
                    Duration::from_secs(5),
                )
                .map_err(|_| AuthError::Unavailable)?;
                jobs_store
                    .import_deployment_schedules(&dep_id, &service_id, &schedules, now_ms)
                    .map_err(|_| AuthError::Unavailable)
            })
            .await?;
        }
    }
    progress("preparing the service's resources", bundle.received.size).await?;
    super::resources::materialize(
        store,
        nats,
        &deployment_id,
        crate::clock::unix_now(),
        super::resources::WhileImporting::Finish,
    )
    .await?;
    Ok(())
}

type PendingPublishAck =
    <async_nats::jetstream::context::PublishAckFuture as std::future::IntoFuture>::IntoFuture;

async fn push_ack(
    acks: &mut VecDeque<PendingPublishAck>,
    ack: async_nats::jetstream::context::PublishAckFuture,
    window: usize,
) -> Result<(), AuthError> {
    acks.push_back(std::future::IntoFuture::into_future(ack));
    if acks.len() >= window {
        if let Some(oldest) = acks.pop_front() {
            oldest.await.map_err(broker)?;
        }
    }
    Ok(())
}

async fn drain_acks(acks: &mut VecDeque<PendingPublishAck>) -> Result<(), AuthError> {
    while let Some(oldest) = acks.pop_front() {
        oldest.await.map_err(broker)?;
    }
    Ok(())
}

/// Parse a NATS `Nats-TTL` header value (e.g., `"30s"`, `"500ms"`, `"1000ns"`,
/// or integer seconds) into nanoseconds.
fn parse_nats_ttl_ns(raw: &str) -> Option<i64> {
    let s = raw.trim();
    if let Some(v) = s.strip_suffix("ns") {
        v.parse::<i64>().ok().filter(|&n| n > 0)
    } else if let Some(v) = s.strip_suffix("us").or_else(|| s.strip_suffix("µs")) {
        v.parse::<i64>()
            .ok()
            .filter(|&n| n > 0)
            .and_then(|n| n.checked_mul(1_000))
    } else if let Some(v) = s.strip_suffix("ms") {
        v.parse::<i64>()
            .ok()
            .filter(|&n| n > 0)
            .and_then(|n| n.checked_mul(1_000_000))
    } else if let Some(v) = s.strip_suffix('s') {
        v.parse::<i64>()
            .ok()
            .filter(|&n| n > 0)
            .and_then(|n| n.checked_mul(1_000_000_000))
    } else if let Some(v) = s.strip_suffix('m') {
        v.parse::<i64>()
            .ok()
            .filter(|&n| n > 0)
            .and_then(|n| n.checked_mul(60_000_000_000))
    } else if let Some(v) = s.strip_suffix('h') {
        v.parse::<i64>()
            .ok()
            .filter(|&n| n > 0)
            .and_then(|n| n.checked_mul(3_600_000_000_000))
    } else {
        s.parse::<i64>()
            .ok()
            .filter(|&n| n > 0)
            .and_then(|n| n.checked_mul(1_000_000_000))
    }
}

async fn read_record_header_async<R: AsyncRead + Unpin, H: serde::de::DeserializeOwned>(
    reader: &mut R,
    scratch: &mut Vec<u8>,
    context: &str,
) -> Result<Option<H>, AuthError> {
    let mut length = [0u8; 4];
    let mut filled = 0;
    while filled < 4 {
        let read = reader.read(&mut length[filled..]).await.map_err(io)?;
        if read == 0 {
            if filled == 0 {
                return Ok(None);
            }
            return Err(damaged(format!(
                "{context}: truncated record header length"
            )));
        }
        filled += read;
    }
    let header_len = u32::from_be_bytes(length) as usize;
    if header_len == 0 || header_len > MAX_RECORD_HEADER {
        return Err(damaged(format!(
            "{context}: invalid record header size {header_len}"
        )));
    }
    scratch.resize(header_len, 0);
    reader.read_exact(scratch).await.map_err(|error| {
        if error.kind() == std::io::ErrorKind::UnexpectedEof {
            damaged(format!("{context}: truncated record header"))
        } else {
            io(error)
        }
    })?;
    serde_json::from_slice(scratch)
        .map(Some)
        .map_err(|error| damaged(format!("{context}: {error}")))
}

async fn drain_exact_async<R: AsyncRead + Unpin>(
    reader: &mut R,
    scratch: &mut Vec<u8>,
    mut remaining: u64,
    context: &str,
) -> Result<(), AuthError> {
    if scratch.len() < CHUNK {
        scratch.resize(CHUNK, 0);
    }
    while remaining > 0 {
        let count = usize::try_from(remaining).map_or(CHUNK, |n| n.min(CHUNK));
        reader
            .read_exact(&mut scratch[..count])
            .await
            .map_err(|error| {
                if error.kind() == std::io::ErrorKind::UnexpectedEof {
                    damaged(format!("{context}: truncated record payload"))
                } else {
                    io(error)
                }
            })?;
        remaining -= count as u64;
    }
    Ok(())
}

async fn create_resource_stream(
    jetstream: &async_nats::jetstream::Context,
    resource: &BundledResource,
    stream_name: &str,
    replicas: usize,
) -> Result<(), AuthError> {
    let bucket = bucket(resource);
    let marker = format!(
        "trellis.resource.v1:{}:{}",
        resource.resource_id, resource.allocation_id
    );
    let max_age = Duration::from_millis(
        u64::try_from(resource.config.ttl_ms.unwrap_or(0)).map_err(|_| AuthError::Unavailable)?,
    );
    let allow_message_ttl = resource.config.ttl_ms.unwrap_or(0) > 0;
    let config = if resource.kind == "kv" {
        stream::Config {
            name: stream_name.to_owned(),
            description: Some(marker),
            subjects: vec![format!("$KV.{bucket}.>")],
            max_messages_per_subject: resource.config.history.unwrap_or(1),
            max_age,
            allow_message_ttl,
            storage: stream::StorageType::File,
            allow_rollup: true,
            deny_delete: true,
            deny_purge: false,
            allow_direct: true,
            num_replicas: replicas,
            discard: stream::DiscardPolicy::New,
            metadata: HashMap::new(),
            ..Default::default()
        }
    } else {
        stream::Config {
            name: stream_name.to_owned(),
            description: Some(marker),
            subjects: vec![format!("$O.{bucket}.C.>"), format!("$O.{bucket}.M.>")],
            max_age,
            allow_message_ttl,
            storage: stream::StorageType::File,
            num_replicas: replicas,
            discard: stream::DiscardPolicy::New,
            allow_rollup: true,
            allow_direct: true,
            metadata: HashMap::new(),
            ..Default::default()
        }
    };
    let created = jetstream.create_stream(config).await.map_err(broker)?;
    if created.cached_info().state.messages != 0 {
        return Err(AuthError::Broker(format!(
            "newly created stream {stream_name} is unexpectedly non-empty"
        )));
    }
    Ok(())
}

async fn import_kv_stream(
    jetstream: &async_nats::jetstream::Context,
    resource: &BundledResource,
    spool: Arc<Spool>,
    _now_utc: OffsetDateTime,
) -> Result<(), AuthError> {
    let bucket = bucket(resource);
    let ttl_ms = resource.config.ttl_ms.unwrap_or(0);
    let context = format!("kv {}", resource.name);
    let (spool_stream, spool_done) = checked_spool_reader(spool);
    let mut reader = tokio::io::BufReader::new(spool_stream);
    let mut scratch = Vec::with_capacity(CHUNK);
    let mut acks = VecDeque::with_capacity(INFLIGHT_KV);
    while let Some(header) =
        read_record_header_async::<_, KvEntryHeader>(&mut reader, &mut scratch, &context).await?
    {
        let explicit_expiry = header.expires_at.as_deref().and_then(parse_rfc3339);
        let created = parse_rfc3339(&header.created_at);
        let effective_expiry = explicit_expiry.or_else(|| {
            if ttl_ms > 0 {
                created.and_then(|ts| ts.checked_add(time::Duration::milliseconds(ttl_ms)))
            } else {
                None
            }
        });
        if effective_expiry
            .is_some_and(|exp| remaining_ttl_header_until(exp, OffsetDateTime::now_utc()).is_none())
        {
            drain_exact_async(&mut reader, &mut scratch, header.size, &context).await?;
            continue;
        }
        let subject = format!("$KV.{bucket}.{}", header.key);
        let ack = match header.operation {
            KvEntryOperation::Put => {
                let len = usize::try_from(header.size).map_err(|_| AuthError::Unavailable)?;
                let mut payload = vec![0u8; len];
                if len > 0 {
                    reader.read_exact(&mut payload).await.map_err(|error| {
                        if error.kind() == std::io::ErrorKind::UnexpectedEof {
                            damaged(format!("{context}: truncated KV value"))
                        } else {
                            io(error)
                        }
                    })?;
                }
                let ttl_header = match effective_expiry {
                    Some(exp) => match remaining_ttl_header_until(exp, OffsetDateTime::now_utc()) {
                        Some(ttl) => Some(ttl),
                        None => continue,
                    },
                    None => None,
                };
                if let Some(ttl) = ttl_header {
                    let mut headers = async_nats::HeaderMap::new();
                    headers.insert("Nats-TTL", ttl.as_str());
                    jetstream
                        .publish_with_headers(subject, headers, payload.into())
                        .await
                        .map_err(broker)?
                } else {
                    jetstream
                        .publish(subject, payload.into())
                        .await
                        .map_err(broker)?
                }
            }
            KvEntryOperation::Delete => {
                let ttl_header = match effective_expiry {
                    Some(exp) => match remaining_ttl_header_until(exp, OffsetDateTime::now_utc()) {
                        Some(ttl) => Some(ttl),
                        None => continue,
                    },
                    None => None,
                };
                let mut headers = async_nats::HeaderMap::new();
                headers.insert("KV-Operation", "DEL");
                if let Some(ttl) = ttl_header {
                    headers.insert("Nats-TTL", ttl.as_str());
                }
                jetstream
                    .publish_with_headers(subject, headers, Vec::new().into())
                    .await
                    .map_err(broker)?
            }
            KvEntryOperation::Purge => {
                let ttl_header = match effective_expiry {
                    Some(exp) => match remaining_ttl_header_until(exp, OffsetDateTime::now_utc()) {
                        Some(ttl) => Some(ttl),
                        None => continue,
                    },
                    None => None,
                };
                let mut headers = async_nats::HeaderMap::new();
                headers.insert("KV-Operation", "PURGE");
                headers.insert(async_nats::header::NATS_ROLLUP, "sub");
                if let Some(ttl) = ttl_header {
                    headers.insert("Nats-TTL", ttl.as_str());
                }
                jetstream
                    .publish_with_headers(subject, headers, Vec::new().into())
                    .await
                    .map_err(broker)?
            }
        };
        push_ack(&mut acks, ack, INFLIGHT_KV).await?;
    }
    finish_spool_read(spool_done, &context).await?;
    drain_acks(&mut acks).await
}

async fn import_store_stream(
    jetstream: &async_nats::jetstream::Context,
    resource: &BundledResource,
    spool: Arc<Spool>,
    now_utc: OffsetDateTime,
) -> Result<(), AuthError> {
    use async_nats::jetstream::object_store::{ObjectInfo, ObjectOptions};
    let bucket = bucket(resource);
    let ttl_ms = resource.config.ttl_ms.unwrap_or(0);
    let context = format!("store {}", resource.name);
    let (spool_stream, spool_done) = checked_spool_reader(spool);
    let mut reader = tokio::io::BufReader::new(spool_stream);
    let mut scratch = Vec::with_capacity(CHUNK);
    let mut acks = VecDeque::with_capacity(INFLIGHT_STORE_CHUNKS);
    while let Some(header) =
        read_record_header_async::<_, StoreObjectHeader>(&mut reader, &mut scratch, &context)
            .await?
    {
        let modified = header.modified_at.as_deref().and_then(parse_rfc3339);
        let effective_expiry = if ttl_ms > 0 {
            modified.and_then(|ts| ts.checked_add(time::Duration::milliseconds(ttl_ms)))
        } else {
            None
        };
        if effective_expiry
            .is_some_and(|exp| remaining_ttl_header_until(exp, OffsetDateTime::now_utc()).is_none())
        {
            drain_exact_async(&mut reader, &mut scratch, header.size, &context).await?;
            continue;
        }
        let expected_sha256 = decode_sha256_hex(&header.sha256)
            .ok_or_else(|| damaged(format!("{context}: invalid object SHA-256")))?;
        let size = usize::try_from(header.size).map_err(|_| AuthError::Unavailable)?;
        let nuid = ulid::Ulid::generate().to_string();
        let chunk_subject = format!("$O.{bucket}.C.{nuid}");
        let mut remaining = header.size;
        let mut chunks = 0usize;
        let mut hasher = Sha256::new();
        let mut expired_mid_stream = false;
        while remaining > 0 {
            let count =
                usize::try_from(remaining).map_or(STORE_CHUNK_BYTES, |n| n.min(STORE_CHUNK_BYTES));
            let mut chunk = BytesMut::zeroed(count);
            reader.read_exact(&mut chunk).await.map_err(|error| {
                if error.kind() == std::io::ErrorKind::UnexpectedEof {
                    damaged(format!("{context}: truncated object data"))
                } else {
                    io(error)
                }
            })?;
            remaining -= count as u64;
            hasher.update(&chunk);
            let chunk_ttl = match effective_expiry {
                Some(exp) => match remaining_ttl_header_until(exp, OffsetDateTime::now_utc()) {
                    Some(ttl) => Some(ttl),
                    None => {
                        expired_mid_stream = true;
                        if remaining > 0 {
                            drain_exact_async(&mut reader, &mut scratch, remaining, &context)
                                .await?;
                        }
                        break;
                    }
                },
                None => None,
            };
            let ack = if let Some(ttl) = chunk_ttl.as_deref() {
                let mut chunk_headers = async_nats::HeaderMap::new();
                chunk_headers.insert("Nats-TTL", ttl);
                jetstream
                    .publish_with_headers(chunk_subject.clone(), chunk_headers, chunk.freeze())
                    .await
                    .map_err(broker)?
            } else {
                jetstream
                    .publish(chunk_subject.clone(), chunk.freeze())
                    .await
                    .map_err(broker)?
            };
            push_ack(&mut acks, ack, INFLIGHT_STORE_CHUNKS).await?;
            chunks += 1;
        }
        drain_acks(&mut acks).await?;
        if expired_mid_stream {
            continue;
        }
        if hasher.finalize().as_slice() != expected_sha256 {
            return Err(damaged(format!(
                "{context}: object {:?} failed SHA-256 verification",
                header.key
            )));
        }
        let object_headers = if header.headers.is_empty() {
            None
        } else {
            let mut map = async_nats::HeaderMap::new();
            for (name, values) in &header.headers {
                let key = HeaderName::from_str(name)
                    .map_err(|_| damaged(format!("{context}: invalid object header {name:?}")))?;
                for value in values {
                    let value = HeaderValue::from_str(value)
                        .map_err(|_| damaged(format!("{context}: invalid object header value")))?;
                    map.append(key.clone(), value);
                }
            }
            Some(map)
        };
        let info = ObjectInfo {
            name: header.key.clone(),
            description: header.description,
            metadata: header.metadata.into_iter().collect(),
            headers: object_headers,
            options: Some(ObjectOptions {
                link: None,
                max_chunk_size: Some(STORE_CHUNK_BYTES),
            }),
            bucket: bucket.clone(),
            nuid,
            size,
            chunks,
            digest: Some(format!("SHA-256={}", URL_SAFE.encode(expected_sha256))),
            modified: modified.or(Some(now_utc)),
            deleted: false,
        };
        let payload = serde_json::to_vec(&info)?;
        let mut meta_headers = async_nats::HeaderMap::new();
        meta_headers.insert(async_nats::header::NATS_ROLLUP, "sub");
        let meta_ttl = match effective_expiry {
            Some(exp) => match remaining_ttl_header_until(exp, OffsetDateTime::now_utc()) {
                Some(ttl) => Some(ttl),
                None => continue,
            },
            None => None,
        };
        if let Some(ttl) = meta_ttl.as_deref() {
            meta_headers.insert("Nats-TTL", ttl);
        }
        jetstream
            .publish_with_headers(
                format!("$O.{bucket}.M.{}", URL_SAFE.encode(&header.key)),
                meta_headers,
                payload.into(),
            )
            .await
            .map_err(broker)?
            .await
            .map_err(broker)?;
    }
    finish_spool_read(spool_done, &context).await?;
    Ok(())
}

async fn import_jobs_stream(
    jetstream: &async_nats::jetstream::Context,
    deployment_id: &str,
    replace: bool,
    resources: &[BundledResource],
    spool: Arc<Spool>,
) -> Result<(), AuthError> {
    let mut queue_prefixes = BTreeMap::new();
    for resource in resources {
        if resource.kind == "job" {
            queue_prefixes.insert(resource.name.as_str(), job_prefix(deployment_id, resource)?);
        }
    }
    let replay_id = ulid::Ulid::generate();
    let (spool_stream, spool_done) = checked_spool_reader(spool);
    let mut reader = tokio::io::BufReader::new(spool_stream);
    let mut line = Vec::new();
    let mut acks = VecDeque::with_capacity(INFLIGHT_KV);
    let mut line_index = 0u64;
    loop {
        line.clear();
        let read = tokio::io::AsyncReadExt::take(&mut reader, MAX_JOB_LINE as u64 + 1)
            .read_until(b'\n', &mut line)
            .await
            .map_err(io)?;
        if read == 0 {
            break;
        }
        if line.last() != Some(&b'\n') {
            return Err(damaged(format!(
                "{JOBS} has a line over {MAX_JOB_LINE} bytes"
            )));
        }
        line_index += 1;
        let (record, mut headers, payload) = job_event_record(&line)?;
        if replace || record.message_id.is_none() {
            let deterministic =
                HeaderValue::from_str(&format!("trellis.import.{replay_id}.jobs.{line_index}"))
                    .map_err(|_| AuthError::Unavailable)?;
            headers.insert("Nats-Msg-Id", deterministic);
        }
        let prefix = queue_prefixes
            .get(record.queue.as_str())
            .ok_or_else(|| damaged(format!("{JOBS}: unknown queue {}", record.queue)))?;
        let subject = format!("{prefix}.{}.{}", record.job_id, record.event);
        let ack = jetstream
            .publish_with_headers(subject, headers, payload.into())
            .await
            .map_err(broker)?;
        push_ack(&mut acks, ack, INFLIGHT_KV).await?;
    }
    finish_spool_read(spool_done, JOBS).await?;
    drain_acks(&mut acks).await
}

/// Read and verify the bundle an installation import carries for
/// `deployment_id`, as a service import does before it changes anything,
/// with what loading it would replace. Device deployments are allowed.
pub(super) async fn prepare_import(
    store: &Arc<SqliteAuthorizationStore>,
    nats: &async_nats::Client,
    directory: &Path,
    deployment_id: &str,
    mut reader: impl AsyncRead + Unpin,
) -> Result<(Bundle, Vec<Value>), AuthError> {
    let bundle = Arc::new(parse(receive(&mut reader, directory).await?)?);
    if bundle.deployment.deployment_id != deployment_id {
        return Err(damaged(format!(
            "the bundle for deployment {deployment_id} holds deployment {}",
            bundle.deployment.deployment_id
        )));
    }
    let checked = Arc::clone(&bundle);
    let _ = blocking(move || validate(&checked, true)).await?;
    let (present, pending) = {
        let deployment_id = deployment_id.to_owned();
        store
            .transaction_blocking(move |connection| {
                let present: bool = connection.query_row(
                    "SELECT EXISTS(SELECT 1 FROM auth_deployments WHERE deployment_id=?1)",
                    [&deployment_id],
                    |row| row.get(0),
                )?;
                Ok((present, importing(connection, &deployment_id)?))
            })
            .await?
    };
    same_import(deployment_id, pending.as_deref(), &bundle)?;
    // A deployment already restored here has nothing left to load, so
    // finishing the import leaves its streams alone.
    let replaces = if present && pending.is_none() {
        Vec::new()
    } else {
        existing(nats, &bundle).await?
    };
    let bundle = Arc::try_unwrap(bundle).map_err(|_| AuthError::Unavailable)?;
    Ok((bundle, replaces))
}

/// Record a prepared bundle's deployment in the caller's transaction, as
/// actor, without the access it carries: an installation import recreates
/// every role and grant itself.
pub(super) fn apply_import(
    connection: &Connection,
    storage: &OAuthStorage,
    bundle: &Bundle,
    actor: &str,
    now: i64,
) -> Result<(), AuthError> {
    // Moving a whole installation keeps what its administrators approved.
    let input: operations::DeploymentsImportInput = serde_json::from_value(json!({
        "acknowledgeSharedApis": true,
        "acknowledgeUnauthenticatedWebhooks": true,
    }))?;
    apply(connection, storage, bundle, &input, actor, now, true).map(|_| ())
}

/// Load the data of `bundle`, which [`prepare_import`] verified, when the
/// import of its deployment from that same bundle has not loaded it yet,
/// and return its report; `None` when there is nothing to load. With
/// anything to replace and no `replace`, nothing changes, and the report's
/// `replaces` names it with `complete` false.
pub(super) async fn finish_import(
    storage: &OAuthStorage,
    nats: &async_nats::Client,
    bundle: &Bundle,
    replace: bool,
) -> Result<Option<Value>, AuthError> {
    let store = Arc::clone(&storage.authority);
    let deployment_id = bundle.deployment.deployment_id.clone();
    let pending = store
        .transaction_blocking(move |connection| importing(connection, &deployment_id))
        .await?;
    if pending.as_deref() != Some(bundle.received.digest.as_str()) {
        return Ok(None);
    }
    let mut report = bundle.report.clone();
    report["contentDigest"] = Value::String(bundle.received.digest.clone());
    report["webhooks"] = Value::Array(webhook_urls(
        &bundle.deployment,
        &store.settings.oauth_origin(),
    ));
    let replaces = existing(nats, bundle).await?;
    report["replaces"] = Value::Array(replaces.clone());
    if !replace && !replaces.is_empty() {
        report["complete"] = Value::Bool(false);
        return Ok(Some(report));
    }
    let quiet = |_: &str, _: u64| std::future::ready(Ok::<(), AuthError>(()));
    load(&store, nats, bundle, replace, &mut report, &quiet).await?;
    Ok(Some(report))
}

/// Whether `deployment_id` has an instance that can run here now: the
/// deployment, one of its instances and that instance's principal are all
/// active. An import loads the data only for such a deployment.
fn can_run(connection: &Connection, deployment_id: &str) -> Result<bool, AuthError> {
    Ok(connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM auth_deployments d \
        JOIN auth_instances i ON i.deployment_id=d.deployment_id \
        JOIN auth_principals p ON p.principal_id=i.principal_id \
        WHERE d.deployment_id=?1 AND d.state='active' AND i.state='active' \
        AND p.state='active')",
        [deployment_id],
        |row| row.get(0),
    )?)
}

/// Whether [`finish_import`], as the caller's transaction leaves this
/// installation, would stop short because `deployment_id` has no instance
/// that can run: its import has not loaded its data and [`can_run`] is
/// false. Reads only the database, so a preview can tell without touching
/// the broker.
pub(super) fn waits_for_an_instance(
    connection: &Connection,
    deployment_id: &str,
) -> Result<bool, AuthError> {
    Ok(importing(connection, deployment_id)?.is_some() && !can_run(connection, deployment_id)?)
}

/// Record a refused import in the audit and return why.
async fn refused(
    store: &Arc<SqliteAuthorizationStore>,
    actor: &str,
    deployment: &str,
    error: AuthError,
) -> AuthError {
    let (actor, deployment, reason) = (actor.to_owned(), deployment.to_owned(), error.to_string());
    let recorded = store
        .transaction_blocking(move |connection| {
            connection.execute(
                "INSERT INTO auth_security_audit(audit_id,actor_principal_id,kind,target_id,\
                data_json,created_at) VALUES(?1,?2,'deployment.importRefused',?3,?4,?5)",
                params![
                    trellis_protocol::model::IdKind::Audit.generate(),
                    actor,
                    deployment,
                    json!({ "reason": reason }).to_string(),
                    crate::clock::unix_now()
                ],
            )?;
            Ok(())
        })
        .await;
    if let Err(audit) = recorded {
        tracing::warn!(error = %audit, "cannot audit a refused import");
    }
    error
}

#[cfg(test)]
mod tests {
    use super::importable;

    /// A release imports its own exports, and from the first stable release
    /// on every earlier stable release's, into a later release candidate
    /// too. A later release's export is refused, and so is an earlier
    /// release candidate's, naming the release that made it.
    #[test]
    fn an_export_imports_into_its_own_release_and_later_stable_ones() {
        for (made, here) in [
            ("0.100.0-rc.57", "0.100.0-rc.57"),
            ("0.100.0-rc.57+abc", "0.100.0-rc.57"),
            ("0.100.0", "0.100.0"),
            ("0.100.0", "0.101.0"),
            ("0.100.0", "0.100.1-rc.1"),
        ] {
            assert!(
                importable(made, here, "the export").is_ok(),
                "{made} into {here}"
            );
        }
        for (made, here, says) in [
            (
                "0.100.0-rc.56",
                "0.100.0-rc.57",
                "made by Trellis 0.100.0-rc.56, a release candidate before this Trellis \
                0.100.0-rc.57; release candidates don't import each other's exports",
            ),
            (
                "0.100.0-rc.57",
                "0.100.0",
                "a release candidate before this",
            ),
            (
                "0.100.1-rc.1",
                "0.100.1-rc.2",
                "a release candidate before this",
            ),
            (
                "0.100.0-rc.58",
                "0.100.0-rc.57",
                "import it into Trellis 0.100.0-rc.58 or later",
            ),
            (
                "0.101.0",
                "0.100.0",
                "import it into Trellis 0.101.0 or later",
            ),
        ] {
            let refused = importable(made, here, "the export")
                .unwrap_err()
                .to_string();
            assert!(refused.contains(says), "{made} into {here}: {refused}");
        }
    }

    #[test]
    fn remaining_ttl_header_preserves_whole_second_lifetime_and_omits_expired() {
        use super::{remaining_ttl_header_until, OffsetDateTime};
        let now = OffsetDateTime::from_unix_timestamp(1_700_000_010).unwrap();
        let created = OffsetDateTime::from_unix_timestamp(1_700_000_000).unwrap();
        // 30s TTL with 10s elapsed -> 20s remaining
        assert_eq!(
            remaining_ttl_header_until(created + time::Duration::milliseconds(30_000), now)
                .as_deref(),
            Some("20s")
        );
        // Fractional remaining floors to whole seconds so repeated moves never extend expiry
        assert_eq!(
            remaining_ttl_header_until(created + time::Duration::milliseconds(30_750), now)
                .as_deref(),
            Some("20s")
        );
        // Sub-second remaining omits the entry instead of rounding up to 1s
        assert_eq!(
            remaining_ttl_header_until(created + time::Duration::milliseconds(10_250), now),
            None
        );
        // Already expired returns None
        assert_eq!(
            remaining_ttl_header_until(created + time::Duration::milliseconds(10_000), now),
            None
        );
    }

    #[tokio::test]
    async fn checked_spool_reader_reports_io_failure_instead_of_clean_eof() {
        use super::{checked_spool_reader, finish_spool_read, Spool};
        use std::io::Write as _;
        use tokio::io::AsyncReadExt as _;
        let dir = tempfile::tempdir().unwrap();
        let (spool, mut writer) = Spool::create(dir.path()).unwrap();
        writer.write_all(b"first chunk of data").unwrap();
        writer.finish().unwrap();
        // Corrupt the encrypted spool file on disk so decryption fails mid-read.
        std::fs::write(&spool.path, b"corrupted").unwrap();
        let (mut reader, done) = checked_spool_reader(spool);
        let mut out = Vec::new();
        let _ = reader.read_to_end(&mut out).await;
        let result = finish_spool_read(done, "test-spool").await;
        assert!(
            result.is_err(),
            "corrupted spool must fail instead of returning clean EOF"
        );
    }
}
