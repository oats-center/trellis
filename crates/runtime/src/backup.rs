//! Recovery points of an installation, and restoring one into a fresh place.
//!
//! [`backup`] writes configuration, secrets, generated TLS, a logical snapshot
//! of all five PostgreSQL schemas and JetStream snapshots for the installation
//! and workspace tenants. It writes `manifest.json` last with each file's SHA-256.
//!
//! The database snapshot comes first. A projection can lag its stream,
//! and a stream snapshot keeps the
//! position its projector's consumer had reached later, so loading the streams
//! drops the consumers that feed the Jobs, Health and Events projections. Each
//! then replays its stream; projecting an event a second time changes nothing.
//!
//! [`restore`] checks every checksum before it writes anything, puts the files
//! and databases in place, and stages the stream snapshots in the data folder.
//! The next start of the platform role loads them with
//! [`apply_staged_restore`], before anything else uses JetStream, into a broker
//! that must hold none of them yet. The lease bucket is not kept: leases only
//! say which process runs a role now.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::Read as _;
use std::path::{Path, PathBuf};
use std::time::Duration;

use bytes::Bytes;
use futures_util::StreamExt as _;
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};

use crate::config::{ConfigError, ListenerTransport, RuntimeConfig, RuntimePathDefaults};
use crate::config::{Secrets, SECRETS_FILE};

/// The file in a backup that names everything in it.
pub const MANIFEST_FILE: &str = "manifest.json";
/// The manifest format this build writes and reads, frozen at 1 for the first
/// release (0.100.0). Changes require human review and explicit approval, and
/// after 0.100.0 must auto-migrate and stay backwards compatible unless breakage
/// is explicitly approved.
const FORMAT: u32 = 1;
/// The data-folder entry where a restore leaves stream snapshots for the next start.
const STAGED: &str = "restore";
/// The file in [`STAGED`] naming the streams an earlier, unfinished restore
/// of the folder may have loaded, which the next start deletes first.
const UNFINISHED: &str = "unfinished.json";
/// Bytes per snapshot or restore message, well below NATS's default payload limit.
const CHUNK: usize = 128 * 1024;
/// How long one JetStream API exchange may take.
const NATS_TIMEOUT: Duration = Duration::from_secs(60);
/// Durable consumers that feed a PostgreSQL projection, by name prefix.
const PROJECTOR_CONSUMERS: [&str; 3] =
    ["jobs-projector-", "health-projector-", "events-projector-"];

/// Failure to back up or restore an installation.
#[derive(Debug, thiserror::Error)]
pub enum BackupError {
    /// A file could not be read or written.
    #[error("{action} '{path}': {source}")]
    File {
        /// What was being done.
        action: &'static str,
        /// The file.
        path: PathBuf,
        /// Underlying failure.
        #[source]
        source: std::io::Error,
    },
    /// The configuration could not be loaded.
    #[error(transparent)]
    Config(#[from] ConfigError),
    /// PostgreSQL could not dump or restore the installation schemas.
    #[error("PostgreSQL backup/restore: {0}")]
    Postgres(String),
    /// NATS could not be reached or refused a snapshot or restore.
    #[error("NATS: {0}")]
    Nats(String),
    /// The backup or restore would lose or mix data, and was not done.
    #[error("{0}")]
    Refused(String),
    /// The backup is incomplete or does not match its manifest.
    #[error("the backup is damaged: {0}")]
    Damaged(String),
}

/// What a backup holds, written last as [`MANIFEST_FILE`].
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Manifest {
    /// Manifest format.
    pub format: u32,
    /// The trellis-server version that took the backup.
    pub trellis_version: String,
    /// When the backup started, RFC 3339.
    pub created_at: String,
    /// When the last piece was written, RFC 3339.
    pub completed_at: String,
    /// The installation's ID, which a restore refuses to put over another's.
    pub instance_id: Option<String>,
    /// The identity binding the platform database to its JetStream store.
    pub jetstream_identity: Option<String>,
    /// The version of the NATS server the streams were read from.
    pub nats_server: Option<String>,
    /// Every piece of the backup.
    pub entries: Vec<Entry>,
}

impl Manifest {
    /// The root-account streams in this backup.
    pub fn streams(&self) -> impl Iterator<Item = &str> {
        self.entries.iter().filter_map(|entry| match &entry.kind {
            EntryKind::Stream {
                name,
                tenant_id: None,
                ..
            } => Some(name.as_str()),
            _ => None,
        })
    }
}

/// One file of a backup.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Entry {
    /// Where the file is in the backup folder.
    pub path: PathBuf,
    /// Lowercase hex SHA-256 of its contents.
    pub sha256: String,
    /// Its length.
    pub bytes: u64,
    /// Unix permission bits it had, restored with it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mode: Option<u32>,
    /// What it is, which says where a restore puts it.
    #[serde(flatten)]
    pub kind: EntryKind,
}

/// What a backup file is.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(
    tag = "kind",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum EntryKind {
    /// The installation's `config.toml`.
    Config,
    /// Another file in the installation folder, by its path there.
    Installation {
        /// Its path relative to the installation folder.
        relative: PathBuf,
    },
    /// A file the configuration names outside the installation folder.
    External {
        /// Its absolute path, where a restore puts it back.
        original: PathBuf,
    },
    /// A logical database snapshot.
    Database {
        /// Current backups identify the shared dump as `postgres`.
        subsystem: String,
        /// Workspace tenant ID when this database belongs to a non-default tenant cell.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        tenant_id: Option<String>,
    },
    /// An issuer key entry from an older manifest.
    IssuerKey {
        /// Its file name.
        name: String,
    },
    /// A file of generated TLS in the data folder.
    GeneratedTls {
        /// Its file name.
        name: String,
    },
    /// A JetStream stream's snapshot, with consumers.
    Stream {
        /// The stream.
        name: String,
        /// Its configuration as the server reported it.
        config: serde_json::Value,
        /// Its state when the snapshot began.
        state: serde_json::Value,
        /// Workspace tenant ID when this stream belongs to a non-default tenant's NATS account.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        tenant_id: Option<String>,
    },
}

fn file_error(action: &'static str, path: &Path) -> impl FnOnce(std::io::Error) -> BackupError {
    let path = path.to_path_buf();
    move |source| BackupError::File {
        action,
        path,
        source,
    }
}

fn nats_error(context: impl std::fmt::Display) -> impl FnOnce(String) -> BackupError {
    move |error| BackupError::Nats(format!("{context}: {error}"))
}

fn now() -> String {
    time::OffsetDateTime::now_utc()
        .format(&time::format_description::well_known::Rfc3339)
        .unwrap_or_default()
}

/// Creates `path` and its missing parents readable by their owner only.
fn private_directory(path: &Path) -> Result<(), BackupError> {
    let mut builder = fs::DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt as _;
        builder.mode(0o700);
    }
    builder
        .create(path)
        .map_err(file_error("create folder", path))
}

/// The SHA-256 and length of a file.
fn digest(path: &Path) -> Result<(String, u64), BackupError> {
    let mut file = fs::File::open(path).map_err(file_error("read", path))?;
    let mut hasher = Sha256::new();
    let mut buffer = vec![0; CHUNK];
    let mut bytes = 0;
    loop {
        let read = file.read(&mut buffer).map_err(file_error("read", path))?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
        bytes += read as u64;
    }
    let hex = hasher
        .finalize()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    Ok((hex, bytes))
}

#[cfg(unix)]
fn mode_of(path: &Path) -> Result<Option<u32>, BackupError> {
    use std::os::unix::fs::PermissionsExt as _;
    let metadata = fs::metadata(path).map_err(file_error("inspect", path))?;
    Ok(Some(metadata.permissions().mode() & 0o777))
}

#[cfg(not(unix))]
fn mode_of(_path: &Path) -> Result<Option<u32>, BackupError> {
    Ok(None)
}

/// Copies `from` to `to` through a staged file, so `to` is never half
/// written, with `mode` (owner-only when unknown).
fn place(from: &Path, to: &Path, mode: Option<u32>) -> Result<(), BackupError> {
    if let Some(parent) = to.parent() {
        if !parent.exists() {
            private_directory(parent)?;
        }
    }
    let mut staged = to.as_os_str().to_owned();
    staged.push(".restoring");
    let staged = PathBuf::from(staged);
    let _ = fs::remove_file(&staged);
    {
        let mut options = fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt as _;
            options.mode(0o600);
        }
        let mut output = options
            .open(&staged)
            .map_err(file_error("write", &staged))?;
        let mut input = fs::File::open(from).map_err(file_error("read", from))?;
        std::io::copy(&mut input, &mut output).map_err(file_error("write", &staged))?;
        output.sync_all().map_err(file_error("write", &staged))?;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        fs::set_permissions(&staged, fs::Permissions::from_mode(mode.unwrap_or(0o600)))
            .map_err(file_error("set permissions of", &staged))?;
    }
    #[cfg(not(unix))]
    let _ = mode;
    fs::rename(&staged, to).map_err(file_error("replace", to))
}

/// The installation's ID, as Auth uses it.
fn instance_id(config: &RuntimeConfig) -> Option<String> {
    config
        .auth
        .as_ref()
        .and_then(|auth| auth.instance_id.clone())
        .or_else(|| config.secrets.instance_id.clone())
}

/// A stream that an earlier, interrupted restore may have loaded into NATS,
/// either in the root Trellis account (`tenant_id: None`) or a workspace
/// tenant's NATS account (`tenant_id: Some(...)`).
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct UnfinishedStream {
    tenant_id: Option<String>,
    name: String,
}

/// On-disk entry in [`UNFINISHED`]. Legacy files hold bare root stream name
/// strings; multi-tenant entries add `tenantId`.
#[derive(Debug, Deserialize, Serialize)]
#[serde(untagged)]
enum UnfinishedEntry {
    /// Legacy bare root stream name.
    LegacyRoot(String),
    /// Structured entry supporting both root and workspace tenant streams.
    Scoped {
        name: String,
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "tenantId")]
        tenant_id: Option<String>,
    },
}

impl From<UnfinishedEntry> for UnfinishedStream {
    fn from(entry: UnfinishedEntry) -> Self {
        match entry {
            UnfinishedEntry::LegacyRoot(name) => Self {
                tenant_id: None,
                name,
            },
            UnfinishedEntry::Scoped { name, tenant_id } => Self { tenant_id, name },
        }
    }
}

impl From<&UnfinishedStream> for UnfinishedEntry {
    fn from(stream: &UnfinishedStream) -> Self {
        match &stream.tenant_id {
            None => Self::LegacyRoot(stream.name.clone()),
            Some(tenant_id) => Self::Scoped {
                name: stream.name.clone(),
                tenant_id: Some(tenant_id.clone()),
            },
        }
    }
}

fn manifest_all_streams(manifest: &Manifest) -> impl Iterator<Item = UnfinishedStream> + '_ {
    manifest
        .entries
        .iter()
        .filter_map(|entry| match &entry.kind {
            EntryKind::Stream {
                name, tenant_id, ..
            } => Some(UnfinishedStream {
                tenant_id: tenant_id.clone(),
                name: name.clone(),
            }),
            _ => None,
        })
}

/// The 5 fixed PostgreSQL schemas owned by Trellis.
const POSTGRES_SCHEMAS: [&str; 5] = [
    "trellis_platform",
    "trellis_webhooks",
    "trellis_health",
    "trellis_events",
    "trellis_jobs",
];

/// Byte offsets of complete row batches, including the end of the last batch.
/// The original dump stays on disk while we order tables by foreign key.
struct PostgresDumpIndex {
    tables: BTreeMap<(String, String), Vec<u64>>,
    sequences: Vec<PostgresSequenceState>,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct PostgresSequenceState {
    sequence: String,
    last_value: i64,
    is_called: bool,
}

struct PostgresDumpResult {
    jetstream_identity: Option<String>,
    snapshot_workspace_tenants: BTreeSet<String>,
}

/// Dumps all 5 Trellis PostgreSQL schemas inside a single `REPEATABLE READ READ ONLY`
/// transaction (`bytea_output = 'hex'`), returning `trellis_platform.installation.jetstream_id`
/// and the exact set of non-default workspace tenant IDs present in that snapshot.
async fn dump_postgres_schemas(
    pool: &sqlx::PgPool,
    destination: &Path,
) -> Result<PostgresDumpResult, BackupError> {
    let pg_err = |action: &'static str| {
        move |err: sqlx::Error| BackupError::Postgres(format!("{action}: {err}"))
    };
    let mut tx = pool.begin().await.map_err(pg_err("begin transaction"))?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        .execute(&mut *tx)
        .await
        .map_err(pg_err("set repeatable read"))?;
    sqlx::query("SET LOCAL bytea_output = 'hex'")
        .execute(&mut *tx)
        .await
        .map_err(pg_err("set bytea_output"))?;

    let schemas_slice: Vec<String> = POSTGRES_SCHEMAS.iter().map(|s| (*s).to_owned()).collect();
    let table_rows: Vec<(String, String)> = sqlx::query_as(
        "SELECT schemaname, tablename \
         FROM pg_catalog.pg_tables \
         WHERE schemaname = ANY($1) AND tablename != '_sqlx_migrations' \
         ORDER BY schemaname, tablename",
    )
    .bind(&schemas_slice)
    .fetch_all(&mut *tx)
    .await
    .map_err(pg_err("list tables"))?;

    let mut jetstream_identity: Option<String> = None;
    let has_installation = table_rows
        .iter()
        .any(|(s, t)| s == "trellis_platform" && t == "installation");
    if has_installation {
        jetstream_identity = sqlx::query_scalar(
            "SELECT jetstream_id FROM trellis_platform.installation WHERE id = 1",
        )
        .fetch_optional(&mut *tx)
        .await
        .map_err(pg_err("read installation jetstream_id"))?;
    }

    let has_tenants = table_rows
        .iter()
        .any(|(s, t)| s == "trellis_platform" && t == "tenants");
    let snapshot_workspace_tenants: BTreeSet<String> = if has_tenants {
        sqlx::query_scalar(
            "SELECT tenant_id \
             FROM trellis_platform.tenants \
             WHERE kind = 'workspace' AND tenant_id != 'default' \
             ORDER BY tenant_id ASC",
        )
        .fetch_all(&mut *tx)
        .await
        .map_err(pg_err("list snapshot workspace tenants"))?
        .into_iter()
        .collect()
    } else {
        BTreeSet::new()
    };

    // Stream PostgreSQL's JSON directly. In particular, never aggregate a table
    // into one jsonb datum or convert its numeric fields through a Rust float.
    use std::io::Write as _;
    let write_error = |err| file_error("write", destination)(err);
    let mut file = tempfile::NamedTempFile::new_in(destination.parent().unwrap_or(Path::new(".")))
        .map_err(write_error)?;
    let mut out = std::io::BufWriter::with_capacity(CHUNK, &mut file);
    write!(out, r#"{{"format":{FORMAT},"tables":["#).map_err(write_error)?;
    for (index, (schema, table)) in table_rows.iter().enumerate() {
        if index != 0 {
            out.write_all(b",").map_err(write_error)?;
        }
        write!(
            out,
            r#"{{"schema":{},"table":{},"rows":["#,
            serde_json::json!(schema),
            serde_json::json!(table)
        )
        .map_err(write_error)?;
        let sql = format!(r#"SELECT row_to_json(t)::text FROM "{schema}"."{table}" t"#);
        let mut rows = sqlx::query_scalar::<_, String>(sqlx::AssertSqlSafe(sql)).fetch(&mut *tx);
        let mut first = true;
        while let Some(row) = rows.next().await {
            let row = row.map_err(pg_err("dump table rows"))?;
            if !first {
                out.write_all(b",").map_err(write_error)?;
            }
            first = false;
            out.write_all(row.as_bytes()).map_err(write_error)?;
        }
        out.write_all(b"]}").map_err(write_error)?;
    }

    let identity_cols: Vec<(String, String, String)> = sqlx::query_as(
        "SELECT table_schema, table_name, column_name \
         FROM information_schema.columns \
         WHERE table_schema = ANY($1) AND is_identity = 'YES' \
         ORDER BY table_schema, table_name, ordinal_position",
    )
    .bind(&schemas_slice)
    .fetch_all(&mut *tx)
    .await
    .map_err(pg_err("list identity columns"))?;

    let mut sequences = Vec::new();
    for (schema, table, col) in identity_cols {
        let qualified = format!("\"{schema}\".\"{table}\"");
        let seq: Option<String> = sqlx::query_scalar("SELECT pg_get_serial_sequence($1, $2)")
            .bind(&qualified)
            .bind(&col)
            .fetch_one(&mut *tx)
            .await
            .map_err(pg_err("resolve identity sequence"))?;
        if let Some(sequence) = seq {
            let sql = format!("SELECT last_value, is_called FROM {sequence}");
            let (last_value, is_called): (i64, bool) = sqlx::query_as(sqlx::AssertSqlSafe(sql))
                .fetch_one(&mut *tx)
                .await
                .map_err(pg_err("read identity sequence"))?;
            sequences.push(PostgresSequenceState {
                sequence,
                last_value,
                is_called,
            });
        }
    }

    tx.commit().await.map_err(pg_err("commit snapshot"))?;

    out.write_all(br#"],"sequences":"#).map_err(write_error)?;
    serde_json::to_writer(&mut out, &sequences)
        .map_err(|err| write_error(std::io::Error::other(err)))?;
    out.write_all(b"}").map_err(write_error)?;
    out.flush().map_err(write_error)?;
    drop(out);
    file.persist(destination)
        .map_err(|err| write_error(err.error))?;
    Ok(PostgresDumpResult {
        jetstream_identity,
        snapshot_workspace_tenants,
    })
}

/// Returns `true` when any Trellis-owned table across the 5 PostgreSQL schemas
/// already exists and contains at least one row.
async fn target_postgres_is_populated(pool: &sqlx::PgPool) -> Result<bool, BackupError> {
    let pg_err = |action: &'static str| {
        move |err: sqlx::Error| BackupError::Postgres(format!("{action}: {err}"))
    };
    let schemas_slice: Vec<String> = POSTGRES_SCHEMAS.iter().map(|s| (*s).to_owned()).collect();
    let table_rows: Vec<(String, String)> = sqlx::query_as(
        "SELECT schemaname, tablename \
         FROM pg_catalog.pg_tables \
         WHERE schemaname = ANY($1) AND tablename != '_sqlx_migrations' \
         ORDER BY schemaname, tablename",
    )
    .bind(&schemas_slice)
    .fetch_all(pool)
    .await
    .map_err(pg_err("inspect target tables"))?;

    for (schema, table) in table_rows {
        let sql = format!("SELECT EXISTS (SELECT 1 FROM \"{schema}\".\"{table}\" LIMIT 1)");
        let has_rows: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
            .fetch_one(pool)
            .await
            .map_err(pg_err("check target table rows"))?;
        if has_rows {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Rewrites `[storage] url` in a restored `config.toml` atomically.
fn rewrite_storage_url_in_config(
    config_path: &Path,
    database_url: &str,
    mode: Option<u32>,
) -> Result<(), BackupError> {
    use std::io::Write as _;

    let raw = fs::read_to_string(config_path).map_err(file_error("read", config_path))?;
    let mut doc: toml::Table = toml::from_str(&raw).map_err(|err| {
        BackupError::Damaged(format!(
            "archived config '{}' is not valid TOML: {err}",
            config_path.display()
        ))
    })?;
    let storage = doc
        .entry("storage")
        .or_insert_with(|| toml::Value::Table(toml::Table::new()));
    let Some(storage_table) = storage.as_table_mut() else {
        return Err(BackupError::Damaged(format!(
            "archived config '{}' has a non-table [storage] section",
            config_path.display()
        )));
    };
    storage_table.insert(
        "url".to_owned(),
        toml::Value::String(database_url.to_owned()),
    );
    let rendered = toml::to_string_pretty(&doc).map_err(|err| {
        BackupError::Damaged(format!(
            "cannot serialize updated config '{}': {err}",
            config_path.display()
        ))
    })?;

    let mut staged = config_path.as_os_str().to_owned();
    staged.push(".restoring");
    let staged = PathBuf::from(staged);
    let _ = fs::remove_file(&staged);
    {
        let mut options = fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt as _;
            options.mode(0o600);
        }
        let mut output = options
            .open(&staged)
            .map_err(file_error("write", &staged))?;
        output
            .write_all(rendered.as_bytes())
            .map_err(file_error("write", &staged))?;
        output.sync_all().map_err(file_error("write", &staged))?;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        fs::set_permissions(&staged, fs::Permissions::from_mode(mode.unwrap_or(0o600)))
            .map_err(file_error("set permissions of", &staged))?;
    }
    #[cfg(not(unix))]
    let _ = mode;
    fs::rename(&staged, config_path).map_err(file_error("replace", config_path))
}

/// Parse the v1 envelope before touching the target. Tables in existing archives
/// are alphabetical, so we need random access even when the writer streams.
fn index_postgres_dump(file: &fs::File) -> Result<PostgresDumpIndex, Box<dyn std::error::Error>> {
    use struson::reader::{DuplicateNameDetection, JsonReader, JsonStreamReader, ReaderSettings};

    // has_next positions the reader at the first byte of a row or the closing
    // bracket. Split only there so even oversized rows travel intact.
    fn batch_offsets(reader: &mut impl JsonReader) -> Result<Vec<u64>, Box<dyn std::error::Error>> {
        const BATCH_BYTES: u64 = 1024 * 1024;
        let mut offsets = Vec::new();
        reader.begin_array()?;
        loop {
            let more = reader.has_next()?;
            let pos = reader
                .current_position(false)
                .data_pos
                .ok_or("missing dump byte position")?;
            if !more
                || offsets
                    .last()
                    .is_none_or(|start| pos - start >= BATCH_BYTES)
            {
                offsets.push(pos);
            }
            if !more {
                break;
            }
            reader.skip_value()?;
        }
        reader.end_array()?;
        Ok(offsets)
    }

    let mut reader = JsonStreamReader::new_custom(
        std::io::BufReader::with_capacity(CHUNK, file),
        ReaderSettings {
            track_path: false,
            restrict_number_values: false,
            duplicate_name_detection: DuplicateNameDetection::ReadNames,
            ..Default::default()
        },
    );
    let mut format = None;
    let mut tables = None;
    let mut sequences = None;
    reader.begin_object()?;
    while reader.has_next()? {
        match reader.next_name()? {
            "format" => format = Some(reader.next_number::<u32>()??),
            "sequences" => sequences = Some(reader.deserialize_next()?),
            "tables" => {
                let mut entries = BTreeMap::new();
                reader.begin_array()?;
                while reader.has_next()? {
                    reader.begin_object()?;
                    let (mut schema, mut table, mut rows) = (None, None, None);
                    while reader.has_next()? {
                        match reader.next_name()? {
                            "schema" => schema = Some(reader.next_string()?),
                            "table" => table = Some(reader.next_string()?),
                            "rows" => rows = Some(batch_offsets(&mut reader)?),
                            _ => reader.skip_value()?,
                        }
                    }
                    reader.end_object()?;
                    let schema = schema.ok_or("missing schema")?;
                    if !POSTGRES_SCHEMAS.contains(&schema.as_str()) {
                        return Err(format!("unexpected schema '{schema}'").into());
                    }
                    let key = (schema, table.ok_or("missing table")?);
                    if entries.insert(key, rows.ok_or("missing rows")?).is_some() {
                        return Err("duplicate table in postgres dump".into());
                    }
                }
                reader.end_array()?;
                tables = Some(entries);
            }
            _ => reader.skip_value()?,
        }
    }
    reader.end_object()?;
    reader.consume_trailing_whitespace()?;
    let format = format.ok_or("missing postgres dump format")?;
    if format != FORMAT {
        return Err(format!("unsupported postgres dump format {format}").into());
    }
    Ok(PostgresDumpIndex {
        tables: tables.ok_or("missing tables")?,
        sequences: sequences.ok_or("missing sequences")?,
    })
}

/// Restores a pure-Rust logical PostgreSQL dump across all 5 Trellis schemas
/// in FK topological order.
async fn restore_postgres_schemas(pool: &sqlx::PgPool, source: &Path) -> Result<(), BackupError> {
    let pg_err = |action: &'static str| {
        move |err: sqlx::Error| BackupError::Postgres(format!("{action}: {err}"))
    };
    use std::io::{Seek as _, SeekFrom};
    let file = fs::File::open(source).map_err(file_error("open", source))?;
    let (mut file, dump) = tokio::task::spawn_blocking(move || {
        index_postgres_dump(&file)
            .map(|dump| (file, dump))
            .map_err(|err| BackupError::Damaged(format!("invalid postgres dump: {err}")))
    })
    .await
    .map_err(|err| BackupError::Postgres(format!("index dump: {err}")))??;

    crate::storage::migrate_all(pool)
        .await
        .map_err(|err| BackupError::Postgres(format!("migrate target schemas: {err}")))?;

    let schemas_slice: Vec<String> = POSTGRES_SCHEMAS.iter().map(|s| (*s).to_owned()).collect();
    // Query all FK edges within our 5 schemas so parent tables are always inserted before children.
    let fk_edges: Vec<(String, String, String, String)> = sqlx::query_as(
        "SELECT child_ns.nspname, child.relname, parent_ns.nspname, parent.relname \
         FROM pg_catalog.pg_constraint con \
         JOIN pg_catalog.pg_class child ON child.oid = con.conrelid \
         JOIN pg_catalog.pg_namespace child_ns ON child_ns.oid = child.relnamespace \
         JOIN pg_catalog.pg_class parent ON parent.oid = con.confrelid \
         JOIN pg_catalog.pg_namespace parent_ns ON parent_ns.oid = parent.relnamespace \
         WHERE con.contype = 'f' \
           AND child_ns.nspname = ANY($1) \
           AND parent_ns.nspname = ANY($1)",
    )
    .bind(&schemas_slice)
    .fetch_all(pool)
    .await
    .map_err(pg_err("query foreign keys"))?;

    let mut table_map = dump.tables;
    // Backups before Events 0004 have only self-contained rows. Restoring
    // one over a newer database must also clear the prior source dictionary.
    if table_map.contains_key(&("trellis_events".into(), "events".into())) {
        table_map
            .entry(("trellis_events".into(), "event_sources".into()))
            .or_default();
    }
    // V1 schedules had no outbox. Restoring over a newer installation must
    // also discard its unsent slots, or they will fire after the restore.
    if table_map.contains_key(&("trellis_jobs".into(), "jobs_schedules".into())) {
        table_map
            .entry(("trellis_jobs".into(), "pending_schedule_publishes".into()))
            .or_default();
    }
    // Kahn's topological sort over `(schema, table)` nodes.
    let mut in_degree: BTreeMap<_, _> = table_map.keys().map(|k| (k.clone(), 0usize)).collect();
    let mut dependents: BTreeMap<_, BTreeSet<_>> = BTreeMap::new();
    for (cs, ct, ps, pt) in fk_edges {
        let child = (cs, ct);
        let parent = (ps, pt);
        if child == parent || !table_map.contains_key(&child) || !table_map.contains_key(&parent) {
            continue;
        }
        if dependents.entry(parent).or_default().insert(child.clone()) {
            if let Some(deg) = in_degree.get_mut(&child) {
                *deg += 1;
            }
        }
    }
    let mut ready: BTreeSet<(String, String)> = in_degree
        .iter()
        .filter_map(|(k, &deg)| (deg == 0).then_some(k.clone()))
        .collect();
    let mut ordered = Vec::with_capacity(table_map.len());
    while let Some(node) = ready.pop_first() {
        ordered.push(node.clone());
        if let Some(children) = dependents.get(&node) {
            for child in children {
                if let Some(deg) = in_degree.get_mut(child) {
                    *deg = deg.saturating_sub(1);
                    if *deg == 0 {
                        ready.insert(child.clone());
                    }
                }
            }
        }
    }
    // Append any cyclic nodes (none expected, but keeps restore total).
    ordered.extend(
        in_degree
            .into_iter()
            .filter_map(|(key, deg)| (deg > 0).then_some(key)),
    );

    let mut tx = pool.begin().await.map_err(pg_err("begin restore tx"))?;
    sqlx::query("SET CONSTRAINTS ALL DEFERRED")
        .execute(&mut *tx)
        .await
        .map_err(pg_err("defer constraints"))?;

    if !ordered.is_empty() {
        let truncate_list: Vec<String> = ordered
            .iter()
            .map(|(s, t)| format!("\"{s}\".\"{t}\""))
            .collect();
        let truncate_sql = format!(
            "TRUNCATE TABLE {} RESTART IDENTITY CASCADE",
            truncate_list.join(", ")
        );
        sqlx::query(sqlx::AssertSqlSafe(truncate_sql))
            .execute(&mut *tx)
            .await
            .map_err(pg_err("truncate target tables"))?;
    }

    let mut batch = String::new();
    for key @ (schema, table) in &ordered {
        let offsets = &table_map[key];
        if offsets.len() < 2 {
            continue;
        }
        let cols: Vec<String> = sqlx::query_scalar(
            "SELECT column_name \
             FROM information_schema.columns \
             WHERE table_schema = $1 AND table_name = $2 AND is_generated = 'NEVER' \
             ORDER BY ordinal_position",
        )
        .bind(schema)
        .bind(table)
        .fetch_all(&mut *tx)
        .await
        .map_err(pg_err("list table columns"))?;
        if cols.is_empty() {
            continue;
        }
        let quoted_cols = cols
            .iter()
            .map(|c| format!("\"{c}\""))
            .collect::<Vec<_>>()
            .join(", ");
        // Restore loads into a migrated database. Apply the same ownership
        // repair as Platform V2 before the composite foreign keys are checked.
        let from_deployment = schema == "trellis_platform"
            && matches!(
                table.as_str(),
                "instances" | "webhook_endpoints" | "webhook_urls"
            );
        let values = cols
            .iter()
            .map(|column| {
                if from_deployment && column == "tenant_id" {
                    "(SELECT d.tenant_id FROM trellis_platform.deployments d \
                  WHERE d.deployment_id = src.deployment_id)"
                        .to_owned()
                } else if schema == "trellis_platform"
                    && table == "installation"
                    && column == "skip_account_confirmation"
                {
                    // jsonb_populate_recordset supplies NULL for fields absent
                    // from older backups, which always required confirmation.
                    "COALESCE(src.skip_account_confirmation, FALSE)".to_owned()
                } else {
                    format!("src.\"{column}\"")
                }
            })
            .collect::<Vec<_>>()
            .join(", ");
        let insert_sql = format!(
            "INSERT INTO \"{schema}\".\"{table}\" ({quoted_cols}) OVERRIDING SYSTEM VALUE \
             SELECT {values} FROM jsonb_populate_recordset(\
                 NULL::\"{schema}\".\"{table}\", $1::text::jsonb) AS src"
        );
        file.seek(SeekFrom::Start(offsets[0]))
            .map_err(file_error("seek", source))?;
        for pair in offsets.windows(2) {
            batch.clear();
            batch.push('[');
            let len = pair[1] - pair[0];
            let read = (&mut file)
                .take(len)
                .read_to_string(&mut batch)
                .map_err(file_error("read", source))?;
            if read as u64 != len {
                return Err(BackupError::Damaged("truncated postgres dump".into()));
            }
            // The separator precedes the next row, outside this batch.
            batch.truncate(batch.trim_end().len());
            if batch.ends_with(',') {
                batch.pop();
            }
            batch.push(']');
            sqlx::query(sqlx::AssertSqlSafe(insert_sql.as_str()))
                .bind(batch.as_str())
                .execute(&mut *tx)
                .await
                .map_err(pg_err("insert table rows"))?;
        }
    }

    for seq in &dump.sequences {
        sqlx::query("SELECT setval($1::regclass, $2, $3)")
            .bind(&seq.sequence)
            .bind(seq.last_value)
            .bind(seq.is_called)
            .execute(&mut *tx)
            .await
            .map_err(pg_err("restore identity sequence"))?;
    }

    tx.commit().await.map_err(pg_err("commit restore"))?;
    Ok(())
}

/// Reads workspace tenant NATS accounts (and default quotas) from PostgreSQL.
async fn load_tenant_accounts_from_postgres(
    config: &RuntimeConfig,
    pool: &sqlx::PgPool,
) -> Result<
    (
        trellis_bootstrap::TenantNatsQuotas,
        Vec<crate::platform::auth::tenants::LoadedTenantNats>,
    ),
    BackupError,
> {
    let Ok(keys) = crate::platform::callout_keys(config) else {
        return Ok((Default::default(), Vec::new()));
    };
    let mut effective = config.clone();
    if let Some(instance) = effective.secrets.instance_id.clone() {
        effective
            .auth
            .get_or_insert_with(Default::default)
            .instance_id
            .get_or_insert(instance);
    }
    let auth = std::sync::Arc::new(
        crate::platform::auth::PostgresAuthorizationStore::open(
            pool.clone(),
            &effective,
            keys.target_account(),
        )
        .await
        .map_err(|err| {
            BackupError::Refused(format!("opening platform store for tenants: {err}"))
        })?,
    );
    let storage = crate::platform::auth::OAuthStorage::open_from_config(auth.clone(), &effective)
        .await
        .map_err(|err| BackupError::Refused(format!("opening OAuth storage for tenants: {err}")))?;
    let quotas = crate::platform::auth::tenants::default_tenant_quotas(&auth)
        .await
        .map_err(|err| BackupError::Refused(format!("reading default tenant quotas: {err}")))?;
    let accounts = crate::platform::auth::tenants::list_workspace_tenant_accounts(&storage)
        .await
        .map_err(|err| BackupError::Refused(format!("reading tenant accounts: {err}")))?;
    Ok((quotas, accounts))
}

/// The regular files directly in `folder`, by name; none when it is missing.
fn files_in(folder: &Path) -> Result<Vec<String>, BackupError> {
    let entries = match fs::read_dir(folder) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(file_error("read folder", folder)(error)),
    };
    let mut names = Vec::new();
    for entry in entries {
        let entry = entry.map_err(file_error("read folder", folder))?;
        let kind = entry
            .file_type()
            .map_err(file_error("read folder", folder))?;
        if kind.is_file() {
            names.push(entry.file_name().to_string_lossy().into_owned());
        }
    }
    names.sort();
    Ok(names)
}

/// Connects to the installation's NATS as Trellis's own user.
pub(crate) async fn connect(config: &RuntimeConfig) -> Result<async_nats::Client, BackupError> {
    let nats = config.resolve_nats_runtime()?;
    connect_with_creds(config, &nats.trellis_creds).await
}

async fn connect_with_creds(
    config: &RuntimeConfig,
    creds: &str,
) -> Result<async_nats::Client, BackupError> {
    let nats = config.resolve_nats_runtime()?;
    let options = crate::supervisor::nats_connect_options(&nats, creds)
        .map_err(|error| BackupError::Nats(error.to_string()))?
        .name("trellis-backup")
        .connection_timeout(Duration::from_secs(10));
    options.connect(nats.server_urls()).await.map_err(|error| {
        BackupError::Nats(format!(
            "cannot reach NATS at {}: {error}. A --dev installation's NATS runs only \
            while trellis-server does, so back one up while it runs",
            nats.servers
        ))
    })
}

/// Sends one JetStream API request and returns its JSON answer, refusing an
/// error answer.
async fn jetstream_api(
    client: &async_nats::Client,
    subject: String,
    body: Bytes,
    timeout: Duration,
) -> Result<serde_json::Value, String> {
    let reply = client
        .send_request(
            subject,
            async_nats::Request::new()
                .payload(body)
                .timeout(Some(timeout)),
        )
        .await
        .map_err(|error| error.to_string())?;
    if reply.payload.is_empty() {
        return Ok(serde_json::Value::Null);
    }
    let answer: serde_json::Value =
        serde_json::from_slice(&reply.payload).map_err(|error| error.to_string())?;
    if let Some(error) = answer.get("error") {
        return Err(error["description"]
            .as_str()
            .unwrap_or("JetStream refused the request")
            .to_owned());
    }
    Ok(answer)
}

/// Streams a consistent snapshot of `stream`, with its consumers, into `file`.
/// Returns the stream's configuration and state.
async fn snapshot_stream(
    client: &async_nats::Client,
    stream: &str,
    file: &Path,
) -> Result<(serde_json::Value, serde_json::Value), BackupError> {
    let mut options = fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        options.mode(0o600);
    }
    let mut output = options.open(file).map_err(file_error("write", file))?;
    let answer = snapshot_stream_into(client, stream, true, &mut output)
        .await
        .map_err(|error| error.at("write", file))?;
    output.sync_all().map_err(file_error("write", file))?;
    Ok(answer)
}

/// Why a stream could not be copied out of or into the broker.
#[derive(Debug)]
pub(crate) enum SnapshotError {
    /// NATS could not be reached or refused the snapshot or restore.
    Nats(BackupError),
    /// The snapshot's bytes could not be written or read.
    Io(std::io::Error),
}

impl SnapshotError {
    fn at(self, action: &'static str, path: &Path) -> BackupError {
        match self {
            Self::Nats(error) => error,
            Self::Io(source) => BackupError::File {
                action,
                path: path.to_path_buf(),
                source,
            },
        }
    }
}

impl std::fmt::Display for SnapshotError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Nats(error) => error.fmt(f),
            Self::Io(error) => error.fmt(f),
        }
    }
}

/// Streams a consistent snapshot of `stream` into `output`, with its durable
/// consumers when `consumers` is set. Returns the stream's configuration and
/// state, which [`restore_stream_from`] needs to load it again.
async fn snapshot_stream_into(
    client: &async_nats::Client,
    stream: &str,
    consumers: bool,
    output: &mut impl std::io::Write,
) -> Result<(serde_json::Value, serde_json::Value), SnapshotError> {
    let failed = || {
        let what = format!("snapshot of stream {stream}");
        move |error: String| SnapshotError::Nats(nats_error(what)(error))
    };
    let inbox = client.new_inbox();
    let mut chunks = client
        .subscribe(inbox.clone())
        .await
        .map_err(|error| failed()(error.to_string()))?;
    let request = serde_json::json!({
        "deliver_subject": inbox,
        "no_consumers": !consumers,
        "chunk_size": CHUNK,
    });
    let answer = jetstream_api(
        client,
        format!("$JS.API.STREAM.SNAPSHOT.{stream}"),
        request.to_string().into(),
        NATS_TIMEOUT,
    )
    .await
    .map_err(failed())?;
    loop {
        let chunk = tokio::time::timeout(NATS_TIMEOUT, chunks.next())
            .await
            .map_err(|_| failed()("the server stopped sending it".to_owned()))?
            .ok_or_else(|| failed()("the subscription ended".to_owned()))?;
        // The last message is empty; its status says whether all went well.
        if chunk.payload.is_empty() {
            if let Some(status) = chunk.status.filter(|status| !status.is_success()) {
                return Err(failed()(format!(
                    "{} {}",
                    status.as_u16(),
                    chunk.description.unwrap_or_default()
                )));
            }
            break;
        }
        output
            .write_all(&chunk.payload)
            .map_err(SnapshotError::Io)?;
        if let Some(reply) = chunk.reply {
            client
                .publish(reply, Bytes::new())
                .await
                .map_err(|error| failed()(error.to_string()))?;
        }
    }
    Ok((answer["config"].clone(), answer["state"].clone()))
}

/// Loads a snapshot `file` into the broker as `stream`.
async fn restore_stream(
    client: &async_nats::Client,
    stream: &str,
    config: &serde_json::Value,
    state: &serde_json::Value,
    file: &Path,
) -> Result<(), BackupError> {
    let mut input = fs::File::open(file).map_err(file_error("read", file))?;
    restore_stream_from(client, stream, config, state, &mut input)
        .await
        .map_err(|error| error.at("read", file))
}

/// Loads a snapshot read from `input`, taken by [`snapshot_stream_into`],
/// into the broker as `stream`, which must not exist yet.
async fn restore_stream_from(
    client: &async_nats::Client,
    stream: &str,
    config: &serde_json::Value,
    state: &serde_json::Value,
    input: &mut impl std::io::Read,
) -> Result<(), SnapshotError> {
    let failed = || {
        let what = format!("restoring stream {stream}");
        move |error: String| SnapshotError::Nats(nats_error(what)(error))
    };
    let request = serde_json::json!({ "config": config, "state": state });
    let answer = jetstream_api(
        client,
        format!("$JS.API.STREAM.RESTORE.{stream}"),
        request.to_string().into(),
        NATS_TIMEOUT,
    )
    .await
    .map_err(failed())?;
    let deliver = answer["deliver_subject"]
        .as_str()
        .ok_or_else(|| failed()("the server named nowhere to send it".to_owned()))?
        .to_owned();
    let mut buffer = vec![0; CHUNK];
    loop {
        let read = input.read(&mut buffer).map_err(SnapshotError::Io)?;
        if read == 0 {
            break;
        }
        jetstream_api(
            client,
            deliver.clone(),
            Bytes::copy_from_slice(&buffer[..read]),
            NATS_TIMEOUT,
        )
        .await
        .map_err(failed())?;
    }
    // An empty message ends the transfer; the answer comes once it is loaded.
    jetstream_api(client, deliver, Bytes::new(), NATS_TIMEOUT * 5)
        .await
        .map_err(failed())?;
    Ok(())
}

/// Confirms that `jetstream` is this installation's, and its platform
/// database's when `identity` (the database's JetStream identity) is given,
/// as a start confirms it, before a command reads or writes data there.
/// `otherwise` says what going on with another broker would do.
///
/// # Errors
///
/// Returns [`BackupError::Refused`] when the broker has no record of its
/// installation, belongs to another one, or holds another platform
/// database's JetStream.
pub(crate) async fn confirm_broker(
    config: &RuntimeConfig,
    jetstream: &async_nats::jetstream::Context,
    identity: Option<&str>,
    otherwise: &str,
) -> Result<(), BackupError> {
    let installation = instance_id(config);
    let servers = config.resolve_nats_runtime()?.servers;
    let (_, bound, store) = crate::platform::read_broker_identity(jetstream)
        .await
        .map_err(|error| {
            BackupError::Refused(format!(
                "cannot confirm that NATS at {servers} holds this installation's JetStream: \
                {error}"
            ))
        })?;
    let unconfirmed = |reason: String| {
        BackupError::Refused(format!(
            "NATS at {servers} {reason}, so {otherwise}; check [nats] servers and the \
            Trellis NATS user"
        ))
    };
    match (&bound, &installation) {
        (None, _) => {
            return Err(unconfirmed(
                "has no record of the installation it belongs to; a broker gets one on \
                the platform's first start"
                    .into(),
            ))
        }
        (Some(bound), None) => {
            return Err(unconfirmed(format!(
                "belongs to installation {bound}, and this configuration names no \
                installation ID"
            )))
        }
        (Some(bound), Some(installation)) if bound != installation => {
            return Err(unconfirmed(format!(
                "belongs to installation {bound}, not this installation {installation}"
            )))
        }
        _ => {}
    }
    if let Some(identity) = identity {
        if store.as_deref() != Some(identity) {
            return Err(unconfirmed(
                "holds a JetStream bound to a different platform database than this one".into(),
            ));
        }
    }
    Ok(())
}

/// Saves a recovery point of the installation that `config` was loaded from
/// at `config_file`, with its data in `data_dir`, into the new or empty folder
/// `destination`. The server may be running. NATS must be reachable.
///
/// # Errors
///
/// Returns [`BackupError`] when `destination` is not empty, a file or
/// database can't be copied, or NATS can't be reached or snapshot a stream.
pub async fn backup(
    config: &RuntimeConfig,
    config_file: &Path,
    data_dir: &Path,
    destination: &Path,
) -> Result<Manifest, BackupError> {
    let created_at = now();
    if fs::read_dir(destination).is_ok_and(|mut entries| entries.next().is_some()) {
        return Err(BackupError::Refused(format!(
            "{} is not empty; back up into a new folder",
            destination.display()
        )));
    }
    private_directory(destination)?;
    let config_dir = config_file.parent().unwrap_or(Path::new("/"));
    let mut entries = Vec::new();
    let mut add = |kind: EntryKind, path: PathBuf, from: Option<&Path>| {
        let target = destination.join(&path);
        if let Some(from) = from {
            if let Some(parent) = target.parent() {
                private_directory(parent)?;
            }
            place(from, &target, Some(0o600))?;
        }
        let (sha256, bytes) = digest(&target)?;
        entries.push(Entry {
            path,
            sha256,
            bytes,
            mode: match from {
                Some(from) => mode_of(from)?,
                None => Some(0o600),
            },
            kind,
        });
        Ok::<_, BackupError>(())
    };

    // The files the installation is made of: its folder's own, and those
    // its configuration names.
    add(
        EntryKind::Config,
        "installation/config.toml".into(),
        Some(config_file),
    )?;
    let mut named = BTreeSet::new();
    for file in [SECRETS_FILE, "nats.conf"] {
        let path = config_dir.join(file);
        if path.is_file() {
            named.insert(path);
        }
    }
    if let Some(nats) = &config.nats {
        named.extend(
            [
                &nats.system_credentials,
                &nats.operator_signing_key,
                &nats.ca_certificate,
            ]
            .into_iter()
            .flatten()
            .cloned(),
        );
    }
    if let Some(ListenerTransport::Tls {
        certificate_chain,
        private_key,
    }) = config
        .http
        .as_ref()
        .and_then(|http| http.transport.as_ref())
    {
        named.insert(certificate_chain.clone());
        named.insert(private_key.clone());
    }
    if let Some(ca) = config
        .tls
        .as_ref()
        .and_then(|tls| tls.generated_ca_certificate.clone())
    {
        named.insert(ca);
    }
    for (index, path) in named.iter().enumerate() {
        if !path.is_file() {
            return Err(BackupError::Refused(format!(
                "the configuration names {}, which is not a file",
                path.display()
            )));
        }
        match path.strip_prefix(config_dir) {
            Ok(relative) => add(
                EntryKind::Installation {
                    relative: relative.to_path_buf(),
                },
                Path::new("installation").join(relative),
                Some(path),
            )?,
            Err(_) => add(
                EntryKind::External {
                    original: path.clone(),
                },
                Path::new("external").join(format!(
                    "{index}-{}",
                    path.file_name().unwrap_or_default().to_string_lossy()
                )),
                Some(path),
            )?,
        }
    }

    // Logical PostgreSQL dump across all 5 Trellis schemas inside one REPEATABLE READ snapshot.
    private_directory(&destination.join("databases"))?;
    let pool = crate::storage::connect(config)
        .await
        .map_err(|err| BackupError::Postgres(err.to_string()))?;
    let pg_relative = PathBuf::from("databases/postgres.json");
    let pg_dump = dump_postgres_schemas(&pool, &destination.join(&pg_relative)).await?;
    let jetstream_identity = pg_dump.jetstream_identity;
    add(
        EntryKind::Database {
            subsystem: "postgres".to_owned(),
            tenant_id: None,
        },
        pg_relative,
        None,
    )?;
    let tls = data_dir.join("tls");
    for name in files_in(&tls)? {
        add(
            EntryKind::GeneratedTls { name: name.clone() },
            Path::new("tls").join(&name),
            Some(&tls.join(&name)),
        )?;
    }

    // The streams last, so they hold everything the database refers to.
    let client = connect(config).await?;
    let nats_server = Some(client.server_info().version);
    let leases = format!("KV_{}", config.resolve_leases()?.bucket);
    let jetstream = async_nats::jetstream::new(client.clone());
    confirm_broker(
        config,
        &jetstream,
        jetstream_identity.as_deref(),
        "the backup would pair data of different installations",
    )
    .await?;
    let mut names = Vec::new();
    let mut listing = jetstream.stream_names();
    while let Some(name) = listing.next().await {
        names.push(name.map_err(|error| nats_error("listing streams")(error.to_string()))?);
    }
    names.sort();
    private_directory(&destination.join("jetstream"))?;
    for name in names.into_iter().filter(|name| *name != leases) {
        let relative = PathBuf::from(format!("jetstream/{name}.tar.s2"));
        let (config, state) = snapshot_stream(&client, &name, &destination.join(&relative)).await?;
        add(
            EntryKind::Stream {
                name,
                config,
                state,
                tenant_id: None,
            },
            relative,
            None,
        )?;
    }
    let _ = client.drain().await;

    // Snapshot JetStream streams only for workspace tenants present in the
    // PostgreSQL snapshot so a tenant created mid-backup can never appear in
    // the archive without its database rows.
    let (_, mut tenant_accounts) = load_tenant_accounts_from_postgres(config, &pool).await?;
    tenant_accounts.retain(|account| {
        pg_dump
            .snapshot_workspace_tenants
            .contains(&account.tenant_id)
    });
    for account in tenant_accounts {
        let tenant_client = connect_with_creds(config, &account.user_creds)
            .await
            .map_err(|err| {
                BackupError::Refused(format!(
                    "connecting to tenant '{}' NATS account for backup: {err}",
                    account.tenant_id
                ))
            })?;
        let tenant_js = async_nats::jetstream::new(tenant_client.clone());
        let mut tenant_streams = Vec::new();
        let mut listing = tenant_js.stream_names();
        while let Some(name) = listing.next().await {
            let name = name.map_err(|err| {
                BackupError::Refused(format!(
                    "listing JetStream streams for tenant '{}': {err}",
                    account.tenant_id
                ))
            })?;
            if name != leases {
                tenant_streams.push(name);
            }
        }
        tenant_streams.sort();
        for name in tenant_streams {
            let relative = PathBuf::from(format!(
                "jetstream/tenants/{}/{name}.tar.s2",
                account.tenant_id
            ));
            if let Some(parent) = destination.join(&relative).parent() {
                private_directory(parent)?;
            }
            let (stream_cfg, state) =
                snapshot_stream(&tenant_client, &name, &destination.join(&relative)).await?;
            add(
                EntryKind::Stream {
                    name,
                    config: stream_cfg,
                    state,
                    tenant_id: Some(account.tenant_id.clone()),
                },
                relative,
                None,
            )?;
        }
        let _ = tenant_client.drain().await;
    }

    let manifest = Manifest {
        format: FORMAT,
        trellis_version: env!("CARGO_PKG_VERSION").to_owned(),
        created_at,
        completed_at: now(),
        instance_id: instance_id(config),
        jetstream_identity,
        nats_server,
        entries,
    };
    let path = destination.join(MANIFEST_FILE);
    trellis_bootstrap::write_private_file(
        &path,
        serde_json::to_vec_pretty(&manifest).unwrap_or_default(),
    )
    .map_err(|error| file_error("write", &path)(std::io::Error::other(error.to_string())))?;
    Ok(manifest)
}

/// Reads a backup's manifest and checks every file it names against it.
///
/// # Errors
///
/// Returns [`BackupError::Damaged`] when the manifest is missing, of another
/// format, or a file is missing or differs from its checksum.
pub fn verify(source: &Path) -> Result<Manifest, BackupError> {
    let path = source.join(MANIFEST_FILE);
    let contents = fs::read(&path).map_err(|error| {
        BackupError::Damaged(format!(
            "{} cannot be read ({error}); a backup that never finished has none",
            path.display()
        ))
    })?;
    let manifest: Manifest = serde_json::from_slice(&contents)
        .map_err(|error| BackupError::Damaged(format!("{}: {error}", path.display())))?;
    if manifest.format != FORMAT {
        return Err(BackupError::Damaged(format!(
            "format {} is not the format {FORMAT} this trellis-server reads",
            manifest.format
        )));
    }
    for entry in &manifest.entries {
        if entry.path.is_absolute()
            || entry
                .path
                .components()
                .any(|part| !matches!(part, std::path::Component::Normal(_)))
        {
            return Err(BackupError::Damaged(format!(
                "{} is outside the backup",
                entry.path.display()
            )));
        }
        let file = source.join(&entry.path);
        let (sha256, bytes) = digest(&file).map_err(|error| {
            BackupError::Damaged(format!("{} is missing: {error}", entry.path.display()))
        })?;
        if sha256 != entry.sha256 || bytes != entry.bytes {
            return Err(BackupError::Damaged(format!(
                "{} does not match its checksum",
                entry.path.display()
            )));
        }
    }
    Ok(manifest)
}

/// Puts the backup in `source` into the installation whose config file is
/// `config_file`, with data in the folders `defaults` gives unless the
/// restored configuration's `[paths]` says otherwise, and stages its streams
/// for the next start. The server must be stopped.
///
/// Honors `TRELLIS_STORAGE_URL` when set; use [`restore_with_database_url`] to
/// pass an explicit target PostgreSQL URL programmatically.
///
/// A folder that already holds another installation, by the ID its start
/// would use (`[auth] instance_id`, else the one in `secrets.toml`), or an
/// installation whose configuration can't be read, is refused unless `force`,
/// and so is a file the configuration names outside the folder that exists
/// with other contents, or a target PostgreSQL database that already holds
/// Trellis data when restoring into a fresh folder (or a different database).
///
/// # Errors
///
/// Returns [`BackupError`] when the backup is damaged, the restore is refused,
/// or a file can't be written.
pub async fn restore(
    source: &Path,
    config_file: &Path,
    defaults: RuntimePathDefaults,
    force: bool,
) -> Result<Manifest, BackupError> {
    restore_with_database_url(source, config_file, defaults, force, None).await
}

/// Like [`restore`], with an optional `target_database_url` that overrides the
/// archived configuration's `[storage] url` (and takes precedence over
/// `TRELLIS_STORAGE_URL`).
///
/// # Errors
///
/// Returns [`BackupError`] when the backup is damaged, the restore is refused,
/// PostgreSQL cannot be reached or restored, or a file can't be written.
pub async fn restore_with_database_url(
    source: &Path,
    config_file: &Path,
    defaults: RuntimePathDefaults,
    force: bool,
    target_database_url: Option<&str>,
) -> Result<Manifest, BackupError> {
    let manifest = verify(source)?;
    let migrate = restorable(&manifest.trellis_version, env!("CARGO_PKG_VERSION"))?;
    let config_dir = config_file.parent().unwrap_or(Path::new("/"));
    let existing_config_present = config_file.exists();
    let mut existing_storage_url: Option<String> = None;
    if !force {
        // The installation already there is the one a start of it would be:
        // its ID is the configured one, or else the one in `secrets.toml`.
        let unreadable = |error: ConfigError| {
            BackupError::Refused(format!(
                "{} holds an installation whose ID can't be read ({error}); restore into a \
                fresh folder, or pass --force to replace it",
                config_dir.display()
            ))
        };
        let present = if existing_config_present {
            let (present, _) =
                RuntimeConfig::load_from_path_with_defaults(config_file, defaults.clone())
                    .map_err(unreadable)?;
            existing_storage_url = present
                .storage
                .as_ref()
                .map(|storage| storage.url.trim().to_owned());
            instance_id(&present)
        } else {
            Secrets::load(&config_dir.join(SECRETS_FILE))
                .map_err(unreadable)?
                .instance_id
        };
        if let Some(present) =
            present.filter(|present| Some(present) != manifest.instance_id.as_ref())
        {
            return Err(BackupError::Refused(format!(
                "{} holds installation {present}, not {} from the backup; restore into a \
                fresh folder, or pass --force to replace it",
                config_dir.display(),
                manifest.instance_id.as_deref().unwrap_or("without an ID")
            )));
        }
        for entry in &manifest.entries {
            if let EntryKind::External { original } = &entry.kind {
                if original.exists()
                    && digest(original).map(|(sha256, _)| sha256).ok().as_ref()
                        != Some(&entry.sha256)
                {
                    return Err(BackupError::Refused(format!(
                        "{} exists with other contents; pass --force to replace it",
                        original.display()
                    )));
                }
            }
        }
    }

    // Resolve and validate the target PostgreSQL database BEFORE writing any
    // files into `config_dir` or truncating any database.
    let explicit_db_url = target_database_url
        .map(str::trim)
        .filter(|url| !url.is_empty())
        .map(str::to_owned)
        .or_else(|| {
            std::env::var("TRELLIS_STORAGE_URL")
                .ok()
                .map(|url| url.trim().to_owned())
                .filter(|url| !url.is_empty())
        });
    let config_entry = manifest
        .entries
        .iter()
        .find(|entry| matches!(entry.kind, EntryKind::Config))
        .ok_or_else(|| BackupError::Damaged("the backup has no config.toml entry".into()))?;
    let archived_config_path = source.join(&config_entry.path);
    let archived_config_toml = fs::read_to_string(&archived_config_path).map_err(|source| {
        crate::config::ConfigError::Read {
            path: archived_config_path,
            source,
        }
    })?;
    let mut candidate_config = RuntimeConfig::from_toml_str(&archived_config_toml)?;
    if let Some(ref url) = explicit_db_url {
        match candidate_config.storage.as_mut() {
            Some(storage) => storage.url = url.clone(),
            None => {
                candidate_config.storage = Some(crate::config::StorageConfig {
                    url: url.clone(),
                    max_connections: None,
                    connect_timeout_ms: None,
                    statement_timeout_ms: None,
                    tls_mode: None,
                    ca_cert_file: None,
                    password_file: None,
                    managed: false,
                    private_network: false,
                });
            }
        }
    }
    let candidate_storage_url = candidate_config
        .storage
        .as_ref()
        .map(|storage| storage.url.trim().to_owned());
    let pool = crate::storage::connect(&candidate_config)
        .await
        .map_err(|err| BackupError::Postgres(err.to_string()))?;
    if !force {
        let same_installation_same_db = existing_config_present
            && existing_storage_url.is_some()
            && existing_storage_url == candidate_storage_url;
        if !same_installation_same_db && target_postgres_is_populated(&pool).await? {
            let target_display = candidate_config
                .redacted_storage_url()
                .unwrap_or_else(|| "<configured PostgreSQL database>".to_owned());
            return Err(BackupError::Refused(format!(
                "target PostgreSQL database ({target_display}) already contains Trellis data; \
                pass --database-url (or TRELLIS_STORAGE_URL) pointing to an empty database, \
                or pass --force to overwrite it"
            )));
        }
    }

    if !config_dir.exists() {
        private_directory(config_dir)?;
    }
    for entry in &manifest.entries {
        let target = match &entry.kind {
            EntryKind::Config => config_file.to_path_buf(),
            EntryKind::Installation { relative } => config_dir.join(relative),
            EntryKind::External { original } => original.clone(),
            _ => continue,
        };
        place(&source.join(&entry.path), &target, entry.mode)?;
    }
    if let Some(ref url) = explicit_db_url {
        rewrite_storage_url_in_config(config_file, url, config_entry.mode)?;
    }

    // The restored configuration says where its data folder is.
    let (_config, paths) = RuntimeConfig::load_from_path_with_defaults(config_file, defaults)?;
    for entry in &manifest.entries {
        let EntryKind::Database { subsystem, .. } = &entry.kind else {
            continue;
        };
        if subsystem != "postgres" {
            return Err(BackupError::Damaged(format!(
                "unsupported legacy database entry '{subsystem}' (PostgreSQL 17+ logical dump required)"
            )));
        }
        restore_postgres_schemas(&pool, &source.join(&entry.path)).await?;
    }
    for entry in &manifest.entries {
        if let EntryKind::GeneratedTls { name } = &entry.kind {
            place(
                &source.join(&entry.path),
                &paths.data.join("tls").join(name),
                entry.mode,
            )?;
        }
    }

    // The streams wait in the data folder for the next start. Streams still
    // staged there are of a restore whose start didn't finish, and may be in
    // NATS already (in the root account or a workspace tenant account); the
    // next start deletes them before loading these. A restaging that stopped
    // partway left its list without a manifest, so the list is read on its own
    // and replaced in one rename before anything else staged goes: no
    // interruption loses a name.
    let staged = paths.data.join(STAGED);
    let mut unfinished: BTreeSet<UnfinishedStream> = BTreeSet::new();
    if let Ok(contents) = fs::read(staged.join(MANIFEST_FILE)) {
        if let Ok(earlier) = serde_json::from_slice::<Manifest>(&contents) {
            unfinished.extend(manifest_all_streams(&earlier));
        }
    }
    if let Ok(contents) = fs::read(staged.join(UNFINISHED)) {
        if let Ok(entries) = serde_json::from_slice::<Vec<UnfinishedEntry>>(&contents) {
            unfinished.extend(entries.into_iter().map(UnfinishedStream::from));
        }
    }
    if !staged.exists() {
        private_directory(&staged)?;
    }
    if !unfinished.is_empty() {
        let partial = staged.join(format!("{UNFINISHED}.partial"));
        let serialized: Vec<UnfinishedEntry> =
            unfinished.iter().map(UnfinishedEntry::from).collect();
        trellis_bootstrap::write_private_file(
            &partial,
            serde_json::to_vec(&serialized).unwrap_or_default(),
        )
        .map_err(|error| file_error("write", &partial)(std::io::Error::other(error.to_string())))?;
        let path = staged.join(UNFINISHED);
        fs::rename(&partial, &path).map_err(file_error("replace", &path))?;
    }
    for entry in fs::read_dir(&staged).map_err(file_error("read", &staged))? {
        let entry = entry.map_err(file_error("read", &staged))?;
        let path = entry.path();
        if entry.file_name() == UNFINISHED {
            continue;
        }
        if path.is_dir() {
            fs::remove_dir_all(&path)
        } else {
            fs::remove_file(&path)
        }
        .map_err(file_error("remove", &path))?;
    }
    for entry in &manifest.entries {
        if matches!(entry.kind, EntryKind::Stream { .. }) {
            place(
                &source.join(&entry.path),
                &staged.join(&entry.path),
                Some(0o600),
            )?;
        }
    }
    let path = staged.join(MANIFEST_FILE);
    trellis_bootstrap::write_private_file(
        &path,
        serde_json::to_vec_pretty(&manifest).unwrap_or_default(),
    )
    .map_err(|error| file_error("write", &path)(std::io::Error::other(error.to_string())))?;
    if migrate {
        crate::storage::migrate_all(&pool).await.map_err(|error| {
            BackupError::Postgres(format!("migrating restored schemas: {error}"))
        })?;
    }
    Ok(manifest)
}

/// Whether a backup that release `taken` wrote restores into release
/// `running`, and whether its databases then need this release's forward
/// migrations. The same release restores as it is. Between stable releases
/// an earlier one's backup restores and is migrated, as a start would
/// migrate its databases. A release candidate's databases come from a
/// baseline that later candidates edit in place, so a release candidate
/// restores only its own backups, as it imports only its own installation
/// exports. A stable release's installation moves to a release candidate
/// after it with an installation export.
///
/// # Errors
///
/// Returns [`BackupError::Refused`] for any other pair of releases.
fn restorable(taken: &str, running: &str) -> Result<bool, BackupError> {
    let version = |text: &str| semver::Version::parse(text.split('+').next().unwrap_or(text));
    if taken == running {
        return Ok(false);
    }
    match (version(taken), version(running)) {
        (Ok(taken), Ok(running))
            if taken.pre.is_empty() && running.pre.is_empty() && taken < running =>
        {
            Ok(true)
        }
        (Ok(taken_version), Ok(running_version))
            if taken_version.pre.is_empty() && running_version.pre.is_empty() =>
        {
            Err(BackupError::Refused(format!(
                "this backup was taken by trellis-server {taken}, which is newer than this \
                trellis-server {running}; restore it with {taken} or later"
            )))
        }
        (Ok(taken_version), Ok(running_version))
            if taken_version.pre.is_empty() && taken_version < running_version =>
        {
            Err(BackupError::Refused(format!(
                "this backup was taken by trellis-server {taken}, and this is trellis-server \
                {running}; a release candidate restores only its own backups. Restore it with \
                trellis-server {taken}, then move the installation to {running} with \
                `trellis-server export` there and `trellis-server import` here"
            )))
        }
        _ => Err(BackupError::Refused(format!(
            "this backup was taken by trellis-server {taken}, and this is trellis-server \
            {running}; a release candidate restores only its own backups and imports only its \
            own exports. Restore it with trellis-server {taken}"
        ))),
    }
}

/// Loads the streams a restore left in `data_dir` into the installation's
/// NATS, and returns whether there were any. Run by the platform role's start,
/// after Trellis's NATS accounts are in place and before anything else uses
/// JetStream.
///
/// A stream loaded by an earlier start that stopped partway, and whose
/// snapshot it removed, is skipped. Any other interrupted restore is run
/// again: restoring once more stages every stream with the names of those the
/// unfinished one staged, and the start deletes those from NATS before
/// loading, provided NATS holds no other stream.
///
/// # Errors
///
/// Returns [`BackupError`] when the broker already holds one of the streams,
/// a snapshot is damaged, or NATS refuses one.
pub async fn apply_staged_restore(
    config: &RuntimeConfig,
    data_dir: &Path,
) -> Result<bool, BackupError> {
    use async_nats::jetstream::{context::GetStreamErrorKind, ErrorCode};

    let staged = data_dir.join(STAGED);
    let path = staged.join(MANIFEST_FILE);
    let contents = match fs::read(&path) {
        Ok(contents) => contents,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(file_error("read", &path)(error)),
    };
    let manifest: Manifest = serde_json::from_slice(&contents)
        .map_err(|error| BackupError::Damaged(format!("{}: {error}", path.display())))?;
    let client = connect(config).await?;
    let jetstream = async_nats::jetstream::new(client.clone());
    let unfinished_path = staged.join(UNFINISHED);
    let unfinished_entries = match fs::read(&unfinished_path) {
        Ok(contents) => {
            let entries: Vec<UnfinishedEntry> =
                serde_json::from_slice(&contents).map_err(|err| {
                    BackupError::Damaged(format!("{}: {err}", unfinished_path.display()))
                })?;
            Some(
                entries
                    .into_iter()
                    .map(UnfinishedStream::from)
                    .collect::<BTreeSet<_>>(),
            )
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
        Err(error) => return Err(file_error("read", &unfinished_path)(error)),
    };

    let has_tenant_streams = manifest.entries.iter().any(|entry| {
        matches!(
            entry.kind,
            EntryKind::Stream {
                tenant_id: Some(_),
                ..
            }
        )
    });
    let mut unfinished_root: BTreeSet<String> = BTreeSet::new();
    let mut unfinished_by_tenant: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    if let Some(ref unfinished) = unfinished_entries {
        for item in unfinished {
            match &item.tenant_id {
                None => {
                    unfinished_root.insert(item.name.clone());
                }
                Some(tid) => {
                    unfinished_by_tenant
                        .entry(tid.clone())
                        .or_default()
                        .insert(item.name.clone());
                }
            }
        }
    }

    // Prepare PostgreSQL pool and tenant NATS accounts up front whenever
    // unfinished tenant streams need cleanup OR the manifest stages tenant streams.
    let tenant_context = if !unfinished_by_tenant.is_empty() || has_tenant_streams {
        let pool = crate::storage::connect(config)
            .await
            .map_err(|err| BackupError::Postgres(err.to_string()))?;
        let (default_quotas, tenant_accounts) =
            load_tenant_accounts_from_postgres(config, &pool).await?;
        if !tenant_accounts.is_empty() {
            crate::installation::push_tenant_nats_accounts(
                config,
                &default_quotas,
                &tenant_accounts,
            )
            .await
            .map_err(|err| BackupError::Nats(format!("pushing tenant accounts: {err}")))?;
        }
        let creds_by_tenant: BTreeMap<String, String> = tenant_accounts
            .into_iter()
            .map(|a| (a.tenant_id, a.user_creds))
            .collect();
        Some((pool, creds_by_tenant))
    } else {
        None
    };

    if unfinished_entries.is_some() {
        // Phase A: inspect root and every affected tenant NATS account before
        // deleting any stream so an unrelated stream refuses cleanly without
        // mutating any account.
        let mut present_root = Vec::new();
        let mut listing = jetstream.stream_names();
        while let Some(name) = listing.next().await {
            present_root
                .push(name.map_err(|error| nats_error("listing streams")(error.to_string()))?);
        }
        if let Some(other) = present_root
            .iter()
            .find(|name| !unfinished_root.contains(*name))
        {
            return Err(BackupError::Refused(format!(
                "NATS has stream {other}, which no unfinished restore of this installation \
                loaded. A restore loads its streams into a NATS whose JetStream holds none \
                of them: start Trellis against a fresh JetStream store"
            )));
        }

        let mut present_tenants: Vec<(String, Vec<String>)> = Vec::new();
        if let Some((_, ref creds_by_tenant)) = tenant_context {
            for (tid, allowed) in &unfinished_by_tenant {
                let Some(creds) = creds_by_tenant.get(tid) else {
                    return Err(BackupError::Refused(format!(
                        "cannot clean up unfinished streams for tenant '{tid}': that tenant \
                        has no credentials in the restored platform database; start Trellis \
                        against a fresh JetStream store"
                    )));
                };
                let tenant_client = connect_with_creds(config, creds).await?;
                let tenant_js = async_nats::jetstream::new(tenant_client.clone());
                let mut present = Vec::new();
                let mut listing = tenant_js.stream_names();
                while let Some(name) = listing.next().await {
                    present.push(name.map_err(|error| {
                        nats_error(format!("listing streams for tenant {tid}"))(error.to_string())
                    })?);
                }
                let _ = tenant_client.drain().await;
                if let Some(other) = present.iter().find(|name| !allowed.contains(*name)) {
                    return Err(BackupError::Refused(format!(
                        "NATS tenant {tid} has stream {other}, which no unfinished restore of \
                        this installation loaded. A restore loads its streams into a NATS whose \
                        JetStream holds none of them: start Trellis against a fresh JetStream store"
                    )));
                }
                present_tenants.push((tid.clone(), present));
            }
        }

        // Phase B: delete the interrupted streams on root and tenant accounts.
        for name in &present_root {
            jetstream
                .delete_stream(name)
                .await
                .map_err(|error| nats_error(format!("stream {name}"))(error.to_string()))?;
            tracing::info!(stream = %name, "deleted a stream an unfinished restore loaded");
        }
        if let Some((ref pool, ref creds_by_tenant)) = tenant_context {
            for (tid, names) in &present_tenants {
                if names.is_empty() {
                    continue;
                }
                let creds = &creds_by_tenant[tid];
                let tenant_client = connect_with_creds(config, creds).await?;
                let tenant_js = async_nats::jetstream::new(tenant_client.clone());
                for name in names {
                    tenant_js.delete_stream(name).await.map_err(|error| {
                        nats_error(format!("tenant {tid} stream {name}"))(error.to_string())
                    })?;
                    crate::platform::auth::tenants::clear_restored_stream(pool, tid, name)
                        .await
                        .map_err(|err| BackupError::Postgres(err.to_string()))?;
                    tracing::info!(
                        tenant_id = %tid,
                        stream = %name,
                        "deleted a tenant stream an unfinished restore loaded"
                    );
                }
                let _ = tenant_client.drain().await;
            }
        }
        fs::remove_file(&unfinished_path).map_err(file_error("remove", &unfinished_path))?;
    }
    for entry in &manifest.entries {
        let EntryKind::Stream {
            name,
            config: stream_config,
            state,
            tenant_id: None,
        } = &entry.kind
        else {
            continue;
        };
        let file = staged.join(&entry.path);
        let present = match jetstream.get_stream(name).await {
            Ok(_) => true,
            Err(error)
                if matches!(
                    error.kind(),
                    GetStreamErrorKind::JetStream(error)
                        if error.error_code() == ErrorCode::STREAM_NOT_FOUND
                ) =>
            {
                false
            }
            Err(error) => return Err(nats_error(format!("stream {name}"))(error.to_string())),
        };
        if !file.exists() {
            if present {
                continue;
            }
            return Err(BackupError::Damaged(format!(
                "the staged snapshot of stream {name} is gone and NATS doesn't have the stream"
            )));
        }
        if present {
            return Err(BackupError::Refused(format!(
                "NATS already has stream {name}. A restore loads its streams into a NATS whose \
                JetStream holds none of them: start Trellis against a fresh JetStream store, \
                or, if an earlier start of this restore stopped partway, restore again"
            )));
        }
        let (sha256, _) = digest(&file)?;
        if sha256 != entry.sha256 {
            return Err(BackupError::Damaged(format!(
                "the staged snapshot of stream {name} does not match its checksum"
            )));
        }
        let mut restore_config = stream_config.clone();
        if let Some(object) = restore_config.as_object_mut() {
            object.insert(
                "num_replicas".to_owned(),
                serde_json::json!(config.jetstream_replicas()),
            );
        }
        restore_stream(&client, name, &restore_config, state, &file).await?;
        fs::remove_file(&file).map_err(file_error("remove", &file))?;
        tracing::info!(stream = %name, "restored stream");
    }
    // Each projection replays its stream from the start, catching up on what
    // the stream got after its database was copied.
    for name in manifest.streams() {
        let stream = jetstream
            .get_stream(name)
            .await
            .map_err(|error| nats_error(format!("stream {name}"))(error.to_string()))?;
        let mut consumers = Vec::new();
        let mut listing = stream.consumer_names();
        while let Some(consumer) = listing.next().await {
            consumers.push(
                consumer
                    .map_err(|error| nats_error(format!("stream {name}"))(error.to_string()))?,
            );
        }
        for consumer in consumers.iter().filter(|consumer| {
            PROJECTOR_CONSUMERS
                .iter()
                .any(|prefix| consumer.starts_with(prefix))
        }) {
            stream.delete_consumer(consumer).await.map_err(|error| {
                nats_error(format!("consumer {consumer} of stream {name}"))(error.to_string())
            })?;
        }
    }
    let _ = client.drain().await;

    // Restore staged workspace tenant streams (if any) into their respective NATS accounts.
    if has_tenant_streams {
        let (pool, creds_by_tenant) = tenant_context
            .expect("tenant_context is initialized whenever has_tenant_streams is true");
        let mut restored_by_tenant: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for entry in &manifest.entries {
            let EntryKind::Stream {
                name,
                config: stream_config,
                state,
                tenant_id: Some(tid),
            } = &entry.kind
            else {
                continue;
            };
            let Some(creds) = creds_by_tenant.get(tid) else {
                return Err(BackupError::Damaged(format!(
                    "backup contains stream '{name}' for tenant '{tid}', \
                     but that tenant has no credentials in the restored platform database"
                )));
            };
            let file = staged.join(&entry.path);
            if !file.exists() {
                return Err(BackupError::Damaged(format!(
                    "backup manifest lists stream '{name}' for tenant '{tid}', \
                     but snapshot '{}' is missing",
                    entry.path.display()
                )));
            }
            let (sha256, _) = digest(&file)?;
            if sha256 != entry.sha256 {
                return Err(BackupError::Damaged(format!(
                    "the staged snapshot of tenant {tid} stream {name} does not match its checksum"
                )));
            }
            let backup_id = manifest.created_at.as_str();
            let already_restored =
                crate::platform::auth::tenants::load_restored_streams(&pool, tid)
                    .await
                    .map_err(|err| BackupError::Postgres(err.to_string()))?
                    .get(name)
                    .and_then(|entry| entry.get("backupId"))
                    .and_then(serde_json::Value::as_str)
                    == Some(backup_id);
            if !already_restored {
                let tenant_client = connect_with_creds(config, creds).await?;
                let tenant_js = async_nats::jetstream::new(tenant_client.clone());
                let present = match tenant_js.get_stream(name).await {
                    Ok(_) => true,
                    Err(error)
                        if matches!(
                            error.kind(),
                            GetStreamErrorKind::JetStream(error)
                                if error.error_code() == ErrorCode::STREAM_NOT_FOUND
                        ) =>
                    {
                        false
                    }
                    Err(error) => {
                        return Err(nats_error(format!("tenant {tid} stream {name}"))(
                            error.to_string(),
                        ))
                    }
                };
                if present {
                    let _ = tenant_client.drain().await;
                    return Err(BackupError::Refused(format!(
                        "NATS tenant {tid} already has stream {name}. A restore loads its \
                        streams into a NATS whose JetStream holds none of them: start Trellis \
                        against a fresh JetStream store, or, if an earlier start of this \
                        restore stopped partway, restore again"
                    )));
                }
                let mut restore_config = stream_config.clone();
                if let Some(object) = restore_config.as_object_mut() {
                    object.insert(
                        "num_replicas".to_owned(),
                        serde_json::json!(config.jetstream_replicas()),
                    );
                }
                restore_stream(&tenant_client, name, &restore_config, state, &file).await?;
                crate::platform::auth::tenants::record_restored_stream(
                    &pool,
                    tid,
                    name,
                    backup_id,
                    crate::clock::unix_now(),
                )
                .await
                .map_err(|err| BackupError::Postgres(err.to_string()))?;
                let _ = tenant_client.drain().await;
            }
            restored_by_tenant
                .entry(tid.clone())
                .or_default()
                .push(name.clone());
        }
        for (tid, names) in restored_by_tenant {
            let Some(creds) = creds_by_tenant.get(&tid) else {
                return Err(BackupError::Damaged(format!(
                    "missing NATS credentials for tenant '{tid}' during projector consumer reset"
                )));
            };
            let tenant_client = connect_with_creds(config, creds).await?;
            let tenant_js = async_nats::jetstream::new(tenant_client.clone());
            for name in &names {
                let stream = tenant_js.get_stream(name).await.map_err(|error| {
                    nats_error(format!("tenant {tid} stream {name}"))(error.to_string())
                })?;
                let mut consumers = Vec::new();
                let mut listing = stream.consumer_names();
                while let Some(consumer) = listing.next().await {
                    consumers.push(consumer.map_err(|error| {
                        nats_error(format!("tenant {tid} stream {name}"))(error.to_string())
                    })?);
                }
                for consumer in consumers.iter().filter(|consumer| {
                    PROJECTOR_CONSUMERS
                        .iter()
                        .any(|prefix| consumer.starts_with(prefix))
                }) {
                    stream.delete_consumer(consumer).await.map_err(|error| {
                        nats_error(format!("consumer {consumer} of tenant {tid} stream {name}"))(
                            error.to_string(),
                        )
                    })?;
                }
                crate::platform::auth::tenants::clear_restored_stream(&pool, &tid, name)
                    .await
                    .map_err(|err| BackupError::Postgres(err.to_string()))?;
            }
            let _ = tenant_client.drain().await;
        }
    }

    fs::remove_dir_all(&staged).map_err(file_error("remove", &staged))?;
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A backup of an installation made of just its config and secrets.
    fn backup_of(folder: &Path, instance: &str, config_toml: &str) {
        let mut entries = Vec::new();
        for (kind, name, contents) in [
            (EntryKind::Config, "config.toml", config_toml.to_owned()),
            (
                EntryKind::Installation {
                    relative: SECRETS_FILE.into(),
                },
                SECRETS_FILE,
                format!("instance_id = \"{instance}\"\n"),
            ),
        ] {
            let path = Path::new("installation").join(name);
            fs::create_dir_all(folder.join("installation")).unwrap();
            fs::write(folder.join(&path), contents).unwrap();
            let (sha256, bytes) = digest(&folder.join(&path)).unwrap();
            entries.push(Entry {
                path,
                sha256,
                bytes,
                mode: Some(0o600),
                kind,
            });
        }
        let manifest = Manifest {
            format: FORMAT,
            trellis_version: env!("CARGO_PKG_VERSION").into(),
            created_at: now(),
            completed_at: now(),
            instance_id: Some(instance.into()),
            jetstream_identity: None,
            nats_server: None,
            entries,
        };
        fs::write(
            folder.join(MANIFEST_FILE),
            serde_json::to_vec(&manifest).unwrap(),
        )
        .unwrap();
    }

    fn defaults(root: &Path) -> RuntimePathDefaults {
        RuntimePathDefaults {
            data: root.join("var"),
            state: root.join("var"),
            cache: root.join("cache"),
            runtime: root.join("var/run"),
            logs: root.join("var/log"),
        }
    }

    #[tokio::test]
    async fn restoring_v1_repairs_webhook_ownership_clears_newer_work_and_requires_confirmation() {
        let old = trellis_local_postgres::test_harness::TestPostgres::new().await;
        sqlx::raw_sql(concat!(
            "CREATE SCHEMA trellis_platform; CREATE SCHEMA trellis_jobs;",
            include_str!("../migrations/platform/0001_init.sql"),
            include_str!("../../jobs-runtime/migrations/0001_init.sql"),
            "CREATE SCHEMA trellis_events;",
            include_str!("../../events-runtime/migrations/0001_init.sql"),
            "INSERT INTO trellis_events.events
                (tenant_id, stream_sequence, event_time, event_time_ns, subject, resolution,
                 verification_status, payload_size_bytes, payload_bytes, headers_json,
                 projected_at, projected_at_ns)
             VALUES ('default', 1, '1970-01-01T00:00:01Z', 1000000000, 'delivery.old',
                     'resolved', 'verified', 4, 'sent', '{}', '1970-01-01T00:00:01Z', 1000000000);",
            "INSERT INTO trellis_platform.tenants
                (tenant_id, kind, title, revision, created_at, updated_at)
                VALUES ('staging', 'workspace', 'Staging', 1, 1, 1);
             INSERT INTO trellis_platform.deployments
                (deployment_id, tenant_id, title, participant_id, participant_kind, state)
                VALUES ('d', 'staging', 'Billing', 'billing', 'service', 'active');
             INSERT INTO trellis_platform.webhook_endpoints
                (deployment_id, tenant_id, endpoint, service_name, enabled, created_at)
                VALUES ('d', 'default', 'orders', 'billing', true, 1);
             INSERT INTO trellis_platform.webhook_urls
                VALUES (repeat('a', 28), 'default', 'd', 'orders', true, 1);"
        ))
        .execute(old.pool())
        .await
        .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("postgres.json");
        dump_postgres_schemas(old.pool(), &path).await.unwrap();

        let target = trellis_local_postgres::test_harness::TestPostgres::new().await;
        let pool = target.pool();
        crate::storage::migrate_all(pool).await.unwrap();
        sqlx::raw_sql(
            "UPDATE trellis_platform.installation SET skip_account_confirmation = TRUE;
             WITH source AS (
                 INSERT INTO trellis_events.event_sources (tenant_id, fingerprint, subject)
                 VALUES ('default', sha256('source'), 'delivery.new') RETURNING source_id
             )
             INSERT INTO trellis_events.events
                 (tenant_id, stream_sequence, event_time, event_time_ns, source_id, resolution,
                  verification_status, payload_size_bytes, message_digest, header_count, projected_at_ns)
             SELECT 'default', 1, '1970-01-01T00:00:02Z', 2000000000, source_id, 'resolved',
                    'verified', 4, sha256('message'), 1, 2000000000 FROM source",
        )
        .execute(pool)
        .await
        .unwrap();
        let current = dir.path().join("current.json");
        dump_postgres_schemas(pool, &current).await.unwrap();
        sqlx::query(
            "INSERT INTO trellis_jobs.pending_schedule_publishes
            (tenant_id, msg_id, deployment_id, job_type, job_id, fired_slot_ms,
             schedule_json, created_at_ms, next_attempt_ms)
            VALUES ('default','obsolete','d','invoice','1',1,'{}',1,1)",
        )
        .execute(pool)
        .await
        .unwrap();

        restore_postgres_schemas(pool, &path).await.unwrap();
        let body: Vec<u8> = sqlx::query_scalar(
            "SELECT payload_bytes FROM trellis_events.event_details WHERE subject = 'delivery.old'",
        )
        .fetch_one(pool)
        .await
        .unwrap();
        assert_eq!(body, b"sent");
        assert!(!sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS (SELECT FROM trellis_events.event_sources WHERE subject = 'delivery.new')"
        )
        .fetch_one(pool)
        .await
        .unwrap());
        let owner: String = sqlx::query_scalar(
            "SELECT tenant_id FROM trellis_platform.webhook_urls
             JOIN trellis_platform.webhook_endpoints USING (tenant_id, deployment_id, endpoint)
             WHERE url_id = repeat('a', 28) AND enabled",
        )
        .fetch_one(pool)
        .await
        .unwrap();
        assert_eq!(owner, "staging");
        let pending: i64 =
            sqlx::query_scalar("SELECT count(*) FROM trellis_jobs.pending_schedule_publishes")
                .fetch_one(pool)
                .await
                .unwrap();
        assert_eq!(pending, 0);

        let skip =
            "SELECT skip_account_confirmation FROM trellis_platform.installation WHERE id = 1";
        assert!(!sqlx::query_scalar::<_, bool>(skip)
            .fetch_one(pool)
            .await
            .unwrap());
        restore_postgres_schemas(pool, &current).await.unwrap();
        let subject: String = sqlx::query_scalar(
            "SELECT subject FROM trellis_events.event_details WHERE stream_sequence = 1",
        )
        .fetch_one(pool)
        .await
        .unwrap();
        assert_eq!(subject, "delivery.new");
        assert!(sqlx::query_scalar::<_, bool>(skip)
            .fetch_one(pool)
            .await
            .unwrap());
    }

    #[tokio::test]
    async fn postgres_restore_preserves_large_rows_and_resumes_the_identity_sequence() {
        let pg = trellis_local_postgres::test_harness::TestPostgres::new().await;
        let pool = pg.pool();
        crate::storage::migrate_all(pool).await.unwrap();
        // Cross several batch boundaries, including a single oversized row.
        // The JSON contains multibyte text, delimiters and a precise decimal.
        let text = "λ,]}\"\\\n";
        sqlx::query(
            "INSERT INTO trellis_health.health_status_intervals
                (tenant_id, participant_kind, contract_id, instance_id, deployment_id,
                 started_at_ns, reported_status, effective_status, checks_json, reason)
             SELECT 'default', 'service', 'sensor', i::text, 'field', i, 'ok', 'ok',
                    jsonb_build_array(12345678901234567890.123456789, i,
                        repeat($1, CASE WHEN i = 250 THEN 150000 ELSE 500 END)), 'sample'
             FROM generate_series(1, 500) i",
        )
        .bind(text)
        .execute(pool)
        .await
        .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("postgres.json");
        dump_postgres_schemas(pool, &path).await.unwrap();
        sqlx::query("TRUNCATE trellis_health.health_status_intervals RESTART IDENTITY")
            .execute(pool)
            .await
            .unwrap();

        restore_postgres_schemas(pool, &path).await.unwrap();
        let intact: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM trellis_health.health_status_intervals
             WHERE checks_json = jsonb_build_array(12345678901234567890.123456789,
                 started_at_ns,
                 repeat($1, CASE WHEN started_at_ns = 250 THEN 150000 ELSE 500 END))",
        )
        .bind(text)
        .fetch_one(pool)
        .await
        .unwrap();
        assert_eq!(intact, 500);
        let next: i64 = sqlx::query_scalar(
            "INSERT INTO trellis_health.health_status_intervals
                (tenant_id, participant_kind, contract_id, instance_id, deployment_id,
                 started_at_ns, reported_status, effective_status, checks_json, reason)
             VALUES ('default', 'service', 'sensor', 'next', 'field',
                     501, 'ok', 'ok', '[]', 'sample')
             RETURNING interval_id",
        )
        .fetch_one(pool)
        .await
        .unwrap();
        assert_eq!(next, 501);
    }

    #[tokio::test]
    async fn a_restore_refuses_a_folder_holding_another_installation_unless_forced() {
        let pg = trellis_local_postgres::test_harness::TestPostgres::new().await;
        let config_toml = format!("[storage]\nurl = \"{}\"\n", pg.url());
        let backup = tempfile::tempdir().unwrap();
        backup_of(backup.path(), "01KBACKUPINSTALLATION0000000", &config_toml);
        let installation = tempfile::tempdir().unwrap();
        let secrets = installation.path().join(SECRETS_FILE);
        trellis_bootstrap::write_private_file(
            &secrets,
            "instance_id = \"01KOTHERINSTALLATION00000000\"\n",
        )
        .unwrap();
        let config = installation.path().join("config.toml");

        let refused = restore(backup.path(), &config, defaults(installation.path()), false).await;
        assert!(
            matches!(refused, Err(BackupError::Refused(_))),
            "{refused:?}"
        );
        assert!(!config.exists(), "a refused restore wrote the config");

        restore(backup.path(), &config, defaults(installation.path()), true)
            .await
            .unwrap();
        assert_eq!(
            Secrets::load(&secrets).unwrap().instance_id.as_deref(),
            Some("01KBACKUPINSTALLATION0000000")
        );
        assert!(installation
            .path()
            .join("var")
            .join(STAGED)
            .join(MANIFEST_FILE)
            .is_file());
    }

    /// A release candidate's backup restores only into the release candidate
    /// that took it, and since a release candidate imports only its own
    /// exports too, the refusal names no move. A stable release's backup is
    /// refused by a later release candidate, which sends the operator to an
    /// installation export, the way to move to it. Between stable releases
    /// an earlier one's backup restores, and its databases are migrated
    /// forward; a newer one's is refused. No baseline has later migrations
    /// yet, so the migration itself runs only when that happens.
    #[test]
    fn a_backup_restores_into_its_own_release_or_a_later_stable_one() {
        assert!(!restorable("0.100.0-rc.55", "0.100.0-rc.55").unwrap());
        for (taken, running, moves) in [
            ("0.100.0-rc.55", "0.100.0-rc.56", false),
            ("0.100.0-rc.56", "0.100.0-rc.55", false),
            ("0.100.0-rc.56", "0.100.0", false),
            ("0.100.0", "0.100.1-rc.1", true),
        ] {
            let Err(BackupError::Refused(reason)) = restorable(taken, running) else {
                panic!("{taken} restored into {running}");
            };
            assert_eq!(
                reason.contains("`trellis-server export`")
                    && reason.contains("`trellis-server import`"),
                moves,
                "{reason}"
            );
        }
        assert!(restorable("1.0.0", "1.2.0").unwrap());
        assert!(matches!(
            restorable("1.2.0", "1.0.0"),
            Err(BackupError::Refused(_))
        ));
    }

    #[tokio::test]
    async fn a_damaged_backup_is_refused_before_anything_is_written() {
        let backup = tempfile::tempdir().unwrap();
        backup_of(backup.path(), "01KBACKUPINSTALLATION0000000", "");
        fs::write(
            backup.path().join("installation/config.toml"),
            "# changed\n",
        )
        .unwrap();
        let installation = tempfile::tempdir().unwrap();
        let config = installation.path().join("fresh/config.toml");

        let damaged = restore(backup.path(), &config, defaults(installation.path()), false).await;
        assert!(
            matches!(damaged, Err(BackupError::Damaged(_))),
            "{damaged:?}"
        );
        assert!(!installation.path().join("fresh").exists());
    }

    /// An installation's ID can be in its `config.toml` alone, as
    /// `[auth] instance_id`, which a start uses before `secrets.toml`'s.
    #[tokio::test]
    async fn a_restore_refuses_a_folder_whose_config_names_another_installation_unless_forced() {
        let pg = trellis_local_postgres::test_harness::TestPostgres::new().await;
        let config_toml = format!("[storage]\nurl = \"{}\"\n", pg.url());
        let backup = tempfile::tempdir().unwrap();
        backup_of(backup.path(), "01KBACKUPINSTALLATION0000000", &config_toml);
        let installation = tempfile::tempdir().unwrap();
        let config = installation.path().join("config.toml");
        let present = "[auth]\ninstance_id = \"01KOTHERINSTALLATION00000000\"\n";
        fs::write(&config, present).unwrap();

        let refused = restore(backup.path(), &config, defaults(installation.path()), false).await;
        assert!(
            matches!(&refused, Err(BackupError::Refused(reason))
                if reason.contains("01KOTHERINSTALLATION00000000")),
            "{refused:?}"
        );
        assert_eq!(fs::read_to_string(&config).unwrap(), present);

        restore(backup.path(), &config, defaults(installation.path()), true)
            .await
            .unwrap();
        let (restored, _) =
            RuntimeConfig::load_from_path_with_defaults(&config, defaults(installation.path()))
                .unwrap();
        assert_eq!(
            instance_id(&restored).as_deref(),
            Some("01KBACKUPINSTALLATION0000000")
        );
    }

    /// An installation whose ID can't be read may be another one.
    #[tokio::test]
    async fn a_restore_refuses_a_folder_whose_config_cant_be_read_unless_forced() {
        let pg = trellis_local_postgres::test_harness::TestPostgres::new().await;
        let config_toml = format!("[storage]\nurl = \"{}\"\n", pg.url());
        let backup = tempfile::tempdir().unwrap();
        backup_of(backup.path(), "01KBACKUPINSTALLATION0000000", &config_toml);
        let installation = tempfile::tempdir().unwrap();
        let config = installation.path().join("config.toml");
        let present = "[auth\ninstance_id = \"01KOTHERINSTALLATION00000000\"\n";
        fs::write(&config, present).unwrap();

        let refused = restore(backup.path(), &config, defaults(installation.path()), false).await;
        assert!(
            matches!(refused, Err(BackupError::Refused(_))),
            "{refused:?}"
        );
        assert_eq!(fs::read_to_string(&config).unwrap(), present);

        restore(backup.path(), &config, defaults(installation.path()), true)
            .await
            .unwrap();
        assert_eq!(fs::read_to_string(&config).unwrap(), config_toml);
    }

    /// Starts `config`'s installation once, so it binds its broker, and
    /// waits for it to stop.
    async fn started_once(config: &RuntimeConfig, origin: &str) {
        let (stop, mut runtime) = crate::platform::auth::tests::runtime_rotation::start_runtime(
            config,
            crate::RuntimeMode::All,
            origin,
            &[],
        )
        .await;
        stop.stop();
        tokio::time::timeout(Duration::from_secs(30), &mut runtime)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }

    /// A backup pairs the platform database with its own installation's
    /// JetStream, as a start does. Pointed at a broker no installation has
    /// bound, or at another installation's, it fails before its manifest is
    /// written, so no restore can take it for a backup.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_backup_refuses_a_broker_that_is_not_its_installations() {
        use crate::platform::auth::tests::runtime_rotation::installation;
        let _ = rustls::crypto::ring::default_provider().install_default();
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path();
        let reserved: Vec<_> = (0..8)
            .map(|_| trellis_local_nats::ReservedPort::reserve().unwrap())
            .collect();
        let ports: Vec<_> = reserved.iter().map(|reserved| reserved.port()).collect();
        let our_origin = format!("http://127.0.0.1:{}", ports[0]);
        let (ours, _our_broker) = installation(
            &root.join("ours"),
            &ports[..4],
            &our_origin,
            "loopback_development",
            None,
        )
        .await;
        started_once(&ours, &our_origin).await;
        let their_origin = format!("http://127.0.0.1:{}", ports[4]);
        let (theirs, _their_broker) = installation(
            &root.join("theirs"),
            &ports[4..],
            &their_origin,
            "loopback_development",
            None,
        )
        .await;

        // Ours names their broker and its Trellis user by mistake.
        let mut misdirected = ours.clone();
        misdirected.nats.as_mut().unwrap().servers = theirs.nats.as_ref().unwrap().servers.clone();
        misdirected
            .secrets
            .nats
            .users
            .trellis
            .clone_from(&theirs.secrets.nats.users.trellis);
        let config_file = root.join("ours/config/config.toml");
        let data = root.join("ours/data");

        let unbound = root.join("unbound");
        let refused = backup(&misdirected, &config_file, &data, &unbound).await;
        assert!(
            matches!(refused, Err(BackupError::Refused(_))),
            "{refused:?}"
        );
        assert!(!unbound.join(MANIFEST_FILE).exists());

        started_once(&theirs, &their_origin).await;
        let crossed = root.join("crossed");
        let refused = backup(&misdirected, &config_file, &data, &crossed).await;
        let their_instance = instance_id(&theirs).unwrap();
        assert!(
            matches!(&refused, Err(BackupError::Refused(reason))
                if reason.contains(&their_instance)),
            "{refused:?}"
        );
        assert!(!crossed.join(MANIFEST_FILE).exists());
    }

    /// The first start after a restore can stop after NATS took a stream and
    /// before it removed that stream's snapshot, or lose NATS's answer, and
    /// the next start then refuses the stream. Restoring again, even after
    /// another restore stopped partway, and then starting finishes the
    /// restore: every stream is the backup's, and the installation serves. A
    /// stream no restore loaded still stops it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_interrupted_restore_finishes_when_restored_again() {
        use crate::platform::auth::tests::runtime_rotation::{
            installation, start_broker, start_runtime,
        };
        let _ = rustls::crypto::ring::default_provider().install_default();
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path();
        let reserved: Vec<_> = (0..4)
            .map(|_| trellis_local_nats::ReservedPort::reserve().unwrap())
            .collect();
        let ports: Vec<_> = reserved.iter().map(|reserved| reserved.port()).collect();
        let origin = format!("http://127.0.0.1:{}", ports[0]);
        let lost = root.join("lost");
        let (config, mut broker) =
            installation(&lost, &ports, &origin, "loopback_development", None).await;
        started_once(&config, &origin).await;
        let saved = root.join("backup");
        let manifest = backup(
            &config,
            &lost.join("config/config.toml"),
            &lost.join("data"),
            &saved,
        )
        .await
        .unwrap();
        broker.stop().unwrap();

        // Restored onto a new disk, into a fresh empty PostgreSQL database,
        // beside a new NATS with an empty store, and prepared as a start
        // prepares it before loading the streams.
        let fresh_pg = trellis_local_postgres::test_harness::TestPostgres::new().await;
        let fresh = root.join("fresh");
        let config_file = fresh.join("config/config.toml");
        let prepared = || async {
            let (mut restored, paths) =
                RuntimeConfig::load_from_path_with_defaults(&config_file, defaults(&fresh))
                    .unwrap();
            crate::installation::prepare(
                &mut restored,
                &fresh.join("config"),
                &paths.data,
                crate::RuntimeMode::All,
                true,
            )
            .await
            .unwrap();
            (restored, paths.data)
        };
        restore_with_database_url(
            &saved,
            &config_file,
            defaults(&fresh),
            false,
            Some(fresh_pg.url()),
        )
        .await
        .unwrap();
        let _broker = start_broker(
            &fresh,
            &fresh.join("config"),
            [ports[1], ports[2], ports[3]],
        )
        .await;
        let (restored, data) = prepared().await;

        // What the start that stopped left: the streams before one holding
        // messages loaded and their snapshots removed, then that one loaded
        // with its snapshot still staged.
        let staged = data.join(STAGED);
        let streams: Vec<_> = manifest
            .entries
            .iter()
            .filter_map(|entry| match &entry.kind {
                EntryKind::Stream {
                    name,
                    config,
                    state,
                    ..
                } => Some((name, config, state, staged.join(&entry.path))),
                _ => None,
            })
            .collect();
        let interrupted = streams
            .iter()
            .position(|(_, _, state, _)| state["last_seq"].as_u64() > Some(0))
            .expect("a stream with messages");
        let client = connect(&restored).await.unwrap();
        for (index, (name, config, state, file)) in streams[..=interrupted].iter().enumerate() {
            restore_stream(&client, name, config, state, file)
                .await
                .unwrap();
            if index < interrupted {
                fs::remove_file(file).unwrap();
            }
        }
        let refused = apply_staged_restore(&restored, &data).await;
        assert!(
            matches!(refused, Err(BackupError::Refused(_))),
            "{refused:?}"
        );

        // A restore again that stops while copying snapshots leaves the list
        // of loaded streams and no manifest, which is written last.
        restore_with_database_url(
            &saved,
            &config_file,
            defaults(&fresh),
            false,
            Some(fresh_pg.url()),
        )
        .await
        .unwrap();
        fs::remove_file(staged.join(MANIFEST_FILE)).unwrap();

        // Restored again, over the same installation, without --force.
        restore_with_database_url(
            &saved,
            &config_file,
            defaults(&fresh),
            false,
            Some(fresh_pg.url()),
        )
        .await
        .unwrap();
        let (restored, data) = prepared().await;

        // A stream no restore loaded is not deleted for it.
        let jetstream = async_nats::jetstream::new(client.clone());
        jetstream
            .create_stream(async_nats::jetstream::stream::Config {
                name: "UNRELATED".into(),
                subjects: vec!["unrelated.>".into()],
                ..Default::default()
            })
            .await
            .unwrap();
        let refused = apply_staged_restore(&restored, &data).await;
        assert!(
            matches!(&refused, Err(BackupError::Refused(reason)) if reason.contains("UNRELATED")),
            "{refused:?}"
        );
        jetstream.delete_stream("UNRELATED").await.unwrap();
        let _ = client.drain().await;

        assert!(apply_staged_restore(&restored, &data).await.unwrap());
        assert!(!staged.exists());
        let client = connect(&restored).await.unwrap();
        let jetstream = async_nats::jetstream::new(client.clone());
        for (name, _, state, _) in &streams {
            let mut stream = jetstream.get_stream(name.as_str()).await.unwrap();
            let info = stream.info().await.unwrap();
            assert_eq!(
                Some(info.state.last_sequence),
                state["last_seq"].as_u64(),
                "stream {name}"
            );
            assert_eq!(
                Some(info.state.messages),
                state["messages"].as_u64(),
                "stream {name}"
            );
        }
        let _ = client.drain().await;

        let (stop, mut runtime) =
            start_runtime(&restored, crate::RuntimeMode::All, &origin, &[]).await;
        stop.stop();
        tokio::time::timeout(Duration::from_secs(30), &mut runtime)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }

    #[test]
    fn multi_tenant_manifest_entries_are_backward_compatible() {
        // Legacy entry without `tenantId` deserializes with `tenant_id: None`
        // and omits it when re-serialized.
        let legacy: EntryKind = serde_json::from_value(
            serde_json::json!({ "kind": "database", "subsystem": "platform" }),
        )
        .expect("legacy database entry");
        assert!(matches!(
            legacy,
            EntryKind::Database {
                ref subsystem,
                tenant_id: None
            } if subsystem == "platform"
        ));
        let reencoded = serde_json::to_value(&legacy).unwrap();
        assert!(reencoded.get("tenantId").is_none());

        // Multi-tenant database and stream entries round-trip `tenantId`.
        let tenant_db = EntryKind::Database {
            subsystem: "platform".into(),
            tenant_id: Some("krishi-dev".into()),
        };
        let db_json = serde_json::to_value(&tenant_db).unwrap();
        assert_eq!(db_json["tenantId"], "krishi-dev");
    }
}
