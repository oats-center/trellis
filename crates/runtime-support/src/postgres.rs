//! Shared PostgreSQL 17+ pool construction, TLS configuration, error
//! classification, `SERIALIZABLE` retry loop, and per-schema `sqlx` migration
//! helpers used by `trellis-runtime`, `trellis-jobs-runtime`, and
//! `trellis-events-runtime`.

use std::path::PathBuf;
use std::str::FromStr;
use std::time::Duration;

use sqlx::migrate::Migrator;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions, PgSslMode};
use sqlx::{Connection, Executor, PgConnection, PgPool, Transaction};
use thiserror::Error;
use url::Url;

use crate::{Backoff, Failure, LogLimit};

/// Minimum required PostgreSQL `server_version_num` (PostgreSQL 17.0.0).
pub const MIN_POSTGRES_VERSION_NUM: u32 = 170_000;

/// Fixed PostgreSQL schema for Platform & Auth state.
pub const SCHEMA_PLATFORM: &str = "trellis_platform";
/// Fixed PostgreSQL schema for Webhooks attempt records.
pub const SCHEMA_WEBHOOKS: &str = "trellis_webhooks";
/// Fixed PostgreSQL schema for Health projections.
pub const SCHEMA_HEALTH: &str = "trellis_health";
/// Fixed PostgreSQL schema for Events projections & dead letters.
pub const SCHEMA_EVENTS: &str = "trellis_events";
/// Fixed PostgreSQL schema for Jobs projections & schedules.
pub const SCHEMA_JOBS: &str = "trellis_jobs";

/// All five fixed runtime schemas in migration order.
pub const ALL_SCHEMAS: &[&str] = &[
    SCHEMA_PLATFORM,
    SCHEMA_WEBHOOKS,
    SCHEMA_HEALTH,
    SCHEMA_EVENTS,
    SCHEMA_JOBS,
];

/// PostgreSQL TLS verification mode for `sqlx` rustls connections.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PostgresTlsMode {
    /// No TLS (allowed only for loopback connections).
    Disable,
    /// Attempt TLS, falling back to plaintext on loopback.
    Prefer,
    /// Require TLS without hostname verification.
    Require,
    /// Require TLS and verify the server certificate against the CA.
    VerifyCa,
    /// Require TLS and verify both the CA chain and server hostname.
    VerifyFull,
}

impl PostgresTlsMode {
    /// Converts to `sqlx`'s [`PgSslMode`].
    #[must_use]
    pub const fn to_sqlx(self) -> PgSslMode {
        match self {
            Self::Disable => PgSslMode::Disable,
            Self::Prefer => PgSslMode::Prefer,
            Self::Require => PgSslMode::Require,
            Self::VerifyCa => PgSslMode::VerifyCa,
            Self::VerifyFull => PgSslMode::VerifyFull,
        }
    }
}

/// Resolved PostgreSQL connection pool parameters.
#[derive(Clone, Eq, PartialEq)]
pub struct PostgresPoolConfig {
    /// Direct PostgreSQL connection URL (`postgres://...` or `postgresql://...`).
    pub url: String,
    /// Optional password override (from `secrets.toml` or `password_file`).
    pub password: Option<String>,
    /// Maximum pool connections.
    pub max_connections: u32,
    /// TCP + handshake + pool acquire timeout in milliseconds.
    pub connect_timeout_ms: u64,
    /// Per-statement execution timeout in milliseconds (applied as connection startup parameter).
    pub statement_timeout_ms: u64,
    /// TLS mode.
    pub tls_mode: PostgresTlsMode,
    /// Optional PEM CA certificate file for `verify-ca` / `verify-full`.
    pub ca_cert_file: Option<PathBuf>,
}

impl std::fmt::Debug for PostgresPoolConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PostgresPoolConfig")
            .field("url", &redact_postgres_url(&self.url))
            .field("password", &self.password.as_ref().map(|_| "<redacted>"))
            .field("max_connections", &self.max_connections)
            .field("connect_timeout_ms", &self.connect_timeout_ms)
            .field("statement_timeout_ms", &self.statement_timeout_ms)
            .field("tls_mode", &self.tls_mode)
            .field("ca_cert_file", &self.ca_cert_file)
            .finish()
    }
}

/// Errors encountered while configuring, connecting, or validating a PostgreSQL pool.
#[derive(Debug, Error)]
pub enum PostgresPoolError {
    /// Connection URL could not be parsed as a PostgreSQL URL.
    #[error("invalid PostgreSQL connection URL ({redacted_url}): {message}")]
    InvalidUrl {
        /// Redacted URL with any inline password removed.
        redacted_url: String,
        /// Parse detail.
        message: String,
    },
    /// Database connection or startup query failed.
    #[error("PostgreSQL connection error: {0}")]
    Sqlx(#[from] sqlx::Error),
    /// Connected PostgreSQL server is older than PostgreSQL 17.
    #[error("PostgreSQL 17 or newer is required (server_version_num >= {min}, got {actual})")]
    UnsupportedVersion {
        /// Minimum required `server_version_num`.
        min: u32,
        /// Reported `server_version_num`.
        actual: u32,
    },
    /// Schema migration failed.
    #[error("PostgreSQL migration failed for schema {schema}: {source}")]
    Migrate {
        /// Target schema name.
        schema: &'static str,
        /// Underlying `sqlx` migration error.
        #[source]
        source: sqlx::migrate::MigrateError,
    },
}

fn sensitive_parameter(key: &str) -> bool {
    let lower = key.to_ascii_lowercase();
    lower == "options"
        || ["pass", "secret", "token", "key", "auth", "cred", "pwd"]
            .iter()
            .any(|part| lower.contains(part))
}

/// Returns `url` with any inline password, sensitive query parameter values
/// (such as `password`, `sslpassword`, `passfile`, `sslkey`, `options`, or
/// secret/token/credential keys), and URL fragment redacted.
///
/// Unparseable URLs (including key-value connection strings) return
/// `"<invalid-postgres-url>"` without echoing input bytes.
#[must_use]
pub fn redact_postgres_url(url: &str) -> String {
    let Ok(mut parsed) = Url::parse(url) else {
        return "<invalid-postgres-url>".to_string();
    };
    if parsed.password().is_some() {
        let _ = parsed.set_password(Some("REDACTED"));
    }
    parsed.set_fragment(None);
    if parsed.query().is_some() {
        let pairs: Vec<(String, String)> = parsed
            .query_pairs()
            .map(|(k, v)| {
                if sensitive_parameter(&k) {
                    (k.into_owned(), "REDACTED".to_string())
                } else {
                    (k.into_owned(), v.into_owned())
                }
            })
            .collect();
        parsed.query_pairs_mut().clear().extend_pairs(pairs);
    }
    parsed.to_string()
}

fn sanitize_postgres_error_message(
    raw_url: &str,
    redacted_url: &str,
    password: Option<&str>,
    message: String,
) -> String {
    let mut sanitized = message.replace(raw_url, redacted_url);
    if let Some(pw) = password.filter(|pw| !pw.is_empty()) {
        sanitized = sanitized.replace(pw, "REDACTED");
    }
    if let Ok(parsed) = Url::parse(raw_url) {
        if let Some(pw) = parsed.password().filter(|pw| !pw.is_empty()) {
            sanitized = sanitized.replace(pw, "REDACTED");
        }
        for (k, v) in parsed.query_pairs() {
            if !v.is_empty() && sensitive_parameter(&k) {
                sanitized = sanitized.replace(v.as_ref(), "REDACTED");
            }
        }
    }
    sanitized
}

/// Returns `true` if the PostgreSQL URL targets a loopback host (`127.0.0.1`, `::1`, `localhost`).
#[must_use]
pub fn is_loopback_postgres_url(url: &str) -> bool {
    let Ok(parsed) = Url::parse(url) else {
        return false;
    };
    match parsed.host() {
        Some(url::Host::Domain(host)) => {
            host.eq_ignore_ascii_case("localhost")
                || host
                    .trim_matches(&['[', ']'][..])
                    .parse::<std::net::IpAddr>()
                    .is_ok_and(|ip| ip.is_loopback())
        }
        Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
        Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
        None => false,
    }
}

/// Builds `sqlx` [`PgConnectOptions`] with rustls TLS, startup `statement_timeout`,
/// and prepared statement caching enabled (zero runtime session state).
pub fn build_connect_options(
    config: &PostgresPoolConfig,
) -> Result<PgConnectOptions, PostgresPoolError> {
    let mut opts = PgConnectOptions::from_str(&config.url).map_err(|err| {
        let redacted_url = redact_postgres_url(&config.url);
        PostgresPoolError::InvalidUrl {
            message: sanitize_postgres_error_message(
                &config.url,
                &redacted_url,
                config.password.as_deref(),
                err.to_string(),
            ),
            redacted_url,
        }
    })?;
    if let Some(password) = &config.password {
        opts = opts.password(password);
    }
    opts = opts
        .ssl_mode(config.tls_mode.to_sqlx())
        .statement_cache_capacity(256)
        .options([(
            "statement_timeout",
            format!("{}ms", config.statement_timeout_ms),
        )]);
    if let Some(ca_cert) = &config.ca_cert_file {
        opts = opts.ssl_root_cert(ca_cert);
    }
    Ok(opts)
}

/// Connects a `PgPool` and verifies the PostgreSQL server version is `>= 17.0`.
pub async fn connect_pool(config: &PostgresPoolConfig) -> Result<PgPool, PostgresPoolError> {
    let opts = build_connect_options(config)?;
    let pool = PgPoolOptions::new()
        .max_connections(config.max_connections)
        .acquire_timeout(Duration::from_millis(config.connect_timeout_ms))
        .connect_with(opts)
        .await?;
    verify_postgres_version(&pool).await?;
    Ok(pool)
}

/// Queries `SHOW server_version_num` and rejects servers older than PostgreSQL 17.
pub async fn verify_postgres_version(pool: &PgPool) -> Result<u32, PostgresPoolError> {
    let raw: String = sqlx::query_scalar("SHOW server_version_num")
        .fetch_one(pool)
        .await?;
    let actual = raw.trim().parse::<u32>().unwrap_or(0);
    if actual < MIN_POSTGRES_VERSION_NUM {
        return Err(PostgresPoolError::UnsupportedVersion {
            min: MIN_POSTGRES_VERSION_NUM,
            actual,
        });
    }
    Ok(actual)
}

/// Runs an embedded `sqlx` [`Migrator`] targeting a fixed schema (`trellis_<name>`),
/// creating the schema if absent and recording history in `<schema>._sqlx_migrations`.
pub async fn run_schema_migrator(
    pool: &PgPool,
    schema: &'static str,
    base: &Migrator,
) -> Result<(), PostgresPoolError> {
    let mut migrator = Migrator {
        migrations: base.migrations.clone(),
        ignore_missing: base.ignore_missing,
        locking: true,
        no_tx: base.no_tx,
        table_name: format!("{schema}._sqlx_migrations").into(),
        create_schemas: vec![std::borrow::Cow::Borrowed(schema)].into(),
    };
    migrator.set_ignore_missing(false);
    migrator
        .run(pool)
        .await
        .map_err(|source| PostgresPoolError::Migrate { schema, source })
}

/// Returns the PostgreSQL SQLSTATE code if `err` is a database error.
#[must_use]
pub fn sqlstate(err: &sqlx::Error) -> Option<std::borrow::Cow<'_, str>> {
    match err {
        sqlx::Error::Database(db) => db.code(),
        _ => None,
    }
}

/// Returns `true` when `err` is a PostgreSQL `SERIALIZABLE` conflict (`40001`)
/// or deadlock (`40P01`) that must be retried from the start of the transaction.
#[must_use]
pub fn is_retryable_serialization(err: &sqlx::Error) -> bool {
    matches!(sqlstate(err).as_deref(), Some("40001" | "40P01"))
}

/// Returns `true` when `err` is a PostgreSQL unique constraint violation (`23505`).
#[must_use]
pub fn is_unique_violation(err: &sqlx::Error) -> bool {
    matches!(sqlstate(err).as_deref(), Some("23505"))
}

/// Returns `true` when `err` is a PostgreSQL foreign key violation (`23503`).
#[must_use]
pub fn is_foreign_key_violation(err: &sqlx::Error) -> bool {
    matches!(sqlstate(err).as_deref(), Some("23503"))
}

/// Classifies a `sqlx::Error` for Trellis's shared retry/backoff loops.
#[must_use]
pub fn classify_sqlx_error(err: &sqlx::Error) -> Failure {
    match err {
        sqlx::Error::PoolTimedOut
        | sqlx::Error::PoolClosed
        | sqlx::Error::Io(_)
        | sqlx::Error::WorkerCrashed => Failure::Transient,
        sqlx::Error::Database(db) => match db.code().as_deref() {
            Some("40001" | "40P01" | "53300" | "55P03" | "57P01" | "57P02" | "57P03") => {
                Failure::Transient
            }
            Some(code) if code.starts_with("08") => Failure::Transient,
            Some("XX000" | "XX001" | "XX002") => Failure::Unusable,
            _ => Failure::Permanent,
        },
        _ => Failure::Permanent,
    }
}

/// Runs an async `SERIALIZABLE` PostgreSQL transaction, retrying the entire body
/// on SQLSTATE `40001` (`serialization_failure`) or `40P01` (`deadlock_detected`)
/// using the shared [`Backoff`] and [`LogLimit`].
///
/// The closure must perform no external side effects (no NATS publishes, no
/// filesystem writes, no unpersisted secret emission) because a retried attempt
/// runs the closure again from scratch.
pub async fn run_serializable_tx<T, E, F>(
    pool: &PgPool,
    op_name: &'static str,
    mut body: F,
) -> Result<T, E>
where
    E: From<sqlx::Error>,
    F: std::ops::AsyncFnMut(&mut Transaction<'_, sqlx::Postgres>) -> Result<T, E>,
{
    let mut backoff = Backoff::new(Duration::from_millis(5), Duration::from_millis(250));
    let mut log_limit = LogLimit::new(Duration::from_secs(10));
    let mut attempts: u32 = 0;

    loop {
        attempts = attempts.saturating_add(1);
        let mut conn = pool.acquire().await?;
        let mut tx = begin_serializable(&mut conn).await?;
        match body(&mut tx).await {
            Ok(value) => match tx.commit().await {
                Ok(()) => {
                    if log_limit.recovered() {
                        tracing::info!(
                            op = op_name,
                            attempts,
                            "serializable transaction succeeded after retry"
                        );
                    }
                    return Ok(value);
                }
                Err(commit_err) if is_retryable_serialization(&commit_err) && attempts < 32 => {
                    let delay = backoff.failed();
                    if let Some(held) = log_limit.admit() {
                        tracing::warn!(
                            op = op_name,
                            attempts,
                            held,
                            delay_ms = delay.as_millis() as u64,
                            error = %commit_err,
                            "retrying serializable transaction after commit conflict"
                        );
                    }
                    tokio::time::sleep(delay).await;
                }
                Err(commit_err) => return Err(commit_err.into()),
            },
            Err(err) => {
                let _ = tx.rollback().await;
                return Err(err);
            }
        }
    }
}

/// Runs a `SERIALIZABLE` transaction where the caller supplies a retry predicate
/// (for domain error enums that wrap `sqlx::Error`).
pub async fn run_serializable_tx_with<T, E, F, R>(
    pool: &PgPool,
    op_name: &'static str,
    is_retryable: R,
    mut body: F,
) -> Result<T, E>
where
    E: From<sqlx::Error>,
    R: Fn(&E) -> bool,
    F: std::ops::AsyncFnMut(&mut Transaction<'_, sqlx::Postgres>) -> Result<T, E>,
{
    let mut backoff = Backoff::new(Duration::from_millis(5), Duration::from_millis(250));
    let mut log_limit = LogLimit::new(Duration::from_secs(10));
    let mut attempts: u32 = 0;

    loop {
        attempts = attempts.saturating_add(1);
        let mut conn = pool.acquire().await?;
        let mut tx = begin_serializable(&mut conn).await?;
        match body(&mut tx).await {
            Ok(value) => match tx.commit().await {
                Ok(()) => {
                    if log_limit.recovered() {
                        tracing::info!(
                            op = op_name,
                            attempts,
                            "serializable transaction succeeded after retry"
                        );
                    }
                    return Ok(value);
                }
                Err(commit_err) if is_retryable_serialization(&commit_err) && attempts < 32 => {
                    let delay = backoff.failed();
                    if let Some(held) = log_limit.admit() {
                        tracing::warn!(
                            op = op_name,
                            attempts,
                            held,
                            delay_ms = delay.as_millis() as u64,
                            error = %commit_err,
                            "retrying serializable transaction after commit conflict"
                        );
                    }
                    tokio::time::sleep(delay).await;
                }
                Err(commit_err) => return Err(commit_err.into()),
            },
            Err(err) => {
                let _ = tx.rollback().await;
                if is_retryable(&err) && attempts < 32 {
                    let delay = backoff.failed();
                    if let Some(held) = log_limit.admit() {
                        tracing::warn!(
                            op = op_name,
                            attempts,
                            held,
                            delay_ms = delay.as_millis() as u64,
                            "retrying serializable transaction after statement conflict"
                        );
                    }
                    tokio::time::sleep(delay).await;
                    continue;
                }
                return Err(err);
            }
        }
    }
}

/// Starts a `SERIALIZABLE` PostgreSQL transaction on `conn`.
pub async fn begin_serializable<'c>(
    conn: &'c mut PgConnection,
) -> Result<Transaction<'c, sqlx::Postgres>, sqlx::Error> {
    let mut tx = conn.begin().await?;
    tx.execute("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE")
        .await?;
    Ok(tx)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redact_postgres_url_strips_inline_passwords_query_secrets_and_fragments() {
        let redacted = redact_postgres_url(
            "postgres://trellis:inline-secret@db.example.com:5432/trellis?sslmode=require&password=query-secret&sslpassword=key-secret&token=tok123&options=-c%20secret=1&application_name=trellis#frag-secret",
        );
        assert!(!redacted.contains("inline-secret"));
        assert!(!redacted.contains("query-secret"));
        assert!(!redacted.contains("key-secret"));
        assert!(!redacted.contains("tok123"));
        assert!(!redacted.contains("frag-secret"));
        assert!(redacted.contains("sslmode=require"));
        assert!(redacted.contains("application_name=trellis"));
        assert!(redacted.contains("REDACTED"));
    }

    #[test]
    fn redact_postgres_url_hides_unparseable_connection_strings() {
        let redacted = redact_postgres_url("host=db.example.com user=trellis password=kv-secret");
        assert_eq!(redacted, "<invalid-postgres-url>");
        assert!(!redacted.contains("kv-secret"));
    }

    #[test]
    fn pool_config_debug_and_invalid_url_error_never_leak_secrets() {
        let cfg = PostgresPoolConfig {
            url: "postgres://trellis:inline-pw@db.example.com:notaport/trellis?password=q-pw"
                .into(),
            password: Some("override-pw".into()),
            max_connections: 4,
            connect_timeout_ms: 5_000,
            statement_timeout_ms: 30_000,
            tls_mode: PostgresTlsMode::Require,
            ca_cert_file: None,
        };
        let debug = format!("{cfg:?}");
        assert!(!debug.contains("inline-pw"));
        assert!(!debug.contains("q-pw"));
        assert!(!debug.contains("override-pw"));

        let err = build_connect_options(&cfg).unwrap_err();
        let display = err.to_string();
        assert!(!display.contains("inline-pw"));
        assert!(!display.contains("q-pw"));
        assert!(!display.contains("override-pw"));
    }
}
