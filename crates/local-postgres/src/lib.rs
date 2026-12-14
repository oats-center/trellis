//! Managed PostgreSQL binary acquisition, verification, and cluster lifecycle
//! for `trellis-server --dev`, `xtask`, and Trellis test harnesses.

#[cfg(feature = "test-harness")]
pub mod test_harness;

use std::collections::BTreeMap;
use std::fs;
use std::io::{Read, Write};
use std::net::{IpAddr, Ipv4Addr, SocketAddr, TcpStream};
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

use flate2::read::GzDecoder;
use serde::Deserialize;
use sha2::{Digest, Sha256};
use tar::Archive;
use thiserror::Error;
use trellis_local_nats::ReservedPort;

/// Embedded pin manifest for `theseus-rs/postgresql-binaries`.
pub const POSTGRES_BINARIES_PIN_JSON: &str = include_str!("../postgres-binaries.json");

/// Default PostgreSQL superuser name for managed local clusters.
pub const DEFAULT_POSTGRES_USER: &str = "trellis";

/// Default PostgreSQL database name for managed local clusters.
pub const DEFAULT_POSTGRES_DB: &str = "trellis";

const DOWNLOAD_CONNECT_TIMEOUT: Duration = Duration::from_secs(30);
const DOWNLOAD_RESPONSE_TIMEOUT: Duration = Duration::from_secs(60);
const DOWNLOAD_GLOBAL_TIMEOUT: Duration = Duration::from_secs(600);
const STARTUP_TIMEOUT: Duration = Duration::from_secs(30);
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(30);

static INSTALL_LOCKS: OnceLock<Mutex<BTreeMap<PathBuf, std::sync::Arc<Mutex<()>>>>> =
    OnceLock::new();

/// Errors returned while locating, downloading, or running a managed PostgreSQL cluster.
#[derive(Debug, Error)]
pub enum LocalPostgresError {
    /// Host OS/architecture is not supported by the pinned PostgreSQL manifest.
    #[error("unsupported host for pinned PostgreSQL: {os}/{arch}")]
    UnsupportedHost {
        /// Operating system name.
        os: &'static str,
        /// CPU architecture name.
        arch: &'static str,
    },
    /// Requested PostgreSQL version is not present in the pin manifest.
    #[error("PostgreSQL version {version} is not pinned in postgres-binaries.json")]
    UnknownVersion {
        /// Requested version string.
        version: String,
    },
    /// Embedded pin manifest could not be parsed.
    #[error("failed to parse postgres-binaries.json: {0}")]
    InvalidManifest(#[from] serde_json::Error),
    /// Configured local PostgreSQL directory is missing required binaries.
    #[error("PostgreSQL directory {dir} is missing required executable {binary}")]
    MissingBinary {
        /// Configured PostgreSQL distribution root.
        dir: PathBuf,
        /// Missing binary path relative to `dir`.
        binary: &'static str,
    },
    /// HTTP download failed.
    #[error("failed to download PostgreSQL from {url}: {message}")]
    Download {
        /// Source URL.
        url: String,
        /// Error detail.
        message: String,
    },
    /// Downloaded archive did not match the pinned SHA-256 digest.
    #[error("SHA-256 mismatch for {url}: expected {expected}, got {actual}")]
    ChecksumMismatch {
        /// Source URL.
        url: String,
        /// Expected hex SHA-256 digest.
        expected: String,
        /// Observed hex SHA-256 digest.
        actual: String,
    },
    /// Filesystem I/O failed.
    #[error("I/O error at {path}: {source}")]
    Io {
        /// Path associated with the operation.
        path: PathBuf,
        /// Underlying OS error.
        #[source]
        source: std::io::Error,
    },
    /// Port reservation failed.
    #[error("failed to reserve TCP port for PostgreSQL: {0}")]
    Port(String),
    /// `initdb`, `createdb`, or `postgres` subprocess failed.
    #[error("PostgreSQL command `{program}` failed: {message}")]
    Command {
        /// Executable name.
        program: &'static str,
        /// Diagnostic detail.
        message: String,
    },
    /// PostgreSQL did not accept TCP connections before the deadline.
    #[error("PostgreSQL did not become ready on {addr} within {timeout:?}: {tail}")]
    ReadinessTimeout {
        /// Listen address.
        addr: SocketAddr,
        /// Configured timeout.
        timeout: Duration,
        /// Last lines of the PostgreSQL log, if available.
        tail: String,
    },
}

#[derive(Debug, Deserialize)]
struct PostgresPins {
    default_version: String,
    versions: BTreeMap<String, PostgresVersionPin>,
}

#[derive(Debug, Deserialize)]
struct PostgresVersionPin {
    sha256: BTreeMap<String, String>,
}

/// How to obtain the PostgreSQL distribution directory (`bin/`, `lib/`, `share/`).
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PostgresBinarySource {
    /// Use an already-extracted PostgreSQL distribution directory (e.g. from `--local-postgres`
    /// or `TRELLIS_TEST_POSTGRES_DIR`).
    Dir(PathBuf),
    /// Download and SHA-256 verify a pinned release from `theseus-rs/postgresql-binaries`.
    DownloadPinned {
        /// Explicit pinned version (`18.7.0` or `19.0.0`), or `None` for `default_version`.
        version: Option<String>,
    },
}

/// A verified PostgreSQL distribution directory on disk.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PostgresDistribution {
    root: PathBuf,
}

impl PostgresDistribution {
    /// Resolves a PostgreSQL distribution from `TRELLIS_TEST_POSTGRES_DIR` if set,
    /// otherwise downloads the pinned version into the default cache directory.
    pub fn ensure_default() -> Result<Self, LocalPostgresError> {
        if let Some(dir) = std::env::var_os("TRELLIS_TEST_POSTGRES_DIR")
            .filter(|v| !v.is_empty())
            .map(PathBuf::from)
        {
            return Self::from_dir(dir);
        }
        let version = std::env::var("TRELLIS_TEST_POSTGRES_VERSION")
            .ok()
            .filter(|v| !v.trim().is_empty());
        Self::ensure(
            &PostgresBinarySource::DownloadPinned { version },
            &default_cache_dir(),
        )
    }

    /// Validates an existing PostgreSQL distribution directory.
    pub fn from_dir(dir: PathBuf) -> Result<Self, LocalPostgresError> {
        let canonical = fs::canonicalize(&dir).map_err(|source| LocalPostgresError::Io {
            path: dir.clone(),
            source,
        })?;
        for binary in ["bin/postgres", "bin/initdb", "bin/pg_isready"] {
            let path = canonical.join(binary);
            if !is_executable_file(&path) {
                return Err(LocalPostgresError::MissingBinary {
                    dir: canonical,
                    binary,
                });
            }
        }
        Ok(Self { root: canonical })
    }

    /// Resolves `source`, downloading and verifying into `cache_dir` when needed.
    pub fn ensure(
        source: &PostgresBinarySource,
        cache_dir: &Path,
    ) -> Result<Self, LocalPostgresError> {
        match source {
            PostgresBinarySource::Dir(dir) => Self::from_dir(dir.clone()),
            PostgresBinarySource::DownloadPinned { version } => {
                download_pinned(version.as_deref(), cache_dir)
            }
        }
    }

    /// Root directory of the PostgreSQL distribution.
    #[must_use]
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Path to `bin/postgres`.
    #[must_use]
    pub fn postgres_bin(&self) -> PathBuf {
        self.root.join("bin/postgres")
    }

    /// Path to `bin/initdb`.
    #[must_use]
    pub fn initdb_bin(&self) -> PathBuf {
        self.root.join("bin/initdb")
    }

    /// Path to `bin/pg_isready`.
    #[must_use]
    pub fn pg_isready_bin(&self) -> PathBuf {
        self.root.join("bin/pg_isready")
    }

    /// Path to `bin/createdb`.
    #[must_use]
    pub fn createdb_bin(&self) -> PathBuf {
        self.root.join("bin/createdb")
    }

    /// Path to `lib` for shared library resolution (`LD_LIBRARY_PATH` / `DYLD_LIBRARY_PATH`).
    #[must_use]
    pub fn lib_dir(&self) -> PathBuf {
        self.root.join("lib")
    }

    /// Applies `LD_LIBRARY_PATH` / `DYLD_LIBRARY_PATH` to a child command so `theseus-rs`
    /// PostgreSQL binaries always find their bundled `libpq` and ICU libraries.
    pub fn apply_env(&self, command: &mut Command) {
        let lib = self.lib_dir();
        if lib.is_dir() {
            #[cfg(target_os = "macos")]
            let key = "DYLD_LIBRARY_PATH";
            #[cfg(not(target_os = "macos"))]
            let key = "LD_LIBRARY_PATH";
            let value = match std::env::var_os(key) {
                Some(existing) if !existing.is_empty() => {
                    let mut combined = lib.into_os_string();
                    combined.push(":");
                    combined.push(existing);
                    combined
                }
                _ => lib.into_os_string(),
            };
            command.env(key, value);
        }
    }
}

/// Options for starting a managed local PostgreSQL cluster.
#[derive(Clone, Debug)]
pub struct ManagedPostgresOptions {
    /// Directory where `PGDATA` is initialized and stored.
    pub data_dir: PathBuf,
    /// Log file path for `postgres` stdout/stderr.
    pub log_file: PathBuf,
    /// Superuser name (`trellis` by default).
    pub user: String,
    /// Initial application database to create (`trellis` by default).
    pub database: String,
    /// Optional password; when set, `initdb` configures `scram-sha-256`, otherwise `trust`
    /// on loopback `127.0.0.1`.
    pub password: Option<String>,
    /// Explicit TCP port to bind on `127.0.0.1`, or `None` to reserve an automatic port.
    pub port: Option<u16>,
    /// Whether this cluster is an ephemeral test cluster (`fsync = off` for speed).
    /// Always `false` for `trellis-server --dev`.
    pub ephemeral_test: bool,
    /// Put the `postgres` child in its own process group and ask Linux to send `SIGTERM`
    /// if the parent exits unexpectedly.
    pub isolated_process_group: bool,
    /// Maximum connections (`200` by default).
    pub max_connections: u32,
}

impl ManagedPostgresOptions {
    /// Creates options for a persistent local `--dev` PostgreSQL cluster (`fsync = on`).
    #[must_use]
    pub fn dev(data_dir: PathBuf, log_file: PathBuf) -> Self {
        Self {
            data_dir,
            log_file,
            user: DEFAULT_POSTGRES_USER.to_string(),
            database: DEFAULT_POSTGRES_DB.to_string(),
            password: None,
            port: None,
            ephemeral_test: false,
            isolated_process_group: true,
            max_connections: 200,
        }
    }

    /// Creates options for an ephemeral test cluster (`fsync = off`).
    #[must_use]
    pub fn ephemeral(data_dir: PathBuf, log_file: PathBuf) -> Self {
        Self {
            data_dir,
            log_file,
            user: DEFAULT_POSTGRES_USER.to_string(),
            database: DEFAULT_POSTGRES_DB.to_string(),
            password: None,
            port: None,
            ephemeral_test: true,
            isolated_process_group: true,
            max_connections: 200,
        }
    }
}

/// A running managed PostgreSQL server process.
pub struct ManagedPostgresServer {
    distribution: PostgresDistribution,
    data_dir: PathBuf,
    log_file: PathBuf,
    port: u16,
    user: String,
    database: String,
    password: Option<String>,
    _reserved_port: Option<ReservedPort>,
    child: Option<Child>,
}

impl std::fmt::Debug for ManagedPostgresServer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ManagedPostgresServer")
            .field("data_dir", &self.data_dir)
            .field("port", &self.port)
            .field("user", &self.user)
            .field("database", &self.database)
            .finish_non_exhaustive()
    }
}

impl ManagedPostgresServer {
    /// Initializes `data_dir` if empty and starts PostgreSQL on `127.0.0.1:<port>`.
    pub fn start(
        distribution: PostgresDistribution,
        options: ManagedPostgresOptions,
    ) -> Result<Self, LocalPostgresError> {
        let reserved = if options.port.is_none() {
            Some(ReservedPort::reserve().map_err(|err| LocalPostgresError::Port(err.to_string()))?)
        } else {
            None
        };
        let port = options
            .port
            .unwrap_or_else(|| reserved.as_ref().map_or(5432, ReservedPort::port));

        let pg_version_file = options.data_dir.join("PG_VERSION");
        let fresh_init = !pg_version_file.exists();
        if fresh_init {
            fs::create_dir_all(&options.data_dir).map_err(|source| LocalPostgresError::Io {
                path: options.data_dir.clone(),
                source,
            })?;
            run_initdb(&distribution, &options)?;
        }
        write_trellis_conf(&options.data_dir, port, &options)?;

        if let Some(parent) = options.log_file.parent() {
            fs::create_dir_all(parent).map_err(|source| LocalPostgresError::Io {
                path: parent.to_path_buf(),
                source,
            })?;
        }
        let log_out = fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&options.log_file)
            .map_err(|source| LocalPostgresError::Io {
                path: options.log_file.clone(),
                source,
            })?;
        let log_err = log_out
            .try_clone()
            .map_err(|source| LocalPostgresError::Io {
                path: options.log_file.clone(),
                source,
            })?;

        let mut command = Command::new(distribution.postgres_bin());
        command
            .arg("-D")
            .arg(&options.data_dir)
            .stdin(Stdio::null())
            .stdout(Stdio::from(log_out))
            .stderr(Stdio::from(log_err));
        distribution.apply_env(&mut command);

        let isolated = options.isolated_process_group;
        // SAFETY: `pre_exec` only calls async-signal-safe `setpgid` / `prctl`.
        unsafe {
            command.pre_exec(move || {
                if isolated {
                    if libc::setpgid(0, 0) != 0 {
                        return Err(std::io::Error::last_os_error());
                    }
                    #[cfg(target_os = "linux")]
                    {
                        if libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGTERM) != 0 {
                            return Err(std::io::Error::last_os_error());
                        }
                    }
                }
                Ok(())
            });
        }

        let child = command.spawn().map_err(|source| LocalPostgresError::Io {
            path: distribution.postgres_bin(),
            source,
        })?;

        let mut server = Self {
            distribution,
            data_dir: options.data_dir,
            log_file: options.log_file,
            port,
            user: options.user,
            database: options.database,
            password: options.password,
            _reserved_port: reserved,
            child: Some(child),
        };

        if let Err(err) = server.wait_ready() {
            let _ = server.stop();
            return Err(err);
        }

        if fresh_init && server.database != "postgres" {
            if let Err(err) = server.ensure_database(&server.database) {
                let _ = server.stop();
                return Err(err);
            }
        }

        Ok(server)
    }

    /// TCP port PostgreSQL is listening on (`127.0.0.1`).
    #[must_use]
    pub const fn port(&self) -> u16 {
        self.port
    }

    /// Superuser name.
    #[must_use]
    pub fn user(&self) -> &str {
        &self.user
    }

    /// Application database name.
    #[must_use]
    pub fn database(&self) -> &str {
        &self.database
    }

    /// Connection URL without embedded password (for `[storage] url`).
    #[must_use]
    pub fn url_without_password(&self) -> String {
        format!(
            "postgres://{}@127.0.0.1:{}/{}",
            self.user, self.port, self.database
        )
    }

    /// Connection URL with password if configured, for direct `sqlx` connections.
    #[must_use]
    pub fn connection_url(&self, database: &str) -> String {
        match &self.password {
            Some(pass) => format!(
                "postgres://{}:{}@127.0.0.1:{}/{}",
                self.user, pass, self.port, database
            ),
            None => format!(
                "postgres://{}@127.0.0.1:{}/{}",
                self.user, self.port, database
            ),
        }
    }

    /// OS process ID of the running postmaster, if still alive.
    #[must_use]
    pub fn pid(&self) -> Option<u32> {
        self.child.as_ref().map(Child::id)
    }

    /// Creates a database inside this cluster using `createdb`.
    pub fn ensure_database(&self, name: &str) -> Result<(), LocalPostgresError> {
        let mut command = Command::new(self.distribution.createdb_bin());
        command
            .arg("-h")
            .arg("127.0.0.1")
            .arg("-p")
            .arg(self.port.to_string())
            .arg("-U")
            .arg(&self.user)
            .arg(name);
        if let Some(pass) = &self.password {
            command.env("PGPASSWORD", pass);
        }
        self.distribution.apply_env(&mut command);
        let output = command.output().map_err(|source| LocalPostgresError::Io {
            path: self.distribution.createdb_bin(),
            source,
        })?;
        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            if !stderr.contains("already exists") {
                return Err(LocalPostgresError::Command {
                    program: "createdb",
                    message: stderr.trim().to_string(),
                });
            }
        }
        Ok(())
    }

    fn wait_ready(&mut self) -> Result<(), LocalPostgresError> {
        let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), self.port);
        let deadline = Instant::now() + STARTUP_TIMEOUT;
        while Instant::now() < deadline {
            if let Some(child) = self.child.as_mut() {
                if let Ok(Some(status)) = child.try_wait() {
                    return Err(LocalPostgresError::Command {
                        program: "postgres",
                        message: format!(
                            "exited early with {status}: {}",
                            tail_log(&self.log_file)
                        ),
                    });
                }
            }
            if TcpStream::connect_timeout(&addr, Duration::from_millis(200)).is_ok() {
                let mut check = Command::new(self.distribution.pg_isready_bin());
                check
                    .arg("-h")
                    .arg("127.0.0.1")
                    .arg("-p")
                    .arg(self.port.to_string())
                    .arg("-U")
                    .arg(&self.user)
                    .arg("-q");
                self.distribution.apply_env(&mut check);
                if check.status().is_ok_and(|s| s.success()) {
                    return Ok(());
                }
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        Err(LocalPostgresError::ReadinessTimeout {
            addr,
            timeout: STARTUP_TIMEOUT,
            tail: tail_log(&self.log_file),
        })
    }

    /// Request fast shutdown, then let PostgreSQL stop its own children if
    /// the checkpoint stalls. An immediate shutdown requires recovery on restart.
    pub fn stop(&mut self) -> Result<(), LocalPostgresError> {
        let Some(mut child) = self.child.take() else {
            return Ok(());
        };
        let pid = child.id() as libc::pid_t;
        // Reserve the end of the shutdown budget for PostgreSQL's immediate
        // shutdown. The postmaster gives children five seconds before killing
        // stragglers. Killing only the postmaster can strand shared memory.
        let deadline = Instant::now() + SHUTDOWN_TIMEOUT;
        for (signal, until) in [
            (libc::SIGINT, deadline - Duration::from_secs(6)),
            (libc::SIGQUIT, deadline),
        ] {
            // SAFETY: the owned child has not been reaped.
            unsafe {
                libc::kill(pid, signal);
            }
            loop {
                if child
                    .try_wait()
                    .map_err(|source| LocalPostgresError::Io {
                        path: self.data_dir.clone(),
                        source,
                    })?
                    .is_some()
                {
                    return Ok(());
                }
                if Instant::now() >= until {
                    break;
                }
                std::thread::sleep(Duration::from_millis(50));
            }
        }
        let _ = child.kill();
        let _ = child.wait();
        Err(LocalPostgresError::Command {
            program: "postgres",
            message: format!(
                "forced shutdown after {SHUTDOWN_TIMEOUT:?}: {}",
                tail_log(&self.log_file)
            ),
        })
    }
}

impl Drop for ManagedPostgresServer {
    fn drop(&mut self) {
        let _ = self.stop();
    }
}

fn run_initdb(
    distribution: &PostgresDistribution,
    options: &ManagedPostgresOptions,
) -> Result<(), LocalPostgresError> {
    let mut command = Command::new(distribution.initdb_bin());
    command
        .arg("-D")
        .arg(&options.data_dir)
        .arg("-U")
        .arg(&options.user)
        .arg("--encoding=UTF8")
        .arg("--locale=C")
        .arg("--no-instructions")
        .arg("-c")
        .arg("dynamic_shared_memory_type=mmap");
    if options.ephemeral_test {
        command.arg("--no-sync").arg("--wal-segsize=1");
    }

    let mut pwfile_guard = None;
    if let Some(password) = &options.password {
        let mut pwfile =
            tempfile::NamedTempFile::new().map_err(|source| LocalPostgresError::Io {
                path: options.data_dir.clone(),
                source,
            })?;
        fs::set_permissions(pwfile.path(), fs::Permissions::from_mode(0o600)).map_err(
            |source| LocalPostgresError::Io {
                path: pwfile.path().to_path_buf(),
                source,
            },
        )?;
        writeln!(pwfile, "{password}").map_err(|source| LocalPostgresError::Io {
            path: pwfile.path().to_path_buf(),
            source,
        })?;
        command
            .arg("--auth=scram-sha-256")
            .arg(format!("--pwfile={}", pwfile.path().display()));
        pwfile_guard = Some(pwfile);
    } else {
        command.arg("--auth=trust");
    }

    distribution.apply_env(&mut command);
    let output = command.output().map_err(|source| LocalPostgresError::Io {
        path: distribution.initdb_bin(),
        source,
    })?;
    drop(pwfile_guard);

    if !output.status.success() {
        return Err(LocalPostgresError::Command {
            program: "initdb",
            message: String::from_utf8_lossy(&output.stderr).trim().to_string(),
        });
    }
    Ok(())
}

fn write_trellis_conf(
    data_dir: &Path,
    port: u16,
    options: &ManagedPostgresOptions,
) -> Result<(), LocalPostgresError> {
    let conf_path = data_dir.join("postgresql.auto.conf");
    let fsync = if options.ephemeral_test { "off" } else { "on" };
    let synchronous_commit = if options.ephemeral_test { "off" } else { "on" };
    let memory_and_wal = if options.ephemeral_test {
        "shared_buffers = '16MB'\n\
         work_mem = '2MB'\n\
         maintenance_work_mem = '16MB'\n\
         min_wal_size = '4MB'\n\
         max_wal_size = '128MB'\n\
         checkpoint_timeout = '1h'\n\
         autovacuum = off\n"
    } else {
        "shared_buffers = '16MB'\n\
         max_wal_size = '64MB'\n"
    };
    let contents = format!(
        "# Managed by trellis-local-postgres\n\
         listen_addresses = '127.0.0.1'\n\
         port = {port}\n\
         unix_socket_directories = ''\n\
         max_connections = {max_connections}\n\
         dynamic_shared_memory_type = mmap\n\
         {memory_and_wal}\
         wal_level = minimal\n\
         max_wal_senders = 0\n\
         fsync = {fsync}\n\
         synchronous_commit = {synchronous_commit}\n\
         full_page_writes = {fsync}\n\
         logging_collector = off\n",
        max_connections = options.max_connections,
    );
    fs::write(&conf_path, contents).map_err(|source| LocalPostgresError::Io {
        path: conf_path,
        source,
    })
}

/// Default cache root for pinned PostgreSQL binaries
/// (`$TRELLIS_CACHE_DIR/postgres` or `~/.cache/trellis/postgres`).
#[must_use]
pub fn default_cache_dir() -> PathBuf {
    if let Some(dir) = std::env::var_os("TRELLIS_CACHE_DIR").filter(|v| !v.is_empty()) {
        return PathBuf::from(dir).join("postgres");
    }
    if let Some(dir) = std::env::var_os("XDG_CACHE_HOME").filter(|v| !v.is_empty()) {
        return PathBuf::from(dir).join("trellis/postgres");
    }
    if let Some(home) = std::env::var_os("HOME").filter(|v| !v.is_empty()) {
        #[cfg(target_os = "macos")]
        return PathBuf::from(home).join("Library/Caches/trellis/postgres");
        #[cfg(not(target_os = "macos"))]
        return PathBuf::from(home).join(".cache/trellis/postgres");
    }
    PathBuf::from(".cache/trellis/postgres")
}

fn host_target() -> Result<&'static str, LocalPostgresError> {
    match (std::env::consts::OS, std::env::consts::ARCH) {
        ("linux", "x86_64") => Ok("x86_64-unknown-linux-gnu"),
        ("linux", "aarch64") => Ok("aarch64-unknown-linux-gnu"),
        ("macos", "x86_64") => Ok("x86_64-apple-darwin"),
        ("macos", "aarch64") => Ok("aarch64-apple-darwin"),
        (os, arch) => Err(LocalPostgresError::UnsupportedHost { os, arch }),
    }
}

fn download_pinned(
    requested_version: Option<&str>,
    cache_dir: &Path,
) -> Result<PostgresDistribution, LocalPostgresError> {
    let pins: PostgresPins = serde_json::from_str(POSTGRES_BINARIES_PIN_JSON)?;
    let version = requested_version.unwrap_or(&pins.default_version);
    let version_pin =
        pins.versions
            .get(version)
            .ok_or_else(|| LocalPostgresError::UnknownVersion {
                version: version.to_string(),
            })?;
    let target = host_target()?;
    let expected = version_pin
        .sha256
        .get(target)
        .ok_or(LocalPostgresError::UnsupportedHost {
            os: std::env::consts::OS,
            arch: std::env::consts::ARCH,
        })?;

    fs::create_dir_all(cache_dir).map_err(|source| LocalPostgresError::Io {
        path: cache_dir.to_path_buf(),
        source,
    })?;
    let version_dir = cache_dir.join(version);
    if version_dir.is_dir()
        && fs::read_to_string(version_dir.join(".trellis-postgres-sha256"))
            .ok()
            .is_some_and(|s| s.trim() == expected)
    {
        if let Ok(dist) = PostgresDistribution::from_dir(version_dir) {
            return Ok(dist);
        }
    }
    let install_dir = cache_dir.join(format!("postgresql-{version}-{target}"));
    let marker = install_dir.join(".trellis-postgres-sha256");

    let lock = {
        let map = INSTALL_LOCKS.get_or_init(|| Mutex::new(BTreeMap::new()));
        let mut guard = map.lock().unwrap_or_else(|e| e.into_inner());
        guard
            .entry(install_dir.clone())
            .or_insert_with(|| std::sync::Arc::new(Mutex::new(())))
            .clone()
    };
    let _guard = lock.lock().unwrap_or_else(|e| e.into_inner());

    if install_dir.is_dir()
        && fs::read_to_string(&marker)
            .ok()
            .is_some_and(|s| s.trim() == expected)
    {
        if let Ok(dist) = PostgresDistribution::from_dir(install_dir.clone()) {
            return Ok(dist);
        }
    }

    let archive_path = cache_dir.join(format!("postgresql-{version}-{target}.tar.gz"));
    let url = format!(
        "https://github.com/theseus-rs/postgresql-binaries/releases/download/{version}/postgresql-{version}-{target}.tar.gz"
    );

    let archive_valid = archive_path.is_file()
        && sha256_file(&archive_path)
            .ok()
            .is_some_and(|actual| actual == *expected);

    if !archive_valid {
        let tmp_archive = cache_dir.join(format!(
            ".postgresql-{version}-{target}.{}.tar.gz.part",
            std::process::id()
        ));
        let agent = ureq::Agent::config_builder()
            .timeout_connect(Some(DOWNLOAD_CONNECT_TIMEOUT))
            .timeout_recv_response(Some(DOWNLOAD_RESPONSE_TIMEOUT))
            .timeout_global(Some(DOWNLOAD_GLOBAL_TIMEOUT))
            .build()
            .new_agent();
        let response = agent
            .get(&url)
            .call()
            .map_err(|err| LocalPostgresError::Download {
                url: url.clone(),
                message: err.to_string(),
            })?;
        let mut reader = response.into_body().into_reader();
        let mut file = fs::File::create(&tmp_archive).map_err(|source| LocalPostgresError::Io {
            path: tmp_archive.clone(),
            source,
        })?;
        let mut hasher = Sha256::new();
        let mut buf = [0_u8; 64 * 1024];
        loop {
            let n = reader
                .read(&mut buf)
                .map_err(|source| LocalPostgresError::Io {
                    path: tmp_archive.clone(),
                    source,
                })?;
            if n == 0 {
                break;
            }
            hasher.update(&buf[..n]);
            file.write_all(&buf[..n])
                .map_err(|source| LocalPostgresError::Io {
                    path: tmp_archive.clone(),
                    source,
                })?;
        }
        file.flush().map_err(|source| LocalPostgresError::Io {
            path: tmp_archive.clone(),
            source,
        })?;
        drop(file);
        let actual = hex_lower(&hasher.finalize());
        if actual != *expected {
            let _ = fs::remove_file(&tmp_archive);
            return Err(LocalPostgresError::ChecksumMismatch {
                url,
                expected: expected.clone(),
                actual,
            });
        }
        fs::rename(&tmp_archive, &archive_path).map_err(|source| LocalPostgresError::Io {
            path: archive_path.clone(),
            source,
        })?;
    }

    let stage_dir = tempfile::Builder::new()
        .prefix(".pg-extract-")
        .tempdir_in(cache_dir)
        .map_err(|source| LocalPostgresError::Io {
            path: cache_dir.to_path_buf(),
            source,
        })?;
    let archive_file = fs::File::open(&archive_path).map_err(|source| LocalPostgresError::Io {
        path: archive_path.clone(),
        source,
    })?;
    let decoder = GzDecoder::new(archive_file);
    let mut archive = Archive::new(decoder);
    archive
        .unpack(stage_dir.path())
        .map_err(|source| LocalPostgresError::Io {
            path: stage_dir.path().to_path_buf(),
            source,
        })?;

    let extracted_root =
        find_extracted_root(stage_dir.path()).ok_or_else(|| LocalPostgresError::MissingBinary {
            dir: stage_dir.path().to_path_buf(),
            binary: "bin/postgres",
        })?;

    let staged_final = cache_dir.join(format!(
        ".postgresql-{version}-{target}.stage.{}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&staged_final);
    fs::rename(&extracted_root, &staged_final).map_err(|source| LocalPostgresError::Io {
        path: staged_final.clone(),
        source,
    })?;
    fs::write(
        staged_final.join(".trellis-postgres-sha256"),
        format!("{expected}\n"),
    )
    .map_err(|source| LocalPostgresError::Io {
        path: staged_final.join(".trellis-postgres-sha256"),
        source,
    })?;

    if install_dir.exists() {
        let _ = fs::remove_dir_all(&install_dir);
    }
    fs::rename(&staged_final, &install_dir).map_err(|source| LocalPostgresError::Io {
        path: install_dir.clone(),
        source,
    })?;

    PostgresDistribution::from_dir(install_dir)
}

fn find_extracted_root(dir: &Path) -> Option<PathBuf> {
    if is_executable_file(&dir.join("bin/postgres")) {
        return Some(dir.to_path_buf());
    }
    for entry in fs::read_dir(dir).ok()?.flatten() {
        let path = entry.path();
        if path.is_dir() && is_executable_file(&path.join("bin/postgres")) {
            return Some(path);
        }
    }
    None
}

fn is_executable_file(path: &Path) -> bool {
    fs::metadata(path)
        .map(|meta| meta.is_file() && (meta.mode() & 0o111 != 0))
        .unwrap_or(false)
}

fn sha256_file(path: &Path) -> Result<String, LocalPostgresError> {
    let mut file = fs::File::open(path).map_err(|source| LocalPostgresError::Io {
        path: path.to_path_buf(),
        source,
    })?;
    let mut hasher = Sha256::new();
    let mut buf = [0_u8; 64 * 1024];
    loop {
        let n = file
            .read(&mut buf)
            .map_err(|source| LocalPostgresError::Io {
                path: path.to_path_buf(),
                source,
            })?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(hex_lower(&hasher.finalize()))
}

fn hex_lower(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        use std::fmt::Write as _;
        let _ = write!(&mut out, "{b:02x}");
    }
    out
}

fn tail_log(path: &Path) -> String {
    let Ok(contents) = fs::read_to_string(path) else {
        return String::new();
    };
    let lines: Vec<&str> = contents.lines().collect();
    let start = lines.len().saturating_sub(20);
    lines[start..].join("\n")
}
