//! Production runtime hosting, isolated bootstrap, and managed broker ownership.

use std::net::UdpSocket;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use crate::distribution::{Distribution, NativeSource};
use crate::process::Process;
use std::process::{Command, Stdio};
use trellis_rs::generated::{AppRequestDescriptor, ParticipantDescriptor};

use crate::admin::{AdminSession, ADMIN_USERNAME};
use crate::error::{TrellisTestError, TrellisTestErrorKind, TrellisTestStage};
use crate::identity::{
    TestClientIdentity, TestRegisteredNativeClient, TestServiceIdentity, TestUserIdentity,
};
use crate::sandbox::{
    create_private_dir, ensure_supported_platform, PortLease, PortSet, Sandbox, WorkdirRetention,
};

/// Where the real managed NATS executable comes from.
#[derive(Clone, Debug)]
pub enum NatsSource {
    /// Use an explicit NATS executable path.
    Path(PathBuf),
    /// Resolve `nats-server` from the caller's `PATH`.
    PathLookup,
    /// Download and verify the production pinned NATS release.
    DownloadPinned,
}

/// Startup, request, and shutdown budgets for a runtime.
#[derive(Clone, Copy, Debug)]
pub struct TestTimeouts {
    /// Overall deadline for `start`.
    pub startup: Duration,
    /// Deadline for one public install/registration operation.
    pub request: Duration,
    /// Overall deadline for cooperative runtime shutdown.
    pub shutdown: Duration,
}

impl Default for TestTimeouts {
    fn default() -> Self {
        Self {
            startup: Duration::from_secs(120),
            request: Duration::from_secs(30),
            shutdown: Duration::from_secs(30),
        }
    }
}

/// Consuming builder for production Trellis and NATS processes.
#[derive(Clone)]
pub struct TrellisTestRuntimeBuilder {
    nats: Option<NatsSource>,
    native: Option<NativeSource>,
    workdir_parent: Option<PathBuf>,
    retention: WorkdirRetention,
    timeouts: TestTimeouts,
    timeouts_explicit: bool,
    nats_websocket_only: bool,
    admin_username: Option<String>,
    admin_password: Option<String>,
    issuer_activation_delay: Option<Duration>,
    jetstream_max_file_store: Option<u64>,
}

impl Default for TrellisTestRuntimeBuilder {
    fn default() -> Self {
        Self {
            nats: None,
            native: None,
            workdir_parent: None,
            retention: WorkdirRetention::OnFailure,
            timeouts: TestTimeouts::default(),
            timeouts_explicit: false,
            nats_websocket_only: false,
            admin_username: None,
            admin_password: None,
            issuer_activation_delay: None,
            jetstream_max_file_store: None,
        }
    }
}

impl TrellisTestRuntimeBuilder {
    /// Select production CLI and server paths, or verified release acquisition.
    #[must_use]
    pub fn native(mut self, source: NativeSource) -> Self {
        self.native = Some(source);
        self
    }
    /// Selects where the managed NATS executable comes from.
    #[must_use]
    pub fn nats(mut self, source: NatsSource) -> Self {
        self.nats = Some(source);
        self
    }
    /// Sets the parent directory for the sandbox.
    #[must_use]
    pub fn workdir_parent(mut self, path: impl Into<PathBuf>) -> Self {
        self.workdir_parent = Some(path.into());
        self
    }
    /// Sets the work-directory retention policy.
    #[must_use]
    pub fn retention(mut self, policy: WorkdirRetention) -> Self {
        self.retention = policy;
        self
    }
    /// Overrides the default timeouts.
    #[must_use]
    pub fn timeouts(mut self, timeouts: TestTimeouts) -> Self {
        self.timeouts = timeouts;
        self.timeouts_explicit = true;
        self
    }
    /// Advertises only the NATS WebSocket, as a Trellis that keeps native NATS
    /// private does, so every client connects over WebSocket.
    #[must_use]
    pub fn nats_websocket_only(mut self) -> Self {
        self.nats_websocket_only = true;
        self
    }
    /// Pins the sandbox administrator's local username; defaults to `trellis-testkit-admin`.
    #[must_use]
    pub fn admin_username(mut self, username: impl Into<String>) -> Self {
        self.admin_username = Some(username.into());
        self
    }
    /// Pins the sandbox-only administrator password; defaults to a fresh random value.
    #[must_use]
    pub fn admin_password(mut self, password: impl Into<String>) -> Self {
        self.admin_password = Some(password.into());
        self
    }
    /// Sets `auth.authorization.issuer_activation_delay_seconds`, how long a
    /// rotated-in issuer key is announced before Trellis signs with it. Whole
    /// seconds, at least one; defaults to the server's own default.
    #[must_use]
    pub fn issuer_activation_delay(mut self, delay: Duration) -> Self {
        self.issuer_activation_delay = Some(delay);
        self
    }
    /// Sets the broker's JetStream `max_file_store`, the file storage it lets
    /// all streams use and reserve, as a small host's broker computes from
    /// its free disk. Unset, NATS sizes it from the sandbox's disk.
    #[must_use]
    pub fn jetstream_max_file_store(mut self, bytes: u64) -> Self {
        self.jetstream_max_file_store = Some(bytes);
        self
    }

    /// Starts isolated production executables, acquiring pinned releases when needed.
    ///
    /// # Errors
    /// Returns invalid-input, bootstrap, broker, runtime, or authentication failures.
    pub async fn start(self) -> Result<TrellisTestRuntime, TrellisTestError> {
        ensure_supported_platform()?;
        let source =
            self.nats
                .clone()
                .unwrap_or_else(|| match std::env::var_os("TRELLIS_TEST_NATS_BIN") {
                    Some(path) if !path.is_empty() => NatsSource::Path(path.into()),
                    _ => NatsSource::DownloadPinned,
                });
        let timeouts = if !self.timeouts_explicit && matches!(source, NatsSource::DownloadPinned) {
            TestTimeouts {
                startup: Duration::from_secs(600),
                ..self.timeouts
            }
        } else {
            self.timeouts
        };
        validate_timeouts(&timeouts)?;
        let username = self.admin_username.as_deref().unwrap_or(ADMIN_USERNAME);
        let password = self
            .admin_password
            .clone()
            .unwrap_or_else(generate_password);
        validate_admin_credentials(username, &password)?;
        let parent = self
            .workdir_parent
            .clone()
            .unwrap_or_else(std::env::temp_dir);
        let sandbox = Sandbox::create(&parent, self.retention)?;
        let workdir = sandbox.root().to_owned();
        match tokio::time::timeout(
            timeouts.startup,
            // Startup is a large state machine; on the heap it leaves the
            // caller's future and stack frames small.
            Box::pin(start_once(
                sandbox,
                source,
                self.native,
                timeouts,
                username,
                &password,
                ServerSettings {
                    websocket_only: self.nats_websocket_only,
                    issuer_activation_delay: self.issuer_activation_delay,
                    jetstream_max_file_store: self.jetstream_max_file_store,
                },
            )),
        )
        .await
        {
            Ok(result) => result.map_err(|error| error.with_workdir(workdir)),
            Err(_) => Err(TrellisTestError::new(
                TrellisTestErrorKind::Timeout,
                TrellisTestStage::RuntimeStart,
                "startup exceeded its deadline",
            )
            .with_workdir(workdir)),
        }
    }
}

/// Also owns partially initialized resources when startup or shutdown is cancelled.
struct Infrastructure {
    sandbox: Option<Sandbox>,
    postgres: Option<Process>,
    nats: Option<Process>,
    port_ownership: Option<[UdpSocket; 5]>,
    server: Option<Process>,
    starting: bool,
}

impl Infrastructure {
    fn mark_failed(&mut self) {
        if let Some(sandbox) = self.sandbox.as_mut() {
            sandbox.mark_failed();
        }
    }
    async fn shutdown(&mut self, timeout: Duration) -> Result<(), TrellisTestError> {
        if self.starting {
            self.mark_failed();
        }
        let deadline = Instant::now() + timeout;
        let mut failure = None;
        if let Some(server) = self.server.as_mut() {
            if let Err(error) = server
                .stop(deadline.saturating_duration_since(Instant::now()))
                .await
            {
                failure = Some(error);
            }
        }
        self.server = None;
        if let Some(nats) = self.nats.as_mut() {
            if let Err(error) = nats
                .stop(deadline.saturating_duration_since(Instant::now()))
                .await
            {
                failure = Some(merge_failure(failure, error));
            }
        }
        self.nats = None;
        if let Some(postgres) = self.postgres.as_mut() {
            if let Err(error) = postgres
                .stop_with_signal(
                    deadline.saturating_duration_since(Instant::now()),
                    libc::SIGINT,
                )
                .await
            {
                failure = Some(merge_failure(failure, error));
            }
        }
        self.postgres = None;
        if failure.is_some() {
            self.mark_failed();
        }
        let workdir = self
            .sandbox
            .as_ref()
            .map(|sandbox| sandbox.root().to_path_buf());
        if let Some(sandbox) = self.sandbox.as_mut() {
            if let Some(error) = sandbox.cleanup() {
                failure = Some(merge_failure(failure, error));
            }
        }
        self.sandbox = None;
        self.port_ownership = None;
        failure
            .map(|error| match workdir {
                Some(workdir) if error.workdir().is_none() => error.with_workdir(workdir),
                _ => error,
            })
            .map_or(Ok(()), Err)
    }
}

impl Drop for Infrastructure {
    fn drop(&mut self) {
        if self.starting || std::thread::panicking() {
            self.mark_failed();
        }
        // Reap all children before any sandbox cleanup, including cancelled startup.
        self.server = None;
        self.nats = None;
        self.postgres = None;
        if let Some(sandbox) = self.sandbox.as_mut() {
            let _ = sandbox.cleanup();
        }
    }
}

/// Starts the broker from the installation's configuration and waits for it to serve.
async fn start_broker(
    infrastructure: &mut Infrastructure,
    nats: &Path,
    config_dir: &Path,
    workdir: &Path,
    ports: PortSet,
) -> Result<(), TrellisTestError> {
    infrastructure.nats = Some(Process::spawn(
        Command::new(nats)
            .arg("-c")
            .arg(config_dir.join("nats/nats-1.conf"))
            .stdin(Stdio::null()),
        &workdir.join("logs/nats-server.log"),
    )?);
    let broker_deadline = Instant::now() + Duration::from_secs(30);
    loop {
        infrastructure
            .nats
            .as_mut()
            .expect("owned broker")
            .check_startup()?;
        let mut ready = true;
        for port in [ports.nats, ports.monitor, ports.websocket] {
            ready &= tokio::time::timeout(Duration::from_millis(100), async {
                let socket = tokio::net::TcpStream::connect(("127.0.0.1", port)).await?;
                if port == ports.nats {
                    // Another concurrent pre-exec child can still hold a
                    // reservation listener. TCP connect alone therefore
                    // cannot prove that the production broker is ready.
                    let mut info = [0; 5];
                    Ok::<_, std::io::Error>(
                        socket.peek(&mut info).await? == info.len() && info == *b"INFO ",
                    )
                } else {
                    Ok(true)
                }
            })
            .await
            .is_ok_and(|result| result.unwrap_or(false));
        }
        if ready {
            return Ok(());
        }
        if Instant::now() >= broker_deadline {
            return Err(request_timeout(
                "broker readiness",
                TrellisTestStage::RuntimeStart,
            ));
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn postgres_library_env(postgres_dir: &Path) -> Option<(&'static str, std::ffi::OsString)> {
    let lib = postgres_dir.join("lib");
    if !lib.is_dir() {
        return None;
    }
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
    Some((key, value))
}

/// Initializes PGDATA, starts PostgreSQL on `port`, waits for readiness, and creates `trellis`.
async fn start_postgres(
    infrastructure: &mut Infrastructure,
    postgres_dir: &Path,
    workdir: &Path,
    port: u16,
) -> Result<(), TrellisTestError> {
    let pgdata = workdir.join("postgres");
    create_private_dir(&pgdata)?;
    let lib_env = postgres_library_env(postgres_dir);

    let mut initdb = Command::new(postgres_dir.join("bin/initdb"));
    initdb.arg("-D").arg(&pgdata).args([
        "-U",
        "trellis",
        "--auth=trust",
        "--encoding=UTF8",
        "--locale=C",
        "--no-instructions",
        "--no-sync",
        "--wal-segsize=1",
        "-c",
        "dynamic_shared_memory_type=mmap",
    ]);
    if let Some((key, value)) = &lib_env {
        initdb.env(key, value);
    }
    crate::process::run(
        &mut initdb,
        &workdir.join("logs/postgres-initdb.log"),
        None,
        TrellisTestStage::ConfigGeneration,
    )
    .await?;

    std::fs::write(
        pgdata.join("postgresql.auto.conf"),
        format!(
            "listen_addresses = '127.0.0.1'\n\
             port = {port}\n\
             unix_socket_directories = ''\n\
             max_connections = 80\n\
             dynamic_shared_memory_type = mmap\n\
             shared_buffers = '16MB'\n\
             work_mem = '2MB'\n\
             maintenance_work_mem = '16MB'\n\
             min_wal_size = '4MB'\n\
             max_wal_size = '128MB'\n\
             checkpoint_timeout = '1h'\n\
             autovacuum = off\n\
             wal_level = minimal\n\
             max_wal_senders = 0\n\
             fsync = off\n\
             synchronous_commit = off\n\
             full_page_writes = off\n\
             logging_collector = off\n"
        ),
    )?;

    let mut postgres = Command::new(postgres_dir.join("bin/postgres"));
    postgres.arg("-D").arg(&pgdata).stdin(Stdio::null());
    if let Some((key, value)) = &lib_env {
        postgres.env(key, value);
    }
    infrastructure.postgres = Some(Process::spawn(
        &mut postgres,
        &workdir.join("logs/postgres.log"),
    )?);

    let deadline = Instant::now() + Duration::from_secs(30);
    let port_str = port.to_string();
    loop {
        infrastructure
            .postgres
            .as_mut()
            .expect("owned postgres")
            .check_startup()?;
        let mut ready_cmd = tokio::process::Command::new(postgres_dir.join("bin/pg_isready"));
        ready_cmd
            .args(["-h", "127.0.0.1", "-p", &port_str, "-U", "trellis", "-q"])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        if let Some((key, value)) = &lib_env {
            ready_cmd.env(key, value);
        }
        if ready_cmd
            .status()
            .await
            .is_ok_and(|status| status.success())
        {
            break;
        }
        if Instant::now() >= deadline {
            return Err(request_timeout(
                "PostgreSQL readiness",
                TrellisTestStage::RuntimeStart,
            ));
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let mut createdb = Command::new(postgres_dir.join("bin/createdb"));
    createdb.args([
        "-h",
        "127.0.0.1",
        "-p",
        &port_str,
        "-U",
        "trellis",
        "trellis",
    ]);
    if let Some((key, value)) = &lib_env {
        createdb.env(key, value);
    }
    crate::process::run(
        &mut createdb,
        &workdir.join("logs/postgres-createdb.log"),
        None,
        TrellisTestStage::RuntimeStart,
    )
    .await?;
    Ok(())
}

/// What the generated server configuration varies on.
struct ServerSettings {
    websocket_only: bool,
    issuer_activation_delay: Option<Duration>,
    jetstream_max_file_store: Option<u64>,
}

async fn start_once(
    sandbox: Sandbox,
    source: NatsSource,
    native: Option<NativeSource>,
    timeouts: TestTimeouts,
    username: &str,
    password: &str,
    settings: ServerSettings,
) -> Result<TrellisTestRuntime, TrellisTestError> {
    let mut infrastructure = Infrastructure {
        sandbox: Some(sandbox),
        postgres: None,
        nats: None,
        port_ownership: None,
        server: None,
        starting: true,
    };
    let result = async {
        let workdir = infrastructure
            .sandbox
            .as_ref()
            .expect("owned sandbox")
            .root()
            .to_owned();
        let distribution = crate::distribution::resolve(native, &source).await?;
        let lease = PortLease::reserve()?;
        let ports = lease.ports()?;
        // A runtime serves certificates from its own test CA, as a production
        // installation serves ones browsers trust; clients trust only that CA.
        let trellis_url = format!("https://127.0.0.1:{}", ports.trellis);
        let nats_url = format!("tls://127.0.0.1:{}", ports.nats);
        let websocket_url = format!("wss://127.0.0.1:{}", ports.websocket);
        let postgres_url = format!("postgres://trellis@127.0.0.1:{}/trellis", ports.postgres);
        let config_dir = infrastructure
            .sandbox
            .as_ref()
            .expect("owned sandbox")
            .config_dir();
        let config_path = config_dir.join("config.toml");
        std::fs::create_dir_all(workdir.join("logs"))?;
        let certificates = workdir.join("certificates");
        crate::process::run(
            Command::new(&distribution.server)
                .args(["tls", "issue", "--out"])
                .arg(&certificates)
                .args(["--host", "127.0.0.1", "--host", "localhost"]),
            &workdir.join("logs/certificates.log"),
            None,
            TrellisTestStage::ConfigGeneration,
        )
        .await?;
        // One NATS server with the test CA's certificate, whose operator hands
        // Trellis the two files it creates its NATS accounts with.
        crate::process::run(
            Command::new(&distribution.server)
                .args(["nats", "new", "--servers", "1", "--out"])
                .arg(config_dir.join("nats"))
                .args(["--client-port", &ports.nats.to_string()])
                .args(["--websocket-port", &ports.websocket.to_string()])
                .args(["--monitor-port", &ports.monitor.to_string()])
                .arg("--tls-certificate")
                .arg(certificates.join("server.crt"))
                .arg("--tls-private-key")
                .arg(certificates.join("server.key")),
            &workdir.join("logs/bootstrap.log"),
            None,
            TrellisTestStage::ConfigGeneration,
        )
        .await?;
        if let Some(bytes) = settings.jetstream_max_file_store {
            let broker = config_dir.join("nats/nats-1.conf");
            let generated = std::fs::read_to_string(&broker)?;
            std::fs::write(
                &broker,
                generated.replacen(
                    "jetstream {\n",
                    &format!("jetstream {{\n  max_file_store: {bytes}\n"),
                    1,
                ),
            )?;
        }
        let quoted = |value: &std::path::Path| {
            serde_json::to_string(&value.display().to_string()).unwrap_or_default()
        };
        let native = if settings.websocket_only {
            "[]".to_owned()
        } else {
            format!("[\"{nats_url}\"]")
        };
        std::fs::write(
            &config_path,
            format!(
                "[http]\npublic_origin = \"{trellis_url}\"\nport = {port}\n\
                bind_address = \"127.0.0.1\"\n\n[http.transport]\nmode = \"tls\"\n\
                certificate_chain = {chain}\nprivate_key = {key}\n\n\
                [storage]\nurl = \"{postgres_url}\"\n\n\
                [nats]\nservers = \"{nats_url}\"\nca_certificate = {ca}\n\
                system_credentials = \"nats/system.creds\"\n\
                operator_signing_key = \"nats/trellis-operator.nk\"\n\n\
                [client]\nnats_servers = {native}\nws_nats_servers = [\"{websocket_url}\"]\n{authorization}",
                port = ports.trellis,
                chain = quoted(&certificates.join("server.crt")),
                key = quoted(&certificates.join("server.key")),
                ca = quoted(&certificates.join("ca.crt")),
                authorization = settings.issuer_activation_delay.map_or_else(String::new, |delay| {
                    format!(
                        "\n[auth.authorization]\ncontext_lifetime_seconds = 300\n\
                        allowed_clock_skew_seconds = 30\n\
                        issuer_activation_delay_seconds = {}\n",
                        delay.as_secs().max(1)
                    )
                }),
            ),
        )?;
        infrastructure.port_ownership = Some(lease.release_for_spawn());
        start_postgres(
            &mut infrastructure,
            &distribution.postgres_dir,
            &workdir,
            ports.postgres,
        )
        .await?;
        start_broker(
            &mut infrastructure,
            &distribution.nats,
            &config_dir,
            &workdir,
            ports,
        )
        .await?;
        // Seeding the administrator also creates the installation's keys and
        // its NATS accounts, so the broker is up by now.
        crate::process::run(
            Command::new(&distribution.server)
                .args(["admin", "--config"])
                .arg(&config_path)
                .args(["--username", username, "--password-stdin"]),
            &workdir.join("logs/bootstrap.log"),
            Some(password),
            TrellisTestStage::AdministratorBootstrap,
        )
        .await?;
        infrastructure.server = Some(Process::spawn(
            Command::new(&distribution.server)
                .arg("--config")
                .arg(&config_path)
                .stdin(Stdio::null()),
            &workdir.join("logs/trellis-server.log"),
        )?);
        let trust_roots = vec![certificates.join("ca.crt")];
        wait_for_readyz(&trellis_url, &trust_roots, &mut infrastructure).await?;
        let admin = AdminSession::connect(
            &trellis_url,
            &trust_roots,
            &workdir.join("credentials/admin"),
            username,
            password,
        )
        .await?;
        let admin_principal_id = admin.verify().await?;
        Ok::<_, TrellisTestError>((
            workdir,
            distribution,
            config_path,
            trellis_url.clone(),
            trellis_url,
            trust_roots,
            nats_url,
            websocket_url,
            postgres_url,
            ports,
            admin,
            admin_principal_id,
        ))
    }
    .await;
    match result {
        Ok((
            workdir,
            distribution,
            config,
            console_url,
            trellis_url,
            trust_roots,
            nats_url,
            websocket_url,
            postgres_url,
            ports,
            admin,
            admin_principal_id,
        )) => {
            infrastructure.starting = false;
            Ok(TrellisTestRuntime {
                config,
                distribution,
                workdir,
                console_url,
                trellis_url,
                trust_roots,
                nats_url,
                websocket_url,
                postgres_url,
                monitor_url: format!("http://127.0.0.1:{}", ports.monitor),
                ports,
                admin: Some(admin),
                admin_principal_id,
                infrastructure,
                username: username.to_owned(),
                password: password.to_owned(),
                names: Vec::new(),
                prepared_client_capabilities: Default::default(),
                users: Default::default(),
                native_applications: Default::default(),
                timeouts,
                stopped: false,
            })
        }
        Err(mut error) => {
            infrastructure.mark_failed();
            if let Err(cleanup) = infrastructure.shutdown(timeouts.shutdown).await {
                error = error.with_cleanup(cleanup);
            }
            Err(error)
        }
    }
}

/// Builds an HTTP client that trusts only `trust_roots` when any are given.
pub(crate) fn https_client_builder(
    trust_roots: &[PathBuf],
) -> Result<reqwest::ClientBuilder, std::io::Error> {
    // Reqwest needs a process provider for its own TLS setup.
    let _ = rustls::crypto::ring::default_provider().install_default();
    let builder = reqwest::Client::builder();
    if trust_roots.is_empty() {
        return Ok(builder);
    }
    let mut certificates = Vec::new();
    for root in trust_roots {
        certificates.extend(
            reqwest::Certificate::from_pem_bundle(&std::fs::read(root)?)
                .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidData, error))?,
        );
    }
    Ok(builder.tls_certs_only(certificates))
}

async fn wait_for_readyz(
    origin: &str,
    trust_roots: &[PathBuf],
    infrastructure: &mut Infrastructure,
) -> Result<(), TrellisTestError> {
    let client = https_client_builder(trust_roots)
        .map_err(|error| {
            TrellisTestError::new(
                TrellisTestErrorKind::Runtime,
                TrellisTestStage::RuntimeStart,
                error.to_string(),
            )
        })?
        .timeout(Duration::from_secs(1))
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .map_err(|error| {
            TrellisTestError::new(
                TrellisTestErrorKind::Runtime,
                TrellisTestStage::RuntimeStart,
                error.to_string(),
            )
        })?;
    loop {
        for process in [
            &mut infrastructure.postgres,
            &mut infrastructure.nats,
            &mut infrastructure.server,
        ] {
            process
                .as_mut()
                .ok_or_else(|| {
                    TrellisTestError::new(
                        TrellisTestErrorKind::Runtime,
                        TrellisTestStage::RuntimeStart,
                        "missing production process",
                    )
                })?
                .check_startup()?;
        }
        let process_id = u64::from(
            infrastructure
                .server
                .as_ref()
                .expect("checked server owner")
                .id(),
        );
        match client.get(format!("{origin}/readyz")).send().await {
            Ok(response) if response.status() == reqwest::StatusCode::OK => {
                if response
                    .json::<serde_json::Value>()
                    .await
                    .is_ok_and(|metadata| metadata["processId"].as_u64() == Some(process_id))
                {
                    return Ok(());
                }
            }
            _ => {}
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// How [`TrellisTestRuntime::import_installation`] runs `trellis-server
/// import`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum InstallationImport {
    /// Import, leaving alone what NATS already holds under a deployment's
    /// names.
    Apply,
    /// Report what the import would do, changing nothing (`--check`).
    Check,
    /// Import, replacing what NATS already holds under a deployment's names
    /// with the export's data (`--replace-existing`).
    ApplyReplacingExisting,
}

/// A NATS user of a test runtime's installation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TestNatsUser {
    /// The system account's user: servers, accounts and connections.
    System,
    /// The Trellis account's user, which administers streams and KV.
    Trellis,
}

/// A running production Trellis runtime owned by the calling test.
pub struct TrellisTestRuntime {
    config: PathBuf,
    distribution: Distribution,
    workdir: PathBuf,
    console_url: String,
    trellis_url: String,
    trust_roots: Vec<PathBuf>,
    nats_url: String,
    websocket_url: String,
    postgres_url: String,
    monitor_url: String,
    ports: PortSet,
    admin: Option<AdminSession>,
    admin_principal_id: String,
    infrastructure: Infrastructure,
    username: String,
    password: String,
    names: Vec<String>,
    prepared_client_capabilities: std::collections::BTreeSet<(String, String)>,
    users: std::collections::BTreeMap<String, (TestUserIdentity, String)>,
    native_applications: std::collections::BTreeMap<String, String>,
    timeouts: TestTimeouts,
    stopped: bool,
}

impl TrellisTestRuntime {
    /// Stop the server and leave it stopped, with its broker running and its
    /// installation in place, as an operator does before replacing the
    /// server's binary. [`Self::restart`] or [`Self::restart_with_server`]
    /// starts it again; until then the runtime serves nothing.
    ///
    /// # Errors
    /// Returns a stopped-runtime or shutdown failure.
    pub async fn stop_server(&mut self) -> Result<(), TrellisTestError> {
        if self.stopped {
            return Err(self.stopped_error());
        }
        self.infrastructure.starting = true;
        self.admin = None;
        if let Some(server) = self.infrastructure.server.as_mut() {
            server.stop(self.timeouts.shutdown).await?;
        }
        Ok(())
    }

    /// Restart the ordinary runtime against its existing persistent data and broker.
    /// Existing callers must reconnect; no credentials or platform state are reseeded.
    ///
    /// # Errors
    /// Returns shutdown, startup, readiness, or administrator reconnect failures.
    pub async fn restart(&mut self) -> Result<(), TrellisTestError> {
        self.restart_runtime(false, None).await
    }

    /// Stop the server and start `server`, another `trellis-server` build, on
    /// the same installation and broker, as an operator who replaces the
    /// server's binary does. An upgrade test starts a runtime from a
    /// published release and restarts it with the build under test; a refused
    /// upgrade is rolled back by restarting with the earlier release again.
    ///
    /// When the new server exits before it is ready, this returns its failure
    /// and the runtime stays stopped until a later restart; the server's
    /// output, a refusal included, is in the work directory's
    /// `logs/trellis-server.log`. Existing callers must reconnect.
    ///
    /// # Errors
    /// Returns acquisition, shutdown, startup, readiness, or administrator
    /// reconnect failures.
    pub async fn restart_with_server(
        &mut self,
        server: NativeSource,
    ) -> Result<(), TrellisTestError> {
        if self.stopped {
            return Err(self.stopped_error());
        }
        let resolved = crate::distribution::resolve(
            Some(server),
            &NatsSource::Path(self.distribution.nats.clone()),
        )
        .await?;
        self.distribution.server = resolved.server;
        self.distribution.version = resolved.version;
        self.distribution.release = resolved.release;
        self.restart_runtime(false, None).await
    }

    /// Stop the server and its NATS broker, then start both on their existing
    /// data, as restarting a `trellis-server --dev` installation does.
    ///
    /// Unlike [`Self::restart`], connected services see their broker go away,
    /// so a test can leave them running across this call.
    ///
    /// # Errors
    /// Returns shutdown, startup, readiness, or administrator reconnect failures.
    pub async fn restart_with_broker(&mut self) -> Result<(), TrellisTestError> {
        self.restart_runtime(true, None).await
    }

    /// Saves a recovery point of the running installation into the new or
    /// empty folder `destination`, with `trellis-server backup`.
    ///
    /// # Errors
    /// Returns a backup failure when the command fails; its log is in the
    /// work directory's `logs/backup.log`.
    pub async fn backup(&self, destination: &Path) -> Result<(), TrellisTestError> {
        self.ensure_running()?;
        crate::process::run(
            Command::new(&self.distribution.server)
                .arg("backup")
                .arg(destination)
                .arg("--config")
                .arg(&self.config),
            &self.workdir.join("logs/backup.log"),
            None,
            TrellisTestStage::Backup,
        )
        .await
    }

    /// Writes the installation's configuration into `out` with
    /// `trellis-server export`, sealed with `passphrase`, and returns the
    /// export's JSON report. `server` names the `trellis-server` to run, as
    /// when a newer build exports a database an earlier release made; `None`
    /// runs this runtime's own. The runtime keeps running.
    ///
    /// # Errors
    /// Returns an export failure; its log is in the work directory's
    /// `logs/export.log`.
    pub async fn export_installation(
        &self,
        server: Option<&Path>,
        out: &Path,
        passphrase: &str,
    ) -> Result<serde_json::Value, TrellisTestError> {
        self.ensure_running()?;
        let log = self.workdir.join("logs/export.log");
        crate::process::run(
            Command::new(server.unwrap_or(&self.distribution.server))
                .args([
                    "export",
                    "--format",
                    "json",
                    "--passphrase-file",
                    "-",
                    "--out",
                ])
                .arg(out)
                .arg("--config")
                .arg(&self.config),
            &log,
            Some(passphrase),
            TrellisTestStage::Export,
        )
        .await?;
        last_json(&log, TrellisTestStage::Export)
    }

    /// Adds the installation export `file` to this installation as an
    /// operator does: stops the server, leaving its NATS running, runs
    /// `trellis-server import` with `passphrase`, then starts the server again
    /// and signs the administrator in once more, as `mode` says. Returns the
    /// import's JSON report.
    ///
    /// The administrator signs in with this runtime's username and password;
    /// an import keeps this installation's administrator. With `from`, the
    /// runtime the export came from, its users and native
    /// applications that the import created here are this runtime's too, so
    /// [`Self::login_native_application_as`] signs them in here with the same
    /// handles.
    ///
    /// # Errors
    /// Returns an import, startup, or administrator sign-in failure; the
    /// import's log is in the work directory's `logs/import.log`.
    pub async fn import_installation(
        &mut self,
        file: &Path,
        passphrase: &str,
        mode: InstallationImport,
        from: Option<&TrellisTestRuntime>,
    ) -> Result<serde_json::Value, TrellisTestError> {
        let check = mode == InstallationImport::Check;
        self.stop_server().await?;
        let log = self.workdir.join("logs/import.log");
        let mut command = Command::new(&self.distribution.server);
        command
            .arg("import")
            .arg(file)
            .args(["--format", "json", "--passphrase-file", "-", "--config"])
            .arg(&self.config);
        match mode {
            InstallationImport::Apply => {}
            InstallationImport::Check => {
                command.arg("--check");
            }
            InstallationImport::ApplyReplacingExisting => {
                command.arg("--replace-existing");
            }
        }
        let imported = crate::process::run(
            &mut command,
            &log,
            Some(passphrase),
            TrellisTestStage::Import,
        )
        .await
        .and_then(|()| last_json(&log, TrellisTestStage::Import));
        // The server starts again whether or not the import worked.
        self.restart_runtime(false, None).await?;
        let imported = imported?;
        if let (Some(from), false) = (from, check) {
            let created = |kind: &str, id: &str| {
                imported["import"]["created"]
                    .as_array()
                    .is_some_and(|items| {
                        items
                            .iter()
                            .any(|item| item["kind"] == kind && item["id"] == id)
                    })
            };
            for (principal, user) in &from.users {
                if created("user", principal) {
                    self.users.insert(principal.clone(), user.clone());
                }
            }
            for (client_id, participant) in &from.native_applications {
                if created("oauthClient", client_id) {
                    self.native_applications
                        .insert(client_id.clone(), participant.clone());
                }
            }
        }
        Ok(imported)
    }

    /// Recovers the installation from `backup` as after losing its disk:
    /// stops the server, NATS and PostgreSQL, deletes the installation and
    /// both data stores, starts an empty PostgreSQL cluster, restores
    /// `backup` with `trellis-server restore`, then starts a
    /// broker on an empty store and the server, which loads the streams.
    /// Only the broker's own `nats-server` config survives, as it would on a
    /// NATS host that is configured apart from its data.
    ///
    /// Existing callers must reconnect. Users, services and their data are
    /// whatever the backup holds.
    ///
    /// A `backup` that is missing, has no manifest, or lies in a folder the
    /// restore deletes (or holds one) is refused before anything is stopped
    /// or deleted, leaving the installation running.
    ///
    /// # Errors
    /// Returns a refused backup, or shutdown, restore, startup, readiness, or
    /// administrator reconnect failures.
    pub async fn restore(&mut self, backup: &Path) -> Result<(), TrellisTestError> {
        self.restart_runtime(true, Some(backup)).await
    }

    async fn restart_runtime(
        &mut self,
        with_broker: bool,
        restore: Option<&Path>,
    ) -> Result<(), TrellisTestError> {
        if self.stopped {
            return Err(TrellisTestError::new(
                TrellisTestErrorKind::RuntimeStopped,
                TrellisTestStage::RuntimeStart,
                "the test runtime has already stopped",
            ));
        }
        // What a restore deletes, as losing the installation's disk would.
        let config_dir = self.config.parent().expect("config file in a directory");
        let folders = [
            config_dir.join("var"),
            config_dir.join("nats/data"),
            self.workdir.join("certificates"),
            self.workdir.join("postgres"),
        ];
        let files = [
            self.config.clone(),
            config_dir.join("secrets.toml"),
            config_dir.join("nats/system.creds"),
            config_dir.join("nats/trellis-operator.nk"),
        ];
        // The installation stays as it is, running, unless the backup is
        // there and survives the deletion.
        let restore = match restore {
            None => None,
            Some(backup) => {
                let refused = |reason: String| {
                    TrellisTestError::new(
                        TrellisTestErrorKind::InvalidConfiguration,
                        TrellisTestStage::Restore,
                        reason,
                    )
                };
                let found = std::fs::canonicalize(backup)
                    .ok()
                    .filter(|found| found.join("manifest.json").is_file())
                    .ok_or_else(|| {
                        refused(format!(
                            "{} is not a backup: it has no manifest.json",
                            backup.display()
                        ))
                    })?;
                for deleted in folders.iter().chain(&files) {
                    let deleted =
                        std::fs::canonicalize(deleted).unwrap_or_else(|_| deleted.clone());
                    if found.starts_with(&deleted) || deleted.starts_with(&found) {
                        return Err(refused(format!(
                            "the backup {} overlaps {}, which a restore deletes; keep the \
                            backup outside the installation",
                            found.display(),
                            deleted.display()
                        )));
                    }
                }
                Some(found)
            }
        };
        self.infrastructure.starting = true;
        self.admin = None;
        if let Some(server) = self.infrastructure.server.as_mut() {
            server.stop(self.timeouts.shutdown).await?;
        }
        if with_broker {
            if let Some(nats) = self.infrastructure.nats.as_mut() {
                nats.stop(self.timeouts.shutdown).await?;
            }
            if let Some(backup) = restore {
                if let Some(postgres) = self.infrastructure.postgres.as_mut() {
                    postgres
                        .stop_with_signal(self.timeouts.shutdown, libc::SIGINT)
                        .await?;
                }
                for folder in folders {
                    std::fs::remove_dir_all(folder)?;
                }
                for file in files {
                    std::fs::remove_file(file)?;
                }
                start_postgres(
                    &mut self.infrastructure,
                    &self.distribution.postgres_dir,
                    &self.workdir,
                    self.ports.postgres,
                )
                .await?;
                crate::process::run(
                    Command::new(&self.distribution.server)
                        .arg("restore")
                        .arg(&backup)
                        .arg("--database-url")
                        .arg(&self.postgres_url)
                        .arg("--config")
                        .arg(&self.config),
                    &self.workdir.join("logs/restore.log"),
                    None,
                    TrellisTestStage::Restore,
                )
                .await?;
            }
            start_broker(
                &mut self.infrastructure,
                &self.distribution.nats,
                self.config.parent().expect("config file in a directory"),
                &self.workdir,
                self.ports,
            )
            .await?;
        }
        self.infrastructure.server = Some(Process::spawn(
            Command::new(&self.distribution.server)
                .arg("--config")
                .arg(&self.config)
                .stdin(Stdio::null()),
            &self.workdir.join("logs/trellis-server.log"),
        )?);
        tokio::time::timeout(
            self.timeouts.startup,
            wait_for_readyz(
                &self.console_url,
                &self.trust_roots,
                &mut self.infrastructure,
            ),
        )
        .await
        .map_err(|_| request_timeout("runtime restart", TrellisTestStage::RuntimeStart))??;
        self.admin = Some(
            AdminSession::connect(
                &self.trellis_url,
                &self.trust_roots,
                &self.workdir.join("credentials/admin"),
                &self.username,
                &self.password,
            )
            .await?,
        );
        self.admin_principal_id = self
            .admin
            .as_ref()
            .expect("reconnected administrator")
            .verify()
            .await?;
        self.infrastructure.starting = false;
        Ok(())
    }

    /// Creates a builder.
    #[must_use]
    pub fn builder() -> TrellisTestRuntimeBuilder {
        TrellisTestRuntimeBuilder::default()
    }
    /// The Trellis origin: sign-in, discovery, and where clients connect.
    #[must_use]
    pub fn trellis_url(&self) -> &str {
        &self.trellis_url
    }
    /// The Console's origin: the Trellis origin, where it is served at
    /// `/console`.
    #[must_use]
    pub fn console_url(&self) -> &str {
        &self.console_url
    }
    /// PEM files of this runtime's generated installation CA.
    ///
    /// Clients of this runtime must trust them explicitly, exactly as a real
    /// deployment's users do; they are never installed into system trust.
    #[must_use]
    pub fn trust_roots(&self) -> Vec<PathBuf> {
        self.trust_roots.clone()
    }

    /// HTTP client builder trusting only this runtime's installation CA.
    ///
    /// # Panics
    /// Panics when the generated CA certificate cannot be read.
    pub fn https_client_builder(&self) -> reqwest::ClientBuilder {
        https_client_builder(&self.trust_roots).expect("read generated installation CA")
    }

    /// Native URL of the real managed NATS server.
    #[must_use]
    pub fn nats_url(&self) -> &str {
        &self.nats_url
    }
    /// WebSocket URL of the managed NATS server.
    #[must_use]
    pub fn websocket_url(&self) -> &str {
        &self.websocket_url
    }
    /// HTTP monitoring URL of the managed NATS server.
    #[must_use]
    pub fn monitor_url(&self) -> &str {
        &self.monitor_url
    }
    /// PostgreSQL connection URL for the managed database.
    #[must_use]
    pub fn postgres_url(&self) -> &str {
        &self.postgres_url
    }
    /// The version of the running `trellis-server`, as it reports it,
    /// without build metadata.
    #[must_use]
    pub fn server_version(&self) -> &str {
        &self.distribution.version
    }

    /// A `trellis-server` command of the running server's release for this
    /// runtime's installation: `args`, then `--config` and the installation's
    /// config file. The test runs it as an operator would, at a terminal say;
    /// for a command that needs the server stopped, such as `import`, call
    /// [`Self::stop_server`] first and [`Self::restart`] after.
    #[must_use]
    pub fn server_command(&self, args: &[&std::ffi::OsStr]) -> std::process::Command {
        let mut command = std::process::Command::new(&self.distribution.server);
        command.args(args).arg("--config").arg(&self.config);
        command
    }
    /// The `trellis` CLI of the same Trellis as the running server, for
    /// commands of that release: a published release's own CLI, downloaded
    /// once and checked against the checksum published with it, or for a
    /// server given by path, `TRELLIS_TEST_CLI_BIN`.
    ///
    /// # Errors
    /// Returns a download or checksum failure, or a missing or
    /// non-executable `TRELLIS_TEST_CLI_BIN`.
    pub async fn cli(&self) -> Result<PathBuf, TrellisTestError> {
        crate::distribution::cli(&self.distribution).await
    }
    /// Sandbox work directory.
    #[must_use]
    pub fn workdir(&self) -> &Path {
        &self.workdir
    }

    /// One of this runtime's NATS users as a `.creds` file's contents, as
    /// `trellis-server nats <user> --print` gives them to operators.
    ///
    /// # Errors
    /// Returns a runtime error when the installation's server cannot print them.
    pub async fn nats_creds(&self, user: TestNatsUser) -> Result<String, TrellisTestError> {
        let failed = |message: String| {
            TrellisTestError::new(
                TrellisTestErrorKind::Runtime,
                TrellisTestStage::RuntimeStart,
                message,
            )
        };
        let output = tokio::process::Command::new(&self.distribution.server)
            .arg("nats")
            .arg(match user {
                TestNatsUser::System => "system",
                TestNatsUser::Trellis => "trellis",
            })
            .args(["--print", "--config"])
            .arg(&self.config)
            .stdin(Stdio::null())
            .output()
            .await
            .map_err(|error| failed(error.to_string()))?;
        if !output.status.success() {
            return Err(failed(String::from_utf8_lossy(&output.stderr).into_owned()));
        }
        String::from_utf8(output.stdout).map_err(|error| failed(error.to_string()))
    }
    /// Sandbox administrator username.
    #[must_use]
    pub fn admin_username(&self) -> &str {
        &self.username
    }
    /// Sandbox-only administrator password. Never log or upload this secret.
    #[must_use]
    pub fn admin_password(&self) -> &str {
        &self.password
    }

    /// Log in to the ordinary portal and explicitly approve a pending native
    /// device flow. The caller retains its own SDK custody and token exchange.
    /// Only available consent items are approved; unavailable required items fail.
    pub async fn approve_device_login(
        &mut self,
        client_id: &str,
        user_code: &str,
    ) -> Result<(), TrellisTestError> {
        self.approve_device(client_id, user_code, None, false).await
    }

    /// Like [`Self::approve_device_login`], but also approves the optional
    /// administrative capabilities the request offers, as an administrator
    /// who ticks every box would. Use it to sign in a tool, such as the
    /// Trellis CLI, whose administration commands are optional.
    pub async fn approve_device_login_with_administration(
        &mut self,
        client_id: &str,
        user_code: &str,
    ) -> Result<(), TrellisTestError> {
        self.approve_device(client_id, user_code, None, true).await
    }

    /// Like [`Self::approve_device_login_with_administration`], but signs in
    /// to the portal as `user`, an account from [`Self::create_user`], so the
    /// approved session holds only what that user was granted, for example
    /// with [`Self::grant_user_capabilities`].
    ///
    /// # Errors
    /// Rejects foreign handles, and fails like the administrator's approval.
    pub async fn approve_device_login_as(
        &mut self,
        client_id: &str,
        user_code: &str,
        user: &TestUserIdentity,
    ) -> Result<(), TrellisTestError> {
        self.approve_device(client_id, user_code, Some(user), true)
            .await
    }

    async fn approve_device(
        &mut self,
        client_id: &str,
        user_code: &str,
        user: Option<&TestUserIdentity>,
        optional_administration: bool,
    ) -> Result<(), TrellisTestError> {
        self.ensure_running()?;
        let (username, password) = match user {
            None => (self.username.as_str(), self.password.as_str()),
            Some(user) => match self.users.get(&user.principal_id) {
                Some((owned, password)) if owned == user => {
                    (owned.username.as_str(), password.as_str())
                }
                _ => {
                    return Err(TrellisTestError::new(
                        TrellisTestErrorKind::Authentication,
                        TrellisTestStage::Validation,
                        "test user does not belong to this runtime",
                    ))
                }
            },
        };
        let result = tokio::time::timeout(
            self.timeouts.request,
            crate::admin::approve_device(
                &self.trellis_url,
                &self.trust_roots,
                client_id,
                user_code,
                username,
                password,
                optional_administration,
            ),
        )
        .await;
        match result {
            Ok(result) => {
                if result.is_err() {
                    self.mark_failed();
                }
                result
            }
            Err(_) => {
                self.mark_failed();
                Err(request_timeout(
                    "approving native device login",
                    TrellisTestStage::ClientLogin,
                ))
            }
        }
    }

    fn admin(&self) -> Result<&AdminSession, TrellisTestError> {
        self.admin.as_ref().ok_or_else(|| self.stopped_error())
    }
    fn stopped_error(&self) -> TrellisTestError {
        TrellisTestError::new(
            TrellisTestErrorKind::RuntimeStopped,
            TrellisTestStage::Validation,
            "the runtime has been shut down",
        )
    }
    fn ensure_running(&self) -> Result<(), TrellisTestError> {
        if self.stopped {
            return Err(self.stopped_error());
        }
        if self
            .infrastructure
            .server
            .as_ref()
            .map(Process::running)
            .transpose()?
            != Some(true)
        {
            return Err(TrellisTestError::new(
                TrellisTestErrorKind::Runtime,
                TrellisTestStage::RuntimeStart,
                "the production server process has exited",
            ));
        }
        self.admin().map(|_| ())
    }
    fn mark_failed(&mut self) {
        self.infrastructure.mark_failed();
    }
    fn reserve_name(&mut self, name: &str) -> Result<(), TrellisTestError> {
        let trimmed = name.trim();
        if trimmed.is_empty()
            || trimmed.chars().count() > 128
            || trimmed.chars().any(char::is_control)
        {
            return Err(TrellisTestError::new(
                TrellisTestErrorKind::InvalidConfiguration,
                TrellisTestStage::Validation,
                "registration names must be 1..=128 non-control characters",
            ));
        }
        if self.names.iter().any(|existing| existing == trimmed) {
            return Err(TrellisTestError::new(
                TrellisTestErrorKind::DuplicateName,
                TrellisTestStage::Validation,
                format!("name '{trimmed}' is already reserved"),
            ));
        }
        self.names.push(trimmed.to_owned());
        Ok(())
    }

    /// Registers `P` as a service in its own deployment and provisions an instance.
    /// Reviews implemented and consumed APIs before deployment creation, including
    /// optional consumption, so consumers may be registered before providers.
    ///
    /// # Errors
    /// Returns an error when `P` is not a service or provisioning fails.
    pub async fn register_service<P: ParticipantDescriptor>(
        &mut self,
        name: &str,
    ) -> Result<TestServiceIdentity, TrellisTestError> {
        Box::pin(self.register::<P>(name, false)).await
    }

    /// Provisions another instance of `service`'s deployment: a replica that
    /// connects with its own identity and shares the deployment's work.
    ///
    /// # Errors
    /// Returns an error when provisioning fails.
    pub async fn add_service_instance(
        &mut self,
        service: &TestServiceIdentity,
    ) -> Result<TestServiceIdentity, TrellisTestError> {
        self.ensure_running()?;
        let admin = self.admin()?;
        let (instance_id, seed) = admin
            .provision_service_instance(&service.deployment_id)
            .await?;
        Ok(TestServiceIdentity {
            instance_id,
            seed,
            ..service.clone()
        })
    }

    /// Removes `service`'s deployment through the same `Deployments.Remove`
    /// an administrator uses: its instances can no longer connect and its
    /// webhook endpoints stop.
    ///
    /// # Errors
    /// Returns an error when Auth refuses the removal.
    pub async fn remove_service(
        &self,
        service: &TestServiceIdentity,
    ) -> Result<(), TrellisTestError> {
        self.ensure_running()?;
        self.admin()?
            .remove_deployment(&service.deployment_id)
            .await
    }

    /// Stores settings for `service`'s deployment as a new revision, through
    /// the same `Config.Set` an administrator uses. Secrets go in `secrets`.
    ///
    /// # Errors
    /// Returns an error when Auth refuses a value or the write.
    pub async fn set_config(
        &self,
        service: &TestServiceIdentity,
        values: serde_json::Value,
        secrets: serde_json::Value,
    ) -> Result<(), TrellisTestError> {
        self.ensure_running()?;
        self.admin()?
            .set_config(&service.deployment_id, None, values, secrets)
            .await
    }

    /// Sets one runtime setting of a service's webhook endpoint, such as
    /// `intakeMaxBytes`, as `trellis svc <service> webhooks <endpoint> set`
    /// does; `None` returns it to its default. Durations are milliseconds and
    /// sizes bytes.
    ///
    /// # Errors
    /// Returns an error when Auth refuses the setting or its value.
    pub async fn set_webhook_setting(
        &self,
        service: &TestServiceIdentity,
        endpoint: &str,
        setting: &str,
        value: Option<u64>,
    ) -> Result<(), TrellisTestError> {
        self.ensure_running()?;
        self.admin()?
            .set_webhook_setting(&service.deployment_id, endpoint, setting, value)
            .await
    }

    /// The newest request records of a service's webhook endpoint, newest
    /// first, as an administrator lists them.
    ///
    /// # Errors
    /// Returns an error when the records cannot be read.
    pub async fn webhook_attempts(
        &self,
        service: &TestServiceIdentity,
        endpoint: &str,
    ) -> Result<Vec<serde_json::Value>, TrellisTestError> {
        self.ensure_running()?;
        self.admin()?
            .webhook_attempts(&service.deployment_id, endpoint)
            .await
    }

    /// The URL senders use for each of a service's webhook endpoints, by
    /// endpoint name. Tests send real requests to these URLs; nothing
    /// bypasses intake or verification.
    ///
    /// # Errors
    ///
    /// Returns an error when the runtime stopped or the endpoints cannot be listed.
    pub async fn webhook_urls(
        &self,
        service: &TestServiceIdentity,
    ) -> Result<std::collections::BTreeMap<String, String>, TrellisTestError> {
        self.ensure_running()?;
        self.admin()?.webhook_urls(&service.deployment_id).await
    }

    /// Registers `P` like [`Self::register_service`] when another deployment
    /// already serves an API `P` implements. Every deployment serving an API
    /// shares its requests at random, so Auth requires this explicit
    /// acknowledgement; use it only to test that situation. Replicas of one
    /// service are instances of one deployment instead.
    ///
    /// # Errors
    /// Returns an error when `P` is not a service or provisioning fails.
    pub async fn register_service_sharing_apis<P: ParticipantDescriptor>(
        &mut self,
        name: &str,
    ) -> Result<TestServiceIdentity, TrellisTestError> {
        Box::pin(self.register::<P>(name, true)).await
    }

    async fn register<P: ParticipantDescriptor>(
        &mut self,
        name: &str,
        acknowledge_shared_apis: bool,
    ) -> Result<TestServiceIdentity, TrellisTestError> {
        self.ensure_running()?;
        if P::KIND != trellis_rs::generated::ParticipantKind::Service {
            return Err(TrellisTestError::new(
                TrellisTestErrorKind::UnsupportedParticipantKind,
                TrellisTestStage::Validation,
                format!("{} is not a service participant", P::ID),
            ));
        }
        self.reserve_name(name)?;
        let result = match tokio::time::timeout(
            self.timeouts.request,
            self.register_service_inner::<P>(name, acknowledge_shared_apis),
        )
        .await
        {
            Ok(result) => result,
            Err(_) => Err(request_timeout(
                "registering a service",
                TrellisTestStage::ServiceProvisioning,
            )),
        };
        if result.is_err() {
            self.mark_failed();
        }
        result
    }
    async fn register_service_inner<P: ParticipantDescriptor>(
        &mut self,
        name: &str,
        acknowledge_shared_apis: bool,
    ) -> Result<TestServiceIdentity, TrellisTestError> {
        let admin = self.admin()?;
        admin.accept_apis::<P>().await?;
        let deployment_id = admin
            .create_deployment::<P>(name, acknowledge_shared_apis)
            .await?;
        let (instance_id, seed) = admin.provision_service_instance(&deployment_id).await?;
        Ok(TestServiceIdentity {
            name: name.to_owned(),
            participant_id: P::ID.to_owned(),
            deployment_id,
            instance_id,
            seed,
            trellis_url: self.trellis_url.clone(),
            nats_servers: admin.nats_servers.clone(),
            trust: admin.trust.clone(),
            timeout_ms: request_ms(&self.timeouts),
        })
    }

    /// Registers a native OAuth client and approves the generated application's request.
    ///
    /// # Errors
    /// Returns an error for browser requests, unavailable authority, or failed login.
    pub async fn register_client<P: AppRequestDescriptor>(
        &mut self,
        name: &str,
    ) -> Result<TestClientIdentity, TrellisTestError> {
        let result = tokio::time::timeout(self.timeouts.request, async {
            let app = self.register_native_application::<P>(name).await?;
            let capabilities: Vec<_> = P::REQUIRED_CAPABILITIES
                .iter()
                .chain(P::OPTIONAL_CAPABILITIES)
                .filter(|capability| {
                    !self
                        .prepared_client_capabilities
                        .contains(&(self.admin_principal_id.clone(), (**capability).to_owned()))
                })
                .copied()
                .collect();
            if !capabilities.is_empty() {
                self.admin()?
                    .prepare_client_capabilities(&self.admin_principal_id, &capabilities)
                    .await?;
                self.prepared_client_capabilities.extend(
                    capabilities
                        .into_iter()
                        .map(|capability| (self.admin_principal_id.clone(), capability.to_owned())),
                );
            }
            self.login_native_application(&app, &self.username, &self.password)
                .await
        })
        .await
        .unwrap_or_else(|_| {
            Err(request_timeout(
                "registering a client",
                TrellisTestStage::ClientLogin,
            ))
        });
        if result.is_err() {
            self.mark_failed();
        }
        result
    }

    /// Create an ordinary account through Auth, retaining its random password privately.
    ///
    /// # Errors
    /// Returns an error when the runtime is stopped or authenticated creation fails.
    pub async fn create_user(&mut self, name: &str) -> Result<TestUserIdentity, TrellisTestError> {
        let username = format!(
            "user-{}",
            ulid::Ulid::generate().to_string().to_ascii_lowercase()
        );
        self.create_user_as(name, &username, None).await
    }

    /// Create an ordinary account with `username` and, when given, the Trellis
    /// user ID `user_id`, as an administrator recreating a person from another
    /// installation does. Its random password is kept privately, as for
    /// [`Self::create_user`].
    ///
    /// # Errors
    /// Returns an error when the runtime is stopped or Auth refuses the
    /// account, for example because the username or user ID is taken.
    pub async fn create_user_as(
        &mut self,
        name: &str,
        username: &str,
        user_id: Option<&str>,
    ) -> Result<TestUserIdentity, TrellisTestError> {
        self.ensure_running()?;
        let password = generate_password();
        let user = self
            .admin()?
            .create_user(username, name, &password, user_id)
            .await?;
        self.users
            .insert(user.principal_id.clone(), (user.clone(), password));
        Ok(user)
    }

    /// Explicitly grant capabilities to this runtime's ordinary user; login never regrants them.
    ///
    /// # Errors
    /// Rejects foreign handles, stopped runtimes, and failed administrative grants.
    pub async fn grant_user_capabilities(
        &mut self,
        user: &TestUserIdentity,
        capability_ids: &[&str],
    ) -> Result<(), TrellisTestError> {
        self.ensure_running()?;
        if !self
            .users
            .get(&user.principal_id)
            .is_some_and(|(owned, _)| owned == user)
        {
            return Err(TrellisTestError::new(
                TrellisTestErrorKind::Authentication,
                TrellisTestStage::Validation,
                "test user does not belong to this runtime",
            ));
        }
        self.admin()?
            .prepare_client_capabilities(&user.principal_id, capability_ids)
            .await?;
        self.prepared_client_capabilities.extend(
            capability_ids
                .iter()
                .map(|capability| (user.principal_id.clone(), (*capability).to_owned())),
        );
        Ok(())
    }

    /// Register one native application without logging in or granting user capabilities.
    ///
    /// # Errors
    /// Rejects non-native requests, duplicate names, stopped runtimes, and failed registration.
    pub async fn register_native_application<P: AppRequestDescriptor>(
        &mut self,
        name: &str,
    ) -> Result<TestRegisteredNativeClient<P>, TrellisTestError> {
        self.ensure_running()?;
        if P::KIND != trellis_rs::generated::AppKind::Native {
            return Err(TrellisTestError::new(
                TrellisTestErrorKind::UnsupportedParticipantKind,
                TrellisTestStage::Validation,
                format!("{} is not a native application request", P::ID),
            ));
        }
        self.reserve_name(name)?;
        let client_id = self.admin()?.register_native_client(name).await?;
        if !P::CONFIG_FIELDS.is_empty() {
            if let Some(evidence) = P::package_evidence() {
                self.admin()?
                    .declare_app_config(&client_id, P::ID, evidence)
                    .await?;
            }
        }
        self.native_applications
            .insert(client_id.clone(), P::ID.to_owned());
        Ok(TestRegisteredNativeClient {
            name: name.to_owned(),
            client_id,
            request: std::marker::PhantomData,
        })
    }

    /// Update live settings for a registered native application via the admin surface.
    ///
    /// # Errors
    /// Rejects stopped runtimes and admin RPC failures.
    pub async fn set_app_config(
        &self,
        client_id: &str,
        values: serde_json::Value,
    ) -> Result<(), TrellisTestError> {
        self.ensure_running()?;
        self.admin()?.set_app_config(client_id, values).await
    }

    /// Complete independent Device Code and Portal consent for a user on the same registered app.
    ///
    /// # Errors
    /// Rejects foreign handles and real authentication/consent failures, without admin fallback.
    pub async fn login_native_application_as<P: AppRequestDescriptor>(
        &self,
        app: &TestRegisteredNativeClient<P>,
        user: &TestUserIdentity,
    ) -> Result<TestClientIdentity, TrellisTestError> {
        self.ensure_running()?;
        let Some((owned, password)) = self
            .users
            .get(&user.principal_id)
            .filter(|(owned, _)| owned == user)
        else {
            return Err(TrellisTestError::new(
                TrellisTestErrorKind::Authentication,
                TrellisTestStage::Validation,
                "test user does not belong to this runtime",
            ));
        };
        self.login_native_application(app, &owned.username, password)
            .await
    }

    async fn login_native_application<P: AppRequestDescriptor>(
        &self,
        app: &TestRegisteredNativeClient<P>,
        username: &str,
        password: &str,
    ) -> Result<TestClientIdentity, TrellisTestError> {
        if self
            .native_applications
            .get(&app.client_id)
            .map(String::as_str)
            != Some(P::ID)
        {
            return Err(TrellisTestError::new(
                TrellisTestErrorKind::Authentication,
                TrellisTestStage::Validation,
                "native application does not belong to this runtime",
            ));
        }
        let (session, nats_servers) = tokio::time::timeout(
            self.timeouts.request,
            crate::admin::login_client(
                &self.trellis_url,
                &self.trust_roots,
                &self
                    .workdir
                    .join("credentials")
                    .join(&app.client_id)
                    .join(ulid::Ulid::generate().to_string()),
                &app.client_id,
                &serde_json::json!([
                    {
                        "type":"trellis_capabilities",
                        "required":P::REQUIRED_CAPABILITIES,
                        "optional":P::OPTIONAL_CAPABILITIES
                    }
                ]),
                username,
                password,
            ),
        )
        .await
        .map_err(|_| {
            request_timeout(
                "logging in a native application",
                TrellisTestStage::ClientLogin,
            )
        })??;
        Ok(TestClientIdentity {
            name: app.name.clone(),
            client_id: app.client_id.clone(),
            session,
            nats_servers,
            trellis_url: self.trellis_url.clone(),
            timeout_ms: request_ms(&self.timeouts),
        })
    }

    /// Cooperatively stops the runtime, then reaps NATS and applies retention.
    ///
    /// # Errors
    /// Preserves the runtime failure as primary when broker or sandbox cleanup also fails.
    pub async fn shutdown(&mut self) -> Result<(), TrellisTestError> {
        self.stopped = true;
        self.admin = None;
        self.infrastructure.shutdown(self.timeouts.shutdown).await
    }
}

impl Drop for TrellisTestRuntime {
    fn drop(&mut self) {
        self.admin = None;
    }
}

fn merge_failure(primary: Option<TrellisTestError>, extra: TrellisTestError) -> TrellisTestError {
    match primary {
        Some(primary) => primary.with_cleanup(extra),
        None => extra,
    }
}
fn request_timeout(operation: &str, stage: TrellisTestStage) -> TrellisTestError {
    TrellisTestError::new(
        TrellisTestErrorKind::Timeout,
        stage,
        format!("{operation} exceeded its deadline"),
    )
}
fn validate_timeouts(timeouts: &TestTimeouts) -> Result<(), TrellisTestError> {
    for (name, value) in [
        ("startup", timeouts.startup),
        ("request", timeouts.request),
        ("shutdown", timeouts.shutdown),
    ] {
        if value.is_zero() {
            return Err(TrellisTestError::new(
                TrellisTestErrorKind::InvalidConfiguration,
                TrellisTestStage::Validation,
                format!("the {name} timeout must be greater than zero"),
            ));
        }
    }
    Ok(())
}
fn validate_admin_credentials(username: &str, password: &str) -> Result<(), TrellisTestError> {
    if username.is_empty()
        || username.chars().any(char::is_control)
        || password.chars().count() < 8
        || password.contains(['\r', '\n'])
    {
        return Err(TrellisTestError::new(
            TrellisTestErrorKind::InvalidConfiguration,
            TrellisTestStage::Validation,
            "administrator username must be nonempty without controls and password \
            at least 12 characters without line breaks",
        ));
    }
    Ok(())
}
fn request_ms(timeouts: &TestTimeouts) -> u64 {
    u64::try_from(timeouts.request.as_millis()).unwrap_or(u64::MAX)
}
fn generate_password() -> String {
    use base64::Engine as _;
    let mut bytes = [0u8; 32];
    getrandom::fill(&mut bytes).expect("operating-system randomness");
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes)
}

/// The last JSON document a command printed into `log`.
fn last_json(log: &Path, stage: TrellisTestStage) -> Result<serde_json::Value, TrellisTestError> {
    std::fs::read_to_string(log)?
        .lines()
        .rev()
        .find_map(|line| {
            line.starts_with('{')
                .then(|| serde_json::from_str(line).ok())
                .flatten()
        })
        .ok_or_else(|| {
            TrellisTestError::new(
                TrellisTestErrorKind::Bootstrap,
                stage,
                format!("{} has no JSON report", log.display()),
            )
        })
}
