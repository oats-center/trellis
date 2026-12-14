//! Trellis reaches the NATS servers clients use, and a development
//! installation keeps the NATS server it runs to itself.

use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};

fn server_bin() -> PathBuf {
    std::env::var_os("TRELLIS_TEST_SERVER_BIN")
        .map(PathBuf::from)
        .unwrap_or_else(|| env!("CARGO_BIN_EXE_trellis-server").into())
}

fn reserve(count: usize) -> Vec<trellis_local_nats::ReservedPort> {
    (0..count)
        .map(|_| trellis_local_nats::ReservedPort::reserve().unwrap())
        .collect()
}

fn nats_cache() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../target/trellis-test-cache")
}

/// Let Trellis drain while its managed NATS and PostgreSQL are still available.
async fn stop(mut child: tokio::process::Child) {
    let pid = child.id().unwrap() as i32;
    // SAFETY: this unreaped child was started by this test.
    let result = unsafe { libc::kill(pid, libc::SIGTERM) };
    assert_eq!(
        result,
        0,
        "signal server: {}",
        std::io::Error::last_os_error()
    );
    match tokio::time::timeout(Duration::from_secs(30), child.wait()).await {
        Ok(status) => assert!(status.unwrap().success(), "server failed during shutdown"),
        Err(_) => {
            // SAFETY: the unreaped server leads its own isolated process group.
            unsafe { libc::kill(-pid, libc::SIGKILL) };
            child.wait().await.unwrap();
            panic!("server did not shut down within 30 seconds");
        }
    }
}

/// A one-server NATS cluster from `trellis-server nats new`, run the way an
/// operator runs it, on `[client, websocket, monitor]`.
struct OperatorNats {
    running: tokio::process::Child,
    folder: PathBuf,
    ports: [u16; 3],
}

impl OperatorNats {
    async fn start(folder: PathBuf) -> Self {
        let reserved = reserve(4);
        let ports = [reserved[0].port(), reserved[1].port(), reserved[2].port()];
        let made = tokio::process::Command::new(server_bin())
            .args(["nats", "new", "--servers", "1", "--out"])
            .arg(&folder)
            .args(["--client-port", &ports[0].to_string()])
            .args(["--websocket-port", &ports[1].to_string()])
            .args(["--monitor-port", &ports[2].to_string()])
            .args(["--cluster-port", &reserved[3].port().to_string()])
            .output()
            .await
            .unwrap();
        assert!(
            made.status.success(),
            "nats new failed: {}",
            String::from_utf8_lossy(&made.stderr)
        );
        drop(reserved);
        let nats_bin = std::env::var_os("TRELLIS_TEST_NATS_BIN")
            .expect("TRELLIS_TEST_NATS_BIN must point to the pinned nats-server");
        let mut running = tokio::process::Command::new(nats_bin)
            .arg("-c")
            .arg(folder.join("nats-1.conf"))
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        while tokio::net::TcpStream::connect(("127.0.0.1", ports[1]))
            .await
            .is_err()
        {
            assert!(
                tokio::time::Instant::now() < deadline,
                "NATS never listened for WebSockets"
            );
            assert!(running.try_wait().unwrap().is_none(), "NATS exited");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        Self {
            running,
            folder,
            ports,
        }
    }

    /// The `[nats]` section that hands Trellis this operator's files.
    fn section(&self, servers: &str) -> String {
        format!(
            "[nats]\nservers = \"{servers}\"\nsystem_credentials = {}\noperator_signing_key = {}\n",
            quoted(&self.folder.join("system.creds")),
            quoted(&self.folder.join("trellis-operator.nk")),
        )
    }
}

fn quoted(path: &Path) -> String {
    serde_json::to_string(&path.display().to_string()).unwrap()
}

/// Starts `trellis-server --config <folder>` with `args`.
fn start_trellis(folder: &Path, args: &[&str], ca: Option<&Path>) -> tokio::process::Child {
    let mut command = tokio::process::Command::new(server_bin());
    command
        .arg("--config")
        .arg(folder)
        .args(args)
        .arg("--isolated-process-group")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    if let Some(ca) = ca {
        // The test CA stands in for the public roots a real certificate
        // chains to.
        command.env("SSL_CERT_FILE", ca);
    }
    command.spawn().unwrap()
}

/// A development installation advertises its NATS at loopback, and the
/// plaintext WebSocket the Trellis port relays stays private to it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_development_installation_keeps_its_nats_to_itself() {
    let directory = tempfile::tempdir().unwrap();
    let folder = directory.path().join("dev");
    let reserved = reserve(4);
    let ports: Vec<_> = reserved.iter().map(|reserved| reserved.port()).collect();
    let nats_ports = format!("{},{},{}", ports[1], ports[2], ports[3]);
    let cache = nats_cache();
    let managed = [
        "--dev",
        "--nats-download",
        "--local-nats-cache",
        cache.to_str().unwrap(),
        "--local-nats-ports",
        &nats_ports,
    ];
    // The first start creates the installation; a check stops there, and
    // reports the database it hasn't created yet.
    let created = tokio::process::Command::new(server_bin())
        .arg("check")
        .arg("--config")
        .arg(&folder)
        .args(managed)
        .output()
        .await
        .unwrap();
    let config = folder.join("config.toml");
    assert!(
        config.is_file(),
        "creating the installation failed: {}",
        String::from_utf8_lossy(&created.stderr)
    );
    let edited = std::fs::read_to_string(&config)
        .unwrap()
        .replace(":3000", &format!(":{}", ports[0]))
        .replace("port = 3000", &format!("port = {}", ports[0]));
    std::fs::write(&config, edited).unwrap();
    drop(reserved);
    let mut running = start_trellis(&folder, &managed, None);

    let issuer = format!("http://localhost:{}", ports[0]);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(90);
    let discovered = loop {
        match trellis_rs::auth::discover_native_oauth(&issuer, &[]).await {
            Ok(discovered) => break discovered,
            Err(error) => {
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "the server never served sign-in: {error}"
                );
                assert!(
                    running.try_wait().unwrap().is_none(),
                    "the server exited before serving sign-in"
                );
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
        }
    };
    assert_eq!(
        discovered.nats_servers,
        vec![format!("nats://127.0.0.1:{}", ports[1])]
    );
    assert!(
        connect_from_elsewhere(ports[3]).await.is_err(),
        "the relayed plaintext WebSocket accepted a connection from outside loopback"
    );
    assert!(
        connect_from_elsewhere(ports[1]).await.is_err(),
        "plaintext native NATS accepted a connection from outside loopback"
    );

    stop(running).await;
}

/// Connects to the WebSocket port at a loopback address other than
/// 127.0.0.1. Linux accepts it only for a listener on every interface, so it
/// stands in for a proxy on another host.
async fn connect_from_elsewhere(port: u16) -> std::io::Result<tokio::net::TcpStream> {
    tokio::net::TcpStream::connect(("127.0.0.2", port)).await
}

/// Writes a CA and leaf certificates for `[trellis_hosts, nats_hosts]` into
/// `directory`, as an operator's own CA would issue them.
fn issue_certificates(directory: &Path, trellis_hosts: &[&str], nats_hosts: &[&str]) {
    let ca_key = rcgen::KeyPair::generate().unwrap();
    let mut ca = rcgen::CertificateParams::default();
    ca.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    ca.key_usages = vec![
        rcgen::KeyUsagePurpose::KeyCertSign,
        rcgen::KeyUsagePurpose::DigitalSignature,
    ];
    std::fs::write(
        directory.join("ca.crt"),
        ca.self_signed(&ca_key).unwrap().pem(),
    )
    .unwrap();
    let issuer = rcgen::Issuer::new(ca, ca_key);
    for (name, hosts) in [("trellis", trellis_hosts), ("nats", nats_hosts)] {
        let key = rcgen::KeyPair::generate().unwrap();
        let leaf = rcgen::CertificateParams::new(
            hosts
                .iter()
                .map(|host| host.to_string())
                .collect::<Vec<_>>(),
        )
        .unwrap()
        .signed_by(&key, &issuer)
        .unwrap();
        std::fs::write(directory.join(format!("{name}.crt")), leaf.pem()).unwrap();
        std::fs::write(directory.join(format!("{name}.key")), key.serialize_pem()).unwrap();
    }
}

/// Sends `request` to `https://localhost:port`, trusting `ca`, and returns
/// what arrives until the server closes or pauses.
async fn tls_exchange(port: u16, ca: PathBuf, request: String) -> Vec<u8> {
    tokio::task::spawn_blocking(move || {
        use rustls::pki_types::pem::PemObject as _;
        use std::io::{Read as _, Write as _};
        let mut roots = rustls::RootCertStore::empty();
        roots
            .add(rustls::pki_types::CertificateDer::from_pem_file(ca).unwrap())
            .unwrap();
        let config = rustls::ClientConfig::builder()
            .with_root_certificates(roots)
            .with_no_client_auth();
        let connection =
            rustls::ClientConnection::new(config.into(), "localhost".try_into().unwrap()).unwrap();
        let mut received = Vec::new();
        let Ok(socket) = std::net::TcpStream::connect(("127.0.0.1", port)) else {
            return received;
        };
        socket
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        let mut stream = rustls::StreamOwned::new(connection, socket);
        if stream.write_all(request.as_bytes()).is_err() {
            return received;
        }
        let mut chunk = [0; 4096];
        while let Ok(read @ 1..) = stream.read(&mut chunk) {
            received.extend_from_slice(&chunk[..read]);
        }
        received
    })
    .await
    .unwrap()
}

/// An HTTPS-terminating proxy for `localhost`, as a load balancer runs one:
/// it sends every connection that asks for a WebSocket upgrade to
/// `websocket_port` and the rest to `trellis_port`, both in plaintext. Returns
/// its port and how many WebSocket connections it has carried.
async fn start_proxy(
    certificates: &Path,
    trellis_port: u16,
    websocket_port: u16,
) -> (
    u16,
    std::sync::Arc<std::sync::atomic::AtomicUsize>,
    tokio::task::JoinHandle<()>,
) {
    use rustls::pki_types::pem::PemObject as _;
    let _ = rustls::crypto::ring::default_provider().install_default();
    let chain = rustls::pki_types::CertificateDer::pem_file_iter(certificates.join("trellis.crt"))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    let key =
        rustls::pki_types::PrivateKeyDer::from_pem_file(certificates.join("trellis.key")).unwrap();
    let acceptor = tokio_rustls::TlsAcceptor::from(std::sync::Arc::new(
        rustls::ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(chain, key)
            .unwrap(),
    ));
    // `localhost` may resolve to either loopback, so the proxy answers on both.
    let ipv4 = tokio::net::TcpListener::bind(("127.0.0.1", 0))
        .await
        .unwrap();
    let port = ipv4.local_addr().unwrap().port();
    let ipv6 = tokio::net::TcpListener::bind(("::1", port)).await.unwrap();
    let upgrades = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let serve = |listener: tokio::net::TcpListener| {
        let acceptor = acceptor.clone();
        let counted = upgrades.clone();
        async move {
            loop {
                let Ok((socket, _)) = listener.accept().await else {
                    return;
                };
                let acceptor = acceptor.clone();
                let counted = counted.clone();
                tokio::spawn(async move {
                    let Ok(mut client) = acceptor.accept(socket).await else {
                        return;
                    };
                    let mut head = Vec::new();
                    let mut byte = [0; 1];
                    while !head.ends_with(b"\r\n\r\n") {
                        if client.read_exact(&mut byte).await.is_err() || head.len() > 65536 {
                            return;
                        }
                        head.push(byte[0]);
                    }
                    let websocket = String::from_utf8_lossy(&head)
                        .to_ascii_lowercase()
                        .contains("\r\nupgrade: websocket");
                    if websocket {
                        counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    }
                    let backend = if websocket {
                        websocket_port
                    } else {
                        trellis_port
                    };
                    let Ok(mut upstream) =
                        tokio::net::TcpStream::connect(("127.0.0.1", backend)).await
                    else {
                        return;
                    };
                    if upstream.write_all(&head).await.is_ok() {
                        let _ = tokio::io::copy_bidirectional(&mut client, &mut upstream).await;
                    }
                });
            }
        }
    };
    let (ipv4, ipv6) = (serve(ipv4), serve(ipv6));
    let task = tokio::spawn(async move {
        tokio::join!(ipv4, ipv6);
    });
    (port, upgrades, task)
}

/// Waits until `GET /readyz` through the proxy at `port`, trusting `ca`, answers 200.
async fn wait_ready_through(port: u16, ca: &Path, server: &mut tokio::process::Child) {
    let request =
        format!("GET /readyz HTTP/1.1\r\nHost: localhost:{port}\r\nConnection: close\r\n\r\n");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(90);
    while !tls_exchange(port, ca.to_path_buf(), request.clone())
        .await
        .starts_with(b"HTTP/1.1 200")
    {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the server never became ready through the proxy"
        );
        assert!(
            server.try_wait().unwrap().is_none(),
            "the server exited before becoming ready"
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

/// Upgrades a WebSocket through the proxy at `port` and returns the status line.
async fn websocket_through(port: u16, ca: &Path) -> Vec<u8> {
    tls_exchange(
        port,
        ca.to_path_buf(),
        format!(
            "GET / HTTP/1.1\r\nHost: localhost:{port}\r\nConnection: Upgrade\r\n\
            Upgrade: websocket\r\nSec-WebSocket-Version: 13\r\n\
            Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n"
        ),
    )
    .await
}

fn start_test_postgres(root: &Path) -> trellis_local_postgres::ManagedPostgresServer {
    let dist = trellis_local_postgres::PostgresDistribution::ensure_default()
        .expect("resolve test PostgreSQL distribution");
    let opts = trellis_local_postgres::ManagedPostgresOptions::dev(
        root.join("postgres"),
        root.join("postgres.log"),
    );
    trellis_local_postgres::ManagedPostgresServer::start(dist, opts).expect("start test PostgreSQL")
}

/// Trellis creates its accounts on NATS servers it doesn't run, sends
/// browsers to its own address for NATS, and relays their WebSocket upgrades
/// to those servers.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn trellis_relays_websockets_to_nats_it_does_not_run() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let directory = tempfile::tempdir().unwrap();
    let pg = start_test_postgres(directory.path());
    let certificates = directory.path().join("certificates");
    std::fs::create_dir(&certificates).unwrap();
    issue_certificates(&certificates, &["localhost"], &["unused.example.test"]);
    let nats = OperatorNats::start(directory.path().join("nats")).await;
    let reserved = reserve(1);
    let port = reserved[0].port();
    let folder = directory.path().join("trellis");
    std::fs::create_dir(&folder).unwrap();
    std::fs::write(
        folder.join("config.toml"),
        format!(
            "[storage]\nurl = \"{}\"\n\n\
            [http]\npublic_origin = \"https://localhost:{port}\"\nport = {port}\n\
            nats_websocket_upstream = \"127.0.0.1:{websocket}\"\n\n\
            [http.transport]\nmode = \"tls\"\ncertificate_chain = {chain}\nprivate_key = {key}\n\n{nats}",
            pg.url_without_password(),
            websocket = nats.ports[1],
            chain = quoted(&certificates.join("trellis.crt")),
            key = quoted(&certificates.join("trellis.key")),
            nats = nats.section(&format!("nats://127.0.0.1:{}", nats.ports[0])),
        ),
    )
    .unwrap();
    drop(reserved);
    let mut running = start_trellis(&folder, &[], None);

    let ca = certificates.join("ca.crt");
    let get = |path: &str| {
        format!("GET {path} HTTP/1.1\r\nHost: localhost:{port}\r\nConnection: close\r\n\r\n")
    };
    let deadline = tokio::time::Instant::now() + Duration::from_secs(90);
    while !tls_exchange(port, ca.clone(), get("/readyz"))
        .await
        .starts_with(b"HTTP/1.1 200")
    {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the server never became ready"
        );
        assert!(
            running.try_wait().unwrap().is_none(),
            "the server exited before becoming ready"
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }

    let discovery = String::from_utf8(
        tls_exchange(
            port,
            ca.clone(),
            get("/.well-known/oauth-authorization-server"),
        )
        .await,
    )
    .unwrap();
    let origin = format!("wss://localhost:{port}");
    assert!(
        discovery.contains(&format!("\"{origin}\"")),
        "browsers aren't sent to {origin}: {discovery}"
    );
    let upgrade = websocket_through(port, &ca).await;
    assert!(
        upgrade.starts_with(b"HTTP/1.1 101"),
        "the WebSocket upgrade didn't reach NATS: {}",
        String::from_utf8_lossy(&upgrade)
    );

    stop(running).await;
    drop(nats.running);
}

/// Behind an HTTPS proxy, Trellis reaches NATS through the proxy's
/// WebSocket like every other client, trusting the proxy's certificate the
/// way the system does.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn trellis_reaches_nats_through_the_proxy() {
    let directory = tempfile::tempdir().unwrap();
    let pg = start_test_postgres(directory.path());
    let certificates = directory.path().join("certificates");
    std::fs::create_dir(&certificates).unwrap();
    issue_certificates(&certificates, &["localhost"], &["unused.example.test"]);
    let ca = certificates.join("ca.crt");
    let nats = OperatorNats::start(directory.path().join("nats")).await;
    let reserved = reserve(1);
    let port = reserved[0].port();
    let (proxy, upgrades, proxy_task) = start_proxy(&certificates, port, nats.ports[1]).await;
    let websocket = format!("wss://localhost:{proxy}");
    let folder = directory.path().join("trellis");
    std::fs::create_dir(&folder).unwrap();
    std::fs::write(
        folder.join("config.toml"),
        format!(
            "[storage]\nurl = \"{}\"\n\n\
            [http]\npublic_origin = \"https://localhost:{proxy}\"\nport = {port}\n\n\
            [http.transport]\nmode = \"proxy\"\ntrusted_proxies = [\"127.0.0.0/8\", \"::1/128\"]\n\n{}\n\
            [client]\nnats_servers = []\nws_nats_servers = [\"{websocket}\"]\n",
            pg.url_without_password(),
            nats.section(&websocket),
        ),
    )
    .unwrap();
    drop(reserved);
    let mut running = start_trellis(&folder, &[], Some(&ca));
    wait_ready_through(proxy, &ca, &mut running).await;
    assert!(
        upgrades.load(std::sync::atomic::Ordering::SeqCst) > 0,
        "Trellis became ready without reaching NATS through the proxy"
    );
    let upgrade = websocket_through(proxy, &ca).await;
    assert!(
        upgrade.starts_with(b"HTTP/1.1 101"),
        "a client's WebSocket upgrade didn't reach NATS: {}",
        String::from_utf8_lossy(&upgrade)
    );

    stop(running).await;
    drop(nats.running);
    proxy_task.abort();
}

/// Reserves four non-overlapping triples of consecutive `127.0.0.1` ports
/// for `trellis-server nats new --servers 3`.
fn reserve_cluster_port_triples() -> ([u16; 4], Vec<(std::net::UdpSocket, std::net::TcpListener)>) {
    let mut held = Vec::with_capacity(12);
    let mut bases = [0u16; 4];
    let mut used = std::collections::BTreeSet::new();
    let mut seed = std::process::id().wrapping_mul(29) % 10_000;
    let mut next_candidate = || {
        seed = (seed + 7) % 14_000;
        15_000 + seed as u16
    };
    'bases: for slot in &mut bases {
        for _ in 0..512 {
            let base = next_candidate();
            if (0..3).any(|offset| used.contains(&(base + offset))) {
                continue;
            }
            let mut triple = Vec::with_capacity(3);
            let mut ok = true;
            for offset in 0..3 {
                let port = base + offset;
                match (
                    std::net::UdpSocket::bind(("127.0.0.1", port)),
                    std::net::TcpListener::bind(("127.0.0.1", port)),
                ) {
                    (Ok(udp), Ok(tcp)) => triple.push((udp, tcp)),
                    _ => {
                        ok = false;
                        break;
                    }
                }
            }
            if ok {
                for offset in 0..3 {
                    used.insert(base + offset);
                }
                held.extend(triple);
                *slot = base;
                continue 'bases;
            }
        }
        panic!("could not reserve consecutive loopback port triple for 3-node NATS test");
    }
    (bases, held)
}

async fn http_get_json(port: u16, path: &str) -> Result<serde_json::Value, String> {
    let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", port))
        .await
        .map_err(|error| error.to_string())?;
    let request = format!("GET {path} HTTP/1.0\r\nHost: 127.0.0.1:{port}\r\n\r\n");
    stream
        .write_all(request.as_bytes())
        .await
        .map_err(|error| error.to_string())?;
    let mut response = Vec::new();
    stream
        .read_to_end(&mut response)
        .await
        .map_err(|error| error.to_string())?;
    let split = response
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .ok_or_else(|| "missing HTTP header terminator".to_owned())?;
    serde_json::from_slice(&response[split + 4..]).map_err(|error| error.to_string())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn three_node_cluster_replicates_all_streams_and_survives_node_loss() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let directory = tempfile::tempdir().unwrap();
    let nats_dir = directory.path().join("nats");
    let json_dir = directory.path().join("nats-json");
    let certificates = directory.path().join("certificates");
    std::fs::create_dir(&certificates).unwrap();
    issue_certificates(&certificates, &["localhost"], &["unused.example.test"]);

    let ([client_port, cluster_port, websocket_port, monitor_port], held) =
        reserve_cluster_port_triples();
    let json_out = tokio::process::Command::new(server_bin())
        .args(["nats", "new", "--servers", "3", "--format", "json", "--out"])
        .arg(&json_dir)
        .args(["--client-port", &client_port.to_string()])
        .args(["--cluster-port", &cluster_port.to_string()])
        .args(["--websocket-port", &websocket_port.to_string()])
        .args(["--monitor-port", &monitor_port.to_string()])
        .output()
        .await
        .unwrap();
    assert!(
        json_out.status.success(),
        "nats new --format json failed: {}",
        String::from_utf8_lossy(&json_out.stderr)
    );
    let json_report: serde_json::Value = serde_json::from_slice(&json_out.stdout).unwrap();
    assert_eq!(json_report["replicas"], 3);

    let text_out = tokio::process::Command::new(server_bin())
        .args(["nats", "new", "--servers", "3", "--out"])
        .arg(&nats_dir)
        .args(["--client-port", &client_port.to_string()])
        .args(["--cluster-port", &cluster_port.to_string()])
        .args(["--websocket-port", &websocket_port.to_string()])
        .args(["--monitor-port", &monitor_port.to_string()])
        .output()
        .await
        .unwrap();
    assert!(
        text_out.status.success(),
        "nats new failed: {}",
        String::from_utf8_lossy(&text_out.stderr)
    );
    let stdout = String::from_utf8_lossy(&text_out.stdout);
    assert!(
        stdout.contains("replicas = 3"),
        "expected `replicas = 3` in text output:\n{stdout}"
    );

    let trellis_port = trellis_local_nats::ReservedPort::reserve().unwrap();
    let http_port = trellis_port.port();
    drop(held);

    let nats_bin = std::env::var_os("TRELLIS_TEST_NATS_BIN")
        .expect("TRELLIS_TEST_NATS_BIN must point to the pinned nats-server");
    let mut nats_nodes = Vec::with_capacity(3);
    for index in 1..=3 {
        let child = tokio::process::Command::new(&nats_bin)
            .arg("-c")
            .arg(nats_dir.join(format!("nats-{index}.conf")))
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        nats_nodes.push(child);
    }

    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let mut all_ready = true;
        let mut agreed_leader: Option<String> = None;
        let mut leader_has_current_replicas = false;
        for offset in 0..3u16 {
            let Ok(jsz) = http_get_json(monitor_port + offset, "/jsz").await else {
                all_ready = false;
                break;
            };
            let meta = &jsz["meta_cluster"];
            let size = meta["cluster_size"].as_u64().unwrap_or(0);
            let leader = meta["leader"].as_str().unwrap_or("");
            if size != 3 || leader.is_empty() {
                all_ready = false;
                break;
            }
            match &agreed_leader {
                None => agreed_leader = Some(leader.to_owned()),
                Some(first) if first != leader => {
                    all_ready = false;
                    break;
                }
                _ => {}
            }
            if meta["replicas"].as_array().is_some_and(|replicas| {
                replicas.len() == 2
                    && replicas.iter().all(|replica| {
                        replica["current"].as_bool() == Some(true)
                            && !replica["offline"].as_bool().unwrap_or(false)
                    })
            }) {
                leader_has_current_replicas = true;
            }
        }
        if all_ready && leader_has_current_replicas {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "3-node NATS cluster never became ready"
        );
        for child in &mut nats_nodes {
            assert!(child.try_wait().unwrap().is_none(), "NATS node exited");
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    let pg = start_test_postgres(directory.path());
    let folder = directory.path().join("trellis");
    std::fs::create_dir(&folder).unwrap();
    let servers = (0..3)
        .map(|offset| format!("nats://127.0.0.1:{}", client_port + offset))
        .collect::<Vec<_>>()
        .join(",");
    std::fs::write(
        folder.join("config.toml"),
        format!(
            "[storage]\nurl = \"{}\"\n\n\
            [http]\npublic_origin = \"https://localhost:{http_port}\"\nport = {http_port}\n\n\
            [http.transport]\nmode = \"tls\"\ncertificate_chain = {chain}\nprivate_key = {key}\n\n\
            [nats]\nservers = \"{servers}\"\nreplicas = 3\nsystem_credentials = {creds}\n\
            operator_signing_key = {signing}\n",
            pg.url_without_password(),
            chain = quoted(&certificates.join("trellis.crt")),
            key = quoted(&certificates.join("trellis.key")),
            creds = quoted(&nats_dir.join("system.creds")),
            signing = quoted(&nats_dir.join("trellis-operator.nk")),
        ),
    )
    .unwrap();

    drop(trellis_port);
    let stderr_log = directory.path().join("trellis.stderr");
    let stderr_file = std::fs::File::create(&stderr_log).unwrap();
    let mut running = tokio::process::Command::new(server_bin())
        .arg("--config")
        .arg(&folder)
        .arg("--isolated-process-group")
        .stdout(Stdio::null())
        .stderr(Stdio::from(stderr_file))
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let ca = certificates.join("ca.crt");
    let ready_request =
        format!("GET /readyz HTTP/1.1\r\nHost: localhost:{http_port}\r\nConnection: close\r\n\r\n");
    let ready_deadline = tokio::time::Instant::now() + Duration::from_secs(90);
    while !tls_exchange(http_port, ca.clone(), ready_request.clone())
        .await
        .starts_with(b"HTTP/1.1 200")
    {
        if tokio::time::Instant::now() >= ready_deadline || running.try_wait().unwrap().is_some() {
            let log = std::fs::read_to_string(&stderr_log).unwrap_or_default();
            panic!("trellis-server exited or timed out before becoming ready; stderr:\n{log}");
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }

    let jsz = http_get_json(monitor_port, "/jsz?accounts=true&streams=true&config=true")
        .await
        .unwrap();
    let trellis_account = jsz["account_details"]
        .as_array()
        .expect("account_details array")
        .iter()
        .find(|account| {
            account["name"].as_str() == Some("TRELLIS")
                || account["stream_detail"]
                    .as_array()
                    .is_some_and(|streams| streams.iter().any(|s| s["name"] == "JOBS"))
        })
        .expect("TRELLIS account present in /jsz");
    let stream_details = trellis_account["stream_detail"]
        .as_array()
        .expect("stream_detail array");
    let by_name: std::collections::BTreeMap<&str, &serde_json::Value> = stream_details
        .iter()
        .filter_map(|stream| stream["name"].as_str().map(|name| (name, stream)))
        .collect();

    for expected in [
        "trellis",
        "trellis_consumer_dlq",
        "trellis_consumer_replays",
        "JOBS",
        "JOBS_WORK",
        "JOBS_ADVISORIES",
        "TRELLIS_HEALTH",
        "KV_trellis_runtime_leases",
        "KV_TRELLIS_PLATFORM_IDENTITY",
        "KV_TRELLIS_AUTH_MATERIAL",
        "KV_TRELLIS_AUTH_REVOCATIONS",
        "KV_trellis_state",
        "KV_trellis_webhook_dedupe",
    ] {
        assert!(
            by_name.contains_key(expected),
            "missing expected stream/bucket {expected}; present: {:?}",
            by_name.keys().collect::<Vec<_>>()
        );
    }
    for (name, stream) in &by_name {
        assert_eq!(
            stream["config"]["num_replicas"].as_u64(),
            Some(3),
            "stream {name} must be configured with R=3: {stream}"
        );
        let peer_replicas = stream["cluster"]["replicas"].as_array().map_or(0, Vec::len);
        assert_eq!(
            peer_replicas, 2,
            "stream {name} must have 2 JetStream replica peers beside its leader: {stream}"
        );
    }

    // Kill one NATS node and confirm /readyz and stream leaders stay healthy on quorum.
    let mut node3 = nats_nodes.pop().unwrap();
    node3.kill().await.unwrap();
    let _ = node3.wait().await;

    let failover_deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    loop {
        let ready = tls_exchange(
            http_port,
            ca.clone(),
            format!(
                "GET /readyz HTTP/1.1\r\nHost: localhost:{http_port}\r\nConnection: close\r\n\r\n"
            ),
        )
        .await;
        let ready_ok = ready.starts_with(b"HTTP/1.1 200");
        let leaders_ok = match http_get_json(monitor_port, "/jsz?accounts=true&streams=true").await
        {
            Ok(degraded_jsz) => degraded_jsz["account_details"]
                .as_array()
                .and_then(|accounts| {
                    accounts.iter().find(|account| {
                        account["name"].as_str() == Some("TRELLIS")
                            || account["stream_detail"]
                                .as_array()
                                .is_some_and(|streams| streams.iter().any(|s| s["name"] == "JOBS"))
                    })
                })
                .and_then(|account| account["stream_detail"].as_array())
                .is_some_and(|streams| {
                    streams.len() == by_name.len()
                        && streams.iter().all(|stream| {
                            !stream["cluster"]["leader"]
                                .as_str()
                                .unwrap_or("")
                                .is_empty()
                        })
                }),
            Err(_) => false,
        };
        if ready_ok && leaders_ok {
            break;
        }
        assert!(
            tokio::time::Instant::now() < failover_deadline,
            "surviving quorum did not stabilize within 15s (ready_ok={ready_ok}, leaders_ok={leaders_ok})"
        );
        assert!(
            running.try_wait().unwrap().is_none(),
            "trellis-server exited after losing 1 of 3 NATS nodes"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    stop(running).await;
    for mut node in nats_nodes {
        let _ = node.kill().await;
    }
}
