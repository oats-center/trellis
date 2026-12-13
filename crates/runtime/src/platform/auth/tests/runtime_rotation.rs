use super::*;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio_util::task::AbortOnDropHandle;
use trellis_rs::__internal::RuntimeClient as _;
use trellis_rs::auth::{
    discover_accepting_certificate, discover_native_oauth, CertificateAcceptance,
    CertificateAcceptanceError, NativeCredentialScope, NativeOAuthClient,
};
use trellis_rs::client::{TrellisClientError, UserConnectOptions};

pub(crate) async fn start_runtime(
    config: &crate::RuntimeConfig,
    mode: crate::RuntimeMode,
    origin: &str,
    roots: &[PathBuf],
) -> (
    crate::shutdown::StopHandle,
    AbortOnDropHandle<Result<(), crate::RuntimeError>>,
) {
    let stop = crate::shutdown::StopHandle::new();
    let mut runtime = AbortOnDropHandle::new(tokio::spawn(crate::run_with_stop(
        crate::RuntimeOptions {
            mode,
            config: config.clone(),
            reset_admin: false,
            nats_override: None,
        },
        Some(stop.clone()),
    )));
    let mut http = reqwest::Client::builder().no_proxy();
    for root in roots {
        http = http.add_root_certificate(
            reqwest::Certificate::from_pem(&std::fs::read(root).unwrap()).unwrap(),
        );
    }
    let http = http.build().unwrap();
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            tokio::select! {
                result = &mut runtime => panic!("production runtime exited during startup: {result:?}"),
                response = http.get(format!("{origin}/readyz")).send() => {
                    if response.is_ok_and(|response| response.status().is_success()) {
                        break;
                    }
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }).await.expect("production readiness deadline");
    (stop, runtime)
}

/// Starts the installation's NATS broker the way a managed server would.
pub(crate) async fn start_broker(
    root: &std::path::Path,
    config_dir: &std::path::Path,
    [nats, monitor, websocket]: [u16; 3],
) -> trellis_local_nats::LocalNats {
    std::fs::create_dir_all(root.join("runtime")).unwrap();
    let nats_root = root.to_owned();
    let nats_config = config_dir.to_owned();
    tokio::task::spawn_blocking(move || {
        let source = std::env::var_os("TRELLIS_NATS_SERVER_BIN")
            .map(|path| trellis_local_nats::NatsBinarySource::Path(path.into()))
            .unwrap_or(trellis_local_nats::NatsBinarySource::PathLookup);
        trellis_local_nats::LocalNats::builder()
            .binary(source)
            .source(nats_config)
            .state(nats_root.join("state/nats"))
            .pid_file(nats_root.join("runtime/nats-server.pid"))
            .output(trellis_local_nats::NatsOutput::Log {
                path: nats_root.join("logs/nats.log"),
                mirror: false,
            })
            .ports(trellis_local_nats::LocalNatsPorts {
                nats,
                monitor,
                websocket,
            })
            .start()
            .unwrap()
    })
    .await
    .unwrap()
}

/// The producer-built `trellis-server`.
fn server_binary() -> PathBuf {
    std::env::var_os("TRELLIS_TEST_SERVER_BIN")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../target/debug/trellis-server")
        })
}

/// Writes an installation the way an operator does: a one-server NATS
/// cluster from `trellis-server nats new` as its broker's config, and a
/// `config.toml` serving `origin` with `transport` on `ports[0]`. Starts the
/// broker, then prepares the installation as a first start does.
///
/// With `broker_tls`, a folder `trellis-server tls issue` wrote for
/// `localhost`, the broker serves TLS with its certificate and Trellis reaches
/// it at `tls://localhost`, trusting its CA; otherwise at plaintext loopback.
pub(crate) async fn installation(
    root: &std::path::Path,
    ports: &[u16],
    origin: &str,
    transport: &str,
    broker_tls: Option<&std::path::Path>,
) -> (crate::RuntimeConfig, trellis_local_nats::LocalNats) {
    let config_dir = root.join("config");
    let mut nats_new = tokio::process::Command::new(server_binary());
    nats_new
        .args(["nats", "new", "--servers", "1", "--out"])
        .arg(config_dir.join("nats"))
        .args(["--client-port", &ports[1].to_string()])
        .args(["--monitor-port", &ports[2].to_string()])
        .args(["--websocket-port", &ports[3].to_string()]);
    let servers = match broker_tls {
        Some(certificates) => {
            nats_new
                .arg("--tls-certificate")
                .arg(certificates.join("server.crt"))
                .arg("--tls-private-key")
                .arg(certificates.join("server.key"));
            // A managed broker serves TLS with its bundle's certificate.
            std::fs::create_dir_all(config_dir.join("tls")).unwrap();
            for (from, to) in [("server.crt", "nats.crt"), ("server.key", "nats.key")] {
                std::fs::copy(certificates.join(from), config_dir.join("tls").join(to)).unwrap();
            }
            format!(
                "\"tls://localhost:{}\"\nca_certificate = {:?}",
                ports[1],
                certificates.join("ca.crt").display().to_string()
            )
        }
        None => format!("\"nats://127.0.0.1:{}\"", ports[1]),
    };
    let made = nats_new
        .output()
        .await
        .expect("provide the producer-built server through TRELLIS_TEST_SERVER_BIN");
    assert!(
        made.status.success(),
        "nats new failed: {}",
        String::from_utf8_lossy(&made.stderr)
    );
    std::fs::copy(
        config_dir.join("nats/nats-1.conf"),
        config_dir.join("nats.conf"),
    )
    .unwrap();
    let pg = trellis_local_postgres::test_harness::TestPostgres::new().await;
    crate::storage::migrate_all(pg.pool()).await.unwrap();
    std::fs::write(
        config_dir.join("config.toml"),
        format!(
            "[storage]\nurl = {:?}\n\n\
            [http]\npublic_origin = \"{origin}\"\nport = {port}\nbind_address = \"127.0.0.1\"\n\
            nats_websocket_upstream = \"127.0.0.1:{websocket}\"\n\n\
            [http.transport]\nmode = \"{transport}\"\n\n\
            [nats]\nservers = {servers}\n\
            system_credentials = \"nats/system.creds\"\n\
            operator_signing_key = \"nats/trellis-operator.nk\"\n",
            pg.url(),
            port = ports[0],
            websocket = ports[3],
        ),
    )
    .unwrap();
    let (mut config, _) = crate::RuntimeConfig::load_from_path_with_defaults(
        config_dir.join("config.toml"),
        crate::RuntimePathDefaults {
            data: root.join("data"),
            state: root.join("state"),
            cache: root.join("cache"),
            runtime: root.join("runtime"),
            logs: root.join("logs"),
        },
    )
    .unwrap();
    let broker = start_broker(root, &config_dir, [ports[1], ports[2], ports[3]]).await;
    crate::installation::prepare(
        &mut config,
        &config_dir,
        &root.join("data"),
        crate::RuntimeMode::All,
        true,
    )
    .await
    .unwrap();
    crate::platform::seed_admin_credentials(&config, "admin", "a strong bootstrap password")
        .await
        .unwrap();
    (config, broker)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn native_cold_rotation_resumes_custody_and_calls_signed_sessions_me() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path();
    // Held until the listeners are up; see ReservedPort.
    let reserved: Vec<_> = (0..4)
        .map(|_| trellis_local_nats::ReservedPort::reserve().unwrap())
        .collect();
    let ports: Vec<_> = reserved.iter().map(|reserved| reserved.port()).collect();
    let oauth_origin = format!("http://127.0.0.1:{}", ports[0]);
    let (config, mut broker) =
        installation(root, &ports, &oauth_origin, "loopback_development", None).await;
    let (mut stop, mut runtime) =
        start_runtime(&config, crate::RuntimeMode::All, &oauth_origin, &[]).await;
    let discovered = discover_native_oauth(&oauth_origin, &[])
        .await
        .unwrap_or_else(|error| panic!("native discovery at {oauth_origin} failed: {error:?}"));
    let initial_trust = discovered.trust.clone();
    let scope = NativeCredentialScope {
        issuer: discovered.issuer,
        instance_id: initial_trust.instance_id.clone(),
        account: initial_trust.account.clone(),
        client_id: "trellis.cli".into(),
        credential_handle: ulid::Ulid::generate(),
    };
    let custody = root.join("native-custody");
    let native = NativeOAuthClient::open(custody.clone(), scope.clone(), initial_trust.clone())
        .await
        .unwrap();
    let device = native
        .start_device(&serde_json::json!([
        {"type":"trellis_capabilities","required":["trellis.auth.v1:account.read"],"optional":[]}
        ]))
        .await
        .unwrap();
    admin_approves_device(
        &oauth_origin,
        device.user_code(),
        "trellis.auth.v1:account.read",
    )
    .await;
    let mut session = device.complete().await.unwrap();
    let identity = session.admission.credential.clone();
    let warm_native = NativeOAuthClient::open(
        root.join("warm-custody"),
        scope.clone(),
        initial_trust.clone(),
    )
    .await
    .unwrap();
    let warm_device = warm_native.start_device(&serde_json::json!([
        {"type":"trellis_capabilities","required":["trellis.auth.v1:account.read"],"optional":[]}
    ])).await.unwrap();
    admin_approves_device(
        &oauth_origin,
        warm_device.user_code(),
        "trellis.auth.v1:account.read",
    )
    .await;
    let warm = trellis_rs::client::TrellisClient::connect_user(UserConnectOptions::new(
        discovered.nats_servers.clone(),
        30_000,
        warm_device.complete().await.unwrap(),
    ))
    .await
    .unwrap();
    // Close the actual initial socket. A successful signed call must then use
    // the manager's replacement generation, without replacing this client.
    let baseline = warm.runtime_nats();
    baseline.drain().await.unwrap();
    let warm_input = serde_json::json!({});
    let warm_me = || {
        warm.request_json_value(
            trellis_runtime_apis::apis::trellis_auth_v1::rpc::SessionsMe::API_ID,
            trellis_protocol::CatalogActionIdentity {
                kind: trellis_protocol::ApiSurfaceKind::Rpc,
                name: "Sessions.Me".into(),
                direction: trellis_protocol::PermissionAction::Call,
            },
            trellis_runtime_apis::apis::trellis_auth_v1::rpc::SessionsMe::SUBJECT,
            &warm_input,
        )
    };
    let warm_initial = tokio::time::timeout(Duration::from_secs(30), async {
        let mut readiness = tokio::time::interval(Duration::from_millis(100));
        loop {
            readiness.tick().await;
            if baseline.flush().await.is_ok() {
                continue;
            }
            match warm_me().await {
                Ok(me) => break me,
                Err(TrellisClientError::AuthorizationUnavailable(_)) => {}
                // The baseline socket was deliberately drained. An in-flight
                // request may lose its subscription before a replacement
                // generation is published; only that exact transient closure
                // is eligible for another readiness probe.
                Err(TrellisClientError::NatsRequest(message))
                    if message.contains("subscribe failed: channel closed") => {}
                Err(error) => panic!("replacement socket signed readiness: {error:?}"),
            }
        }
    })
    .await
    .expect("replacement socket and authentic mirror coverage");
    assert!(baseline.flush().await.is_err());
    for step in 0..3 {
        assert_eq!(
            session.admission.credential.principal_id,
            identity.principal_id
        );
        assert_eq!(
            session.admission.credential.oauth_grant_id,
            identity.oauth_grant_id
        );
        assert_eq!(
            session.admission.credential.refresh_family_id,
            identity.refresh_family_id
        );
        assert_eq!(
            session.admission.credential.persistent_dpop_jkt,
            identity.persistent_dpop_jkt
        );
        let runtime_id = session.runtime_id.clone();
        let nkey = session.auth.session_nkey().unwrap();
        let pinned = session.trust.clone();
        let connected = trellis_rs::generated::Client::connect_user(UserConnectOptions::new(
            discovered.nats_servers.clone(),
            30_000,
            session,
        ))
        .await
        .unwrap();
        let auth =
            trellis_runtime_apis::apis::trellis_auth_v1::Client::from_generated(connected.clone());
        let input = trellis_runtime_apis::types::AuthEmpty {
            extra: Default::default(),
        };
        let me = tokio::select! {
            result = &mut runtime => panic!("production runtime exited before signed Sessions.Me at rotation step \
                {step}: {result:?}"),
            result = auth.sessions_me(&input) => result.unwrap_or_else(|error| panic!("signed Sessions.Me at rotation step {step}: {error:?}")),
        };
        assert_eq!(me.principal.principal_id.to_string(), identity.principal_id);
        let again = auth
            .sessions_me(&trellis_runtime_apis::types::AuthEmpty {
                extra: Default::default(),
            })
            .await
            .unwrap();
        assert_eq!(again.authorization_session_id, me.authorization_session_id);
        drop(auth);
        drop(connected);
        stop.stop();
        tokio::time::timeout(Duration::from_secs(30), &mut runtime)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        if step == 2 {
            break;
        }
        // Lose the warm client's final physical attachment while Auth is down.
        // Its next renewal must authenticate rotation and admit a fresh socket,
        // not depend on any predecessor connection surviving the restart.
        let lost = warm.runtime_nats();
        // Runtime shutdown may already have retired this attachment.
        let _ = lost.drain().await;
        assert!(lost.flush().await.is_err());
        // Rotate offline through the store, as an operator tool would.
        let pool = crate::storage::connect(&config).await.unwrap();
        let store = PostgresAuthorizationStore::open(pool, &config, &identity.transport_audience)
            .await
            .unwrap();
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64;
        let rotation =
            crate::platform::auth::tests::rotate_issuer(&store, &identity.principal_id, now)
                .await
                .unwrap();
        let expected = rotation
            .verify_successor(
                &pinned.issuer,
                &pinned.instance_id,
                &pinned.account,
                pinned.rotation_sequence,
                now,
            )
            .unwrap();
        drop(store);
        (stop, runtime) = start_runtime(&config, crate::RuntimeMode::All, &oauth_origin, &[]).await;
        warm.refresh_authorization_context().await.unwrap();
        let warm_renewed = tokio::time::timeout(Duration::from_secs(30), async {
            let mut readiness = tokio::time::interval(Duration::from_millis(100));
            loop {
                readiness.tick().await;
                if let Ok(me) = warm_me().await {
                    break me;
                }
            }
        })
        .await
        .expect("issuer rotation recovery without a surviving attachment");
        assert_eq!(warm_renewed["principal"], warm_initial["principal"]);
        session = NativeOAuthClient::open(custody.clone(), scope.clone(), pinned.clone())
            .await
            .unwrap()
            .resume()
            .await
            .unwrap();
        assert_eq!(session.trust.issuer, expected);
        assert_ne!(session.runtime_id, runtime_id);
        assert_ne!(session.auth.session_nkey().unwrap(), nkey);
    }
    tokio::task::spawn_blocking(move || broker.stop().unwrap())
        .await
        .unwrap();
}

/// A development installation serves sign-in on the Trellis port with its
/// generated certificate: a native client accepts it by fingerprint and
/// discovers it there, the Portal signs the administrator in and approves a
/// device login through it, that login connects and calls Trellis, and a
/// WebSocket upgrade on the same origin reaches NATS.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn development_mode_signs_in_and_relays_nats_on_the_trellis_port() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path();
    let reserved: Vec<_> = (0..4)
        .map(|_| trellis_local_nats::ReservedPort::reserve().unwrap())
        .collect();
    let ports: Vec<_> = reserved.iter().map(|reserved| reserved.port()).collect();
    let (config, mut broker) = installation(
        root,
        &ports,
        &format!("https://localhost:{}", ports[0]),
        "generated",
        None,
    )
    .await;
    let ca = config
        .tls
        .as_ref()
        .and_then(|tls| tls.generated_ca_certificate.clone())
        .expect("generated TLS names its CA");
    let origin = format!("https://localhost:{}", ports[0]);
    let issuer = origin.clone();
    let (stop, mut runtime) = start_runtime(
        &config,
        crate::RuntimeMode::All,
        &origin,
        std::slice::from_ref(&ca),
    )
    .await;

    // No CA file is installed: the client accepts the development
    // certificate by its issuer's fingerprint, as a browser user would.
    let ca_fingerprint = {
        use rustls::pki_types::pem::PemObject as _;
        use sha2::Digest as _;
        let der = rustls::pki_types::CertificateDer::from_pem_file(&ca).unwrap();
        sha2::Sha256::digest(der.as_ref())
            .iter()
            .map(|byte| format!("{byte:02X}"))
            .collect::<Vec<_>>()
            .join(":")
    };
    let acceptance = CertificateAcceptance {
        directory: root.join("accepted"),
        fingerprint: None,
        interactive: false,
    };
    match discover_accepting_certificate(&issuer, &acceptance).await {
        Err(CertificateAcceptanceError::Untrusted { fingerprint, .. }) => {
            assert_eq!(fingerprint, ca_fingerprint);
        }
        other => panic!("an unvouched certificate was not refused: {other:?}"),
    }
    let wrong = CertificateAcceptance {
        fingerprint: Some("00".repeat(32)),
        ..acceptance.clone()
    };
    assert!(matches!(
        discover_accepting_certificate(&issuer, &wrong).await,
        Err(CertificateAcceptanceError::Mismatch { .. })
    ));
    let accepting = CertificateAcceptance {
        fingerprint: Some(ca_fingerprint.clone()),
        ..acceptance.clone()
    };
    discover_accepting_certificate(&issuer, &accepting)
        .await
        .unwrap_or_else(|error| panic!("accepting the presented certificate failed: {error}"));
    // Remembered: the next discovery needs no fingerprint.
    let discovered = discover_accepting_certificate(&issuer, &acceptance)
        .await
        .unwrap_or_else(|error| panic!("the remembered certificate was not used: {error}"));
    assert_eq!(discovered.issuer, issuer);
    let native = NativeOAuthClient::open(
        root.join("custody"),
        NativeCredentialScope {
            issuer: discovered.issuer.clone(),
            instance_id: discovered.trust.instance_id.clone(),
            account: discovered.trust.account.clone(),
            client_id: "trellis.cli".into(),
            credential_handle: ulid::Ulid::generate(),
        },
        discovered.trust.clone(),
    )
    .await
    .unwrap();
    let device = native
        .start_device(&serde_json::json!([
        {"type":"trellis_capabilities","required":["trellis.auth.v1:account.read"],"optional":[]}
        ]))
        .await
        .unwrap();

    // The Portal, as a browser drives it, on the Trellis origin.
    let http = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .no_proxy()
        .add_root_certificate(reqwest::Certificate::from_pem(&std::fs::read(&ca).unwrap()).unwrap())
        .timeout(Duration::from_secs(30))
        .build()
        .unwrap();
    // The Console is part of the same origin, at /console, and its sign-in
    // returns there.
    let landing = http.get(format!("{origin}/")).send().await.unwrap();
    assert_eq!(landing.headers()[reqwest::header::LOCATION], "/console/");
    let console = http
        .get(format!("{origin}/console/admin"))
        .send()
        .await
        .unwrap();
    assert!(console.status().is_success());
    assert!(console.text().await.unwrap().contains("runtime-config.js"));
    let runtime_config = http
        .get(format!("{origin}/assets/web/runtime-config.js"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(
        runtime_config.contains(&format!(r#""callbackUri":"{origin}/console/login""#)),
        "{runtime_config}"
    );
    let cookies = |response: &reqwest::Response| {
        response
            .headers()
            .get_all(reqwest::header::SET_COOKIE)
            .iter()
            .map(|header| {
                header
                    .to_str()
                    .unwrap()
                    .split(';')
                    .next()
                    .unwrap()
                    .to_owned()
            })
            .collect::<Vec<_>>()
    };
    let response = http.get(format!("{issuer}/device")).send().await.unwrap();
    assert!(response.status().is_redirection(), "{}", response.status());
    let session_cookies = cookies(&response);
    let csrf = session_cookies
        .iter()
        .find_map(|cookie| cookie.strip_prefix("__Host-trellis-portal-csrf="))
        .unwrap()
        .to_owned();
    let transaction = url::Url::parse(&issuer)
        .unwrap()
        .join(response.headers()["location"].to_str().unwrap())
        .unwrap()
        .query_pairs()
        .find(|(key, _)| key == "transaction")
        .unwrap()
        .1
        .into_owned();
    let response = http
        .post(format!("{issuer}/portal/login"))
        .header("Origin", &origin)
        .header("Cookie", session_cookies.join("; "))
        .form(&[
            ("csrf", csrf.as_str()),
            ("username", "admin"),
            ("password", "a strong bootstrap password"),
            ("request_id", transaction.as_str()),
        ])
        .send()
        .await
        .unwrap();
    assert!(response.status().is_success(), "{}", response.status());
    let cookie = cookies(&response).join("; ");
    for (path, field) in [
        ("/portal/device", ("user_code", device.user_code())),
        ("/portal/device/confirm", ("decision", "confirm")),
    ] {
        let response = http
            .post(format!("{issuer}{path}"))
            .header("Origin", &origin)
            .header("Cookie", &cookie)
            .form(&[
                ("csrf", csrf.as_str()),
                ("transaction", transaction.as_str()),
                field,
            ])
            .send()
            .await
            .unwrap();
        assert!(response.status().is_redirection(), "{}", response.status());
    }
    let view: serde_json::Value = http
        .get(format!("{issuer}/portal/authorization/{transaction}"))
        .header("Cookie", &cookie)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let response = http
        .post(format!("{issuer}/portal/approve"))
        .header("Origin", &origin)
        .header("Cookie", &cookie)
        .form(&[
            ("csrf", csrf.as_str()),
            ("transaction", transaction.as_str()),
            ("presentation", view["presentationId"].as_str().unwrap()),
            ("decision", "approve"),
            ("approved", "trellis.auth.v1:account.read"),
        ])
        .send()
        .await
        .unwrap();
    assert!(response.status().is_redirection(), "{}", response.status());

    let session = device.complete().await.unwrap();
    let principal = session.admission.credential.principal_id.clone();
    let client = trellis_rs::client::TrellisClient::connect_user(UserConnectOptions::new(
        discovered.nats_servers.clone(),
        30_000,
        session,
    ))
    .await
    .unwrap();
    let me = client
        .request_json_value(
            trellis_runtime_apis::apis::trellis_auth_v1::rpc::SessionsMe::API_ID,
            trellis_protocol::CatalogActionIdentity {
                kind: trellis_protocol::ApiSurfaceKind::Rpc,
                name: "Sessions.Me".into(),
                direction: trellis_protocol::PermissionAction::Call,
            },
            trellis_runtime_apis::apis::trellis_auth_v1::rpc::SessionsMe::SUBJECT,
            &serde_json::json!({}),
        )
        .await
        .unwrap();
    assert!(me.to_string().contains(&principal), "{me}");
    drop(client);

    // A WebSocket upgrade on the Trellis origin, at its root like any path,
    // reaches the broker. Upgrades are an HTTP/1.1 mechanism.
    let upgraded = reqwest::Client::builder()
        .no_proxy()
        .http1_only()
        .add_root_certificate(reqwest::Certificate::from_pem(&std::fs::read(&ca).unwrap()).unwrap())
        .build()
        .unwrap()
        .get(format!("{origin}/"))
        .header("Connection", "Upgrade")
        .header("Upgrade", "websocket")
        .header("Sec-WebSocket-Version", "13")
        .header("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
        .send()
        .await
        .unwrap();
    assert_eq!(upgraded.status(), reqwest::StatusCode::SWITCHING_PROTOCOLS);

    // A server whose certificate no longer comes from the accepted issuer,
    // such as another installation's, is refused.
    let other = trellis_bootstrap::ensure_generated_tls(
        &root.join("other"),
        "Another installation",
        &["localhost".to_owned()],
        time::Duration::days(30),
    )
    .unwrap();
    let remembered = std::fs::read_dir(root.join("accepted"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    std::fs::copy(&other.ca_certificate, &remembered).unwrap();
    match discover_accepting_certificate(&issuer, &acceptance).await {
        Err(CertificateAcceptanceError::Changed { .. }) => {}
        other => panic!("a changed certificate was not refused: {other:?}"),
    }

    stop.stop();
    tokio::time::timeout(Duration::from_secs(30), &mut runtime)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    tokio::task::spawn_blocking(move || broker.stop().unwrap())
        .await
        .unwrap();
    drop(reserved);
}

/// An owner's stop request ends the runtime whenever it arrives during
/// startup: one made before the runtime runs, and one made while it is still
/// connecting and taking its leases. Either way it returns promptly and leaves
/// no owner lease behind for the next runtime to wait out.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stop_requested_during_startup_ends_the_runtime() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path();
    let reserved: Vec<_> = (0..4)
        .map(|_| trellis_local_nats::ReservedPort::reserve().unwrap())
        .collect();
    let ports: Vec<_> = reserved.iter().map(|reserved| reserved.port()).collect();
    let origin = format!("http://127.0.0.1:{}", ports[0]);
    let (config, mut broker) =
        installation(root, &ports, &origin, "loopback_development", None).await;
    let nats = config.resolve_nats_runtime().unwrap();
    let client = crate::supervisor::nats_connect_options(&nats, &nats.trellis_creds)
        .unwrap()
        .connect(nats.server_urls())
        .await
        .unwrap();
    use futures_util::StreamExt as _;
    let leases = config.resolve_leases().unwrap();
    let manager = crate::leases::LeaseManager::open(
        async_nats::jetstream::new(client.clone()),
        &leases,
        "first",
    )
    .await
    .unwrap();
    let key = "bootstrap.broker_reconcile";
    let guard = manager
        .acquire(crate::leases::LeaseKey::new(key))
        .await
        .unwrap();
    let mut attempts = client
        .subscribe(format!("$KV.{}.{key}", leases.bucket))
        .await
        .unwrap();
    client.flush().await.unwrap();

    let pid = std::fs::read_to_string(root.join("runtime/nats-server.pid")).unwrap();
    let signal = |signal: &str| {
        assert!(std::process::Command::new("kill")
            .args([signal, pid.trim()])
            .status()
            .unwrap()
            .success());
    };
    for stopped_before_start in [true, false] {
        let stop = crate::shutdown::StopHandle::new();
        if stopped_before_start {
            stop.stop();
        } else {
            // The broker does not answer, so the runtime is still connecting
            // when its owner stops it.
            signal("-STOP");
        }
        let mut runtime = AbortOnDropHandle::new(tokio::spawn(crate::run_with_stop(
            crate::RuntimeOptions {
                mode: crate::RuntimeMode::All,
                config: config.clone(),
                reset_admin: false,
                nats_override: None,
            },
            Some(stop.clone()),
        )));
        if !stopped_before_start {
            tokio::time::sleep(Duration::from_secs(1)).await;
            stop.stop();
            tokio::time::sleep(Duration::from_secs(1)).await;
            signal("-CONT");
        }
        tokio::time::timeout(Duration::from_secs(30), &mut runtime)
            .await
            .unwrap_or_else(|_| {
                panic!("stopped_before_start={stopped_before_start}: the runtime ignored its stop")
            })
            .unwrap()
            .unwrap();
    }

    // Stop a running contender only once its attempt reaches JetStream.
    let stop = crate::shutdown::StopHandle::new();
    let contender = crate::run_with_stop(
        crate::RuntimeOptions {
            mode: crate::RuntimeMode::All,
            config,
            reset_admin: false,
            nats_override: None,
        },
        Some(stop.clone()),
    );
    let (result, ()) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(contender, async {
            attempts.next().await.unwrap();
            stop.stop();
        })
    })
    .await
    .expect("runtime did not stop while waiting for bootstrap ownership");
    result.unwrap();
    manager
        .release(guard)
        .await
        .expect("contender disturbed the first holder");

    tokio::task::spawn_blocking(move || broker.stop().unwrap())
        .await
        .unwrap();
    drop(reserved);
}

/// Every stream the Trellis user reaches on a broker: its configuration, its
/// last sequence, which any write to it advances, and its durable consumers'
/// configurations.
async fn broker_inventory(client: &async_nats::Client) -> BTreeMap<String, serde_json::Value> {
    use futures_util::TryStreamExt as _;
    let jetstream = async_nats::jetstream::new(client.clone());
    let names: Vec<String> = jetstream.stream_names().try_collect().await.unwrap();
    let mut inventory = BTreeMap::new();
    for name in names {
        let mut stream = jetstream.get_stream(&name).await.unwrap();
        let info = stream.info().await.unwrap().clone();
        let consumers: BTreeMap<String, serde_json::Value> = stream
            .consumers()
            .try_filter(|consumer| std::future::ready(consumer.config.durable_name.is_some()))
            .map_ok(|consumer| {
                (
                    consumer.name.clone(),
                    serde_json::to_value(&consumer.config).unwrap(),
                )
            })
            .try_collect()
            .await
            .unwrap();
        inventory.insert(
            name,
            serde_json::json!({
                "config": info.config,
                "lastSequence": info.state.last_sequence,
                "consumers": consumers,
            }),
        );
    }
    inventory
}

/// A runtime pointed at another installation's broker, holding that broker's
/// Trellis NATS user, refuses it before writing anything there: neither the
/// platform nor a role started apart from it creates or changes a stream, a
/// bucket, a lease or a consumer. On its own installation's broker, a role
/// apart from the platform that starts before the platform has bound the
/// broker waits without writing, and once the platform binds it, takes its
/// lease and becomes ready.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_runtime_refuses_another_installations_broker_without_touching_it() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path();
    let reserved: Vec<_> = (0..9)
        .map(|_| trellis_local_nats::ReservedPort::reserve().unwrap())
        .collect();
    let ports: Vec<_> = reserved.iter().map(|reserved| reserved.port()).collect();
    let run = |mode, config: &crate::RuntimeConfig| {
        let stop = crate::shutdown::StopHandle::new();
        let runtime = AbortOnDropHandle::new(tokio::spawn(crate::run_with_stop(
            crate::RuntimeOptions {
                mode,
                config: config.clone(),
                reset_admin: false,
                nats_override: None,
            },
            Some(stop.clone()),
        )));
        (stop, runtime)
    };
    let connect = |config: &crate::RuntimeConfig| {
        let nats = config.resolve_nats_runtime().unwrap();
        async move {
            crate::supervisor::nats_connect_options(&nats, &nats.trellis_creds)
                .unwrap()
                .connect(nats.server_urls())
                .await
                .unwrap()
        }
    };

    // Their installation has started once, so its broker is bound to it.
    let their_origin = format!("http://127.0.0.1:{}", ports[0]);
    let (theirs, mut their_broker) = installation(
        &root.join("theirs"),
        &ports[..4],
        &their_origin,
        "loopback_development",
        None,
    )
    .await;
    let (stop, mut runtime) =
        start_runtime(&theirs, crate::RuntimeMode::All, &their_origin, &[]).await;
    stop.stop();
    tokio::time::timeout(Duration::from_secs(30), &mut runtime)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let their_client = connect(&theirs).await;
    let before = broker_inventory(&their_client).await;

    // Ours names their broker and its Trellis user by mistake.
    let our_origin = format!("http://127.0.0.1:{}", ports[4]);
    let (ours, mut our_broker) = installation(
        &root.join("ours"),
        &ports[4..8],
        &our_origin,
        "loopback_development",
        None,
    )
    .await;
    let mut misdirected = ours.clone();
    misdirected.nats.as_mut().unwrap().servers = theirs.nats.as_ref().unwrap().servers.clone();
    misdirected
        .secrets
        .nats
        .users
        .trellis
        .clone_from(&theirs.secrets.nats.users.trellis);
    let mut results = Vec::new();
    for mode in [crate::RuntimeMode::All, crate::RuntimeMode::Jobs] {
        let (stop, mut runtime) = run(mode, &misdirected);
        let result = match tokio::time::timeout(Duration::from_secs(15), &mut runtime).await {
            Ok(result) => Some(result.unwrap()),
            Err(_) => {
                stop.stop();
                let _ = tokio::time::timeout(Duration::from_secs(30), &mut runtime).await;
                None
            }
        };
        results.push((mode, result));
    }
    assert_eq!(
        broker_inventory(&their_client).await,
        before,
        "a runtime of another installation changed this broker"
    );
    let their_instance = theirs.auth.as_ref().unwrap().instance_id.clone().unwrap();
    for (mode, result) in results {
        assert!(
            matches!(
                &result,
                Some(Err(crate::RuntimeError::BrokerIdentity(reason)))
                    if reason.contains(&their_instance)
            ),
            "{mode} did not refuse another installation's broker: {result:?}"
        );
    }

    // On our own broker, a role started before the platform waits for the
    // platform to bind it, writing nothing meanwhile.
    let our_client = connect(&ours).await;
    let mut role = ours.clone();
    role.http.as_mut().unwrap().port = Some(ports[8]);
    let (role_stop, mut role_runtime) = run(crate::RuntimeMode::Jobs, &role);
    for _ in 0..8 {
        tokio::select! {
            result = &mut role_runtime => panic!("the role exited while waiting: {result:?}"),
            () = tokio::time::sleep(Duration::from_millis(250)) => {}
        }
    }
    assert_eq!(
        broker_inventory(&our_client).await,
        BTreeMap::new(),
        "a role wrote to a broker its platform had not bound"
    );
    let (platform_stop, mut platform) =
        start_runtime(&ours, crate::RuntimeMode::Platform, &our_origin, &[]).await;
    // It then carries on: it takes its work's lease, and has the platform
    // prepare its provider, so it serves.
    let leases = async_nats::jetstream::new(our_client.clone());
    let bucket = ours.resolve_leases().unwrap().bucket;
    let http = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(2))
        .build()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            tokio::select! {
                result = &mut role_runtime => panic!("the role exited: {result:?}"),
                () = tokio::time::sleep(Duration::from_millis(200)) => {}
            }
            let Ok(leases) = leases.get_key_value(&bucket).await else {
                continue;
            };
            if leases
                .get("projector.jobs.default")
                .await
                .unwrap()
                .is_some()
                && http
                    .get(format!("http://127.0.0.1:{}/readyz", ports[8]))
                    .send()
                    .await
                    .is_ok_and(|response| response.status().is_success())
            {
                break;
            }
        }
    })
    .await
    .expect("the role took its lease and became ready once the platform bound the broker");

    role_stop.stop();
    platform_stop.stop();
    for runtime in [&mut role_runtime, &mut platform] {
        tokio::time::timeout(Duration::from_secs(30), runtime)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }
    tokio::task::spawn_blocking(move || {
        their_broker.stop().unwrap();
        our_broker.stop().unwrap();
    })
    .await
    .unwrap();
    drop(reserved);
}

/// In a split deployment, each role started apart from the platform has the
/// platform's Auth prepare its built-in provider: the Jobs, Health and Events
/// roles become ready, and a Jobs RPC is answered by the Jobs role. A second
/// Jobs runtime stands by and takes over, preparing again, once the first
/// stops. A request not signed with the role's seed prepares nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn split_roles_have_auth_prepare_their_providers_and_serve() {
    use base64::Engine as _;
    let _ = rustls::crypto::ring::default_provider().install_default();
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path();
    let reserved: Vec<_> = (0..8)
        .map(|_| trellis_local_nats::ReservedPort::reserve().unwrap())
        .collect();
    let ports: Vec<_> = reserved.iter().map(|reserved| reserved.port()).collect();
    let origin = format!("http://127.0.0.1:{}", ports[0]);
    let (mut config, mut broker) =
        installation(root, &ports[..4], &origin, "loopback_development", None).await;
    let leases = config
        .leases
        .as_mut()
        .expect("an installation configures leases");
    leases.ttl_ms = Some(3_000);
    leases.renew_ms = Some(1_000);
    let (platform_stop, mut platform) =
        start_runtime(&config, crate::RuntimeMode::Platform, &origin, &[]).await;
    let http = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(2))
        .build()
        .unwrap();
    let ready = |port: u16| {
        let http = http.clone();
        async move {
            http.get(format!("http://127.0.0.1:{port}/readyz"))
                .send()
                .await
                .is_ok_and(|response| response.status().is_success())
        }
    };
    let role = |mode, port| {
        let mut role = config.clone();
        role.http.as_mut().unwrap().port = Some(port);
        let stop = crate::shutdown::StopHandle::new();
        let runtime = AbortOnDropHandle::new(tokio::spawn(crate::run_with_stop(
            crate::RuntimeOptions {
                mode,
                config: role,
                reset_admin: false,
                nats_override: None,
            },
            Some(stop.clone()),
        )));
        (stop, runtime)
    };

    // A caller holding the Trellis NATS user but not the Jobs role's seed is
    // refused, and the Jobs provider stays unprovisioned: it cannot connect.
    let nats = config.resolve_nats_runtime().unwrap();
    let operational = crate::supervisor::nats_connect_options(&nats, &nats.trellis_creds)
        .unwrap()
        .connect(nats.server_urls())
        .await
        .unwrap();
    let forged = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode([7; 32]);
    let refused = crate::platform::request_builtin_preparation(
        &operational,
        &config,
        crate::platform::LiveProviderRole::Jobs,
        &forged,
    )
    .await;
    assert!(
        matches!(&refused, Err(crate::RuntimeError::Platform(reason)) if reason.contains("refused")),
        "Auth prepared a provider for a caller without its seed: {refused:?}"
    );
    let jobs_seed =
        crate::platform::load_live_provider_seed(&config, crate::platform::LiveProviderRole::Jobs)
            .unwrap();
    let trust = discover_native_oauth(&origin, &[]).await.unwrap().trust;
    let unprovisioned = crate::platform::connect_builtin_live_provider(
        crate::platform::LiveProviderRole::Jobs,
        &jobs_seed,
        crate::platform::BuiltinLiveProviderConnectOptions {
            nats_servers: nats.server_urls(),
            trust,
            timeout_ms: 5_000,
        },
    )
    .await;
    assert!(
        unprovisioned.is_err(),
        "a refused request provisioned the Jobs provider"
    );
    drop(unprovisioned);

    // Each role apart from the platform becomes ready.
    let (jobs_stop, mut jobs) = role(crate::RuntimeMode::Jobs, ports[4]);
    let (health_stop, mut health) = role(crate::RuntimeMode::Health, ports[6]);
    let (events_stop, mut events) = role(crate::RuntimeMode::Events, ports[7]);
    tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            tokio::select! {
                result = &mut platform => panic!("the platform exited: {result:?}"),
                result = &mut jobs => panic!("the Jobs role exited: {result:?}"),
                result = &mut health => panic!("the Health role exited: {result:?}"),
                result = &mut events => panic!("the Events role exited: {result:?}"),
                () = tokio::time::sleep(Duration::from_millis(200)) => {}
            }
            if ready(ports[4]).await && ready(ports[6]).await && ready(ports[7]).await {
                break;
            }
        }
    })
    .await
    .expect("the Jobs, Health and Events roles became ready");

    // Active-active HA: a second Jobs runtime serves alongside the first while
    // sharing PostgreSQL and coordinating the single-writer projector lease.
    let (standby_stop, mut standby) = role(crate::RuntimeMode::Jobs, ports[5]);
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            tokio::select! {
                result = &mut standby => panic!("the second Jobs runtime exited: {result:?}"),
                () = tokio::time::sleep(Duration::from_millis(200)) => {}
            }
            if ready(ports[5]).await {
                break;
            }
        }
    })
    .await
    .expect("the second Jobs runtime became ready active-active");
    assert!(
        ready(ports[4]).await,
        "the second Jobs runtime disrupted the first"
    );

    // The Jobs role answers Jobs RPCs; the platform runs no Jobs of its own.
    let discovered = discover_native_oauth(&origin, &[]).await.unwrap();
    let native = NativeOAuthClient::open(
        root.join("custody"),
        NativeCredentialScope {
            issuer: discovered.issuer.clone(),
            instance_id: discovered.trust.instance_id.clone(),
            account: discovered.trust.account.clone(),
            client_id: "trellis.cli".into(),
            credential_handle: ulid::Ulid::generate(),
        },
        discovered.trust.clone(),
    )
    .await
    .unwrap();
    let device = native
        .start_device(&serde_json::json!([
        {"type":"trellis_capabilities","required":["trellis.jobs.v1:jobs.query"],"optional":[]}
        ]))
        .await
        .unwrap();
    admin_approves_device(&origin, device.user_code(), "trellis.jobs.v1:jobs.query").await;
    let jobs_api = trellis_runtime_apis::apis::trellis_jobs_v1::Client::from_generated(
        trellis_rs::generated::Client::connect_user(UserConnectOptions::new(
            discovered.nats_servers.clone(),
            30_000,
            device.complete().await.unwrap(),
        ))
        .await
        .unwrap(),
    );
    let jobs_query = |stage: &'static str| {
        let jobs_api = &jobs_api;
        async move {
            let request = serde_json::from_value(serde_json::json!({})).unwrap();
            tokio::time::timeout(Duration::from_secs(60), async {
                loop {
                    match jobs_api.query(&request).await {
                        Ok(listed) => break listed,
                        Err(error) => tracing::info!(%error, stage, "Jobs.Query not answered yet"),
                    }
                    tokio::time::sleep(Duration::from_millis(250)).await;
                }
            })
            .await
            .unwrap_or_else(|_| panic!("no Jobs role answered Jobs.Query {stage}"))
        }
    };
    jobs_query("from the first Jobs role").await;

    // Once the first stops, the standby takes the lease, has its provider
    // prepared again, and serves.
    jobs_stop.stop();
    tokio::time::timeout(Duration::from_secs(30), &mut jobs)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            tokio::select! {
                result = &mut standby => panic!("the standby Jobs runtime exited: {result:?}"),
                () = tokio::time::sleep(Duration::from_millis(200)) => {}
            }
            if ready(ports[5]).await {
                break;
            }
        }
    })
    .await
    .expect("the standby Jobs runtime took over");
    jobs_query("from the standby Jobs role").await;
    drop(jobs_api);

    for stop in [&standby_stop, &health_stop, &events_stop, &platform_stop] {
        stop.stop();
    }
    for runtime in [&mut standby, &mut health, &mut events, &mut platform] {
        tokio::time::timeout(Duration::from_secs(30), runtime)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }
    tokio::task::spawn_blocking(move || broker.stop().unwrap())
        .await
        .unwrap();
    drop(reserved);
}

/// Signs in to the Portal at `origin` as the installation's administrator
/// and approves the device login `user_code` for `capability`.
async fn admin_approves_device(origin: &str, user_code: &str, capability: &str) {
    let http = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .no_proxy()
        .timeout(Duration::from_secs(30))
        .build()
        .unwrap();
    let cookies = |response: &reqwest::Response| {
        response
            .headers()
            .get_all(reqwest::header::SET_COOKIE)
            .iter()
            .map(|header| {
                header
                    .to_str()
                    .unwrap()
                    .split(';')
                    .next()
                    .unwrap()
                    .to_owned()
            })
            .collect::<Vec<_>>()
    };
    let response = http.get(format!("{origin}/device")).send().await.unwrap();
    assert!(response.status().is_redirection());
    let cookie = cookies(&response);
    let csrf = cookie
        .iter()
        .find_map(|cookie| cookie.strip_prefix("__Host-trellis-portal-csrf="))
        .unwrap()
        .to_owned();
    let transaction = url::Url::parse(origin)
        .unwrap()
        .join(response.headers()["location"].to_str().unwrap())
        .unwrap()
        .query_pairs()
        .find(|(key, _)| key == "transaction")
        .unwrap()
        .1
        .into_owned();
    let response = http
        .post(format!("{origin}/portal/login"))
        .header("Origin", origin)
        .header("Cookie", cookie.join("; "))
        .form(&[
            ("csrf", csrf.as_str()),
            ("username", "admin"),
            ("password", "a strong bootstrap password"),
            ("request_id", transaction.as_str()),
        ])
        .send()
        .await
        .unwrap();
    assert!(response.status().is_success());
    let cookie = cookies(&response).join("; ");
    for (path, field) in [
        ("/portal/device", ("user_code", user_code)),
        ("/portal/device/confirm", ("decision", "confirm")),
    ] {
        let response = http
            .post(format!("{origin}{path}"))
            .header("Origin", origin)
            .header("Cookie", cookie.as_str())
            .form(&[
                ("csrf", csrf.as_str()),
                ("transaction", transaction.as_str()),
                field,
            ])
            .send()
            .await
            .unwrap();
        assert!(response.status().is_redirection());
    }
    let response = http
        .get(format!("{origin}/portal/authorization/{transaction}"))
        .header("Cookie", cookie.as_str())
        .send()
        .await
        .unwrap();
    assert!(response.status().is_success());
    let view: serde_json::Value = response.json().await.unwrap();
    let response = http
        .post(format!("{origin}/portal/approve"))
        .header("Origin", origin)
        .header("Cookie", cookie.as_str())
        .form(&[
            ("csrf", csrf.as_str()),
            ("transaction", transaction.as_str()),
            ("presentation", view["presentationId"].as_str().unwrap()),
            ("decision", "approve"),
            ("approved", capability),
        ])
        .send()
        .await
        .unwrap();
    assert!(response.status().is_redirection());
}

/// A NATS connection that fails in transit is tried again: a broker that does
/// not answer for longer than one connection attempt's timeout, as one may on
/// a loaded host, still lets Auth connect once it answers.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_nats_connection_that_fails_in_transit_is_retried() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path();
    let reserved: Vec<_> = (0..4)
        .map(|_| trellis_local_nats::ReservedPort::reserve().unwrap())
        .collect();
    let ports: Vec<_> = reserved.iter().map(|reserved| reserved.port()).collect();
    let origin = format!("http://127.0.0.1:{}", ports[0]);
    let (config, mut broker) =
        installation(root, &ports, &origin, "loopback_development", None).await;
    let nats = config.resolve_nats_runtime().unwrap();
    let (auth_creds, _) = nats.platform_creds().unwrap();
    let pid = std::fs::read_to_string(root.join("runtime/nats-server.pid")).unwrap();
    let signal = |signal: &str| {
        assert!(std::process::Command::new("kill")
            .args([signal, pid.trim()])
            .status()
            .unwrap()
            .success());
    };

    signal("-STOP");
    let started = tokio::time::Instant::now();
    let connecting = tokio::spawn({
        let nats = nats.clone();
        let auth_creds = auth_creds.to_owned();
        async move { crate::supervisor::connect_nats(&nats, &auth_creds, || false).await }
    });
    // Longer than the five-second timeout of one connection attempt.
    tokio::time::sleep(Duration::from_secs(7)).await;
    signal("-CONT");
    let client = tokio::time::timeout(Duration::from_secs(20), connecting)
        .await
        .expect("the connection kept failing after the broker answered")
        .unwrap()
        .expect("a connection that timed out was not tried again");
    assert!(started.elapsed() > Duration::from_secs(7));
    client.flush().await.unwrap();

    tokio::task::spawn_blocking(move || broker.stop().unwrap())
        .await
        .unwrap();
    drop(reserved);
}

/// A broker certificate that doesn't verify ends a connection attempt at
/// once: one not issued for the address dialled, or from a CA Trellis doesn't
/// trust. The runtime doesn't retry it, and a role's built-in provider ends
/// rather than standing by, while a broker that doesn't answer leaves the
/// provider standing by. Named as its certificate names it, the same broker
/// serves, also at a `nats://` URL, and the runtime's connection reconnects to
/// it over TLS after it restarts.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_broker_certificate_that_does_not_verify_is_refused_at_once() {
    use futures_util::StreamExt as _;
    use trellis_rs::client::RuntimeAuthorizationTrust;
    let _ = rustls::crypto::ring::default_provider().install_default();
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path();
    let reserved: Vec<_> = (0..5)
        .map(|_| trellis_local_nats::ReservedPort::reserve().unwrap())
        .collect();
    let ports: Vec<_> = reserved.iter().map(|reserved| reserved.port()).collect();
    // A certificate for localhost alone, and a CA that didn't issue it.
    let mut issued = Vec::new();
    for name in ["certificates", "other"] {
        let out = root.join(name);
        let made = tokio::process::Command::new(server_binary())
            .args(["tls", "issue", "--host", "localhost", "--out"])
            .arg(&out)
            .output()
            .await
            .unwrap();
        assert!(
            made.status.success(),
            "tls issue failed: {}",
            String::from_utf8_lossy(&made.stderr)
        );
        issued.push(out);
    }
    let (certificates, other) = (&issued[0], &issued[1]);
    let origin = format!("http://127.0.0.1:{}", ports[0]);
    let (config, mut broker) = installation(
        root,
        &ports,
        &origin,
        "loopback_development",
        Some(certificates),
    )
    .await;
    let (stop, mut runtime) = start_runtime(&config, crate::RuntimeMode::All, &origin, &[]).await;
    let nats = config.resolve_nats_runtime().unwrap();
    let at = |servers: &str, ca: &std::path::Path, name: Option<&str>| {
        crate::config::ResolvedRuntimeNatsConfig {
            servers: servers.replace("PORT", &ports[1].to_string()),
            ca_certificate: Some(ca.join("ca.crt")),
            tls_server_name: name.map(str::to_owned),
            ..nats.clone()
        }
    };

    for (refused, why) in [
        (
            at("tls://127.0.0.1:PORT", certificates, None),
            "not valid for",
        ),
        (
            at("tls://localhost:PORT", other, None),
            "invalid peer certificate",
        ),
    ] {
        let started = tokio::time::Instant::now();
        match crate::supervisor::connect_nats(&refused, &refused.trellis_creds, || false).await {
            Ok(_) => panic!(
                "{} connected with a certificate that doesn't verify",
                refused.servers
            ),
            Err(error) => {
                assert!(error.to_string().contains(why), "{error}");
                assert!(
                    started.elapsed() < Duration::from_secs(5),
                    "a certificate that doesn't verify was retried: {error}"
                );
            }
        }
    }
    for served in [
        at("tls://127.0.0.1:PORT", certificates, Some("localhost")),
        at("nats://localhost:PORT", certificates, None),
    ] {
        crate::supervisor::connect_nats(&served, &served.trellis_creds, || false)
            .await
            .unwrap_or_else(|error| panic!("{} was refused: {error}", served.servers))
            .flush()
            .await
            .unwrap();
    }

    let seed =
        crate::platform::load_live_provider_seed(&config, crate::platform::LiveProviderRole::Jobs)
            .unwrap();
    let trust = discover_native_oauth(&origin, &[]).await.unwrap().trust;
    for (servers, ca, stands_by) in [
        (format!("tls://127.0.0.1:{}", ports[1]), certificates, false),
        (format!("tls://localhost:{}", ports[1]), other, false),
        // Nothing listens there.
        (format!("tls://localhost:{}", ports[4]), certificates, true),
    ] {
        let connected = crate::platform::connect_builtin_live_provider(
            crate::platform::LiveProviderRole::Jobs,
            &seed,
            crate::platform::BuiltinLiveProviderConnectOptions {
                nats_servers: vec![servers.clone()],
                trust: RuntimeAuthorizationTrust {
                    root_certificates: vec![ca.join("ca.crt")],
                    ..trust.clone()
                },
                timeout_ms: 5_000,
            },
        )
        .await;
        match (connected, stands_by) {
            (Err(crate::RuntimeError::AuthUnavailable(_)), true)
            | (Err(crate::RuntimeError::Platform(_)), false) => {}
            (Err(error), _) => panic!("{servers}: {error:?}"),
            (Ok(_), _) => panic!("{servers}: the provider connected"),
        }
    }
    stop.stop();
    tokio::time::timeout(Duration::from_secs(30), &mut runtime)
        .await
        .unwrap()
        .unwrap()
        .unwrap();

    let client = crate::supervisor::connect_nats(&nats, &nats.trellis_creds, || false)
        .await
        .unwrap();
    let mut received = client.subscribe("restart.check").await.unwrap();
    tokio::task::spawn_blocking(move || broker.stop().unwrap())
        .await
        .unwrap();
    let mut broker = start_broker(root, &root.join("config"), [ports[1], ports[2], ports[3]]).await;
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let _ = client.publish("restart.check", "after".into()).await;
            if let Ok(Some(message)) =
                tokio::time::timeout(Duration::from_millis(500), received.next()).await
            {
                break message;
            }
        }
    })
    .await
    .expect("the connection did not come back after the broker restarted");

    tokio::task::spawn_blocking(move || broker.stop().unwrap())
        .await
        .unwrap();
    drop(reserved);
}
