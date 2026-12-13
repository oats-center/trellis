//! Phase 5 live integration tests covering active-active two-replica HA
//! (shared generated TLS from PostgreSQL, cross-replica DPoP nonce validation,
//! projector lease failover, and `--reseal-only` storage key rotation) and
//! multi-tenant workspace backup/restore recovery.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use oauth_as::jwt::{EcdsaP256Key, JwsSigner as _};
use sha2::{Digest as _, Sha256};
use sqlx::postgres::PgPoolOptions;
use tokio_util::task::AbortOnDropHandle;
use trellis_runtime::{
    RuntimeConfig, RuntimeError, RuntimeMode, RuntimeOptions, RuntimePathDefaults, Secrets,
    SECRETS_FILE,
};

fn nats_binary_source() -> trellis_local_nats::NatsBinarySource {
    if let Some(path) = std::env::var_os("TRELLIS_NATS_SERVER_BIN") {
        return trellis_local_nats::NatsBinarySource::Path(PathBuf::from(path));
    }
    let fallback =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../target/test-nats/2.15.3/nats-server");
    if fallback.is_file() {
        return trellis_local_nats::NatsBinarySource::Path(fallback);
    }
    trellis_local_nats::NatsBinarySource::PathLookup
}

fn path_defaults(root: &Path) -> RuntimePathDefaults {
    RuntimePathDefaults {
        data: root.join("data"),
        state: root.join("state"),
        cache: root.join("cache"),
        runtime: root.join("runtime"),
        logs: root.join("logs"),
    }
}

fn write_nats_operator_config(config_dir: &Path, [nats, monitor, websocket]: [u16; 3]) {
    let operator = trellis_bootstrap::NatsOperator::new("Trellis").unwrap();
    std::fs::create_dir_all(config_dir.join("nats")).unwrap();
    trellis_bootstrap::write_private_file(
        config_dir.join("nats/system.creds"),
        operator.system_user.creds(),
    )
    .unwrap();
    trellis_bootstrap::write_private_file(
        config_dir.join("nats/operator.nk"),
        format!("{}\n", operator.signing_seed),
    )
    .unwrap();
    std::fs::write(
        config_dir.join("nats.conf"),
        trellis_bootstrap::render_nats_config(
            "trellis-test",
            trellis_bootstrap::NatsListeners {
                native: nats,
                monitor,
                websocket,
            },
            None,
            trellis_bootstrap::NatsWebsocket::Loopback,
            false,
            &trellis_bootstrap::render_nats_operator(&operator, "/data/jwt"),
        ),
    )
    .unwrap();
}

async fn start_broker(
    root: &Path,
    config_dir: &Path,
    [nats, monitor, websocket]: [u16; 3],
) -> trellis_local_nats::LocalNats {
    std::fs::create_dir_all(root.join("runtime")).unwrap();
    let nats_root = root.to_owned();
    let nats_config = config_dir.to_owned();
    tokio::task::spawn_blocking(move || {
        trellis_local_nats::LocalNats::builder()
            .binary(nats_binary_source())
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

fn build_http_client(root_ca: Option<&Path>) -> reqwest::Client {
    let mut builder = reqwest::Client::builder()
        .no_proxy()
        .http1_only()
        .tls_info(true)
        .timeout(Duration::from_secs(5));
    if let Some(ca_path) = root_ca {
        let pem = std::fs::read(ca_path).unwrap();
        builder = builder.add_root_certificate(reqwest::Certificate::from_pem(&pem).unwrap());
    }
    builder.build().unwrap()
}

async fn start_runtime(
    config: &RuntimeConfig,
    mode: RuntimeMode,
    ready_url: &str,
    http: &reqwest::Client,
) -> (
    trellis_runtime::shutdown::StopHandle,
    AbortOnDropHandle<Result<(), RuntimeError>>,
) {
    let stop = trellis_runtime::shutdown::StopHandle::new();
    let mut runtime = AbortOnDropHandle::new(tokio::spawn(trellis_runtime::run_with_stop(
        RuntimeOptions {
            mode,
            config: config.clone(),
            reset_admin: false,
            nats_override: None,
        },
        Some(stop.clone()),
    )));
    let mut last_probe = String::from("no probe completed");
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            tokio::select! {
                result = &mut runtime => panic!("runtime exited during startup: {result:?}"),
                response = http.get(ready_url).send() => {
                    match response {
                        Ok(resp) if resp.status().is_success() => break,
                        Ok(resp) => last_probe = format!("HTTP {}", resp.status()),
                        Err(err) => last_probe = format!("{err:?}"),
                    }
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!("runtime readiness deadline on {ready_url} (last probe: {last_probe})")
    });
    (stop, runtime)
}

async fn stop_runtime(
    stop: trellis_runtime::shutdown::StopHandle,
    mut runtime: AbortOnDropHandle<Result<(), RuntimeError>>,
) {
    stop.stop();
    tokio::time::timeout(Duration::from_secs(30), &mut runtime)
        .await
        .expect("runtime shutdown deadline")
        .expect("runtime task panicked")
        .expect("runtime exited with error");
}

async fn connect_trellis_nats(config: &RuntimeConfig) -> async_nats::Client {
    let nats = config.resolve_nats_runtime().unwrap();
    async_nats::ConnectOptions::with_credentials(&nats.trellis_creds)
        .unwrap()
        .connection_timeout(Duration::from_secs(10))
        .connect(nats.server_urls())
        .await
        .unwrap()
}

async fn dpop_proof(
    key: &EcdsaP256Key,
    runtime_id: &str,
    ephemeral: &nkeys::KeyPair,
    token_uri: &str,
    nonce: Option<&str>,
) -> String {
    let (_, pub_bytes) = nkeys::from_public_key(&ephemeral.public_key()).unwrap();
    let nats_jwk = serde_json::json!({
        "crv": "Ed25519",
        "kty": "OKP",
        "x": URL_SAFE_NO_PAD.encode(pub_bytes),
    });
    let nats_jkt = URL_SAFE_NO_PAD.encode(Sha256::digest(nats_jwk.to_string().as_bytes()));
    let mut claims = serde_json::json!({
        "htm": "POST",
        "htu": token_uri,
        "iat": SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs(),
        "jti": ulid::Ulid::generate().to_string(),
        "trellis_runtime_id": runtime_id,
        "trellis_nats_jkt": nats_jkt,
    });
    if let Some(nonce) = nonce {
        claims["nonce"] = serde_json::json!(nonce);
    }
    let header = serde_json::json!({
        "typ": "dpop+jwt",
        "alg": "ES256",
        "jwk": key.public_jwk(),
    });
    let signing_input = format!(
        "{}.{}",
        URL_SAFE_NO_PAD.encode(header.to_string()),
        URL_SAFE_NO_PAD.encode(claims.to_string()),
    );
    let signature = key.sign(signing_input.as_bytes()).await.unwrap();
    format!(
        "{signing_input}.{}",
        URL_SAFE_NO_PAD.encode(signature.as_bytes())
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_replica_active_active_ha_shared_tls_dpop_failover_and_reseal() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let tempdir = tempfile::tempdir().unwrap();
    let root = tempdir.path();

    let reserved: Vec<_> = (0..5)
        .map(|_| trellis_local_nats::ReservedPort::reserve().unwrap())
        .collect();
    let ports: Vec<u16> = reserved.iter().map(|r| r.port()).collect();
    let [port_a, port_b, nats_port, monitor_port, ws_port] =
        [ports[0], ports[1], ports[2], ports[3], ports[4]];
    let public_origin = format!("https://127.0.0.1:{port_a}");

    let pg = trellis_local_postgres::test_harness::TestPostgres::new().await;
    trellis_runtime::storage::migrate_all(pg.pool())
        .await
        .unwrap();

    let config_dir = root.join("config");
    write_nats_operator_config(&config_dir, [nats_port, monitor_port, ws_port]);
    let config_file = config_dir.join("config.toml");
    std::fs::write(
        &config_file,
        format!(
            "[storage]\nurl = {:?}\n\n\
            [http]\npublic_origin = {:?}\nport = {port_a}\nbind_address = \"127.0.0.1\"\n\
            nats_websocket_upstream = \"127.0.0.1:{ws_port}\"\n\n\
            [http.transport]\nmode = \"generated\"\n\n\
            [leases]\nttl_ms = 3000\nrenew_ms = 1000\n\n\
            [nats]\nservers = \"nats://127.0.0.1:{nats_port}\"\n\
            system_credentials = \"nats/system.creds\"\n\
            operator_signing_key = \"nats/operator.nk\"\n",
            pg.url(),
            public_origin,
        ),
    )
    .unwrap();

    let mut broker = start_broker(root, &config_dir, [nats_port, monitor_port, ws_port]).await;

    // Prepare Replica A in its own runtime data directory.
    let replica_a_root = root.join("replica-a");
    let (mut config_a, paths_a) =
        RuntimeConfig::load_from_path_with_defaults(&config_file, path_defaults(&replica_a_root))
            .unwrap();
    trellis_runtime::installation::prepare(
        &mut config_a,
        &config_dir,
        &paths_a.data,
        RuntimeMode::All,
        true,
    )
    .await
    .unwrap();
    trellis_runtime::platform::seed_admin_credentials(
        &config_a,
        "admin",
        "a strong bootstrap password",
    )
    .await
    .unwrap();

    // Start Replica A first; its startup persists the shared generated TLS CA + leaf
    // in PostgreSQL and acquires the `projector.jobs.default` lease.
    let ca_a_path = paths_a.data.join("tls/ca.crt");
    let http_a_bootstrap = build_http_client(Some(&ca_a_path));
    // Note: `sync_generated_tls_from_postgres` may write a freshly issued CA to `ca_a_path`
    // before binding TLS, so we wait on a temporary client that reloads `ca_a_path` once
    // Postgres has the persisted CA.
    let stop_a = trellis_runtime::shutdown::StopHandle::new();
    let mut runtime_a = AbortOnDropHandle::new(tokio::spawn(trellis_runtime::run_with_stop(
        RuntimeOptions {
            mode: RuntimeMode::All,
            config: config_a.clone(),
            reset_admin: false,
            nats_override: None,
        },
        Some(stop_a.clone()),
    )));
    let ready_a_url = format!("https://127.0.0.1:{port_a}/readyz");
    let http = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            tokio::select! {
                result = &mut runtime_a => panic!("Replica A exited during startup: {result:?}"),
                () = tokio::time::sleep(Duration::from_millis(150)) => {}
            }
            if !ca_a_path.is_file() {
                continue;
            }
            let client = build_http_client(Some(&ca_a_path));
            if client
                .get(&ready_a_url)
                .send()
                .await
                .is_ok_and(|response| response.status().is_success())
            {
                break client;
            }
        }
    })
    .await
    .expect("Replica A readiness deadline");
    drop(http_a_bootstrap);

    // Wait for Replica A to hold `projector.jobs.default` in the leases KV bucket.
    let nats_client = connect_trellis_nats(&config_a).await;
    let jetstream = async_nats::jetstream::new(nats_client.clone());
    let lease_bucket_name = config_a.resolve_leases().unwrap().bucket;
    let (initial_lease_value, initial_lease_revision) =
        tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                if let Ok(kv) = jetstream.get_key_value(&lease_bucket_name).await {
                    if let Ok(Some(entry)) = kv.entry("projector.jobs.default").await {
                        if !entry.value.is_empty() {
                            break (entry.value.clone(), entry.revision);
                        }
                    }
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
        .await
        .expect("Replica A should acquire projector.jobs.default lease");

    // A split role must reject a different PostgreSQL database even if the
    // instance ID and broker credentials are correct.
    let other = trellis_local_postgres::test_harness::TestPostgres::new().await;
    let mut wrong = config_a.clone();
    wrong.storage.as_mut().unwrap().url = other.url().to_string();
    let result = tokio::time::timeout(
        Duration::from_secs(10),
        trellis_runtime::run_with_stop(
            RuntimeOptions {
                mode: RuntimeMode::Jobs,
                config: wrong,
                reset_admin: false,
                nats_override: None,
            },
            Some(trellis_runtime::shutdown::StopHandle::new()),
        ),
    )
    .await
    .unwrap();
    assert!(
        matches!(result, Err(RuntimeError::BrokerIdentity(_))),
        "{result:?}"
    );

    // Prepare Replica B in a completely separate data directory sharing the same DB,
    // NATS server, `secrets.toml`, and `public_origin`, listening on `port_b`.
    let replica_b_root = root.join("replica-b");
    let (mut config_b, paths_b) =
        RuntimeConfig::load_from_path_with_defaults(&config_file, path_defaults(&replica_b_root))
            .unwrap();
    config_b.http.as_mut().unwrap().port = Some(port_b);
    trellis_runtime::installation::prepare(
        &mut config_b,
        &config_dir,
        &paths_b.data,
        RuntimeMode::All,
        true,
    )
    .await
    .unwrap();

    // Start Replica B and verify it becomes ready using ONLY Replica A's CA!
    let ready_b_url = format!("https://127.0.0.1:{port_b}/readyz");
    let (stop_b, runtime_b) = start_runtime(&config_b, RuntimeMode::All, &ready_b_url, &http).await;

    // 1. Both active-active replicas answer 200 OK on `/readyz` simultaneously
    //    and serve the exact same generated TLS leaf certificate from PostgreSQL.
    let (resp_a, resp_b) =
        tokio::join!(http.get(&ready_a_url).send(), http.get(&ready_b_url).send());
    let resp_a = resp_a.expect("Replica A /readyz request");
    let resp_b = resp_b.expect("Replica B /readyz request");
    assert_eq!(resp_a.status(), reqwest::StatusCode::OK);
    assert_eq!(resp_b.status(), reqwest::StatusCode::OK);

    let leaf_der_a = resp_a
        .extensions()
        .get::<reqwest::tls::TlsInfo>()
        .and_then(reqwest::tls::TlsInfo::peer_certificate)
        .expect("Replica A TLS peer certificate")
        .to_vec();
    let leaf_der_b = resp_b
        .extensions()
        .get::<reqwest::tls::TlsInfo>()
        .and_then(reqwest::tls::TlsInfo::peer_certificate)
        .expect("Replica B TLS peer certificate")
        .to_vec();
    assert_eq!(
        leaf_der_a, leaf_der_b,
        "Replica A and Replica B must serve the exact same generated TLS leaf certificate"
    );
    assert_eq!(
        std::fs::read(paths_a.data.join("tls/trellis.crt")).unwrap(),
        std::fs::read(paths_b.data.join("tls/trellis.crt")).unwrap(),
        "Replica B's local TLS leaf PEM must match Replica A's synced from PostgreSQL"
    );

    // 2. Cross-replica DPoP nonce interoperability:
    //    Obtain a DPoP nonce challenge from Replica A, then present that exact
    //    nonce to Replica B and verify Replica B validates it via the shared
    //    DB-backed HMAC nonce secret (does NOT reject with `use_dpop_nonce`).
    let dpop_key = EcdsaP256Key::generate("dpop-test-key");
    let runtime_id = URL_SAFE_NO_PAD.encode([42u8; 16]);
    let ephemeral = nkeys::KeyPair::new_user();
    let canonical_token_uri = format!("{public_origin}/token");
    let form = [
        ("grant_type", "refresh_token".to_owned()),
        ("client_id", "trellis.cli".to_owned()),
        ("refresh_token", "nonexistent-refresh-token".to_owned()),
        ("trellis_runtime_id", runtime_id.clone()),
        ("trellis_session_nkey", ephemeral.public_key()),
    ];

    let proof_without_nonce = dpop_proof(
        &dpop_key,
        &runtime_id,
        &ephemeral,
        &canonical_token_uri,
        None,
    )
    .await;
    let challenge = http
        .post(format!("https://127.0.0.1:{port_a}/token"))
        .header("DPoP", &proof_without_nonce)
        .form(&form)
        .send()
        .await
        .expect("Replica A /token challenge");
    assert_eq!(challenge.status(), reqwest::StatusCode::BAD_REQUEST);
    let replica_a_nonce = challenge
        .headers()
        .get("dpop-nonce")
        .expect("Replica A must return a dpop-nonce header")
        .to_str()
        .unwrap()
        .to_owned();
    assert!(!replica_a_nonce.is_empty());
    let challenge_body: serde_json::Value = challenge.json().await.unwrap();
    assert_eq!(challenge_body["error"], "use_dpop_nonce");

    // Present Replica A's nonce to Replica B.
    let proof_with_a_nonce = dpop_proof(
        &dpop_key,
        &runtime_id,
        &ephemeral,
        &canonical_token_uri,
        Some(&replica_a_nonce),
    )
    .await;
    let cross_replica = http
        .post(format!("https://127.0.0.1:{port_b}/token"))
        .header(reqwest::header::HOST, format!("127.0.0.1:{port_a}"))
        .header("DPoP", &proof_with_a_nonce)
        .form(&form)
        .send()
        .await
        .expect("Replica B /token with Replica A nonce");
    let cross_body: serde_json::Value = cross_replica.json().await.unwrap();
    assert_ne!(
        cross_body["error"], "use_dpop_nonce",
        "Replica B rejected Replica A's DPoP nonce: {cross_body}"
    );
    assert_eq!(
        cross_body["error"], "invalid_grant",
        "Replica B should accept the nonce and proceed to grant validation: {cross_body}"
    );

    // Confirm Replica B still enforces DPoP nonces by rejecting a forged nonce.
    let proof_forged_nonce = dpop_proof(
        &dpop_key,
        &runtime_id,
        &ephemeral,
        &canonical_token_uri,
        Some("forged-invalid-nonce"),
    )
    .await;
    let forged_resp = http
        .post(format!("https://127.0.0.1:{port_b}/token"))
        .header(reqwest::header::HOST, format!("127.0.0.1:{port_a}"))
        .header("DPoP", &proof_forged_nonce)
        .form(&form)
        .send()
        .await
        .expect("Replica B /token with forged nonce");
    assert_eq!(forged_resp.status(), reqwest::StatusCode::BAD_REQUEST);
    let forged_body: serde_json::Value = forged_resp.json().await.unwrap();
    assert_eq!(forged_body["error"], "use_dpop_nonce");

    // 3. Projector lease failover: stop Replica A and verify Replica B takes
    //    over `projector.jobs.default` while continuing to serve `/readyz`.
    stop_runtime(stop_a, runtime_a).await;

    let (failover_value, failover_revision) =
        tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                if let Ok(kv) = jetstream.get_key_value(&lease_bucket_name).await {
                    if let Ok(Some(entry)) = kv.entry("projector.jobs.default").await {
                        if !entry.value.is_empty()
                            && entry.revision > initial_lease_revision
                            && entry.value != initial_lease_value
                        {
                            break (entry.value.clone(), entry.revision);
                        }
                    }
                }
                tokio::time::sleep(Duration::from_millis(150)).await;
            }
        })
        .await
        .expect("Replica B should take over projector.jobs.default lease after Replica A stops");
    assert_ne!(failover_value, initial_lease_value);
    assert!(failover_revision > initial_lease_revision);
    assert_eq!(
        http.get(&ready_b_url).send().await.unwrap().status(),
        reqwest::StatusCode::OK
    );

    // 4. `--reseal-only` storage key rotation:
    //    Rotate `oauth_storage_key` in `secrets.toml` with the old key moved to
    //    `previous_oauth_storage_keys`, run `rotate_oauth_storage_key(..., true)`,
    //    strip `previous_oauth_storage_keys`, and verify a restarted replica
    //    unseals TLS + OAuth secrets cleanly using ONLY the new key.
    stop_runtime(stop_b, runtime_b).await;

    // Give the next replica a real near-expiry leaf under A's CA, keeping
    // the key that is already sealed in PostgreSQL. The HTTPS client still
    // trusts only A's original CA.
    let tls = paths_a.data.join("tls");
    let issuer = rcgen::Issuer::from_ca_cert_pem(
        &std::fs::read_to_string(tls.join("ca.crt")).unwrap(),
        rcgen::KeyPair::from_pem(&std::fs::read_to_string(tls.join("ca.key")).unwrap()).unwrap(),
    )
    .unwrap();
    let leaf_key =
        rcgen::KeyPair::from_pem(&std::fs::read_to_string(tls.join("trellis.key")).unwrap())
            .unwrap();
    let mut params = rcgen::CertificateParams::new(vec!["127.0.0.1".to_owned()]).unwrap();
    params.not_after = time::OffsetDateTime::now_utc() + time::Duration::days(1);
    let expiry = params.not_after.unix_timestamp();
    let short = params.signed_by(&leaf_key, &issuer).unwrap();
    sqlx::query("UPDATE trellis_platform.installation SET leaf_certificate_pem = $1, tls_leaf_not_after = $2 WHERE id = 1")
        .bind(short.pem()).bind(expiry).execute(pg.pool()).await.unwrap();

    let secrets_path = config_dir.join(SECRETS_FILE);
    let mut secrets = Secrets::load(&secrets_path).unwrap();
    let old_key = secrets
        .oauth_storage_key
        .clone()
        .expect("installation has oauth_storage_key");
    let new_key = URL_SAFE_NO_PAD.encode(rand::random::<[u8; 32]>());
    assert_ne!(old_key, new_key);
    secrets.previous_oauth_storage_keys.insert(0, old_key);
    secrets.oauth_storage_key = Some(new_key);
    trellis_bootstrap::write_private_file(&secrets_path, secrets.to_toml()).unwrap();

    let replica_c_root = root.join("replica-c");
    let (config_reseal, _) =
        RuntimeConfig::load_from_path_with_defaults(&config_file, path_defaults(&replica_c_root))
            .unwrap();
    let report = trellis_runtime::rotate_oauth_storage_key(&config_reseal, None, true)
        .await
        .expect("reseal-only storage key rotation should succeed");
    assert!(
        report.installation > 0,
        "reseal-only must re-seal installation secrets (DPoP nonce secret + generated TLS keys): {report:?}"
    );

    // Remove the old key completely so the restarted replica MUST decrypt every
    // sealed row using only the new primary key.
    let mut secrets_after = Secrets::load(&secrets_path).unwrap();
    secrets_after.previous_oauth_storage_keys.clear();
    trellis_bootstrap::write_private_file(&secrets_path, secrets_after.to_toml()).unwrap();

    let (mut config_c, paths_c) =
        RuntimeConfig::load_from_path_with_defaults(&config_file, path_defaults(&replica_c_root))
            .unwrap();
    config_c.http.as_mut().unwrap().port = Some(port_b);
    trellis_runtime::installation::prepare(
        &mut config_c,
        &config_dir,
        &paths_c.data,
        RuntimeMode::All,
        true,
    )
    .await
    .unwrap();

    let (stop_c, runtime_c) = start_runtime(&config_c, RuntimeMode::All, &ready_b_url, &http).await;

    // Confirm that the replica renewed the leaf and still answers OAuth discovery.
    let discovery = http
        .get(format!(
            "https://127.0.0.1:{port_b}/.well-known/oauth-authorization-server"
        ))
        .header(reqwest::header::HOST, format!("127.0.0.1:{port_a}"))
        .send()
        .await
        .expect("Replica C OAuth discovery after reseal");
    assert_eq!(discovery.status(), reqwest::StatusCode::OK);
    let renewed = discovery
        .extensions()
        .get::<reqwest::tls::TlsInfo>()
        .unwrap()
        .peer_certificate()
        .unwrap();
    assert_ne!(renewed, short.der().as_ref());
    assert_ne!(renewed, leaf_der_a.as_slice());
    let doc: serde_json::Value = discovery.json().await.unwrap();
    assert_eq!(doc["issuer"], public_origin);

    stop_runtime(stop_c, runtime_c).await;
    let _ = nats_client.drain().await;
    tokio::task::spawn_blocking(move || broker.stop().unwrap())
        .await
        .unwrap();
    drop(reserved);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn multi_tenant_workspace_recovery_drill() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let tempdir = tempfile::tempdir().unwrap();
    let root = tempdir.path();

    let reserved: Vec<_> = (0..4)
        .map(|_| trellis_local_nats::ReservedPort::reserve().unwrap())
        .collect();
    let ports: Vec<u16> = reserved.iter().map(|r| r.port()).collect();
    let [http_port, nats_port, monitor_port, ws_port] = [ports[0], ports[1], ports[2], ports[3]];
    let origin = format!("http://127.0.0.1:{http_port}");

    let pg = trellis_local_postgres::test_harness::TestPostgres::new().await;
    let pg_url = pg.url().to_owned();
    let pg_db_name = pg.db_name().to_owned();
    trellis_runtime::storage::migrate_all(pg.pool())
        .await
        .unwrap();

    // 1. Stand up the source installation with `prod` and `staging` workspace tenants.
    let src_root = root.join("src");
    let src_config_dir = src_root.join("config");
    write_nats_operator_config(&src_config_dir, [nats_port, monitor_port, ws_port]);
    let src_config_file = src_config_dir.join("config.toml");
    std::fs::write(
        &src_config_file,
        format!(
            "[storage]\nurl = {:?}\n\n\
            [http]\npublic_origin = {:?}\nport = {http_port}\nbind_address = \"127.0.0.1\"\n\
            nats_websocket_upstream = \"127.0.0.1:{ws_port}\"\n\n\
            [http.transport]\nmode = \"loopback_development\"\n\n\
            [nats]\nservers = \"nats://127.0.0.1:{nats_port}\"\n\
            system_credentials = \"nats/system.creds\"\n\
            operator_signing_key = \"nats/operator.nk\"\n",
            pg_url, origin,
        ),
    )
    .unwrap();

    let mut src_broker = start_broker(
        &src_root,
        &src_config_dir,
        [nats_port, monitor_port, ws_port],
    )
    .await;

    let (mut src_config, src_paths) =
        RuntimeConfig::load_from_path_with_defaults(&src_config_file, path_defaults(&src_root))
            .unwrap();
    trellis_runtime::installation::prepare(
        &mut src_config,
        &src_config_dir,
        &src_paths.data,
        RuntimeMode::All,
        true,
    )
    .await
    .unwrap();
    trellis_runtime::platform::seed_admin_credentials(
        &src_config,
        "admin",
        "a strong bootstrap password",
    )
    .await
    .unwrap();

    // Create `prod` and `staging` workspace tenants; platform startup automatically
    // provisions their dedicated NATS accounts and sealed keys.
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64;
    for (tenant_id, title, description) in [
        ("prod", "Production", "Production workspace tenant"),
        ("staging", "Staging", "Staging workspace tenant"),
    ] {
        sqlx::query(
            "INSERT INTO trellis_platform.tenants \
             (tenant_id, kind, title, description, state, revision, created_at, updated_at) \
             VALUES ($1, 'workspace', $2, $3, 'active', 1, $4, $4)",
        )
        .bind(tenant_id)
        .bind(title)
        .bind(description)
        .bind(now)
        .execute(pg.pool())
        .await
        .unwrap();
    }

    let http = build_http_client(None);
    let ready_url = format!("{origin}/readyz");
    let (src_stop, src_runtime) =
        start_runtime(&src_config, RuntimeMode::All, &ready_url, &http).await;

    // Verify source multi-tenant state (tenants, provisioned NATS account keys, admin, and
    // installation).
    let src_tenants: BTreeMap<String, (String, Option<String>)> = sqlx::query_as::<
        _,
        (String, String, Option<String>),
    >(
        "SELECT tenant_id, title, nats_account_public_key FROM trellis_platform.tenants ORDER BY tenant_id",
    )
    .fetch_all(pg.pool())
    .await
    .unwrap()
    .into_iter()
    .map(|(id, title, pk)| (id, (title, pk)))
    .collect();
    for expected in ["default", "prod", "staging", "system"] {
        assert!(
            src_tenants.contains_key(expected),
            "expected tenant '{expected}' in source DB: {src_tenants:?}"
        );
    }
    assert!(
        src_tenants["prod"].1.is_some(),
        "prod tenant must have a provisioned NATS account public key"
    );
    assert!(
        src_tenants["staging"].1.is_some(),
        "staging tenant must have a provisioned NATS account public key"
    );

    let (src_jetstream_id, src_admin_id): (String, Option<String>) = sqlx::query_as(
        "SELECT jetstream_id, bootstrap_admin_principal_id FROM trellis_platform.installation WHERE id = 1",
    )
    .fetch_one(pg.pool())
    .await
    .unwrap();
    let src_admin_id = src_admin_id.expect("seeded bootstrap admin principal_id");

    // 2. Take a full FORMAT = 1 backup while the installation is live.
    let backup_dir = root.join("backup");
    let manifest = trellis_runtime::backup::backup(
        &src_config,
        &src_config_file,
        &src_paths.data,
        &backup_dir,
    )
    .await
    .expect("backup should succeed");
    assert_eq!(manifest.format, 1);
    trellis_runtime::backup::verify(&backup_dir).expect("backup manifest verification");

    // Shut down source runtime + source NATS broker.
    stop_runtime(src_stop, src_runtime).await;
    tokio::task::spawn_blocking(move || src_broker.stop().unwrap())
        .await
        .unwrap();

    // 3. Replace the database with a brand-new empty PostgreSQL database (0 schemas)
    //    at the installation's storage URL to simulate full disaster recovery.
    let admin_url = pg_url
        .rsplit_once('/')
        .map(|(prefix, _)| format!("{prefix}/postgres"))
        .expect("valid postgres URL");
    let admin_pool = PgPoolOptions::new()
        .max_connections(2)
        .acquire_timeout(Duration::from_secs(10))
        .connect(&admin_url)
        .await
        .unwrap();
    drop(pg);
    sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"DROP DATABASE "{pg_db_name}" WITH (FORCE)"#
    )))
    .execute(&admin_pool)
    .await
    .unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"CREATE DATABASE "{pg_db_name}""#
    )))
    .execute(&admin_pool)
    .await
    .unwrap();

    let restored_pool = PgPoolOptions::new()
        .max_connections(8)
        .acquire_timeout(Duration::from_secs(10))
        .connect(&pg_url)
        .await
        .unwrap();
    let schema_count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM information_schema.schemata WHERE schema_name LIKE 'trellis_%'",
    )
    .fetch_one(&restored_pool)
    .await
    .unwrap();
    assert_eq!(
        schema_count, 0,
        "target database must be completely empty before restore"
    );

    // 4. Restore into a fresh installation directory + empty PostgreSQL DB + fresh NATS broker.
    let dst_root = root.join("dst");
    let dst_config_dir = dst_root.join("config");
    let dst_config_file = dst_config_dir.join("config.toml");
    let restored_manifest = trellis_runtime::backup::restore(
        &backup_dir,
        &dst_config_file,
        path_defaults(&dst_root),
        false,
    )
    .await
    .expect("restore into empty PostgreSQL database should succeed");
    assert_eq!(restored_manifest.format, 1);

    let mut dst_broker = start_broker(
        &dst_root,
        &dst_config_dir,
        [nats_port, monitor_port, ws_port],
    )
    .await;

    let (mut dst_config, dst_paths) =
        RuntimeConfig::load_from_path_with_defaults(&dst_config_file, path_defaults(&dst_root))
            .unwrap();
    trellis_runtime::installation::prepare(
        &mut dst_config,
        &dst_config_dir,
        &dst_paths.data,
        RuntimeMode::All,
        true,
    )
    .await
    .unwrap();
    assert!(
        trellis_runtime::backup::apply_staged_restore(&dst_config, &dst_paths.data)
            .await
            .expect("apply staged JetStream restore"),
        "expected staged JetStream streams to be restored"
    );

    let (dst_stop, dst_runtime) =
        start_runtime(&dst_config, RuntimeMode::All, &ready_url, &http).await;

    // 5. Verify restored runtime serves `/readyz` and OAuth discovery, and all
    //    tenants, users, and installation metadata survived losslessly.
    assert_eq!(
        http.get(&ready_url).send().await.unwrap().status(),
        reqwest::StatusCode::OK
    );
    let discovery = http
        .get(format!("{origin}/.well-known/oauth-authorization-server"))
        .send()
        .await
        .unwrap();
    assert_eq!(discovery.status(), reqwest::StatusCode::OK);

    let dst_tenants: BTreeMap<String, (String, Option<String>)> = sqlx::query_as::<
        _,
        (String, String, Option<String>),
    >(
        "SELECT tenant_id, title, nats_account_public_key FROM trellis_platform.tenants ORDER BY tenant_id",
    )
    .fetch_all(&restored_pool)
    .await
    .unwrap()
    .into_iter()
    .map(|(id, title, pk)| (id, (title, pk)))
    .collect();
    assert_eq!(
        dst_tenants, src_tenants,
        "all tenants (default, prod, staging, system) and their NATS accounts must survive restore losslessly"
    );

    let (dst_jetstream_id, dst_admin_id): (String, Option<String>) = sqlx::query_as(
        "SELECT jetstream_id, bootstrap_admin_principal_id FROM trellis_platform.installation WHERE id = 1",
    )
    .fetch_one(&restored_pool)
    .await
    .unwrap();
    assert_eq!(dst_jetstream_id, src_jetstream_id);
    assert_eq!(dst_admin_id.as_deref(), Some(src_admin_id.as_str()));

    let admin_exists: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM trellis_platform.principals WHERE principal_id = $1 AND state = 'active')",
    )
    .bind(&src_admin_id)
    .fetch_one(&restored_pool)
    .await
    .unwrap();
    assert!(admin_exists, "seeded admin principal must survive restore");

    stop_runtime(dst_stop, dst_runtime).await;
    restored_pool.close().await;
    let _ = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"DROP DATABASE IF EXISTS "{pg_db_name}" WITH (FORCE)"#
    )))
    .execute(&admin_pool)
    .await;
    admin_pool.close().await;
    tokio::task::spawn_blocking(move || dst_broker.stop().unwrap())
        .await
        .unwrap();
    drop(reserved);
}
