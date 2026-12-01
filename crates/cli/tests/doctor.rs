//! `trellis doctor` against a live runtime: it passes on a healthy one, and
//! on a broken one names each thing wrong and fails.

use std::path::PathBuf;
use std::time::Duration;

use serde_json::Value;
use tokio::io::{AsyncBufReadExt as _, BufReader};
use trellis_testkit::{TestNatsUser, TrellisTestRuntime};

const CLI: &str = env!("CARGO_BIN_EXE_trellis");
const GIB: u64 = 1 << 30;
const MIB: i64 = 1 << 20;

/// The production CLI signed in to `runtime` as its administrator.
struct Cli {
    config: PathBuf,
}

impl Cli {
    async fn login(runtime: &mut TrellisTestRuntime) -> Self {
        Self::login_with(runtime, None).await
    }

    async fn login_as_user(
        runtime: &mut TrellisTestRuntime,
        user: &trellis_testkit::TestUserIdentity,
    ) -> Self {
        Self::login_with(runtime, Some(user)).await
    }

    async fn login_with(
        runtime: &mut TrellisTestRuntime,
        user: Option<&trellis_testkit::TestUserIdentity>,
    ) -> Self {
        let config = runtime
            .workdir()
            .join(format!("cli-{}", ulid::Ulid::generate()));
        std::fs::create_dir_all(&config).unwrap();
        let mut login = tokio::process::Command::new(CLI)
            .args([
                "--format",
                "json",
                "login",
                runtime.trellis_url(),
                "--ca-certificate",
            ])
            .arg(&runtime.trust_roots()[0])
            .env("XDG_CONFIG_HOME", &config)
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let mut lines = BufReader::new(login.stderr.take().unwrap()).lines();
        let challenge: Value = tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                let line = lines
                    .next_line()
                    .await
                    .unwrap()
                    .expect("login printed a challenge");
                if line.starts_with('{') {
                    return serde_json::from_str(&line).unwrap();
                }
            }
        })
        .await
        .unwrap();
        match user {
            None => runtime
                .approve_device_login_with_administration(
                    "trellis.cli",
                    challenge["userCode"].as_str().unwrap(),
                )
                .await
                .unwrap(),
            Some(user) => runtime
                .approve_device_login_as(
                    "trellis.cli",
                    challenge["userCode"].as_str().unwrap(),
                    user,
                )
                .await
                .unwrap(),
        }
        let status = tokio::time::timeout(Duration::from_secs(30), login.wait())
            .await
            .unwrap()
            .unwrap();
        assert!(status.success(), "login failed");
        Self { config }
    }

    async fn run(&self, args: &[&str]) -> std::process::Output {
        tokio::time::timeout(
            Duration::from_secs(30),
            tokio::process::Command::new(CLI)
                .args(args)
                .env("XDG_CONFIG_HOME", &self.config)
                .env("NO_COLOR", "1")
                .stdin(std::process::Stdio::null())
                .kill_on_drop(true)
                .output(),
        )
        .await
        .expect("the command finishes")
        .unwrap()
    }

    /// `doctor --format json`: whether it passed, and its report.
    async fn doctor(&self) -> (bool, Value) {
        let output = self.run(&["--format", "json", "doctor"]).await;
        let report = serde_json::from_slice(&output.stdout).unwrap_or_else(|error| {
            panic!(
                "doctor printed no report ({error}): {}",
                String::from_utf8_lossy(&output.stderr)
            )
        });
        (output.status.success(), report)
    }

    /// The report once `doctor` passes. A just-started runtime warns until
    /// its own instance first reports its health.
    async fn passing(&self) -> Value {
        let mut last = Value::Null;
        let passed = tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                let (passed, report) = self.doctor().await;
                if passed {
                    return report;
                }
                last = report;
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
        })
        .await;
        passed.unwrap_or_else(|_| panic!("doctor never passed: {last:#}"))
    }
}

/// Every finding's message in `report`, with its status.
fn findings(report: &Value) -> Vec<(String, String)> {
    report
        .as_object()
        .into_iter()
        .flat_map(|sections| sections.values())
        .flat_map(|section| section["findings"].as_array().cloned().unwrap_or_default())
        .map(|finding| {
            (
                finding["status"].as_str().unwrap_or_default().to_owned(),
                finding["message"].as_str().unwrap_or_default().to_owned(),
            )
        })
        .collect()
}

// A healthy runtime passes. Then a service waits for a required secret no
// one set, a stream takes nearly all of JetStream's storage, and Auth's
// enforcement page for a sign-out fails for good (a trigger another process
// added refuses it); doctor names all three, Auth's own enforcement check
// among them, in its JSON and its text, and
// fails. This catches a doctor that misses any of them, or passes anyway.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn doctor_passes_a_healthy_trellis_and_names_what_needs_attention() {
    use runtime_trellis::participants::runtime_trellis_configured_service::Participant;

    let mut runtime = TrellisTestRuntime::builder()
        .jetstream_max_file_store(GIB)
        .start()
        .await
        .unwrap();
    let cli = Cli::login(&mut runtime).await;

    let report = cli.passing().await;
    assert_eq!(report["status"], "ok", "{report:#}");
    assert_eq!(
        report["server"]["version"],
        env!("CARGO_PKG_VERSION"),
        "{report:#}"
    );
    assert_eq!(report["certificates"]["transport"], "tls", "{report:#}");
    assert_eq!(
        report["certificates"]["certificates"][0]["role"], "served",
        "{report:#}"
    );
    assert!(report["disk"]["free"].is_string(), "{report:#}");
    let text = cli.run(&["doctor"]).await;
    assert!(text.status.success());
    assert!(
        String::from_utf8_lossy(&text.stdout).contains("✓ Server"),
        "{}",
        String::from_utf8_lossy(&text.stdout)
    );

    // A service whose required secret is not set waits for it.
    let configured = runtime
        .register_service::<Participant>("configured")
        .await
        .unwrap();
    runtime
        .set_config(
            &configured,
            serde_json::json!({ "endpoint": "https://one.example" }),
            serde_json::json!({}),
        )
        .await
        .unwrap();
    // The connect waits until the test ends, so its identity lives as long.
    let configured: &'static _ = Box::leak(Box::new(configured));
    let waiting = tokio::spawn(Participant::connect(configured.connect_options()));

    // A stream takes all but a few MiB of JetStream's storage.
    let nats = async_nats::ConnectOptions::with_credentials(
        &runtime.nats_creds(TestNatsUser::Trellis).await.unwrap(),
    )
    .unwrap()
    .add_root_certificates(runtime.trust_roots()[0].clone())
    .connect(runtime.nats_url())
    .await
    .unwrap();
    let jetstream = async_nats::jetstream::new(nats);
    let reserved = jetstream.query_account().await.unwrap().reserved_storage as i64;
    let mut filler = GIB as i64 - reserved - 4 * MIB;
    while jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "FILLER".into(),
            subjects: vec!["filler".into()],
            max_bytes: filler,
            ..Default::default()
        })
        .await
        .is_err()
    {
        filler -= 4 * MIB;
        assert!(filler > 0, "no filler fits");
    }

    // A second login signs out while every enforcement page is refused.
    let leaving = Cli::login(&mut runtime).await;
    let database = rusqlite::Connection::open(database(&runtime, "platform.sqlite")).unwrap();
    database.busy_timeout(Duration::from_secs(10)).unwrap();
    database
        .execute_batch(
            "CREATE TRIGGER refuse_page BEFORE UPDATE OF state ON auth_enforcement_work \
            BEGIN SELECT RAISE(ABORT, 'page refused'); END",
        )
        .unwrap();
    let logout = leaving.run(&["logout"]).await;
    assert!(
        logout.status.success(),
        "{}",
        String::from_utf8_lossy(&logout.stderr)
    );

    let wanted = [
        ("problem", "configured: instance"),
        ("problem", "waits for settings: apiKey"),
        ("warning", "% committed: used"),
        ("warning", "platform: instance"),
        ("warning", "check enforcement degraded"),
        ("problem", "enforcement work"),
        ("problem", "page refused"),
    ];
    let mut last = Value::Null;
    let found = tokio::time::timeout(Duration::from_secs(150), async {
        loop {
            let (passed, report) = cli.doctor().await;
            let messages = findings(&report);
            let named = |(status, text): &(&str, &str)| {
                messages
                    .iter()
                    .any(|(found, message)| found == status && message.contains(text))
            };
            if wanted.iter().all(named) {
                return (passed, report);
            }
            last = report;
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    })
    .await;
    let (passed, report) =
        found.unwrap_or_else(|_| panic!("doctor never named all three: {last:#}"));
    assert!(!passed, "{report:#}");
    assert_eq!(report["status"], "problem", "{report:#}");
    assert_eq!(report["health"]["status"], "problem", "{report:#}");
    assert_eq!(report["jetstream"]["status"], "warning", "{report:#}");
    assert_eq!(report["work"]["status"], "problem", "{report:#}");

    let text = cli.run(&["doctor"]).await;
    let stdout = String::from_utf8_lossy(&text.stdout);
    assert!(!text.status.success(), "{stdout}");
    for (_, phrase) in wanted {
        assert!(stdout.contains(phrase), "{phrase}: {stdout}");
    }
    assert!(
        String::from_utf8_lossy(&text.stderr).contains("Trellis needs attention"),
        "{}",
        String::from_utf8_lossy(&text.stderr)
    );

    database.execute_batch("DROP TRIGGER refuse_page").unwrap();
    waiting.abort();
    runtime.shutdown().await.unwrap();
}

// Health records that exist but cannot be read: a row in the latest-health
// table and a set-aside status event whose times are not numbers, written by
// another process. Doctor reports each health read it could not make, marks
// the platform's own instance unknown, and fails; before, the failed reads
// passed for "no report yet" and doctor exited 0. Once the rows are gone,
// doctor passes again. This catches a doctor that treats an unreadable
// health table as an empty one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn doctor_fails_when_health_records_cannot_be_read() {
    let mut runtime = TrellisTestRuntime::builder().start().await.unwrap();
    let cli = Cli::login(&mut runtime).await;
    cli.passing().await;

    let health = rusqlite::Connection::open(database(&runtime, "health.sqlite")).unwrap();
    health.busy_timeout(Duration::from_secs(10)).unwrap();
    health
        .execute_batch(
            "INSERT INTO health_latest VALUES ('device', 'unreadable', 'unreadable', \
                'unreadable', 'unreadable', 'unreadable', 'unreadable', 'healthy', 'offline', \
                'not a time', 0, 0, '2026-01-01T00:00:00Z', 1000, 'rust', NULL, NULL, '{}', 0); \
            INSERT INTO health_transition_outbox \
                (event_id, participant_kind, contract_id, instance_id, payload_json, \
                 created_at_ns, published_at_ns, set_aside_at_ns) \
                VALUES ('unreadable', 'device', 'unreadable', 'unreadable', '{}', 0, \
                 9000000000000000000, 'not a time');",
        )
        .unwrap();

    let (passed, report) = cli.doctor().await;
    assert!(!passed, "{report:#}");
    assert_eq!(report["status"], "problem", "{report:#}");
    assert_eq!(report["health"]["status"], "problem", "{report:#}");
    assert_eq!(report["work"]["status"], "problem", "{report:#}");
    let messages = findings(&report);
    for wanted in [
        "couldn't read the health of platform",
        "couldn't read device health",
        "couldn't read set-aside health status events",
    ] {
        assert!(
            messages
                .iter()
                .any(|(status, message)| status == "problem" && message.contains(wanted)),
            "{wanted}: {report:#}"
        );
    }
    let platform = report["health"]["deployments"]
        .as_array()
        .unwrap()
        .iter()
        .find(|deployment| deployment["title"] == "platform")
        .unwrap_or_else(|| panic!("no platform deployment: {report:#}"));
    assert_eq!(platform["status"], "problem", "{report:#}");
    assert_eq!(platform["instances"][0]["state"], "unknown", "{report:#}");

    let text = cli.run(&["doctor"]).await;
    assert!(
        !text.status.success(),
        "{}",
        String::from_utf8_lossy(&text.stdout)
    );

    health
        .execute_batch(
            "DELETE FROM health_latest WHERE contract_id = 'unreadable'; \
            DELETE FROM health_transition_outbox WHERE event_id = 'unreadable';",
        )
        .unwrap();
    cli.passing().await;
    runtime.shutdown().await.unwrap();
}

// More degraded devices than one page of the health query holds, written to
// the Health database by another process, and one unhealthy device whose
// contract sorts after all of them. Doctor names the unhealthy one, counts
// the degraded ones it doesn't list, and reports a problem; before, it read
// the first page only and reported a warning. This catches a doctor whose
// severity depends on which page a device lands on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn doctor_finds_an_unhealthy_device_past_the_first_page() {
    let mut runtime = TrellisTestRuntime::builder().start().await.unwrap();
    let cli = Cli::login(&mut runtime).await;
    cli.passing().await;

    let mut health = rusqlite::Connection::open(database(&runtime, "health.sqlite")).unwrap();
    health.busy_timeout(Duration::from_secs(10)).unwrap();
    let now = i64::try_from(time::OffsetDateTime::now_utc().unix_timestamp_nanos()).unwrap();
    let devices = health.transaction().unwrap();
    for (contract, status) in (0..250)
        .map(|index| (format!("device-a{index:03}"), "degraded"))
        .chain([("device-z".to_owned(), "unhealthy")])
    {
        devices
            .execute(
                "INSERT INTO health_latest VALUES ('device', ?1, 'instance', 'deployment', \
                    'session', ?1, 'digest', ?2, ?2, ?3, ?3, ?4, '2026-01-01T00:00:00Z', \
                    1000, 'rust', NULL, NULL, '{\"checks\":[]}', 0)",
                rusqlite::params![contract, status, now, i64::MAX],
            )
            .unwrap();
    }
    devices.commit().unwrap();

    let (passed, report) = cli.doctor().await;
    assert!(!passed, "{report:#}");
    assert_eq!(report["health"]["status"], "problem", "{report:#}");
    let messages = findings(&report);
    for (status, wanted) in [
        ("problem", "(device-z) is unhealthy"),
        ("warning", "231 more devices are degraded or unhealthy"),
    ] {
        assert!(
            messages
                .iter()
                .any(|(found, message)| found == status && message.contains(wanted)),
            "{wanted}: {report:#}"
        );
    }
    runtime.shutdown().await.unwrap();
}

// NATS stops expiring the runtime lease bucket while a record holds the
// platform's lease, as it does after a storage write error such as a full
// disk. A record written with a `Nats-TTL: never` header outlives the bucket's
// lifetime the same way on a healthy broker, so it stands in for a stuck
// bucket here: the filling a real disk needs a mount this test cannot make.
// The restarted server stands by. Its log names the stuck bucket and the
// restart advice at error and repeats that once a minute; /readyz and the
// platform's routes answer 503 with the reason; and doctor, which cannot
// sign in while the platform stands by, reports the reason as a problem and
// fails. Once the record is gone, as after a NATS restart, the server takes
// its leases and serves, and doctor passes. This catches a server that serves
// 503 for hours with nothing anywhere saying why.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lease_record_nats_stopped_expiring_is_named_until_it_is_gone() {
    const STALLED: &str = "NATS has stopped expiring the runtime lease records";
    const STREAM: &str = "KV_trellis_runtime_leases";
    const RECORD: &str = "$KV.trellis_runtime_leases.platform.owner";

    let mut runtime = TrellisTestRuntime::builder()
        .timeouts(trellis_testkit::TestTimeouts {
            // The record must outlive its lifetime, and the error repeat.
            startup: Duration::from_secs(300),
            ..Default::default()
        })
        .start()
        .await
        .unwrap();
    let cli = Cli::login(&mut runtime).await;
    cli.passing().await;
    let nats = async_nats::ConnectOptions::with_credentials(
        &runtime.nats_creds(TestNatsUser::Trellis).await.unwrap(),
    )
    .unwrap()
    .add_root_certificates(runtime.trust_roots()[0].clone())
    .connect(runtime.nats_url())
    .await
    .unwrap();
    let jetstream = async_nats::jetstream::new(nats);
    runtime.stop_server().await.unwrap();

    let mut config = jetstream
        .get_stream(STREAM)
        .await
        .unwrap()
        .info()
        .await
        .unwrap()
        .config
        .clone();
    config.allow_message_ttl = true;
    jetstream.update_stream(config).await.unwrap();
    let mut headers = async_nats::HeaderMap::new();
    headers.insert("Nats-TTL", "never");
    jetstream
        .publish_with_headers(RECORD, headers, "a stopped runtime".into())
        .await
        .unwrap()
        .await
        .unwrap();

    let log = runtime.workdir().join("logs/trellis-server.log");
    let logged_before = std::fs::metadata(&log).unwrap().len() as usize;
    let stalled_lines = || {
        let text = std::fs::read(&log).unwrap_or_default();
        String::from_utf8_lossy(&text[logged_before.min(text.len())..])
            .lines()
            .filter(|line| {
                line.contains(STALLED) && line.contains(STREAM) && line.contains("restart NATS")
            })
            .count()
    };
    let http = reqwest::Client::builder()
        .tls_certs_only(
            reqwest::Certificate::from_pem_bundle(
                &std::fs::read(&runtime.trust_roots()[0]).unwrap(),
            )
            .unwrap(),
        )
        .build()
        .unwrap();
    let origin = runtime.trellis_url().trim_end_matches('/').to_owned();
    let observe = async {
        let first = tokio::time::timeout(Duration::from_secs(120), async {
            while stalled_lines() == 0 {
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
            std::time::Instant::now()
        })
        .await
        .expect("the server logged the stalled lease records");

        let ready = http.get(format!("{origin}/readyz")).send().await.unwrap();
        assert_eq!(ready.status(), 503);
        let ready: Value = ready.json().await.unwrap();
        let reason = ready["standingBy"]["platform"].as_str().unwrap_or_default();
        assert!(
            reason.contains(STALLED) && reason.contains(STREAM),
            "{ready:#}"
        );
        let page = http.get(format!("{origin}/console")).send().await.unwrap();
        assert_eq!(page.status(), 503);
        assert!(page.text().await.unwrap().contains(STALLED));

        let (passed, report) = cli.doctor().await;
        assert!(!passed, "{report:#}");
        assert_eq!(report["status"], "problem", "{report:#}");
        assert!(
            findings(&report)
                .iter()
                .any(|(status, message)| status == "problem"
                    && message.contains("platform is standing by")
                    && message.contains(STALLED)
                    && message.contains("restart NATS")),
            "{report:#}"
        );
        let text = cli.run(&["doctor"]).await;
        assert!(!text.status.success());
        assert!(
            String::from_utf8_lossy(&text.stdout).contains(STALLED),
            "{}",
            String::from_utf8_lossy(&text.stdout)
        );

        // While it lasts the error repeats, rate-limited to once a minute.
        tokio::time::timeout(Duration::from_secs(90), async {
            while stalled_lines() < 2 {
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
        })
        .await
        .expect("the error repeated");
        assert!(first.elapsed() >= Duration::from_secs(55));
        assert_eq!(stalled_lines(), 2);

        // Without the record the lease is free again.
        jetstream
            .get_stream(STREAM)
            .await
            .unwrap()
            .purge()
            .filter(RECORD)
            .await
            .unwrap();
    };
    let (restarted, ()) = tokio::join!(runtime.restart(), observe);
    restarted.unwrap();
    let ready = http.get(format!("{origin}/readyz")).send().await.unwrap();
    assert_eq!(ready.status(), 200);
    let ready: Value = ready.json().await.unwrap();
    assert!(ready["standingBy"]["platform"].is_null(), "{ready:#}");
    cli.passing().await;
    runtime.shutdown().await.unwrap();
}

/// The runtime's SQLite database named `file`.
fn database(runtime: &TrellisTestRuntime, file: &str) -> PathBuf {
    let mut pending = vec![runtime.workdir().to_path_buf()];
    while let Some(directory) = pending.pop() {
        for entry in std::fs::read_dir(&directory).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                pending.push(path);
            } else if path.file_name().is_some_and(|name| name == file) {
                return path;
            }
        }
    }
    panic!("the runtime has no {file}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn doctor_rejects_a_session_whose_diagnostics_capability_was_revoked() {
    let mut runtime = TrellisTestRuntime::builder().start().await.unwrap();
    let admin_cli = Cli::login(&mut runtime).await;
    let user = runtime.create_user("diag-reader").await.unwrap();
    let created = admin_cli
        .run(&[
            "--format",
            "json",
            "roles",
            "create",
            "--title",
            "DiagReaders",
            "--capability",
            "trellis.auth.v1:diagnostics.read",
            "--no-new-users",
        ])
        .await;
    assert!(
        created.status.success(),
        "{}",
        String::from_utf8_lossy(&created.stderr)
    );
    let created: Value = serde_json::from_slice(&created.stdout).unwrap();
    let role_id = created["role"]["roleId"].as_str().unwrap().to_owned();
    let assigned = admin_cli
        .run(&[
            "--format",
            "json",
            "roles",
            "assign",
            &role_id,
            "--user",
            user.principal_id(),
        ])
        .await;
    assert!(
        assigned.status.success(),
        "{}",
        String::from_utf8_lossy(&assigned.stderr)
    );

    let user_cli = Cli::login_as_user(&mut runtime, &user).await;
    user_cli.passing().await;

    let revoked = admin_cli
        .run(&[
            "--format",
            "json",
            "roles",
            "revoke",
            &role_id,
            "--user",
            user.principal_id(),
        ])
        .await;
    assert!(
        revoked.status.success(),
        "{}",
        String::from_utf8_lossy(&revoked.stderr)
    );

    let after = user_cli.run(&["--format", "json", "doctor"]).await;
    assert!(
        !after.status.success(),
        "doctor should reject a session after diagnostics.read is revoked: {}",
        String::from_utf8_lossy(&after.stdout)
    );
    let stderr = String::from_utf8_lossy(&after.stderr);
    assert!(
        stderr.contains("optional action unavailable")
            || stderr.contains("denied")
            || stderr.contains("Not authorized"),
        "{stderr}"
    );
    runtime.shutdown().await.unwrap();
}
