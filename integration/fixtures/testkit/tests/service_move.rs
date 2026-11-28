//! A service moves between releases with `trellis svc <ID> export` and
//! `trellis svc import`, each run by the CLI of the release its installation
//! runs. A bundle Trellis 0.100.0-rc.55 exported, in the format from before
//! bundles carried roles and grants, imports into the build under test,
//! whose report says what the bundle did not carry. A bundle the previous
//! release exports imports into the build under test, its role with it.
//!
//! Needs `TRELLIS_TEST_SERVER_BIN` and `TRELLIS_TEST_CLI_BIN`, the build under
//! test; the earlier releases are downloaded and checked against their
//! published checksums.
use std::path::{Path, PathBuf};
use std::time::Duration;

use runtime_trellis::apis::runtime_trellis_moving_v1::rpc::Ping;
use runtime_trellis::participants::runtime_trellis_moving_service::{
    Participant as Moving, Provider as MovingProvider,
};
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt as _, BufReader};
use trellis_rs::auth::discover_native_oauth;
use trellis_rs::service::ServiceConnectOptions;
use trellis_testkit::{NativeSource, TestServiceIdentity, TrellisTestRuntime};

/// The last release whose bundles have container format 1.
const FORMAT_ONE: &str = "0.100.0-rc.55";
const PASSPHRASE: &str = "the passphrase of a moving service\n";

/// The build under test.
fn current() -> NativeSource {
    NativeSource::Path {
        server: std::env::var_os("TRELLIS_TEST_SERVER_BIN")
            .expect("TRELLIS_TEST_SERVER_BIN names the build under test")
            .into(),
    }
}

/// The `trellis` CLI of one runtime's release, signed in to it as its
/// administrator, with a configuration of its own.
struct Cli {
    program: PathBuf,
    config: PathBuf,
}

impl Cli {
    async fn login(runtime: &mut TrellisTestRuntime) -> Self {
        let cli = Self {
            program: runtime.cli().await.unwrap(),
            config: runtime
                .workdir()
                .join(format!("cli-{}", ulid::Ulid::generate())),
        };
        std::fs::create_dir_all(&cli.config).unwrap();
        let mut login = cli
            .command()
            .args(["login", runtime.trellis_url(), "--ca-certificate"])
            .arg(&runtime.trust_roots()[0])
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        let mut lines = BufReader::new(login.stderr.take().unwrap()).lines();
        let challenge: Value = tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                let line = lines.next_line().await.unwrap().expect("a challenge");
                if line.starts_with('{') {
                    return serde_json::from_str(&line).unwrap();
                }
            }
        })
        .await
        .unwrap();
        runtime
            .approve_device_login_with_administration(
                "trellis.cli",
                challenge["userCode"].as_str().unwrap(),
            )
            .await
            .unwrap();
        let status = tokio::time::timeout(Duration::from_secs(30), login.wait())
            .await
            .unwrap()
            .unwrap();
        assert!(status.success(), "login failed");
        cli
    }

    /// `trellis --format json`, as a script runs it.
    fn command(&self) -> tokio::process::Command {
        let mut command = tokio::process::Command::new(&self.program);
        command
            .args(["--format", "json"])
            .env("XDG_CONFIG_HOME", &self.config)
            .kill_on_drop(true);
        command
    }

    /// The JSON a command prints, which must succeed within a deadline.
    async fn json(&self, args: &[&str]) -> Value {
        let output = tokio::time::timeout(
            Duration::from_secs(120),
            self.command()
                .args(args)
                .stdin(std::process::Stdio::null())
                .output(),
        )
        .await
        .expect("the command finishes")
        .unwrap();
        assert!(
            output.status.success(),
            "{args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        serde_json::from_slice(&output.stdout).unwrap()
    }
}

fn path(path: &Path) -> &str {
    path.to_str().unwrap()
}

/// In `runtime`: the service `moving` with settings, and a role that gives
/// its API.
async fn moving_service(runtime: &mut TrellisTestRuntime, cli: &Cli) -> TestServiceIdentity {
    let service = runtime.register_service::<Moving>("moving").await.unwrap();
    runtime
        .set_config(
            &service,
            json!({ "label": "moved label" }),
            json!({ "apiKey": "moved-key-0123456789" }),
        )
        .await
        .unwrap();
    cli.json(&[
        "roles",
        "create",
        "--title",
        "Pingers",
        "--capability",
        Ping::CALLER_CAPABILITIES[0],
    ])
    .await;
    service
}

/// Export `service` with `cli` into a new file in `runtime`'s work directory,
/// and return the file and its passphrase file.
async fn export(
    runtime: &TrellisTestRuntime,
    cli: &Cli,
    service: &TestServiceIdentity,
) -> (PathBuf, PathBuf) {
    let work = runtime.workdir().join("move");
    std::fs::create_dir_all(&work).unwrap();
    let passphrase = work.join("passphrase");
    std::fs::write(&passphrase, PASSPHRASE).unwrap();
    let file = work.join("moving.trellis-service");
    cli.json(&[
        "svc",
        service.deployment_id(),
        "export",
        "--out",
        path(&file),
        "--passphrase-file",
        path(&passphrase),
    ])
    .await;
    (file, passphrase)
}

/// The label the settings in `runtime` give the service process holding
/// `seed`, which finds `runtime` from its URL alone, as a moved process does.
async fn moved_label(runtime: &TrellisTestRuntime, seed: &str) -> String {
    let server = discover_native_oauth(runtime.trellis_url(), &runtime.trust_roots())
        .await
        .unwrap();
    let mut moved = tokio::time::timeout(
        Duration::from_secs(60),
        Moving::connect(ServiceConnectOptions::new(
            server.nats_servers,
            server.trust,
            seed,
        )),
    )
    .await
    .expect("the moved service connects with its settings in place")
    .unwrap();
    MovingProvider::new(&mut moved)
        .config()
        .current()
        .unwrap()
        .label
        .clone()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bundle_from_before_roles_moved_imports_into_this_build() {
    let mut old = TrellisTestRuntime::builder()
        .native(NativeSource::PreviousRelease(FORMAT_ONE.into()))
        .start()
        .await
        .unwrap();
    assert_eq!(old.server_version(), FORMAT_ONE);
    let old_cli = Cli::login(&mut old).await;
    let service = moving_service(&mut old, &old_cli).await;
    // Someone given the service's API directly, not through a role.
    let person = old.create_user("Pat").await.unwrap();
    old.grant_user_capabilities(&person, &[Ping::CALLER_CAPABILITIES[0]])
        .await
        .unwrap();
    let (file, passphrase) = export(&old, &old_cli, &service).await;

    let mut new = TrellisTestRuntime::builder()
        .native(current())
        .start()
        .await
        .unwrap();
    let new_cli = Cli::login(&mut new).await;
    let imported = new_cli
        .json(&[
            "svc",
            "import",
            path(&file),
            "--passphrase-file",
            path(&passphrase),
        ])
        .await;
    let report = &imported["import"]["report"];
    assert_eq!(report["deploymentId"], service.deployment_id(), "{report}");
    // The role and the direct grant stayed behind, and the report says so
    // and names them to recreate, the grant with how many held it.
    assert_eq!(report["roles"], json!([]), "{report}");
    assert_eq!(report["grants"], json!([]), "{report}");
    assert_eq!(report["access"]["recreated"], json!([]), "{report}");
    let hint = format!(
        "before bundles carried them; recreate the roles Pingers, and the capabilities \
        granted directly {} (1 held it) by hand",
        Ping::CALLER_CAPABILITIES[0]
    );
    assert!(
        report["leftBehind"]
            .as_array()
            .unwrap()
            .iter()
            .any(|item| item.as_str().unwrap().ends_with(&hint)),
        "{report}"
    );
    assert_eq!(moved_label(&new, service.seed()).await, "moved label");

    new.shutdown().await.unwrap();
    old.shutdown().await.unwrap();
}

/// A service the previous release made moves to this build with the CLI of
/// each release, its role with it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bundle_the_previous_release_exports_imports_into_this_build() {
    let mut new = TrellisTestRuntime::builder()
        .native(current())
        .start()
        .await
        .unwrap();
    let release = new.server_version().to_owned();
    let new_cli = Cli::login(&mut new).await;
    let mut origin = TrellisTestRuntime::builder()
        .native(NativeSource::PreviousRelease(release))
        .start()
        .await
        .unwrap();
    let origin_cli = Cli::login(&mut origin).await;
    let service = moving_service(&mut origin, &origin_cli).await;
    let (file, passphrase) = export(&origin, &origin_cli, &service).await;

    let imported = new_cli
        .json(&[
            "svc",
            "import",
            path(&file),
            "--passphrase-file",
            path(&passphrase),
        ])
        .await;
    let report = &imported["import"]["report"];
    assert_eq!(report["deploymentId"], service.deployment_id(), "{report}");
    assert!(
        report["access"]["recreated"]
            .as_array()
            .unwrap()
            .iter()
            .any(|item| item["kind"] == "role" && item["role"] == "Pingers"),
        "{report}"
    );
    assert_eq!(moved_label(&new, service.seed()).await, "moved label");

    new.shutdown().await.unwrap();
    origin.shutdown().await.unwrap();
}
