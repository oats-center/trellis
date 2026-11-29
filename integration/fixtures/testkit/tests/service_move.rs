//! A service moves from the previous release to the build under test with
//! `trellis svc <ID> export` and `trellis svc import`, each run by the CLI of
//! the release its installation runs: a bundle the previous release exports
//! imports into the build under test, its role with it. It runs when the
//! previous release is a stable release; a release candidate imports only
//! its own bundles, so before then it says that it does not run. The CLI's
//! own tests move a service between two installations of one build.
//!
//! Needs `TRELLIS_TEST_SERVER_BIN` and `TRELLIS_TEST_CLI_BIN`, the build under
//! test; the previous release is downloaded and checked against its
//! published checksum.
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

#[path = "support/previous_release.rs"]
mod previous_release;

const PASSPHRASE: &str = "the passphrase of a moving service\n";

/// The server of the build under test.
fn server() -> PathBuf {
    std::env::var_os("TRELLIS_TEST_SERVER_BIN")
        .expect("TRELLIS_TEST_SERVER_BIN names the build under test")
        .into()
}

/// The build under test.
fn current() -> NativeSource {
    NativeSource::Path { server: server() }
}

/// The release of the build under test, without build metadata.
fn release() -> String {
    let output = std::process::Command::new(server())
        .arg("--version")
        .output()
        .unwrap();
    let text = String::from_utf8(output.stdout).unwrap();
    text.trim()
        .trim_start_matches("trellis-server ")
        .split('+')
        .next()
        .unwrap()
        .to_owned()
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

/// A service the previous stable release made moves to this build with the
/// CLI of each release, its role with it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bundle_the_previous_release_exports_imports_into_this_build() {
    // Decided before starting it: this build's client need not even sign in
    // to an earlier release candidate.
    let previous = trellis_testkit::previous_release_version(&release())
        .await
        .unwrap();
    if !previous_release::moves_from(
        &previous,
        "a_bundle_the_previous_release_exports_imports_into_this_build",
    ) {
        return;
    }
    let mut origin = TrellisTestRuntime::builder()
        .native(NativeSource::PreviousRelease(release()))
        .start()
        .await
        .unwrap();
    let mut new = TrellisTestRuntime::builder()
        .native(current())
        .start()
        .await
        .unwrap();
    let new_cli = Cli::login(&mut new).await;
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
