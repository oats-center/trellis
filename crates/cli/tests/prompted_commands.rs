//! Commands that ask for missing input, driven through a pseudo-terminal
//! against a live runtime, the same commands run by scripts without one, the
//! app commands that keep a disabled app disabled, and color that appears only
//! on a terminal.

use std::path::{Path, PathBuf};
use std::time::Duration;

use serde_json::Value;
use tokio::io::{AsyncBufReadExt as _, BufReader};
use trellis_testkit::{TestUserIdentity, TrellisTestRuntime};

const CLI: &str = env!("CARGO_BIN_EXE_trellis");

/// The production CLI signed in to `runtime` as its administrator, or as
/// `user` with only what that user was granted.
struct Cli {
    config: PathBuf,
}

impl Cli {
    async fn login(runtime: &mut TrellisTestRuntime, user: Option<&TestUserIdentity>) -> Self {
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
        let code = challenge["userCode"].as_str().unwrap();
        match user {
            None => {
                runtime
                    .approve_device_login_with_administration("trellis.cli", code)
                    .await
            }
            Some(user) => {
                runtime
                    .approve_device_login_as("trellis.cli", code, user)
                    .await
            }
        }
        .unwrap();
        let status = tokio::time::timeout(Duration::from_secs(30), login.wait())
            .await
            .unwrap()
            .unwrap();
        assert!(status.success(), "login failed");
        Self { config }
    }

    /// Run without a terminal, as a script does, with a deadline so a
    /// question that waits for an answer fails the test instead of hanging.
    async fn script(&self, args: &[&str]) -> std::process::Output {
        tokio::time::timeout(
            Duration::from_secs(30),
            tokio::process::Command::new(CLI)
                .args(["--format", "json"])
                .args(args)
                .env("XDG_CONFIG_HOME", &self.config)
                .stdin(std::process::Stdio::null())
                .kill_on_drop(true)
                .output(),
        )
        .await
        .expect("a command without a terminal never waits for input")
        .unwrap()
    }

    async fn json(&self, args: &[&str]) -> Value {
        let output = self.script(args).await;
        assert!(
            output.status.success(),
            "{args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        serde_json::from_slice(&output.stdout).unwrap()
    }

    /// Start `args` on a pseudo-terminal, as a person at a terminal would.
    fn terminal(&self, args: &[&str]) -> rexpect::session::PtySession {
        let mut command = std::process::Command::new(CLI);
        command
            .args(args)
            .env("XDG_CONFIG_HOME", &self.config)
            .env("NO_COLOR", "1");
        rexpect::session::spawn_command(command, Some(30_000)).unwrap()
    }
}

/// `text` without whitespace or the report box's borders. The report wraps
/// long lines, even inside an ID at a hyphen, so a refusal is compared as
/// squashed text.
fn squashed(text: &str) -> String {
    text.chars()
        .filter(|c| !c.is_whitespace() && *c != '│')
        .collect()
}

/// Whether the failed run `output` reported `message`.
fn refused_with(output: &std::process::Output, message: &str) -> bool {
    !output.status.success()
        && squashed(&String::from_utf8_lossy(&output.stderr)).contains(&squashed(message))
}

/// Press one key, such as `y` for a yes-or-no question.
fn press(session: &mut rexpect::session::PtySession, key: &str) {
    session.send(key).unwrap();
    session.flush().unwrap();
}

/// Wait for the terminal session to end and require a successful exit.
fn succeeded(mut session: rexpect::session::PtySession) {
    let transcript = session.exp_eof().unwrap();
    let status = format!("{:?}", session.process().wait().unwrap());
    assert!(
        status.starts_with("Exited(") && status.ends_with(", 0)"),
        "{status}: {transcript}"
    );
}

fn fixture(name: &str) -> String {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../integration/fixtures")
        .join(name)
        .canonicalize()
        .unwrap()
        .display()
        .to_string()
}

/// The parts of a registration an administrator chose.
fn chosen(client: &Value) -> Value {
    let mut client = client.clone();
    for generated in ["clientId", "revision"] {
        client.as_object_mut().unwrap().remove(generated);
    }
    client
}

/// The secrets `config` reports as stored, by name.
fn secrets(view: &Value) -> Vec<String> {
    view["unused"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|item| item["secret"] == true)
        .map(|item| item["name"].as_str().unwrap().to_owned())
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn set_secret_asks_without_echo_on_a_terminal_and_reads_piped_input_without_one() {
    let mut runtime = TrellisTestRuntime::builder().start().await.unwrap();
    let cli = Cli::login(&mut runtime, None).await;
    // A service added without its IDL takes secrets by any name.
    let name = format!("secretive-{}", ulid::Ulid::generate()).to_lowercase();
    cli.json(&["svc", &name, "create"]).await;

    // Asked on a terminal, the value is typed twice and never shown; a
    // mismatched second entry is caught and asked again.
    let typed = format!("typed-{}", ulid::Ulid::generate());
    let mut session = cli.terminal(&["svc", &name, "config", "set-secret", "apiKey"]);
    session.exp_string("Value for apiKey").unwrap();
    session.send_line(&typed).unwrap();
    session.exp_string("Type it again").unwrap();
    session.send_line("something else").unwrap();
    session.exp_string("don't match").unwrap();
    session.exp_string("Value for apiKey").unwrap();
    session.send_line(&typed).unwrap();
    session.exp_string("Type it again").unwrap();
    session.send_line(&typed).unwrap();
    let transcript = session.exp_eof().unwrap();
    let status = format!("{:?}", session.process().wait().unwrap());
    assert!(
        status.starts_with("Exited(") && status.ends_with(", 0)"),
        "{status}: {transcript}"
    );
    assert!(
        !transcript.contains(&typed),
        "the secret was echoed: {transcript}"
    );
    let view = cli.json(&["svc", &name, "config"]).await;
    assert_eq!(secrets(&view), ["apiKey"]);
    assert!(!view.to_string().contains(&typed));

    // A script pipes the value in, as before, and nothing is asked.
    let mut piped = tokio::process::Command::new(CLI)
        .args([
            "--format",
            "json",
            "svc",
            &name,
            "config",
            "set-secret",
            "token",
        ])
        .env("XDG_CONFIG_HOME", &cli.config)
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    {
        use tokio::io::AsyncWriteExt as _;
        let mut stdin = piped.stdin.take().unwrap();
        stdin.write_all(b"piped-value\n").await.unwrap();
    }
    let output = tokio::time::timeout(Duration::from_secs(30), piped.wait_with_output())
        .await
        .unwrap()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let saved: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(secrets(&saved), ["apiKey", "token"]);

    // With questions turned off, a terminal with no value fails at once,
    // naming what is missing, and stores nothing.
    let mut session = cli.terminal(&["--no-input", "svc", &name, "config", "set-secret", "other"]);
    session
        .exp_string("missing required input: --from-file")
        .unwrap();
    session.exp_eof().unwrap();
    let after = cli.json(&["svc", &name, "config"]).await;
    assert_eq!(secrets(&after), ["apiKey", "token"]);

    runtime.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn commands_ask_for_missing_input_on_a_terminal_and_fail_fast_without_one() {
    let mut runtime = TrellisTestRuntime::builder().start().await.unwrap();
    let cli = Cli::login(&mut runtime, None).await;

    // An administrator registers an app by answering questions; an unsafe
    // redirect URI is refused as it is typed, and a safe one accepted.
    let asked = format!("asked-{}", ulid::Ulid::generate()).to_lowercase();
    let mut session = cli.terminal(&["clients", "add"]);
    session.exp_string("App ID").unwrap();
    session.send_line(&asked).unwrap();
    session.exp_string("Kind of app").unwrap();
    session.send_line("").unwrap();
    session.exp_string("Title users see").unwrap();
    session.send_line("Prompted app").unwrap();
    session.exp_string("Description").unwrap();
    session.send_line("Asked for").unwrap();
    session.exp_string("Is this a development app?").unwrap();
    press(&mut session, "y");
    session.exp_string("Redirect URIs").unwrap();
    session.send_line("http://example.com/callback").unwrap();
    session.exp_string("must use https").unwrap();
    session
        .send_line("http://localhost:49761/callback")
        .unwrap();
    session.exp_string("Allowed without asking").unwrap();
    session.send_line("").unwrap();
    session
        .exp_string("username-and-password account?")
        .unwrap();
    press(&mut session, "n");
    session.exp_string("create the account?").unwrap();
    press(&mut session, "y");
    session.exp_string("Source project").unwrap();
    session.send_line("").unwrap();
    session.exp_string("Go ahead?").unwrap();
    press(&mut session, "y");
    succeeded(session);
    let registered = cli.json(&["clients", "get", &asked]).await["client"].clone();
    assert_eq!(registered["title"], "Prompted app");
    assert_eq!(registered["description"], "Asked for");
    assert_eq!(registered["kind"], "browser");
    assert_eq!(registered["development"], true);
    assert_eq!(
        registered["redirectUris"],
        serde_json::json!(["http://localhost:49761/callback"])
    );
    assert_eq!(
        registered["signUp"],
        serde_json::json!({ "password": false, "providers": true })
    );

    // A script gives the same answers as flags and gets the same registration.
    let flagged = format!("flagged-{}", ulid::Ulid::generate()).to_lowercase();
    let saved = cli
        .json(&[
            "clients",
            "add",
            &flagged,
            "--kind",
            "browser",
            "--title",
            "Prompted app",
            "--description",
            "Asked for",
            "--development",
            "--redirect-uri",
            "http://localhost:49761/callback",
            "--sign-up-providers",
        ])
        .await;
    assert_eq!(saved["client"]["clientId"], flagged.as_str());
    let flagged_client = cli.json(&["clients", "get", &flagged]).await["client"].clone();
    assert_eq!(chosen(&flagged_client), chosen(&registered));

    // Without a terminal, missing required input fails at once, naming every
    // missing flag, and registers nothing. `--no-input` does the same on one.
    let missing = format!("missing-{}", ulid::Ulid::generate()).to_lowercase();
    let refused = cli
        .script(&["clients", "add", &missing, "--kind", "browser"])
        .await;
    assert!(!refused.status.success());
    let stderr = String::from_utf8_lossy(&refused.stderr);
    assert!(
        stderr.contains("--title") && stderr.contains("--redirect-uri"),
        "{stderr}"
    );
    let mut session = cli.terminal(&["--no-input", "clients", "add", &missing]);
    session.exp_string("missing required input").unwrap();
    session.exp_eof().unwrap();
    assert!(!cli
        .script(&["clients", "get", &missing])
        .await
        .status
        .success());

    // An edit without flags asks each question starting from the current
    // answer, so only the answer that changes needs typing.
    let mut session = cli.terminal(&["clients", "edit", &asked]);
    for question in [
        "Title users see",
        "Description",
        "Is this a development app?",
        "Redirect URIs",
        "Allowed without asking",
    ] {
        session.exp_string(question).unwrap();
        session.send_line("").unwrap();
    }
    session
        .exp_string("username-and-password account?")
        .unwrap();
    press(&mut session, "y");
    for question in ["create the account?", "Source project"] {
        session.exp_string(question).unwrap();
        session.send_line("").unwrap();
    }
    session.exp_string("Go ahead?").unwrap();
    press(&mut session, "y");
    succeeded(session);
    let edited = cli.json(&["clients", "get", &asked]).await["client"].clone();
    assert_eq!(
        edited["signUp"],
        serde_json::json!({ "password": true, "providers": true })
    );
    let mut unchanged = chosen(&edited);
    unchanged["signUp"] = registered["signUp"].clone();
    assert_eq!(unchanged, chosen(&registered));

    // An edit given a flag changes that setting and keeps the rest.
    cli.json(&["clients", "edit", &asked, "--title", "Renamed app"])
        .await;
    let renamed = cli.json(&["clients", "get", &asked]).await["client"].clone();
    assert_eq!(renamed["title"], "Renamed app");
    assert_eq!(renamed["redirectUris"], registered["redirectUris"]);
    assert_eq!(renamed["signUp"], edited["signUp"]);

    // A role and a user are created by answering questions too.
    let mut session = cli.terminal(&["roles", "create"]);
    session.exp_string("Role title").unwrap();
    session.send_line("Prompted readers").unwrap();
    session.exp_string("Description").unwrap();
    session.send_line("").unwrap();
    session.exp_string("Capabilities").unwrap();
    session.send_line("trellis.auth.v1:users.read").unwrap();
    session
        .exp_string("every user created from now on?")
        .unwrap();
    press(&mut session, "n");
    session.exp_string("Go ahead?").unwrap();
    press(&mut session, "y");
    succeeded(session);
    let roles = cli.json(&["roles", "list"]).await;
    let role = roles["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|role| role["title"] == "Prompted readers")
        .expect("the prompted role exists");
    assert_eq!(
        role["capabilities"][0]["capabilityId"],
        "trellis.auth.v1:users.read"
    );
    assert_eq!(role["assignToNewUsers"], false);

    let username = format!("asked-{}", ulid::Ulid::generate()).to_lowercase();
    let mut session = cli.terminal(&["users", "create"]);
    session.exp_string("Username").unwrap();
    session.send_line(&username).unwrap();
    session.exp_string("Name shown for the user").unwrap();
    session.send_line("Asked User").unwrap();
    session.exp_string("Go ahead?").unwrap();
    press(&mut session, "y");
    succeeded(session);
    let users = cli.json(&["users", "list"]).await;
    let user = users["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|user| user["account"]["username"] == username.as_str())
        .expect("the prompted user exists");
    assert_eq!(user["displayName"], "Asked User");

    // An incompatible replacement shows the review and asks for both
    // acknowledgements before replacing the accepted API.
    let accepted = cli
        .json(&[
            "apis",
            "accept",
            "--source",
            &fixture("client-upgrade"),
            "--participant",
            "localhost/client-upgrade-fixture.Provider",
        ])
        .await["apis"][0]
        .clone();
    let api_id = accepted["apiId"].as_str().unwrap().to_owned();
    let mut session = cli.terminal(&[
        "apis",
        "force-replace",
        "--participant",
        "localhost/client-upgrade-fixture.Provider",
    ]);
    session.exp_string("Source project directory").unwrap();
    session
        .send_line(&fixture("client-upgrade-breaking"))
        .unwrap();
    session.exp_string("incompatible").unwrap();
    session.exp_string("Replace it anyway?").unwrap();
    press(&mut session, "y");
    session
        .exp_string("may now mean something different?")
        .unwrap();
    press(&mut session, "y");
    succeeded(session);
    let replaced = cli.json(&["apis", "get", &api_id]).await["api"].clone();
    assert_ne!(replaced["canonicalDigest"], accepted["canonicalDigest"]);

    runtime.shutdown().await.unwrap();
}

/// An app named in its source project is registered as the kind its IDL
/// declares, so a `native app` never becomes a browser client by mistake.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_app_from_its_source_is_registered_as_its_declared_kind() {
    let mut runtime = TrellisTestRuntime::builder().start().await.unwrap();
    let cli = Cli::login(&mut runtime, None).await;
    let source = fixture("client-upgrade");
    let native = format!("tool-{}", ulid::Ulid::generate()).to_lowercase();
    // No --kind and no redirect URI: `native app Caller` signs in with a code.
    let added = cli
        .json(&[
            "clients",
            "add",
            &native,
            "--title",
            "Command-line tool",
            "--source",
            &source,
            "--app",
            "localhost/client-upgrade-fixture.Caller",
        ])
        .await["client"]
        .clone();
    assert_eq!(added["kind"], "native");
    assert_eq!(added["redirectUris"], serde_json::json!([]));

    let browser = format!("web-{}", ulid::Ulid::generate()).to_lowercase();
    let refused = cli
        .script(&[
            "clients",
            "add",
            &browser,
            "--kind",
            "browser",
            "--title",
            "Mistaken web app",
            "--redirect-uri",
            "https://tool.example.test/callback",
            "--source",
            &source,
            "--app",
            "localhost/client-upgrade-fixture.Caller",
        ])
        .await;
    assert!(!refused.status.success());
    // The report wraps long lines in a box; compare its words.
    let stderr = String::from_utf8_lossy(&refused.stderr);
    let words = stderr
        .replace('│', " ")
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    assert!(
        words.contains(
            "localhost/client-upgrade-fixture.Caller is declared as a native app, but app"
        ) && words.contains("is a browser app")
            && words.contains("Use --kind native"),
        "{stderr}"
    );
    assert!(!cli
        .script(&["clients", "get", &browser])
        .await
        .status
        .success());

    runtime.shutdown().await.unwrap();
}

/// Turning an app off is what an administrator chose; saving its settings,
/// by `edit` or by `put` from a file, must not turn it back on. Only
/// `enable` does.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn saving_a_disabled_app_keeps_it_disabled_until_enabled() {
    let mut runtime = TrellisTestRuntime::builder().start().await.unwrap();
    let cli = Cli::login(&mut runtime, None).await;
    let client_id = format!("off-{}", ulid::Ulid::generate()).to_lowercase();
    let revision = |client: &Value| match &client["revision"] {
        Value::String(revision) => revision.clone(),
        revision => revision.to_string(),
    };
    let added = cli
        .json(&[
            "clients",
            "add",
            &client_id,
            "--kind",
            "browser",
            "--title",
            "Switched off",
            "--description",
            "Turned off by an administrator",
            "--development",
            "--redirect-uri",
            "http://localhost:49762/callback",
        ])
        .await["client"]
        .clone();
    assert_eq!(added["enabled"], true);
    cli.json(&[
        "clients",
        "disable",
        &client_id,
        "--expected-revision",
        &revision(&added),
    ])
    .await;

    cli.json(&["clients", "edit", &client_id, "--title", "Renamed"])
        .await;
    let edited = cli.json(&["clients", "get", &client_id]).await["client"].clone();
    assert_eq!(edited["title"], "Renamed");
    assert_eq!(edited["enabled"], false);

    let request = runtime.workdir().join(format!("{client_id}.json"));
    std::fs::write(
        &request,
        serde_json::to_vec(&serde_json::json!({
            "clientId": client_id, "kind": "browser", "title": "Put again",
            "description": "Turned off by an administrator",
            "redirectUris": ["http://localhost:49762/callback"],
            "development": true, "impliedConsent": [],
            "expectedRevision": revision(&edited),
            "idempotencyKey": trellis_protocol::model::IdKind::IdempotencyKey.generate()
        }))
        .unwrap(),
    )
    .unwrap();
    cli.json(&["clients", "put", request.to_str().unwrap()])
        .await;
    let put = cli.json(&["clients", "get", &client_id]).await["client"].clone();
    assert_eq!(put["title"], "Put again");
    assert_eq!(put["enabled"], false);

    cli.json(&[
        "clients",
        "enable",
        &client_id,
        "--expected-revision",
        &revision(&put),
    ])
    .await;
    let enabled = cli.json(&["clients", "get", &client_id]).await["client"].clone();
    assert_eq!(enabled["enabled"], true);
    assert_eq!(enabled["title"], "Put again");

    runtime.shutdown().await.unwrap();
}

/// Someone delegated only accounts.manage links a person's OIDC sign-in by
/// choosing the provider from the enabled ones, without the authority to
/// manage the providers themselves.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_account_manager_chooses_the_provider_when_linking_a_sign_in() {
    let mut runtime = TrellisTestRuntime::builder().start().await.unwrap();
    let admin = Cli::login(&mut runtime, None).await;
    let provider = admin
        .json(&[
            "sign-in",
            "providers",
            "add",
            "--name",
            "Company",
            "--issuer",
            "https://identity.example/",
            "--client-id",
            "trellis",
        ])
        .await["provider"]["providerId"]
        .as_str()
        .unwrap()
        .to_owned();
    let person = runtime.create_user("Linked Person").await.unwrap();
    let manager = runtime.create_user("Account manager").await.unwrap();
    runtime
        .grant_user_capabilities(&manager, &["trellis.auth.v1:accounts.manage"])
        .await
        .unwrap();
    let cli = Cli::login(&mut runtime, Some(&manager)).await;

    let mut session = cli.terminal(&["users", "link", person.principal_id()]);
    session.exp_string("Identity provider").unwrap();
    session.exp_string("Company").unwrap();
    session.send_line("").unwrap();
    session.exp_string("subject (sub)").unwrap();
    session.send_line("auth0|linked").unwrap();
    session.exp_string("Go ahead?").unwrap();
    press(&mut session, "y");
    succeeded(session);
    let found = cli
        .json(&[
            "users",
            "find",
            "--provider",
            &provider,
            "--subject",
            "auth0|linked",
        ])
        .await;
    assert_eq!(found["user"]["principalId"], person.principal_id());
}

/// `svc <ID> instances` colors a failing check's state on a terminal, and
/// writes plain text when piped, with `NO_COLOR`, or with `TERM=dumb`, so
/// scripts and log files never see escape codes unless `CLICOLOR_FORCE` asks.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn instance_listings_are_colored_only_where_color_is_wanted() {
    use runtime_trellis::participants::runtime_trellis_provider::Participant;
    use trellis_rs::service::ServiceHealthCheck;

    const RED_FAILED: &str = "\x1b[31mfailed\x1b[39m: connection refused";

    let mut runtime = TrellisTestRuntime::builder().start().await.unwrap();
    let identity = runtime
        .register_service::<Participant>("colored checks")
        .await
        .unwrap();
    let service = Participant::connect(
        identity
            .connect_options()
            .with_health_heartbeat_interval_ms(1_000),
    )
    .await
    .unwrap();
    let _check = service.health().add("database", || async {
        ServiceHealthCheck::failed("connection refused")
    });
    let cli = Cli::login(&mut runtime, None).await;
    let deployment = identity.deployment_id();
    let args = ["--format", "text", "svc", deployment, "instances"];
    let line = format!(
        "{}: check database failed: connection refused",
        identity.instance_id()
    );
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let listed = cli.json(&["svc", deployment, "instances"]).await;
            if listed["instances"][0]["status"]["health"]["status"] == "unhealthy" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    })
    .await
    .expect("the instance reports its failing check");

    let command = |env: &[(&str, &str)]| {
        let mut command = std::process::Command::new(CLI);
        command
            .args(args)
            .env("XDG_CONFIG_HOME", &cli.config)
            .env("TERM", "xterm-256color")
            .env_remove("NO_COLOR")
            .env_remove("CLICOLOR_FORCE")
            .envs(env.iter().copied());
        command
    };
    let piped = |env: &[(&str, &str)]| {
        let output = command(env)
            .stdin(std::process::Stdio::null())
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8(output.stdout).unwrap()
    };
    for env in [&[][..], &[("NO_COLOR", "1")]] {
        let stdout = piped(env);
        assert!(stdout.lines().any(|text| text == line), "{env:?}: {stdout}");
        assert!(!stdout.contains('\x1b'), "{env:?}: {stdout:?}");
    }
    let forced = piped(&[("CLICOLOR_FORCE", "1")]);
    assert!(forced.contains(RED_FAILED), "{forced:?}");

    let on_terminal = |env: &[(&str, &str)]| {
        let mut session = rexpect::session::spawn_command(command(env), Some(30_000)).unwrap();
        session.exp_eof().unwrap()
    };
    let colored = on_terminal(&[]);
    assert!(colored.contains(RED_FAILED), "{colored:?}");
    for env in [[("NO_COLOR", "1")], [("TERM", "dumb")]] {
        let plain = on_terminal(&env);
        assert!(plain.contains("failed: connection refused"), "{plain:?}");
        assert!(!plain.contains('\x1b'), "{env:?}: {plain:?}");
    }

    drop(service);
    runtime.shutdown().await.unwrap();
}

/// A Rust service holding only an enrollment secret enrolls itself and serves;
/// revoking the secret with `--retire-instances` retires it, says how many of
/// its connections are still being closed, and disconnects it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn revoking_a_secret_with_its_instances_disconnects_them() {
    use runtime_trellis::participants::runtime_trellis_provider::Participant;

    let mut runtime = TrellisTestRuntime::builder().start().await.unwrap();
    let identity = runtime
        .register_service::<Participant>("enrolled pods")
        .await
        .unwrap();
    let cli = Cli::login(&mut runtime, None).await;
    let deployment = identity.deployment_id();
    let issued = cli
        .json(&["svc", deployment, "enrollment", "issue", "--title", "pods"])
        .await;
    let text = issued["text"].as_str().unwrap().to_owned();
    let secret = issued["secret"]["secretId"].as_str().unwrap().to_owned();
    let service = Participant::connect(identity.enrolling_options(&text))
        .await
        .unwrap();
    let running = tokio::spawn(service.run());
    let listed = cli.json(&["svc", deployment, "instances"]).await;
    let enrolled = listed["instances"]
        .as_array()
        .unwrap()
        .iter()
        .find(|instance| instance["origin"]["kind"] == "enrolled")
        .expect("the process enrolled itself")
        .clone();
    assert_eq!(enrolled["origin"]["secretId"], secret.as_str());
    assert!(enrolled["connectedAt"].is_string());

    let revoked = std::process::Command::new(CLI)
        .args([
            "--format",
            "text",
            "svc",
            deployment,
            "enrollment",
            "revoke",
        ])
        .args([secret.as_str(), "--retire-instances"])
        .env("XDG_CONFIG_HOME", &cli.config)
        .env("NO_COLOR", "1")
        .stdin(std::process::Stdio::null())
        .output()
        .unwrap();
    let said = String::from_utf8_lossy(&revoked.stderr).into_owned();
    assert!(revoked.status.success(), "{said}");
    assert!(
        said.contains("Retired 1 instance; 1 connection still being closed."),
        "{said}"
    );
    // The enforcement pipeline closes its connection, and its retired key
    // cannot be admitted again, so the service stops.
    let ended = tokio::time::timeout(Duration::from_secs(30), running)
        .await
        .expect("the retired instance is disconnected");
    assert!(ended.unwrap().is_err());
    let all = cli.json(&["svc", deployment, "instances", "--all"]).await;
    let retired = all["instances"]
        .as_array()
        .unwrap()
        .iter()
        .find(|instance| instance["instanceId"] == enrolled["instanceId"])
        .unwrap()
        .clone();
    assert_eq!(retired["state"], "retired");
    assert_eq!(retired["retiredReason"], "secretRevoked");
    // A retired instance is hidden from the ordinary listing.
    let live = cli.json(&["svc", deployment, "instances"]).await;
    assert!(live["instances"]
        .as_array()
        .unwrap()
        .iter()
        .all(|instance| instance["instanceId"] != enrolled["instanceId"]));
    // Revoking it again says it is revoked already, not that something
    // conflicted.
    let again = cli
        .script(&["svc", deployment, "enrollment", "revoke", &secret])
        .await;
    assert!(
        refused_with(
            &again,
            &format!("enrollment secret {secret} is already revoked")
        ),
        "{}",
        String::from_utf8_lossy(&again.stderr)
    );
    runtime.shutdown().await.unwrap();
}

/// `svc <name> webhooks` lists a service's endpoints with their URLs, shows
/// what each request to an endpoint became, and disables an endpoint so its
/// URL answers 503.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn webhook_endpoints_and_their_requests_are_shown_and_managed() {
    use runtime_trellis::participants::runtime_trellis_webhook_service::Participant;

    let mut runtime = TrellisTestRuntime::builder().start().await.unwrap();
    let identity = runtime
        .register_service::<Participant>("billing")
        .await
        .unwrap();
    runtime
        .set_config(
            &identity,
            serde_json::json!({ "partnerUser": "partner" }),
            serde_json::json!({
                "signing": "signing-secret",
                "hookToken": "right-token-value",
                "partnerPassword": "partner-password",
            }),
        )
        .await
        .unwrap();
    let cli = Cli::login(&mut runtime, None).await;
    let deployment = identity.deployment_id();

    let listed = cli.json(&["svc", deployment, "webhooks"]).await;
    let endpoints = listed["endpoints"].as_array().unwrap();
    let mut names: Vec<_> = endpoints
        .iter()
        .map(|endpoint| endpoint["endpoint"].as_str().unwrap())
        .collect();
    names.sort_unstable();
    assert_eq!(
        names,
        [
            "formed",
            "handshake",
            "layered",
            "partner",
            "query",
            "queued",
            "receipt",
            "relayed",
            "relayedToken",
            "relayedTokens",
            "signed",
            "token"
        ]
    );
    let token = cli.json(&["svc", deployment, "webhooks", "token"]).await;
    let url = token["url"].as_str().unwrap().to_owned();
    assert!(url.contains("/webhooks/billing/"), "{url}");
    assert_eq!(
        token["verifiers"],
        serde_json::json!(["Token in the x-hook-token header"])
    );

    let http = runtime.https_client_builder().build().unwrap();
    let refused = http
        .post(&url)
        .header("x-hook-token", "wrong-token-value")
        .body("{}")
        .send()
        .await
        .unwrap();
    assert_eq!(refused.status(), reqwest::StatusCode::UNAUTHORIZED);
    let attempts = cli
        .json(&[
            "svc",
            deployment,
            "webhooks",
            "token",
            "attempts",
            "--outcome",
            "rejected",
        ])
        .await;
    let attempt = &attempts["attempts"][0];
    assert_eq!(attempt["reason"], "token does not match");
    assert_eq!(attempt["stored"], false);
    let shown = cli
        .json(&[
            "svc",
            deployment,
            "webhooks",
            "token",
            "attempt",
            attempt["attemptId"].as_str().unwrap(),
        ])
        .await;
    assert!(!shown.to_string().contains("wrong-token-value"));

    cli.json(&["svc", deployment, "webhooks", "token", "disable"])
        .await;
    let disabled = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let response = http
                .post(&url)
                .header("x-hook-token", "right-token-value")
                .body("{}")
                .send()
                .await
                .unwrap();
            if response.status() == reqwest::StatusCode::SERVICE_UNAVAILABLE {
                return response;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("a disabled endpoint answers 503");
    assert_eq!(disabled.text().await.unwrap(), "");
    let shown = cli.json(&["svc", deployment, "webhooks", "token"]).await;
    assert_eq!(shown["enabled"], false);
}

/// Generated key IDs and public keys are base64url, so one in 64 starts with
/// `-`. Given as an argument, such a value is the value rather than an
/// option, and `--help` still prints help.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn generated_values_starting_with_a_hyphen_are_arguments() {
    use runtime_trellis::participants::runtime_trellis_provider::Participant;

    let mut runtime = TrellisTestRuntime::builder().start().await.unwrap();
    let identity = runtime
        .register_service::<Participant>("hyphen keys")
        .await
        .unwrap();
    let cli = Cli::login(&mut runtime, None).await;

    // An issuer key ID is the runtime's to choose, so this fixed one names no
    // key, and Auth itself says so: the ID reached Auth instead of being read
    // as options.
    let refused = cli
        .script(&[
            "issuers",
            "revoke",
            "-q9TkWbQ1d0pZ_3vXo8yRk2eLmA7cHnB4sUfJ6gYtVw",
        ])
        .await;
    assert!(
        refused_with(
            &refused,
            "no issuer key -q9TkWbQ1d0pZ_3vXo8yRk2eLmA7cHnB4sUfJ6gYtVw"
        ),
        "{}",
        String::from_utf8_lossy(&refused.stderr)
    );
    let help = cli.script(&["issuers", "revoke", "--help"]).await;
    let usage = String::from_utf8_lossy(&help.stdout);
    assert!(help.status.success(), "{usage}");
    assert!(usage.contains("Usage: trellis issuers revoke"), "{usage}");

    let public_key = "-EYsmSdw8ZJ7tTednbtP5iMZVtGjNslfmLz_gseNdk0";
    let deployment = identity.deployment_id();
    let provisioned = cli
        .json(&["svc", deployment, "provision", "--public-key", public_key])
        .await;
    assert_eq!(provisioned["reused"], false);
    assert_eq!(provisioned["instance"]["identityPublicKey"], public_key);
    let listed = cli.json(&["svc", deployment, "instances"]).await;
    assert!(listed["instances"]
        .as_array()
        .unwrap()
        .iter()
        .any(|instance| instance["identityPublicKey"] == public_key));
    runtime.shutdown().await.unwrap();
}

/// The current signing key can't be revoked, and the refusal says how to get
/// there: rotate, then revoke the retired key. A key revoked once says so on
/// a second try.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn issuer_keys_rotate_and_revoke_from_the_cli() {
    // Long enough for a revoke command, which signs in afresh, to run while
    // the new key is announced.
    let mut runtime = TrellisTestRuntime::builder()
        .issuer_activation_delay(std::time::Duration::from_secs(10))
        .start()
        .await
        .unwrap();
    let cli = Cli::login(&mut runtime, None).await;
    // Discovery names the key Trellis signs with.
    let signing = || async {
        let metadata: Value = runtime
            .https_client_builder()
            .build()
            .unwrap()
            .get(format!(
                "{}/.well-known/oauth-authorization-server",
                runtime.trellis_url().trim_end_matches('/')
            ))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        metadata["trellis"]["issuers"]
            .as_array()
            .unwrap()
            .iter()
            .find(|key| key["state"] == "active")
            .and_then(|key| key["keyId"].as_str())
            .expect("one key signs")
            .to_owned()
    };
    let first = signing().await;

    let refused = cli.script(&["issuers", "revoke", &first]).await;
    assert!(
        refused_with(
            &refused,
            &format!(
                "issuer key {first} is the current signing key and cannot be revoked; rotate \
                to a new key first with `trellis issuers rotate {first}`"
            )
        ),
        "{}",
        String::from_utf8_lossy(&refused.stderr)
    );

    let rotated = cli.json(&["issuers", "rotate", &first]).await;
    let second = rotated["keyId"].as_str().unwrap().to_owned();
    assert_ne!(second, first);
    assert!(rotated["activatesAt"].is_string());
    // Until the new key signs, the current one cannot be revoked; the refusal
    // says when Trellis switches.
    let early = cli.script(&["issuers", "revoke", &first]).await;
    assert!(
        refused_with(
            &early,
            &format!("Trellis switches to issuer key {second} at")
        ),
        "{}",
        String::from_utf8_lossy(&early.stderr)
    );
    tokio::time::timeout(std::time::Duration::from_secs(20), async {
        while signing().await != second {
            tokio::time::sleep(std::time::Duration::from_millis(250)).await;
        }
    })
    .await
    .expect("Trellis switches to the new key after the activation delay");
    // Rotating from a key that is no longer current names the one that is.
    let stale = cli.script(&["issuers", "rotate", &first]).await;
    assert!(
        refused_with(&stale, &format!("the current key is {second}")),
        "{}",
        String::from_utf8_lossy(&stale.stderr)
    );

    let revoked = cli.json(&["issuers", "revoke", &first]).await;
    assert_eq!(revoked["keyId"], first.as_str());
    let again = cli.script(&["issuers", "revoke", &first]).await;
    assert!(
        refused_with(&again, &format!("issuer key {first} is already revoked")),
        "{}",
        String::from_utf8_lossy(&again.stderr)
    );
    // The new key still signs: commands keep working.
    assert_eq!(cli.json(&["whoami"]).await["loggedIn"], true);
    runtime.shutdown().await.unwrap();
}

/// Auth's refusals name what was wrong: a role that doesn't exist, or a user
/// who has the role already.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn role_changes_say_why_they_are_refused() {
    let mut runtime = TrellisTestRuntime::builder().start().await.unwrap();
    let cli = Cli::login(&mut runtime, None).await;
    let role = cli
        .json(&["roles", "create", "--title", "Readers", "--no-new-users"])
        .await["role"]["roleId"]
        .as_str()
        .unwrap()
        .to_owned();
    let username = format!("member-{}", ulid::Ulid::generate()).to_lowercase();
    let user = cli
        .json(&["users", "create", "--username", &username])
        .await["user"]["principalId"]
        .as_str()
        .unwrap()
        .to_owned();

    cli.json(&["roles", "assign", &role, "--user", &user]).await;
    let twice = cli
        .script(&["roles", "assign", &role, "--user", &user])
        .await;
    assert!(
        refused_with(&twice, &format!("{user} already has role {role}")),
        "{}",
        String::from_utf8_lossy(&twice.stderr)
    );
    // Naming the saved revision updates that assignment instead, which is how
    // an expired one is renewed.
    let renewed = cli
        .json(&["roles", "assign", &role, "--user", &user, "--revision", "1"])
        .await;
    assert_eq!(
        renewed["assignment"]["revision"]
            .to_string()
            .trim_matches('"'),
        "2"
    );

    let missing = trellis_protocol::model::IdKind::Role.generate();
    let unknown = cli.script(&["roles", "delete", &missing]).await;
    assert!(
        refused_with(&unknown, &format!("no role {missing}")),
        "{}",
        String::from_utf8_lossy(&unknown.stderr)
    );
    runtime.shutdown().await.unwrap();
}

/// Role and user commands take the names people use: a role by its name and a
/// user by username or email, as well as either by ID. A name that fits
/// several is refused with their IDs, and nothing changes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn role_and_user_commands_take_names() {
    let mut runtime = TrellisTestRuntime::builder().start().await.unwrap();
    let cli = Cli::login(&mut runtime, None).await;
    let suffix = ulid::Ulid::generate().to_string().to_lowercase();
    let title = format!("Auditors {suffix}");
    let role = cli
        .json(&["roles", "create", "--title", &title, "--no-new-users"])
        .await["role"]["roleId"]
        .as_str()
        .unwrap()
        .to_owned();
    let username = format!("ada-{suffix}");
    let email = format!("shared-{suffix}@example.test");
    let created = cli
        .json(&[
            "users",
            "create",
            "--username",
            &username,
            "--email",
            &email,
        ])
        .await;
    let ada = created["user"]["principalId"].as_str().unwrap().to_owned();
    // The person chooses a password at the setup link, on this Trellis.
    let link = created["setupFlow"]["url"].as_str().unwrap();
    assert!(
        link.starts_with(&format!(
            "{}/account/reset?token=",
            runtime.trellis_url().trim_end_matches('/')
        )),
        "{link}"
    );
    assert_eq!(created["passwordSignInOff"], serde_json::json!(false));
    let members = |shown: Value| shown["members"].clone();

    // By the role's name, in any case, and the user's username.
    cli.json(&[
        "roles",
        "assign",
        &title.to_uppercase(),
        "--user",
        &username,
    ])
    .await;
    assert_eq!(
        members(cli.json(&["roles", "show", &title]).await),
        serde_json::json!([ada])
    );
    // By email, then by ID.
    cli.json(&["roles", "revoke", &title, "--user", &email])
        .await;
    assert_eq!(
        members(cli.json(&["roles", "show", &role]).await),
        serde_json::json!([])
    );
    cli.json(&["roles", "assign", &role, "--user", &ada]).await;
    assert_eq!(
        cli.json(&["users", "show", &email]).await["principalId"],
        serde_json::json!(ada)
    );

    // A second user with the same email, and a second role with the same
    // name, make each name ambiguous.
    let grace = cli
        .json(&[
            "users",
            "create",
            "--username",
            &format!("grace-{suffix}"),
            "--email",
            &email,
        ])
        .await["user"]["principalId"]
        .as_str()
        .unwrap()
        .to_owned();
    let other = cli
        .json(&["roles", "create", "--title", &title, "--no-new-users"])
        .await["role"]["roleId"]
        .as_str()
        .unwrap()
        .to_owned();
    let user_refused = cli.script(&["users", "edit", &email, "--inactive"]).await;
    assert!(
        refused_with(&user_refused, &format!("2 users have the email {email}"))
            && refused_with(&user_refused, &ada)
            && refused_with(&user_refused, &grace),
        "{}",
        String::from_utf8_lossy(&user_refused.stderr)
    );
    let role_refused = cli.script(&["roles", "delete", &title]).await;
    assert!(
        refused_with(&role_refused, &format!("2 roles are named {title}"))
            && refused_with(&role_refused, &role)
            && refused_with(&role_refused, &other),
        "{}",
        String::from_utf8_lossy(&role_refused.stderr)
    );
    // The refusals changed nothing.
    assert_eq!(
        cli.json(&["users", "show", &grace]).await["account"]["principal"]["enabled"],
        serde_json::json!(true)
    );
    assert_eq!(
        members(cli.json(&["roles", "show", &role]).await),
        serde_json::json!([ada])
    );
    let missing = cli.script(&["users", "show", "nobody-by-this-name"]).await;
    assert!(
        refused_with(
            &missing,
            "no user has the username or email nobody-by-this-name"
        ),
        "{}",
        String::from_utf8_lossy(&missing.stderr)
    );
    runtime.shutdown().await.unwrap();
}

/// The platform database of `runtime`, opened beside the running server.
fn platform_database(runtime: &TrellisTestRuntime) -> rusqlite::Connection {
    let mut pending = vec![runtime.workdir().to_path_buf()];
    while let Some(directory) = pending.pop() {
        for entry in std::fs::read_dir(&directory).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                pending.push(path);
            } else if path
                .file_name()
                .is_some_and(|name| name == "platform.sqlite")
            {
                let connection = rusqlite::Connection::open(&path).unwrap();
                connection.busy_timeout(Duration::from_secs(10)).unwrap();
                return connection;
            }
        }
    }
    panic!("the runtime has no platform database");
}

/// An ID names only what has that ID. An ID no user or role has, even one
/// that is another user's username or another role's name, is refused, and a
/// failed ID lookup is reported as it failed; neither acts on the account or
/// role that happens to have that name.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_id_names_only_what_has_that_id() {
    let mut runtime = TrellisTestRuntime::builder().start().await.unwrap();
    let cli = Cli::login(&mut runtime, None).await;
    let enabled = |shown: Value| shown["account"]["principal"]["enabled"].clone();

    // No user has this ID, but it is another user's username.
    let missing = trellis_protocol::model::IdKind::User.generate();
    let namesake = cli
        .json(&["users", "create", "--username", &missing.to_lowercase()])
        .await["user"]["principalId"]
        .as_str()
        .unwrap()
        .to_owned();
    for command in [
        &["users", "edit", &missing, "--inactive"][..],
        &["users", "delete", &missing][..],
    ] {
        let refused = cli.script(command).await;
        assert!(
            refused_with(&refused, &format!("no user {missing}")),
            "{command:?}: {}",
            String::from_utf8_lossy(&refused.stderr)
        );
    }
    assert_eq!(
        enabled(cli.json(&["users", "show", &namesake]).await),
        serde_json::json!(true)
    );

    // No role has this ID, but it is another role's name.
    let missing_role = trellis_protocol::model::IdKind::Role.generate();
    let named = cli
        .json(&[
            "roles",
            "create",
            "--title",
            &missing_role,
            "--no-new-users",
        ])
        .await["role"]["roleId"]
        .as_str()
        .unwrap()
        .to_owned();
    let refused = cli.script(&["roles", "delete", &missing_role]).await;
    assert!(
        refused_with(&refused, &format!("no role {missing_role}")),
        "{}",
        String::from_utf8_lossy(&refused.stderr)
    );
    assert_eq!(
        cli.json(&["roles", "show", &named]).await["role"]["title"],
        serde_json::json!(missing_role)
    );

    // A user Auth cannot read, while another user's username is that user's
    // ID: the failed lookup is reported and the other user is left alone.
    let unreadable = cli
        .json(&[
            "users",
            "create",
            "--username",
            &format!("unreadable-{}", ulid::Ulid::generate()).to_lowercase(),
        ])
        .await["user"]["principalId"]
        .as_str()
        .unwrap()
        .to_owned();
    let other = cli
        .json(&["users", "create", "--username", &unreadable.to_lowercase()])
        .await["user"]["principalId"]
        .as_str()
        .unwrap()
        .to_owned();
    // A stored given name that is not text makes the user's record
    // unreadable; the display name keeps a search for the ID from listing
    // that user.
    let changed = platform_database(&runtime)
        .execute(
            "UPDATE auth_user_profiles SET display_name='Unreadable', \
            display_name_source='manual', given_name=X'41', given_name_source='manual' \
            WHERE principal_id=?1",
            [&unreadable],
        )
        .unwrap();
    assert_eq!(changed, 1);
    let failed = cli
        .script(&["users", "edit", &unreadable, "--inactive"])
        .await;
    let reported = squashed(&String::from_utf8_lossy(&failed.stderr));
    assert!(
        !failed.status.success() && !reported.contains("nouser"),
        "{reported}"
    );
    assert_eq!(
        enabled(cli.json(&["users", "show", &other]).await),
        serde_json::json!(true)
    );
    runtime.shutdown().await.unwrap();
}

/// A deployment ID names only the deployment with that ID. An ID no
/// deployment has is refused even when it is another deployment's title, so a
/// command never acts on the deployment that happens to carry it as a name.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_deployment_id_names_only_the_deployment_with_that_id() {
    use runtime_trellis::participants::runtime_trellis_provider::Participant;

    let mut runtime = TrellisTestRuntime::builder().start().await.unwrap();
    // No deployment has this ID, but it is another deployment's title.
    let missing = trellis_protocol::model::IdKind::ServiceDeployment.generate();
    let namesake = runtime
        .register_service::<Participant>(&missing)
        .await
        .unwrap();
    let cli = Cli::login(&mut runtime, None).await;

    let refused = cli.script(&["svc", &missing, "instances"]).await;
    assert!(
        refused_with(&refused, &format!("deployment not found: {missing}")),
        "{}",
        String::from_utf8_lossy(&refused.stderr)
    );
    let listed = cli
        .json(&["svc", namesake.deployment_id(), "instances"])
        .await;
    assert_eq!(
        listed["instances"][0]["instanceId"],
        serde_json::json!(namesake.instance_id())
    );
    // A title that is not ID-shaped still names its deployment.
    let titled = format!("titled-{}", ulid::Ulid::generate()).to_lowercase();
    let named = runtime
        .register_service_sharing_apis::<Participant>(&titled)
        .await
        .unwrap();
    let listed = cli.json(&["svc", &titled, "instances"]).await;
    assert_eq!(
        listed["instances"][0]["instanceId"],
        serde_json::json!(named.instance_id())
    );
    runtime.shutdown().await.unwrap();
}

/// Removing by a stale deployment ID fails and removes nothing, even when the
/// ID is another deployment's title, and a removal by name reports the
/// deployment it actually removed rather than the name it was given.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn removal_acts_only_on_the_deployment_it_reports() {
    use runtime_trellis::participants::runtime_trellis_provider::Participant;

    let mut runtime = TrellisTestRuntime::builder().start().await.unwrap();
    let missing = trellis_protocol::model::IdKind::ServiceDeployment.generate();
    let namesake = runtime
        .register_service::<Participant>(&missing)
        .await
        .unwrap();
    let cli = Cli::login(&mut runtime, None).await;

    let refused = cli.script(&["svc", &missing, "remove", "-f"]).await;
    assert!(
        refused_with(&refused, &format!("deployment not found: {missing}")),
        "{}",
        String::from_utf8_lossy(&refused.stderr)
    );
    let kept = cli.json(&["svc", namesake.deployment_id(), "show"]).await;
    assert_eq!(kept["deployment"]["title"], serde_json::json!(missing));
    assert_eq!(kept["deployment"]["state"], serde_json::json!("enabled"));

    let titled = format!("titled-{}", ulid::Ulid::generate()).to_lowercase();
    let named = runtime
        .register_service_sharing_apis::<Participant>(&titled)
        .await
        .unwrap();
    let removed = cli.json(&["svc", &titled, "remove", "-f"]).await;
    assert_eq!(
        removed["deploymentId"],
        serde_json::json!(named.deployment_id())
    );
    assert_eq!(removed["title"], serde_json::json!(titled));
    let gone = cli.json(&["svc", named.deployment_id(), "show"]).await;
    assert_eq!(gone["deployment"]["state"], serde_json::json!("removed"));
    let kept = cli.json(&["svc", namesake.deployment_id(), "show"]).await;
    assert_eq!(kept["deployment"]["state"], serde_json::json!("enabled"));
    runtime.shutdown().await.unwrap();
}

/// An instance ID names only the active instance with that ID. An ID no
/// active instance has is refused even when it is another instance's title, and
/// matching titles require passing the instance ID when ambiguous.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_instance_id_names_only_the_instance_with_that_id() {
    use runtime_trellis::participants::runtime_trellis_provider::Participant;

    let mut runtime = TrellisTestRuntime::builder().start().await.unwrap();
    let identity = runtime
        .register_service::<Participant>("instance-config-target")
        .await
        .unwrap();
    let cli = Cli::login(&mut runtime, None).await;
    let deployment = identity.deployment_id();
    let issued = cli
        .json(&[
            "svc",
            deployment,
            "enrollment",
            "issue",
            "--title",
            "config-pods",
        ])
        .await;
    let secret = issued["text"].as_str().unwrap().to_owned();

    let missing_id = trellis_protocol::model::IdKind::ServiceInstance.generate();
    let titles = [
        missing_id.as_str(),
        "unique-title",
        "ambiguous-title",
        "ambiguous-title",
    ];
    let mut services = Vec::new();
    for (idx, title) in titles.iter().enumerate() {
        let opts = identity
            .enrolling_options(&secret)
            .with_instance_title(*title)
            .with_key_file(runtime.workdir().join(format!("instance-{idx}.seed")));
        let service = Participant::connect(opts).await.unwrap();
        let lifecycle = service.lifecycle();
        let run = tokio::spawn(service.run());
        assert!(lifecycle.ready().await);
        services.push((lifecycle, run));
    }

    let config_view = cli.json(&["svc", deployment, "config"]).await;
    let list = config_view["instances"].as_array().unwrap();
    let ulid_titled = list
        .iter()
        .find(|entry| entry["title"] == missing_id.as_str())
        .expect("enrolled instance with instance-ID title");
    let real_instance_id = ulid_titled["instanceId"].as_str().unwrap().to_owned();

    // Missing instance ID must not fall back to the instance whose title equals missing_id.
    let refused = cli
        .script(&["svc", deployment, "config", "--instance", &missing_id])
        .await;
    assert!(
        refused_with(&refused, &format!("has no active instance {missing_id}")),
        "{}",
        String::from_utf8_lossy(&refused.stderr)
    );

    // Exact canonical instance ID resolves definitively to that instance.
    let by_id = cli
        .json(&["svc", deployment, "config", "--instance", &real_instance_id])
        .await;
    assert_eq!(by_id["target"]["instanceId"], real_instance_id);

    // Unique non-ULID title resolves to its instance.
    let by_title = cli
        .json(&["svc", deployment, "config", "--instance", "unique-title"])
        .await;
    assert!(by_title["target"]["instanceId"].is_string());

    // Ambiguous non-ULID title is refused cleanly rather than picking arbitrarily.
    let ambiguous = cli
        .script(&["svc", deployment, "config", "--instance", "ambiguous-title"])
        .await;
    assert!(
        refused_with(&ambiguous, "active instances named ambiguous-title"),
        "{}",
        String::from_utf8_lossy(&ambiguous.stderr)
    );

    for (lifecycle, run) in services {
        lifecycle.stop();
        run.await.unwrap().unwrap();
    }
    runtime.shutdown().await.unwrap();
}
