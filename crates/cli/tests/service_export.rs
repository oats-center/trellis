//! A service exported from one installation with `trellis svc <ID> export`
//! and imported into another with `trellis svc import` runs there as it did:
//! its process reconnects with the identity seed it already had and finds its
//! settings, secret, data, waiting job, webhook URL and enrollment secret,
//! while the installation it left is unchanged.
//! The move guide's commands act on the installations they name.
//! Two exports never replace each other's file.
//! An export holds only unfinished jobs.
//! An import that waited for an instance finishes once one exists.
//! An import never reaches past the deployment it creates, and running it
//! again replaces only a stream it can show it restored itself. What a newer
//! Trellis added to a bundle is left out and named.

use std::path::{Path, PathBuf};
use std::time::Duration;

use futures_util::StreamExt as _;
use runtime_trellis::apps::runtime_trellis_moving_caller::Request as MovingCaller;
use runtime_trellis::participants::runtime_trellis_moving_service::{
    types::{ResourceValue, Value as Payload},
    Participant, Provider,
};
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt as _, BufReader};
use trellis_rs::auth::{discover_native_oauth, NativeCredentialScope, NativeOAuthClient};
use trellis_rs::client::UserConnectOptions;
use trellis_rs::jobs::JobProcessError;
use trellis_rs::service::ServiceConnectOptions;
use trellis_testkit::{TestNatsUser, TrellisTestRuntime};

const CLI: &str = env!("CARGO_BIN_EXE_trellis");

/// The production CLI signed in to one runtime as its administrator, under
/// its own configuration or under a profile of a shared one.
struct Cli {
    config: PathBuf,
    profile: Option<String>,
}

impl Cli {
    async fn login(runtime: &mut TrellisTestRuntime) -> Self {
        let config = runtime
            .workdir()
            .join(format!("cli-{}", ulid::Ulid::generate()));
        Self::login_as(runtime, config, None).await
    }

    /// Sign in as `trellis --profile <profile> login <url>` does, beside any
    /// other profile kept in `config`.
    async fn login_as(
        runtime: &mut TrellisTestRuntime,
        config: PathBuf,
        profile: Option<&str>,
    ) -> Self {
        std::fs::create_dir_all(&config).unwrap();
        let cli = Self {
            config,
            profile: profile.map(str::to_owned),
        };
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

    /// `trellis --format json [--profile <profile>]`, as a script runs it.
    fn command(&self) -> tokio::process::Command {
        let mut command = tokio::process::Command::new(CLI);
        command
            .args(["--format", "json"])
            .env("XDG_CONFIG_HOME", &self.config)
            .kill_on_drop(true);
        if let Some(profile) = &self.profile {
            command.args(["--profile", profile]);
        }
        command
    }

    /// Run as a script does, without a terminal, within a deadline.
    async fn run(&self, args: &[&str]) -> std::process::Output {
        tokio::time::timeout(
            Duration::from_secs(120),
            self.command()
                .args(args)
                .stdin(std::process::Stdio::null())
                .output(),
        )
        .await
        .expect("the command finishes")
        .unwrap()
    }

    async fn json(&self, args: &[&str]) -> Value {
        let output = self.run(args).await;
        assert!(
            output.status.success(),
            "{args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        serde_json::from_slice(&output.stdout).unwrap()
    }

    /// The run's failure text, squashed so a wrapped report still matches.
    async fn refusal(&self, args: &[&str]) -> String {
        let output = self.run(args).await;
        assert!(!output.status.success(), "{args:?} succeeded");
        String::from_utf8_lossy(&output.stderr)
            .chars()
            .filter(|c| !c.is_whitespace() && *c != '│')
            .collect()
    }

    /// Whether this installation has deployment `id`, in any state.
    async fn has_deployment(&self, id: &str) -> bool {
        self.json(&["svc", "list", "--disabled"])
            .await
            .to_string()
            .contains(id)
    }
}

/// A client of `runtime`'s administrator, signed in through the CLI's device
/// flow with `capabilities`.
async fn administrator(
    runtime: &mut TrellisTestRuntime,
    capabilities: &[&str],
) -> trellis_rs::generated::Client {
    let server = discover_native_oauth(runtime.trellis_url(), &runtime.trust_roots())
        .await
        .unwrap();
    let native = NativeOAuthClient::open(
        runtime
            .workdir()
            .join(format!("admin-{}", ulid::Ulid::generate())),
        NativeCredentialScope {
            issuer: server.issuer.clone(),
            instance_id: server.trust.instance_id.clone(),
            account: server.trust.account.clone(),
            client_id: "trellis.cli".into(),
            credential_handle: ulid::Ulid::generate(),
        },
        server.trust.clone(),
    )
    .await
    .unwrap();
    let device = native
        .start_device(&json!([{
            "type": "trellis_capabilities",
            "required": capabilities,
            "optional": []
        }]))
        .await
        .unwrap();
    runtime
        .approve_device_login("trellis.cli", device.user_code())
        .await
        .unwrap();
    trellis_rs::generated::Client::connect_user(UserConnectOptions::new(
        server.nats_servers,
        5_000,
        device.complete().await.unwrap(),
    ))
    .await
    .unwrap()
}

fn path(path: &Path) -> &str {
    path.to_str().unwrap()
}

fn payload(value: &str) -> Payload {
    Payload {
        value: value.into(),
        extra: Default::default(),
    }
}

/// Options that connect a process holding `seed` to `runtime`, found from
/// its URL alone, as a process pointed at a new installation finds it.
async fn options<'a>(runtime: &TrellisTestRuntime, seed: &'a str) -> ServiceConnectOptions<'a> {
    let server = discover_native_oauth(runtime.trellis_url(), &runtime.trust_roots())
        .await
        .unwrap();
    ServiceConnectOptions::new(server.nats_servers, server.trust, seed)
}

/// JetStream of `runtime`'s broker, as the Trellis account's administrator.
async fn jetstream(runtime: &TrellisTestRuntime) -> async_nats::jetstream::Context {
    let nats = async_nats::ConnectOptions::with_credentials(
        &runtime.nats_creds(TestNatsUser::Trellis).await.unwrap(),
    )
    .unwrap()
    .add_root_certificates(runtime.trust_roots()[0].clone())
    .connect(runtime.nats_url())
    .await
    .unwrap();
    async_nats::jetstream::new(nats)
}

/// The bundle format of `design/auth/service-export.md`, written from the
/// design rather than taken from the CLI, so a test can open a bundle the CLI
/// wrote and seal content the CLI never would.
mod bundle {
    use base64::engine::general_purpose::URL_SAFE_NO_PAD;
    use base64::Engine as _;
    use ring::{aead, hmac};
    use serde_json::{json, Value};
    use sha2::{Digest as _, Sha256};

    const CHUNK: usize = 64 * 1024;
    const TAG: usize = 16;

    fn keys(
        passphrase: &str,
        salt: &[u8],
        (memory, passes, lanes): (u32, u32, u32),
        nonce: &[u8],
    ) -> (hmac::Key, aead::LessSafeKey) {
        let mut root = [0; 32];
        argon2::Argon2::new(
            argon2::Algorithm::Argon2id,
            argon2::Version::V0x13,
            argon2::Params::new(memory, passes, lanes, Some(32)).unwrap(),
        )
        .hash_password_into(passphrase.as_bytes(), salt, &mut root)
        .unwrap();
        let root = hmac::Key::new(hmac::HMAC_SHA256, &root);
        let header = hmac::sign(&root, b"trellis-service-bundle header");
        let mut label = b"trellis-service-bundle payload".to_vec();
        label.extend_from_slice(nonce);
        let payload = hmac::sign(&root, &label);
        (
            hmac::Key::new(hmac::HMAC_SHA256, header.as_ref()),
            aead::LessSafeKey::new(
                aead::UnboundKey::new(&aead::CHACHA20_POLY1305, payload.as_ref()).unwrap(),
            ),
        )
    }

    fn nonce(counter: u64, last: bool) -> aead::Nonce {
        let mut nonce = [0; 12];
        nonce[3..11].copy_from_slice(&counter.to_be_bytes());
        nonce[11] = u8::from(last);
        aead::Nonce::assume_unique_for_key(nonce)
    }

    /// The content of a bundle file.
    pub fn open(file: &[u8], passphrase: &str) -> Vec<u8> {
        let text = |line: &[u8]| String::from_utf8(line.to_vec()).unwrap();
        let mut lines = file.splitn(5, |byte| *byte == b'\n');
        assert_eq!(text(lines.next().unwrap()), "trellis-service-bundle v1");
        let costs = text(lines.next().unwrap());
        let nonce_text = text(lines.next().unwrap());
        let mac = text(lines.next().unwrap());
        let sealed = lines.next().unwrap();
        let field = |name: &str| {
            costs
                .split(' ')
                .find_map(|part| part.strip_prefix(&format!("{name}=")))
                .unwrap()
                .to_owned()
        };
        let salt = URL_SAFE_NO_PAD.decode(field("salt")).unwrap();
        let random = URL_SAFE_NO_PAD
            .decode(nonce_text.strip_prefix("nonce=").unwrap())
            .unwrap();
        let costs_used = (
            field("m").parse().unwrap(),
            field("t").parse().unwrap(),
            field("p").parse().unwrap(),
        );
        let (header, payload) = keys(passphrase, &salt, costs_used, &random);
        hmac::verify(
            &header,
            format!("trellis-service-bundle v1\n{costs}\n{nonce_text}\n").as_bytes(),
            &URL_SAFE_NO_PAD
                .decode(mac.strip_prefix("mac=").unwrap())
                .unwrap(),
        )
        .unwrap();
        let chunks: Vec<&[u8]> = sealed.chunks(CHUNK + TAG).collect();
        let mut content = Vec::new();
        for (index, chunk) in chunks.iter().enumerate() {
            let mut chunk = chunk.to_vec();
            let plain = payload
                .open_in_place(
                    nonce(index as u64, index + 1 == chunks.len()),
                    aead::Aad::empty(),
                    &mut chunk,
                )
                .unwrap();
            content.extend_from_slice(plain);
        }
        content
    }

    /// A bundle file of `content`, sealed with `passphrase` at a low cost.
    pub fn seal(content: &[u8], passphrase: &str) -> Vec<u8> {
        let (salt, random): ([u8; 16], [u8; 16]) = (rand::random(), rand::random());
        let (header, payload) = keys(passphrase, &salt, (8_192, 1, 1), &random);
        let text = format!(
            "trellis-service-bundle v1\nargon2id m=8192 t=1 p=1 salt={}\nnonce={}\n",
            URL_SAFE_NO_PAD.encode(salt),
            URL_SAFE_NO_PAD.encode(random)
        );
        let mac = hmac::sign(&header, text.as_bytes());
        let mut file = format!("{text}mac={}\n", URL_SAFE_NO_PAD.encode(mac.as_ref())).into_bytes();
        let chunks: Vec<&[u8]> = if content.is_empty() {
            vec![&[]]
        } else {
            content.chunks(CHUNK).collect()
        };
        for (index, chunk) in chunks.iter().enumerate() {
            let mut chunk = chunk.to_vec();
            payload
                .seal_in_place_append_tag(
                    nonce(index as u64, index + 1 == chunks.len()),
                    aead::Aad::empty(),
                    &mut chunk,
                )
                .unwrap();
            file.extend_from_slice(&chunk);
        }
        file
    }

    /// The content's named entries, in order, the manifest last.
    pub fn entries(content: &[u8]) -> Vec<(String, Vec<u8>)> {
        assert_eq!(&content[..16], b"TRELLIS-SERVICE\n");
        let mut rest = &content[20..];
        let take = |rest: &mut &[u8], count: usize| {
            let (part, after) = rest.split_at(count);
            *rest = after;
            part.to_vec()
        };
        let mut entries = Vec::new();
        while !rest.is_empty() {
            let length = u16::from_be_bytes(take(&mut rest, 2).try_into().unwrap());
            let name = String::from_utf8(take(&mut rest, usize::from(length))).unwrap();
            let mut bytes = Vec::new();
            loop {
                let length = u32::from_be_bytes(take(&mut rest, 4).try_into().unwrap()) as usize;
                if length == 0 {
                    break;
                }
                bytes.extend_from_slice(&take(&mut rest, length));
            }
            entries.push((name, bytes));
        }
        entries
    }

    /// Content of `entries`, with a manifest that lists them as they now are.
    pub fn content(mut entries: Vec<(String, Vec<u8>)>) -> Vec<u8> {
        let at = entries
            .iter()
            .position(|(name, _)| name == "manifest.json")
            .unwrap();
        let (_, manifest) = entries.remove(at);
        let mut manifest: Value = serde_json::from_slice(&manifest).unwrap();
        manifest["entries"] = entries
            .iter()
            .map(|(name, bytes)| {
                let sha256: String = Sha256::digest(bytes)
                    .iter()
                    .map(|byte| format!("{byte:02x}"))
                    .collect();
                json!({ "name": name, "size": bytes.len(), "sha256": sha256 })
            })
            .collect();
        entries.push((
            "manifest.json".into(),
            serde_json::to_vec(&manifest).unwrap(),
        ));
        let mut content = b"TRELLIS-SERVICE\n".to_vec();
        content.extend_from_slice(&1u32.to_be_bytes());
        for (name, bytes) in entries {
            content.extend_from_slice(&u16::try_from(name.len()).unwrap().to_be_bytes());
            content.extend_from_slice(name.as_bytes());
            for chunk in bytes.chunks(CHUNK) {
                content.extend_from_slice(&u32::try_from(chunk.len()).unwrap().to_be_bytes());
                content.extend_from_slice(chunk);
            }
            content.extend_from_slice(&0u32.to_be_bytes());
        }
        content
    }

    /// The JSON document `name` among `entries`.
    pub fn document(entries: &[(String, Vec<u8>)], name: &str) -> Value {
        let (_, bytes) = entries.iter().find(|(entry, _)| entry == name).unwrap();
        serde_json::from_slice(bytes).unwrap()
    }

    /// Replace the JSON document `name` among `entries`.
    pub fn set_document(entries: &mut [(String, Vec<u8>)], name: &str, value: &Value) {
        let (_, bytes) = entries.iter_mut().find(|(entry, _)| entry == name).unwrap();
        *bytes = serde_json::to_vec(value).unwrap();
    }

    /// Encodes one `[u32 BE header_len][JSON header][raw payload]` logical record.
    pub fn record(header: &Value, payload: &[u8]) -> Vec<u8> {
        let encoded = serde_json::to_vec(header).unwrap();
        let mut out = (encoded.len() as u32).to_be_bytes().to_vec();
        out.extend_from_slice(&encoded);
        out.extend_from_slice(payload);
        out
    }
}

fn resource_bucket(resource: &Value) -> String {
    format!(
        "TRELLIS_RESOURCE_{}_{}",
        resource["resourceId"].as_str().unwrap(),
        resource["allocationId"].as_str().unwrap(),
    )
}

fn kv_stream_name(resource: &Value) -> String {
    format!("KV_{}", resource_bucket(resource))
}

fn store_stream_name(resource: &Value) -> String {
    format!("OBJ_{}", resource_bucket(resource))
}

/// Seal `entries` as a bundle file at `out`.
fn write_bundle(entries: Vec<(String, Vec<u8>)>, passphrase: &Path, out: &Path) {
    let passphrase = std::fs::read_to_string(passphrase).unwrap();
    let file = bundle::seal(&bundle::content(entries), passphrase.trim_end());
    std::fs::write(out, &file).unwrap();
}

/// The entries of the bundle file at `file`.
fn read_bundle(file: &Path, passphrase: &Path) -> Vec<(String, Vec<u8>)> {
    let passphrase = std::fs::read_to_string(passphrase).unwrap();
    bundle::entries(&bundle::open(
        &std::fs::read(file).unwrap(),
        passphrase.trim_end(),
    ))
}

/// Export `id` with the production CLI into `out`.
async fn export(cli: &Cli, id: &str, out: &Path, passphrase: &Path) {
    cli.json(&[
        "svc",
        id,
        "export",
        "--out",
        path(out),
        "--passphrase-file",
        path(passphrase),
    ])
    .await;
}

/// Import `file` with the production CLI.
async fn import(cli: &Cli, file: &Path, passphrase: &Path) -> std::process::Output {
    cli.run(&[
        "svc",
        "import",
        path(file),
        "--passphrase-file",
        path(passphrase),
    ])
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_exported_service_runs_in_another_installation_with_everything_trellis_kept() {
    let mut old = TrellisTestRuntime::builder().start().await.unwrap();
    let mut new = TrellisTestRuntime::builder().start().await.unwrap();
    // One shell, as the move guide has it: each installation is a profile of
    // the same CLI configuration, and every command names its profile.
    let shell = old.workdir().join("shell");
    let old_cli = Cli::login_as(&mut old, shell.clone(), Some("old")).await;
    let new_cli = Cli::login_as(&mut new, shell, Some("new")).await;
    for (cli, runtime) in [(&old_cli, &old), (&new_cli, &new)] {
        let server = cli.json(&["whoami"]).await["server"].clone();
        assert_eq!(
            server.as_str().unwrap().trim_end_matches('/'),
            runtime.trellis_url().trim_end_matches('/')
        );
    }

    // In the old installation: a service with settings and a secret, a
    // record written twice, a deleted record (tombstone), an overwritten record
    // trimmed to history=4, stored files (multi-chunk, empty, and UTF-8 key),
    // a job no worker has taken yet, an enrollment secret, and access people
    // hold to its API.
    let identity = old.register_service::<Participant>("moving").await.unwrap();
    let deployment = identity.deployment_id().to_owned();
    old.set_config(
        &identity,
        json!({ "label": "moved label" }),
        json!({ "apiKey": "hook-key-0123456789" }),
    )
    .await
    .unwrap();
    let mut service = Participant::connect(identity.connect_options())
        .await
        .unwrap();
    let provider = Provider::new(&mut service);
    let records = provider.client().records().await.unwrap();
    for value in ["first", "second"] {
        records
            .put(
                "order.1",
                &ResourceValue {
                    value: value.into(),
                    extra: Default::default(),
                },
            )
            .await
            .unwrap();
    }
    let record = records.get_entry("order.1").await.unwrap().unwrap();
    records
        .put(
            "order.deleted",
            &ResourceValue {
                value: "gone".into(),
                extra: Default::default(),
            },
        )
        .await
        .unwrap();
    records.delete("order.deleted", None).await.unwrap();
    for n in 0..6 {
        records
            .put(
                "order.trimmed",
                &ResourceValue {
                    value: format!("v{n}"),
                    extra: Default::default(),
                },
            )
            .await
            .unwrap();
    }
    let object: Vec<u8> = (0..200_000u32).map(|index| (index % 253) as u8).collect();
    let empty: Vec<u8> = Vec::new();
    let utf8_object: Vec<u8> = (0..1024u32)
        .map(|index| (index.wrapping_mul(31) % 251) as u8)
        .collect();
    let files = provider.client().files().await.unwrap();
    files.write("doc/1", object.clone()).await.unwrap();
    files.write("empty/file", empty.clone()).await.unwrap();
    files
        .write("docs/café.bin", utf8_object.clone())
        .await
        .unwrap();
    let job = provider
        .jobs_client()
        .create_work(payload("waiting work"))
        .await
        .unwrap();
    let job_id = job.identity().id.clone();
    drop((records, files, job));
    drop(service);
    let issued = old_cli
        .json(&["svc", &deployment, "enrollment", "issue", "--title", "pods"])
        .await;
    let enrollment = issued["text"].as_str().unwrap().to_owned();
    // People reach its API through a role with two members, a direct grant,
    // and a second role.
    let capability =
        runtime_trellis::apis::runtime_trellis_moving_v1::rpc::Ping::CALLER_CAPABILITIES[0];
    let role_id = |created: Value| created["role"]["roleId"].as_str().unwrap().to_owned();
    let pingers = role_id(
        old_cli
            .json(&[
                "roles",
                "create",
                "--title",
                "Moving pingers",
                "--description",
                "Reach the moving service",
                "--capability",
                capability,
            ])
            .await,
    );
    let auditors = role_id(
        old_cli
            .json(&[
                "roles",
                "create",
                "--title",
                "Moving auditors",
                "--capability",
                capability,
            ])
            .await,
    );
    let kept = old.create_user("Kept ID").await.unwrap();
    let named = old.create_user("Same username").await.unwrap();
    let stranger = old.create_user("Stranger").await.unwrap();
    let renamed = old.create_user("Renamed").await.unwrap();
    for (role, user) in [
        (&pingers, &kept),
        (&pingers, &stranger),
        (&pingers, &renamed),
        (&auditors, &kept),
    ] {
        old_cli
            .json(&["roles", "assign", role, "--user", user.principal_id()])
            .await;
    }
    old.grant_user_capabilities(&named, &[capability])
        .await
        .unwrap();
    let old_url = old.webhook_urls(&identity).await.unwrap()["token"].clone();
    let before = (
        old_cli.json(&["svc", &deployment, "show"]).await,
        old_cli.json(&["svc", &deployment, "config"]).await,
        old_cli.json(&["svc", &deployment, "instances"]).await,
    );

    // The export writes an encrypted bundle and prints its SHA-256.
    let work = old.workdir().join("move");
    std::fs::create_dir_all(&work).unwrap();
    let passphrase = work.join("passphrase");
    std::fs::write(&passphrase, "a long enough passphrase\n").unwrap();
    let bundle = work.join("moving.trellis-service");
    export(&old_cli, "moving", &bundle, &passphrase).await;
    let bytes = std::fs::read(&bundle).unwrap();
    assert!(
        !bytes
            .windows(b"hook-key-0123456789".len())
            .any(|window| window == b"hook-key-0123456789"),
        "the secret is not in the file in the clear"
    );
    let exported_entries = read_bundle(&bundle, &passphrase);
    let exported_resources = bundle::document(&exported_entries, "resources.json");
    let resources_list = exported_resources.as_array().unwrap();
    for resource in resources_list {
        let obj = resource.as_object().unwrap();
        assert!(!obj.contains_key("stream"), "{resource}");
        assert!(!obj.contains_key("state"), "{resource}");
        let id = obj["resourceId"].as_str().unwrap();
        match obj["kind"].as_str().unwrap() {
            "kv" => {
                assert_eq!(obj["encoding"], "logical-kv-v1");
                assert_eq!(obj["entry"], format!("resources/{id}.kv"));
                assert_eq!(obj["config"]["history"], 4);
                assert_eq!(obj["config"]["ttlMs"], 0);
            }
            "store" => {
                assert_eq!(obj["encoding"], "logical-store-v1");
                assert_eq!(obj["entry"], format!("resources/{id}.store"));
                assert_eq!(obj["config"]["ttlMs"], 0);
            }
            "job" => {
                assert_eq!(obj["encoding"], "logical-jobs-v1");
                assert_eq!(obj["entry"], "jobs.jsonl");
            }
            other => panic!("unexpected exported resource kind {other}"),
        }
    }
    let (_, exported_jobs) = exported_entries
        .iter()
        .find(|(name, _)| name == "jobs.jsonl")
        .unwrap();
    let job_lines: Vec<Value> = exported_jobs
        .split(|byte| *byte == b'\n')
        .filter(|line| !line.is_empty())
        .map(|line| serde_json::from_slice(line).unwrap())
        .collect();
    assert!(!job_lines.is_empty());
    for line in &job_lines {
        let obj = line.as_object().unwrap();
        assert!(!obj.contains_key("subject"), "{line}");
        assert_eq!(obj["queue"], "work");
        assert_eq!(obj["jobId"], job_id);
        assert!(obj["event"].is_string());
        assert!(obj["payload"].is_object());
    }

    // The old installation is unchanged: the same deployment, settings and
    // instances, and its process still connects and reads its record.
    let after = (
        old_cli.json(&["svc", &deployment, "show"]).await,
        old_cli.json(&["svc", &deployment, "config"]).await,
        old_cli.json(&["svc", &deployment, "instances"]).await,
    );
    assert_eq!(after, before);
    let mut service = Participant::connect(identity.connect_options())
        .await
        .unwrap();
    let still = Provider::new(&mut service)
        .client()
        .records()
        .await
        .unwrap()
        .get_entry("order.1")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(still.revision, record.revision);
    drop(service);

    // A wrong passphrase, and a copy changed after the export, are refused
    // before the new installation changes.
    let wrong = work.join("wrong");
    std::fs::write(&wrong, "not the passphrase at all\n").unwrap();
    let refused = new_cli
        .refusal(&[
            "svc",
            "import",
            path(&bundle),
            "--passphrase-file",
            path(&wrong),
        ])
        .await;
    assert!(refused.contains("passphraseiswrong"), "{refused}");
    let mut changed = bytes.clone();
    let last = changed.len() - 1;
    changed[last] ^= 1;
    let tampered = work.join("tampered.trellis-service");
    std::fs::write(&tampered, &changed).unwrap();
    let refused = new_cli
        .refusal(&[
            "svc",
            "import",
            path(&tampered),
            "--passphrase-file",
            path(&passphrase),
        ])
        .await;
    assert!(
        refused.contains("thebundleisdamaged:achunkdoesnotdecrypt"),
        "{refused}"
    );
    // The new installation has an account for one member under the same
    // user ID and username, someone else's account with the grant holder's
    // username, an account under another member's ID with another username,
    // none for the last member, and a role of its own under the auditors'
    // role ID.
    let kept_here = new
        .create_user_as("Kept ID", kept.username(), Some(kept.principal_id()))
        .await
        .unwrap();
    let named_here = new
        .create_user_as("Same username", named.username(), None)
        .await
        .unwrap();
    let renamed_here = new
        .create_user_as(
            "Renamed",
            &format!(
                "renamed-{}",
                ulid::Ulid::generate().to_string().to_lowercase()
            ),
            Some(renamed.principal_id()),
        )
        .await
        .unwrap();
    assert_eq!(kept_here.principal_id(), kept.principal_id());
    assert_ne!(named_here.principal_id(), named.principal_id());
    trellis_runtime_apis::apis::trellis_auth_v1::Client::from_generated(
        administrator(&mut new, &["trellis.auth.v1:roles.manage"]).await,
    )
    .roles_put(
        &serde_json::from_value(json!({
            "roleId": auditors,
            "expectedRevision": "0",
            "idempotencyKey": trellis_protocol::model::IdKind::IdempotencyKey.generate(),
            "title": "Auditors here",
            "description": "",
            "capabilityIds": ["trellis.auth.v1:users.read"],
            "assignToNewUsers": false,
        }))
        .unwrap(),
    )
    .await
    .unwrap();

    // A check reports what the import would do and leaves nothing behind.
    let checked = new_cli
        .json(&[
            "svc",
            "import",
            path(&bundle),
            "--passphrase-file",
            path(&passphrase),
            "--check",
        ])
        .await;
    assert_eq!(checked["import"]["applied"], false);
    assert_eq!(
        checked["import"]["report"]["deploymentId"],
        deployment.as_str()
    );
    assert!(new_cli
        .refusal(&["svc", &deployment, "show"])
        .await
        .contains("notfound"));

    // The import keeps the deployment ID and recreates the access to the
    // service's API for the people it finds by user ID. A member with no
    // account here, an account with only the same username, which is someone
    // else, and a role this installation has in another form, are reported
    // and left alone.
    let imported = new_cli
        .json(&[
            "svc",
            "import",
            path(&bundle),
            "--passphrase-file",
            path(&passphrase),
        ])
        .await;
    let report = &imported["import"]["report"];
    assert_eq!(imported["import"]["applied"], true);
    assert_eq!(report["deploymentId"], deployment.as_str());
    assert_eq!(
        report["roles"],
        json!([
            { "roleId": pingers, "name": "Moving pingers", "capabilities": [capability], "members": "3" },
            { "roleId": auditors, "name": "Moving auditors", "capabilities": [capability], "members": "1" },
        ])
    );
    assert_eq!(
        report["grants"],
        json!([{ "capability": capability, "users": "1" }])
    );
    let items = |list: &str| {
        report["access"][list]
            .as_array()
            .unwrap()
            .iter()
            .map(|item| {
                let mut item = item.clone();
                item.as_object_mut().unwrap().remove("reason");
                item
            })
            .collect::<Vec<_>>()
    };
    assert_eq!(
        items("recreated"),
        vec![
            json!({ "kind": "role", "roleId": pingers, "role": "Moving pingers" }),
            json!({
                "kind": "assignment", "roleId": pingers, "role": "Moving pingers",
                "userId": kept.principal_id(), "matchedUserId": kept.principal_id(),
                "matchedBy": "id",
            }),
        ]
    );
    let refusal = report["access"]["skipped"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["kind"] == "grant")
        .unwrap()["reason"]
        .clone();
    assert!(
        refusal
            .as_str()
            .unwrap()
            .contains(&format!("belongs to user {}", named_here.principal_id())),
        "{refusal}"
    );
    let mut skipped = items("skipped");
    skipped.sort_by_key(Value::to_string);
    let mut expected = vec![
        json!({ "kind": "grant", "capability": capability, "userId": named.principal_id() }),
        json!({ "kind": "assignment", "roleId": pingers, "role": "Moving pingers", "userId": stranger.principal_id() }),
        json!({ "kind": "assignment", "roleId": pingers, "role": "Moving pingers", "userId": renamed.principal_id() }),
        json!({ "kind": "role", "roleId": auditors, "role": "Moving auditors" }),
        json!({ "kind": "assignment", "roleId": auditors, "role": "Moving auditors", "userId": kept.principal_id() }),
    ];
    expected.sort_by_key(Value::to_string);
    assert_eq!(skipped, expected);
    assert!(!new_cli
        .json(&["users", "list"])
        .await
        .to_string()
        .contains(stranger.principal_id()));
    // The account with the same username is someone else's, and gains
    // nothing.
    let namesake = new_cli
        .json(&["users", "show", named_here.principal_id()])
        .await;
    assert!(!namesake.to_string().contains(capability), "{namesake}");
    assert_eq!(
        new_cli.json(&["roles", "show", &auditors]).await["role"]["title"],
        "Auditors here"
    );
    let new_url = new.webhook_urls(&identity).await.unwrap()["token"].clone();
    let url_path = |url: &str| url::Url::parse(url).unwrap().path().to_owned();
    assert_eq!(url_path(&new_url), url_path(&old_url));
    assert!(new_url.starts_with(new.trellis_url()), "{new_url}");
    assert_eq!(report["webhooks"][0]["url"], new_url.as_str());

    // The same bundle again is refused once its import finished, naming the
    // deployment that exists.
    let refused = new_cli
        .refusal(&[
            "svc",
            "import",
            path(&bundle),
            "--passphrase-file",
            path(&passphrase),
        ])
        .await;
    assert!(
        refused.contains(&format!("deployment{deployment}(moving)alreadyexists")),
        "{refused}"
    );

    // The old process, pointed at the new installation with the same seed,
    // finds its settings and secret, its record at the same revision, its
    // file, and its waiting job, which runs now.
    // A service missing a required setting waits to connect, so a deadline
    // turns that into a failure.
    let mut service = tokio::time::timeout(
        Duration::from_secs(60),
        Participant::connect(options(&new, identity.seed()).await),
    )
    .await
    .expect("the moved process connects with its settings in place")
    .unwrap();
    let mut provider = Provider::new(&mut service);
    let settings = provider.config().current().unwrap();
    assert_eq!(settings.label, "moved label");
    assert_eq!(settings.api_key, "hook-key-0123456789");
    let records = provider.client().records().await.unwrap();
    let moved = records.get_entry("order.1").await.unwrap().unwrap();
    assert_eq!(moved.value.unwrap().value, "second");
    let order_history: Vec<String> = records
        .history("order.1")
        .await
        .unwrap()
        .into_iter()
        .map(|entry| entry.value.unwrap().value)
        .collect();
    assert_eq!(order_history, ["first", "second"]);
    let deleted = records.get_entry("order.deleted").await.unwrap().unwrap();
    assert!(deleted.value.is_none());
    assert_eq!(
        deleted.operation,
        trellis_rs::service::KvResourceOperation::Delete
    );
    let trimmed = records.history("order.trimmed").await.unwrap();
    let trimmed_values: Vec<String> = trimmed
        .iter()
        .map(|entry| entry.value.as_ref().unwrap().value.clone())
        .collect();
    assert_eq!(trimmed_values, ["v2", "v3", "v4", "v5"]);
    assert!(matches!(
        records
            .replace(
                "order.trimmed",
                &trimmed[0].revision,
                &ResourceValue {
                    value: "stale".into(),
                    extra: Default::default(),
                },
            )
            .await,
        Err(trellis_rs::service::KvResourceWriteError::Conflict { .. })
    ));
    let replaced = records
        .replace(
            "order.trimmed",
            &trimmed.last().unwrap().revision,
            &ResourceValue {
                value: "v6".into(),
                extra: Default::default(),
            },
        )
        .await
        .unwrap();
    assert_eq!(replaced.value.unwrap().value, "v6");
    let files = provider.client().files().await.unwrap();
    let stored = files.read("doc/1").await.unwrap().expect("the stored file");
    assert!(
        stored.as_ref() == object.as_slice(),
        "the stored file changed"
    );
    assert_eq!(
        files.read("empty/file").await.unwrap().unwrap().as_ref(),
        empty.as_slice()
    );
    assert_eq!(
        files.read("docs/café.bin").await.unwrap().unwrap().as_ref(),
        utf8_object.as_slice()
    );
    let (ran, mut runs) = tokio::sync::mpsc::unbounded_channel();
    provider
        .register_work(move |job| {
            let ran = ran.clone();
            async move {
                let _ = ran.send((job.id().to_owned(), job.payload().value.clone()));
                Ok::<_, JobProcessError<String>>(job.payload().clone())
            }
        })
        .await
        .unwrap();
    provider
        .runtime_trellis_moving_v1()
        .register_ping(|_, input| async move { Ok(input) });
    let mut deliveries = provider.token().unwrap().subscribe().await.unwrap();
    let lifecycle = service.lifecycle();
    let running = tokio::spawn(service.run());
    assert!(lifecycle.ready().await, "the moved service serves");

    // The person the import found calls the moved service's API through an
    // app that needs its capability, as the role gives it. The accounts that
    // were in the way, and someone given nothing, cannot sign in to that app.
    let app = new
        .register_native_application::<MovingCaller>("moving caller")
        .await
        .unwrap();
    let login = new
        .login_native_application_as(&app, &kept_here)
        .await
        .unwrap();
    let moving = runtime_trellis::apis::runtime_trellis_moving_v1::Client::from_generated(
        trellis_rs::generated::Client::connect_user(login.connect_options())
            .await
            .unwrap(),
    );
    assert_eq!(moving.ping(&payload("ping")).await.unwrap().value, "ping");
    let outsider = new.create_user("Outsider").await.unwrap();
    for user in [&named_here, &renamed_here, &outsider] {
        assert!(new.login_native_application_as(&app, user).await.is_err());
    }
    let (ran_id, ran_value) = tokio::time::timeout(Duration::from_secs(30), runs.recv())
        .await
        .expect("the waiting job runs in the new installation")
        .unwrap();
    assert_eq!(
        (ran_id.as_str(), ran_value.as_str()),
        (job_id.as_str(), "waiting work")
    );

    // A sender that uses the new URL reaches the service, verified with the
    // moved secret.
    let response = new
        .https_client_builder()
        .build()
        .unwrap()
        .post(&new_url)
        .header("x-hook-token", "hook-key-0123456789")
        .body("moved request")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::OK);
    let delivery = tokio::time::timeout(Duration::from_secs(30), deliveries.next())
        .await
        .expect("the request arrives")
        .unwrap()
        .unwrap();
    assert_eq!(delivery.body.0, b"moved request");

    // A new process enrolls with the moved enrollment secret.
    let server = discover_native_oauth(new.trellis_url(), &new.trust_roots())
        .await
        .unwrap();
    let enrolled = Participant::connect(
        ServiceConnectOptions::enrolling(server.nats_servers, server.trust, new.trellis_url())
            .with_enrollment_secret(&enrollment),
    )
    .await
    .unwrap();
    drop(enrolled);

    // Disabling the deployment just imported, as a cleanup run against the
    // wrong installation would, is refused without a confirmation, which a
    // script cannot give, and changes nothing.
    let state = |shown: Value| shown["deployment"]["state"].clone();
    assert!(!new_cli
        .run(&["svc", "moving", "disable"])
        .await
        .status
        .success());
    assert_eq!(
        state(new_cli.json(&["svc", "moving", "show"]).await),
        "enabled"
    );

    // The guide's cleanup names the old installation: it disables, then
    // removes, the deployment there, and the moved one keeps serving.
    old_cli.json(&["svc", "moving", "disable"]).await;
    assert_eq!(
        state(old_cli.json(&["svc", &deployment, "show"]).await),
        "disabled"
    );
    assert_eq!(
        state(new_cli.json(&["svc", "moving", "show"]).await),
        "enabled"
    );
    old_cli.json(&["svc", &deployment, "remove", "-f"]).await;
    assert_eq!(
        state(old_cli.json(&["svc", &deployment, "show"]).await),
        "removed"
    );
    assert_eq!(
        state(new_cli.json(&["svc", "moving", "show"]).await),
        "enabled"
    );
    let response = new
        .https_client_builder()
        .build()
        .unwrap()
        .post(&new_url)
        .header("x-hook-token", "hook-key-0123456789")
        .body("after the cleanup")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::OK);

    lifecycle.stop();
    running.await.unwrap().unwrap();
    new.shutdown().await.unwrap();
    old.shutdown().await.unwrap();
}

/// A bundle whose deployment has no instance that can run records the
/// deployment and leaves its data and waiting jobs in the bundle. Once an
/// instance is provisioned in the new installation, running the same bundle
/// again loads them, with nothing to replace: the waiting job runs on the
/// new instance.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_import_waiting_for_an_instance_finishes_once_one_is_provisioned() {
    let mut old = TrellisTestRuntime::builder().start().await.unwrap();
    let mut new = TrellisTestRuntime::builder().start().await.unwrap();
    let (old_cli, new_cli) = (Cli::login(&mut old).await, Cli::login(&mut new).await);
    let identity = old
        .register_service::<Participant>("waiting")
        .await
        .unwrap();
    let deployment = identity.deployment_id().to_owned();
    old.set_config(
        &identity,
        json!({ "label": "waiting label" }),
        json!({ "apiKey": "hook-key-0123456789" }),
    )
    .await
    .unwrap();
    let mut service = Participant::connect(identity.connect_options())
        .await
        .unwrap();
    let job = Provider::new(&mut service)
        .jobs_client()
        .create_work(payload("work for later"))
        .await
        .unwrap();
    let job_id = job.identity().id.clone();
    drop(job);
    drop(service);
    let work = old.workdir().join("move");
    std::fs::create_dir_all(&work).unwrap();
    let passphrase = work.join("passphrase");
    std::fs::write(&passphrase, "a long enough passphrase\n").unwrap();
    let exported = work.join("waiting.trellis-service");
    export(&old_cli, &deployment, &exported, &passphrase).await;
    // What an export writes once every instance has been retired: no
    // instance moves, the waiting job does.
    let mut entries = read_bundle(&exported, &passphrase);
    let mut instances = bundle::document(&entries, "instances.json");
    instances["instances"] = json!([]);
    bundle::set_document(&mut entries, "instances.json", &instances);
    let bundle_file = work.join("no-instance.trellis-service");
    write_bundle(entries, &passphrase, &bundle_file);

    let first = import(&new_cli, &bundle_file, &passphrase).await;
    assert!(
        first.status.success(),
        "{}",
        String::from_utf8_lossy(&first.stderr)
    );
    let provisioned = new_cli.json(&["svc", &deployment, "provision"]).await;
    let seed = provisioned["instanceSeed"].as_str().unwrap().to_owned();
    let again = import(&new_cli, &bundle_file, &passphrase).await;
    assert!(
        again.status.success(),
        "{}",
        String::from_utf8_lossy(&again.stderr)
    );
    let again: Value = serde_json::from_slice(&again.stdout).unwrap();
    assert_eq!(again["import"]["resumed"], true);

    let mut service = tokio::time::timeout(
        Duration::from_secs(60),
        Participant::connect(options(&new, &seed).await),
    )
    .await
    .expect("the provisioned instance connects")
    .unwrap();
    let mut provider = Provider::new(&mut service);
    let (ran, mut runs) = tokio::sync::mpsc::unbounded_channel();
    provider
        .register_work(move |job| {
            let ran = ran.clone();
            async move {
                let _ = ran.send(job.id().to_owned());
                Ok::<_, JobProcessError<String>>(job.payload().clone())
            }
        })
        .await
        .unwrap();
    provider
        .runtime_trellis_moving_v1()
        .register_ping(|_, input| async move { Ok(input) });
    let lifecycle = service.lifecycle();
    let running = tokio::spawn(service.run());
    assert!(lifecycle.ready().await, "the imported service serves");
    let ran_id = tokio::time::timeout(Duration::from_secs(30), runs.recv())
        .await
        .expect("the waiting job runs once the import finishes")
        .unwrap();
    assert_eq!(ran_id, job_id);
    lifecycle.stop();
    running.await.unwrap().unwrap();
    new.shutdown().await.unwrap();
    old.shutdown().await.unwrap();
}

/// The peak resident memory of `runtime`'s server while `work` runs, above
/// what it held when `work` began, read from Linux's own accounting.
async fn peak_growth<F: std::future::Future>(
    runtime: &TrellisTestRuntime,
    work: F,
) -> (u64, F::Output) {
    let config = runtime.workdir().to_owned();
    let pid = std::fs::read_dir("/proc")
        .unwrap()
        .filter_map(|entry| entry.ok()?.file_name().to_str()?.parse::<u32>().ok())
        .find(|pid| {
            let Ok(command) = std::fs::read(format!("/proc/{pid}/cmdline")) else {
                return false;
            };
            let args: Vec<&[u8]> = command.split(|byte| *byte == 0).collect();
            args.len() >= 3
                && args[0].ends_with(b"trellis-server")
                && args[1] == b"--config"
                && Path::new(std::str::from_utf8(args[2]).unwrap_or_default()).starts_with(&config)
        })
        .expect("the runtime's server");
    let kib = |field: &str| -> u64 {
        std::fs::read_to_string(format!("/proc/{pid}/status"))
            .unwrap()
            .lines()
            .find_map(|line| line.strip_prefix(field))
            .unwrap()
            .trim()
            .trim_end_matches(" kB")
            .parse()
            .unwrap()
    };
    // Writing 5 resets the peak to what the process holds now.
    std::fs::write(format!("/proc/{pid}/clear_refs"), "5").unwrap();
    let before = kib("VmRSS:");
    let output = work.await;
    (kib("VmHWM:").saturating_sub(before) * 1024, output)
}

/// A service whose queue retains far more finished history than an export
/// could hold exports with only its unfinished job, and the export's memory
/// does not grow with the history it reads past.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_export_holds_only_unfinished_jobs_whatever_history_it_reads() {
    const JOBS: usize = 96;
    const PAYLOAD: usize = 512 * 1024;
    let mut runtime = TrellisTestRuntime::builder().start().await.unwrap();
    let cli = Cli::login(&mut runtime).await;
    let identity = runtime
        .register_service::<Participant>("history")
        .await
        .unwrap();
    runtime
        .set_config(
            &identity,
            json!({ "label": "history" }),
            json!({ "apiKey": "hook-key-0123456789" }),
        )
        .await
        .unwrap();
    // Each finished job keeps its payload and its result in the queue.
    let mut service = Participant::connect(identity.connect_options())
        .await
        .unwrap();
    let mut provider = Provider::new(&mut service);
    provider
        .register_work(|job| async move { Ok::<_, JobProcessError<String>>(job.payload().clone()) })
        .await
        .unwrap();
    provider
        .runtime_trellis_moving_v1()
        .register_ping(|_, input| async move { Ok(input) });
    let jobs = provider.jobs_client();
    let lifecycle = service.lifecycle();
    let running = tokio::spawn(service.run());
    assert!(lifecycle.ready().await);
    let large = "x".repeat(PAYLOAD);
    let mut created = Vec::new();
    for _ in 0..JOBS {
        created.push(jobs.create_work(payload(&large)).await.unwrap());
    }
    for job in &created {
        tokio::time::timeout(Duration::from_secs(60), job.wait())
            .await
            .expect("the job finishes")
            .unwrap();
    }
    drop((created, jobs));
    lifecycle.stop();
    running.await.unwrap().unwrap();
    // One job no worker takes.
    let mut service = Participant::connect(identity.connect_options())
        .await
        .unwrap();
    let waiting = Provider::new(&mut service)
        .jobs_client()
        .create_work(payload("still waiting"))
        .await
        .unwrap();
    drop(waiting);
    drop(service);
    // Memory the allocator kept from running the jobs would hide the
    // export's own, so the export runs in a server that just started.
    runtime.restart().await.unwrap();

    let work = runtime.workdir().join("export");
    std::fs::create_dir_all(&work).unwrap();
    let passphrase = work.join("passphrase");
    std::fs::write(&passphrase, "a long enough passphrase\n").unwrap();
    let out = work.join("history.trellis-service");
    let (growth, exported) = peak_growth(
        &runtime,
        cli.json(&[
            "svc",
            identity.deployment_id(),
            "export",
            "--out",
            path(&out),
            "--passphrase-file",
            path(&passphrase),
        ]),
    )
    .await;
    let queue = exported["report"]["resources"]
        .as_array()
        .unwrap()
        .iter()
        .find(|resource| resource["kind"] == "job")
        .unwrap()
        .clone();
    assert_eq!(queue["messages"], "1", "{queue}");
    let history = 2 * JOBS * PAYLOAD;
    assert!(
        growth < (48 << 20) as u64,
        "the export grew the server by {growth} bytes reading {history} bytes of finished jobs"
    );
    let entries = read_bundle(&out, &passphrase);
    let (_, lines) = entries
        .iter()
        .find(|(name, _)| name == "jobs.jsonl")
        .unwrap();
    assert!(
        lines.len() < PAYLOAD,
        "only the unfinished job's messages: {}",
        lines.len()
    );
    runtime.shutdown().await.unwrap();
}

/// Two exports to the same file, the second already past its check that
/// the file is free, never replace each other: the first writes the file,
/// the second refuses and leaves it as the first wrote it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_exports_to_one_file_never_replace_each_other() {
    let mut runtime = TrellisTestRuntime::builder().start().await.unwrap();
    let cli = Cli::login(&mut runtime).await;
    let identity = runtime
        .register_service::<Participant>("twice")
        .await
        .unwrap();
    let work = runtime.workdir().join("export");
    std::fs::create_dir_all(&work).unwrap();
    let passphrase = work.join("passphrase");
    std::fs::write(&passphrase, "a long enough passphrase\n").unwrap();
    let out = work.join("twice.trellis-service");
    // The second export reads its passphrase from a FIFO, so it waits there,
    // after its check that the file is free, until this test writes it.
    let fifo = work.join("passphrase.fifo");
    let made = std::process::Command::new("mkfifo")
        .arg(&fifo)
        .status()
        .unwrap();
    assert!(made.success());
    let second = cli
        .command()
        .args([
            "svc",
            identity.deployment_id(),
            "export",
            "--out",
            path(&out),
            "--passphrase-file",
            path(&fifo),
        ])
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    // Opening the FIFO to write returns once the second export opened it.
    let writer = {
        let fifo = fifo.clone();
        tokio::time::timeout(
            Duration::from_secs(60),
            tokio::task::spawn_blocking(move || std::fs::OpenOptions::new().write(true).open(fifo)),
        )
        .await
        .expect("the second export asks for its passphrase")
        .unwrap()
        .unwrap()
    };
    export(&cli, identity.deployment_id(), &out, &passphrase).await;
    let written = std::fs::read(&out).unwrap();
    {
        use std::io::Write as _;
        let mut writer = writer;
        writer.write_all(b"another long passphrase\n").unwrap();
    }
    let second = tokio::time::timeout(Duration::from_secs(120), second.wait_with_output())
        .await
        .expect("the second export ends")
        .unwrap();
    assert!(
        !second.status.success(),
        "the second export replaced the first: {}",
        String::from_utf8_lossy(&second.stdout)
    );
    assert_eq!(std::fs::read(&out).unwrap(), written);
    let mut left: Vec<String> = std::fs::read_dir(&work)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    left.sort();
    assert_eq!(
        left,
        ["passphrase", "passphrase.fifo", "twice.trellis-service"],
        "no partial file stays behind"
    );
    runtime.shutdown().await.unwrap();
}

/// An import creates and loads only what belongs to the deployment it
/// creates. Bundles crafted to name another deployment's stream, a platform
/// stream, a stream that reads another deployment's, or a subject outside the
/// service's queues are refused with nothing changed, and an import that
/// failed partway is resumed without touching another deployment's stream.
/// What a newer Trellis adds to a bundle is left out and named, and a
/// container format this Trellis cannot frame is refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_import_touches_nothing_outside_its_own_deployment() {
    use runtime_trellis::participants::runtime_trellis_resource_provider as keeper;
    let mut old = TrellisTestRuntime::builder().start().await.unwrap();
    let mut new = TrellisTestRuntime::builder().start().await.unwrap();
    let (old_cli, new_cli) = (Cli::login(&mut old).await, Cli::login(&mut new).await);
    let work = old.workdir().join("move");
    std::fs::create_dir_all(&work).unwrap();
    let passphrase = work.join("passphrase");
    std::fs::write(&passphrase, "a long enough passphrase\n").unwrap();

    // Two services in the old installation: `keeper`, with a record, and
    // `moving`, with a record and a waiting job.
    let keeping = old
        .register_service::<keeper::Participant>("keeper")
        .await
        .unwrap();
    let mut service = keeper::Participant::connect(keeping.connect_options())
        .await
        .unwrap();
    keeper::Provider::new(&mut service)
        .client()
        .records()
        .await
        .unwrap()
        .put(
            "kept",
            &keeper::types::ResourceValue {
                value: "kept".into(),
                extra: Default::default(),
            },
        )
        .await
        .unwrap();
    drop(service);
    let moving = old.register_service::<Participant>("moving").await.unwrap();
    let moving_id = moving.deployment_id().to_owned();
    old.set_config(
        &moving,
        json!({ "label": "moved label" }),
        json!({ "apiKey": "hook-key-0123456789" }),
    )
    .await
    .unwrap();
    let mut service = Participant::connect(moving.connect_options())
        .await
        .unwrap();
    let provider = Provider::new(&mut service);
    provider
        .client()
        .records()
        .await
        .unwrap()
        .put(
            "order.1",
            &ResourceValue {
                value: "moved".into(),
                extra: Default::default(),
            },
        )
        .await
        .unwrap();
    let resume_object: Vec<u8> = (0..200_000u32)
        .map(|index| ((index.wrapping_mul(17)) % 251) as u8)
        .collect();
    provider
        .client()
        .files()
        .await
        .unwrap()
        .write("resume/1", resume_object.clone())
        .await
        .unwrap();
    drop(
        provider
            .jobs_client()
            .create_work(payload("waiting work"))
            .await
            .unwrap(),
    );
    drop(service);
    let keeper_file = work.join("keeper.trellis-service");
    export(&old_cli, keeping.deployment_id(), &keeper_file, &passphrase).await;
    let moving_file = work.join("moving.trellis-service");
    export(&old_cli, &moving_id, &moving_file, &passphrase).await;
    let kv_resource = |entries: &[(String, Vec<u8>)]| {
        bundle::document(entries, "resources.json")
            .as_array()
            .unwrap()
            .iter()
            .find(|resource| resource["kind"] == "kv")
            .unwrap()
            .clone()
    };
    let keeper_entries = read_bundle(&keeper_file, &passphrase);
    let keeper_kv = kv_resource(&keeper_entries);
    let kept_stream = kv_stream_name(&keeper_kv);
    let moving_entries = read_bundle(&moving_file, &passphrase);
    let moving_kv = kv_resource(&moving_entries);
    let moving_stream = kv_stream_name(&moving_kv);
    // `moving`'s bundle with its KV resource changed by `change`.
    let crafted = |name: &str, change: &dyn Fn(&mut Value)| {
        let mut entries = moving_entries.clone();
        let mut resources = bundle::document(&entries, "resources.json");
        let kv = resources
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|resource| resource["kind"] == "kv")
            .unwrap();
        change(kv);
        bundle::set_document(&mut entries, "resources.json", &resources);
        let file = work.join(name);
        write_bundle(entries, &passphrase, &file);
        file
    };
    let jetstream = jetstream(&new).await;
    let streams = || async {
        let mut names: Vec<String> = jetstream.stream_names().map(Result::unwrap).collect().await;
        names.sort();
        names
    };

    // Where the new installation's Auth keeps its records.
    let records = sqlx::PgPool::connect(new.postgres_url()).await.unwrap();
    // Claiming `keeper`'s resource and allocation ID fails both before `keeper`
    // exists and after `keeper` is imported, leaving `keeper`'s stream intact.
    let claims_keeper = {
        let mut entries = moving_entries.clone();
        let mut resources = bundle::document(&entries, "resources.json");
        let kv = resources
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|resource| resource["kind"] == "kv")
            .unwrap();
        let old_entry = kv["entry"].as_str().unwrap().to_owned();
        let new_entry = keeper_kv["entry"].as_str().unwrap().to_owned();
        kv["resourceId"] = keeper_kv["resourceId"].clone();
        kv["allocationId"] = keeper_kv["allocationId"].clone();
        kv["entry"] = json!(new_entry);
        let (name, _) = entries
            .iter_mut()
            .find(|(name, _)| *name == old_entry)
            .unwrap();
        *name = new_entry;
        bundle::set_document(&mut entries, "resources.json", &resources);
        let file = work.join("claims-keeper.trellis-service");
        write_bundle(entries, &passphrase, &file);
        file
    };
    let before = streams().await;
    assert!(!import(&new_cli, &claims_keeper, &passphrase)
        .await
        .status
        .success());
    assert!(!new_cli.has_deployment(&moving_id).await);
    assert_eq!(streams().await, before);

    // `keeper` moves in the bundle its export wrote. Then the crafted bundle
    // that claims its stream runs again, as a retry of an interrupted import
    // does: `keeper`'s stream and record are intact.
    let moved_keeper = import(&new_cli, &keeper_file, &passphrase).await;
    assert!(
        moved_keeper.status.success(),
        "{}",
        String::from_utf8_lossy(&moved_keeper.stderr)
    );
    let kept_messages = jetstream
        .get_stream(&kept_stream)
        .await
        .unwrap()
        .info()
        .await
        .unwrap()
        .state
        .messages;
    assert_eq!(kept_messages, 1);
    assert!(!import(&new_cli, &claims_keeper, &passphrase)
        .await
        .status
        .success());
    let still = jetstream
        .get_stream(&kept_stream)
        .await
        .expect("keeper's stream stays")
        .info()
        .await
        .unwrap()
        .state
        .messages;
    assert_eq!(still, kept_messages);

    // Bundles with legacy JetStream fields, bad encodings/bounds, corrupt
    // logical KV/store records, invalid job events, or traversal entries are
    // refused by both `--check` and `import` with nothing written.
    let crafted_job = |name: &str, change: &dyn Fn(&mut Value)| {
        let mut entries = moving_entries.clone();
        let (_, jobs) = entries
            .iter_mut()
            .find(|(entry, _)| entry == "jobs.jsonl")
            .unwrap();
        let mut message: Value =
            serde_json::from_slice(jobs.split(|byte| *byte == b'\n').next().unwrap()).unwrap();
        change(&mut message);
        *jobs = serde_json::to_vec(&message).unwrap();
        jobs.push(b'\n');
        let file = work.join(name);
        write_bundle(entries, &passphrase, &file);
        file
    };
    let legacy_stream = crafted("legacy-stream.trellis-service", &|kv| {
        kv["stream"] = json!("KV_trellis_state");
    });
    let sourced_from = kept_stream.clone();
    let legacy_sources = crafted("copies-keeper.trellis-service", &move |kv| {
        kv["config"]["sources"] = json!([{ "name": sourced_from }]);
    });
    let legacy_snapshot = {
        let mut entries = moving_entries.clone();
        let snapshot_name = format!(
            "resources/{}.snapshot",
            moving_kv["resourceId"].as_str().unwrap()
        );
        entries.insert(0, (snapshot_name, b"legacy snapshot".to_vec()));
        let file = work.join("legacy-snapshot.trellis-service");
        write_bundle(entries, &passphrase, &file);
        file
    };
    let bad_encoding = crafted("bad-encoding.trellis-service", &|kv| {
        kv["encoding"] = json!("jetstream-snapshot-v1");
    });
    let bad_history = crafted("bad-history.trellis-service", &|kv| {
        kv["config"]["history"] = json!(5);
    });
    let bad_store_digest = {
        let mut entries = moving_entries.clone();
        let (_, store_bytes) = entries
            .iter_mut()
            .find(|(name, _)| name.ends_with(".store"))
            .unwrap();
        *store_bytes.last_mut().unwrap() ^= 0xff;
        let file = work.join("bad-store-digest.trellis-service");
        write_bundle(entries, &passphrase, &file);
        file
    };
    let bad_kv_key = {
        let mut entries = moving_entries.clone();
        let mut resources = bundle::document(&entries, "resources.json");
        let kv = resources
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|resource| resource["kind"] == "kv")
            .unwrap();
        let kv_entry = kv["entry"].as_str().unwrap().to_owned();
        let record = bundle::record(
            &json!({
                "key": "order.*",
                "operation": "put",
                "createdAt": "2026-01-01T00:00:00Z",
                "size": 2
            }),
            b"{}",
        );
        kv["messages"] = json!(1);
        kv["bytes"] = json!(2);
        *entries
            .iter_mut()
            .find(|(name, _)| *name == kv_entry)
            .map(|(_, bytes)| bytes)
            .unwrap() = record;
        bundle::set_document(&mut entries, "resources.json", &resources);
        let file = work.join("bad-kv-key.trellis-service");
        write_bundle(entries, &passphrase, &file);
        file
    };
    let bad_kv_tombstone = {
        let mut entries = moving_entries.clone();
        let mut resources = bundle::document(&entries, "resources.json");
        let kv = resources
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|resource| resource["kind"] == "kv")
            .unwrap();
        let kv_entry = kv["entry"].as_str().unwrap().to_owned();
        let record = bundle::record(
            &json!({
                "key": "order.1",
                "operation": "delete",
                "createdAt": "2026-01-01T00:00:00Z",
                "size": 3
            }),
            b"abc",
        );
        kv["messages"] = json!(1);
        kv["bytes"] = json!(3);
        *entries
            .iter_mut()
            .find(|(name, _)| *name == kv_entry)
            .map(|(_, bytes)| bytes)
            .unwrap() = record;
        bundle::set_document(&mut entries, "resources.json", &resources);
        let file = work.join("bad-kv-tombstone.trellis-service");
        write_bundle(entries, &passphrase, &file);
        file
    };
    let unknown_queue = crafted_job("unknown-queue.trellis-service", &|job| {
        job["queue"] = json!("other");
    });
    let bad_job_id = crafted_job("bad-job-id.trellis-service", &|job| {
        job["jobId"] = json!("bad.job");
    });
    let delete_target = kept_stream.clone();
    let legacy_job_subject = crafted_job("legacy-job-subject.trellis-service", &move |job| {
        job["subject"] = json!(format!("$JS.API.STREAM.DELETE.{delete_target}"));
    });
    let forbidden_job_header = crafted_job("forbidden-job-header.trellis-service", &|job| {
        job["headers"] = json!([["Nats-Expected-Stream", "JOBS"]]);
    });
    let non_object_job_payload = crafted_job("non-object-job-payload.trellis-service", &|job| {
        job["payload"] = json!("not an object");
    });
    let unknown = {
        let mut entries = moving_entries.clone();
        entries.insert(0, ("resources/../escape".into(), b"elsewhere".to_vec()));
        let file = work.join("unknown-entry.trellis-service");
        write_bundle(entries, &passphrase, &file);
        file
    };
    // A container format no Trellis writes, which this one cannot frame.
    let later_format = {
        let mut content = bundle::content(moving_entries.clone());
        content[16..20].copy_from_slice(&2u32.to_be_bytes());
        let passphrase = std::fs::read_to_string(&passphrase).unwrap();
        let file = work.join("later-format.trellis-service");
        std::fs::write(&file, bundle::seal(&content, passphrase.trim_end())).unwrap();
        file
    };
    assert!(
        new_cli
            .refusal(&[
                "svc",
                "import",
                path(&later_format),
                "--passphrase-file",
                path(&passphrase),
            ])
            .await
            .contains("containerformat2,"),
        "the refusal names the format"
    );
    // A bundle a later release made, as that release records itself in the
    // manifest.
    let here = env!("CARGO_PKG_VERSION");
    let later = {
        let here = semver::Version::parse(here).unwrap();
        semver::Version::new(here.major, here.minor + 1, 0).to_string()
    };
    let newer = {
        let mut entries = moving_entries.clone();
        let mut manifest = bundle::document(&entries, "manifest.json");
        manifest["trellisVersion"] = json!(later);
        bundle::set_document(&mut entries, "manifest.json", &manifest);
        let file = work.join("newer.trellis-service");
        write_bundle(entries, &passphrase, &file);
        file
    };
    let refusal = new_cli
        .refusal(&[
            "svc",
            "import",
            path(&newer),
            "--passphrase-file",
            path(&passphrase),
        ])
        .await;
    assert!(
        refusal.contains(&format!(
            "madebyTrellis{later},andthisisTrellis{here};importitintoTrellis{later}orlater"
        )),
        "{refusal}"
    );
    // A bundle an earlier release candidate made: release candidates import
    // only their own.
    let earlier = "0.100.0-rc.55";
    let candidate = {
        let mut entries = moving_entries.clone();
        let mut manifest = bundle::document(&entries, "manifest.json");
        manifest["trellisVersion"] = json!(earlier);
        bundle::set_document(&mut entries, "manifest.json", &manifest);
        let file = work.join("candidate.trellis-service");
        write_bundle(entries, &passphrase, &file);
        file
    };
    let refusal = new_cli
        .refusal(&[
            "svc",
            "import",
            path(&candidate),
            "--passphrase-file",
            path(&passphrase),
        ])
        .await;
    assert!(
        refusal.contains(&format!(
            "madebyTrellis{earlier},areleasecandidatebeforethisTrellis{here};\
            releasecandidatesdon'timporteachother'sexports"
        )),
        "{refusal}"
    );
    // An entry and a document field this release does not write.
    let unknown_entry = {
        let mut entries = moving_entries.clone();
        entries.insert(0, ("dropped/notes.json".into(), b"{}".to_vec()));
        let file = work.join("unknown-entry.trellis-service");
        write_bundle(entries, &passphrase, &file);
        file
    };
    let unknown_field = {
        let mut entries = moving_entries.clone();
        let mut deployment = bundle::document(&entries, "deployment.json");
        deployment["droppedField"] = json!({ "removed": "since" });
        bundle::set_document(&mut entries, "deployment.json", &deployment);
        let file = work.join("unknown-field.trellis-service");
        write_bundle(entries, &passphrase, &file);
        file
    };
    for (file, names) in [
        (
            &unknown_entry,
            "anentry\"dropped/notes.json\"noTrelliswrites",
        ),
        (&unknown_field, "unknownfield`droppedField`"),
    ] {
        let refusal = new_cli
            .refusal(&[
                "svc",
                "import",
                path(file),
                "--passphrase-file",
                path(&passphrase),
                "--check",
            ])
            .await;
        assert!(refusal.contains(names), "{refusal}");
    }
    // A report that is not a JSON object, and one whose field has the
    // wrong type, which the import's answer could not carry.
    let report_as = |name: &str, report: Value| {
        let mut entries = moving_entries.clone();
        bundle::set_document(&mut entries, "report.json", &report);
        let file = work.join(name);
        write_bundle(entries, &passphrase, &file);
        file
    };
    let listed_report = report_as("listed-report.trellis-service", json!([]));
    let mut wrong = bundle::document(&moving_entries, "report.json");
    wrong["instances"] = json!("several");
    let wrong_report = report_as("wrong-report.trellis-service", wrong);
    for (file, names) in [
        (&listed_report, "report.jsonisnotaJSONobject"),
        (&wrong_report, "report.json:fieldinstances:"),
    ] {
        let refusal = new_cli
            .refusal(&[
                "svc",
                "import",
                path(file),
                "--passphrase-file",
                path(&passphrase),
                "--check",
            ])
            .await;
        assert!(refusal.contains(names), "{refusal}");
    }
    let before = streams().await;
    for file in [
        legacy_stream,
        legacy_sources,
        legacy_snapshot,
        bad_encoding,
        bad_history,
        bad_store_digest,
        bad_kv_key,
        bad_kv_tombstone,
        unknown_queue,
        bad_job_id,
        legacy_job_subject,
        forbidden_job_header,
        non_object_job_payload,
        unknown,
        later_format,
        newer,
        candidate,
        unknown_entry,
        unknown_field,
        listed_report,
        wrong_report,
    ] {
        let checked = new_cli
            .run(&[
                "svc",
                "import",
                path(&file),
                "--passphrase-file",
                path(&passphrase),
                "--check",
            ])
            .await;
        assert!(!checked.status.success(), "{} checks out", file.display());
        assert!(
            !import(&new_cli, &file, &passphrase).await.status.success(),
            "{} was imported",
            file.display()
        );
        assert!(!new_cli.has_deployment(&moving_id).await);
        let rows: i64 = sqlx::query_scalar(
            "SELECT (SELECT count(*) FROM trellis_platform.deployments WHERE deployment_id = $1) \
             + (SELECT count(*) FROM trellis_platform.resources WHERE owner_id = $1) \
             + (SELECT count(*) FROM trellis_platform.instances WHERE deployment_id = $1)",
        )
        .bind(&moving_id)
        .fetch_one(&records)
        .await
        .unwrap();
        assert_eq!(rows, 0, "{} left records", file.display());
        assert_eq!(streams().await, before);
    }

    // An import that stops after loading its data, before it ends, leaves
    // the deployment importing. A trigger refuses the end, as a stop just
    // before Auth committed it would.
    let store = bundle::document(&moving_entries, "resources.json")
        .as_array()
        .unwrap()
        .iter()
        .find(|resource| resource["kind"] == "store")
        .unwrap()
        .clone();
    let store_bucket = resource_bucket(&store);
    let store_stream = store_stream_name(&store);
    // The queue the waiting job is on, derived from the deployment and
    // allocation IDs, and how many waiting job event lines exist.
    let (queue, waiting) = {
        use base64::Engine as _;
        use sha2::Digest as _;
        let job_res = bundle::document(&moving_entries, "resources.json")
            .as_array()
            .unwrap()
            .iter()
            .find(|resource| resource["kind"] == "job")
            .unwrap()
            .clone();
        let jobs_digest = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(
            sha2::Sha256::digest(serde_json::to_vec(&("jobs", &moving_id)).unwrap()),
        );
        let queue = format!(
            "trellis.jobs.{jobs_digest}.{}_{}.>",
            job_res["name"].as_str().unwrap(),
            job_res["allocationId"].as_str().unwrap(),
        );
        let (_, jobs) = moving_entries
            .iter()
            .find(|(name, _)| name == "jobs.jsonl")
            .unwrap();
        let lines = jobs
            .split(|byte| *byte == b'\n')
            .filter(|line| !line.is_empty())
            .count();
        (queue, lines)
    };
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "CREATE OR REPLACE FUNCTION trellis_platform.stop_before_import_ends_fn() RETURNS TRIGGER AS $$ \
         BEGIN \
             IF OLD.deployment_id = '{moving_id}' AND NEW.importing = FALSE THEN \
                 RAISE EXCEPTION 'stopped'; \
             END IF; \
             RETURN NEW; \
         END; \
         $$ LANGUAGE plpgsql; \
         CREATE TRIGGER stop_before_import_ends \
             BEFORE UPDATE OF importing ON trellis_platform.deployments \
             FOR EACH ROW EXECUTE FUNCTION trellis_platform.stop_before_import_ends_fn();"
    )))
    .execute(&records)
    .await
    .unwrap();
    let created = |name: String| {
        let jetstream = jetstream.clone();
        async move {
            let mut stream = jetstream.get_stream(&name).await.unwrap();
            let info = stream.info().await.unwrap();
            (info.created, info.state.messages)
        }
    };
    let queued = || {
        let (jetstream, queue) = (jetstream.clone(), queue.clone());
        async move {
            let jobs = jetstream.get_stream("JOBS").await.unwrap();
            let mut held = jobs.info_with_subjects(&queue).await.unwrap();
            let mut total = 0;
            while let Some(found) = held.next().await {
                total += found.unwrap().1;
            }
            total
        }
    };
    let kept_now = || {
        let (jetstream, kept_stream) = (jetstream.clone(), kept_stream.clone());
        async move {
            let mut stream = jetstream
                .get_stream(&kept_stream)
                .await
                .expect("keeper's stream stays");
            let info = stream.info().await.unwrap();
            (info.created, info.state.messages)
        }
    };
    let keeper_before = kept_now().await;
    assert!(!import(&new_cli, &moving_file, &passphrase)
        .await
        .status
        .success());
    assert!(new_cli.has_deployment(&moving_id).await);
    let stopped = created(store_stream.clone()).await;
    assert_eq!(queued().await, waiting);

    // Run again without approval, the import changes nothing and names what
    // it would replace; a script cannot approve but with the flag.
    let refusal = new_cli
        .refusal(&[
            "svc",
            "import",
            path(&moving_file),
            "--passphrase-file",
            path(&passphrase),
        ])
        .await;
    assert!(
        refusal.contains(&store_stream) && refusal.contains("--replace-existing"),
        "{refusal}"
    );
    assert_eq!(created(store_stream.clone()).await, stopped);
    assert_eq!(queued().await, waiting);
    assert_eq!(kept_now().await, keeper_before);

    // `--check` lists the same, and changes nothing either.
    let checked = new_cli
        .json(&[
            "svc",
            "import",
            path(&moving_file),
            "--passphrase-file",
            path(&passphrase),
            "--check",
        ])
        .await;
    let replaces = &checked["import"]["replaces"];
    assert_eq!(checked["import"]["applied"], false);
    assert_eq!(checked["import"]["resumed"], true);
    for expected in [
        json!({ "stream": store_stream }),
        json!({ "stream": moving_stream }),
        json!({ "stream": "JOBS", "subjects": queue }),
    ] {
        assert!(
            replaces.as_array().unwrap().contains(&expected),
            "{expected} in {replaces}"
        );
    }
    assert!(!replaces.to_string().contains(&kept_stream), "{replaces}");
    assert_eq!(created(store_stream.clone()).await, stopped);

    // With approval, the import loads everything again and ends: the store
    // is restored anew, the waiting job is queued once, and `keeper` is as
    // it was.
    sqlx::raw_sql(
        "DROP TRIGGER IF EXISTS stop_before_import_ends ON trellis_platform.deployments; \
         DROP FUNCTION IF EXISTS trellis_platform.stop_before_import_ends_fn();",
    )
    .execute(&records)
    .await
    .unwrap();
    let finished = new_cli
        .json(&[
            "svc",
            "import",
            path(&moving_file),
            "--passphrase-file",
            path(&passphrase),
            "--replace-existing",
        ])
        .await;
    assert_eq!(finished["import"]["applied"], true);
    assert_eq!(finished["import"]["resumed"], true);
    let (restored, messages) = created(store_stream.clone()).await;
    assert_ne!(restored, stopped.0, "the store's stream was restored again");
    assert_eq!(store["messages"].as_u64().unwrap(), 1);
    assert!(
        messages >= 2,
        "expected chunk + metadata messages in {store_stream}, got {messages}"
    );
    let store_handle = jetstream.get_object_store(&store_bucket).await.unwrap();
    let mut obj = store_handle.get("resume/1").await.unwrap();
    let mut recovered = Vec::new();
    tokio::io::AsyncReadExt::read_to_end(&mut obj, &mut recovered)
        .await
        .unwrap();
    assert_eq!(recovered, resume_object);
    assert_eq!(created(moving_stream.clone()).await.1, 1);
    assert_eq!(queued().await, waiting);
    assert_eq!(kept_now().await, keeper_before);
    new.shutdown().await.unwrap();
    old.shutdown().await.unwrap();
}

async fn connect_cli_client_as(
    runtime: &mut TrellisTestRuntime,
    user: &trellis_testkit::TestUserIdentity,
) -> trellis_runtime_apis::apps::trellis_cli::trellis_auth_v1::Client {
    use trellis_rs::generated::AppRequestDescriptor as _;
    let trust_roots = runtime.trust_roots();
    let server = discover_native_oauth(runtime.trellis_url(), &trust_roots)
        .await
        .unwrap();
    let directory = runtime
        .workdir()
        .join(format!("native-cli-{}", ulid::Ulid::generate()));
    {
        use std::os::unix::fs::DirBuilderExt as _;
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(&directory)
            .unwrap();
    }
    let client = trellis_rs::auth::NativeOAuthClient::open(
        directory,
        trellis_rs::auth::NativeCredentialScope {
            issuer: server.issuer,
            instance_id: server.trust.instance_id.clone(),
            account: server.trust.account.clone(),
            client_id: "trellis.cli".to_owned(),
            credential_handle: ulid::Ulid::generate(),
        },
        trellis_rs::client::RuntimeAuthorizationTrust {
            instance_id: server.trust.instance_id,
            account: server.trust.account,
            issuer: server.trust.issuer,
            rotation_sequence: server.trust.rotation_sequence,
            root_certificates: trust_roots,
            nats_server_name: None,
            nats_sentinel: server.trust.nats_sentinel,
        },
    )
    .await
    .unwrap();
    type Request = trellis_runtime_apis::apps::trellis_cli::Request;
    let challenge = client
        .start_device(&json!([{
            "type": "trellis_capabilities",
            "required": Request::REQUIRED_CAPABILITIES,
            "optional": Request::OPTIONAL_CAPABILITIES,
        }]))
        .await
        .unwrap();
    runtime
        .approve_device_login_as("trellis.cli", challenge.user_code(), user)
        .await
        .unwrap();
    let session = challenge.complete().await.unwrap();
    let connected = trellis_rs::generated::Client::connect_user(
        trellis_rs::client::UserConnectOptions::new(server.nats_servers, 30_000, session),
    )
    .await
    .unwrap();
    trellis_runtime_apis::apps::trellis_cli::Client::from_generated(connected).trellis_auth_v1()
}

fn check_download_denied<T: std::fmt::Debug>(
    result: Result<
        T,
        trellis_rs::client::CallError<
            trellis_runtime_apis::apis::trellis_auth_v1::rpc::DeploymentsExportsDownloadError,
        >,
    >,
    allow_session_revoked: bool,
) {
    use trellis_rs::client::CallError;
    use trellis_runtime_apis::apis::trellis_auth_v1::rpc::DeploymentsExportsDownloadError;
    match result {
        Err(CallError::Declared(err)) => match err.as_ref() {
            DeploymentsExportsDownloadError::AuthError(err) => {
                assert_eq!(
                    err.error.extra.get("code").and_then(Value::as_str),
                    Some("access_denied"),
                    "unexpected auth error: {err:?}"
                );
            }
            other => panic!("expected declared AuthError, got {other:?}"),
        },
        Err(CallError::Protocol(err)) if allow_session_revoked => {
            let rendered = format!("{err:?}");
            assert!(
                rendered.contains("SessionRevoked"),
                "expected SessionRevoked protocol error, got {rendered}"
            );
        }
        Err(CallError::AuthorizationUnavailable(_)) if allow_session_revoked => {}
        other => panic!("expected denied download error, got {other:?}"),
    }
}

fn assert_download_access_denied<T: std::fmt::Debug>(
    result: Result<
        T,
        trellis_rs::client::CallError<
            trellis_runtime_apis::apis::trellis_auth_v1::rpc::DeploymentsExportsDownloadError,
        >,
    >,
) {
    check_download_denied(result, false);
}

async fn assert_download_revoked(
    client: &trellis_runtime_apis::apps::trellis_cli::trellis_auth_v1::Client,
    input: &trellis_runtime_apis::apis::trellis_auth_v1::rpc::DeploymentsExportsDownloadInput,
) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let result = client.deployments_exports_download(input).await;
        assert!(
            result.is_err(),
            "revoked download unexpectedly succeeded: {result:?}"
        );
        if matches!(&result, Err(trellis_rs::client::CallError::Transport(_)))
            && tokio::time::Instant::now() < deadline
        {
            tokio::time::sleep(Duration::from_millis(100)).await;
            continue;
        }
        check_download_denied(result, true);
        return;
    }
}

async fn start_and_wait_export(
    auth: &trellis_runtime_apis::apps::trellis_cli::trellis_auth_v1::Client,
    deployment_id: &str,
) -> Result<String, Option<String>> {
    let input = serde_json::from_value(json!({ "deploymentId": deployment_id })).unwrap();
    let op = auth.deployments_export().start(&input).await.unwrap();
    let snapshot = op.wait().await.unwrap();
    if let Some(output) = snapshot.output {
        let value = serde_json::to_value(output).unwrap();
        Ok(value["exportId"].as_str().unwrap().to_owned())
    } else {
        let code = snapshot
            .error
            .as_ref()
            .and_then(|err| {
                err.fields
                    .get("code")
                    .or_else(|| err.fields.get("error").and_then(|e| e.get("code")))
            })
            .and_then(Value::as_str)
            .map(str::to_owned);
        Err(code)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn export_and_download_enforce_live_capabilities_and_platform_manage() {
    use runtime_trellis::participants::runtime_trellis_admin_service::Participant as AdminParticipant;

    let mut runtime = TrellisTestRuntime::builder().start().await.unwrap();
    let admin_cli = Cli::login(&mut runtime).await;

    let moving = runtime
        .register_service::<Participant>("moving")
        .await
        .unwrap();
    let moving_id = moving.deployment_id().to_owned();
    let admin_svc = runtime
        .register_service::<AdminParticipant>("admin")
        .await
        .unwrap();
    let admin_svc_id = admin_svc.deployment_id().to_owned();

    let bundle_ops_role = admin_cli
        .json(&[
            "roles",
            "create",
            "--title",
            "BundleOps",
            "--capability",
            "trellis.auth.v1:users.manage",
            "--capability",
            "trellis.auth.v1:config.manageSecrets",
            "--no-new-users",
        ])
        .await["role"]["roleId"]
        .as_str()
        .unwrap()
        .to_owned();
    let users_only_role = admin_cli
        .json(&[
            "roles",
            "create",
            "--title",
            "UsersOnly",
            "--capability",
            "trellis.auth.v1:users.manage",
            "--no-new-users",
        ])
        .await["role"]["roleId"]
        .as_str()
        .unwrap()
        .to_owned();
    let platform_role = admin_cli
        .json(&[
            "roles",
            "create",
            "--title",
            "PlatformAdmin",
            "--capability",
            "trellis.auth.v1:platform.manage",
            "--no-new-users",
        ])
        .await["role"]["roleId"]
        .as_str()
        .unwrap()
        .to_owned();

    let users_only_user = runtime.create_user("users-only").await.unwrap();
    admin_cli
        .json(&[
            "roles",
            "assign",
            &users_only_role,
            "--user",
            users_only_user.principal_id(),
        ])
        .await;
    let users_only_client = connect_cli_client_as(&mut runtime, &users_only_user).await;
    let fake_download = serde_json::from_value(json!({
        "exportId": trellis_protocol::model::IdKind::Export.generate(),
    }))
    .unwrap();
    assert_download_access_denied(
        users_only_client
            .deployments_exports_download(&fake_download)
            .await,
    );

    let operator_user = runtime.create_user("bundle-operator").await.unwrap();
    admin_cli
        .json(&[
            "roles",
            "assign",
            &bundle_ops_role,
            "--user",
            operator_user.principal_id(),
        ])
        .await;
    let ops_client = connect_cli_client_as(&mut runtime, &operator_user).await;
    let moving_export = start_and_wait_export(&ops_client, &moving_id)
        .await
        .expect("operator without platform.manage can export a regular service");
    let moving_dl = serde_json::from_value(json!({ "exportId": moving_export })).unwrap();
    assert!(
        ops_client
            .deployments_exports_download(&moving_dl)
            .await
            .is_ok(),
        "operator without platform.manage can download regular service export"
    );
    assert_eq!(
        start_and_wait_export(&ops_client, &admin_svc_id).await,
        Err(Some("access_denied".to_owned())),
        "exporting AdminService without platform.manage must be denied"
    );

    admin_cli
        .json(&[
            "roles",
            "assign",
            &platform_role,
            "--user",
            operator_user.principal_id(),
        ])
        .await;
    let full_client = connect_cli_client_as(&mut runtime, &operator_user).await;
    let admin_export = start_and_wait_export(&full_client, &admin_svc_id)
        .await
        .expect("operator with platform.manage can export AdminService");
    let admin_dl = serde_json::from_value(json!({ "exportId": admin_export })).unwrap();

    // Same operator actor on an earlier un-revoked session lacking platform.manage
    // is denied downloading the administrative export.
    assert_download_access_denied(ops_client.deployments_exports_download(&admin_dl).await);

    // Revoking platform.manage invalidates download of the AdminService export on
    // the already-authenticated session immediately (via SessionRevoked or access_denied).
    admin_cli
        .json(&[
            "roles",
            "revoke",
            &platform_role,
            "--user",
            operator_user.principal_id(),
        ])
        .await;
    assert_download_revoked(&full_client, &admin_dl).await;

    // Revoking bundle-ops invalidates download of MovingService exports on ops_client.
    admin_cli
        .json(&[
            "roles",
            "revoke",
            &bundle_ops_role,
            "--user",
            operator_user.principal_id(),
        ])
        .await;
    assert_download_revoked(&ops_client, &moving_dl).await;

    runtime.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_interrupted_import_resumes_waiting_jobs_without_duplicates() {
    use std::collections::BTreeSet;

    let mut old = TrellisTestRuntime::builder().start().await.unwrap();
    let mut new = TrellisTestRuntime::builder().start().await.unwrap();
    let (old_cli, new_cli) = (Cli::login(&mut old).await, Cli::login(&mut new).await);

    let identity = old
        .register_service::<Participant>("waiting-jobs")
        .await
        .unwrap();
    let deployment = identity.deployment_id().to_owned();
    old.set_config(
        &identity,
        json!({ "label": "waiting label" }),
        json!({ "apiKey": "hook-key-0123456789" }),
    )
    .await
    .unwrap();
    let mut service = Participant::connect(identity.connect_options())
        .await
        .unwrap();
    let jobs = Provider::new(&mut service).jobs_client();
    let job_1 = jobs.create_work(payload("job one")).await.unwrap();
    let job_2 = jobs.create_work(payload("job two")).await.unwrap();
    let expected_ids: BTreeSet<String> = [job_1.identity().id.clone(), job_2.identity().id.clone()]
        .into_iter()
        .collect();
    drop((job_1, job_2, jobs, service));

    let work = old.workdir().join("move-jobs");
    std::fs::create_dir_all(&work).unwrap();
    let passphrase = work.join("passphrase");
    std::fs::write(&passphrase, "a long enough passphrase\n").unwrap();
    let exported = work.join("waiting.trellis-service");
    export(&old_cli, &deployment, &exported, &passphrase).await;

    let auth_db = sqlx::PgPool::connect(new.postgres_url()).await.unwrap();
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "CREATE OR REPLACE FUNCTION trellis_platform.stop_before_import_ends_fn() RETURNS TRIGGER AS $$ \
         BEGIN \
             IF OLD.deployment_id = '{deployment}' AND NEW.importing = FALSE THEN \
                 RAISE EXCEPTION 'stopped'; \
             END IF; \
             RETURN NEW; \
         END; \
         $$ LANGUAGE plpgsql; \
         CREATE TRIGGER stop_before_import_ends \
             BEFORE UPDATE OF importing ON trellis_platform.deployments \
             FOR EACH ROW EXECUTE FUNCTION trellis_platform.stop_before_import_ends_fn();"
    )))
    .execute(&auth_db)
    .await
    .unwrap();

    let stopped = import(&new_cli, &exported, &passphrase).await;
    assert!(
        !stopped.status.success(),
        "import must fail when stop_before_import_ends trigger aborts"
    );

    assert!(matches!(
        tokio::time::timeout(
            Duration::from_secs(3),
            Participant::connect(options(&new, identity.seed()).await),
        )
        .await,
        Err(_) | Ok(Err(_))
    ));

    let needs_approval = new_cli
        .refusal(&[
            "svc",
            "import",
            path(&exported),
            "--passphrase-file",
            path(&passphrase),
        ])
        .await;
    assert!(
        needs_approval.contains("--replace-existing") && needs_approval.contains("JOBS"),
        "{needs_approval}"
    );

    sqlx::raw_sql(
        "DROP TRIGGER IF EXISTS stop_before_import_ends ON trellis_platform.deployments; \
         DROP FUNCTION IF EXISTS trellis_platform.stop_before_import_ends_fn();",
    )
    .execute(&auth_db)
    .await
    .unwrap();
    let resumed_json = new_cli
        .json(&[
            "svc",
            "import",
            path(&exported),
            "--passphrase-file",
            path(&passphrase),
            "--replace-existing",
        ])
        .await;
    assert_eq!(resumed_json["import"]["applied"], true);
    assert_eq!(resumed_json["import"]["resumed"], true);

    // Inspect the target runtime's JOBS stream directly: resuming must replace
    // the interrupted attempt's queued events cleanly with zero duplicates.
    let js = jetstream(&new).await;
    let stream = js.get_stream("JOBS").await.unwrap();
    let consumer = stream
        .create_consumer(async_nats::jetstream::consumer::pull::Config {
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::None,
            ..Default::default()
        })
        .await
        .unwrap();
    let mut batch = consumer
        .fetch()
        .max_messages(64)
        .expires(Duration::from_secs(2))
        .messages()
        .await
        .unwrap();
    let mut created_subjects = Vec::new();
    while let Some(item) = batch.next().await {
        let message = item.unwrap();
        if message.subject.ends_with(".created") {
            created_subjects.push(message.subject.to_string());
        }
    }
    assert_eq!(
        created_subjects.len(),
        2,
        "expected exactly 2 waiting jobs in JOBS stream without duplicates: {created_subjects:?}"
    );

    let mut target = tokio::time::timeout(
        Duration::from_secs(60),
        Participant::connect(options(&new, identity.seed()).await),
    )
    .await
    .expect("the imported instance connects once the import finishes")
    .unwrap();
    let mut provider = Provider::new(&mut target);
    let (ran, mut runs) = tokio::sync::mpsc::unbounded_channel();
    provider
        .register_work(move |job| {
            let ran = ran.clone();
            async move {
                let _ = ran.send(job.id().to_owned());
                Ok::<_, JobProcessError<String>>(job.payload().clone())
            }
        })
        .await
        .unwrap();
    provider
        .runtime_trellis_moving_v1()
        .register_ping(|_, input| async move { Ok(input) });
    let lifecycle = target.lifecycle();
    let running = tokio::spawn(target.run());
    assert!(lifecycle.ready().await, "the imported service serves");

    let mut executed = BTreeSet::new();
    for _ in 0..2 {
        let ran_id = tokio::time::timeout(Duration::from_secs(30), runs.recv())
            .await
            .expect("each waiting job executes once")
            .unwrap();
        assert!(executed.insert(ran_id), "job ran more than once");
    }
    assert_eq!(executed, expected_ids);
    assert!(
        tokio::time::timeout(Duration::from_millis(500), runs.recv())
            .await
            .is_err(),
        "no duplicate job execution expected"
    );

    lifecycle.stop();
    running.await.unwrap().unwrap();
    new.shutdown().await.unwrap();
    old.shutdown().await.unwrap();
}
