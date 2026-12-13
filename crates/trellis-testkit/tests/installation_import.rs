//! `trellis-server import` into an installation that already has what the
//! export carries, and its preview: what the preview reports is what the
//! import then does, and what an import cannot finish yet is reported with
//! the step that finishes it.
use std::time::Duration;

use futures_util::StreamExt as _;
use runtime_trellis::apps::runtime_trellis_account_caller::Request as AccountCaller;
use runtime_trellis::apps::runtime_trellis_native_state_caller as state_caller;
use runtime_trellis::participants::runtime_trellis_moving_service::{
    types::Value as Payload, Participant as Moving, Provider as MovingProvider,
};
use runtime_trellis::participants::runtime_trellis_operation_provider::Participant as OperationProvider;
use serde_json::{json, Value};
use trellis_rs::auth::{discover_native_oauth, NativeCredentialScope, NativeOAuthClient};
use trellis_rs::client::UserConnectOptions;
use trellis_rs::generated::{Client, ParticipantDescriptor as _};
use trellis_rs::jobs::JobProcessError;
use trellis_rs::service::ServiceConnectOptions;
use trellis_runtime_apis::apis::trellis_auth_v1;
use trellis_testkit::{
    InstallationImport, TestNatsUser, TestRegisteredNativeClient, TestUserIdentity,
    TrellisTestRuntime,
};

const PASSPHRASE: &str = "the passphrase of a moving installation";
/// What a person needs to keep State through an app.
const STATE_CAPABILITIES: [&str; 3] = [
    "trellis.state.v1:values.delete",
    "trellis.state.v1:values.read",
    "trellis.state.v1:values.write",
];

/// Whether `report`'s `list` has an entry of `kind` for `id`.
fn listed(report: &Value, list: &str, kind: &str, id: &str) -> bool {
    report[list].as_array().is_some_and(|items| {
        items
            .iter()
            .any(|item| item["kind"] == kind && item["id"] == id)
    })
}

/// The reason `report` gives for its pending entry of `kind` for `id`.
fn pending_reason<'a>(report: &'a Value, kind: &str, id: &str) -> Option<&'a Value> {
    report["pending"]
        .as_array()?
        .iter()
        .find(|item| item["kind"] == kind && item["id"] == id)
        .map(|item| &item["reason"])
}

/// `user`'s State value through `app` on `runtime`, after writing `write`
/// when it is given.
async fn saved(
    runtime: &TrellisTestRuntime,
    app: &TestRegisteredNativeClient<state_caller::Request>,
    user: &TestUserIdentity,
    write: Option<&str>,
) -> Option<String> {
    let login = runtime
        .login_native_application_as(app, user)
        .await
        .unwrap();
    let caller = state_caller::Client::from_generated(
        Client::connect_user(login.connect_options()).await.unwrap(),
    );
    let (state, _) = caller
        .saved_resource(
            "0",
            trellis_protocol::model::IdKind::IdempotencyKey
                .generate()
                .parse()
                .unwrap(),
        )
        .await
        .unwrap();
    if let Some(value) = write {
        state
            .set(&state_caller::types::ResourceValue {
                value: value.into(),
                extra: Default::default(),
            })
            .await
            .unwrap();
    }
    state.get().await.unwrap().map(|entry| entry.value.value)
}

/// A person's State moves once; when they have since changed it here, the
/// same export imported again leaves their value as it is, and its preview
/// reports that value as in the way rather than as one it would write.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_preview_reports_state_stored_here_as_in_the_way() {
    let mut source = TrellisTestRuntime::builder().start().await.unwrap();
    let mut target = TrellisTestRuntime::builder().start().await.unwrap();
    let person = source.create_user("Moving person").await.unwrap();
    source
        .grant_user_capabilities(&person, &STATE_CAPABILITIES)
        .await
        .unwrap();
    let app = source
        .register_native_application::<state_caller::Request>("stateful")
        .await
        .unwrap();
    saved(&source, &app, &person, Some("the source's value")).await;
    let file = source.workdir().join("installation.trellis-installation");
    source
        .export_installation(None, &file, PASSPHRASE)
        .await
        .unwrap();
    let state = format!("{}/savedResource", person.principal_id());

    let first = target
        .import_installation(&file, PASSPHRASE, InstallationImport::Apply, Some(&source))
        .await
        .unwrap();
    assert!(
        listed(&first["import"], "created", "state", &state),
        "{first}"
    );
    assert_eq!(
        saved(&target, &app, &person, Some("changed here")).await,
        Some("changed here".into())
    );

    let checked = target
        .import_installation(&file, PASSPHRASE, InstallationImport::Check, None)
        .await
        .unwrap();
    let again = target
        .import_installation(&file, PASSPHRASE, InstallationImport::Apply, None)
        .await
        .unwrap();
    for report in [&checked["import"], &again["import"]] {
        assert!(listed(report, "skipped", "state", &state), "{report}");
        assert!(!listed(report, "created", "state", &state), "{report}");
    }
    assert_eq!(
        saved(&target, &app, &person, None).await,
        Some("changed here".into())
    );

    target.shutdown().await.unwrap();
    source.shutdown().await.unwrap();
}

fn wire<T: serde::de::DeserializeOwned>(value: Value) -> T {
    serde_json::from_value(value).unwrap()
}

fn key() -> String {
    trellis_protocol::model::IdKind::IdempotencyKey.generate()
}

/// `runtime`'s administrator, signed in through the CLI's device flow.
async fn administrator(runtime: &mut TrellisTestRuntime) -> trellis_auth_v1::Client {
    let server = discover_native_oauth(runtime.trellis_url(), &runtime.trust_roots())
        .await
        .unwrap();
    let native = NativeOAuthClient::open(
        runtime.workdir().join("native").join(key()),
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
            "required": [
                "trellis.auth.v1:users.manage",
                "trellis.auth.v1:accounts.manage",
                "trellis.auth.v1:roles.manage",
                "trellis.auth.v1:clients.manage",
                "trellis.auth.v1:platform.manage"
            ],
            "optional": []
        }]))
        .await
        .unwrap();
    runtime
        .approve_device_login("trellis.cli", device.user_code())
        .await
        .unwrap();
    trellis_auth_v1::Client::from_generated(
        Client::connect_user(UserConnectOptions::new(
            server.nats_servers,
            30_000,
            device.complete().await.unwrap(),
        ))
        .await
        .unwrap(),
    )
}

/// The instances of `deployment` on the installation behind `admin`.
async fn instances(admin: &trellis_auth_v1::Client, deployment: &str) -> Vec<Value> {
    let page = admin
        .service_instances_list(&wire(json!({ "deploymentId": deployment })))
        .await
        .unwrap();
    serde_json::to_value(page).unwrap()["items"]
        .as_array()
        .unwrap()
        .clone()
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn clearing_the_default_workspace_quota_removes_the_live_broker_limit() {
    let mut runtime = TrellisTestRuntime::builder().start().await.unwrap();
    let admin = administrator(&mut runtime).await;
    let broker = jetstream(&runtime).await;
    let original = broker.query_account().await.unwrap().limits.max_streams;
    let mut tenant = admin
        .tenants_get(&wire(json!({"tenantId":"default"})))
        .await
        .unwrap()
        .tenant;
    for (quotas, expected) in [
        (json!({"maxStreams": "1234"}), Some(1234)),
        (json!({}), original),
    ] {
        tenant = admin
            .tenants_update(&wire(json!({
                "tenantId": "default",
                "title": tenant.title,
                "description": tenant.description,
                "expectedRevision": tenant.revision,
                "quotas": quotas,
                "idempotencyKey": key(),
            })))
            .await
            .unwrap()
            .tenant;
        tokio::time::timeout(Duration::from_secs(10), async {
            while broker.query_account().await.unwrap().limits.max_streams != expected {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("JetStream did not adopt stream limit {expected:?}"));
    }
    drop(admin);
    runtime.shutdown().await.unwrap();
}

/// The names of the streams `jetstream` has.
async fn stream_names(jetstream: &async_nats::jetstream::Context) -> Vec<String> {
    jetstream.stream_names().map(Result::unwrap).collect().await
}

/// A deployment none of whose instances can run moves its records, and the
/// import reports its data as not finished with what finishes it. Once an
/// instance is enabled here, the same import loads it, replacing a stream
/// under the deployment's names only once that is approved: nothing is then
/// pending, and the waiting job runs on the moved service.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn deployment_data_waiting_for_an_instance_is_reported_until_a_retry_finishes_it() {
    let mut source = TrellisTestRuntime::builder().start().await.unwrap();
    let mut target = TrellisTestRuntime::builder().start().await.unwrap();
    let source_streams = jetstream(&source).await;
    let platform_streams = stream_names(&source_streams).await;
    let service = source.register_service::<Moving>("waiting").await.unwrap();
    let deployment = service.deployment_id().to_owned();
    source
        .set_config(
            &service,
            json!({ "label": "waiting label" }),
            json!({ "apiKey": "waiting-key-0123456789" }),
        )
        .await
        .unwrap();
    let mut running = Moving::connect(service.connect_options()).await.unwrap();
    let job = MovingProvider::new(&mut running)
        .jobs_client()
        .create_work(Payload {
            value: "work for later".into(),
            extra: Default::default(),
        })
        .await
        .unwrap();
    let job_id = job.identity().id.clone();
    drop((job, running));
    // The service's own KV stream, which the export carries.
    let kv_stream = stream_names(&source_streams)
        .await
        .into_iter()
        .find(|name| name.starts_with("KV_TRELLIS_RESOURCE_") && !platform_streams.contains(name))
        .expect("the service's KV stream");
    let admin = administrator(&mut source).await;
    let instance = instances(&admin, &deployment).await.remove(0);
    admin
        .service_instances_disable(&wire(json!({
            "instanceId": instance["instanceId"],
            "expectedRevision": instance["revision"],
            "idempotencyKey": key()
        })))
        .await
        .unwrap();
    drop(admin);
    let file = source.workdir().join("installation.trellis-installation");
    source
        .export_installation(None, &file, PASSPHRASE)
        .await
        .unwrap();

    let first = target
        .import_installation(&file, PASSPHRASE, InstallationImport::Apply, Some(&source))
        .await
        .unwrap();
    assert!(
        listed(&first["import"], "created", "deployment", &deployment),
        "{first}"
    );
    assert!(
        listed(&first["import"], "pending", "deploymentData", &deployment),
        "{first}"
    );
    // A preview of the same import still knows the data waits, though its
    // deployment is already here.
    let preview = target
        .import_installation(&file, PASSPHRASE, InstallationImport::Check, None)
        .await
        .unwrap();
    assert_eq!(
        pending_reason(&preview["import"], "deploymentData", &deployment),
        pending_reason(&first["import"], "deploymentData", &deployment),
        "{preview}"
    );
    let admin = administrator(&mut target).await;
    let instance = instances(&admin, &deployment).await.remove(0);
    admin
        .service_instances_enable(&wire(json!({
            "instanceId": instance["instanceId"],
            "expectedRevision": instance["revision"],
            "idempotencyKey": key()
        })))
        .await
        .unwrap();
    drop(admin);
    // With an instance that can run, nothing known stands in the data's way.
    let preview = target
        .import_installation(&file, PASSPHRASE, InstallationImport::Check, None)
        .await
        .unwrap();
    assert!(
        !listed(&preview["import"], "pending", "deploymentData", &deployment),
        "{preview}"
    );

    // A stream under the deployment's names that the data would replace, as
    // an attempt that stopped while loading leaves one. Without approval the
    // import leaves it and names it; so does a preview.
    let target_streams = jetstream(&target).await;
    let bucket = kv_stream.trim_start_matches("KV_");
    let in_the_way = target_streams
        .create_stream(async_nats::jetstream::stream::Config {
            name: kv_stream.clone(),
            subjects: vec![format!("$KV.{bucket}.>")],
            ..Default::default()
        })
        .await
        .unwrap()
        .cached_info()
        .created;
    target_streams
        .publish(format!("$KV.{bucket}.left"), "left behind".into())
        .await
        .unwrap()
        .await
        .unwrap();
    let left = |runtime_streams: async_nats::jetstream::Context, name: String| async move {
        let mut stream = runtime_streams.get_stream(&name).await.unwrap();
        let info = stream.info().await.unwrap();
        (info.created, info.state.messages)
    };
    let names_it = |report: &Value| {
        report["pending"].as_array().is_some_and(|items| {
            items.iter().any(|item| {
                item["kind"] == "deploymentData"
                    && item["id"] == deployment.as_str()
                    && item["replaces"]
                        .as_array()
                        .is_some_and(|streams| streams.contains(&json!({ "stream": kv_stream })))
            })
        })
    };
    let unapproved = target
        .import_installation(&file, PASSPHRASE, InstallationImport::Apply, None)
        .await
        .unwrap();
    assert!(names_it(&unapproved["import"]), "{unapproved}");
    assert_eq!(
        left(target_streams.clone(), kv_stream.clone()).await,
        (in_the_way, 1)
    );
    let preview = target
        .import_installation(&file, PASSPHRASE, InstallationImport::Check, None)
        .await
        .unwrap();
    assert!(names_it(&preview["import"]), "{preview}");

    let again = target
        .import_installation(
            &file,
            PASSPHRASE,
            InstallationImport::ApplyReplacingExisting,
            None,
        )
        .await
        .unwrap();
    assert_eq!(again["import"]["pending"], json!([]), "{again}");
    let (replaced, _) = left(target_streams.clone(), kv_stream.clone()).await;
    assert_ne!(replaced, in_the_way, "the stream was replaced");

    // Restored now: the same export again would replace nothing of it.
    let repeat = target
        .import_installation(&file, PASSPHRASE, InstallationImport::Check, None)
        .await
        .unwrap();
    assert!(!names_it(&repeat["import"]), "{repeat}");
    assert!(
        repeat["import"]["pending"]
            .as_array()
            .is_none_or(|items| items
                .iter()
                .all(|item| item["replaces"].as_array().is_none_or(Vec::is_empty))),
        "{repeat}"
    );

    let server = discover_native_oauth(target.trellis_url(), &target.trust_roots())
        .await
        .unwrap();
    let mut moved = tokio::time::timeout(
        Duration::from_secs(60),
        Moving::connect(ServiceConnectOptions::new(
            server.nats_servers,
            server.trust,
            service.seed(),
        )),
    )
    .await
    .expect("the moved service connects")
    .unwrap();
    let mut provider = MovingProvider::new(&mut moved);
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
    let lifecycle = moved.lifecycle();
    let serving = tokio::spawn(moved.run());
    assert!(lifecycle.ready().await, "the moved service serves");
    let ran = tokio::time::timeout(Duration::from_secs(30), runs.recv())
        .await
        .expect("the waiting job runs once the import finishes")
        .unwrap();
    assert_eq!(ran, job_id);
    lifecycle.stop();
    serving.await.unwrap().unwrap();

    target.shutdown().await.unwrap();
    source.shutdown().await.unwrap();
}

/// The named entries of container content, after its 20-byte header, framed
/// as `design/auth/installation-export.md` describes both containers.
fn entries(content: &[u8]) -> Vec<(String, Vec<u8>)> {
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

/// Container content with `header` and `entries`.
fn framed(header: &[u8], entries: &[(String, Vec<u8>)]) -> Vec<u8> {
    let mut content = header.to_vec();
    for (name, bytes) in entries {
        content.extend_from_slice(&u16::try_from(name.len()).unwrap().to_be_bytes());
        content.extend_from_slice(name.as_bytes());
        for chunk in bytes.chunks(64 * 1024) {
            content.extend_from_slice(&u32::try_from(chunk.len()).unwrap().to_be_bytes());
            content.extend_from_slice(chunk);
        }
        content.extend_from_slice(&0u32.to_be_bytes());
    }
    content
}

/// Rewrite an older or damaged export under the original passphrase.
fn changed_export(
    file: &std::path::Path,
    out: &std::path::Path,
    change: impl FnOnce(&mut [(String, Vec<u8>)]),
) {
    use std::io::Read as _;
    use trellis_bootstrap::envelope::{Decryptor, Encryptor, INSTALLATION};
    let mut content = Vec::new();
    Decryptor::open(
        std::io::BufReader::new(std::fs::File::open(file).unwrap()),
        INSTALLATION,
        PASSPHRASE,
    )
    .unwrap()
    .read_to_end(&mut content)
    .unwrap();
    let mut installation = entries(&content);
    change(&mut installation);
    let mut sealed = Encryptor::new(Vec::new(), INSTALLATION, PASSPHRASE).unwrap();
    sealed
        .write(&framed(&content[..20], &installation))
        .unwrap();
    std::fs::write(out, sealed.finish().unwrap()).unwrap();
}

/// A deployment whose data waits after an import finishes only from the
/// bundle its records came from. A retry whose bundle for it is refused,
/// or is another export's, leaves the data unloaded and reports the
/// deployment as skipped with the reason; the import it came from then
/// finishes it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_waiting_deployment_finishes_only_from_its_own_bundle() {
    let mut source = TrellisTestRuntime::builder().start().await.unwrap();
    let mut target = TrellisTestRuntime::builder().start().await.unwrap();
    let source_streams = jetstream(&source).await;
    let platform_streams = stream_names(&source_streams).await;
    let service = source.register_service::<Moving>("pending").await.unwrap();
    let deployment = service.deployment_id().to_owned();
    // The service's own KV stream, which the export carries.
    let kv_stream = stream_names(&source_streams)
        .await
        .into_iter()
        .find(|name| name.starts_with("KV_TRELLIS_RESOURCE_") && !platform_streams.contains(name))
        .expect("the service's KV stream");
    let admin = administrator(&mut source).await;
    let instance = instances(&admin, &deployment).await.remove(0);
    admin
        .service_instances_disable(&wire(json!({
            "instanceId": instance["instanceId"],
            "expectedRevision": instance["revision"],
            "idempotencyKey": key()
        })))
        .await
        .unwrap();
    drop(admin);
    let file = source.workdir().join("installation.trellis-installation");
    source
        .export_installation(None, &file, PASSPHRASE)
        .await
        .unwrap();
    let later = source.workdir().join("later.trellis-installation");
    source
        .export_installation(None, &later, PASSPHRASE)
        .await
        .unwrap();
    // The same export with a bundle for the deployment that an import
    // refuses: the deployment is in a state there is no such thing as.
    let refused = source.workdir().join("refused.trellis-installation");
    changed_export(&file, &refused, |installation| {
        use sha2::Digest as _;
        let (_, bundle) = installation
            .iter_mut()
            .find(|(name, _)| *name == format!("deployments/{deployment}.bundle"))
            .expect("the deployment's bundle");
        let mut parts = entries(bundle);
        let (_, bytes) = parts
            .iter_mut()
            .find(|(name, _)| name == "deployment.json")
            .unwrap();
        let mut value: Value = serde_json::from_slice(bytes).unwrap();
        value["state"] = json!("retired");
        *bytes = serde_json::to_vec(&value).unwrap();
        let listed: Vec<Value> = parts
            .iter()
            .filter(|(name, _)| name != "manifest.json")
            .map(|(name, bytes)| {
                let sha256: String = sha2::Sha256::digest(bytes)
                    .iter()
                    .map(|byte| format!("{byte:02x}"))
                    .collect();
                json!({ "name": name, "size": bytes.len(), "sha256": sha256 })
            })
            .collect();
        let (_, manifest) = parts
            .iter_mut()
            .find(|(name, _)| name == "manifest.json")
            .unwrap();
        let mut value: Value = serde_json::from_slice(manifest).unwrap();
        value["entries"] = Value::Array(listed);
        *manifest = serde_json::to_vec(&value).unwrap();
        *bundle = framed(&bundle[..20], &parts);
    });

    let first = target
        .import_installation(&file, PASSPHRASE, InstallationImport::Apply, Some(&source))
        .await
        .unwrap();
    assert!(
        listed(&first["import"], "pending", "deploymentData", &deployment),
        "{first}"
    );
    let admin = administrator(&mut target).await;
    let instance = instances(&admin, &deployment).await.remove(0);
    admin
        .service_instances_enable(&wire(json!({
            "instanceId": instance["instanceId"],
            "expectedRevision": instance["revision"],
            "idempotencyKey": key()
        })))
        .await
        .unwrap();
    drop(admin);
    let target_streams = jetstream(&target).await;

    for (retry, reason) in [
        (&refused, "unknown state retired"),
        (&later, "imported from another bundle"),
    ] {
        for mode in [InstallationImport::Check, InstallationImport::Apply] {
            let report = target
                .import_installation(retry, PASSPHRASE, mode, None)
                .await
                .unwrap();
            let skipped = report["import"]["skipped"]
                .as_array()
                .unwrap()
                .iter()
                .find(|item| item["kind"] == "deployment" && item["id"] == deployment.as_str())
                .unwrap_or_else(|| panic!("the deployment is reported skipped: {report}"));
            assert!(
                skipped["reason"].as_str().unwrap().contains(reason),
                "{report}"
            );
            assert!(
                !stream_names(&target_streams).await.contains(&kv_stream),
                "the refused bundle's data did not load: {report}"
            );
        }
    }

    let finished = target
        .import_installation(&file, PASSPHRASE, InstallationImport::Apply, None)
        .await
        .unwrap();
    assert_eq!(finished["import"]["pending"], json!([]), "{finished}");
    assert!(stream_names(&target_streams).await.contains(&kv_stream));

    target.shutdown().await.unwrap();
    source.shutdown().await.unwrap();
}

/// At a terminal, an import whose data would replace a stream already here
/// asks before it changes anything, then imports once with the answer: its
/// report names every deployment it created, the one that loaded without
/// asking and the one whose stream it replaced, and nothing is left to do.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_import_at_a_terminal_asks_first_and_reports_everything_it_did() {
    let mut source = TrellisTestRuntime::builder().start().await.unwrap();
    let mut target = TrellisTestRuntime::builder().start().await.unwrap();
    let source_streams = jetstream(&source).await;
    let loads = source
        .register_service::<OperationProvider>("loads")
        .await
        .unwrap()
        .deployment_id()
        .to_owned();
    let known = stream_names(&source_streams).await;
    let replaces = source
        .register_service::<Moving>("replaces")
        .await
        .unwrap()
        .deployment_id()
        .to_owned();
    // The replaced service's own KV stream, which the export carries.
    let replaced_stream = stream_names(&source_streams)
        .await
        .into_iter()
        .find(|name| name.starts_with("KV_TRELLIS_RESOURCE_") && !known.contains(name))
        .expect("the service's KV stream");
    let file = source.workdir().join("installation.trellis-installation");
    source
        .export_installation(None, &file, PASSPHRASE)
        .await
        .unwrap();
    let target_streams = jetstream(&target).await;
    let bucket = replaced_stream.trim_start_matches("KV_").to_owned();
    let in_the_way = target_streams
        .create_stream(async_nats::jetstream::stream::Config {
            name: replaced_stream.clone(),
            subjects: vec![format!("$KV.{bucket}.>")],
            ..Default::default()
        })
        .await
        .unwrap()
        .cached_info()
        .created;

    target.stop_server().await.unwrap();
    let passphrase = target.workdir().join("passphrase");
    std::fs::write(&passphrase, PASSPHRASE).unwrap();
    let command = target.server_command(&[
        "import".as_ref(),
        file.as_os_str(),
        "--passphrase-file".as_ref(),
        passphrase.as_os_str(),
    ]);
    let (transcript, status) = tokio::task::spawn_blocking(move || {
        let mut session = rexpect::session::spawn_command(command, Some(120_000)).unwrap();
        session
            .exp_string("Replace it with the export's data?")
            .unwrap();
        session.send_line("y").unwrap();
        let transcript = session.exp_eof().unwrap();
        (
            transcript,
            format!("{:?}", session.process().wait().unwrap()),
        )
    })
    .await
    .unwrap();
    target.restart().await.unwrap();
    assert!(status.ends_with(", 0)"), "{status}: {transcript}");
    let created = transcript
        .split_once("Created:")
        .and_then(|(_, rest)| rest.split_once("Found here as the same:"))
        .map(|(created, _)| created)
        .unwrap_or_else(|| panic!("the report lists what it created: {transcript}"));
    for deployment in [&loads, &replaces] {
        assert!(
            created.contains(&format!("deployment {deployment}")),
            "{deployment} is listed as created: {transcript}"
        );
    }
    assert!(!transcript.contains("Not finished yet"), "{transcript}");
    let mut stream = target_streams.get_stream(&replaced_stream).await.unwrap();
    assert_ne!(
        stream.info().await.unwrap().created,
        in_the_way,
        "the stream in the way was replaced"
    );

    target.shutdown().await.unwrap();
    source.shutdown().await.unwrap();
}

/// The principal a client of `auth` signed in as.
async fn principal(auth: &trellis_auth_v1::Client) -> String {
    auth.users_resolve(&wire(json!({})))
        .await
        .unwrap()
        .user
        .principal_id
        .to_string()
}

/// Adds an OIDC provider for `issuer` to the installation behind `admin`,
/// enabled, and returns it as the Auth API shows it.
async fn add_provider(admin: &trellis_auth_v1::Client, issuer: &str) -> Value {
    let provider = admin
        .oidc_providers_put(&wire(json!({
            "issuer": issuer,
            "clientId": "trellis",
            "clientSecret": "a provider secret",
            "title": "Company",
            "scopes": ["openid"],
            "roleClaim": "",
            "claimFreshnessSeconds": 3600,
            "expectedRevision": "0",
            "idempotencyKey": key()
        })))
        .await
        .unwrap();
    let mut provider = serde_json::to_value(provider).unwrap()["provider"].clone();
    if provider["enabled"] != true {
        let enabled = admin
            .oidc_providers_enable(&wire(json!({
                "providerId": provider["providerId"],
                "expectedRevision": provider["revision"],
                "idempotencyKey": key()
            })))
            .await
            .unwrap();
        provider["revision"] = serde_json::to_value(enabled).unwrap()["revision"].clone();
    }
    provider
}

/// Links an OIDC sign-in with `subject` at `provider` to `user` on the
/// installation behind `admin`.
async fn link(admin: &trellis_auth_v1::Client, user: &str, provider: &Value, subject: &str) {
    let found = admin
        .users_find(&wire(json!({ "userId": user })))
        .await
        .unwrap();
    let revision = serde_json::to_value(found).unwrap()["found"]["user"]["account"]["principal"]
        ["revision"]
        .clone();
    admin
        .users_identities_link(&wire(json!({
            "userId": user,
            "identity": { "providerId": provider["providerId"], "subject": subject },
            "expectedRevision": revision,
            "idempotencyKey": key()
        })))
        .await
        .unwrap();
}

/// A person who kept the sign-in of an OIDC provider the old installation
/// deleted still moves: that sign-in, which nothing can use, is left out
/// and reported, and the person signs in to the new installation with
/// their password under their own user ID.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_account_with_a_deleted_providers_sign_in_moves_and_signs_in() {
    let mut source = TrellisTestRuntime::builder().start().await.unwrap();
    let mut target = TrellisTestRuntime::builder().start().await.unwrap();
    let person = source.create_user("Linked person").await.unwrap();
    let app = source
        .register_native_application::<AccountCaller>("account")
        .await
        .unwrap();
    let admin = administrator(&mut source).await;
    let provider = add_provider(&admin, "https://identity.example.com/").await;
    link(&admin, person.principal_id(), &provider, "old-subject").await;
    let current = admin
        .oidc_providers_get(&wire(json!({ "providerId": provider["providerId"] })))
        .await
        .unwrap();
    admin
        .oidc_providers_delete(&wire(json!({
            "providerId": provider["providerId"],
            "expectedRevision": serde_json::to_value(current).unwrap()["provider"]["revision"],
            "idempotencyKey": key()
        })))
        .await
        .unwrap();
    drop(admin);
    let file = source.workdir().join("installation.trellis-installation");
    source
        .export_installation(None, &file, PASSPHRASE)
        .await
        .unwrap();

    let imported = target
        .import_installation(&file, PASSPHRASE, InstallationImport::Apply, Some(&source))
        .await
        .unwrap();
    let report = &imported["import"];
    assert!(
        listed(report, "created", "user", person.principal_id()),
        "{report}"
    );
    assert!(
        listed(report, "skipped", "userSignIn", person.principal_id()),
        "{report}"
    );
    let login = target
        .login_native_application_as(&app, &person)
        .await
        .unwrap();
    let auth = trellis_auth_v1::Client::from_generated(
        Client::connect_user(login.connect_options()).await.unwrap(),
    );
    assert_eq!(principal(&auth).await, person.principal_id());
    drop(auth);

    target.shutdown().await.unwrap();
    source.shutdown().await.unwrap();
}

/// The state of `deployment` on the installation behind `admin`.
async fn deployment_state(admin: &trellis_auth_v1::Client, deployment: &str) -> Value {
    let found = admin
        .deployments_get(&wire(json!({ "deploymentId": deployment })))
        .await
        .unwrap();
    serde_json::to_value(found).unwrap()["deployment"]["state"].clone()
}

/// A deployment its administrators turned off stays off when the
/// installation moves: the new installation has it disabled, and its data
/// waits, as the import reports, until someone enables it there.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn moving_deployments_keeps_each_workspace_and_disabled_state() {
    let mut source = TrellisTestRuntime::builder().start().await.unwrap();
    let mut target = TrellisTestRuntime::builder().start().await.unwrap();
    let service = source
        .register_service::<Moving>("switched-off")
        .await
        .unwrap();
    let deployment = service.deployment_id().to_owned();
    let admin = administrator(&mut source).await;
    admin
        .tenants_create(&wire(json!({
            "tenantId":"staging", "title":"Staging", "idempotencyKey":key()
        })))
        .await
        .unwrap();
    let scoped = admin
        .deployments_create(&wire(json!({
            "title":"Workspace service", "kind":"service", "tenantId":"staging",
            "participantId":Moving::ID, "packageEvidence":Moving::package_evidence(),
            "acknowledgeSharedApis":true, "idempotencyKey":key()
        })))
        .await
        .unwrap()
        .deployment
        .deployment_id
        .to_string();
    let current = admin
        .deployments_get(&wire(json!({ "deploymentId": deployment })))
        .await
        .unwrap();
    admin
        .deployments_disable(&wire(json!({
            "deploymentId": deployment,
            "expectedRevision": serde_json::to_value(current).unwrap()["deployment"]["revision"],
            "idempotencyKey": key()
        })))
        .await
        .unwrap();
    assert_eq!(deployment_state(&admin, &deployment).await, "disabled");
    drop(admin);
    let file = source.workdir().join("installation.trellis-installation");
    source
        .export_installation(None, &file, PASSPHRASE)
        .await
        .unwrap();

    // An earlier archive with two workspaces has no safe default for either
    // deployment. Refusing it must leave both IDs available for the full import.
    let ambiguous = source.workdir().join("ambiguous.trellis-installation");
    changed_export(&file, &ambiguous, |entries| {
        let (_, bytes) = entries
            .iter_mut()
            .find(|(name, _)| name == "meta.json")
            .unwrap();
        let mut meta: Value = serde_json::from_slice(bytes).unwrap();
        meta.as_object_mut().unwrap().remove("deploymentTenants");
        *bytes = serde_json::to_vec(&meta).unwrap();
    });
    assert!(target
        .import_installation(
            &ambiguous,
            PASSPHRASE,
            InstallationImport::Apply,
            Some(&source)
        )
        .await
        .is_err());

    // The preview already knows the deployment's data will wait: it reports
    // the same step the import does, without loading anything.
    let preview = target
        .import_installation(&file, PASSPHRASE, InstallationImport::Check, None)
        .await
        .unwrap();
    assert!(
        listed(&preview["import"], "created", "deployment", &scoped),
        "{preview}"
    );
    let previewed = pending_reason(&preview["import"], "deploymentData", &deployment);
    assert!(previewed.is_some(), "{preview}");

    let imported = target
        .import_installation(&file, PASSPHRASE, InstallationImport::Apply, Some(&source))
        .await
        .unwrap();
    let report = &imported["import"];
    assert!(
        listed(report, "created", "deployment", &deployment),
        "{report}"
    );
    assert_eq!(
        pending_reason(report, "deploymentData", &deployment),
        previewed,
        "{report}"
    );
    let admin = administrator(&mut target).await;
    assert_eq!(deployment_state(&admin, &deployment).await, "disabled");
    let moved = admin
        .deployments_get(&wire(json!({"deploymentId":scoped})))
        .await
        .unwrap();
    assert_eq!(
        moved.deployment.tenant_id.as_ref().map(|id| id.as_ref()),
        Some("staging")
    );
    drop(admin);

    target.shutdown().await.unwrap();
    source.shutdown().await.unwrap();
}
