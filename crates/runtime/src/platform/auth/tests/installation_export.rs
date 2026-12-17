//! `trellis-server export` and `import` against real installations: each
//! has its own NATS broker and platform database, prepared as a first start
//! prepares them, and the commands run as the server runs them.
use std::time::Duration;

use super::runtime_rotation::installation;
use super::*;

/// Ports for `count` installations, four each, held for the whole test.
fn reserve(count: usize) -> Vec<trellis_local_nats::ReservedPort> {
    (0..count * 4)
        .map(|_| trellis_local_nats::ReservedPort::reserve().unwrap())
        .collect()
}

/// An installation at `root` on `ports`, started once so it binds its
/// broker, then stopped with its NATS left running.
async fn started_installation(
    root: &std::path::Path,
    ports: &[trellis_local_nats::ReservedPort],
) -> (crate::RuntimeConfig, trellis_local_nats::LocalNats) {
    let ports: Vec<u16> = ports.iter().map(|reserved| reserved.port()).collect();
    let origin = format!("http://127.0.0.1:{}", ports[0]);
    let (config, broker) = installation(root, &ports, &origin, "loopback_development", None).await;
    let (stop, mut runtime) =
        super::runtime_rotation::start_runtime(&config, crate::RuntimeMode::All, &origin, &[])
            .await;
    stop.stop();
    tokio::time::timeout(Duration::from_secs(30), &mut runtime)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    (config, broker)
}

/// The Auth store of the stopped installation `config`, as its server
/// opens it.
async fn store_of(config: &crate::RuntimeConfig) -> PostgresAuthorizationStore {
    let pool = crate::storage::connect(config).await.unwrap();
    let keys = crate::platform::callout_keys(config).unwrap();
    PostgresAuthorizationStore::open(pool, config, keys.target_account())
        .await
        .unwrap()
}

/// The installation's administrator.
async fn administrator_of(store: &PostgresAuthorizationStore) -> String {
    let admin: Option<String> = sqlx::query_scalar(
        "SELECT bootstrap_admin_principal_id FROM trellis_platform.installation WHERE id = 1",
    )
    .fetch_one(store.pool())
    .await
    .unwrap();
    admin.unwrap()
}

/// Whether a live user `principal` exists in the installation `config`.
async fn has_user(config: &crate::RuntimeConfig, principal: &str) -> bool {
    let store = store_of(config).await;
    sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM trellis_platform.principals WHERE principal_id = $1 \
         AND kind = 'user' AND state != 'revoked')",
    )
    .bind(principal)
    .fetch_one(store.pool())
    .await
    .unwrap()
}

/// `config` pointed at the broker of `other` with `other`'s Trellis NATS
/// user, as an operator who copied the wrong `[nats] servers` would have it.
fn misdirected(
    config: &crate::RuntimeConfig,
    other: &crate::RuntimeConfig,
) -> crate::RuntimeConfig {
    let mut misdirected = config.clone();
    misdirected.nats.as_mut().unwrap().servers = other.nats.as_ref().unwrap().servers.clone();
    misdirected
        .secrets
        .nats
        .users
        .trellis
        .clone_from(&other.secrets.nats.users.trellis);
    misdirected
}

/// The content of an export of the installation `config`.
async fn exported(config: &crate::RuntimeConfig) -> Vec<u8> {
    let mut content = Vec::new();
    crate::platform::export_installation(config, &mut content)
        .await
        .unwrap();
    content
}

/// An export or import pointed at another installation's broker refuses it
/// before it reads or changes anything: the export writes nothing, and the
/// import adds nothing to the database it would have paired with that
/// broker. Pointed at its own broker, the same import adds the export's
/// user.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn export_and_import_refuse_another_installations_broker() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let directory = tempfile::tempdir().unwrap();
    let ports = reserve(2);
    let (source, _source_broker) =
        started_installation(&directory.path().join("source"), &ports[..4]).await;
    let (target, _target_broker) =
        started_installation(&directory.path().join("target"), &ports[4..]).await;
    let source_store = store_of(&source).await;
    let person = create_user(
        &source_store,
        &administrator_of(&source_store).await,
        crate::clock::unix_now(),
    )
    .await;

    let mut written = Vec::new();
    let refused =
        crate::platform::export_installation(&misdirected(&source, &target), &mut written).await;
    assert!(
        matches!(refused, Err(crate::RuntimeError::BrokerIdentity(_))),
        "{refused:?}"
    );
    assert!(written.is_empty());

    let content = exported(&source).await;
    let refused = crate::platform::import_installation(
        &misdirected(&target, &source),
        &mut std::io::Cursor::new(&content),
        false,
        false,
    )
    .await;
    assert!(
        matches!(refused, Err(crate::RuntimeError::BrokerIdentity(_))),
        "{refused:?}"
    );
    assert!(!has_user(&target, &person).await);

    crate::platform::import_installation(
        &target,
        &mut std::io::Cursor::new(&content),
        false,
        false,
    )
    .await
    .unwrap();
    assert!(has_user(&target, &person).await);
}

/// Each export and import works in a folder of its own and removes only
/// that: a folder beside the platform database that another run, or
/// anything else, keeps is left as it is, and nothing of the runs stays.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn export_and_import_keep_to_their_own_working_folder() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let directory = tempfile::tempdir().unwrap();
    let ports = reserve(1);
    let (config, _broker) = started_installation(directory.path(), &ports).await;
    let data = directory.path().join("data");
    // The folders there; no export or import run leaves its own scratch behind.
    let listing = || {
        let mut names: Vec<_> = std::fs::read_dir(&data)
            .unwrap()
            .map(|entry| entry.unwrap())
            .filter(|entry| entry.file_type().unwrap().is_dir())
            .map(|entry| entry.file_name())
            .collect();
        names.sort();
        names
    };
    // Where a sibling folder holds someone else's file.
    let kept = data.join("platform.installation");
    std::fs::create_dir_all(&kept).unwrap();
    std::fs::write(kept.join("in-use"), "another run's spool").unwrap();
    let before = listing();

    let (first, second) = tokio::join!(exported(&config), exported(&config));
    crate::platform::import_installation(&config, &mut std::io::Cursor::new(&first), true, false)
        .await
        .unwrap();
    crate::platform::import_installation(&config, &mut std::io::Cursor::new(&second), true, false)
        .await
        .unwrap();

    assert_eq!(
        std::fs::read_to_string(kept.join("in-use")).unwrap(),
        "another run's spool"
    );
    assert_eq!(listing(), before);
}

/// A preview only reads the database it previews against: it migrates and
/// rehearses a copy, so it reports what the import would do while another
/// connection holds the database's write lock, which a migration or any
/// write here would wait for, and leaves the database as it was.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_import_preview_writes_nothing_to_the_database() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let directory = tempfile::tempdir().unwrap();
    let ports = reserve(2);
    let (source, _source_broker) =
        started_installation(&directory.path().join("source"), &ports[..4]).await;
    let (target, _target_broker) =
        started_installation(&directory.path().join("target"), &ports[4..]).await;
    let source_store = store_of(&source).await;
    let person = create_user(
        &source_store,
        &administrator_of(&source_store).await,
        crate::clock::unix_now(),
    )
    .await;
    let content = exported(&source).await;

    let report = crate::platform::import_installation(
        &target,
        &mut std::io::Cursor::new(&content),
        true,
        false,
    )
    .await
    .unwrap();
    assert_eq!(report["applied"], false);
    assert!(
        report["created"]
            .as_array()
            .unwrap()
            .iter()
            .any(|item| item["kind"] == "user" && item["id"] == person.as_str()),
        "{report}"
    );
    assert!(!has_user(&target, &person).await);
}

/// The named entries of export content, in order, framed as
/// `design/auth/installation-export.md` describes.
fn export_entries(content: &[u8]) -> Vec<(String, Vec<u8>)> {
    assert_eq!(&content[..16], b"TRELLIS-INSTALL\n");
    fn take<'a>(content: &'a [u8], at: &mut usize, count: usize) -> &'a [u8] {
        *at += count;
        &content[*at - count..*at]
    }
    let mut at = 20;
    let mut entries = Vec::new();
    while at < content.len() {
        let length = u16::from_be_bytes(take(content, &mut at, 2).try_into().unwrap());
        let name = String::from_utf8(take(content, &mut at, length.into()).to_vec()).unwrap();
        let mut bytes = Vec::new();
        loop {
            let length = u32::from_be_bytes(take(content, &mut at, 4).try_into().unwrap());
            if length == 0 {
                break;
            }
            bytes.extend_from_slice(take(content, &mut at, length as usize));
        }
        entries.push((name, bytes));
    }
    entries
}

/// Export content of `entries`, in container format 1.
fn export_content(entries: &[(String, Vec<u8>)]) -> Vec<u8> {
    let mut content = b"TRELLIS-INSTALL\n".to_vec();
    content.extend_from_slice(&1u32.to_be_bytes());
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

/// An export a later release made is refused before the import changes
/// anything, naming both releases, and so is its preview, and so is one an
/// earlier release candidate made. The release's own export imports.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_export_imports_only_into_its_own_release_or_a_later_one() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let directory = tempfile::tempdir().unwrap();
    let ports = reserve(2);
    let (source, _source_broker) =
        started_installation(&directory.path().join("source"), &ports[..4]).await;
    let (target, _target_broker) =
        started_installation(&directory.path().join("target"), &ports[4..]).await;
    let source_store = store_of(&source).await;
    let person = create_user(
        &source_store,
        &administrator_of(&source_store).await,
        crate::clock::unix_now(),
    )
    .await;
    let content = exported(&source).await;
    // The entries of `content` as release `version` writes it.
    let made_by = |version: &str| {
        let mut entries = export_entries(&content);
        let (_, meta) = entries
            .iter_mut()
            .find(|(name, _)| name == "meta.json")
            .unwrap();
        let mut document: serde_json::Value = serde_json::from_slice(meta).unwrap();
        document["trellisVersion"] = serde_json::json!(version);
        *meta = serde_json::to_vec(&document).unwrap();
        entries
    };

    let here = semver::Version::parse(env!("CARGO_PKG_VERSION")).unwrap();
    let later = semver::Version::new(here.major, here.minor + 1, 0).to_string();
    let newer = export_content(&made_by(&later));
    for check in [true, false] {
        let refused = crate::platform::import_installation(
            &target,
            &mut std::io::Cursor::new(&newer),
            check,
            false,
        )
        .await
        .unwrap_err()
        .to_string();
        assert!(
            refused.contains(&format!(
                "made by Trellis {later}, and this is Trellis {here}; import it into Trellis \
                {later} or later"
            )),
            "{refused}"
        );
    }
    assert!(!has_user(&target, &person).await);

    // An earlier release candidate's export is refused the same way, naming
    // the release that made it: release candidates import only their own.
    let earlier = "0.100.0-rc.55";
    let candidate = export_content(&made_by(earlier));
    for check in [true, false] {
        let refused = crate::platform::import_installation(
            &target,
            &mut std::io::Cursor::new(&candidate),
            check,
            false,
        )
        .await
        .unwrap_err()
        .to_string();
        assert!(
            refused.contains(&format!(
                "made by Trellis {earlier}, a release candidate before this Trellis {here}; \
                release candidates don't import each other's exports"
            )),
            "{refused}"
        );
    }
    assert!(!has_user(&target, &person).await);

    // The export as its own release made it imports.
    let report = crate::platform::import_installation(
        &target,
        &mut std::io::Cursor::new(&content),
        false,
        false,
    )
    .await
    .unwrap();
    assert_eq!(report["source"]["trellisVersion"], here.to_string());
    assert!(has_user(&target, &person).await);
}

/// JetStream of the installation `config`'s broker, as Trellis's own user.
async fn jetstream_of(config: &crate::RuntimeConfig) -> async_nats::jetstream::Context {
    async_nats::jetstream::new(crate::backup::connect(config).await.unwrap())
}

/// Whether the broker behind `jetstream` has the State bucket's stream.
async fn has_state_bucket(jetstream: &async_nats::jetstream::Context) -> bool {
    jetstream.get_stream("KV_trellis_state").await.is_ok()
}

/// A person on the stopped installation `config` with a State resource
/// registered through an app and a value kept in it, as the State API keeps
/// one. Returns the person and the value.
async fn person_with_state(config: &crate::RuntimeConfig) -> (String, Vec<u8>) {
    let store = store_of(config).await;
    let now = crate::clock::unix_now();
    let admin = administrator_of(&store).await;
    let person = create_user(&store, &admin, now).await;
    let binding = trellis_protocol::SessionBinding::Native {
        client_id: "moving-app".into(),
        durable_dpop_jkt: "moving-key".into(),
    };
    let input = trellis_runtime_apis::types::StateRegisterRequest {
        resource_name: "settings".to_owned().into(),
        representation: trellis_runtime_apis::types::StateRepresentation {
            version: 1.into(),
            schema: trellis_runtime_apis::types::Bytes(br#"{"type":"object"}"#.to_vec()),
            extra: Default::default(),
        },
        accepts: vec![],
        expected_revision: "0".to_owned().into(),
        idempotency_key: trellis_protocol::model::IdKind::IdempotencyKey
            .generate()
            .parse()
            .unwrap(),
        extra: Default::default(),
    };
    store
        .register_state(&person, &binding, &input, now)
        .await
        .unwrap()
        .unwrap();
    let (resource, _) =
        PostgresAuthorizationStore::state_namespace(&person, &binding, "settings").unwrap();
    let key: String = sqlx::query_scalar(
        "SELECT physical_id FROM trellis_platform.resources WHERE resource_id = $1",
    )
    .bind(&resource)
    .fetch_one(store.pool())
    .await
    .unwrap();
    let value = br#"{"value":"kept","representationVersion":1}"#.to_vec();
    crate::platform::state::open_store(&jetstream_of(config).await, config.jetstream_replicas())
        .await
        .unwrap()
        .put(&key, value.clone().into())
        .await
        .unwrap();
    (person, value)
}

/// State moves only from and into a bucket that keeps it. With State
/// registered and its bucket gone from the broker, an export fails instead
/// of writing the values as missing, and makes no bucket. An import into
/// a bucket that expires values refuses before it changes anything, and
/// into one that keeps them writes the value.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn state_moves_only_from_and_into_a_bucket_that_keeps_it() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let directory = tempfile::tempdir().unwrap();
    let ports = reserve(2);
    let (source, _source_broker) =
        started_installation(&directory.path().join("source"), &ports[..4]).await;
    let (target, _target_broker) =
        started_installation(&directory.path().join("target"), &ports[4..]).await;
    let (person, value) = person_with_state(&source).await;
    let content = exported(&source).await;

    let source_jetstream = jetstream_of(&source).await;
    source_jetstream
        .delete_stream("KV_trellis_state")
        .await
        .unwrap();
    let mut written = Vec::new();
    let refused = crate::platform::export_installation(&source, &mut written).await;
    assert!(
        matches!(refused, Err(crate::RuntimeError::Platform(_))),
        "{refused:?}"
    );
    assert!(!has_state_bucket(&source_jetstream).await);

    let target_jetstream = jetstream_of(&target).await;
    target_jetstream
        .delete_stream("KV_trellis_state")
        .await
        .expect("a server that answered ready made State's bucket");
    let expiring = target_jetstream
        .create_key_value(async_nats::jetstream::kv::Config {
            bucket: "trellis_state".into(),
            max_age: Duration::from_secs(3600),
            ..Default::default()
        })
        .await
        .unwrap();
    let refused = crate::platform::import_installation(
        &target,
        &mut std::io::Cursor::new(&content),
        false,
        false,
    )
    .await;
    assert!(
        matches!(refused, Err(crate::RuntimeError::Platform(_))),
        "{refused:?}"
    );
    assert!(!has_user(&target, &person).await);
    assert_eq!(expiring.status().await.unwrap().values(), 0);

    target_jetstream
        .delete_stream("KV_trellis_state")
        .await
        .unwrap();
    let report = crate::platform::import_installation(
        &target,
        &mut std::io::Cursor::new(&content),
        false,
        false,
    )
    .await
    .unwrap();
    assert!(has_user(&target, &person).await);
    let kept = crate::platform::state::existing_store(&target_jetstream)
        .await
        .unwrap()
        .unwrap();
    let mut keys = kept.keys().await.unwrap();
    let key = futures_util::StreamExt::next(&mut keys)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        kept.get(&key).await.unwrap().as_deref(),
        Some(value.as_slice()),
        "{report}"
    );
}

// ---------------------------------------------------------------------------
// What an import decides, at the Auth transaction an import runs: the
// records an export reads from one installation's database, applied to
// another's.

use super::super::installation_export::{apply, read_records, Outcome, Received};

/// The Auth storage over `store`, sealing secrets with `key`.
async fn sealed(store: &Arc<PostgresAuthorizationStore>, key: u8) -> OAuthStorage {
    OAuthStorage::open(Arc::clone(store), &[key; 32])
        .await
        .unwrap()
}

/// Another installation, set up with nothing but its own administrator and
/// the fixture's API, whose `documents.read` capability tells people
/// `read_grants`.
async fn destination(read_grants: &str) -> (tempfile::TempDir, OAuthStorage, String) {
    let directory = tempfile::tempdir().unwrap();
    let store = Arc::new(open(&directory, SigningKey::from_bytes(&[43; 32])).await);
    store.initialize_issuer(NOW).await.unwrap();
    let admin = store
        .initialize_administrator(
            "admin",
            Some("a strong bootstrap password"),
            None,
            None,
            NOW,
        )
        .await
        .unwrap()
        .principal_id;
    accept(
        &store,
        &admin,
        &SOURCE.replace("Sees contents.", read_grants),
        false,
        NOW,
    )
    .await;
    (directory, sealed(&store, 8).await, admin)
}

/// What an export of `source` carries, as an import receives it.
async fn exported_records(source: &OAuthStorage, now: i64) -> Received {
    let records = source
        .authority
        .transaction("test_read_records", |tx| {
            Box::pin(async move { read_records(tx.conn(), source, now).await })
        })
        .await
        .unwrap();
    Received {
        meta: serde_json::json!({}),
        records: records
            .into_iter()
            .map(|(kind, records)| (kind.to_owned(), records))
            .collect(),
        bundles: Vec::new(),
    }
}

/// `received` imported into `destination`.
async fn imported(destination: &OAuthStorage, received: &Received) -> Outcome {
    destination
        .authority
        .transaction("test_apply_import", |tx| {
            Box::pin(async move { apply(tx, destination, received, &[], NOW).await })
        })
        .await
        .unwrap()
}

/// Whether `outcome` skipped a record of `kind` for `id`.
fn skipped(outcome: &Outcome, kind: &str, id: &str) -> bool {
    outcome
        .skipped
        .iter()
        .any(|item| item["kind"] == kind && item["id"] == id)
}

/// Registers an OIDC provider for `issuer` on `store`, as `admin`.
async fn provider(store: &PostgresAuthorizationStore, admin: &str, issuer: &str) -> String {
    let registration = super::super::lifecycle::OidcProviderRegistration {
        provider_id: trellis_protocol::model::IdKind::OidcProvider.generate(),
        issuer: issuer.into(),
        display_name: "Company identity".into(),
        client_id: "trellis".into(),
        sealed_client_secret: None,
        issuer_certificate: None,
        config: serde_json::json!({ "scopes": [] }),
        claim_freshness_seconds: 300,
        expected_revision: 0,
    };
    let identity = mutation(admin, &registration);
    store
        .transaction("test_register_oidc_provider", |tx| {
            let registration = &registration;
            let identity = &identity;
            Box::pin(async move {
                store
                    .register_oidc_provider_in_transaction(tx, identity, registration, NOW)
                    .await
            })
        })
        .await
        .unwrap();
    registration.provider_id
}

#[tokio::test]
async fn account_confirmation_follows_the_export_including_older_sign_in_settings() {
    use super::super::sign_in;

    let (_source_dir, source, admin) = destination("Sees contents.").await;
    let (_target_dir, target, _) = destination("Sees contents.").await;
    let original = exported_records(&source, NOW).await;
    let update = serde_json::from_value(serde_json::json!({
        "expectedRevision": "1",
        "localUsers": true,
        "localSignUp": false,
        "passwordMinLength": 8,
        "skipAccountConfirmation": true,
        "idempotencyKey": trellis_protocol::model::IdKind::IdempotencyKey.generate(),
    }))
    .unwrap();
    sign_in::update(&source.authority, &mutation(&admin, &update), &update, NOW)
        .await
        .unwrap();
    let changed = exported_records(&source, NOW).await;
    for (records, skip) in [(&changed, true), (&original, false)] {
        imported(&target, records).await;
        let mut conn = target.authority.pool().acquire().await.unwrap();
        let settings = sign_in::read(&mut conn).await.unwrap();
        assert_eq!(settings.extra["skipAccountConfirmation"], skip);
    }
}

/// An OIDC role mapping moves through its provider whatever state the
/// provider is in: one through a provider disabled on the old installation
/// arrives with its role, and the provider arrives disabled, as it was. Only
/// a mapping through a provider the old installation deleted, which the
/// export does not have, stays behind and is reported.
#[tokio::test]
async fn role_mappings_move_through_disabled_providers() {
    let f = fixture().await;
    let switched_off = provider(&f.store, &f.admin, "https://disabled.example.com/").await;
    let gone = provider(&f.store, &f.admin, "https://deleted.example.com/").await;
    let role = trellis_protocol::model::IdKind::Role.generate();
    policy(
        &f.store,
        &f.admin,
        PolicyMutation::RolePut {
            role_id: role.clone(),
            expected_revision: 0,
            title: "Readers".into(),
            description: "Read documents.".into(),
            capabilities: vec![f.read.clone()],
        },
        NOW,
    )
    .await;
    let mut mappings = Vec::new();
    for provider in [&switched_off, &gone] {
        let mapping = trellis_protocol::model::IdKind::OidcRoleMapping.generate();
        policy(
            &f.store,
            &f.admin,
            PolicyMutation::OidcMappingPut {
                mapping_id: mapping.clone(),
                provider_id: provider.clone(),
                claim_name: "/groups".into(),
                claim_value: "readers".into(),
                role_ids: vec![role.clone()],
                expected_revision: 0,
            },
            NOW,
        )
        .await;
        mappings.push(mapping);
    }
    for (provider, delete) in [(&switched_off, false), (&gone, true)] {
        let request = trellis_runtime_apis::__types::trellis::AuthOIDCProviderMutationRequest {
            provider_id: provider.parse().unwrap(),
            expected_revision: trellis_runtime_apis::__types::trellis::AuthRevision(1.into()),
            idempotency_key: trellis_protocol::model::Ulid::generate_for(
                trellis_protocol::model::IdKind::IdempotencyKey,
            )
            .into(),
            extra: Default::default(),
        };
        let identity = mutation(&f.admin, &request);
        if delete {
            super::super::rpc_users::delete_provider(&f.store, &identity, &request, NOW).await
        } else {
            super::super::rpc_users::disable_provider(&f.store, &identity, &request, NOW).await
        }
        .unwrap();
    }

    let source = sealed(&f.store, 7).await;
    let (_directory, target, _) = destination("Sees contents.").await;
    let outcome = imported(&target, &exported_records(&source, NOW).await).await;

    let state: String = sqlx::query_scalar(
        "SELECT state FROM trellis_platform.oidc_providers WHERE provider_id = $1",
    )
    .bind(&switched_off)
    .fetch_one(target.authority.pool())
    .await
    .unwrap();
    assert_eq!(state, "disabled");
    let all_mappings: Vec<serde_json::Value> =
        sqlx::query_scalar("SELECT role_mappings_json FROM trellis_platform.oidc_providers")
            .fetch_all(target.authority.pool())
            .await
            .unwrap();
    let mapped = |mapping: &str| -> usize {
        all_mappings
            .iter()
            .filter_map(|value| value.as_array())
            .flatten()
            .filter(|entry| {
                entry
                    .get("mappingId")
                    .or_else(|| entry.get("mapping_id"))
                    .and_then(|v| v.as_str())
                    == Some(mapping)
            })
            .filter(|entry| {
                entry
                    .get("roles")
                    .or_else(|| entry.get("roleIds"))
                    .and_then(|v| v.as_array())
                    .is_some_and(|roles| {
                        roles.iter().any(|r| {
                            r.as_str() == Some(role.as_str())
                                || r.get("roleId").and_then(|v| v.as_str()) == Some(role.as_str())
                        })
                    })
            })
            .count()
    };
    assert_eq!(mapped(&mappings[0]), 1);
    assert!(
        !skipped(&outcome, "oidcRoleMapping", &mappings[0]),
        "{:?}",
        outcome.skipped
    );
    assert_eq!(mapped(&mappings[1]), 0);
    assert!(
        skipped(&outcome, "oidcRoleMapping", &mappings[1]),
        "{:?}",
        outcome.skipped
    );
}

/// Only access the old installation still honours moves. A grant or a role
/// assignment that had expired by the time of the export, and a grant or a
/// role's capability that the old catalog no longer has, stay behind, even
/// where the new installation's catalog has that capability: the import
/// cannot bring back what the old installation no longer gives.
#[tokio::test]
async fn only_access_the_source_still_honours_moves() {
    let f = fixture().await;
    let later = create_user(&f.store, &f.admin, NOW).await;
    let member = create_user(&f.store, &f.admin, NOW).await;
    policy(
        &f.store,
        &f.admin,
        PolicyMutation::CapabilityGrant {
            principal_id: later.clone(),
            capability_id: f.read.clone(),
            expected_revision: 0,
            expires_at: Some(NOW + 10),
        },
        NOW,
    )
    .await;
    let role = trellis_protocol::model::IdKind::Role.generate();
    policy(
        &f.store,
        &f.admin,
        PolicyMutation::RolePut {
            role_id: role.clone(),
            expected_revision: 0,
            title: "Editors".into(),
            description: "Read and write documents.".into(),
            capabilities: vec![f.read.clone(), f.write.clone()],
        },
        NOW,
    )
    .await;
    for (principal, expires_at) in [(&f.principal, None), (&member, Some(NOW + 10))] {
        policy(
            &f.store,
            &f.admin,
            PolicyMutation::RoleAssign {
                principal_id: principal.clone(),
                role_id: role.clone(),
                expected_revision: 0,
                expires_at,
            },
            NOW,
        )
        .await;
    }
    // The old installation's next build of the API no longer has
    // `documents.write`; grants and role capabilities that name it remain
    // in its database, but nothing honours them.
    let narrowed = SOURCE
        .replace(
            r#"  capability documents.write { title "Write"; description "Write documents."; grants "Changes contents."; allows { rpc Put; } }
"#,
            "",
        )
        .replace(" capability documents.write;", "");
    assert_ne!(narrowed, SOURCE);
    accept(&f.store, &f.admin, &narrowed, true, NOW + 1).await;

    let source = sealed(&f.store, 7).await;
    let (_directory, target, _) = destination("Sees contents.").await;
    let outcome = imported(&target, &exported_records(&source, NOW + 20).await).await;
    assert!(
        outcome
            .created
            .iter()
            .any(|item| item["kind"] == "user" && item["id"] == f.principal.as_str()),
        "{:?}",
        outcome.created
    );
    let granted = |principal: &str, capability: &str| {
        let pool = target.authority.pool().clone();
        let principal = principal.to_owned();
        let capability = capability.to_owned();
        async move {
            sqlx::query_scalar::<_, bool>(
                "SELECT EXISTS(SELECT 1 FROM trellis_platform.direct_capabilities \
                 WHERE principal_id = $1 AND capability_id = $2)",
            )
            .bind(&principal)
            .bind(&capability)
            .fetch_one(&pool)
            .await
            .unwrap()
        }
    };
    assert!(granted(&f.principal, &f.read).await);
    assert!(!granted(&f.principal, &f.write).await);
    assert!(!granted(&later, &f.read).await);
    let role_gives: Vec<String> = sqlx::query_scalar(
        "SELECT cap FROM trellis_platform.roles r, unnest(r.capability_ids) AS cap \
         WHERE r.role_id = $1 AND r.state = 'active' ORDER BY cap",
    )
    .bind(&role)
    .fetch_all(target.authority.pool())
    .await
    .unwrap();
    assert_eq!(role_gives, vec![f.read.clone()]);
    let holds_role = |principal: &str| {
        let pool = target.authority.pool().clone();
        let principal = principal.to_owned();
        let role = role.clone();
        async move {
            sqlx::query_scalar::<_, bool>(
                "SELECT EXISTS(SELECT 1 FROM trellis_platform.role_assignments \
                 WHERE principal_id = $1 AND role_id = $2)",
            )
            .bind(&principal)
            .bind(&role)
            .fetch_one(&pool)
            .await
            .unwrap()
        }
    };
    assert!(holds_role(&f.principal).await);
    assert!(!holds_role(&member).await);
}

/// Consent follows what a capability grants. A person's remembered answer
/// to an app moves for a capability the new installation describes as the
/// old one did; where the new installation's wording of what it grants
/// differs, the answer stays behind, reported, and the person is asked
/// again there.
#[tokio::test]
async fn consent_moves_only_where_the_new_installation_asks_the_same() {
    let f = fixture().await;
    let source = sealed(&f.store, 7).await;
    let (_directory, target, _) = destination("Sees and copies contents.").await;
    let outcome = imported(&target, &exported_records(&source, NOW).await).await;

    let remembered = |capability: &str| {
        let pool = target.authority.pool().clone();
        let principal = f.principal.clone();
        let capability = capability.to_owned();
        async move {
            sqlx::query_scalar::<_, bool>(
                "SELECT EXISTS(SELECT 1 FROM trellis_platform.remembered_consent \
                 WHERE principal_id = $1 AND client_id = 'native-client' AND capability_id = $2)",
            )
            .bind(&principal)
            .bind(&capability)
            .fetch_one(&pool)
            .await
            .unwrap()
        }
    };
    assert!(remembered(&f.write).await);
    assert!(!remembered(&f.read).await);
    assert!(
        skipped(
            &outcome,
            "consent",
            &format!("{}/native-client/{}", f.principal, f.read)
        ),
        "{:?}",
        outcome.skipped
    );
}

/// An export whose documents are not what this release writes is refused,
/// by the preview and the import alike, with an error naming the entry and
/// the field, and nothing of it arrives: a field, a record kind or an entry
/// it does not write, a document that is not an object, a record part that
/// should be an object, and a State declaration that is not one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_misshapen_export_is_refused_naming_where() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let directory = tempfile::tempdir().unwrap();
    let ports = reserve(2);
    let (source, _source_broker) =
        started_installation(&directory.path().join("source"), &ports[..4]).await;
    let (target, _target_broker) =
        started_installation(&directory.path().join("target"), &ports[4..]).await;
    let source_store = store_of(&source).await;
    let person = create_user(
        &source_store,
        &administrator_of(&source_store).await,
        crate::clock::unix_now(),
    )
    .await;
    let entries = export_entries(&exported(&source).await);
    // The export's entries with `entry` replaced by `document`.
    let changed = |entry: &str, document: serde_json::Value| {
        let mut entries = entries.clone();
        match entries.iter_mut().find(|(name, _)| name == entry) {
            Some((_, bytes)) => *bytes = serde_json::to_vec(&document).unwrap(),
            None => entries.push((entry.to_owned(), serde_json::to_vec(&document).unwrap())),
        }
        export_content(&entries)
    };
    let mut users: serde_json::Value = serde_json::from_slice(
        &entries
            .iter()
            .find(|(name, _)| name == "records/users.json")
            .unwrap()
            .1,
    )
    .unwrap();
    let mut unread = users.clone();
    for user in users["records"].as_array_mut().unwrap() {
        user["profile"] = serde_json::json!("a profile");
    }
    for user in unread["records"].as_array_mut().unwrap() {
        user["profile"]["dropped_column"] = serde_json::json!("unread");
    }
    let state = serde_json::json!({ "kind": "state", "format": 1, "records": [{
        "owner": "user", "userId": person, "namespace": "app", "name": "notes",
        "declaration": "not a declaration", "revision": 1,
    }]});
    for (content, names) in [
        // What this release does not write: a field, a record kind and an
        // entry.
        (
            changed("records/users.json", unread),
            "records/users.json: field profile.dropped_column of a users record",
        ),
        (
            changed(
                "records/droppedThings.json",
                serde_json::json!({ "kind": "droppedThings", "format": 1, "records": [{}] }),
            ),
            "it has droppedThings records, which no Trellis writes",
        ),
        (
            changed("notes/readme.json", serde_json::json!({})),
            "it has an entry notes/readme.json no Trellis writes",
        ),
        (
            changed("records/users.json", serde_json::json!([])),
            "records/users.json is not a JSON object",
        ),
        (
            changed("records/users.json", users),
            "records/users.json: field profile of a users record",
        ),
        (
            changed("records/state.json", state),
            "records/state.json: field declaration of a state record",
        ),
    ] {
        for check in [true, false] {
            let refused = crate::platform::import_installation(
                &target,
                &mut std::io::Cursor::new(&content),
                check,
                false,
            )
            .await;
            let named = matches!(
                &refused,
                Err(crate::RuntimeError::Platform(error)) if error.contains(names)
            );
            assert!(named, "{refused:?}");
        }
        assert!(!has_user(&target, &person).await);
    }
}

#[tokio::test]
async fn http_bridge_import_requires_cutover_and_keeps_owner_and_receiver_keys() {
    use base64::{engine::general_purpose::STANDARD, Engine};
    use serde_json::json;
    use trellis_protocol::model::IdKind;
    let f = fixture().await;
    let source = sealed(&f.store, 7).await;
    let (_dir, target, admin) = destination("Sees contents.").await;
    let declared = SOURCE.replace(
        "\n rpc Get",
        "\n event Saved { payload Document; }\n rpc Get",
    );
    accept(&f.store, &f.admin, &declared, false, NOW).await;
    accept(&target.authority, &admin, &declared, false, NOW).await;
    let package = evidence(&format!(
        r#"{declared}
        http Library@v1 {{
          title "Library";
          description "Books";
          post "/find" {{ rpc documents.Get; }}
          hook Changes {{ event documents.Saved; }}
        }}"#
    ));
    let graph = trellis_idl::compile_evidence(package.clone()).unwrap();
    let api = graph
        .root_package()
        .http_apis()
        .keys()
        .next()
        .unwrap()
        .as_str();
    let owner = IdKind::ServiceAccount.generate();
    let key = IdKind::HttpKey.generate();
    let hook = IdKind::HookSubscription.generate();
    let mount = IdKind::HttpMount.generate();
    let tid = f.store.tenant_id();
    let mut config = exported_records(&source, NOW).await;
    let (generation, consent): (i64, i64) = sqlx::query_as(
        "SELECT identity_generation,consent_revision FROM trellis_platform.capability_identities
         WHERE tenant_id=$1 AND capability_id=$2 AND state='active'",
    )
    .bind(tid)
    .bind(&f.read)
    .fetch_one(f.store.pool())
    .await
    .unwrap();
    let builtin = "trellis.auth.v1:users.read";
    let (identity, revision, grants): (i64, i64, String) = sqlx::query_as(
        "SELECT identity_generation,consent_revision,grants FROM trellis_platform.capability_identities
         WHERE tenant_id='system' AND capability_id=$1 AND state='active'",
    )
    .bind(builtin)
    .fetch_one(f.store.pool())
    .await
    .unwrap();
    config.records.insert(
        "serviceAccounts".into(),
        vec![json!({
            "tenant_id": tid,
            "principal_id": owner,
            "state": "active",
            "service_account_name": "Catalog",
            "version": 1,
            "created_at": NOW,
            "grants": [{"grant_id": IdKind::Grant.generate(),
            "capability_id": f.read,
            "generation": generation,
            "grants": "Sees contents."}, {
            "grant_id": IdKind::Grant.generate(),
            "capability_id": builtin,
            "generation": identity,
            "grants": grants}]
        })],
    );
    config.records.insert(
        "httpApis".into(),
        vec![json!({
            "tenant_id": tid,
            "api_id": api,
            "generation": 1,
            "revision": 1,
            "revisions": [{"revision": 1,
            "evidence": serde_json::to_string(&package).unwrap(),
            "accepted_at": NOW}]
        })],
    );
    config.records.insert(
        "httpMounts".into(),
        vec![json!({
            "tenant_id": tid,
            "mount_id": mount,
            "api_id": api,
            "generation": 1,
            "revision": 1,
            "segment": "library",
            "starts_enabled": true,
            "origins": [],
            "version": 1,
            "anonymous_principals": {},
            "control_projections": {}
        })],
    );
    let verifier = super::super::postgres::text_digest(
        &trellis_protocol::model::TokenKind::HttpBearer
            .generate()
            .unwrap(),
    );
    config.records.insert(
        "httpKeys".into(),
        vec![json!({
            "tenant_id": tid,
            "key_id": key,
            "owner_id": owner,
            "name": "Reader",
            "verifier": verifier,
            "version": 1,
            "approved_at": NOW,
            "apis": [{"api_id": api,
            "generation": 1}],
            "approvals": [{"capability_id": f.read,
            "identity_generation": generation,
            "consent_revision": consent,
            "grants": "Sees contents."}, {
            "capability_id": builtin,
            "identity_generation": identity,
            "consent_revision": revision,
            "grants": grants}]
        })],
    );
    config.records.insert(
        "hookSubscriptions".into(),
        vec![json!({
            "tenant_id": tid,
            "subscription_id": hook,
            "api_id": api,
            "generation": 1,
            "revision": 1,
            "hook": "Changes",
            "filters": {},
            "url": "https://library.invalid",
            "secret": STANDARD.encode([7;32]),
            "version": 1,
            "created_at": NOW
        })],
    );
    let first = imported(&source, &config).await;
    assert!(
        !skipped(&first, "hookSubscriptions", &hook),
        "{:?}",
        first.skipped
    );
    let transferred = exported_records(&source, NOW).await;
    let report = imported(&target, &transferred).await;
    assert!(!skipped(&report, "httpKeys", &key), "{:?}", report.skipped);
    let (who, pending, enabled, suspended, sealed): (String, bool, bool, bool, Vec<u8>) =
        sqlx::query_as("SELECT owner_id,pending_import,m.enabled,s.suspended,s.sealed_secret
                        FROM trellis_platform.http_keys k JOIN trellis_platform.http_key_apis a USING(tenant_id,
                          key_id)
                        JOIN trellis_platform.http_mounts m USING(tenant_id,api_id,generation)
                        JOIN trellis_platform.hook_destinations s USING(tenant_id,api_id,generation)
                        JOIN trellis_platform.http_approvals c ON c.tenant_id=k.tenant_id AND c.key_id=k.key_id
                        WHERE k.verifier=$1 AND m.mount_id=$2 AND s.subscription_id=$3 AND c.capability_id=$4")
            .bind(&verifier)
            .bind(&mount)
            .bind(&hook)
            .bind(builtin)
            .fetch_one(target.authority.pool())
            .await
            .unwrap();
    assert_eq!(who, owner);
    assert!(pending && !enabled && suspended);
    assert_eq!(
        target
            .authority
            .unseal_bytes("outgoing", &hook, &sealed)
            .unwrap(),
        [7; 32]
    );
    let conflicts = imported(&target, &transferred).await;
    assert!(skipped(&conflicts, "httpKeys", &key));
}
