//! Resource lifecycle at the real PostgreSQL and JetStream boundaries.
use super::super::tests::{fixture, mutation, open_on_pool, NOW};
use super::*;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use ed25519_dalek::SigningKey;

async fn delay_request(
    port: u16,
    target: String,
) -> (
    async_nats::Client,
    tokio::sync::oneshot::Receiver<()>,
    tokio::sync::oneshot::Sender<()>,
    tokio::task::JoinHandle<()>,
) {
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt};
    let proxy = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy_port = proxy.local_addr().unwrap().port();
    let (arrived, pending) = tokio::sync::oneshot::channel();
    let (release, resume) = tokio::sync::oneshot::channel();
    let forwarding = tokio::spawn(async move {
        let (client, _) = proxy.accept().await.unwrap();
        let broker = tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .unwrap();
        let (client_read, mut client_write) = client.into_split();
        let (mut broker_read, mut broker_write) = broker.into_split();
        let inbound = tokio::spawn(async move {
            let _ = tokio::io::copy(&mut broker_read, &mut client_write).await;
        });
        let mut read = tokio::io::BufReader::new(client_read);
        let mut arrived = Some(arrived);
        let mut resume = Some(resume);
        loop {
            let mut line = String::new();
            if read.read_line(&mut line).await.unwrap() == 0 {
                break;
            }
            let words: Vec<_> = line.split_whitespace().collect();
            let mut payload = Vec::new();
            if matches!(words.first(), Some(&"PUB") | Some(&"HPUB")) {
                payload.resize(words.last().unwrap().parse::<usize>().unwrap() + 2, 0);
                read.read_exact(&mut payload).await.unwrap();
                if words[1] == target && arrived.is_some() {
                    arrived.take().unwrap().send(()).unwrap();
                    resume.take().unwrap().await.unwrap();
                }
            }
            broker_write.write_all(line.as_bytes()).await.unwrap();
            broker_write.write_all(&payload).await.unwrap();
        }
        inbound.abort();
    });
    (
        async_nats::connect(format!("nats://127.0.0.1:{proxy_port}"))
            .await
            .unwrap(),
        pending,
        release,
        forwarding,
    )
}

// Compile a native package input, never a handwritten wire schema or resource DTO.
fn evidence(source: String) -> trellis_idl::PackageEvidence {
    super::super::tests::package_evidence("trellis", &source)
}

#[tokio::test]
async fn detached_state_retains_values_and_delayed_destroy_cannot_erase_replacement() {
    use std::time::Duration;
    use tokio::io::AsyncBufReadExt;
    use trellis_runtime_apis::participants::trellis_platform::Participant;
    let f = fixture().await;
    f.store
        .initialize_builtin_provider::<Participant>(&URL_SAFE_NO_PAD.encode([91; 32]), NOW)
        .await
        .unwrap();
    let package: trellis_idl::PackageEvidence =
        serde_json::from_value(serde_json::to_value(Participant::package_evidence()).unwrap())
            .unwrap();
    let source = package.packages[0].source.clone();
    let package = evidence(format!(
        "{source}\nmodel RemovalValue {{ value: string; }} device RemovalDevice \
        {{ state saved {{ title \"Saved\"; description \"Retained device \
        data\"; schema RemovalValue; version 1; }} }}"
    ));
    let create: AuthDeploymentCreateRequest = serde_json::from_value(serde_json::json!({
        "packageEvidence":package,
        "participantId":"trellis.RemovalDevice",
        "kind":"device",
        "title":"State removal",
        "idempotencyKey":trellis_protocol::model::IdKind::IdempotencyKey.generate()
    }))
    .unwrap();
    let store =
        Arc::new(open_on_pool(f.store.pool().clone(), SigningKey::from_bytes(&[42; 32]), 1).await);
    let deployment = super::super::rpc_deployments::create_deployment(
        &store,
        &mutation(&f.admin, &create),
        &create,
        NOW,
    )
    .await
    .unwrap()
    .deployment
    .deployment_id
    .to_string();
    let provision:AuthInstanceProvisionRequest=serde_json::from_value(serde_json::json!({
        "deploymentId":deployment,
        "identityPublicKey":URL_SAFE_NO_PAD.encode(SigningKey::from_bytes(&[92;32]).verifying_key().as_bytes()),
        "title":"Device",
        "idempotencyKey":trellis_protocol::model::IdKind::IdempotencyKey.generate()
    })).unwrap();
    super::super::rpc_deployments::provision_instance(
        &store,
        &mutation(&f.admin, &provision),
        &provision,
        "device",
        NOW,
    )
    .await
    .unwrap();
    let directory = tempfile::tempdir().unwrap();
    // Held until the broker's listener is up; see ReservedPort.
    let reservation = trellis_local_nats::ReservedPort::reserve().unwrap();
    let port = reservation.port();
    let mut server = tokio::process::Command::new(
        std::env::var_os("TRELLIS_NATS_SERVER_BIN").unwrap_or_else(|| "nats-server".into()),
    )
    .args(["-js", "-a", "127.0.0.1", "-p", &port.to_string(), "-sd"])
    .arg(directory.path())
    .stdout(std::process::Stdio::null())
    .stderr(std::process::Stdio::piped())
    .kill_on_drop(true)
    .spawn()
    .unwrap();
    let mut logs = tokio::io::BufReader::new(server.stderr.take().unwrap()).lines();
    tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(line) = logs.next_line().await.unwrap() {
            if line.contains("Server is ready") {
                return;
            }
        }
        panic!("NATS exited before readiness");
    })
    .await
    .unwrap();
    let nats = async_nats::connect(format!("nats://127.0.0.1:{port}"))
        .await
        .unwrap();
    let js = async_nats::jetstream::new(nats.clone());
    let state = js
        .create_key_value(async_nats::jetstream::kv::Config {
            bucket: "trellis_state".into(),
            description: crate::platform::state::OWNERSHIP_MARKER.into(),
            ..Default::default()
        })
        .await
        .unwrap();
    let bindings = super::super::resources::materialize_native_kv(&store, &nats, &deployment, NOW)
        .await
        .unwrap();
    let id = &bindings.state["saved"];
    let physical: String = sqlx::query_scalar(
        "SELECT physical_id FROM trellis_platform.resources WHERE resource_id = $1",
    )
    .bind(id)
    .fetch_one(store.pool())
    .await
    .unwrap();
    for key in [
        format!("{physical}.device-a"),
        format!("{physical}.device-b"),
        "unrelated.allocation.device".into(),
    ] {
        state.put(key, b"retained".as_slice().into()).await.unwrap();
    }
    // Omission and approved reattachment retain both device namespaces.
    store
        .transaction("test_detach_state_1", |tx| {
            let deployment = &deployment;
            Box::pin(async move {
                super::super::resources::detach_deployment_resources(
                    tx.conn(),
                    deployment,
                    &Default::default(),
                    NOW + 1,
                )
                .await
            })
        })
        .await
        .unwrap();
    assert_eq!(
        state
            .get(format!("{physical}.device-a"))
            .await
            .unwrap()
            .unwrap()
            .as_ref(),
        b"retained"
    );
    super::super::resources::materialize_native_kv(&store, &nats, &deployment, NOW + 2)
        .await
        .unwrap();
    assert_eq!(
        state
            .get(format!("{physical}.device-b"))
            .await
            .unwrap()
            .unwrap()
            .as_ref(),
        b"retained"
    );
    store
        .transaction("test_detach_state_2", |tx| {
            let deployment = &deployment;
            Box::pin(async move {
                super::super::resources::detach_deployment_resources(
                    tx.conn(),
                    deployment,
                    &Default::default(),
                    NOW + 3,
                )
                .await
            })
        })
        .await
        .unwrap();
    let mut conn = store.pool().acquire().await.unwrap();
    let resource = read_resource(&mut conn, store.tenant_id(), id)
        .await
        .unwrap();
    drop(conn);
    let removal = AuthResourceRemoveRequest {
        resource_id: resource.resource_id,
        expected_revision: resource.revision,
        idempotency_key: trellis_protocol::model::Ulid::generate_for(
            trellis_protocol::model::IdKind::IdempotencyKey,
        )
        .into(),
        extra: Default::default(),
    };
    let manual = mutation(&f.admin, &removal);
    let (delayed_nats, pending, release, forwarding) =
        delay_request(port, "$JS.API.STREAM.PURGE.KV_trellis_state".into()).await;
    let delayed_store = store.clone();
    let delayed_manual = manual.clone();
    let delayed_removal = removal.clone();
    let delayed = tokio::spawn(async move {
        remove_resource(
            &delayed_store,
            &delayed_nats,
            &delayed_manual,
            &delayed_removal,
            NOW + 4,
        )
        .await
    });
    tokio::time::timeout(Duration::from_secs(3), pending)
        .await
        .unwrap()
        .unwrap();
    remove_resource(&store, &nats, &manual, &removal, NOW + 35)
        .await
        .unwrap();
    for key in [
        format!("{physical}.device-a"),
        format!("{physical}.device-b"),
    ] {
        assert!(state.get(key).await.unwrap().is_none());
    }
    assert_eq!(
        state
            .get("unrelated.allocation.device")
            .await
            .unwrap()
            .unwrap()
            .as_ref(),
        b"retained"
    );
    super::super::resources::materialize_native_kv(&store, &nats, &deployment, NOW + 36)
        .await
        .unwrap();
    let replacement: String = sqlx::query_scalar(
        "SELECT physical_id FROM trellis_platform.resources WHERE resource_id = $1",
    )
    .bind(id)
    .fetch_one(store.pool())
    .await
    .unwrap();
    state
        .put(
            format!("{replacement}.device-a"),
            b"replacement".as_slice().into(),
        )
        .await
        .unwrap();
    release.send(()).unwrap();
    assert!(tokio::time::timeout(Duration::from_secs(3), delayed)
        .await
        .unwrap()
        .unwrap()
        .is_err());
    assert_eq!(
        state
            .get(format!("{replacement}.device-a"))
            .await
            .unwrap()
            .unwrap()
            .as_ref(),
        b"replacement"
    );
    assert_eq!(
        state
            .get("unrelated.allocation.device")
            .await
            .unwrap()
            .unwrap()
            .as_ref(),
        b"retained"
    );
    forwarding.abort();
    server.kill().await.unwrap();
}

#[tokio::test]
async fn omission_retains_data_and_manual_removal_only_deletes_selected_detached_owned_kv() {
    use std::time::Duration;
    use tokio::io::AsyncBufReadExt;
    use trellis_runtime_apis::participants::trellis_platform::Participant;
    let f = fixture().await;
    let provider = f
        .store
        .initialize_builtin_provider::<Participant>(&URL_SAFE_NO_PAD.encode([71; 32]), NOW)
        .await
        .unwrap();
    let original: trellis_idl::PackageEvidence =
        serde_json::from_value(serde_json::to_value(Participant::package_evidence()).unwrap())
            .unwrap();
    let source = original
        .packages
        .iter()
        .find(|package| package.name == original.root_package)
        .unwrap()
        .source
        .clone();
    let start = source.find("kv connections {").unwrap();
    let mut depth = 0;
    let mut end = start;
    for (offset, byte) in source.as_bytes()[start..].iter().enumerate() {
        match byte {
            b'{' => depth += 1,
            b'}' => {
                depth -= 1;
                if depth == 0 {
                    end = start + offset + 1;
                    break;
                }
            }
            _ => {}
        }
    }
    let omitted = evidence(format!("{}{}", &source[..start], &source[end..]));
    let directory = tempfile::tempdir().unwrap();
    // Held until the broker's listener is up; see ReservedPort.
    let reservation = trellis_local_nats::ReservedPort::reserve().unwrap();
    let port = reservation.port();
    let mut server = tokio::process::Command::new(
        std::env::var_os("TRELLIS_NATS_SERVER_BIN").unwrap_or_else(|| "nats-server".into()),
    )
    .args(["-js", "-a", "127.0.0.1", "-p", &port.to_string(), "-sd"])
    .arg(directory.path())
    .stdout(std::process::Stdio::null())
    .stderr(std::process::Stdio::piped())
    .kill_on_drop(true)
    .spawn()
    .unwrap();
    let mut output = tokio::io::BufReader::new(server.stderr.take().unwrap()).lines();
    tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(line) = output.next_line().await.unwrap() {
            if line.contains("Server is ready") {
                return;
            }
        }
        panic!("NATS exited before readiness");
    })
    .await
    .unwrap();
    let nats = async_nats::connect(format!("nats://127.0.0.1:{port}"))
        .await
        .unwrap();
    let store = f.store;
    let bindings =
        super::super::resources::materialize_native_kv(&store, &nats, &provider.deployment_id, NOW)
            .await
            .unwrap();
    let jetstream = async_nats::jetstream::new(nats.clone());
    let bucket = jetstream
        .get_key_value(&bindings.kv["connections"].bucket)
        .await
        .unwrap();
    bucket
        .put("retained", b"version-a-data".as_slice().into())
        .await
        .unwrap();
    let unrelated = jetstream
        .create_key_value(async_nats::jetstream::kv::Config {
            bucket: "UNRELATED".into(),
            ..Default::default()
        })
        .await
        .unwrap();
    unrelated
        .put("untouched", b"unrelated-data".as_slice().into())
        .await
        .unwrap();
    let query = AuthResourcesListRequest {
        tenant_id: None,
        owner_kind: Some(AuthResourceOwnerKind::Deployment),
        owner_id: Some(provider.deployment_id.parse().unwrap()),
        state: None,
        page: None,
        extra: Default::default(),
    };
    let active = {
        let mut conn = store.pool().acquire().await.unwrap();
        list_resources(&mut conn, store.tenant_id(), &query)
            .await
            .unwrap()
            .items
            .remove(0)
    };
    // Only the staging workspace delegates inspection of its KV bucket.
    sqlx::query(
        "INSERT INTO trellis_platform.tenants (tenant_id, kind, title, created_at, updated_at)
         VALUES ('staging', 'workspace', 'Staging', $1, $1)",
    )
    .bind(NOW)
    .execute(store.pool())
    .await
    .unwrap();
    let inspect = super::super::PolicyMutation::CapabilityGrant {
        principal_id: f.principal.clone(),
        capability_id: Administration::InspectResourceData
            .capability_id()
            .to_owned(),
        expected_revision: 0,
        expires_at: None,
    };
    let grant = mutation(&f.admin, &inspect);
    store
        .transaction("grant_inspection", |tx| {
            let (grant, inspect) = (&grant, &inspect);
            Box::pin(async move {
                super::super::policy::apply_workspace_policy(tx, grant, inspect, NOW, "staging")
                    .await
            })
        })
        .await
        .unwrap();
    let resource_id = URL_SAFE_NO_PAD.encode([27; 32]);
    sqlx::query(
        "INSERT INTO trellis_platform.resources
         (tenant_id, resource_id, allocation_id, owner_kind, owner_id, kind, local_name,
          commitment_json, physical_id, state, binding_revision, revision, created_at, updated_at)
         VALUES ('staging', $1, 'allocation', 'user', $2, 'kv', 'notes', '{}', 'UNRELATED',
                 'ready', 1, 1, $3, $3)",
    )
    .bind(&resource_id)
    .bind(&f.principal)
    .bind(NOW)
    .execute(store.pool())
    .await
    .unwrap();
    let entry = AuthResourceEntryGetRequest {
        tenant_id: None,
        resource_id: resource_id.into(),
        key: "untouched".into(),
        extra: Default::default(),
    };
    let staging = Arc::new(store.for_tenant("staging"));
    let list = AuthResourceEntriesListRequest {
        resource_id: entry.resource_id.clone(),
        tenant_id: None,
        prefix: None,
        cursor: None,
        limit: None,
        extra: Default::default(),
    };
    let entries =
        super::super::resource_inspector::list_entries(&staging, &nats, &f.principal, &list)
            .await
            .unwrap();
    assert_eq!(entries.items[0].key, "untouched");
    let value = super::super::resource_inspector::get_entry(&staging, &nats, &f.principal, &entry)
        .await
        .unwrap();
    assert_eq!(value.text.as_deref(), Some("unrelated-data"));
    assert!(matches!(
        super::super::resource_inspector::get_entry(&store, &nats, &f.principal, &entry).await,
        Err(AuthError::Denied)
    ));

    let detached_query = AuthResourcesListRequest {
        state: Some(AuthResourceState::Detached),
        ..query.clone()
    };
    {
        let mut conn = store.pool().acquire().await.unwrap();
        assert!(
            list_resources(&mut conn, store.tenant_id(), &detached_query)
                .await
                .unwrap()
                .items
                .is_empty()
        );
    }
    let active_remove = AuthResourceRemoveRequest {
        resource_id: active.resource_id.clone(),
        expected_revision: active.revision,
        idempotency_key: trellis_protocol::model::Ulid::generate_for(
            trellis_protocol::model::IdKind::IdempotencyKey,
        )
        .into(),
        extra: Default::default(),
    };
    assert!(matches!(
        remove_resource(
            &store,
            &nats,
            &mutation(&f.admin, &active_remove),
            &active_remove,
            NOW
        )
        .await,
        Err(AuthError::Invalid(message))
            if message.ends_with("only a detached resource can be removed")
    ));
    // Apply a new native participant version which omits the allocation.
    let current = {
        let mut conn = store.pool().acquire().await.unwrap();
        super::super::rpc_deployments::read_deployment(&mut conn, &provider.deployment_id)
            .await
            .unwrap()
    };
    let apply = AuthDeploymentApplyRequest {
        acknowledge_shared_apis: None,
        acknowledge_unauthenticated_webhooks: None,
        deployment_id: current.deployment_id,
        expected_revision: current.revision,
        package_evidence: serde_json::from_value(serde_json::to_value(&omitted).unwrap()).unwrap(),
        idempotency_key: trellis_protocol::model::Ulid::generate_for(
            trellis_protocol::model::IdKind::IdempotencyKey,
        )
        .into(),
        extra: Default::default(),
    };
    super::super::rpc_deployments::apply_deployment(
        &store,
        &mutation(&f.admin, &apply),
        &apply,
        NOW + 1,
    )
    .await
    .unwrap();
    let detached = {
        let mut conn = store.pool().acquire().await.unwrap();
        list_resources(&mut conn, store.tenant_id(), &detached_query)
            .await
            .unwrap()
            .items
            .remove(0)
    };
    assert_eq!(detached.state, AuthResourceState::Detached);
    assert_eq!(
        bucket.get("retained").await.unwrap().unwrap().as_ref(),
        b"version-a-data"
    );
    let pool = store.pool().clone();
    drop(store);
    let store = Arc::new(open_on_pool(pool, SigningKey::from_bytes(&[42; 32]), 1).await);
    {
        let mut conn = store.pool().acquire().await.unwrap();
        assert_eq!(
            read_resource(&mut conn, store.tenant_id(), detached.resource_id.as_ref())
                .await
                .unwrap()
                .state,
            AuthResourceState::Detached
        );
    }
    assert_eq!(
        bucket.get("retained").await.unwrap().unwrap().as_ref(),
        b"version-a-data"
    );
    let current = {
        let mut conn = store.pool().acquire().await.unwrap();
        super::super::rpc_deployments::read_deployment(&mut conn, &provider.deployment_id)
            .await
            .unwrap()
    };
    let readd = AuthDeploymentApplyRequest {
        acknowledge_shared_apis: None,
        acknowledge_unauthenticated_webhooks: None,
        expected_revision: current.revision,
        package_evidence: serde_json::from_value(serde_json::to_value(&original).unwrap()).unwrap(),
        idempotency_key: trellis_protocol::model::Ulid::generate_for(
            trellis_protocol::model::IdKind::IdempotencyKey,
        )
        .into(),
        ..apply.clone()
    };
    super::super::rpc_deployments::apply_deployment(
        &store,
        &mutation(&f.admin, &readd),
        &readd,
        NOW + 2,
    )
    .await
    .unwrap();
    let provision = AuthInstanceProvisionRequest {
        deployment_id: current.deployment_id,
        identity_public_key: Some(
            URL_SAFE_NO_PAD
                .encode(SigningKey::from_bytes(&[72; 32]).verifying_key().as_bytes())
                .into(),
        ),
        title: "New version process".to_string().into(),
        idempotency_key: trellis_protocol::model::Ulid::generate_for(
            trellis_protocol::model::IdKind::IdempotencyKey,
        )
        .into(),
        extra: Default::default(),
    };
    super::super::rpc_deployments::provision_instance(
        &store,
        &mutation(&f.admin, &provision),
        &provision,
        "service",
        NOW + 2,
    )
    .await
    .unwrap();
    let reattached = super::super::resources::materialize_native_kv(
        &store,
        &nats,
        &provider.deployment_id,
        NOW + 2,
    )
    .await
    .unwrap();
    assert_eq!(
        reattached.kv["connections"].bucket,
        bindings.kv["connections"].bucket
    );
    assert_eq!(
        bucket.get("retained").await.unwrap().unwrap().as_ref(),
        b"version-a-data"
    );
    // A retention reduction must fail rather than discard retained data.
    let ttl_start = start + source[start..end].find("ttl ").unwrap();
    let ttl_end = ttl_start + source[ttl_start..].find(';').unwrap() + 1;
    let reduced = evidence(format!(
        "{}ttl 1m;{}",
        &source[..ttl_start],
        &source[ttl_end..]
    ));
    let current = {
        let mut conn = store.pool().acquire().await.unwrap();
        super::super::rpc_deployments::read_deployment(&mut conn, &provider.deployment_id)
            .await
            .unwrap()
    };
    let shrink = AuthDeploymentApplyRequest {
        acknowledge_shared_apis: None,
        acknowledge_unauthenticated_webhooks: None,
        expected_revision: current.revision,
        package_evidence: serde_json::from_value(serde_json::to_value(&reduced).unwrap()).unwrap(),
        idempotency_key: trellis_protocol::model::Ulid::generate_for(
            trellis_protocol::model::IdKind::IdempotencyKey,
        )
        .into(),
        ..apply.clone()
    };
    assert!(matches!(
        super::super::rpc_deployments::apply_deployment(
            &store,
            &mutation(&f.admin, &shrink),
            &shrink,
            NOW + 3
        )
        .await,
        Err(AuthError::Invalid(code)) if code=="potential_data_loss"
    ));
    let detach = AuthDeploymentApplyRequest {
        acknowledge_shared_apis: None,
        acknowledge_unauthenticated_webhooks: None,
        expected_revision: current.revision,
        idempotency_key: trellis_protocol::model::Ulid::generate_for(
            trellis_protocol::model::IdKind::IdempotencyKey,
        )
        .into(),
        ..apply.clone()
    };
    super::super::rpc_deployments::apply_deployment(
        &store,
        &mutation(&f.admin, &detach),
        &detach,
        NOW + 3,
    )
    .await
    .unwrap();
    let resource = {
        let mut conn = store.pool().acquire().await.unwrap();
        read_resource(&mut conn, store.tenant_id(), detached.resource_id.as_ref())
            .await
            .unwrap()
    };
    let removal = AuthResourceRemoveRequest {
        resource_id: resource.resource_id.clone(),
        expected_revision: resource.revision,
        idempotency_key: trellis_protocol::model::Ulid::generate_for(
            trellis_protocol::model::IdKind::IdempotencyKey,
        )
        .into(),
        extra: Default::default(),
    };
    assert!(matches!(
        remove_resource(
            &store,
            &nats,
            &mutation(&f.principal, &removal),
            &removal,
            NOW + 3
        )
        .await,
        Err(AuthError::Denied)
    ));
    let stale = AuthResourceRemoveRequest {
        expected_revision: active.revision,
        ..removal.clone()
    };
    assert!(matches!(
        remove_resource(&store, &nats, &mutation(&f.admin, &stale), &stale, NOW + 3).await,
        Err(AuthError::Conflict(_))
    ));
    // An owned catalog record does not authorize deleting a foreign provider.
    let mut stream = jetstream
        .get_stream(format!("KV_{}", bindings.kv["connections"].bucket))
        .await
        .unwrap();
    let mut config = stream.info().await.unwrap().config.clone();
    let owned_marker = config.description.clone();
    config.description = Some("foreign allocation".into());
    jetstream.update_stream(config.clone()).await.unwrap();
    let manual = mutation(&f.admin, &removal);
    assert!(matches!(
        remove_resource(&store, &nats, &manual, &removal, NOW + 3).await,
        Err(AuthError::Invalid(message)) if message.ends_with("so Trellis leaves it in place")
    ));
    assert_eq!(
        bucket.get("retained").await.unwrap().unwrap().as_ref(),
        b"version-a-data"
    );
    config.description = owned_marker;
    jetstream.update_stream(config).await.unwrap();
    // Hold a real broker DELETE after its ownership check, across lease takeover.
    let target = format!(
        "$JS.API.STREAM.DELETE.KV_{}",
        bindings.kv["connections"].bucket
    );
    let (delayed_nats, pending, release, forwarding) = delay_request(port, target).await;
    let delayed_store = store.clone();
    let delayed_manual = manual.clone();
    let delayed_removal = removal.clone();
    let delayed = tokio::spawn(async move {
        remove_resource(
            &delayed_store,
            &delayed_nats,
            &delayed_manual,
            &delayed_removal,
            NOW + 4,
        )
        .await
    });
    tokio::time::timeout(Duration::from_secs(3), pending)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        remove_resource(&store, &nats, &manual, &removal, NOW + 4).await,
        Err(AuthError::Conflict(_))
    ));
    let other_request = AuthResourceRemoveRequest {
        idempotency_key: trellis_protocol::model::Ulid::generate_for(
            trellis_protocol::model::IdKind::IdempotencyKey,
        )
        .into(),
        ..removal.clone()
    };
    assert!(matches!(
        remove_resource(
            &store,
            &nats,
            &mutation(&f.admin, &other_request),
            &other_request,
            NOW + 35
        )
        .await,
        Err(AuthError::Invalid(message)) if message.ends_with("is already being removed")
    ));
    let removed = remove_resource(&store, &nats, &manual, &removal, NOW + 35)
        .await
        .unwrap();
    assert_eq!(
        remove_resource(&store, &nats, &manual, &removal, NOW + 36)
            .await
            .unwrap(),
        removed
    );
    assert!(jetstream
        .get_key_value(&bindings.kv["connections"].bucket)
        .await
        .is_err());
    {
        let mut conn = store.pool().acquire().await.unwrap();
        assert!(list_resources(&mut conn, store.tenant_id(), &query)
            .await
            .unwrap()
            .items
            .is_empty());
    }
    assert_eq!(
        unrelated.get("untouched").await.unwrap().unwrap().as_ref(),
        b"unrelated-data"
    );
    let current = {
        let mut conn = store.pool().acquire().await.unwrap();
        super::super::rpc_deployments::read_deployment(&mut conn, &provider.deployment_id)
            .await
            .unwrap()
    };
    let restore = AuthDeploymentApplyRequest {
        acknowledge_shared_apis: None,
        acknowledge_unauthenticated_webhooks: None,
        expected_revision: current.revision,
        idempotency_key: trellis_protocol::model::Ulid::generate_for(
            trellis_protocol::model::IdKind::IdempotencyKey,
        )
        .into(),
        ..readd
    };
    super::super::rpc_deployments::apply_deployment(
        &store,
        &mutation(&f.admin, &restore),
        &restore,
        NOW + 36,
    )
    .await
    .unwrap();
    let replacement = super::super::resources::materialize_native_kv(
        &store,
        &nats,
        &provider.deployment_id,
        NOW + 36,
    )
    .await
    .unwrap();
    let replacement_bucket = jetstream
        .get_key_value(&replacement.kv["connections"].bucket)
        .await
        .unwrap();
    replacement_bucket
        .put("retained", b"replacement-data".as_slice().into())
        .await
        .unwrap();
    release.send(()).unwrap();
    assert!(tokio::time::timeout(Duration::from_secs(3), delayed)
        .await
        .unwrap()
        .unwrap()
        .is_err());
    assert_eq!(
        replacement_bucket
            .get("retained")
            .await
            .unwrap()
            .unwrap()
            .as_ref(),
        b"replacement-data"
    );
    assert_eq!(
        remove_resource(&store, &nats, &manual, &removal, NOW + 37)
            .await
            .unwrap(),
        removed
    );
    assert_eq!(
        replacement_bucket
            .get("retained")
            .await
            .unwrap()
            .unwrap()
            .as_ref(),
        b"replacement-data"
    );
    forwarding.abort();
    // A kind change detaches the old identity while preserving its data.
    let changed_kind = evidence(format!(
        "{}store connections {{ title \"Connections\"; description \"Connection \
blobs\"; ttl 0; }}{}",
        &source[..start],
        &source[end..]
    ));
    let current = {
        let mut conn = store.pool().acquire().await.unwrap();
        super::super::rpc_deployments::read_deployment(&mut conn, &provider.deployment_id)
            .await
            .unwrap()
    };
    let change_kind = AuthDeploymentApplyRequest {
        acknowledge_shared_apis: None,
        acknowledge_unauthenticated_webhooks: None,
        deployment_id: current.deployment_id,
        expected_revision: current.revision,
        package_evidence: serde_json::from_value(serde_json::to_value(changed_kind).unwrap())
            .unwrap(),
        idempotency_key: trellis_protocol::model::Ulid::generate_for(
            trellis_protocol::model::IdKind::IdempotencyKey,
        )
        .into(),
        extra: Default::default(),
    };
    super::super::rpc_deployments::apply_deployment(
        &store,
        &mutation(&f.admin, &change_kind),
        &change_kind,
        NOW + 38,
    )
    .await
    .unwrap();
    let retained = {
        let mut conn = store.pool().acquire().await.unwrap();
        list_resources(&mut conn, store.tenant_id(), &detached_query)
            .await
            .unwrap()
            .items
            .remove(0)
    };
    assert_eq!(
        retained.resource_id.to_string(),
        active.resource_id.to_string()
    );
    assert_eq!(
        replacement_bucket
            .get("retained")
            .await
            .unwrap()
            .unwrap()
            .as_ref(),
        b"replacement-data"
    );
    let provision = AuthInstanceProvisionRequest {
        deployment_id: provider.deployment_id.parse().unwrap(),
        identity_public_key: Some(
            URL_SAFE_NO_PAD
                .encode(SigningKey::from_bytes(&[73; 32]).verifying_key().as_bytes())
                .into(),
        ),
        title: "Store version".to_string().into(),
        idempotency_key: trellis_protocol::model::Ulid::generate_for(
            trellis_protocol::model::IdKind::IdempotencyKey,
        )
        .into(),
        extra: Default::default(),
    };
    super::super::rpc_deployments::provision_instance(
        &store,
        &mutation(&f.admin, &provision),
        &provision,
        "service",
        NOW + 38,
    )
    .await
    .unwrap();
    let changed = super::super::resources::materialize_native_kv(
        &store,
        &nats,
        &provider.deployment_id,
        NOW + 38,
    )
    .await
    .unwrap();
    let objects = jetstream
        .get_object_store(&changed.store["connections"].name)
        .await
        .unwrap();
    objects
        .put("survivor", &mut b"store-data".as_slice())
        .await
        .unwrap();
    let remove_kv = AuthResourceRemoveRequest {
        resource_id: retained.resource_id,
        expected_revision: retained.revision,
        idempotency_key: trellis_protocol::model::Ulid::generate_for(
            trellis_protocol::model::IdKind::IdempotencyKey,
        )
        .into(),
        extra: Default::default(),
    };
    remove_resource(
        &store,
        &nats,
        &mutation(&f.admin, &remove_kv),
        &remove_kv,
        NOW + 39,
    )
    .await
    .unwrap();
    assert!(jetstream
        .get_key_value(&replacement.kv["connections"].bucket)
        .await
        .is_err());
    let mut object = objects.get("survivor").await.unwrap();
    let mut bytes = Vec::new();
    tokio::io::AsyncReadExt::read_to_end(&mut object, &mut bytes)
        .await
        .unwrap();
    assert_eq!(bytes, b"store-data");
    server.kill().await.unwrap();
}

#[tokio::test]
async fn removal_during_operation_storage_preparation_leaves_no_storage_behind() {
    use std::time::Duration;
    use tokio::io::AsyncBufReadExt;
    let f = fixture().await;
    let package = super::super::tests::package_evidence(
        "works",
        "model WorkValue { value: string; } api work@v1 { title \"Work\"; \
        description \"Work to do\"; operation Work { input WorkValue; output WorkValue; } \
        capabilities { capability work.run { title \"Run\"; description \"Run work\"; \
        grants \"Runs work\"; allows { operation Work; } } } } \
        service WorkProvider { implements work; }",
    );
    let graph = trellis_idl::compile_evidence(package.clone()).unwrap();
    let participant = graph
        .root_package()
        .participants()
        .keys()
        .next()
        .unwrap()
        .to_string();
    // Two deployments of a service that provides Operations, each with an
    // instance, as enrollment leaves them.
    let deploy = |title: &str, key: u8| {
        let store = Arc::clone(&f.store);
        let admin = f.admin.clone();
        let package = package.clone();
        let participant = participant.clone();
        let title = title.to_owned();
        async move {
            let create: AuthDeploymentCreateRequest = serde_json::from_value(serde_json::json!({
                "packageEvidence": package,
                "participantId": participant,
                "kind": "service",
                "acknowledgeSharedApis": true,
                "title": title,
                "idempotencyKey": trellis_protocol::model::IdKind::IdempotencyKey.generate()
            }))
            .unwrap();
            let created = super::super::rpc_deployments::create_deployment(
                &store,
                &mutation(&admin, &create),
                &create,
                NOW,
            )
            .await
            .unwrap()
            .deployment;
            let provision: AuthInstanceProvisionRequest =
                serde_json::from_value(serde_json::json!({
                    "deploymentId": created.deployment_id,
                    "identityPublicKey": URL_SAFE_NO_PAD.encode(
                        SigningKey::from_bytes(&[key; 32]).verifying_key().as_bytes()
                    ),
                    "title": title,
                    "idempotencyKey": trellis_protocol::model::IdKind::IdempotencyKey.generate()
                }))
                .unwrap();
            super::super::rpc_deployments::provision_instance(
                &store,
                &mutation(&admin, &provision),
                &provision,
                "service",
                NOW,
            )
            .await
            .unwrap();
            created
        }
    };
    let removed = deploy("Removed", 93).await;
    let kept = deploy("Kept", 94).await;
    let streams = |deployment: &str| {
        [
            format!("KV_trellis_operations_{deployment}"),
            format!("OBJ_trellis_operation_staging_{deployment}"),
        ]
    };

    let directory = tempfile::tempdir().unwrap();
    // Held until the broker's listener is up; see ReservedPort.
    let reservation = trellis_local_nats::ReservedPort::reserve().unwrap();
    let port = reservation.port();
    let mut server = tokio::process::Command::new(
        std::env::var_os("TRELLIS_NATS_SERVER_BIN").unwrap_or_else(|| "nats-server".into()),
    )
    .args(["-js", "-a", "127.0.0.1", "-p", &port.to_string(), "-sd"])
    .arg(directory.path())
    .stdout(std::process::Stdio::null())
    .stderr(std::process::Stdio::piped())
    .kill_on_drop(true)
    .spawn()
    .unwrap();
    let mut logs = tokio::io::BufReader::new(server.stderr.take().unwrap()).lines();
    tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(line) = logs.next_line().await.unwrap() {
            if line.contains("Server is ready") {
                return;
            }
        }
        panic!("NATS exited before readiness");
    })
    .await
    .unwrap();
    let nats = async_nats::connect(format!("nats://127.0.0.1:{port}"))
        .await
        .unwrap();
    let js = async_nats::jetstream::new(nats.clone());
    let material = js
        .create_key_value(async_nats::jetstream::kv::Config {
            bucket: super::super::MATERIAL_BUCKET.into(),
            ..Default::default()
        })
        .await
        .unwrap();
    let revocations = js
        .create_key_value(async_nats::jetstream::kv::Config {
            bucket: super::super::REVOCATION_BUCKET.into(),
            ..Default::default()
        })
        .await
        .unwrap();
    // Effects run until none is left that can run at `now`.
    let drain = |now: i64| {
        let (store, material, revocations, nats) =
            (f.store.clone(), &material, &revocations, &nats);
        async move {
            for _ in 0..32 {
                if let Ok(0) = store
                    .process_effects(material, revocations, nats, nats, None, now)
                    .await
                {
                    return;
                }
            }
            panic!("effects kept making progress");
        }
    };

    let kept_id = kept.deployment_id.to_string();
    super::super::resources::materialize_native_kv(&f.store, &nats, &kept_id, NOW)
        .await
        .unwrap();
    let removed_id = removed.deployment_id.to_string();
    // The removed deployment's preparation has checked that it is active and
    // is about to create its Operation records bucket.
    let (delayed_nats, pending, release, forwarding) = delay_request(
        port,
        format!("$JS.API.STREAM.CREATE.{}", streams(&removed_id)[0]),
    )
    .await;
    let (preparing_store, preparing_id) = (f.store.clone(), removed_id.clone());
    let preparing = tokio::spawn(async move {
        super::super::resources::materialize_native_kv(
            &preparing_store,
            &delayed_nats,
            &preparing_id,
            NOW + 1,
        )
        .await
    });
    tokio::time::timeout(Duration::from_secs(5), pending)
        .await
        .unwrap()
        .unwrap();
    // Removal commits and its effects run before the bucket exists.
    let remove: AuthDeploymentMutationRequest = serde_json::from_value(serde_json::json!({
        "deploymentId": removed.deployment_id,
        "expectedRevision": removed.revision,
        "idempotencyKey": trellis_protocol::model::IdKind::IdempotencyKey.generate()
    }))
    .unwrap();
    super::super::rpc_deployments::change_deployment(
        &f.store,
        &mutation(&f.admin, &remove),
        &remove,
        "revoked",
        NOW + 2,
    )
    .await
    .unwrap();
    drain(NOW + 2).await;
    // The preparation creates the buckets, then finds the deployment removed.
    release.send(()).unwrap();
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(5), preparing)
            .await
            .unwrap()
            .unwrap(),
        Err(AuthError::Conflict(_))
    ));
    // The removal's deletion, retried, finds them and deletes them, so the
    // storage JetStream reserved for them is free again. The other
    // deployment keeps its own.
    drain(NOW + 600).await;
    for stream in streams(&removed_id) {
        assert!(
            js.get_stream(&stream).await.is_err(),
            "{stream} outlived its deployment's removal"
        );
    }
    for stream in streams(&kept_id) {
        js.get_stream(&stream).await.unwrap();
    }
    forwarding.abort();
    server.kill().await.unwrap();
}
