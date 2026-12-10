//! Real store and broker resource materialization.

use super::*;
use trellis_protocol::model::IdKind;
use trellis_runtime_apis::participants::{trellis_health_runtime, trellis_platform};

#[tokio::test]
async fn builtin_provider_replay_preserves_roles_and_refuses_disabled_or_retired() {
    use trellis_runtime_apis::participants::{
        trellis_events_runtime, trellis_health_runtime, trellis_jobs_runtime, trellis_platform,
    };
    let f = fixture().await;
    let seeds: Vec<_> = (51..55)
        .map(|byte| URL_SAFE_NO_PAD.encode([byte; 32]))
        .collect();
    let platform = f
        .store
        .initialize_builtin_provider::<trellis_platform::Participant>(&seeds[0], NOW)
        .await
        .unwrap();
    let health = f
        .store
        .initialize_builtin_provider::<trellis_health_runtime::Participant>(&seeds[1], NOW)
        .await
        .unwrap();
    let jobs = f
        .store
        .initialize_builtin_provider::<trellis_jobs_runtime::Participant>(&seeds[2], NOW)
        .await
        .unwrap();
    let events = f
        .store
        .initialize_builtin_provider::<trellis_events_runtime::Participant>(&seeds[3], NOW)
        .await
        .unwrap();
    let deployments: std::collections::BTreeSet<_> = [&platform, &health, &jobs, &events]
        .map(|provider| provider.deployment_id.clone())
        .into_iter()
        .collect();
    assert_eq!(
        deployments.len(),
        4,
        "roles must not select the same deployment"
    );
    assert!(matches!(
        f.store
            .initialize_builtin_provider::<trellis_health_runtime::Participant>(&seeds[0], NOW)
            .await,
        Err(AuthError::Denied)
    ));
    assert!(matches!(
        f.store
            .initialize_builtin_provider::<trellis_health_runtime::Participant>(
                &URL_SAFE_NO_PAD.encode([61; 32]),
                NOW
            )
            .await,
        Err(AuthError::Conflict(_))
    ));
    let disabled = PolicyMutation::PrincipalState {
        principal_id: health.principal_id.clone(),
        state: "disabled".into(),
        expected_revision: 1,
    };
    crate::platform::auth::tests::apply_policy(
        &f.store,
        &mutation(&f.admin, &disabled),
        &disabled,
        NOW + 1,
    )
    .await
    .unwrap();
    let retired = EnforcementScope::Identity(events.identity_key_id.clone());
    crate::platform::auth::tests::revoke_root(
        &f.store,
        &mutation(&f.admin, &retired),
        &retired,
        NOW + 1,
    )
    .await
    .unwrap();
    let pool = f.store.pool().clone();
    let reopened = open_on_pool(pool, SigningKey::from_bytes(&[42; 32]), 1).await;
    let platform_replay = reopened
        .initialize_builtin_provider::<trellis_platform::Participant>(&seeds[0], NOW + 2)
        .await
        .unwrap();
    let jobs_replay = reopened
        .initialize_builtin_provider::<trellis_jobs_runtime::Participant>(&seeds[2], NOW + 2)
        .await
        .unwrap();
    assert_eq!(platform_replay.deployment_id, platform.deployment_id);
    assert_eq!(platform_replay.instance_id, platform.instance_id);
    assert_eq!(jobs_replay.deployment_id, jobs.deployment_id);
    assert_eq!(jobs_replay.identity_key_id, jobs.identity_key_id);
    assert!(matches!(
        reopened
            .initialize_builtin_provider::<trellis_health_runtime::Participant>(&seeds[1], NOW + 2)
            .await,
        Err(AuthError::Denied)
    ));
    assert!(matches!(
        reopened
            .initialize_builtin_provider::<trellis_events_runtime::Participant>(&seeds[3], NOW + 2)
            .await,
        Err(AuthError::Denied)
    ));
}

#[tokio::test]
async fn native_resource_materialization_preserves_data_delivery_and_rejects_foreign_ownership() {
    use std::{sync::Arc, time::Duration};
    use tokio::io::AsyncBufReadExt;
    let f = fixture().await;
    let seed = URL_SAFE_NO_PAD.encode([41; 32]);
    let deployment = f
        .store
        .initialize_builtin_provider::<trellis_platform::Participant>(&seed, NOW)
        .await
        .unwrap();
    let directory = tempfile::tempdir().unwrap();
    // Held until the broker's listener is up; see ReservedPort.
    let reservation = trellis_local_nats::ReservedPort::reserve().unwrap();
    let port = reservation.port();
    let binary =
        std::env::var_os("TRELLIS_NATS_SERVER_BIN").unwrap_or_else(|| "nats-server".into());
    let mut server = tokio::process::Command::new(binary)
        .args(["-js", "-a", "127.0.0.1", "-p", &port.to_string(), "-sd"])
        .arg(directory.path())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .expect("producer-resolved NATS executable");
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
    .expect("NATS readiness deadline");
    let nats = async_nats::connect(format!("nats://127.0.0.1:{port}"))
        .await
        .unwrap();
    let store = f.store;
    // No declarations really means no resources; do not invent a shared bucket
    // or skip the same installed-declaration materialization path.
    let health_seed = URL_SAFE_NO_PAD.encode([42; 32]);
    let health = store
        .initialize_builtin_provider::<trellis_health_runtime::Participant>(&health_seed, NOW)
        .await
        .unwrap();
    let health_bindings =
        super::super::resources::materialize_native_kv(&store, &nats, &health.deployment_id, NOW)
            .await
            .unwrap();
    let mut admission = f.admission.clone();
    admission.credential = Credential::ProvisionedIdentity(health.identity_key_id.clone());
    admission.refresh_family_id = None;
    let issued = crate::platform::auth::tests::issue_authority(&store, &admission, None, NOW)
        .await
        .unwrap();
    assert_eq!(
        issued.authority.unsigned.binding,
        trellis_protocol::SessionBinding::Service {
            deployment_id: health.deployment_id,
            instance_id: health.instance_id,
            participant_id: health.participant_id
        }
    );
    assert!(health_bindings.kv.is_empty());
    let interrupted = async_nats::connect(format!("nats://127.0.0.1:{port}"))
        .await
        .unwrap();
    interrupted.drain().await.unwrap();
    assert!(matches!(
        super::super::resources::materialize_native_kv(
            &store,
            &interrupted,
            &deployment.deployment_id,
            NOW,
        )
        .await,
        Err(AuthError::Broker(_))
    ));
    // A failed first allocation has never admitted a provider; it may finish on
    // the ordinary retry, unlike loss of previously committed storage below.
    let binding = super::super::resources::materialize_native_kv(
        &store,
        &nats,
        &deployment.deployment_id,
        NOW,
    )
    .await
    .unwrap();
    let jetstream = async_nats::jetstream::new(nats.clone());
    let bucket = jetstream
        .get_key_value(&binding.kv["connections"].bucket)
        .await
        .unwrap();
    // The declaration's desired 16KiB capacity must not become a hard limit.
    let payload = vec![7; 20 * 1024];
    bucket
        .put("presence", payload.clone().into())
        .await
        .unwrap();
    let replay = super::super::resources::materialize_native_kv(
        &store,
        &nats,
        &deployment.deployment_id,
        NOW + 1,
    )
    .await
    .unwrap();
    assert_eq!(
        jetstream
            .get_key_value(&replay.kv["connections"].bucket)
            .await
            .unwrap()
            .get("presence")
            .await
            .unwrap()
            .unwrap()
            .as_ref(),
        payload
    );
    assert_eq!(
        bucket.status().await.unwrap().max_age(),
        Duration::from_secs(120)
    );
    let mut stream = jetstream
        .get_stream(format!("KV_{}", binding.kv["connections"].bucket))
        .await
        .unwrap();
    let mut config = stream.info().await.unwrap().config.clone();
    config.description = Some("foreign allocation".into());
    jetstream.update_stream(config).await.unwrap();
    assert!(matches!(
        super::super::resources::materialize_native_kv(
            &store,
            &nats,
            &deployment.deployment_id,
            NOW + 2
        )
        .await,
        Err(AuthError::Invalid(message))
            if message.ends_with("so Trellis leaves it as it is")
    ));
    assert_eq!(
        bucket.get("presence").await.unwrap().unwrap().as_ref(),
        payload
    );
    // Exercise the same operational provisioning path for stores and durable
    // delivery, including real stream sourcing and replaying an allocation.
    use futures_util::StreamExt;
    use trellis_runtime_apis::types::{AuthDeploymentCreateRequest, AuthInstanceProvisionRequest};
    crate::resources::ExpectedRuntimeResources::for_mode(
        crate::RuntimeMode::All,
        &crate::RuntimeConfig::from_toml_str("").unwrap(),
        async_nats::jetstream::stream::StorageType::File,
    )
    .converge_streams(nats.clone(), &crate::capacity::Shortages::default())
    .await
    .unwrap();
    let resource_source = r#"
        model Payload { value: string; }
        api resource@v1 {
          title "Resource"; description "Resource delivery";
          event Changed { payload Payload; }
          capabilities { capability events.read { title "Read"; description "Read events"; grants "Read events"; allows { subscribe event Changed; } } }
        }
        service Owner {
          store files { title "Files"; description "Retained bytes"; ttl 0; desired_max_object 1KiB; }
          job work { title "Work"; description "Private work"; payload Payload; key_concurrency { path value; policy queue; } }
          job other { title "Other work"; description "Retained queue"; payload Payload; key_concurrency { path value; policy queue; } }
          consumer changes { title "Changes"; description "Durable changes"; events [resource.Changed]; concurrency 1; replay all; }
        }
    "#;
    use trellis_rs::generated::ParticipantDescriptor;
    let builtin = trellis_platform::Participant::package_evidence();
    let builtin: PackageEvidence =
        serde_json::from_value(serde_json::to_value(builtin).unwrap()).unwrap();
    let graph = compile_project(
        &PackageManifest {
            package: PackageMetadata {
                name: "trellis".into(),
                workspace: None,
                version: "1.0.0".parse().unwrap(),
            },
            sources: BTreeMap::from([("main".into(), "main.trellis".into())]),
            dependencies: BTreeMap::new(),
            generate: GenerateConfig::default(),
        },
        vec![SourceUnit {
            alias: "main".into(),
            path: PathBuf::from("main.trellis"),
            source: format!("{}\n{resource_source}", builtin.packages[0].source),
        }],
        BTreeMap::new(),
    )
    .unwrap();
    let package = PackageEvidence {
        root_package: graph.root().to_string(),
        root_digest: graph.root_digest().into(),
        packages: vec![PackageSourceEvidence {
            name: graph.root().to_string(),
            version: graph.root_package().version().clone(),
            digest: graph.root_digest().into(),
            source: canonical_package(&graph, graph.root(), CanonicalMode::Presentation).unwrap(),
        }],
    };
    let owner = graph
        .root_package()
        .participants()
        .values()
        .find(|participant| participant.name() == "Owner")
        .unwrap();
    let create: AuthDeploymentCreateRequest = serde_json::from_value(serde_json::json!({
    "packageEvidence": package, "participantId":owner.identity().as_str(), "kind":"service", "title":"Resources", "idempotencyKey":IdKind::IdempotencyKey.generate()
})).unwrap();
    let deployed = super::super::rpc_deployments::create_deployment(
        &store,
        &mutation(&f.admin, &create),
        &create,
        NOW,
    )
    .await
    .unwrap();
    let provision: AuthInstanceProvisionRequest = serde_json::from_value(serde_json::json!({
            "deploymentId": deployed.deployment.deployment_id,
            "identityPublicKey": URL_SAFE_NO_PAD.encode(
                SigningKey::from_bytes(&[83; 32]).verifying_key().as_bytes()
            ),
            "title": "Resource owner",
            "idempotencyKey": IdKind::IdempotencyKey.generate()
    }))
    .unwrap();
    super::super::rpc_deployments::provision_service_instance(
        &store,
        &nats,
        &mutation(&f.admin, &provision),
        &provision,
        NOW,
    )
    .await
    .unwrap();
    let deployment = deployed.deployment.deployment_id.to_string();
    let bindings =
        super::super::resources::materialize_native_kv(&store, &nats, &deployment, NOW + 1)
            .await
            .unwrap();
    let objects = jetstream
        .get_object_store(&bindings.store["files"].name)
        .await
        .unwrap();
    let bytes = vec![9u8; 2048];
    objects
        .put("retained", &mut bytes.as_slice())
        .await
        .unwrap();
    let event = &bindings.event_consumers["changes"];
    jetstream
        .publish(event.filter_subjects[0].clone(), b"event".as_slice().into())
        .await
        .unwrap()
        .await
        .unwrap();
    let queue = &bindings.jobs.as_ref().unwrap().queues["work"];
    jetstream
        .publish(
            format!("{}.one.created", queue.publish_prefix),
            b"job".as_slice().into(),
        )
        .await
        .unwrap()
        .await
        .unwrap();
    let replayed =
        super::super::resources::materialize_native_kv(&store, &nats, &deployment, NOW + 2)
            .await
            .unwrap();
    let mut object = jetstream
        .get_object_store(&replayed.store["files"].name)
        .await
        .unwrap()
        .get("retained")
        .await
        .unwrap();
    let mut actual = Vec::new();
    tokio::io::AsyncReadExt::read_to_end(&mut object, &mut actual)
        .await
        .unwrap();
    assert_eq!(
        actual, bytes,
        "reconciliation retains bytes and desires are not hard quotas"
    );
    for (stream, consumer, expected) in [
        (&event.stream, &event.consumer_name, b"event".as_slice()),
        (
            replayed
                .jobs
                .as_ref()
                .unwrap()
                .work_stream
                .as_ref()
                .unwrap(),
            &queue.consumer_name,
            b"job".as_slice(),
        ),
    ] {
        let consumer: async_nats::jetstream::consumer::PullConsumer = jetstream
            .get_consumer_from_stream(consumer, stream)
            .await
            .unwrap();
        let mut messages = consumer.messages().await.unwrap();
        let message = tokio::time::timeout(Duration::from_secs(5), messages.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(message.payload.as_ref(), expected);
        message.double_ack().await.unwrap();
    }
    let jobs = replayed.jobs.as_ref().unwrap();
    let coordinator =
        trellis_rs::jobs::keys::NatsKeyCoordinator::open_for_service(nats.clone(), &jobs.namespace)
            .await
            .unwrap();
    let manager = trellis_rs::jobs::manager::JobManager::new_with_key_coordinator(
        trellis_rs::jobs::TrellisJobEventPublisher::new(nats.clone()),
        trellis_rs::jobs::bindings::JobsRuntimeBinding::try_from(&replayed)
            .unwrap()
            .jobs,
        trellis_rs::jobs::TrellisJobMetaSource,
        Arc::new(coordinator),
    );
    let first = manager
        .create("work", serde_json::json!({"value":"shared"}))
        .await
        .unwrap();
    let second = manager
        .create("work", serde_json::json!({"value":"shared"}))
        .await
        .unwrap();
    assert_ne!(
        first.id, second.id,
        "queue policy admits successive work for the same key"
    );
    let mut stream = jetstream
        .get_stream(format!("OBJ_{}", bindings.store["files"].name))
        .await
        .unwrap();
    let mut config = stream.info().await.unwrap().config.clone();
    let owned_config = config.clone();
    config.description = Some("foreign store".into());
    jetstream.update_stream(config).await.unwrap();
    assert!(matches!(
        super::super::resources::materialize_native_kv(&store, &nats, &deployment, NOW + 3).await,
        Err(AuthError::Invalid(message)) if message.ends_with("so Trellis leaves it as it is")
    ));
    assert!(
        objects.get("retained").await.is_ok(),
        "foreign allocations are not overwritten or deleted"
    );
    jetstream.update_stream(owned_config).await.unwrap();
    super::super::resources::materialize_native_kv(&store, &nats, &deployment, NOW + 4)
        .await
        .unwrap();
    let other = manager
        .create("other", serde_json::json!({"value":"shared"}))
        .await
        .unwrap();
    store
        .transaction("test_detach_deployment_resources", |tx| {
            let deployment = deployment.clone();
            Box::pin(async move {
                super::super::resources::detach_deployment_resources(
                    tx.conn(),
                    &deployment,
                    &std::collections::BTreeSet::from([("state".into(), "other".into())]),
                    NOW + 5,
                )
                .await
            })
        })
        .await
        .unwrap();
    assert!(
        objects.get("retained").await.is_ok(),
        "detach retains stored bytes"
    );
    let keys = jetstream
        .get_key_value(format!("JOBS_KEYS_{}", jobs.namespace))
        .await
        .unwrap();
    for name in ["files", "changes", "work"] {
        let mut conn = store.pool().acquire().await.unwrap();
        let id: String = sqlx::query_scalar(
            "SELECT resource_id FROM trellis_platform.resources \
             WHERE owner_id = $1 AND local_name = $2",
        )
        .bind(&deployment)
        .bind(name)
        .fetch_one(&mut *conn)
        .await
        .unwrap();
        let resource =
            super::super::rpc_resources::read_resource(&mut conn, store.tenant_id(), &id)
                .await
                .unwrap();
        drop(conn);
        let input: trellis_runtime_apis::types::AuthResourceRemoveRequest =
            serde_json::from_value(serde_json::json!({
                "resourceId":resource.resource_id,
                "expectedRevision":resource.revision,
                "idempotencyKey":IdKind::IdempotencyKey.generate()
            }))
            .unwrap();
        let identity = mutation(&f.admin, &input);
        if name == "files" {
            let original = jetstream
                .get_stream(format!("OBJ_{}", bindings.store["files"].name))
                .await
                .unwrap()
                .cached_info()
                .config
                .clone();
            let mut foreign = original.clone();
            foreign.description = Some("foreign ownership".into());
            jetstream.update_stream(foreign).await.unwrap();
            assert!(matches!(
                super::super::rpc_resources::remove_resource(
                    &store,
                    &nats,
                    &identity,
                    &input,
                    NOW + 6
                )
                .await,
                Err(AuthError::Invalid(message))
                    if message.ends_with("so Trellis leaves it in place")
            ));
            assert!(objects.get("retained").await.is_ok());
            jetstream.update_stream(original).await.unwrap();
        }
        super::super::rpc_resources::remove_resource(&store, &nats, &identity, &input, NOW + 6)
            .await
            .unwrap();
        super::super::rpc_resources::remove_resource(&store, &nats, &identity, &input, NOW + 7)
            .await
            .unwrap();
    }
    assert!(jetstream
        .get_object_store(&bindings.store["files"].name)
        .await
        .is_err());
    let events = jetstream.get_stream(&event.stream).await.unwrap();
    assert!(events.consumer_info(&event.consumer_name).await.is_err());
    assert!(
        events
            .get_first_raw_message_by_subject(&event.filter_subjects[0], 0)
            .await
            .is_ok(),
        "deleting a durable retains the shared event data"
    );
    assert!(jetstream
        .get_stream(&event.replay_binding.stream)
        .await
        .unwrap()
        .consumer_info(&event.replay_binding.consumer_name)
        .await
        .is_err());
    let work = jetstream
        .get_stream(crate::resources::JOBS_WORK_STREAM)
        .await
        .unwrap();
    assert!(work.consumer_info(&queue.consumer_name).await.is_err());
    assert!(work
        .consumer_info(&jobs.queues["other"].consumer_name)
        .await
        .is_ok());
    let lifecycle = jetstream
        .get_stream(crate::resources::JOBS_STREAM)
        .await
        .unwrap();
    assert!(lifecycle
        .get_first_raw_message_by_subject(&format!("{}.{}.*", queue.publish_prefix, first.id), 0)
        .await
        .is_err());
    assert!(lifecycle
        .get_first_raw_message_by_subject(
            &format!("{}.{}.*", jobs.queues["other"].publish_prefix, other.id),
            0
        )
        .await
        .is_ok());
    let remaining: Vec<_> = keys.keys().await.unwrap().collect().await;
    assert!(!remaining.is_empty());
    assert!(remaining.iter().all(|key| key
        .as_ref()
        .unwrap()
        .starts_with(&format!("{}.other.", jobs.namespace))));
    let saved_purges: serde_json::Value = sqlx::query_scalar::<_, String>(
        "SELECT physical_id FROM trellis_platform.resource_removals",
    )
    .fetch_all(store.pool())
    .await
    .unwrap()
    .into_iter()
    .filter_map(|encoded| serde_json::from_str::<serde_json::Value>(&encoded).ok())
    .find(|value| value["owned"]["namespace"].as_str() == Some(jobs.namespace.as_str()))
    .unwrap();
    let replacement =
        super::super::resources::materialize_native_kv(&store, &nats, &deployment, NOW + 8)
            .await
            .unwrap();
    let replacement_manager = trellis_rs::jobs::manager::JobManager::new_with_key_coordinator(
        trellis_rs::jobs::TrellisJobEventPublisher::new(nats.clone()),
        trellis_rs::jobs::bindings::JobsRuntimeBinding::try_from(&replacement)
            .unwrap()
            .jobs,
        trellis_rs::jobs::TrellisJobMetaSource,
        Arc::new(
            trellis_rs::jobs::keys::NatsKeyCoordinator::open_for_service(
                nats.clone(),
                &jobs.namespace,
            )
            .await
            .unwrap(),
        ),
    );
    let next = replacement_manager
        .create("work", serde_json::json!({"value":"replacement"}))
        .await
        .unwrap();
    // JOBS_WORK sources the lifecycle stream asynchronously. Wait until the
    // replacement's work is queued (delivered, left unacknowledged) so the
    // replayed purge below runs against stored replacement work.
    let replacement_queue = &replacement.jobs.as_ref().unwrap().queues["work"];
    let queued: async_nats::jetstream::consumer::PullConsumer = jetstream
        .get_consumer_from_stream(
            &replacement_queue.consumer_name,
            crate::resources::JOBS_WORK_STREAM,
        )
        .await
        .unwrap();
    let mut queued = queued.messages().await.unwrap();
    let delivered = tokio::time::timeout(Duration::from_secs(5), queued.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(delivered.subject.as_str(), replacement_queue.work_subject);
    drop(queued);
    // Replay the exact broker requests from the completed command after the
    // new allocation has written data, as a delayed earlier execution can do.
    for purge in saved_purges["purges"].as_array().unwrap() {
        jetstream
            .get_stream(purge["stream"].as_str().unwrap())
            .await
            .unwrap()
            .purge()
            .filter(purge["filter"].as_str().unwrap())
            .sequence(purge["before"].as_u64().unwrap())
            .await
            .unwrap();
    }
    assert!(
        lifecycle
            .get_first_raw_message_by_subject(
                &format!("{}.{}.*", replacement_queue.publish_prefix, next.id),
                0
            )
            .await
            .is_ok(),
        "delayed old purge preserves replacement lifecycle"
    );
    assert!(
        work.get_first_raw_message_by_subject(&replacement_queue.work_subject, 0)
            .await
            .is_ok(),
        "delayed old purge preserves replacement queued work"
    );
    let remaining: Vec<_> = keys.keys().await.unwrap().collect().await;
    assert!(
        remaining.iter().any(|key| key
            .as_ref()
            .unwrap()
            .starts_with(&format!("{}.work.", jobs.namespace))),
        "delayed old purge preserves replacement keyed coordination"
    );
    // Losing coordinator ownership must not turn a provisioning retry into an
    // empty coordinator that admits overlapping work for an already active key.
    jetstream
        .delete_key_value(format!("JOBS_KEYS_{}", jobs.namespace))
        .await
        .unwrap();
    for now in [NOW + 9, NOW + 10] {
        let outcome =
            super::super::resources::materialize_native_kv(&store, &nats, &deployment, now).await;
        assert!(matches!(outcome, Err(AuthError::Broker(_))), "{outcome:?}");
        assert!(
            trellis_rs::jobs::keys::NatsKeyCoordinator::open_for_service(
                nats.clone(),
                &jobs.namespace,
            )
            .await
            .is_err()
        );
    }
    assert!(work
        .get_first_raw_message_by_subject(&replacement_queue.work_subject, 0)
        .await
        .is_ok());
    server.kill().await.unwrap();
}

#[tokio::test]
async fn typed_status_reports_committed_retirement_and_keeps_issued_authority() {
    let f = fixture().await;
    let issued = crate::platform::auth::tests::issue_authority(&f.store, &f.admission, None, NOW)
        .await
        .unwrap();
    let session = issued.authority.unsigned.authorization_session_id.clone();
    let before = crate::platform::auth::tests::session_status(&f.store, &session).await;
    assert_eq!(
        before.state,
        trellis_protocol::AuthorizationSessionState::Active
    );
    let scope = super::super::EnforcementScope::Grant(f.grant.clone());
    crate::platform::auth::tests::revoke_root(
        &f.store,
        &super::mutation(&f.admin, &scope),
        &scope,
        NOW + 1,
    )
    .await
    .unwrap();
    while f.store.enforce_next_page(NOW + 1).await.unwrap().is_some() {}
    let status = crate::platform::auth::tests::session_status(&f.store, &session).await;
    let evidence = status.revocation.unwrap();
    let cutoff: trellis_protocol::SignedSessionRevocation =
        serde_json::from_str(&evidence).unwrap();
    assert_eq!(cutoff.effective_cutoff, NOW + 1);
    assert_eq!(
        status.state,
        trellis_protocol::AuthorizationSessionState::Revoked
    );
    assert_eq!(
        crate::platform::auth::tests::resolve_authority(&f.store, &issued.digest)
            .await
            .unwrap(),
        issued.authority
    );
}

#[tokio::test]
async fn three_node_cluster_replicates_provisioned_service_and_operation_stores_and_converges_r1() {
    use futures_util::StreamExt;
    use trellis_runtime_apis::types::{AuthDeploymentCreateRequest, AuthInstanceProvisionRequest};

    let cluster_dir = tempfile::tempdir().unwrap();
    let mut reservations = Vec::with_capacity(9);
    for _ in 0..9 {
        reservations.push(trellis_local_nats::ReservedPort::reserve().unwrap());
    }
    let client_ports = [
        reservations[0].port(),
        reservations[1].port(),
        reservations[2].port(),
    ];
    let route_ports = [
        reservations[3].port(),
        reservations[4].port(),
        reservations[5].port(),
    ];
    let monitor_ports = [
        reservations[6].port(),
        reservations[7].port(),
        reservations[8].port(),
    ];
    let binary =
        std::env::var_os("TRELLIS_NATS_SERVER_BIN").unwrap_or_else(|| "nats-server".into());
    for i in 0..3 {
        let store_dir = cluster_dir.path().join(format!("data-{i}"));
        let routes = (0..3)
            .filter(|other| *other != i)
            .map(|other| format!("nats-route://127.0.0.1:{}", route_ports[other]))
            .collect::<Vec<_>>()
            .join(", ");
        let conf = format!(
            "server_name: nats-{}\nlisten: 127.0.0.1:{}\nhttp: 127.0.0.1:{}\n\
            jetstream {{\n  store_dir: {}\n}}\n\
            cluster {{\n  name: trellis-auth-test\n  listen: 127.0.0.1:{}\n  routes: [{routes}]\n}}\n",
            i + 1,
            client_ports[i],
            monitor_ports[i],
            serde_json::to_string(&store_dir.display().to_string()).unwrap(),
            route_ports[i],
        );
        std::fs::write(
            cluster_dir.path().join(format!("nats-{}.conf", i + 1)),
            conf,
        )
        .unwrap();
    }
    drop(reservations);

    let mut servers = Vec::with_capacity(3);
    for i in 0..3 {
        let server = tokio::process::Command::new(&binary)
            .arg("-c")
            .arg(cluster_dir.path().join(format!("nats-{}.conf", i + 1)))
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .expect("producer-resolved NATS executable");
        servers.push(server);
    }

    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(30);
    loop {
        let mut all_ready = true;
        let mut agreed_leader: Option<String> = None;
        let mut leader_has_current_replicas = false;
        for port in monitor_ports {
            let mut node_json = None;
            if let Ok(mut sock) = tokio::net::TcpStream::connect(("127.0.0.1", port)).await {
                let req = format!(
                    "GET /jsz HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nConnection: close\r\n\r\n"
                );
                if sock.write_all(req.as_bytes()).await.is_ok() {
                    let mut raw = Vec::new();
                    if sock.read_to_end(&mut raw).await.is_ok() {
                        if let Some(pos) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
                            if let Ok(json) =
                                serde_json::from_slice::<serde_json::Value>(&raw[pos + 4..])
                            {
                                node_json = Some(json);
                            }
                        }
                    }
                }
            }
            let Some(json) = node_json else {
                all_ready = false;
                break;
            };
            let meta = &json["meta_cluster"];
            let size = meta["cluster_size"].as_u64().unwrap_or(0);
            let leader = meta["leader"].as_str().unwrap_or("");
            if size != 3 || leader.is_empty() {
                all_ready = false;
                break;
            }
            match &agreed_leader {
                None => agreed_leader = Some(leader.to_owned()),
                Some(first) if first != leader => {
                    all_ready = false;
                    break;
                }
                _ => {}
            }
            if meta["replicas"].as_array().is_some_and(|replicas| {
                replicas.len() == 2
                    && replicas.iter().all(|replica| {
                        replica["current"].as_bool() == Some(true)
                            && !replica["offline"].as_bool().unwrap_or(false)
                    })
            }) {
                leader_has_current_replicas = true;
            }
        }
        if all_ready && leader_has_current_replicas {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "3-node NATS cluster never became ready with all 3 peers online"
        );
        for server in &mut servers {
            assert!(server.try_wait().unwrap().is_none(), "NATS exited early");
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }

    let nats = async_nats::connect(format!("nats://127.0.0.1:{}", client_ports[0]))
        .await
        .unwrap();
    let jetstream = async_nats::jetstream::new(nats.clone());

    let f = fixture().await;
    // Converge JOBS_WORK at R=3 so job consumer materialization works against the cluster.
    let jobs_config = crate::RuntimeConfig::from_toml_str(&format!(
        "[nats]\nservers = \"nats://127.0.0.1:{}\"\nreplicas = 3\n",
        client_ports[0]
    ))
    .unwrap();
    let expected_resources = crate::resources::ExpectedRuntimeResources::for_mode(
        crate::RuntimeMode::All,
        &jobs_config,
        async_nats::jetstream::stream::StorageType::File,
    );
    // Even after Raft `_meta_` membership converges, JetStream's `selectPeers`
    // marks a peer offline until its next `$SYS` `STATSZ` heartbeat lands.
    let converge_deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(30);
    loop {
        match expected_resources
            .converge_streams(nats.clone(), &crate::capacity::Shortages::default())
            .await
        {
            Ok(()) => break,
            Err(crate::supervisor::RuntimeError::Nats(error))
                if (error.contains("error code 10005") && error.contains("peer offline"))
                    || error.contains("timed out") =>
            {
                assert!(
                    tokio::time::Instant::now() < converge_deadline,
                    "converge_streams timed out waiting for peers to come online: {error}"
                );
                for server in &mut servers {
                    assert!(server.try_wait().unwrap().is_none(), "NATS exited early");
                }
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            }
            Err(error) => panic!("converge_streams failed: {error}"),
        }
    }

    let source = r#"
        model Payload { value: string; }
        model OpInput { value: string; }
        model OpOutput { value: string; }
        model OpUpdate { step: string; }
        api svc@v1 {
          title "Replicated"; description "Replicated resources";
          operation Run { input OpInput; output OpOutput; progress OpUpdate; }
          capabilities { capability ops.run { title "Use"; description "Use"; grants "Use"; allows { operation Run; } } }
        }
        service ClusterSvc {
          kv cache { title "Cache"; description "Replicated KV"; schema Payload; history 2; ttl 0; desired_max_value 16KiB; }
          store blobs { title "Blobs"; description "Replicated store"; ttl 0; desired_max_object 1KiB; }
          job work { title "Work"; description "Keyed work"; payload Payload; key_concurrency { path value; policy queue; } }
          implements svc;
        }
    "#;
    let graph = compile_project(
        &PackageManifest {
            package: PackageMetadata {
                name: "acme".into(),
                workspace: None,
                version: "1.0.0".parse().unwrap(),
            },
            sources: BTreeMap::from([("main".into(), "main.trellis".into())]),
            dependencies: BTreeMap::new(),
            generate: GenerateConfig::default(),
        },
        vec![SourceUnit {
            alias: "main".into(),
            path: PathBuf::from("main.trellis"),
            source: source.into(),
        }],
        BTreeMap::new(),
    )
    .unwrap();
    let package = PackageEvidence {
        root_package: graph.root().to_string(),
        root_digest: graph.root_digest().into(),
        packages: vec![PackageSourceEvidence {
            name: graph.root().to_string(),
            version: graph.root_package().version().clone(),
            digest: graph.root_digest().into(),
            source: canonical_package(&graph, graph.root(), CanonicalMode::Presentation).unwrap(),
        }],
    };
    let svc_part = graph
        .root_package()
        .participants()
        .values()
        .find(|p| p.name() == "ClusterSvc")
        .unwrap();
    let create: AuthDeploymentCreateRequest = serde_json::from_value(serde_json::json!({
        "packageEvidence": package,
        "participantId": svc_part.identity().as_str(),
        "kind": "service",
        "title": "ClusterSvc",
        "idempotencyKey": trellis_protocol::model::IdKind::IdempotencyKey.generate()
    }))
    .unwrap();

    // Step A: materialize first under R=1 (simulating a pre-fix / 1-node deployment),
    // then reopen with R=3 and verify in-place convergence.
    let store_r1 = f.store;
    let deployed = super::super::rpc_deployments::create_deployment(
        &store_r1,
        &mutation(&f.admin, &create),
        &create,
        NOW,
    )
    .await
    .unwrap();
    let deployment = deployed.deployment.deployment_id.to_string();
    let provision: AuthInstanceProvisionRequest = serde_json::from_value(serde_json::json!({
        "deploymentId": deployment,
        "identityPublicKey": URL_SAFE_NO_PAD.encode(SigningKey::from_bytes(&[91; 32]).verifying_key().as_bytes()),
        "title": "Cluster instance",
        "idempotencyKey": trellis_protocol::model::IdKind::IdempotencyKey.generate()
    }))
    .unwrap();
    super::super::rpc_deployments::provision_service_instance(
        &store_r1,
        &nats,
        &mutation(&f.admin, &provision),
        &provision,
        NOW,
    )
    .await
    .unwrap();
    let bindings_r1 =
        super::super::resources::materialize_native_kv(&store_r1, &nats, &deployment, NOW + 1)
            .await
            .unwrap();
    let kv_stream = format!("KV_{}", bindings_r1.kv["cache"].bucket);
    let obj_stream = format!("OBJ_{}", bindings_r1.store["blobs"].name);
    let jobs_ns = &bindings_r1.jobs.as_ref().unwrap().namespace;
    let jobs_keys_stream = format!("KV_JOBS_KEYS_{jobs_ns}");
    let op_kv_stream = format!("KV_trellis_operations_{deployment}");
    let op_obj_stream = format!("OBJ_trellis_operation_staging_{deployment}");

    for stream_name in [
        &kv_stream,
        &obj_stream,
        &jobs_keys_stream,
        &op_kv_stream,
        &op_obj_stream,
    ] {
        let replicas = jetstream
            .get_stream(stream_name)
            .await
            .unwrap()
            .info()
            .await
            .unwrap()
            .config
            .num_replicas;
        assert_eq!(replicas, 1, "{stream_name} should initially be R=1");
    }

    let pool = store_r1.pool().clone();
    drop(store_r1);
    let store_r3 = Arc::new(
        crate::platform::auth::tests::open_on_pool(pool, SigningKey::from_bytes(&[42; 32]), 3)
            .await,
    );
    let bindings_r3 =
        super::super::resources::materialize_native_kv(&store_r3, &nats, &deployment, NOW + 2)
            .await
            .unwrap();
    assert_eq!(
        bindings_r3.kv["cache"].bucket,
        bindings_r1.kv["cache"].bucket
    );

    // Verify all 5 stores converged to R=3 and work across cluster nodes.
    for stream_name in [
        &kv_stream,
        &obj_stream,
        &jobs_keys_stream,
        &op_kv_stream,
        &op_obj_stream,
    ] {
        let mut stream = jetstream.get_stream(stream_name).await.unwrap();
        let info = stream.info().await.unwrap();
        assert_eq!(
            info.config.num_replicas, 3,
            "{stream_name} must converge to R=3"
        );
    }
    // Write on node1 and read on node2 to verify cluster replication works end-to-end.
    jetstream
        .get_key_value(&bindings_r3.kv["cache"].bucket)
        .await
        .unwrap()
        .put("k", b"v".as_slice().into())
        .await
        .unwrap();
    let node2 = async_nats::connect(format!("nats://127.0.0.1:{}", client_ports[1]))
        .await
        .unwrap();
    let val = async_nats::jetstream::new(node2)
        .get_key_value(&bindings_r3.kv["cache"].bucket)
        .await
        .unwrap()
        .get("k")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(val.as_ref(), b"v");
    let _ = futures_util::stream::iter(servers.iter_mut()).count().await;
    for mut server in servers {
        let _ = server.kill().await;
    }
}
