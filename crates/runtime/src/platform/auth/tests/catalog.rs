use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn force_replacement_fences_old_providers_but_only_changed_meanings_need_new_consent() {
    let f = fixture().await;
    let source = SOURCE
        .replace("service Reader", "service Provider")
        .replace("{ use documents", "{ implements documents; use documents");
    let proposed = evidence(&source);
    let graph = trellis_idl::compile_evidence(proposed.clone()).unwrap();
    let participant = graph
        .root_package()
        .participants()
        .keys()
        .next()
        .unwrap()
        .to_string();
    let provisioning = DeploymentProvisioning {
        evidence: proposed,
        participant_id: participant,
        expected_api_generations: BTreeMap::from([(f.api.clone(), 1)]),
        identity_public_key: URL_SAFE_NO_PAD
            .encode(SigningKey::from_bytes(&[11; 32]).verifying_key().as_bytes()),
        resource_commitments: serde_json::json!({}),
        expires_at: None,
    };
    let provisioned = f
        .store
        .provision_deployment(&mutation(&f.admin, &provisioning), &provisioning, NOW)
        .await
        .unwrap();
    let mut provider = f.admission.clone();
    provider.credential = Credential::ProvisionedIdentity(provisioned.identity_key_id);
    provider.refresh_family_id = None;
    let initial = issue_authority(&f.store, &provider, None, NOW)
        .await
        .unwrap();
    let certificate: trellis_protocol::SignedProviderCertificate = serde_json::from_slice(
        &f.store
            .resolve_verification_material(
                "provider",
                &initial.authority.unsigned.provider_bindings[0].provider_certificate_digest,
            )
            .await
            .unwrap(),
    )
    .unwrap();
    certificate
        .verify(
            &f.store.issuer().await.unwrap(),
            "IN01ARZ3NDEKTSV4RRFFQ69G5FAV",
            account_key(),
            NOW,
        )
        .unwrap();
    let expansion = SOURCE.replace(
        "rpc Export",
        "rpc Archive { input Document; output Document; } rpc Export",
    );
    accept(&f.store, &f.admin, &expansion, false, NOW + 1).await;
    let compatible = issue_authority(
        &f.store,
        &provider,
        Some(&initial.authority.unsigned.authorization_session_id),
        NOW + 1,
    )
    .await
    .unwrap();
    let certificate: trellis_protocol::SignedProviderCertificate = serde_json::from_slice(
        &f.store
            .resolve_verification_material(
                "provider",
                &compatible.authority.unsigned.provider_bindings[0].provider_certificate_digest,
            )
            .await
            .unwrap(),
    )
    .unwrap();
    assert!(!certificate
        .implemented_actions
        .iter()
        .any(|action| action.name == "Archive"));
    let changed = expansion.replace("Changes contents.", "Changes and publishes contents.");
    let start = Arc::new(tokio::sync::Barrier::new(2));
    let issuer = {
        let store = Arc::clone(&f.store);
        let provider = provider.clone();
        let session = initial.authority.unsigned.authorization_session_id.clone();
        let start = Arc::clone(&start);
        tokio::spawn(async move {
            start.wait().await;
            let mut results = Vec::with_capacity(32);
            for _ in 0..32 {
                results.push(issue_authority(&store, &provider, Some(&session), NOW + 2).await);
            }
            results
        })
    };
    start.wait().await;
    accept(&f.store, &f.admin, &changed, true, NOW + 2).await;
    let concurrent = issuer.await.unwrap();
    for issuance in concurrent {
        match issuance {
            Ok(issued) => assert_eq!(issued.authority.unsigned.apis[0].generation.get(), 1),
            Err(AuthError::Denied | AuthError::Retired) => {}
            Err(error) => panic!("unexpected concurrent provider issuance failure: {error}"),
        }
    }
    // The replaced build no longer provides the API: it may only submit a
    // build that does.
    let fenced = issue_authority(&f.store, &provider, None, NOW + 2)
        .await
        .unwrap();
    assert!(!fenced
        .authority
        .unsigned
        .apis
        .iter()
        .any(|api| api.api_id == f.api));
    assert!(fenced.authority.unsigned.provider_bindings.is_empty());
    assert_eq!(
        fenced
            .authority
            .unsigned
            .capabilities
            .iter()
            .map(|cap| cap.capability_id.as_str())
            .collect::<Vec<_>>(),
        ["trellis.auth.v1:serviceUpdates.submit"]
    );
    let user = issue_authority(&f.store, &f.admission, None, NOW + 2)
        .await
        .unwrap();
    assert!(user
        .authority
        .unsigned
        .capabilities
        .iter()
        .any(|cap| cap.capability_id == f.read));
    assert!(!user
        .authority
        .unsigned
        .capabilities
        .iter()
        .any(|cap| cap.capability_id == f.write));
    assert_eq!(user.authority.unsigned.apis[0].generation.get(), 2);
}

#[tokio::test]
async fn generated_review_request_preserves_canonical_evidence_for_breakage_review() {
    let f = fixture().await;
    let proposed = evidence(&SOURCE.replace(
        "model Document { id: string; }",
        "model Document { id: string; requiredValue: string; }",
    ));
    let request: trellis_runtime_apis::types::AuthApiReviewRequest =
        serde_json::from_value(serde_json::json!({
            "apiId": f.api,
            "packageEvidence": proposed,
        }))
        .unwrap();
    let decoded: trellis_runtime_apis::types::AuthApiReviewRequest =
        serde_json::from_slice(&serde_json::to_vec(&request).unwrap()).unwrap();
    let review = f
        .store
        .review_api(
            &f.admin,
            serde_json::from_value(serde_json::to_value(decoded.package_evidence).unwrap())
                .unwrap(),
            &decoded.api_id,
            NOW + 1,
        )
        .await
        .unwrap();
    assert!(!review.compatible);
    assert!(!review.breaking_changes.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_acceptance_preserves_coherent_authority_and_old_membership_limits() {
    let f = fixture().await;
    let issued = issue_authority(&f.store, &f.admission, None, NOW)
        .await
        .unwrap();
    let updated = SOURCE.replace("allows { rpc Get; }", "allows { rpc Get; rpc Export; }");
    let start = Arc::new(tokio::sync::Barrier::new(2));
    let issuer = {
        let store = Arc::clone(&f.store);
        let admission = f.admission.clone();
        let session = issued.authority.unsigned.authorization_session_id.clone();
        let start = Arc::clone(&start);
        tokio::spawn(async move {
            start.wait().await;
            let mut results = Vec::with_capacity(32);
            for _ in 0..32 {
                results.push(
                    issue_authority(&store, &admission, Some(&session), NOW + 1)
                        .await
                        .unwrap(),
                );
            }
            results
        })
    };
    start.wait().await;
    let catalog = accept(&f.store, &f.admin, &updated, false, NOW + 1).await;
    let concurrent = issuer.await.unwrap();
    let action = CatalogActionIdentity {
        kind: ApiSurfaceKind::Rpc,
        name: "Export".into(),
        direction: PermissionAction::Call,
    };
    catalog
        .verify(
            &f.store.issuer().await.unwrap(),
            "IN01ARZ3NDEKTSV4RRFFQ69G5FAV",
            account_key(),
        )
        .unwrap();
    assert!(!catalog.authorizes(&issued.authority, &action));
    for candidate in concurrent {
        let snapshot = &candidate.authority.unsigned.apis[0];
        let bytes = f
            .store
            .resolve_verification_material("catalog", &snapshot.catalog_snapshot_digest)
            .await
            .unwrap();
        let committed: trellis_protocol::SignedCatalogSnapshot =
            serde_json::from_slice(&bytes).unwrap();
        committed
            .verify(
                &f.store.issuer().await.unwrap(),
                "IN01ARZ3NDEKTSV4RRFFQ69G5FAV",
                account_key(),
            )
            .unwrap();
        // Current-catalog dispatch must agree with the immutable catalog
        // actually committed in this context, on either side of acceptance.
        assert_eq!(
            catalog.authorizes(&candidate.authority, &action),
            committed.authorizes(&candidate.authority, &action)
        );
        assert_eq!(snapshot.accepted_revision, committed.accepted_revision);
    }
    let renewed = issue_authority(
        &f.store,
        &f.admission,
        Some(&issued.authority.unsigned.authorization_session_id),
        NOW + 1,
    )
    .await
    .unwrap();
    assert_eq!(
        renewed.authority.unsigned.authorization_session_id,
        issued.authority.unsigned.authorization_session_id
    );
    assert!(catalog.authorizes(&renewed.authority, &action));
}

#[tokio::test]
async fn stale_review_and_force_without_privilege_are_atomic_failures() {
    let f = fixture().await;
    let changed = SOURCE.replace("id: string;", "id: string; mandatory: string;");
    let review = f
        .store
        .review_api(&f.admin, evidence(&changed), &f.api, NOW)
        .await
        .unwrap();
    assert!(!review.compatible);
    let acceptance = ApiAcceptance {
        review_id: review.review_id.clone(),
        reviewed_digest: review.definition_digest.clone(),
        force: false,
        acknowledge_breakage: false,
        confirm_consent_meanings: false,
        materially_changed: vec![],
        policy_edits: vec![],
    };
    assert!(matches!(
        f.store
            .accept_api(&mutation(&f.admin, &acceptance), &acceptance, NOW)
            .await,
        Err(AuthError::Denied)
    ));
    accept(&f.store, &f.admin, SOURCE, false, NOW + 1).await;
    let forced = ApiAcceptance {
        force: true,
        acknowledge_breakage: true,
        confirm_consent_meanings: true,
        ..acceptance
    };
    assert!(matches!(
        f.store
            .accept_api(&mutation(&f.admin, &forced), &forced, NOW + 2)
            .await,
        Err(AuthError::Conflict(_))
    ));
    assert_eq!(
        f.store
            .current_catalog(&f.api)
            .await
            .unwrap()
            .generation
            .get(),
        1
    );
    let manager = create_user(&f.store, &f.admin, NOW).await;
    administer(
        &f.store,
        &f.admin,
        &manager,
        &[Administration::AcceptApis],
        NOW,
    )
    .await;
    let review = f
        .store
        .review_api(&manager, evidence(&changed), &f.api, NOW + 2)
        .await
        .unwrap();
    let forced = ApiAcceptance {
        review_id: review.review_id,
        reviewed_digest: review.definition_digest,
        ..forced
    };
    assert!(matches!(
        f.store
            .accept_api(&mutation(&manager, &forced), &forced, NOW + 2)
            .await,
        Err(AuthError::Denied)
    ));
    assert_eq!(
        f.store
            .current_catalog(&f.api)
            .await
            .unwrap()
            .generation
            .get(),
        1
    );
}

#[tokio::test]
async fn acceptance_role_edits_need_platform_management_to_bundle_administration() {
    let f = fixture().await;
    let manager = create_user(&f.store, &f.admin, NOW).await;
    administer(
        &f.store,
        &f.admin,
        &manager,
        &[Administration::AcceptApis, Administration::ManageRoles],
        NOW,
    )
    .await;
    let expansion = SOURCE.replace(
        "rpc Export",
        "rpc Archive { input Document; output Document; } rpc Export",
    );
    let role_id = trellis_protocol::model::IdKind::Role.generate();
    let accept_with = |actor: String, capability: String, now: i64| {
        let store = Arc::clone(&f.store);
        let expansion = expansion.clone();
        let api = f.api.clone();
        let role_id = role_id.clone();
        async move {
            let review = store
                .review_api(&actor, evidence(&expansion), &api, now)
                .await
                .unwrap();
            let acceptance = ApiAcceptance {
                review_id: review.review_id,
                reviewed_digest: review.definition_digest,
                force: false,
                acknowledge_breakage: false,
                confirm_consent_meanings: false,
                materially_changed: review.consent_changes,
                policy_edits: vec![PolicyMutation::RolePut {
                    role_id,
                    expected_revision: 0,
                    title: "Bundled".into(),
                    description: String::new(),
                    capabilities: vec![capability],
                }],
            };
            store
                .accept_api(&mutation(&actor, &acceptance), &acceptance, now)
                .await
        }
    };
    let role_exists = || {
        let pool = f.store.pool().clone();
        let role_id = role_id.clone();
        async move {
            sqlx::query_scalar::<_, bool>(
                "SELECT EXISTS(SELECT 1 FROM trellis_platform.roles WHERE role_id = $1)",
            )
            .bind(&role_id)
            .fetch_one(&pool)
            .await
            .unwrap()
        }
    };
    let before = f
        .store
        .current_catalog(&f.api)
        .await
        .unwrap()
        .accepted_revision;

    assert!(matches!(
        accept_with(
            manager.clone(),
            Administration::ManagePlatform.capability_id().into(),
            NOW + 1
        )
        .await,
        Err(AuthError::Denied)
    ));
    assert_eq!(
        f.store
            .current_catalog(&f.api)
            .await
            .unwrap()
            .accepted_revision,
        before
    );
    assert!(!role_exists().await);

    accept_with(manager, f.read.clone(), NOW + 2).await.unwrap();
    assert!(role_exists().await);
}
