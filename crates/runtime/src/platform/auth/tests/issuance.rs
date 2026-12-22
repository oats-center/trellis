use super::*;

#[tokio::test]
async fn latest_verified_oidc_claims_and_freshness_bound_issuance_without_removing_direct_rights() {
    let f = fixture().await;
    let provider = super::super::lifecycle::OidcProviderRegistration {
        provider_id: trellis_protocol::model::IdKind::OidcProvider.generate(),
        issuer: "https://identity.example".into(),
        display_name: "Identity".into(),
        client_id: "trellis".into(),
        sealed_client_secret: None,
        issuer_certificate: None,
        config: serde_json::json!({}),
        claim_freshness_seconds: 5,
        expected_revision: 0,
    };
    let provider_mutation = mutation(&f.admin, &provider);
    f.store
        .transaction("test_register_oidc", |tx| {
            let store = Arc::clone(&f.store);
            let provider = &provider;
            let provider_mutation = &provider_mutation;
            Box::pin(async move {
                store
                    .register_oidc_provider_in_transaction(tx, provider_mutation, provider, NOW)
                    .await
            })
        })
        .await
        .unwrap();
    let principal = f.principal.clone();
    let provider_id = provider.provider_id.clone();
    f.store
        .transaction("test_link_oidc", |tx| {
            let principal = principal.clone();
            let provider_id = provider_id.clone();
            Box::pin(async move {
                PostgresAuthorizationStore::link_oidc_identity_in(
                    tx.conn(),
                    &principal,
                    &provider_id,
                    "upstream-user",
                    NOW,
                )
                .await
            })
        })
        .await
        .unwrap();
    let role = trellis_protocol::model::IdKind::Role.generate();
    policy(
        &f.store,
        &f.admin,
        PolicyMutation::RolePut {
            role_id: role.clone(),
            expected_revision: 0,
            title: "OIDC reader".into(),
            description: String::new(),
            capabilities: vec![f.read.clone()],
        },
        NOW,
    )
    .await;
    policy(
        &f.store,
        &f.admin,
        PolicyMutation::OidcMappingPut {
            mapping_id: trellis_protocol::model::IdKind::OidcRoleMapping.generate(),
            provider_id: provider.provider_id.clone(),
            claim_name: "/groups".into(),
            claim_value: "readers".into(),
            role_ids: vec![role],
            expected_revision: 0,
        },
        NOW,
    )
    .await;
    policy(
        &f.store,
        &f.admin,
        PolicyMutation::CapabilityRevoke {
            principal_id: f.principal.clone(),
            capability_id: f.read.clone(),
            expected_revision: 1,
        },
        NOW,
    )
    .await;
    let mut login = VerifiedLogin {
        principal_id: f.principal.clone(),
        provider_id: Some(provider.provider_id.clone()),
        upstream_issuer: Some(provider.issuer.clone()),
        upstream_subject: Some("upstream-user".into()),
        verified_claims: Some(serde_json::json!({"groups":["readers"]})),
        expires_at: NOW + 3600,
    };
    let tenant_id = f.store.tenant_id().to_owned();
    let login_id = f
        .store
        .transaction("test_record_login", |tx| {
            let tenant_id = tenant_id.clone();
            let login = &login;
            Box::pin(async move {
                PostgresAuthorizationStore::record_verified_login_in(tx, &tenant_id, login, NOW)
                    .await
            })
        })
        .await
        .unwrap();
    let request = grant_request(&f.principal, &login_id, &f.read, &f.write, NOW);
    let grant = f
        .store
        .approve_grant(&mutation(&f.principal, &request), &request, NOW)
        .await
        .unwrap();
    let mut admission = f.admission.clone();
    admission.refresh_family_id = Some(oauth_family(&f.store, &grant, NOW, NOW + 86400).await);
    admission.credential = Credential::OAuthGrant(grant);
    let first = issue_authority(&f.store, &admission, None, NOW)
        .await
        .unwrap();
    assert_eq!(first.authority.unsigned.expires_at, NOW + 5);
    // A second linked identity at the same issuer must not replace the selected
    // identity's verified claims, even when its login is newer.
    f.store
        .transaction("test_link_oidc_other", |tx| {
            let principal = principal.clone();
            let provider_id = provider_id.clone();
            Box::pin(async move {
                PostgresAuthorizationStore::link_oidc_identity_in(
                    tx.conn(),
                    &principal,
                    &provider_id,
                    "another-upstream-user",
                    NOW,
                )
                .await
            })
        })
        .await
        .unwrap();
    let mut other_login = login.clone();
    other_login.upstream_subject = Some("another-upstream-user".into());
    other_login.verified_claims = Some(serde_json::json!({"groups":[]}));
    f.store
        .transaction("test_record_other_login", |tx| {
            let tenant_id = tenant_id.clone();
            let other_login = &other_login;
            Box::pin(async move {
                PostgresAuthorizationStore::record_verified_login_in(
                    tx,
                    &tenant_id,
                    other_login,
                    NOW,
                )
                .await
            })
        })
        .await
        .unwrap();
    let unchanged = issue_authority(
        &f.store,
        &admission,
        Some(&first.authority.unsigned.authorization_session_id),
        NOW,
    )
    .await
    .expect("another linked subject must not remove this grant's required role");
    assert!(unchanged
        .authority
        .unsigned
        .capabilities
        .iter()
        .any(|cap| cap.capability_id == f.read));
    login.verified_claims = Some(serde_json::json!({"groups":[]}));
    f.store
        .transaction("test_record_login_empty", |tx| {
            let tenant_id = tenant_id.clone();
            let login = &login;
            Box::pin(async move {
                PostgresAuthorizationStore::record_verified_login_in(tx, &tenant_id, login, NOW + 1)
                    .await
            })
        })
        .await
        .unwrap();
    assert!(matches!(
        issue_authority(
            &f.store,
            &admission,
            Some(&first.authority.unsigned.authorization_session_id),
            NOW + 1
        )
        .await,
        Err(AuthError::Retired)
    ));
    other_login.verified_claims = Some(serde_json::json!({"groups":["readers"]}));
    f.store
        .transaction("test_record_other_login_readers", |tx| {
            let tenant_id = tenant_id.clone();
            let other_login = &other_login;
            Box::pin(async move {
                PostgresAuthorizationStore::record_verified_login_in(
                    tx,
                    &tenant_id,
                    other_login,
                    NOW + 1,
                )
                .await
            })
        })
        .await
        .unwrap();
    assert!(
        matches!(
            issue_authority(&f.store, &admission, None, NOW + 1).await,
            Err(AuthError::RequiredMissing)
        ),
        "another linked subject must not supply this grant's missing role"
    );
    login.verified_claims = Some(serde_json::json!({"groups":["readers"]}));
    f.store
        .transaction("test_record_login_restored", |tx| {
            let tenant_id = tenant_id.clone();
            let login = &login;
            Box::pin(async move {
                PostgresAuthorizationStore::record_verified_login_in(tx, &tenant_id, login, NOW + 2)
                    .await
            })
        })
        .await
        .unwrap();
    let second = issue_authority(&f.store, &admission, None, NOW + 2)
        .await
        .unwrap();
    assert_ne!(
        second.authority.unsigned.authorization_session_id,
        first.authority.unsigned.authorization_session_id
    );
    assert!(matches!(
        issue_authority(&f.store, &admission, None, NOW + 8).await,
        Err(AuthError::RequiredMissing)
    ));
    policy(
        &f.store,
        &f.admin,
        PolicyMutation::CapabilityGrant {
            principal_id: f.principal.clone(),
            capability_id: f.read.clone(),
            expected_revision: 0,
            expires_at: None,
        },
        NOW + 8,
    )
    .await;
    let direct = issue_authority(&f.store, &admission, None, NOW + 8)
        .await
        .unwrap();
    assert_eq!(direct.authority.unsigned.expires_at, NOW + 68);
    assert!(direct
        .authority
        .unsigned
        .capabilities
        .iter()
        .any(|cap| cap.capability_id == f.read));
}

#[tokio::test]
async fn issues_verifiable_authority_and_retains_it_after_restart_and_expiry() {
    let f = fixture().await;
    let issued = issue_authority(&f.store, &f.admission, None, NOW)
        .await
        .unwrap();
    let issuer = f.store.issuer().await.unwrap();
    let policy = SessionAuthorityVerificationPolicy {
        now_unix_seconds: NOW,
        allowed_clock_skew_seconds: 5,
        maximum_authority_lifetime_seconds: 60,
        maximum_authority_bytes: 65536,
        maximum_entries: 256,
    };
    let verified = verify_session_authority(SessionAuthorityVerificationInput {
        issuer: &issuer,
        trellis_instance_id: "IN01ARZ3NDEKTSV4RRFFQ69G5FAV",
        transport_audience: account_key(),
        authority: &issued.authority,
        policy: &policy,
        purpose: SessionAuthorityPurpose::Live,
        revocation_cutoff: None,
    })
    .unwrap();
    assert_eq!(verified.digest(), issued.digest);
    assert_eq!(issued.authority.unsigned.capabilities.len(), 2);
    let pool = f.store.pool().clone();
    drop(f.store);
    let restarted = open_on_pool(pool, SigningKey::from_bytes(&[42; 32]), 1).await;
    restarted
        .prune_expired_artifacts(NOW + 10000)
        .await
        .unwrap();
    assert_eq!(
        resolve_authority(&restarted, &issued.digest).await.unwrap(),
        issued.authority
    );
}

#[tokio::test]
async fn union_survives_one_entitlement_path_and_required_loss_retires_the_session() {
    let f = fixture().await;
    let role_id = trellis_protocol::model::IdKind::Role.generate();
    policy(
        &f.store,
        &f.admin,
        PolicyMutation::RolePut {
            role_id: role_id.clone(),
            expected_revision: 0,
            title: "Reader".into(),
            description: String::new(),
            capabilities: vec![f.read.clone()],
        },
        NOW,
    )
    .await;
    policy(
        &f.store,
        &f.admin,
        PolicyMutation::RoleAssign {
            principal_id: f.principal.clone(),
            role_id: role_id.clone(),
            expected_revision: 0,
            expires_at: None,
        },
        NOW,
    )
    .await;
    let issued = issue_authority(&f.store, &f.admission, None, NOW)
        .await
        .unwrap();
    policy(
        &f.store,
        &f.admin,
        PolicyMutation::CapabilityRevoke {
            principal_id: f.principal.clone(),
            capability_id: f.read.clone(),
            expected_revision: 1,
        },
        NOW + 1,
    )
    .await;
    drain(&f.store, NOW + 1).await;
    assert!(f
        .store
        .resolve_revocation(&issued.authority.unsigned.authorization_session_id)
        .await
        .unwrap()
        .is_none());
    policy(
        &f.store,
        &f.admin,
        PolicyMutation::RoleRevoke {
            principal_id: f.principal.clone(),
            role_id,
            expected_revision: 1,
        },
        NOW + 2,
    )
    .await;
    drain(&f.store, NOW + 2).await;
    assert_eq!(
        crate::platform::auth::tests::session_status(
            &f.store,
            &issued.authority.unsigned.authorization_session_id
        )
        .await
        .state,
        trellis_protocol::AuthorizationSessionState::Superseded,
    );
    assert!(f
        .store
        .resolve_revocation(&issued.authority.unsigned.authorization_session_id)
        .await
        .unwrap()
        .is_some());
    assert!(matches!(
        issue_authority(&f.store, &f.admission, None, NOW + 2).await,
        Err(AuthError::RequiredMissing)
    ));
}

#[tokio::test]
async fn optional_reduction_requires_new_logical_id_and_old_admission_stays_closed() {
    let mut f = fixture().await;
    f.admission.inbox_prefix =
        trellis_protocol::admission_inbox_prefix(&f.admission.session_public_key).unwrap();
    let issued = issue_authority(&f.store, &f.admission, None, NOW)
        .await
        .unwrap();
    let session = &issued.authority.unsigned.authorization_session_id;
    let nkey = nkeys::KeyPair::new_from_raw(nkeys::KeyPairType::User, [9; 32])
        .unwrap()
        .public_key();
    let admission_bytes = fixture_admission(&f, &nkey, NOW).await;
    let (attachment, _) = f
        .store
        .admit_connection(
            &admission_bytes,
            &nkey,
            &nkey,
            ("broker", 1, "challenge-1"),
            NOW,
        )
        .await
        .unwrap();
    policy(
        &f.store,
        &f.admin,
        PolicyMutation::CapabilityRevoke {
            principal_id: f.principal.clone(),
            capability_id: f.write.clone(),
            expected_revision: 1,
        },
        NOW + 1,
    )
    .await;
    // The admitted socket cannot renew old authority before enforcement scans it.
    let subject = trellis_protocol::admission_get_subject(&f.admission.session_public_key).unwrap();
    let reply = format!("{}.renewal", f.admission.inbox_prefix);
    let request = trellis_protocol::sign_admission_get(
        trellis_protocol::AdmissionGet {
            trellis_instance_id: f.store.settings.instance_id.clone(),
            runtime_id: f.admission.runtime_id.clone(),
            session_public_key: f.admission.session_public_key.clone(),
            attachment_id: attachment.attachment_id,
            request_nonce: URL_SAFE_NO_PAD.encode([23; 16]),
            issued_at: NOW + 1,
        },
        &subject,
        &reply,
        &SigningKey::from_bytes(&[9; 32]),
    )
    .unwrap();
    assert!(matches!(
        f.store
            .own_context(
                &serde_json::to_vec(&request).unwrap(),
                &subject,
                &reply,
                NOW + 1
            )
            .await,
        Err(AuthError::Retired)
    ));
    assert!(matches!(
        issue_authority(&f.store, &f.admission, Some(session), NOW + 1).await,
        Err(AuthError::Retired)
    ));
    let replacement = issue_authority(&f.store, &f.admission, None, NOW + 1)
        .await
        .unwrap();
    assert_ne!(
        replacement.authority.unsigned.authorization_session_id,
        *session
    );
    assert_eq!(
        replacement
            .authority
            .unsigned
            .capabilities
            .iter()
            .map(|cap| cap.capability_id.as_str())
            .collect::<Vec<_>>(),
        vec![f.read.as_str()]
    );
    let replacement_session = &replacement.authority.unsigned.authorization_session_id;
    policy(
        &f.store,
        &f.admin,
        PolicyMutation::CapabilityGrant {
            principal_id: f.principal.clone(),
            capability_id: f.write.clone(),
            expected_revision: 0,
            expires_at: Some(NOW + 10),
        },
        NOW + 2,
    )
    .await;
    while f.store.enforce_next_page(NOW + 2).await.unwrap().is_some() {}
    assert!(f
        .store
        .resolve_revocation(replacement_session)
        .await
        .unwrap()
        .is_none());
    let expanded = issue_authority(&f.store, &f.admission, Some(replacement_session), NOW + 3)
        .await
        .unwrap();
    assert_eq!(
        expanded.authority.unsigned.authorization_session_id,
        *replacement_session
    );
    assert!(expanded
        .authority
        .unsigned
        .capabilities
        .iter()
        .any(|cap| cap.capability_id == f.write));
    assert_eq!(expanded.authority.unsigned.expires_at, NOW + 10);
    // The short-lived write context is no longer usable, but the earlier read
    // context still is. A spent permission deadline cannot become a root limit.
    let read_only = issue_authority(&f.store, &f.admission, Some(replacement_session), NOW + 16)
        .await
        .unwrap();
    assert_eq!(
        read_only.authority.unsigned.authorization_session_id,
        *replacement_session
    );
    assert!(!read_only
        .authority
        .unsigned
        .capabilities
        .iter()
        .any(|cap| cap.capability_id == f.write));
    assert!(read_only.authority.unsigned.expires_at > replacement.authority.unsigned.expires_at);
    assert!(matches!(
        issue_authority(&f.store, &f.admission, Some(session), NOW + 16).await,
        Err(AuthError::Retired)
    ));
}

#[tokio::test]
async fn sdk_dispatch_checks_signed_bytes_new_membership_and_session_retirement() {
    use trellis_protocol::{sign_session_request, SessionRequest};
    use trellis_rs::client::{AuthorizationVerificationCore, RequestVerificationInput};

    let f = fixture().await;
    let issued = issue_authority(&f.store, &f.admission, None, NOW)
        .await
        .unwrap();
    let updated = SOURCE.replace("allows { rpc Get; }", "allows { rpc Get; rpc Export; }");
    let catalog = accept(&f.store, &f.admin, &updated, false, NOW + 1).await;
    let renewed = issue_authority(
        &f.store,
        &f.admission,
        Some(&issued.authority.unsigned.authorization_session_id),
        NOW + 1,
    )
    .await
    .unwrap();
    let issuer = f.store.issuer().await.unwrap();
    let catalog = trellis_protocol::AuthenticatedCatalog::authenticate(
        catalog,
        &issuer,
        "IN01ARZ3NDEKTSV4RRFFQ69G5FAV",
        account_key(),
    )
    .unwrap();
    let policy = SessionAuthorityVerificationPolicy {
        now_unix_seconds: NOW + 1,
        allowed_clock_skew_seconds: 5,
        maximum_authority_lifetime_seconds: 60,
        maximum_authority_bytes: 65536,
        maximum_entries: 256,
    };
    let verifier = AuthorizationVerificationCore::new();
    let action = CatalogActionIdentity {
        kind: ApiSurfaceKind::Rpc,
        name: "Export".into(),
        direction: PermissionAction::Call,
    };
    for (candidate, allowed) in [(&issued, false), (&renewed, true)] {
        let authority = Arc::new(
            verify_session_authority(SessionAuthorityVerificationInput {
                issuer: &issuer,
                trellis_instance_id: "IN01ARZ3NDEKTSV4RRFFQ69G5FAV",
                transport_audience: account_key(),
                authority: &candidate.authority,
                policy: &policy,
                purpose: SessionAuthorityPurpose::Live,
                revocation_cutoff: None,
            })
            .unwrap(),
        );
        let api = &candidate.authority.unsigned.apis[0];
        let request = SessionRequest {
            authority_digest: candidate.digest.clone(),
            api_id: api.api_id.clone(),
            api_generation: api.generation,
            accepted_revision: api.accepted_revision,
            action: "Export".into(),
            subject: "test.Export".into(),
            reply_subject: Some(format!(
                "{}.reply",
                candidate.authority.unsigned.inbox_prefix
            )),
            request_id: trellis_protocol::model::IdKind::Request.generate(),
            issued_at: NOW + 1,
        };
        let payload = br#"{"id":"sample"}"#;
        let proof =
            sign_session_request(&request, payload, &SigningKey::from_bytes(&[9; 32])).unwrap();
        let verify = |bytes: &[u8], revoked| {
            verifier.verify_request(RequestVerificationInput {
                authority: authority.clone(),
                request: &request,
                payload: bytes,
                proof: &proof,
                policy: &policy,
                known_revoked: revoked,
                catalog: &catalog,
                catalog_issuer: &issuer,
                action: &action,
            })
        };
        assert_eq!(verify(payload, false).is_ok(), allowed);
        assert!(verify(br#"{"id":"substituted"}"#, false).is_err());
        assert!(verify(payload, true).is_err());
        if allowed {
            let verified = verify(payload, false).unwrap();
            assert_eq!(verified.caller().principal_id, f.principal);
            assert_eq!(verified.request().request_id, request.request_id);
        }
    }
}
