use super::*;

#[tokio::test]
async fn shortened_deadline_retires_outstanding_context_unless_another_path_preserves_it() {
    for alternative in [false, true] {
        let f = fixture().await;
        if alternative {
            let role_id = trellis_protocol::model::IdKind::Role.generate();
            policy(
                &f.store,
                &f.admin,
                PolicyMutation::RolePut {
                    role_id: role_id.clone(),
                    expected_revision: 0,
                    title: "Readers".into(),
                    description: "Independent read entitlement".into(),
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
                    role_id,
                    expected_revision: 0,
                    expires_at: None,
                },
                NOW,
            )
            .await;
        }
        while f.store.enforce_next_page(NOW).await.unwrap().is_some() {}
        let issued = issue_authority(&f.store, &f.admission, None, NOW)
            .await
            .unwrap();
        let session = &issued.authority.unsigned.authorization_session_id;
        policy(
            &f.store,
            &f.admin,
            PolicyMutation::CapabilityGrant {
                principal_id: f.principal.clone(),
                capability_id: f.read.clone(),
                expected_revision: 1,
                expires_at: Some(NOW + 10),
            },
            NOW + 1,
        )
        .await;
        while f.store.enforce_next_page(NOW + 1).await.unwrap().is_some() {}
        if alternative {
            assert!(f.store.resolve_revocation(session).await.unwrap().is_none());
            let renewed = issue_authority(&f.store, &f.admission, Some(session), NOW + 2)
                .await
                .unwrap();
            assert_eq!(
                renewed.authority.unsigned.authorization_session_id,
                *session
            );
            assert!(renewed.authority.unsigned.expires_at > NOW + 10);
        } else {
            let cutoff = f.store.resolve_revocation(session).await.unwrap().unwrap();
            assert_eq!(cutoff.effective_cutoff, NOW + 1);
            assert!(matches!(
                issue_authority(&f.store, &f.admission, Some(session), NOW + 2).await,
                Err(AuthError::Retired)
            ));
            let replacement = issue_authority(&f.store, &f.admission, None, NOW + 2)
                .await
                .unwrap();
            assert_ne!(
                replacement.authority.unsigned.authorization_session_id,
                *session
            );
            assert_eq!(replacement.authority.unsigned.expires_at, NOW + 10);
        }
    }
}

#[tokio::test]
async fn remembered_decline_enforces_existing_sessions_without_a_renewal() {
    let f = fixture().await;
    let issued = issue_authority(&f.store, &f.admission, None, NOW)
        .await
        .unwrap();
    while f.store.enforce_next_page(NOW).await.unwrap().is_some() {}
    let tenant_id = f.store.tenant_id().to_owned();
    let principal = f.principal.clone();
    let login = f
        .store
        .transaction("test_record_login", |tx| {
            let tenant_id = tenant_id.clone();
            let principal = principal.clone();
            Box::pin(async move {
                PostgresAuthorizationStore::record_verified_login_in(
                    tx,
                    &tenant_id,
                    &VerifiedLogin {
                        principal_id: principal,
                        provider_id: None,
                        upstream_issuer: None,
                        upstream_subject: None,
                        verified_claims: None,
                        expires_at: NOW + 3600,
                    },
                    NOW + 1,
                )
                .await
            })
        })
        .await
        .unwrap();
    let mut approval = grant_request(&f.principal, &login, &f.read, &f.write, NOW + 1);
    approval.approved = vec![f.read.clone()];
    approval.declined = vec![f.write.clone()];
    f.store
        .approve_grant(&mutation(&f.principal, &approval), &approval, NOW + 1)
        .await
        .unwrap();
    while f.store.enforce_next_page(NOW + 1).await.unwrap().is_some() {}
    let session = &issued.authority.unsigned.authorization_session_id;
    assert!(f.store.resolve_revocation(session).await.unwrap().is_some());
    assert!(matches!(
        issue_authority(&f.store, &f.admission, Some(session), NOW + 1).await,
        Err(AuthError::Retired)
    ));
    let replacement = issue_authority(&f.store, &f.admission, None, NOW + 1)
        .await
        .unwrap();
    assert!(!replacement
        .authority
        .unsigned
        .capabilities
        .iter()
        .any(|cap| cap.capability_id == f.write));
}

#[tokio::test]
async fn fresh_approval_overrides_old_choices_but_honors_later_withdrawal() {
    for expired in [false, true] {
        let f = fixture().await;
        let tenant_id = f.store.tenant_id().to_owned();
        let principal = f.principal.clone();
        let login = f
            .store
            .transaction("test_record_login", |tx| {
                let tenant_id = tenant_id.clone();
                let principal = principal.clone();
                Box::pin(async move {
                    PostgresAuthorizationStore::record_verified_login_in(
                        tx,
                        &tenant_id,
                        &VerifiedLogin {
                            principal_id: principal,
                            provider_id: None,
                            upstream_issuer: None,
                            upstream_subject: None,
                            verified_claims: None,
                            expires_at: NOW + 3600,
                        },
                        NOW,
                    )
                    .await
                })
            })
            .await
            .unwrap();
        let mut remembered = grant_request(&f.principal, &login, &f.read, &f.write, NOW);
        if expired {
            remembered.remember_until = Some(NOW + 2);
        } else {
            remembered.approved = vec![f.read.clone()];
            remembered.declined = vec![f.write.clone()];
        }
        f.store
            .approve_grant(&mutation(&f.principal, &remembered), &remembered, NOW + 1)
            .await
            .unwrap();
        // The decline case shares a timestamp with the fresh approval: consent
        // provenance must not depend on wall-clock ordering within a second.
        let now = if expired { NOW + 3 } else { NOW + 1 };
        let mut explicit = grant_request(&f.principal, &login, &f.read, &f.write, now);
        explicit.selection.required.push(f.write.clone());
        explicit.selection.optional.clear();
        let mut invalid_reuse = explicit.clone();
        invalid_reuse.reused_remembered = vec![f.write.clone()];
        assert!(matches!(
            f.store
                .approve_grant(&mutation(&f.principal, &invalid_reuse), &invalid_reuse, now)
                .await,
            Err(AuthError::Denied)
        ));
        let grant = f
            .store
            .approve_grant(&mutation(&f.principal, &explicit), &explicit, now)
            .await
            .unwrap();
        let mut admission = f.admission.clone();
        admission.refresh_family_id = Some(oauth_family(&f.store, &grant, NOW, NOW + 86400).await);
        admission.credential = Credential::OAuthGrant(grant);
        let issued = issue_authority(&f.store, &admission, None, now)
            .await
            .unwrap();
        assert!(issued
            .authority
            .unsigned
            .capabilities
            .iter()
            .any(|cap| cap.capability_id == f.write));
        let mut previous = f.admission.clone();
        previous.runtime_id = URL_SAFE_NO_PAD.encode([8; 16]);
        // Every answer is remembered, so the fresh approval is the binding's
        // latest decision and reaches the earlier grant too, whatever it held
        // before: a decline or an approval that expired.
        let previous = issue_authority(&f.store, &previous, None, now)
            .await
            .unwrap();
        assert!(previous
            .authority
            .unsigned
            .capabilities
            .iter()
            .any(|cap| cap.capability_id == f.write));
        while f.store.enforce_next_page(now).await.unwrap().is_some() {}
        assert!(f
            .store
            .resolve_revocation(&issued.authority.unsigned.authorization_session_id)
            .await
            .unwrap()
            .is_none());
        remembered.approved = vec![f.read.clone()];
        remembered.declined = vec![f.write.clone()];
        remembered.remember_until = None;
        f.store
            .approve_grant(&mutation(&f.principal, &remembered), &remembered, now)
            .await
            .unwrap();
        while f.store.enforce_next_page(now).await.unwrap().is_some() {}
        assert!(f
            .store
            .resolve_revocation(&issued.authority.unsigned.authorization_session_id)
            .await
            .unwrap()
            .is_some());
        let fresh_grant = f
            .store
            .approve_grant(&mutation(&f.principal, &explicit), &explicit, now)
            .await
            .unwrap();
        admission.refresh_family_id =
            Some(oauth_family(&f.store, &fresh_grant, NOW, NOW + 86400).await);
        admission.credential = Credential::OAuthGrant(fresh_grant);
        let fresh = issue_authority(&f.store, &admission, None, now)
            .await
            .unwrap();
        policy(
            &f.store,
            &f.admin,
            PolicyMutation::ConsentRevoke {
                principal_id: f.principal.clone(),
                client_id: explicit.client_id,
                binding_kind: explicit.binding_kind,
                binding_value: explicit.binding_value,
                capability_id: Some(f.write.clone()),
            },
            now,
        )
        .await;
        while f.store.enforce_next_page(now).await.unwrap().is_some() {}
        assert!(f
            .store
            .resolve_revocation(&fresh.authority.unsigned.authorization_session_id)
            .await
            .unwrap()
            .is_some());
    }
}

#[tokio::test]
async fn reused_remembered_approval_keeps_its_deadline_and_cannot_be_renewed_after_expiry() {
    let f = fixture().await;
    let tenant_id = f.store.tenant_id().to_owned();
    let principal = f.principal.clone();
    let login = f
        .store
        .transaction("test_record_login", |tx| {
            let tenant_id = tenant_id.clone();
            let principal = principal.clone();
            Box::pin(async move {
                PostgresAuthorizationStore::record_verified_login_in(
                    tx,
                    &tenant_id,
                    &VerifiedLogin {
                        principal_id: principal,
                        provider_id: None,
                        upstream_issuer: None,
                        upstream_subject: None,
                        verified_claims: None,
                        expires_at: NOW + 3600,
                    },
                    NOW,
                )
                .await
            })
        })
        .await
        .unwrap();
    let mut approval = grant_request(&f.principal, &login, &f.read, &f.write, NOW);
    approval.remember_until = Some(NOW + 10);
    f.store
        .approve_grant(&mutation(&f.principal, &approval), &approval, NOW)
        .await
        .unwrap();
    approval.remember = false;
    approval.remember_until = None;
    approval.reused_remembered = vec![f.write.clone()];
    let grant = f
        .store
        .approve_grant(&mutation(&f.principal, &approval), &approval, NOW)
        .await
        .unwrap();
    let mut admission = f.admission.clone();
    admission.refresh_family_id = Some(oauth_family(&f.store, &grant, NOW, NOW + 86400).await);
    admission.credential = Credential::OAuthGrant(grant);
    let issued = issue_authority(&f.store, &admission, None, NOW)
        .await
        .unwrap();
    assert_eq!(issued.authority.unsigned.expires_at, NOW + 10);
    while f.store.enforce_next_page(NOW + 1).await.unwrap().is_some() {}
    assert!(f
        .store
        .resolve_revocation(&issued.authority.unsigned.authorization_session_id)
        .await
        .unwrap()
        .is_none());
    assert!(matches!(
        issue_authority(
            &f.store,
            &admission,
            Some(&issued.authority.unsigned.authorization_session_id),
            NOW + 11
        )
        .await,
        Err(AuthError::Retired)
    ));
}

#[tokio::test]
async fn declined_and_unknown_optional_capabilities_do_not_expand_at_renewal() {
    let f = fixture().await;
    let original = issue_authority(&f.store, &f.admission, None, NOW)
        .await
        .unwrap();
    let mut request = grant_request(
        &f.principal,
        original
            .authority
            .unsigned
            .login_session_id
            .as_deref()
            .unwrap(),
        &f.read,
        &f.write,
        NOW,
    );
    request.approved = vec![f.read.clone()];
    request.declined = vec![f.write.clone()];
    request
        .selection
        .optional
        .push("phase-two.absent.v1:absent.optional".into());
    let grant = f
        .store
        .approve_grant(&mutation(&f.principal, &request), &request, NOW)
        .await
        .unwrap();
    let mut admission = f.admission.clone();
    admission.refresh_family_id = Some(oauth_family(&f.store, &grant, NOW, NOW + 86400).await);
    admission.credential = Credential::OAuthGrant(grant);
    admission.runtime_id = URL_SAFE_NO_PAD.encode([8; 16]);
    let first = issue_authority(&f.store, &admission, None, NOW)
        .await
        .unwrap();
    assert_eq!(
        first
            .authority
            .unsigned
            .capabilities
            .iter()
            .map(|cap| cap.capability_id.as_str())
            .collect::<Vec<_>>(),
        vec![f.read.as_str()]
    );
    let renewed = issue_authority(
        &f.store,
        &admission,
        Some(&first.authority.unsigned.authorization_session_id),
        NOW + 1,
    )
    .await
    .unwrap();
    assert_eq!(
        renewed.authority.unsigned.capabilities,
        first.authority.unsigned.capabilities
    );
}

#[tokio::test]
async fn trusted_browser_preapproval_is_subset_bound_and_native_clients_need_explicit_choices() {
    let f = fixture().await;
    let login = issue_authority(&f.store, &f.admission, None, NOW)
        .await
        .unwrap()
        .authority
        .unsigned
        .login_session_id
        .unwrap();
    let mut client = ClientRegistration {
        client_id: "native-client".into(),
        kind: "native".into(),
        display_name: "Registered native client".into(),
        redirect_uris: vec!["http://127.0.0.1:9123/callback".into()],
        development: false,
        implied_capabilities: vec![f.read.clone()],
        metadata: serde_json::json!({}),
        expected_revision: 1,
    };
    let identity = mutation(&f.admin, &client);
    f.store
        .transaction("test_register_client", |tx| {
            let store = Arc::clone(&f.store);
            let client = &client;
            let identity = &identity;
            Box::pin(async move {
                store
                    .register_client_in_transaction(tx, identity, client, NOW)
                    .await
            })
        })
        .await
        .unwrap();
    let mut request = grant_request(&f.principal, &login, &f.read, &f.write, NOW);
    request.approved.clear();
    assert!(
        matches!(
            f.store
                .approve_grant(&mutation(&f.principal, &request), &request, NOW)
                .await,
            Err(AuthError::RequiredMissing)
        ),
        "a registered native client cannot substitute preapproval for user consent"
    );

    client.client_id = "trusted-browser".into();
    client.kind = "browser".into();
    client.redirect_uris = vec!["https://trusted.example/callback".into()];
    client.expected_revision = 0;
    let identity = mutation(&f.admin, &client);
    f.store
        .transaction("test_register_client", |tx| {
            let store = Arc::clone(&f.store);
            let client = &client;
            let identity = &identity;
            Box::pin(async move {
                store
                    .register_client_in_transaction(tx, identity, client, NOW)
                    .await
            })
        })
        .await
        .unwrap();
    request.client_id = client.client_id;
    request.binding_kind = "browser".into();
    request.binding_value = "https://trusted.example".into();
    let grant = f
        .store
        .approve_grant(&mutation(&f.principal, &request), &request, NOW)
        .await
        .unwrap();
    let mut admission = f.admission.clone();
    admission.refresh_family_id = Some(oauth_family(&f.store, &grant, NOW, NOW + 86400).await);
    admission.credential = Credential::OAuthGrant(grant);
    let issued = issue_authority(&f.store, &admission, None, NOW)
        .await
        .unwrap();
    assert!(issued
        .authority
        .unsigned
        .capabilities
        .iter()
        .any(|cap| cap.capability_id == f.read));
    assert!(
        !issued
            .authority
            .unsigned
            .capabilities
            .iter()
            .any(|cap| cap.capability_id == f.write),
        "trust in the client cannot approve capabilities outside its configured subset"
    );
}

#[tokio::test]
async fn extending_a_grant_widens_its_live_session_only_from_the_same_login() {
    let f = fixture().await;
    let login = |principal: &str, now: i64| {
        let store = Arc::clone(&f.store);
        let tenant_id = f.store.tenant_id().to_owned();
        let principal = principal.to_owned();
        async move {
            store
                .transaction("test_record_login", |tx| {
                    let tenant_id = tenant_id.clone();
                    let principal = principal.clone();
                    Box::pin(async move {
                        PostgresAuthorizationStore::record_verified_login_in(
                            tx,
                            &tenant_id,
                            &VerifiedLogin {
                                principal_id: principal,
                                provider_id: None,
                                upstream_issuer: None,
                                upstream_subject: None,
                                verified_claims: None,
                                expires_at: NOW + 3600,
                            },
                            now,
                        )
                        .await
                    })
                })
                .await
                .unwrap()
        }
    };
    let first = login(&f.principal, NOW).await;
    let mut request = grant_request(&f.principal, &first, &f.read, &f.write, NOW);
    request.approved = vec![f.read.clone()];
    request.declined = vec![f.write.clone()];
    let grant = f
        .store
        .approve_grant(&mutation(&f.principal, &request), &request, NOW)
        .await
        .unwrap();
    let mut admission = f.admission.clone();
    admission.refresh_family_id = Some(oauth_family(&f.store, &grant, NOW, NOW + 86400).await);
    admission.credential = Credential::OAuthGrant(grant.clone());
    let issued = issue_authority(&f.store, &admission, None, NOW)
        .await
        .unwrap();
    let session = issued.authority.unsigned.authorization_session_id.clone();
    let holds_write = |capabilities: &[trellis_protocol::CapabilityAuthority]| {
        capabilities.iter().any(|cap| cap.capability_id == f.write)
    };
    assert!(!holds_write(&issued.authority.unsigned.capabilities));
    let widen = |principal: &str, login: &str| {
        let store = Arc::clone(&f.store);
        let mut wider = grant_request(principal, login, &f.read, &f.write, NOW + 1);
        wider.extends = Some(grant.clone());
        let principal = principal.to_owned();
        async move {
            store
                .approve_grant(&mutation(&principal, &wider), &wider, NOW + 1)
                .await
        }
    };
    // A later sign-in of the same person can't widen it, nor can another
    // person, and the session gains nothing from either attempt.
    let later = login(&f.principal, NOW + 1).await;
    assert!(matches!(
        widen(&f.principal, &later).await,
        Err(AuthError::Denied)
    ));
    let admin_login = login(&f.admin, NOW + 1).await;
    assert!(widen(&f.admin, &admin_login).await.is_err());
    let unchanged = issue_authority(&f.store, &admission, Some(&session), NOW + 1)
        .await
        .unwrap();
    assert!(!holds_write(&unchanged.authority.unsigned.capabilities));
    assert_eq!(widen(&f.principal, &first).await.unwrap(), grant);
    // The same logical session renews into the wider authority.
    let renewed = issue_authority(&f.store, &admission, Some(&session), NOW + 1)
        .await
        .unwrap();
    assert_eq!(renewed.authority.unsigned.authorization_session_id, session);
    assert!(holds_write(&renewed.authority.unsigned.capabilities));
}
