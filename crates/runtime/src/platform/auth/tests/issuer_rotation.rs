use super::*;

#[tokio::test]
async fn revoking_a_predecessor_keeps_a_service_renewed_in_the_same_second() {
    let f = fixture().await;
    let provider = f
        .store
        .initialize_builtin_provider::<
            trellis_runtime_apis::participants::trellis_health_runtime::Participant,
        >(&URL_SAFE_NO_PAD.encode([47; 32]), NOW)
        .await
        .unwrap();
    let admission = AdmissionIdentity {
        credential: Credential::ProvisionedIdentity(provider.identity_key_id),
        refresh_family_id: None,
        ..f.admission.clone()
    };
    let original = issue_authority(&f.store, &admission, None, NOW)
        .await
        .unwrap();
    let session = &original.authority.unsigned.authorization_session_id;
    let rotation = rotate_issuer(&f.store, &f.admin, NOW).await.unwrap();
    issue_authority(&f.store, &admission, Some(session), NOW)
        .await
        .unwrap();
    let scope = EnforcementScope::Issuer(rotation.previous_key_id);
    revoke_root(&f.store, &mutation(&f.admin, &scope), &scope, NOW + 1)
        .await
        .unwrap();
    while f.store.enforce_next_page(NOW + 1).await.unwrap().is_some() {}
    let renewed = issue_authority(&f.store, &admission, Some(session), NOW + 2)
        .await
        .unwrap();
    assert_eq!(
        renewed.authority.unsigned.issuer_key_id,
        rotation.next_key_id
    );
}

#[tokio::test]
async fn issuer_revocation_uses_only_issuer_privilege_and_preserves_other_scope_gates() {
    let f = fixture().await;
    let delegate = create_user(&f.store, &f.admin, NOW).await;
    administer(
        &f.store,
        &f.admin,
        &delegate,
        &[Administration::ManagePlatform],
        NOW,
    )
    .await;
    let issued = issue_authority(&f.store, &f.admission, None, NOW)
        .await
        .unwrap();
    let previous = f.store.issuer().await.unwrap();
    crate::platform::auth::tests::rotate_issuer(&f.store, &delegate, NOW + 1)
        .await
        .unwrap();
    let pool = f.store.pool().clone();
    drop(f.store);
    let store = open_on_pool(pool, SigningKey::from_bytes(&[42; 32]), 1).await;
    let grant_scope = EnforcementScope::Grant(f.grant);
    assert!(matches!(
        revoke_root(
            &store,
            &mutation(&delegate, &grant_scope),
            &grant_scope,
            NOW + 2
        )
        .await,
        Err(AuthError::Denied)
    ));
    let current_scope = EnforcementScope::Issuer(store.issuer().await.unwrap().key_id);
    assert!(matches!(
        revoke_root(
            &store,
            &mutation(&delegate, &current_scope),
            &current_scope,
            NOW + 2
        )
        .await,
        Err(AuthError::Invalid(message)) if message.contains("is the current signing key")
    ));
    let scope = EnforcementScope::Issuer(previous.key_id.clone());
    revoke_root(&store, &mutation(&delegate, &scope), &scope, NOW + 2)
        .await
        .unwrap();
    assert_eq!(
        store
            .transaction("test_resolve_issuer", |tx| {
                let key_id = previous.key_id.clone();
                Box::pin(async move {
                    PostgresAuthorizationStore::resolve_issuer_in(tx.conn(), &key_id).await
                })
            })
            .await
            .unwrap()
            .state,
        trellis_protocol::AuthorityIssuerState::Revoked
    );
    while store.enforce_next_page(NOW + 2).await.unwrap().is_some() {}
    assert!(store
        .resolve_revocation(&issued.authority.unsigned.authorization_session_id)
        .await
        .unwrap()
        .is_some());
    assert!(matches!(
        issue_authority(
            &store,
            &f.admission,
            Some(&issued.authority.unsigned.authorization_session_id),
            NOW + 2
        )
        .await,
        Err(AuthError::Retired)
    ));
    assert!(issue_authority(&store, &f.admission, None, NOW + 2)
        .await
        .is_ok());
}

#[tokio::test]
async fn rotation_authenticates_the_new_pin_and_rejects_forgery_and_rollback() {
    let f = fixture().await;
    let issued = issue_authority(&f.store, &f.admission, None, NOW)
        .await
        .unwrap();
    let previous = f.store.issuer().await.unwrap();
    let rotation = crate::platform::auth::tests::rotate_issuer(&f.store, &f.admin, NOW + 1)
        .await
        .unwrap();
    let installed = rotation
        .verify_successor(
            &previous,
            "IN01ARZ3NDEKTSV4RRFFQ69G5FAV",
            account_key(),
            0,
            NOW + 1,
        )
        .unwrap();
    let mut forged = rotation.clone();
    forged.next_public_key = f.admission.session_public_key.clone();
    assert!(forged
        .verify_successor(
            &previous,
            "IN01ARZ3NDEKTSV4RRFFQ69G5FAV",
            account_key(),
            0,
            NOW + 1
        )
        .is_err());
    assert!(rotation
        .verify_successor(
            &installed,
            "IN01ARZ3NDEKTSV4RRFFQ69G5FAV",
            account_key(),
            1,
            NOW + 1
        )
        .is_err());
    assert_eq!(
        issue_authority(&f.store, &f.admission, None, NOW + 1)
            .await
            .unwrap()
            .authority
            .unsigned
            .issuer_key_id,
        installed.key_id
    );
    let historical = f
        .store
        .transaction("test_resolve_issuer", |tx| {
            let key_id = previous.key_id.clone();
            Box::pin(async move {
                PostgresAuthorizationStore::resolve_issuer_in(tx.conn(), &key_id).await
            })
        })
        .await
        .unwrap();
    assert_eq!(
        historical.state,
        trellis_protocol::AuthorityIssuerState::Retired
    );
    let pool = f.store.pool().clone();
    drop(f.store);
    let restarted = open_on_pool(pool, SigningKey::from_bytes(&[42; 32]), 1).await;
    let renewed = issue_authority(
        &restarted,
        &f.admission,
        Some(&issued.authority.unsigned.authorization_session_id),
        NOW + 1,
    )
    .await
    .unwrap();
    assert_eq!(renewed.authority.unsigned.issuer_key_id, installed.key_id);
    assert_eq!(
        resolve_authority(&restarted, &issued.digest).await.unwrap(),
        issued.authority
    );
}

#[tokio::test]
async fn issuer_rotation_replay_does_not_rotate_again_and_stale_requests_do_not_change_custody() {
    let f = fixture().await;
    let original = f.store.issuer().await.unwrap();
    let input = trellis_runtime_apis::types::AuthIssuerRotateRequest {
        expected_current_key_id: original.key_id.clone().into(),
        idempotency_key: trellis_protocol::model::Ulid::generate_for(
            trellis_protocol::model::IdKind::IdempotencyKey,
        )
        .into(),
        extra: Default::default(),
    };
    let identity = mutation(&f.admin, &input);
    let rotation = f.store.rotate_issuer(&identity, &input, NOW).await.unwrap();
    let replay = f
        .store
        .rotate_issuer(&identity, &input, NOW + 1)
        .await
        .unwrap();
    assert_eq!(
        serde_json::to_value(&rotation).unwrap(),
        serde_json::to_value(&replay).unwrap()
    );
    // While the successor is announced, Auth refuses another rotation.
    let announced = trellis_runtime_apis::types::AuthIssuerRotateRequest {
        idempotency_key: trellis_protocol::model::Ulid::generate_for(
            trellis_protocol::model::IdKind::IdempotencyKey,
        )
        .into(),
        ..input.clone()
    };
    assert!(matches!(
        f.store
            .rotate_issuer(&mutation(&f.admin, &announced), &announced, NOW + 1)
            .await,
        Err(AuthError::Invalid(message)) if message.contains("is already announced")
    ));
    f.store
        .activate_issuer(rotation.sequence.get(), rotation.activated_at)
        .await
        .unwrap();
    assert!(matches!(
        f.store
            .rotate_issuer(&mutation(&f.admin, &input), &input, NOW + 1)
            .await,
        Err(AuthError::Invalid(message)) if message.contains("is not the current signing key")
    ));
    let issued = issue_authority(&f.store, &f.admission, None, NOW + 1)
        .await
        .unwrap();
    let successor = rotation
        .verify_successor(
            &original,
            &f.store.settings.instance_id,
            &f.store.settings.account,
            0,
            NOW,
        )
        .unwrap();
    assert_eq!(issued.authority.unsigned.issuer_key_id, successor.key_id);
    assert!(matches!(
        f.store
            .rotate_issuer(&mutation(&f.principal, &input), &input, NOW + 1)
            .await,
        Err(AuthError::Denied)
    ));
}
