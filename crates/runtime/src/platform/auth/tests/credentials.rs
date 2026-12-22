//! Real PostgreSQL aggregate checks; transport acceptance remains in the live suite.

use std::sync::Arc;

use super::{
    administer, fixture, mutation, Administration, AuthError, ClientRegistration, Credential,
    EnforcementScope, PostgresAuthorizationStore, NOW,
};
use crate::platform::auth::rpc_credentials::{
    change_client_state, kick_connection, put_client, read_client,
};
use trellis_runtime_apis::__types::trellis::*;

#[tokio::test]
async fn client_put_replay_preserves_original_result_without_overwriting_later_edits() {
    let f = fixture().await;
    let input = AuthOAuthClientPutRequest {
        client_id: "rpc-native".to_string().into(),
        description: "Public native application".to_string().into(),
        development: false,
        expected_revision: 0.into(),
        idempotency_key: trellis_protocol::model::Ulid::generate_for(
            trellis_protocol::model::IdKind::IdempotencyKey,
        )
        .into(),
        implied_consent: vec![],
        kind: AuthPublicClientKind::Native,
        redirect_uris: vec!["http://127.0.0.1:9823/callback".into()],
        title: "Original".to_string().into(),
        extra: Default::default(),
    };
    let identity = mutation(&f.admin, &input);
    let first = put_client(&f.store, &identity, &input, NOW).await.unwrap();
    let update = AuthOAuthClientPutRequest {
        title: "Updated".to_string().into(),
        expected_revision: 1.into(),
        idempotency_key: trellis_protocol::model::Ulid::generate_for(
            trellis_protocol::model::IdKind::IdempotencyKey,
        )
        .into(),
        ..input.clone()
    };
    put_client(&f.store, &mutation(&f.admin, &update), &update, NOW + 1)
        .await
        .unwrap();
    assert_eq!(
        put_client(&f.store, &identity, &input, NOW + 2)
            .await
            .unwrap(),
        first
    );
    let current = {
        let mut conn = f.store.pool().acquire().await.unwrap();
        read_client(&mut conn, &input.client_id).await.unwrap()
    };
    assert_eq!(current.title, "Updated");
    let stale = AuthOAuthClientPutRequest {
        title: "Lost edit".to_string().into(),
        idempotency_key: trellis_protocol::model::Ulid::generate_for(
            trellis_protocol::model::IdKind::IdempotencyKey,
        )
        .into(),
        ..update
    };
    assert!(matches!(
        put_client(&f.store, &mutation(&f.admin, &stale), &stale, NOW + 3).await,
        Err(AuthError::Conflict(_))
    ));
    let disable = AuthOAuthClientMutationRequest {
        client_id: input.client_id.clone(),
        expected_revision: AuthRevision(2.into()),
        idempotency_key: trellis_protocol::model::Ulid::generate_for(
            trellis_protocol::model::IdKind::IdempotencyKey,
        )
        .into(),
        extra: Default::default(),
    };
    let identity = mutation(&f.admin, &disable);
    let disabled = change_client_state(&f.store, &identity, &disable, "disabled", NOW + 4)
        .await
        .unwrap();
    assert_eq!(
        change_client_state(&f.store, &identity, &disable, "disabled", NOW + 5)
            .await
            .unwrap(),
        disabled
    );
    let enabled = {
        let mut conn = f.store.pool().acquire().await.unwrap();
        read_client(&mut conn, &input.client_id)
            .await
            .unwrap()
            .enabled
    };
    assert!(!enabled);
}

#[tokio::test]
async fn physical_kick_queues_exact_attachment_without_retiring_its_logical_session() {
    let f = fixture().await;
    let nkey = nkeys::KeyPair::new_from_raw(nkeys::KeyPairType::User, [9; 32])
        .unwrap()
        .public_key();
    let credential = crate::platform::auth::tests::fixture_admission(&f, &nkey, NOW).await;
    let (attachment, _) = f
        .store
        .admit_connection(
            &credential,
            &nkey,
            &nkey,
            ("server-a", 17, "challenge-17"),
            NOW,
        )
        .await
        .unwrap();
    let session = attachment.authorization_session_id.clone();
    let input = AuthConnectionsKickRequest {
        attachment_id: attachment.attachment_id.parse().unwrap(),
        idempotency_key: trellis_protocol::model::Ulid::generate_for(
            trellis_protocol::model::IdKind::IdempotencyKey,
        )
        .into(),
        extra: Default::default(),
    };
    let identity = mutation(&f.admin, &input);
    let kicked = kick_connection(&f.store, &identity, &input, NOW + 1)
        .await
        .unwrap();
    assert_eq!(
        kick_connection(&f.store, &identity, &input, NOW + 2)
            .await
            .unwrap(),
        kicked
    );
    while f.store.enforce_next_page(NOW + 2).await.unwrap().is_some() {}
    let renewed = crate::platform::auth::tests::issue_authority(
        &f.store,
        &f.admission,
        Some(&session),
        NOW + 3,
    )
    .await
    .unwrap();
    assert_eq!(renewed.authority.unsigned.authorization_session_id, session);
    let effects = f
        .store
        .claim_effects(256, NOW + 3, 30, false)
        .await
        .unwrap();
    let kicks: Vec<_> = effects
        .iter()
        .filter(|effect| effect.kind == "kick")
        .collect();
    assert_eq!(kicks.len(), 1);
    assert_eq!(kicks[0].payload["attachmentId"], attachment.attachment_id);
    assert_eq!(kicks[0].payload["serverId"], "server-a");
    assert_eq!(kicks[0].payload["brokerClientId"], 17);
}

#[tokio::test]
async fn client_manager_can_edit_metadata() {
    let f = fixture().await;
    let registration = ClientRegistration {
        client_id: "eligible-client".into(),
        kind: "native".into(),
        display_name: "Eligible".into(),
        redirect_uris: vec!["http://127.0.0.1:9823/callback".into()],
        development: false,
        implied_capabilities: vec![],
        metadata: serde_json::json!({}),
        expected_revision: 0,
    };
    let identity = mutation(&f.admin, &registration);
    f.store
        .transaction("test_register_client", |tx| {
            let store = Arc::clone(&f.store);
            let registration = &registration;
            let identity = &identity;
            Box::pin(async move {
                store
                    .register_client_in_transaction(tx, identity, registration, NOW)
                    .await
            })
        })
        .await
        .unwrap();
    administer(
        &f.store,
        &f.admin,
        &f.principal,
        &[Administration::ManageClients],
        NOW,
    )
    .await;
    let input = AuthOAuthClientPutRequest {
        client_id: registration.client_id.clone().into(),
        description: "Updated by a client manager".to_string().into(),
        development: false,
        expected_revision: 1.into(),
        idempotency_key: trellis_protocol::model::Ulid::generate_for(
            trellis_protocol::model::IdKind::IdempotencyKey,
        )
        .into(),
        implied_consent: vec![],
        kind: AuthPublicClientKind::Native,
        redirect_uris: registration.redirect_uris.clone(),
        title: "Renamed".to_string().into(),
        extra: Default::default(),
    };
    assert_eq!(
        put_client(&f.store, &mutation(&f.principal, &input), &input, NOW + 1)
            .await
            .unwrap()
            .client
            .title,
        "Renamed"
    );
}

#[tokio::test]
async fn ordinary_user_can_revoke_own_grant_but_cannot_revoke_another_login() {
    let f = fixture().await;
    let issued = crate::platform::auth::tests::issue_authority(&f.store, &f.admission, None, NOW)
        .await
        .unwrap();
    let Credential::OAuthGrant(grant) = &f.admission.credential else {
        panic!("OAuth fixture")
    };
    let scope = EnforcementScope::Grant(grant.clone());
    crate::platform::auth::tests::revoke_root(
        &f.store,
        &mutation(&f.principal, &scope),
        &scope,
        NOW + 1,
    )
    .await
    .unwrap();
    assert!(matches!(
        crate::platform::auth::tests::issue_authority(&f.store, &f.admission, None, NOW + 2).await,
        Err(AuthError::Denied)
    ));
    while f.store.enforce_next_page(NOW + 2).await.unwrap().is_some() {}
    assert!(matches!(
        crate::platform::auth::tests::issue_authority(
            &f.store,
            &f.admission,
            Some(&issued.authority.unsigned.authorization_session_id),
            NOW + 3
        )
        .await,
        Err(AuthError::Retired)
    ));
    let tenant_id = f.store.tenant_id().to_owned();
    let admin = f.admin.clone();
    let login = f
        .store
        .transaction("test_record_login", |tx| {
            let tenant_id = tenant_id.clone();
            let admin = admin.clone();
            Box::pin(async move {
                PostgresAuthorizationStore::record_verified_login_in(
                    tx,
                    &tenant_id,
                    &super::VerifiedLogin {
                        principal_id: admin,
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
    let other = EnforcementScope::Login(login);
    assert!(matches!(
        crate::platform::auth::tests::revoke_root(
            &f.store,
            &mutation(&f.principal, &other),
            &other,
            NOW + 4
        )
        .await,
        Err(AuthError::Denied)
    ));
}

#[tokio::test]
async fn connection_kick_rejects_wrong_id_kind() {
    let f = fixture().await;
    let input = AuthConnectionsKickRequest {
        attachment_id: trellis_protocol::model::Ulid::generate_for(
            trellis_protocol::model::IdKind::OauthGrant,
        ),
        idempotency_key: trellis_protocol::model::Ulid::generate_for(
            trellis_protocol::model::IdKind::IdempotencyKey,
        )
        .into(),
        extra: Default::default(),
    };
    let identity = mutation(&f.admin, &input);
    assert!(matches!(
        kick_connection(&f.store, &identity, &input, NOW + 1).await,
        Err(AuthError::Invalid(_))
    ));
}
