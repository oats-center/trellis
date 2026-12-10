//! Real PostgreSQL aggregate replacement, CAS, identity, and replay behavior.

use super::{fixture, mutation, policy, AuthError, PolicyMutation, NOW};
use crate::platform::auth::{
    rpc_policy_aggregates::put_mapping,
    rpc_users::{delete_mapping, read_mapping},
};
use trellis_runtime_apis::__types::trellis::*;

#[tokio::test]
async fn multi_role_mapping_atomic_replace_delete_and_typed_replay() {
    let f = fixture().await;
    let provider_id = trellis_protocol::model::IdKind::OidcProvider.generate();
    let provider = crate::platform::auth::lifecycle::OidcProviderRegistration {
        provider_id: provider_id.clone(),
        issuer: "https://identity.example".into(),
        display_name: "Identity".into(),
        client_id: "trellis".into(),
        sealed_client_secret: None,
        issuer_certificate: None,
        config: serde_json::json!({"roleClaim":"/groups"}),
        claim_freshness_seconds: 3600,
        expected_revision: 0,
    };
    let provider_mutation = mutation(&f.admin, &provider);
    f.store
        .transaction("test_register_oidc_provider", |tx| {
            let store = &f.store;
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
    let roles = [
        trellis_protocol::model::IdKind::Role.generate(),
        trellis_protocol::model::IdKind::Role.generate(),
    ];
    for (role_id, capability) in roles.iter().zip([&f.read, &f.write]) {
        policy(
            &f.store,
            &f.admin,
            PolicyMutation::RolePut {
                role_id: role_id.clone(),
                title: "Mapped role".into(),
                description: String::new(),
                capabilities: vec![capability.clone()],
                expected_revision: 0,
            },
            NOW,
        )
        .await;
    }
    let input = AuthOIDCRoleMappingPutRequest {
        mapping_id: None,
        provider_id: provider_id.parse().unwrap(),
        external_role: "team".to_string().into(),
        role_ids: roles.iter().map(|role| role.parse().unwrap()).collect(),
        expected_revision: 0.into(),
        idempotency_key: trellis_protocol::model::Ulid::generate_for(
            trellis_protocol::model::IdKind::IdempotencyKey,
        )
        .into(),
        extra: Default::default(),
    };
    let identity = mutation(&f.admin, &input);
    let created = put_mapping(&f.store, &identity, &input, NOW).await.unwrap();
    assert_eq!(created.mapping.role_ids.len(), 2);
    let update = AuthOIDCRoleMappingPutRequest {
        mapping_id: Some(created.mapping.mapping_id),
        role_ids: vec![roles[1].parse().unwrap()],
        expected_revision: 1.into(),
        idempotency_key: trellis_protocol::model::Ulid::generate_for(
            trellis_protocol::model::IdKind::IdempotencyKey,
        )
        .into(),
        ..input.clone()
    };
    let updated = put_mapping(&f.store, &mutation(&f.admin, &update), &update, NOW + 1)
        .await
        .unwrap();
    assert_eq!(updated.mapping.role_ids, update.role_ids);
    assert!(matches!(
        put_mapping(&f.store, &mutation(&f.admin, &update), &update, NOW + 1).await,
        Err(AuthError::Conflict(_))
    ));
    let invalid = AuthOIDCRoleMappingPutRequest {
        role_ids: vec![
            roles[0].parse().unwrap(),
            trellis_protocol::model::IdKind::Role
                .generate()
                .parse()
                .unwrap(),
        ],
        expected_revision: 2.into(),
        idempotency_key: trellis_protocol::model::Ulid::generate_for(
            trellis_protocol::model::IdKind::IdempotencyKey,
        )
        .into(),
        ..update.clone()
    };
    assert!(matches!(
        put_mapping(&f.store, &mutation(&f.admin, &invalid), &invalid, NOW + 2).await,
        Err(AuthError::NotFound(_))
    ));
    let mut conn = f.store.pool().acquire().await.unwrap();
    assert_eq!(
        read_mapping(&mut conn, &created.mapping.mapping_id.to_string())
            .await
            .unwrap(),
        updated.mapping
    );
    let delete = AuthOIDCRoleMappingDeleteRequest {
        mapping_id: created.mapping.mapping_id,
        expected_revision: updated.mapping.revision,
        idempotency_key: trellis_protocol::model::Ulid::generate_for(
            trellis_protocol::model::IdKind::IdempotencyKey,
        )
        .into(),
        extra: Default::default(),
    };
    let delete_identity = mutation(&f.admin, &delete);
    let deleted = delete_mapping(&f.store, &delete_identity, &delete, NOW + 3)
        .await
        .unwrap();
    assert_eq!(
        delete_mapping(&f.store, &delete_identity, &delete, NOW + 4)
            .await
            .unwrap(),
        deleted
    );
    assert_eq!(
        put_mapping(&f.store, &identity, &input, NOW + 4)
            .await
            .unwrap(),
        created
    );
    assert!(matches!(
        read_mapping(&mut conn, &delete.mapping_id.to_string()).await,
        Err(AuthError::NotFound(_))
    ));
}
