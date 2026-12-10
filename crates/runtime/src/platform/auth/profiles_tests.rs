use super::*;
use crate::platform::auth::{
    rpc_users,
    tests::{mutation, open, open_on_pool, NOW},
    PostgresAuthorizationStore,
};
use ed25519_dalek::SigningKey;
use serde_json::json;
use trellis_protocol::model::IdKind;
use trellis_runtime_apis::{
    AuthUserCreateRequest, AuthUserIdentityUnlinkRequest, AuthUserProfileUpdateRequest,
};

#[test]
fn profile_enrichment_never_borrows_verification_from_a_different_email() {
    let mut token = VerifiedProfile::from_claims(
        &json!({"name":"Signed token name","email":"token@example.com"}),
    );
    token.fill(VerifiedProfile::from_claims(&json!({
        "name":"UserInfo name",
        "given_name":"Given",
        "email":"different@example.com",
        "email_verified":true
    })));
    assert_eq!(token.name.as_deref(), Some("Signed token name"));
    assert_eq!(token.given_name.as_deref(), Some("Given"));
    assert_eq!(token.email.as_deref(), Some("token@example.com"));
    assert_ne!(token.email_verified, Some(true));
    let mut absent = VerifiedProfile::from_claims(&json!({"name":"Signed token name"}));
    absent.fill(VerifiedProfile::from_claims(
        &json!({"email":"userinfo@example.com","email_verified":true}),
    ));
    assert_eq!(absent.email.as_deref(), Some("userinfo@example.com"));
    assert_eq!(absent.email_verified, Some(true));
}

#[tokio::test]
async fn owner_profile_updates_are_replayable_revision_checked_and_isolated() {
    let directory = tempfile::tempdir().unwrap();
    let key = SigningKey::from_bytes(&[37; 32]);
    let store = open(&directory, key.clone()).await;
    store.initialize_issuer(NOW).await.unwrap();
    let admin = store
        .initialize_administrator(
            "admin",
            Some("profile administrator password"),
            None,
            None,
            NOW,
        )
        .await
        .unwrap()
        .principal_id;
    let create: AuthUserCreateRequest = serde_json::from_value(
        json!({"username":"alice","displayName":"Shared name","idempotencyKey":IdKind::IdempotencyKey.generate()}),
    )
    .unwrap();
    let alice = rpc_users::create_user(&store, &mutation(&admin, &create), &create, NOW)
        .await
        .unwrap()
        .user;
    let create: AuthUserCreateRequest = serde_json::from_value(json!({
        "username":"bob",
        "displayName":"Shared name",
        "email":"same@example.com",
        "idempotencyKey":IdKind::IdempotencyKey.generate()
    }))
    .unwrap();
    let bob = rpc_users::create_user(&store, &mutation(&admin, &create), &create, NOW)
        .await
        .unwrap()
        .user;
    let actor = alice.principal_id.to_string();
    let input: AuthUserProfileUpdateRequest = serde_json::from_value(json!({
        "displayName":"Chosen name","givenName":"Alice","familyName":"Owner","email":"same@example.com",
        "expectedRevision":alice.account.unwrap().profile_revision.0.0.to_string(),
        "idempotencyKey":IdKind::IdempotencyKey.generate(),
        "userId":bob.principal_id,
    })).unwrap();
    let identity = mutation(&actor, &input);
    let updated = rpc_users::update_profile(&store, &identity, &input, NOW + 1)
        .await
        .unwrap()
        .user;
    assert_eq!(updated.principal_id.to_string(), actor);
    assert_eq!(updated.display_name, "Chosen name");
    assert_eq!(updated.email.as_deref(), Some("same@example.com"));
    assert!(!updated.email_verified);
    let account = updated.account.unwrap();
    let replay = rpc_users::update_profile(&store, &identity, &input, NOW + 2)
        .await
        .unwrap()
        .user;
    assert_eq!(
        replay.account.unwrap().profile_revision,
        account.profile_revision
    );
    assert!(matches!(
        rpc_users::update_profile(&store, &mutation(&actor, &input), &input, NOW + 3).await,
        Err(AuthError::Conflict(_))
    ));
    let bob_id = bob.principal_id.to_string();
    let other = store
        .transaction("test_profile_read_bob", |tx| {
            let store = &store;
            let bob_id = &bob_id;
            Box::pin(async move { rpc_users::read_user(store, tx.conn(), bob_id, true).await })
        })
        .await
        .unwrap();
    assert_eq!(other.display_name, "Shared name");
    assert_ne!(other.principal_id.to_string(), actor);
    let pool = store.pool().clone();
    drop(store);
    let store = open_on_pool(pool, key, 1).await;
    let retained = store
        .transaction("test_profile_read_retained", |tx| {
            let store = &store;
            let actor = &actor;
            Box::pin(async move { rpc_users::read_user(store, tx.conn(), actor, true).await })
        })
        .await
        .unwrap();
    assert_eq!(retained.given_name.as_deref(), Some("Alice"));
    assert_eq!(retained.family_name.as_deref(), Some("Owner"));
    assert_eq!(retained.email.as_deref(), Some("same@example.com"));
    let invalid: AuthUserProfileUpdateRequest = serde_json::from_value(json!({
        "email":"replace@example.com",
        "clearEmail":true,
        "expectedRevision":account.profile_revision.0.0.to_string(),
        "idempotencyKey":IdKind::IdempotencyKey.generate()
    }))
    .unwrap();
    assert!(matches!(
        rpc_users::update_profile(&store, &mutation(&actor, &invalid), &invalid, NOW + 4).await,
        Err(AuthError::Invalid(_))
    ));
    let clear: AuthUserProfileUpdateRequest = serde_json::from_value(json!({
        "clearEmail":true,
        "expectedRevision":account.profile_revision.0.0.to_string(),
        "idempotencyKey":IdKind::IdempotencyKey.generate()
    }))
    .unwrap();
    let cleared = rpc_users::update_profile(&store, &mutation(&actor, &clear), &clear, NOW + 5)
        .await
        .unwrap()
        .user;
    assert!(cleared.email.is_none());
    assert!(!cleared.email_verified);
}

#[tokio::test]
async fn linked_profile_keeps_manual_choices_and_unlink_removes_only_upstream_data() {
    let directory = tempfile::tempdir().unwrap();
    let store = open(&directory, SigningKey::from_bytes(&[38; 32])).await;
    store.initialize_issuer(NOW).await.unwrap();
    let admin = store
        .initialize_administrator(
            "admin",
            Some("profile administrator password"),
            None,
            None,
            NOW,
        )
        .await
        .unwrap()
        .principal_id;
    let create: AuthUserCreateRequest = serde_json::from_value(json!({
        "username":"linked",
        "displayName":"Manual name",
        "password":"linked profile password",
        "idempotencyKey":IdKind::IdempotencyKey.generate()
    }))
    .unwrap();
    let user = rpc_users::create_user(&store, &mutation(&admin, &create), &create, NOW)
        .await
        .unwrap()
        .user;
    let actor = user.principal_id.to_string();
    let provider = IdKind::OidcProvider.generate();
    let registration = crate::platform::auth::lifecycle::OidcProviderRegistration {
        provider_id: provider.clone(),
        issuer: "https://identity.example".into(),
        display_name: "Identity".into(),
        client_id: "trellis".into(),
        sealed_client_secret: None,
        issuer_certificate: None,
        config: json!({"scopes":["openid","profile","email"]}),
        claim_freshness_seconds: 3600,
        expected_revision: 0,
    };
    let reg_mutation = mutation(&admin, &registration);
    store
        .transaction("test_profile_link_provider", |tx| {
            let store = &store;
            let registration = &registration;
            let reg_mutation = &reg_mutation;
            let actor = &actor;
            let provider = &provider;
            Box::pin(async move {
                store
                    .register_oidc_provider_in_transaction(tx, reg_mutation, registration, NOW)
                    .await?;
                PostgresAuthorizationStore::link_oidc_identity_in(
                    tx.conn(),
                    actor,
                    provider,
                    "subject",
                    NOW,
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
    let profile = VerifiedProfile::from_claims(&json!({
        "name":"Provider name",
        "given_name":"Linked",
        "family_name":"Person",
        "email":"verified@example.com",
        "email_verified":true,
        "picture":"https://images.example/person.png"
    }));
    store
        .transaction("test_profile_ingest_1", |tx| {
            let actor = &actor;
            let provider = &provider;
            let profile = &profile;
            Box::pin(async move {
                ingest(tx.conn(), actor, provider, "subject", profile, NOW + 1).await
            })
        })
        .await
        .unwrap();
    let empty_profile = VerifiedProfile::default();
    store
        .transaction("test_profile_ingest_empty", |tx| {
            let actor = &actor;
            let provider = &provider;
            let empty_profile = &empty_profile;
            Box::pin(async move {
                ingest(
                    tx.conn(),
                    actor,
                    provider,
                    "subject",
                    empty_profile,
                    NOW + 2,
                )
                .await
            })
        })
        .await
        .unwrap();
    let user = store
        .transaction("test_profile_read_user_1", |tx| {
            let store = &store;
            let actor = &actor;
            Box::pin(async move { rpc_users::read_user(store, tx.conn(), actor, true).await })
        })
        .await
        .unwrap();
    assert_eq!(user.display_name, "Manual name");
    assert_eq!(user.given_name.as_deref(), Some("Linked"));
    assert_eq!(user.email.as_deref(), Some("verified@example.com"));
    assert!(user.email_verified);
    assert!(store
        .transaction("test_profile_ingest_wrong_owner", |tx| {
            let admin = &admin;
            let provider = &provider;
            let profile = &profile;
            Box::pin(async move {
                ingest(tx.conn(), admin, provider, "subject", profile, NOW + 3).await
            })
        })
        .await
        .is_err());
    let patch: AuthUserProfileUpdateRequest = serde_json::from_value(json!({
        "email":"chosen@example.com",
        "givenName":"Chosen",
        "expectedRevision":user.account.unwrap().profile_revision.0.0.to_string(),
        "idempotencyKey":IdKind::IdempotencyKey.generate()
    }))
    .unwrap();
    rpc_users::update_profile(&store, &mutation(&actor, &patch), &patch, NOW + 4)
        .await
        .unwrap();
    store
        .transaction("test_profile_ingest_after_patch", |tx| {
            let actor = &actor;
            let provider = &provider;
            let profile = &profile;
            Box::pin(async move {
                ingest(tx.conn(), actor, provider, "subject", profile, NOW + 5).await
            })
        })
        .await
        .unwrap();
    let current = store
        .transaction("test_profile_read_user_2", |tx| {
            let store = &store;
            let actor = &actor;
            Box::pin(async move { rpc_users::read_user(store, tx.conn(), actor, true).await })
        })
        .await
        .unwrap();
    assert_eq!(current.given_name.as_deref(), Some("Chosen"));
    assert_eq!(current.email.as_deref(), Some("chosen@example.com"));
    assert!(!current.email_verified);
    let clear: AuthUserProfileUpdateRequest = serde_json::from_value(json!({
        "clearEmail":true,
        "expectedRevision":current.account.unwrap().profile_revision.0.0.to_string(),
        "idempotencyKey":IdKind::IdempotencyKey.generate()
    }))
    .unwrap();
    assert!(
        rpc_users::update_profile(&store, &mutation(&actor, &clear), &clear, NOW + 6)
            .await
            .unwrap()
            .user
            .email_verified
    );
    let empty_page: trellis_runtime_apis::AuthPageRequest =
        serde_json::from_value(json!({})).unwrap();
    let identities = store
        .transaction("test_profile_read_identities", |tx| {
            let actor = &actor;
            let empty_page = &empty_page;
            Box::pin(async move { rpc_users::read_identities(tx.conn(), actor, empty_page).await })
        })
        .await
        .unwrap();
    let link = identities
        .items
        .iter()
        .find(|identity| identity.provider_id.to_string() == provider)
        .unwrap();
    let unlink = AuthUserIdentityUnlinkRequest {
        identity_id: link.identity_id,
        idempotency_key: trellis_protocol::model::Ulid::generate_for(IdKind::IdempotencyKey).into(),
        extra: Default::default(),
    };
    rpc_users::unlink_identity(&store, &mutation(&actor, &unlink), &unlink, NOW + 7)
        .await
        .unwrap();
    let current = store
        .transaction("test_profile_read_user_3", |tx| {
            let store = &store;
            let actor = &actor;
            Box::pin(async move { rpc_users::read_user(store, tx.conn(), actor, true).await })
        })
        .await
        .unwrap();
    assert_eq!(current.display_name, "Manual name");
    assert_eq!(current.given_name.as_deref(), Some("Chosen"));
    assert!(current.family_name.is_none());
    assert!(current.email.is_none());
    assert!(store
        .transaction("test_profile_read_after_unlink", |tx| {
            let actor = &actor;
            Box::pin(async move { read(tx.conn(), actor).await })
        })
        .await
        .unwrap()
        .picture
        .is_none());
}

#[tokio::test]
async fn saving_other_profile_fields_keeps_a_default_name_following_the_username() {
    let directory = tempfile::tempdir().unwrap();
    let key = SigningKey::from_bytes(&[41; 32]);
    let store = open(&directory, key).await;
    store.initialize_issuer(NOW).await.unwrap();
    let admin = store
        .initialize_administrator(
            "admin",
            Some("profile administrator password"),
            None,
            None,
            NOW,
        )
        .await
        .unwrap()
        .principal_id;
    let before = store
        .transaction("test_profile_read_before", |tx| {
            let store = &store;
            let admin = &admin;
            Box::pin(async move { rpc_users::read_user(store, tx.conn(), admin, true).await })
        })
        .await
        .unwrap();
    assert_eq!(before.display_name, "admin");
    // Adding an email is the only change; the name was never chosen.
    let input: AuthUserProfileUpdateRequest = serde_json::from_value(json!({
        "email":"admin@example.com",
        "expectedRevision":before.account.unwrap().profile_revision.0.0.to_string(),
        "idempotencyKey":IdKind::IdempotencyKey.generate(),
    }))
    .unwrap();
    let updated = rpc_users::update_profile(&store, &mutation(&admin, &input), &input, NOW + 1)
        .await
        .unwrap()
        .user;
    assert_eq!(updated.email.as_deref(), Some("admin@example.com"));
    assert_eq!(updated.display_name, "admin");
    let reread = store
        .transaction("test_profile_reread", |tx| {
            let store = &store;
            let admin = &admin;
            Box::pin(async move { rpc_users::read_user(store, tx.conn(), admin, true).await })
        })
        .await
        .unwrap();
    assert_eq!(reread.display_name, "admin");
}

#[tokio::test]
async fn the_picture_comes_from_the_creating_provider_or_the_owners_choice_else_gravatar() {
    let directory = tempfile::tempdir().unwrap();
    let store = open(&directory, SigningKey::from_bytes(&[39; 32])).await;
    store.initialize_issuer(NOW).await.unwrap();
    let admin = store
        .initialize_administrator(
            "admin",
            Some("picture administrator password"),
            None,
            None,
            NOW,
        )
        .await
        .unwrap()
        .principal_id;
    let register = |title: &str, issuer: &str| {
        let store = store.clone();
        let admin = admin.clone();
        let title = title.to_owned();
        let issuer = issuer.to_owned();
        async move {
            let provider = IdKind::OidcProvider.generate();
            let registration = crate::platform::auth::lifecycle::OidcProviderRegistration {
                provider_id: provider.clone(),
                issuer,
                display_name: title,
                client_id: "trellis".into(),
                sealed_client_secret: None,
                issuer_certificate: None,
                config: json!({"scopes":["openid","profile","email"]}),
                claim_freshness_seconds: 3600,
                expected_revision: 0,
            };
            let reg_mutation = mutation(&admin, &registration);
            store
                .transaction("test_picture_register_provider", |tx| {
                    let store = &store;
                    let registration = &registration;
                    let reg_mutation = &reg_mutation;
                    Box::pin(async move {
                        store
                            .register_oidc_provider_in_transaction(
                                tx,
                                reg_mutation,
                                registration,
                                NOW,
                            )
                            .await
                    })
                })
                .await
                .unwrap();
            provider
        }
    };
    let company = register("Company", "https://company.example/").await;
    let other = register("Other", "https://other.example/").await;
    let link = |principal: &str, provider: &str, picture: &str, now: i64| {
        let store = store.clone();
        let principal = principal.to_owned();
        let provider = provider.to_owned();
        let claims = VerifiedProfile::from_claims(&json!({
            "name":"Signed up","email":"person@example.com","picture":picture
        }));
        async move {
            store
                .transaction("test_picture_link", |tx| {
                    let principal = &principal;
                    let provider = &provider;
                    let claims = &claims;
                    Box::pin(async move {
                        PostgresAuthorizationStore::link_oidc_identity_in(
                            tx.conn(),
                            principal,
                            provider,
                            principal,
                            now,
                        )
                        .await?;
                        ingest(tx.conn(), principal, provider, principal, claims, now).await
                    })
                })
                .await
                .unwrap();
        }
    };
    let profile = |principal: &str| {
        let store = store.clone();
        let principal = principal.to_owned();
        async move {
            store
                .transaction("test_picture_read_profile", |tx| {
                    let principal = &principal;
                    Box::pin(async move { read(tx.conn(), principal).await })
                })
                .await
                .unwrap()
        }
    };
    let choose = |principal: &str, mut change: serde_json::Value, now: i64| {
        let store = store.clone();
        let principal = principal.to_owned();
        async move {
            let rev = store
                .transaction("test_picture_read_rev", |tx| {
                    let principal = &principal;
                    Box::pin(async move { read(tx.conn(), principal).await })
                })
                .await
                .unwrap()
                .revision;
            change["expectedRevision"] = json!(rev.to_string());
            change["idempotencyKey"] = json!(IdKind::IdempotencyKey.generate());
            let input: AuthUserProfileUpdateRequest = serde_json::from_value(change).unwrap();
            rpc_users::update_profile(&store, &mutation(&principal, &input), &input, now).await
        }
    };

    // An OIDC sign-up, as the Portal creates it: no password, one identity.
    let signed_up = IdKind::User.generate();
    store
        .transaction("test_picture_insert_user", |tx| {
            let signed_up = &signed_up;
            Box::pin(async move { rpc_users::insert_user(tx.conn(), signed_up, NOW).await })
        })
        .await
        .unwrap();
    link(&signed_up, &company, "https://company.example/a.png", NOW).await;
    let created = profile(&signed_up).await;
    assert_eq!(created.picture_provider.as_deref(), Some(company.as_str()));
    assert_eq!(
        created.picture.as_deref(),
        Some("https://company.example/a.png")
    );
    // A second provider linked later does not take over the picture.
    link(&signed_up, &other, "https://other.example/b.png", NOW + 1).await;
    assert_eq!(
        profile(&signed_up).await.picture.as_deref(),
        Some("https://company.example/a.png")
    );
    choose(&signed_up, json!({"pictureProviderId": other}), NOW + 2)
        .await
        .unwrap();
    assert_eq!(
        profile(&signed_up).await.picture.as_deref(),
        Some("https://other.example/b.png")
    );
    choose(&signed_up, json!({"useGravatar": true}), NOW + 3)
        .await
        .unwrap();
    let gravatar = profile(&signed_up).await;
    assert_eq!(gravatar.picture_provider, None);
    assert_eq!(gravatar.picture, None);

    // A password account keeps its Gravatar when it links a provider, and
    // cannot take a picture from a provider it has not linked.
    let create: AuthUserCreateRequest = serde_json::from_value(json!({
        "username":"password-person",
        "displayName":"Password person",
        "password":"picture account password",
        "idempotencyKey":IdKind::IdempotencyKey.generate()
    }))
    .unwrap();
    let password = rpc_users::create_user(&store, &mutation(&admin, &create), &create, NOW)
        .await
        .unwrap()
        .user
        .principal_id
        .to_string();
    link(
        &password,
        &company,
        "https://company.example/c.png",
        NOW + 4,
    )
    .await;
    assert_eq!(profile(&password).await.picture_provider, None);
    assert!(matches!(
        choose(&password, json!({"pictureProviderId": other}), NOW + 5).await,
        Err(AuthError::Invalid(_))
    ));
    choose(&password, json!({"pictureProviderId": company}), NOW + 6)
        .await
        .unwrap();
    assert_eq!(
        profile(&password).await.picture.as_deref(),
        Some("https://company.example/c.png")
    );
}

#[tokio::test]
async fn profile_updates_can_clear_given_and_family_names_or_reject_contradictions() {
    let directory = tempfile::tempdir().unwrap();
    let store = open(&directory, SigningKey::from_bytes(&[43; 32])).await;
    store.initialize_issuer(NOW).await.unwrap();
    let admin = store
        .initialize_administrator(
            "admin",
            Some("profile administrator password"),
            None,
            None,
            NOW,
        )
        .await
        .unwrap()
        .principal_id;
    let create: AuthUserCreateRequest = serde_json::from_value(json!({
        "username": "pat",
        "displayName": "Pat Example",
        "givenName": "Pat",
        "familyName": "Example",
        "password": "pat initial password",
        "idempotencyKey": IdKind::IdempotencyKey.generate(),
    }))
    .unwrap();
    let created = rpc_users::create_user(&store, &mutation(&admin, &create), &create, NOW + 1)
        .await
        .unwrap()
        .user;
    let pat = created.principal_id.to_string();
    let revision = created
        .account
        .as_ref()
        .unwrap()
        .profile_revision
        .0
         .0
        .to_string();

    for invalid in [
        json!({
            "givenName": "Patricia",
            "clearGivenName": true,
            "expectedRevision": revision,
            "idempotencyKey": IdKind::IdempotencyKey.generate(),
        }),
        json!({
            "familyName": "Smith",
            "clearFamilyName": true,
            "expectedRevision": revision,
            "idempotencyKey": IdKind::IdempotencyKey.generate(),
        }),
    ] {
        let patch: AuthUserProfileUpdateRequest = serde_json::from_value(invalid).unwrap();
        assert!(matches!(
            rpc_users::update_profile(&store, &mutation(&pat, &patch), &patch, NOW + 2).await,
            Err(AuthError::Invalid(_))
        ));
    }

    let clear: AuthUserProfileUpdateRequest = serde_json::from_value(json!({
        "clearGivenName": true,
        "clearFamilyName": true,
        "expectedRevision": revision,
        "idempotencyKey": IdKind::IdempotencyKey.generate(),
    }))
    .unwrap();
    let cleared = rpc_users::update_profile(&store, &mutation(&pat, &clear), &clear, NOW + 3)
        .await
        .unwrap()
        .user;
    assert_eq!(cleared.given_name, None);
    assert_eq!(cleared.family_name, None);
}
