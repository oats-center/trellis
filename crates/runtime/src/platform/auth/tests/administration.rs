use super::*;

async fn login(f: &Fixture, principal: &str) -> String {
    let tenant_id = f.store.tenant_id().to_owned();
    let principal = principal.to_owned();
    f.store
        .transaction("test_login", |tx| {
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
        .unwrap()
}

/// A confirmed request from `principal` for just `trellis.auth.v1:roles.manage`.
async fn request_roles(f: &Fixture, principal: &str) -> GrantApproval {
    let login = login(f, principal).await;
    let mut approval = grant_request(principal, &login, &f.read, &f.write, NOW);
    let roles = Administration::ManageRoles.capability_id().to_string();
    approval.selection.required.clear();
    approval.selection.optional = vec![roles.clone()];
    approval.approved = vec![roles];
    approval.administration_confirmed = true;
    approval.remember = false;
    approval
}

async fn authority_holds(f: &Fixture, grant: String, capability: &str) -> bool {
    let mut admission = f.admission.clone();
    admission.runtime_id = URL_SAFE_NO_PAD.encode(ulid::Ulid::generate().to_bytes());
    admission.refresh_family_id = Some(oauth_family(&f.store, &grant, NOW, NOW + 86400).await);
    admission.credential = Credential::OAuthGrant(grant);
    issue_authority(&f.store, &admission, None, NOW)
        .await
        .unwrap()
        .authority
        .unsigned
        .capabilities
        .iter()
        .any(|held| held.capability_id == capability)
}

#[tokio::test]
async fn the_default_administrator_holds_administration_without_grants_and_cannot_lose_it() {
    let f = fixture().await;
    let held = {
        let mut conn = f.store.pool().acquire().await.unwrap();
        super::super::policy::entitlements(&mut conn, &f.admin, None, NOW)
            .await
            .unwrap()
    };
    for administration in Administration::ALL {
        assert!(held[administration.capability_id()]
            .sources
            .contains(&"administrator".to_string()));
    }
    // Taking away the Administrator role leaves administration in place.
    let assignment = held[Administration::ManageRoles.capability_id()]
        .sources
        .iter()
        .find_map(|source| source.strip_prefix("role:"))
        .unwrap()
        .to_owned();
    policy(
        &f.store,
        &f.admin,
        PolicyMutation::RoleRevoke {
            principal_id: f.admin.clone(),
            role_id: assignment,
            expected_revision: 1,
        },
        NOW,
    )
    .await;
    let held = {
        let mut conn = f.store.pool().acquire().await.unwrap();
        super::super::policy::entitlements(&mut conn, &f.admin, None, NOW)
            .await
            .unwrap()
    };
    for administration in Administration::ALL {
        assert_eq!(
            held[administration.capability_id()].sources,
            ["administrator"]
        );
    }
    // A direct grant adds a source; revoking it leaves the inherent one.
    administer(
        &f.store,
        &f.admin,
        &f.admin,
        &[Administration::ManageRoles],
        NOW,
    )
    .await;
    policy(
        &f.store,
        &f.admin,
        PolicyMutation::CapabilityRevoke {
            principal_id: f.admin.clone(),
            capability_id: Administration::ManageRoles.capability_id().into(),
            expected_revision: 1,
        },
        NOW,
    )
    .await;
    let held = {
        let mut conn = f.store.pool().acquire().await.unwrap();
        super::super::policy::entitlements(&mut conn, &f.admin, None, NOW)
            .await
            .unwrap()
    };
    assert!(held.contains_key(Administration::ManageRoles.capability_id()));
}

#[tokio::test]
async fn only_platform_managers_change_who_holds_administration() {
    let f = fixture().await;
    let manager = create_user(&f.store, &f.admin, NOW).await;
    administer(
        &f.store,
        &f.admin,
        &manager,
        &[Administration::ManageRoles],
        NOW,
    )
    .await;
    let command = PolicyMutation::CapabilityGrant {
        principal_id: f.principal.clone(),
        capability_id: Administration::ManageRoles.capability_id().into(),
        expected_revision: 0,
        expires_at: None,
    };
    assert!(matches!(
        apply_policy(&f.store, &mutation(&manager, &command), &command, NOW).await,
        Err(AuthError::Denied)
    ));
    administer(
        &f.store,
        &f.admin,
        &manager,
        &[Administration::ManagePlatform],
        NOW,
    )
    .await;
    apply_policy(&f.store, &mutation(&manager, &command), &command, NOW)
        .await
        .unwrap();
}

#[tokio::test]
async fn delegating_administration_requires_confirmation_and_a_registered_client() {
    let f = fixture().await;
    let mut approval = request_roles(&f, &f.admin).await;
    approval.administration_confirmed = false;
    assert!(matches!(
        f.store
            .approve_grant(&mutation(&f.admin, &approval), &approval, NOW)
            .await,
        Err(AuthError::Denied)
    ));
    sqlx::query(
        "INSERT INTO trellis_platform.cimd_clients \
         (client_id, kind, metadata_digest, metadata_json, observed_at, expires_at) \
         VALUES ('https://app.example/client.json', 'native', \
                 'AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA', '{}'::jsonb, $1, $2)",
    )
    .bind(NOW)
    .bind(NOW + 3600)
    .execute(f.store.pool())
    .await
    .unwrap();
    let mut approval = request_roles(&f, &f.admin).await;
    approval.client_id = "https://app.example/client.json".into();
    assert!(matches!(
        f.store
            .approve_grant(&mutation(&f.admin, &approval), &approval, NOW)
            .await,
        Err(AuthError::Denied)
    ));
    let approval = request_roles(&f, &f.admin).await;
    let grant = f
        .store
        .approve_grant(&mutation(&f.admin, &approval), &approval, NOW)
        .await
        .unwrap();
    assert!(authority_holds(&f, grant, Administration::ManageRoles.capability_id()).await);
}

#[tokio::test]
async fn an_administrators_confirmed_delegation_reaches_the_app_at_once() {
    let f = fixture().await;
    administer(
        &f.store,
        &f.admin,
        &f.principal,
        &[Administration::ManageRoles],
        NOW,
    )
    .await;
    let roles = Administration::ManageRoles.capability_id();
    let approval = request_roles(&f, &f.principal).await;
    let grant = f
        .store
        .approve_grant(&mutation(&f.principal, &approval), &approval, NOW)
        .await
        .unwrap();
    assert!(authority_holds(&f, grant, roles).await);
}

#[tokio::test]
async fn only_platform_managers_let_a_client_take_administration_without_asking() {
    let f = fixture().await;
    let manager = create_user(&f.store, &f.admin, NOW).await;
    administer(
        &f.store,
        &f.admin,
        &manager,
        &[Administration::ManageClients],
        NOW,
    )
    .await;
    async fn register(
        store: &Arc<PostgresAuthorizationStore>,
        actor: &str,
        client: &ClientRegistration,
    ) -> Result<u64, AuthError> {
        let identity = mutation(actor, client);
        store
            .transaction("test_register_client", |tx| {
                let store = Arc::clone(store);
                let identity = &identity;
                Box::pin(async move {
                    store
                        .register_client_in_transaction(tx, identity, client, NOW)
                        .await
                })
            })
            .await
    }
    let mut client = ClientRegistration {
        client_id: "operations-app".into(),
        kind: "browser".into(),
        display_name: "Operations".into(),
        redirect_uris: vec!["https://ops.example/callback".into()],
        development: false,
        implied_capabilities: vec![Administration::ManageRoles.capability_id().into()],
        metadata: serde_json::json!({}),
        expected_revision: 0,
    };
    assert!(matches!(
        register(&f.store, &manager, &client).await,
        Err(AuthError::Denied)
    ));
    register(&f.store, &f.admin, &client).await.unwrap();
    // Pointing the administrator's sign-ins somewhere else is no different.
    client.expected_revision = 1;
    client.redirect_uris = vec!["https://manager.example/callback".into()];
    assert!(matches!(
        register(&f.store, &manager, &client).await,
        Err(AuthError::Denied)
    ));
    // Without administration in it, the client is the manager's to change.
    client.implied_capabilities.clear();
    register(&f.store, &manager, &client).await.unwrap();
    administer(
        &f.store,
        &f.admin,
        &manager,
        &[Administration::ManagePlatform],
        NOW,
    )
    .await;
    client.expected_revision = 2;
    client.implied_capabilities = vec![Administration::ManageRoles.capability_id().into()];
    register(&f.store, &manager, &client).await.unwrap();
}

#[tokio::test]
async fn connected_apps_list_a_live_grant_and_drop_it_once_it_expires() {
    let f = fixture().await;
    let request = trellis_runtime_apis::__types::trellis::AuthDelegationsListRequest {
        principal_id: None,
        client_id: None,
        page: None,
        extra: Default::default(),
    };
    let listed = |now| {
        let pool = f.store.pool().clone();
        let principal = f.principal.clone();
        let request = request.clone();
        async move {
            let mut conn = pool.acquire().await.unwrap();
            super::super::rpc_credentials::list_delegations(&mut conn, &principal, &request, now)
                .await
                .unwrap()
                .items
                .len()
        }
    };
    assert_eq!(listed(NOW).await, 1);
    // The fixture's grant follows its one-hour login.
    assert_eq!(listed(NOW + 3601).await, 0);
}
