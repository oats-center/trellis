use super::*;

/// The fixture API with an `editor` group of the given members.
fn grouped(members: &[&str]) -> String {
    let members: String = members
        .iter()
        .map(|member| format!("capability documents.{member}; "))
        .collect();
    SOURCE.replace(
        "\n }\n}\nservice Reader",
        &format!(
            "\n  group editor {{ title \"Editor\"; description \"Edit documents.\"; \
            grants \"Changes documents.\"; {members}}}\
            \n }}\n}}\nservice Reader"
        ),
    )
}

fn editor(f: &Fixture) -> String {
    f.read.replace(":documents.read", ":editor")
}

async fn holds(f: &Fixture, principal: &str, capability: &str) -> bool {
    let mut conn = f.store.pool().acquire().await.unwrap();
    super::super::policy::entitlements(&mut conn, principal, None, NOW)
        .await
        .unwrap()
        .contains_key(capability)
}

async fn approve_selection(f: &Fixture, principal: &str, selected: String, now: i64) -> String {
    let tenant_id = f.store.tenant_id().to_owned();
    let principal_owned = principal.to_owned();
    let login = f
        .store
        .transaction("test_record_login", |tx| {
            let tenant_id = tenant_id.clone();
            let principal = principal_owned.clone();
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
                        expires_at: now + 3600,
                    },
                    now,
                )
                .await
            })
        })
        .await
        .unwrap();
    let mut approval = grant_request(principal, &login, &f.read, &f.write, now);
    approval.selection.required.clear();
    approval.selection.optional = vec![selected.clone()];
    approval.approved = vec![selected];
    approval.remember = false;
    f.store
        .approve_grant(&mutation(principal, &approval), &approval, now)
        .await
        .unwrap()
}

async fn app_holds(f: &Fixture, grant: String, now: i64) -> Vec<String> {
    let mut admission = f.admission.clone();
    admission.runtime_id = URL_SAFE_NO_PAD.encode(ulid::Ulid::generate().to_bytes());
    admission.refresh_family_id = Some(oauth_family(&f.store, &grant, now, now + 86400).await);
    admission.credential = Credential::OAuthGrant(grant);
    issue_authority(&f.store, &admission, None, now)
        .await
        .unwrap()
        .authority
        .unsigned
        .capabilities
        .into_iter()
        .map(|held| held.capability_id)
        .collect()
}

#[tokio::test]
async fn holding_a_group_follows_its_membership_live() {
    let f = fixture().await;
    accept(&f.store, &f.admin, &grouped(&["read", "write"]), false, NOW).await;
    let user = create_user(&f.store, &f.admin, NOW).await;
    policy(
        &f.store,
        &f.admin,
        PolicyMutation::CapabilityGrant {
            principal_id: user.clone(),
            capability_id: editor(&f),
            expected_revision: 0,
            expires_at: None,
        },
        NOW,
    )
    .await;
    assert!(holds(&f, &user, &f.read).await && holds(&f, &user, &f.write).await);
    // Removing a member reaches holders at once.
    accept(&f.store, &f.admin, &grouped(&["read"]), false, NOW + 1).await;
    assert!(holds(&f, &user, &f.read).await);
    assert!(!holds(&f, &user, &f.write).await);
    // So does adding one.
    accept(
        &f.store,
        &f.admin,
        &grouped(&["read", "write"]),
        false,
        NOW + 2,
    )
    .await;
    assert!(holds(&f, &user, &f.write).await);
}

/// Grant `editor` to a new user and approve an app for it.
async fn approved_editor(f: &Fixture) -> (String, String) {
    let user = create_user(&f.store, &f.admin, NOW).await;
    policy(
        &f.store,
        &f.admin,
        PolicyMutation::CapabilityGrant {
            principal_id: user.clone(),
            capability_id: editor(f),
            expected_revision: 0,
            expires_at: None,
        },
        NOW,
    )
    .await;
    let grant = approve_selection(f, &user, editor(f), NOW).await;
    (user, grant)
}

#[tokio::test]
async fn an_approved_app_gets_a_group_s_new_members_while_its_grants_hold() {
    let f = fixture().await;
    accept(&f.store, &f.admin, &grouped(&["read"]), false, NOW).await;
    let (_, grant) = approved_editor(&f).await;
    assert_eq!(
        app_holds(&f, grant.clone(), NOW).await,
        std::slice::from_ref(&f.read)
    );
    accept(
        &f.store,
        &f.admin,
        &grouped(&["read", "write"]),
        false,
        NOW + 1,
    )
    .await;
    let mut both = vec![f.read.clone(), f.write.clone()];
    both.sort();
    assert_eq!(app_holds(&f, grant, NOW + 1).await, both);
}

#[tokio::test]
async fn changing_a_group_s_grants_needs_the_user_to_approve_again() {
    let f = fixture().await;
    accept(&f.store, &f.admin, &grouped(&["read"]), false, NOW).await;
    let (user, grant) = approved_editor(&f).await;
    let regranted = grouped(&["read"]).replace("Changes documents.", "Publishes documents.");
    accept(&f.store, &f.admin, &regranted, false, NOW + 1).await;
    // The user still holds the group; the app's approval no longer covers it.
    assert!(holds(&f, &user, &f.read).await);
    assert!(app_holds(&f, grant, NOW + 1).await.is_empty());
    let renewed = approve_selection(&f, &user, editor(&f), NOW + 2).await;
    assert_eq!(
        app_holds(&f, renewed, NOW + 2).await,
        std::slice::from_ref(&f.read)
    );
}

#[tokio::test]
async fn a_member_s_new_grants_do_not_reopen_an_approved_group() {
    let f = fixture().await;
    accept(&f.store, &f.admin, &grouped(&["read"]), false, NOW).await;
    let (_, grant) = approved_editor(&f).await;
    let reworded = grouped(&["read"]).replace("Sees contents.", "Sees confidential contents.");
    accept(&f.store, &f.admin, &reworded, false, NOW + 1).await;
    assert_eq!(
        app_holds(&f, grant, NOW + 1).await,
        std::slice::from_ref(&f.read)
    );
}

#[tokio::test]
async fn effective_access_traces_a_group_s_members_to_the_group_s_grant() {
    let f = fixture().await;
    accept(&f.store, &f.admin, &grouped(&["read", "write"]), false, NOW).await;
    let user = create_user(&f.store, &f.admin, NOW).await;
    policy(
        &f.store,
        &f.admin,
        PolicyMutation::CapabilityGrant {
            principal_id: user.clone(),
            capability_id: editor(&f),
            expected_revision: 0,
            expires_at: None,
        },
        NOW,
    )
    .await;
    let access = {
        let mut conn = f.store.pool().acquire().await.unwrap();
        super::super::rpc_policy::read_effective_access(&mut conn, &user, NOW)
            .await
            .unwrap()
    };
    let grant = |capability: &str| {
        access
            .capabilities
            .iter()
            .find(|held| held.definition.identity.capability_id.as_ref() == capability)
            .and_then(|held| held.sources[0].grant_id)
            .unwrap()
    };
    assert_eq!(grant(&f.read), grant(&editor(&f)));
    assert_eq!(grant(&f.write), grant(&editor(&f)));
}

#[tokio::test]
async fn an_accepted_api_describes_its_actions_and_their_schemas() {
    let f = fixture().await;
    let described = SOURCE
        .replace(
            "model Document { id: string; }",
            "/// A stored document.\nmodel Document {\n  /// Its unique name.\n  id: string;\n}",
        )
        .replace(" rpc Get {", " /// Fetch one document.\n rpc Get {");
    accept(&f.store, &f.admin, &described, false, NOW).await;
    let api = {
        let mut conn = f.store.pool().acquire().await.unwrap();
        super::super::rpc_deployments::read_api(
            &mut conn,
            f.store.tenant_id(),
            &trellis_runtime_apis::__types::trellis::AuthApiGetRequest {
                api_id: f.api.clone().into(),
                extra: Default::default(),
            },
        )
        .await
        .unwrap()
    };
    assert_eq!(api.api.title, "Documents");
    let get = api
        .actions
        .iter()
        .find(|action| action.name == "Get")
        .unwrap();
    assert_eq!(get.description.as_deref(), Some("Fetch one document."));
    let input = get.input.as_ref().unwrap();
    let document = input["$defs"].as_object().unwrap().values().next().unwrap();
    assert_eq!(document["description"], "A stored document.");
    assert_eq!(
        document["properties"]["id"]["description"],
        "Its unique name."
    );
    assert!(api.canonical_idl.contains("/// Fetch one document."));
    let put = api
        .actions
        .iter()
        .find(|action| action.name == "Put")
        .unwrap();
    assert_eq!(put.description, None);
}

#[tokio::test]
async fn deploying_a_service_that_uses_an_unaccepted_api_accepts_it_once() {
    let f = fixture().await;
    // An API of its own that no provider has brought yet.
    let source = SOURCE
        .replace("documents", "notes")
        .replace("Documents", "Notes")
        .replace("Document", "Note");
    let evidence = evidence(&source);
    let graph = trellis_idl::compile_evidence(evidence.clone()).unwrap();
    let api_id = graph.root_package().apis().keys().next().unwrap();
    let api = api_id.to_string();
    let reader = graph
        .root_package()
        .participants()
        .values()
        .find(|participant| participant.name() == "Reader")
        .unwrap();
    let accepted = || {
        let pool = f.store.pool().clone();
        let api = api.clone();
        async move {
            sqlx::query_as::<_, (String, i64, i64)>(
                "SELECT definition_digest, generation, accepted_revision \
                 FROM trellis_platform.accepted_apis WHERE api_id = $1",
            )
            .bind(&api)
            .fetch_optional(&pool)
            .await
            .unwrap()
        }
    };
    assert_eq!(accepted().await, None);
    let create = |title: &str, now: i64| {
        let store = Arc::clone(&f.store);
        let admin = f.admin.clone();
        let input: trellis_runtime_apis::types::AuthDeploymentCreateRequest =
            serde_json::from_value(serde_json::json!({
                "packageEvidence": evidence,
                "participantId": reader.identity().as_str(),
                "kind": "service",
                "title": title,
                "idempotencyKey": trellis_protocol::model::IdKind::IdempotencyKey.generate()
            }))
            .unwrap();
        async move {
            super::super::rpc_deployments::create_deployment(
                &store,
                &mutation(&admin, &input),
                &input,
                now,
            )
            .await
            .unwrap();
        }
    };
    // Deploying the consumer accepts the API from the consumer's own evidence.
    create("Reader", NOW).await;
    let first = accepted().await.expect("the used API was accepted");
    assert_eq!(first.0, trellis_idl::api_digest(&graph, api_id).unwrap());
    // A second consumer finds it accepted and leaves it alone: accepting it
    // again would advance its revision under every session that pins it.
    create("Second reader", NOW + 1).await;
    assert_eq!(accepted().await, Some(first));
}

#[tokio::test]
async fn an_api_role_satisfies_a_narrower_request_but_losing_it_does_not_leave_a_partial_role() {
    let f = fixture().await;
    let source = r#"
        model Entry { id: string; }
        api archive@v1 {
          title "Archive"; description "Project documents.";
          rpc Get { input Entry; output Entry; }
          rpc Put { input Entry; output Entry; }
          roles {
            role viewer { title "Archive viewer"; description "Read documents."; allows { rpc Get; } }
            role editor { title "Archive editor"; description "Read and edit documents."; includes viewer; allows { rpc Put; } }
          }
        }
        service Desk { use archive { required role viewer; role editor; } }
    "#;
    accept(&f.store, &f.admin, source, false, NOW).await;
    let user = create_user(&f.store, &f.admin, NOW).await;
    let api = f
        .read
        .split_once(':')
        .unwrap()
        .0
        .replace(".documents.", ".archive.");
    let viewer = format!("{api}:viewer");
    let editor = format!("{api}:editor");
    policy(
        &f.store,
        &f.admin,
        PolicyMutation::CapabilityGrant {
            principal_id: user.clone(),
            capability_id: editor.clone(),
            expected_revision: 0,
            expires_at: Some(NOW + 30),
        },
        NOW,
    )
    .await;
    {
        let mut conn = f.store.pool().acquire().await.unwrap();
        let trusted = super::super::policy::with_members(&mut conn, vec![editor.clone()])
            .await
            .unwrap();
        assert!(trusted.contains(&viewer));
        let restricted = super::super::policy::with_members(&mut conn, vec![viewer.clone()])
            .await
            .unwrap();
        assert!(!restricted.contains(&editor));
    }
    let narrow = approve_selection(&f, &user, viewer.clone(), NOW).await;
    let wide = approve_selection(&f, &user, editor.clone(), NOW).await;
    let narrow_access = app_holds(&f, narrow.clone(), NOW).await;
    let wide_access = app_holds(&f, wide.clone(), NOW).await;
    assert_eq!(narrow_access.len(), 1);
    assert_eq!(wide_access.len(), 2);
    assert!(wide_access.contains(&narrow_access[0]));
    policy(
        &f.store,
        &f.admin,
        PolicyMutation::CapabilityGrant {
            principal_id: user.clone(),
            capability_id: viewer.clone(),
            expected_revision: 0,
            expires_at: None,
        },
        NOW,
    )
    .await;
    assert!(app_holds(&f, wide, NOW + 31).await.is_empty());
    assert_eq!(app_holds(&f, narrow, NOW + 31).await, narrow_access);
    let direct = PolicyMutation::CapabilityGrant {
        principal_id: user,
        capability_id: narrow_access[0].clone(),
        expected_revision: 0,
        expires_at: None,
    };
    assert!(matches!(
        apply_policy(&f.store, &mutation(&f.admin, &direct), &direct, NOW + 31).await,
        Err(AuthError::Invalid(_))
    ));
}

#[tokio::test]
async fn job_response_access_expires_without_leaving_a_partial_app_grant() {
    let f = fixture().await;
    let user = create_user(&f.store, &f.admin, NOW).await;
    for (role, expires_at) in [("viewer", None), ("responder", Some(NOW + 30))] {
        policy(
            &f.store,
            &f.admin,
            PolicyMutation::CapabilityGrant {
                principal_id: user.clone(),
                capability_id: format!("trellis.jobs.v1:{role}"),
                expected_revision: 0,
                expires_at,
            },
            NOW,
        )
        .await;
    }
    let grant = approve_selection(&f, &user, "trellis.jobs.v1:responder".into(), NOW).await;
    let access = app_holds(&f, grant.clone(), NOW).await;
    assert!(access.iter().any(|id| id == "trellis.jobs.v1:jobs.retry"));
    assert!(access.iter().any(|id| id == "trellis.jobs.v1:jobs.inspect"));
    assert!(!access
        .iter()
        .any(|id| id == "trellis.jobs.v1:schedules.manage"));
    assert!(app_holds(&f, grant, NOW + 31).await.is_empty());
    let read = approve_selection(&f, &user, "trellis.jobs.v1:viewer".into(), NOW + 32).await;
    let access = app_holds(&f, read, NOW + 32).await;
    assert!(access.iter().any(|id| id == "trellis.jobs.v1:jobs.inspect"));
    assert!(!access.iter().any(|id| id == "trellis.jobs.v1:jobs.retry"));
}

#[tokio::test]
async fn replacing_permissions_with_roles_requires_force_and_fresh_grants() {
    let f = fixture().await;
    accept(&f.store, &f.admin, &grouped(&["read"]), false, NOW).await;
    let (user, grant) = approved_editor(&f).await;
    let id = editor(&f);
    assert!(holds(&f, &user, &id).await);
    let client = ClientRegistration {
        client_id: "document-browser".into(),
        kind: "browser".into(),
        display_name: "Document browser".into(),
        redirect_uris: vec!["https://docs.example/callback".into()],
        development: false,
        implied_capabilities: vec![id.clone(), "trellis.auth.v1:directoryReader".into()],
        metadata: serde_json::json!({}),
        expected_revision: 0,
    };
    let identity = mutation(&f.admin, &client);
    f.store
        .transaction("register_client", |tx| {
            let store = &f.store;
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
    let source = r#"
        model Document { id: string; }
        api documents@v1 {
          title "Documents"; description "Document management.";
          rpc Get { input Document; output Document; }
          rpc Put { input Document; output Document; }
          rpc Export { input Document; output Document; }
          roles {
            role editor { title "Editor"; description "Edit documents."; allows { rpc Get; rpc Put; } }
          }
        }
        service Reader { use documents { required role editor; } }
    "#;
    let review = f
        .store
        .review_api(&f.admin, evidence(source), &f.api, NOW + 1)
        .await
        .unwrap();
    let approval = ApiAcceptance {
        review_id: review.review_id,
        reviewed_digest: review.definition_digest,
        force: false,
        acknowledge_breakage: false,
        confirm_consent_meanings: false,
        materially_changed: vec![],
        policy_edits: vec![],
    };
    assert!(matches!(
        f.store
            .accept_api(&mutation(&f.admin, &approval), &approval, NOW + 1)
            .await,
        Err(AuthError::Denied)
    ));
    assert_eq!(
        app_holds(&f, grant, NOW + 1).await,
        std::slice::from_ref(&f.read)
    );
    {
        let mut conn = f.store.pool().acquire().await.unwrap();
        let allowed = super::super::lifecycle::implied_capabilities(&mut conn, &client.client_id)
            .await
            .unwrap()
            .unwrap();
        assert!(allowed.contains(&f.read));
    }
    accept(&f.store, &f.admin, source, true, NOW + 2).await;
    assert!(!holds(&f, &user, &id).await);
    {
        let mut conn = f.store.pool().acquire().await.unwrap();
        let allowed = super::super::lifecycle::implied_capabilities(&mut conn, &client.client_id)
            .await
            .unwrap()
            .unwrap();
        assert!(!allowed.contains(&id));
        assert!(allowed
            .iter()
            .any(|name| name == "trellis.auth.v1:users.read"));
    }
    policy(
        &f.store,
        &f.admin,
        PolicyMutation::CapabilityGrant {
            principal_id: user.clone(),
            capability_id: id.clone(),
            expected_revision: 0,
            expires_at: None,
        },
        NOW + 3,
    )
    .await;
    assert!(holds(&f, &user, &id).await);
}

#[tokio::test]
async fn builtin_role_cutover_preserves_assignments_without_promoting_partial_access() {
    let f = fixture().await;
    let user = create_user(&f.store, &f.admin, NOW).await;
    let role = trellis_protocol::model::IdKind::Role.generate();
    let read = "trellis.auth.v1:users.read";
    let audit = "trellis.auth.v1:audit.read";
    let diagnostics = "trellis.auth.v1:diagnostics.read";
    let directory = "trellis.auth.v1:directoryReader";
    for change in [
        PolicyMutation::RolePut {
            role_id: role.clone(),
            expected_revision: 0,
            title: "Document reviewers".into(),
            description: String::new(),
            capabilities: vec![read.into(), audit.into(), f.read.clone()],
        },
        PolicyMutation::RoleAssign {
            role_id: role.clone(),
            principal_id: user.clone(),
            expected_revision: 0,
            expires_at: None,
        },
        PolicyMutation::CapabilityGrant {
            principal_id: user.clone(),
            capability_id: diagnostics.into(),
            expected_revision: 0,
            expires_at: None,
        },
    ] {
        policy(&f.store, &f.admin, change, NOW).await;
    }
    assert!(holds(&f, &user, audit).await);
    assert!(holds(&f, &user, diagnostics).await);

    f.store
        .transaction("upgrade_roles", |tx| {
            Box::pin(async move {
                super::super::role_upgrade::migrate(tx.conn(), "trellis.auth@v1", NOW + 1).await
            })
        })
        .await
        .unwrap();
    assert!(holds(&f, &user, directory).await);
    assert!(holds(&f, &user, read).await);
    assert!(holds(&f, &user, &f.read).await);
    assert!(!holds(&f, &user, audit).await);
    assert!(!holds(&f, &user, "trellis.auth.v1:security.observe").await);
    assert!(!holds(&f, &user, diagnostics).await);
    policy(
        &f.store,
        &f.admin,
        PolicyMutation::RoleRevoke {
            principal_id: user.clone(),
            role_id: role,
            expected_revision: 1,
        },
        NOW + 2,
    )
    .await;
    assert!(!holds(&f, &user, read).await);
    assert!(!holds(&f, &user, &f.read).await);
}
