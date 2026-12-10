//! Bootstrap grants are explicit policy, not wildcard or future authority.

use super::*;
use crate::platform::auth::initialization::{
    cli_registration, console_registration, CLI_CLIENT_ID,
};

#[tokio::test]
async fn administrator_without_a_password_cannot_log_in_or_be_seeded_with_a_password_later() {
    let directory = tempfile::tempdir().unwrap();
    let store = open(&directory, SigningKey::from_bytes(&[42; 32])).await;
    store.initialize_issuer(NOW).await.unwrap();
    let admin = store
        .initialize_administrator("admin", None, None, None, NOW)
        .await
        .unwrap()
        .principal_id;
    let guest = store.create_portal_session(NOW).await.unwrap();
    for password in ["", "admin", "a strong bootstrap password"] {
        assert!(matches!(
            store
                .portal_local_login(
                    &guest.cookie,
                    &guest.csrf,
                    &guest.cookie,
                    ("admin", password),
                    &trellis_protocol::model::IdKind::Request.generate(),
                    NOW
                )
                .await,
            Err(AuthError::Denied)
        ));
    }
    assert!(matches!(
        store
            .initialize_administrator(
                "admin",
                Some("a strong bootstrap password"),
                None,
                None,
                NOW
            )
            .await,
        Err(AuthError::Conflict(_))
    ));
    assert_eq!(
        store
            .initialize_administrator("admin", None, None, None, NOW)
            .await
            .unwrap()
            .principal_id,
        admin
    );
}

#[tokio::test]
async fn fresh_bootstrap_rolls_back_all_seeds_and_grants_then_issues_only_consented_subset() {
    let directory = tempfile::tempdir().unwrap();
    let store = open(&directory, SigningKey::from_bytes(&[42; 32])).await;
    store.initialize_issuer(NOW).await.unwrap();
    let mut invalid = cli_registration();
    invalid.implied_capabilities.push("unknown::read".into());
    assert!(store
        .initialize_administrator(
            "admin",
            Some("a strong bootstrap password"),
            Some(&[
                console_registration("https://console.example").unwrap(),
                invalid
            ]),
            None,
            NOW
        )
        .await
        .is_err());
    // Failure must leave no principal, catalog, grant, or client
    // from this attempted aggregate, including its earlier valid Console.
    for table in [
        "trellis_platform.principals",
        "trellis_platform.accepted_apis",
        "trellis_platform.direct_capabilities",
        "trellis_platform.oauth_clients",
    ] {
        let count: i64 =
            sqlx::query_scalar(sqlx::AssertSqlSafe(format!("SELECT count(*) FROM {table}")))
                .fetch_one(store.pool())
                .await
                .unwrap();
        assert_eq!(count, 0);
    }
    let admin = store
        .seed_administrator_and_console(
            "https://console.example",
            "admin",
            "a strong bootstrap password",
            NOW + 1,
        )
        .await
        .unwrap();
    let tenant_id = store.tenant_id().to_owned();
    let admin_owned = admin.clone();
    let login = store
        .transaction("test_record_login", |tx| {
            let tenant_id = tenant_id.clone();
            let admin = admin_owned.clone();
            Box::pin(async move {
                PostgresAuthorizationStore::record_verified_login_in(
                    tx,
                    &tenant_id,
                    &VerifiedLogin {
                        principal_id: admin,
                        provider_id: None,
                        upstream_issuer: None,
                        upstream_subject: None,
                        verified_claims: None,
                        expires_at: NOW + 3600,
                    },
                    NOW + 2,
                )
                .await
            })
        })
        .await
        .unwrap();
    let read = "trellis.auth.v1:users.manage";
    let write = "trellis.auth.v1:account.read";
    let mut approval = grant_request(&admin, &login, read, write, NOW + 2);
    approval.client_id = CLI_CLIENT_ID.into();
    approval.approved = vec![read.into()];
    approval.declined = vec![write.into()];
    approval.administration_confirmed = true;
    let grant = store
        .approve_grant(&mutation(&admin, &approval), &approval, NOW + 2)
        .await
        .unwrap();
    let admission = AdmissionIdentity {
        refresh_family_id: Some(oauth_family(&store, &grant, NOW + 2, NOW + 3600).await),
        credential: Credential::OAuthGrant(grant),
        runtime_id: URL_SAFE_NO_PAD.encode([7; 16]),
        session_public_key: URL_SAFE_NO_PAD
            .encode(SigningKey::from_bytes(&[3; 32]).verifying_key().as_bytes()),
        inbox_prefix: "_INBOX.bootstrap".into(),
    };
    let issued = crate::platform::auth::tests::issue_authority(&store, &admission, None, NOW + 3)
        .await
        .unwrap();
    assert!(issued
        .authority
        .unsigned
        .capabilities
        .iter()
        .any(|cap| cap.capability_id == read));
    assert!(!issued
        .authority
        .unsigned
        .capabilities
        .iter()
        .any(|cap| cap.capability_id == write));
}

#[tokio::test]
async fn bootstrap_does_not_entitle_admin_to_an_accepted_domain_api() {
    let f = fixture().await;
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
                    &VerifiedLogin {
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
    let approval = grant_request(&f.admin, &login, &f.read, &f.write, NOW);
    assert!(matches!(
        f.store
            .approve_grant(&mutation(&f.admin, &approval), &approval, NOW)
            .await,
        Err(AuthError::RequiredMissing)
    ));
}

#[tokio::test]
async fn bootstrap_replay_does_not_grant_new_builtin_capabilities() {
    use trellis_rs::generated::ParticipantDescriptor;
    let directory = tempfile::tempdir().unwrap();
    let store = open(&directory, SigningKey::from_bytes(&[42; 32])).await;
    store.initialize_issuer(NOW).await.unwrap();
    let admin = store
        .initialize_administrator(
            "admin",
            Some("a strong bootstrap password"),
            None,
            None,
            NOW,
        )
        .await
        .map(|initialized| initialized.principal_id)
        .unwrap();
    let current: PackageEvidence = serde_json::from_value(
        serde_json::to_value(
            trellis_runtime_apis::participants::trellis_platform::Participant::package_evidence(),
        )
        .unwrap(),
    )
    .unwrap();
    let source = current
        .packages
        .iter()
        .find(|package| package.name == current.root_package)
        .unwrap()
        .source
        .replace(
            "capability rolesRead {",
            "capability future.read { title \"Future\"; description \"Future \
            optional right.\"; grants \"Reads future metadata.\"; \
            allows { rpc Roles.List; } }\ncapability rolesRead \
            {",
        );
    let graph = compile_project(
        &PackageManifest {
            package: PackageMetadata {
                name: current.root_package.clone(),
                workspace: None,
                version: "0.100.0".parse().unwrap(),
            },
            sources: BTreeMap::from([("main".into(), "main.trellis".into())]),
            dependencies: BTreeMap::new(),
            generate: GenerateConfig::default(),
        },
        vec![SourceUnit {
            alias: "main".into(),
            path: PathBuf::from("main.trellis"),
            source,
        }],
        BTreeMap::new(),
    )
    .unwrap();
    let proposed = PackageEvidence {
        root_package: graph.root().to_string(),
        root_digest: graph.root_digest().into(),
        packages: vec![PackageSourceEvidence {
            name: graph.root().to_string(),
            version: graph.root_package().version().clone(),
            digest: graph.root_digest().into(),
            source: canonical_package(&graph, graph.root(), CanonicalMode::Presentation).unwrap(),
        }],
    };
    let review = store
        .review_api(&admin, proposed, "trellis.auth@v1", NOW + 1)
        .await
        .unwrap();
    let acceptance = ApiAcceptance {
        review_id: review.review_id,
        reviewed_digest: review.definition_digest,
        force: false,
        acknowledge_breakage: false,
        confirm_consent_meanings: false,
        materially_changed: vec![],
        policy_edits: vec![],
    };
    store
        .accept_api(&mutation(&admin, &acceptance), &acceptance, NOW + 1)
        .await
        .unwrap();
    assert_eq!(
        store
            .initialize_administrator(
                "admin",
                Some("a strong bootstrap password"),
                None,
                None,
                NOW + 2
            )
            .await
            .map(|initialized| initialized.principal_id)
            .unwrap(),
        admin
    );
    let tenant_id = store.tenant_id().to_owned();
    let admin_owned = admin.clone();
    let login = store
        .transaction("test_record_login", |tx| {
            let tenant_id = tenant_id.clone();
            let admin = admin_owned.clone();
            Box::pin(async move {
                PostgresAuthorizationStore::record_verified_login_in(
                    tx,
                    &tenant_id,
                    &VerifiedLogin {
                        principal_id: admin,
                        provider_id: None,
                        upstream_issuer: None,
                        upstream_subject: None,
                        verified_claims: None,
                        expires_at: NOW + 3600,
                    },
                    NOW + 2,
                )
                .await
            })
        })
        .await
        .unwrap();
    let mut approval = grant_request(
        &admin,
        &login,
        "trellis.auth.v1:roles.manage",
        "trellis.auth.v1:future.read",
        NOW + 2,
    );
    let cli = cli_registration();
    let cli_mutation = mutation(&admin, &cli);
    store
        .transaction("test_register_client", |tx| {
            let store = &store;
            let cli = &cli;
            let cli_mutation = &cli_mutation;
            Box::pin(async move {
                store
                    .register_client_in_transaction(tx, cli_mutation, cli, NOW + 2)
                    .await
            })
        })
        .await
        .unwrap();
    approval.client_id = CLI_CLIENT_ID.into();
    approval.administration_confirmed = true;
    let grant = store
        .approve_grant(&mutation(&admin, &approval), &approval, NOW + 2)
        .await
        .unwrap();
    let admission = AdmissionIdentity {
        refresh_family_id: Some(oauth_family(&store, &grant, NOW + 2, NOW + 3600).await),
        credential: Credential::OAuthGrant(grant),
        runtime_id: URL_SAFE_NO_PAD.encode([7; 16]),
        session_public_key: URL_SAFE_NO_PAD
            .encode(SigningKey::from_bytes(&[3; 32]).verifying_key().as_bytes()),
        inbox_prefix: "_INBOX.replay".into(),
    };
    let issued = crate::platform::auth::tests::issue_authority(&store, &admission, None, NOW + 3)
        .await
        .unwrap();
    assert!(issued
        .authority
        .unsigned
        .capabilities
        .iter()
        .any(|cap| cap.capability_id == "trellis.auth.v1:roles.manage"));
    assert!(!issued
        .authority
        .unsigned
        .capabilities
        .iter()
        .any(|cap| cap.capability_id == "trellis.auth.v1:future.read"));
}

/// A server upgrade that changes what a built-in needs installs the new build
/// at startup under the same identity, granting what the new build asks for.
#[tokio::test]
async fn startup_installs_a_changed_builtin_under_its_existing_identity() {
    use trellis_rs::generated::ParticipantDescriptor;
    use trellis_runtime_apis::participants::trellis_platform::Participant;
    const NEEDED: &str = "trellis.auth.v1:bindings.readJobs";
    let f = fixture().await;
    let seed = URL_SAFE_NO_PAD.encode([61; 32]);
    let original = f
        .store
        .initialize_builtin_provider::<Participant>(&seed, NOW)
        .await
        .unwrap();
    let shipped: PackageEvidence =
        serde_json::from_value(serde_json::to_value(Participant::package_evidence()).unwrap())
            .unwrap();
    let source = &shipped
        .packages
        .iter()
        .find(|package| package.name == shipped.root_package)
        .unwrap()
        .source;
    let platform = "service platform {\n  implements auth;\n";
    assert!(source.contains(platform), "{source}");
    let changed = package_evidence(
        "trellis",
        &source.replacen(
            platform,
            &format!("{platform}  use auth {{\n    required capability bindings.readJobs;\n  }}\n"),
            1,
        ),
    );
    let holds = |principal: &str| {
        let pool = f.store.pool().clone();
        let principal = principal.to_owned();
        async move {
            let revision: i64 = sqlx::query_scalar(
                "SELECT installed_revision FROM trellis_platform.instances WHERE principal_id = $1",
            )
            .bind(&principal)
            .fetch_one(&pool)
            .await
            .unwrap();
            let granted: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM trellis_platform.direct_capabilities \
                 WHERE principal_id = $1 AND capability_id = $2)",
            )
            .bind(&principal)
            .bind(NEEDED)
            .fetch_one(&pool)
            .await
            .unwrap();
            (revision, granted)
        }
    };
    assert_eq!(holds(&original.principal_id).await, (1, false));

    let upgraded = f
        .store
        .initialize_builtin(Participant::ID, changed.clone(), &seed, NOW + 1)
        .await
        .unwrap();
    assert_eq!(
        (
            &upgraded.principal_id,
            &upgraded.deployment_id,
            &upgraded.instance_id
        ),
        (
            &original.principal_id,
            &original.deployment_id,
            &original.instance_id
        )
    );
    assert_eq!(holds(&upgraded.principal_id).await, (2, true));

    // Starting again on the build it now runs installs nothing more.
    f.store
        .initialize_builtin(Participant::ID, changed, &seed, NOW + 2)
        .await
        .unwrap();
    assert_eq!(holds(&upgraded.principal_id).await, (2, true));
}

/// A server whose later built-in can't be installed changes none of them: the
/// earlier built-in's compatible upgrade is checked but not kept, so the
/// server that made the installation still starts on it.
#[tokio::test]
async fn a_builtin_this_server_cant_install_leaves_every_builtin_unchanged() {
    use trellis_rs::generated::ParticipantDescriptor;
    use trellis_runtime_apis::participants::{trellis_health_runtime, trellis_platform};
    let f = fixture().await;
    let (platform_seed, health_seed) = (
        URL_SAFE_NO_PAD.encode([62; 32]),
        URL_SAFE_NO_PAD.encode([63; 32]),
    );
    f.store
        .initialize_builtin_provider::<trellis_platform::Participant>(&platform_seed, NOW)
        .await
        .unwrap();
    f.store
        .initialize_builtin_provider::<trellis_health_runtime::Participant>(&health_seed, NOW)
        .await
        .unwrap();
    let edited = |evidence: serde_json::Value, from: &str, to: &str| {
        let shipped: PackageEvidence = serde_json::from_value(evidence).unwrap();
        let source = &shipped
            .packages
            .iter()
            .find(|package| package.name == shipped.root_package)
            .unwrap()
            .source;
        assert!(source.contains(from), "{from}");
        (
            package_evidence("trellis", &source.replacen(from, to, 1)),
            shipped,
        )
    };
    let platform = "service platform {\n  implements auth;\n";
    let (needs_more, platform_shipped) = edited(
        serde_json::to_value(trellis_platform::Participant::package_evidence()).unwrap(),
        platform,
        &format!("{platform}  use auth {{\n    required capability bindings.readJobs;\n  }}\n"),
    );
    // A different output is an incompatible change to the health API.
    let summary =
        "rpc Summary {\n    input HealthSummaryRequest;\n    output HealthSummaryResponse;";
    let (breaks_api, health_shipped) = edited(
        serde_json::to_value(trellis_health_runtime::Participant::package_evidence()).unwrap(),
        summary,
        "rpc Summary {\n    input HealthSummaryRequest;\n    output HealthInspectResponse;",
    );
    let state = || {
        let pool = f.store.pool().clone();
        async move {
            let mut rows = Vec::new();
            for query in [
                "SELECT participant_id || ':' || revision FROM trellis_platform.installed_participants ORDER BY 1",
                "SELECT principal_id || ':' || installed_revision FROM trellis_platform.instances ORDER BY 1",
                "SELECT api_id || ':' || definition_digest FROM trellis_platform.accepted_apis ORDER BY 1",
                "SELECT principal_id || ':' || capability_id FROM trellis_platform.direct_capabilities ORDER BY 1",
                "SELECT update_id || ':' || state FROM trellis_platform.service_updates ORDER BY 1",
            ] {
                let mut part: Vec<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(query))
                    .fetch_all(&pool)
                    .await
                    .unwrap();
                rows.append(&mut part);
            }
            rows
        }
    };
    let before = state().await;

    let refused = f
        .store
        .check_builtin_upgrades(
            vec![
                (
                    trellis_platform::Participant::ID.into(),
                    needs_more,
                    platform_seed.clone(),
                ),
                (
                    trellis_health_runtime::Participant::ID.into(),
                    breaks_api,
                    health_seed.clone(),
                ),
            ],
            NOW + 1,
        )
        .await;
    // The refusal names the API and both releases: this one, and the one that
    // installed the built-in, which the operator can start instead.
    let installed = health_shipped
        .packages
        .iter()
        .find(|package| package.name == health_shipped.root_package)
        .map(|package| package.version.to_string())
        .unwrap();
    assert!(
        matches!(&refused, Err(AuthError::Invalid(reason))
            if reason.contains(trellis_health_runtime::Participant::ID)
                && reason.contains("API trellis.health@v1 changed incompatibly")
                && reason.contains(&format!("Trellis {} can't upgrade", env!("CARGO_PKG_VERSION")))
                && reason.contains(&format!("installed by Trellis {installed}"))
                && reason.contains(&format!("Start it with Trellis {installed}"))),
        "{refused:?}"
    );
    assert_eq!(state().await, before);

    // The builds the installation was made with still start, as they were.
    f.store
        .initialize_builtin(
            trellis_platform::Participant::ID,
            platform_shipped,
            &platform_seed,
            NOW + 2,
        )
        .await
        .unwrap();
    f.store
        .initialize_builtin(
            trellis_health_runtime::Participant::ID,
            health_shipped,
            &health_seed,
            NOW + 2,
        )
        .await
        .unwrap();
    assert_eq!(state().await, before);
}
