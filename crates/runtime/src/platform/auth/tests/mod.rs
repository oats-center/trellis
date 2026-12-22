use std::{collections::BTreeMap, path::PathBuf, sync::Arc};

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use ed25519_dalek::SigningKey;
use serde::Serialize;
use sha2::{Digest as _, Sha256};
use trellis_idl::{
    canonical_package, compile_project,
    project::{GenerateConfig, PackageManifest, PackageMetadata},
    CanonicalMode, PackageEvidence, PackageSourceEvidence, SourceUnit,
};
use trellis_protocol::{
    verify_session_authority, ApiSurfaceKind, CatalogActionIdentity, PermissionAction,
    SessionAuthorityPurpose, SessionAuthorityVerificationInput, SessionAuthorityVerificationPolicy,
};

use super::postgres::digest;
use super::*;

mod administration;
mod catalog;
mod consent;
mod credentials;
mod enforcement;
mod groups;
mod initialization;
mod installation_export;
mod issuance;
mod issuer_metadata;
mod issuer_rotation;
mod native_identity;
mod native_oauth;
mod oauth_clients;
mod oauth_renewal;
mod oauth_transport;
mod oauth_upstream;
mod own_context;
mod packages;
mod policy;
mod policy_aggregates;
mod resources;
pub(crate) mod runtime_rotation;
mod sdk_rotation;
mod service_claims;
mod state;
mod telemetry;
mod two_pool_race;

pub(super) const NOW: i64 = 1_800_000_000;

fn account_key() -> &'static str {
    static ACCOUNT: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    ACCOUNT
        .get_or_init(|| nkeys::KeyPair::new_account().public_key())
        .as_str()
}
pub(super) const SOURCE: &str = r#"
model Document { id: string; }
api documents@v1 {
 title "Documents";
 description "Document management.";
 rpc Get { input Document; output Document; }
 rpc Put { input Document; output Document; }
 rpc Export { input Document; output Document; }
 capabilities {
  capability documents.read { title "Read"; description "Read documents."; grants "Sees contents."; allows { rpc Get; } }
  capability documents.write { title "Write"; description "Write documents."; grants "Changes contents."; allows { rpc Put; } }
 }
}
service Reader { use documents { required capability documents.read; capability documents.write; } }
"#;

pub(super) struct Fixture {
    pub(super) directory: tempfile::TempDir,
    pub(super) store: Arc<PostgresAuthorizationStore>,
    pub(super) admin: String,
    pub(super) principal: String,
    api: String,
    pub(super) read: String,
    pub(super) write: String,
    grant: String,
    pub(super) admission: AdmissionIdentity,
}

/// Admit the signed credential through the ordinary Auth Callout owner, then
/// decode its persisted verification material for component assertions.
pub(super) async fn admit_credential(
    store: &PostgresAuthorizationStore,
    credential: &[u8],
    nkey: &str,
    now: i64,
) -> Result<super::authorization_sessions::IssuedAuthority, AuthError> {
    let (attachment, _) = store
        .admit_connection(
            credential,
            nkey,
            nkey,
            ("broker", 1, &ulid::Ulid::generate().to_string()),
            now,
        )
        .await?;
    Ok(super::authorization_sessions::IssuedAuthority {
        authority: resolve_authority(store, &attachment.context_digest).await?,
        digest: attachment.context_digest,
    })
}

pub(super) async fn fixture_admission(f: &Fixture, nkey: &str, now: i64) -> Vec<u8> {
    let store = Arc::clone(&f.store);
    let admission = store
        .transaction("test_fixture_admission", |tx| {
            let store = Arc::clone(&store);
            Box::pin(async move {
                let eval = super::policy::evaluate(tx.conn(), &f.admission.credential, now).await?;
                store
                    .sign_oauth_admission_in(tx.conn(), &f.admission, nkey, &eval, now)
                    .await
            })
        })
        .await
        .unwrap();
    serde_json::to_vec(&admission).unwrap()
}

pub(super) async fn revoke_root(
    store: &PostgresAuthorizationStore,
    identity: &Mutation,
    scope: &EnforcementScope,
    now: i64,
) -> Result<String, AuthError> {
    store
        .transaction("test_revoke_root", |tx| {
            Box::pin(async move {
                store
                    .revoke_root_in_transaction(tx, identity, scope, now)
                    .await
            })
        })
        .await
}

/// Exercise provisioned-proof verification and signing at the PostgreSQL boundary;
/// these aggregate fixtures do not claim to materialize broker resources.
pub(super) async fn issue_provisioned_authority(
    store: &PostgresAuthorizationStore,
    credential: &[u8],
    nkey: &str,
    now: i64,
) -> Result<super::authorization_sessions::IssuedAuthority, AuthError> {
    let (_, public) = nkeys::from_public_key(nkey).map_err(|_| AuthError::Denied)?;
    let inbox = trellis_protocol::admission_inbox_prefix(&URL_SAFE_NO_PAD.encode(public))?;
    store
        .transaction("test_issue_provisioned_authority", |tx| {
            let inbox = inbox.clone();
            Box::pin(async move {
                let identity = store
                    .provisioned_admission_identity_in(tx.conn(), credential, nkey, &inbox, now)
                    .await?;
                store
                    .issue_authority_in_transaction(tx, &identity, None, now)
                    .await
            })
        })
        .await?
}

pub(super) async fn resolve_authority(
    store: &PostgresAuthorizationStore,
    digest: &str,
) -> Result<trellis_protocol::SignedSessionAuthority, AuthError> {
    Ok(trellis_protocol::parse_session_authority(
        &store
            .resolve_verification_material("authority", digest)
            .await?,
        trellis_protocol::MAX_SESSION_AUTHORITY_BYTES,
    )?)
}

pub(super) fn mutation(actor: &str, input: &impl Serialize) -> Mutation {
    Mutation {
        actor: actor.into(),
        request_id: trellis_protocol::model::IdKind::Request.generate(),
        request_digest: digest(input).unwrap(),
        session: None,
    }
}

/// Exercise the issuance owner inside the same committing boundary as admission.
pub(super) async fn issue_authority(
    store: &PostgresAuthorizationStore,
    admission: &AdmissionIdentity,
    renew_session: Option<&str>,
    now: i64,
) -> Result<super::authorization_sessions::IssuedAuthority, AuthError> {
    // Retirement must commit even when issuance returns a typed denial.
    store
        .transaction("test_issue_authority", |tx| {
            Box::pin(async move {
                store
                    .issue_authority_in_transaction(tx, admission, renew_session, now)
                    .await
            })
        })
        .await?
}

pub(super) async fn rotate_issuer(
    store: &PostgresAuthorizationStore,
    actor: &str,
    now: i64,
) -> Result<trellis_protocol::SignedIssuerRotation, AuthError> {
    let input = trellis_runtime_apis::types::AuthIssuerRotateRequest {
        expected_current_key_id: store.issuer().await?.key_id.into(),
        idempotency_key: trellis_protocol::model::Ulid::generate_for(
            trellis_protocol::model::IdKind::IdempotencyKey,
        )
        .into(),
        extra: Default::default(),
    };
    let rotation = store
        .rotate_issuer(&mutation(actor, &input), &input, now)
        .await?;
    // What follows a rotation in these tests starts once its key signs.
    store
        .activate_issuer(rotation.sequence.get(), rotation.activated_at)
        .await?;
    Ok(rotation)
}

/// Create an ordinary passwordless user through the production account aggregate.
pub(super) async fn create_user(
    store: &PostgresAuthorizationStore,
    actor: &str,
    now: i64,
) -> String {
    let input = trellis_runtime_apis::__types::trellis::AuthUserCreateRequest {
        user_id: None,
        given_name: None,
        family_name: None,
        email: None,
        identities: None,
        tenant_id: None,
        initial_role_ids: None,
        idempotency_key: trellis_protocol::model::Ulid::generate_for(
            trellis_protocol::model::IdKind::IdempotencyKey,
        )
        .into(),
        username: ulid::Ulid::generate()
            .to_string()
            .to_ascii_lowercase()
            .into(),
        display_name: "Test user".to_owned().into(),
        password: None,
        extra: Default::default(),
    };
    super::rpc_users::create_user(store, &mutation(actor, &input), &input, now)
        .await
        .unwrap()
        .user
        .principal_id
        .to_string()
}

pub(super) async fn oauth_family(
    store: &PostgresAuthorizationStore,
    grant: &str,
    now: i64,
    expires: i64,
) -> String {
    use oauth_as::{store::Storage, token::RefreshTokenRecord, ScopeSet};
    let (client, jkt): (String, String) = sqlx::query_as(
        "SELECT client_id, durable_dpop_jkt \
         FROM trellis_platform.oauth_grants \
         WHERE oauth_grant_id = $1",
    )
    .bind(grant)
    .fetch_one(store.pool())
    .await
    .unwrap();
    let storage = super::oauth::OAuthStorage::new(Arc::new(store.clone()), &[17; 32]).unwrap();
    let family = ulid::Ulid::generate().to_string();
    let mut record = RefreshTokenRecord::new(
        ulid::Ulid::generate().to_string(),
        oauth_as::client::ClientId::new(client),
        Some(grant.into()),
        ScopeSet::empty(),
        family.clone(),
    );
    record.jkt = Some(jkt.into());
    record.grant_established_at =
        std::time::UNIX_EPOCH + std::time::Duration::from_secs(now as u64);
    record.expires_at =
        Some(std::time::UNIX_EPOCH + std::time::Duration::from_secs(expires as u64));
    let token = record.refresh_token.clone();
    let outcome = storage.put_refresh_token(record).await.unwrap();
    assert_eq!(outcome, oauth_as::store::WriteOutcome::Applied);
    // Component authority fixtures need the established family, not a retained
    // refresh secret encrypted under a key belonging to another OAuth fixture.
    storage.take_refresh_token(&token).await.unwrap();
    family
}

fn evidence(source: &str) -> PackageEvidence {
    package_evidence("phase-two", source)
}

/// Compile native source into the evidence a participant presents.
pub(super) fn package_evidence(name: &str, source: &str) -> PackageEvidence {
    let graph = compile_project(
        &PackageManifest {
            package: PackageMetadata {
                name: name.into(),
                workspace: None,
                version: "1.0.0".parse().unwrap(),
            },
            sources: BTreeMap::from([("main".into(), "main.trellis".into())]),
            dependencies: BTreeMap::new(),
            generate: GenerateConfig::default(),
        },
        vec![SourceUnit {
            alias: "main".into(),
            path: PathBuf::from("main.trellis"),
            source: source.into(),
        }],
        BTreeMap::new(),
    )
    .unwrap();
    PackageEvidence {
        root_package: graph.root().to_string(),
        root_digest: graph.root_digest().into(),
        packages: vec![PackageSourceEvidence {
            name: graph.root().to_string(),
            version: graph.root_package().version().clone(),
            digest: graph.root_digest().into(),
            source: canonical_package(&graph, graph.root(), CanonicalMode::Presentation).unwrap(),
        }],
    }
}

pub(super) async fn open(
    _directory: &tempfile::TempDir,
    key: SigningKey,
) -> PostgresAuthorizationStore {
    open_with_replicas(_directory, key, 1).await
}

pub(super) async fn open_with_replicas(
    _directory: &tempfile::TempDir,
    key: SigningKey,
    jetstream_replicas: usize,
) -> PostgresAuthorizationStore {
    let pg = trellis_local_postgres::test_harness::TestPostgres::new().await;
    crate::storage::migrate_all(pg.pool()).await.unwrap();
    let pool = pg.pool().clone();
    open_on_pool(pool, key, jetstream_replicas).await
}

pub(super) async fn open_on_pool(
    pool: sqlx::PgPool,
    key: SigningKey,
    jetstream_replicas: usize,
) -> PostgresAuthorizationStore {
    PostgresAuthorizationStore::from_pool(
        pool,
        key,
        AuthSettings {
            avatar_external_fetch_enabled: true,
            administration: Default::default(),
            nats_sentinel: Some("sentinel-user-jwt".into()),
            instance_id: "IN01ARZ3NDEKTSV4RRFFQ69G5FAV".into(),
            account: account_key().into(),
            oauth_issuer: "https://auth.example".into(),
            console_origin: Some("https://trellis.example".into()),
            authority_lifetime_seconds: 60,
            clock_skew_seconds: 5,
            oauth_admission_lifetime_seconds: 300,
            // Component tests drive the activation effect themselves.
            issuer_activation_delay_seconds: 0,
            login_lifetime_seconds: 86400,
            enforcement_page_size: 2,
            jetstream_replicas,
        },
    )
    .await
    .unwrap()
}

pub(super) async fn accept(
    store: &PostgresAuthorizationStore,
    admin: &str,
    source: &str,
    force: bool,
    now: i64,
) -> trellis_protocol::SignedCatalogSnapshot {
    let proposed = evidence(source);
    let api = {
        let graph = trellis_idl::compile_evidence(proposed.clone()).unwrap();
        graph
            .root_package()
            .apis()
            .keys()
            .next()
            .unwrap()
            .to_string()
    };
    let review = store.review_api(admin, proposed, &api, now).await.unwrap();
    let acceptance = ApiAcceptance {
        review_id: review.review_id,
        reviewed_digest: review.definition_digest,
        force,
        acknowledge_breakage: force,
        confirm_consent_meanings: force,
        materially_changed: review.consent_changes,
        policy_edits: vec![],
    };
    store
        .accept_api(&mutation(admin, &acceptance), &acceptance, now)
        .await
        .unwrap()
}

pub(super) async fn policy(
    store: &PostgresAuthorizationStore,
    admin: &str,
    command: PolicyMutation,
    now: i64,
) -> u64 {
    apply_policy(store, &mutation(admin, &command), &command, now)
        .await
        .unwrap()
}

/// Grant `principal` administrative capabilities directly, as `admin`.
pub(super) async fn administer(
    store: &PostgresAuthorizationStore,
    admin: &str,
    principal: &str,
    administration: &[Administration],
    now: i64,
) {
    for administration in administration {
        policy(
            store,
            admin,
            PolicyMutation::CapabilityGrant {
                principal_id: principal.into(),
                capability_id: administration.capability_id().into(),
                expected_revision: 0,
                expires_at: None,
            },
            now,
        )
        .await;
    }
}

/// Commit a policy operation through the same aggregate mutator as RPC adapters.
pub(super) async fn apply_policy(
    store: &PostgresAuthorizationStore,
    identity: &Mutation,
    command: &PolicyMutation,
    now: i64,
) -> Result<u64, AuthError> {
    store
        .mutate("policy", identity, command, now, |tx| {
            Box::pin(async move {
                super::policy::apply_policy_in_transaction(tx, identity, command, now).await
            })
        })
        .await
}

async fn approve(
    store: &PostgresAuthorizationStore,
    principal: &str,
    read: &str,
    write: &str,
    now: i64,
) -> String {
    let tenant_id = store.tenant_id().to_owned();
    let login = store
        .transaction("test_approve_login", |tx| {
            let tenant_id = tenant_id.clone();
            Box::pin(async move {
                PostgresAuthorizationStore::record_verified_login_in(
                    tx,
                    &tenant_id,
                    &VerifiedLogin {
                        principal_id: principal.into(),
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
    let approval = grant_request(principal, &login, read, write, now);
    store
        .approve_grant(&mutation(principal, &approval), &approval, now)
        .await
        .unwrap()
}

pub(super) fn grant_request(
    principal: &str,
    login: &str,
    read: &str,
    write: &str,
    now: i64,
) -> GrantApproval {
    // RFC 7638 public P-256 thumbprint; private material never enters Auth.
    let jwk = serde_json::json!({
        "kty":"EC",
        "crv":"P-256",
        "x":"f83OJ3D2xF4tH8Ew7k6N4dQx7mD2GxLyD6uZJq9m7tQ",
        "y":"x_FEzRu9m36HLN1qrnUbcS1v6sV_4rxGO6ZGfStUdSU"
    });
    let jkt = URL_SAFE_NO_PAD.encode(Sha256::digest(
        super::postgres::json(&jwk).unwrap().as_bytes(),
    ));
    GrantApproval {
        presentation: None,
        principal_id: principal.into(),
        login_session_id: login.into(),
        client_id: "native-client".into(),
        binding_kind: "native".into(),
        binding_value: jkt.clone(),
        durable_dpop_jkt: jkt,
        public_jwk: jwk,
        selection: CapabilitySelection {
            required: vec![read.into()],
            optional: vec![write.into()],
        },
        approved: vec![read.into(), write.into()],
        reused_remembered: vec![],
        declined: vec![],
        administration_confirmed: false,
        remember: true,
        remember_until: None,
        expires_at: now + 3600,
        extends: None,
    }
}

pub(super) async fn fixture() -> Fixture {
    let directory = tempfile::tempdir().unwrap();
    let store = Arc::new(open(&directory, SigningKey::from_bytes(&[42; 32])).await);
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
    let client = ClientRegistration {
        client_id: "native-client".into(),
        kind: "native".into(),
        display_name: "Native client".into(),
        redirect_uris: vec!["http://127.0.0.1:9123/callback".into()],
        implied_capabilities: vec![],
        development: false,
        metadata: serde_json::json!({}),
        expected_revision: 0,
    };
    let client_mutation = mutation(&admin, &client);
    store
        .transaction("test_register_client", |tx| {
            let store = Arc::clone(&store);
            let client = &client;
            let client_mutation = &client_mutation;
            Box::pin(async move {
                store
                    .register_client_in_transaction(tx, client_mutation, client, NOW)
                    .await
            })
        })
        .await
        .unwrap();
    let catalog = accept(&store, &admin, SOURCE, false, NOW).await;
    let api = catalog.api_id;
    let read = catalog
        .capabilities
        .iter()
        .find(|cap| cap.capability_id.ends_with(":documents.read"))
        .unwrap()
        .capability_id
        .clone();
    let write = catalog
        .capabilities
        .iter()
        .find(|cap| cap.capability_id.ends_with(":documents.write"))
        .unwrap()
        .capability_id
        .clone();
    let principal = create_user(&store, &admin, NOW).await;
    for capability in [&read, &write] {
        policy(
            &store,
            &admin,
            PolicyMutation::CapabilityGrant {
                principal_id: principal.clone(),
                capability_id: capability.clone(),
                expected_revision: 0,
                expires_at: None,
            },
            NOW,
        )
        .await;
    }
    let grant = approve(&store, &principal, &read, &write, NOW).await;
    let session_public_key =
        URL_SAFE_NO_PAD.encode(SigningKey::from_bytes(&[9; 32]).verifying_key().as_bytes());
    let inbox_prefix = trellis_protocol::admission_inbox_prefix(&session_public_key).unwrap();
    let admission = AdmissionIdentity {
        refresh_family_id: Some(oauth_family(&store, &grant, NOW, NOW + 86400).await),
        credential: Credential::OAuthGrant(grant.clone()),
        runtime_id: URL_SAFE_NO_PAD.encode([7; 16]),
        session_public_key,
        inbox_prefix,
    };
    Fixture {
        directory,
        store,
        admin,
        principal,
        api,
        read,
        write,
        grant,
        admission,
    }
}

/// An Auth store with two service deployments, the first removed through
/// `Deployments.Remove`, as `(directory, store, removed, kept)`, for the
/// subsystems that act on a removal.
pub(crate) async fn removed_and_kept_deployments() -> (
    tempfile::TempDir,
    Arc<PostgresAuthorizationStore>,
    String,
    String,
) {
    use trellis_runtime_apis::types::{AuthDeploymentCreateRequest, AuthDeploymentMutationRequest};
    let f = fixture().await;
    let package = package_evidence("hooks", "service Hooks { }");
    let participant = {
        let graph = trellis_idl::compile_evidence(package.clone()).unwrap();
        graph
            .root_package()
            .participants()
            .keys()
            .next()
            .unwrap()
            .to_string()
    };
    let mut created = Vec::new();
    for title in ["Removed", "Kept"] {
        let create: AuthDeploymentCreateRequest = serde_json::from_value(serde_json::json!({
            "packageEvidence": package,
            "participantId": participant,
            "kind": "service",
            "title": title,
            "idempotencyKey": trellis_protocol::model::IdKind::IdempotencyKey.generate()
        }))
        .unwrap();
        let dep = super::rpc_deployments::create_deployment(
            &f.store,
            &mutation(&f.admin, &create),
            &create,
            NOW,
        )
        .await
        .unwrap()
        .deployment;
        created.push(dep);
    }
    let [removed, kept]: [_; 2] = created.try_into().unwrap();
    let remove: AuthDeploymentMutationRequest = serde_json::from_value(serde_json::json!({
        "deploymentId": removed.deployment_id,
        "expectedRevision": removed.revision,
        "idempotencyKey": trellis_protocol::model::IdKind::IdempotencyKey.generate()
    }))
    .unwrap();
    super::rpc_deployments::change_deployment(
        &f.store,
        &mutation(&f.admin, &remove),
        &remove,
        "revoked",
        NOW + 1,
    )
    .await
    .unwrap();
    (
        f.directory,
        f.store,
        removed.deployment_id.to_string(),
        kept.deployment_id.to_string(),
    )
}

async fn drain(store: &PostgresAuthorizationStore, now: i64) {
    while store.enforce_next_page(now).await.unwrap().is_some() {}
}

/// The signed-metadata status of one logical session.
pub(super) async fn session_status(
    store: &PostgresAuthorizationStore,
    session: &str,
) -> trellis_protocol::AuthorizationSessionStatus {
    let mut conn = store.pool().acquire().await.unwrap();
    PostgresAuthorizationStore::authorization_session_status_in(&mut conn, session)
        .await
        .unwrap()
}
