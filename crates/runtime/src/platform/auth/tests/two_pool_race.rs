//! Two-pool concurrency race tests exercising real PostgreSQL 18+ isolation
//! (`FOR UPDATE SKIP LOCKED` and `SERIALIZABLE` transactions) across two
//! independent `PgPool`s simulating active-active replicas.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

use ed25519_dalek::SigningKey;
use oauth_as::client::ClientId;
use oauth_as::store::{RevocationWindow, Storage as _, WriteOutcome};
use oauth_as::token::{IssuedToken, RefreshTokenRecord, RefreshTokenState};
use oauth_as::ScopeSet;
use trellis_local_postgres::test_harness::{TestPostgres, TwoPoolRace};
use trellis_protocol::model::{IdKind, Ulid};
use trellis_runtime_apis::__types::trellis::{
    AuthDecision, AuthPackageEvidence, AuthServiceClaimCreateRequest,
    AuthServiceUpdateDecideRequest, AuthServiceUpdateState,
};
use trellis_runtime_apis::types::AuthIssuerRotateRequest;

use super::*;
use crate::platform::auth::oauth::OAuthStorage;

struct TwoPoolAuthFixture {
    _pg: TestPostgres,
    race: TwoPoolRace,
    store_a: Arc<PostgresAuthorizationStore>,
    store_b: Arc<PostgresAuthorizationStore>,
    admin: String,
    grant: String,
}

async fn two_pool_auth_fixture() -> TwoPoolAuthFixture {
    let pg = TestPostgres::new().await;
    crate::storage::migrate_all(pg.pool()).await.unwrap();
    let race = pg.two_pool_race().await;
    let key = SigningKey::from_bytes(&[42; 32]);
    let store_a = Arc::new(open_on_pool(race.pool_a.clone(), key.clone(), 1).await);
    let store_b = Arc::new(open_on_pool(race.pool_b.clone(), key, 1).await);

    store_a.initialize_issuer(NOW).await.unwrap();
    let admin = store_a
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
    store_a
        .transaction("test_two_pool_register_client", |tx| {
            let store = Arc::clone(&store_a);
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

    let catalog = accept(&store_a, &admin, SOURCE, false, NOW).await;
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
    let principal = create_user(&store_a, &admin, NOW).await;
    for capability in [&read, &write] {
        policy(
            &store_a,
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
    let grant = approve(&store_a, &principal, &read, &write, NOW).await;

    TwoPoolAuthFixture {
        _pg: pg,
        race,
        store_a,
        store_b,
        admin,
        grant,
    }
}

#[tokio::test]
async fn two_pool_race_webhooks_skip_locked() {
    let pg = TestPostgres::new().await;
    crate::storage::migrate_webhooks(pg.pool()).await.unwrap();
    let race = pg.two_pool_race().await;

    let base_now = 1_767_225_600_000_i64;
    let expected_ids: BTreeSet<String> = (0..20)
        .map(|i| format!("WA01JC00000000000000000000{i:02}"))
        .collect();
    for (i, id) in expected_ids.iter().enumerate() {
        sqlx::query(
            "INSERT INTO trellis_webhooks.webhook_attempts ( \
                tenant_id, attempt_id, deployment_id, endpoint, received_at, \
                client_address, method, body_size, body_sha256, outcome, \
                reached_verification, updated_at \
             ) VALUES ( \
                'default', $1, 'dep.default', 'signed', $2, \
                '127.0.0.1', 'POST', 4, 'abc', 'pending', FALSE, $2 \
             )",
        )
        .bind(id)
        .bind(base_now + i as i64)
        .execute(&race.pool_a)
        .await
        .expect("seed pending webhook attempt");
    }

    async fn claim_batch(
        pool: &sqlx::PgPool,
        now_ms: i64,
        lease_ms: i64,
        limit: i64,
    ) -> Vec<String> {
        let claimed_until = now_ms.saturating_add(lease_ms);
        sqlx::query_scalar(
            "WITH claimed AS ( \
                SELECT attempt_id \
                FROM trellis_webhooks.webhook_attempts \
                WHERE tenant_id = 'default' \
                  AND outcome = 'pending' \
                  AND (claimed_until IS NULL OR claimed_until <= $1) \
                ORDER BY received_at ASC, attempt_id ASC \
                LIMIT $3 \
                FOR UPDATE SKIP LOCKED \
             ) \
             UPDATE trellis_webhooks.webhook_attempts AS a \
             SET claimed_until = $2, \
                 updated_at = $1 \
             FROM claimed \
             WHERE a.tenant_id = 'default' \
               AND a.attempt_id = claimed.attempt_id \
             RETURNING a.attempt_id",
        )
        .bind(now_ms)
        .bind(claimed_until)
        .bind(limit)
        .fetch_all(pool)
        .await
        .expect("claim_pending batch")
    }

    let pool_a = race.pool_a.clone();
    let pool_b = race.pool_b.clone();
    let barrier_a = Arc::clone(&race.barrier);
    let barrier_b = Arc::clone(&race.barrier);

    let task_a = tokio::spawn(async move {
        barrier_a.wait().await;
        let mut claimed = Vec::new();
        loop {
            let batch = claim_batch(&pool_a, base_now + 100, 60_000, 2).await;
            if batch.is_empty() {
                break;
            }
            claimed.extend(batch);
        }
        claimed
    });
    let task_b = tokio::spawn(async move {
        barrier_b.wait().await;
        let mut claimed = Vec::new();
        loop {
            let batch = claim_batch(&pool_b, base_now + 100, 60_000, 2).await;
            if batch.is_empty() {
                break;
            }
            claimed.extend(batch);
        }
        claimed
    });

    let claimed_a = task_a.await.expect("pool A task completed");
    let claimed_b = task_b.await.expect("pool B task completed");
    let set_a: BTreeSet<String> = claimed_a.iter().cloned().collect();
    let set_b: BTreeSet<String> = claimed_b.iter().cloned().collect();

    assert_eq!(set_a.len(), claimed_a.len(), "pool A claimed a duplicate");
    assert_eq!(set_b.len(), claimed_b.len(), "pool B claimed a duplicate");
    assert!(
        set_a.is_disjoint(&set_b),
        "pools must not claim the same pending webhook attempt"
    );
    let union: BTreeSet<String> = set_a.union(&set_b).cloned().collect();
    assert_eq!(union, expected_ids);
}

#[tokio::test]
async fn two_pool_race_refresh_token_replay() {
    let f = two_pool_auth_fixture().await;
    let (client_id, jkt): (String, String) = sqlx::query_as(
        "SELECT client_id, durable_dpop_jkt \
         FROM trellis_platform.oauth_grants \
         WHERE oauth_grant_id = $1",
    )
    .bind(&f.grant)
    .fetch_one(f.store_a.pool())
    .await
    .unwrap();

    let storage_a = Arc::new(OAuthStorage::new(Arc::clone(&f.store_a), &[17; 32]).unwrap());
    let storage_b = Arc::new(OAuthStorage::new(Arc::clone(&f.store_b), &[17; 32]).unwrap());

    let family = ulid::Ulid::generate().to_string();
    let established = UNIX_EPOCH + Duration::from_secs(NOW as u64);
    let expires = UNIX_EPOCH + Duration::from_secs((NOW + 3600) as u64);

    let mut expected = RefreshTokenRecord::new(
        ulid::Ulid::generate().to_string(),
        ClientId::new(client_id.clone()),
        Some(f.grant.clone()),
        ScopeSet::empty(),
        family.clone(),
    );
    expected.jkt = Some(jkt.clone().into());
    expected.grant_established_at = established;
    expected.expires_at = Some(expires);

    let put_outcome = storage_a.put_refresh_token(expected.clone()).await.unwrap();
    assert_eq!(put_outcome, WriteOutcome::Applied);

    let mut spent = expected.clone();
    spent.state = RefreshTokenState::Spent;

    let build_rotation = |access_id: String, next_id: String| {
        let mut access = IssuedToken::new(
            access_id,
            ClientId::new(client_id.clone()),
            Some(f.grant.clone()),
            ScopeSet::empty(),
            established,
            expires,
        );
        access.family_id = Some(family.clone());
        access.grant_established_at = established;
        access.jkt = Some(jkt.clone().into());

        let mut next = RefreshTokenRecord::new(
            next_id,
            ClientId::new(client_id.clone()),
            Some(f.grant.clone()),
            ScopeSet::empty(),
            family.clone(),
        );
        next.jkt = Some(jkt.clone().into());
        next.grant_established_at = established;
        next.expires_at = Some(expires);
        (access, next)
    };

    let (access_a, next_a) = build_rotation(
        ulid::Ulid::generate().to_string(),
        ulid::Ulid::generate().to_string(),
    );
    let (access_b, next_b) = build_rotation(
        ulid::Ulid::generate().to_string(),
        ulid::Ulid::generate().to_string(),
    );

    let sa = Arc::clone(&storage_a);
    let sb = Arc::clone(&storage_b);
    let barrier_a = Arc::clone(&f.race.barrier);
    let barrier_b = Arc::clone(&f.race.barrier);
    let exp_a = expected.clone();
    let exp_b = expected.clone();
    let spent_a = spent.clone();
    let spent_b = spent.clone();
    let next_a_clone = next_a.clone();
    let next_b_clone = next_b.clone();

    let (res_a, res_b) = tokio::join!(
        tokio::spawn(async move {
            barrier_a.wait().await;
            sa.rotate_refresh_token(&exp_a, &spent_a, &access_a, Some(&next_a_clone))
                .await
        }),
        tokio::spawn(async move {
            barrier_b.wait().await;
            sb.rotate_refresh_token(&exp_b, &spent_b, &access_b, Some(&next_b_clone))
                .await
        }),
    );

    let out_a = res_a.expect("task A finished");
    let out_b = res_b.expect("task B finished");
    let won_a = matches!(out_a, Ok(true));
    let won_b = matches!(out_b, Ok(true));
    assert_ne!(
        won_a, won_b,
        "exactly one replica must win the refresh token rotation (out_a={out_a:?}, out_b={out_b:?})"
    );
    let loser = if won_a { &out_b } else { &out_a };
    assert!(
        matches!(loser, Ok(false) | Err(_)),
        "losing refresh token rotation must conflict or return false, got {loser:?}"
    );

    let winning_next = if won_a { &next_a } else { &next_b };
    let stored_original = storage_a
        .get_refresh_token(&expected.refresh_token)
        .await
        .unwrap()
        .expect("spent token retained for replay detection");
    assert_eq!(stored_original.state, RefreshTokenState::Spent);
    assert!(storage_b
        .get_refresh_token(&winning_next.refresh_token)
        .await
        .unwrap()
        .is_some());

    // Subsequent replay of the spent token must fail rotation and revoke the family.
    let (replay_access, replay_next) = build_rotation(
        ulid::Ulid::generate().to_string(),
        ulid::Ulid::generate().to_string(),
    );
    let replayed = storage_b
        .rotate_refresh_token(&expected, &spent, &replay_access, Some(&replay_next))
        .await
        .unwrap();
    assert!(!replayed, "replaying a spent refresh token must not apply");

    let revoked_count = storage_b
        .revoke_token_family(
            &family,
            RevocationWindow {
                recorded_at: UNIX_EPOCH + Duration::from_secs((NOW + 1) as u64),
                until: expires,
            },
        )
        .await
        .unwrap();
    assert!(
        revoked_count > 0,
        "revoking family must remove issued tokens"
    );
    assert!(
        storage_a
            .get_refresh_token(&winning_next.refresh_token)
            .await
            .unwrap()
            .is_none(),
        "winning successor refresh token must be gone after family revocation"
    );

    let (post_revoke_access, post_revoke_next) = build_rotation(
        ulid::Ulid::generate().to_string(),
        ulid::Ulid::generate().to_string(),
    );
    let mut winning_spent = winning_next.clone();
    winning_spent.state = RefreshTokenState::Spent;
    let rotated_after_revoke = storage_a
        .rotate_refresh_token(
            winning_next,
            &winning_spent,
            &post_revoke_access,
            Some(&post_revoke_next),
        )
        .await
        .unwrap();
    assert!(
        !rotated_after_revoke,
        "rotating any token in a revoked family must fail"
    );
}

#[tokio::test]
async fn two_pool_race_issuers_rotate() {
    let f = two_pool_auth_fixture().await;
    let current_key_id = f.store_a.issuer().await.unwrap().key_id;

    let input_a = AuthIssuerRotateRequest {
        expected_current_key_id: current_key_id.clone().into(),
        idempotency_key: Ulid::generate_for(IdKind::IdempotencyKey).into(),
        extra: Default::default(),
    };
    let input_b = AuthIssuerRotateRequest {
        expected_current_key_id: current_key_id.into(),
        idempotency_key: Ulid::generate_for(IdKind::IdempotencyKey).into(),
        extra: Default::default(),
    };
    let mut_a = mutation(&f.admin, &input_a);
    let mut_b = mutation(&f.admin, &input_b);

    let store_a = Arc::clone(&f.store_a);
    let store_b = Arc::clone(&f.store_b);
    let barrier_a = Arc::clone(&f.race.barrier);
    let barrier_b = Arc::clone(&f.race.barrier);

    let (res_a, res_b) = tokio::join!(
        tokio::spawn(async move {
            barrier_a.wait().await;
            store_a.rotate_issuer(&mut_a, &input_a, NOW + 1).await
        }),
        tokio::spawn(async move {
            barrier_b.wait().await;
            store_b.rotate_issuer(&mut_b, &input_b, NOW + 1).await
        }),
    );

    let out_a = res_a.expect("task A finished");
    let out_b = res_b.expect("task B finished");

    let (winner, loser) = match (out_a, out_b) {
        (Ok(rot), Err(err)) | (Err(err), Ok(rot)) => (rot, err),
        (Ok(a), Ok(b)) => panic!(
            "both pools rotated issuer: seq {} and {}",
            a.sequence.get(),
            b.sequence.get()
        ),
        (Err(a), Err(b)) => panic!("both pools failed issuer rotation: {a:?} and {b:?}"),
    };

    assert_eq!(winner.sequence.get(), 1);
    assert!(
        matches!(loser, AuthError::Conflict(_) | AuthError::Invalid(_)),
        "expected Conflict or Invalid for losing issuer rotation, got {loser:?}"
    );
}

#[tokio::test]
async fn two_pool_race_service_updates_decide() {
    let f = two_pool_auth_fixture().await;

    let service_key = SigningKey::from_bytes(&[29; 32]);
    let claim_input: AuthServiceClaimCreateRequest = serde_json::from_value(serde_json::json!({
        "title": "race-service",
        "instanceTitle": "race-service",
        "identityPublicKey": URL_SAFE_NO_PAD.encode(service_key.verifying_key().as_bytes()),
        "idempotencyKey": IdKind::IdempotencyKey.generate(),
    }))
    .unwrap();
    let claim = super::super::service_updates::create_claim(
        &f.store_a,
        &mutation(&f.admin, &claim_input),
        &claim_input,
        NOW,
    )
    .await
    .unwrap()
    .claim;

    let claim_principal: String = sqlx::query_scalar(
        "SELECT principal_id FROM trellis_platform.service_claims WHERE claim_id = $1",
    )
    .bind(claim.claim_id.to_string())
    .fetch_one(f.store_a.pool())
    .await
    .unwrap();

    let pkg = package_evidence("race-svc", "service RaceSvc { }");
    let participant = {
        let graph = trellis_idl::compile_evidence(pkg.clone()).unwrap();
        graph
            .root_package()
            .participants()
            .keys()
            .next()
            .unwrap()
            .to_string()
    };
    let auth_evidence: AuthPackageEvidence =
        serde_json::from_value(serde_json::to_value(&pkg).unwrap()).unwrap();
    let (submitted, _) = super::super::service_updates::submit(
        &f.store_a,
        &claim_principal,
        None,
        &participant,
        &auth_evidence,
        NOW + 1,
    )
    .await
    .unwrap();
    assert_eq!(submitted.state, AuthServiceUpdateState::Pending);

    let approve_input: AuthServiceUpdateDecideRequest = serde_json::from_value(serde_json::json!({
        "updateId": submitted.update_id,
        "decision": AuthDecision::Approved,
        "expectedRevision": submitted.revision,
        "idempotencyKey": IdKind::IdempotencyKey.generate(),
    }))
    .unwrap();
    let reject_input: AuthServiceUpdateDecideRequest = serde_json::from_value(serde_json::json!({
        "updateId": submitted.update_id,
        "decision": AuthDecision::Declined,
        "expectedRevision": submitted.revision,
        "idempotencyKey": IdKind::IdempotencyKey.generate(),
    }))
    .unwrap();
    let approve_mut = mutation(&f.admin, &approve_input);
    let reject_mut = mutation(&f.admin, &reject_input);

    let store_a = Arc::clone(&f.store_a);
    let store_b = Arc::clone(&f.store_b);
    let storage_a = Arc::new(OAuthStorage::new(Arc::clone(&f.store_a), &[17; 32]).unwrap());
    let storage_b = Arc::new(OAuthStorage::new(Arc::clone(&f.store_b), &[17; 32]).unwrap());
    let barrier_a = Arc::clone(&f.race.barrier);
    let barrier_b = Arc::clone(&f.race.barrier);

    let (res_a, res_b) = tokio::join!(
        tokio::spawn(async move {
            barrier_a.wait().await;
            super::super::service_updates::decide(
                &store_a,
                &storage_a,
                &approve_mut,
                &approve_input,
                NOW + 2,
            )
            .await
        }),
        tokio::spawn(async move {
            barrier_b.wait().await;
            super::super::service_updates::decide(
                &store_b,
                &storage_b,
                &reject_mut,
                &reject_input,
                NOW + 2,
            )
            .await
        }),
    );

    let out_a = res_a.expect("approve task finished");
    let out_b = res_b.expect("reject task finished");

    let loser = match (out_a, out_b) {
        (Ok(_), Err(err)) | (Err(err), Ok(_)) => err,
        (Ok(a), Ok(b)) => panic!(
            "both pools decided service update: {:?} and {:?}",
            a.0.update.state, b.0.update.state
        ),
        (Err(a), Err(b)) => panic!("both pools failed deciding service update: {a:?} and {b:?}"),
    };

    assert!(
        matches!(loser, AuthError::Conflict(_) | AuthError::Invalid(_)),
        "expected Conflict or Invalid for losing decide_update, got {loser:?}"
    );
}
