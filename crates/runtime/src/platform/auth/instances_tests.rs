//! Enrollment, its limits, offline retirement, and retention cleanup, against
//! the real Auth store.

use super::*;
use crate::platform::auth::tests::{fixture, mutation, Fixture, NOW};
use ed25519_dalek::SigningKey;
use trellis_protocol::{sign_session_proof, ServiceIdentitySessionProofInput, SessionProofInput};

const ORIGIN: &str = "https://auth.example";

struct Deployment {
    id: String,
    participant: String,
    digest: String,
    provisioned_instance: String,
}

async fn service(f: &Fixture) -> Deployment {
    let value: String = sqlx::query_scalar(
        "SELECT definition_json FROM trellis_platform.accepted_apis \
         WHERE api_id = (SELECT api_id FROM trellis_platform.capability_identities \
                         WHERE capability_id = $1 LIMIT 1) \
         LIMIT 1",
    )
    .bind(&f.read)
    .fetch_one(f.store.pool())
    .await
    .unwrap();
    let evidence: trellis_idl::PackageEvidence = serde_json::from_str(&value).unwrap();
    let graph = trellis_idl::compile_evidence(evidence.clone()).unwrap();
    let participant = graph
        .root_package()
        .participants()
        .keys()
        .next()
        .unwrap()
        .to_string();
    let input = crate::platform::auth::DeploymentProvisioning {
        evidence,
        participant_id: participant.clone(),
        expected_api_generations: Default::default(),
        identity_public_key: public(&SigningKey::from_bytes(&[200; 32])),
        resource_commitments: json!({}),
        expires_at: None,
    };
    let provisioned = f
        .store
        .provision_deployment(&mutation(&f.admin, &input), &input, NOW)
        .await
        .unwrap();
    let mut conn = f.store.pool().acquire().await.unwrap();
    let digest = super::super::rpc_deployments::read_instance(&mut conn, &provisioned.instance_id)
        .await
        .unwrap()
        .participant_digest
        .unwrap()
        .to_string();
    Deployment {
        id: provisioned.deployment_id,
        participant,
        digest,
        provisioned_instance: provisioned.instance_id,
    }
}

fn public(key: &SigningKey) -> String {
    URL_SAFE_NO_PAD.encode(key.verifying_key().as_bytes())
}

fn key_id(key: &SigningKey) -> String {
    URL_SAFE_NO_PAD.encode(Sha256::digest(key.verifying_key().as_bytes()))
}

async fn issue(
    f: &Fixture,
    deployment: &Deployment,
    max: u32,
    rate: u32,
    expires: Option<i64>,
) -> (String, String) {
    let input = AuthEnrollmentSecretIssueRequest {
        deployment_id: deployment.id.parse().unwrap(),
        title: String::from("orders, test cluster").into(),
        expires_at: expires.map(|at| timestamp(at).unwrap()),
        max_instances: Some(AuthEnrollmentLimit(max)),
        enrollments_per_hour: Some(AuthEnrollmentLimit(rate)),
        current_build_only: None,
        idempotency_key: trellis_protocol::model::Ulid::generate_for(
            trellis_protocol::model::IdKind::IdempotencyKey,
        )
        .into(),
        extra: Default::default(),
    };
    let issued = issue_secret(&f.store, &mutation(&f.admin, &input), &input, NOW)
        .await
        .unwrap();
    (issued.secret.secret_id.to_string(), issued.text.unwrap())
}

fn signed(mut request: Value, key: &SigningKey, status: bool) -> Value {
    let input = ServiceIdentitySessionProofInput {
        origin: ORIGIN.into(),
        unsigned_request: request.clone(),
    };
    let input = if status {
        SessionProofInput::service_identity_status(input)
    } else {
        SessionProofInput::service_enrollment(input)
    }
    .unwrap();
    request["proof"] = serde_json::to_value(sign_session_proof(&input, key).unwrap()).unwrap();
    request
}

fn enrollment(
    secret: &str,
    key: &SigningKey,
    deployment: &Deployment,
    participant: &str,
    now: i64,
) -> Value {
    signed(
        json!({
            "requestId": trellis_protocol::model::IdKind::Request.generate(),
            "iat": now * 1000,
            "enrollmentSecret": secret,
            "identityKeyId": key_id(key),
            "identityPublicKey": public(key),
            "participantId": participant,
            "participantDigest": deployment.digest,
            "title": "pod",
        }),
        key,
        false,
    )
}

async fn enroll_as(
    f: &Fixture,
    secret: &str,
    key: &SigningKey,
    deployment: &Deployment,
    now: i64,
) -> Result<String, String> {
    match enroll(
        &f.store,
        enrollment(secret, key, deployment, &deployment.participant, now),
        now,
    )
    .await
    .unwrap()
    {
        Ok(response) => Ok(response.instance_id.to_string()),
        Err(Refusal::Refused(reason)) => Err(reason.into()),
        Err(other) => Err(format!("{other:?}")),
    }
}

async fn status(f: &Fixture, key: &SigningKey, now: i64) -> AuthServiceIdentityState {
    let request = signed(
        json!({
            "requestId": trellis_protocol::model::IdKind::Request.generate(),
            "iat": now * 1000,
            "identityKeyId": key_id(key),
            "identityPublicKey": public(key),
        }),
        key,
        true,
    );
    identity_status(&f.store, request, now)
        .await
        .unwrap()
        .unwrap()
}

async fn instance_state(f: &Fixture, instance: &str) -> (String, Option<String>) {
    sqlx::query_as(
        "SELECT state, retired_reason FROM trellis_platform.instances WHERE instance_id = $1",
    )
    .bind(instance)
    .fetch_one(f.store.pool())
    .await
    .unwrap()
}

fn key(seed: u8) -> SigningKey {
    SigningKey::from_bytes(&[seed; 32])
}

#[tokio::test]
async fn a_lost_response_retry_recovers_its_instance_at_the_cap_and_the_rate_limit() {
    let f = fixture().await;
    let deployment = service(&f).await;
    let (_, secret) = issue(&f, &deployment, 1, 1, None).await;
    let first = enroll_as(&f, &secret, &key(1), &deployment, NOW)
        .await
        .unwrap();
    // The only slot and the hour's only enrollment are both used, yet the same
    // key gets the same instance back.
    assert_eq!(
        enroll_as(&f, &secret, &key(1), &deployment, NOW + 5).await,
        Ok(first.clone())
    );
    assert_eq!(
        enroll_as(&f, &secret, &key(2), &deployment, NOW + 5).await,
        Err("rate_limited".into())
    );
    assert_eq!(
        status(&f, &key(1), NOW + 5).await,
        AuthServiceIdentityState::Active
    );
}

#[tokio::test]
async fn a_pod_enrolled_within_the_grace_period_is_not_replaced_until_it_could_have_connected() {
    let f = fixture().await;
    let deployment = service(&f).await;
    let (_, secret) = issue(&f, &deployment, 1, 100, None).await;
    let first = enroll_as(&f, &secret, &key(1), &deployment, NOW)
        .await
        .unwrap();
    // A second pod of the same rollout, before the first has connected.
    assert_eq!(
        enroll_as(&f, &secret, &key(2), &deployment, NOW + 60).await,
        Err("instance_limit".into())
    );
    assert_eq!(instance_state(&f, &first).await.0, "active");
    // Past the grace period the never-connected one is the longest offline.
    let second = enroll_as(&f, &secret, &key(2), &deployment, NOW + 601)
        .await
        .unwrap();
    assert_eq!(
        instance_state(&f, &first).await,
        ("retired".into(), Some("replaced".into()))
    );
    assert_eq!(instance_state(&f, &second).await.0, "active");
    assert_eq!(
        status(&f, &key(1), NOW + 602).await,
        AuthServiceIdentityState::Retired
    );
    // A retired key cannot be enrolled again.
    assert!(enroll_as(&f, &secret, &key(1), &deployment, NOW + 603)
        .await
        .unwrap_err()
        .contains("KeyInUse"));
}

#[tokio::test]
async fn a_cap_lowered_below_the_roster_admits_no_new_key_until_the_roster_drains_to_it() {
    let f = fixture().await;
    let deployment = service(&f).await;
    let (secret_id, secret) = issue(&f, &deployment, 4, 100, None).await;
    let mut instances = Vec::new();
    for seed in 1..=4 {
        instances.push(
            enroll_as(&f, &secret, &key(seed), &deployment, NOW)
                .await
                .unwrap(),
        );
    }
    let mut conn = f.store.pool().acquire().await.unwrap();
    let current = read_secret(&mut conn, &secret_id, NOW).await.unwrap();
    drop(conn);
    let input = AuthEnrollmentSecretUpdateRequest {
        secret_id: current.secret_id,
        title: current.title,
        expires_at: current.expires_at,
        max_instances: AuthEnrollmentLimit(2),
        enrollments_per_hour: current.enrollments_per_hour,
        current_build_only: current.current_build_only,
        expected_revision: current.revision,
        idempotency_key: trellis_protocol::model::Ulid::generate_for(
            trellis_protocol::model::IdKind::IdempotencyKey,
        )
        .into(),
        extra: Default::default(),
    };
    update_secret(&f.store, &mutation(&f.admin, &input), &input, NOW + 700)
        .await
        .unwrap();
    // All four are offline past the grace period, so each could be replaced,
    // yet with four enrolled and a cap of two a new key neither replaces one
    // nor is added.
    assert_eq!(
        enroll_as(&f, &secret, &key(5), &deployment, NOW + 700).await,
        Err("instance_limit".into())
    );
    for instance in &instances {
        assert_eq!(instance_state(&f, instance).await.0, "active");
    }
    // Once the roster is down to the cap, one-for-one replacement resumes.
    f.store
        .transaction("test_retire_two_instances", |tx| {
            let to_retire = &instances[..2];
            Box::pin(async move {
                for instance in to_retire {
                    retire_in(tx, instance, "stopped", NOW + 701).await?;
                }
                Ok(())
            })
        })
        .await
        .unwrap();
    enroll_as(&f, &secret, &key(5), &deployment, NOW + 702)
        .await
        .unwrap();
    // The two left enrolled at the same moment and never connected, so either
    // may be the one replaced, but only one is.
    let mut left = [
        instance_state(&f, &instances[2]).await,
        instance_state(&f, &instances[3]).await,
    ];
    left.sort();
    assert_eq!(
        left,
        [
            ("active".into(), None),
            ("retired".into(), Some("replaced".into()))
        ]
    );
}

#[tokio::test]
async fn concurrent_enrollments_at_the_cap_cannot_both_take_the_last_slot() {
    let f = fixture().await;
    let deployment = Arc::new(service(&f).await);
    let (_, secret) = issue(&f, &deployment, 2, 100, None).await;
    let store = Arc::clone(&f.store);
    let mut tasks = Vec::new();
    for seed in 0..6u8 {
        let (store, deployment, secret) =
            (Arc::clone(&store), Arc::clone(&deployment), secret.clone());
        tasks.push(tokio::spawn(async move {
            let body = enrollment(
                &secret,
                &key(10 + seed),
                &deployment,
                &deployment.participant,
                NOW,
            );
            enroll(&store, body, NOW).await.unwrap().is_ok()
        }));
    }
    let mut outcomes = Vec::new();
    for task in tasks {
        outcomes.push(task.await.unwrap());
    }
    assert_eq!(outcomes.iter().filter(|enrolled| **enrolled).count(), 2);
    let live: i64 = sqlx::query_scalar(
        "SELECT count(*)::bigint FROM trellis_platform.instances \
         WHERE enrollment_secret_id IS NOT NULL AND state = 'active'",
    )
    .fetch_one(f.store.pool())
    .await
    .unwrap();
    assert_eq!(live, 2);
}

#[tokio::test]
async fn revoked_expired_unknown_and_other_services_secrets_are_refused() {
    let f = fixture().await;
    let deployment = service(&f).await;
    let (expiring_id, expiring) = issue(&f, &deployment, 5, 100, Some(NOW + 10)).await;
    assert_eq!(
        enroll_as(&f, &expiring, &key(1), &deployment, NOW + 11).await,
        Err("expired".into())
    );
    let (revoked_id, revoked) = issue(&f, &deployment, 5, 100, None).await;
    let revoke = AuthEnrollmentSecretRevokeRequest {
        secret_id: revoked_id.parse().unwrap(),
        retire_instances: None,
        expected_revision: AuthRevision(1.into()),
        idempotency_key: trellis_protocol::model::Ulid::generate_for(
            trellis_protocol::model::IdKind::IdempotencyKey,
        )
        .into(),
        extra: Default::default(),
    };
    revoke_secret(&f.store, &mutation(&f.admin, &revoke), &revoke, NOW)
        .await
        .unwrap();
    assert_eq!(
        enroll_as(&f, &revoked, &key(2), &deployment, NOW + 1).await,
        Err("revoked".into())
    );
    // A process of another service presenting this deployment's secret.
    let (other_id, other) = issue(&f, &deployment, 5, 100, None).await;
    assert!(matches!(
        enroll(
            &f.store,
            enrollment(&other, &key(3), &deployment, "acme.billing@v1:billing", NOW),
            NOW,
        )
        .await
        .unwrap(),
        Err(Refusal::Refused("participant_mismatch"))
    ));
    // A guessed secret learns nothing and is not audited.
    let guess = format!("{}{}-{}", SECRET_PREFIX, revoked_id, "x".repeat(43));
    assert!(matches!(
        enroll(
            &f.store,
            enrollment(&guess, &key(4), &deployment, &deployment.participant, NOW),
            NOW
        )
        .await
        .unwrap(),
        Err(Refusal::Unknown)
    ));
    let mut conn = f.store.pool().acquire().await.unwrap();
    for (secret, expected) in [
        (&expiring_id, AuthEnrollmentAlertKind::ExpiredUsed),
        (&revoked_id, AuthEnrollmentAlertKind::RevokedUsed),
        (&other_id, AuthEnrollmentAlertKind::ParticipantMismatch),
    ] {
        let alerts: Vec<_> = read_secret(&mut conn, secret, NOW + 20)
            .await
            .unwrap()
            .alerts
            .into_iter()
            .map(|alert| (alert.kind, *alert.count))
            .collect();
        assert_eq!(alerts, vec![(expected, 1)]);
    }
    drop(conn);
    // None of them created anything.
    for seed in 1..=4 {
        assert_eq!(
            status(&f, &key(seed), NOW).await,
            AuthServiceIdentityState::Unregistered
        );
    }
}

#[tokio::test]
async fn offline_enrolled_instances_retire_after_the_period_but_not_while_disabled() {
    let f = fixture().await;
    let deployment = service(&f).await;
    let (_, secret) = issue(&f, &deployment, 5, 100, None).await;
    let instance = enroll_as(&f, &secret, &key(1), &deployment, NOW)
        .await
        .unwrap();
    let day = 86_400;
    // Within the period, and during the startup quiet period, nothing happens.
    assert_eq!(
        f.store
            .retire_offline_instances(NOW + day - 1, 0)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        f.store
            .retire_offline_instances(NOW + 2 * day, NOW + 2 * day + 1)
            .await
            .unwrap(),
        0
    );
    let change = |state: &'static str, now: i64| {
        let store = Arc::clone(&f.store);
        let deployment_id = deployment.id.clone();
        let admin = f.admin.clone();
        async move {
            let mut conn = store.pool().acquire().await.unwrap();
            let revision =
                super::super::rpc_deployments::read_deployment(&mut conn, &deployment_id)
                    .await
                    .unwrap()
                    .revision;
            drop(conn);
            let input = AuthDeploymentMutationRequest {
                deployment_id: deployment_id.parse().unwrap(),
                expected_revision: revision,
                idempotency_key: trellis_protocol::model::Ulid::generate_for(
                    trellis_protocol::model::IdKind::IdempotencyKey,
                )
                .into(),
                extra: Default::default(),
            };
            super::super::rpc_deployments::change_deployment(
                &store,
                &mutation(&admin, &input),
                &input,
                state,
                now,
            )
            .await
            .unwrap();
        }
    };
    change("disabled", NOW + 10).await;
    assert_eq!(
        f.store
            .retire_offline_instances(NOW + 3 * day, 0)
            .await
            .unwrap(),
        0
    );
    // Enabled again, every instance gets a full period from that moment.
    change("active", NOW + 3 * day).await;
    assert_eq!(
        f.store
            .retire_offline_instances(NOW + 4 * day - 1, 0)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        f.store
            .retire_offline_instances(NOW + 4 * day, 0)
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        instance_state(&f, &instance).await,
        ("retired".into(), Some("offline".into()))
    );
    // The hand-provisioned instance stays: retirement covers it only on opt-in.
    assert_eq!(
        instance_state(&f, &deployment.provisioned_instance).await.0,
        "active"
    );
    let opt_in = AuthInstancePolicySetRequest {
        deployment_id: Some(deployment.id.parse().unwrap()),
        installation: None,
        deployment: Some(AuthDeploymentInstancePolicy {
            retire_offline: None,
            retire_offline_after_seconds: None,
            retire_provisioned: Some(true),
            extra: Default::default(),
        }),
        idempotency_key: trellis_protocol::model::Ulid::generate_for(
            trellis_protocol::model::IdKind::IdempotencyKey,
        )
        .into(),
        extra: Default::default(),
    };
    set_policy(&f.store, &mutation(&f.admin, &opt_in), &opt_in, NOW)
        .await
        .unwrap();
    assert_eq!(
        f.store
            .retire_offline_instances(NOW + 4 * day, 0)
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        instance_state(&f, &deployment.provisioned_instance).await.0,
        "retired"
    );
}

#[tokio::test]
async fn cleaned_up_instances_keep_tombstones_that_tell_removal_from_retirement() {
    let f = fixture().await;
    let deployment = service(&f).await;
    let (_, secret) = issue(&f, &deployment, 5, 100, None).await;
    let retired = enroll_as(&f, &secret, &key(1), &deployment, NOW)
        .await
        .unwrap();
    let removed = enroll_as(&f, &secret, &key(2), &deployment, NOW)
        .await
        .unwrap();
    f.store
        .transaction("test_retire_for_cleanup", |tx| {
            let retired = &retired;
            Box::pin(async move {
                retire_in(tx, retired, "stopped", NOW + 1).await?;
                Ok(())
            })
        })
        .await
        .unwrap();
    let mut conn = f.store.pool().acquire().await.unwrap();
    let revision = super::super::rpc_deployments::read_instance(&mut conn, &removed)
        .await
        .unwrap()
        .revision;
    drop(conn);
    let input = AuthInstanceMutationRequest {
        instance_id: removed.parse().unwrap(),
        expected_revision: revision,
        idempotency_key: trellis_protocol::model::Ulid::generate_for(
            trellis_protocol::model::IdKind::IdempotencyKey,
        )
        .into(),
        extra: Default::default(),
    };
    super::super::rpc_deployments::change_instance(
        &f.store,
        &mutation(&f.admin, &input),
        &input,
        "service",
        "revoked",
        NOW + 1,
    )
    .await
    .unwrap();
    // Kept for 30 days by default.
    assert_eq!(
        f.store
            .clean_ended_instances(NOW + 29 * 86_400)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        f.store
            .clean_ended_instances(NOW + 31 * 86_400)
            .await
            .unwrap(),
        2
    );
    let gone: bool = sqlx::query_scalar(
        "SELECT NOT EXISTS(SELECT 1 FROM trellis_platform.instances WHERE instance_id IN ($1, $2)) \
         AND NOT EXISTS(SELECT 1 FROM trellis_platform.instances WHERE identity_key_id IN ($3, $4))",
    )
    .bind(&retired)
    .bind(&removed)
    .bind(key_id(&key(1)))
    .bind(key_id(&key(2)))
    .fetch_one(f.store.pool())
    .await
    .unwrap();
    assert!(gone);
    let later = NOW + 31 * 86_400;
    assert_eq!(
        status(&f, &key(1), later).await,
        AuthServiceIdentityState::Retired
    );
    assert_eq!(
        status(&f, &key(2), later).await,
        AuthServiceIdentityState::Removed
    );
    assert_eq!(
        status(&f, &key(3), later).await,
        AuthServiceIdentityState::Unregistered
    );
    // A removed key can never enroll again, even after its rows are gone.
    assert!(enroll_as(&f, &secret, &key(2), &deployment, later)
        .await
        .unwrap_err()
        .contains("KeyInUse"));
}

#[tokio::test]
async fn a_devices_key_is_unregistered_to_service_status_even_once_its_deployment_is_removed() {
    use super::super::rpc_deployments::{change_deployment, create_deployment, provision_instance};
    use trellis_runtime_apis::__types::trellis::{
        AuthDeploymentCreateRequest, AuthDeploymentKind, AuthDeploymentMutationRequest,
        AuthInstanceProvisionRequest, AuthPackageEvidence,
    };
    let f = fixture().await;
    let source = crate::platform::auth::tests::SOURCE.replace("service Reader", "device Reader");
    crate::platform::auth::tests::accept(&f.store, &f.admin, &source, false, NOW).await;
    let value: String = sqlx::query_scalar(
        "SELECT definition_json FROM trellis_platform.accepted_apis \
         WHERE api_id = (SELECT api_id FROM trellis_platform.capability_identities \
                         WHERE capability_id = $1 LIMIT 1) \
         LIMIT 1",
    )
    .bind(&f.read)
    .fetch_one(f.store.pool())
    .await
    .unwrap();
    let evidence: AuthPackageEvidence = serde_json::from_str(&value).unwrap();
    let graph = trellis_idl::compile_evidence(
        serde_json::from_value(serde_json::to_value(&evidence).unwrap()).unwrap(),
    )
    .unwrap();
    let create = AuthDeploymentCreateRequest {
        tenant_id: None,
        acknowledge_shared_apis: None,
        acknowledge_unauthenticated_webhooks: None,
        package_evidence: evidence,
        participant_id: graph
            .root_package()
            .participants()
            .keys()
            .next()
            .unwrap()
            .to_string(),
        kind: AuthDeploymentKind::Device,
        title: "Reader device".to_string().into(),
        idempotency_key: trellis_protocol::model::Ulid::generate_for(
            trellis_protocol::model::IdKind::IdempotencyKey,
        )
        .into(),
        extra: Default::default(),
    };
    let created = create_deployment(&f.store, &mutation(&f.admin, &create), &create, NOW)
        .await
        .unwrap();
    let device = key(40);
    let provision = AuthInstanceProvisionRequest {
        deployment_id: created.deployment.deployment_id,
        identity_public_key: Some(public(&device).into()),
        title: "Reader".to_string().into(),
        idempotency_key: trellis_protocol::model::Ulid::generate_for(
            trellis_protocol::model::IdKind::IdempotencyKey,
        )
        .into(),
        extra: Default::default(),
    };
    provision_instance(
        &f.store,
        &mutation(&f.admin, &provision),
        &provision,
        "device",
        NOW,
    )
    .await
    .unwrap();
    assert_eq!(
        status(&f, &device, NOW).await,
        AuthServiceIdentityState::Unregistered
    );

    // Removing the deployment records the device's key as removed. Service
    // status still answers for it exactly as for a key Auth never saw.
    let remove = AuthDeploymentMutationRequest {
        deployment_id: created.deployment.deployment_id,
        expected_revision: created.deployment.revision,
        idempotency_key: trellis_protocol::model::Ulid::generate_for(
            trellis_protocol::model::IdKind::IdempotencyKey,
        )
        .into(),
        extra: Default::default(),
    };
    change_deployment(
        &f.store,
        &mutation(&f.admin, &remove),
        &remove,
        "revoked",
        NOW + 1,
    )
    .await
    .unwrap();
    assert_eq!(
        status(&f, &device, NOW + 1).await,
        AuthServiceIdentityState::Unregistered
    );
    assert_eq!(
        status(&f, &key(41), NOW + 1).await,
        AuthServiceIdentityState::Unregistered
    );
}
