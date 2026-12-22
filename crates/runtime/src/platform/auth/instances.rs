//! Enrollment secrets, self-enrolled service instances, and the retirement of
//! instances that stay offline (design/auth/instance-enrollment.md).

use std::sync::{Arc, Mutex};

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest as _, Sha256};
use sqlx::PgConnection;
use trellis_protocol::model::IdKind;
use trellis_rs::generated::ParticipantDescriptor;
use trellis_runtime_apis::{
    __types::{trellis::*, CursorPage, CursorPageInfo},
    apis::trellis_auth_v1::Provider,
};

use crate::platform::auth::rpc::{requested_id, DEPLOYMENT_KINDS};
use crate::platform::auth::Administration;

use super::deployments::DeploymentBinding;
use super::postgres::{
    changed_since, timestamp, PendingAuditEvent, PgTx, PostgresAuthorizationStore, SYSTEM_TENANT_ID,
};
use super::{
    rpc::{caller, mutation, rpc_error},
    AuthError, EnforcementScope, Mutation, OAuthEngine,
};

/// Every enrolled instance holds this, so it can retire itself at a graceful stop.
pub(super) const RETIRE_OWN_CAPABILITY: &str = "trellis.auth.v1:instances.retireOwn";
const SECRET_PREFIX: &str = "trellis-enroll-";
/// How far a request's send time may be from Auth's clock, either way.
const ENROLLMENT_WINDOW_MS: i64 = 5 * 60 * 1000;
/// After Auth starts, it waits this long before retiring offline instances, so
/// processes that were connected before the restart can reconnect.
pub(crate) const STARTUP_QUIET_SECONDS: i64 = 15 * 60;
/// Each retirement or cleanup transaction handles at most this many instances.
const BATCH: i64 = 1000;

/// Per-tenant installation instance policy JSON stored in
/// `trellis_platform.tenants.instance_policy_json`.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct StoredTenantInstancePolicy {
    retire_offline: bool,
    retire_offline_after: u32,
    retire_provisioned: bool,
    retired_record_days: u32,
    first_connect_grace: u32,
    secret_max_instances: u32,
    secret_enrollments_per_hour: u32,
    #[serde(default = "default_revision")]
    revision: u64,
}

fn default_revision() -> u64 {
    1
}

/// Optional per-deployment instance policy overrides stored in
/// `trellis_platform.deployments.instance_policy_json`.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct StoredDeploymentInstancePolicy {
    #[serde(default)]
    retire_offline: Option<bool>,
    #[serde(default)]
    retire_offline_after: Option<u32>,
    #[serde(default)]
    retire_provisioned: Option<bool>,
}

/// Register enrollment-secret, instance-policy, and self-retirement handlers.
pub(super) fn register_rpc<P: ParticipantDescriptor>(
    provider: &mut Provider<'_, P>,
    store: Arc<PostgresAuthorizationStore>,
) {
    macro_rules! admin {
        ($registration:ident, $operation:expr) => {{
            let store = Arc::clone(&store);
            provider.$registration(move |context, input| {
                let store = Arc::clone(&store);
                async move {
                    let identity = mutation(
                        &context,
                        &input.idempotency_key,
                        Some(Administration::ManagePrincipals),
                        &input,
                    )
                    .map_err(rpc_error)?;
                    ($operation)(&store, &identity, &input, crate::clock::unix_now())
                        .await
                        .map_err(rpc_error)
                }
            });
        }};
    }
    admin!(register_enrollment_secrets_issue, issue_secret);
    admin!(register_enrollment_secrets_update, update_secret);
    admin!(register_enrollment_secrets_revoke, revoke_secret);
    admin!(register_instance_policy_set, set_policy);
    let lister = Arc::clone(&store);
    provider.register_enrollment_secrets_list(move |context, input| {
        let store = Arc::clone(&lister);
        async move {
            let actor =
                caller(&context, Some(Administration::ManagePrincipals)).map_err(rpc_error)?;
            let mut conn = store
                .pool()
                .acquire()
                .await
                .map_err(|e| rpc_error(e.into()))?;
            PostgresAuthorizationStore::require_administration(
                &mut conn,
                &actor,
                Administration::ManagePrincipals,
            )
            .await
            .map_err(rpc_error)?;
            list_secrets(&mut conn, &input, crate::clock::unix_now())
                .await
                .map_err(rpc_error)
        }
    });
    let reader = Arc::clone(&store);
    provider.register_instance_policy_get(move |context, input| {
        let store = Arc::clone(&reader);
        async move {
            let actor =
                caller(&context, Some(Administration::ManagePrincipals)).map_err(rpc_error)?;
            let mut conn = store
                .pool()
                .acquire()
                .await
                .map_err(|e| rpc_error(e.into()))?;
            PostgresAuthorizationStore::require_administration(
                &mut conn,
                &actor,
                Administration::ManagePrincipals,
            )
            .await
            .map_err(rpc_error)?;
            read_policy(
                &mut conn,
                store.tenant_id(),
                input
                    .deployment_id
                    .as_ref()
                    .map(ToString::to_string)
                    .as_deref(),
            )
            .await
            .map_err(rpc_error)
        }
    });
    provider.register_service_instances_retire_own(move |context, _input| {
        let store = Arc::clone(&store);
        async move {
            let actor = caller(&context, None).map_err(rpc_error)?;
            let session = context
                .request()
                .verified_request()
                .map(|request| request.caller().authorization_session_id.clone())
                .ok_or_else(|| rpc_error(AuthError::Denied))?;
            store
                .transaction("service_instances_retire_own", |tx| {
                    let actor = actor.clone();
                    let session = session.clone();
                    Box::pin(async move {
                        let now = crate::clock::unix_now();
                        // Only an enrolled instance's key lives in its process
                        // alone; a provisioned instance's seed outlives it.
                        let instance: String = sqlx::query_scalar(
                            "SELECT instance_id \
                             FROM trellis_platform.instances \
                             WHERE principal_id = $1 \
                               AND enrollment_secret_id IS NOT NULL \
                               AND state IN ('active', 'disabled')",
                        )
                        .bind(&actor)
                        .fetch_optional(tx.conn())
                        .await?
                        .ok_or(AuthError::Denied)?;
                        // The caller's own connection is closed after it has the reply.
                        super::revocation::defer_caller_enforcement(
                            tx.conn(),
                            &session,
                            &EnforcementScope::Principal(actor),
                            now,
                        )
                        .await?;
                        retire_in(tx, &instance, "stopped", now).await?;
                        Ok(AuthEmpty {
                            extra: Default::default(),
                        })
                    })
                })
                .await
                .map_err(rpc_error)
        }
    });
}

fn unix(value: &trellis_rs::generated::Timestamp) -> Result<i64, AuthError> {
    time::OffsetDateTime::parse(
        value.as_str(),
        &time::format_description::well_known::Rfc3339,
    )
    .map(|value| value.unix_timestamp())
    .map_err(|_| AuthError::Invalid("invalid timestamp".into()))
}

fn ulid(value: &str) -> Result<trellis_rs::generated::Ulid, AuthError> {
    value.parse().map_err(|_| AuthError::Unavailable)
}

/// Write one security audit entry. `actor` is `None` for Trellis's own actions.
async fn audit(
    tx: &mut PgTx<'_>,
    tenant_id: Option<&str>,
    actor: Option<&str>,
    kind: &str,
    target: &str,
    data: &Value,
    now: i64,
) -> Result<(), AuthError> {
    let audit_id = IdKind::Audit.generate();
    sqlx::query(
        "INSERT INTO trellis_platform.security_audit ( \
             audit_id, tenant_id, actor_principal_id, kind, target_id, data_json, created_at \
         ) \
         VALUES ($1, $2, $3, $4, $5, $6, $7)",
    )
    .bind(&audit_id)
    .bind(tenant_id)
    .bind(actor)
    .bind(kind)
    .bind(target)
    .bind(data)
    .bind(now)
    .execute(tx.conn())
    .await?;
    tx.pending_audit.push(PendingAuditEvent {
        audit_id,
        actor_principal_id: actor.map(str::to_owned),
        kind: kind.to_owned(),
        target_id: target.to_owned(),
        created_at: now,
    });
    Ok(())
}

/// A deployment that holds an administrative capability lets every instance
/// a secret creates hold it too, so issuing one needs `platform.manage`.
async fn require_issuer(
    conn: &mut PgConnection,
    actor: &str,
    deployment: &str,
) -> Result<String, AuthError> {
    PostgresAuthorizationStore::require_administration(
        &mut *conn,
        actor,
        Administration::ManagePrincipals,
    )
    .await?;
    let row: Option<(String, String, Option<Value>)> = sqlx::query_as(
        "SELECT tenant_id, participant_kind, binding_json \
         FROM trellis_platform.deployments \
         WHERE deployment_id = $1",
    )
    .bind(deployment)
    .fetch_optional(&mut *conn)
    .await?;
    let (tenant_id, kind, binding_json) =
        row.ok_or_else(|| AuthError::NotFound(format!("no deployment {deployment}")))?;
    if kind != "service" {
        return Err(AuthError::Invalid(
            "enrollment secrets are for service deployments".into(),
        ));
    }
    let binding: DeploymentBinding =
        serde_json::from_value(binding_json.ok_or(AuthError::Denied)?)?;
    let caps: Vec<&str> = binding
        .required_capabilities
        .iter()
        .chain(&binding.optional_capabilities)
        .map(String::as_str)
        .collect();
    PostgresAuthorizationStore::require_platform_for(&mut *conn, actor, caps).await?;
    Ok(tenant_id)
}

async fn load_tenant_policy(
    conn: &mut PgConnection,
    tenant_id: &str,
) -> Result<StoredTenantInstancePolicy, AuthError> {
    let raw: Value = sqlx::query_scalar(
        "SELECT instance_policy_json FROM trellis_platform.tenants WHERE tenant_id = $1",
    )
    .bind(tenant_id)
    .fetch_optional(&mut *conn)
    .await?
    .ok_or_else(|| AuthError::NotFound(format!("no tenant {tenant_id}")))?;
    Ok(serde_json::from_value(raw)?)
}

async fn issue_secret(
    store: &PostgresAuthorizationStore,
    identity: &Mutation,
    input: &AuthEnrollmentSecretIssueRequest,
    now: i64,
) -> Result<AuthEnrollmentSecretIssueResponse, AuthError> {
    // The text is shown once. The replayable result holds only the record, so
    // the text is never written anywhere.
    let issued_text: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
    let issued = store
        .mutate("rpc.enrollmentSecrets.issue", identity, input, now, |tx| {
            let issued_text = Arc::clone(&issued_text);
            Box::pin(async move {
                let deployment = requested_id(&input.deployment_id, DEPLOYMENT_KINDS)?;
                let tenant_id = require_issuer(tx.conn(), &identity.actor, &deployment).await?;
                let expires = input.expires_at.as_ref().map(unix).transpose()?;
                if expires.is_some_and(|expires| expires <= now) {
                    return Err(AuthError::Invalid("expiry must be in the future".into()));
                }
                let policy = load_tenant_policy(tx.conn(), &tenant_id).await?;
                let secret_id = IdKind::EnrollmentSecret.generate();
                let mut random = [0u8; 32];
                getrandom::fill(&mut random).map_err(|_| AuthError::Unavailable)?;
                let plaintext = format!(
                    "{SECRET_PREFIX}{secret_id}-{}",
                    URL_SAFE_NO_PAD.encode(random)
                );
                let max_instances = i64::from(
                    input
                        .max_instances
                        .map_or(policy.secret_max_instances, |value| value.0),
                );
                let enrollments_per_hour = i64::from(
                    input
                        .enrollments_per_hour
                        .map_or(policy.secret_enrollments_per_hour, |value| value.0),
                );
                sqlx::query(
                    "INSERT INTO trellis_platform.enrollment_secrets ( \
                         secret_id, tenant_id, kind, deployment_id, title, secret_hash, state, \
                         expires_at, max_instances, enrollments_per_hour, current_build_only, \
                         created_at, created_by, updated_at, revision \
                     ) \
                     VALUES ( \
                         $1, $2, 'service', $3, $4, $5, 'active', \
                         $6, $7, $8, $9, $10, $11, $10, 1 \
                     )",
                )
                .bind(&secret_id)
                .bind(&tenant_id)
                .bind(&deployment)
                .bind(input.title.trim())
                .bind(URL_SAFE_NO_PAD.encode(Sha256::digest(plaintext.as_bytes())))
                .bind(expires)
                .bind(max_instances)
                .bind(enrollments_per_hour)
                .bind(input.current_build_only.unwrap_or(false))
                .bind(now)
                .bind(&identity.actor)
                .execute(tx.conn())
                .await?;
                audit(
                    tx,
                    Some(&tenant_id),
                    Some(&identity.actor),
                    "enrollmentSecret.issued",
                    &secret_id,
                    &json!({"deploymentId": deployment, "secretId": secret_id}),
                    now,
                )
                .await?;
                *issued_text
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(plaintext);
                Ok(AuthEnrollmentSecretResponse {
                    secret: read_secret(tx.conn(), &secret_id, now).await?,
                    extra: Default::default(),
                })
            })
        })
        .await?;
    let text = issued_text
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .take();
    Ok(AuthEnrollmentSecretIssueResponse {
        secret: issued.secret,
        text,
        extra: Default::default(),
    })
}

async fn update_secret(
    store: &PostgresAuthorizationStore,
    identity: &Mutation,
    input: &AuthEnrollmentSecretUpdateRequest,
    now: i64,
) -> Result<AuthEnrollmentSecretResponse, AuthError> {
    store
        .mutate("rpc.enrollmentSecrets.update", identity, input, now, |tx| {
            Box::pin(async move {
                let secret = requested_id(&input.secret_id, &[IdKind::EnrollmentSecret])?;
                let row: Option<(String, String, Option<i64>)> = sqlx::query_as(
                    "SELECT tenant_id, deployment_id, revoked_at \
                 FROM trellis_platform.enrollment_secrets \
                 WHERE secret_id = $1 \
                   AND kind = 'service'",
                )
                .bind(&secret)
                .fetch_optional(tx.conn())
                .await?;
                let (tenant_id, deployment, revoked) = row
                    .ok_or_else(|| AuthError::NotFound(format!("no enrollment secret {secret}")))?;
                require_issuer(tx.conn(), &identity.actor, &deployment).await?;
                if revoked.is_some() {
                    return Err(AuthError::Invalid(format!(
                        "enrollment secret {secret} is revoked and can't be changed"
                    )));
                }
                let expires = input.expires_at.as_ref().map(unix).transpose()?;
                let expected_revision = i64::try_from(input.expected_revision.0 .0)
                    .map_err(|_| AuthError::Invalid("invalid expected revision".into()))?;
                let affected = sqlx::query(
                    "UPDATE trellis_platform.enrollment_secrets \
                 SET title = $2, \
                     expires_at = $3, \
                     max_instances = $4, \
                     enrollments_per_hour = $5, \
                     current_build_only = $6, \
                     updated_at = $7, \
                     revision = revision + 1 \
                 WHERE secret_id = $1 \
                   AND kind = 'service' \
                   AND revision = $8 \
                   AND revoked_at IS NULL",
                )
                .bind(&secret)
                .bind(input.title.trim())
                .bind(expires)
                .bind(i64::from(input.max_instances.0))
                .bind(i64::from(input.enrollments_per_hour.0))
                .bind(input.current_build_only)
                .bind(now)
                .bind(expected_revision)
                .execute(tx.conn())
                .await?
                .rows_affected();
                if affected != 1 {
                    return Err(changed_since(
                        &format!("enrollment secret {secret}"),
                        input.expected_revision.0 .0,
                    ));
                }
                audit(
                    tx,
                    Some(&tenant_id),
                    Some(&identity.actor),
                    "enrollmentSecret.updated",
                    &secret,
                    &json!({"deploymentId": deployment, "secretId": secret}),
                    now,
                )
                .await?;
                Ok(AuthEnrollmentSecretResponse {
                    secret: read_secret(tx.conn(), &secret, now).await?,
                    extra: Default::default(),
                })
            })
        })
        .await
}

async fn revoke_secret(
    store: &PostgresAuthorizationStore,
    identity: &Mutation,
    input: &AuthEnrollmentSecretRevokeRequest,
    now: i64,
) -> Result<AuthEnrollmentSecretRevokeResponse, AuthError> {
    store
        .mutate("rpc.enrollmentSecrets.revoke", identity, input, now, |tx| {
            Box::pin(async move {
                let secret = requested_id(&input.secret_id, &[IdKind::EnrollmentSecret])?;
                let row: Option<(String, String, Option<i64>)> = sqlx::query_as(
                    "SELECT tenant_id, deployment_id, revoked_at \
                 FROM trellis_platform.enrollment_secrets \
                 WHERE secret_id = $1 \
                   AND kind = 'service'",
                )
                .bind(&secret)
                .fetch_optional(tx.conn())
                .await?;
                let (tenant_id, deployment, revoked) = row
                    .ok_or_else(|| AuthError::NotFound(format!("no enrollment secret {secret}")))?;
                require_issuer(tx.conn(), &identity.actor, &deployment).await?;
                if revoked.is_some() {
                    return Err(AuthError::Invalid(format!(
                        "enrollment secret {secret} is already revoked"
                    )));
                }
                let expected_revision = i64::try_from(input.expected_revision.0 .0)
                    .map_err(|_| AuthError::Invalid("invalid expected revision".into()))?;
                let affected = sqlx::query(
                    "UPDATE trellis_platform.enrollment_secrets \
                 SET state = 'revoked', \
                     revoked_at = $2, \
                     updated_at = $2, \
                     revision = revision + 1 \
                 WHERE secret_id = $1 \
                   AND kind = 'service' \
                   AND revision = $3 \
                   AND revoked_at IS NULL",
                )
                .bind(&secret)
                .bind(now)
                .bind(expected_revision)
                .execute(tx.conn())
                .await?
                .rows_affected();
                if affected != 1 {
                    return Err(changed_since(
                        &format!("enrollment secret {secret}"),
                        input.expected_revision.0 .0,
                    ));
                }
                let (mut retired, mut closing) = (0u64, 0u64);
                if input.retire_instances == Some(true) {
                    let instances: Vec<String> = sqlx::query_scalar(
                        "SELECT instance_id \
                     FROM trellis_platform.instances \
                     WHERE enrollment_secret_id = $1 \
                       AND state IN ('active', 'disabled')",
                    )
                    .bind(&secret)
                    .fetch_all(tx.conn())
                    .await?;
                    for instance in instances {
                        closing += retire_in(tx, &instance, "secretRevoked", now).await?;
                        retired += 1;
                    }
                }
                audit(
                    tx,
                    Some(&tenant_id),
                    Some(&identity.actor),
                    "enrollmentSecret.revoked",
                    &secret,
                    &json!({
                        "deploymentId": deployment,
                        "secretId": secret,
                        "retiredInstances": retired,
                    }),
                    now,
                )
                .await?;
                Ok(AuthEnrollmentSecretRevokeResponse {
                    secret: read_secret(tx.conn(), &secret, now).await?,
                    retired_instances: retired.into(),
                    closing_connections: closing.into(),
                    extra: Default::default(),
                })
            })
        })
        .await
}

/// Retire one instance in the caller's transaction: mark it, revoke its
/// principal and identity key, keep the key's tombstone, and queue the
/// disconnects of its connections through the enforcement pipeline. Returns
/// how many of its connections were open, all of which the pipeline closes.
pub(super) async fn retire_in(
    tx: &mut PgTx<'_>,
    instance: &str,
    reason: &str,
    now: i64,
) -> Result<u64, AuthError> {
    let row: Option<(String, String, String, Option<String>)> = sqlx::query_as(
        "SELECT tenant_id, principal_id, deployment_id, enrollment_secret_id \
         FROM trellis_platform.instances \
         WHERE instance_id = $1 \
           AND state IN ('active', 'disabled')",
    )
    .bind(instance)
    .fetch_optional(tx.conn())
    .await?;
    let (tenant_id, principal, deployment, secret) =
        row.ok_or_else(|| AuthError::Invalid(format!("instance {instance} is already retired")))?;
    tombstone(tx.conn(), instance, "retired", now).await?;
    sqlx::query(
        "UPDATE trellis_platform.instances \
         SET state = 'retired', \
             retired_at = $2, \
             retired_reason = $3, \
             identity_state = CASE WHEN identity_state = 'active' THEN 'revoked' ELSE identity_state END, \
             identity_revoked_at = CASE WHEN identity_state = 'active' THEN $2 ELSE identity_revoked_at END, \
             updated_at = $2, \
             version = version + 1 \
         WHERE instance_id = $1",
    )
    .bind(instance)
    .bind(now)
    .bind(reason)
    .execute(tx.conn())
    .await?;
    sqlx::query(
        "UPDATE trellis_platform.principals \
         SET state = 'revoked', \
             disabled_at = NULL, \
             revoked_at = $2, \
             updated_at = $2, \
             version = version + 1 \
         WHERE principal_id = $1 \
           AND state != 'revoked'",
    )
    .bind(&principal)
    .bind(now)
    .execute(tx.conn())
    .await?;
    let open: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) \
         FROM trellis_platform.attachments a \
         JOIN trellis_platform.authorization_sessions s \
           ON s.authorization_session_id = a.authorization_session_id \
         WHERE s.principal_id = $1 \
           AND a.state IN ('pending', 'admitted')",
    )
    .bind(&principal)
    .fetch_one(tx.conn())
    .await?;
    PostgresAuthorizationStore::policy_changed(tx, &EnforcementScope::Principal(principal), now)
        .await?;
    audit(
        tx,
        Some(&tenant_id),
        None,
        "instance.retired",
        instance,
        &json!({
            "deploymentId": deployment,
            "instanceId": instance,
            "secretId": secret,
            "reason": reason,
        }),
        now,
    )
    .await?;
    u64::try_from(open).map_err(|_| AuthError::Unavailable)
}

/// Keep what finally became of `instance`'s identity keys, forever.
pub(super) async fn tombstone(
    conn: &mut PgConnection,
    instance: &str,
    outcome: &str,
    now: i64,
) -> Result<(), AuthError> {
    sqlx::query(
        "INSERT INTO trellis_platform.identity_tombstones ( \
             identity_key_id, tenant_id, kind, outcome, recorded_at \
         ) \
         SELECT identity_key_id, tenant_id, kind, $2, $3 \
         FROM trellis_platform.instances \
         WHERE instance_id = $1 \
           AND identity_key_id IS NOT NULL \
         ON CONFLICT (identity_key_id) DO NOTHING",
    )
    .bind(instance)
    .bind(outcome)
    .bind(now)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

pub(super) async fn read_secret(
    conn: &mut PgConnection,
    secret: &str,
    now: i64,
) -> Result<AuthEnrollmentSecret, AuthError> {
    type Row = (
        String,
        String,
        Option<i64>,
        Option<i64>,
        Option<i64>,
        bool,
        i64,
        Option<i64>,
        Option<i64>,
        i64,
    );
    let row: Row = sqlx::query_as(
        "SELECT deployment_id, title, expires_at, max_instances, enrollments_per_hour, \
                current_build_only, created_at, last_used_at, revoked_at, revision \
         FROM trellis_platform.enrollment_secrets \
         WHERE secret_id = $1 \
           AND kind = 'service'",
    )
    .bind(secret)
    .fetch_optional(&mut *conn)
    .await?
    .ok_or_else(|| AuthError::NotFound(format!("no enrollment secret {secret}")))?;
    let instances: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) \
         FROM trellis_platform.instances \
         WHERE enrollment_secret_id = $1 \
           AND state IN ('active', 'disabled')",
    )
    .bind(secret)
    .fetch_one(&mut *conn)
    .await?;
    let refusals: Vec<(Option<String>, i64, i64)> = sqlx::query_as(
        "SELECT data_json->>'reason', COUNT(*), MAX(created_at) \
         FROM trellis_platform.security_audit \
         WHERE target_id = $1 \
           AND kind = 'instance.enrollmentRefused' \
           AND created_at > $2 \
         GROUP BY 1 \
         ORDER BY 1",
    )
    .bind(secret)
    .bind(now - 86_400)
    .fetch_all(&mut *conn)
    .await?;
    let mut alerts = Vec::new();
    for (reason, count, last) in refusals {
        let Some(reason) = reason else {
            continue;
        };
        let kind = match reason.as_str() {
            "revoked" => AuthEnrollmentAlertKind::RevokedUsed,
            "expired" => AuthEnrollmentAlertKind::ExpiredUsed,
            "instance_limit" => AuthEnrollmentAlertKind::InstanceLimit,
            "rate_limited" => AuthEnrollmentAlertKind::RateLimited,
            "participant_mismatch" => AuthEnrollmentAlertKind::ParticipantMismatch,
            "build_mismatch" => AuthEnrollmentAlertKind::BuildMismatch,
            _ => continue,
        };
        alerts.push(AuthEnrollmentAlert {
            kind,
            count: u64::try_from(count)
                .map_err(|_| AuthError::Unavailable)?
                .into(),
            last_at: timestamp(last)?,
            extra: Default::default(),
        });
    }
    let max_instances = u32::try_from(row.3.unwrap_or(20)).map_err(|_| AuthError::Unavailable)?;
    let enrollments_per_hour =
        u32::try_from(row.4.unwrap_or(100)).map_err(|_| AuthError::Unavailable)?;
    let revision = u64::try_from(row.9).map_err(|_| AuthError::Unavailable)?;
    let instances = u64::try_from(instances).map_err(|_| AuthError::Unavailable)?;
    Ok(AuthEnrollmentSecret {
        secret_id: ulid(secret)?,
        deployment_id: ulid(&row.0)?,
        title: row.1.into(),
        expires_at: row.2.map(timestamp).transpose()?,
        max_instances: AuthEnrollmentLimit(max_instances),
        enrollments_per_hour: AuthEnrollmentLimit(enrollments_per_hour),
        current_build_only: row.5,
        created_at: timestamp(row.6)?,
        last_used_at: row.7.map(timestamp).transpose()?,
        revoked_at: row.8.map(timestamp).transpose()?,
        revision: AuthRevision(revision.into()),
        instances: instances.into(),
        alerts,
        extra: Default::default(),
    })
}

async fn list_secrets(
    conn: &mut PgConnection,
    input: &AuthEnrollmentSecretsListRequest,
    now: i64,
) -> Result<AuthEnrollmentSecretsListResponse, AuthError> {
    let limit = input
        .page
        .as_ref()
        .and_then(|page| page.limit)
        .unwrap_or(50);
    if !(1..=200).contains(&limit) {
        return Err(AuthError::Invalid("invalid page limit".into()));
    }
    let cursor = input
        .page
        .as_ref()
        .and_then(|page| page.cursor.as_deref())
        .unwrap_or("");
    let deployment_id = requested_id(&input.deployment_id, DEPLOYMENT_KINDS)?;
    let mut rows: Vec<String> = sqlx::query_scalar(
        "SELECT secret_id \
         FROM trellis_platform.enrollment_secrets \
         WHERE deployment_id = $1 \
           AND kind = 'service' \
           AND secret_id > $2 \
         ORDER BY secret_id \
         LIMIT $3",
    )
    .bind(deployment_id)
    .bind(cursor)
    .bind(i64::from(limit) + 1)
    .fetch_all(&mut *conn)
    .await?;
    let next_cursor = (rows.len() > limit as usize).then(|| rows[limit as usize - 1].clone());
    rows.truncate(limit as usize);
    let mut items = Vec::with_capacity(rows.len());
    for secret in &rows {
        items.push(read_secret(&mut *conn, secret, now).await?);
    }
    Ok(CursorPage {
        items,
        page: CursorPageInfo { next_cursor },
    })
}

async fn read_policy(
    conn: &mut PgConnection,
    tenant_id: &str,
    deployment: Option<&str>,
) -> Result<AuthInstancePolicyResponse, AuthError> {
    let stored = load_tenant_policy(&mut *conn, tenant_id).await?;
    let installation = AuthInstallationInstancePolicy {
        retire_offline: stored.retire_offline,
        retire_offline_after_seconds: AuthRetirementSeconds(stored.retire_offline_after),
        retire_provisioned: stored.retire_provisioned,
        retired_record_days: AuthRecordDays(stored.retired_record_days),
        first_connect_grace_seconds: AuthGraceSeconds(stored.first_connect_grace),
        secret_max_instances: AuthEnrollmentLimit(stored.secret_max_instances),
        secret_enrollments_per_hour: AuthEnrollmentLimit(stored.secret_enrollments_per_hour),
        extra: Default::default(),
    };
    let Some(deployment) = deployment else {
        return Ok(AuthInstancePolicyResponse {
            installation,
            deployment: None,
            effective: None,
            extra: Default::default(),
        });
    };
    let row: Option<Option<Value>> = sqlx::query_scalar(
        "SELECT instance_policy_json \
         FROM trellis_platform.deployments \
         WHERE deployment_id = $1",
    )
    .bind(deployment)
    .fetch_optional(&mut *conn)
    .await?;
    let own_raw = row.ok_or_else(|| AuthError::NotFound(format!("no deployment {deployment}")))?;
    let own: StoredDeploymentInstancePolicy = match own_raw {
        Some(value) => serde_json::from_value(value)?,
        None => StoredDeploymentInstancePolicy::default(),
    };
    let effective = AuthEffectiveInstancePolicy {
        retire_offline: own.retire_offline.unwrap_or(installation.retire_offline),
        retire_offline_after_seconds: own.retire_offline_after.map_or(
            installation.retire_offline_after_seconds,
            AuthRetirementSeconds,
        ),
        retire_provisioned: own
            .retire_provisioned
            .unwrap_or(installation.retire_provisioned),
        extra: Default::default(),
    };
    Ok(AuthInstancePolicyResponse {
        installation,
        deployment: Some(AuthDeploymentInstancePolicy {
            retire_offline: own.retire_offline,
            retire_offline_after_seconds: own.retire_offline_after.map(AuthRetirementSeconds),
            retire_provisioned: own.retire_provisioned,
            extra: Default::default(),
        }),
        effective: Some(effective),
        extra: Default::default(),
    })
}

async fn set_policy(
    store: &PostgresAuthorizationStore,
    identity: &Mutation,
    input: &AuthInstancePolicySetRequest,
    now: i64,
) -> Result<AuthInstancePolicyResponse, AuthError> {
    let tenant_id = store.tenant_id().to_owned();
    store
        .mutate("rpc.instancePolicy.set", identity, input, now, |tx| {
            let tenant_id = tenant_id.clone();
            Box::pin(async move {
                PostgresAuthorizationStore::require_administration(
                    tx.conn(),
                    &identity.actor,
                    Administration::ManagePrincipals,
                )
                .await?;
                let deployment = input
                    .deployment_id
                    .as_ref()
                    .map(|id| requested_id(id, DEPLOYMENT_KINDS))
                    .transpose()?;
                match (&deployment, &input.installation) {
                    (None, Some(policy)) => {
                        let current = load_tenant_policy(tx.conn(), &tenant_id).await?;
                        let updated = StoredTenantInstancePolicy {
                            retire_offline: policy.retire_offline,
                            retire_offline_after: policy.retire_offline_after_seconds.0,
                            retire_provisioned: policy.retire_provisioned,
                            retired_record_days: policy.retired_record_days.0,
                            first_connect_grace: policy.first_connect_grace_seconds.0,
                            secret_max_instances: policy.secret_max_instances.0,
                            secret_enrollments_per_hour: policy.secret_enrollments_per_hour.0,
                            revision: current.revision.saturating_add(1),
                        };
                        let encoded = serde_json::to_value(&updated)?;
                        sqlx::query(
                            "UPDATE trellis_platform.tenants \
                             SET instance_policy_json = $2, \
                                 updated_at = $3 \
                             WHERE tenant_id = $1",
                        )
                        .bind(&tenant_id)
                        .bind(&encoded)
                        .bind(now)
                        .execute(tx.conn())
                        .await?;
                    }
                    (Some(deployment), None) => {
                        read_policy(tx.conn(), &tenant_id, Some(deployment)).await?;
                        let encoded = match &input.deployment {
                            None => None,
                            Some(policy) => {
                                Some(serde_json::to_value(StoredDeploymentInstancePolicy {
                                    retire_offline: policy.retire_offline,
                                    retire_offline_after: policy
                                        .retire_offline_after_seconds
                                        .map(|value| value.0),
                                    retire_provisioned: policy.retire_provisioned,
                                })?)
                            }
                        };
                        sqlx::query(
                            "UPDATE trellis_platform.deployments \
                             SET instance_policy_json = $2 \
                             WHERE deployment_id = $1",
                        )
                        .bind(deployment)
                        .bind(&encoded)
                        .execute(tx.conn())
                        .await?;
                    }
                    _ => {
                        return Err(AuthError::Invalid(
                            "give `installation` without a deployment, or `deployment` with one"
                                .into(),
                        ))
                    }
                }
                audit(
                    tx,
                    Some(&tenant_id),
                    Some(&identity.actor),
                    "instancePolicy.changed",
                    deployment.as_deref().unwrap_or("installation"),
                    &serde_json::to_value(input)?,
                    now,
                )
                .await?;
                read_policy(tx.conn(), &tenant_id, deployment.as_deref()).await
            })
        })
        .await
}

/// Why an enrollment was not accepted.
#[derive(Debug)]
enum Refusal {
    /// The body is malformed or not signed by the key it registers.
    Invalid,
    /// The send time is too far from Auth's clock.
    Clock,
    /// No such secret. Nothing more is said, and nothing is audited.
    Unknown,
    /// The key already belongs to another instance or deployment.
    KeyInUse,
    /// A known secret refused, for the named reason. Audited.
    Refused(&'static str),
}

/// `POST /auth/service/enroll`: register a new instance for the key that signed
/// the request, with an enrollment secret.
pub(super) async fn http_enroll(
    axum::extract::State(engine): axum::extract::State<Arc<OAuthEngine>>,
    axum::Json(body): axum::Json<Value>,
) -> axum::response::Response {
    use axum::{http::StatusCode, response::IntoResponse};
    let store = Arc::clone(&engine.server.store().authority);
    let now = crate::clock::unix_now();
    let enrolled = enroll(&store, body, now).await;
    let refuse = |status: StatusCode, code: &str| {
        (status, axum::Json(json!({"error": {"code": code}}))).into_response()
    };
    // The server failing the enrollment: logged once, under the reference the
    // caller gets in the error envelope.
    let unavailable = |error: &str, cause: &dyn std::fmt::Display| {
        crate::http_failure::record(error, cause);
        let reference = crate::http_failure::reference("unavailable");
        (
            StatusCode::SERVICE_UNAVAILABLE,
            axum::Json(json!({"error": {"code": "unavailable", "reference": reference}})),
        )
            .into_response()
    };
    let response = match enrolled {
        Ok(Ok(response)) => response,
        Ok(Err(refusal)) => {
            return match refusal {
                Refusal::Invalid => refuse(StatusCode::BAD_REQUEST, "invalid_request"),
                Refusal::Clock => refuse(StatusCode::BAD_REQUEST, "clock_skew"),
                Refusal::Unknown => refuse(StatusCode::FORBIDDEN, "enrollment_denied"),
                Refusal::KeyInUse => refuse(StatusCode::CONFLICT, "key_in_use"),
                Refusal::Refused(code @ ("instance_limit" | "rate_limited")) => {
                    refuse(StatusCode::TOO_MANY_REQUESTS, code)
                }
                Refusal::Refused(code) => refuse(StatusCode::FORBIDDEN, code),
            }
        }
        Err(error) => {
            return unavailable("could not enroll the service instance", &error);
        }
    };
    // The instance's resources are ready before it connects, as for a
    // provisioned one. A retry of a lost response resumes this.
    let Some(operational) = engine.operational() else {
        return unavailable(
            "could not prepare the enrolled instance's resources",
            &"Trellis is not connected to NATS",
        );
    };
    let deployment = response.deployment_id.to_string();
    let owner = match engine.deployment_owner(&deployment).await {
        Ok(owner) => owner,
        Err(error) => return unavailable("could not locate enrolled deployment", &error),
    };
    let cell = engine.tenant_cells().and_then(|cells| cells.get(&owner));
    let (store, operational) = match cell.as_ref() {
        Some(cell) => (&cell.store, &cell.nats),
        None if owner == "default" || owner == "system" => (&store, operational),
        None => {
            return unavailable(
                "enrolled instance resources not ready yet",
                &AuthError::Unavailable,
            )
        }
    };
    if let Err(error) =
        super::resources::prepare_for_instance(store, operational, &deployment, now).await
    {
        return unavailable("enrolled instance resources not ready yet", &error);
    }
    axum::Json(response).into_response()
}

fn verify_signed(
    store: &PostgresAuthorizationStore,
    body: &Value,
    public_key: &str,
    key_id: &str,
    status: bool,
    now: i64,
) -> Result<(), Refusal> {
    let raw = URL_SAFE_NO_PAD
        .decode(public_key)
        .map_err(|_| Refusal::Invalid)?;
    if URL_SAFE_NO_PAD.encode(Sha256::digest(&raw)) != key_id {
        return Err(Refusal::Invalid);
    }
    let mut unsigned = body.clone();
    let proof = unsigned
        .as_object_mut()
        .and_then(|request| request.remove("proof"))
        .ok_or(Refusal::Invalid)?;
    let proof: trellis_protocol::SessionProof =
        serde_json::from_value(proof).map_err(|_| Refusal::Invalid)?;
    let input = trellis_protocol::ServiceIdentitySessionProofInput {
        origin: store.settings.oauth_issuer.clone(),
        unsigned_request: unsigned,
    };
    let input = if status {
        trellis_protocol::SessionProofInput::service_identity_status(input)
    } else {
        trellis_protocol::SessionProofInput::service_enrollment(input)
    }
    .map_err(|_| Refusal::Invalid)?;
    let policy =
        trellis_protocol::SessionProofPolicy::new(ENROLLMENT_WINDOW_MS, ENROLLMENT_WINDOW_MS)
            .map_err(|_| Refusal::Invalid)?;
    trellis_protocol::verify_session_proof(&input, &proof, public_key, now * 1000, policy).map_err(
        |error| match error {
            trellis_protocol::ProtocolError::SessionProof {
                code: trellis_protocol::SessionProofErrorCode::ProofIatOutOfRange,
                ..
            } => Refusal::Clock,
            _ => Refusal::Invalid,
        },
    )
}

/// Check, then register, one enrollment in a single transaction. A refusal
/// for a known secret commits its audit entry.
async fn enroll(
    store: &PostgresAuthorizationStore,
    body: Value,
    now: i64,
) -> Result<Result<AuthServiceEnrollmentResponse, Refusal>, AuthError> {
    let Ok(input) = serde_json::from_value::<AuthServiceEnrollmentRequest>(body.clone()) else {
        return Ok(Err(Refusal::Invalid));
    };
    if !input.extra.is_empty() || !input.proof.extra.is_empty() || input.title.trim().is_empty() {
        return Ok(Err(Refusal::Invalid));
    }
    // The key proves itself, and the clock is checked, before the secret is.
    if let Err(refusal) = verify_signed(
        store,
        &body,
        &input.identity_public_key,
        &input.identity_key_id,
        false,
        now,
    ) {
        return Ok(Err(refusal));
    }
    let text = input.enrollment_secret.as_str();
    // `trellis-enroll-<secret ID>-<random>`: an ID has no `-`.
    let named = text
        .strip_prefix(SECRET_PREFIX)
        .and_then(|rest| rest.split_once('-'))
        .filter(|(secret, _)| {
            trellis_protocol::model::parse_id(secret, &[IdKind::EnrollmentSecret]).is_ok()
        })
        .map(|(secret, _)| secret.to_owned());
    let Some(named) = named else {
        return Ok(Err(Refusal::Unknown));
    };
    let hash = URL_SAFE_NO_PAD.encode(Sha256::digest(text.as_bytes()));
    let key_id = input.identity_key_id.to_string();
    store
        .transaction("service_enroll", |tx| {
            let input = input.clone();
            let named = named.clone();
            let hash = hash.clone();
            let key_id = key_id.clone();
            Box::pin(async move {
                type SecretRow = (
                    String,
                    String,
                    String,
                    Option<i64>,
                    Option<i64>,
                    Option<i64>,
                    bool,
                    Option<i64>,
                );
                let secret: Option<SecretRow> = sqlx::query_as(
                    "SELECT secret_id, tenant_id, deployment_id, expires_at, max_instances, \
                            enrollments_per_hour, current_build_only, revoked_at \
                     FROM trellis_platform.enrollment_secrets \
                     WHERE secret_hash = $1 \
                       AND kind = 'service'",
                )
                .bind(&hash)
                .fetch_optional(tx.conn())
                .await?;
                let Some((
                    secret,
                    tenant_id,
                    deployment,
                    expires,
                    cap,
                    rate,
                    current_only,
                    revoked,
                )) = secret.filter(|secret| secret.0 == named)
                else {
                    return Ok(Err(Refusal::Unknown));
                };
                let cap = cap.unwrap_or(20);
                let rate = rate.unwrap_or(100);
                // A retry for a key this secret already enrolled gets its instance
                // back before any limit is checked, so a lost response is recoverable.
                let known: Option<(String, Option<String>, Option<String>, String)> =
                    sqlx::query_as(
                        "SELECT instance_id, enrollment_secret_id, identity_state, title \
                     FROM trellis_platform.instances \
                     WHERE identity_key_id = $1",
                    )
                    .bind(&key_id)
                    .fetch_optional(tx.conn())
                    .await?;
                if let Some((instance, enrolled_by, state, title)) = known {
                    if enrolled_by.as_deref() == Some(secret.as_str())
                        && state.as_deref() == Some("active")
                    {
                        return Ok(Ok(AuthServiceEnrollmentResponse {
                            instance_id: ulid(&instance)?,
                            deployment_id: ulid(&deployment)?,
                            title: title.into(),
                            extra: Default::default(),
                        }));
                    }
                    return Ok(Err(Refusal::KeyInUse));
                }
                let elsewhere: bool = sqlx::query_scalar(
                    "SELECT EXISTS( \
                         SELECT 1 FROM trellis_platform.identity_tombstones \
                         WHERE identity_key_id = $1 \
                     ) OR EXISTS( \
                         SELECT 1 FROM trellis_platform.service_claims \
                         WHERE identity_key_id = $1 \
                     )",
                )
                .bind(&key_id)
                .fetch_one(tx.conn())
                .await?;
                if elsewhere {
                    return Ok(Err(Refusal::KeyInUse));
                }
                let refusal_payload = |reason: &'static str| {
                    json!({
                        "reason": reason,
                        "secretId": secret,
                        "deploymentId": deployment,
                        "participantId": input.participant_id,
                        "participantDigest": input.participant_digest.as_str(),
                        "title": input.title.as_str(),
                    })
                };
                if revoked.is_some() {
                    audit(
                        tx,
                        Some(&tenant_id),
                        None,
                        "instance.enrollmentRefused",
                        &secret,
                        &refusal_payload("revoked"),
                        now,
                    )
                    .await?;
                    return Ok(Err(Refusal::Refused("revoked")));
                }
                if expires.is_some_and(|expires| expires <= now) {
                    audit(
                        tx,
                        Some(&tenant_id),
                        None,
                        "instance.enrollmentRefused",
                        &secret,
                        &refusal_payload("expired"),
                        now,
                    )
                    .await?;
                    return Ok(Err(Refusal::Refused("expired")));
                }
                let recent: i64 = sqlx::query_scalar(
                    "SELECT COUNT(*) \
                     FROM trellis_platform.instances \
                     WHERE enrollment_secret_id = $1 \
                       AND created_at > $2",
                )
                .bind(&secret)
                .bind(now - 3600)
                .fetch_one(tx.conn())
                .await?;
                if recent >= rate {
                    audit(
                        tx,
                        Some(&tenant_id),
                        None,
                        "instance.enrollmentRefused",
                        &secret,
                        &refusal_payload("rate_limited"),
                        now,
                    )
                    .await?;
                    return Ok(Err(Refusal::Refused("rate_limited")));
                }
                let target: Option<(String, String, Option<i64>, Option<i64>)> = sqlx::query_as(
                    "SELECT state, participant_id, expires_at, binding_installed_revision \
                     FROM trellis_platform.deployments \
                     WHERE deployment_id = $1",
                )
                .bind(&deployment)
                .fetch_optional(tx.conn())
                .await?;
                let Some((state, participant, deployment_expiry, binding_rev)) = target else {
                    audit(
                        tx,
                        Some(&tenant_id),
                        None,
                        "instance.enrollmentRefused",
                        &secret,
                        &refusal_payload("deployment_disabled"),
                        now,
                    )
                    .await?;
                    return Ok(Err(Refusal::Refused("deployment_disabled")));
                };
                if state != "active" || deployment_expiry.is_some_and(|expiry| expiry <= now) {
                    audit(
                        tx,
                        Some(&tenant_id),
                        None,
                        "instance.enrollmentRefused",
                        &secret,
                        &refusal_payload("deployment_disabled"),
                        now,
                    )
                    .await?;
                    return Ok(Err(Refusal::Refused("deployment_disabled")));
                }
                if participant != input.participant_id {
                    audit(
                        tx,
                        Some(&tenant_id),
                        None,
                        "instance.enrollmentRefused",
                        &secret,
                        &refusal_payload("participant_mismatch"),
                        now,
                    )
                    .await?;
                    return Ok(Err(Refusal::Refused("participant_mismatch")));
                }
                if current_only {
                    let installed: Option<String> = sqlx::query_scalar(
                        "SELECT participant_digest \
                         FROM trellis_platform.installed_participants \
                         WHERE tenant_id = $1 \
                           AND participant_id = $2 \
                           AND revision = $3",
                    )
                    .bind(&tenant_id)
                    .bind(&participant)
                    .bind(binding_rev)
                    .fetch_optional(tx.conn())
                    .await?;
                    if installed.as_deref() != Some(input.participant_digest.as_str()) {
                        audit(
                            tx,
                            Some(&tenant_id),
                            None,
                            "instance.enrollmentRefused",
                            &secret,
                            &refusal_payload("build_mismatch"),
                            now,
                        )
                        .await?;
                        return Ok(Err(Refusal::Refused("build_mismatch")));
                    }
                }
                // The cap is checked, and a slot made, in the transaction that creates
                // the instance, so two enrollments cannot both take the last slot.
                let live: i64 = sqlx::query_scalar(
                    "SELECT COUNT(*) \
                     FROM trellis_platform.instances \
                     WHERE enrollment_secret_id = $1 \
                       AND state IN ('active', 'disabled')",
                )
                .bind(&secret)
                .fetch_one(tx.conn())
                .await?;
                // A cap lowered below the roster admits nothing until the roster
                // drains to it; at the cap a new key replaces one offline instance.
                if live > cap {
                    audit(
                        tx,
                        Some(&tenant_id),
                        None,
                        "instance.enrollmentRefused",
                        &secret,
                        &refusal_payload("instance_limit"),
                        now,
                    )
                    .await?;
                    return Ok(Err(Refusal::Refused("instance_limit")));
                }
                if live == cap {
                    let policy = load_tenant_policy(tx.conn(), &tenant_id).await?;
                    let grace = i64::from(policy.first_connect_grace);
                    // The instance offline longest, never one that is connected or one
                    // enrolled within the grace period that has not connected yet.
                    let replaceable: Option<String> = sqlx::query_scalar(
                        "SELECT i.instance_id \
                         FROM trellis_platform.instances i \
                         WHERE i.enrollment_secret_id = $1 \
                           AND i.state IN ('active', 'disabled') \
                           AND NOT EXISTS( \
                               SELECT 1 \
                               FROM trellis_platform.attachments a \
                               JOIN trellis_platform.authorization_sessions s \
                                 ON s.authorization_session_id = a.authorization_session_id \
                               WHERE s.principal_id = i.principal_id \
                                 AND a.state IN ('pending', 'admitted') \
                           ) \
                           AND NOT (i.last_seen_at IS NULL AND i.created_at > $2) \
                         ORDER BY COALESCE(i.last_seen_at, i.created_at), i.instance_id \
                         LIMIT 1",
                    )
                    .bind(&secret)
                    .bind(now - grace)
                    .fetch_optional(tx.conn())
                    .await?;
                    let Some(replaced) = replaceable else {
                        audit(
                            tx,
                            Some(&tenant_id),
                            None,
                            "instance.enrollmentRefused",
                            &secret,
                            &refusal_payload("instance_limit"),
                            now,
                        )
                        .await?;
                        return Ok(Err(Refusal::Refused("instance_limit")));
                    };
                    retire_in(tx, &replaced, "replaced", now).await?;
                }
                let created = PostgresAuthorizationStore::provision_instance_in_transaction(
                    tx,
                    &deployment,
                    Some(input.identity_public_key.as_str()),
                    input.title.trim(),
                    None,
                    now,
                )
                .await?;
                sqlx::query(
                    "UPDATE trellis_platform.instances \
                     SET enrollment_secret_id = $2 \
                     WHERE instance_id = $1",
                )
                .bind(&created.instance_id)
                .bind(&secret)
                .execute(tx.conn())
                .await?;
                let retire_own =
                    super::policy::capability(tx.conn(), RETIRE_OWN_CAPABILITY).await?;
                let cap_gen = i64::try_from(retire_own.identity_generation.get())
                    .map_err(|_| AuthError::Unavailable)?;
                sqlx::query(
                    "INSERT INTO trellis_platform.direct_capabilities ( \
                         grant_id, tenant_id, principal_id, capability_tenant_id, \
                         capability_id, capability_generation, revision, expires_at, created_at \
                     ) \
                     VALUES ($1, $2, $3, $4, $5, $6, 1, $7, $8) \
                     ON CONFLICT ( \
                         tenant_id, principal_id, capability_tenant_id, \
                         capability_id, capability_generation \
                     ) DO NOTHING",
                )
                .bind(IdKind::Grant.generate())
                .bind(&tenant_id)
                .bind(&created.principal_id)
                .bind(SYSTEM_TENANT_ID)
                .bind(RETIRE_OWN_CAPABILITY)
                .bind(cap_gen)
                .bind(deployment_expiry)
                .bind(now)
                .execute(tx.conn())
                .await?;
                sqlx::query(
                    "UPDATE trellis_platform.enrollment_secrets \
                     SET last_used_at = $2 \
                     WHERE secret_id = $1",
                )
                .bind(&secret)
                .bind(now)
                .execute(tx.conn())
                .await?;
                audit(
                    tx,
                    Some(&tenant_id),
                    None,
                    "instance.enrolled",
                    &created.instance_id,
                    &json!({
                        "deploymentId": deployment,
                        "instanceId": created.instance_id,
                        "secretId": secret,
                        "identityKeyId": key_id,
                        "title": input.title.trim(),
                    }),
                    now,
                )
                .await?;
                Ok(Ok(AuthServiceEnrollmentResponse {
                    instance_id: ulid(&created.instance_id)?,
                    deployment_id: ulid(&deployment)?,
                    title: input.title.trim().to_owned().into(),
                    extra: Default::default(),
                }))
            })
        })
        .await
}

/// `POST /auth/service/identity`: tell the process holding a key what became
/// of it, so a key-file host can tell a removal from a retirement.
pub(super) async fn http_identity_status(
    axum::extract::State(engine): axum::extract::State<Arc<OAuthEngine>>,
    axum::Json(body): axum::Json<Value>,
) -> axum::response::Response {
    use axum::{http::StatusCode, response::IntoResponse};
    let store = Arc::clone(&engine.server.store().authority);
    let now = crate::clock::unix_now();
    let status = identity_status(&store, body, now).await;
    let refuse = |status: StatusCode, code: &str| {
        (status, axum::Json(json!({"error": {"code": code}}))).into_response()
    };
    match status {
        Ok(Ok(state)) => axum::Json(AuthServiceIdentityStatusResponse {
            state,
            extra: Default::default(),
        })
        .into_response(),
        Ok(Err(Refusal::Clock)) => refuse(StatusCode::BAD_REQUEST, "clock_skew"),
        Ok(Err(_)) => refuse(StatusCode::BAD_REQUEST, "invalid_request"),
        Err(cause) => {
            crate::http_failure::record("could not read the service identity's status", cause);
            let reference = crate::http_failure::reference("unavailable");
            (
                StatusCode::SERVICE_UNAVAILABLE,
                axum::Json(json!({"error": {"code": "unavailable", "reference": reference}})),
            )
                .into_response()
        }
    }
}

async fn identity_status(
    store: &PostgresAuthorizationStore,
    body: Value,
    now: i64,
) -> Result<Result<AuthServiceIdentityState, Refusal>, AuthError> {
    let Ok(input) = serde_json::from_value::<AuthServiceIdentityStatusRequest>(body.clone()) else {
        return Ok(Err(Refusal::Invalid));
    };
    if !input.extra.is_empty() || !input.proof.extra.is_empty() {
        return Ok(Err(Refusal::Invalid));
    }
    if let Err(refusal) = verify_signed(
        store,
        &body,
        &input.identity_public_key,
        &input.identity_key_id,
        true,
        now,
    ) {
        return Ok(Err(refusal));
    }
    let key = input.identity_key_id.to_string();
    let mut conn = store.pool().acquire().await?;
    let current: Option<(Option<String>, String, String, String)> = sqlx::query_as(
        "SELECT i.identity_state, i.state, d.state, p.state \
         FROM trellis_platform.instances i \
         JOIN trellis_platform.deployments d ON d.deployment_id = i.deployment_id \
         JOIN trellis_platform.principals p ON p.principal_id = i.principal_id \
         WHERE i.identity_key_id = $1 \
           AND i.kind = 'service'",
    )
    .bind(&key)
    .fetch_optional(&mut *conn)
    .await?;
    if let Some((key_state, instance, deployment, principal)) = current {
        return Ok(Ok(match () {
            () if instance == "retired" => AuthServiceIdentityState::Retired,
            () if key_state.as_deref() != Some("active")
                || instance == "revoked"
                || deployment == "revoked" =>
            {
                AuthServiceIdentityState::Removed
            }
            () if instance == "active" && deployment == "active" && principal == "active" => {
                AuthServiceIdentityState::Active
            }
            () => AuthServiceIdentityState::Disabled,
        }));
    }
    let outcome: Option<String> = sqlx::query_scalar(
        "SELECT outcome \
         FROM trellis_platform.identity_tombstones \
         WHERE identity_key_id = $1 \
           AND kind = 'service'",
    )
    .bind(&key)
    .fetch_optional(&mut *conn)
    .await?;
    Ok(Ok(match outcome.as_deref() {
        Some("removed") => AuthServiceIdentityState::Removed,
        Some(_) => AuthServiceIdentityState::Retired,
        None => AuthServiceIdentityState::Unregistered,
    }))
}

impl PostgresAuthorizationStore {
    /// Retire service instances that stayed offline past their deployment's
    /// retirement period. Instances of a disabled deployment are skipped, and
    /// a re-enabled deployment's instances count from when it was enabled.
    /// Nothing is retired before `quiet_until`, so after Auth restarts the
    /// processes that were connected have time to come back. Returns how many
    /// were retired.
    pub(crate) async fn retire_offline_instances(
        &self,
        now: i64,
        quiet_until: i64,
    ) -> Result<usize, AuthError> {
        if now < quiet_until {
            return Ok(0);
        }
        self.transaction("retire_offline_instances", |tx| {
            Box::pin(async move {
                let due: Vec<String> = sqlx::query_scalar(
                    "SELECT i.instance_id \
                 FROM trellis_platform.instances i \
                 JOIN trellis_platform.deployments d ON d.deployment_id = i.deployment_id \
                 JOIN trellis_platform.tenants t ON t.tenant_id = d.tenant_id \
                 WHERE i.state IN ('active', 'disabled') \
                   AND d.state = 'active' \
                   AND d.participant_kind = 'service' \
                   AND COALESCE( \
                       (d.instance_policy_json->>'retireOffline')::boolean, \
                       (t.instance_policy_json->>'retireOffline')::boolean, \
                       TRUE \
                   ) = TRUE \
                   AND ( \
                       i.enrollment_secret_id IS NOT NULL \
                       OR COALESCE( \
                           (d.instance_policy_json->>'retireProvisioned')::boolean, \
                           (t.instance_policy_json->>'retireProvisioned')::boolean, \
                           FALSE \
                       ) = TRUE \
                   ) \
                   AND GREATEST(COALESCE(i.last_seen_at, i.created_at), COALESCE(d.enabled_at, 0)) \
                       <= $1 - COALESCE( \
                           (d.instance_policy_json->>'retireOfflineAfter')::bigint, \
                           (t.instance_policy_json->>'retireOfflineAfter')::bigint, \
                           86400 \
                       ) \
                   AND NOT EXISTS( \
                       SELECT 1 \
                       FROM trellis_platform.attachments a \
                       JOIN trellis_platform.authorization_sessions s \
                         ON s.authorization_session_id = a.authorization_session_id \
                       WHERE s.principal_id = i.principal_id \
                         AND a.state IN ('pending', 'admitted') \
                   ) \
                 ORDER BY i.instance_id \
                 LIMIT $2",
                )
                .bind(now)
                .bind(BATCH)
                .fetch_all(tx.conn())
                .await?;
                for instance in &due {
                    retire_in(tx, instance, "offline", now).await?;
                }
                Ok(due.len())
            })
        })
        .await
    }

    /// Delete the rows of service instances retired or removed longer ago than
    /// the installation keeps them, with their identity keys and settings
    /// overrides. Each key keeps its tombstone and the principal row stays.
    /// Returns how many instances were deleted.
    pub(crate) async fn clean_ended_instances(&self, now: i64) -> Result<usize, AuthError> {
        self.transaction("clean_ended_instances", |tx| Box::pin(async move {
            let ended: Vec<(String, String)> = sqlx::query_as(
                "SELECT i.instance_id, i.state \
                 FROM trellis_platform.instances i \
                 JOIN trellis_platform.deployments d ON d.deployment_id = i.deployment_id \
                 JOIN trellis_platform.tenants t ON t.tenant_id = d.tenant_id \
                 WHERE d.participant_kind = 'service' \
                   AND ( \
                       (i.state = 'retired' AND i.retired_at <= $1 - COALESCE((t.instance_policy_json->>'retiredRecordDays')::bigint, 30) * 86400) \
                       OR (i.state = 'revoked' AND i.updated_at <= $1 - COALESCE((t.instance_policy_json->>'retiredRecordDays')::bigint, 30) * 86400) \
                   ) \
                 ORDER BY i.instance_id \
                 LIMIT $2",
            )
            .bind(now)
            .bind(BATCH)
            .fetch_all(tx.conn())
            .await?;
            for (instance, state) in &ended {
                let outcome = if state == "retired" {
                    "retired"
                } else {
                    "removed"
                };
                tombstone(tx.conn(), instance, outcome, now).await?;
                sqlx::query("DELETE FROM trellis_platform.instances WHERE instance_id = $1")
                    .bind(instance)
                    .execute(tx.conn())
                    .await?;
            }
            Ok(ended.len())
        }))
        .await
    }
}

/// Record that one of `principal`'s connections was admitted or closed, for
/// the offline retirement clock.
pub(super) async fn seen(
    conn: &mut PgConnection,
    session: &str,
    now: i64,
) -> Result<(), AuthError> {
    sqlx::query(
        "UPDATE trellis_platform.instances \
         SET last_seen_at = $2 \
         WHERE (last_seen_at IS NULL OR last_seen_at < $2) AND principal_id = ( \
             SELECT principal_id \
             FROM trellis_platform.authorization_sessions \
             WHERE authorization_session_id = $1 \
         )",
    )
    .bind(session)
    .bind(now)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

#[cfg(test)]
#[path = "instances_tests.rs"]
mod tests;
