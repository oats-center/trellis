//! Device enrollment and companion association share Auth's authoritative PostgreSQL store.

use std::sync::Arc;

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use sqlx::PgConnection;
use trellis_protocol::model::IdKind;
use trellis_runtime_apis::__types::trellis::AuthDeviceEnrollmentRequest;
use trellis_runtime_apis::types::*;

use super::super::postgres::{
    changed_since, digest, timestamp, AuthError, Mutation, PostgresAuthorizationStore,
};
use super::super::rpc::{requested_id, DEPLOYMENT_KINDS, INSTANCE_KINDS};
use super::super::Administration;
use super::{OAuthEngine, OAuthStorage};

pub(crate) fn register_rpc<P: trellis_rs::generated::ParticipantDescriptor>(
    provider: &mut trellis_runtime_apis::apis::trellis_auth_v1::Provider<'_, P>,
    store: Arc<PostgresAuthorizationStore>,
    operational: async_nats::Client,
) {
    use super::super::rpc::{caller, mutation, rpc_error};
    let get = store.clone();
    provider.register_devices_reviews_get(move |context, input| {
        let store = get.clone();
        async move {
            caller(&context, None).map_err(rpc_error)?;
            let review_id = requested_id(&input.review_id, &[IdKind::Review]).map_err(rpc_error)?;
            let code = input.confirmation_code.clone();
            store
                .transaction("rpc_devices_reviews_get", |tx| {
                    let review_id = review_id.clone();
                    let code = code.clone();
                    Box::pin(async move {
                        confirm(tx.conn(), &review_id, &code).await?;
                        Ok(AuthDeviceReviewResponse {
                            review: read_review(tx.conn(), &review_id).await?,
                            extra: Default::default(),
                        })
                    })
                })
                .await
                .map_err(rpc_error)
        }
    });
    let list = store.clone();
    provider.register_devices_reviews_list(move |context, input| {
        let store = list.clone();
        async move {
            let actor =
                caller(&context, Some(Administration::ManagePrincipals)).map_err(rpc_error)?;
            let limit = input
                .page
                .as_ref()
                .and_then(|page| page.limit)
                .unwrap_or(50);
            if !(1..=200).contains(&limit) {
                return Err(rpc_error(AuthError::Denied));
            }
            let cursor = input
                .page
                .as_ref()
                .and_then(|page| page.cursor.as_deref())
                .unwrap_or("")
                .to_owned();
            store
                .transaction("rpc_devices_reviews_list", |tx| {
                    let actor = actor.clone();
                    let cursor = cursor.clone();
                    Box::pin(async move {
                        PostgresAuthorizationStore::require_administration(
                            tx.conn(),
                            &actor,
                            Administration::ManagePrincipals,
                        )
                        .await?;
                        let mut ids: Vec<String> = sqlx::query_scalar(
                            "SELECT review_id FROM trellis_platform.device_activation_reviews \
                             WHERE review_id > $1 ORDER BY review_id LIMIT $2",
                        )
                        .bind(&cursor)
                        .bind(i64::from(limit) + 1)
                        .fetch_all(tx.conn())
                        .await?;
                        let next_cursor =
                            (ids.len() > limit as usize).then(|| ids[limit as usize - 1].clone());
                        ids.truncate(limit as usize);
                        let mut items = Vec::with_capacity(ids.len());
                        for id in &ids {
                            items.push(read_review(tx.conn(), id).await?);
                        }
                        Ok(trellis_runtime_apis::__types::CursorPage {
                            items,
                            page: trellis_runtime_apis::__types::CursorPageInfo { next_cursor },
                        })
                    })
                })
                .await
                .map_err(rpc_error)
        }
    });
    let decisions = store.clone();
    provider.register_devices_reviews_decide(move |context, input| {
        let store = decisions.clone();
        let operational = operational.clone();
        async move {
            let identity = mutation(
                &context,
                &input.idempotency_key,
                Some(Administration::ManagePrincipals),
                &input,
            )
            .map_err(rpc_error)?;
            let response = decide(&store, &identity, &input, crate::clock::unix_now())
                .await
                .map_err(rpc_error)?;
            if response.review.state == AuthDeviceReviewState::Approved {
                super::super::resources::prepare_for_instance(
                    &store,
                    &operational,
                    &response.review.deployment_id.to_string(),
                    crate::clock::unix_now(),
                )
                .await
                .map_err(rpc_error)?;
            }
            Ok(response)
        }
    });
    let associations = store.clone();
    provider.register_device_companions_attach(move |context, input| {
        let store = associations.clone();
        async move {
            let identity =
                mutation(&context, &input.idempotency_key, None, &input).map_err(rpc_error)?;
            let verified = context
                .request()
                .verified_request()
                .ok_or_else(|| rpc_error(AuthError::Denied))?
                .caller()
                .clone();
            attach(
                &store,
                &identity,
                &verified,
                &input,
                crate::clock::unix_now(),
            )
            .await
            .map_err(rpc_error)
        }
    });
    provider.register_device_companions_revoke(move |context, input| {
        let store = store.clone();
        async move {
            let identity =
                mutation(&context, &input.idempotency_key, None, &input).map_err(rpc_error)?;
            let delegated_admin = caller(&context, Some(Administration::ManagePrincipals)).is_ok();
            revoke(
                &store,
                &identity,
                delegated_admin,
                &input,
                crate::clock::unix_now(),
            )
            .await
            .map_err(rpc_error)
        }
    });
}

async fn confirm(conn: &mut PgConnection, review: &str, code: &str) -> Result<(), AuthError> {
    let expected: Option<Option<String>> = sqlx::query_scalar(
        "SELECT payload_json->>'confirmationHash' \
         FROM trellis_platform.device_activation_reviews \
         WHERE review_id = $1",
    )
    .bind(review)
    .fetch_optional(conn)
    .await?;
    let expected = expected
        .flatten()
        .ok_or_else(|| AuthError::NotFound(format!("no device activation {review}")))?;
    if expected != digest(&code)? {
        return Err(AuthError::Denied);
    }
    Ok(())
}

async fn read_review(conn: &mut PgConnection, review: &str) -> Result<AuthDeviceReview, AuthError> {
    type Row = (String, String, String, i64, i64, Value);
    let row: Option<Row> = sqlx::query_as(
        "SELECT instance_id, deployment_id, state, expires_at, version, payload_json \
         FROM trellis_platform.device_activation_reviews \
         WHERE review_id = $1",
    )
    .bind(review)
    .fetch_optional(&mut *conn)
    .await?;
    let (instance, deployment, state, expires, revision, payload) =
        row.ok_or_else(|| AuthError::NotFound(format!("no device activation {review}")))?;
    let client = format!("trellis.device.{deployment}.companion");
    let request: Option<String> = sqlx::query_scalar(
        "SELECT metadata_json->'trellis_companion'->>'requestId' \
         FROM trellis_platform.oauth_clients \
         WHERE client_id = $1 AND state = 'active'",
    )
    .bind(&client)
    .fetch_optional(&mut *conn)
    .await?
    .flatten();
    let required = match &request {
        Some(_) => Some(companion_required(conn, &deployment).await?),
        None => None,
    };
    let state = if state == "pending" && expires <= crate::clock::unix_now() {
        "expired"
    } else {
        &state
    };
    Ok(serde_json::from_value(json!({
        "reviewId": review,
        "instanceId": instance,
        "deploymentId": deployment,
        "participantId": payload["participantId"],
        "state": state,
        "expiresAt": timestamp(expires)?,
        "revision": revision.to_string(),
        "companionClientId": request.as_ref().map(|_| &client),
        "companionRequestId": request,
        "companionRequired": required
    }))?)
}

async fn companion_required(conn: &mut PgConnection, deployment: &str) -> Result<bool, AuthError> {
    let required: bool = sqlx::query_scalar(
        "SELECT p.companion_required \
         FROM trellis_platform.deployments d \
         JOIN trellis_platform.installed_participants p \
           ON p.tenant_id = d.tenant_id \
          AND p.participant_id = d.participant_id \
          AND p.revision = d.binding_installed_revision \
         WHERE d.deployment_id = $1",
    )
    .bind(deployment)
    .fetch_one(conn)
    .await?;
    Ok(required)
}

async fn decide(
    store: &PostgresAuthorizationStore,
    identity: &Mutation,
    input: &AuthDeviceReviewDecideRequest,
    now: i64,
) -> Result<AuthDeviceReviewResponse, AuthError> {
    store
        .mutate("rpc.devices.reviews.decide", identity, input, now, |tx| {
            let actor = identity.actor.clone();
            let input = input.clone();
            Box::pin(async move {
                PostgresAuthorizationStore::require_administration(
                    tx.conn(),
                    &actor,
                    Administration::ManagePrincipals,
                )
                .await?;
                let id = requested_id(&input.review_id, &[IdKind::Review])?;
                confirm(tx.conn(), &id, &input.confirmation_code).await?;
                let review = read_review(tx.conn(), &id).await?;
                if review.state != AuthDeviceReviewState::Pending {
                    return Err(AuthError::Invalid(format!(
                        "device activation {id} is already {}",
                        review.state.as_str()
                    )));
                }
                if review.revision != input.expected_revision {
                    return Err(changed_since(
                        &format!("device activation {id}"),
                        input.expected_revision.0 .0,
                    ));
                }
                let current: bool = sqlx::query_scalar(
                    "SELECT EXISTS( \
                        SELECT 1 FROM trellis_platform.device_activation_reviews r \
                        JOIN trellis_platform.instances i USING (instance_id) \
                        JOIN trellis_platform.deployments d ON d.deployment_id = i.deployment_id \
                        JOIN trellis_platform.principals p ON p.principal_id = i.principal_id \
                        WHERE r.review_id = $1 \
                          AND i.installed_revision = d.binding_installed_revision \
                          AND i.installed_revision = (r.payload_json->>'installedRevision')::BIGINT \
                          AND i.state IN ('active', 'disabled') \
                          AND i.device_state IN ('pending', 'active') \
                          AND p.state = 'active' \
                          AND d.state = 'active' \
                          AND (d.expires_at IS NULL OR d.expires_at > $2) \
                    )",
                )
                .bind(&id)
                .bind(now)
                .fetch_one(tx.conn())
                .await?;
                if !current {
                    return Err(AuthError::Invalid(format!(
                        "device activation {id} can't be decided any more: the device, its \
                        deployment or its sign-in changed since it asked; ask the device to start again"
                    )));
                }
                let state = match input.decision {
                    AuthDecision::Approved => "approved",
                    AuthDecision::Declined => "rejected",
                    _ => return Err(AuthError::Denied),
                };
                sqlx::query(
                    "UPDATE trellis_platform.device_activation_reviews \
                     SET state = $2, decided_at = $3, decided_by = $4, version = version + 1 \
                     WHERE review_id = $1 AND state = 'pending'",
                )
                .bind(&id)
                .bind(state)
                .bind(now)
                .bind(&actor)
                .execute(tx.conn())
                .await?;
                if state == "approved" {
                    let instance_id = review.instance_id.to_string();
                    sqlx::query(
                        "UPDATE trellis_platform.instances \
                         SET state = 'active', device_state = 'active', \
                             version = version + 1, updated_at = $2 \
                         WHERE instance_id = $1",
                    )
                    .bind(&instance_id)
                    .bind(now)
                    .execute(tx.conn())
                    .await?;
                    // The device may be its deployment's first active instance,
                    // which makes the APIs it provides reachable. Callers already
                    // connected renew on the notice instead of at their schedule.
                    let deployment: String = sqlx::query_scalar(
                        "SELECT deployment_id FROM trellis_platform.instances WHERE instance_id = $1",
                    )
                    .bind(&instance_id)
                    .fetch_one(tx.conn())
                    .await?;
                    super::super::deployments::announce_providers(tx, &deployment, now).await?;
                }
                Ok(AuthDeviceReviewResponse {
                    review: read_review(tx.conn(), &id).await?,
                    extra: Default::default(),
                })
            })
        })
        .await
}

async fn attach(
    store: &PostgresAuthorizationStore,
    identity: &Mutation,
    caller: &trellis_protocol::AuthenticatedCaller,
    input: &AuthDeviceCompanionAttachRequest,
    now: i64,
) -> Result<AuthDeviceCompanion, AuthError> {
    let grant = caller.oauth_grant_id.as_ref().ok_or(AuthError::Denied)?;
    store
        .mutate("rpc.deviceCompanions.attach", identity, input, now, |tx| {
            let grant = grant.clone();
            let actor = identity.actor.clone();
            let input = input.clone();
            Box::pin(async move {
                let review_id = requested_id(&input.review_id, &[IdKind::Review])?;
                confirm(tx.conn(), &review_id, &input.confirmation_code).await?;
                let review = read_review(tx.conn(), &review_id).await?;
                if review.state != AuthDeviceReviewState::Approved {
                    return Err(AuthError::Invalid(format!(
                        "device activation {review_id} is {}; only an approved activation can be \
                        attached",
                        review.state.as_str()
                    )));
                }
                if review.revision != input.expected_revision {
                    return Err(changed_since(
                        &format!("device activation {review_id}"),
                        input.expected_revision.0 .0,
                    ));
                }
                let instance = review.instance_id.to_string();
                let client = review
                    .companion_client_id
                    .as_ref()
                    .ok_or(AuthError::Denied)?;
                let request = review
                    .companion_request_id
                    .as_ref()
                    .ok_or(AuthError::Denied)?;
                let live: bool = sqlx::query_scalar(
                    "SELECT EXISTS( \
                        SELECT 1 FROM trellis_platform.device_activation_reviews r \
                        JOIN trellis_platform.instances i USING (instance_id) \
                        JOIN trellis_platform.deployments d ON d.deployment_id = i.deployment_id \
                        WHERE r.review_id = $1 AND r.expires_at > $2 \
                          AND i.state = 'active' AND d.state = 'active' \
                          AND (d.expires_at IS NULL OR d.expires_at > $2) \
                          AND i.installed_revision = d.binding_installed_revision \
                          AND i.installed_revision = (r.payload_json->>'installedRevision')::BIGINT \
                    )",
                )
                .bind(&review_id)
                .bind(now)
                .fetch_one(tx.conn())
                .await?;
                if !live {
                    return Err(AuthError::Denied);
                }
                let grant_row: Option<(Value, Value, Value, i64)> = sqlx::query_as(
                    "SELECT g.required_capabilities_json, g.optional_capabilities_json, \
                            g.approved_capabilities_json, g.expires_at \
                     FROM trellis_platform.oauth_grants g \
                     JOIN trellis_platform.login_sessions l USING (login_session_id) \
                     JOIN trellis_platform.principals p ON p.principal_id = g.principal_id \
                     WHERE g.oauth_grant_id = $1 \
                       AND g.principal_id = $2 \
                       AND g.client_id = $3 AND g.binding_kind = 'native' \
                       AND g.revoked_at IS NULL AND g.expires_at > $4 \
                       AND l.revoked_at IS NULL AND l.expires_at > $4 \
                       AND p.state = 'active' \
                       AND EXISTS( \
                           SELECT 1 FROM trellis_platform.oauth_families f \
                           WHERE f.oauth_grant_id = g.oauth_grant_id \
                             AND f.revoked_at IS NULL AND f.expires_at > $4 \
                       )",
                )
                .bind(&grant)
                .bind(&actor)
                .bind(client.as_ref())
                .bind(now)
                .fetch_optional(tx.conn())
                .await?;
                let (required, optional, approved, expiry) = grant_row.ok_or(AuthError::Denied)?;
                validate_selection(
                    tx.conn(),
                    client.as_ref(),
                    &serde_json::from_value::<Vec<String>>(required)?,
                    &serde_json::from_value::<Vec<String>>(optional)?,
                )
                .await?;
                let current = super::super::policy::evaluate(
                    tx.conn(),
                    &super::super::Credential::OAuthGrant(grant.clone()),
                    now,
                )
                .await?;
                if !current.required_missing.is_empty() {
                    return Err(AuthError::RequiredMissing);
                }
                let old: Option<(Option<Value>, bool)> = sqlx::query_as(
                    "SELECT companion_json, companion_active \
                     FROM trellis_platform.instances WHERE instance_id = $1",
                )
                .bind(&instance)
                .fetch_optional(tx.conn())
                .await?;
                let (old_json, old_active) = old.ok_or(AuthError::Denied)?;
                if old_active {
                    return Err(AuthError::Invalid(format!(
                        "device instance {instance} already has a companion app"
                    )));
                }
                let revision = old_json
                    .as_ref()
                    .and_then(|v| v.get("revision").and_then(Value::as_u64))
                    .map_or(1, |r| r + 1);
                let companion_json = json!({
                    "required": review.companion_required.unwrap_or(false),
                    "companionRequestId": request,
                    "approvedCapabilities": approved,
                    "state": "active",
                    "expiresAt": expiry,
                    "revision": revision,
                });
                sqlx::query(
                    "UPDATE trellis_platform.instances \
                     SET companion_json = $2, companion_oauth_grant_id = $3, \
                         companion_active = TRUE, updated_at = $4, version = version + 1 \
                     WHERE instance_id = $1",
                )
                .bind(&instance)
                .bind(&companion_json)
                .bind(&grant)
                .bind(now)
                .execute(tx.conn())
                .await?;
                let updated = sqlx::query(
                    "UPDATE trellis_platform.device_activation_reviews \
                     SET activated_by_user_principal_id = $2, version = version + 1 \
                     WHERE review_id = $1 AND activated_by_user_principal_id IS NULL",
                )
                .bind(&review_id)
                .bind(&actor)
                .execute(tx.conn())
                .await?
                .rows_affected();
                if updated != 1 {
                    return Err(AuthError::Invalid(format!(
                        "device activation {review_id} is already attached"
                    )));
                }
                Ok(AuthDeviceCompanion {
                    instance_id: review.instance_id,
                    client_id: client.clone(),
                    request_id: request.clone(),
                    oauth_grant_id: grant.parse().map_err(|_| AuthError::Unavailable)?,
                    revision: AuthRevision(revision.into()),
                    extra: Default::default(),
                })
            })
        })
        .await
}

pub(in crate::platform::auth) async fn validate_selection(
    conn: &mut PgConnection,
    client: &str,
    required: &[String],
    optional: &[String],
) -> Result<(), AuthError> {
    let metadata: Option<Value> = sqlx::query_scalar(
        "SELECT metadata_json FROM trellis_platform.oauth_clients WHERE client_id = $1",
    )
    .bind(client)
    .fetch_optional(&mut *conn)
    .await?;
    let Some(metadata) = metadata else {
        // Only managed clients have Auth-owned companion bindings. A validated
        // CIMD client may request ordinary consent, never assert such a binding.
        let known: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM trellis_platform.cimd_clients WHERE client_id = $1)",
        )
        .bind(client)
        .fetch_one(conn)
        .await?;
        return if known {
            Ok(())
        } else {
            Err(AuthError::Denied)
        };
    };
    let Some(deployment) = metadata["trellis_companion"]["deploymentId"].as_str() else {
        return Ok(());
    };
    let row: Option<(String, String, Value)> = sqlx::query_as(
        "SELECT d.participant_id, p.projection_json, c.metadata_json \
         FROM trellis_platform.deployments d \
         JOIN trellis_platform.installed_participants p \
           ON p.tenant_id = d.tenant_id \
          AND p.participant_id = d.participant_id \
          AND p.revision = d.binding_installed_revision \
         JOIN trellis_platform.oauth_clients c ON c.client_id = $2 \
         WHERE d.deployment_id = $1 \
           AND d.state = 'active' \
           AND c.state = 'active' \
           AND (d.expires_at IS NULL OR d.expires_at > $3)",
    )
    .bind(deployment)
    .bind(client)
    .bind(crate::clock::unix_now())
    .fetch_optional(conn)
    .await?;
    let (participant, evidence, metadata) = row.ok_or(AuthError::Denied)?;
    let graph = trellis_idl::compile_evidence(serde_json::from_str(&evidence)?)
        .map_err(|_| AuthError::Denied)?;
    let companion = graph
        .packages()
        .values()
        .flat_map(|package| package.participants().values())
        .find(|value| value.identity().as_str() == participant)
        .and_then(|value| value.companion())
        .ok_or(AuthError::Denied)?;
    let request = graph
        .packages()
        .values()
        .find_map(|package| package.app_requests().get(&companion.request))
        .ok_or(AuthError::Denied)?;
    if metadata["trellis_companion"]["requestId"].as_str() != Some(companion.request.as_str())
        || request.kind() != trellis_idl::AppKind::Native
    {
        return Err(AuthError::Denied);
    }
    let mut expected = request
        .uses()
        .values()
        .flat_map(|selection| selection.required_capabilities.iter())
        .map(ToString::to_string)
        .collect::<std::collections::BTreeSet<_>>();
    if !request.states().is_empty() {
        expected.extend(
            [
                "trellis.state.v1:values.read",
                "trellis.state.v1:values.write",
                "trellis.state.v1:values.delete",
            ]
            .map(str::to_owned),
        );
    }
    let allowed = request
        .uses()
        .values()
        .flat_map(|selection| selection.optional_capabilities.iter())
        .map(ToString::to_string)
        .collect::<std::collections::BTreeSet<_>>();
    if required
        .iter()
        .cloned()
        .collect::<std::collections::BTreeSet<_>>()
        != expected
        || optional.iter().any(|id| !allowed.contains(id))
    {
        return Err(AuthError::Denied);
    }
    Ok(())
}

async fn revoke(
    store: &PostgresAuthorizationStore,
    identity: &Mutation,
    delegated_admin: bool,
    input: &AuthDeviceCompanionRevokeRequest,
    now: i64,
) -> Result<AuthMutationResult, AuthError> {
    store
        .mutate("rpc.deviceCompanions.revoke", identity, input, now, |tx| {
            let identity = identity.clone();
            let input = input.clone();
            Box::pin(async move {
                let instance = requested_id(&input.instance_id, INSTANCE_KINDS)?;
                let row: Option<(String, String, Option<Value>, Option<i64>)> = sqlx::query_as(
                    "SELECT i.companion_oauth_grant_id, g.principal_id, i.companion_json, g.revoked_at \
                     FROM trellis_platform.instances i \
                     JOIN trellis_platform.oauth_grants g \
                       ON g.oauth_grant_id = i.companion_oauth_grant_id \
                     WHERE i.instance_id = $1 AND i.companion_active = TRUE",
                )
                .bind(&instance)
                .fetch_optional(tx.conn())
                .await?;
                let (grant, owner, companion_json, revoked) = row.ok_or_else(|| {
                    AuthError::NotFound(format!("device instance {instance} has no companion app"))
                })?;
                if owner != identity.actor {
                    if !delegated_admin {
                        return Err(AuthError::Denied);
                    }
                    PostgresAuthorizationStore::require_administration(
                        tx.conn(),
                        &identity.actor,
                        Administration::ManagePrincipals,
                    )
                    .await?;
                }
                let revision = companion_json
                    .as_ref()
                    .and_then(|v| v.get("revision").and_then(Value::as_u64))
                    .unwrap_or(1);
                if revision != input.expected_revision.0 .0 {
                    return Err(changed_since(
                        &format!("companion app of device instance {instance}"),
                        input.expected_revision.0 .0,
                    ));
                }
                if revoked.is_none() {
                    let scope = super::super::EnforcementScope::Grant(grant);
                    let mutation = Mutation {
                        request_digest: digest(&scope)?,
                        ..identity.clone()
                    };
                    store
                        .revoke_root_in_transaction(tx, &mutation, &scope, now)
                        .await?;
                }
                let mut updated_json = companion_json.unwrap_or_else(|| json!({}));
                updated_json["state"] = json!("revoked");
                updated_json["revision"] = json!(revision + 1);
                sqlx::query(
                    "UPDATE trellis_platform.instances \
                     SET companion_json = $2, companion_active = FALSE, \
                         updated_at = $3, version = version + 1 \
                     WHERE instance_id = $1",
                )
                .bind(&instance)
                .bind(&updated_json)
                .bind(now)
                .execute(tx.conn())
                .await?;
                Ok(AuthMutationResult {
                    revision: AuthRevision((revision + 1).into()),
                    enforcement: None,
                    extra: Default::default(),
                })
            })
        })
        .await
}

pub(super) async fn http_enroll(
    axum::extract::State(engine): axum::extract::State<Arc<OAuthEngine>>,
    axum::Json(body): axum::Json<Value>,
) -> axum::response::Response {
    use axum::response::IntoResponse;
    let result = enroll(
        &engine.server.store().authority,
        body,
        crate::clock::unix_now(),
    )
    .await;
    match result {
        Ok(value) => axum::Json(value).into_response(),
        Err(cause @ (AuthError::Unavailable | AuthError::Storage(_) | AuthError::Broker(_))) => {
            crate::http_failure::record("could not enroll the device", cause);
            (
                axum::http::StatusCode::SERVICE_UNAVAILABLE,
                axum::Json(json!({"error": {
                    "code": "unavailable",
                    "reference": crate::http_failure::reference("unavailable"),
                }})),
            )
                .into_response()
        }
        _ => (
            axum::http::StatusCode::FORBIDDEN,
            axum::Json(json!({"error": {"code": "device_enrollment_denied"}})),
        )
            .into_response(),
    }
}

async fn enroll(
    store: &PostgresAuthorizationStore,
    mut body: Value,
    now: i64,
) -> Result<Value, AuthError> {
    let input: AuthDeviceEnrollmentRequest = serde_json::from_value(body.clone())?;
    if !input.extra.is_empty()
        || !input.proof.extra.is_empty()
        || !input.session_proof.extra.is_empty()
    {
        return Err(AuthError::Denied);
    }
    let identity = input.identity_public_key.as_ref().to_owned();
    let raw = URL_SAFE_NO_PAD
        .decode(&identity)
        .map_err(|_| AuthError::Denied)?;
    if URL_SAFE_NO_PAD.encode(Sha256::digest(&raw)) != input.identity_key_id.as_ref() {
        return Err(AuthError::Denied);
    }
    let request = body.as_object_mut().ok_or(AuthError::Denied)?;
    let proof = serde_json::from_value(request.remove("proof").ok_or(AuthError::Denied)?)?;
    let session_proof =
        serde_json::from_value(request.remove("sessionProof").ok_or(AuthError::Denied)?)?;
    let make = |request| {
        trellis_protocol::SessionProofInput::device_enrollment(
            trellis_protocol::DeviceEnrollmentSessionProofInput {
                origin: store.settings.oauth_issuer.clone(),
                unsigned_request: request,
            },
        )
        .map_err(|_| AuthError::Denied)
    };
    let policy =
        trellis_protocol::SessionProofPolicy::new(60_000, 5_000).map_err(|_| AuthError::Denied)?;
    trellis_protocol::verify_session_proof(
        &make(body.clone())?,
        &proof,
        &identity,
        now * 1000,
        policy,
    )
    .map_err(|_| AuthError::Denied)?;
    let mut session_body = body.clone();
    let session_raw = URL_SAFE_NO_PAD
        .decode(input.session_key.as_ref())
        .map_err(|_| AuthError::Denied)?;
    session_body["identityKeyId"] = URL_SAFE_NO_PAD.encode(Sha256::digest(session_raw)).into();
    trellis_protocol::verify_session_proof(
        &make(session_body)?,
        &session_proof,
        input.session_key.as_ref(),
        now * 1000,
        policy,
    )
    .map_err(|_| AuthError::Denied)?;
    let attempt = digest(&(
        input.identity_key_id.as_ref(),
        input.challenge_digest.as_ref(),
        &input.participant_id,
    ))?;
    let oauth_issuer = store.settings.oauth_issuer.clone();
    store
        .transaction("device_enroll", |tx| {
            let input = input.clone();
            let identity = identity.clone();
            let attempt = attempt.clone();
            let oauth_issuer = oauth_issuer.clone();
            Box::pin(async move {
                let known: Option<String> = sqlx::query_scalar(
                    "SELECT instance_id FROM trellis_platform.instances \
                     WHERE identity_key_id = $1 AND identity_state = 'active'",
                )
                .bind(input.identity_key_id.as_ref())
                .fetch_optional(tx.conn())
                .await?;
                let instance = match known {
                    Some(instance) => instance,
                    None => {
                        let secret = input
                            .provisioning_secret
                            .as_ref()
                            .ok_or(AuthError::Denied)?;
                        let secret_hash = URL_SAFE_NO_PAD.encode(Sha256::digest(secret.as_bytes()));
                        let secret_row: Option<(String, Option<String>)> = sqlx::query_as(
                            "SELECT secret_id, instance_id \
                             FROM trellis_platform.enrollment_secrets \
                             WHERE secret_hash = $1 AND kind = 'device' \
                               AND state = 'pending' AND expires_at > $2",
                        )
                        .bind(&secret_hash)
                        .bind(now)
                        .fetch_optional(tx.conn())
                        .await?;
                        let (secret_id, Some(instance)) =
                            secret_row.ok_or(AuthError::Denied)?
                        else {
                            return Err(AuthError::Denied);
                        };
                        let participant: Option<String> = sqlx::query_scalar(
                            "SELECT d.participant_id \
                             FROM trellis_platform.instances i \
                             JOIN trellis_platform.deployments d USING (deployment_id) \
                             WHERE i.instance_id = $1 \
                               AND i.kind = 'device' \
                               AND i.device_state = 'pending' \
                               AND d.state = 'active' \
                               AND (d.expires_at IS NULL OR d.expires_at > $2)",
                        )
                        .bind(&instance)
                        .bind(now)
                        .fetch_optional(tx.conn())
                        .await?;
                        let participant = participant.ok_or(AuthError::Denied)?;
                        if participant != input.participant_id {
                            return Err(AuthError::Denied);
                        }
                        let bound = sqlx::query(
                            "UPDATE trellis_platform.instances \
                             SET identity_key_id = $2, identity_public_key = $3, \
                                 identity_state = 'active', updated_at = $4, version = version + 1 \
                             WHERE instance_id = $1 AND identity_key_id IS NULL",
                        )
                        .bind(&instance)
                        .bind(input.identity_key_id.as_ref())
                        .bind(&identity)
                        .bind(now)
                        .execute(tx.conn())
                        .await?
                        .rows_affected();
                        if bound != 1 {
                            return Err(AuthError::Conflict(
                                "device instance already has an enrolled identity".into(),
                            ));
                        }
                        let consumed = sqlx::query(
                            "UPDATE trellis_platform.enrollment_secrets \
                             SET state = 'consumed', consumed_at = $2, updated_at = $2, \
                                 revision = revision + 1 \
                             WHERE secret_id = $1 AND state = 'pending'",
                        )
                        .bind(&secret_id)
                        .bind(now)
                        .execute(tx.conn())
                        .await?
                        .rows_affected();
                        if consumed != 1 {
                            return Err(AuthError::Conflict(
                                "another device used this provisioning secret at the same moment"
                                    .into(),
                            ));
                        }
                        instance
                    }
                };
                // Derive tenant_id directly from the enrolled device instance.
                type InstanceRow = (String, String, String, String, i64);
                let row: Option<InstanceRow> = sqlx::query_as(
                    "SELECT i.tenant_id, i.principal_id, i.deployment_id, d.participant_id, \
                            i.installed_revision \
                     FROM trellis_platform.instances i \
                     JOIN trellis_platform.deployments d USING (deployment_id) \
                     WHERE i.instance_id = $1 \
                       AND i.kind = 'device' \
                       AND i.state IN ('active', 'disabled') \
                       AND i.device_state IN ('pending', 'active') \
                       AND d.state = 'active' \
                       AND i.installed_revision = d.binding_installed_revision \
                       AND (d.expires_at IS NULL OR d.expires_at > $2)",
                )
                .bind(&instance)
                .bind(now)
                .fetch_optional(tx.conn())
                .await?;
                let (tenant_id, principal, deployment, participant, revision) =
                    row.ok_or(AuthError::Denied)?;
                if participant != input.participant_id {
                    return Err(AuthError::Denied);
                }
                let existing: Option<(String, String, i64)> = sqlx::query_as(
                    "SELECT review_id, state, expires_at \
                     FROM trellis_platform.device_activation_reviews \
                     WHERE instance_id = $1 AND request_digest = $2 \
                     ORDER BY requested_at DESC LIMIT 1",
                )
                .bind(&instance)
                .bind(&attempt)
                .fetch_optional(tx.conn())
                .await?;
                let (review, state, expiry) = if let Some(existing) = existing {
                    existing
                } else {
                    let pending: bool = sqlx::query_scalar(
                        "SELECT EXISTS( \
                            SELECT 1 FROM trellis_platform.device_activation_reviews \
                            WHERE instance_id = $1 AND state = 'pending' AND expires_at > $2 \
                        )",
                    )
                    .bind(&instance)
                    .bind(now)
                    .fetch_one(tx.conn())
                    .await?;
                    if pending {
                        return Err(AuthError::Invalid(format!(
                            "device instance {instance} already has an activation waiting for review"
                        )));
                    }
                    let review = IdKind::Review.generate();
                    let payload = json!({
                        "participantId": participant,
                        "installedRevision": revision,
                        "identityPublicKey": identity,
                        "sessionKey": input.session_key.as_ref(),
                        "confirmationHash": digest(&input.confirmation_code)?
                    });
                    sqlx::query(
                        "INSERT INTO trellis_platform.device_activation_reviews \
                         (review_id, tenant_id, principal_id, deployment_id, instance_id, \
                          request_digest, payload_json, state, requested_at, expires_at, version) \
                         VALUES ($1, $2, $3, $4, $5, $6, $7, 'pending', $8, $9, 1)",
                    )
                    .bind(&review)
                    .bind(&tenant_id)
                    .bind(&principal)
                    .bind(&deployment)
                    .bind(&instance)
                    .bind(&attempt)
                    .bind(&payload)
                    .bind(now)
                    .bind(now + 900)
                    .execute(tx.conn())
                    .await?;
                    (review, "pending".to_owned(), now + 900)
                };
                let state = if expiry <= now && state == "pending" {
                    "expired"
                } else {
                    &state
                };
                Ok(json!({
                    "serverNow": now * 1000,
                    "state": state,
                    "activation": {
                        "state": state,
                        "reviewId": review,
                        "principalId": principal,
                        "deploymentId": deployment,
                        "instanceId": instance,
                        "activationUrl": format!("{oauth_issuer}/device-enrollment?reviewId={review}"),
                        "expiresAt": expiry * 1000,
                        "retryAfterMs": 1000
                    }
                }))
            })
        })
        .await
}

pub(crate) async fn provision(
    storage: &OAuthStorage,
    identity: &Mutation,
    input: &AuthInstanceProvisionRequest,
    now: i64,
) -> Result<AuthInstanceProvisionResponse, AuthError> {
    let lookup = digest(&(
        identity.actor.as_str(),
        identity.request_id.as_str(),
        "device.provision",
    ))?;
    let sealed: Vec<u8> = storage
        .authority
        .mutate("rpc.device.provision", identity, input, now, |tx| {
            let actor = identity.actor.clone();
            let input = input.clone();
            let lookup = lookup.clone();
            Box::pin(async move {
                PostgresAuthorizationStore::require_administration(
                    tx.conn(),
                    &actor,
                    Administration::ManagePrincipals,
                )
                .await?;
                let deployment = requested_id(&input.deployment_id, DEPLOYMENT_KINDS)?;
                let (tenant_id, kind): (String, String) = sqlx::query_as(
                    "SELECT tenant_id, participant_kind \
                     FROM trellis_platform.deployments WHERE deployment_id = $1",
                )
                .bind(&deployment)
                .fetch_one(tx.conn())
                .await?;
                if kind != "device" {
                    return Err(AuthError::Denied);
                }
                let result = PostgresAuthorizationStore::provision_instance_in_transaction(
                    tx,
                    &deployment,
                    input.identity_public_key.as_ref().map(|key| key.as_ref()),
                    &input.title,
                    None,
                    now,
                )
                .await?;
                let secret = if input.identity_public_key.is_none() {
                    let mut bytes = [0u8; 32];
                    getrandom::fill(&mut bytes).map_err(|_| AuthError::Unavailable)?;
                    let secret = URL_SAFE_NO_PAD.encode(bytes);
                    let secret_hash = URL_SAFE_NO_PAD.encode(Sha256::digest(secret.as_bytes()));
                    sqlx::query(
                        "INSERT INTO trellis_platform.enrollment_secrets \
                         (secret_id, tenant_id, kind, deployment_id, instance_id, title, \
                          secret_hash, state, created_at, created_by, updated_at, expires_at, revision) \
                         VALUES ($1, $2, 'device', $3, $4, '', $5, 'pending', $6, $7, $6, $8, 1)",
                    )
                    .bind(IdKind::EnrollmentSecret.generate())
                    .bind(&tenant_id)
                    .bind(&deployment)
                    .bind(&result.instance_id)
                    .bind(&secret_hash)
                    .bind(now)
                    .bind(&actor)
                    .bind(now + 86400)
                    .execute(tx.conn())
                    .await?;
                    Some(secret)
                } else {
                    None
                };
                let response = AuthInstanceProvisionResponse {
                    instance: super::super::rpc_deployments::read_instance(
                        tx.conn(),
                        &result.instance_id,
                    )
                    .await?,
                    provisioning_secret: secret,
                    extra: Default::default(),
                };
                storage
                    .encode("device-provision-response", &lookup, &response)
                    .map_err(|_| AuthError::Unavailable)
            })
        })
        .await?;
    storage
        .decode("device-provision-response", &lookup, &sealed)
        .map_err(|_| AuthError::Unavailable)
}

/// The Portal's signed-in user and the review fields it posted.
struct PortalReview {
    principal_id: String,
    review_id: String,
    code: String,
}

/// A Portal review request must come from the Portal origin, carry its CSRF
/// token, and belong to a signed-in Portal login.
async fn portal_review(
    engine: &super::OAuthEngine,
    headers: &axum::http::HeaderMap,
    form: &std::collections::BTreeMap<String, String>,
) -> Result<PortalReview, Box<axum::response::Response>> {
    use axum::{http::StatusCode, response::IntoResponse, Json};
    if !super::http::portal_origin(engine, headers) {
        return Err(Box::new(super::http::error(
            oauth_as::error::ErrorCode::InvalidRequest,
        )));
    }
    let (Some(csrf), Some(review_id), Some(code), Some(cookie)) = (
        form.get("csrf"),
        form.get("review_id"),
        form.get("code"),
        super::http::portal_cookie(headers, "__Host-trellis-portal"),
    ) else {
        return Err(Box::new(super::http::error(
            oauth_as::error::ErrorCode::InvalidRequest,
        )));
    };
    let login = engine
        .server
        .store()
        .authority
        .portal_login(&cookie, csrf, crate::clock::unix_now())
        .await
        .map_err(|_: AuthError| {
            Box::new(
                (
                    StatusCode::UNAUTHORIZED,
                    Json(json!({"error": "login_required"})),
                )
                    .into_response(),
            )
        })?;
    Ok(PortalReview {
        principal_id: login.principal_id,
        review_id: review_id.clone(),
        code: code.trim().to_uppercase(),
    })
}

/// Shows a signed-in user what is asking to connect, once they enter the code
/// the device displays. Deciding still requires `trellis.auth.v1:users.manage`.
pub(super) async fn portal_inspect(
    axum::extract::State(engine): axum::extract::State<Arc<super::OAuthEngine>>,
    headers: axum::http::HeaderMap,
    axum::extract::Form(pairs): axum::extract::Form<Vec<(String, String)>>,
) -> axum::response::Response {
    use axum::{http::StatusCode, response::IntoResponse, Json};
    let form = match super::http::fields(pairs) {
        Ok(form) => form,
        Err(_) => return super::http::error(oauth_as::error::ErrorCode::InvalidRequest),
    };
    let review = match portal_review(&engine, &headers, &form).await {
        Ok(review) => review,
        Err(response) => return *response,
    };
    let result = engine
        .server
        .store()
        .authority
        .transaction("portal_device_inspect", |tx| {
            let review_id = review.review_id.clone();
            let code = review.code.clone();
            let principal_id = review.principal_id.clone();
            Box::pin(async move {
                confirm(tx.conn(), &review_id, &code).await?;
                let current = read_review(tx.conn(), &review_id).await?;
                let (device_type, device_name): (String, String) = sqlx::query_as(
                    "SELECT d.title, i.title \
                     FROM trellis_platform.instances i \
                     JOIN trellis_platform.deployments d ON d.deployment_id = i.deployment_id \
                     WHERE i.instance_id = $1",
                )
                .bind(current.instance_id.to_string())
                .fetch_one(tx.conn())
                .await?;
                let can_decide = PostgresAuthorizationStore::require_administration(
                    tx.conn(),
                    &principal_id,
                    Administration::ManagePrincipals,
                )
                .await
                .is_ok();
                let roles = if can_decide {
                    super::super::rpc_deployments::read_deployment(
                        tx.conn(),
                        &current.deployment_id.to_string(),
                    )
                    .await?
                    .roles
                } else {
                    None
                };
                Ok(json!({
                    "roles": roles,
                    "reviewId": review_id,
                    "state": current.state,
                    "revision": current.revision.to_string(),
                    "expiresAt": current.expires_at,
                    "participantId": current.participant_id,
                    "deviceType": device_type,
                    "deviceName": device_name,
                    "instanceId": current.instance_id,
                    "canDecide": can_decide,
                    "signedInAs": super::http::signed_in_as(tx.conn(), &principal_id).await?
                }))
            })
        })
        .await;
    match result {
        Ok(view) => Json(view).into_response(),
        Err(AuthError::Denied) | Err(AuthError::NotFound(_)) => (
            StatusCode::FORBIDDEN,
            Json(json!({"error": "code_mismatch"})),
        )
            .into_response(),
        Err(cause) => super::http::error(super::http::failed(
            "could not read the device review",
            cause,
        )),
    }
}

/// Approves or rejects a review as the signed-in Portal user, through the same
/// decision and provisioning the `Devices.Reviews.Decide` RPC performs.
pub(super) async fn portal_decide(
    axum::extract::State(engine): axum::extract::State<Arc<super::OAuthEngine>>,
    headers: axum::http::HeaderMap,
    axum::extract::Form(pairs): axum::extract::Form<Vec<(String, String)>>,
) -> axum::response::Response {
    use axum::response::{IntoResponse, Redirect};
    let form = match super::http::fields(pairs) {
        Ok(form) => form,
        Err(_) => return super::http::error(oauth_as::error::ErrorCode::InvalidRequest),
    };
    let review = match portal_review(&engine, &headers, &form).await {
        Ok(review) => review,
        Err(response) => return *response,
    };
    let back = |error: &str| {
        let reference = (error == "unavailable")
            .then(|| crate::http_failure::reference("unavailable"))
            .flatten()
            .map(|reference| format!("&reference={reference}"))
            .unwrap_or_default();
        Redirect::to(&format!(
            "/device-enrollment?reviewId={}&error={error}{reference}",
            url::form_urlencoded::byte_serialize(review.review_id.as_bytes()).collect::<String>()
        ))
        .into_response()
    };
    let input: Result<AuthDeviceReviewDecideRequest, _> = serde_json::from_value(json!({
        "reviewId": review.review_id,
        "confirmationCode": review.code,
        "decision": form.get("decision").map(String::as_str).unwrap_or_default(),
        "expectedRevision": form.get("revision").map(String::as_str).unwrap_or_default(),
        "idempotencyKey": form.get("idempotency_key").map(String::as_str).unwrap_or_default()
    }));
    let Ok(input) = input.and_then(|input| {
        trellis_protocol::model::parse_id(
            &input.idempotency_key.to_string(),
            &[trellis_protocol::model::IdKind::IdempotencyKey],
        )
        .map_err(serde::de::Error::custom)
        .map(|_| input)
    }) else {
        return back("invalid");
    };
    let identity = match digest(&input) {
        Ok(request_digest) => Mutation {
            actor: review.principal_id.clone(),
            request_id: input.idempotency_key.to_string(),
            request_digest,
            session: None,
        },
        Err(cause) => {
            crate::http_failure::record("could not digest the device decision", cause);
            return back("unavailable");
        }
    };
    let decided = decide(
        &engine.server.store().authority,
        &identity,
        &input,
        crate::clock::unix_now(),
    )
    .await;
    let response = match decided {
        Ok(response) => response,
        Err(AuthError::Denied) => return back("not_allowed"),
        Err(AuthError::Conflict(_) | AuthError::Invalid(_)) => return back("changed"),
        Err(cause) => {
            crate::http_failure::record("could not decide the device review", cause);
            return back("unavailable");
        }
    };
    let approved = response.review.state == AuthDeviceReviewState::Approved;
    if approved {
        let Some(operational) = engine.operational() else {
            crate::http_failure::record(
                "could not prepare the approved device's resources",
                "Trellis is not connected to NATS",
            );
            return back("unavailable");
        };
        if let Err(cause) = super::super::resources::prepare_for_instance(
            &engine.server.store().authority,
            operational,
            &response.review.deployment_id.to_string(),
            crate::clock::unix_now(),
        )
        .await
        {
            crate::http_failure::record("could not prepare the approved device's resources", cause);
            return back("unavailable");
        }
    }
    Redirect::to(&format!(
        "/device-enrollment/complete?decision={}",
        if approved { "approved" } else { "declined" }
    ))
    .into_response()
}

/// Signs in with a local account from the device approval page, which has no
/// OAuth transaction of its own.
pub(super) async fn portal_login(
    axum::extract::State(engine): axum::extract::State<Arc<super::OAuthEngine>>,
    headers: axum::http::HeaderMap,
    axum::extract::Form(pairs): axum::extract::Form<Vec<(String, String)>>,
) -> axum::response::Response {
    use axum::response::{IntoResponse, Redirect};
    if !super::http::portal_origin(&engine, &headers) {
        return super::http::error(oauth_as::error::ErrorCode::InvalidRequest);
    }
    let form = match super::http::fields(pairs) {
        Ok(form) => form,
        Err(_) => return super::http::error(oauth_as::error::ErrorCode::InvalidRequest),
    };
    let (Some(csrf), Some(review_id), Some(username), Some(password), Some(cookie)) = (
        form.get("csrf").cloned(),
        form.get("review_id").cloned(),
        form.get("username").cloned(),
        form.get("password").cloned(),
        super::http::portal_cookie(&headers, "__Host-trellis-portal"),
    ) else {
        return super::http::error(oauth_as::error::ErrorCode::InvalidRequest);
    };
    let page = format!(
        "/device-enrollment?reviewId={}",
        url::form_urlencoded::byte_serialize(review_id.as_bytes()).collect::<String>()
    );
    let mut replacement = [0u8; 32];
    if let Err(cause) = getrandom::fill(&mut replacement) {
        return super::http::error(super::http::failed(
            "could not make a Portal login cookie",
            cause,
        ));
    }
    let replacement = URL_SAFE_NO_PAD.encode(replacement);
    let result = engine
        .server
        .store()
        .authority
        .portal_local_login(
            &cookie,
            &csrf,
            &replacement,
            (&username, &password),
            &trellis_protocol::model::IdKind::Request.generate(),
            crate::clock::unix_now(),
        )
        .await;
    match result {
        Ok(_) => super::http::cookie_response(
            &replacement,
            Some(&csrf),
            3600,
            Redirect::to(&page).into_response(),
        ),
        Err(
            cause @ (AuthError::Storage(_)
            | AuthError::Json(_)
            | AuthError::Unavailable
            | AuthError::Broker(_)),
        ) => {
            crate::http_failure::record("could not sign in to approve a device", cause);
            let reference = crate::http_failure::reference("unavailable").unwrap_or_default();
            Redirect::to(&format!("{page}&error=unavailable&reference={reference}")).into_response()
        }
        Err(_) => Redirect::to(&format!("{page}&error=login_failed")).into_response(),
    }
}
