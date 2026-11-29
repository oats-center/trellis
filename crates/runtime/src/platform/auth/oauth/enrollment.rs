//! Device enrollment and companion association share Auth's authoritative store.
use super::super::Administration;
use crate::platform::auth::blocking;
use crate::platform::auth::rpc::{requested_id, DEPLOYMENT_KINDS, INSTANCE_KINDS};
use std::sync::Arc;
use trellis_protocol::model::IdKind;

use crate::platform::auth::sqlite::Connection;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use rusqlite::{params, OptionalExtension};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use trellis_runtime_apis::__types::trellis::AuthDeviceEnrollmentRequest;
use trellis_runtime_apis::types::*;

use super::super::sqlite::{changed_since, digest};

pub(crate) fn register_rpc<P: trellis_rs::generated::ParticipantDescriptor>(
    provider: &mut trellis_runtime_apis::apis::trellis_auth_v1::Provider<'_, P>,
    store: Arc<SqliteAuthorizationStore>,
    operational: async_nats::Client,
) {
    use super::super::rpc::{caller, mutation, rpc_error};
    let get = store.clone();
    provider.register_devices_reviews_get(move |context, input| {
        let store = get.clone();
        async move {
            caller(&context, None).map_err(rpc_error)?;
            blocking(move || {
                store.transaction(|connection| {
                    confirm(
                        connection,
                        &requested_id(&input.review_id, &[IdKind::Review])?,
                        &input.confirmation_code,
                    )?;
                    Ok(AuthDeviceReviewResponse {
                        review: read_review(
                            connection,
                            &requested_id(&input.review_id, &[IdKind::Review])?,
                        )?,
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
            blocking(move || {
                store.transaction(|connection| {
                    SqliteAuthorizationStore::require_administration(
                        connection,
                        &actor,
                        Administration::ManagePrincipals,
                    )?;
                    let limit = input
                        .page
                        .as_ref()
                        .and_then(|page| page.limit)
                        .unwrap_or(50);
                    if !(1..=200).contains(&limit) {
                        return Err(AuthError::Denied);
                    }
                    let cursor = input
                        .page
                        .as_ref()
                        .and_then(|page| page.cursor.as_deref())
                        .unwrap_or("");
                    let mut query = connection.prepare(
                        "SELECT review_id FROM auth_device_activation_reviews \
                        WHERE review_id>?1 ORDER BY review_id \
                        LIMIT ?2",
                    )?;
                    let mut ids = query
                        .query_map(params![cursor, limit + 1], |row| row.get::<_, String>(0))?
                        .collect::<rusqlite::Result<Vec<_>>>()?;
                    let next_cursor =
                        (ids.len() > limit as usize).then(|| ids[limit as usize - 1].clone());
                    ids.truncate(limit as usize);
                    Ok(trellis_runtime_apis::__types::CursorPage {
                        items: ids
                            .iter()
                            .map(|id| read_review(connection, id))
                            .collect::<Result<Vec<_>, _>>()?,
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
            let transaction_store = store.clone();
            let response = blocking(move || {
                decide(
                    &transaction_store,
                    &identity,
                    &input,
                    crate::clock::unix_now(),
                )
            })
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
            blocking(move || {
                attach(
                    &store,
                    &identity,
                    &verified,
                    &input,
                    crate::clock::unix_now(),
                )
            })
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
            blocking(move || {
                revoke(
                    &store,
                    &identity,
                    delegated_admin,
                    &input,
                    crate::clock::unix_now(),
                )
            })
            .await
            .map_err(rpc_error)
        }
    });
}

fn confirm(connection: &Connection, review: &str, code: &str) -> Result<(), AuthError> {
    let expected: String = connection
        .query_row(
            "SELECT json_extract(payload_json,'$.confirmationHash') \
            FROM auth_device_activation_reviews \
            WHERE review_id=?1",
            [review],
            |row| row.get(0),
        )
        .optional()?
        .ok_or_else(|| AuthError::NotFound(format!("no device activation {review}")))?;
    if expected != digest(&code)? {
        return Err(AuthError::Denied);
    }
    Ok(())
}

fn read_review(connection: &Connection, review: &str) -> Result<AuthDeviceReview, AuthError> {
    let (instance, deployment, state, expires, revision, payload): (
        String,
        String,
        String,
        i64,
        u64,
        String,
    ) = connection
        .query_row(
            "SELECT instance_id,deployment_id,state,expires_at,version,payload_json \
            FROM auth_device_activation_reviews \
            WHERE review_id=?1",
            [review],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                    row.get(5)?,
                ))
            },
        )
        .optional()?
        .ok_or_else(|| AuthError::NotFound(format!("no device activation {review}")))?;
    let payload: Value = serde_json::from_str(&payload)?;
    let client = format!("trellis.device.{deployment}.companion");
    let request: Option<String> = connection
        .query_row(
            "SELECT json_extract(metadata_json,'$.trellis_companion.requestId') \
            FROM auth_oauth_clients \
            WHERE client_id=?1 AND state='active'",
            [&client],
            |row| row.get(0),
        )
        .optional()?
        .flatten();
    let required = request
        .as_ref()
        .map(|_| companion_required(connection, &deployment))
        .transpose()?;
    let state = if state == "pending" && expires <= crate::clock::unix_now() {
        "expired"
    } else {
        &state
    };
    Ok(serde_json::from_value(json!({
        "reviewId":review,
        "instanceId":instance,
        "deploymentId":deployment,
        "participantId":payload["participantId"],
        "state":state,
        "expiresAt":super::super::sqlite::timestamp(expires)?,
        "revision":revision.to_string(),
        "companionClientId":request.as_ref().map(|_| &client),
        "companionRequestId":request,
        "companionRequired":required
    }))?)
}

fn companion_required(connection: &Connection, deployment: &str) -> Result<bool, AuthError> {
    connection
        .query_row(
            "SELECT p.companion_required \
            FROM auth_deployment_bindings b \
            JOIN auth_deployments d USING(deployment_id) \
            JOIN auth_installed_participants p ON \
            p.participant_id=d.participant_id \
            AND p.revision=b.installed_revision \
            WHERE b.deployment_id=?1",
            [deployment],
            |row| row.get(0),
        )
        .map_err(Into::into)
}

fn decide(
    store: &SqliteAuthorizationStore,
    identity: &Mutation,
    input: &AuthDeviceReviewDecideRequest,
    now: i64,
) -> Result<AuthDeviceReviewResponse, AuthError> {
    store.mutate(
        identity,
        "rpc.devices.reviews.decide",
        input,
        now,
        |connection| {
            SqliteAuthorizationStore::require_administration(
                connection,
                &identity.actor,
                Administration::ManagePrincipals,
            )?;
            let id = requested_id(&input.review_id, &[IdKind::Review])?;
            confirm(connection, &id, &input.confirmation_code)?;
            let review = read_review(connection, &id)?;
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
            let current: bool = connection.query_row(
                "SELECT EXISTS(SELECT 1 \
                FROM auth_device_activation_reviews r \
                JOIN auth_instances i USING(instance_id) \
                JOIN auth_deployments d ON d.deployment_id=i.deployment_id \
                JOIN auth_deployment_bindings b ON b.deployment_id=d.deployment_id \
                JOIN auth_devices v ON v.principal_id=i.principal_id \
                JOIN auth_principals p ON p.principal_id=i.principal_id \
                WHERE r.review_id=?1 \
                AND i.installed_revision=b.installed_revision \
                AND i.installed_revision=json_extract(r.payload_json,\
                '$.installedRevision') \
                AND i.state IN ('active','disabled') \
                AND v.state IN ('pending','active') \
                AND p.state='active' \
                AND d.state='active' \
                AND (d.expires_at IS NULL \
                OR d.expires_at>?2))",
                params![id, now],
                |row| row.get(0),
            )?;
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
            connection.execute(
                "UPDATE auth_device_activation_reviews \
                SET state=?2,decided_at=?3,decided_by=?4,version=version+1 \
                WHERE review_id=?1 AND state='pending'",
                params![id, state, now, identity.actor],
            )?;
            if state == "approved" {
                connection.execute(
                    "UPDATE auth_devices \
                    SET state='active',version=version+1,updated_at=?2 \
                    WHERE principal_id=(SELECT principal_id \
                    FROM auth_device_activation_reviews \
                    WHERE review_id=?1)",
                    params![id, now],
                )?;
                connection.execute(
                    "UPDATE auth_instances \
                    SET state='active',version=version+1,updated_at=?2 \
                    WHERE instance_id=?1",
                    params![review.instance_id.to_string(), now],
                )?;
                // The device may be its deployment's first active instance,
                // which makes the APIs it provides reachable. Callers already
                // connected renew on the notice instead of at their schedule.
                let deployment: String = connection.query_row(
                    "SELECT deployment_id FROM auth_instances WHERE instance_id=?1",
                    [review.instance_id.to_string()],
                    |row| row.get(0),
                )?;
                super::super::deployments::announce_providers(connection, &deployment, now)?;
            }
            Ok(AuthDeviceReviewResponse {
                review: read_review(connection, &id)?,
                extra: Default::default(),
            })
        },
    )
}

fn attach(
    store: &SqliteAuthorizationStore,
    identity: &Mutation,
    caller: &trellis_protocol::AuthenticatedCaller,
    input: &AuthDeviceCompanionAttachRequest,
    now: i64,
) -> Result<AuthDeviceCompanion, AuthError> {
    let grant = caller.oauth_grant_id.as_ref().ok_or(AuthError::Denied)?;
    store.mutate(
        identity,
        "rpc.deviceCompanions.attach",
        input,
        now,
        |connection| {
            let review_id = requested_id(&input.review_id, &[IdKind::Review])?;
            confirm(connection, &review_id, &input.confirmation_code)?;
            let review = read_review(connection, &review_id)?;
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
            let live: bool = connection.query_row(
                "SELECT EXISTS(SELECT 1 \
                FROM auth_device_activation_reviews r \
                JOIN auth_instances i USING(instance_id) \
                JOIN auth_deployment_bindings b ON b.deployment_id=i.deployment_id \
                JOIN auth_deployments d ON d.deployment_id=i.deployment_id \
                WHERE r.review_id=?1 \
                AND r.expires_at>?2 \
                AND i.state='active' \
                AND d.state='active' \
                AND (d.expires_at IS NULL \
                OR d.expires_at>?2) \
                AND i.installed_revision=b.installed_revision \
                AND i.installed_revision=json_extract(r.payload_json,\
                '$.installedRevision'))",
                params![review_id, now],
                |row| row.get(0),
            )?;
            if !live {
                return Err(AuthError::Denied);
            }
            let (required, optional, approved, expiry): (String, String, String, i64) = connection
                .query_row(
                    "SELECT g.required_capabilities_json,g.optional_capabilities_json,\
                    g.approved_capabilities_json,g.expires_at \
                    FROM auth_oauth_grants g \
                    JOIN auth_login_sessions l USING(login_session_id) \
                    JOIN auth_principals p ON p.principal_id=g.principal_id \
                    WHERE g.oauth_grant_id=?1 \
                    AND g.principal_id=?2 \
                    AND g.client_id=?3 AND g.binding_kind='native' \
                    AND g.revoked_at IS NULL \
                    AND g.expires_at>?4 \
                    AND l.revoked_at IS NULL \
                    AND l.expires_at>?4 \
                    AND p.state='active' \
                    AND EXISTS(SELECT 1 \
                    FROM auth_oauth_families f \
                    WHERE f.oauth_grant_id=g.oauth_grant_id \
                    AND f.revoked_at IS NULL \
                    AND f.expires_at>?4)",
                    params![grant, identity.actor, client.as_ref(), now],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
                )
                .optional()?
                .ok_or(AuthError::Denied)?;
            validate_selection(
                connection,
                client.as_ref(),
                &serde_json::from_str::<Vec<String>>(&required)?,
                &serde_json::from_str::<Vec<String>>(&optional)?,
            )?;
            let current = super::super::policy::evaluate(
                connection,
                &super::super::Credential::OAuthGrant(grant.clone()),
                now,
            )?;
            if !current.required_missing.is_empty() {
                return Err(AuthError::RequiredMissing);
            }
            let old: Option<(String, u64)> = connection
                .query_row(
                    "SELECT state,revision FROM auth_device_companions WHERE instance_id=?1",
                    [&instance],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .optional()?;
            if old.as_ref().is_some_and(|(state, _)| state == "active") {
                return Err(AuthError::Invalid(format!(
                    "device instance {instance} already has a companion app"
                )));
            }
            let revision = old.map_or(1, |(_, revision)| revision + 1);
            connection.execute(
                "INSERT INTO auth_device_companions(instance_id,required,\
                companion_request_id,oauth_grant_id,approved_capabilities_json,state,\
                expires_at,revision) \
                VALUES(?1,?2,?3,?4,?5,'active',?6,?7) \
                ON CONFLICT(instance_id) \
                DO UPDATE SET required=excluded.required,\
                companion_request_id=excluded.companion_request_id,\
                oauth_grant_id=excluded.oauth_grant_id,\
                approved_capabilities_json=excluded.approved_capabilities_json,\
                state='active',expires_at=excluded.expires_at,\
                revision=excluded.revision",
                params![
                    instance,
                    review.companion_required.unwrap_or(false),
                    request,
                    grant,
                    approved,
                    expiry,
                    revision
                ],
            )?;
            if connection.execute(
                "UPDATE auth_device_activation_reviews \
                SET activated_by_user_principal_id=?2,version=version+1 \
                WHERE review_id=?1 AND activated_by_user_principal_id IS NULL",
                params![review_id, identity.actor],
            )? != 1
            {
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
        },
    )
}

pub(in crate::platform::auth) fn validate_selection(
    connection: &Connection,
    client: &str,
    required: &[String],
    optional: &[String],
) -> Result<(), AuthError> {
    let metadata: Option<String> = connection
        .query_row(
            "SELECT metadata_json FROM auth_oauth_clients WHERE client_id=?1",
            [client],
            |row| row.get(0),
        )
        .optional()?;
    let Some(metadata) = metadata else {
        // Only managed clients have Auth-owned companion bindings. A validated
        // CIMD client may request ordinary consent, never assert such a binding.
        let known: bool = connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM auth_cimd_clients WHERE client_id=?1)",
            [client],
            |row| row.get(0),
        )?;
        return if known {
            Ok(())
        } else {
            Err(AuthError::Denied)
        };
    };
    let metadata: Value = serde_json::from_str(&metadata)?;
    let Some(deployment) = metadata["trellis_companion"]["deploymentId"].as_str() else {
        return Ok(());
    };
    let (participant, evidence, metadata): (String, String, String) = connection
        .query_row(
            "SELECT d.participant_id,p.projection_json,c.metadata_json \
            FROM auth_deployments d \
            JOIN auth_deployment_bindings b USING(deployment_id) \
            JOIN auth_installed_participants p ON \
            p.participant_id=d.participant_id \
            AND p.revision=b.installed_revision \
            JOIN auth_oauth_clients c ON c.client_id=?2 \
            WHERE d.deployment_id=?1 \
            AND d.state='active' \
            AND c.state='active' \
            AND (d.expires_at IS NULL \
            OR d.expires_at>?3)",
            params![deployment, client, crate::clock::unix_now()],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()?
        .ok_or(AuthError::Denied)?;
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
    let metadata: Value = serde_json::from_str(&metadata)?;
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

fn revoke(
    store: &SqliteAuthorizationStore,
    identity: &Mutation,
    delegated_admin: bool,
    input: &AuthDeviceCompanionRevokeRequest,
    now: i64,
) -> Result<AuthMutationResult, AuthError> {
    store.mutate(
        identity,
        "rpc.deviceCompanions.revoke",
        input,
        now,
        |connection| {
            let instance = requested_id(&input.instance_id, INSTANCE_KINDS)?;
            let (grant, owner, revision, revoked): (String, String, u64, Option<i64>) = connection
                .query_row(
                    "SELECT c.oauth_grant_id,g.principal_id,c.revision,g.revoked_at \
                    FROM auth_device_companions c \
                    JOIN auth_oauth_grants g USING(oauth_grant_id) \
                    WHERE c.instance_id=?1 \
                    AND c.state='active'",
                    [&instance],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
                )
                .optional()?
                .ok_or_else(|| {
                    AuthError::NotFound(format!("device instance {instance} has no companion app"))
                })?;
            if owner != identity.actor {
                if !delegated_admin {
                    return Err(AuthError::Denied);
                }
                SqliteAuthorizationStore::require_administration(
                    connection,
                    &identity.actor,
                    Administration::ManagePrincipals,
                )?;
            }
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
                store.revoke_root_in_transaction(connection, &mutation, &scope, now)?;
            }
            connection.execute(
                "UPDATE auth_device_companions \
                SET state='revoked',revision=revision+1 \
                WHERE instance_id=?1",
                [instance],
            )?;
            Ok(AuthMutationResult {
                revision: AuthRevision((revision + 1).into()),
                enforcement: None,
                extra: Default::default(),
            })
        },
    )
}

pub(super) async fn http_enroll(
    axum::extract::State(engine): axum::extract::State<Arc<OAuthEngine>>,
    axum::Json(body): axum::Json<Value>,
) -> axum::response::Response {
    use axum::response::IntoResponse;
    let result = blocking(move || {
        enroll(
            &engine.server.store().authority,
            body,
            crate::clock::unix_now(),
        )
    })
    .await;
    match result {
        Ok(value) => axum::Json(value).into_response(),
        Err(cause @ (AuthError::Unavailable | AuthError::Storage(_) | AuthError::Broker(_))) => {
            crate::http_failure::record("could not enroll the device", cause);
            (
                axum::http::StatusCode::SERVICE_UNAVAILABLE,
                axum::Json(json!({"error":{
                    "code":"unavailable",
                    "reference":crate::http_failure::reference("unavailable"),
                }})),
            )
                .into_response()
        }
        _ => (
            axum::http::StatusCode::FORBIDDEN,
            axum::Json(json!({"error":{"code":"device_enrollment_denied"}})),
        )
            .into_response(),
    }
}

fn enroll(store: &SqliteAuthorizationStore, mut body: Value, now: i64) -> Result<Value, AuthError> {
    let input: AuthDeviceEnrollmentRequest = serde_json::from_value(body.clone())?;
    if !input.extra.is_empty()
        || !input.proof.extra.is_empty()
        || !input.session_proof.extra.is_empty()
    {
        return Err(AuthError::Denied);
    }
    let identity = input.identity_public_key.as_ref();
    let raw = URL_SAFE_NO_PAD
        .decode(identity)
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
        identity,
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
    store.transaction(|connection| {
        let known: Option<String> = connection
            .query_row(
                "SELECT instance_id FROM auth_provisioned_identities \
                WHERE identity_key_id=?1 \
                AND state='active'",
                [input.identity_key_id.as_ref()],
                |row| row.get(0),
            )
            .optional()?;
        let instance = match known {
            Some(instance) => instance,
            None => {
                let secret = input
                    .provisioning_secret
                    .as_ref()
                    .ok_or(AuthError::Denied)?;
                let hash = URL_SAFE_NO_PAD.encode(Sha256::digest(secret.as_bytes()));
                let (secret_id, instance): (String, String) = connection
                    .query_row(
                        "SELECT secret_id,instance_id \
                        FROM auth_device_provisioning_secrets \
                        WHERE secret_hash=?1 \
                        AND state='pending' \
                        AND expires_at>?2",
                        params![hash, now],
                        |row| Ok((row.get(0)?, row.get(1)?)),
                    )
                    .optional()?
                    .ok_or(AuthError::Denied)?;
                let (principal, deployment, participant): (String, String, String) = connection
                    .query_row(
                        "SELECT i.principal_id,i.deployment_id,d.participant_id \
                        FROM auth_instances i \
                        JOIN auth_deployments d USING(deployment_id) \
                        JOIN auth_devices v ON v.principal_id=i.principal_id \
                        WHERE i.instance_id=?1 \
                        AND v.state='pending' \
                        AND d.state='active' \
                        AND (d.expires_at IS NULL \
                        OR d.expires_at>?2)",
                        params![instance, now],
                        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                    )
                    .optional()?
                    .ok_or(AuthError::Denied)?;
                if participant != input.participant_id {
                    return Err(AuthError::Denied);
                }
                connection.execute(
                    "INSERT INTO auth_provisioned_identities(identity_key_id,principal_id,\
                    deployment_id,instance_id,participant_id,kind,identity_public_key,\
                    state,created_at) \
                    VALUES(?1,?2,?3,?4,?5,'device',?6,'active',?7)",
                    params![
                        input.identity_key_id.as_ref(),
                        principal,
                        deployment,
                        instance,
                        participant,
                        identity,
                        now
                    ],
                )?;
                if connection.execute(
                    "UPDATE auth_device_provisioning_secrets \
                    SET state='consumed',consumed_at=?2,version=version+1 \
                    WHERE secret_id=?1 AND state='pending'",
                    params![secret_id, now],
                )? != 1
                {
                    return Err(AuthError::Conflict(
                        "another device used this provisioning secret at the same moment".into(),
                    ));
                }
                instance
            }
        };
        let (principal, deployment, participant, revision): (String, String, String, u64) =
            connection
                .query_row(
                    "SELECT i.principal_id,i.deployment_id,d.participant_id,\
                    i.installed_revision \
                    FROM auth_instances i \
                    JOIN auth_deployments d USING(deployment_id) \
                    JOIN auth_devices v ON v.principal_id=i.principal_id \
                    JOIN auth_deployment_bindings b USING(deployment_id) \
                    WHERE i.instance_id=?1 \
                    AND i.state IN ('active','disabled') \
                    AND v.state IN ('pending','active') \
                    AND d.state='active' \
                    AND i.installed_revision=b.installed_revision \
                    AND (d.expires_at IS NULL \
                    OR d.expires_at>?2)",
                    params![instance, now],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
                )
                .optional()?
                .ok_or(AuthError::Denied)?;
        if participant != input.participant_id {
            return Err(AuthError::Denied);
        }
        let existing: Option<(String, String, i64)> = connection
            .query_row(
                "SELECT review_id,state,expires_at \
                FROM auth_device_activation_reviews \
                WHERE instance_id=?1 \
                AND request_digest=?2 \
                ORDER BY requested_at DESC \
                LIMIT 1",
                params![instance, attempt],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .optional()?;
        let (review, state, expiry) = if let Some(existing) = existing {
            existing
        } else {
            let pending: bool = connection.query_row(
                "SELECT EXISTS(SELECT 1 \
                FROM auth_device_activation_reviews \
                WHERE instance_id=?1 \
                AND state='pending' \
                AND expires_at>?2)",
                params![instance, now],
                |row| row.get(0),
            )?;
            if pending {
                return Err(AuthError::Invalid(format!(
                    "device instance {instance} already has an activation waiting for review"
                )));
            }
            let review = IdKind::Review.generate();
            let payload = json!({
                "participantId":participant,
                "installedRevision":revision,
                "identityPublicKey":identity,
                "sessionKey":input.session_key.as_ref(),
                "confirmationHash":digest(&input.confirmation_code)?
            });
            connection.execute(
                "INSERT INTO auth_device_activation_reviews(review_id,principal_id,\
                deployment_id,instance_id,request_digest,payload_json,state,\
                requested_at,expires_at,version) \
                VALUES(?1,?2,?3,?4,?5,?6,'pending',?7,?8,1)",
                params![
                    review,
                    principal,
                    deployment,
                    instance,
                    attempt,
                    payload.to_string(),
                    now,
                    now + 900
                ],
            )?;
            (review, "pending".to_owned(), now + 900)
        };
        let state = if expiry <= now && state == "pending" {
            "expired"
        } else {
            &state
        };
        Ok(json!({
            "serverNow":now*1000,
            "state":state,
            "activation": {
                "state":state,
                "reviewId":review,
                "principalId":principal,
                "deploymentId":deployment,
                "instanceId":instance,
                "activationUrl":format!("{}/device-enrollment?reviewId={review}",store.settings.oauth_issuer),
                "expiresAt":expiry*1000,
                "retryAfterMs":1000
                    }
        }))
    })
}
use super::super::{AuthError, Mutation, SqliteAuthorizationStore};
use super::{OAuthEngine, OAuthStorage};

pub(crate) fn provision(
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
    let sealed: Vec<u8> =
        storage
            .authority
            .mutate(identity, "rpc.device.provision", input, now, |connection| {
                SqliteAuthorizationStore::require_administration(
                    connection,
                    &identity.actor,
                    Administration::ManagePrincipals,
                )?;
                let deployment = requested_id(&input.deployment_id, DEPLOYMENT_KINDS)?;
                let kind: String = connection.query_row(
                    "SELECT participant_kind FROM auth_deployments WHERE deployment_id=?1",
                    [&deployment],
                    |row| row.get(0),
                )?;
                if kind != "device" {
                    return Err(AuthError::Denied);
                }
                let result = SqliteAuthorizationStore::provision_instance_in_transaction(
                    connection,
                    &deployment,
                    input.identity_public_key.as_ref().map(|key| key.as_ref()),
                    &input.title,
                    None,
                    now,
                )?;
                let secret = if input.identity_public_key.is_none() {
                    let mut bytes = [0u8; 32];
                    getrandom::fill(&mut bytes).map_err(|_| AuthError::Unavailable)?;
                    let secret = URL_SAFE_NO_PAD.encode(bytes);
                    let hash = URL_SAFE_NO_PAD.encode(Sha256::digest(secret.as_bytes()));
                    connection.execute(
                        "INSERT INTO auth_device_provisioning_secrets(secret_id,instance_id,\
                        secret_hash,state,created_at,expires_at,version) \
                        VALUES(?1,?2,?3,'pending',?4,?5,1)",
                        params![
                            IdKind::EnrollmentSecret.generate(),
                            result.instance_id,
                            hash,
                            now,
                            now + 86400
                        ],
                    )?;
                    Some(secret)
                } else {
                    None
                };
                let response = AuthInstanceProvisionResponse {
                    instance: super::super::rpc_deployments::read_instance(
                        connection,
                        &result.instance_id,
                    )?,
                    provisioning_secret: secret,
                    extra: Default::default(),
                };
                storage
                    .encode("device-provision-response", &lookup, &response)
                    .map_err(|_| AuthError::Unavailable)
            })?;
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
    let store = engine.server.store().authority.clone();
    let csrf = csrf.clone();
    let login = blocking(move || store.portal_login(&cookie, &csrf, crate::clock::unix_now()))
        .await
        .map_err(|_: AuthError| {
            Box::new(
                (
                    StatusCode::UNAUTHORIZED,
                    Json(json!({"error":"login_required"})),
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
    let store = engine.server.store().authority.clone();
    let (review_id, code, principal_id) = (
        review.review_id.clone(),
        review.code.clone(),
        review.principal_id.clone(),
    );
    let result = blocking(move || {
        store.transaction(|connection| {
            let review = (&review_id, &code, &principal_id);
            confirm(connection, review.0, review.1)?;
            let current = read_review(connection, review.0)?;
            let (device_type, device_name): (String, String) = connection.query_row(
                "SELECT d.title,i.title \
            FROM auth_instances i \
            JOIN auth_deployments d ON d.deployment_id=i.deployment_id \
            WHERE i.instance_id=?1",
                [current.instance_id.to_string()],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )?;
            let can_decide = SqliteAuthorizationStore::require_administration(
                connection,
                review.2,
                Administration::ManagePrincipals,
            )
            .is_ok();
            Ok(json!({
                "reviewId":review.0,
                "state":current.state,
                "revision":current.revision.to_string(),
                "expiresAt":current.expires_at,
                "participantId":current.participant_id,
                "deviceType":device_type,
                "deviceName":device_name,
                "instanceId":current.instance_id,
                "canDecide":can_decide,
                "signedInAs":super::http::signed_in_as(connection, review.2)?
            }))
        })
    })
    .await;
    match result {
        Ok(view) => Json(view).into_response(),
        Err(AuthError::Denied) | Err(AuthError::NotFound(_)) => (
            StatusCode::FORBIDDEN,
            Json(json!({"error":"code_mismatch"})),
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
    // The page names a server failure's reference, which finds its log line.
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
        "reviewId":review.review_id,
        "confirmationCode":review.code,
        "decision":form.get("decision").map(String::as_str).unwrap_or_default(),
        "expectedRevision":form.get("revision").map(String::as_str).unwrap_or_default(),
        "idempotencyKey":form.get("idempotency_key").map(String::as_str).unwrap_or_default()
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
        Ok(request_digest) => super::super::Mutation {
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
    let store = engine.server.store().authority.clone();
    let decided =
        blocking(move || decide(&store, &identity, &input, crate::clock::unix_now())).await;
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
    let new_cookie = replacement.clone();
    let csrf_cookie = csrf.clone();
    let store = engine.server.store().authority.clone();
    let result = blocking(move || {
        store.portal_local_login(
            &cookie,
            &csrf,
            &new_cookie,
            (&username, &password),
            &trellis_protocol::model::IdKind::Request.generate(),
            crate::clock::unix_now(),
        )
    })
    .await;
    match result {
        Ok(_) => super::http::cookie_response(
            &replacement,
            Some(&csrf_cookie),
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
