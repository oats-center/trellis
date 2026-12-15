//! Shared adapters from verified RPC openings to authoritative Auth operations.

use std::sync::Arc;

use serde::Serialize;
use trellis_rs::{
    generated::TrellisError,
    service::{DeclaredRpcError, ServerError, ServiceHandlerContext},
};
use trellis_runtime_apis::apis::trellis_auth_v1::errors;

use super::postgres::{
    digest, timestamp, AuthError, Mutation, PostgresAuthorizationStore, DEFAULT_TENANT_ID,
    SYSTEM_TENANT_ID,
};
use super::Administration;

/// Register native Auth handlers on the normally connected platform provider.
pub(crate) fn register_rpc<P: trellis_rs::generated::ParticipantDescriptor>(
    provider: &mut trellis_runtime_apis::apis::trellis_auth_v1::Provider<'_, P>,
    store: Arc<PostgresAuthorizationStore>,
    oauth: Arc<super::OAuthEngine>,
    operational: async_nats::Client,
) {
    super::rpc_policy::register_policy_rpc(
        provider,
        store.clone(),
        oauth.clone(),
        operational.clone(),
    );
    super::rpc_policy_aggregates::register_policy_aggregate_rpc(provider, store.clone());
    super::rpc_resources::register_resource_rpc(
        provider,
        store.clone(),
        oauth.clone(),
        operational.clone(),
    );
    super::rpc_resource_bindings::register(provider, store.clone());
    super::rpc_users::register_user_rpc(provider, store.clone());
    super::rpc_users::register_user_provider_rpc(provider, oauth.clone());
    super::config::register_rpc(provider, oauth.clone());
    super::rpc_credentials::register_credential_rpc(
        provider,
        store.clone(),
        oauth.clone(),
        operational.clone(),
    );
    super::oauth::enrollment::register_rpc(provider, store.clone(), operational.clone());
    super::portal_themes::register_rpc(provider, store.clone());
    super::instances::register_rpc(provider, store.clone());
    super::registries::register_rpc(provider, oauth.clone());
    super::sign_in::register_rpc(provider, store.clone());
    super::audit::register_rpc(provider, store.clone(), oauth.clone(), operational.clone());
    super::tenants::register_rpc(provider, oauth.clone());
    super::release_check::register_rpc(provider);
    super::service_updates::register_service_update_rpc(
        provider,
        store.clone(),
        oauth.clone(),
        operational.clone(),
    );
    super::service_bundles::register(provider, oauth.clone(), operational.clone());
    super::outgoing::register(provider, store.clone(), operational.clone(), oauth.clone());
    super::http_keys::register(provider, store.clone());
    super::http_bridge::register(provider, store.clone(), operational.clone(), oauth.clone());
    super::rpc_deployments::register_deployment_rpc(provider, store.clone(), operational, oauth);

    let users = store.clone();
    provider.register_users_list(move |context, input| {
        let store = users.clone();
        async move {
            let actor = caller(&context, None).map_err(rpc_error)?;
            let delegated = caller(&context, Some(Administration::ManageAccounts)).is_ok();
            let limit = input
                .page
                .as_ref()
                .and_then(|page| page.limit)
                .unwrap_or(50);
            if !(1..=200).contains(&limit) {
                return Err(rpc_error(AuthError::Invalid("invalid page limit".into())));
            }
            let cursor = input
                .page
                .as_ref()
                .and_then(|page| page.cursor.as_deref())
                .unwrap_or("")
                .to_owned();
            let search = input.search.as_ref().map(|s| s.as_ref().to_owned());
            store
                .transaction("rpc_users_list", |tx| {
                    let store = store.clone();
                    let actor = actor.clone();
                    let cursor = cursor.clone();
                    let search = search.clone();
                    Box::pin(async move {
                        let administrative = super::rpc_users::directory_account_access(
                            tx.conn(),
                            &actor,
                            delegated,
                        )
                        .await?;
                        let mut rows: Vec<String> = sqlx::query_scalar(
                            "SELECT p.principal_id \
                             FROM trellis_platform.principals p \
                             LEFT JOIN trellis_platform.local_credentials c USING (principal_id) \
                             WHERE p.kind = 'user' AND p.state != 'revoked' \
                               AND p.principal_id > $1 \
                               AND ($4 OR p.state = 'active') \
                               AND ( \
                                   $2::TEXT IS NULL \
                                   OR ($4 AND strpos(lower(COALESCE(c.normalized_username, ( \
                                       SELECT i.provider_subject \
                                       FROM trellis_platform.provider_identities i \
                                       WHERE i.principal_id = p.principal_id AND i.provider = 'local' \
                                   ), '')), lower($2)) > 0) \
                                   OR strpos(lower(COALESCE(p.profile_json->>'displayName', p.principal_id)), lower($2)) > 0 \
                                   OR strpos(lower(COALESCE(p.profile_json->>'givenName', '')), lower($2)) > 0 \
                                   OR strpos(lower(COALESCE(p.profile_json->>'familyName', '')), lower($2)) > 0 \
                                   OR strpos(lower(COALESCE(p.profile_json->>'email', '')), lower($2)) > 0 \
                               ) \
                             ORDER BY p.principal_id \
                             LIMIT $3",
                        )
                        .bind(&cursor)
                        .bind(search.as_deref())
                        .bind(i64::from(limit) + 1)
                        .bind(administrative)
                        .fetch_all(tx.conn())
                        .await?;
                        let next_cursor =
                            (rows.len() > limit as usize).then(|| rows[limit as usize - 1].clone());
                        rows.truncate(limit as usize);
                        let mut items = Vec::with_capacity(rows.len());
                        for id in rows {
                            items.push(
                                super::rpc_users::read_user(
                                    &store,
                                    tx.conn(),
                                    &id,
                                    administrative,
                                )
                                .await?,
                            );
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

    let sessions = store.clone();
    provider.register_sessions_me(move |context, _input| {
        let store = sessions.clone();
        async move {
            caller(&context, None).map_err(rpc_error)?;
            let caller = context
                .request()
                .verified_request()
                .ok_or_else(|| rpc_error(AuthError::Denied))?
                .caller()
                .clone();
            store
                .transaction("rpc_sessions_me", |tx| {
                    let caller = caller.clone();
                    Box::pin(async move {
                        let now = crate::clock::unix_now();
                        let principal = super::rpc_policy::read_effective_access(
                            tx.conn(),
                            &caller.principal_id,
                            now,
                        )
                        .await?
                        .principal;
                        let login = if let Some(login) = &caller.login_session_id {
                            type LoginRow =
                                (String, Option<String>, i64, i64, Option<i64>, Option<i64>);
                            let row: Option<LoginRow> = sqlx::query_as(
                                "SELECT method, provider_id, created_at, expires_at, \
                                        fresh_until, revoked_at \
                                 FROM trellis_platform.login_sessions \
                                 WHERE login_session_id = $1 AND principal_id = $2",
                            )
                            .bind(login)
                            .bind(&caller.principal_id)
                            .fetch_optional(tx.conn())
                            .await?;
                            let row = row.ok_or_else(|| {
                                AuthError::NotFound(format!("no sign-in {login}"))
                            })?;
                            let ulid =
                                |value: &str| value.parse().map_err(|_| AuthError::Unavailable);
                            Some(trellis_runtime_apis::types::AuthLoginSession {
                                login_session_id: ulid(login)?,
                                principal_id: ulid(&caller.principal_id)?,
                                method: row.0.into(),
                                provider_id: row.1.as_deref().map(ulid).transpose()?,
                                created_at: timestamp(row.2)?,
                                expires_at: timestamp(row.3)?,
                                claim_fresh_until: row.4.map(timestamp).transpose()?,
                                state: if row.5.is_some() {
                                    trellis_runtime_apis::types::AuthLoginState::Revoked
                                } else {
                                    trellis_runtime_apis::types::AuthLoginState::Active
                                },
                                extra: Default::default(),
                            })
                        } else {
                            None
                        };
                        Ok(trellis_runtime_apis::types::AuthSessionsMeResponse {
                            principal,
                            login,
                            authorization_session_id: caller
                                .authorization_session_id
                                .parse()
                                .map_err(|_| AuthError::Unavailable)?,
                            extra: Default::default(),
                        })
                    })
                })
                .await
                .map_err(rpc_error)
        }
    });
}

/// Read the caller authorized by the registered route, including only privileges
/// delegated to this session. Store mutations additionally check current policy.
pub(super) fn caller(
    context: &ServiceHandlerContext,
    administration: Option<Administration>,
) -> Result<String, AuthError> {
    let request = context
        .request()
        .verified_request()
        .filter(|request| request.authorized_action().is_some())
        .ok_or(AuthError::Denied)?;
    let caller = request.caller();
    if caller.http.is_some() {
        return Err(AuthError::Denied);
    }
    if administration.is_some_and(|administration| !caller.holds(administration.capability_id())) {
        return Err(AuthError::Denied);
    }
    Ok(caller.principal_id.clone())
}

/// Use the explicit durable idempotency key and canonical domain input. The
/// opening already authenticates the complete raw wire payload; ephemeral proof
/// IDs and timestamps must not change the identity of a replayed mutation.
pub(super) fn mutation(
    context: &ServiceHandlerContext,
    idempotency_key: &(impl std::fmt::Display + ?Sized),
    administration: Option<Administration>,
    input: &impl Serialize,
) -> Result<Mutation, AuthError> {
    let request_id = idempotency_key.to_string();
    trellis_protocol::model::parse_id(
        &request_id,
        &[trellis_protocol::model::IdKind::IdempotencyKey],
    )
    .map_err(|error| AuthError::Invalid(error.to_string()))?;
    Ok(Mutation {
        actor: caller(context, administration)?,
        request_id,
        request_digest: digest(input)?,
        session: context
            .request()
            .verified_request()
            .map(|request| request.caller().authorization_session_id.clone()),
    })
}

/// The kinds a deployment ID is.
pub(super) const DEPLOYMENT_KINDS: &[trellis_protocol::model::IdKind] = &[
    trellis_protocol::model::IdKind::ServiceDeployment,
    trellis_protocol::model::IdKind::DeviceDeployment,
];
/// The kinds an instance ID is.
pub(super) const INSTANCE_KINDS: &[trellis_protocol::model::IdKind] = &[
    trellis_protocol::model::IdKind::ServiceInstance,
    trellis_protocol::model::IdKind::DeviceInstance,
];
/// The kinds a principal ID is: a user, or what an instance acts as.
pub(super) const PRINCIPAL_KINDS: &[trellis_protocol::model::IdKind] = &[
    trellis_protocol::model::IdKind::ServiceAccount,
    trellis_protocol::model::IdKind::User,
    trellis_protocol::model::IdKind::InstancePrincipal,
];

/// The text of `id`, an ID a request names, when it is an ID of one of
/// `kinds`. Any other ID, a bare ULID included, is refused as invalid, as a
/// malformed one is, rather than looked up and not found.
pub(super) fn requested_id(
    id: &trellis_protocol::model::Ulid,
    kinds: &[trellis_protocol::model::IdKind],
) -> Result<String, AuthError> {
    if id.is_one_of(kinds) {
        return Ok(id.to_string());
    }
    Err(AuthError::Invalid(format!(
        "{id} is not {}",
        kinds.first().map_or("an ID", |kind| kind.noun())
    )))
}

/// Return fixed contract classifications, never internal failure text. Only a
/// validation failure says what was wrong with the caller's own input.
pub(super) fn rpc_error(error: AuthError) -> ServerError {
    let needed;
    let (error_type, code, message) = match &error {
        AuthError::NotFound(detail) | AuthError::Hidden(detail, _) => {
            (errors::AuthError::TYPE, "not_found", detail.as_str())
        }
        AuthError::Conflict(detail) => (
            errors::AuthError::TYPE,
            "revision_conflict",
            detail.as_str(),
        ),
        AuthError::Denied => (errors::AuthError::TYPE, "access_denied", "Not authorized"),
        AuthError::DeniedNeeding(detail) => {
            needed = format!("Not authorized: {detail}");
            (errors::AuthError::TYPE, "access_denied", needed.as_str())
        }
        AuthError::InUse(detail) => (errors::AuthError::TYPE, "already_in_use", detail.as_str()),
        AuthError::IdentityTaken => (
            errors::AuthError::TYPE,
            "identity_linked_to_another_user",
            "This OIDC sign-in is linked to another user",
        ),
        AuthError::RequiredMissing => (
            errors::AuthError::TYPE,
            "required_authority_unavailable",
            "Required authority unavailable",
        ),
        AuthError::ConsentChanged => (
            errors::AuthError::TYPE,
            "consent_changed",
            "Displayed consent changed",
        ),
        AuthError::ResourceLimit => (
            errors::AuthError::TYPE,
            "resource_limit",
            "Resource limit reached",
        ),
        AuthError::Retired => (
            errors::AuthError::TYPE,
            "session_retired",
            "Authorization session retired",
        ),
        AuthError::RateLimited(detail) => {
            (errors::AuthError::TYPE, "rate_limited", detail.as_str())
        }
        AuthError::Invalid(detail) => (
            errors::ValidationError::TYPE,
            "invalid_request",
            detail.as_str(),
        ),
        AuthError::Unavailable | AuthError::Broker(_) => (
            errors::UnexpectedError::TYPE,
            "temporarily_unavailable",
            "Temporarily unavailable",
        ),
        AuthError::Storage(_) | AuthError::Json(_) | AuthError::Protocol(_) => (
            errors::UnexpectedError::TYPE,
            "server_error",
            "Request failed",
        ),
    };
    ServerError::DeclaredRpc(
        DeclaredRpcError::new(
            error_type,
            message,
            [("code", serde_json::Value::String(code.to_owned()))],
        )
        .with_cause(&error),
    )
}

/// Resolved tenant-scoped target store & NATS connection for an operator control-plane call.
pub(crate) struct OperatorTenantTarget {
    pub(crate) tenant_id: String,
    pub(crate) is_system_admin: bool,
    pub(crate) store: Arc<PostgresAuthorizationStore>,
    pub(crate) nats: async_nats::Client,
}

/// Extracts `tenantId` from either an explicit typed field or `extra["tenantId"]`.
pub(crate) fn requested_tenant<'a>(
    explicit: Option<&'a str>,
    extra: &'a serde_json::Map<String, serde_json::Value>,
) -> Option<&'a str> {
    explicit
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| {
            extra
                .get("tenantId")
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
        })
}

/// Authorizes `actor` for `capability` in `requested_tenant` (defaulting to
/// `"default"`) and returns a tenant-scoped `PostgresAuthorizationStore`.
/// Non-administrators or administrators without scope over `requested_tenant`
/// are refused with `AuthError::Denied`.
pub(crate) async fn resolve_operator_tenant_capability(
    root_store: &Arc<PostgresAuthorizationStore>,
    oauth: &super::OAuthEngine,
    root_nats: &async_nats::Client,
    actor: &str,
    requested_tenant: Option<&str>,
    capability: &str,
) -> Result<OperatorTenantTarget, AuthError> {
    let tid = requested_tenant
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(DEFAULT_TENANT_ID);
    let mut conn = root_store.pool().acquire().await?;
    let is_system_admin =
        PostgresAuthorizationStore::require_tenant_capability(&mut conn, actor, tid, capability)
            .await?;
    if tid != DEFAULT_TENANT_ID && tid != SYSTEM_TENANT_ID {
        let active: bool = sqlx::query_scalar(
            "SELECT EXISTS( \
                SELECT 1 FROM trellis_platform.tenants \
                WHERE tenant_id = $1 AND state = 'active' \
            )",
        )
        .bind(tid)
        .fetch_one(&mut *conn)
        .await?;
        if !active {
            return Err(AuthError::NotFound(format!("tenant '{tid}' is not active")));
        }
        let cell = oauth
            .tenant_cells()
            .and_then(|cells| cells.get(tid))
            .ok_or(AuthError::Unavailable)?;
        return Ok(OperatorTenantTarget {
            tenant_id: tid.to_owned(),
            is_system_admin,
            store: cell.store.clone(),
            nats: cell.nats.clone(),
        });
    }
    let scoped = Arc::new(root_store.for_tenant(tid));
    Ok(OperatorTenantTarget {
        tenant_id: tid.to_owned(),
        is_system_admin,
        store: scoped,
        nats: root_nats.clone(),
    })
}

/// Authorizes `actor` for `administration` in `requested_tenant` (defaulting to
/// `"default"`) and returns a tenant-scoped `PostgresAuthorizationStore`.
pub(crate) async fn resolve_operator_tenant(
    root_store: &Arc<PostgresAuthorizationStore>,
    oauth: &super::OAuthEngine,
    root_nats: &async_nats::Client,
    actor: &str,
    requested_tenant: Option<&str>,
    administration: Administration,
) -> Result<OperatorTenantTarget, AuthError> {
    resolve_operator_tenant_capability(
        root_store,
        oauth,
        root_nats,
        actor,
        requested_tenant,
        administration.capability_id(),
    )
    .await
}
