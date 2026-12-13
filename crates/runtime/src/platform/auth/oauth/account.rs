//! Bounded account actions over the existing portal and account-flow repository.

use std::sync::Arc;

use axum::{
    extract::{Path, Query, State},
    http::HeaderMap,
    response::{Html, IntoResponse, Redirect, Response},
    Form,
};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use oauth_as::error::ErrorCode;
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use sqlx::PgConnection;
use trellis_runtime_apis::__types::trellis::{
    AuthAccountFlowRequested, AuthIdentityLinkCreateRequest, AuthIdentityLinkCreateResponse,
    AuthPasswordResetCreateRequest, AuthPasswordResetCreateResponse, AuthPasswordResetDelivery,
};

use super::super::postgres::{digest, timestamp, AuthError, Mutation, PostgresAuthorizationStore};
use super::super::rpc::requested_id;
use super::super::rpc_users::hash_password;
use super::super::Administration;
use super::{
    http::{cookie_response, error, fields, portal_cookie, portal_origin},
    oidc::{UpstreamFlow, VerifiedIdentity},
    OAuthEngine, OAuthStorage,
};

#[derive(Serialize, Deserialize)]
struct Payload {
    actor: String,
    reset_authority: Option<PasswordResetAuthority>,
    credential_version: Option<u64>,
    username: Option<String>,
    provider_revision: Option<u64>,
    protected: bool,
    #[serde(default)]
    handoff: Option<LinkHandoff>,
}

#[derive(Serialize, Deserialize)]
enum PasswordResetAuthority {
    /// An administrator who manages accounts made the link. It keeps working
    /// after they sign out, while they still manage the account.
    Administrator,
    /// A Workspace Admin holding `users.manage` in one or more workspace tenants
    /// initiated the reset (either direct token for an isolated user, or blind notify).
    WorkspaceAdministrator {
        tenant_id: Option<String>,
        notify: bool,
    },
    LocalOperator,
}

/// How long a password setup or reset link an administrator makes stays
/// valid: long enough to reach the person by email or chat. It works once.
const ADMINISTRATOR_LINK_SECONDS: i64 = 24 * 60 * 60;

#[derive(Serialize, Deserialize)]
struct LinkHandoff {
    session: String,
    expires: i64,
    used: bool,
}

pub(super) struct Action {
    pub(super) id: String,
    pub(super) target: String,
    pub(super) provider: Option<String>,
    /// `None` only for the initial administrator setup link.
    pub(super) expires: Option<i64>,
    payload: Payload,
}

fn hash(token: &str) -> String {
    URL_SAFE_NO_PAD.encode(Sha256::digest(token.as_bytes()))
}

fn token() -> Result<String, AuthError> {
    let mut bytes = [0; 32];
    getrandom::fill(&mut bytes).map_err(|_| AuthError::Unavailable)?;
    Ok(URL_SAFE_NO_PAD.encode(bytes))
}

async fn is_bootstrap_admin(conn: &mut PgConnection, principal: &str) -> Result<bool, AuthError> {
    let protected: bool = sqlx::query_scalar(
        "SELECT EXISTS( \
            SELECT 1 FROM trellis_platform.installation \
            WHERE id = 1 AND bootstrap_admin_principal_id = $1 \
        )",
    )
    .bind(principal)
    .fetch_one(conn)
    .await?;
    Ok(protected)
}

async fn reset_requester(
    conn: &mut PgConnection,
    actor: &str,
    session: &str,
    is_system_account_admin: bool,
    now: i64,
) -> Result<(), AuthError> {
    use super::super::{authorization_sessions::credential_snapshot, Credential};
    let required_cap = if is_system_account_admin {
        PostgresAuthorizationStore::require_administration(
            conn,
            actor,
            Administration::ManageAccounts,
        )
        .await?;
        Administration::ManageAccounts.capability_id()
    } else {
        if PostgresAuthorizationStore::administered_tenants_for(
            conn,
            actor,
            Administration::ManagePrincipals,
        )
        .await?
        .is_empty()
        {
            return Err(AuthError::Denied);
        }
        Administration::ManagePrincipals.capability_id()
    };
    let row: Option<(Option<String>, Option<String>)> = sqlx::query_as(
        "SELECT oauth_grant_id, identity_key_id \
         FROM trellis_platform.authorization_sessions \
         WHERE authorization_session_id = $1 \
           AND principal_id = $2 \
           AND state = 'active' AND hard_deadline > $3",
    )
    .bind(session)
    .bind(actor)
    .bind(now)
    .fetch_optional(&mut *conn)
    .await?;
    let (grant, identity) = row.ok_or(AuthError::Denied)?;
    let credential = match (grant, identity) {
        (Some(grant), None) => Credential::OAuthGrant(grant),
        (None, Some(identity)) => Credential::ProvisionedIdentity(identity),
        _ => return Err(AuthError::Denied),
    };
    let current = credential_snapshot(conn, &credential, now).await?;
    if current.principal_id != actor
        || !current
            .approved
            .iter()
            .flatten()
            .any(|capability| capability.capability_id == required_cap)
    {
        return Err(AuthError::Denied);
    }
    Ok(())
}

async fn action(
    conn: &mut PgConnection,
    token: &str,
    kind: &str,
    now: i64,
) -> Result<Action, AuthError> {
    if token.len() != 43
        || !token
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
    {
        return Err(AuthError::Denied);
    }
    type Row = (
        String,
        String,
        Option<String>,
        Option<i64>,
        serde_json::Value,
    );
    let row: Option<Row> = sqlx::query_as(
        "SELECT flow_id, target_principal_id, target_provider_id, expires_at, payload_json \
         FROM trellis_platform.account_flows \
         WHERE token_hash = $1 AND kind = $2 AND state = 'pending' \
           AND (expires_at IS NULL OR expires_at > $3)",
    )
    .bind(hash(token))
    .bind(kind)
    .bind(now)
    .fetch_optional(conn)
    .await?;
    let (id, target, provider, expires, payload) = row.ok_or(AuthError::Denied)?;
    Ok(Action {
        id,
        target,
        provider,
        expires,
        payload: serde_json::from_value(payload)?,
    })
}

/// Atomically reads and clears the sealed delivery token for a notify-only
/// password reset flow (#269) so a mail/notification worker can deliver the
/// reset link once to the user without ever exposing it to the requesting admin.
pub(crate) async fn claim_delivery_token(
    storage: &OAuthStorage,
    flow_id: &str,
    now: i64,
) -> Result<String, AuthError> {
    let flow_id_owned = flow_id.to_owned();
    let sealed: Vec<u8> = storage
        .authority
        .transaction("account_claim_delivery_token", |tx| {
            let flow_id_owned = flow_id_owned.clone();
            Box::pin(async move {
                let row: Option<Option<Vec<u8>>> = sqlx::query_scalar(
                    "SELECT sealed_delivery_token FROM trellis_platform.account_flows \
                     WHERE flow_id = $1 AND state = 'pending' \
                       AND sealed_delivery_token IS NOT NULL \
                       AND (expires_at IS NULL OR expires_at > $2) \
                     FOR UPDATE",
                )
                .bind(&flow_id_owned)
                .bind(now)
                .fetch_optional(tx.conn())
                .await?;
                let Some(sealed) = row.flatten() else {
                    return Err(AuthError::NotFound(format!(
                        "no pending delivery token for account flow {flow_id_owned}"
                    )));
                };
                sqlx::query(
                    "UPDATE trellis_platform.account_flows \
                     SET sealed_delivery_token = NULL, version = version + 1 \
                     WHERE flow_id = $1",
                )
                .bind(&flow_id_owned)
                .execute(tx.conn())
                .await?;
                Ok(sealed)
            })
        })
        .await?;
    storage
        .decode("account-delivery-token", flow_id, &sealed)
        .map_err(|_| AuthError::Unavailable)
}

/// Issue a replayable reset response without persisting its bearer token in plaintext.
pub(crate) async fn create_reset(
    storage: &OAuthStorage,
    identity: &Mutation,
    input: &AuthPasswordResetCreateRequest,
    requester_session: &str,
    now: i64,
) -> Result<AuthPasswordResetCreateResponse, AuthError> {
    let lookup = digest(&(
        identity.actor.as_str(),
        identity.request_id.as_str(),
        "password_reset",
    ))?;
    let sealed: Vec<u8> = storage
        .authority
        .mutate(
            "rpc.users.passwordReset.create",
            identity,
            input,
            now,
            |tx| {
                let actor = identity.actor.clone();
                let requester_session = requester_session.to_owned();
                let input = input.clone();
                let lookup = lookup.clone();
                Box::pin(async move {
                    let is_system_account_admin =
                        PostgresAuthorizationStore::holds_system_administration(
                            tx.conn(),
                            &actor,
                            Administration::ManageAccounts,
                        )
                        .await?;
                    reset_requester(
                        tx.conn(),
                        &actor,
                        &requester_session,
                        is_system_account_admin,
                        now,
                    )
                    .await?;
                    let target =
                        requested_id(&input.user_id, &[trellis_protocol::model::IdKind::User])?;
                    let protected = is_bootstrap_admin(tx.conn(), &target).await?;
                    if protected {
                        return Err(AuthError::Denied);
                    }
                    let delivery = input
                        .delivery
                        .clone()
                        .unwrap_or(AuthPasswordResetDelivery::Token);
                    if !is_system_account_admin {
                        let allowed_tenants = PostgresAuthorizationStore::administered_tenants_for(
                            tx.conn(),
                            &actor,
                            Administration::ManagePrincipals,
                        )
                        .await?;
                        if allowed_tenants.is_empty() {
                            return Err(AuthError::Denied);
                        }
                        if let Some(tid) = input.tenant_id.as_ref() {
                            if !allowed_tenants.contains(tid.as_ref()) {
                                return Err(AuthError::Denied);
                            }
                        }
                        if delivery == AuthPasswordResetDelivery::Token {
                            let has_outside =
                                PostgresAuthorizationStore::user_has_access_outside_tenants(
                                    tx.conn(),
                                    &target,
                                    &allowed_tenants,
                                    now,
                                )
                                .await?;
                            if has_outside {
                                return Err(AuthError::Denied);
                            }
                        }
                    } else {
                        PostgresAuthorizationStore::require_account_access(
                            tx.conn(),
                            &actor,
                            &target,
                        )
                        .await?;
                    }
                    let row: Option<(Option<String>, Option<i64>)> = sqlx::query_as(
                        "SELECT COALESCE(c.normalized_username, ( \
                                SELECT provider_subject FROM trellis_platform.provider_identities \
                                WHERE principal_id = p.principal_id AND provider = 'local' \
                            )), c.version \
                         FROM trellis_platform.principals p \
                         LEFT JOIN trellis_platform.local_credentials c USING (principal_id) \
                         WHERE p.principal_id = $1 AND p.kind = 'user' AND p.state = 'active'",
                    )
                    .bind(&target)
                    .fetch_optional(tx.conn())
                    .await?;
                    let (username, version) =
                        row.ok_or_else(|| AuthError::NotFound(format!("no active user {target}")))?;
                    let username = username.ok_or(AuthError::Denied)?;
                    let reset_token = token()?;
                    let payload = Payload {
                        actor: actor.clone(),
                        reset_authority: Some(if is_system_account_admin {
                            PasswordResetAuthority::Administrator
                        } else {
                            PasswordResetAuthority::WorkspaceAdministrator {
                                tenant_id: input.tenant_id.as_ref().map(|t| t.as_ref().to_owned()),
                                notify: delivery == AuthPasswordResetDelivery::Notify,
                            }
                        }),
                        username: Some(username),
                        credential_version: version.and_then(|v| u64::try_from(v).ok()),
                        provider_revision: None,
                        protected,
                        handoff: None,
                    };
                    let expires = now + ADMINISTRATOR_LINK_SECONDS;
                    let flow_id = trellis_protocol::model::IdKind::AccountFlow.generate();
                    let sealed_delivery_token = if delivery == AuthPasswordResetDelivery::Notify {
                        Some(
                            storage
                                .encode("account-delivery-token", &flow_id, &reset_token)
                                .map_err(|_| AuthError::Unavailable)?,
                        )
                    } else {
                        None
                    };
                    insert(
                        tx.conn(),
                        &flow_id,
                        input.tenant_id.as_ref().map(AsRef::as_ref),
                        &reset_token,
                        sealed_delivery_token.as_deref(),
                        "password_reset",
                        &target,
                        None,
                        &payload,
                        now,
                        Some(expires),
                    )
                    .await?;
                    let expires_at = timestamp(expires)?;
                    let response_token = if delivery == AuthPasswordResetDelivery::Notify {
                        let profile = super::super::profiles::read(tx.conn(), &target).await?;
                        let event = AuthAccountFlowRequested {
                            event_id: trellis_protocol::model::IdKind::Event
                                .generate()
                                .parse()
                                .map_err(|_| AuthError::Unavailable)?,
                            occurred_at: timestamp(now)?,
                            flow_id: flow_id.clone(),
                            kind: "password_reset".into(),
                            principal_id: input.user_id,
                            email: profile.email,
                            display_name: Some(profile.display_name),
                            tenant_id: input.tenant_id.clone(),
                            expires_at: expires_at.clone(),
                            extra: Default::default(),
                        };
                        use trellis_rs::client::EventDescriptor as _;
                        use trellis_runtime_apis::apis::trellis_auth_v1::events;
                        type FlowEvent = events::AccountFlowRequested;
                        let descriptor =
                            FlowEvent::descriptor_identity().map_err(|_| AuthError::Unavailable)?;
                        let effect_tenant = input
                            .tenant_id
                            .as_ref()
                            .map(AsRef::as_ref)
                            .unwrap_or_else(|| storage.authority.tenant_id());
                        super::super::revocation::enqueue_effect(
                            tx,
                            effect_tenant,
                            "event",
                            &serde_json::json!({
                                "subject": FlowEvent::SUBJECT,
                                "descriptor": descriptor,
                                "event": event,
                            }),
                            None,
                            now,
                        )
                        .await?;
                        String::new()
                    } else {
                        reset_token
                    };
                    let response = AuthPasswordResetCreateResponse {
                        token: response_token,
                        expires_at,
                        delivery: Some(delivery),
                        flow_id: Some(flow_id),
                        extra: Default::default(),
                    };
                    storage
                        .encode("account-response", &lookup, &response)
                        .map_err(|_| AuthError::Unavailable)
                })
            },
        )
        .await?;
    storage
        .decode("account-response", &lookup, &sealed)
        .map_err(|_| AuthError::Unavailable)
}

/// Issue an isolated portal link action; identity verification happens only upstream.
pub(crate) async fn create_link(
    storage: &OAuthStorage,
    identity: &Mutation,
    input: &AuthIdentityLinkCreateRequest,
    now: i64,
) -> Result<AuthIdentityLinkCreateResponse, AuthError> {
    let lookup = digest(&(
        identity.actor.as_str(),
        identity.request_id.as_str(),
        "identity_link",
    ))?;
    let oauth_issuer = storage.authority.settings.oauth_issuer.clone();
    let sealed: Vec<u8> = storage
        .authority
        .mutate(
            "rpc.users.identityLink.create",
            identity,
            input,
            now,
            |tx| {
                let actor = identity.actor.clone();
                let input = input.clone();
                let lookup = lookup.clone();
                let oauth_issuer = oauth_issuer.clone();
                Box::pin(async move {
                    let user: bool = sqlx::query_scalar(
                        "SELECT EXISTS( \
                        SELECT 1 FROM trellis_platform.principals \
                        WHERE principal_id = $1 AND kind = 'user' AND state = 'active' \
                    )",
                    )
                    .bind(&actor)
                    .fetch_one(tx.conn())
                    .await?;
                    if !user {
                        return Err(AuthError::Denied);
                    }
                    let provider = requested_id(
                        &input.provider_id,
                        &[trellis_protocol::model::IdKind::OidcProvider],
                    )?;
                    let revision: Option<i64> = sqlx::query_scalar(
                        "SELECT revision FROM trellis_platform.oidc_providers \
                     WHERE provider_id = $1 AND state = 'active'",
                    )
                    .bind(&provider)
                    .fetch_optional(tx.conn())
                    .await?;
                    let revision =
                        revision
                            .and_then(|r| u64::try_from(r).ok())
                            .ok_or_else(|| {
                                AuthError::NotFound(format!("no active OIDC provider {provider}"))
                            })?;
                    let protected = is_bootstrap_admin(tx.conn(), &actor).await?;
                    let link_token = token()?;
                    let payload = Payload {
                        actor: actor.clone(),
                        reset_authority: None,
                        username: None,
                        credential_version: None,
                        provider_revision: Some(revision),
                        protected,
                        handoff: None,
                    };
                    let flow_id = trellis_protocol::model::IdKind::AccountFlow.generate();
                    insert(
                        tx.conn(),
                        &flow_id,
                        None,
                        &link_token,
                        None,
                        "identity_link",
                        &actor,
                        Some(&provider),
                        &payload,
                        now,
                        Some(now + 300),
                    )
                    .await?;
                    let response = AuthIdentityLinkCreateResponse {
                        authorization_url: format!(
                            "{oauth_issuer}/account/link?token={link_token}"
                        ),
                        expires_at: timestamp(now + 300)?,
                        extra: Default::default(),
                    };
                    storage
                        .encode("account-response", &lookup, &response)
                        .map_err(|_| AuthError::Unavailable)
                })
            },
        )
        .await?;
    storage
        .decode("account-response", &lookup, &sealed)
        .map_err(|_| AuthError::Unavailable)
}

/// Issue an account reset under local filesystem/operator authority, never RPC
/// authority, returning its one-time token. Initialization and explicit local
/// recovery share this issuer. The initial administrator setup link (`expires`
/// false) stays valid until used; a recovery link lasts five minutes.
pub(crate) async fn create_local_reset_in_transaction(
    conn: &mut PgConnection,
    principal: &str,
    now: i64,
    expires: bool,
) -> Result<String, AuthError> {
    let row: Option<(String, i64)> = sqlx::query_as(
        "SELECT c.normalized_username, c.version \
         FROM trellis_platform.local_credentials c \
         JOIN trellis_platform.principals p USING (principal_id) \
         WHERE c.principal_id = $1 AND p.state = 'active' AND p.kind = 'user'",
    )
    .bind(principal)
    .fetch_optional(&mut *conn)
    .await?;
    let (username, version) = row.ok_or_else(|| {
        AuthError::NotFound(format!(
            "active user {principal} has no username and password"
        ))
    })?;
    let protected = is_bootstrap_admin(&mut *conn, principal).await?;
    let reset_token = token()?;
    let payload = Payload {
        actor: principal.into(),
        reset_authority: Some(PasswordResetAuthority::LocalOperator),
        username: Some(username),
        credential_version: Some(u64::try_from(version).map_err(|_| AuthError::Unavailable)?),
        provider_revision: None,
        protected,
        handoff: None,
    };
    sqlx::query(
        "UPDATE trellis_platform.account_flows \
         SET state = 'revoked', sealed_delivery_token = NULL, version = version + 1 \
         WHERE target_principal_id = $1 AND kind = 'password_reset' AND state = 'pending'",
    )
    .bind(principal)
    .execute(&mut *conn)
    .await?;
    let flow_id = trellis_protocol::model::IdKind::AccountFlow.generate();
    insert(
        conn,
        &flow_id,
        None,
        &reset_token,
        None,
        "password_reset",
        principal,
        None,
        &payload,
        now,
        expires.then_some(now + 300),
    )
    .await?;
    Ok(reset_token)
}

#[expect(clippy::too_many_arguments)]
async fn insert(
    conn: &mut PgConnection,
    flow_id: &str,
    tenant_id: Option<&str>,
    token: &str,
    sealed_delivery_token: Option<&[u8]>,
    kind: &str,
    target: &str,
    provider: Option<&str>,
    payload: &Payload,
    now: i64,
    expires_at: Option<i64>,
) -> Result<(), AuthError> {
    let payload_value = serde_json::to_value(payload)?;
    sqlx::query(
        "INSERT INTO trellis_platform.account_flows \
         (flow_id, kind, tenant_id, token_hash, sealed_delivery_token, target_principal_id, \
          target_provider_id, payload_json, state, created_at, expires_at, version) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 'pending', $9, $10, 1)",
    )
    .bind(flow_id)
    .bind(kind)
    .bind(tenant_id)
    .bind(hash(token))
    .bind(sealed_delivery_token)
    .bind(target)
    .bind(provider)
    .bind(payload_value)
    .bind(now)
    .bind(expires_at)
    .execute(conn)
    .await?;
    Ok(())
}

/// Validate exact current portal-user continuity before leaving for upstream reauthentication.
pub(super) async fn link_session(
    storage: &OAuthStorage,
    token: &str,
    cookie: &str,
    csrf: &str,
    provider: &str,
    now: i64,
) -> Result<Action, AuthError> {
    let login = storage.authority.portal_login(cookie, csrf, now).await?;
    let token_owned = token.to_owned();
    let provider_owned = provider.to_owned();
    storage
        .authority
        .transaction("account_link_session", |tx| {
            let token_owned = token_owned.clone();
            let provider_owned = provider_owned.clone();
            let login = login.clone();
            Box::pin(async move {
                let mut action = action(tx.conn(), &token_owned, "identity_link", now).await?;
                if action.target != login.principal_id
                    || action.payload.actor != login.principal_id
                    || action.provider.as_deref() != Some(provider_owned.as_str())
                {
                    return Err(AuthError::Denied);
                }
                let current: Option<i64> = sqlx::query_scalar(
                    "SELECT revision FROM trellis_platform.oidc_providers \
                     WHERE provider_id = $1 AND state = 'active'",
                )
                .bind(&provider_owned)
                .fetch_optional(tx.conn())
                .await?;
                if current.and_then(|r| u64::try_from(r).ok()) != action.payload.provider_revision {
                    return Err(AuthError::Denied);
                }
                let handoff = action.payload.handoff.as_mut().ok_or(AuthError::Denied)?;
                if handoff.session != login.session_id || handoff.expires <= now || handoff.used {
                    return Err(AuthError::Denied);
                }
                handoff.used = true;
                let payload_value = serde_json::to_value(&action.payload)?;
                sqlx::query(
                    "UPDATE trellis_platform.account_flows \
                     SET payload_json = $1, version = version + 1 WHERE flow_id = $2",
                )
                .bind(payload_value)
                .bind(&action.id)
                .execute(tx.conn())
                .await?;
                Ok(action)
            })
        })
        .await
}

/// Redeem a reset in one transaction after the expensive password hash was computed off-lock.
pub(crate) async fn complete_reset(
    storage: &OAuthStorage,
    token: &str,
    cookie: &str,
    csrf: &str,
    replacement: &str,
    now: i64,
) -> Result<(), AuthError> {
    storage
        .authority
        .portal_session_identity(cookie, csrf, now)
        .await?;
    let token_owned = token.to_owned();
    let cookie_hash = hash(cookie);
    let csrf_hash = hash(csrf);
    let replacement_owned = replacement.to_owned();
    storage
        .authority
        .transaction("account_complete_reset", |tx| {
            let token_owned = token_owned.clone();
            let cookie_hash = cookie_hash.clone();
            let csrf_hash = csrf_hash.clone();
            let replacement_owned = replacement_owned.clone();
            Box::pin(async move {
                let action = action(tx.conn(), &token_owned, "password_reset", now).await?;
                let session: bool = sqlx::query_scalar(
                    "SELECT EXISTS( \
                        SELECT 1 FROM trellis_platform.portal_sessions \
                        WHERE cookie_hash = $1 AND csrf_hash = $2 AND expires_at > $3 \
                    )",
                )
                .bind(&cookie_hash)
                .bind(&csrf_hash)
                .bind(now)
                .fetch_one(tx.conn())
                .await?;
                if !session {
                    return Err(AuthError::Denied);
                }
                let protected = is_bootstrap_admin(tx.conn(), &action.target).await?;
                let active: bool = sqlx::query_scalar(
                    "SELECT EXISTS( \
                        SELECT 1 FROM trellis_platform.principals \
                        WHERE principal_id = $1 AND kind = 'user' AND state = 'active' \
                    )",
                )
                .bind(&action.target)
                .fetch_one(tx.conn())
                .await?;
                if protected != action.payload.protected || !active {
                    return Err(AuthError::Denied);
                }
                match &action.payload.reset_authority {
                    Some(PasswordResetAuthority::Administrator) => {
                        if protected {
                            return Err(AuthError::Denied);
                        }
                        PostgresAuthorizationStore::require_account_access(
                            tx.conn(),
                            &action.payload.actor,
                            &action.target,
                        )
                        .await?;
                    }
                    Some(PasswordResetAuthority::WorkspaceAdministrator { tenant_id, notify }) => {
                        if protected {
                            return Err(AuthError::Denied);
                        }
                        let allowed_tenants = PostgresAuthorizationStore::administered_tenants_for(
                            tx.conn(),
                            &action.payload.actor,
                            Administration::ManagePrincipals,
                        )
                        .await?;
                        if allowed_tenants.is_empty()
                            || tenant_id
                                .as_deref()
                                .is_some_and(|tid| !allowed_tenants.contains(tid))
                        {
                            return Err(AuthError::Denied);
                        }
                        if !*notify {
                            let has_outside =
                                PostgresAuthorizationStore::user_has_access_outside_tenants(
                                    tx.conn(),
                                    &action.target,
                                    &allowed_tenants,
                                    now,
                                )
                                .await?;
                            if has_outside {
                                return Err(AuthError::Denied);
                            }
                        }
                    }
                    Some(PasswordResetAuthority::LocalOperator)
                        if action.payload.actor == action.target => {}
                    _ => return Err(AuthError::Denied),
                }
                let revision = action.payload.credential_version.unwrap_or(0);
                match action.payload.credential_version {
                    Some(version) => {
                        let ver = i64::try_from(version).map_err(|_| AuthError::Unavailable)?;
                        let updated = sqlx::query(
                            "UPDATE trellis_platform.local_credentials \
                             SET password_hash = $1, version = version + 1, \
                                 password_changed_at = $2, updated_at = $2, \
                                 failed_attempts = 0, locked_until = NULL \
                             WHERE principal_id = $3 AND version = $4",
                        )
                        .bind(&replacement_owned)
                        .bind(now)
                        .bind(&action.target)
                        .bind(ver)
                        .execute(tx.conn())
                        .await?
                        .rows_affected();
                        if updated != 1 {
                            return Err(AuthError::Conflict(
                                "the password changed since this link was made; ask for a new link"
                                    .into(),
                            ));
                        }
                    }
                    None => {
                        let present: bool = sqlx::query_scalar(
                            "SELECT EXISTS( \
                                SELECT 1 FROM trellis_platform.local_credentials \
                                WHERE principal_id = $1 \
                            )",
                        )
                        .bind(&action.target)
                        .fetch_one(tx.conn())
                        .await?;
                        if present {
                            return Err(AuthError::Conflict(
                                "a password was set since this link was made; ask for a new link"
                                    .into(),
                            ));
                        }
                        sqlx::query(
                            "INSERT INTO trellis_platform.local_credentials \
                             (principal_id, normalized_username, password_hash, hash_profile, \
                              password_changed_at, failed_attempts, updated_at, version) \
                             VALUES ($1, $2, $3, 1, $4, 0, $4, 1)",
                        )
                        .bind(&action.target)
                        .bind(&action.payload.username)
                        .bind(&replacement_owned)
                        .bind(now)
                        .execute(tx.conn())
                        .await?;
                    }
                }
                let scope =
                    super::super::revocation::EnforcementScope::Principal(action.target.clone());
                let audit =
                    serde_json::json!({"flowId": action.id, "credentialRevision": revision + 1});
                let logins: Vec<String> = sqlx::query_scalar(
                    "SELECT login_session_id FROM trellis_platform.login_sessions \
                     WHERE principal_id = $1 AND revoked_at IS NULL",
                )
                .bind(&action.target)
                .fetch_all(tx.conn())
                .await?;
                for login in logins {
                    let root = super::super::revocation::EnforcementScope::Login(login);
                    let identity = Mutation {
                        actor: action.payload.actor.clone(),
                        request_id: trellis_protocol::model::IdKind::Request.generate(),
                        request_digest: digest(&root)?,
                        session: None,
                    };
                    storage
                        .authority
                        .revoke_root_in_transaction(tx, &identity, &root, now)
                        .await?;
                }
                super::super::revocation::enqueue_scope(
                    tx,
                    storage.authority.tenant_id(),
                    &scope,
                    now,
                )
                .await?;
                consume(tx.conn(), &action.id, now).await?;
                sqlx::query(
                    "INSERT INTO trellis_platform.security_audit \
                     (audit_id, actor_principal_id, kind, target_id, data_json, created_at) \
                     VALUES ($1, $2, 'account.passwordReset.complete', $3, $4, $5)",
                )
                .bind(trellis_protocol::model::IdKind::Audit.generate())
                .bind(&action.payload.actor)
                .bind(&action.target)
                .bind(&audit)
                .bind(now)
                .execute(tx.conn())
                .await?;
                Ok(())
            })
        })
        .await
}

pub(super) async fn complete_link(
    storage: &OAuthStorage,
    flow: &UpstreamFlow,
    verified: &VerifiedIdentity,
    cookie: &str,
    csrf: &str,
    now: i64,
) -> Result<(), AuthError> {
    let token_str = flow.account_token.as_deref().ok_or(AuthError::Denied)?;
    let login = storage.authority.portal_login(cookie, csrf, now).await?;
    if login.session_id != flow.session_id {
        return Err(AuthError::Denied);
    }
    let token_owned = token_str.to_owned();
    let cookie_hash = hash(cookie);
    let csrf_hash = hash(csrf);
    let provider_id = flow.provider.provider_id.clone();
    let provider_rev = flow.provider.revision;
    let flow_tx = flow.authorization_transaction.clone();
    let flow_session = flow.session_id.clone();
    let verified_subject = verified.subject.clone();
    let verified_profile = verified.profile.clone();
    let verified_expires = verified.expires_at;

    storage
        .authority
        .transaction("account_complete_link", |tx| {
            let token_owned = token_owned.clone();
            let cookie_hash = cookie_hash.clone();
            let csrf_hash = csrf_hash.clone();
            let provider_id = provider_id.clone();
            let flow_tx = flow_tx.clone();
            let flow_session = flow_session.clone();
            let verified_subject = verified_subject.clone();
            let verified_profile = verified_profile.clone();
            let login = login.clone();
            Box::pin(async move {
                let action = action(tx.conn(), &token_owned, "identity_link", now).await?;
                if action.target != login.principal_id
                    || action.payload.actor != login.principal_id
                    || action.id != flow_tx
                    || action.provider.as_deref() != Some(provider_id.as_str())
                    || action.payload.provider_revision != Some(provider_rev)
                    || verified_expires <= now
                    || !action
                        .payload
                        .handoff
                        .as_ref()
                        .is_some_and(|handoff| handoff.used && handoff.session == flow_session)
                {
                    return Err(AuthError::Denied);
                }
                let rev_i64 = i64::try_from(provider_rev).map_err(|_| AuthError::Unavailable)?;
                let live: bool = sqlx::query_scalar(
                    "SELECT EXISTS( \
                        SELECT 1 FROM trellis_platform.portal_sessions s \
                        JOIN trellis_platform.login_sessions l ON l.login_session_id = s.login_session_id \
                        JOIN trellis_platform.principals p ON p.principal_id = l.principal_id \
                        JOIN trellis_platform.oidc_providers o ON o.provider_id = $1 \
                        WHERE s.portal_session_id = $2 \
                          AND l.principal_id = $3 \
                          AND l.revoked_at IS NULL AND l.expires_at > $4 \
                          AND s.expires_at > $4 \
                          AND p.state = 'active' \
                          AND o.state = 'active' AND o.revision = $5 \
                          AND s.cookie_hash = $6 AND s.csrf_hash = $7 \
                    )",
                )
                .bind(&provider_id)
                .bind(&login.session_id)
                .bind(&action.target)
                .bind(now)
                .bind(rev_i64)
                .bind(&cookie_hash)
                .bind(&csrf_hash)
                .fetch_one(tx.conn())
                .await?;
                if !live {
                    return Err(AuthError::Denied);
                }
                let already_linked = PostgresAuthorizationStore::link_oidc_identity_in(
                    tx.conn(),
                    &action.target,
                    &provider_id,
                    &verified_subject,
                    now,
                )
                .await?;
                super::super::profiles::ingest(
                    tx.conn(),
                    &action.target,
                    &provider_id,
                    &verified_subject,
                    &verified_profile,
                    now,
                )
                .await?;
                consume(tx.conn(), &action.id, now).await?;
                let audit = serde_json::json!({
                    "flowId": action.id,
                    "providerId": provider_id,
                    "identityAlreadyLinked": already_linked
                });
                sqlx::query(
                    "INSERT INTO trellis_platform.security_audit \
                     (audit_id, actor_principal_id, kind, target_id, data_json, created_at) \
                     VALUES ($1, $2, 'account.identityLink.complete', $3, $4, $5)",
                )
                .bind(trellis_protocol::model::IdKind::Audit.generate())
                .bind(&login.principal_id)
                .bind(&action.target)
                .bind(&audit)
                .bind(now)
                .execute(tx.conn())
                .await?;
                Ok(())
            })
        })
        .await
}

async fn consume(conn: &mut PgConnection, id: &str, now: i64) -> Result<(), AuthError> {
    let updated = sqlx::query(
        "UPDATE trellis_platform.account_flows \
         SET state = 'consumed', consumed_at = $1, sealed_delivery_token = NULL, \
             version = version + 1 \
         WHERE flow_id = $2 AND state = 'pending' \
           AND (expires_at IS NULL OR expires_at > $1)",
    )
    .bind(now)
    .bind(id)
    .execute(conn)
    .await?
    .rows_affected();
    if updated != 1 {
        return Err(AuthError::Denied);
    }
    Ok(())
}

pub(super) async fn page(
    State(engine): State<Arc<OAuthEngine>>,
    Path(kind): Path<String>,
    headers: HeaderMap,
    Query(pairs): Query<Vec<(String, String)>>,
) -> Response {
    let form = match fields(pairs) {
        Ok(form) => form,
        Err(_) => return error(ErrorCode::InvalidRequest),
    };
    let Some(token) = form.get("token") else {
        return error(ErrorCode::InvalidRequest);
    };
    let authority = &engine.server.store().authority;
    if kind == "continue" {
        if headers.contains_key(axum::http::header::ORIGIN) && !portal_origin(&engine, &headers) {
            return error(ErrorCode::AccessDenied);
        }
        let mut conn = match authority.pool().acquire().await {
            Ok(conn) => conn,
            Err(cause) => {
                return error(super::http::denied_or_failed(
                    "could not read the account link",
                    AuthError::from(cause),
                ))
            }
        };
        let action = match action(&mut conn, token, "identity_link", crate::clock::unix_now()).await
        {
            Ok(action) => action,
            Err(cause) => {
                return error(super::http::denied_or_failed(
                    "could not read the account link",
                    cause,
                ))
            }
        };
        let Some(provider) = action.provider else {
            return error(ErrorCode::AccessDenied);
        };
        let mut response = super::upstream_http::start(
            State(engine),
            Path(provider),
            headers,
            Query(vec![("link".into(), token.clone())]),
        )
        .await;
        response.headers_mut().insert(
            axum::http::header::CACHE_CONTROL,
            axum::http::HeaderValue::from_static("no-store"),
        );
        response.headers_mut().insert(
            axum::http::header::REFERRER_POLICY,
            axum::http::HeaderValue::from_static("no-referrer"),
        );
        return response;
    }
    let flow_kind = match kind.as_str() {
        "reset" => "password_reset",
        "link" => "identity_link",
        _ => return error(ErrorCode::InvalidRequest),
    };
    let current = portal_cookie(&headers, "__Host-trellis-portal")
        .zip(portal_cookie(&headers, "__Host-trellis-portal-csrf"));
    let now = crate::clock::unix_now();
    let action = {
        let mut conn = match authority.pool().acquire().await {
            Ok(conn) => conn,
            Err(cause) => {
                return error(super::http::denied_or_failed(
                    "could not read the account link",
                    AuthError::from(cause),
                ))
            }
        };
        match action(&mut conn, token, flow_kind, now).await {
            Ok(action) => action,
            Err(cause) => {
                return error(super::http::denied_or_failed(
                    "could not read the account link",
                    cause,
                ))
            }
        }
    };
    let has_session = match &current {
        Some((cookie, csrf)) => authority
            .portal_session_identity(cookie, csrf, now)
            .await
            .is_ok(),
        None => false,
    };
    let (current, guest) = if has_session {
        (current.unwrap_or_default(), None)
    } else {
        match authority.create_portal_session(now).await {
            Ok(session) => (
                (session.cookie.clone(), session.csrf.clone()),
                Some(session),
            ),
            Err(cause) => {
                return error(super::http::failed(
                    "could not open a Portal session",
                    cause,
                ))
            }
        }
    };
    let signed_in = match authority.portal_login(&current.0, &current.1, now).await {
        Ok(login) => {
            let mut conn = match authority.pool().acquire().await {
                Ok(conn) => conn,
                Err(cause) => {
                    return error(super::http::failed(
                        "could not read who is signed in",
                        cause,
                    ))
                }
            };
            let known = match super::http::signed_in_as(&mut conn, &login.principal_id).await {
                Ok(known) => known,
                Err(cause) => {
                    return error(super::http::failed(
                        "could not read who is signed in",
                        cause,
                    ))
                }
            };
            let label = ["name", "username", "email"]
                .iter()
                .find_map(|part| known[part].as_str().map(str::to_owned))
                .unwrap_or_else(|| login.principal_id.clone());
            Some((login.principal_id, label))
        }
        Err(AuthError::Denied) => None,
        Err(cause) => {
            return error(super::http::failed(
                "could not read the Portal login",
                cause,
            ))
        }
    };
    let minimum = {
        let mut conn = match authority.pool().acquire().await {
            Ok(conn) => conn,
            Err(cause) => {
                return error(super::http::failed(
                    "could not read the sign-in policy",
                    cause,
                ))
            }
        };
        match super::super::sign_in::read(&mut conn).await {
            Ok(settings) => settings.password_min_length.0,
            Err(cause) => {
                return error(super::http::failed(
                    "could not read the sign-in policy",
                    cause,
                ))
            }
        }
    };
    let csrf = current.1;
    let (title, body) = if kind == "reset" {
        (
            "Set a new password",
            reset_form(token, &csrf, minimum, None),
        )
    } else {
        let switch = |class: &str| {
            format!(
                r#"<form method="post" action="/portal/switch-account"><input type="hidden" name="link" value="{token}"><input type="hidden" name="csrf" value="{csrf}"><button class="{class} block">Use a different account</button></form>"#
            )
        };
        match signed_in {
            Some((principal, label)) if principal == action.target => (
                "Link OIDC sign-in",
                format!(
                    r#"<p class="muted">Signed in as <strong>{}</strong></p><p class="muted">Add your OIDC sign-in to this account so you can use it next time.</p><form method="post" action="/portal/account/link"><input type="hidden" name="token" value="{token}"><input type="hidden" name="csrf" value="{csrf}"><button class="primary block">Continue</button></form>{}"#,
                    super::http::escape(&label),
                    switch("")
                ),
            ),
            Some((_, label)) => (
                "Use the account to link",
                format!(
                    r#"<p class="muted">You're signed in as <strong>{}</strong>, but this link is for another account. Sign in to the account you want to link.</p>{}"#,
                    super::http::escape(&label),
                    switch("primary")
                ),
            ),
            None => (
                "Sign in",
                format!(
                    r#"<p class="muted">Sign in to the account you want to link.</p><form method="post" action="/portal/account/login"><input type="hidden" name="token" value="{token}"><input type="hidden" name="csrf" value="{csrf}"><label class="field" for="username">Username</label><input id="username" name="username" type="text" autocomplete="username" required><label class="field" for="password">Password</label><input id="password" name="password" type="password" autocomplete="current-password" required><button class="primary block">Sign in</button></form>"#
                ),
            ),
        }
    };
    let response = html(&engine, title, &body).await;
    match guest {
        Some(guest) => cookie_response(&guest.cookie, Some(&guest.csrf), 300, response),
        None => response,
    }
}

pub(super) async fn submit(
    State(engine): State<Arc<OAuthEngine>>,
    Path(kind): Path<String>,
    headers: HeaderMap,
    Form(pairs): Form<Vec<(String, String)>>,
) -> Response {
    if !portal_origin(&engine, &headers) {
        return error(ErrorCode::InvalidRequest);
    }
    let form = match fields(pairs) {
        Ok(form) => form,
        Err(_) => return error(ErrorCode::InvalidRequest),
    };
    let (Some(token), Some(csrf), Some(cookie)) = (
        form.get("token"),
        form.get("csrf"),
        portal_cookie(&headers, "__Host-trellis-portal"),
    ) else {
        return error(ErrorCode::AccessDenied);
    };
    let storage = engine.server.store();
    let authority = &storage.authority;
    if kind == "link" {
        let now = crate::clock::unix_now();
        let login = match authority.portal_login(&cookie, csrf, now).await {
            Ok(login) => login,
            Err(cause) => {
                return error(super::http::denied_or_failed(
                    "could not continue the account link",
                    cause,
                ))
            }
        };
        let replacement = match self::token() {
            Ok(t) => t,
            Err(cause) => {
                return error(super::http::denied_or_failed(
                    "could not continue the account link",
                    cause,
                ))
            }
        };
        let token_owned = token.clone();
        let reviewed = authority
            .transaction("account_submit_link", |tx| {
                let token_owned = token_owned.clone();
                let replacement = replacement.clone();
                let login = login.clone();
                Box::pin(async move {
                    let mut action = action(tx.conn(), &token_owned, "identity_link", now).await?;
                    if action.target != login.principal_id
                        || action.payload.actor != login.principal_id
                        || action.payload.handoff.is_some()
                    {
                        return Err(AuthError::Denied);
                    }
                    let revision: Option<i64> = sqlx::query_scalar(
                        "SELECT revision FROM trellis_platform.oidc_providers \
                         WHERE provider_id = $1 AND state = 'active'",
                    )
                    .bind(&action.provider)
                    .fetch_optional(tx.conn())
                    .await?;
                    if revision.and_then(|r| u64::try_from(r).ok())
                        != action.payload.provider_revision
                        || revision.is_none()
                    {
                        return Err(AuthError::Denied);
                    }
                    action.payload.handoff = Some(LinkHandoff {
                        session: login.session_id,
                        expires: action
                            .expires
                            .map_or(now + 60, |expires| expires.min(now + 60)),
                        used: false,
                    });
                    let payload_value = serde_json::to_value(&action.payload)?;
                    sqlx::query(
                        "UPDATE trellis_platform.account_flows \
                         SET token_hash = $1, payload_json = $2, version = version + 1 \
                         WHERE flow_id = $3",
                    )
                    .bind(hash(&replacement))
                    .bind(payload_value)
                    .bind(&action.id)
                    .execute(tx.conn())
                    .await?;
                    Ok(replacement)
                })
            })
            .await;
        return match reviewed {
            Ok(token) => {
                let mut response = html(
                    &engine,
                    "Continue to your OIDC sign-in",
                    &format!(
                        r#"<p class="muted">Sign in with your OIDC account to finish linking it.</p><a class="button primary block" href="/account/continue?token={token}" rel="noreferrer">Continue</a>"#
                    ),
                )
                .await;
                response.headers_mut().insert(
                    axum::http::header::REFERRER_POLICY,
                    axum::http::HeaderValue::from_static("no-referrer"),
                );
                response
            }
            Err(cause) => error(super::http::denied_or_failed(
                "could not continue the account link",
                cause,
            )),
        };
    }
    let Some(password) = form.get("password") else {
        return error(ErrorCode::InvalidRequest);
    };
    if kind == "reset" {
        let now = crate::clock::unix_now();
        if let Err(cause) = authority.portal_session_identity(&cookie, csrf, now).await {
            return error(super::http::denied_or_failed(
                "could not set the new password",
                cause,
            ));
        }
        {
            let mut conn = match authority.pool().acquire().await {
                Ok(conn) => conn,
                Err(cause) => {
                    return error(super::http::denied_or_failed(
                        "could not set the new password",
                        AuthError::from(cause),
                    ))
                }
            };
            if let Err(cause) = action(&mut conn, token, "password_reset", now).await {
                return error(super::http::denied_or_failed(
                    "could not set the new password",
                    cause,
                ));
            }
        }
        let minimum = {
            let mut conn = match authority.pool().acquire().await {
                Ok(conn) => conn,
                Err(cause) => {
                    return error(super::http::denied_or_failed(
                        "could not set the new password",
                        AuthError::from(cause),
                    ))
                }
            };
            match super::super::sign_in::read(&mut conn).await {
                Ok(settings) => settings.password_min_length.0,
                Err(cause) => {
                    return error(super::http::denied_or_failed(
                        "could not set the new password",
                        cause,
                    ))
                }
            }
        };
        if password.len() > 4096 {
            return html(
                &engine,
                "Set a new password",
                &reset_form(token, csrf, minimum, Some("That password is too long.")),
            )
            .await;
        }
        let password_owned = password.clone();
        let hashed = tokio::task::spawn_blocking(move || hash_password(&password_owned, minimum))
            .await
            .map_err(|_| AuthError::Unavailable);
        let password_hash = match hashed {
            Ok(Ok(hash)) => hash,
            Ok(Err(AuthError::Invalid(_))) => {
                return html(
                    &engine,
                    "Set a new password",
                    &reset_form(
                        token,
                        csrf,
                        minimum,
                        Some(&format!("Use at least {minimum} characters.")),
                    ),
                )
                .await;
            }
            Ok(Err(cause)) | Err(cause) => {
                return error(super::http::denied_or_failed(
                    "could not set the new password",
                    cause,
                ))
            }
        };
        return match complete_reset(
            storage,
            token,
            &cookie,
            csrf,
            &password_hash,
            crate::clock::unix_now(),
        )
        .await
        {
            Ok(()) => html(
                &engine,
                "Password changed",
                "<p class=\"muted\">Your new password is set and you were signed out everywhere \
                    else. You can close this window.</p>",
            )
            .await,
            Err(cause) => error(super::http::denied_or_failed(
                "could not set the new password",
                cause,
            )),
        };
    }
    if kind == "login" {
        let Some(username) = form.get("username") else {
            return error(ErrorCode::InvalidRequest);
        };
        let replacement = match self::token() {
            Ok(token) => token,
            Err(cause) => {
                return error(super::http::failed(
                    "could not make a Portal login cookie",
                    cause,
                ))
            }
        };
        let destination = format!("/account/link?token={token}");
        let now = crate::clock::unix_now();
        let action = {
            let mut conn = match authority.pool().acquire().await {
                Ok(conn) => conn,
                Err(cause) => {
                    return error(super::http::denied_or_failed(
                        "could not sign in to link the account",
                        AuthError::from(cause),
                    ))
                }
            };
            match action(&mut conn, token, "identity_link", now).await {
                Ok(a) => a,
                Err(cause) => {
                    return error(super::http::denied_or_failed(
                        "could not sign in to link the account",
                        cause,
                    ))
                }
            }
        };
        let login = match authority
            .portal_local_login(
                &cookie,
                csrf,
                &replacement,
                (username, password),
                &trellis_protocol::model::IdKind::Request.generate(),
                now,
            )
            .await
        {
            Ok(l) => l,
            Err(cause) => {
                return error(super::http::denied_or_failed(
                    "could not sign in to link the account",
                    cause,
                ))
            }
        };
        if login.principal_id != action.target {
            return error(super::http::denied_or_failed(
                "could not sign in to link the account",
                AuthError::Denied,
            ));
        }
        return cookie_response(
            &replacement,
            Some(csrf),
            300,
            Redirect::to(&destination).into_response(),
        );
    }
    error(ErrorCode::InvalidRequest)
}

/// The password reset form, with `problem` shown when the last password didn't
/// fit. `password-length.js` checks characters (Unicode code points) and bytes
/// as Auth does; HTML `minlength` and `maxlength` count UTF-16 code units.
fn reset_form(token: &str, csrf: &str, minimum: u32, problem: Option<&str>) -> String {
    let (invalid, described, error) = if let Some(problem) = problem {
        (
            r#" aria-invalid="true""#,
            "password-error",
            format!(r#"<p class="alert error" id="password-error" role="alert">{problem}</p>"#),
        )
    } else {
        ("", "password-hint", String::new())
    };
    format!(
        r#"<p class="muted">Choose a new password. You'll be signed out everywhere else.</p><form method="post" action="/portal/account/reset" data-password-minimum="{minimum}"><input type="hidden" name="token" value="{token}"><input type="hidden" name="csrf" value="{csrf}"><label class="field" for="password">New password</label><input id="password" name="password" type="password" autocomplete="new-password" maxlength="4096" required aria-describedby="{described}"{invalid}>{error}<p class="hint" id="password-hint">At least {minimum} characters.</p><button class="primary block">Set password</button></form><script src="/portal-assets/password-length.js"></script>"#
    )
}

/// The leaf mark from art/trellis-mark.svg, inlined because Portal pages load no images.
const MARK: &str = "<svg width=\"22\" height=\"28\" viewBox=\"0 0 330 420\" aria-hidden=\"true\">\
<path fill=\"#6b6540\" d=\"M3 145h54c13 0 25 5 35 15l63 66c11 12 17 24 17 40v149h-32V290c0-25-18-41-42-41H70c-37 0-67-27-67-64z\"/>\
<path fill=\"#8e7f47\" d=\"M233 2v83c0 45-38 80-75 115-33-35-58-60-54-95 4-45 56-80 129-103z\"/>\
<path fill=\"#c2a86e\" d=\"M325 142v28c0 55-40 97-93 97h-50v-35c0-52 38-90 93-90z\"/>\
<path fill=\"#ccc7b0\" d=\"M3 268h72c30 0 53 24 53 54v48H78c-42 0-75-33-75-70z\"/></svg>";

pub(super) async fn html(engine: &OAuthEngine, title: &str, body: &str) -> Response {
    let theme = super::theme::portal_theme(engine, None).await;
    let brand_name = super::http::escape(
        theme
            .as_ref()
            .and_then(|theme| theme.name.as_deref())
            .unwrap_or("Trellis"),
    );
    let brand_logo = theme
        .as_ref()
        .and_then(|theme| theme.logo.as_deref())
        .map(|src| {
            format!(
                r#"<img class="brand-logo" src="{}" alt="">"#,
                super::http::escape(src)
            )
        })
        .unwrap_or_else(|| MARK.to_owned());
    let footer = theme
        .as_ref()
        .and_then(|theme| theme.copy.get("footer"))
        .filter(|footer| !footer.is_empty())
        .map(|footer| {
            format!(
                r#"<footer class="portal-footer">{}</footer>"#,
                super::http::escape(footer)
            )
        })
        .unwrap_or_default();
    let notice = if engine.generated_tls() {
        "<p class=\"tls-notice\" role=\"status\">This Trellis is using \
self-generated certificates and may not be suitable for production.</p>"
    } else {
        ""
    };
    let stylesheet = super::assets::stylesheet()
        .map(|href| format!("<link rel=\"stylesheet\" href=\"{href}\">"))
        .unwrap_or_default();
    let mut response = Html(format!(
        "<!doctype html><html lang=\"en\"><head><meta charset=\"utf-8\"><meta \
name=\"viewport\" content=\"width=device-width,initial-scale=1\"><title>{title} · \
{brand_name}</title><script src=\"/portal-assets/theme-mode.js\"></script>{stylesheet}<link \
rel=\"stylesheet\" href=\"/portal-theme/palette.css\"><link rel=\"stylesheet\" \
href=\"/portal-theme/stylesheet.css\"></head><body>{notice}<header class=\"brand\">{brand_logo}\
<span>{brand_name}</span></header><main class=\"card narrow\"><h1>{title}</h1>{body}</main>\
{footer}</body></html>"
    ))
    .into_response();
    use axum::http::{header, HeaderValue};
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response.headers_mut().insert(
        header::REFERRER_POLICY,
        HeaderValue::from_static("same-origin"),
    );
    response.headers_mut().insert(
        header::CONTENT_SECURITY_POLICY,
        HeaderValue::from_static(
            "default-src 'none'; script-src 'self'; style-src 'self'; img-src 'self'; \
            base-uri 'none'; form-action 'self'; frame-ancestors 'none'",
        ),
    );
    response.headers_mut().insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    response
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::platform::auth::{
        lifecycle::OidcProviderRegistration,
        tests::{fixture, mutation},
    };

    #[tokio::test]
    async fn initial_administrator_setup_link_lasts_until_used_once_but_recovery_links_expire() {
        use crate::platform::auth::tests::{open, NOW};
        use ed25519_dalek::SigningKey;
        let directory = tempfile::tempdir().unwrap();
        let authority = Arc::new(open(&directory, SigningKey::from_bytes(&[42; 32])).await);
        authority.initialize_issuer(NOW).await.unwrap();
        let storage = OAuthStorage::new(authority.clone(), &[19; 32]).unwrap();
        let token_of = |url: &str| {
            url::Url::parse(url)
                .unwrap()
                .query_pairs()
                .find(|(name, _)| name == "token")
                .unwrap()
                .1
                .into_owned()
        };
        let (_, url) = storage
            .initialize_local_administrator("https://console.example", "operator", None, NOW)
            .await
            .unwrap();
        let setup = token_of(&url.unwrap());

        let later = NOW + 24 * 60 * 60;
        let guest = authority.create_portal_session(later).await.unwrap();
        let password = hash_password("administrator setup password", 12).unwrap();
        complete_reset(
            &storage,
            &setup,
            &guest.cookie,
            &guest.csrf,
            &password,
            later,
        )
        .await
        .unwrap();
        assert!(matches!(
            complete_reset(
                &storage,
                &setup,
                &guest.cookie,
                &guest.csrf,
                &password,
                later
            )
            .await,
            Err(AuthError::Denied)
        ));

        let recovery = token_of(
            &storage
                .reset_local_administrator(later, false)
                .await
                .unwrap()
                .unwrap(),
        );
        let expired = later + 301;
        let guest = authority.create_portal_session(expired).await.unwrap();
        assert!(matches!(
            complete_reset(
                &storage,
                &recovery,
                &guest.cookie,
                &guest.csrf,
                &password,
                expired
            )
            .await,
            Err(AuthError::Denied)
        ));
    }

    #[tokio::test]
    async fn local_operator_admin_reset_replaces_the_password_and_rejects_old_links_and_replay() {
        let f = fixture().await;
        let authority = f.store;
        let storage = OAuthStorage::new(authority.clone(), &[19; 32]).unwrap();
        let now = crate::clock::unix_now();
        let first = authority
            .transaction("test_local_reset", |tx| {
                let admin = f.admin.clone();
                Box::pin(async move {
                    create_local_reset_in_transaction(tx.conn(), &admin, now, true).await
                })
            })
            .await
            .unwrap();
        assert!(storage
            .reset_local_administrator(now, true)
            .await
            .unwrap()
            .is_none());
        let current = storage
            .reset_local_administrator(now, false)
            .await
            .unwrap()
            .unwrap();
        let current_token = url::Url::parse(&current)
            .unwrap()
            .query_pairs()
            .find(|(name, _)| name == "token")
            .unwrap()
            .1
            .into_owned();
        let guest = authority.create_portal_session(now).await.unwrap();
        let replacement = hash_password("replacement administrator password", 12).unwrap();
        assert!(matches!(
            complete_reset(
                &storage,
                &first,
                &guest.cookie,
                &guest.csrf,
                &replacement,
                now
            )
            .await,
            Err(AuthError::Denied)
        ));
        complete_reset(
            &storage,
            &current_token,
            &guest.cookie,
            &guest.csrf,
            &replacement,
            now,
        )
        .await
        .unwrap();
        assert!(matches!(
            complete_reset(
                &storage,
                &current_token,
                &guest.cookie,
                &guest.csrf,
                &replacement,
                now
            )
            .await,
            Err(AuthError::Denied)
        ));
        assert!(matches!(
            authority
                .portal_local_login(
                    &guest.cookie,
                    &guest.csrf,
                    &token().unwrap(),
                    ("admin", "a strong bootstrap password"),
                    &trellis_protocol::model::IdKind::Request.generate(),
                    now
                )
                .await,
            Err(AuthError::Denied)
        ));
        authority
            .portal_local_login(
                &guest.cookie,
                &guest.csrf,
                &token().unwrap(),
                ("admin", "replacement administrator password"),
                &trellis_protocol::model::IdKind::Request.generate(),
                now,
            )
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn reviewed_link_handoff_rejects_other_sessions_stale_csrf_expiry_and_replay() {
        let f = fixture().await;
        let authority = f.store;
        let storage = OAuthStorage::new(authority.clone(), &[19; 32]).unwrap();
        let provider = trellis_protocol::model::IdKind::OidcProvider.generate();
        let registration = OidcProviderRegistration {
            provider_id: provider.clone(),
            issuer: "https://identity.example".into(),
            display_name: "Identity".into(),
            client_id: "account".into(),
            sealed_client_secret: None,
            issuer_certificate: None,
            config: serde_json::json!({}),
            claim_freshness_seconds: 300,
            expected_revision: 0,
        };
        let now = crate::clock::unix_now();
        let reg_mutation = mutation(&f.admin, &registration);
        authority
            .transaction("test_register_oidc", |tx| {
                let authority = authority.clone();
                let reg_mutation = reg_mutation.clone();
                let registration = registration.clone();
                Box::pin(async move {
                    authority
                        .register_oidc_provider_in_transaction(
                            tx,
                            &reg_mutation,
                            &registration,
                            now,
                        )
                        .await
                })
            })
            .await
            .unwrap();
        let guest = authority.create_portal_session(now).await.unwrap();
        let cookie = token().unwrap();
        authority
            .portal_local_login(
                &guest.cookie,
                &guest.csrf,
                &cookie,
                ("admin", "a strong bootstrap password"),
                &trellis_protocol::model::IdKind::Request.generate(),
                now,
            )
            .await
            .unwrap();
        let other_guest = authority.create_portal_session(now).await.unwrap();
        let other_cookie = token().unwrap();
        authority
            .portal_local_login(
                &other_guest.cookie,
                &other_guest.csrf,
                &other_cookie,
                ("admin", "a strong bootstrap password"),
                &trellis_protocol::model::IdKind::Request.generate(),
                now,
            )
            .await
            .unwrap();
        let engine = Arc::new(OAuthEngine::new(storage).await.unwrap());
        for expires in [true, false] {
            let request = AuthIdentityLinkCreateRequest {
                provider_id: provider.parse().unwrap(),
                idempotency_key: trellis_protocol::model::Ulid::generate_for(
                    trellis_protocol::model::IdKind::IdempotencyKey,
                )
                .into(),
                extra: Default::default(),
            };
            let created = create_link(
                engine.server.store(),
                &mutation(&f.admin, &request),
                &request,
                now,
            )
            .await
            .unwrap();
            let original = url::Url::parse(&created.authorization_url)
                .unwrap()
                .query_pairs()
                .find(|(name, _)| name == "token")
                .unwrap()
                .1
                .into_owned();
            assert!(link_session(
                engine.server.store(),
                &original,
                &cookie,
                &guest.csrf,
                &provider,
                now
            )
            .await
            .is_err());
            let mut headers = HeaderMap::new();
            headers.insert(
                axum::http::header::ORIGIN,
                authority.settings.oauth_issuer.parse().unwrap(),
            );
            headers.insert(
                axum::http::header::COOKIE,
                format!(
                    "__Host-trellis-portal={cookie}; __Host-trellis-portal-csrf={}",
                    guest.csrf
                )
                .parse()
                .unwrap(),
            );
            let response = submit(
                State(engine.clone()),
                Path("link".into()),
                headers,
                Form(vec![
                    ("token".into(), original.clone()),
                    ("csrf".into(), guest.csrf.clone()),
                ]),
            )
            .await;
            assert_eq!(response.status(), axum::http::StatusCode::OK);
            let bytes = axum::body::to_bytes(response.into_body(), 16384)
                .await
                .unwrap();
            let body = std::str::from_utf8(&bytes).unwrap();
            let document = scraper::Html::parse_document(body);
            let selector = scraper::Selector::parse("a[href]").unwrap();
            let destination = document
                .select(&selector)
                .next()
                .unwrap()
                .value()
                .attr("href")
                .unwrap();
            let handoff = url::Url::parse(&created.authorization_url)
                .unwrap()
                .join(destination)
                .unwrap()
                .query_pairs()
                .find(|(name, _)| name == "token")
                .unwrap()
                .1
                .into_owned();
            assert!(link_session(
                engine.server.store(),
                &original,
                &cookie,
                &guest.csrf,
                &provider,
                now
            )
            .await
            .is_err());
            assert!(link_session(
                engine.server.store(),
                &handoff,
                &other_cookie,
                &other_guest.csrf,
                &provider,
                now
            )
            .await
            .is_err());
            assert!(link_session(
                engine.server.store(),
                &handoff,
                &cookie,
                &other_guest.csrf,
                &provider,
                now
            )
            .await
            .is_err());
            assert!(link_session(
                engine.server.store(),
                &handoff,
                &cookie,
                &guest.csrf,
                &trellis_protocol::model::IdKind::OidcProvider.generate(),
                now
            )
            .await
            .is_err());
            if expires {
                let after_handoff_deadline = crate::clock::unix_now().saturating_add(61);
                assert!(link_session(
                    engine.server.store(),
                    &handoff,
                    &cookie,
                    &guest.csrf,
                    &provider,
                    after_handoff_deadline
                )
                .await
                .is_err());
            } else {
                let action = link_session(
                    engine.server.store(),
                    &handoff,
                    &cookie,
                    &guest.csrf,
                    &provider,
                    now,
                )
                .await
                .unwrap();
                assert_eq!(action.target, f.admin);
                assert!(link_session(
                    engine.server.store(),
                    &handoff,
                    &cookie,
                    &guest.csrf,
                    &provider,
                    now
                )
                .await
                .is_err());
            }
        }
    }
}
