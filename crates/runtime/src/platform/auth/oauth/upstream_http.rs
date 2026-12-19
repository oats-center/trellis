//! Browser-only upstream redirects, bound to the isolated portal's guest cookie.

use super::super::audit::record_sign_in_failure;
use super::super::postgres::AuthError;
use super::{
    http::{cookie_response, error, fields, portal_cookie},
    oidc::{ProviderSnapshot, UpstreamFlow},
    OAuthEngine,
};
use axum::{
    extract::{Path, Query, State},
    http::HeaderMap,
    response::{IntoResponse, Redirect, Response},
    Json,
};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use oauth_as::error::ErrorCode;
use openidconnect::{
    core::CoreAuthenticationFlow, AuthorizationCode, CsrfToken, Nonce, PkceCodeChallenge,
    PkceCodeVerifier, Scope,
};
use serde_json::json;
use std::collections::HashMap;
use std::sync::Arc;
use trellis_protocol::model::IdKind;

/// What an OIDC provider said when it refused a sign-in.
pub(super) struct Refusal {
    provider_id: String,
    error: String,
    description: String,
    /// The provider's own words, rather than Trellis's account of a step that failed.
    from_provider: bool,
    /// The request's reference when Trellis itself failed the sign-in.
    reference: Option<String>,
    expires_at: i64,
}

impl Refusal {
    /// A refusal to show for ten minutes. A `server_error` names the current
    /// request's reference, which finds its log line.
    fn new(
        provider_id: String,
        code: &ErrorCode,
        reason: &str,
        description: &str,
        from_provider: bool,
    ) -> Self {
        let clean = |text: &str, limit: usize| -> String {
            text.chars()
                .filter(|character| !character.is_control())
                .take(limit)
                .collect()
        };
        Self {
            provider_id,
            error: clean(reason, 64),
            description: clean(description, 300),
            from_provider,
            reference: matches!(code, ErrorCode::ServerError)
                .then(|| crate::http_failure::reference("server_error"))
                .flatten(),
            expires_at: crate::clock::unix_now() + 600,
        }
    }
}

/// Keeps `refusal` for the sign-in page of `key` (the browser's Portal session
/// and its transaction or device review), and sends the browser back there.
async fn refuse(
    engine: &OAuthEngine,
    key: (String, String),
    refusal: Refusal,
    page: &str,
) -> Response {
    // Provider-supplied errors and descriptions can contain arbitrary content.
    let reason = match refusal.error.as_str() {
        internal if !refusal.from_provider => internal,
        "access_denied" => "access_denied",
        "interaction_required" => "interaction_required",
        "login_required" => "login_required",
        "consent_required" => "consent_required",
        "account_selection_required" => "account_selection_required",
        "invalid_request" => "invalid_request",
        "invalid_client" => "invalid_client",
        "invalid_grant" => "invalid_grant",
        _ => "provider_refused",
    };
    record_sign_in_failure(
        &engine.server.store().authority,
        &key.1,
        "oidc",
        reason,
        Some(&key.0),
        None,
        Some(&refusal.provider_id),
    )
    .await;
    if let Ok(mut refusals) = engine.upstream_refusals.lock() {
        let now = crate::clock::unix_now();
        refusals.retain(|_, refusal| refusal.expires_at > now);
        if refusals.len() < 1024 || refusals.contains_key(&key) {
            refusals.insert(key, refusal);
        }
    }
    Redirect::to(page).into_response()
}

/// The sign-in methods for a `transaction` or device-approval `review` (see
/// [`sign_in`]). The sign-in page carries them in the page itself.
pub(super) async fn providers(
    State(engine): State<Arc<OAuthEngine>>,
    headers: HeaderMap,
    Query(pairs): Query<Vec<(String, String)>>,
) -> Response {
    let find = |name: &str| {
        pairs
            .iter()
            .find_map(|(key, value)| (key == name).then(|| value.clone()))
    };
    match sign_in(&engine, &headers, find("transaction"), find("review")).await {
        Some(sign_in) => Json(sign_in).into_response(),
        None => error(super::http::failed(
            "could not read the sign-in methods",
            "they could not be read",
        )),
    }
}

/// Ways to sign in, and to create an account for the pending authorization's
/// app when `transaction` names one. For this browser's sign-in on that
/// `transaction` or device `review`, it also returns what an OIDC provider
/// reported when it last refused the sign-in.
pub(super) async fn sign_in(
    engine: &OAuthEngine,
    headers: &HeaderMap,
    transaction: Option<String>,
    review: Option<String>,
) -> Option<serde_json::Value> {
    let page = transaction.clone().or(review);
    let cookies = portal_cookie(headers, "__Host-trellis-portal")
        .zip(portal_cookie(headers, "__Host-trellis-portal-csrf"));
    let store = engine.server.store();
    let now = crate::clock::unix_now();
    let session = match cookies {
        Some((cookie, csrf)) => store
            .authority
            .portal_session_identity(&cookie, &csrf, now)
            .await
            .ok(),
        None => None,
    };
    let sign_up = match &transaction {
        Some(transaction) => match store.authorization_sign_up(transaction, now).await {
            Ok(su) => Some(su),
            Err(cause) => {
                crate::http_failure::record("could not read the sign-in methods", cause);
                return None;
            }
        },
        None => None,
    };
    let mut conn = store
        .authority
        .pool()
        .acquire()
        .await
        .map_err(|cause| crate::http_failure::record("could not read the sign-in methods", cause))
        .ok()?;
    let settings = super::super::sign_in::read(&mut conn)
        .await
        .map_err(|cause| crate::http_failure::record("could not read the sign-in methods", cause))
        .ok()?;
    let active_rows: Vec<(String, String)> = sqlx::query_as(
        "SELECT provider_id, display_name \
         FROM trellis_platform.oidc_providers \
         WHERE state = 'active' \
         ORDER BY display_name, provider_id",
    )
    .fetch_all(&mut *conn)
    .await
    .map_err(|cause| crate::http_failure::record("could not read the sign-in methods", cause))
    .ok()?;
    let providers: Vec<_> = active_rows
        .into_iter()
        .map(|(provider_id, display_name)| {
            json!({
                "providerId": provider_id,
                "displayName": display_name,
            })
        })
        .collect();
    let all_rows: Vec<(String, String)> =
        sqlx::query_as("SELECT provider_id, display_name FROM trellis_platform.oidc_providers")
            .fetch_all(&mut *conn)
            .await
            .map_err(|cause| {
                crate::http_failure::record("could not read the sign-in methods", cause)
            })
            .ok()?;
    let names: HashMap<String, String> = all_rows.into_iter().collect();

    let mut sign_in = json!({
        "localIdentity": settings.local_users,
        "passwordMinLength": settings.password_min_length.0,
        "providers": providers,
        "signUp": {
            "password": sign_up.as_ref().is_some_and(|sign_up| sign_up.password),
            "providers": sign_up.as_ref().is_some_and(|sign_up| sign_up.providers)
                && !providers.is_empty(),
        },
    });
    let refusal = session.zip(page).and_then(|key| {
        let refusals = engine.upstream_refusals.lock().ok()?;
        let refusal = refusals
            .get(&key)
            .filter(|refusal| refusal.expires_at > now)?;
        Some(json!({
            "provider": names.get(&refusal.provider_id),
            "error": refusal.error,
            "description": refusal.description,
            "fromProvider": refusal.from_provider,
            "reference": refusal.reference,
        }))
    });
    if let Some(refusal) = refusal {
        sign_in["refusal"] = refusal;
    }
    Some(sign_in)
}

// Both the initial redirect and callback require the same browser-bound
// authorization. Only a successful lookup can establish that it has lapsed.
async fn sign_in_authorization(
    engine: &OAuthEngine,
    transaction: &str,
    session: &str,
    provider: &str,
    now: i64,
) -> Result<super::portal::PortalAuthorization, ErrorCode> {
    let store = engine.server.store();
    let (reason, code) = match store.authorization(transaction, session, now).await {
        Ok(Some(flow)) => return Ok(flow),
        Ok(None) => ("sign_in_expired", ErrorCode::InvalidRequest),
        Err(cause) => (
            "sign_in_unavailable",
            super::http::failed("could not read the sign-in authorization", cause),
        ),
    };
    record_sign_in_failure(
        &store.authority,
        transaction,
        "oidc",
        reason,
        Some(session),
        None,
        Some(provider),
    )
    .await;
    Err(code)
}

pub(super) async fn start(
    State(engine): State<Arc<OAuthEngine>>,
    Path(provider): Path<String>,
    headers: HeaderMap,
    Query(pairs): Query<Vec<(String, String)>>,
) -> Response {
    if trellis_protocol::model::parse_id(
        &provider,
        &[trellis_protocol::model::IdKind::OidcProvider],
    )
    .is_err()
    {
        return error(ErrorCode::InvalidRequest);
    }
    let form = match fields(pairs) {
        Ok(form) => form,
        Err(response) => return error(response.error),
    };
    let (Some(cookie), Some(csrf)) = (
        portal_cookie(&headers, "__Host-trellis-portal"),
        portal_cookie(&headers, "__Host-trellis-portal-csrf"),
    ) else {
        return error(ErrorCode::AccessDenied);
    };
    let now = crate::clock::unix_now();
    let store = engine.server.store();
    let authority = &store.authority;
    let session = match authority.portal_session_identity(&cookie, &csrf, now).await {
        Ok(session) => session,
        Err(cause) => {
            return error(super::http::denied_or_failed(
                "could not read the Portal session",
                cause,
            ))
        }
    };
    let review = form.get("review").cloned();
    let (transaction, deadline, client_id, account_token) = if let Some(review) = &review {
        if trellis_protocol::model::parse_id(review, &[trellis_protocol::model::IdKind::Review])
            .is_err()
        {
            return error(ErrorCode::InvalidRequest);
        }
        if authority.portal_login(&cookie, &csrf, now).await.is_ok() {
            return Redirect::to(&format!("/device-enrollment?reviewId={review}")).into_response();
        }
        (review.clone(), now + 300, "device-review".to_owned(), None)
    } else if let Some(token) = form.get("link") {
        if headers.contains_key(axum::http::header::ORIGIN)
            && !super::http::portal_origin(&engine, &headers)
        {
            return error(ErrorCode::InvalidRequest);
        }
        let action = match super::account::link_session(
            store, token, &cookie, &csrf, &provider, now,
        )
        .await
        {
            Ok(action) => action,
            Err(cause) => {
                return error(super::http::denied_or_failed(
                    "could not read the account link",
                    cause,
                ))
            }
        };
        // Identity links always expire; only the setup reset may not.
        let Some(expires) = action.expires else {
            return error(ErrorCode::AccessDenied);
        };
        (
            action.id,
            expires,
            "account-link".to_owned(),
            Some(token.clone()),
        )
    } else {
        let Some(transaction) = form.get("transaction").filter(|transaction| {
            trellis_protocol::model::parse_id(
                transaction,
                &[trellis_protocol::model::IdKind::OauthTransaction],
            )
            .is_ok()
        }) else {
            return error(ErrorCode::InvalidRequest);
        };
        let authorization =
            match sign_in_authorization(&engine, transaction, &session, &provider, now).await {
                Ok(flow) => flow,
                Err(code) => return error(code),
            };
        if authority.portal_login(&cookie, &csrf, now).await.is_ok() {
            return Redirect::to(&format!("/consent?transaction={transaction}")).into_response();
        }
        // A device sign-in has no app yet: its code comes after the sign-in.
        let client_id = match &authorization.request {
            super::portal::ConsentRequest::Device {
                device_code: None, ..
            } => "device-sign-in".to_owned(),
            request => match engine.consent_intent(request).await {
                Ok(intent) => intent.client_id.as_str().to_owned(),
                Err(response) => return error(response.error),
            },
        };
        (
            transaction.clone(),
            authorization.expires_at,
            client_id,
            None,
        )
    };
    let page = match &review {
        Some(review) => format!("/device-enrollment?reviewId={review}&error=upstream_login_failed"),
        None => format!("/login?transaction={transaction}&error=upstream_login_failed"),
    };
    let (refusal_key, refusal_provider) =
        ((session.clone(), transaction.clone()), provider.clone());
    let linking = account_token.is_some();
    let failed = async |reason: &str, error: String, cause: String| {
        crate::http_failure::record(error, cause);
        if linking {
            return super::http::error(ErrorCode::ServerError);
        }
        let refusal = Refusal::new(
            refusal_provider.clone(),
            &ErrorCode::ServerError,
            reason,
            "Trellis could not start the sign-in with this provider.",
            false,
        );
        refuse(&engine, refusal_key.clone(), refusal, &page).await
    };
    let configured = match authority.upstream_provider(&provider).await {
        Ok(provider) => provider,
        Err(cause) if !matches!(cause, AuthError::Denied) => {
            return failed(
                "provider_unreadable",
                format!("could not read OIDC provider {provider}"),
                cause.to_string(),
            )
            .await
        }
        Err(cause) => {
            tracing::warn!(
                provider_id = %provider,
                error = %cause,
                "OIDC sign-in started with a provider that is not active",
            );
            if !linking {
                record_sign_in_failure(
                    authority,
                    &transaction,
                    "oidc",
                    "provider_unavailable",
                    Some(&session),
                    None,
                    Some(&provider),
                )
                .await;
            }
            return error(ErrorCode::AccessDenied);
        }
    };
    let http = match engine.upstream_http.for_provider(&provider, &configured) {
        Ok(http) => http,
        Err(cause) => {
            return failed(
                "discovery_failed",
                format!("could not trust OIDC provider {provider}'s pinned certificate"),
                cause.to_string(),
            )
            .await
        }
    };
    let snapshot = match ProviderSnapshot::discover(
        provider.clone(),
        configured.revision,
        configured.issuer.clone(),
        configured.client_id.clone(),
        &http,
    )
    .await
    {
        Ok(snapshot) => snapshot,
        Err(cause) => {
            return failed(
                "discovery_failed",
                format!(
                    "could not read OIDC provider {provider}'s OpenID configuration from {}",
                    configured.issuer
                ),
                cause.to_string(),
            )
            .await
        }
    };
    let secret = match store
        .upstream_client_secret(&snapshot.identity.provider_id, configured.secret.as_deref())
    {
        Ok(secret) => secret,
        Err(cause) => {
            return failed(
                "client_secret_unreadable",
                format!("could not read OIDC provider {provider}'s client secret"),
                cause.to_string(),
            )
            .await
        }
    };
    let client = match snapshot.client(
        secret,
        format!("{}/portal/oidc/callback", authority.settings.oauth_issuer),
    ) {
        Ok(client) => client,
        Err(cause) => {
            return failed(
                "callback_invalid",
                format!(
                    "the OIDC sign-in callback URL {}/portal/oidc/callback is not valid",
                    authority.settings.oauth_issuer
                ),
                cause.to_string(),
            )
            .await
        }
    };
    let (challenge, verifier) = PkceCodeChallenge::new_random_sha256();
    let mut request = client
        .authorize_url(
            CoreAuthenticationFlow::AuthorizationCode,
            CsrfToken::new_random,
            Nonce::new_random,
        )
        .set_pkce_challenge(challenge);
    let cookies = || {
        headers
            .get_all(axum::http::header::COOKIE)
            .iter()
            .filter_map(|line| line.to_str().ok())
            .flat_map(|line| line.split(';'))
            .map(str::trim)
    };
    let signed_out = cookies().any(|part| part == "__Host-trellis-portal-reauth=1");
    let refused_here = cookies()
        .filter_map(|part| part.strip_prefix("__Host-trellis-portal-reauth-refused="))
        .flat_map(|value| value.split('.'))
        .any(|refused| refused == snapshot.identity.provider_id);
    let sign_out_prompt = configured
        .sign_out_prompt
        .filter(|_| signed_out && !refused_here && account_token.is_none());
    if account_token.is_some() {
        request = request.add_extra_param("prompt", "login");
    } else if let Some(prompt) = sign_out_prompt {
        request = request.add_extra_param("prompt", prompt);
    }
    for parameter in configured.authorization_parameters {
        request = request.add_extra_param(parameter.name, parameter.value);
    }
    for scope in configured
        .scopes
        .into_iter()
        .collect::<std::collections::BTreeSet<_>>()
    {
        if scope != "openid" {
            request = request.add_scope(Scope::new(scope));
        }
    }
    let (url, state, nonce) = request.url();
    let flow = UpstreamFlow {
        account_token,
        device_review: review,
        session_id: session,
        authorization_transaction: transaction.clone(),
        provider: snapshot.identity,
        nonce: nonce.secret().clone(),
        pkce_verifier: verifier.secret().clone(),
        expires_at: deadline.min(now + 300),
        request_id: trellis_protocol::model::IdKind::Request.generate(),
        sign_out_prompt: sign_out_prompt.map(str::to_owned),
    };
    if let Err(cause) = store
        .store_upstream(state.secret(), &flow, &client_id)
        .await
    {
        return failed(
            "sign_in_unsaved",
            "could not save an OIDC sign-in before sending the user to the provider".into(),
            cause.to_string(),
        )
        .await;
    }
    Redirect::to(url.as_str()).into_response()
}

pub(super) async fn callback(
    State(engine): State<Arc<OAuthEngine>>,
    headers: HeaderMap,
    Query(pairs): Query<Vec<(String, String)>>,
) -> Response {
    let form = match fields(pairs) {
        Ok(form) => form,
        Err(response) => return error(response.error),
    };
    let Some(state) = form
        .get("state")
        .filter(|state| !state.is_empty() && state.len() <= 128)
    else {
        return error(ErrorCode::InvalidRequest);
    };
    let (Some(cookie), Some(csrf)) = (
        portal_cookie(&headers, "__Host-trellis-portal"),
        portal_cookie(&headers, "__Host-trellis-portal-csrf"),
    ) else {
        return error(ErrorCode::AccessDenied);
    };
    let now = crate::clock::unix_now();
    let store = engine.server.store();
    let authority = &store.authority;
    let session = match authority.portal_session_identity(&cookie, &csrf, now).await {
        Ok(session) => session,
        Err(cause) => {
            return error(super::http::denied_or_failed(
                "could not read the Portal session",
                cause,
            ))
        }
    };
    let flow = match store.take_upstream(state, &session, now).await {
        Ok(flow) => flow,
        Err(cause) => {
            // The browser is known, but the callback could not be bound to a
            // live flow. Never use the state parameter as an audit target.
            let reason = if matches!(cause, AuthError::Denied) {
                "callback_expired"
            } else {
                "sign_in_unavailable"
            };
            record_sign_in_failure(
                authority,
                &session,
                "oidc",
                reason,
                Some(&session),
                None,
                None,
            )
            .await;
            return error(ErrorCode::InvalidRequest);
        }
    };
    let refusal_key = (
        flow.session_id.clone(),
        flow.device_review
            .clone()
            .unwrap_or_else(|| flow.authorization_transaction.clone()),
    );
    let return_to = match &flow.device_review {
        Some(review) => format!("/device-enrollment?reviewId={review}&error=upstream_login_failed"),
        None => format!(
            "/login?transaction={}&error=upstream_login_failed",
            flow.authorization_transaction
        ),
    };
    let (refusal_provider, linking) = (
        flow.provider.provider_id.clone(),
        flow.account_token.is_some(),
    );
    let refused = async |code: ErrorCode, reason: &str, description: &str, from_provider: bool| {
        if linking {
            return error(code);
        }
        let refusal = Refusal::new(
            refusal_provider.clone(),
            &code,
            reason,
            description,
            from_provider,
        );
        refuse(&engine, refusal_key.clone(), refusal, &return_to).await
    };
    let invalid = async |reason: &str| {
        if !linking {
            record_sign_in_failure(
                authority,
                &refusal_key.1,
                "oidc",
                reason,
                Some(&session),
                None,
                Some(&refusal_provider),
            )
            .await;
        }
        error(ErrorCode::InvalidRequest)
    };
    // Account links and device approvals have no authorization to resume.
    if flow.account_token.is_none() && flow.device_review.is_none() {
        if let Err(code) = sign_in_authorization(
            &engine,
            &flow.authorization_transaction,
            &session,
            &refusal_provider,
            now,
        )
        .await
        {
            return error(code);
        }
    }
    if let Some(issuer) = form
        .get("iss")
        .filter(|issuer| *issuer != &flow.provider.issuer)
    {
        tracing::warn!(
            provider_id = %flow.provider.provider_id,
            expected = %flow.provider.issuer,
            returned = %issuer,
            "OIDC provider returned a different issuer",
        );
        return invalid("issuer_mismatch").await;
    }
    if let Some(reason) = form.get("error") {
        let description = form.get("error_description").map_or("", String::as_str);
        tracing::warn!(
            provider_id = %flow.provider.provider_id,
            error = %reason,
            description,
            "OIDC provider refused the sign-in"
        );
        let rejected_prompt = flow.sign_out_prompt.as_deref().filter(|_| {
            matches!(
                reason.as_str(),
                "login_required"
                    | "interaction_required"
                    | "consent_required"
                    | "account_selection_required"
            ) || (reason == "invalid_request" && description.to_lowercase().contains("prompt"))
        });
        let Some(prompt) = rejected_prompt else {
            return refused(ErrorCode::AccessDenied, reason, description, true).await;
        };
        let explained = format!(
            "it would not accept prompt={prompt}, sent on the first sign-in after a sign-out. \
            An administrator can change the provider's \"Prompt after sign-out\" setting; \
            this browser won't send it again. {}",
            description.chars().take(90).collect::<String>()
        );
        let mut response =
            refused(ErrorCode::AccessDenied, reason, explained.trim_end(), true).await;
        let mut providers = headers
            .get_all(axum::http::header::COOKIE)
            .iter()
            .filter_map(|line| line.to_str().ok())
            .flat_map(|line| line.split(';'))
            .filter_map(|part| {
                part.trim()
                    .strip_prefix("__Host-trellis-portal-reauth-refused=")
            })
            .flat_map(|value| value.split('.'))
            .filter(|refused| {
                trellis_protocol::model::parse_id(
                    refused,
                    &[trellis_protocol::model::IdKind::OidcProvider],
                )
                .is_ok()
            })
            .map(str::to_owned)
            .collect::<Vec<_>>();
        if !providers.contains(&flow.provider.provider_id) {
            providers.push(flow.provider.provider_id.clone());
        }
        let keep = providers.len().saturating_sub(32);
        if let Ok(cookie) = axum::http::HeaderValue::from_str(&format!(
            "__Host-trellis-portal-reauth-refused={}; Path=/; Secure; HttpOnly; \
            SameSite=Lax; Max-Age=2592000",
            providers[keep..].join(".")
        )) {
            response
                .headers_mut()
                .append(axum::http::header::SET_COOKIE, cookie);
        }
        return response;
    }
    let Some(code) = form
        .get("code")
        .filter(|code| !code.is_empty() && code.len() <= 8192)
    else {
        return invalid("callback_invalid").await;
    };
    let configured = match authority
        .upstream_provider(&flow.provider.provider_id)
        .await
    {
        Ok(configured) => configured,
        Err(cause) => {
            tracing::warn!(
                provider_id = %flow.provider.provider_id,
                error = %cause,
                "OIDC provider stopped being active during the sign-in",
            );
            return refused(
                ErrorCode::AccessDenied,
                "provider_unavailable",
                "The provider was turned off during the sign-in.",
                false,
            )
            .await;
        }
    };
    if configured.revision != flow.provider.revision
        || configured.issuer != flow.provider.issuer
        || configured.client_id != flow.provider.client_id
    {
        tracing::warn!(
            provider_id = %flow.provider.provider_id,
            "OIDC provider was edited during the sign-in",
        );
        return refused(
            ErrorCode::AccessDenied,
            "provider_changed",
            "The provider's settings changed during the sign-in. Try again.",
            false,
        )
        .await;
    }
    let secret = match store
        .upstream_client_secret(&flow.provider.provider_id, configured.secret.as_deref())
    {
        Ok(secret) => secret,
        Err(cause) => {
            crate::http_failure::record(
                format!(
                    "could not read OIDC provider {}'s client secret",
                    flow.provider.provider_id
                ),
                cause,
            );
            return refused(
                ErrorCode::ServerError,
                "client_secret_unreadable",
                "Trellis could not read the provider's client secret.",
                false,
            )
            .await;
        }
    };
    let http = match engine
        .upstream_http
        .for_provider(&flow.provider.provider_id, &configured)
    {
        Ok(http) => http,
        Err(cause) => {
            crate::http_failure::record(
                format!(
                    "could not trust OIDC provider {}'s pinned certificate",
                    flow.provider.provider_id
                ),
                cause,
            );
            return refused(
                ErrorCode::ServerError,
                "discovery_failed",
                "Trellis could not trust the provider's pinned certificate.",
                false,
            )
            .await;
        }
    };
    let snapshot = match ProviderSnapshot::discover(
        flow.provider.provider_id.clone(),
        configured.revision,
        configured.issuer.clone(),
        configured.client_id,
        &http,
    )
    .await
    {
        Ok(snapshot) => snapshot,
        Err(cause) => {
            crate::http_failure::record(
                format!(
                    "could not read OIDC provider {}'s OpenID configuration from {}",
                    flow.provider.provider_id, configured.issuer
                ),
                cause.to_string(),
            );
            return refused(
                ErrorCode::ServerError,
                "discovery_failed",
                "Trellis could not read the provider's OpenID configuration. Check that its \
                issuer matches the provider's discovery document exactly.",
                false,
            )
            .await;
        }
    };
    let client = match snapshot.client(
        secret,
        format!("{}/portal/oidc/callback", authority.settings.oauth_issuer),
    ) {
        Ok(client) => client,
        Err(cause) => {
            crate::http_failure::record(
                format!(
                    "the OIDC sign-in callback URL {}/portal/oidc/callback is not valid",
                    authority.settings.oauth_issuer
                ),
                cause,
            );
            return refused(
                ErrorCode::ServerError,
                "callback_invalid",
                "This Trellis's sign-in callback URL is not valid.",
                false,
            )
            .await;
        }
    };
    let exchange = match client.exchange_code(AuthorizationCode::new(code.clone())) {
        Ok(exchange) => exchange,
        Err(cause) => {
            crate::http_failure::record(
                format!(
                    "OIDC provider {} has no usable token endpoint",
                    flow.provider.provider_id
                ),
                cause,
            );
            return refused(
                ErrorCode::ServerError,
                "token_endpoint_missing",
                "The provider's OpenID configuration has no usable token endpoint.",
                false,
            )
            .await;
        }
    };
    let tokens = match exchange
        .set_pkce_verifier(PkceCodeVerifier::new(flow.pkce_verifier.clone()))
        .request_async(&http)
        .await
    {
        Ok(tokens) => tokens,
        Err(cause) => {
            return match &cause {
                openidconnect::RequestTokenError::ServerResponse(response) => {
                    tracing::warn!(
                        provider_id = %flow.provider.provider_id,
                        error = %super::oidc::error_chain(&cause),
                        "upstream OIDC token exchange rejected",
                    );
                    refused(
                        ErrorCode::AccessDenied,
                        response.error().as_ref(),
                        response
                            .error_description()
                            .map_or("The provider would not exchange the sign-in code.", |d| d),
                        true,
                    )
                    .await
                }
                _ => {
                    crate::http_failure::record(
                        format!(
                            "could not exchange the sign-in code with OIDC provider {}",
                            flow.provider.provider_id
                        ),
                        super::oidc::error_chain(&cause),
                    );
                    refused(
                        ErrorCode::ServerError,
                        "token_exchange_failed",
                        "Trellis could not exchange the sign-in code with the provider.",
                        false,
                    )
                    .await
                }
            };
        }
    };
    let mut identity = match snapshot.verify(&client, &tokens, &flow.nonce) {
        Ok(identity) => identity,
        Err(_) => {
            tracing::warn!(
                provider_id = %flow.provider.provider_id,
                "upstream OIDC ID token verification rejected",
            );
            return refused(
                ErrorCode::AccessDenied,
                "id_token_rejected",
                "The provider's ID token did not verify: its signature, audience, nonce or \
                expiry was wrong.",
                false,
            )
            .await;
        }
    };
    snapshot.enrich(&mut identity, &tokens, &http).await;
    let now = crate::clock::unix_now();
    if flow.account_token.is_some() {
        return match super::account::complete_link(store, &flow, &identity, &cookie, &csrf, now)
            .await
        {
            Ok(()) => {
                super::account::html(
                    &engine,
                    "OIDC sign-in linked",
                    "<p class=\"muted\">You can now sign in with your OIDC account. You can \
                    close this window.</p>",
                )
                .await
            }
            Err(cause) => error(super::http::denied_or_failed(
                "could not link the OIDC sign-in",
                cause,
            )),
        };
    }
    let mut replacement = [0; 32];
    if let Err(cause) = getrandom::fill(&mut replacement) {
        crate::http_failure::record("could not make a Portal login cookie", cause);
        return refused(
            ErrorCode::ServerError,
            "sign_in_unavailable",
            "Trellis could not start a session.",
            false,
        )
        .await;
    }
    let replacement = URL_SAFE_NO_PAD.encode(replacement);
    let transaction = flow.authorization_transaction.clone();
    let device_review = flow.device_review.clone();
    let provider_id = flow.provider.provider_id.clone();

    let sign_up = if flow.device_review.is_none() {
        match store
            .authorization_sign_up(&flow.authorization_transaction, now)
            .await
        {
            Ok(su) => su.providers,
            Err(cause) => {
                tracing::warn!(%provider_id, error = %cause, "could not check sign-up settings");
                false
            }
        }
    } else {
        false
    };
    let principal = sign_up.then(|| IdKind::User.generate());
    if let Some(principal) = &principal {
        if store
            .note_device_sign_up(
                &flow.authorization_transaction,
                &flow.session_id,
                super::portal::DeviceSignUp {
                    principal_id: principal.clone(),
                    method: super::portal::SignUpMethod::Provider,
                },
                now,
            )
            .await
            .is_err()
        {
            return refused(
                ErrorCode::AccessDenied,
                "sign_in_expired",
                "This sign-in expired or was already finished. Start again.",
                false,
            )
            .await;
        }
    }
    match authority
        .portal_upstream_login(
            &flow,
            &identity,
            &cookie,
            &csrf,
            &replacement,
            principal.as_deref(),
            now,
        )
        .await
    {
        Ok(login) => {
            let mut response = cookie_response(
                &replacement,
                Some(&csrf),
                (login.expires_at - now) as u32,
                Redirect::to(&match &device_review {
                    Some(review) => format!("/device-enrollment?reviewId={review}"),
                    None => format!("/consent?transaction={transaction}"),
                })
                .into_response(),
            );
            for cleared in [
                "__Host-trellis-portal-reauth=; Path=/; Secure; HttpOnly; SameSite=Lax; \
                Max-Age=0",
                "__Host-trellis-portal-reauth-refused=; Path=/; Secure; HttpOnly; \
                SameSite=Lax; Max-Age=0",
            ] {
                response.headers_mut().append(
                    axum::http::header::SET_COOKIE,
                    axum::http::HeaderValue::from_static(cleared),
                );
            }
            response
        }
        Err(cause) => {
            tracing::warn!(
                %provider_id,
                error = %cause,
                "upstream OIDC linked-account login rejected",
            );
            match cause {
                AuthError::NotFound(_) => {
                    refused(
                        ErrorCode::AccessDenied,
                        "no_linked_account",
                        "No Trellis account is linked to this provider account. Sign in another \
                    way, then link the provider from your account page.",
                        false,
                    )
                    .await
                }
                AuthError::Conflict(_) => {
                    refused(
                        ErrorCode::AccessDenied,
                        "provider_changed",
                        "The provider or OIDC sign-in was changed or turned off during the \
                    sign-in. Try again.",
                        false,
                    )
                    .await
                }
                AuthError::Unavailable
                | AuthError::Storage(_)
                | AuthError::Broker(_)
                | AuthError::Json(_) => {
                    crate::http_failure::record("could not sign in with OIDC", cause);
                    refused(
                        ErrorCode::ServerError,
                        "sign_in_unavailable",
                        "Trellis could not start a session.",
                        false,
                    )
                    .await
                }
                _ => {
                    refused(
                        ErrorCode::AccessDenied,
                        "sign_in_expired",
                        "This sign-in expired or was already finished. Start again.",
                        false,
                    )
                    .await
                }
            }
        }
    }
}
