//! Bounded HTTP adapter for the embedded engine. OAuth errors expose only fixed
//! machine codes; tokens and admission material are never placed in logs.

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use trellis_protocol::model::IdKind;

use super::super::sqlite::blocking;
use super::OAuthEngine;
use axum::middleware::{self, Next};
use axum::{
    extract::{DefaultBodyLimit, Path, Query, RawQuery, Request, State},
    http::{header, HeaderMap, HeaderName, HeaderValue, StatusCode},
    response::{IntoResponse, Redirect, Response},
    routing::{get, post},
    Form, Json, Router,
};
use oauth_as::{
    authorization::{AuthorizationError, AuthorizationRequest},
    client::ClientId,
    error::{ErrorCode, ErrorResponse},
    server::TokenRequest,
    store::Storage,
};
use rusqlite::OptionalExtension;
use serde_json::Value;
use tower_http::cors::{AllowOrigin, CorsLayer};

#[cfg(test)]
pub(crate) fn router(engine: Arc<OAuthEngine>, nats_endpoints: Vec<String>) -> Router {
    router_with_base_domain(engine, nats_endpoints, None)
}

pub(crate) fn router_with_base_domain(
    engine: Arc<OAuthEngine>,
    nats_endpoints: Vec<String>,
    tenant_base_domain: Option<String>,
) -> Router {
    let origin = engine.server.config().issuer.clone();
    let cors_engine = engine.clone();
    // Single platform owner: bounded fixed-window request admission, not a
    // policy ceiling. Untrusted forwarding headers never select the peer IP.
    let requests = Arc::new(Mutex::new(BTreeMap::<
        (Option<std::net::IpAddr>, String),
        (Instant, u32),
    >::new()));
    let maintenance = Arc::new(Mutex::new(Instant::now()));
    // Image fan-out cannot spend the login, consent or token request budget.
    let image_requests = Arc::new(Mutex::new(BTreeMap::new()));
    let maintenance_engine = engine.clone();
    let page_engine = engine.clone();
    let metadata_engine = engine.clone();
    // Discovery must work before a previously unknown client is prepared.
    // These read-only documents contain no cookie-authenticated private state.
    let metadata = Router::new()
        .route(
            "/.well-known/oauth-authorization-server",
            get(move || {
                let engine = metadata_engine.clone();
                let metadata_engine_nonce = engine.clone();
                let endpoints = nats_endpoints.clone();
                async move {
                    let metadata = blocking(move || {
                        let trust = engine
                            .server
                            .store()
                            .authority
                            .runtime_authorization_trust()?;
                        let mut metadata = serde_json::to_value(engine.server.metadata())?;
                        let document = metadata
                            .as_object_mut()
                            .ok_or(super::super::AuthError::Unavailable)?;
                        document.remove("introspection_endpoint");
                        // OpenID RP-initiated logout: an app sends the browser here
                        // to end the Portal login, not just its own grant.
                        document.insert(
                            "end_session_endpoint".into(),
                            format!(
                                "{}/logout",
                                engine.server.store().authority.settings.oauth_issuer
                            )
                            .into(),
                        );
                        document.insert(
                            "trellis".into(),
                            serde_json::json!({
                                "trellisInstanceId": trust.instance_id,
                                "transportAudience": trust.account,
                                "natsEndpoints": endpoints,
                                "natsSentinel": trust.nats_sentinel,
                                "authorityFormat": trellis_protocol::SESSION_AUTHORITY_FORMAT_V1,
                                "admissionFormat": trellis_protocol::OAUTH_ADMISSION_FORMAT_V1,
                                "issuers": [trust.issuer],
                                "rotationSequence": trellis_protocol::U64s::new(
                                        trust.rotation_sequence,
                                    ),
                                "requiredAuthorizationDetailsTypes": ["trellis_capabilities"],
                            }),
                        );
                        Ok::<_, super::super::AuthError>(metadata)
                    })
                    .await;
                    match metadata {
                        Ok(metadata) => {
                            let mut response = Json(metadata).into_response();
                            if let Some(nonce) = metadata_engine_nonce
                                .current_dpop_nonce()
                                .and_then(|nonce| HeaderValue::from_str(&nonce).ok())
                            {
                                response
                                    .headers_mut()
                                    .insert(HeaderName::from_static("dpop-nonce"), nonce);
                            }
                            response
                        }
                        Err(cause) => error(failed(
                            "could not describe this authorization server",
                            cause,
                        )),
                    }
                }
            }),
        )
        .route("/.well-known/trellis/issuer-chain", get(issuer_chain))
        .layer(
            CorsLayer::new()
                .allow_origin(tower_http::cors::Any)
                .allow_methods([axum::http::Method::GET])
                // A browser app on another origin reads discovery's nonce, Date, and Retry-After.
                .expose_headers([
                    HeaderName::from_static("dpop-nonce"),
                    header::DATE,
                    header::RETRY_AFTER,
                ]),
        );
    // Proof-bearing endpoints remain client-origin-bound. Cookie-authenticated
    // portal routes deliberately do not enable CORS.
    let public = Router::new()
        .route("/token", post(token))
        .route("/device_authorization", post(super::device::start))
        .route("/auth/device/enroll", post(super::enrollment::http_enroll))
        .route(
            "/auth/service/enroll",
            post(super::super::instances::http_enroll),
        )
        .route(
            "/auth/service/identity",
            post(super::super::instances::http_identity_status),
        )
        .route("/revoke", post(revoke))
        .layer(
            CorsLayer::new()
                .allow_origin(AllowOrigin::predicate(move |origin, _| {
                    origin.to_str().is_ok_and(|origin| {
                        cors_engine
                            .server
                            .store()
                            .authority
                            .allows_client_origin(origin)
                            || cors_engine
                                .tenant_cells()
                                .is_some_and(|cells| cells.allows_client_origin(origin))
                    })
                }))
                .allow_methods([axum::http::Method::GET, axum::http::Method::POST])
                .allow_headers([header::CONTENT_TYPE, HeaderName::from_static("dpop")])
                .expose_headers([
                    HeaderName::from_static("dpop-nonce"),
                    header::DATE,
                    header::RETRY_AFTER,
                ]),
        );
    Router::new()
        .merge(metadata)
        .merge(public)
        .route("/profile/avatars/{token}", get(avatar))
        .route("/authorize", get(authorize))
        .route("/device", get(super::device::entry))
        .route(
            "/device/complete",
            get(|State(engine): State<Arc<OAuthEngine>>| async move {
                super::assets::page(&engine, None, None)
            }),
        )
        .route("/portal/device", post(super::device::begin))
        .route("/portal/device/confirm", post(super::device::confirm))
        .route("/device-enrollment", get(super::device::page))
        .route("/device-enrollment/complete", get(super::device::page))
        .route(
            "/portal/device-review/inspect",
            post(super::enrollment::portal_inspect),
        )
        .route(
            "/portal/device-review/decide",
            post(super::enrollment::portal_decide),
        )
        .route(
            "/portal/device-review/login",
            post(super::enrollment::portal_login),
        )
        .route("/login", get(login_page))
        .route("/logout", get(logout_page))
        .route("/consent", get(consent_page))
        .route(
            "/portal-assets/{*path}",
            get(|Path(path): Path<String>| async move { super::assets::asset(&path) }),
        )
        .route("/portal/theme", get(super::theme::view))
        .route("/portal-theme/logo", get(super::theme::logo))
        .route("/portal-theme/palette.css", get(super::theme::palette))
        .route(
            "/portal-theme/stylesheet.css",
            get(super::theme::stylesheet),
        )
        .route("/portal/approve", post(approve))
        .route("/portal/authorization/{transaction}", get(consent))
        .route("/portal/session", post(portal_session))
        .route("/portal/login", post(portal_login))
        .route("/portal/sign-up", post(portal_sign_up))
        .route("/account/{kind}", get(super::account::page))
        .route("/portal/account/{kind}", post(super::account::submit))
        .route("/portal/providers", get(super::upstream_http::providers))
        .route(
            "/portal/oidc/{provider}/begin",
            get(super::upstream_http::start),
        )
        .route("/portal/oidc/callback", get(super::upstream_http::callback))
        .route("/portal/logout", post(portal_logout))
        .route("/portal/csrf", post(portal_csrf))
        .route("/portal/switch-account", post(switch_account))
        .layer(DefaultBodyLimit::max(32 * 1024))
        .layer(middleware::from_fn(move |request: Request, next: Next| {
            let origin = origin.clone();
            let base_domain = tenant_base_domain.clone();
            let requests = if request.uri().path().starts_with("/profile/avatars/") {
                image_requests.clone()
            } else {
                requests.clone()
            };
            let maintenance = maintenance.clone();
            let maintenance_engine = maintenance_engine.clone();
            async move {
                // HTTP/2 supplies :authority through the URI rather than Host.
                // If both forms are supplied, every one must select this origin
                // (or an allowed `<tenant>.<tenant_base_domain>` subdomain alias).
                let accepted =
                    {
                        let mut authorities = request
                            .headers()
                            .get_all(header::HOST)
                            .iter()
                            .map(|host| host.to_str().ok())
                            .chain(
                                request
                                    .uri()
                                    .authority()
                                    .map(|authority| Some(authority.as_str())),
                            )
                            .peekable();
                        request.headers().get_all(header::HOST).iter().count() <= 1
                            && authorities.peek().is_some()
                            && url::Url::parse(&origin).is_ok_and(|selected| {
                                authorities.all(|host| {
                                    host.is_some_and(|host| {
                                        !host.contains('@')
                                            && host.parse::<axum::http::uri::Authority>().is_ok()
                                            && url::Url::parse(&format!(
                                                "{}://{host}",
                                                selected.scheme()
                                            ))
                                            .is_ok_and(|actual| {
                                                actual.origin() == selected.origin()
                                                || base_domain.as_deref().is_some_and(|base| {
                                                    use super::super::tenants::validate_tenant_id;
                                                    actual.host_str().is_some_and(|h| {
                                                        h.strip_suffix(&format!(".{base}"))
                                                            .is_some_and(|s| {
                                                                validate_tenant_id(s).is_ok()
                                                            })
                                                    })
                                                })
                                            })
                                    })
                                })
                            })
                    };
                if !accepted {
                    return error(ErrorCode::InvalidRequest);
                }
                let request_origin = match request.headers().get(header::ORIGIN) {
                    Some(value) => match value.to_str() {
                        Ok(value) if value.len() <= 2048 => value.to_owned(),
                        _ => return error(ErrorCode::InvalidRequest),
                    },
                    None => String::new(),
                };
                // The listener already replaced a trusted proxy's peer address
                // with the client it forwarded.
                let ip = request
                    .extensions()
                    .get::<axum::extract::ConnectInfo<std::net::SocketAddr>>()
                    .map(|peer| peer.0.ip());
                let now = Instant::now();
                // The Portal's own built files are static and change nothing, so
                // they never spend a peer's sign-in budget; otherwise every page
                // load would, and users behind one address run out sooner.
                let allowed = request.uri().path().starts_with("/portal-assets/") || {
                    let Ok(mut requests) = requests.lock() else {
                        return error(failed(
                            "could not count the request against its sign-in budget",
                            "the budget table's lock is poisoned",
                        ));
                    };
                    let expired =
                        |started: &Instant| now.duration_since(*started) >= Duration::from_secs(60);
                    // Expired windows restart when next used; the table is only
                    // swept when it is full, keeping requests off an O(n) scan.
                    if requests.len() >= 4094 {
                        requests.retain(|_, (started, _)| !expired(started));
                    }
                    // Token renewals have their own higher budget so multi-tab
                    // reconnects do not exhaust interactive sign-in or discovery.
                    let is_token = request.uri().path() == "/token";
                    let (peer_limit, origin_limit, bucket_prefix) = if is_token {
                        (300u32, 1200u32, "token:")
                    } else {
                        (120u32, 600u32, "")
                    };
                    let peer = (ip, bucket_prefix.to_owned());
                    // Navigations and native clients send no Origin. They are
                    // budgeted per peer only, never in one shared origin bucket.
                    let origin = (!request_origin.is_empty())
                        .then(|| (None, format!("{bucket_prefix}{request_origin}")));
                    if requests.len() >= 4094
                        && (!requests.contains_key(&peer)
                            || origin
                                .as_ref()
                                .is_some_and(|origin| !requests.contains_key(origin)))
                    {
                        false
                    } else {
                        let mut count = |key| {
                            let window = requests.entry(key).or_insert((now, 0));
                            if expired(&window.0) {
                                *window = (now, 0);
                            }
                            window.1 = window.1.saturating_add(1);
                            window.1
                        };
                        let peer_allowed = count(peer) <= peer_limit;
                        match origin {
                            Some(origin) => {
                                let count = count(origin);
                                peer_allowed && count <= origin_limit
                            }
                            None => peer_allowed,
                        }
                    }
                };
                if !allowed {
                    let mut response = error(ErrorCode::TemporarilyUnavailable);
                    *response.status_mut() = StatusCode::TOO_MANY_REQUESTS;
                    response
                        .headers_mut()
                        .insert(header::RETRY_AFTER, HeaderValue::from_static("60"));
                    return response;
                }
                let cleanup_due = {
                    let Ok(mut last) = maintenance.lock() else {
                        return error(failed(
                            "could not schedule OAuth expiry cleanup",
                            "the schedule's lock is poisoned",
                        ));
                    };
                    if now.duration_since(*last) >= Duration::from_secs(60) {
                        *last = now;
                        true
                    } else {
                        false
                    }
                };
                if cleanup_due {
                    let store = maintenance_engine.server.store().clone();
                    let result =
                        blocking(move || store.cleanup_expired(crate::clock::unix_now())).await;
                    if result.is_err() {
                        tracing::warn!(
                            security_event = "oauth_cleanup_unavailable",
                            "OAuth expiry cleanup failed"
                        );
                    }
                }
                next.run(request).await
            }
        }))
        // Outermost, so a browser gets a page for every refusal, the request
        // budget's and the host check's included. API callers keep the JSON.
        .layer(middleware::from_fn(move |request: Request, next: Next| {
            let engine = page_engine.clone();
            async move {
                let path = request.uri().path().to_owned();
                let browser = accepts_html(request.headers())
                    || (request.method() == axum::http::Method::GET
                        && (["/authorize", "/device", "/login", "/consent", "/logout"]
                            .contains(&path.as_str())
                            || path.starts_with("/account/")
                            || path.starts_with("/portal/oidc/")));
                let response = next.run(request).await;
                let json = response
                    .headers()
                    .get(header::CONTENT_TYPE)
                    .is_some_and(|value| value.as_bytes().starts_with(b"application/json"));
                if !browser
                    || !json
                    || !(response.status().is_client_error() || response.status().is_server_error())
                {
                    return response;
                }
                browser_failure(&engine, &path, response).await
            }
        }))
        .with_state(engine)
}

pub(super) fn accepts_html(headers: &HeaderMap) -> bool {
    headers
        .get_all(header::ACCEPT)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .any(|part| part.split(';').next().map(str::trim) == Some("text/html"))
}

/// One answer for every device code that can't be used, unknown, expired or
/// already used alike, so the page never tells valid codes from invalid ones.
pub(super) async fn device_code_invalid(
    engine: &OAuthEngine,
    transaction: Option<&str>,
) -> Response {
    let href = transaction
        .map(|transaction| format!("/device?transaction={transaction}"))
        .unwrap_or_else(|| "/device".to_owned());
    failure_page(
        engine,
        StatusCode::BAD_REQUEST,
        "Check the code",
        "This code isn't valid. Check the code on your device, or start again on the device.",
        Some(("Enter a code", &href)),
    )
    .await
}

/// A Portal page that tells a browser in plain words what went wrong and, when
/// there is one, offers the step that gets them going again.
pub(super) async fn failure_page(
    engine: &OAuthEngine,
    status: StatusCode,
    title: &str,
    message: &str,
    action: Option<(&str, &str)>,
) -> Response {
    let action = action
        .map(|(label, href)| {
            format!(
                r#"<a class="button primary block" href="{}">{label}</a>"#,
                escape(href)
            )
        })
        .unwrap_or_default();
    let mut response = super::account::html(
        engine,
        title,
        &format!(r#"<p class="muted" role="alert">{message}</p>{action}"#),
    )
    .await;
    *response.status_mut() = status;
    response
}

/// `text` made safe to place in a server-rendered page's text or attribute.
pub(super) fn escape(text: &str) -> String {
    text.replace('&', "&amp;")
        .replace('"', "&quot;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

/// Turns an OAuth error a browser would otherwise see as raw JSON into a Portal
/// page that says what happened on that step of the flow.
async fn browser_failure(engine: &OAuthEngine, path: &str, response: Response) -> Response {
    let status = response.status();
    let body = axum::body::to_bytes(response.into_body(), 64 * 1024)
        .await
        .ok()
        .and_then(|body| serde_json::from_slice::<Value>(&body).ok())
        .unwrap_or_default();
    let code = body
        .get("error")
        .and_then(Value::as_str)
        .unwrap_or_default();
    if code == "server_error" || status.is_server_error() {
        let reference = body
            .get("error_description")
            .and_then(Value::as_str)
            .and_then(|description| description.split_once("Reference: "))
            .map(|(_, reference)| format!(" Reference: {reference}"))
            .unwrap_or_default();
        return failure_page(
            engine,
            status,
            "Something went wrong",
            &format!("Something went wrong on the server. Try again.{reference}"),
            None,
        )
        .await;
    }
    if status == StatusCode::TOO_MANY_REQUESTS {
        return failure_page(
            engine,
            status,
            "Too many requests",
            "Too many requests came from your network. Wait a minute, then try again.",
            None,
        )
        .await;
    }
    let (title, message) = match path {
        "/portal/device" => match code {
            "slow_down" => (
                "Too many tries",
                "Too many codes were entered. Wait a minute, then try again.",
            ),
            "access_denied" => (
                "This page expired",
                "This page was open too long. Enter the code again.",
            ),
            _ => return device_code_invalid(engine, None).await,
        },
        "/account/reset" | "/portal/account/reset" => (
            "This link has expired",
            "This password link has expired or was already used. Ask your administrator for a \
            new one.",
        ),
        _ if path.starts_with("/account/") || path.starts_with("/portal/account/") => (
            "This link has expired",
            "This link has expired or was already used. Start linking again from your account.",
        ),
        "/authorize" => (
            "This sign-in link isn't valid",
            "This sign-in link isn't valid. Start the sign-in again from the app.",
        ),
        "/logout" => (
            "This sign-out link isn't valid",
            "Go back to the app and sign out there.",
        ),
        _ => (
            "This sign-in link has expired",
            "This sign-in link has expired or was already used. Start the sign-in again from \
            the app.",
        ),
    };
    let action = (path == "/portal/device").then_some(("Enter the code again", "/device"));
    failure_page(engine, status, title, message, action).await
}

async fn avatar(State(engine): State<Arc<OAuthEngine>>, Path(token): Path<String>) -> Response {
    let now = crate::clock::unix_now();
    let mut response = match engine.avatars.get(&token, now).await {
        // A new photo gets a new URL; the hour bounds how long a browser keeps
        // showing a disabled account's photo.
        Ok(Some(bytes)) => (
            [
                (header::CONTENT_TYPE, "image/png"),
                (header::CACHE_CONTROL, "private, max-age=3600"),
            ],
            bytes,
        )
            .into_response(),
        // The URL is current but there is no picture, such as an email with
        // no Gravatar: not an error, so browsers log nothing, and the image
        // falls back to initials.
        Ok(None) => (
            [(header::CACHE_CONTROL, "no-store")],
            StatusCode::NO_CONTENT,
        )
            .into_response(),
        _ => ([(header::CACHE_CONTROL, "no-store")], StatusCode::NOT_FOUND).into_response(),
    };
    response.headers_mut().insert(
        "x-content-type-options",
        HeaderValue::from_static("nosniff"),
    );
    response.headers_mut().insert(
        "cross-origin-resource-policy",
        HeaderValue::from_static("cross-origin"),
    );
    response
        .headers_mut()
        .insert("referrer-policy", HeaderValue::from_static("no-referrer"));
    response
}

async fn issuer_chain(
    State(engine): State<Arc<OAuthEngine>>,
    query: Result<
        Query<trellis_protocol::IssuerChainRequest>,
        axum::extract::rejection::QueryRejection,
    >,
) -> Response {
    let Ok(Query(input)) = query else {
        return error(ErrorCode::InvalidRequest);
    };
    if input.pinned_key_id.len() > 128 || input.target_key_id.len() > 128 {
        return error(ErrorCode::InvalidRequest);
    }
    let result = blocking(move || {
        let store = &engine.server.store().authority;
        store.transaction(|connection| {
            // A compromised pin cannot authenticate a new trust root. Recovery
            // requires an explicitly selected new anchor, not an unsigned key.
            for key in [&input.pinned_key_id, &input.target_key_id] {
                if super::super::SqliteAuthorizationStore::resolve_issuer_in(connection, key)?.state
                    == trellis_protocol::AuthorityIssuerState::Revoked
                {
                    return Err(super::super::AuthError::Denied);
                }
            }
            let chain = super::super::rpc_credentials::read_chain(
                connection,
                &input.pinned_key_id,
                &input.target_key_id,
            )?;
            for signed in &chain.rotations {
                let rotation: trellis_protocol::SignedIssuerRotation =
                    serde_json::from_str(signed)?;
                if super::super::SqliteAuthorizationStore::resolve_issuer_in(
                    connection,
                    &rotation.next_key_id,
                )?
                .state
                    == trellis_protocol::AuthorityIssuerState::Revoked
                {
                    return Err(super::super::AuthError::Denied);
                }
            }
            Ok(chain)
        })
    })
    .await;
    match result {
        Ok(chain) => {
            let mut response = Json(chain).into_response();
            response
                .headers_mut()
                .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
            response
        }
        _ => error(ErrorCode::InvalidRequest),
    }
}

pub(super) fn portal_origin(engine: &OAuthEngine, headers: &HeaderMap) -> bool {
    headers.get_all(header::ORIGIN).iter().count() == 1
        && headers[header::ORIGIN]
            .to_str()
            .is_ok_and(|origin| origin == engine.server.store().authority.settings.oauth_origin())
}

async fn authorize(
    State(engine): State<Arc<OAuthEngine>>,
    headers: HeaderMap,
    RawQuery(raw): RawQuery,
    query: Result<Query<Vec<(String, String)>>, axum::extract::rejection::QueryRejection>,
) -> Response {
    if raw.as_ref().is_none_or(|raw| raw.len() > 32 * 1024) {
        return error(ErrorCode::InvalidRequest);
    }
    let Ok(Query(pairs)) = query else {
        return error(ErrorCode::InvalidRequest);
    };
    let request = AuthorizationRequest::from_pairs(
        pairs
            .iter()
            .map(|(key, value)| (key.as_str(), value.as_str())),
    );
    let Some(client) = request.client_id.as_deref() else {
        return error(ErrorCode::InvalidClient);
    };
    if pairs.iter().filter(|(key, _)| key == "client_id").count() != 1 {
        return error(ErrorCode::InvalidRequest);
    }
    if let Err(response) = engine.prepare_client(&ClientId::new(client)).await {
        return error(response.error);
    }
    let validated = match engine.server.validate_authorization_request(&request).await {
        Ok(request) => request,
        Err(response) => return authorization_error(response),
    };
    let Some(details) = request.authorization_details.as_deref() else {
        return error(ErrorCode::InvalidAuthorizationDetails);
    };
    if super::RequestedAuthority::parse(details).is_err() {
        return error(ErrorCode::InvalidRequest);
    }
    // An app asking for more names its current grant, which approval widens.
    let mut extended = pairs.iter().filter(|(key, _)| key == "trellis_grant");
    if extended.next().is_some_and(|(_, grant)| {
        trellis_protocol::model::parse_id(grant, &[trellis_protocol::model::IdKind::OauthGrant])
            .is_err()
    }) || extended.next().is_some()
    {
        return error(ErrorCode::InvalidRequest);
    }
    let mut keys = pairs.iter().filter(|(key, _)| key == "trellis_dpop_jwk");
    let Some((_, key)) = keys.next() else {
        return error(ErrorCode::InvalidRequest);
    };
    if keys.next().is_some() {
        return error(ErrorCode::InvalidRequest);
    }
    let public_jwk: Value = match serde_json::from_str(key) {
        Ok(key) => key,
        Err(_) => return error(ErrorCode::InvalidRequest),
    };
    let key = match oauth_as::jwt::Jwk::from_json(&public_jwk) {
        Ok(key) => key,
        Err(_) => return error(ErrorCode::InvalidRequest),
    };
    if public_jwk.get("d").is_some()
        || public_jwk.get("kty").and_then(Value::as_str) != Some("EC")
        || public_jwk.get("crv").and_then(Value::as_str) != Some("P-256")
        || validated.dpop_jkt.as_deref() != Some(key.thumbprint().as_str())
    {
        return error(ErrorCode::InvalidRequest);
    }
    let now = crate::clock::unix_now();
    let store = engine.server.store().clone();
    let portal_authority = Arc::clone(engine.portal_authority());
    let cookies = portal_cookie(&headers, "__Host-trellis-portal")
        .zip(portal_cookie(&headers, "__Host-trellis-portal-csrf"));
    let client_id = validated.client_id.as_str().to_owned();
    let transaction = trellis_protocol::model::IdKind::OauthTransaction.generate();
    let flow_transaction = transaction.clone();
    // OpenID's `prompt=login` signs in afresh.
    let fresh = pairs
        .iter()
        .any(|(key, value)| key == "prompt" && value.split(' ').any(|prompt| prompt == "login"));
    let started = blocking(move || {
        // A fresh sign-in starts this browser on a new Portal session; the
        // earlier login stays, like after "Use a different account".
        let authenticated = cookies
            .filter(|_| !fresh)
            .and_then(|(cookie, csrf)| portal_authority.portal_login(&cookie, &csrf, now).ok());
        let guest = if authenticated.is_none() {
            Some(
                portal_authority
                    .create_portal_session(now)
                    .map_err(|cause| failed("could not open a Portal session", cause))?,
            )
        } else {
            None
        };
        let session_id = match (&authenticated, &guest) {
            (Some(login), _) => login.session_id.clone(),
            (_, Some(guest)) => guest.session_id.clone(),
            _ => {
                return Err(failed(
                    "could not start the authorization",
                    "it has neither a Portal login nor a session",
                ))
            }
        };
        let flow = super::portal::PortalAuthorization {
            presentation: None,
            session_id,
            request: super::portal::ConsentRequest::Authorization(pairs),
            public_jwk,
            expires_at: now + 600,
        };
        store
            .store_authorization(&flow_transaction, &flow, Some(&client_id))
            .map_err(|cause| failed("could not save the authorization", cause))?;
        Ok((authenticated, guest))
    })
    .await;
    let (authenticated, guest) = match started {
        Ok(started) => started,
        Err(code) => return error(code),
    };
    // Someone already signed in may be asked whether to continue as
    // themselves (see `approve_without_asking`).
    let (page, ask) = if authenticated.is_some() {
        ("consent", "&account=confirm")
    } else {
        ("login", "")
    };
    let mut response =
        Redirect::to(&format!("/{page}?transaction={transaction}{ask}")).into_response();
    if let Some(guest) = guest {
        response.headers_mut().extend(
            cookie_response(
                &guest.cookie,
                Some(&guest.csrf),
                600,
                StatusCode::NO_CONTENT.into_response(),
            )
            .headers()
            .clone(),
        );
    }
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response.headers_mut().insert(
        header::REFERRER_POLICY,
        HeaderValue::from_static("no-referrer"),
    );
    response
}

async fn login_page(
    State(engine): State<Arc<OAuthEngine>>,
    headers: HeaderMap,
    Query(pairs): Query<Vec<(String, String)>>,
) -> Response {
    let form = match fields(pairs) {
        Ok(form) => form,
        Err(response) => return error(response.error),
    };
    let Some(transaction) = form.get("transaction").filter(|id| {
        trellis_protocol::model::parse_id(id, &[trellis_protocol::model::IdKind::OauthTransaction])
            .is_ok()
    }) else {
        return error(ErrorCode::InvalidRequest);
    };
    let (Some(cookie), Some(csrf)) = (
        portal_cookie(&headers, "__Host-trellis-portal"),
        portal_cookie(&headers, "__Host-trellis-portal-csrf"),
    ) else {
        return lapsed(&engine, transaction, ErrorCode::AccessDenied).await;
    };
    let now = crate::clock::unix_now();
    let transaction = transaction.clone();
    let target = engine.resolve_transaction_engine(&transaction).await;
    let portal_authority = Arc::clone(target.portal_authority());
    let pending_transaction = transaction.clone();
    let pending = super::with_store(&target, move |store| {
        let session = portal_authority
            .portal_session_identity(&cookie, &csrf, now)
            .map_err(|cause| denied_or_failed("could not read the Portal session", cause))?;
        let flow = store
            .authorization(&pending_transaction, &session, now)
            .map_err(|_| ErrorCode::InvalidRequest)?;
        // An app that signs in without asking leaves the Portal straight from
        // this page's form, so its callback is an allowed form destination.
        Ok::<_, ErrorCode>(match flow.request {
            super::portal::ConsentRequest::Authorization(pairs) => pairs
                .into_iter()
                .find_map(|(key, value)| (key == "redirect_uri").then_some(value)),
            super::portal::ConsentRequest::Device { .. } => None,
        })
    })
    .await;
    let callback = match pending {
        Ok(callback) => callback,
        Err(code) => return lapsed(&target, &transaction, code).await,
    };
    // The page arrives with its sign-in methods and theme, so its form never
    // shifts when they load. Without them it still offers what it can.
    let (sign_in, theme) = tokio::join!(
        super::upstream_http::sign_in(&target, &headers, Some(transaction.clone()), None),
        super::theme::portal_theme(&target, Some(transaction)),
    );
    super::assets::page(
        &target,
        callback.as_deref(),
        Some(serde_json::json!({ "signIn": sign_in, "theme": theme })),
    )
}

/// Serves the Portal's sign-out page for an app that wants the Portal login
/// ended too. The page returns only to an origin the app registered a redirect
/// on, so it never becomes an open redirector.
async fn logout_page(
    State(engine): State<Arc<OAuthEngine>>,
    Query(pairs): Query<Vec<(String, String)>>,
) -> Response {
    let form = match fields(pairs) {
        Ok(form) => form,
        Err(response) => return error(response.error),
    };
    let (Some(client), Some(target)) =
        (form.get("client_id"), form.get("post_logout_redirect_uri"))
    else {
        return error(ErrorCode::InvalidRequest);
    };
    let Ok(target) = url::Url::parse(target) else {
        return error(ErrorCode::InvalidRequest);
    };
    let client = ClientId::new(client);
    if engine.is_tenant_cell() {
        let query = url::form_urlencoded::Serializer::new(String::new())
            .append_pair("client_id", client.as_str())
            .append_pair("post_logout_redirect_uri", target.as_str())
            .finish();
        return Redirect::to(&format!("/logout?{query}")).into_response();
    }
    let mut found_client = None;
    if engine.prepare_client(&client).await.is_ok() {
        if let Ok(Some(record)) = engine.server.store().get_client(&client).await {
            found_client = Some(record);
        }
    }
    if found_client.is_none() {
        if let Some(cells) = engine.tenant_cells() {
            for cell in cells.all() {
                if cell.oauth.prepare_client(&client).await.is_ok() {
                    if let Ok(Some(record)) = cell.oauth.server.store().get_client(&client).await {
                        found_client = Some(record);
                        break;
                    }
                }
            }
        }
    }
    let Some(client) = found_client else {
        return error(ErrorCode::InvalidClient);
    };
    let origin = target.origin();
    if !origin.is_tuple()
        || !client.redirect_uris.iter().any(|redirect| {
            url::Url::parse(redirect).is_ok_and(|redirect| redirect.origin() == origin)
        })
    {
        return error(ErrorCode::InvalidRequest);
    }
    let mut response = super::assets::page(&engine, None, None);
    // Signing out does not end the OIDC provider's own session, so the next
    // OIDC sign-in from this browser sends the provider's configured prompt
    // instead of being signed straight back in. The page sets this even when
    // no Portal login is left to end; at worst a forged navigation makes the
    // next sign-in ask again. Prompts refused after an earlier sign-out are
    // tried again after this one.
    for cookie in [
        "__Host-trellis-portal-reauth=1; Path=/; Secure; HttpOnly; SameSite=Lax; \
        Max-Age=2592000",
        "__Host-trellis-portal-reauth-refused=; Path=/; Secure; HttpOnly; SameSite=Lax; \
        Max-Age=0",
    ] {
        response
            .headers_mut()
            .append(header::SET_COOKIE, HeaderValue::from_static(cookie));
    }
    response
}

async fn consent_page(
    State(engine): State<Arc<OAuthEngine>>,
    headers: HeaderMap,
    Query(pairs): Query<Vec<(String, String)>>,
) -> Response {
    let form = match fields(pairs) {
        Ok(form) => form,
        Err(response) => return error(response.error),
    };
    let Some(transaction) = form.get("transaction").filter(|id| {
        trellis_protocol::model::parse_id(id, &[trellis_protocol::model::IdKind::OauthTransaction])
            .is_ok()
    }) else {
        return error(ErrorCode::InvalidRequest);
    };
    let target = engine.resolve_transaction_engine(transaction).await;
    // A device sign-in reaches its consent only through its earlier steps,
    // which the device page shows. Signing in for one returns here.
    if let Some((cookie, csrf)) = portal_cookie(&headers, "__Host-trellis-portal")
        .zip(portal_cookie(&headers, "__Host-trellis-portal-csrf"))
    {
        let now = crate::clock::unix_now();
        if let Ok((_, flow)) = login_and_flow(&target, cookie, csrf, transaction, now).await {
            if !flow.request.consentable() {
                return Redirect::to(&format!("/device?transaction={transaction}")).into_response();
            }
        }
    }
    let view = match consent_data(&target, &headers, transaction).await {
        Ok(view) => view,
        Err(code) => return lapsed(&target, transaction, code).await,
    };
    let confirm_account = form.get("account").is_some_and(|ask| ask == "confirm");
    if let Some(response) =
        approve_without_asking(&target, &headers, transaction, &view, confirm_account).await
    {
        return response;
    }
    consent_view_page(&target, transaction, view, false).await
}

/// The consent page, arriving with what it asks about and its theme. With
/// `confirm_account` it only asks whether to continue as the signed-in person.
async fn consent_view_page(
    engine: &OAuthEngine,
    transaction: &str,
    view: Value,
    confirm_account: bool,
) -> Response {
    let theme = super::theme::portal_theme(engine, Some(transaction.to_owned())).await;
    let callback = view
        .get("redirectUri")
        .and_then(Value::as_str)
        .map(str::to_owned);
    super::assets::page(
        engine,
        callback.as_deref(),
        Some(serde_json::json!({
            "consent": view,
            "theme": theme,
            "confirmAccount": confirm_account
        })),
    )
}

/// Answers a browser whose sign-in page can no longer continue `transaction`.
/// An authorization whose request is still kept can start again in this
/// browser; a device sign-in starts again on the device; anything else gets
/// the failure page for `code`.
pub(super) async fn lapsed(engine: &OAuthEngine, transaction: &str, code: ErrorCode) -> Response {
    if code == ErrorCode::ServerError {
        return error(code);
    }
    let store = engine.server.store().clone();
    let id = transaction.to_owned();
    match blocking(move || store.lapsed_authorization(&id)).await {
        Ok(Some(super::portal::ConsentRequest::Authorization(pairs))) => {
            let restart = url::form_urlencoded::Serializer::new(String::new())
                .extend_pairs(&pairs)
                .finish();
            failure_page(
                engine,
                StatusCode::BAD_REQUEST,
                "Start the sign-in again",
                "This sign-in link has expired or was opened in another browser.",
                Some(("Start again", &format!("/authorize?{restart}"))),
            )
            .await
        }
        Ok(Some(super::portal::ConsentRequest::Device { .. })) => {
            device_code_invalid(engine, None).await
        }
        _ => error(code),
    }
}

/// A web app signs in without a consent page when everything it asks for that
/// the person can have is already settled: allowed without asking for a
/// registered app, or answered before at the same `grants` wording. Every
/// answer is remembered, so a remembered decline stays declined without the
/// page, unless the app asks again (`prompt=consent`), as it does when the
/// person uses what they declined. Optional access the person can't have is
/// not offered, so it never asks. An administrator who allowed administration
/// without asking already confirmed it. When the person lacks something the
/// app requires, the page explains. Native and Device Code sign-ins always ask.
/// With `confirm_account`, set when the sign-in found someone already signed in
/// to the Portal, it always answers with a page asking whether to continue as
/// them or switch accounts—matching the device flow so a browser with an active
/// Portal session never silently re-enters an app without confirming who is
/// signing in.
async fn approve_without_asking(
    engine: &OAuthEngine,
    headers: &HeaderMap,
    transaction: &str,
    view: &Value,
    confirm_account: bool,
) -> Option<Response> {
    if view.get("browser") != Some(&Value::Bool(true)) || !view.get("deviceUserCode")?.is_null() {
        return None;
    }
    let client = view.get("clientId")?.as_str()?.to_owned();
    let store = engine.server.store().clone();
    let implied = blocking(move || {
        store
            .authority
            .read(|connection| super::super::lifecycle::implied_capabilities(connection, &client))
    })
    .await
    .ok()?;
    // An app that asks for nothing still learns who signed in, so only a
    // registered web app may do that without asking.
    let registered = implied.is_some();
    let implied = implied.unwrap_or_default();
    let (mut approved, mut reused, mut declined) = (Vec::new(), Vec::new(), false);
    for capability in view.get("capabilities")?.as_array()? {
        let id = capability.get("capabilityId")?.as_str()?;
        let flag = |name: &str| capability.get(name).and_then(Value::as_bool) == Some(true);
        if !flag("available") {
            // Unavailable optional access is left out of the view, so this
            // is required access the person lacks.
            return None;
        }
        if implied.iter().any(|held| held == id) {
            approved.push(id.to_owned());
        } else if flag("remembered") {
            approved.push(id.to_owned());
            reused.push(id.to_owned());
        } else if flag("declined") {
            declined = true;
        } else {
            return None;
        }
    }
    if approved.is_empty() && !registered {
        return None;
    }
    let cookie = portal_cookie(headers, "__Host-trellis-portal")?;
    let csrf = portal_cookie(headers, "__Host-trellis-portal-csrf")?;
    let now = crate::clock::unix_now();
    let (login, flow) = login_and_flow(engine, cookie, csrf, transaction, now)
        .await
        .ok()?;
    // An app asking again about what was declined gets the page.
    if declined {
        if let super::portal::ConsentRequest::Authorization(pairs) = &flow.request {
            if pairs.iter().any(|(key, value)| {
                key == "prompt" && value.split(' ').any(|prompt| prompt == "consent")
            }) {
                return None;
            }
        }
    }
    if confirm_account {
        return Some(consent_view_page(engine, transaction, view.clone(), true).await);
    }
    let presentation = flow.presentation.clone()?;
    let validated = engine.consent_intent(&flow.request).await.ok()?;
    // Nothing new is decided here, so nothing is remembered. Administration
    // reaches the app only where an administrator allowed it without asking.
    Some(
        complete_approval(
            engine,
            transaction,
            login,
            flow,
            validated,
            presentation,
            approved,
            reused,
            false,
            false,
        )
        .await,
    )
}

async fn consent(
    State(engine): State<Arc<OAuthEngine>>,
    headers: HeaderMap,
    Path(transaction): Path<String>,
) -> Response {
    let target = engine.resolve_transaction_engine(&transaction).await;
    match consent_data(&target, &headers, &transaction).await {
        Ok(body) => {
            let mut response = Json(body).into_response();
            response
                .headers_mut()
                .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
            response
        }
        Err(code) => error(code),
    }
}

/// Authenticate the portal login and load its pending authorization flow.
pub(super) async fn login_and_flow(
    engine: &OAuthEngine,
    cookie: String,
    csrf: String,
    transaction: &str,
    now: i64,
) -> Result<
    (
        super::portal::PortalLogin,
        super::portal::PortalAuthorization,
    ),
    ErrorCode,
> {
    let store = engine.server.store().clone();
    let portal_authority = Arc::clone(engine.portal_authority());
    let transaction = transaction.to_owned();
    blocking(move || {
        let login = portal_authority
            .portal_login(&cookie, &csrf, now)
            .map_err(|cause| denied_or_failed("could not read the Portal login", cause))?;
        let flow = store
            .authorization(&transaction, &login.session_id, now)
            .map_err(|_| ErrorCode::InvalidRequest)?;
        Ok((login, flow))
    })
    .await
}

async fn consent_data(
    engine: &OAuthEngine,
    headers: &HeaderMap,
    transaction: &str,
) -> Result<Value, ErrorCode> {
    let Some(cookie) = portal_cookie(headers, "__Host-trellis-portal") else {
        return Err(ErrorCode::AccessDenied);
    };
    let Some(csrf) = portal_cookie(headers, "__Host-trellis-portal-csrf") else {
        return Err(ErrorCode::AccessDenied);
    };
    let now = crate::clock::unix_now();
    let (login, flow) = login_and_flow(engine, cookie, csrf, transaction, now).await?;
    if !flow.request.consentable() {
        return Err(ErrorCode::InvalidRequest);
    }
    let store = engine.server.store().clone();
    let portal_authority = Arc::clone(engine.portal_authority());
    let is_tenant_cell = engine.is_tenant_cell();
    let transaction = transaction.to_owned();
    let validated = match engine.consent_intent(&flow.request).await {
        Ok(request) => request,
        Err(response) => return Err(response.error),
    };
    let requested = match super::RequestedAuthority::parse(&validated.authorization_details) {
        Ok(details) => details,
        Err(response) => return Err(response.error),
    };
    let client = match engine.server.store().get_client(&validated.client_id).await {
        Ok(Some(client)) => client,
        _ => return Err(ErrorCode::InvalidClient),
    };
    let result = blocking(move || {
        if is_tenant_cell {
            store.authority.sync_user_from(
                &portal_authority,
                &login.principal_id,
                Some(&login.login_session_id),
            )?;
        }
        let signed_in = portal_authority
            .read(|connection| signed_in_as(connection, &login.principal_id))?;
        let tenant_title: Option<String> = if is_tenant_cell {
            portal_authority
                .read(|connection| {
                    connection
                        .query_row(
                            "SELECT title FROM auth_tenants \
                             WHERE instance_id = ?1 AND kind = 'workspace' AND tenant_id != 'default'",
                            [&store.authority.settings.instance_id],
                            |row| row.get::<_, String>(0),
                        )
                        .optional()
                        .map_err(super::super::AuthError::from)
                })
                .ok()
                .flatten()
        } else {
            None
        };
        store.authority.transaction(|connection| {
            let entitled = super::super::policy::entitlements(
                connection,
                &login.principal_id,
                Some(&login.login_session_id),
                now,
            )?;
            let registered: bool = connection.query_row(
                "SELECT EXISTS(SELECT 1 FROM auth_oauth_clients \
                WHERE client_id=?1 AND state='active')",
                [validated.client_id.as_str()],
                |row| row.get(0),
            )?;
            let administration = store.authority.settings.administration;
            let kind: String = connection.query_row(
                "SELECT kind FROM auth_oauth_clients \
            WHERE client_id=?1 AND state='active' \
            UNION ALL SELECT kind \
            FROM auth_cimd_clients \
            WHERE client_id=?1 AND NOT EXISTS(SELECT 1 \
            FROM auth_oauth_clients \
            WHERE client_id=?1)",
                [validated.client_id.as_str()],
                |row| row.get(0),
            )?;
            let browser = kind == "browser";
            let binding = if kind == "native" {
                validated.dpop_jkt.clone()
            } else {
                url::Url::parse(
                    validated
                        .redirect_uri
                        .as_deref()
                        .ok_or(super::super::AuthError::Denied)?,
                )
                .map_err(|_| super::super::AuthError::Denied)?
                .origin()
                .ascii_serialization()
            };
            let mut api_titles = std::collections::BTreeMap::new();
            let mut capabilities = Vec::new();
            let mut meanings = std::collections::BTreeMap::new();
            let mut api_generations = std::collections::BTreeMap::new();
            for capability in requested
                .capabilities
                .required
                .iter()
                .chain(&requested.capabilities.optional)
            {
                let meaning = match super::super::policy::capability(connection, capability) {
                    Ok(value) => Some(value),
                    Err(super::super::AuthError::NotFound(_)) => None,
                    Err(error) => return Err(error),
                };
                meanings.insert(capability.clone(), meaning);
                let api: Option<(String, u64)> = connection
                    .query_row(
                        "SELECT a.api_id,a.generation \
                    FROM auth_capability_identities c \
                    JOIN auth_accepted_apis a ON a.api_id=c.api_id \
                    WHERE c.capability_id=?1 \
                    AND c.state='active'",
                        [capability],
                        |row| Ok((row.get(0)?, row.get(1)?)),
                    )
                    .optional()?;
                if let Some((api, generation)) = api {
                    api_generations.insert(api, generation);
                }
                let metadata: Option<(String, String, String, String)> = connection
                    .query_row(
                        "SELECT title,description,grants,api_id \
                        FROM auth_capability_identities \
                        WHERE capability_id=?1 AND state='active'",
                        [capability],
                        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
                    )
                    .optional()?;
                let (title, description, grants, api_id) = metadata.unwrap_or_else(|| {
                    (
                        capability.clone(),
                        "This capability is not installed.".into(),
                        String::new(),
                        String::new(),
                    )
                });
                // The page heads each API's choices with the API's own title.
                let api_title = match api_titles.get(&api_id) {
                    Some(title) => Option::clone(title),
                    None => {
                        let title = match super::super::rpc_deployments::accepted_api(
                            connection, &api_id,
                        ) {
                            Ok(api) => Some(api.title),
                            Err(super::super::AuthError::NotFound(_)) => None,
                            Err(error) => return Err(error),
                        };
                        api_titles.insert(api_id.clone(), title.clone());
                        title
                    }
                };
                // A group is shown with the capabilities it stands for.
                let members = super::super::policy::current_members(connection, capability)?
                    .map(|members| {
                        members
                            .iter()
                            .map(|member| {
                                let title: String = connection.query_row(
                                    "SELECT title FROM auth_capability_identities \
                                    WHERE capability_id=?1 AND state='active'",
                                    [member],
                                    |row| row.get(0),
                                )?;
                                Ok(serde_json::json!({"capabilityId": member, "title": title}))
                            })
                            .collect::<Result<Vec<_>, super::super::AuthError>>()
                    })
                    .transpose()?;
                // The person's last answer at this `grants` wording, if any.
                let answer: Option<String> = connection
                    .query_row(
                        "SELECT d.decision \
                        FROM auth_remembered_consent d \
                        JOIN auth_capability_identities c ON c.capability_id=d.capability_id \
                        AND c.identity_generation=d.capability_generation \
                        AND c.consent_revision=d.consent_revision \
                        WHERE d.principal_id=?1 \
                        AND d.binding_kind=?2 \
                        AND d.binding_value=?3 \
                        AND d.client_id=?4 AND d.capability_id=?5 \
                        AND c.state='active' \
                        AND (d.expires_at IS NULL \
                        OR d.expires_at>?6)",
                        rusqlite::params![
                            login.principal_id,
                            kind,
                            binding,
                            validated.client_id.as_str(),
                            capability,
                            now
                        ],
                        |row| row.get(0),
                    )
                    .optional()?;
                let remembered = answer.as_deref() == Some("approved");
                let administrative =
                    super::super::administration::administrative(connection, capability)?;
                let required = requested.capabilities.required.contains(capability);
                // An unregistered app never receives administration.
                let available =
                    super::super::policy::covers(connection, &entitled, capability, required)?
                        && (!administrative
                            || registered
                            || !administration.registered_clients_only);
                // Optional access this person can't be granted is simply not
                // offered. Missing required access stays, so the page explains.
                if !required && !available {
                    continue;
                }
                let declined = answer.as_deref() == Some("declined") && !required;
                // Required access has no choice. Optional access starts
                // selected unless the person declined it before,
                // administration included. Approving administration is never
                // remembered and still takes its own confirmation.
                let selected = required || (available && !declined);
                capabilities.push(serde_json::json!({
                    "capabilityId":capability,
                    "apiId":api_id,
                    "apiTitle":api_title,
                    "title":title,
                    "description":description,
                    "grants":grants,
                    "kind": if members.is_some() { "group" } else { "capability" },
                    "members":members,
                    "administrative":administrative,
                    "required":required,
                    "available":available,
                    "remembered":remembered && available,
                    "declined":declined,
                    "selected":selected
                }));
            }
            let presentation_id = trellis_protocol::model::IdKind::ConsentPresentation.generate();
            let presentation = super::portal::ConsentPresentation {
                id: presentation_id.clone(),
                principal_id: login.principal_id.clone(),
                login_session_id: login.login_session_id.clone(),
                client_id: validated.client_id.as_str().into(),
                binding_kind: kind,
                binding_value: binding,
                selection: requested.capabilities.clone(),
                capabilities: meanings,
                api_generations,
                lookup_hash: String::new(),
                sealed_digest: String::new(),
            };
            store
                .present_authorization(connection, &transaction, &flow, presentation, now)
                .map_err(|_| super::super::AuthError::Unavailable)?;
            Ok(serde_json::json!({
                "transaction":transaction,
                "presentationId":presentation_id,
                "clientId":validated.client_id.as_str(),
                "clientName":client.name,
                "registered":registered,
                "name":signed_in["name"],
                "username":signed_in["username"],
                "email":signed_in["email"],
                "redirectUri":validated.redirect_uri,
                "deviceUserCode":validated.device_user_code,
                "deviceRequestedAt":validated.device_requested.as_ref().map(|(at, _, _)| at),
                "deviceRequestedFrom":validated.device_requested.as_ref().and_then(|(_, from, _)| from.as_deref()),
                "browser":browser,
                "capabilities":capabilities,
                "confirmAdministration":administration.confirm_on_consent,
                "tenantTitle":tenant_title
            }))
        })
    })
    .await;
    result.map_err(|cause| failed("could not present the consent", cause))
}

/// Who is signed in, as people know themselves: `name` (their display name,
/// when it is more than their username), `username` and `email`, never their
/// principal ID, which is only the last fallback for a name.
pub(super) fn signed_in_as(
    connection: &super::super::sqlite::Connection,
    principal: &str,
) -> Result<Value, super::super::AuthError> {
    let username: Option<String> = connection
        .query_row(
            "SELECT normalized_username FROM auth_local_credentials WHERE principal_id=?1",
            [principal],
            |row| row.get(0),
        )
        .optional()?;
    let profile = super::super::profiles::read(connection, principal)?;
    let name = Some(profile.display_name)
        .filter(|name| name != principal && Some(name) != username.as_ref());
    Ok(serde_json::json!({"name": name, "username": username, "email": profile.email}))
}

async fn approve(
    State(engine): State<Arc<OAuthEngine>>,
    headers: HeaderMap,
    Form(pairs): Form<Vec<(String, String)>>,
) -> Response {
    if !portal_origin(&engine, &headers) {
        return error(ErrorCode::InvalidRequest);
    }
    let Some(cookie) = portal_cookie(&headers, "__Host-trellis-portal") else {
        return error(ErrorCode::AccessDenied);
    };
    let mut approved = Vec::new();
    let mut controls = Vec::new();
    for (name, value) in pairs {
        match name.as_str() {
            "approved" => {
                if approved.contains(&value) {
                    return error(ErrorCode::InvalidRequest);
                }
                approved.push(value);
            }
            _ => controls.push((name, value)),
        }
    }
    let form = match fields(controls) {
        Ok(form) => form,
        Err(response) => return error(response.error),
    };
    let (Some(csrf), Some(transaction), Some(decision)) = (
        form.get("csrf"),
        form.get("transaction"),
        form.get("decision"),
    ) else {
        return error(ErrorCode::InvalidRequest);
    };
    if !["approve", "deny"].contains(&decision.as_str())
        || trellis_protocol::model::parse_id(
            transaction,
            &[trellis_protocol::model::IdKind::OauthTransaction],
        )
        .is_err()
    {
        return error(ErrorCode::InvalidRequest);
    }
    let now = crate::clock::unix_now();
    let engine = engine.resolve_transaction_engine(transaction).await;
    let (login, flow) =
        match login_and_flow(&engine, cookie.clone(), csrf.clone(), transaction, now).await {
            Ok(found) => found,
            Err(code) => return error(code),
        };
    // A device is approved or refused here only once its code was entered and
    // the person confirmed it; until then the device page owns the decision.
    if !flow.request.consentable() {
        return error(ErrorCode::InvalidRequest);
    }
    let validated = match engine.consent_intent(&flow.request).await {
        Ok(request) => request,
        Err(response) => return error(response.error),
    };
    if decision == "deny" {
        let store = engine.server.store().clone();
        let (transaction, session) = (transaction.clone(), login.session_id.clone());
        if blocking(move || store.take_authorization(&transaction, &session, now))
            .await
            .is_err()
        {
            return error(ErrorCode::InvalidRequest);
        }
        return match &flow.request {
            super::portal::ConsentRequest::Authorization(pairs) => {
                let request = AuthorizationRequest::from_pairs(
                    pairs
                        .iter()
                        .map(|(key, value)| (key.as_str(), value.as_str())),
                );
                match engine.server.validate_authorization_request(&request).await {
                    Ok(validated) => Redirect::to(&validated.denied().location()).into_response(),
                    Err(response) => authorization_error(response),
                }
            }
            super::portal::ConsentRequest::Device { device_code, .. } => {
                let Some(device_code) = device_code else {
                    return error(ErrorCode::InvalidRequest);
                };
                let device = match engine.server.store().get_device_grant(device_code).await {
                    Ok(Some(device)) => device,
                    _ => return error(ErrorCode::InvalidRequest),
                };
                match engine.server.deny_device(&device.user_code).await {
                    Ok(()) => Redirect::to("/device/complete?decision=denied").into_response(),
                    Err(_) => error(ErrorCode::InvalidRequest),
                }
            }
        };
    }
    let Some(presentation) = flow
        .presentation
        .clone()
        .filter(|presentation| form.get("presentation") == Some(&presentation.id))
    else {
        return Redirect::to(&format!(
            "/consent?transaction={transaction}&error=consent_changed"
        ))
        .into_response();
    };
    let administration_confirmed = match form.get("confirm_administration").map(String::as_str) {
        Some("true") => true,
        None => false,
        _ => return error(ErrorCode::InvalidRequest),
    };
    // Every answer given here is remembered: what the person approved and
    // what they left unselected alike.
    complete_approval(
        &engine,
        transaction,
        login,
        flow,
        validated,
        presentation,
        approved,
        Vec::new(),
        true,
        administration_confirmed,
    )
    .await
}

/// Records an approval of `presentation` and returns the response that
/// finishes the authorization: back to the app, or the device's result page.
#[allow(clippy::too_many_arguments)]
async fn complete_approval(
    engine: &OAuthEngine,
    transaction: &str,
    login: super::portal::PortalLogin,
    flow: super::portal::PortalAuthorization,
    validated: super::portal::ConsentIntent,
    presentation: super::portal::ConsentPresentation,
    approved: Vec<String>,
    reused_remembered: Vec<String>,
    remember: bool,
    administration_confirmed: bool,
) -> Response {
    let requested = match super::RequestedAuthority::parse(&validated.authorization_details) {
        Ok(request) => request,
        Err(_) => return error(ErrorCode::InvalidRequest),
    };
    let client_kind = {
        let store = engine.server.store().clone();
        let client = validated.client_id.as_str().to_owned();
        let kind = blocking(move || {
            store.authority.read(|connection| {
                Ok(connection.query_row(
                    "SELECT kind FROM auth_oauth_clients \
                    WHERE client_id=?1 AND state='active' \
                    UNION ALL SELECT kind \
                    FROM auth_cimd_clients \
                    WHERE client_id=?1 AND NOT EXISTS(SELECT 1 \
                    FROM auth_oauth_clients \
                    WHERE client_id=?1)",
                    [&client],
                    |row| row.get::<_, String>(0),
                )?)
            })
        })
        .await;
        match kind {
            Ok(kind) => kind,
            Err(_) => return error(ErrorCode::UnauthorizedClient),
        }
    };
    let jkt = validated.dpop_jkt;
    let binding = if client_kind == "browser" {
        match validated
            .redirect_uri
            .as_deref()
            .and_then(|uri| url::Url::parse(uri).ok())
        {
            Some(uri) => uri.origin().ascii_serialization(),
            None => return error(ErrorCode::InvalidRequest),
        }
    } else {
        jkt.clone()
    };
    let declined = requested
        .capabilities
        .optional
        .iter()
        .filter(|capability| !approved.contains(capability))
        .cloned()
        .collect();
    let approval = super::super::GrantApproval {
        presentation: Some(presentation.clone()),
        principal_id: login.principal_id.clone(),
        login_session_id: login.login_session_id,
        client_id: validated.client_id.as_str().into(),
        binding_kind: client_kind,
        binding_value: binding,
        durable_dpop_jkt: jkt,
        public_jwk: flow.public_jwk,
        selection: requested.capabilities,
        approved,
        reused_remembered,
        declined,
        administration_confirmed,
        remember,
        remember_until: None,
        expires_at: login.expires_at,
        extends: match &flow.request {
            super::portal::ConsentRequest::Authorization(pairs) => pairs
                .iter()
                .find(|(key, _)| key == "trellis_grant")
                .map(|(_, grant)| grant.clone()),
            super::portal::ConsentRequest::Device { .. } => None,
        },
    };
    let digest = match super::super::sqlite::digest(&approval) {
        Ok(digest) => digest,
        Err(cause) => return error(failed("could not digest the consent decision", cause)),
    };
    let identity = super::super::Mutation {
        actor: login.principal_id,
        request_id: presentation.id.clone(),
        request_digest: digest,
        session: None,
    };
    match flow.request {
        super::portal::ConsentRequest::Authorization(pairs) => {
            let request = AuthorizationRequest::from_pairs(
                pairs
                    .iter()
                    .map(|(key, value)| (key.as_str(), value.as_str())),
            );
            match engine.approve(&request, &identity, &approval).await {
                Ok(response) => Redirect::to(
                    &response.location(validated.redirect_uri.as_deref().unwrap_or_default()),
                )
                .into_response(),
                Err(super::portal::ApprovalError::ConsentChanged) => Redirect::to(&format!(
                    "/consent?transaction={transaction}&error=consent_changed"
                ))
                .into_response(),
                Err(super::portal::ApprovalError::Protocol(response)) => error(response.error),
            }
        }
        super::portal::ConsentRequest::Device { device_code, .. } => {
            let Some(device_code) = device_code else {
                return error(ErrorCode::InvalidRequest);
            };
            let device = match engine.server.store().get_device_grant(&device_code).await {
                Ok(Some(device)) => device,
                _ => return error(ErrorCode::InvalidRequest),
            };
            match engine
                .approve_device(&device.user_code, &identity, &approval)
                .await
            {
                Ok(()) => Redirect::to("/device/complete?decision=approved").into_response(),
                Err(super::portal::ApprovalError::ConsentChanged) => Redirect::to(&format!(
                    "/consent?transaction={transaction}&error=consent_changed"
                ))
                .into_response(),
                Err(super::portal::ApprovalError::Protocol(response)) => error(response.error),
            }
        }
    }
}

pub(super) fn portal_cookie(headers: &HeaderMap, cookie_name: &str) -> Option<String> {
    let mut found = None;
    for line in headers.get_all(header::COOKIE) {
        for part in line.to_str().ok()?.split(';') {
            let Some((name, value)) = part.trim().split_once('=') else {
                continue;
            };
            if name == cookie_name {
                if found.is_some() || value.len() != 43 {
                    return None;
                }
                found = Some(value.to_owned());
            }
        }
    }
    found
}

pub(super) fn cookie_response(
    cookie: &str,
    csrf: Option<&str>,
    max_age: u32,
    mut response: Response,
) -> Response {
    let bearer = format!(
        "__Host-trellis-portal={cookie}; Path=/; Secure; HttpOnly; SameSite=Lax; Max-Age={max_age}"
    );
    let Ok(bearer) = HeaderValue::from_str(&bearer) else {
        return error(failed(
            "could not set the Portal cookie",
            "it is not a header value",
        ));
    };
    response.headers_mut().append(header::SET_COOKIE, bearer);
    if let Some(csrf) = csrf {
        let csrf = format!(
            "__Host-trellis-portal-csrf={csrf}; Path=/; Secure; SameSite=Lax; Max-Age={max_age}"
        );
        let Ok(csrf) = HeaderValue::from_str(&csrf) else {
            return error(failed(
                "could not set the Portal CSRF cookie",
                "it is not a header value",
            ));
        };
        response.headers_mut().append(header::SET_COOKIE, csrf);
    }
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
        .headers_mut()
        .insert(header::PRAGMA, HeaderValue::from_static("no-cache"));
    response
}

async fn portal_session(State(engine): State<Arc<OAuthEngine>>, headers: HeaderMap) -> Response {
    if !portal_origin(&engine, &headers) {
        return error(ErrorCode::InvalidRequest);
    }
    let now = crate::clock::unix_now();
    let authority = engine.server.store().authority.clone();
    match blocking(move || authority.create_portal_session(now)).await {
        Ok(session) => cookie_response(
            &session.cookie,
            Some(&session.csrf),
            600,
            Json(serde_json::json!({"sessionId":session.session_id})).into_response(),
        ),
        Err(cause) => error(failed("could not open a Portal session", cause)),
    }
}

async fn portal_login(
    State(engine): State<Arc<OAuthEngine>>,
    headers: HeaderMap,
    Form(pairs): Form<Vec<(String, String)>>,
) -> Response {
    if !portal_origin(&engine, &headers) {
        return error(ErrorCode::InvalidRequest);
    }
    let Some(cookie) = portal_cookie(&headers, "__Host-trellis-portal") else {
        return error(ErrorCode::AccessDenied);
    };
    let form = match fields(pairs) {
        Ok(form) => form,
        Err(response) => return error(response.error),
    };
    let (Some(csrf), Some(username), Some(password), Some(request_id)) = (
        form.get("csrf"),
        form.get("username"),
        form.get("password"),
        form.get("request_id"),
    ) else {
        return error(ErrorCode::InvalidRequest);
    };
    // The Portal names the sign-in by its OAuth transaction; a sign-in of
    // its own names its request.
    if trellis_protocol::model::parse_id(
        request_id,
        &[
            trellis_protocol::model::IdKind::OauthTransaction,
            trellis_protocol::model::IdKind::Request,
        ],
    )
    .is_err()
    {
        return error(ErrorCode::InvalidRequest);
    }
    let mut replacement = [0u8; 32];
    if let Err(cause) = getrandom::fill(&mut replacement) {
        return error(failed("could not make a Portal login cookie", cause));
    }
    let replacement = URL_SAFE_NO_PAD.encode(replacement);
    let (csrf, username, password, request_id) = (
        csrf.clone(),
        username.clone(),
        password.clone(),
        request_id.clone(),
    );
    let csrf_cookie = csrf.clone();
    let transaction = request_id.clone();
    let html = headers
        .get(header::ACCEPT)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| {
            value
                .split(',')
                .any(|part| part.split(';').next().map(str::trim) == Some("text/html"))
        });
    let lifetime = engine
        .server
        .store()
        .authority
        .settings
        .login_lifetime_seconds;
    let authority = engine.server.store().authority.clone();
    let new_cookie = replacement.clone();
    let result = blocking(move || {
        let now = crate::clock::unix_now();
        authority.portal_local_login(
            &cookie,
            &csrf,
            &new_cookie,
            (&username, &password),
            &request_id,
            now,
        )
    })
    .await;
    match result {
        Ok(login) => {
            let response = if html {
                Redirect::to(&format!("/consent?transaction={transaction}")).into_response()
            } else {
                Json(serde_json::json!({"sessionId":login.session_id})).into_response()
            };
            cookie_response(&replacement, Some(&csrf_cookie), lifetime, response)
        }
        Err(super::super::AuthError::Denied) if html => Redirect::to(&format!(
            "/login?transaction={transaction}&error=login_failed"
        ))
        .into_response(),
        Err(super::super::AuthError::Denied) => error(ErrorCode::AccessDenied),
        Err(cause) => {
            let code = failed("could not sign in", cause);
            match crate::http_failure::reference("server_error") {
                // The sign-in page names the reference.
                Some(reference) if html => Redirect::to(&format!(
                    "/login?transaction={transaction}&error=unavailable&reference={reference}"
                ))
                .into_response(),
                _ => error(code),
            }
        }
    }
}

/// Creates someone's own local account and signs them in, when the app they are
/// signing in to and the installation both allow it. The app comes from the
/// server's record of the transaction, never from the form.
async fn portal_sign_up(
    State(engine): State<Arc<OAuthEngine>>,
    headers: HeaderMap,
    Form(pairs): Form<Vec<(String, String)>>,
) -> Response {
    if !portal_origin(&engine, &headers) {
        return error(ErrorCode::InvalidRequest);
    }
    let Some(cookie) = portal_cookie(&headers, "__Host-trellis-portal") else {
        return error(ErrorCode::AccessDenied);
    };
    let form = match fields(pairs) {
        Ok(form) => form,
        Err(response) => return error(response.error),
    };
    let (Some(csrf), Some(transaction), Some(username), Some(password), Some(name)) = (
        form.get("csrf").cloned(),
        form.get("request_id").cloned(),
        form.get("username").cloned(),
        form.get("password").cloned(),
        form.get("name").cloned(),
    ) else {
        return error(ErrorCode::InvalidRequest);
    };
    if trellis_protocol::model::parse_id(
        &transaction,
        &[trellis_protocol::model::IdKind::OauthTransaction],
    )
    .is_err()
    {
        return error(ErrorCode::InvalidRequest);
    }
    let account = super::portal::LocalSignUp {
        username,
        password,
        name,
        email: form.get("email").cloned().unwrap_or_default(),
    };
    let mut replacement = [0u8; 32];
    if let Err(cause) = getrandom::fill(&mut replacement) {
        return error(failed("could not make a Portal login cookie", cause));
    }
    let replacement = URL_SAFE_NO_PAD.encode(replacement);
    let new_cookie = replacement.clone();
    let lifetime = engine
        .server
        .store()
        .authority
        .settings
        .login_lifetime_seconds;
    let (login_csrf, login_transaction) = (csrf.clone(), transaction.clone());
    let target = engine.resolve_transaction_engine(&transaction).await;
    let portal_authority = Arc::clone(target.portal_authority());
    let result = super::with_store(&target, move |store| {
        let now = crate::clock::unix_now();
        if !store
            .authorization_sign_up(&login_transaction, now)?
            .password
        {
            return Err(super::super::AuthError::Denied);
        }
        // A Device Code sign-in learns its app only from the code, so it
        // records the account it is creating before creating it, for the
        // code step to check.
        let principal = IdKind::User.generate();
        let session = portal_authority.portal_session_identity(&cookie, &login_csrf, now)?;
        store
            .note_device_sign_up(
                &login_transaction,
                &session,
                super::portal::DeviceSignUp {
                    principal_id: principal.clone(),
                    method: super::portal::SignUpMethod::Password,
                },
                now,
            )
            .map_err(|_| super::super::AuthError::Unavailable)?;
        portal_authority.portal_local_sign_up(&cookie, &login_csrf, &account, &principal, now)?;
        portal_authority.portal_local_login(
            &cookie,
            &login_csrf,
            &new_cookie,
            (&account.username, &account.password),
            &login_transaction,
            now,
        )
    })
    .await;
    let problem = match result {
        Ok(_) => {
            let response = Redirect::to(&format!("/consent?transaction={transaction}"));
            return cookie_response(
                &replacement,
                Some(&csrf),
                lifetime,
                response.into_response(),
            );
        }
        Err(super::super::AuthError::Conflict(_)) => "sign_up_taken",
        Err(super::super::AuthError::Invalid(_)) => "sign_up_invalid",
        Err(super::super::AuthError::Denied) => "sign_up_failed",
        Err(cause) => {
            crate::http_failure::record("could not create the account", cause);
            let reference = crate::http_failure::reference("server_error").unwrap_or_default();
            return Redirect::to(&format!(
                "/login?transaction={transaction}&sign_up=1&error=unavailable&reference={reference}"
            ))
            .into_response();
        }
    };
    Redirect::to(&format!(
        "/login?transaction={transaction}&sign_up=1&error={problem}"
    ))
    .into_response()
}

async fn portal_logout(
    State(engine): State<Arc<OAuthEngine>>,
    headers: HeaderMap,
    Form(pairs): Form<Vec<(String, String)>>,
) -> Response {
    if !portal_origin(&engine, &headers) {
        return error(ErrorCode::InvalidRequest);
    }
    let Some(cookie) = portal_cookie(&headers, "__Host-trellis-portal") else {
        return error(ErrorCode::AccessDenied);
    };
    let form = match fields(pairs) {
        Ok(form) => form,
        Err(response) => return error(response.error),
    };
    let (Some(csrf), Some(request_id)) = (form.get("csrf"), form.get("request_id")) else {
        return error(ErrorCode::InvalidRequest);
    };
    if trellis_protocol::model::parse_id(request_id, &[trellis_protocol::model::IdKind::Request])
        .is_err()
    {
        return error(ErrorCode::InvalidRequest);
    }
    let now = crate::clock::unix_now();
    let authority = engine.server.store().authority.clone();
    let (csrf, request_id) = (csrf.clone(), request_id.clone());
    let logged_out = blocking(move || {
        // Only a login that is gone is answered `access_denied`, which the
        // Portal takes as signed out. A login the server failed to end stays
        // valid, so the sign-out reports the failure and can be retried. A
        // login that is still there, sent without its CSRF token, is refused
        // as an invalid request: it was not ended.
        let login = authority
            .portal_login(&cookie, &csrf, now)
            .map_err(|cause| match cause {
                super::super::AuthError::Denied => {
                    match authority.portal_cookie_signed_in(&cookie, now) {
                        Ok(false) => ErrorCode::AccessDenied,
                        Ok(true) => ErrorCode::InvalidRequest,
                        Err(cause) => failed("could not read the Portal login", cause),
                    }
                }
                cause => failed("could not read the Portal login", cause),
            })?;
        let identity = super::super::Mutation {
            actor: login.principal_id.clone(),
            request_id,
            request_digest: super::super::sqlite::digest(&login.login_session_id)
                .map_err(|cause| failed("could not digest the sign-out", cause))?,
            session: None,
        };
        authority
            .portal_logout(&identity, &login, now)
            .map_err(|cause| match cause {
                super::super::AuthError::Denied => ErrorCode::AccessDenied,
                super::super::AuthError::Conflict(_) => ErrorCode::InvalidRequest,
                cause => failed("could not end the Portal login", cause),
            })?;
        Ok(login.principal_id)
    })
    .await;
    match logged_out {
        Ok(principal_id) => {
            if let Some(cells) = engine.tenant_cells() {
                cells.revoke_principal(&principal_id).await;
            }
            cookie_response("", Some(""), 0, Json(serde_json::json!({})).into_response())
        }
        Err(code) => error(code),
    }
}

/// `POST /portal/csrf`: a new CSRF cookie for this browser's live login, so
/// a browser that lost only its CSRF cookie can still sign out. Only the
/// Portal's own pages can ask (the `Origin` check, and the login cookie is
/// `SameSite=Lax`), and the token comes back only as a cookie that a page on
/// another origin cannot read. A cookie naming no live login is refused as
/// `access_denied`.
async fn portal_csrf(State(engine): State<Arc<OAuthEngine>>, headers: HeaderMap) -> Response {
    if !portal_origin(&engine, &headers) {
        return error(ErrorCode::InvalidRequest);
    }
    let Some(cookie) = portal_cookie(&headers, "__Host-trellis-portal") else {
        return error(ErrorCode::AccessDenied);
    };
    let now = crate::clock::unix_now();
    let authority = engine.server.store().authority.clone();
    let bearer = cookie.clone();
    match blocking(move || authority.portal_renew_csrf(&bearer, now)).await {
        Ok((csrf, expires_at)) => cookie_response(
            &cookie,
            Some(&csrf),
            u32::try_from(expires_at.saturating_sub(now)).unwrap_or(0),
            Json(serde_json::json!({})).into_response(),
        ),
        Err(super::super::AuthError::Denied) => error(ErrorCode::AccessDenied),
        Err(cause) => error(failed("could not renew the Portal CSRF token", cause)),
    }
}

/// "Use a different account": takes this browser's Portal session off the
/// signed-in login and sends it back to sign in for the same flow, which keeps
/// its original request. The flow is an authorization (`transaction`), a device
/// review (`review`) or an identity link (`link`). The login itself stays, so
/// what was signed in with it keeps working.
async fn switch_account(
    State(engine): State<Arc<OAuthEngine>>,
    headers: HeaderMap,
    Form(pairs): Form<Vec<(String, String)>>,
) -> Response {
    if !portal_origin(&engine, &headers) {
        return error(ErrorCode::InvalidRequest);
    }
    let Some(cookie) = portal_cookie(&headers, "__Host-trellis-portal") else {
        return error(ErrorCode::AccessDenied);
    };
    let form = match fields(pairs) {
        Ok(form) => form,
        Err(response) => return error(response.error),
    };
    let encode = |value: &str| -> String {
        url::form_urlencoded::byte_serialize(value.as_bytes()).collect()
    };
    let destination = match (
        form.get("transaction"),
        form.get("review"),
        form.get("link"),
    ) {
        (Some(transaction), None, None)
            if trellis_protocol::model::parse_id(
                transaction,
                &[trellis_protocol::model::IdKind::OauthTransaction],
            )
            .is_ok() =>
        {
            format!("/login?transaction={transaction}")
        }
        (None, Some(review), None) => {
            format!("/device-enrollment?reviewId={}", encode(review))
        }
        (None, None, Some(link)) => format!("/account/link?token={}", encode(link)),
        _ => return error(ErrorCode::InvalidRequest),
    };
    let Some(csrf) = form.get("csrf").cloned() else {
        return error(ErrorCode::InvalidRequest);
    };
    let authority = engine.server.store().authority.clone();
    let now = crate::clock::unix_now();
    let session = match blocking(move || authority.portal_switch_account(&cookie, &csrf, now)).await
    {
        Ok(session) => session,
        Err(super::super::AuthError::Denied) => return error(ErrorCode::AccessDenied),
        Err(cause) => return error(failed("could not switch the Portal account", cause)),
    };
    let mut response = cookie_response(
        &session.cookie,
        Some(&session.csrf),
        600,
        Redirect::to(&destination).into_response(),
    );
    // The OIDC provider's own session would sign the same person straight
    // back in, so the next OIDC sign-in asks it as after a sign-out.
    response.headers_mut().append(
        header::SET_COOKIE,
        HeaderValue::from_static(
            "__Host-trellis-portal-reauth=1; Path=/; Secure; HttpOnly; SameSite=Lax; \
            Max-Age=2592000",
        ),
    );
    response
}

/// The answer to a Portal step the store refused: `access_denied` when the
/// person's login, link or flow is not one that permits it, which the Portal
/// shows as such, and otherwise the server's own failure with its reference,
/// as [`failed`] gives it. A store that could not answer never reads as a
/// denial.
pub(super) fn denied_or_failed(error: &str, cause: super::super::AuthError) -> ErrorCode {
    use super::super::AuthError;
    match cause {
        AuthError::Denied
        | AuthError::DeniedNeeding(_)
        | AuthError::NotFound(_)
        | AuthError::Hidden(..)
        | AuthError::IdentityTaken
        | AuthError::Conflict(_) => ErrorCode::AccessDenied,
        cause => failed(error, cause),
    }
}

/// Records what the server could not do for the current request, and why
/// (see [`crate::http_failure::record`]), and answers `server_error`.
pub(super) fn failed(error: &str, cause: impl std::fmt::Display) -> ErrorCode {
    crate::http_failure::record(error, cause);
    ErrorCode::ServerError
}

pub(super) fn error(code: ErrorCode) -> Response {
    described_error(&oauth_as::error::ErrorResponse::new(code))
}

/// Reply with an OAuth error and its developer-facing `error_description`.
///
/// A `server_error` is the server's own failure: its description gives the
/// request's reference, which finds the request's log line (see
/// [`crate::http_failure`]). The error code stays the standard one.
pub(super) fn described_error(error: &oauth_as::error::ErrorResponse) -> Response {
    let status = StatusCode::from_u16(error.error.http_status()).unwrap_or(StatusCode::BAD_REQUEST);
    let referenced;
    let error = match error.error {
        ErrorCode::ServerError => match crate::http_failure::reference("server_error") {
            Some(reference) => {
                let mut described = error.clone();
                described.error_description = Some(
                    format!("Something went wrong on the server. Reference: {reference}").into(),
                );
                referenced = described;
                &referenced
            }
            None => error,
        },
        _ => error,
    };
    let mut response = (status, Json(error)).into_response();
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
        .headers_mut()
        .insert(header::PRAGMA, HeaderValue::from_static("no-cache"));
    response
}

fn authorization_error(response: AuthorizationError) -> Response {
    match response {
        AuthorizationError::Direct(response) => {
            let mut response = error(response.error);
            if response.status() != StatusCode::INTERNAL_SERVER_ERROR {
                *response.status_mut() = StatusCode::BAD_REQUEST;
            }
            response
        }
        AuthorizationError::Redirect(mut response) => {
            response.error.error_description = None;
            response.error.error_uri = None;
            Redirect::to(&response.location()).into_response()
        }
    }
}

pub(super) fn fields(
    pairs: Vec<(String, String)>,
) -> Result<BTreeMap<String, String>, ErrorResponse> {
    let mut fields = BTreeMap::new();
    for (name, value) in pairs {
        if fields.insert(name, value).is_some() {
            return Err(ErrorResponse::new(ErrorCode::InvalidRequest));
        }
    }
    if fields.contains_key("client_secret")
        || fields.contains_key("client_assertion")
        || fields.contains_key("client_assertion_type")
    {
        return Err(ErrorResponse::new(ErrorCode::InvalidClient));
    }
    Ok(fields)
}

async fn token(
    State(engine): State<Arc<OAuthEngine>>,
    headers: HeaderMap,
    Form(pairs): Form<Vec<(String, String)>>,
) -> Response {
    if headers.contains_key(header::AUTHORIZATION)
        || headers.get_all("dpop").iter().count() != 1
        || headers.get_all(header::ORIGIN).iter().count() > 1
    {
        return error(ErrorCode::InvalidRequest);
    }
    let Ok(proof) = headers["dpop"].to_str().map(str::to_owned) else {
        return error(ErrorCode::InvalidDpopProof);
    };
    let fields = match fields(pairs) {
        Ok(fields) => fields,
        Err(response) => return error(response.error),
    };
    let Some(client) = fields.get("client_id") else {
        return error(ErrorCode::InvalidClient);
    };
    let client_id = ClientId::new(client);
    let (Some(runtime), Some(nkey)) = (
        fields.get("trellis_runtime_id"),
        fields.get("trellis_session_nkey"),
    ) else {
        return error(ErrorCode::InvalidRequest);
    };
    let request = match fields.get("grant_type").map(String::as_str) {
        Some("authorization_code") => {
            let Some(code) = fields.get("code") else {
                return error(ErrorCode::InvalidRequest);
            };
            TokenRequest::AuthorizationCode {
                client_id,
                client_secret: None,
                code: code.clone(),
                redirect_uri: fields.get("redirect_uri").cloned(),
                code_verifier: fields.get("code_verifier").cloned(),
            }
        }
        Some("refresh_token") => {
            let Some(token) = fields.get("refresh_token") else {
                return error(ErrorCode::InvalidRequest);
            };
            TokenRequest::RefreshToken {
                client_id,
                client_secret: None,
                refresh_token: token.clone(),
                scope: None,
            }
        }
        Some("urn:ietf:params:oauth:grant-type:device_code") => {
            let Some(code) = fields.get("device_code") else {
                return error(ErrorCode::InvalidRequest);
            };
            TokenRequest::DeviceCode {
                client_id,
                client_secret: None,
                device_code: code.clone(),
            }
        }
        _ => return error(ErrorCode::UnsupportedGrantType),
    };
    let origin = headers
        .get(header::ORIGIN)
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);
    if let Some(origin) = &origin {
        let client = match engine
            .server
            .store()
            .get_client(&ClientId::new(client))
            .await
        {
            Ok(Some(client)) => client,
            _ => return error(ErrorCode::InvalidClient),
        };
        if !client.redirect_uris.iter().any(|redirect| {
            url::Url::parse(redirect)
                .is_ok_and(|redirect| redirect.origin().ascii_serialization() == *origin)
        }) {
            return error(ErrorCode::InvalidRequest);
        }
    }
    let (runtime, nkey) = (runtime.clone(), nkey.clone());
    // Complete engine transactions even if the HTTP caller drops its request.
    let result = tokio::spawn(crate::http_failure::carry(async move {
        engine.token(request, &proof, &runtime, &nkey).await
    }))
    .await;
    let mut response = match result {
        Ok(Ok(tokens)) => Json(tokens).into_response(),
        Ok(Err(super::engine::TokenError::OAuth(response))) => error(response.error),
        Ok(Err(super::engine::TokenError::UseDpopNonce(nonce))) => {
            let mut response = (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({"error":"use_dpop_nonce"})),
            )
                .into_response();
            let Ok(nonce) = HeaderValue::from_str(&nonce) else {
                return error(failed(
                    "could not send a DPoP nonce",
                    "it is not a header value",
                ));
            };
            response
                .headers_mut()
                .insert(HeaderName::from_static("dpop-nonce"), nonce);
            response
        }
        Err(cause) => error(failed("the token request's task failed", cause)),
    };
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
        .headers_mut()
        .insert(header::PRAGMA, HeaderValue::from_static("no-cache"));
    if let Some(origin) = origin.and_then(|origin| HeaderValue::from_str(&origin).ok()) {
        response
            .headers_mut()
            .insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, origin);
        response
            .headers_mut()
            .insert(header::VARY, HeaderValue::from_static("Origin"));
    }
    response
}

async fn revoke(
    State(engine): State<Arc<OAuthEngine>>,
    headers: HeaderMap,
    Form(pairs): Form<Vec<(String, String)>>,
) -> Response {
    if headers.contains_key(header::AUTHORIZATION) {
        return error(ErrorCode::InvalidClient);
    }
    let fields = match fields(pairs) {
        Ok(fields) => fields,
        Err(response) => return error(response.error),
    };
    let (Some(client), Some(token)) = (fields.get("client_id"), fields.get("token")) else {
        return error(ErrorCode::InvalidRequest);
    };
    let (client, token) = (ClientId::new(client), token.clone());
    match tokio::spawn(crate::http_failure::carry(async move {
        // The library takes the refresh token even when revoking its family
        // failed, which leaves a retry nothing to revoke while the family's
        // sessions stay live. So the family is revoked here first, and the
        // token is left in place when that fails: the caller is told the
        // sign-out failed, and trying again revokes the family. Only a public
        // client revokes with no credential; anything else is left to the
        // library, which refuses it.
        let store = engine.server.store();
        let public = store
            .get_client(&client)
            .await
            .map_err(|_| ErrorResponse::new(ErrorCode::ServerError))?
            .is_some_and(|registered| !registered.auth.is_confidential());
        let record = if public {
            store
                .get_refresh_token(&token)
                .await
                .map_err(|_| ErrorResponse::new(ErrorCode::ServerError))?
        } else {
            None
        };
        if let Some(record) = record.filter(|record| record.client_id == client) {
            let config = engine.server.config();
            let recorded_at = std::time::SystemTime::now();
            // The barrier outlives every token the family could still hold,
            // as the library's own revocation records it.
            let window = oauth_as::store::RevocationWindow {
                recorded_at,
                until: recorded_at
                    + config
                        .access_token_ttl
                        .max(config.refresh_token_ttl.unwrap_or_default())
                        .max(config.refresh_reuse_window)
                        .max(config.authorization_code_ttl)
                        .max(config.device_code_ttl),
            };
            store
                .revoke_token_family(record.family_id.as_str(), window)
                .await
                .map_err(|_| ErrorResponse::new(ErrorCode::ServerError))?;
        }
        engine.server.revoke(&client, None, &token, None).await
    }))
    .await
    {
        Ok(Ok(())) => StatusCode::OK.into_response(),
        Ok(Err(response)) => error(response.error),
        Err(cause) => error(failed("the revocation's task failed", cause)),
    }
}
