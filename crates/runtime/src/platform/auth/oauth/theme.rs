//! Portal theme endpoints, served from the themes Auth stores (see
//! `portal_themes`). Theming changes how the Portal looks, never what it
//! decides, and theme assets are served sandboxed from the OAuth origin.

use std::collections::BTreeMap;

use axum::{
    extract::{Query, State},
    http::{header, HeaderValue, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use serde::{Deserialize, Serialize};

use super::super::portal_themes;

#[derive(Deserialize)]
pub(super) struct ThemeQuery {
    transaction: Option<String>,
    client: Option<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct ThemeView {
    pub(super) name: Option<String>,
    pub(super) logo: Option<String>,
    pub(super) colors: BTreeMap<String, String>,
    pub(super) dark_colors: BTreeMap<String, String>,
    pub(super) copy: BTreeMap<String, String>,
}

/// The theme for a pending authorization's client, or the installation's.
/// The client comes from the server's own record of the transaction, never
/// from the request, so a crafted link cannot dress one app as another.
pub(super) async fn view(
    State(engine): State<std::sync::Arc<super::OAuthEngine>>,
    Query(query): Query<ThemeQuery>,
) -> Response {
    let target = match query.transaction.as_deref() {
        Some(tx) => engine.resolve_transaction_engine(tx).await,
        None => engine,
    };
    let Some(theme) = portal_theme(&target, query.transaction).await else {
        crate::http_failure::reference("unavailable");
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    let mut response = Json(theme).into_response();
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

/// The theme for a pending `transaction`'s client, or the installation's, as
/// the Portal shows it. Pages that know their transaction carry it inline.
pub(super) async fn portal_theme(
    engine: &super::OAuthEngine,
    transaction: Option<String>,
) -> Option<ThemeView> {
    let store = engine.server.store().clone();
    let theme = crate::blocking::spawn(move || {
        let now = crate::clock::unix_now();
        let client = transaction
            .and_then(|transaction| store.authorization_client(&transaction, now).ok())
            .flatten();
        portal_themes::portal_view(&*store.authority.reader()?, client.as_deref())
    })
    .await
    .map_err(|cause| crate::http_failure::record("could not read the Portal theme", cause))
    .ok()?
    .map_err(|cause| crate::http_failure::record("could not read the Portal theme", cause))
    .ok()?;
    let logo = theme.logo_owner.map(|owner| match owner {
        Some(client) => format!(
            "/portal-theme/logo?client={}",
            url::form_urlencoded::byte_serialize(client.as_bytes()).collect::<String>()
        ),
        None => "/portal-theme/logo".to_owned(),
    });
    Some(ThemeView {
        name: theme.name,
        logo,
        colors: theme.colors,
        dark_colors: theme.dark_colors,
        copy: theme.copy,
    })
}

/// A theme logo. Logos are public branding, so the client may be named.
pub(super) async fn logo(
    State(engine): State<std::sync::Arc<super::OAuthEngine>>,
    Query(query): Query<ThemeQuery>,
) -> Response {
    let store = engine.server.store().clone();
    let logo = crate::blocking::spawn(move || {
        portal_themes::portal_logo(&*store.authority.reader()?, query.client.as_deref())
    })
    .await;
    match logo {
        Ok(Ok(Some((content_type, bytes)))) => sandboxed(content_type, bytes),
        Ok(Ok(None)) => StatusCode::NOT_FOUND.into_response(),
        Ok(Err(cause)) => unavailable("could not read the Portal logo", &cause),
        Err(cause) => unavailable("could not read the Portal logo", &cause),
    }
}

/// The installation stylesheet, empty when none is set. Every Portal page
/// links it after the Portal's own, so the installation's rules win.
pub(super) async fn stylesheet(
    State(engine): State<std::sync::Arc<super::OAuthEngine>>,
) -> Response {
    let store = engine.server.store().clone();
    let stylesheet = crate::blocking::spawn(move || {
        portal_themes::portal_stylesheet(&*store.authority.reader()?)
    })
    .await;
    match stylesheet {
        Ok(Ok(stylesheet)) => sandboxed(
            "text/css; charset=utf-8",
            stylesheet.unwrap_or_default().into_bytes(),
        ),
        Ok(Err(cause)) => unavailable("could not read the Portal stylesheet", &cause),
        Err(cause) => unavailable("could not read the Portal stylesheet", &cause),
    }
}

/// Generated CSS custom property overrides for the installation theme's light
/// and dark palettes, served separately so light overrides never bleed into
/// dark mode on server-rendered Portal pages.
pub(super) async fn palette(State(engine): State<std::sync::Arc<super::OAuthEngine>>) -> Response {
    let Some(theme) = portal_theme(&engine, None).await else {
        crate::http_failure::reference("unavailable");
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    let light = palette_declarations(&theme.colors);
    let dark = palette_declarations(&theme.dark_colors);
    let mut css = String::new();
    if !light.is_empty() {
        css.push_str(&format!(
            ":root[data-theme=\"light\"]{{{light}}}\
            @media (prefers-color-scheme: light){{:root:not([data-theme=\"dark\"]){{{light}}}}}"
        ));
    }
    if !dark.is_empty() {
        css.push_str(&format!(
            ":root[data-theme=\"dark\"]{{{dark}}}\
            @media (prefers-color-scheme: dark){{:root:not([data-theme=\"light\"]){{{dark}}}}}"
        ));
    }
    sandboxed("text/css; charset=utf-8", css.into_bytes())
}

fn palette_declarations(colors: &BTreeMap<String, String>) -> String {
    let mut declarations = String::new();
    for (name, value) in colors {
        if valid_token(name) && valid_hex_color(value) {
            declarations.push_str(&format!("--{name}:{value};"));
        }
    }
    declarations
}

fn valid_token(name: &str) -> bool {
    !name.is_empty()
        && name
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
}

fn valid_hex_color(value: &str) -> bool {
    value.strip_prefix('#').is_some_and(|hex| {
        matches!(hex.len(), 3 | 4 | 6 | 8) && hex.bytes().all(|byte| byte.is_ascii_hexdigit())
    })
}

/// A server failure, logged once under the reference sent back with it.
fn unavailable(error: &str, cause: &dyn std::fmt::Display) -> Response {
    crate::http_failure::record(error, cause);
    crate::http_failure::reference("unavailable");
    StatusCode::SERVICE_UNAVAILABLE.into_response()
}

/// Theme files come from administrators, not the Portal; opened directly on
/// the OAuth origin (an SVG logo, say) they must not run script.
fn sandboxed(content_type: &'static str, bytes: Vec<u8>) -> Response {
    (
        [
            (header::CONTENT_TYPE, content_type),
            (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
            (header::CACHE_CONTROL, "no-cache"),
            (
                header::CONTENT_SECURITY_POLICY,
                "default-src 'none'; style-src 'unsafe-inline'; sandbox",
            ),
        ],
        bytes,
    )
        .into_response()
}
