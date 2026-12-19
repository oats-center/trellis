//! Live upstream interoperability with the unmodified production Dex binary.
use super::super::oauth::{OAuthEngine, OAuthStorage, OAuthTransport};
use super::*;
use axum::response::IntoResponse as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use oauth_as::jwt::EcdsaP256Key;
use openidconnect::TokenResponse as _;
use reqwest::cookie::CookieStore;
use sha2::{Digest, Sha256};
use std::{
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

/// Perform real IdP login/consent forms, preserving their hidden fields. The
/// driver never follows the authorization code to a callback before its caller
/// can process it, and never sends the fixture password to another origin.
async fn dex_login(
    http: &reqwest::Client,
    mut next: url::Url,
    issuer: &url::Url,
    callback: &url::Url,
    login: &str,
) -> url::Url {
    for _ in 0..16 {
        assert_eq!(next.origin(), issuer.origin());
        let response = http.get(next.clone()).send().await.unwrap();
        let response = if response.status().is_redirection() {
            response
        } else {
            assert!(
                response.status().is_success(),
                "IdP login page {} returned {}",
                next.path(),
                response.status()
            );
            let body = response.text().await.unwrap();
            let (target, method, fields) = {
                let document = scraper::Html::parse_document(&body);
                let form = document
                    .select(&scraper::Selector::parse("form").unwrap())
                    .next()
                    .expect("IdP must present a login or consent form");
                let target = next
                    .join(form.value().attr("action").unwrap_or(""))
                    .unwrap();
                assert_eq!(target.origin(), issuer.origin());
                let method = form.value().attr("method").unwrap_or("get").to_owned();
                let mut fields = vec![];
                for input in form.select(&scraper::Selector::parse("input[name]").unwrap()) {
                    let name = input.value().attr("name").unwrap();
                    let kind = input.value().attr("type").unwrap_or("text");
                    if matches!(kind, "checkbox" | "radio")
                        && input.value().attr("checked").is_none()
                    {
                        continue;
                    }
                    let value = match name {
                        "login" => login,
                        "password" => "password",
                        _ => input.value().attr("value").unwrap_or(""),
                    };
                    fields.push((name.to_owned(), value.to_owned()));
                }
                if let Some(button) = form
                    .select(
                        &scraper::Selector::parse("button[name=approval][value=approve]").unwrap(),
                    )
                    .next()
                {
                    fields.push((
                        "approval".into(),
                        button.value().attr("value").unwrap().into(),
                    ));
                }
                (target, method, fields)
            };
            if method.eq_ignore_ascii_case("post") {
                http.post(target).form(&fields).send().await.unwrap()
            } else {
                let mut target = target;
                target.query_pairs_mut().extend_pairs(fields);
                http.get(target).send().await.unwrap()
            }
        };
        assert!(
            response.status().is_redirection(),
            "IdP rejected the login or consent form"
        );
        next = next
            .join(response.headers()["location"].to_str().unwrap())
            .unwrap();
        if next.origin() == callback.origin() && next.path() == callback.path() {
            assert!(
                next.query_pairs().any(|(name, _)| name == "code"),
                "IdP did not return an authorization code"
            );
            return next;
        }
    }
    panic!("IdP login exceeded its bounded redirect/form sequence");
}

#[tokio::test]
async fn upstream_oidc_verifies_nonce_and_maps_real_signed_group_claims_into_trellis_authority() {
    let _ = tracing_subscriber::fmt().with_test_writer().try_init();
    if rustls::crypto::CryptoProvider::get_default().is_none() {
        let _ = rustls::crypto::ring::default_provider().install_default();
    }
    let dex = std::env::var_os("TRELLIS_TEST_DEX_BIN")
        .expect("TRELLIS_TEST_DEX_BIN must point to the producer-built production Dex binary");
    let certificate = super::oauth_transport::certificate();
    // Held until Dex is listening; see ReservedPort.
    let idp_reservation = trellis_local_nats::ReservedPort::reserve().unwrap();
    let idp_address = std::net::SocketAddr::from(([127, 0, 0, 1], idp_reservation.port()));
    let public_idp = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let issuer =
        url::Url::parse(&format!("https://{}/dex", public_idp.local_addr().unwrap())).unwrap();
    let portal_socket = tokio::net::TcpListener::bind("127.0.0.2:0").await.unwrap();
    let origin = format!("https://{}", portal_socket.local_addr().unwrap());
    let callback = url::Url::parse(&format!("{origin}/portal/oidc/callback")).unwrap();
    let config = certificate.directory.path().join("dex.yaml");
    let user_id = trellis_protocol::model::IdKind::User.generate();
    let newcomer_id = trellis_protocol::model::IdKind::User.generate();
    let secret = "upstream-integration-client-secret";
    std::fs::write(
        &config,
        format!(
            r#"issuer: {issuer}
storage:
  type: memory
web:
  https: {idp_address}
  tlsCert: {}
  tlsKey: {}
logger:
  level: error
staticClients:
- id: trellis-upstream
  name: Trellis integration fixture
  secret: {secret}
  redirectURIs: [{callback}]
enablePasswordDB: true
staticPasswords:
- email: admin@example.com
  username: admin
  userID: {user_id}
  hash: '$2a$10$2b2cU8CPhOTaGrs1HRQuAueS7JTT5ZHsHSzYiFPm1leZck7Mc8T4W'
  groups: [team-a]
- email: newcomer@example.com
  username: newcomer
  userID: {newcomer_id}
  hash: '$2a$10$2b2cU8CPhOTaGrs1HRQuAueS7JTT5ZHsHSzYiFPm1leZck7Mc8T4W'
"#,
            certificate.certificate.display(),
            certificate.private_key.display()
        ),
    )
    .unwrap();
    let log = std::fs::File::create(certificate.directory.path().join("dex.log")).unwrap();
    let mut idp = tokio::process::Command::new(dex)
        .args(["serve"])
        .arg(config)
        .stdout(log.try_clone().unwrap())
        .stderr(log)
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let jar = Arc::new(reqwest::cookie::Jar::default());
    let http = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .cookie_provider(jar.clone())
        .add_root_certificate(reqwest::Certificate::from_pem(certificate.pem.as_bytes()).unwrap())
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap();
    // Real Dex still owns discovery, signing, authentication and UserInfo bearer
    // validation. The HTTPS fixture alters only optional UserInfo presentation
    // fields, including an adversarial sub, never an ID token or verified context.
    let userinfo_mode = Arc::new(std::sync::atomic::AtomicU8::new(1));
    let proxy_http = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .add_root_certificate(reqwest::Certificate::from_pem(certificate.pem.as_bytes()).unwrap())
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    let mode = userinfo_mode.clone();
    let proxy = axum::Router::new().fallback(move |request: axum::extract::Request| {
        let http = proxy_http.clone();
        let mode = mode.clone();
        async move {
            let (parts, body) = request.into_parts();
            let userinfo = parts.uri.path().ends_with("/userinfo");
            let target = format!(
                "https://{idp_address}{}",
                parts.uri.path_and_query().unwrap()
            );
            let Ok(body) = axum::body::to_bytes(body, 65536).await else {
                return axum::http::StatusCode::BAD_REQUEST.into_response();
            };
            let Ok(response) = http
                .request(parts.method, target)
                .headers(parts.headers)
                .body(body)
                .send()
                .await
            else {
                return axum::http::StatusCode::BAD_GATEWAY.into_response();
            };
            let status = response.status();
            let mut headers = response.headers().clone();
            headers.remove(axum::http::header::CONTENT_LENGTH);
            headers.remove(axum::http::header::TRANSFER_ENCODING);
            let Ok(body) = response.bytes().await else {
                return axum::http::StatusCode::BAD_GATEWAY.into_response();
            };
            if userinfo && status.is_success() {
                let mut profile: serde_json::Value = serde_json::from_slice(&body).unwrap();
                profile["given_name"] =
                    serde_json::json!(if mode.load(std::sync::atomic::Ordering::SeqCst) == 1 {
                        "UserInfo given"
                    } else {
                        "Wrong principal"
                    });
                profile["name"] = serde_json::json!("Must not replace the ID-token name");
                if mode.load(std::sync::atomic::Ordering::SeqCst) == 2 {
                    profile["sub"] = serde_json::json!("another-authenticated-subject");
                }
                return (status, headers, serde_json::to_vec(&profile).unwrap()).into_response();
            }
            (status, headers, body).into_response()
        }
    });
    let proxy_handle = axum_server::Handle::new();
    let tls = axum_server::tls_rustls::RustlsConfig::from_pem_file(
        &certificate.certificate,
        &certificate.private_key,
    )
    .await
    .unwrap();
    let proxy_server = tokio::spawn(
        axum_server::from_tcp_rustls(public_idp.into_std().unwrap(), tls)
            .unwrap()
            .handle(proxy_handle.clone())
            .serve(proxy.into_make_service()),
    );
    let ready = async {
        let mut interval = tokio::time::interval(Duration::from_millis(50));
        loop {
            interval.tick().await;
            if let Some(status) = idp.try_wait().unwrap() {
                panic!(
                    "production Dex exited before discovery became available ({status}): {}",
                    std::fs::read_to_string(certificate.directory.path().join("dex.log")).unwrap()
                );
            }
            if let Ok(response) = http
                .get(issuer.join("dex/.well-known/openid-configuration").unwrap())
                .send()
                .await
            {
                if response.status().is_success() {
                    break;
                }
            }
        }
    };
    tokio::time::timeout(Duration::from_secs(45), ready)
        .await
        .expect("Dex discovery readiness deadline");

    // Resolve the pre-linked subject through a genuine, independently initiated
    // OIDC exchange. Do not manufacture Dex's subject encoding or JWT claims.
    let fixture_ca = {
        use rustls::pki_types::pem::PemObject as _;
        rustls::pki_types::CertificateDer::from_pem_slice(certificate.pem.as_bytes()).unwrap()
    };
    let upstream_http = crate::platform::auth::oauth::oidc::http_client(Some(&fixture_ca)).unwrap();
    let metadata = openidconnect::core::CoreProviderMetadata::discover_async(
        openidconnect::IssuerUrl::new(issuer.to_string()).unwrap(),
        &upstream_http,
    )
    .await
    .unwrap();
    let upstream = openidconnect::core::CoreClient::from_provider_metadata(
        metadata,
        openidconnect::ClientId::new("trellis-upstream".into()),
        Some(openidconnect::ClientSecret::new(secret.into())),
    )
    .set_redirect_uri(openidconnect::RedirectUrl::new(callback.to_string()).unwrap());
    let (challenge, verifier) = openidconnect::PkceCodeChallenge::new_random_sha256();
    let (authorization, _, nonce) = upstream
        .authorize_url(
            openidconnect::core::CoreAuthenticationFlow::AuthorizationCode,
            openidconnect::CsrfToken::new_random,
            openidconnect::Nonce::new_random,
        )
        .set_pkce_challenge(challenge)
        .url();
    let result = dex_login(
        &http,
        authorization,
        &issuer,
        &callback,
        "admin@example.com",
    )
    .await;
    let code = result
        .query_pairs()
        .find(|(name, _)| name == "code")
        .unwrap()
        .1
        .into_owned();
    let response = upstream
        .exchange_code(openidconnect::AuthorizationCode::new(code))
        .unwrap()
        .set_pkce_verifier(verifier)
        .request_async(&upstream_http)
        .await
        .unwrap();
    let subject = response
        .id_token()
        .unwrap()
        .claims(&upstream.id_token_verifier(), &nonce)
        .unwrap()
        .subject()
        .as_str()
        .to_owned();

    let mut f = fixture().await;
    Arc::get_mut(&mut f.store).unwrap().settings.oauth_issuer = origin.clone();
    let authority = f.store;
    let storage = OAuthStorage::new(authority.clone(), &[19; 32]).unwrap();
    let provider = trellis_protocol::model::IdKind::OidcProvider.generate();
    // Nothing on this machine vouches for the fixture CA, so Auth trusts it
    // only because the administrator pins it, through the provider Put path.
    let put = trellis_runtime_apis::__types::trellis::AuthOIDCProviderPutRequest {
        provider_id: Some(provider.parse().unwrap()),
        issuer: issuer.to_string(),
        client_id: "trellis-upstream".into(),
        title: "Company identity".to_string().into(),
        scopes: vec!["profile".into(), "email".into(), "groups".into()],
        role_claim: String::new(),
        claim_freshness_seconds: 300.into(),
        client_secret: Some(secret.into()),
        certificate_fingerprint: Some(trellis_runtime_apis::__types::Nullable::Value(
            trellis_rs::auth::certificate_fingerprint(&fixture_ca),
        )),
        prompt_after_sign_out: None,
        authorization_parameters: None,
        expected_revision: 0u64.into(),
        idempotency_key: trellis_protocol::model::Ulid::generate_for(
            trellis_protocol::model::IdKind::IdempotencyKey,
        )
        .into(),
        extra: Default::default(),
    };
    let put_identity = mutation(&f.admin, &put);
    let pinned = super::super::rpc_users::put_oidc_provider(
        storage.clone(),
        put_identity.clone(),
        put.clone(),
        NOW,
    )
    .await
    .unwrap();
    let account = trellis_runtime_apis::__types::trellis::AuthUserCreateRequest {
        user_id: None,
        given_name: None,
        family_name: None,
        email: None,
        username: "alice".to_string().into(),
        display_name: "Alice".to_string().into(),
        password: Some("initial alice password".to_string().into()),
        identities: None,
        tenant_id: None,
        initial_role_ids: None,
        idempotency_key: trellis_protocol::model::Ulid::generate_for(
            trellis_protocol::model::IdKind::IdempotencyKey,
        )
        .into(),
        extra: Default::default(),
    };
    f.principal = super::super::rpc_users::create_user(
        &authority,
        &mutation(&f.admin, &account),
        &account,
        NOW,
    )
    .await
    .unwrap()
    .user
    .principal_id
    .to_string();
    // An existing profile with the OP's email must never become the login target.
    let shadow = trellis_runtime_apis::__types::trellis::AuthUserCreateRequest {
        user_id: None,
        username: "email-shadow".to_string().into(),
        display_name: "Different existing person".to_string().into(),
        email: Some("admin@example.com".into()),
        password: None,
        identities: None,
        tenant_id: None,
        initial_role_ids: None,
        idempotency_key: trellis_protocol::model::Ulid::generate_for(
            trellis_protocol::model::IdKind::IdempotencyKey,
        )
        .into(),
        ..account.clone()
    };
    let shadow = super::super::rpc_users::create_user(
        &authority,
        &mutation(&f.admin, &shadow),
        &shadow,
        NOW,
    )
    .await
    .unwrap()
    .user
    .principal_id;
    let group_role = trellis_protocol::model::IdKind::Role.generate();
    let role = PolicyMutation::RolePut {
        role_id: group_role.clone(),
        title: "Upstream writers".into(),
        description: "Write authority derived from the upstream team-a group".into(),
        capabilities: vec![f.write.clone()],
        expected_revision: 0,
    };
    crate::platform::auth::tests::apply_policy(&authority, &mutation(&f.admin, &role), &role, NOW)
        .await
        .unwrap();
    let reader_role = trellis_protocol::model::IdKind::Role.generate();
    let reader = PolicyMutation::RolePut {
        role_id: reader_role.clone(),
        title: "Upstream readers".into(),
        description: String::new(),
        capabilities: vec![f.read.clone()],
        expected_revision: 0,
    };
    crate::platform::auth::tests::apply_policy(
        &authority,
        &mutation(&f.admin, &reader),
        &reader,
        NOW,
    )
    .await
    .unwrap();
    let mapping_id = trellis_protocol::model::IdKind::OidcRoleMapping.generate();
    let mapping = PolicyMutation::OidcMappingPut {
        mapping_id: mapping_id.clone(),
        provider_id: provider.clone(),
        claim_name: "/groups".into(),
        claim_value: "team-a".into(),
        role_ids: vec![group_role, reader_role],
        expected_revision: 0,
    };
    crate::platform::auth::tests::apply_policy(
        &authority,
        &mutation(&f.admin, &mapping),
        &mapping,
        NOW,
    )
    .await
    .unwrap();
    let engine = Arc::new(OAuthEngine::new(storage).await.unwrap());
    let listener = crate::listener::LoadedListener::load(
        portal_socket,
        &url::Url::parse(&origin).unwrap(),
        &OAuthTransport::Tls {
            certificate_chain: certificate.certificate.clone(),
            private_key: certificate.private_key.clone(),
        },
    )
    .await
    .unwrap();
    let shutdown = tokio_util::sync::CancellationToken::new();
    let server = tokio::spawn(listener.serve(
        super::super::oauth::router(engine.clone(), vec!["tls://127.0.0.1:4222".into()]),
        shutdown.clone().cancelled_owned(),
    ));
    // Exercise the actual account-link forms and the same verified OIDC callback,
    // not a manufactured ID token or a trusted-context injection.
    let portal = url::Url::parse(&origin).unwrap();
    let current = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64;
    let browser_request = trellis_runtime_apis::__types::trellis::AuthIdentityLinkCreateRequest {
        provider_id: provider.parse().unwrap(),
        idempotency_key: trellis_protocol::model::Ulid::generate_for(
            trellis_protocol::model::IdKind::IdempotencyKey,
        )
        .into(),
        extra: Default::default(),
    };
    let browser_link = super::super::oauth::account::create_link(
        engine.server.store(),
        &mutation(&f.principal, &browser_request),
        &browser_request,
        current,
    )
    .await
    .unwrap();
    let admin_request = trellis_runtime_apis::__types::trellis::AuthIdentityLinkCreateRequest {
        provider_id: provider.parse().unwrap(),
        idempotency_key: trellis_protocol::model::Ulid::generate_for(
            trellis_protocol::model::IdKind::IdempotencyKey,
        )
        .into(),
        extra: Default::default(),
    };
    let admin_link = super::super::oauth::account::create_link(
        engine.server.store(),
        &mutation(&f.admin, &admin_request),
        &admin_request,
        current,
    )
    .await
    .unwrap();
    let browser = tokio::process::Command::new("node")
        .args(["--test", "ts/browser/oauth_account_link.browser_driver.ts"])
        .env(
            "TRELLIS_TEST_ACCOUNT_LINK_URI",
            &browser_link.authorization_url,
        )
        .env("TRELLIS_TEST_OIDC_ISSUER", issuer.as_str())
        .env("TRELLIS_TEST_ADMIN_LINK_URI", &admin_link.authorization_url)
        .env(
            "TRELLIS_TEST_WRONG_PROVIDER",
            trellis_protocol::model::IdKind::OidcProvider.generate(),
        )
        .current_dir(std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../.."))
        .kill_on_drop(true)
        .output();
    let browser = tokio::time::timeout(Duration::from_secs(45), browser)
        .await
        .expect("account-link Chromium deadline")
        .expect("account-link Chromium runner");
    assert!(
        browser.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&browser.stdout),
        String::from_utf8_lossy(&browser.stderr)
    );
    let linked: String = sqlx::query_scalar(
        "SELECT principal_id \
         FROM trellis_platform.provider_identities \
         WHERE provider = $1 AND provider_subject = $2",
    )
    .bind(&provider)
    .bind(&subject)
    .fetch_one(authority.pool())
    .await
    .unwrap();
    assert_eq!(linked, f.principal);
    for (actor, username, password, success) in [
        (&f.principal, "alice", "initial alice password", true),
        (&f.admin, "admin", "a strong bootstrap password", false),
    ] {
        let request = trellis_runtime_apis::__types::trellis::AuthIdentityLinkCreateRequest {
            provider_id: provider.parse().unwrap(),
            idempotency_key: trellis_protocol::model::Ulid::generate_for(
                trellis_protocol::model::IdKind::IdempotencyKey,
            )
            .into(),
            extra: Default::default(),
        };
        let created = super::super::oauth::account::create_link(
            engine.server.store(),
            &mutation(actor, &request),
            &request,
            current,
        )
        .await
        .unwrap();
        let page = http.get(&created.authorization_url).send().await.unwrap();
        assert!(page.status().is_success());
        let cookies = jar.cookies(&portal).unwrap();
        let csrf = cookies
            .to_str()
            .unwrap()
            .split("; ")
            .find_map(|value| value.strip_prefix("__Host-trellis-portal-csrf="))
            .unwrap()
            .to_owned();
        let token = url::Url::parse(&created.authorization_url)
            .unwrap()
            .query_pairs()
            .find(|(name, _)| name == "token")
            .unwrap()
            .1
            .into_owned();
        {
            let login = http
                .post(format!("{origin}/portal/account/login"))
                .header("Origin", &origin)
                .form(&[
                    ("token", token.as_str()),
                    ("csrf", csrf.as_str()),
                    ("username", username),
                    ("password", password),
                ])
                .send()
                .await
                .unwrap();
            assert_eq!(login.status(), reqwest::StatusCode::SEE_OTHER);
            let wrong = trellis_runtime_apis::__types::trellis::AuthIdentityLinkCreateRequest {
                provider_id: provider.parse().unwrap(),
                idempotency_key: trellis_protocol::model::Ulid::generate_for(
                    trellis_protocol::model::IdKind::IdempotencyKey,
                )
                .into(),
                extra: Default::default(),
            };
            let wrong = super::super::oauth::account::create_link(
                engine.server.store(),
                &mutation(if success { &f.admin } else { &f.principal }, &wrong),
                &wrong,
                current,
            )
            .await
            .unwrap();
            // Another person's link can't be continued; the page says so and
            // offers only signing in as someone else.
            let page = http
                .get(wrong.authorization_url)
                .send()
                .await
                .unwrap()
                .text()
                .await
                .unwrap();
            assert!(page.contains("this link is for another account"), "{page}");
            assert!(page.contains(r#"action="/portal/switch-account""#));
            assert!(!page.contains(r#"action="/portal/account/link""#));
        }
        let denied = http
            .post(format!("{origin}/portal/account/link"))
            .header("Origin", "https://attacker.example")
            .form(&[("token", token.as_str()), ("csrf", csrf.as_str())])
            .send()
            .await
            .unwrap();
        assert_eq!(denied.status(), reqwest::StatusCode::BAD_REQUEST);
        let begin = http
            .post(format!("{origin}/portal/account/link"))
            .header("Origin", &origin)
            .form(&[("token", token.as_str()), ("csrf", csrf.as_str())])
            .send()
            .await
            .unwrap();
        assert_eq!(begin.status(), reqwest::StatusCode::OK);
        let continuation = {
            let document = scraper::Html::parse_document(&begin.text().await.unwrap());
            let selector = scraper::Selector::parse("a[href]").unwrap();
            let link = document.select(&selector).next().unwrap();
            portal.join(link.value().attr("href").unwrap()).unwrap()
        };
        let begin = http.get(continuation.clone()).send().await.unwrap();
        assert_eq!(begin.status(), reqwest::StatusCode::SEE_OTHER);
        assert_eq!(
            http.get(continuation).send().await.unwrap().status(),
            reqwest::StatusCode::BAD_REQUEST
        );
        let authorization = url::Url::parse(begin.headers()["location"].to_str().unwrap()).unwrap();
        assert!(authorization
            .query_pairs()
            .any(|(name, value)| name == "prompt" && value == "login"));
        let callback_url = dex_login(
            &http,
            authorization,
            &issuer,
            &callback,
            "admin@example.com",
        )
        .await;
        let completed = http.get(callback_url.clone()).send().await.unwrap();
        if success {
            assert!(completed.status().is_success());
            assert_eq!(
                http.get(&created.authorization_url)
                    .send()
                    .await
                    .unwrap()
                    .status(),
                reqwest::StatusCode::BAD_REQUEST
            );
            assert_eq!(
                http.get(callback_url).send().await.unwrap().status(),
                reqwest::StatusCode::BAD_REQUEST
            );
            let linked: String = sqlx::query_scalar(
                "SELECT principal_id \
                 FROM trellis_platform.provider_identities \
                 WHERE provider = $1 AND provider_subject = $2",
            )
            .bind(&provider)
            .bind(&subject)
            .fetch_one(authority.pool())
            .await
            .unwrap();
            assert_eq!(linked, f.principal);
            let mut conn = authority.pool().acquire().await.unwrap();
            let profile = super::super::rpc_users::read_user(&authority, &mut conn, &linked, true)
                .await
                .unwrap();
            assert_eq!(profile.given_name.as_deref(), Some("UserInfo given"));
            assert_eq!(profile.display_name, "Alice");
        } else {
            assert_eq!(completed.status(), reqwest::StatusCode::BAD_REQUEST);
            let unchanged: String = sqlx::query_scalar(
                "SELECT principal_id \
                 FROM trellis_platform.provider_identities \
                 WHERE provider = $1 AND provider_subject = $2",
            )
            .bind(&provider)
            .bind(&subject)
            .fetch_one(authority.pool())
            .await
            .unwrap();
            assert_eq!(unchanged, f.principal);
            // Reset uses a real admitted administrative session, the native HTTP
            // form, and real Argon2 credentials, not a fake verified context.
            let client = super::super::lifecycle::ClientRegistration {
                client_id: "native-client".into(),
                kind: "native".into(),
                display_name: "Native client".into(),
                redirect_uris: vec!["http://127.0.0.1:9123/callback".into()],
                development: false,
                implied_capabilities: vec![],
                metadata: serde_json::json!({}),
                expected_revision: 1,
            };
            let client_mutation = mutation(&f.admin, &client);
            authority
                .transaction("test_register_client", |tx| {
                    let authority = Arc::clone(&authority);
                    let client = &client;
                    let client_mutation = &client_mutation;
                    Box::pin(async move {
                        authority
                            .register_client_in_transaction(tx, client_mutation, client, current)
                            .await
                    })
                })
                .await
                .unwrap();
            let cookies = jar.cookies(&portal).unwrap();
            let cookie = cookies
                .to_str()
                .unwrap()
                .split("; ")
                .find_map(|value| value.strip_prefix("__Host-trellis-portal="))
                .unwrap();
            let login = authority
                .portal_login(cookie, &csrf, current)
                .await
                .unwrap();
            let mut approval = grant_request(&f.admin, &login.login_session_id, "", "", current);
            let manage = crate::platform::auth::Administration::ManageAccounts.capability_id();
            approval.selection.required = vec![manage.into()];
            approval.selection.optional.clear();
            approval.approved = vec![manage.into()];
            approval.administration_confirmed = true;
            approval.remember = false;
            let grant = authority
                .approve_grant(&mutation(&f.admin, &approval), &approval, current)
                .await
                .unwrap();
            let admitted = crate::platform::auth::tests::issue_authority(
                &authority,
                &AdmissionIdentity {
                    refresh_family_id: Some(
                        super::oauth_family(&authority, &grant, current, current + 86400).await,
                    ),
                    credential: Credential::OAuthGrant(grant),
                    runtime_id: URL_SAFE_NO_PAD.encode([22; 16]),
                    session_public_key: URL_SAFE_NO_PAD.encode(
                        ed25519_dalek::SigningKey::from_bytes(&[52; 32])
                            .verifying_key()
                            .as_bytes(),
                    ),
                    inbox_prefix: "_INBOX.resetHttp".into(),
                },
                None,
                current,
            )
            .await
            .unwrap();
            let reset_request =
                trellis_runtime_apis::__types::trellis::AuthPasswordResetCreateRequest {
                    user_id: f.principal.parse().unwrap(),
                    tenant_id: None,
                    delivery: None,
                    idempotency_key: trellis_protocol::model::Ulid::generate_for(
                        trellis_protocol::model::IdKind::IdempotencyKey,
                    )
                    .into(),
                    extra: Default::default(),
                };
            let reset = super::super::oauth::account::create_reset(
                engine.server.store(),
                &mutation(&f.admin, &reset_request),
                &reset_request,
                &admitted.authority.unsigned.authorization_session_id,
                current,
            )
            .await
            .unwrap();
            let before = authority.create_portal_session(current).await.unwrap();
            authority
                .portal_local_login(
                    &before.cookie,
                    &before.csrf,
                    &"r".repeat(43),
                    ("alice", "initial alice password"),
                    &trellis_protocol::model::IdKind::Request.generate(),
                    current,
                )
                .await
                .unwrap();
            assert!(http
                .get(format!("{origin}/account/reset?token={}", reset.token))
                .send()
                .await
                .unwrap()
                .status()
                .is_success());
            let reset_form = [
                ("token", reset.token.as_str()),
                ("csrf", csrf.as_str()),
                ("password", "updated alice password"),
            ];
            assert_eq!(
                http.post(format!("{origin}/portal/account/reset"))
                    .header("Origin", "https://attacker.example")
                    .form(&reset_form)
                    .send()
                    .await
                    .unwrap()
                    .status(),
                reqwest::StatusCode::BAD_REQUEST
            );
            assert_eq!(
                http.post(format!("{origin}/portal/account/reset"))
                    .header("Origin", &origin)
                    .form(&[
                        ("token", reset.token.as_str()),
                        ("csrf", "wrong csrf"),
                        ("password", "updated alice password")
                    ])
                    .send()
                    .await
                    .unwrap()
                    .status(),
                reqwest::StatusCode::BAD_REQUEST
            );
            // Seven emoji are 28 bytes but fewer characters than the minimum
            // of 8: the form comes back saying so, and the link still works.
            let short = http
                .post(format!("{origin}/portal/account/reset"))
                .header("Origin", &origin)
                .form(&[
                    ("token", reset.token.as_str()),
                    ("csrf", csrf.as_str()),
                    ("password", "🔑".repeat(7).as_str()),
                ])
                .send()
                .await
                .unwrap();
            assert!(short.status().is_success());
            assert!(short
                .text()
                .await
                .unwrap()
                .contains(r#"role="alert">Use at least 8 characters."#));
            // 1400 three-byte characters are well over the minimum but past
            // the 4096-byte limit: the form says it is too long, not too short.
            let long = http
                .post(format!("{origin}/portal/account/reset"))
                .header("Origin", &origin)
                .form(&[
                    ("token", reset.token.as_str()),
                    ("csrf", csrf.as_str()),
                    ("password", "語".repeat(1400).as_str()),
                ])
                .send()
                .await
                .unwrap();
            assert!(long.status().is_success());
            assert!(long
                .text()
                .await
                .unwrap()
                .contains(r#"role="alert">That password is too long."#));
            assert!(http
                .post(format!("{origin}/portal/account/reset"))
                .header("Origin", &origin)
                .form(&reset_form)
                .send()
                .await
                .unwrap()
                .status()
                .is_success());
            assert_eq!(
                http.post(format!("{origin}/portal/account/reset"))
                    .header("Origin", &origin)
                    .form(&reset_form)
                    .send()
                    .await
                    .unwrap()
                    .status(),
                reqwest::StatusCode::BAD_REQUEST
            );
            assert!(authority
                .portal_login(&"r".repeat(43), &before.csrf, current + 1)
                .await
                .is_err());
            let after = authority.create_portal_session(current).await.unwrap();
            assert!(authority
                .portal_local_login(
                    &after.cookie,
                    &after.csrf,
                    &"s".repeat(43),
                    ("alice", "updated alice password"),
                    &trellis_protocol::model::IdKind::Request.generate(),
                    current
                )
                .await
                .is_ok());
        }
        let cookies = jar.cookies(&portal).unwrap();
        let csrf = cookies
            .to_str()
            .unwrap()
            .split("; ")
            .find_map(|value| value.strip_prefix("__Host-trellis-portal-csrf="))
            .unwrap();
        assert!(http
            .post(format!("{origin}/portal/logout"))
            .header("Origin", &origin)
            .form(&[
                ("csrf", csrf),
                (
                    "request_id",
                    trellis_protocol::model::IdKind::Request.generate().as_str()
                )
            ])
            .send()
            .await
            .unwrap()
            .status()
            .is_success());
    }
    let key = EcdsaP256Key::generate("upstream-native-client");
    let verifier = "abcdefghijklmnopqrstuvwxyz0123456789ABCDEFG";
    let mut authorization = url::Url::parse(&format!("{origin}/authorize")).unwrap();
    authorization.query_pairs_mut().extend_pairs([
        ("client_id", "native-client".into()),
        ("redirect_uri", "http://127.0.0.1:9123/callback".into()),
        ("response_type", "code".into()),
        ("state", ulid::Ulid::generate().to_string()),
        (
            "code_challenge",
            URL_SAFE_NO_PAD.encode(Sha256::digest(verifier.as_bytes())),
        ),
        ("code_challenge_method", "S256".into()),
        ("dpop_jkt", key.public_jwk().thumbprint()),
        (
            "trellis_dpop_jwk",
            serde_json::to_string(&key.public_jwk()).unwrap(),
        ),
        (
            "authorization_details",
            serde_json::json!([{"type":"trellis_capabilities","required":[f.write],"optional":[]}])
                .to_string(),
        ),
    ]);
    let browser = tokio::process::Command::new("node")
        .args(["--test", "ts/browser/oauth_upstream.browser_driver.ts"])
        .env(
            "TRELLIS_TEST_OAUTH_AUTHORIZATION_URI",
            authorization.as_str(),
        )
        .env("TRELLIS_TEST_OIDC_ISSUER", issuer.as_str())
        .current_dir(std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../.."))
        .kill_on_drop(true)
        .output();
    let result = tokio::time::timeout(Duration::from_secs(45), browser)
        .await
        .expect("Chromium upstream flow deadline")
        .expect("Node and producer-installed Playwright Chromium are required");
    assert!(
        result.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&result.stdout),
        String::from_utf8_lossy(&result.stderr)
    );

    let initial = http.get(authorization).send().await.unwrap();
    assert_eq!(initial.status(), reqwest::StatusCode::SEE_OTHER);
    let login_url = url::Url::parse(&origin)
        .unwrap()
        .join(initial.headers()["location"].to_str().unwrap())
        .unwrap();
    let transaction = login_url
        .query_pairs()
        .find(|(name, _)| name == "transaction")
        .unwrap()
        .1
        .into_owned();
    let begin = format!("{origin}/portal/oidc/{provider}/begin?transaction={transaction}");
    let first = http.get(&begin).send().await.unwrap();
    let mut wrong_nonce = url::Url::parse(first.headers()["location"].to_str().unwrap()).unwrap();
    let pairs = wrong_nonce
        .query_pairs()
        .map(|(name, value)| {
            let value = if name == "nonce" {
                "wrong-bound-nonce".into()
            } else {
                value.into_owned()
            };
            (name.into_owned(), value)
        })
        .collect::<Vec<_>>();
    wrong_nonce.set_query(None);
    wrong_nonce.query_pairs_mut().extend_pairs(pairs);
    let rejected = dex_login(&http, wrong_nonce, &issuer, &callback, "admin@example.com").await;
    let rejected = http.get(rejected).send().await.unwrap();
    assert_eq!(
        rejected.headers()["location"].to_str().unwrap(),
        format!("/login?transaction={transaction}&error=upstream_login_failed")
    );
    let sign_in: serde_json::Value = http
        .get(format!(
            "{origin}/portal/providers?transaction={transaction}"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        sign_in["refusal"]["error"], "id_token_rejected",
        "{sign_in}"
    );
    assert_eq!(sign_in["refusal"]["fromProvider"], false, "{sign_in}");
    // Dex itself refuses a PKCE method it doesn't know and says why; the sign-in page
    // this browser returns to can show that reason, and nobody else's can.
    let refused = http.get(&begin).send().await.unwrap();
    let mut refusing = url::Url::parse(refused.headers()["location"].to_str().unwrap()).unwrap();
    let pairs = refusing
        .query_pairs()
        .map(|(name, value)| {
            let value = if name == "code_challenge_method" {
                "not-a-pkce-method".to_owned()
            } else {
                value.into_owned()
            };
            (name.into_owned(), value)
        })
        .collect::<Vec<_>>();
    refusing.set_query(None);
    refusing.query_pairs_mut().extend_pairs(pairs);
    // Dex hands the request to its connector before it validates it.
    let mut dex_refusal = refusing;
    for _ in 0..4 {
        if dex_refusal.origin() == callback.origin() {
            break;
        }
        let response = http.get(dex_refusal.clone()).send().await.unwrap();
        let location = response.headers()["location"].to_str().unwrap();
        dex_refusal = dex_refusal.join(location).unwrap();
    }
    let dex_refusal = dex_refusal.to_string();
    assert!(dex_refusal.starts_with(callback.as_str()), "{dex_refusal}");
    let returned = http.get(&dex_refusal).send().await.unwrap();
    assert_eq!(
        returned.headers()["location"].to_str().unwrap(),
        format!("/login?transaction={transaction}&error=upstream_login_failed")
    );
    let sign_in: serde_json::Value = http
        .get(format!(
            "{origin}/portal/providers?transaction={transaction}"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(sign_in["refusal"]["error"], "invalid_request", "{sign_in}");
    assert!(
        sign_in["refusal"]["description"]
            .as_str()
            .is_some_and(|description| description.contains("not-a-pkce-method")),
        "{sign_in}"
    );
    assert!(sign_in["refusal"]["provider"].is_string(), "{sign_in}");
    let failures: Vec<serde_json::Value> = sqlx::query_scalar(
        "SELECT data_json FROM trellis_platform.security_audit
         WHERE target_id = $1 AND kind = 'login.failed' AND actor_principal_id IS NULL",
    )
    .bind(&transaction)
    .fetch_all(authority.pool())
    .await
    .unwrap();
    assert!(failures
        .iter()
        .any(|row| row["reason"] == "id_token_rejected"));
    let rejection = failures
        .iter()
        .find(|row| row["reason"] == "invalid_request")
        .unwrap();
    assert_eq!(rejection["providerId"], provider);
    assert!(!rejection.to_string().contains("not-a-pkce-method"));
    // A second callback cannot consume the same flow, but the attempt
    // remains discoverable alongside the refusal on this browser session.
    assert!(http
        .get(&dex_refusal)
        .send()
        .await
        .unwrap()
        .status()
        .is_client_error());
    let replay: serde_json::Value = sqlx::query_scalar(
        "SELECT data_json FROM trellis_platform.security_audit
         WHERE target_id = $1 AND kind = 'login.failed' AND data_json->>'reason' = 'callback_expired'",
    ).bind(rejection["sessionId"].as_str().unwrap()).fetch_one(authority.pool()).await.unwrap();
    assert_eq!(replay["sessionId"], rejection["sessionId"]);
    let stranger: serde_json::Value = reqwest::Client::builder()
        .no_proxy()
        .add_root_certificate(reqwest::Certificate::from_pem(certificate.pem.as_bytes()).unwrap())
        .build()
        .unwrap()
        .get(format!(
            "{origin}/portal/providers?transaction={transaction}"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(stranger.get("refusal").is_none(), "{stranger}");
    let retry = http.get(&begin).send().await.unwrap();
    let upstream_authorize =
        url::Url::parse(retry.headers()["location"].to_str().unwrap()).unwrap();
    userinfo_mode.store(2, std::sync::atomic::Ordering::SeqCst);
    let verified = dex_login(
        &http,
        upstream_authorize,
        &issuer,
        &callback,
        "admin@example.com",
    )
    .await;
    let logged_in = http.get(verified).send().await.unwrap();
    assert_eq!(logged_in.status(), reqwest::StatusCode::SEE_OTHER);
    let mut conn = authority.pool().acquire().await.unwrap();
    let profile = super::super::rpc_users::read_user(&authority, &mut conn, &f.principal, true)
        .await
        .unwrap();
    assert_eq!(profile.principal_id.to_string(), f.principal);
    assert_eq!(profile.email.as_deref(), Some("admin@example.com"));
    assert!(profile.email_verified);
    let separate =
        super::super::rpc_users::read_user(&authority, &mut conn, &shadow.to_string(), true)
            .await
            .unwrap();
    drop(conn);
    assert_ne!(separate.principal_id.to_string(), f.principal);
    assert_eq!(separate.email.as_deref(), Some("admin@example.com"));
    assert!(!separate.email_verified);
    assert_eq!(profile.given_name.as_deref(), Some("UserInfo given"));
    assert_eq!(profile.display_name, "Alice");
    let consent = http
        .get(format!("{origin}/portal/authorization/{transaction}"))
        .send()
        .await
        .unwrap()
        .json::<serde_json::Value>()
        .await
        .unwrap();
    assert_eq!(consent["capabilities"][0]["capabilityId"], f.write);
    assert_eq!(consent["capabilities"][0]["available"], true);

    // OIDC sign-in started from the device approval page, which has no OAuth
    // transaction, returns there signed in: the review is then refused only for
    // its code, not for a missing login.
    let review = trellis_protocol::model::IdKind::Review.generate();
    let review_jar = Arc::new(reqwest::cookie::Jar::default());
    let review_http = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .cookie_provider(review_jar.clone())
        .add_root_certificate(reqwest::Certificate::from_pem(certificate.pem.as_bytes()).unwrap())
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap();
    let inspect = |csrf: String| {
        review_http
            .post(format!("{origin}/portal/device-review/inspect"))
            .header("Origin", &origin)
            .form(&[
                ("csrf", csrf),
                ("review_id", review.clone()),
                ("code", "ABCDEFGH".to_owned()),
            ])
            .send()
    };
    let page = review_http
        .get(format!("{origin}/device-enrollment?reviewId={review}"))
        .send()
        .await
        .unwrap();
    assert!(page.status().is_success());
    let review_csrf = review_jar
        .cookies(&url::Url::parse(&origin).unwrap())
        .unwrap()
        .to_str()
        .unwrap()
        .split("; ")
        .find_map(|value| value.strip_prefix("__Host-trellis-portal-csrf="))
        .unwrap()
        .to_owned();
    assert_eq!(
        inspect(review_csrf.clone()).await.unwrap().status(),
        reqwest::StatusCode::UNAUTHORIZED
    );
    let started = review_http
        .get(format!(
            "{origin}/portal/oidc/{provider}/begin?review={review}"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(started.status(), reqwest::StatusCode::SEE_OTHER);
    let upstream_review = url::Url::parse(started.headers()["location"].to_str().unwrap()).unwrap();
    let returned = dex_login(
        &review_http,
        upstream_review,
        &issuer,
        &callback,
        "admin@example.com",
    )
    .await;
    let finished = review_http.get(returned).send().await.unwrap();
    assert_eq!(finished.status(), reqwest::StatusCode::SEE_OTHER);
    assert_eq!(
        finished.headers()["location"].to_str().unwrap(),
        format!("/device-enrollment?reviewId={review}")
    );
    assert_eq!(
        inspect(review_csrf).await.unwrap().status(),
        reqwest::StatusCode::FORBIDDEN
    );
    let portal = url::Url::parse(&origin).unwrap();
    let cookies = jar.cookies(&portal).unwrap();
    let csrf = cookies
        .to_str()
        .unwrap()
        .split("; ")
        .find_map(|value| value.strip_prefix("__Host-trellis-portal-csrf="))
        .unwrap();
    let approved = http
        .post(format!("{origin}/portal/approve"))
        .header("Origin", &origin)
        .form(&[
            ("transaction", transaction.as_str()),
            ("presentation", consent["presentationId"].as_str().unwrap()),
            ("csrf", csrf),
            ("decision", "approve"),
            ("approved", f.write.as_str()),
        ])
        .send()
        .await
        .unwrap();
    assert_eq!(approved.status(), reqwest::StatusCode::SEE_OTHER);
    let code = url::Url::parse(approved.headers()["location"].to_str().unwrap())
        .unwrap()
        .query_pairs()
        .find(|(name, _)| name == "code")
        .unwrap()
        .1
        .into_owned();
    let ephemeral = nkeys::KeyPair::new_user();
    let runtime = URL_SAFE_NO_PAD.encode([18; 16]);
    let proof = super::super::oauth::engine_tests::dpop(
        &key,
        &runtime,
        &ephemeral,
        &format!("{origin}/token"),
    )
    .await;
    let token_request = http.post(format!("{origin}/token")).form(&[
        ("grant_type", "authorization_code"),
        ("client_id", "native-client"),
        ("code", code.as_str()),
        ("redirect_uri", "http://127.0.0.1:9123/callback"),
        ("code_verifier", verifier),
        ("trellis_runtime_id", runtime.as_str()),
        ("trellis_session_nkey", ephemeral.public_key().as_str()),
    ]);
    let challenge = token_request
        .try_clone()
        .unwrap()
        .header("DPoP", proof)
        .send()
        .await
        .unwrap();
    assert_eq!(challenge.status(), reqwest::StatusCode::BAD_REQUEST);
    let nonce = challenge.headers()["DPoP-Nonce"]
        .to_str()
        .unwrap()
        .to_owned();
    assert_eq!(
        challenge.json::<serde_json::Value>().await.unwrap()["error"],
        "use_dpop_nonce"
    );
    let proof = super::super::oauth::engine_tests::dpop_with_nonce(
        &key,
        &runtime,
        &ephemeral,
        &format!("{origin}/token"),
        Some(&nonce),
    )
    .await;
    let token = token_request.header("DPoP", proof).send().await.unwrap();
    assert_eq!(token.status(), reqwest::StatusCode::OK);
    let tokens = token
        .json::<super::super::oauth::TrellisTokenResponse>()
        .await
        .unwrap();
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64;
    let admitted = crate::platform::auth::tests::admit_credential(
        &authority,
        tokens.trellis_admission.as_bytes(),
        &ephemeral.public_key(),
        now,
    )
    .await
    .unwrap();
    assert_eq!(admitted.authority.unsigned.principal_id, f.principal);
    assert_eq!(
        admitted
            .authority
            .unsigned
            .capabilities
            .iter()
            .map(|capability| capability.capability_id.as_str())
            .collect::<Vec<_>>(),
        vec![f.write.as_str()]
    );
    // Both mapped roles contribute only through claims verified by the real IdP flow.
    let login: String = sqlx::query_scalar(
        "SELECT login_session_id \
         FROM trellis_platform.login_sessions \
         WHERE principal_id = $1 \
           AND provider_id = $2 \
         ORDER BY observation_order DESC \
         LIMIT 1",
    )
    .bind(&f.principal)
    .bind(&provider)
    .fetch_one(authority.pool())
    .await
    .unwrap();
    let mut conn = authority.pool().acquire().await.unwrap();
    let access =
        crate::platform::auth::policy::entitlements(&mut conn, &f.principal, Some(&login), now)
            .await
            .unwrap();
    drop(conn);
    assert!(access.contains_key(&f.read));
    assert!(access.contains_key(&f.write));
    let delete = trellis_runtime_apis::__types::trellis::AuthOIDCRoleMappingDeleteRequest {
        mapping_id: mapping_id.parse().unwrap(),
        expected_revision: trellis_runtime_apis::__types::trellis::AuthRevision(1.into()),
        idempotency_key: trellis_protocol::model::Ulid::generate_for(
            trellis_protocol::model::IdKind::IdempotencyKey,
        )
        .into(),
        extra: Default::default(),
    };
    let delete_identity = mutation(&f.admin, &delete);
    let deleted = crate::platform::auth::rpc_users::delete_mapping(
        &authority,
        &delete_identity,
        &delete,
        now,
    )
    .await
    .unwrap();
    let mut conn = authority.pool().acquire().await.unwrap();
    let access =
        crate::platform::auth::policy::entitlements(&mut conn, &f.principal, Some(&login), now)
            .await
            .unwrap();
    drop(conn);
    assert!(!access.contains_key(&f.read));
    assert!(!access.contains_key(&f.write));
    assert_eq!(
        crate::platform::auth::rpc_users::delete_mapping(
            &authority,
            &delete_identity,
            &delete,
            now + 1
        )
        .await
        .unwrap(),
        deleted
    );
    // A first OIDC sign-in from someone nobody linked creates their account
    // only once the app they are signing in to allows it.
    // Each attempt is a fresh browser, so none reuses an earlier Portal login.
    let begin_company_sign_in = || async {
        let newcomer_http = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .cookie_provider(Arc::new(reqwest::cookie::Jar::default()))
            .add_root_certificate(
                reqwest::Certificate::from_pem(certificate.pem.as_bytes()).unwrap(),
            )
            .timeout(Duration::from_secs(10))
            .build()
            .unwrap();
        let key = EcdsaP256Key::generate("newcomer");
        let mut authorize = url::Url::parse(&format!("{origin}/authorize")).unwrap();
        authorize.query_pairs_mut().extend_pairs([
            ("client_id", "native-client".to_owned()),
            ("redirect_uri", "http://127.0.0.1:9123/callback".into()),
            ("response_type", "code".into()),
            ("state", ulid::Ulid::generate().to_string()),
            (
                "code_challenge",
                URL_SAFE_NO_PAD.encode(Sha256::digest(verifier.as_bytes())),
            ),
            ("code_challenge_method", "S256".into()),
            ("dpop_jkt", key.public_jwk().thumbprint()),
            (
                "trellis_dpop_jwk",
                serde_json::to_string(&key.public_jwk()).unwrap(),
            ),
            (
                "authorization_details",
                serde_json::json!([{"type":"trellis_capabilities","required":[f.write],"optional":[]}])
                    .to_string(),
            ),
        ]);
        let initial = newcomer_http.get(authorize).send().await.unwrap();
        let transaction = url::Url::parse(&origin)
            .unwrap()
            .join(initial.headers()["location"].to_str().unwrap())
            .unwrap()
            .query_pairs()
            .find(|(name, _)| name == "transaction")
            .unwrap()
            .1
            .into_owned();
        let begin = newcomer_http
            .get(format!(
                "{origin}/portal/oidc/{provider}/begin?transaction={transaction}"
            ))
            .send()
            .await
            .unwrap();
        (transaction, begin, newcomer_http)
    };
    let company_sign_in = || async {
        let (transaction, begin, newcomer_http) = begin_company_sign_in().await;
        let upstream = url::Url::parse(begin.headers()["location"].to_str().unwrap()).unwrap();
        let returned = dex_login(
            &newcomer_http,
            upstream,
            &issuer,
            &callback,
            "newcomer@example.com",
        )
        .await;
        let response = newcomer_http.get(returned).send().await.unwrap();
        (transaction, response, newcomer_http)
    };
    let newcomer = || {
        let pool = authority.pool().clone();
        let provider = provider.clone();
        let principal = f.principal.clone();
        async move {
            sqlx::query_scalar::<_, String>(
                "SELECT principal_id FROM trellis_platform.provider_identities \
                 WHERE provider = $1 AND principal_id != $2",
            )
            .bind(&provider)
            .bind(&principal)
            .fetch_optional(&pool)
            .await
            .unwrap()
        }
    };
    let (transaction, refused, browser) = company_sign_in().await;
    assert_eq!(
        refused.headers()["location"].to_str().unwrap(),
        format!("/login?transaction={transaction}&error=upstream_login_failed")
    );
    let sign_in: serde_json::Value = browser
        .get(format!(
            "{origin}/portal/providers?transaction={transaction}"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        sign_in["refusal"]["error"], "no_linked_account",
        "{sign_in}"
    );
    assert_eq!(newcomer().await, None);
    let mut conn = authority.pool().acquire().await.unwrap();
    let revision = super::super::rpc_credentials::read_client(&mut conn, "native-client")
        .await
        .unwrap()
        .revision;
    drop(conn);
    let allow = trellis_runtime_apis::__types::trellis::AuthOAuthClientSignUpUpdateRequest {
        client_id: "native-client".to_string().into(),
        sign_up: trellis_runtime_apis::__types::trellis::AuthOAuthClientSignUp {
            password: false,
            providers: true,
            extra: Default::default(),
        },
        expected_revision: revision,
        idempotency_key: trellis_protocol::model::Ulid::generate_for(
            trellis_protocol::model::IdKind::IdempotencyKey,
        )
        .into(),
        extra: Default::default(),
    };
    super::super::rpc_credentials::update_client_sign_up(
        &authority,
        &mutation(&f.admin, &allow),
        &allow,
        now,
    )
    .await
    .unwrap();
    let (transaction, signed_up, _) = company_sign_in().await;
    assert_eq!(
        signed_up.headers()["location"].to_str().unwrap(),
        format!("/consent?transaction={transaction}")
    );
    let created = newcomer()
        .await
        .expect("the OIDC sign-in created a linked account");
    let mut conn = authority.pool().acquire().await.unwrap();
    let profile = super::super::rpc_users::read_user(&authority, &mut conn, &created, true)
        .await
        .unwrap();
    drop(conn);
    assert_eq!(profile.email.as_deref(), Some("newcomer@example.com"));
    // Signing in again finds the same account rather than creating another.
    let (_, again, _) = company_sign_in().await;
    assert!(again.status().is_redirection());
    assert_eq!(newcomer().await, Some(created.clone()));
    // A service that deletes people upstream finds the account by the subject
    // the IdP issues, deletes it, and the person's next sign-in starts over.
    let (challenge, pkce) = openidconnect::PkceCodeChallenge::new_random_sha256();
    let (authorization, _, nonce) = upstream
        .authorize_url(
            openidconnect::core::CoreAuthenticationFlow::AuthorizationCode,
            openidconnect::CsrfToken::new_random,
            openidconnect::Nonce::new_random,
        )
        .set_pkce_challenge(challenge)
        .url();
    let fresh_http = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .cookie_provider(Arc::new(reqwest::cookie::Jar::default()))
        .add_root_certificate(reqwest::Certificate::from_pem(certificate.pem.as_bytes()).unwrap())
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap();
    let code = dex_login(
        &fresh_http,
        authorization,
        &issuer,
        &callback,
        "newcomer@example.com",
    )
    .await
    .query_pairs()
    .find(|(name, _)| name == "code")
    .unwrap()
    .1
    .into_owned();
    let newcomer_subject = upstream
        .exchange_code(openidconnect::AuthorizationCode::new(code))
        .unwrap()
        .set_pkce_verifier(pkce)
        .request_async(&upstream_http)
        .await
        .unwrap()
        .id_token()
        .unwrap()
        .claims(&upstream.id_token_verifier(), &nonce)
        .unwrap()
        .subject()
        .as_str()
        .to_owned();
    let find_newcomer = || {
        let authority = Arc::clone(&authority);
        let provider = provider.clone();
        let newcomer_subject = newcomer_subject.clone();
        async move {
            let input = trellis_runtime_apis::__types::trellis::AuthUserFindRequest {
                user_id: None,
                identity: Some(
                    trellis_runtime_apis::__types::trellis::AuthUserFindIdentity {
                        provider_id: provider.parse().unwrap(),
                        subject: newcomer_subject,
                        extra: Default::default(),
                    },
                ),
                extra: Default::default(),
            };
            let mut conn = authority.pool().acquire().await.unwrap();
            super::super::rpc_users::find_user(&authority, &mut conn, &input)
                .await
                .unwrap()
                .found
        }
    };
    let found = find_newcomer()
        .await
        .expect("the sign-in's subject finds its account");
    assert_eq!(found.user.principal_id.to_string(), created);
    assert_eq!(found.identities.len(), 1);
    assert_eq!(found.identities[0].subject, newcomer_subject);
    let delete = trellis_runtime_apis::__types::trellis::AuthUserDeleteRequest {
        user_id: found.user.principal_id,
        expected_revision: found.user.account.as_ref().unwrap().principal.revision,
        idempotency_key: trellis_protocol::model::Ulid::generate_for(
            trellis_protocol::model::IdKind::IdempotencyKey,
        )
        .into(),
        extra: Default::default(),
    };
    super::super::rpc_users::delete_user(&authority, &mutation(&f.admin, &delete), &delete, now)
        .await
        .unwrap();
    assert!(find_newcomer().await.is_none());
    let retry = trellis_runtime_apis::__types::trellis::AuthUserDeleteRequest {
        idempotency_key: trellis_protocol::model::Ulid::generate_for(
            trellis_protocol::model::IdKind::IdempotencyKey,
        )
        .into(),
        ..delete
    };
    assert!(matches!(
        super::super::rpc_users::delete_user(&authority, &mutation(&f.admin, &retry), &retry, now)
            .await,
        Err(AuthError::NotFound(_))
    ));
    let (transaction, signed_up, _) = company_sign_in().await;
    assert_eq!(
        signed_up.headers()["location"].to_str().unwrap(),
        format!("/consent?transaction={transaction}")
    );
    let recreated = newcomer()
        .await
        .expect("the next sign-in creates a new account");
    assert_ne!(recreated, created);
    assert_eq!(
        find_newcomer().await.unwrap().user.principal_id.to_string(),
        recreated
    );
    // An administrator can withdraw the pin while the issuer still needs the
    // private CA (issue #59). The removal is saved, and later sign-ins reach
    // the issuer through the system store alone, which refuses it.
    let mut conn = authority.pool().acquire().await.unwrap();
    let before_unpin = super::super::rpc_users::read_provider(&mut conn, &provider)
        .await
        .unwrap();
    drop(conn);
    let pin_change = |fingerprint, expected_revision: u64| {
        trellis_runtime_apis::__types::trellis::AuthOIDCProviderPutRequest {
            client_secret: None,
            certificate_fingerprint: Some(fingerprint),
            prompt_after_sign_out: None,
            expected_revision: expected_revision.into(),
            idempotency_key: trellis_protocol::model::Ulid::generate_for(
                trellis_protocol::model::IdKind::IdempotencyKey,
            )
            .into(),
            ..put.clone()
        }
    };
    let unpin = pin_change(
        trellis_runtime_apis::__types::Nullable::Null,
        before_unpin.revision.0 .0,
    );
    let unpinned = super::super::rpc_users::put_oidc_provider(
        engine.server.store().clone(),
        mutation(&f.admin, &unpin),
        unpin,
        now,
    )
    .await
    .expect("removing a pin the issuer still needs is saved");
    assert_eq!(unpinned.provider.certificate_fingerprint, None);
    let (_, refused, _) = begin_company_sign_in().await;
    // Without the pin Trellis cannot reach the issuer, so the sign-in goes
    // back to the sign-in page, which shows the failure's reference, instead
    // of to the issuer.
    let back = refused
        .headers()
        .get(reqwest::header::LOCATION)
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
        .to_owned();
    assert_eq!(
        refused.status(),
        reqwest::StatusCode::SEE_OTHER,
        "sign-in must not reach the issuer through the removed pin"
    );
    assert!(
        back.starts_with("/login?") && !back.contains(issuer.as_str()),
        "the refused sign-in returns to the sign-in page: {back}"
    );
    // Pinning it again restores sign-in, so the refusal above was the trust
    // store and nothing else.
    let repin = pin_change(
        trellis_runtime_apis::__types::Nullable::Value(trellis_rs::auth::certificate_fingerprint(
            &fixture_ca,
        )),
        unpinned.provider.revision.0 .0,
    );
    let repinned = super::super::rpc_users::put_oidc_provider(
        engine.server.store().clone(),
        mutation(&f.admin, &repin),
        repin,
        now,
    )
    .await
    .unwrap();
    let (_, restored, _) = begin_company_sign_in().await;
    assert_eq!(restored.status(), reqwest::StatusCode::SEE_OTHER);
    // Turning the only provider off turns OIDC sign-in off: a sign-in already
    // at the provider no longer completes, and the Portal offers no provider.
    let (transaction, begin, browser) = begin_company_sign_in().await;
    let upstream = url::Url::parse(begin.headers()["location"].to_str().unwrap()).unwrap();
    let state_change =
        |revision| trellis_runtime_apis::__types::trellis::AuthOIDCProviderMutationRequest {
            provider_id: repinned.provider.provider_id,
            expected_revision: revision,
            idempotency_key: trellis_protocol::model::Ulid::generate_for(
                trellis_protocol::model::IdKind::IdempotencyKey,
            )
            .into(),
            extra: Default::default(),
        };
    let off = state_change(repinned.provider.revision);
    let off =
        super::super::rpc_users::disable_provider(&authority, &mutation(&f.admin, &off), &off, now)
            .await
            .unwrap();
    let returned = dex_login(
        &browser,
        upstream,
        &issuer,
        &callback,
        "newcomer@example.com",
    )
    .await;
    let refused = browser.get(returned).send().await.unwrap();
    assert_eq!(
        refused.headers()["location"].to_str().unwrap(),
        format!("/login?transaction={transaction}&error=upstream_login_failed")
    );
    let sign_in: serde_json::Value = browser
        .get(format!(
            "{origin}/portal/providers?transaction={transaction}"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        sign_in["refusal"]["error"], "provider_unavailable",
        "{sign_in}"
    );
    let offered = || async {
        http.get(format!("{origin}/portal/providers"))
            .send()
            .await
            .unwrap()
            .json::<serde_json::Value>()
            .await
            .unwrap()["providers"]
            .clone()
    };
    assert_eq!(offered().await, serde_json::json!([]));
    // Turned back on, the Portal offers it again.
    let on = state_change(off.revision);
    super::super::rpc_users::enable_provider(&authority, &mutation(&f.admin, &on), &on, now)
        .await
        .unwrap();
    assert_eq!(
        offered().await[0]["providerId"],
        repinned.provider.provider_id.to_string()
    );
    shutdown.cancel();
    server.await.unwrap().unwrap();
    proxy_handle.graceful_shutdown(Some(Duration::from_secs(3)));
    proxy_server.await.unwrap().unwrap();
    idp.kill().await.unwrap();
    idp.wait().await.unwrap();
    // With the issuer offline, an exact retry of the pinned creation, as after
    // a lost response, replays its recorded result instead of failing to read
    // the issuer's certificate (issue #62).
    assert!(
        trellis_rs::auth::presented_issuer(issuer.host_str().unwrap(), issuer.port().unwrap())
            .await
            .is_none(),
        "the issuer must be offline for the retry"
    );
    assert_eq!(
        super::super::rpc_users::put_oidc_provider(
            engine.server.store().clone(),
            put_identity,
            put,
            now
        )
        .await
        .expect("an exact retry of a completed Put replays its result"),
        pinned
    );
}

#[tokio::test]
async fn a_deleted_provider_frees_its_issuer_for_a_new_provider() {
    let f = fixture().await;
    let authority = f.store.clone();
    let register = |provider_id: String| {
        let authority = Arc::clone(&authority);
        let admin = f.admin.clone();
        async move {
            let registration = super::super::lifecycle::OidcProviderRegistration {
                provider_id,
                issuer: "https://tenant.example.com/".into(),
                display_name: "Company identity".into(),
                client_id: "trellis".into(),
                sealed_client_secret: None,
                issuer_certificate: None,
                config: serde_json::json!({"scopes": []}),
                claim_freshness_seconds: 300,
                expected_revision: 0,
            };
            let identity = mutation(&admin, &registration);
            authority
                .transaction("test_register_oidc_provider", |tx| {
                    let authority = Arc::clone(&authority);
                    let registration = &registration;
                    let identity = &identity;
                    Box::pin(async move {
                        authority
                            .register_oidc_provider_in_transaction(tx, identity, registration, NOW)
                            .await
                    })
                })
                .await
        }
    };
    let first = trellis_protocol::model::IdKind::OidcProvider.generate();
    register(first.clone()).await.unwrap();
    // Two live providers cannot share an issuer, and the refusal says why.
    match register(trellis_protocol::model::IdKind::OidcProvider.generate()).await {
        Err(AuthError::Invalid(detail)) => assert!(detail.contains("already uses this issuer")),
        other => panic!("a second live provider with the same issuer: {other:?}"),
    }
    let delete = trellis_runtime_apis::__types::trellis::AuthOIDCProviderMutationRequest {
        provider_id: first.parse().unwrap(),
        expected_revision: trellis_runtime_apis::__types::trellis::AuthRevision(1.into()),
        idempotency_key: trellis_protocol::model::Ulid::generate_for(
            trellis_protocol::model::IdKind::IdempotencyKey,
        )
        .into(),
        extra: Default::default(),
    };
    super::super::rpc_users::delete_provider(
        &authority,
        &mutation(&f.admin, &delete),
        &delete,
        NOW + 1,
    )
    .await
    .unwrap();
    register(trellis_protocol::model::IdKind::OidcProvider.generate())
        .await
        .unwrap();
}
