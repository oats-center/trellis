//! OAuth protocol processing stays in oauth-as; this adapter authenticates
//! Trellis request selection and reevaluates durable grants before admission.

use std::{
    sync::{Arc, Mutex},
    time::{Duration, Instant, SystemTime},
};

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use oauth_as::{
    authorization::{AuthorizationRequest, AuthorizationResponse},
    client::ClientId,
    error::{ErrorCode, ErrorResponse},
    jwt::{JwsVerifiers, P256Verifier},
    rate_limit::FixedWindowRateLimiter,
    server::{
        AuthorizationServer, ClientCredential, ServerConfig, SystemClock, TokenRequest,
        TokenRequestContext, UserApproval,
    },
    store::Storage,
    token::TokenResponse,
};
use rusqlite::{params, OptionalExtension};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use trellis_protocol::{
    sign_oauth_admission, verify_oauth_admission, OAuthAdmission, OAuthAdmissionBinding,
    OAUTH_ADMISSION_FORMAT_V1,
};

use super::super::sqlite::blocking;
use super::super::{
    policy::evaluate, AdmissionIdentity, AuthError, Credential, GrantApproval, Mutation,
    SqliteAuthorizationStore,
};
use super::{OAuthStorage, RequestedAuthority, TokenBinding};

pub(crate) struct OAuthEngine {
    pub(crate) server: AuthorizationServer<OAuthStorage>,
    pub(super) verifiers: JwsVerifiers,
    pub(super) device_entries: FixedWindowRateLimiter,
    pub(super) upstream_http: super::oidc::UpstreamClients,
    documents: super::ClientDocuments,
    pub(super) avatars: super::super::avatars::Avatars,
    nonces: Mutex<super::nonce::DpopNonces>,
    /// What an OIDC provider reported when it refused a sign-in, kept for
    /// the page the person returns to. Keyed by the portal session and the
    /// sign-in's transaction or device review, so a link alone cannot make the
    /// page show text.
    pub(super) upstream_refusals:
        Mutex<std::collections::HashMap<(String, String), super::upstream_http::Refusal>>,
    /// Installation TLS this listener serves, for the always-on user notice.
    generated_tls: std::sync::OnceLock<bool>,
    /// Runtime connection used when a Portal approval provisions device storage.
    operational: std::sync::OnceLock<async_nats::Client>,
    /// Root authority store owning global users and Portal sessions when this
    /// engine serves a non-default workspace tenant cell.
    portal_authority: std::sync::OnceLock<Arc<SqliteAuthorizationStore>>,
    /// Active workspace tenant cells attached to the root OAuth engine.
    tenant_cells: std::sync::OnceLock<crate::tenant_cells::TenantCells>,
}

/// Host nonce challenges are distinct from the library's protocol failures.
#[derive(Debug)]
pub(crate) enum TokenError {
    OAuth(ErrorResponse),
    UseDpopNonce(String),
}

impl From<ErrorResponse> for TokenError {
    fn from(error: ErrorResponse) -> Self {
        Self::OAuth(error)
    }
}

/// Never Debug-format token-response extensions: admission is a credential too.
#[derive(Deserialize, Serialize)]
pub(crate) struct TrellisTokenResponse {
    #[serde(flatten)]
    pub(crate) oauth: TokenResponse,
    pub(crate) trellis_admission: String,
}

impl SqliteAuthorizationStore {
    pub(in crate::platform::auth) fn oauth_family_deadline_in(
        &self,
        connection: &crate::platform::auth::sqlite::Connection,
        grant: &str,
        family: &str,
        now: i64,
    ) -> Result<i64, AuthError> {
        connection
            .query_row(
                "SELECT expires_at FROM auth_oauth_families \
                WHERE family_lookup_hash=?1 \
                AND oauth_grant_id=?2 \
                AND revoked_at IS NULL \
                AND expires_at>?3",
                params![
                    URL_SAFE_NO_PAD.encode(Sha256::digest(family.as_bytes())),
                    grant,
                    now
                ],
                |row| row.get(0),
            )
            .optional()?
            .ok_or(AuthError::Denied)
    }

    /// Shared token/RPC minting owner: original family and current grant policy,
    /// never a rotated refresh secret or a different family's lifetime.
    pub(in crate::platform::auth) fn sign_oauth_admission_in(
        &self,
        connection: &crate::platform::auth::sqlite::Connection,
        identity: &AdmissionIdentity,
        ephemeral_nkey: &str,
        current: &super::super::policy::Evaluation,
        now: i64,
    ) -> Result<trellis_protocol::SignedOAuthAdmission, AuthError> {
        self.current_signer(connection)?;
        let (Credential::OAuthGrant(grant), Some(family)) =
            (&identity.credential, &identity.refresh_family_id)
        else {
            return Err(AuthError::Denied);
        };
        if !current.required_missing.is_empty() {
            return Err(AuthError::RequiredMissing);
        }
        let deadline = self.oauth_family_deadline_in(connection, grant, family, now)?;
        let (principal, login, client, kind, value, jkt): (
            String,
            String,
            String,
            String,
            String,
            String,
        ) = connection.query_row(
            "SELECT principal_id,login_session_id,client_id,binding_kind,binding_value,\
            durable_dpop_jkt \
            FROM auth_oauth_grants \
            WHERE oauth_grant_id=?1",
            [grant],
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
        )?;
        if principal != current.principal_id {
            return Err(AuthError::Denied);
        }
        let binding = match kind.as_str() {
            "browser" => OAuthAdmissionBinding::Browser {
                browser_origin: value,
            },
            "native" => OAuthAdmissionBinding::Native {
                native_dpop_jkt: value,
            },
            _ => return Err(AuthError::Denied),
        };
        let (kind, key) = nkeys::from_public_key(ephemeral_nkey).map_err(|_| AuthError::Denied)?;
        if nkeys::KeyPairType::from(kind) != nkeys::KeyPairType::User
            || URL_SAFE_NO_PAD.encode(key) != identity.session_public_key
        {
            return Err(AuthError::Denied);
        }
        let admission_ttl = i64::from(self.settings.oauth_admission_lifetime_seconds);
        let expires = current
            .not_after
            .min(deadline)
            .min(now.saturating_add(admission_ttl));
        if expires <= now {
            return Err(AuthError::Denied);
        }
        Ok(sign_oauth_admission(
            OAuthAdmission {
                format: OAUTH_ADMISSION_FORMAT_V1.into(),
                issuer_key_id: self.current_issuer(connection)?.key_id,
                trellis_instance_id: self.settings.instance_id.clone(),
                transport_audience: self.settings.account.clone(),
                oauth_grant_id: grant.clone(),
                refresh_family_id: family.clone(),
                login_session_id: login,
                principal_id: principal,
                client_id: client,
                binding,
                persistent_dpop_jkt: jkt,
                runtime_id: identity.runtime_id.clone(),
                transport_public_key: trellis_protocol::TransportPublicKey::nkey_ed25519(
                    ephemeral_nkey,
                ),
                issued_at: now,
                not_before: now,
                expires_at: expires,
            },
            &self.current_signer(connection)?,
        )?)
    }

    pub(in crate::platform::auth) fn provisioned_admission_identity_in(
        &self,
        connection: &crate::platform::auth::sqlite::Connection,
        credential: &[u8],
        ephemeral_nkey: &str,
        inbox_prefix: &str,
        now: i64,
    ) -> Result<AdmissionIdentity, AuthError> {
        if credential.is_empty() || credential.len() > 64 * 1024 {
            return Err(AuthError::Denied);
        }
        let unsigned =
            serde_json::from_slice::<trellis_protocol::SignedProvisionedAdmission>(credential)
                .map_err(|_| AuthError::Denied)?;
        let public_key: String = connection
            .query_row(
                // A waiting service claim's identity signs in the same way;
                // its session may only submit the service's own build.
                "SELECT identity_public_key \
                FROM auth_provisioned_identities \
                WHERE identity_key_id=?1 \
                AND state='active' \
                UNION ALL SELECT identity_public_key FROM auth_service_claims \
                WHERE identity_key_id=?1 AND state='waiting' LIMIT 1",
                [&unsigned.credential.credential_id],
                |row| row.get(0),
            )
            .optional()?
            .ok_or(AuthError::Denied)?;
        let expected_key = trellis_protocol::TransportPublicKey::nkey_ed25519(ephemeral_nkey);
        let body = trellis_protocol::verify_provisioned_admission(
            credential,
            &public_key,
            &self.settings.instance_id,
            &self.settings.account,
            &expected_key,
            now,
        )
        .map_err(|_| AuthError::Denied)?;
        let body = body.credential;
        let credential = super::super::Credential::ProvisionedIdentity(body.credential_id);
        super::super::authorization_sessions::credential_snapshot(connection, &credential, now)?;
        let (_, key) = nkeys::from_public_key(ephemeral_nkey).map_err(|_| AuthError::Denied)?;
        Ok(AdmissionIdentity {
            credential,
            refresh_family_id: None,
            runtime_id: body.runtime_id,
            session_public_key: URL_SAFE_NO_PAD.encode(key),
            inbox_prefix: inbox_prefix.to_owned(),
        })
    }

    pub(in crate::platform::auth) fn oauth_admission_identity_in(
        &self,
        connection: &crate::platform::auth::sqlite::Connection,
        credential: &[u8],
        ephemeral_nkey: &str,
        inbox_prefix: &str,
        now: i64,
    ) -> Result<AdmissionIdentity, AuthError> {
        if credential.is_empty() || credential.len() > 64 * 1024 {
            return Err(AuthError::Denied);
        }
        let unverified: trellis_protocol::SignedOAuthAdmission =
            serde_json::from_slice(credential).map_err(|_| AuthError::Denied)?;
        let issuer = Self::resolve_issuer_in(connection, &unverified.credential.issuer_key_id)?;
        let expected_key = trellis_protocol::TransportPublicKey::nkey_ed25519(ephemeral_nkey);
        let admission = verify_oauth_admission(
            credential,
            &issuer,
            &self.settings.instance_id,
            &self.settings.account,
            &expected_key,
            now,
            300,
        )?;
        let body = admission.credential;
        let grant: Option<(String, String, String, String, String, String)> = connection
            .query_row(
                "SELECT principal_id,login_session_id,client_id,binding_kind,binding_value,\
                durable_dpop_jkt \
                FROM auth_oauth_grants \
                WHERE oauth_grant_id=?1 \
                AND revoked_at IS NULL \
                AND expires_at>?2",
                params![body.oauth_grant_id, now],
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
            .optional()?;
        let (principal, login, client, kind, value, jkt) = grant.ok_or(AuthError::Denied)?;
        let binding_matches = match &body.binding {
            OAuthAdmissionBinding::Browser { browser_origin } => {
                kind == "browser" && browser_origin == &value
            }
            OAuthAdmissionBinding::Native { native_dpop_jkt } => {
                kind == "native" && native_dpop_jkt == &value
            }
        };
        let live_family: bool = connection.query_row(
            "SELECT EXISTS(SELECT 1 \
            FROM auth_oauth_families \
            WHERE family_lookup_hash=?1 \
            AND oauth_grant_id=?2 \
            AND revoked_at IS NULL \
            AND expires_at>?3)",
            params![
                URL_SAFE_NO_PAD.encode(Sha256::digest(body.refresh_family_id.as_bytes())),
                body.oauth_grant_id,
                now
            ],
            |row| row.get(0),
        )?;
        if principal != body.principal_id
            || login != body.login_session_id
            || client != body.client_id
            || jkt != body.persistent_dpop_jkt
            || !binding_matches
            || !live_family
        {
            return Err(AuthError::Denied);
        }
        let (_, key) = nkeys::from_public_key(ephemeral_nkey).map_err(|_| AuthError::Denied)?;
        Ok(AdmissionIdentity {
            credential: Credential::OAuthGrant(body.oauth_grant_id),
            refresh_family_id: Some(body.refresh_family_id),
            runtime_id: body.runtime_id,
            session_public_key: URL_SAFE_NO_PAD.encode(key),
            inbox_prefix: inbox_prefix.into(),
        })
    }
}

struct OAuthAudit;

impl oauth_as::events::EventSink for OAuthAudit {
    fn on_event(&self, event: oauth_as::events::Event<'_>) {
        // Explicit fields only: never Debug-format engine events or credentials.
        match event {
            oauth_as::events::Event::RefreshTokenReuseDetected {
                family_id,
                records_revoked,
                containment_failed,
                ..
            } => tracing::warn!(
                security_event = "oauth_refresh_reuse",
                family_digest = %URL_SAFE_NO_PAD.encode(Sha256::digest(family_id.as_bytes())),
                records_revoked, containment_failed,
                "Spent OAuth refresh token reused"
            ),
            oauth_as::events::Event::AuthorizationCodeReplayDetected {
                tokens_revoked,
                containment_failed,
                ..
            } => tracing::warn!(
                security_event = "oauth_authorization_code_replay",
                tokens_revoked,
                containment_failed,
                "Consumed OAuth authorization code replayed"
            ),
            oauth_as::events::Event::ClientAuthenticationFailed { .. } => tracing::debug!(
                security_event = "oauth_client_authentication_failed",
                "OAuth client authentication denied"
            ),
            _ => {}
        }
    }
}

fn rejected() -> ErrorResponse {
    ErrorResponse::new(ErrorCode::InvalidGrant)
}
impl OAuthEngine {
    /// The token endpoint's current DPoP nonce, offered with discovery so a
    /// client's first token request needs no challenge round trip.
    pub(super) fn current_dpop_nonce(&self) -> Option<String> {
        self.nonces
            .lock()
            .ok()?
            .check(None, Instant::now())
            .ok()
            .flatten()
    }

    /// Records whether this OAuth listener serves Trellis-generated certificates,
    /// so every Portal page can show the not-for-production banner.
    pub(crate) fn serve_generated_tls(&self, generated: bool) {
        let _ = self.generated_tls.set(generated);
    }

    pub(crate) fn generated_tls(&self) -> bool {
        self.generated_tls.get().copied().unwrap_or(false)
    }

    /// Provides the runtime connection Portal device approvals provision with.
    pub(crate) fn serve_operational(&self, client: async_nats::Client) {
        let _ = self.operational.set(client);
    }

    pub(in crate::platform::auth) fn operational(&self) -> Option<&async_nats::Client> {
        self.operational.get()
    }

    /// Attaches the root authority store for global Portal sessions and users
    /// when this engine belongs to a non-default workspace tenant cell.
    pub(crate) fn set_portal_authority(&self, root: Arc<SqliteAuthorizationStore>) {
        let _ = self.portal_authority.set(root);
    }

    /// Returns the authority store that owns Portal sessions and global users.
    pub(crate) fn portal_authority(&self) -> &Arc<SqliteAuthorizationStore> {
        self.portal_authority
            .get()
            .unwrap_or(&self.server.store().authority)
    }

    /// Returns true if this engine serves a non-default workspace tenant cell.
    pub(crate) fn is_tenant_cell(&self) -> bool {
        self.portal_authority.get().is_some()
    }

    /// Attaches the workspace tenant cells coordinator to the root OAuth engine.
    pub(crate) fn set_tenant_cells(&self, cells: crate::tenant_cells::TenantCells) {
        let _ = self.tenant_cells.set(cells);
    }

    /// Returns the workspace tenant cells coordinator if attached (root engine).
    pub(crate) fn tenant_cells(&self) -> Option<&crate::tenant_cells::TenantCells> {
        self.tenant_cells.get()
    }

    /// Resolves which `OAuthEngine` (root or an active tenant cell) owns `transaction`.
    pub(super) async fn resolve_transaction_engine(
        self: &Arc<Self>,
        transaction: &str,
    ) -> Arc<Self> {
        let Some(cells) = self.tenant_cells() else {
            return Arc::clone(self);
        };
        let storage = self.server.store().clone();
        let tx = transaction.to_owned();
        if blocking(move || Ok::<_, AuthError>(storage.has_authorization(&tx)))
            .await
            .unwrap_or(false)
        {
            return Arc::clone(self);
        }
        let all = cells.all();
        let tx = transaction.to_owned();
        blocking(move || {
            for cell in all {
                if cell.storage.has_authorization(&tx) {
                    return Ok::<_, AuthError>(Some(Arc::clone(&cell.oauth)));
                }
            }
            Ok(None)
        })
        .await
        .ok()
        .flatten()
        .unwrap_or_else(|| Arc::clone(self))
    }

    /// Ensures `principal_id` from `portal_authority` exists in this tenant cell's
    /// local `auth_users` / `auth_user_profiles` tables before issuing grants.
    #[allow(dead_code)]
    pub(super) fn sync_portal_user(
        &self,
        principal_id: &str,
        login_session_id: Option<&str>,
    ) -> Result<(), AuthError> {
        if let Some(root) = self.portal_authority.get() {
            self.server
                .store()
                .authority
                .sync_user_from(root, principal_id, login_session_id)?;
        }
        Ok(())
    }

    pub(crate) fn new(storage: OAuthStorage) -> Result<Self, AuthError> {
        let origin = url::Url::parse(&storage.authority.settings.oauth_issuer)
            .map_err(|_| AuthError::Denied)?;
        let loopback = match origin.host() {
            Some(url::Host::Domain("localhost")) => true,
            Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
            Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
            _ => false,
        };
        // Reservation and browser binding use this same origin identity. A
        // noncanonical representation could otherwise let an ordinary
        // application register a callback on the cookie-bearing origin.
        if !storage.authority.settings.canonical_issuer()
            || !(origin.scheme() == "https" || (origin.scheme() == "http" && loopback))
        {
            return Err(AuthError::Denied);
        }
        {
            let connection = storage
                .authority
                .writer()
                .map_err(|_| AuthError::Unavailable)?;
            let mut clients = connection.prepare(
                "SELECT redirect_uris_json FROM auth_oauth_clients WHERE state='active'",
            )?;
            for callbacks in clients.query_map([], |row| row.get::<_, String>(0))? {
                for callback in serde_json::from_str::<Vec<String>>(&callbacks?)? {
                    let callback = url::Url::parse(&callback).map_err(|_| AuthError::Denied)?;
                    super::super::warn_oauth_cookie_isolation(&origin, &callback);
                }
            }
        }
        let origin = storage.authority.settings.oauth_issuer.clone();
        let documents = super::ClientDocuments::new(origin.clone())?;
        let avatars = super::super::avatars::Avatars::new(storage.authority.clone())?;
        let upstream_http = super::oidc::UpstreamClients::new()?;
        let mut config = ServerConfig::new(&origin, format!("{origin}/device"));
        config.authorization_code_ttl = Duration::from_secs(60);
        config.access_token_ttl = Duration::from_secs(300);
        config.refresh_token_ttl = Some(Duration::from_secs(30 * 24 * 60 * 60));
        config.require_dpop = true;
        // Reviewing a long capability list takes time. No link carries the
        // code: the person types the one their own device shows, so a link
        // someone else sent can't approve that sender's device.
        config.device_code_ttl = Duration::from_secs(15 * 60);
        config.include_verification_uri_complete = false;
        config.authorization_details_types_supported = Some(vec!["trellis_capabilities".into()]);
        config.allowed_resources = Some(Vec::new().into_boxed_slice());
        let server = AuthorizationServer::with_clock(config, storage, SystemClock)
            .with_jws_verifier(Arc::new(P256Verifier))
            .with_rate_limiter(Box::new(FixedWindowRateLimiter::new()))
            .with_event_sink(Box::new(OAuthAudit));
        let mut verifiers = JwsVerifiers::new();
        verifiers.install(Arc::new(P256Verifier));
        Ok(Self {
            server,
            verifiers,
            documents,
            avatars,
            upstream_http,
            device_entries: FixedWindowRateLimiter::new(),
            upstream_refusals: Mutex::default(),
            generated_tls: std::sync::OnceLock::new(),
            operational: std::sync::OnceLock::new(),
            portal_authority: std::sync::OnceLock::new(),
            tenant_cells: std::sync::OnceLock::new(),
            nonces: Mutex::new(
                super::nonce::DpopNonces::new(Instant::now())
                    .map_err(|_| AuthError::Unavailable)?,
            ),
        })
    }

    /// Intake may retrieve an unknown public client's metadata. Admission and
    /// renewal use the already approved durable grant, never an HTTP fetch.
    pub(crate) async fn prepare_client(&self, client: &ClientId) -> Result<(), ErrorResponse> {
        let authority = self.server.store().authority.clone();
        let client_id = client.as_str().to_owned();
        let state: Option<String> = blocking(move || {
            authority.read(|connection| {
                Ok(connection
                    .query_row(
                        "SELECT state FROM auth_oauth_clients WHERE client_id=?1",
                        [&client_id],
                        |row| row.get(0),
                    )
                    .optional()?)
            })
        })
        .await
        .map_err(|cause| {
            ErrorResponse::new(super::http::failed(
                "could not read the OAuth client",
                cause,
            ))
        })?;
        if let Some(state) = state {
            return if state == "active" {
                Ok(())
            } else {
                Err(ErrorResponse::new(ErrorCode::InvalidClient))
            };
        }
        let document = self
            .documents
            .get(client.as_str())
            .await
            .map_err(|_| ErrorResponse::new(ErrorCode::InvalidClient))?;
        let store = self.server.store().clone();
        blocking(move || store.install_client_document(&document))
            .await
            .map_err(|error| {
                ErrorResponse::new(match error {
                    AuthError::ResourceLimit | AuthError::Conflict(_) => {
                        ErrorCode::TemporarilyUnavailable
                    }
                    error => super::http::failed(
                        "could not install the client's metadata document",
                        error,
                    ),
                })
            })
    }

    /// Called after the portal authenticates the login and CSRF-protected choices.
    /// The engine validates the exact callback and PKCE before any grant is stored.
    pub(crate) async fn approve(
        &self,
        request: &AuthorizationRequest<'_>,
        identity: &Mutation,
        approval: &GrantApproval,
    ) -> Result<AuthorizationResponse, super::portal::ApprovalError> {
        let requested = RequestedAuthority::parse(
            request
                .authorization_details
                .as_deref()
                .ok_or_else(|| ErrorResponse::new(ErrorCode::InvalidAuthorizationDetails))?,
        )?;
        let mut validated = self
            .server
            .validate_authorization_request(request)
            .await
            .map_err(|_| ErrorResponse::new(ErrorCode::InvalidRequest))?;
        if validated.client_id.as_str() != approval.client_id
            || validated.dpop_jkt.as_deref() != Some(&approval.durable_dpop_jkt)
            || requested.capabilities.required != approval.selection.required
            || requested.capabilities.optional != approval.selection.optional
        {
            return Err(rejected().into());
        }
        if approval.binding_kind == "browser" {
            let callback = url::Url::parse(&validated.redirect_uri).map_err(|_| rejected())?;
            if callback.origin().ascii_serialization() != approval.binding_value {
                return Err(rejected().into());
            }
        }
        let now = crate::clock::unix_now();
        let authority = self.server.store().authority.clone();
        let (identity, approval) = (identity.clone(), approval.clone());
        let (grant, actual) = blocking(move || {
            let grant = authority
                .approve_grant(&identity, &approval, now)
                .map_err(super::portal::ApprovalError::from)?;
            // OAuth reports what was actually granted, not unchecked request JSON.
            let actual = authority
                .transaction(|connection| {
                    let current =
                        evaluate(connection, &Credential::OAuthGrant(grant.clone()), now)?;
                    if !current.required_missing.is_empty() {
                        return Err(AuthError::RequiredMissing);
                    }
                    let approved: Vec<_> = current
                        .capabilities
                        .iter()
                        .map(|capability| capability.capability_id.clone())
                        .collect();
                    // An extended grant holds more than this approval chose.
                    let details = serde_json::json!([{
                        "type":"trellis_capabilities",
                        "required":current.selection.required,
                        "optional": approved
                                .into_iter()
                                .filter(|name| !current.selection.required.contains(name))
                                .collect::<Vec<_>>(),
                        "requested_optional":current.selection.optional
                    }]);
                    let elements: Vec<oauth_as::rar::AuthorizationDetail> =
                        serde_json::from_value(details)?;
                    Ok(oauth_as::rar::AuthorizationDetails::from_elements(elements))
                })
                .map_err(|_| super::portal::ApprovalError::from(rejected()))?;
            Ok::<_, super::portal::ApprovalError>((grant, actual))
        })
        .await?;
        validated.authorization_details = actual;
        self.server
            .issue_authorization_code(UserApproval::granted(&validated, grant))
            .await
            .map_err(|_| rejected().into())
    }

    /// Verify the same DPoP proof twice without claiming it twice: the precheck
    /// authenticates extension claims, then the engine owns protocol/replay state.
    pub(crate) async fn token(
        &self,
        request: TokenRequest,
        proof: &str,
        runtime_id: &str,
        ephemeral_nkey: &str,
    ) -> Result<TrellisTokenResponse, TokenError> {
        if matches!(request, TokenRequest::ClientCredentials { .. }) {
            return Err(ErrorResponse::new(ErrorCode::UnsupportedGrantType).into());
        }
        let uri = format!(
            "{}/token",
            self.server.store().authority.settings.oauth_issuer
        );
        let binding = TokenBinding::verify(
            &self.verifiers,
            proof,
            &uri,
            runtime_id,
            ephemeral_nkey,
            SystemTime::now(),
        )
        .map_err(|_| ErrorResponse::new(ErrorCode::InvalidDpopProof))?;
        // Only the signature/HTTP/extension-verified proof supplies this nonce.
        // Challenge before the library can consume a code, refresh token or jti.
        let challenge = self
            .nonces
            .lock()
            .map_err(|cause| {
                ErrorResponse::new(super::http::failed("could not check the DPoP nonce", cause))
            })?
            .check(binding.nonce.as_deref(), Instant::now())
            .map_err(|cause| {
                ErrorResponse::new(super::http::failed("could not check the DPoP nonce", cause))
            })?;
        if let Some(nonce) = challenge {
            return Err(TokenError::UseDpopNonce(nonce));
        }
        let context =
            TokenRequestContext::new(ClientCredential::secret(None)).with_dpop_proof(proof);
        if let TokenRequest::DeviceCode {
            device_code,
            client_id,
            ..
        } = &request
        {
            let store = self.server.store().clone();
            let device_code = device_code.clone();
            let selection = blocking(move || store.device_selection(&device_code))
                .await
                .map_err(|_| rejected())?;
            if selection.persistent_dpop_jkt != binding.persistent_dpop_jkt
                || selection.client_id != client_id.as_str()
            {
                return Err(rejected().into());
            }
        }
        let mut response = self.server.token_with_context(request, context).await?;
        let token = self
            .server
            .store()
            .get_token(&response.access_token)
            .await
            .map_err(|_| rejected())?
            .ok_or_else(rejected)?;
        if token.jkt.as_deref() != Some(binding.persistent_dpop_jkt.as_str()) {
            return Err(rejected().into());
        }
        let grant = token.subject.clone().ok_or_else(rejected)?;
        let family = token.family_id.clone().ok_or_else(rejected)?;
        let now = crate::clock::unix_now();
        let authority = self.server.store().authority.clone();
        let signed = blocking(move || {
            let grant = grant.as_str();
            authority.transaction(|connection| {
                authority.current_signer(connection)?;
                let current = evaluate(connection, &Credential::OAuthGrant(grant.into()), now)?;
                if !current.required_missing.is_empty() {
                    return Err(AuthError::RequiredMissing);
                }
                let (_, key) = nkeys::from_public_key(&binding.ephemeral_nkey)
                    .map_err(|_| AuthError::Denied)?;
                let identity = AdmissionIdentity {
                    credential: Credential::OAuthGrant(grant.into()),
                    refresh_family_id: Some(family),
                    runtime_id: binding.runtime_id,
                    session_public_key: URL_SAFE_NO_PAD.encode(key),
                    inbox_prefix: trellis_protocol::admission_inbox_prefix(
                        &URL_SAFE_NO_PAD.encode(key),
                    )?,
                };
                let signed = authority.sign_oauth_admission_in(
                    connection,
                    &identity,
                    &binding.ephemeral_nkey,
                    &current,
                    now,
                )?;
                if signed.credential.persistent_dpop_jkt != binding.persistent_dpop_jkt
                    || signed.credential.client_id != token.client_id.as_str()
                {
                    return Err(AuthError::Denied);
                }
                let expires = signed.credential.expires_at;
                // Read the exact granted details from the same current snapshot.
                let approved: Vec<_> = current
                    .capabilities
                    .iter()
                    .map(|capability| capability.capability_id.clone())
                    .collect();
                let actual = serde_json::json!([{
                    "type":"trellis_capabilities",
                    "required":current.selection.required,
                    "optional": approved
                            .into_iter()
                            .filter(|name| !current.selection.required.contains(name))
                            .collect::<Vec<_>>(),
                    // Declined optional capabilities too, so an app can tell
                    // which of its optional capabilities the user hasn't seen.
                    "requested_optional":current.selection.optional
                }]);
                let elements: Vec<oauth_as::rar::AuthorizationDetail> =
                    serde_json::from_value(actual)?;
                Ok((
                    signed,
                    oauth_as::rar::AuthorizationDetails::from_elements(elements),
                    expires,
                ))
            })
        })
        .await
        .map_err(|_| rejected())?;
        response.expires_in = response.expires_in.min((signed.2 - now) as u64);
        response.authorization_details = signed.1;
        Ok(TrellisTokenResponse {
            oauth: response,
            trellis_admission: serde_json::to_string(&signed.0).map_err(|_| rejected())?,
        })
    }
}
