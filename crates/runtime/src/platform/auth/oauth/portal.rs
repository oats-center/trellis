//! Hashed login-cookie custody for the isolated authorization portal.

use argon2::{Argon2, PasswordHash, PasswordVerifier};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use trellis_protocol::model::IdKind;

use super::super::postgres::{digest, AuthError, Mutation, PostgresAuthorizationStore};
use super::super::revocation::{enqueue_scope, EnforcementScope};

/// What someone enters to create their own local account.
pub(crate) struct LocalSignUp {
    pub(crate) username: String,
    pub(crate) password: String,
    pub(crate) name: String,
    pub(crate) email: String,
}

pub(crate) struct PortalCookie {
    pub(crate) session_id: String,
    pub(crate) cookie: String,
    pub(crate) csrf: String,
}

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct PortalLogin {
    pub(crate) session_id: String,
    pub(crate) principal_id: String,
    pub(crate) login_session_id: String,
    pub(crate) expires_at: i64,
}

#[derive(Serialize, Deserialize)]
pub(super) struct PortalAuthorization {
    pub(super) session_id: String,
    pub(super) request: ConsentRequest,
    pub(super) public_jwk: serde_json::Value,
    pub(super) expires_at: i64,
    pub(super) presentation: Option<ConsentPresentation>,
    /// Workspace tenant chosen by the user (or auto-resolved when only one workspace applies).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) selected_tenant_id: Option<String>,
}

/// Server-owned meaning of one displayed decision. Kept only in the bounded
/// pending authorization artifact, never carried in runtime authority.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct ConsentPresentation {
    pub(crate) id: String,
    pub(crate) principal_id: String,
    pub(crate) login_session_id: String,
    pub(crate) client_id: String,
    pub(crate) binding_kind: String,
    pub(crate) binding_value: String,
    pub(crate) selection: super::super::policy::CapabilitySelection,
    /// Requested access omitted from the form because the registration covers it.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) implied: Vec<String>,
    pub(crate) capabilities:
        std::collections::BTreeMap<String, Option<trellis_protocol::CapabilityAuthority>>,
    pub(crate) api_generations: std::collections::BTreeMap<String, u64>,
    // Authenticated custody evidence filled when reading the sealed artifact.
    #[serde(skip)]
    pub(crate) lookup_hash: String,
    #[serde(skip)]
    pub(crate) sealed_digest: String,
}

#[derive(Debug)]
pub(crate) enum ApprovalError {
    ConsentChanged,
    Protocol(oauth_as::error::ErrorResponse),
}

impl From<oauth_as::error::ErrorResponse> for ApprovalError {
    fn from(error: oauth_as::error::ErrorResponse) -> Self {
        Self::Protocol(error)
    }
}

impl From<AuthError> for ApprovalError {
    fn from(error: AuthError) -> Self {
        match error {
            AuthError::ConsentChanged => Self::ConsentChanged,
            _ => Self::Protocol(oauth_as::error::ErrorResponse::new(
                oauth_as::error::ErrorCode::AccessDenied,
            )),
        }
    }
}

#[derive(Serialize, Deserialize)]
pub(super) enum ConsentRequest {
    Authorization(Vec<(String, String)>),
    /// A Device Code sign-in, in the order the Portal takes it: the person
    /// signs in, then enters the device's code (`device_code`), then confirms
    /// the device is theirs (`confirmed`), and only then sees the consent.
    Device {
        device_code: Option<String>,
        confirmed: bool,
        /// The account this sign-in created before its code was entered,
        /// when it did. Sign-up is offered then without knowing the app, so
        /// entering the code checks that the device's app allows it.
        signed_up: Option<DeviceSignUp>,
    },
}

/// An account a Device Code sign-in created while it waited for its code.
#[derive(Clone, Serialize, Deserialize)]
pub(super) struct DeviceSignUp {
    /// The new account's principal.
    pub(super) principal_id: String,
    /// How it was created.
    pub(super) method: SignUpMethod,
}

/// The ways someone creates their own account while signing in.
#[derive(Clone, Copy, Serialize, Deserialize)]
pub(super) enum SignUpMethod {
    /// A local username and password.
    Password,
    /// An OIDC provider's sign-in.
    Provider,
}

impl ConsentRequest {
    /// Whether the consent page may show, and approve, this request: a device
    /// sign-in only once its code was entered and the device confirmed.
    pub(super) fn consentable(&self) -> bool {
        match self {
            Self::Authorization(_) => true,
            Self::Device {
                device_code,
                confirmed,
                ..
            } => device_code.is_some() && *confirmed,
        }
    }
}

pub(super) struct ConsentIntent {
    pub(super) client_id: oauth_as::client::ClientId,
    pub(super) redirect_uri: Option<String>,
    pub(super) device_user_code: Option<String>,
    /// When a device sign-in was requested (epoch milliseconds), from what
    /// network address, and the name the device gave itself, shown beside its
    /// code.
    pub(super) device_requested: Option<(u128, Option<String>, Option<String>)>,
    pub(super) dpop_jkt: String,
    pub(super) authorization_details: String,
}

impl super::OAuthEngine {
    /// Both standard grant flows present the same authority-selection model.
    pub(super) async fn consent_intent(
        &self,
        flow: &ConsentRequest,
    ) -> Result<ConsentIntent, oauth_as::error::ErrorResponse> {
        use oauth_as::{
            authorization::AuthorizationRequest,
            device::DeviceGrantState,
            error::{ErrorCode, ErrorResponse},
            store::Storage,
        };
        let invalid = || ErrorResponse::new(ErrorCode::InvalidRequest);
        match flow {
            ConsentRequest::Authorization(pairs) => {
                let request = AuthorizationRequest::from_pairs(
                    pairs
                        .iter()
                        .map(|(key, value)| (key.as_str(), value.as_str())),
                );
                let validated = self
                    .server
                    .validate_authorization_request(&request)
                    .await
                    .map_err(|_| invalid())?;
                Ok(ConsentIntent {
                    client_id: validated.client_id,
                    redirect_uri: Some(validated.redirect_uri),
                    device_user_code: None,
                    device_requested: None,
                    dpop_jkt: validated.dpop_jkt.ok_or_else(invalid)?.into_string(),
                    authorization_details: request
                        .authorization_details
                        .ok_or_else(invalid)?
                        .into_owned(),
                })
            }
            ConsentRequest::Device {
                device_code: None, ..
            } => Err(invalid()),
            ConsentRequest::Device {
                device_code: Some(device_code),
                ..
            } => {
                let device = self
                    .server
                    .store()
                    .get_device_grant(device_code)
                    .await
                    .map_err(|_| invalid())?
                    .ok_or_else(invalid)?;
                if device.expires_at <= std::time::SystemTime::now()
                    || device.state != DeviceGrantState::Pending
                {
                    return Err(invalid());
                }
                let selection = self
                    .server
                    .store()
                    .device_selection(device_code)
                    .await
                    .map_err(|_| invalid())?;
                Ok(ConsentIntent {
                    client_id: device.client_id,
                    redirect_uri: None,
                    device_user_code: Some(device.user_code),
                    device_requested: Some((
                        device
                            .created_at
                            .duration_since(std::time::UNIX_EPOCH)
                            .map_or(0, |at| at.as_millis()),
                        selection.requested_from,
                        selection.device_name,
                    )),
                    dpop_jkt: selection.persistent_dpop_jkt,
                    authorization_details: selection.authorization_details,
                })
            }
        }
    }
}

impl PostgresAuthorizationStore {
    /// Lists active workspace tenants (`tenant_id`, `title`) that `principal_id`
    /// belongs to via active role assignments or direct capabilities.
    pub(super) async fn workspace_tenants_for_user<'a>(
        executor: impl sqlx::PgExecutor<'a>,
        principal_id: &str,
        now: i64,
        tenant_id: Option<&str>,
    ) -> Result<Vec<(String, String)>, AuthError> {
        let rows: Vec<(String, String)> = sqlx::query_as(
            "SELECT t.tenant_id, t.title \
             FROM trellis_platform.tenants t \
             WHERE t.kind = 'workspace' AND t.state = 'active' \
               AND ($3::text IS NULL OR t.tenant_id = $3) \
               AND ( \
                   EXISTS( \
                       SELECT 1 FROM trellis_platform.role_assignments ra \
                       JOIN trellis_platform.roles r ON r.tenant_id = ra.tenant_id \
                         AND r.role_id = ra.role_id AND r.identity_generation = ra.role_generation \
                       WHERE ra.tenant_id = t.tenant_id AND ra.principal_id = $1 AND r.state = 'active' \
                         AND (ra.expires_at IS NULL OR ra.expires_at > $2) \
                   ) \
                   OR EXISTS( \
                       SELECT 1 FROM trellis_platform.direct_capabilities dc \
                       JOIN trellis_platform.capability_identities c \
                         ON c.tenant_id = dc.capability_tenant_id AND c.capability_id = dc.capability_id \
                        AND c.identity_generation = dc.capability_generation \
                       WHERE dc.tenant_id = t.tenant_id AND dc.principal_id = $1 AND c.state = 'active' \
                         AND (dc.expires_at IS NULL OR dc.expires_at > $2) \
                   ) \
               ) \
             ORDER BY t.tenant_id",
        )
        .bind(principal_id)
        .bind(now)
        .bind(tenant_id)
        .fetch_all(executor)
        .await?;
        Ok(rows)
    }

    /// Resolve a live portal cookie for its pending authorization flow.
    pub(crate) async fn portal_session_identity(
        &self,
        cookie: &str,
        csrf: &str,
        now: i64,
    ) -> Result<String, AuthError> {
        if cookie.len() > 128 || csrf.len() > 128 {
            return Err(AuthError::Denied);
        }
        let cookie_hash = URL_SAFE_NO_PAD.encode(Sha256::digest(cookie.as_bytes()));
        let csrf_hash = URL_SAFE_NO_PAD.encode(Sha256::digest(csrf.as_bytes()));
        let mut conn = self.pool().acquire().await?;
        let row: Option<String> = sqlx::query_scalar(
            "SELECT portal_session_id \
             FROM trellis_platform.portal_sessions \
             WHERE cookie_hash = $1 AND csrf_hash = $2 AND expires_at > $3",
        )
        .bind(cookie_hash)
        .bind(csrf_hash)
        .bind(now)
        .fetch_optional(&mut *conn)
        .await?;
        row.ok_or(AuthError::Denied)
    }

    /// Closes the authenticated login and commits its enforcement work. Browser
    /// cookie deletion is cosmetic; retained cookies and grants fail immediately.
    pub(crate) async fn portal_logout(
        &self,
        identity: &Mutation,
        login: &PortalLogin,
        now: i64,
    ) -> Result<(), AuthError> {
        let tenant_id = self.tenant_id().to_owned();
        self.mutate(
            "login.logout",
            identity,
            &login.login_session_id,
            now,
            |tx| {
                let tenant_id = tenant_id.clone();
                let login_session_id = login.login_session_id.clone();
                let principal_id = login.principal_id.clone();
                let actor = identity.actor.clone();
                Box::pin(async move {
                    if actor != principal_id {
                        return Err(AuthError::Denied);
                    }
                    let changed = sqlx::query(
                        "UPDATE trellis_platform.login_sessions \
                     SET revoked_at = $1, revision = revision + 1 \
                     WHERE login_session_id = $2 \
                       AND principal_id = $3 \
                       AND revoked_at IS NULL",
                    )
                    .bind(now)
                    .bind(&login_session_id)
                    .bind(&actor)
                    .execute(tx.conn())
                    .await?
                    .rows_affected();
                    if changed != 1 {
                        return Err(AuthError::Denied);
                    }
                    sqlx::query(
                        "DELETE FROM trellis_platform.portal_sessions WHERE login_session_id = $1",
                    )
                    .bind(&login_session_id)
                    .execute(tx.conn())
                    .await?;
                    enqueue_scope(
                        tx,
                        &tenant_id,
                        &EnforcementScope::Login(login_session_id),
                        now,
                    )
                    .await?;
                    Ok(())
                })
            },
        )
        .await
    }

    /// Creates a guest session with separate cookie and CSRF secrets. Only their
    /// hashes survive in the database; neither secret is logged or serialized.
    pub(crate) async fn create_portal_session(&self, now: i64) -> Result<PortalCookie, AuthError> {
        let mut secrets = [0u8; 64];
        getrandom::fill(&mut secrets).map_err(|_| AuthError::Unavailable)?;
        let cookie = URL_SAFE_NO_PAD.encode(&secrets[..32]);
        let csrf = URL_SAFE_NO_PAD.encode(&secrets[32..]);
        let session_id = trellis_protocol::model::IdKind::PortalSession.generate();
        let cookie_hash = URL_SAFE_NO_PAD.encode(Sha256::digest(cookie.as_bytes()));
        let csrf_hash = URL_SAFE_NO_PAD.encode(Sha256::digest(csrf.as_bytes()));
        self.transaction("create_portal_session", |tx| {
            let session_id = session_id.clone();
            let cookie_hash = cookie_hash.clone();
            let csrf_hash = csrf_hash.clone();
            Box::pin(async move {
                sqlx::query("DELETE FROM trellis_platform.portal_sessions WHERE expires_at <= $1")
                    .bind(now)
                    .execute(tx.conn())
                    .await?;
                sqlx::query(
                    "INSERT INTO trellis_platform.portal_sessions \
                     (portal_session_id, cookie_hash, csrf_hash, created_at, expires_at) \
                     VALUES ($1, $2, $3, $4, $5)",
                )
                .bind(&session_id)
                .bind(&cookie_hash)
                .bind(&csrf_hash)
                .bind(now)
                .bind(now + 600)
                .execute(tx.conn())
                .await?;
                Ok(())
            })
        })
        .await?;
        Ok(PortalCookie {
            session_id,
            cookie,
            csrf,
        })
    }

    /// Takes this browser's Portal session off its login, so someone else can
    /// sign in for the pending flows the session holds. Both secrets rotate and
    /// the session ID stays, so those flows remain this browser's. The login
    /// itself is not ended: apps and devices signed in through it keep working.
    pub(crate) async fn portal_switch_account(
        &self,
        cookie: &str,
        csrf: &str,
        now: i64,
    ) -> Result<PortalCookie, AuthError> {
        if cookie.len() > 128 || csrf.len() > 128 {
            return Err(AuthError::Denied);
        }
        let mut secrets = [0u8; 64];
        getrandom::fill(&mut secrets).map_err(|_| AuthError::Unavailable)?;
        let replacement = URL_SAFE_NO_PAD.encode(&secrets[..32]);
        let replacement_csrf = URL_SAFE_NO_PAD.encode(&secrets[32..]);
        let replacement_hash = URL_SAFE_NO_PAD.encode(Sha256::digest(replacement.as_bytes()));
        let replacement_csrf_hash =
            URL_SAFE_NO_PAD.encode(Sha256::digest(replacement_csrf.as_bytes()));
        let old_cookie_hash = URL_SAFE_NO_PAD.encode(Sha256::digest(cookie.as_bytes()));
        let old_csrf_hash = URL_SAFE_NO_PAD.encode(Sha256::digest(csrf.as_bytes()));
        let session_id = self
            .transaction("portal_switch_account", |tx| {
                let replacement_hash = replacement_hash.clone();
                let replacement_csrf_hash = replacement_csrf_hash.clone();
                let old_cookie_hash = old_cookie_hash.clone();
                let old_csrf_hash = old_csrf_hash.clone();
                Box::pin(async move {
                    let row: Option<String> = sqlx::query_scalar(
                        "UPDATE trellis_platform.portal_sessions \
                         SET cookie_hash = $1, csrf_hash = $2, login_session_id = NULL, expires_at = $3 \
                         WHERE cookie_hash = $4 AND csrf_hash = $5 AND expires_at > $6 \
                         RETURNING portal_session_id",
                    )
                    .bind(&replacement_hash)
                    .bind(&replacement_csrf_hash)
                    .bind(now + 600)
                    .bind(&old_cookie_hash)
                    .bind(&old_csrf_hash)
                    .bind(now)
                    .fetch_optional(tx.conn())
                    .await?;
                    row.ok_or(AuthError::Denied)
                })
            })
            .await?;
        Ok(PortalCookie {
            session_id,
            cookie: replacement,
            csrf: replacement_csrf,
        })
    }

    /// Verifies cookie possession before password hashing, then rereads the
    /// credential in the committing transaction. Authentication rotates the
    /// bearer without changing the pending authorization's portal identity.
    pub(crate) async fn portal_local_login(
        &self,
        cookie: &str,
        csrf: &str,
        replacement_cookie: &str,
        credentials: (&str, &str),
        request_id: &str,
        now: i64,
    ) -> Result<PortalLogin, AuthError> {
        let mut portal_id = None;
        let mut attempted = None;
        let mut reason = "password_disabled";
        let result = async {
            let (username, password) = credentials;
            {
                let mut conn = self.pool().acquire().await?;
                if !super::super::sign_in::read(&mut conn).await?.local_users {
                    return Err(AuthError::Denied);
                }
            }
            reason = "invalid_credentials";
            if username.len() > 256 || password.len() > 4096 || replacement_cookie.len() != 43 {
                return Err(AuthError::Denied);
            }
            let cookie_hash = URL_SAFE_NO_PAD.encode(Sha256::digest(cookie.as_bytes()));
            let csrf_hash = URL_SAFE_NO_PAD.encode(Sha256::digest(csrf.as_bytes()));
            let replacement_hash =
                URL_SAFE_NO_PAD.encode(Sha256::digest(replacement_cookie.as_bytes()));
            reason = "session_expired";
            let (session_id, principal, hash, version): (String, String, String, i64) = {
                let mut conn = self.pool().acquire().await?;
                let session: Option<String> = sqlx::query_scalar(
                    "SELECT portal_session_id \
                 FROM trellis_platform.portal_sessions \
                 WHERE cookie_hash = $1 AND csrf_hash = $2 AND expires_at > $3 \
                   AND login_session_id IS NULL",
                )
                .bind(&cookie_hash)
                .bind(&csrf_hash)
                .bind(now)
                .fetch_optional(&mut *conn)
                .await?;
                let session = session.ok_or(AuthError::Denied)?;
                portal_id = Some(session.clone());
                reason = "invalid_credentials";
                let credentials: Option<(String, Option<String>, i64, bool)> = sqlx::query_as(
                    "SELECT c.principal_id, c.password_hash, c.version, p.state = 'active' \
                 FROM trellis_platform.local_credentials c \
                 JOIN trellis_platform.principals p ON p.principal_id = c.principal_id \
                 WHERE c.normalized_username = $1",
                )
                .bind(username.to_lowercase())
                .fetch_optional(&mut *conn)
                .await?;
                if let Some((id, _, _, active)) = &credentials {
                    attempted = Some(id.clone());
                    if !active {
                        reason = "account_disabled";
                    }
                }
                let Some((principal, Some(hash), version, true)) = credentials else {
                    drop(conn);
                    // Perform the normal hash work for absent/disabled users too.
                    // This zero-result hash is not a credential or a fallback login.
                    let password_bytes = password.as_bytes().to_vec();
                    let _ = tokio::task::spawn_blocking(move || {
                        if let Ok(dummy) = PasswordHash::new(
                            "$argon2id$v=19$m=19456,t=2,\
                        p=1$AAAAAAAAAAAAAAAAAAAAAA$AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
                        ) {
                            let _ = Argon2::default().verify_password(&password_bytes, &dummy);
                        }
                    })
                    .await;
                    return Err(AuthError::Denied);
                };
                (session, principal, hash, version)
            };
            let verify_hash = hash.clone();
            let verify_password = password.as_bytes().to_vec();
            tokio::task::spawn_blocking(move || {
                let password_hash =
                    PasswordHash::new(&verify_hash).map_err(|_| AuthError::Unavailable)?;
                Argon2::default()
                    .verify_password(&verify_password, &password_hash)
                    .map_err(|_| AuthError::Denied)
            })
            .await
            .map_err(|_| AuthError::Unavailable)??;

            reason = "sign_in_expired";
            let input = (&session_id, &principal, version);
            let mutation = Mutation {
                actor: principal.clone(),
                request_id: request_id.into(),
                request_digest: digest(&input)?,
                session: None,
            };
            let login_lifetime = i64::from(self.settings.login_lifetime_seconds);
            self.mutate("login.local", &mutation, &input, now, |tx| {
                let principal = principal.clone();
                let hash = hash.clone();
                let session_id = session_id.clone();
                let replacement_hash = replacement_hash.clone();
                let cookie_hash = cookie_hash.clone();
                let csrf_hash = csrf_hash.clone();
                Box::pin(async move {
                    let valid: bool = sqlx::query_scalar(
                        "SELECT EXISTS( \
                        SELECT 1 FROM trellis_platform.local_credentials c \
                        JOIN trellis_platform.principals p ON p.principal_id = c.principal_id \
                        WHERE c.principal_id = $1 AND c.version = $2 \
                          AND c.password_hash = $3 AND p.state = 'active' \
                    )",
                    )
                    .bind(&principal)
                    .bind(version)
                    .bind(&hash)
                    .fetch_one(tx.conn())
                    .await?;
                    if !valid {
                        return Err(AuthError::Denied);
                    }
                    let login_session_id = IdKind::Session.generate();
                    let expires_at = now + login_lifetime;
                    sqlx::query(
                        "INSERT INTO trellis_platform.login_sessions \
                     (login_session_id, principal_id, method, verified_roles_json, \
                      observed_at, observation_order, expires_at, created_at, revision) \
                     VALUES ($1, $2, 'local', '[]'::jsonb, $3, 1, $4, $3, 1)",
                    )
                    .bind(&login_session_id)
                    .bind(&principal)
                    .bind(now)
                    .bind(expires_at)
                    .execute(tx.conn())
                    .await?;
                    let updated = sqlx::query(
                        "UPDATE trellis_platform.portal_sessions \
                     SET cookie_hash = $1, login_session_id = $2, expires_at = $3 \
                     WHERE portal_session_id = $4 AND cookie_hash = $5 AND csrf_hash = $6 \
                       AND expires_at > $7 AND login_session_id IS NULL",
                    )
                    .bind(&replacement_hash)
                    .bind(&login_session_id)
                    .bind(expires_at)
                    .bind(&session_id)
                    .bind(&cookie_hash)
                    .bind(&csrf_hash)
                    .bind(now)
                    .execute(tx.conn())
                    .await?
                    .rows_affected();
                    if updated != 1 {
                        return Err(AuthError::Denied);
                    }
                    Ok(PortalLogin {
                        session_id,
                        principal_id: principal,
                        login_session_id,
                        expires_at,
                    })
                })
            })
            .await
        }
        .await;
        if let Err(cause) = &result {
            super::super::audit::record_sign_in_failure(
                self,
                request_id,
                "password",
                if matches!(cause, AuthError::Denied) {
                    reason
                } else {
                    "sign_in_unavailable"
                },
                portal_id.as_deref(),
                attempted.as_deref(),
                None,
            )
            .await;
        }
        result
    }

    /// Creates the local account someone chose on the Portal, as `principal`,
    /// while their portal session is still signing in. The caller has already
    /// checked that the app and installation allow it; the person then signs
    /// in as usual.
    pub(crate) async fn portal_local_sign_up(
        &self,
        cookie: &str,
        csrf: &str,
        account: &LocalSignUp,
        principal: &str,
        now: i64,
    ) -> Result<(), AuthError> {
        let username = account.username.to_lowercase();
        let name = account.name.trim().to_owned();
        let email = account.email.trim().to_owned();
        if username.is_empty()
            || username.len() > 256
            || account.username.trim() != account.username
            || name.is_empty()
            || name.len() > 256
        {
            return Err(AuthError::Invalid("invalid account".into()));
        }
        let minimum = {
            let mut conn = self.pool().acquire().await?;
            super::super::sign_in::read(&mut conn)
                .await?
                .password_min_length
        };
        let password_owned = account.password.clone();
        let hash = tokio::task::spawn_blocking(move || {
            super::super::rpc_users::hash_password(&password_owned, minimum.0)
        })
        .await
        .map_err(|_| AuthError::Unavailable)??;
        let cookie_hash = URL_SAFE_NO_PAD.encode(Sha256::digest(cookie.as_bytes()));
        let csrf_hash = URL_SAFE_NO_PAD.encode(Sha256::digest(csrf.as_bytes()));
        let principal = principal.to_owned();
        // Keep the password and its hash out of the audited input.
        let input = (&username, &name, &email);
        let request = trellis_protocol::model::Ulid::generate_for(
            trellis_protocol::model::IdKind::IdempotencyKey,
        );
        let mutation = Mutation {
            actor: principal.clone(),
            request_id: request.to_string(),
            request_digest: digest(&input)?,
            session: None,
        };
        self.mutate("portal.signUp", &mutation, &input, now, |tx| {
            let cookie_hash = cookie_hash.clone();
            let csrf_hash = csrf_hash.clone();
            let principal = principal.clone();
            let username = username.clone();
            let hash = hash.clone();
            let name = name.clone();
            let email = email.clone();
            Box::pin(async move {
                let signing_in: bool = sqlx::query_scalar(
                    "SELECT EXISTS( \
                        SELECT 1 FROM trellis_platform.portal_sessions \
                        WHERE cookie_hash = $1 AND csrf_hash = $2 AND expires_at > $3 \
                          AND login_session_id IS NULL \
                    )",
                )
                .bind(&cookie_hash)
                .bind(&csrf_hash)
                .bind(now)
                .fetch_one(tx.conn())
                .await?;
                if !signing_in {
                    return Err(AuthError::Denied);
                }
                super::super::rpc_users::insert_user(tx.conn(), &principal, now).await?;
                super::super::rpc_users::insert_local_account(
                    tx.conn(),
                    &principal,
                    &username,
                    Some(&hash),
                    &trellis_runtime_apis::__types::trellis::AuthUserProfileUpdateRequest {
                        display_name: Some(trellis_runtime_apis::__types::trellis::AuthName(name)),
                        given_name: None,
                        family_name: None,
                        clear_given_name: None,
                        clear_family_name: None,
                        email: (!email.is_empty()).then_some(email),
                        clear_email: None,
                        picture_provider_id: None,
                        use_gravatar: None,
                        expected_revision: trellis_runtime_apis::__types::trellis::AuthRevision(
                            1u64.into(),
                        ),
                        idempotency_key: request.into(),
                        extra: Default::default(),
                    },
                    now,
                )
                .await
            })
        })
        .await
    }

    /// Reads a current authenticated portal session. Logout and principal
    /// disablement invalidate cookies without relying on browser cleanup.
    pub(crate) async fn portal_login(
        &self,
        cookie: &str,
        csrf: &str,
        now: i64,
    ) -> Result<PortalLogin, AuthError> {
        let cookie_hash = URL_SAFE_NO_PAD.encode(Sha256::digest(cookie.as_bytes()));
        let csrf_hash = URL_SAFE_NO_PAD.encode(Sha256::digest(csrf.as_bytes()));
        let mut conn = self.pool().acquire().await?;
        let row: Option<(String, String, String, i64)> = sqlx::query_as(
            "SELECT p.portal_session_id, l.principal_id, l.login_session_id, l.expires_at \
             FROM trellis_platform.portal_sessions p \
             JOIN trellis_platform.login_sessions l ON l.login_session_id = p.login_session_id \
             JOIN trellis_platform.principals u ON u.principal_id = l.principal_id \
             WHERE p.cookie_hash = $1 AND p.csrf_hash = $2 AND p.expires_at > $3 \
               AND l.expires_at > $3 AND l.revoked_at IS NULL AND u.state = 'active'",
        )
        .bind(&cookie_hash)
        .bind(&csrf_hash)
        .bind(now)
        .fetch_optional(&mut *conn)
        .await?;
        row.map(
            |(session_id, principal_id, login_session_id, expires_at)| PortalLogin {
                session_id,
                principal_id,
                login_session_id,
                expires_at,
            },
        )
        .ok_or(AuthError::Denied)
    }

    /// Whether `cookie` still names a live login, whatever CSRF token came
    /// with it. A sign-out refused for its CSRF token is then not one with no
    /// login left to end.
    pub(crate) async fn portal_cookie_signed_in(
        &self,
        cookie: &str,
        now: i64,
    ) -> Result<bool, AuthError> {
        let cookie_hash = URL_SAFE_NO_PAD.encode(Sha256::digest(cookie.as_bytes()));
        let mut conn = self.pool().acquire().await?;
        let exists: bool = sqlx::query_scalar(
            "SELECT EXISTS( \
                SELECT 1 FROM trellis_platform.portal_sessions p \
                JOIN trellis_platform.login_sessions l ON l.login_session_id = p.login_session_id \
                JOIN trellis_platform.principals u ON u.principal_id = l.principal_id \
                WHERE p.cookie_hash = $1 AND p.expires_at > $2 \
                  AND l.expires_at > $2 AND l.revoked_at IS NULL AND u.state = 'active' \
            )",
        )
        .bind(&cookie_hash)
        .bind(now)
        .fetch_one(&mut *conn)
        .await?;
        Ok(exists)
    }

    /// Gives the live login `cookie` names a new CSRF token, for a browser
    /// that kept its login cookie but lost the CSRF cookie and so could not
    /// sign out. The old token stops working. Returns the new token and when
    /// the Portal session expires; a cookie naming no live login is refused.
    pub(crate) async fn portal_renew_csrf(
        &self,
        cookie: &str,
        now: i64,
    ) -> Result<(String, i64), AuthError> {
        if cookie.len() > 128 {
            return Err(AuthError::Denied);
        }
        let mut secret = [0u8; 32];
        getrandom::fill(&mut secret).map_err(|_| AuthError::Unavailable)?;
        let csrf = URL_SAFE_NO_PAD.encode(secret);
        let csrf_hash = URL_SAFE_NO_PAD.encode(Sha256::digest(csrf.as_bytes()));
        let cookie_hash = URL_SAFE_NO_PAD.encode(Sha256::digest(cookie.as_bytes()));
        let expires_at = self
            .transaction("portal_renew_csrf", |tx| {
                let csrf_hash = csrf_hash.clone();
                let cookie_hash = cookie_hash.clone();
                Box::pin(async move {
                    let row: Option<i64> = sqlx::query_scalar(
                        "UPDATE trellis_platform.portal_sessions \
                         SET csrf_hash = $1 \
                         WHERE cookie_hash = $2 AND expires_at > $3 \
                           AND login_session_id IN ( \
                               SELECT l.login_session_id \
                               FROM trellis_platform.login_sessions l \
                               JOIN trellis_platform.principals u ON u.principal_id = l.principal_id \
                               WHERE l.expires_at > $3 AND l.revoked_at IS NULL AND u.state = 'active' \
                           ) \
                         RETURNING expires_at",
                    )
                    .bind(&csrf_hash)
                    .bind(&cookie_hash)
                    .bind(now)
                    .fetch_optional(tx.conn())
                    .await?;
                    row.ok_or(AuthError::Denied)
                })
            })
            .await?;
        Ok((csrf, expires_at))
    }
}
