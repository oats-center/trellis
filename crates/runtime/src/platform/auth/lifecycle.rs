use super::Administration;
use std::collections::{BTreeMap, BTreeSet};
use trellis_protocol::model::IdKind;

use argon2::{Argon2, PasswordHasher};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest as _, Sha256};
use sqlx::PgConnection;
use trellis_protocol::CapabilityAuthority;

use super::authorization_sessions::GrantConsentBasis;
use super::policy::{capability, entitlements, CapabilitySelection};
use super::postgres::{
    expect_revision, json, AuthError, Mutation, PgTx, PostgresAuthorizationStore, SYSTEM_TENANT_ID,
};
use super::revocation::{enqueue_scope, EnforcementScope};

/// Client metadata marking that someone who manages the platform allowed its
/// administrative capabilities without asking.
pub(super) const IMPLIED_ADMINISTRATION: &str = "trellis_implied_administration";

/// What an active registered web app may have without asking: each listed
/// capability, and each listed group with its current members. Administration
/// counts only where someone who manages the platform allowed it, which the
/// client's saved mark records. `None` when the client is not an active
/// registered web app.
pub(super) async fn implied_capabilities(
    conn: &mut PgConnection,
    client_id: &str,
) -> Result<Option<Vec<String>>, AuthError> {
    let client: Option<(Value, Value)> = sqlx::query_as(
        "SELECT implied_capabilities_json, metadata_json \
         FROM trellis_platform.oauth_clients \
         WHERE client_id = $1 AND state = 'active' AND kind = 'browser'",
    )
    .bind(client_id)
    .fetch_optional(&mut *conn)
    .await?;
    let Some((implied, metadata)) = client else {
        return Ok(None);
    };
    let mut implied: Vec<String> = serde_json::from_value(implied)?;
    if metadata.get(IMPLIED_ADMINISTRATION) != Some(&Value::Bool(true)) {
        let mut kept = Vec::new();
        for id in implied {
            if !super::administration::administrative(conn, &id).await? {
                kept.push(id);
            }
        }
        implied = kept;
    }
    super::policy::with_members(conn, implied).await.map(Some)
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct ClientRegistration {
    pub(crate) client_id: String,
    pub(crate) kind: String,
    pub(crate) display_name: String,
    pub(crate) redirect_uris: Vec<String>,
    pub(crate) development: bool,
    pub(crate) implied_capabilities: Vec<String>,
    pub(crate) metadata: Value,
    pub(crate) expected_revision: u64,
}

/// Provider configuration contains only a secret already sealed by Auth's
/// configured credential store; plaintext credentials never enter this adapter.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct OidcProviderRegistration {
    pub(crate) provider_id: String,
    pub(crate) issuer: String,
    pub(crate) display_name: String,
    pub(crate) client_id: String,
    pub(crate) sealed_client_secret: Option<Vec<u8>>,
    /// DER issuer certificate trusted for this provider besides the system
    /// trust store, pinned by an administrator's fingerprint.
    pub(crate) issuer_certificate: Option<Vec<u8>>,
    pub(crate) config: Value,
    pub(crate) claim_freshness_seconds: u32,
    pub(crate) expected_revision: u64,
}

/// Only the verified upstream/local credential boundary constructs this input.
#[derive(Clone, Debug)]
pub(crate) struct VerifiedLogin {
    pub(crate) principal_id: String,
    pub(crate) provider_id: Option<String>,
    pub(crate) upstream_issuer: Option<String>,
    pub(crate) upstream_subject: Option<String>,
    pub(crate) verified_claims: Option<Value>,
    pub(crate) expires_at: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct GrantApproval {
    pub(crate) presentation: Option<super::oauth::ConsentPresentation>,
    pub(crate) principal_id: String,
    pub(crate) login_session_id: String,
    pub(crate) client_id: String,
    pub(crate) binding_kind: String,
    pub(crate) binding_value: String,
    pub(crate) durable_dpop_jkt: String,
    pub(crate) public_jwk: Value,
    pub(crate) selection: CapabilitySelection,
    pub(crate) approved: Vec<String>,
    /// Approved choices reused without a fresh user decision must still have
    /// valid remembered consent and inherit its optional deadline.
    pub(crate) reused_remembered: Vec<String>,
    pub(crate) declined: Vec<String>,
    /// The user confirmed, in a separate step, that the app may manage this
    /// Trellis installation.
    pub(crate) administration_confirmed: bool,
    /// The person answered on the consent page, so each answer is remembered:
    /// approvals and declines alike. False when the page was skipped and
    /// nothing new was decided.
    pub(crate) remember: bool,
    pub(crate) remember_until: Option<i64>,
    pub(crate) expires_at: i64,
    /// The app's current grant, which this approval widens instead of creating
    /// another: same user, app, binding, DPoP key and Portal login. The app's
    /// live sessions then renew into the wider authority without a new sign-in.
    pub(crate) extends: Option<String>,
}

impl PostgresAuthorizationStore {
    pub(super) async fn bootstrap_administrator_in_transaction(
        conn: &mut PgConnection,
        principal: &str,
        username: &str,
        password: Option<&str>,
        now: i64,
    ) -> Result<(), AuthError> {
        if username.trim() != username || username.is_empty() {
            return Err(AuthError::Invalid(
                "invalid administrator credentials".into(),
            ));
        }
        let minimum = super::sign_in::read(conn).await?.password_min_length.0;
        if password.is_some_and(|password| password.chars().count() < minimum as usize) {
            return Err(AuthError::Invalid(format!(
                "the administrator password must be at least {minimum} characters"
            )));
        }
        let hash = if let Some(password) = password {
            Some(
                Argon2::default()
                    .hash_password(password.as_bytes())
                    .map_err(|_| AuthError::Unavailable)?
                    .to_string(),
            )
        } else {
            None
        };
        let exists: bool = sqlx::query_scalar(
            "SELECT bootstrap_admin_principal_id IS NOT NULL \
             FROM trellis_platform.installation WHERE id = 1",
        )
        .fetch_one(&mut *conn)
        .await?;
        if exists {
            return Err(AuthError::Conflict(
                "Trellis already has its first administrator".into(),
            ));
        }
        sqlx::query(
            "INSERT INTO trellis_platform.principals \
             (principal_id, kind, state, created_at, updated_at, version) \
             VALUES ($1, 'user', 'active', $2, $2, 1)",
        )
        .bind(principal)
        .bind(now)
        .execute(&mut *conn)
        .await?;
        sqlx::query(
            "INSERT INTO trellis_platform.local_credentials \
             (principal_id, normalized_username, password_hash, hash_profile, \
              password_changed_at, updated_at, version) \
             VALUES ($1, $2, $3, 1, $4, $4, 1)",
        )
        .bind(principal)
        .bind(username.to_lowercase())
        .bind(hash)
        .bind(now)
        .execute(&mut *conn)
        .await?;
        sqlx::query(
            "UPDATE trellis_platform.installation \
             SET bootstrap_admin_principal_id = $1, bootstrap_admin_created_at = $2 \
             WHERE id = 1",
        )
        .bind(principal)
        .bind(now)
        .execute(&mut *conn)
        .await?;
        sqlx::query(
            "INSERT INTO trellis_platform.security_audit \
             (audit_id, actor_principal_id, kind, target_id, data_json, created_at, tenant_id) \
             VALUES ($1, $2, 'administrator.bootstrap', $2, '{}'::jsonb, $3, 'system')",
        )
        .bind(IdKind::Audit.generate())
        .bind(principal)
        .bind(now)
        .execute(&mut *conn)
        .await?;
        Ok(())
    }

    pub(super) async fn register_client_in_transaction(
        &self,
        tx: &mut PgTx<'_>,
        identity: &Mutation,
        registration: &ClientRegistration,
        now: i64,
    ) -> Result<u64, AuthError> {
        self.mutate_in_transaction(
            tx,
            identity,
            "client.register",
            registration,
            now,
            |tx| Box::pin(async move {
                Self::require_administration(
                    tx.conn(),
                    &identity.actor,
                    Administration::ManageClients,
                )
                .await?;
                if let Some(grants) = registration.metadata.get("grant_types") {
                    let grants = grants
                        .as_array()
                        .ok_or_else(|| AuthError::Invalid("invalid grant types".into()))?;
                    if grants.is_empty()
                        || grants.iter().any(|grant| {
                            !matches!(
                                grant.as_str(),
                                Some(
                                    "authorization_code"
                                        | "refresh_token"
                                        | "urn:ietf:params:oauth:grant-type:device_code"
                                )
                            )
                        })
                    {
                        return Err(AuthError::Invalid("unsupported grant types".into()));
                    }
                }
                let callback_free_device = registration.kind == "native"
                    && registration
                        .metadata
                        .get("grant_types")
                        .and_then(serde_json::Value::as_array)
                        .is_some_and(|grants| {
                            grants.iter().any(|grant| {
                                grant.as_str()
                                    == Some("urn:ietf:params:oauth:grant-type:device_code")
                            }) && grants.iter().all(|grant| {
                                matches!(
                                    grant.as_str(),
                                    Some(
                                        "urn:ietf:params:oauth:grant-type:device_code"
                                            | "refresh_token"
                                    )
                                )
                            })
                        });
                if !["browser", "native"].contains(&registration.kind.as_str())
                    || registration.client_id.is_empty()
                    || registration.display_name.is_empty()
                    || (registration.redirect_uris.is_empty() && !callback_free_device)
                {
                    return Err(AuthError::Invalid("invalid public client".into()));
                }
                for redirect in &registration.redirect_uris {
                    let uri = url::Url::parse(redirect)
                        .map_err(|_| AuthError::Invalid("invalid redirect".into()))?;
                    let loopback = match uri.host() {
                        Some(url::Host::Domain("localhost")) => true,
                        Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
                        Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
                        _ => false,
                    };
                    // The bundled Console is the one app sign-in's origin
                    // serves, and only at its own callback.
                    let console_callback = registration.client_id == super::CONSOLE_CLIENT_ID
                        && uri.path() == "/console/login"
                        && uri.query().is_none();
                    if !console_callback
                        && self
                            .settings
                            .reserves_origin(&uri.origin().ascii_serialization())
                    {
                        return Err(AuthError::Invalid("reserved_oauth_origin".into()));
                    }
                    // A plaintext loopback browser callback is development-only;
                    // HTTPS authenticates a loopback callback like any other host.
                    if uri.host_str().is_none()
                        || uri.fragment().is_some()
                        || !uri.username().is_empty()
                        || uri.password().is_some()
                        || (uri.scheme() != "https"
                            && !(uri.scheme() == "http"
                                && loopback
                                && (registration.development || registration.kind == "native")))
                        || (registration.kind == "browser"
                            && loopback
                            && uri.scheme() == "http"
                            && !registration.development)
                    {
                        return Err(AuthError::Invalid("unsafe redirect".into()));
                    }
                    super::warn_oauth_cookie_isolation(
                        &url::Url::parse(&self.settings.oauth_issuer)
                            .map_err(|_| AuthError::Denied)?,
                        &uri,
                    );
                }
                for name in &registration.implied_capabilities {
                    capability(tx.conn(), name).await?;
                }
                // Allowing administration without asking hands it to whatever
                // answers the client's callbacks, so saving such a client is
                // itself managing the platform. The saved mark is what lets
                // sign-in skip asking for it.
                Self::require_platform_for(
                    tx.conn(),
                    &identity.actor,
                    registration.implied_capabilities.iter().map(String::as_str),
                )
                .await?;
                let mut metadata = registration.metadata.clone();
                let mut administrative = false;
                for name in &registration.implied_capabilities {
                    administrative |=
                        super::administration::administrative(tx.conn(), name).await?;
                }
                if let Some(fields) = metadata.as_object_mut() {
                    fields.remove(IMPLIED_ADMINISTRATION);
                    if administrative {
                        fields.insert(IMPLIED_ADMINISTRATION.into(), Value::Bool(true));
                    }
                }
                let current: Option<(i64, String)> = sqlx::query_as(
                    "SELECT revision, kind FROM trellis_platform.oauth_clients WHERE client_id = $1",
                )
                .bind(&registration.client_id)
                .fetch_optional(tx.conn())
                .await?;
                expect_revision(
                    &format!("app {}", registration.client_id),
                    current
                        .as_ref()
                        .map(|(revision, _)| u64::try_from(*revision).unwrap_or(0)),
                    registration.expected_revision,
                )?;
                if current
                    .as_ref()
                    .is_some_and(|(_, kind)| kind != &registration.kind)
                {
                    return Err(AuthError::Invalid(
                        "client binding kind cannot change".into(),
                    ));
                }
                let client_tenant_id = if matches!(
                    registration.client_id.as_str(),
                    super::initialization::CONSOLE_CLIENT_ID | super::initialization::CLI_CLIENT_ID
                ) {
                    SYSTEM_TENANT_ID
                } else {
                    self.tenant_id()
                };
                let next_rev = registration.expected_revision + 1;
                let next_rev_i64 = i64::try_from(next_rev).map_err(|_| AuthError::Unavailable)?;
                sqlx::query(
                    "INSERT INTO trellis_platform.oauth_clients ( \
                        client_id, kind, display_name, redirect_uris_json, development, \
                        implied_capabilities_json, metadata_json, state, revision, \
                        created_at, updated_at, tenant_id \
                     ) VALUES ($1, $2, $3, $4, $5, $6, $7, 'active', $8, $9, $9, $10) \
                     ON CONFLICT (client_id) DO UPDATE SET \
                        kind = EXCLUDED.kind, \
                        display_name = EXCLUDED.display_name, \
                        redirect_uris_json = EXCLUDED.redirect_uris_json, \
                        development = EXCLUDED.development, \
                        implied_capabilities_json = EXCLUDED.implied_capabilities_json, \
                        metadata_json = EXCLUDED.metadata_json, \
                        revision = EXCLUDED.revision, \
                        updated_at = EXCLUDED.updated_at",
                )
                .bind(&registration.client_id)
                .bind(&registration.kind)
                .bind(&registration.display_name)
                .bind(serde_json::to_value(&registration.redirect_uris)?)
                .bind(registration.development)
                .bind(serde_json::to_value(&registration.implied_capabilities)?)
                .bind(metadata)
                .bind(next_rev_i64)
                .bind(now)
                .bind(client_tenant_id)
                .execute(tx.conn())
                .await?;
                tx.mark_clients_changed();
                enqueue_scope(
                    tx,
                    self.tenant_id(),
                    &EnforcementScope::Client(registration.client_id.clone()),
                    now,
                )
                .await?;
                Ok(next_rev)
            }),
        )
        .await
    }

    pub(super) async fn record_verified_login_in(
        tx: &mut PgTx<'_>,
        tenant_id: &str,
        login: &VerifiedLogin,
        now: i64,
    ) -> Result<String, AuthError> {
        let active: bool = sqlx::query_scalar(
            "SELECT EXISTS( \
                SELECT 1 FROM trellis_platform.principals \
                WHERE principal_id = $1 AND kind = 'user' AND state = 'active' \
            )",
        )
        .bind(&login.principal_id)
        .fetch_one(tx.conn())
        .await?;
        if !active || login.expires_at <= now {
            return Err(AuthError::Denied);
        }
        let mut fresh_until = None;
        if let Some(provider) = &login.provider_id {
            let row: Option<(String, i64)> = sqlx::query_as(
                "SELECT issuer, claim_freshness_seconds \
                 FROM trellis_platform.oidc_providers \
                 WHERE provider_id = $1 AND state = 'active'",
            )
            .bind(provider)
            .fetch_optional(tx.conn())
            .await?;
            let (issuer, freshness) = row.ok_or(AuthError::Denied)?;
            if login.upstream_issuer.as_deref() != Some(&issuer)
                || login.upstream_subject.as_ref().is_none_or(String::is_empty)
                || login
                    .verified_claims
                    .as_ref()
                    .is_none_or(|claims| !claims.is_object())
            {
                return Err(AuthError::Denied);
            }
            fresh_until = Some(now.saturating_add(freshness).min(login.expires_at));
            let mapped: Option<String> = sqlx::query_scalar(
                "SELECT principal_id \
                 FROM trellis_platform.provider_identities \
                 WHERE provider = $1 AND provider_subject = $2",
            )
            .bind(provider)
            .bind(&login.upstream_subject)
            .fetch_optional(tx.conn())
            .await?;
            if mapped.as_deref() != Some(&login.principal_id) {
                return Err(AuthError::Denied);
            }
        } else if login.upstream_issuer.is_some()
            || login.upstream_subject.is_some()
            || login.verified_claims.is_some()
        {
            return Err(AuthError::Denied);
        }
        let order: i64 = sqlx::query_scalar(
            "SELECT COALESCE(MAX(observation_order), 0) + 1 \
             FROM trellis_platform.login_sessions \
             WHERE principal_id = $1",
        )
        .bind(&login.principal_id)
        .fetch_one(tx.conn())
        .await?;
        let session = IdKind::Session.generate();
        sqlx::query(
            "INSERT INTO trellis_platform.login_sessions ( \
                login_session_id, principal_id, method, provider_id, \
                upstream_issuer, upstream_subject, verified_claims_json, \
                verified_roles_json, observed_at, observation_order, fresh_until, \
                expires_at, created_at, revision \
             ) VALUES ($1, $2, $3, $4, $5, $6, $7, '[]'::jsonb, $8, $9, $10, $11, $8, 1)",
        )
        .bind(&session)
        .bind(&login.principal_id)
        .bind(if login.provider_id.is_some() {
            "oidc"
        } else {
            "local"
        })
        .bind(&login.provider_id)
        .bind(&login.upstream_issuer)
        .bind(&login.upstream_subject)
        .bind(&login.verified_claims)
        .bind(now)
        .bind(order)
        .bind(fresh_until)
        .bind(login.expires_at)
        .execute(tx.conn())
        .await?;
        if login.provider_id.is_some() {
            enqueue_scope(
                tx,
                tenant_id,
                &EnforcementScope::Principal(login.principal_id.clone()),
                now,
            )
            .await?;
        }
        Ok(session)
    }

    pub(super) async fn register_oidc_provider_in_transaction(
        &self,
        tx: &mut PgTx<'_>,
        identity: &Mutation,
        registration: &OidcProviderRegistration,
        now: i64,
    ) -> Result<u64, AuthError> {
        self.mutate_in_transaction(tx, identity, "oidc.register", registration, now, |tx| {
            Box::pin(async move {
                Self::require_administration(
                    tx.conn(),
                    &identity.actor,
                    Administration::ManagePrincipals,
                )
                .await?;
                let invalid = |detail: &str| Err(AuthError::Invalid(detail.into()));
                let issuer = url::Url::parse(&registration.issuer).ok();
                let Some(issuer) = issuer
                    .filter(|issuer| issuer.scheme() == "https" && issuer.host_str().is_some())
                else {
                    return invalid(
                        "issuer must be an https URL, such as https://example.us.auth0.com/",
                    );
                };
                if !issuer.username().is_empty() || issuer.password().is_some() {
                    return invalid("issuer must not contain a username or password");
                }
                if issuer.query().is_some() || issuer.fragment().is_some() {
                    return invalid("issuer must not contain a query or fragment");
                }
                if trellis_protocol::model::parse_id(
                    &registration.provider_id,
                    &[trellis_protocol::model::IdKind::OidcProvider],
                )
                .is_err()
                {
                    return invalid("provider ID is not valid");
                }
                if registration.client_id.is_empty() {
                    return invalid("client ID must not be empty");
                }
                if registration.display_name.is_empty() {
                    return invalid("name must not be empty");
                }
                if registration.claim_freshness_seconds == 0 {
                    return invalid("claim freshness must be greater than zero");
                }
                if !registration.config.is_object() {
                    return invalid("provider settings must be an object");
                }
                let current: Option<i64> = sqlx::query_scalar(
                    "SELECT revision FROM trellis_platform.oidc_providers WHERE provider_id = $1",
                )
                .bind(&registration.provider_id)
                .fetch_optional(tx.conn())
                .await?;
                expect_revision(
                    &format!("OIDC provider {}", registration.provider_id),
                    current.map(|r| u64::try_from(r).unwrap_or(0)),
                    registration.expected_revision,
                )?;
                let old_issuer: Option<String> = sqlx::query_scalar(
                    "SELECT issuer FROM trellis_platform.oidc_providers WHERE provider_id = $1",
                )
                .bind(&registration.provider_id)
                .fetch_optional(tx.conn())
                .await?;
                if old_issuer
                    .as_ref()
                    .is_some_and(|issuer| issuer != &registration.issuer)
                {
                    return Err(AuthError::Invalid(
                        "provider identity cannot change issuer".into(),
                    ));
                }
                let taken: bool = sqlx::query_scalar(
                    "SELECT EXISTS( \
                        SELECT 1 FROM trellis_platform.oidc_providers \
                        WHERE issuer = $1 AND provider_id != $2 AND state != 'deleted' \
                    )",
                )
                .bind(&registration.issuer)
                .bind(&registration.provider_id)
                .fetch_one(tx.conn())
                .await?;
                if taken {
                    return Err(AuthError::Invalid(
                        "another sign-in provider already uses this issuer".into(),
                    ));
                }
                let next_rev = registration.expected_revision + 1;
                let next_rev_i64 = i64::try_from(next_rev).map_err(|_| AuthError::Unavailable)?;
                sqlx::query(
                    "INSERT INTO trellis_platform.oidc_providers ( \
                        provider_id, issuer, display_name, client_id, \
                        sealed_client_secret, config_json, claim_freshness_seconds, \
                        state, revision, created_at, updated_at, issuer_certificate \
                     ) VALUES ($1, $2, $3, $4, $5, $6, $7, 'active', $8, $9, $9, $10) \
                     ON CONFLICT (provider_id) DO UPDATE SET \
                        display_name = EXCLUDED.display_name, \
                        client_id = EXCLUDED.client_id, \
                        sealed_client_secret = EXCLUDED.sealed_client_secret, \
                        issuer_certificate = EXCLUDED.issuer_certificate, \
                        config_json = EXCLUDED.config_json, \
                        claim_freshness_seconds = EXCLUDED.claim_freshness_seconds, \
                        revision = EXCLUDED.revision, \
                        updated_at = EXCLUDED.updated_at",
                )
                .bind(&registration.provider_id)
                .bind(&registration.issuer)
                .bind(&registration.display_name)
                .bind(&registration.client_id)
                .bind(&registration.sealed_client_secret)
                .bind(&registration.config)
                .bind(i64::from(registration.claim_freshness_seconds))
                .bind(next_rev_i64)
                .bind(now)
                .bind(&registration.issuer_certificate)
                .execute(tx.conn())
                .await?;
                tx.mark_oidc_changed();
                enqueue_scope(
                    tx,
                    self.tenant_id(),
                    &EnforcementScope::OidcProvider(registration.provider_id.clone()),
                    now,
                )
                .await?;
                Ok(next_rev)
            })
        })
        .await
    }

    /// Persist a verified upstream link inside its owning account transaction.
    /// A subject already owned by another user cannot be reassigned.
    pub(super) async fn link_oidc_identity_in(
        conn: &mut PgConnection,
        principal: &str,
        provider: &str,
        subject: &str,
        now: i64,
    ) -> Result<bool, AuthError> {
        let valid: bool = sqlx::query_scalar(
            "SELECT EXISTS( \
                SELECT 1 \
                FROM trellis_platform.principals p, trellis_platform.oidc_providers o \
                WHERE p.principal_id = $1 AND p.kind = 'user' AND p.state = 'active' \
                  AND o.provider_id = $2 AND o.state = 'active' \
            )",
        )
        .bind(principal)
        .bind(provider)
        .fetch_one(&mut *conn)
        .await?;
        if !valid || subject.is_empty() {
            return Err(AuthError::Denied);
        }
        let existing: Option<String> = sqlx::query_scalar(
            "SELECT principal_id \
             FROM trellis_platform.provider_identities \
             WHERE provider = $1 AND provider_subject = $2",
        )
        .bind(provider)
        .bind(subject)
        .fetch_optional(&mut *conn)
        .await?;
        if existing.as_ref().is_some_and(|owner| owner != principal) {
            return Err(AuthError::IdentityTaken);
        }
        if existing.is_some() {
            return Ok(true);
        }
        sqlx::query(
            "INSERT INTO trellis_platform.provider_identities \
             (identity_id, principal_id, provider, provider_subject, linked_at, last_seen_at) \
             VALUES ($1, $2, $3, $4, $5, $5)",
        )
        .bind(IdKind::LinkedSignIn.generate())
        .bind(principal)
        .bind(provider)
        .bind(subject)
        .bind(now)
        .execute(&mut *conn)
        .await?;
        Ok(false)
    }

    /// The OAuth adapter supplies authenticated client/binding and DPoP proof.
    /// Auth rereads all principal, entitlement, consent and privilege policy here.
    pub(crate) async fn approve_grant(
        &self,
        identity: &Mutation,
        approval: &GrantApproval,
        now: i64,
    ) -> Result<String, AuthError> {
        self.mutate("oauth.approve", identity, approval, now, |tx| Box::pin(async move {
            if identity.actor != approval.principal_id
                || approval.expires_at <= now
                || approval.remember_until.is_some_and(|expiry| expiry <= now)
            {
                return Err(AuthError::Denied);
            }
            super::oauth::enrollment::validate_selection(
                tx.conn(),
                &approval.client_id,
                &approval.selection.required,
                &approval.selection.optional,
            )
            .await?;
            let login_expiry: Option<i64> = sqlx::query_scalar(
                "SELECT l.expires_at \
                 FROM trellis_platform.login_sessions l \
                 JOIN trellis_platform.principals p ON p.principal_id = l.principal_id \
                 WHERE l.login_session_id = $1 \
                   AND l.principal_id = $2 \
                   AND l.revoked_at IS NULL \
                   AND l.expires_at > $3 \
                   AND p.state = 'active'",
            )
            .bind(&approval.login_session_id)
            .bind(&approval.principal_id)
            .bind(now)
            .fetch_optional(tx.conn())
            .await?;
            let login_expiry = login_expiry.ok_or(AuthError::Denied)?;
            if let Some(presentation) = &approval.presentation {
                let sealed: Option<Vec<u8>> = sqlx::query_scalar(
                    "SELECT sealed_record \
                     FROM trellis_platform.oauth_artifacts \
                     WHERE kind = 'authorization' AND lookup_hash = $1 AND expires_at > $2",
                )
                .bind(&presentation.lookup_hash)
                .bind(now)
                .fetch_optional(tx.conn())
                .await?;
                if sealed
                    .as_ref()
                    .map(|bytes| URL_SAFE_NO_PAD.encode(Sha256::digest(bytes)))
                    != Some(presentation.sealed_digest.clone())
                {
                    return Err(AuthError::ConsentChanged);
                }
                if presentation.principal_id != approval.principal_id
                    || presentation.login_session_id != approval.login_session_id
                    || presentation.client_id != approval.client_id
                    || presentation.binding_kind != approval.binding_kind
                    || presentation.binding_value != approval.binding_value
                    || presentation.selection.required != approval.selection.required
                    || presentation.selection.optional != approval.selection.optional
                {
                    return Err(AuthError::Denied);
                }
                for (name, displayed) in &presentation.capabilities {
                    let current = match capability(tx.conn(), name).await {
                        Ok(value) => Some(value),
                        Err(AuthError::NotFound(_)) => None,
                        Err(error) => return Err(error),
                    };
                    if &current != displayed {
                        return Err(AuthError::ConsentChanged);
                    }
                }
                for (api, generation) in &presentation.api_generations {
                    let current: Option<i64> = sqlx::query_scalar(
                        "SELECT generation \
                         FROM trellis_platform.accepted_apis \
                         WHERE api_id = $1 AND tenant_id IN ($2, 'system') \
                         ORDER BY CASE WHEN tenant_id = $2 THEN 0 ELSE 1 END \
                         LIMIT 1",
                    )
                    .bind(api)
                    .bind(self.tenant_id())
                    .fetch_optional(tx.conn())
                    .await?;
                    if current.map(|g| u64::try_from(g).unwrap_or(0)) != Some(*generation) {
                        return Err(AuthError::ConsentChanged);
                    }
                }
            }
            let public = approval.public_jwk.as_object().ok_or(AuthError::Denied)?;
            if public.contains_key("d")
                || public.get("kty").and_then(Value::as_str) != Some("EC")
                || public.get("crv").and_then(Value::as_str) != Some("P-256")
            {
                return Err(AuthError::Denied);
            }
            let thumbprint = serde_json::json!({
                "crv": "P-256",
                "kty": "EC",
                "x": public.get("x").ok_or(AuthError::Denied)?,
                "y": public.get("y").ok_or(AuthError::Denied)?
            });
            if URL_SAFE_NO_PAD.encode(Sha256::digest(json(&thumbprint)?.as_bytes()))
                != approval.durable_dpop_jkt
            {
                return Err(AuthError::Denied);
            }
            if approval.binding_kind == "native"
                && approval.binding_value != approval.durable_dpop_jkt
            {
                return Err(AuthError::Denied);
            }
            if !["native", "browser"].contains(&approval.binding_kind.as_str()) {
                return Err(AuthError::Denied);
            }
            if approval.binding_kind == "browser" {
                let origin =
                    url::Url::parse(&approval.binding_value).map_err(|_| AuthError::Denied)?;
                let loopback =
                    matches!(origin.host_str(), Some("localhost" | "127.0.0.1" | "[::1]"));
                if origin.origin().ascii_serialization() != approval.binding_value
                    || (origin.scheme() != "https" && !(origin.scheme() == "http" && loopback))
                {
                    return Err(AuthError::Denied);
                }
            }
            let client: Option<(String, String)> = sqlx::query_as(
                "SELECT state, kind FROM trellis_platform.oauth_clients WHERE client_id = $1",
            )
            .bind(&approval.client_id)
            .fetch_optional(tx.conn())
            .await?;
            let registered = client.is_some();
            let kind = match client {
                Some((state, kind)) if state == "active" => kind,
                Some(_) => return Err(AuthError::Denied),
                None => sqlx::query_scalar::<_, String>(
                    "SELECT kind FROM trellis_platform.cimd_clients WHERE client_id = $1",
                )
                .bind(&approval.client_id)
                .fetch_optional(tx.conn())
                .await?
                .ok_or(AuthError::Denied)?,
            };
            if kind != approval.binding_kind {
                return Err(AuthError::Denied);
            }
            // Registered browser trust cannot stand in for a native user's
            // explicit approval, including Device Authorization Grant consent.
            let implied = implied_capabilities(tx.conn(), &approval.client_id)
                .await?
                .unwrap_or_default();
            if approval.presentation.as_ref().is_some_and(|presentation| {
                presentation.implied.iter().any(|name| !implied.contains(name))
            }) {
                return Err(AuthError::ConsentChanged);
            }
            let safeguards = self.settings.administration;
            let entitled = entitlements(
                tx.conn(),
                &approval.principal_id,
                Some(&approval.login_session_id),
                now,
            )
            .await?;
            if approval.presentation.is_some() {
                for name in &approval.selection.required {
                    if !super::policy::covers(tx.conn(), &entitled, name, true).await? {
                        return Err(AuthError::ConsentChanged);
                    }
                }
            }
            let selected: BTreeSet<_> = approval
                .selection
                .required
                .iter()
                .chain(&approval.selection.optional)
                .cloned()
                .collect();
            let declined: BTreeSet<_> = approval.declined.iter().cloned().collect();
            let choices: BTreeSet<_> = approval.approved.iter().cloned().collect();
            let reused: BTreeSet<_> = approval.reused_remembered.iter().cloned().collect();
            if !choices.is_subset(&selected)
                || !declined.is_subset(&selected)
                || !choices.is_disjoint(&declined)
                || !reused.is_subset(&choices)
            {
                return Err(AuthError::Denied);
            }
            let mut approved: Vec<CapabilityAuthority> = Vec::new();
            let mut consent_basis = BTreeMap::new();
            for name in &selected {
                let required = approval.selection.required.contains(name);
                let covered = super::policy::covers(tx.conn(), &entitled, name, required).await?;
                let allowed = implied.contains(name);
                let administrative = super::administration::administrative(tx.conn(), name).await?;
                // Optional access the person can't have yet is never offered,
                // so nothing about it was answered. What the app may have
                // without asking is kept in the grant all the same: evaluation
                // still requires the person to hold it, so it reaches the app
                // at the first renewal after they gain it, by a role or grant.
                let offered = required || covered;
                // Nor is administration an app can't receive shown, so leaving
                // it out is no answer either.
                let shown = offered
                    && !allowed
                    && (required
                        || !administrative
                        || registered
                        || !safeguards.registered_clients_only);
                let accepted = if allowed {
                    !required || covered
                } else {
                    covered && choices.contains(name)
                };
                if !accepted && required {
                    return Err(AuthError::RequiredMissing);
                }
                let cap = match capability(tx.conn(), name).await {
                    Ok(cap) => cap,
                    Err(AuthError::NotFound(_)) if !approval.selection.required.contains(name) => {
                        continue
                    }
                    Err(error) => return Err(error),
                };
                // Administration the app may have without asking was confirmed
                // by whoever allowed it, someone who manages the platform; any
                // other is confirmed by the person, in its own step.
                if accepted
                    && administrative
                    && ((safeguards.registered_clients_only && !registered)
                        || (safeguards.confirm_on_consent
                            && !approval.administration_confirmed
                            && !allowed))
                {
                    return Err(AuthError::Denied);
                }
                let cap_gen =
                    i64::try_from(cap.identity_generation.get()).map_err(|_| AuthError::Denied)?;
                let cap_consent_rev =
                    i64::try_from(cap.consent_revision.get()).map_err(|_| AuthError::Denied)?;
                let cap_tenant_id: String = sqlx::query_scalar(
                    "SELECT tenant_id FROM trellis_platform.capability_identities \
                     WHERE capability_id = $1 AND identity_generation = $2 \
                       AND tenant_id IN ($3, 'system') \
                     ORDER BY CASE WHEN tenant_id = $3 THEN 0 ELSE 1 END \
                     LIMIT 1",
                )
                .bind(name)
                .bind(cap_gen)
                .bind(self.tenant_id())
                .fetch_one(tx.conn())
                .await?;
                // Every answer on the page is remembered, declines included,
                // except an approval of administration: each delegation of it
                // is confirmed.
                if approval.remember
                    && shown
                    && !reused.contains(name)
                    && !(accepted && administrative)
                {
                    sqlx::query(
                        "INSERT INTO trellis_platform.remembered_consent ( \
                            tenant_id, principal_id, client_id, binding_kind, binding_value, \
                            capability_tenant_id, capability_id, capability_generation, \
                            consent_revision, decision, expires_at, revision, updated_at \
                         ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, 1, $12) \
                         ON CONFLICT ( \
                            tenant_id, principal_id, client_id, binding_kind, binding_value, \
                            capability_tenant_id, capability_id, capability_generation, consent_revision \
                         ) DO UPDATE SET \
                            decision = EXCLUDED.decision, \
                            expires_at = EXCLUDED.expires_at, \
                            revision = trellis_platform.remembered_consent.revision + 1, \
                            updated_at = EXCLUDED.updated_at",
                    )
                    .bind(self.tenant_id())
                    .bind(&approval.principal_id)
                    .bind(&approval.client_id)
                    .bind(&approval.binding_kind)
                    .bind(&approval.binding_value)
                    .bind(&cap_tenant_id)
                    .bind(name)
                    .bind(cap_gen)
                    .bind(cap_consent_rev)
                    .bind(if accepted { "approved" } else { "declined" })
                    .bind(approval.remember_until)
                    .bind(now)
                    .execute(tx.conn())
                    .await?;
                }
                if accepted {
                    let consent: Option<(String, Option<i64>, i64)> = sqlx::query_as(
                        "SELECT decision, expires_at, revision \
                         FROM trellis_platform.remembered_consent \
                         WHERE tenant_id = $1 \
                           AND principal_id = $2 \
                           AND client_id = $3 \
                           AND binding_kind = $4 \
                           AND binding_value = $5 \
                           AND capability_tenant_id = $6 \
                           AND capability_id = $7 \
                           AND capability_generation = $8 \
                           AND consent_revision = $9",
                    )
                    .bind(self.tenant_id())
                    .bind(&approval.principal_id)
                    .bind(&approval.client_id)
                    .bind(&approval.binding_kind)
                    .bind(&approval.binding_value)
                    .bind(&cap_tenant_id)
                    .bind(name)
                    .bind(cap_gen)
                    .bind(cap_consent_rev)
                    .fetch_optional(tx.conn())
                    .await?;
                    let (revision, expires_at) = if reused.contains(name) {
                        let (decision, expires, revision) = consent.ok_or(AuthError::Denied)?;
                        if decision != "approved" || expires.is_some_and(|expiry| expiry <= now) {
                            return Err(AuthError::Denied);
                        }
                        (u64::try_from(revision).unwrap_or(0), expires)
                    } else {
                        (
                            consent.map_or(0, |(_, _, revision)| {
                                u64::try_from(revision).unwrap_or(0)
                            }),
                            if approval.remember {
                                approval.remember_until
                            } else {
                                None
                            },
                        )
                    };
                    consent_basis.insert(
                        name.clone(),
                        GrantConsentBasis {
                            revision,
                            expires_at,
                        },
                    );
                    approved.push(cap);
                }
            }
            let grant = if let Some(extended) = &approval.extends {
                let current: Option<(Value, Value, Value, Value)> = sqlx::query_as(
                    "SELECT required_capabilities_json, optional_capabilities_json, \
                            approved_capabilities_json, consent_basis_json \
                     FROM trellis_platform.oauth_grants \
                     WHERE oauth_grant_id = $1 AND principal_id = $2 \
                       AND login_session_id = $3 AND client_id = $4 \
                       AND binding_kind = $5 AND binding_value = $6 \
                       AND durable_dpop_jkt = $7 AND revoked_at IS NULL \
                       AND expires_at > $8",
                )
                .bind(extended)
                .bind(&approval.principal_id)
                .bind(&approval.login_session_id)
                .bind(&approval.client_id)
                .bind(&approval.binding_kind)
                .bind(&approval.binding_value)
                .bind(&approval.durable_dpop_jkt)
                .bind(now)
                .fetch_optional(tx.conn())
                .await?;
                let (required, optional, held, basis) = current.ok_or(AuthError::Denied)?;
                // Extending only adds. Everything the grant held stays, so its
                // live sessions renew into wider authority and never lose any;
                // disconnecting the app is how a user narrows it.
                let mut required: Vec<String> = serde_json::from_value(required)?;
                for name in &approval.selection.required {
                    if !required.contains(name) {
                        required.push(name.clone());
                    }
                }
                let mut optional: Vec<String> = serde_json::from_value(optional)?;
                optional.extend(approval.selection.optional.iter().cloned());
                optional.retain(|name| !required.contains(name));
                optional.sort();
                optional.dedup();
                let mut held: Vec<CapabilityAuthority> = serde_json::from_value(held)?;
                held.retain(|cap| {
                    !approved
                        .iter()
                        .any(|added| added.capability_id == cap.capability_id)
                });
                held.extend(approved.iter().cloned());
                let mut basis: BTreeMap<String, GrantConsentBasis> =
                    serde_json::from_value(basis)?;
                basis.extend(consent_basis);
                sqlx::query(
                    "UPDATE trellis_platform.oauth_grants \
                     SET required_capabilities_json = $1, \
                         optional_capabilities_json = $2, \
                         approved_capabilities_json = $3, \
                         consent_basis_json = $4, \
                         revision = revision + 1 \
                     WHERE oauth_grant_id = $5",
                )
                .bind(serde_json::to_value(&required)?)
                .bind(serde_json::to_value(&optional)?)
                .bind(serde_json::to_value(&held)?)
                .bind(serde_json::to_value(&basis)?)
                .bind(extended)
                .execute(tx.conn())
                .await?;
                extended.clone()
            } else {
                let grant = IdKind::OauthGrant.generate();
                sqlx::query(
                    "INSERT INTO trellis_platform.oauth_grants ( \
                        oauth_grant_id, tenant_id, principal_id, login_session_id, \
                        client_id, binding_kind, binding_value, durable_dpop_jkt, \
                        public_jwk_json, required_capabilities_json, \
                        optional_capabilities_json, approved_capabilities_json, \
                        consent_basis_json, created_at, expires_at, revoked_at, revision \
                     ) VALUES ( \
                        $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, NULL, 1 \
                     )",
                )
                .bind(&grant)
                .bind(self.tenant_id())
                .bind(&approval.principal_id)
                .bind(&approval.login_session_id)
                .bind(&approval.client_id)
                .bind(&approval.binding_kind)
                .bind(&approval.binding_value)
                .bind(&approval.durable_dpop_jkt)
                .bind(&approval.public_jwk)
                .bind(serde_json::to_value(&approval.selection.required)?)
                .bind(serde_json::to_value(&approval.selection.optional)?)
                .bind(serde_json::to_value(&approved)?)
                .bind(serde_json::to_value(&consent_basis)?)
                .bind(now)
                .bind(approval.expires_at.min(login_expiry))
                .execute(tx.conn())
                .await?;
                grant
            };
            if approval.remember {
                enqueue_scope(
                    tx,
                    self.tenant_id(),
                    &EnforcementScope::Principal(approval.principal_id.clone()),
                    now,
                )
                .await?;
            }
            if let Some(presentation) = &approval.presentation {
                sqlx::query(
                    "DELETE FROM trellis_platform.oauth_artifacts \
                     WHERE kind = 'authorization' AND lookup_hash = $1",
                )
                .bind(&presentation.lookup_hash)
                .execute(tx.conn())
                .await?;
            }
            Ok(grant)
        }))
        .await
    }
}
