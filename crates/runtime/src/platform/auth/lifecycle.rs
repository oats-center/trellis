use super::Administration;
use std::collections::{BTreeMap, BTreeSet};
use trellis_protocol::model::IdKind;

use argon2::{Argon2, PasswordHasher};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use rusqlite::{params, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest as _, Sha256};
use trellis_protocol::CapabilityAuthority;

use super::authorization_sessions::GrantConsentBasis;
use super::policy::{capability, entitlements, CapabilitySelection};
use super::revocation::{enqueue_scope, EnforcementScope};
use super::sqlite::{decode, json, AuthError, Connection, Mutation, SqliteAuthorizationStore};

/// Client metadata marking that someone who manages the platform allowed its
/// administrative capabilities without asking.
pub(super) const IMPLIED_ADMINISTRATION: &str = "trellis_implied_administration";

/// What an active registered web app may have without asking: each listed
/// capability, and each listed group with its current members. Administration
/// counts only where someone who manages the platform allowed it, which the
/// client's saved mark records. `None` when the client is not an active
/// registered web app.
pub(super) fn implied_capabilities(
    connection: &Connection,
    client_id: &str,
) -> Result<Option<Vec<String>>, AuthError> {
    let client: Option<(String, String)> = connection
        .query_row(
            "SELECT implied_capabilities_json,metadata_json FROM auth_oauth_clients \
            WHERE client_id=?1 AND state='active' AND kind='browser'",
            [client_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    let Some((implied, metadata)) = client else {
        return Ok(None);
    };
    let mut implied: Vec<String> = decode(&implied)?;
    let metadata: Value = decode(&metadata)?;
    if metadata.get(IMPLIED_ADMINISTRATION) != Some(&Value::Bool(true)) {
        let mut kept = Vec::new();
        for id in implied {
            if !super::administration::administrative(connection, &id)? {
                kept.push(id);
            }
        }
        implied = kept;
    }
    super::policy::with_members(connection, implied).map(Some)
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

impl SqliteAuthorizationStore {
    pub(super) fn bootstrap_administrator_in_transaction(
        connection: &crate::platform::auth::sqlite::Connection,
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
        let minimum = super::sign_in::read(connection)?.password_min_length.0;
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
        let exists: bool = connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM auth_bootstrap_administrator)",
            [],
            |row| row.get(0),
        )?;
        if exists {
            return Err(AuthError::Conflict(
                "Trellis already has its first administrator".into(),
            ));
        }
        connection.execute(
            "INSERT INTO auth_principals(principal_id,kind,state,created_at,\
            updated_at,version) \
            VALUES(?1,'user','active',?2,?2,1)",
            params![principal, now],
        )?;
        connection.execute(
            "INSERT INTO auth_local_credentials(principal_id,normalized_username,\
            password_hash,hash_profile,password_changed_at,updated_at,version) \
            VALUES(?1,?2,?3,1,?4,?4,1)",
            params![principal, username.to_lowercase(), hash, now],
        )?;
        connection.execute(
            "INSERT INTO auth_bootstrap_administrator VALUES(1,?1,?2)",
            params![principal, now],
        )?;
        connection.execute(
            "INSERT INTO auth_security_audit(audit_id,actor_principal_id,kind,\
            target_id,data_json,created_at,tenant_id) \
            VALUES(?1,?2,'administrator.bootstrap',?2,'{}',?3,'system')",
            params![
                trellis_protocol::model::IdKind::Audit.generate(),
                principal,
                now
            ],
        )?;
        Ok(())
    }

    pub(super) fn register_client_in_transaction(
        &self,
        connection: &crate::platform::auth::sqlite::Connection,
        identity: &Mutation,
        registration: &ClientRegistration,
        now: i64,
    ) -> Result<u64, AuthError> {
        self.mutate_in_transaction(
            connection,
            identity,
            "client.register",
            registration,
            now,
            |connection| {
                Self::require_administration(
                    connection,
                    &identity.actor,
                    Administration::ManageClients,
                )?;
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
                    capability(connection, name)?;
                }
                // Allowing administration without asking hands it to whatever
                // answers the client's callbacks, so saving such a client is
                // itself managing the platform. The saved mark is what lets
                // sign-in skip asking for it.
                Self::require_platform_for(
                    connection,
                    &identity.actor,
                    registration.implied_capabilities.iter().map(String::as_str),
                )?;
                let mut metadata = registration.metadata.clone();
                let mut administrative = false;
                for name in &registration.implied_capabilities {
                    administrative |= super::administration::administrative(connection, name)?;
                }
                if let Some(fields) = metadata.as_object_mut() {
                    fields.remove(IMPLIED_ADMINISTRATION);
                    if administrative {
                        fields.insert(IMPLIED_ADMINISTRATION.into(), Value::Bool(true));
                    }
                }
                let current: Option<(u64, String)> = connection
                    .query_row(
                        "SELECT revision,kind FROM auth_oauth_clients WHERE client_id=?1",
                        [&registration.client_id],
                        |row| Ok((row.get(0)?, row.get(1)?)),
                    )
                    .optional()?;
                super::sqlite::expect_revision(
                    &format!("app {}", registration.client_id),
                    current.as_ref().map(|(revision, _)| *revision),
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
                    super::tenants::SYSTEM_TENANT_ID
                } else {
                    super::tenants::DEFAULT_TENANT_ID
                };
                connection.execute(
                    "INSERT INTO auth_oauth_clients(\
                    client_id,kind,display_name,redirect_uris_json,development,\
                    implied_capabilities_json,metadata_json,state,revision,\
                    created_at,updated_at,tenant_id) \
                VALUES(?1,?2,?3,?4,?5,?6,?7,'active',?8,?9,?9,?10) \
                ON CONFLICT(client_id) \
                DO UPDATE SET kind=excluded.kind,display_name=excluded.display_name,\
                redirect_uris_json=excluded.redirect_uris_json,\
                development=excluded.development,\
                implied_capabilities_json=excluded.implied_capabilities_json,\
                metadata_json=excluded.metadata_json,revision=excluded.revision,\
                updated_at=excluded.updated_at",
                    params![
                        registration.client_id,
                        registration.kind,
                        registration.display_name,
                        json(&registration.redirect_uris)?,
                        registration.development,
                        json(&registration.implied_capabilities)?,
                        json(&metadata)?,
                        registration.expected_revision + 1,
                        now,
                        client_tenant_id
                    ],
                )?;
                enqueue_scope(
                    connection,
                    &EnforcementScope::Client(registration.client_id.clone()),
                    now,
                )?;
                Ok(registration.expected_revision + 1)
            },
        )
    }

    pub(super) fn record_verified_login_in(
        connection: &crate::platform::auth::sqlite::Connection,
        login: &VerifiedLogin,
        now: i64,
    ) -> Result<String, AuthError> {
        let active: bool = connection.query_row(
            "SELECT EXISTS(SELECT 1 \
            FROM auth_principals \
            WHERE principal_id=?1 \
            AND kind='user' AND state='active')",
            [&login.principal_id],
            |row| row.get(0),
        )?;
        if !active || login.expires_at <= now {
            return Err(AuthError::Denied);
        }
        let mut fresh_until = None;
        if let Some(provider) = &login.provider_id {
            let (issuer, freshness): (String, i64) = connection
                .query_row(
                    "SELECT issuer,claim_freshness_seconds \
                    FROM auth_oidc_providers \
                    WHERE provider_id=?1 \
                    AND state='active'",
                    [provider],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .optional()?
                .ok_or(AuthError::Denied)?;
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
            let mapped: Option<String> = connection
                .query_row(
                    "SELECT principal_id \
                    FROM auth_provider_identities \
                    WHERE provider=?1 AND provider_subject=?2",
                    params![provider, login.upstream_subject],
                    |row| row.get(0),
                )
                .optional()?;
            if mapped.as_deref() != Some(&login.principal_id) {
                return Err(AuthError::Denied);
            }
        } else if login.upstream_issuer.is_some()
            || login.upstream_subject.is_some()
            || login.verified_claims.is_some()
        {
            return Err(AuthError::Denied);
        }
        let order: u64 = connection.query_row(
            "SELECT coalesce(max(observation_order),0)+1 \
            FROM auth_login_sessions \
            WHERE principal_id=?1",
            [&login.principal_id],
            |row| row.get(0),
        )?;
        let session = IdKind::Session.generate();
        connection.execute(
            "INSERT INTO auth_login_sessions(login_session_id,principal_id,method,\
            provider_id,upstream_issuer,upstream_subject,verified_claims_json,\
            verified_roles_json,observed_at,observation_order,fresh_until,\
            expires_at,created_at,revision) \
            VALUES(?1,?2,?3,?4,?5,?6,?7,'[]',?8,?9,?10,?11,?8,1)",
            params![
                session,
                login.principal_id,
                if login.provider_id.is_some() {
                    "oidc"
                } else {
                    "local"
                },
                login.provider_id,
                login.upstream_issuer,
                login.upstream_subject,
                login.verified_claims.as_ref().map(json).transpose()?,
                now,
                order,
                fresh_until,
                login.expires_at
            ],
        )?;
        if login.provider_id.is_some() {
            enqueue_scope(
                connection,
                &EnforcementScope::Principal(login.principal_id.clone()),
                now,
            )?;
        }
        Ok(session)
    }

    pub(super) fn register_oidc_provider_in_transaction(
        &self,
        connection: &crate::platform::auth::sqlite::Connection,
        identity: &Mutation,
        registration: &OidcProviderRegistration,
        now: i64,
    ) -> Result<u64, AuthError> {
        self.mutate_in_transaction(
            connection,
            identity,
            "oidc.register",
            registration,
            now,
            |connection| {
                Self::require_administration(
                    connection,
                    &identity.actor,
                    Administration::ManagePrincipals,
                )?;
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
                let current: Option<u64> = connection
                    .query_row(
                        "SELECT revision FROM auth_oidc_providers WHERE provider_id=?1",
                        [&registration.provider_id],
                        |row| row.get(0),
                    )
                    .optional()?;
                super::sqlite::expect_revision(
                    &format!("OIDC provider {}", registration.provider_id),
                    current,
                    registration.expected_revision,
                )?;
                let old_issuer: Option<String> = connection
                    .query_row(
                        "SELECT issuer FROM auth_oidc_providers WHERE provider_id=?1",
                        [&registration.provider_id],
                        |row| row.get(0),
                    )
                    .optional()?;
                if old_issuer
                    .as_ref()
                    .is_some_and(|issuer| issuer != &registration.issuer)
                {
                    return Err(AuthError::Invalid(
                        "provider identity cannot change issuer".into(),
                    ));
                }
                let taken: bool = connection.query_row(
                    "SELECT EXISTS(SELECT 1 FROM auth_oidc_providers \
                    WHERE issuer=?1 AND provider_id!=?2 AND state!='deleted')",
                    params![registration.issuer, registration.provider_id],
                    |row| row.get(0),
                )?;
                if taken {
                    return Err(AuthError::Invalid(
                        "another sign-in provider already uses this issuer".into(),
                    ));
                }
                connection.execute(
                    "INSERT INTO auth_oidc_providers(provider_id,issuer,display_name,\
                    client_id,sealed_client_secret,config_json,claim_freshness_seconds,\
                    state,revision,created_at,updated_at,issuer_certificate) \
                    VALUES(?1,?2,?3,?4,?5,?6,?7,'active',?8,?9,?9,?10) \
                    ON CONFLICT(provider_id) \
                    DO UPDATE SET display_name=excluded.display_name,\
                    client_id=excluded.client_id,\
                    sealed_client_secret=excluded.sealed_client_secret,\
                    issuer_certificate=excluded.issuer_certificate,\
                    config_json=excluded.config_json,\
                    claim_freshness_seconds=excluded.claim_freshness_seconds,\
                    revision=excluded.revision,updated_at=excluded.updated_at",
                    params![
                        registration.provider_id,
                        registration.issuer,
                        registration.display_name,
                        registration.client_id,
                        registration.sealed_client_secret,
                        json(&registration.config)?,
                        registration.claim_freshness_seconds,
                        registration.expected_revision + 1,
                        now,
                        registration.issuer_certificate
                    ],
                )?;
                enqueue_scope(
                    connection,
                    &EnforcementScope::OidcProvider(registration.provider_id.clone()),
                    now,
                )?;
                Ok(registration.expected_revision + 1)
            },
        )
    }

    /// Persist a verified upstream link inside its owning account transaction.
    /// A subject already owned by another user cannot be reassigned.
    pub(super) fn link_oidc_identity_in(
        connection: &Connection,
        principal: &str,
        provider: &str,
        subject: &str,
        now: i64,
    ) -> Result<bool, AuthError> {
        let valid: bool = connection.query_row(
            "SELECT EXISTS(SELECT 1 \
            FROM auth_principals p,auth_oidc_providers o \
            WHERE p.principal_id=?1 \
            AND p.kind='user' AND p.state='active' \
            AND o.provider_id=?2 \
            AND o.state='active')",
            params![principal, provider],
            |row| row.get(0),
        )?;
        if !valid || subject.is_empty() {
            return Err(AuthError::Denied);
        }
        let existing: Option<String> = connection
            .query_row(
                "SELECT principal_id \
                FROM auth_provider_identities \
                WHERE provider=?1 AND provider_subject=?2",
                params![provider, subject],
                |row| row.get(0),
            )
            .optional()?;
        if existing.as_ref().is_some_and(|owner| owner != principal) {
            return Err(AuthError::IdentityTaken);
        }
        if existing.is_some() {
            return Ok(true);
        }
        connection.execute(
            "INSERT INTO auth_provider_identities(identity_id,principal_id,\
            provider,provider_subject,linked_at,last_seen_at) \
            VALUES(?1,?2,?3,?4,?5,?5)",
            params![
                IdKind::LinkedSignIn.generate(),
                principal,
                provider,
                subject,
                now
            ],
        )?;
        Ok(false)
    }

    /// The OAuth adapter supplies authenticated client/binding and DPoP proof.
    /// Auth rereads all principal, entitlement, consent and privilege policy here.
    pub(crate) fn approve_grant(
        &self,
        identity: &Mutation,
        approval: &GrantApproval,
        now: i64,
    ) -> Result<String, AuthError> {
        self.mutate(identity, "oauth.approve", approval, now, |connection| {
            if identity.actor != approval.principal_id
                || approval.expires_at <= now
                || approval.remember_until.is_some_and(|expiry| expiry <= now)
            {
                return Err(AuthError::Denied);
            }
            super::oauth::enrollment::validate_selection(
                connection,
                &approval.client_id,
                &approval.selection.required,
                &approval.selection.optional,
            )?;
            let login_expiry: Option<i64> = connection
                .query_row(
                    "SELECT l.expires_at \
                    FROM auth_login_sessions l \
                    JOIN auth_principals p USING(principal_id) \
                    WHERE l.login_session_id=?1 \
                    AND l.principal_id=?2 \
                    AND l.revoked_at IS NULL \
                    AND l.expires_at>?3 \
                    AND p.state='active'",
                    params![approval.login_session_id, approval.principal_id, now],
                    |row| row.get(0),
                )
                .optional()?;
            let login_expiry = login_expiry.ok_or(AuthError::Denied)?;
            if let Some(presentation) = &approval.presentation {
                let sealed: Option<Vec<u8>> = connection
                    .query_row(
                        "SELECT sealed_record \
                        FROM auth_oauth_artifacts \
                        WHERE kind='authorization' \
                        AND lookup_hash=?1 AND expires_at>?2",
                        params![presentation.lookup_hash, now],
                        |row| row.get(0),
                    )
                    .optional()?;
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
                    let current = match capability(connection, name) {
                        Ok(value) => Some(value),
                        Err(AuthError::NotFound(_)) => None,
                        Err(error) => return Err(error),
                    };
                    if &current != displayed {
                        return Err(AuthError::ConsentChanged);
                    }
                }
                for (api, generation) in &presentation.api_generations {
                    let current: Option<u64> = connection
                        .query_row(
                            "SELECT generation FROM auth_accepted_apis WHERE api_id=?1",
                            [api],
                            |row| row.get(0),
                        )
                        .optional()?;
                    if current != Some(*generation) {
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
                "crv":"P-256",
                "kty":"EC",
                "x":public.get("x").ok_or(AuthError::Denied)?,
                "y":public.get("y").ok_or(AuthError::Denied)?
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
            let client: Option<(String, String)> = connection
                .query_row(
                    "SELECT state,kind FROM auth_oauth_clients WHERE client_id=?1",
                    [&approval.client_id],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .optional()?;
            let registered = client.is_some();
            let kind = match client {
                Some((state, kind)) if state == "active" => kind,
                Some(_) => return Err(AuthError::Denied),
                None => connection
                    .query_row(
                        "SELECT kind FROM auth_cimd_clients WHERE client_id=?1",
                        [&approval.client_id],
                        |row| row.get(0),
                    )
                    .optional()?
                    .ok_or(AuthError::Denied)?,
            };
            if kind != approval.binding_kind {
                return Err(AuthError::Denied);
            }
            // Registered browser trust cannot stand in for a native user's
            // explicit approval, including Device Authorization Grant consent.
            let implied =
                implied_capabilities(connection, &approval.client_id)?.unwrap_or_default();
            let safeguards = self.settings.administration;
            let entitled = entitlements(
                connection,
                &approval.principal_id,
                Some(&approval.login_session_id),
                now,
            )?;
            if approval.presentation.is_some() {
                for name in &approval.selection.required {
                    if !super::policy::covers(connection, &entitled, name, true)? {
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
                let covered = super::policy::covers(connection, &entitled, name, required)?;
                let allowed = implied.contains(name);
                let administrative = super::administration::administrative(connection, name)?;
                // Optional access the person can't have yet is never offered,
                // so nothing about it was answered. What the app may have
                // without asking is kept in the grant all the same: evaluation
                // still requires the person to hold it, so it reaches the app
                // at the first renewal after they gain it, by a role or grant.
                let offered = required || covered;
                // Nor is administration an app can't receive shown, so leaving
                // it out is no answer either.
                let shown = offered
                    && (required
                        || !administrative
                        || registered
                        || !safeguards.registered_clients_only);
                let accepted = if offered {
                    // Implied choices are still explicit members of this
                    // request; original declines always win.
                    (choices.contains(name) || allowed) && !declined.contains(name) && covered
                } else {
                    allowed
                };
                if !accepted && required {
                    return Err(AuthError::RequiredMissing);
                }
                let cap = match capability(connection, name) {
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
                // Every answer on the page is remembered, declines included,
                // except an approval of administration: each delegation of it
                // is confirmed.
                if approval.remember
                    && shown
                    && !reused.contains(name)
                    && !(accepted && administrative)
                {
                    connection.execute(
                        "INSERT INTO auth_remembered_consent \
                        VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,1,?10) \
                        ON CONFLICT(principal_id,client_id,binding_kind,binding_value,\
                        capability_id,capability_generation,consent_revision) \
                        DO UPDATE SET decision=excluded.decision,\
                        expires_at=excluded.expires_at,revision=revision+1,\
                        updated_at=excluded.updated_at",
                        params![
                            approval.principal_id,
                            approval.client_id,
                            approval.binding_kind,
                            approval.binding_value,
                            name,
                            cap.identity_generation.get(),
                            cap.consent_revision.get(),
                            if accepted { "approved" } else { "declined" },
                            approval.remember_until,
                            now
                        ],
                    )?;
                }
                if accepted {
                    let consent: Option<(String, Option<i64>, u64)> = connection
                        .query_row(
                            "SELECT decision,expires_at,revision \
                            FROM auth_remembered_consent \
                            WHERE principal_id=?1 \
                            AND client_id=?2 AND binding_kind=?3 \
                            AND binding_value=?4 \
                            AND capability_id=?5 \
                            AND capability_generation=?6 \
                            AND consent_revision=?7",
                            params![
                                approval.principal_id,
                                approval.client_id,
                                approval.binding_kind,
                                approval.binding_value,
                                name,
                                cap.identity_generation.get(),
                                cap.consent_revision.get()
                            ],
                            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                        )
                        .optional()?;
                    let (revision, expires_at) = if reused.contains(name) {
                        let (decision, expires, revision) = consent.ok_or(AuthError::Denied)?;
                        if decision != "approved" || expires.is_some_and(|expiry| expiry <= now) {
                            return Err(AuthError::Denied);
                        }
                        (revision, expires)
                    } else {
                        (
                            consent.map_or(0, |(_, _, revision)| revision),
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
                let current: Option<(String, String, String, String)> = connection
                    .query_row(
                        "SELECT required_capabilities_json,optional_capabilities_json,\
                        approved_capabilities_json,consent_basis_json \
                        FROM auth_oauth_grants \
                        WHERE oauth_grant_id=?1 AND principal_id=?2 \
                        AND login_session_id=?3 AND client_id=?4 \
                        AND binding_kind=?5 AND binding_value=?6 \
                        AND durable_dpop_jkt=?7 AND revoked_at IS NULL \
                        AND expires_at>?8",
                        params![
                            extended,
                            approval.principal_id,
                            approval.login_session_id,
                            approval.client_id,
                            approval.binding_kind,
                            approval.binding_value,
                            approval.durable_dpop_jkt,
                            now
                        ],
                        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
                    )
                    .optional()?;
                let (required, optional, held, basis) = current.ok_or(AuthError::Denied)?;
                // Extending only adds. Everything the grant held stays, so its
                // live sessions renew into wider authority and never lose any;
                // disconnecting the app is how a user narrows it.
                let mut required: Vec<String> = decode(&required)?;
                for name in &approval.selection.required {
                    if !required.contains(name) {
                        required.push(name.clone());
                    }
                }
                let mut optional: Vec<String> = decode(&optional)?;
                optional.extend(approval.selection.optional.iter().cloned());
                optional.retain(|name| !required.contains(name));
                optional.sort();
                optional.dedup();
                let mut held: Vec<CapabilityAuthority> = decode(&held)?;
                held.retain(|cap| {
                    !approved
                        .iter()
                        .any(|added| added.capability_id == cap.capability_id)
                });
                held.extend(approved.iter().cloned());
                let mut basis: BTreeMap<String, GrantConsentBasis> = decode(&basis)?;
                basis.extend(consent_basis);
                connection.execute(
                    "UPDATE auth_oauth_grants \
                    SET required_capabilities_json=?1,optional_capabilities_json=?2,\
                    approved_capabilities_json=?3,consent_basis_json=?4,\
                    revision=revision+1 \
                    WHERE oauth_grant_id=?5",
                    params![
                        json(&required)?,
                        json(&optional)?,
                        json(&held)?,
                        json(&basis)?,
                        extended
                    ],
                )?;
                extended.clone()
            } else {
                let grant = trellis_protocol::model::IdKind::OauthGrant.generate();
                connection.execute(
                    "INSERT INTO auth_oauth_grants(oauth_grant_id,principal_id,\
                    login_session_id,client_id,binding_kind,binding_value,\
                    durable_dpop_jkt,public_jwk_json,required_capabilities_json,\
                    optional_capabilities_json,approved_capabilities_json,\
                    consent_basis_json,created_at,expires_at,revoked_at,revision) \
                    VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,NULL,1)",
                    params![
                        grant,
                        approval.principal_id,
                        approval.login_session_id,
                        approval.client_id,
                        approval.binding_kind,
                        approval.binding_value,
                        approval.durable_dpop_jkt,
                        json(&approval.public_jwk)?,
                        json(&approval.selection.required)?,
                        json(&approval.selection.optional)?,
                        json(&approved)?,
                        json(&consent_basis)?,
                        now,
                        approval.expires_at.min(login_expiry)
                    ],
                )?;
                grant
            };
            if approval.remember {
                enqueue_scope(
                    connection,
                    &EnforcementScope::Principal(approval.principal_id.clone()),
                    now,
                )?;
            }
            if let Some(presentation) = &approval.presentation {
                connection.execute(
                    "DELETE FROM auth_oauth_artifacts \
                    WHERE kind='authorization' \
                    AND lookup_hash=?1",
                    [&presentation.lookup_hash],
                )?;
            }
            Ok(grant)
        })
    }
}
