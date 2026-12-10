//! Local presentation data, independent of login identity and authorization.

use serde::{Deserialize, Serialize};
use sqlx::PgConnection;
use trellis_runtime_apis::AuthUserProfileUpdateRequest;

use super::postgres::{changed_since, AuthError};

/// Only validated standard presentation claims are retained per linked identity.
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct VerifiedProfile {
    pub(super) name: Option<String>,
    pub(super) given_name: Option<String>,
    pub(super) family_name: Option<String>,
    pub(super) email: Option<String>,
    pub(super) email_verified: Option<bool>,
    pub(super) picture: Option<String>,
}

pub(super) fn image_url(value: &str) -> bool {
    value.len() <= 2048
        && url::Url::parse(value).is_ok_and(|url| super::remote_http::public_url(&url))
}

fn email(value: &str) -> bool {
    value.len() <= 320
        && !value.chars().any(char::is_whitespace)
        && !value.chars().any(char::is_control)
        && value.split_once('@').is_some_and(|(local, domain)| {
            !local.is_empty() && !domain.is_empty() && !domain.contains('@')
        })
}

impl VerifiedProfile {
    pub(super) fn from_claims(claims: &serde_json::Value) -> Self {
        let text = |key: &str, max: usize| {
            claims
                .get(key)
                .and_then(|value| value.as_str())
                .map(str::trim)
                .filter(|value| {
                    !value.is_empty() && value.len() <= max && !value.chars().any(char::is_control)
                })
                .map(str::to_owned)
        };
        let address = text("email", 320).filter(|value| email(value));
        Self {
            name: text("name", 256),
            given_name: text("given_name", 256),
            family_name: text("family_name", 256),
            email_verified: address.as_ref().and_then(|_| {
                claims
                    .get("email_verified")
                    .and_then(|value| value.as_bool())
            }),
            email: address,
            picture: text("picture", 2048).filter(|value| image_url(value)),
        }
    }

    /// Fill missing fields only. Verification is always tied to the same address.
    pub(super) fn fill(&mut self, fallback: Self) {
        if self.name.is_none() {
            self.name = fallback.name;
        }
        if self.given_name.is_none() {
            self.given_name = fallback.given_name;
        }
        if self.family_name.is_none() {
            self.family_name = fallback.family_name;
        }
        if self.picture.is_none() {
            self.picture = fallback.picture;
        }
        if self.email.is_none() {
            self.email = fallback.email;
            self.email_verified = fallback.email_verified;
        } else if self.email == fallback.email && self.email_verified.is_none() {
            self.email_verified = fallback.email_verified;
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct StoredProfile {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    display_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    given_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    family_name: Option<String>,
    display_source: String,
    given_source: String,
    family_source: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    email: Option<String>,
    email_verified: bool,
    email_source: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    email_provider: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    picture: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    picture_provider: Option<String>,
    revision: u64,
    updated_at: i64,
}

#[derive(Clone, Debug, PartialEq)]
pub(super) struct Profile {
    pub(super) display_name: String,
    pub(super) given_name: Option<String>,
    pub(super) family_name: Option<String>,
    display_source: String,
    given_source: String,
    family_source: String,
    pub(super) email: Option<String>,
    pub(super) email_verified: bool,
    email_source: String,
    email_provider: Option<String>,
    /// The picture of `picture_provider`'s linked identity, when it has one.
    pub(super) picture: Option<String>,
    /// The linked provider whose picture the account shows; `None` is Gravatar.
    pub(super) picture_provider: Option<String>,
    pub(super) revision: u64,
}

/// The name shown for someone who has neither set one nor been given one by
/// their sign-in provider: their username, which people recognise, and the
/// principal ID only for an account without one.
async fn default_name(conn: &mut PgConnection, principal: &str) -> Result<String, AuthError> {
    let username: Option<String> = sqlx::query_scalar(
        "SELECT coalesce(
            (SELECT normalized_username FROM trellis_platform.local_credentials WHERE principal_id = $1),
            (SELECT provider_subject FROM trellis_platform.provider_identities WHERE principal_id = $1 AND provider = 'local')
        )",
    )
    .bind(principal)
    .fetch_optional(conn)
    .await?
    .flatten();
    Ok(username.unwrap_or_else(|| principal.to_owned()))
}

pub(super) async fn read(conn: &mut PgConnection, principal: &str) -> Result<Profile, AuthError> {
    let fallback = default_name(conn, principal).await?;
    // A default name is never stored, so it follows the username.
    let stored: Option<Option<serde_json::Value>> = sqlx::query_scalar(
        "SELECT profile_json FROM trellis_platform.principals WHERE principal_id = $1",
    )
    .bind(principal)
    .fetch_optional(&mut *conn)
    .await?;
    if let Some(Some(value)) = stored {
        let profile: StoredProfile = serde_json::from_value(value)?;
        let display_name = if profile.display_source == "default" {
            fallback
        } else {
            profile.display_name.unwrap_or(fallback)
        };
        return Ok(Profile {
            display_name,
            given_name: profile.given_name,
            family_name: profile.family_name,
            display_source: profile.display_source,
            given_source: profile.given_source,
            family_source: profile.family_source,
            email: profile.email,
            email_verified: profile.email_verified,
            email_source: profile.email_source,
            email_provider: profile.email_provider,
            picture: profile.picture,
            picture_provider: profile.picture_provider,
            revision: profile.revision,
        });
    }
    Ok(Profile {
        display_name: fallback,
        given_name: None,
        family_name: None,
        display_source: "default".into(),
        given_source: "unset".into(),
        family_source: "unset".into(),
        email: None,
        email_verified: false,
        email_source: "unset".into(),
        email_provider: None,
        picture: None,
        picture_provider: creation_provider(conn, principal).await?,
        revision: 1,
    })
}

/// The OIDC sign-in an account was created with, whose picture it shows
/// until its owner chooses another. An account with a password was not, and
/// shows its Gravatar. This applies only before the profile is first stored.
async fn creation_provider(
    conn: &mut PgConnection,
    principal: &str,
) -> Result<Option<String>, AuthError> {
    let provider: Option<String> = sqlx::query_scalar(
        "SELECT i.provider \
         FROM trellis_platform.provider_identities i \
         JOIN trellis_platform.oidc_providers p ON p.provider_id = i.provider \
         WHERE i.principal_id = $1 \
           AND NOT EXISTS(SELECT 1 FROM trellis_platform.local_credentials WHERE principal_id = $1) \
         ORDER BY i.linked_at, i.identity_id \
         LIMIT 1",
    )
    .bind(principal)
    .fetch_optional(conn)
    .await?;
    Ok(provider)
}

/// Recompute nonmanual fields from verified, still-linked identities and apply
/// explicit owner/admin choices. The caller owns the aggregate transaction.
pub(super) async fn write(
    conn: &mut PgConnection,
    principal: &str,
    patch: Option<&AuthUserProfileUpdateRequest>,
    now: i64,
) -> Result<Profile, AuthError> {
    let mut current = read(conn, principal).await?;
    let before = current.clone();
    if let Some(patch) = patch {
        if current.revision != patch.expected_revision.0 .0 {
            return Err(changed_since(
                &format!("profile of user {principal}"),
                patch.expected_revision.0 .0,
            ));
        }
        if (patch.email.is_some() && patch.clear_email == Some(true))
            || (patch.given_name.is_some() && patch.clear_given_name == Some(true))
            || (patch.family_name.is_some() && patch.clear_family_name == Some(true))
            || (patch.picture_provider_id.is_some() && patch.use_gravatar == Some(true))
        {
            return Err(AuthError::Invalid("contradictory profile changes".into()));
        }
        if let Some(value) = &patch.display_name {
            let value = value.as_str().trim();
            if value.is_empty() || value.len() > 256 || value.chars().any(char::is_control) {
                return Err(AuthError::Invalid("invalid profile name".into()));
            }
            current.display_name = value.to_owned();
            current.display_source = "manual".into();
        }
        for (value, clear, target, source) in [
            (
                patch.given_name.as_ref(),
                patch.clear_given_name,
                &mut current.given_name,
                &mut current.given_source,
            ),
            (
                patch.family_name.as_ref(),
                patch.clear_family_name,
                &mut current.family_name,
                &mut current.family_source,
            ),
        ] {
            if let Some(value) = value {
                let value = value.as_str().trim();
                if value.is_empty() || value.len() > 256 || value.chars().any(char::is_control) {
                    return Err(AuthError::Invalid("invalid profile name".into()));
                }
                *target = Some(value.to_owned());
                *source = "manual".into();
            } else if clear == Some(true) {
                *target = None;
                *source = "unset".into();
            }
        }
        if let Some(value) = &patch.email {
            if !email(value.trim()) {
                return Err(AuthError::Invalid("invalid profile email".into()));
            }
            current.email = Some(value.trim().to_owned());
            current.email_verified = false;
            current.email_source = "manual".into();
            current.email_provider = None;
        }
        if patch.clear_email == Some(true) {
            current.email = None;
            current.email_source = "unset".into();
        }
        if let Some(provider) = &patch.picture_provider_id {
            let provider = provider.to_string();
            let linked: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM trellis_platform.provider_identities \
                 WHERE principal_id = $1 AND provider = $2)",
            )
            .bind(principal)
            .bind(&provider)
            .fetch_one(&mut *conn)
            .await?;
            if !linked {
                return Err(AuthError::Invalid(
                    "the picture can come only from an OIDC sign-in linked to this account".into(),
                ));
            }
            current.picture_provider = Some(provider);
        }
        if patch.use_gravatar == Some(true) {
            current.picture_provider = None;
        }
    }
    let rows: Vec<(String, serde_json::Value)> = sqlx::query_as(
        "SELECT i.provider, i.profile_json \
         FROM trellis_platform.provider_identities i \
         JOIN trellis_platform.oidc_providers p ON p.provider_id = i.provider \
         WHERE i.principal_id = $1 \
           AND p.state = 'active' \
           AND i.profile_json IS NOT NULL \
         ORDER BY i.last_seen_at DESC, i.identity_id DESC",
    )
    .bind(principal)
    .fetch_all(&mut *conn)
    .await?;
    let mut upstream = VerifiedProfile::default();
    let mut email_provider = None;
    for (provider, json) in rows {
        let profile: VerifiedProfile = serde_json::from_value(json)?;
        let retained_verification = upstream.email.as_ref().map(|_| upstream.email_verified);
        if upstream.email.is_none() && profile.email.is_some() {
            email_provider = Some(provider);
        }
        upstream.fill(profile);
        if let Some(verified) = retained_verification {
            upstream.email_verified = verified;
        }
    }
    if current.display_source != "manual" {
        current.display_source = if upstream.name.is_some() {
            "oidc"
        } else {
            "default"
        }
        .into();
        current.display_name = match upstream.name {
            Some(name) => name,
            None => default_name(conn, principal).await?,
        };
    }
    if current.given_source != "manual" {
        current.given_source = if upstream.given_name.is_some() {
            "oidc"
        } else {
            "unset"
        }
        .into();
        current.given_name = upstream.given_name;
    }
    if current.family_source != "manual" {
        current.family_source = if upstream.family_name.is_some() {
            "oidc"
        } else {
            "unset"
        }
        .into();
        current.family_name = upstream.family_name;
    }
    if current.email_source != "manual" {
        current.email_source = if upstream.email.is_some() {
            "oidc"
        } else {
            "unset"
        }
        .into();
        current.email_verified = upstream.email.is_some() && upstream.email_verified == Some(true);
        current.email = upstream.email;
        current.email_provider = email_provider;
    }
    // The chosen provider's picture. Unlinking it, or turning the provider
    // off, returns the account to its Gravatar.
    let chosen: Option<Option<serde_json::Value>> = match &current.picture_provider {
        Some(provider) => {
            sqlx::query_scalar(
                "SELECT i.profile_json \
             FROM trellis_platform.provider_identities i \
             JOIN trellis_platform.oidc_providers p ON p.provider_id = i.provider \
             WHERE i.principal_id = $1 AND i.provider = $2 AND p.state = 'active'",
            )
            .bind(principal)
            .bind(provider)
            .fetch_optional(&mut *conn)
            .await?
        }
        None => None,
    };
    if chosen.is_none() {
        current.picture_provider = None;
    }
    current.picture = match chosen.flatten() {
        Some(json) => serde_json::from_value::<VerifiedProfile>(json)?.picture,
        None => None,
    };
    if current != before {
        current.revision += 1;
        let stored = StoredProfile {
            display_name: (current.display_source != "default")
                .then(|| current.display_name.clone()),
            given_name: current.given_name.clone(),
            family_name: current.family_name.clone(),
            display_source: current.display_source.clone(),
            given_source: current.given_source.clone(),
            family_source: current.family_source.clone(),
            email: current.email.clone(),
            email_verified: current.email_verified,
            email_source: current.email_source.clone(),
            email_provider: current.email_provider.clone(),
            picture: current.picture.clone(),
            picture_provider: current.picture_provider.clone(),
            revision: current.revision,
            updated_at: now,
        };
        let stored_json = serde_json::to_value(&stored)?;
        sqlx::query(
            "UPDATE trellis_platform.principals \
             SET profile_json = $1, avatar_cache_json = NULL, avatar_bytes = NULL \
             WHERE principal_id = $2",
        )
        .bind(&stored_json)
        .bind(principal)
        .execute(conn)
        .await?;
    }
    Ok(current)
}

/// Called only after the authenticated subject has been linked/rechecked in the
/// same login/link transaction. Missing claims preserve that identity's snapshot.
pub(super) async fn ingest(
    conn: &mut PgConnection,
    principal: &str,
    provider: &str,
    subject: &str,
    verified: &VerifiedProfile,
    now: i64,
) -> Result<(), AuthError> {
    let retained: Option<Option<serde_json::Value>> = sqlx::query_scalar(
        "SELECT profile_json \
         FROM trellis_platform.provider_identities \
         WHERE principal_id = $1 AND provider = $2 AND provider_subject = $3",
    )
    .bind(principal)
    .bind(provider)
    .bind(subject)
    .fetch_optional(&mut *conn)
    .await?;
    let retained = retained.ok_or(AuthError::Denied)?;
    let mut profile = verified.clone();
    if let Some(retained) = retained {
        profile.fill(serde_json::from_value(retained)?);
    }
    let profile_json = serde_json::to_value(&profile)?;
    sqlx::query(
        "UPDATE trellis_platform.provider_identities \
         SET profile_json = $1, last_seen_at = $2 \
         WHERE principal_id = $3 AND provider = $4 AND provider_subject = $5",
    )
    .bind(&profile_json)
    .bind(now)
    .bind(principal)
    .bind(provider)
    .bind(subject)
    .execute(&mut *conn)
    .await?;
    write(conn, principal, None, now).await?;
    Ok(())
}

#[cfg(test)]
#[path = "profiles_tests.rs"]
mod tests;
