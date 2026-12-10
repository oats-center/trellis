//! Stable per-revision image bearers and bounded presentation-image storage.

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use image::ImageDecoder as _;
use ring::hmac;
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use sqlx::PgConnection;
use std::{
    collections::{BTreeMap, HashMap},
    io::Cursor,
    sync::{Arc, Mutex, Weak},
    time::Duration,
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use super::{
    postgres::{AuthError, PostgresAuthorizationStore},
    profiles::{self, Profile},
    remote_http,
};

/// Leading byte of signed avatar URL tokens, frozen at 1 for the first release
/// (0.100.0). Changes require human review and explicit approval, and after
/// 0.100.0 must stay backwards compatible unless breakage is explicitly approved.
const AVATAR_TOKEN_VERSION: u8 = 1;

pub(super) struct AvatarSigner(hmac::Key);

pub(super) struct ImageToken {
    principal: String,
    revision: u64,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct AvatarCache {
    #[serde(default)]
    entries: BTreeMap<String, AvatarCacheEntry>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    bytes_fingerprint: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct AvatarCacheEntry {
    status: String,
    fetched_at: i64,
    expires_at: i64,
}

#[cfg(test)]
#[path = "avatars_tests.rs"]
mod tests;

impl AvatarSigner {
    pub(super) fn new(key: &[u8; 32], instance: &str) -> Self {
        let root = hmac::Key::new(hmac::HMAC_SHA256, key);
        let derived = hmac::sign(
            &root,
            format!("trellis.auth.profile-avatar.key.v1\0{instance}").as_bytes(),
        );
        Self(hmac::Key::new(hmac::HMAC_SHA256, derived.as_ref()))
    }

    /// A stable image URL token for one profile revision. It has no expiry: a
    /// profile change or an inactive account ends it, because serving checks
    /// both against current state.
    pub(super) fn mint(&self, principal: &str, revision: u64) -> Option<String> {
        // The user ID's prefix, padded to two bytes, then its ULID.
        let prefix = trellis_protocol::model::Ulid::parse(principal).ok()?;
        let prefix = prefix.prefix();
        let value: ulid::Ulid = principal[prefix.len()..].parse().ok()?;
        let mut bytes = Vec::with_capacity(59);
        bytes.push(AVATAR_TOKEN_VERSION);
        let mut letters = [0; 2];
        letters[..prefix.len()].copy_from_slice(prefix.as_bytes());
        bytes.extend_from_slice(&letters);
        bytes.extend_from_slice(&value.to_bytes());
        bytes.extend_from_slice(&revision.to_be_bytes());
        let mac = hmac::sign(&self.0, &bytes);
        bytes.extend_from_slice(mac.as_ref());
        Some(URL_SAFE_NO_PAD.encode(bytes))
    }

    fn verify(&self, token: &str) -> Option<ImageToken> {
        if token.len() != 79 {
            return None;
        }
        let bytes = URL_SAFE_NO_PAD.decode(token).ok()?;
        if bytes.len() != 59
            || bytes[0] != AVATAR_TOKEN_VERSION
            || hmac::verify(&self.0, &bytes[..27], &bytes[27..]).is_err()
        {
            return None;
        }
        let prefix: String = bytes[1..3]
            .iter()
            .take_while(|byte| **byte != 0)
            .map(|byte| char::from(*byte))
            .collect();
        Some(ImageToken {
            principal: format!(
                "{prefix}{}",
                ulid::Ulid::from_bytes(bytes[3..19].try_into().ok()?)
            ),
            revision: u64::from_be_bytes(bytes[19..27].try_into().ok()?),
        })
    }
}

/// The stable Trellis-hosted image URL for an active user's profile, when the
/// installation serves remote-derived images and the profile has a source.
/// Once every source is known to have no image, such as an email without a
/// Gravatar, there is no URL until the profile changes or that result
/// expires, so clients show initials without requesting a missing image.
pub(super) async fn avatar_url(
    store: &PostgresAuthorizationStore,
    conn: &mut PgConnection,
    principal: &str,
    profile: &Profile,
) -> Option<String> {
    let sources = sources(profile);
    if !store.settings.avatar_external_fetch_enabled || sources.is_empty() {
        return None;
    }
    let now = crate::clock::unix_now();
    let cache: AvatarCache = sqlx::query_scalar::<_, Option<serde_json::Value>>(
        "SELECT avatar_cache_json FROM trellis_platform.principals WHERE principal_id = $1",
    )
    .bind(principal)
    .fetch_optional(conn)
    .await
    .ok()
    .flatten()
    .flatten()
    .and_then(|value| serde_json::from_value(value).ok())
    .unwrap_or_default();
    let all_missing = sources.iter().all(|source| {
        cache
            .entries
            .get(&source.fingerprint)
            .is_some_and(|entry| entry.expires_at > now && entry.status != "ok")
    });
    if all_missing {
        return None;
    }
    let token = store
        .avatar_signer()
        .get()?
        .mint(principal, profile.revision)?;
    Some(format!(
        "{}/profile/avatars/{token}",
        store.settings.oauth_issuer
    ))
}

#[derive(Clone)]
struct Source {
    category: &'static str,
    url: String,
    fingerprint: String,
}

fn sources(profile: &Profile) -> Vec<Source> {
    let gravatar = profile
        .email
        .as_ref()
        // Any email: Trellis cannot confirm one, and a verified address would
        // not prove the picture shows its owner either, since anyone can
        // upload any photo to their own Gravatar.
        .map(|email| {
            format!(
                "https://gravatar.com/avatar/{}?s=128&d=404",
                Sha256::digest(email.trim().to_lowercase().as_bytes())
                    .iter()
                    .map(|byte| format!("{byte:02x}"))
                    .collect::<String>()
            )
        });
    [
        ("oidc", profile.picture.as_ref()),
        ("gravatar", gravatar.as_ref()),
    ]
    .into_iter()
    .filter_map(|(category, url)| {
        let url = url::Url::parse(url?).ok()?;
        if !remote_http::public_url(&url) {
            return None;
        }
        let fingerprint = URL_SAFE_NO_PAD.encode(Sha256::digest(
            format!("{category}\0{}\0{url}", profile.revision).as_bytes(),
        ));
        Some(Source {
            category,
            url: url.into(),
            fingerprint,
        })
    })
    .collect()
}

/// Decode only the allowed formats within explicit allocation/dimension bounds.
/// Re-encoding emits a static PNG without source metadata or animation.
fn sanitize(mime: &str, bytes: &[u8]) -> Result<Vec<u8>, ()> {
    if bytes.len() > 256 * 1024 {
        return Err(());
    }
    let format = match mime {
        "image/png" => image::ImageFormat::Png,
        "image/jpeg" => image::ImageFormat::Jpeg,
        "image/webp" => image::ImageFormat::WebP,
        _ => return Err(()),
    };
    if image::guess_format(bytes).map_err(|_| ())? != format {
        return Err(());
    }
    let mut reader = image::ImageReader::with_format(Cursor::new(bytes), format);
    let mut limits = image::Limits::default();
    limits.max_image_width = Some(2048);
    limits.max_image_height = Some(2048);
    limits.max_alloc = Some(32 * 1024 * 1024);
    reader.limits(limits);
    let mut decoder = reader.into_decoder().map_err(|_| ())?;
    let orientation = decoder.orientation().map_err(|_| ())?;
    let mut image = image::DynamicImage::from_decoder(decoder).map_err(|_| ())?;
    image.apply_orientation(orientation);
    let image = image::DynamicImage::ImageRgba8(image.thumbnail(128, 128).to_rgba8());
    let mut encoded = Cursor::new(Vec::new());
    image
        .write_to(&mut encoded, image::ImageFormat::Png)
        .map_err(|_| ())?;
    let bytes = encoded.into_inner();
    if bytes.len() > 128 * 1024 {
        return Err(());
    }
    Ok(bytes)
}

fn profile_matches_revision(profile_json: Option<&serde_json::Value>, revision: u64) -> bool {
    profile_json
        .and_then(|value| value.get("revision"))
        .and_then(serde_json::Value::as_u64)
        == Some(revision)
}

pub(super) struct Avatars {
    store: Arc<PostgresAuthorizationStore>,
    client: reqwest::Client,
    capacity: Arc<Semaphore>,
    flights: Mutex<HashMap<String, Weak<tokio::sync::Mutex<()>>>>,
}

impl Avatars {
    pub(super) fn new(store: Arc<PostgresAuthorizationStore>) -> Result<Self, AuthError> {
        Ok(Self {
            store,
            client: remote_http::client()
                .timeout(Duration::from_secs(3))
                .build()
                .map_err(|_| AuthError::Unavailable)?,
            capacity: Arc::new(Semaphore::new(8)),
            flights: Mutex::new(HashMap::new()),
        })
    }

    async fn cached(
        &self,
        token: &ImageToken,
        source: &Source,
        now: i64,
    ) -> Result<Option<Option<Vec<u8>>>, AuthError> {
        let mut conn = self.store.pool().acquire().await?;
        type AvatarPrincipalRow = (
            String,
            String,
            Option<serde_json::Value>,
            Option<serde_json::Value>,
            Option<Vec<u8>>,
        );
        let row: Option<AvatarPrincipalRow> = sqlx::query_as(
            "SELECT kind, state, profile_json, avatar_cache_json, avatar_bytes \
             FROM trellis_platform.principals \
             WHERE principal_id = $1",
        )
        .bind(&token.principal)
        .fetch_optional(&mut *conn)
        .await?;
        let Some((kind, state, profile_json, cache_json, avatar_bytes)) = row else {
            return Err(AuthError::NotFound(format!(
                "no profile image for revision {} of user {}",
                token.revision, token.principal
            )));
        };
        if kind != "user"
            || state != "active"
            || !profile_matches_revision(profile_json.as_ref(), token.revision)
        {
            return Err(AuthError::NotFound(format!(
                "no profile image for revision {} of user {}",
                token.revision, token.principal
            )));
        }
        let cache: AvatarCache = cache_json
            .map(serde_json::from_value)
            .transpose()?
            .unwrap_or_default();
        let Some(entry) = cache.entries.get(&source.fingerprint) else {
            return Ok(None);
        };
        if entry.expires_at <= now {
            return Ok(None);
        }
        if entry.status == "ok" && cache.bytes_fingerprint.as_deref() == Some(&source.fingerprint) {
            Ok(Some(avatar_bytes))
        } else {
            Ok(Some(None))
        }
    }

    async fn save(
        &self,
        token: &ImageToken,
        source: &Source,
        result: Result<Option<Vec<u8>>, ()>,
        now: i64,
    ) -> Result<(), AuthError> {
        let principal = token.principal.clone();
        let revision = token.revision;
        let fingerprint = source.fingerprint.clone();
        self.store
            .transaction("avatars.save", |tx| {
                let principal = principal.clone();
                let fingerprint = fingerprint.clone();
                let result = result.clone();
                Box::pin(async move {
                    type AvatarPrincipalRow = (
                        String,
                        String,
                        Option<serde_json::Value>,
                        Option<serde_json::Value>,
                        Option<Vec<u8>>,
                    );
                    let row: Option<AvatarPrincipalRow> = sqlx::query_as(
                        "SELECT kind, state, profile_json, avatar_cache_json, avatar_bytes \
                         FROM trellis_platform.principals \
                         WHERE principal_id = $1",
                    )
                    .bind(&principal)
                    .fetch_optional(tx.conn())
                    .await?;
                    let Some((kind, state, profile_json, cache_json, existing_bytes)) = row else {
                        return Err(AuthError::NotFound(format!(
                            "no profile image for revision {revision} of user {principal}"
                        )));
                    };
                    if kind != "user"
                        || state != "active"
                        || !profile_matches_revision(profile_json.as_ref(), revision)
                    {
                        return Err(AuthError::NotFound(format!(
                            "no profile image for revision {revision} of user {principal}"
                        )));
                    }
                    let mut cache: AvatarCache = cache_json
                        .map(serde_json::from_value)
                        .transpose()?
                        .unwrap_or_default();
                    let (status, bytes, ttl) = match result {
                        Ok(Some(bytes)) => ("ok", Some(bytes), 7 * 86400),
                        Ok(None) => ("not_found", None, 86400),
                        Err(()) => ("temporary_error", None, 900),
                    };
                    cache.entries.insert(
                        fingerprint.clone(),
                        AvatarCacheEntry {
                            status: status.to_owned(),
                            fetched_at: now,
                            expires_at: now + ttl,
                        },
                    );
                    let next_bytes = if let Some(bytes) = bytes {
                        cache.bytes_fingerprint = Some(fingerprint);
                        Some(bytes)
                    } else if cache.bytes_fingerprint.as_deref() == Some(fingerprint.as_str()) {
                        cache.bytes_fingerprint = None;
                        None
                    } else {
                        existing_bytes
                    };
                    let next_cache = serde_json::to_value(&cache)?;
                    sqlx::query(
                        "UPDATE trellis_platform.principals \
                         SET avatar_cache_json = $1, avatar_bytes = $2 \
                         WHERE principal_id = $3",
                    )
                    .bind(&next_cache)
                    .bind(next_bytes.as_deref())
                    .bind(&principal)
                    .execute(tx.conn())
                    .await?;
                    Ok(())
                })
            })
            .await
    }

    async fn ingest(
        &self,
        token: &ImageToken,
        source: &Source,
        mime: String,
        bytes: Vec<u8>,
        permit: OwnedSemaphorePermit,
        now: i64,
    ) -> Result<OwnedSemaphorePermit, AuthError> {
        // The permit remains owned by bounded decoding even if HTTP is cancelled.
        // Image decoding is CPU work, not store access.
        let (result, permit) =
            tokio::task::spawn_blocking(move || (sanitize(&mime, &bytes).map(Some), permit))
                .await
                .map_err(|_| AuthError::Unavailable)?;
        self.save(token, source, result, now).await?;
        Ok(permit)
    }

    async fn fetch(&self, source: &Source) -> Result<Option<(String, Vec<u8>)>, ()> {
        let url = url::Url::parse(&source.url).map_err(|_| ())?;
        if !remote_http::public_url(&url) {
            return Err(());
        }
        let mut response = self.client.get(url).send().await.map_err(|_| ())?;
        if response
            .remote_addr()
            .is_none_or(|address| !remote_http::public_address(address.ip()))
        {
            return Err(());
        }
        if response.status() == reqwest::StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if !response.status().is_success()
            || response
                .content_length()
                .is_some_and(|length| length > 256 * 1024)
            || response
                .headers()
                .get(reqwest::header::CONTENT_ENCODING)
                .is_some_and(|encoding| encoding != "identity")
        {
            return Err(());
        }
        let mime = response
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .unwrap_or("")
            .split(';')
            .next()
            .unwrap_or("")
            .trim()
            .to_ascii_lowercase();
        if !matches!(mime.as_str(), "image/png" | "image/jpeg" | "image/webp") {
            return Err(());
        }
        let mut bytes = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(|_| ())? {
            if bytes.len().saturating_add(chunk.len()) > 256 * 1024 {
                return Err(());
            }
            bytes.extend_from_slice(&chunk);
        }
        Ok(Some((mime, bytes)))
    }

    /// The profile image for a current URL: `Ok(None)` when the URL is right
    /// but no source has an image, an error when the URL is unknown or stale.
    pub(super) async fn get(&self, encoded: &str, now: i64) -> Result<Option<Vec<u8>>, AuthError> {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        if !self.store.settings.avatar_external_fetch_enabled {
            return Err(AuthError::NotFound("profile images are turned off".into()));
        }
        let token = self
            .store
            .avatar_signer()
            .get()
            .and_then(|signer| signer.verify(encoded))
            .ok_or_else(|| AuthError::NotFound("no such profile image".into()))?;
        let mut conn = self.store.pool().acquire().await?;
        let profile = profiles::read(&mut conn, &token.principal).await?;
        drop(conn);
        if profile.revision != token.revision {
            return Err(AuthError::NotFound("no such profile image".into()));
        }
        for source in sources(&profile) {
            match self.cached(&token, &source, now).await? {
                Some(Some(bytes)) => return Ok(Some(bytes)),
                Some(None) => continue,
                None => {}
            }
            let mut permit = self
                .capacity
                .clone()
                .try_acquire_owned()
                .map_err(|_| AuthError::Unavailable)?;
            let flight = {
                let mut flights = self.flights.lock().map_err(|_| AuthError::Unavailable)?;
                flights.retain(|_, flight| flight.strong_count() > 0);
                let key = format!("{}:{}", token.principal, source.fingerprint);
                if let Some(flight) = flights.get(&key).and_then(Weak::upgrade) {
                    flight
                } else {
                    let flight = Arc::new(tokio::sync::Mutex::new(()));
                    flights.insert(key, Arc::downgrade(&flight));
                    flight
                }
            };
            let _guard = tokio::time::timeout_at(deadline, flight.lock())
                .await
                .map_err(|_| AuthError::Unavailable)?;
            if let Some(cached) = self.cached(&token, &source, now).await? {
                if let Some(bytes) = cached {
                    return Ok(Some(bytes));
                }
                continue;
            }
            match tokio::time::timeout_at(deadline, self.fetch(&source)).await {
                Ok(Ok(Some((mime, bytes)))) => {
                    match tokio::time::timeout_at(
                        deadline,
                        self.ingest(&token, &source, mime, bytes, permit, now),
                    )
                    .await
                    {
                        Ok(result) => permit = result?,
                        Err(_) => {
                            self.save(&token, &source, Err(()), now).await?;
                            return Ok(None);
                        }
                    }
                }
                Ok(Ok(None)) => self.save(&token, &source, Ok(None), now).await?,
                result => {
                    tracing::debug!(
                        principal_id=%token.principal,
                        source=source.category,
                        reason="fetch_failed",
                        "profile image unavailable"
                    );
                    self.save(&token, &source, Err(()), now).await?;
                    if result.is_err() {
                        return Ok(None);
                    }
                }
            }
            drop(permit);
            if let Some(Some(bytes)) = self.cached(&token, &source, now).await? {
                return Ok(Some(bytes));
            }
        }
        Ok(None)
    }
}
