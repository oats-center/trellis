//! Durable OAuth engine records share the authoritative Auth PostgreSQL database.
//! Secrets are AEAD-sealed with an installation-owned key, and indexed only by hash.

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use oauth_as::authorization::{AuthorizationCodeRecord, AuthorizationCodeState};
use oauth_as::client::{Client, ClientAuth, ClientId};
use oauth_as::device::{normalize_user_code, DeviceGrant, DeviceGrantState};
use oauth_as::store::{RevocationWindow, Storage, StorageError, WriteOutcome};
use oauth_as::token::{IssuedToken, RefreshTokenRecord};
use ring::aead::{Aad, LessSafeKey, Nonce, UnboundKey, AES_256_GCM};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::PgConnection;

use super::super::postgres::{AuthError, PgTx, PostgresAuthorizationStore};
use super::super::revocation::enqueue_scope;
use super::super::EnforcementScope;

struct StorageKeyring {
    primary_key_id: String,
    primary: LessSafeKey,
    previous: Vec<(String, LessSafeKey)>,
}

/// Summary of rows re-sealed during an `oauth_storage_key` rotation.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ResealReport {
    /// Re-sealed rows in `trellis_platform.oauth_artifacts`.
    pub oauth_artifacts: usize,
    /// Re-sealed rows in `trellis_platform.oidc_providers`.
    pub oidc_providers: usize,
    /// Re-sealed rows in `trellis_platform.package_registries`.
    pub package_registries: usize,
    /// Re-sealed rows in `trellis_platform.config_revisions`.
    pub config_revisions: usize,
    /// Re-sealed rows in `trellis_platform.idempotency_results`.
    pub idempotency_results: usize,
    /// Re-sealed NATS key blobs in `trellis_platform.tenants`.
    pub tenants: usize,
    /// Re-sealed installation blobs (`dpop_nonce_secret`, generated TLS
    /// private keys) in `trellis_platform.installation`.
    pub installation: usize,
    /// Re-sealed rotated issuer seeds in `trellis_platform.authorization_issuers`.
    pub authorization_issuers: usize,
    /// Re-sealed delivery tokens in `trellis_platform.account_flows`.
    pub account_flows: usize,
    /// Re-sealed export spool keys in `trellis_platform.service_export_spools`.
    pub service_export_spools: usize,
}

impl ResealReport {
    fn total(&self) -> usize {
        self.oauth_artifacts
            + self.oidc_providers
            + self.package_registries
            + self.config_revisions
            + self.idempotency_results
            + self.tenants
            + self.installation
            + self.authorization_issuers
            + self.account_flows
            + self.service_export_spools
    }

    fn add_assign(&mut self, other: Self) {
        self.oauth_artifacts += other.oauth_artifacts;
        self.oidc_providers += other.oidc_providers;
        self.package_registries += other.package_registries;
        self.config_revisions += other.config_revisions;
        self.idempotency_results += other.idempotency_results;
        self.tenants += other.tenants;
        self.installation += other.installation;
        self.authorization_issuers += other.authorization_issuers;
        self.account_flows += other.account_flows;
        self.service_export_spools += other.service_export_spools;
    }
}

#[derive(Clone)]
pub(crate) struct OAuthStorage {
    pub(crate) authority: Arc<PostgresAuthorizationStore>,
    keyring: Arc<std::sync::RwLock<StorageKeyring>>,
    secrets_path: Option<std::path::PathBuf>,
    secrets_stamp: Arc<std::sync::Mutex<Option<(std::time::SystemTime, u64)>>>,
}

struct Record<'a, T> {
    kind: &'static str,
    key: &'a str,
    value: &'a T,
    client: Option<&'a str>,
    grant: Option<&'a str>,
    family: Option<&'a str>,
    user_code: Option<String>,
    established: SystemTime,
    expires: Option<SystemTime>,
}

#[derive(Serialize, Deserialize)]
struct Sealed {
    #[serde(rename = "keyId", default, skip_serializing_if = "Option::is_none")]
    key_id: Option<String>,
    nonce: String,
    ciphertext: String,
}

pub(crate) fn storage_key_id(key: &[u8; 32]) -> String {
    let digest = Sha256::digest(key);
    URL_SAFE_NO_PAD.encode(&digest[..16])
}

fn file_stamp_from_metadata(meta: &std::fs::Metadata) -> Option<(std::time::SystemTime, u64)> {
    let modified = meta.modified().ok()?;
    #[cfg(unix)]
    let id = {
        use std::os::unix::fs::MetadataExt as _;
        meta.ino()
    };
    #[cfg(not(unix))]
    let id = meta.len();
    Some((modified, id))
}

fn file_stamp(path: &std::path::Path) -> Option<(std::time::SystemTime, u64)> {
    let meta = std::fs::metadata(path).ok()?;
    file_stamp_from_metadata(&meta)
}

fn is_sealed_with(sealed: &[u8], expected_key_id: &str) -> bool {
    serde_json::from_slice::<Sealed>(sealed)
        .ok()
        .and_then(|s| s.key_id)
        .is_some_and(|id| id == expected_key_id)
}

fn hash(value: &str) -> String {
    URL_SAFE_NO_PAD.encode(Sha256::digest(value.as_bytes()))
}

fn seconds(value: SystemTime) -> Result<i64, StorageError> {
    value
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|duration| i64::try_from(duration.as_secs()).ok())
        .ok_or_else(|| StorageError::new("OAuth record time outside supported range"))
}

fn nanos(value: SystemTime) -> Result<i64, StorageError> {
    value
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|duration| i64::try_from(duration.as_nanos()).ok())
        .ok_or_else(|| StorageError::new("OAuth record time outside supported range"))
}

fn failure(error: impl std::fmt::Display) -> StorageError {
    // The OAuth library answers a storage error as `server_error`; the
    // request's log line names this as the cause.
    crate::http_failure::record("OAuth storage failed", &error);
    StorageError::new(error.to_string())
}

impl From<AuthError> for StorageError {
    fn from(error: AuthError) -> Self {
        failure(error)
    }
}

/// An HTTP handler whose storage work could not run answers as a
/// server failure, logged with the storage error as its cause.
impl From<AuthError> for oauth_as::ErrorCode {
    fn from(error: AuthError) -> Self {
        super::http::failed("Auth storage failed", error)
    }
}

impl OAuthStorage {
    /// Returns a view of this storage scoped to `tenant_id` while sharing the
    /// installation's sealing keyring and underlying PostgreSQL pool.
    pub(crate) fn for_tenant(&self, tenant_id: &str) -> Self {
        Self {
            authority: Arc::new(self.authority.for_tenant(tenant_id)),
            keyring: Arc::clone(&self.keyring),
            secrets_path: self.secrets_path.clone(),
            secrets_stamp: Arc::clone(&self.secrets_stamp),
        }
    }

    /// Remove a bounded page of expired protocol secrets without deleting
    /// authority history or refresh-reuse evidence for a still-live family.
    pub(crate) async fn cleanup_expired(&self, now: i64) -> Result<usize, StorageError> {
        self.authority
            .transaction("oauth_cleanup_expired", |tx| {
                Box::pin(async move {
                    self.cleanup_expired_in(tx, now)
                        .await
                        .map_err(|e| AuthError::Broker(e.to_string()))
                })
            })
            .await
            .map_err(failure)
    }

    async fn cleanup_expired_in(&self, tx: &mut PgTx<'_>, now: i64) -> Result<usize, StorageError> {
        // Pending decisions keep the exact reviewed client, not an unlimited
        // freshness extension for new requests. Approved grants keep only the
        // client identity and protocol fields their remaining lifecycle needs.
        let clients: Vec<(String, bool)> = sqlx::query_as(
            "SELECT c.client_id, \
                NOT EXISTS(SELECT 1 FROM trellis_platform.oauth_clients r WHERE r.client_id = c.client_id) \
                AND EXISTS( \
                    SELECT 1 FROM trellis_platform.oauth_grants g \
                    JOIN trellis_platform.login_sessions l USING (login_session_id) \
                    WHERE g.client_id = c.client_id \
                      AND g.revoked_at IS NULL AND g.expires_at > $1 \
                      AND l.revoked_at IS NULL AND l.expires_at > $1 \
                ) \
             FROM trellis_platform.cimd_clients c \
             WHERE c.expires_at <= $1 \
               AND NOT EXISTS( \
                   SELECT 1 FROM trellis_platform.oauth_artifacts a \
                   WHERE a.client_id = c.client_id \
                     AND a.kind IN ('authorization', 'upstream', 'device', 'deviceSelection', 'code') \
                     AND a.expires_at > $1 \
               ) \
               AND ( \
                   EXISTS(SELECT 1 FROM trellis_platform.oauth_clients r WHERE r.client_id = c.client_id) \
                   OR NOT EXISTS( \
                       SELECT 1 FROM trellis_platform.oauth_grants g \
                       JOIN trellis_platform.login_sessions l USING (login_session_id) \
                       WHERE g.client_id = c.client_id \
                         AND g.revoked_at IS NULL AND g.expires_at > $1 \
                         AND l.revoked_at IS NULL AND l.expires_at > $1 \
                   ) \
                   OR c.metadata_json != jsonb_build_object( \
                       'application_type', CASE c.kind WHEN 'browser' THEN 'web' ELSE 'native' END, \
                       'redirect_uris', c.metadata_json->'redirect_uris' \
                   ) \
               ) \
             ORDER BY c.expires_at, c.client_id \
             LIMIT 128",
        )
        .bind(now)
        .fetch_all(tx.conn())
        .await
        .map_err(failure)?;

        let mut removed = 0usize;
        let mut clients_changed = false;
        for (client_id, approved) in clients {
            if approved {
                let mut client: Client = self
                    .read(tx.conn(), "client", &client_id)
                    .await?
                    .ok_or_else(|| StorageError::new("approved client artifact missing"))?;
                client.name = None;
                let sealed = self.encode("client", &hash(&client_id), &client)?;
                sqlx::query(
                    "UPDATE trellis_platform.oauth_artifacts \
                     SET sealed_record = $2, revision = revision + 1 \
                     WHERE kind = 'client' AND lookup_hash = $1",
                )
                .bind(hash(&client_id))
                .bind(sealed)
                .execute(tx.conn())
                .await
                .map_err(failure)?;
                sqlx::query(
                    "UPDATE trellis_platform.cimd_clients \
                     SET metadata_json = jsonb_build_object( \
                         'application_type', CASE kind WHEN 'browser' THEN 'web' ELSE 'native' END, \
                         'redirect_uris', metadata_json->'redirect_uris' \
                     ) \
                     WHERE client_id = $1",
                )
                .bind(&client_id)
                .execute(tx.conn())
                .await
                .map_err(failure)?;
            } else {
                removed += sqlx::query(
                    "DELETE FROM trellis_platform.oauth_artifacts WHERE kind = 'client' AND client_id = $1",
                )
                .bind(&client_id)
                .execute(tx.conn())
                .await
                .map_err(failure)?
                .rows_affected() as usize;
                removed +=
                    sqlx::query("DELETE FROM trellis_platform.cimd_clients WHERE client_id = $1")
                        .bind(&client_id)
                        .execute(tx.conn())
                        .await
                        .map_err(failure)?
                        .rows_affected() as usize;
                clients_changed = true;
            }
        }
        if clients_changed {
            tx.mark_clients_changed();
        }

        for _ in 0..20 {
            let deleted = sqlx::query(
                "DELETE FROM trellis_platform.oauth_artifacts \
                 WHERE (kind, lookup_hash) IN ( \
                     SELECT a.kind, a.lookup_hash \
                     FROM trellis_platform.oauth_artifacts a \
                     WHERE a.kind != 'client' \
                       AND a.expires_at <= $1 \
                       AND ( \
                           a.kind != 'refresh' \
                           OR NOT EXISTS( \
                               SELECT 1 FROM trellis_platform.oauth_families f \
                               WHERE f.family_lookup_hash = a.family_lookup_hash \
                                 AND f.expires_at > $1 \
                           ) \
                       ) \
                     ORDER BY a.expires_at, a.kind, a.lookup_hash \
                     LIMIT 500 \
                 )",
            )
            .bind(now)
            .execute(tx.conn())
            .await
            .map_err(failure)?
            .rows_affected() as usize;
            removed += deleted;
            if deleted < 500 {
                break;
            }
        }

        // Guard against FK violation (#254) when an authorization_session still
        // references a family_lookup_hash after its refresh artifacts expired.
        removed += sqlx::query(
            "DELETE FROM trellis_platform.oauth_families \
             WHERE family_lookup_hash IN ( \
                 SELECT f.family_lookup_hash \
                 FROM trellis_platform.oauth_families f \
                 WHERE f.expires_at <= $1 \
                   AND NOT EXISTS( \
                       SELECT 1 FROM trellis_platform.oauth_artifacts a \
                       WHERE a.family_lookup_hash = f.family_lookup_hash \
                   ) \
                   AND NOT EXISTS( \
                       SELECT 1 FROM trellis_platform.authorization_sessions s \
                       WHERE s.refresh_family_lookup_hash = f.family_lookup_hash \
                   ) \
                 LIMIT 500 \
             )",
        )
        .bind(now)
        .execute(tx.conn())
        .await
        .map_err(failure)?
        .rows_affected() as usize;

        Ok(removed)
    }

    /// Open durable OAuth custody using provisioned installation material. Never
    /// generate or replace a key during startup: losing it loses stored secrets.
    #[cfg(test)]
    pub(crate) async fn open(
        authority: Arc<PostgresAuthorizationStore>,
        key: &[u8; 32],
    ) -> Result<Self, AuthError> {
        let storage =
            Self::new(authority, key).map_err(|error| AuthError::Invalid(error.to_string()))?;
        storage.verify_stored_ciphertext().await?;
        Ok(storage)
    }

    /// Authenticate real persisted ciphertext across all encrypted platform
    /// tables before accepting new secrets or traffic so a wrong
    /// `oauth_storage_key` (for example after a restore) fails startup
    /// immediately instead of splitting custody across keys.
    async fn verify_stored_ciphertext(&self) -> Result<(), AuthError> {
        let unsealed = |error: StorageError| {
            AuthError::Invalid(format!(
                "the OAuth storage key does not open stored secrets: {error}"
            ))
        };
        let mut conn = self.authority.pool().acquire().await?;

        // 1. oauth_artifacts
        let artifact: Option<(String, String, Vec<u8>)> = sqlx::query_as(
            "SELECT kind, lookup_hash, sealed_record FROM trellis_platform.oauth_artifacts LIMIT 1",
        )
        .fetch_optional(&mut *conn)
        .await?;
        if let Some((kind, lookup, bytes)) = artifact {
            self.decode::<serde_json::Value>(&kind, &lookup, &bytes)
                .map_err(unsealed)?;
        }

        // 2. oidc_providers
        let provider: Option<(String, Vec<u8>)> = sqlx::query_as(
            "SELECT provider_id, sealed_client_secret \
             FROM trellis_platform.oidc_providers \
             WHERE sealed_client_secret IS NOT NULL LIMIT 1",
        )
        .fetch_optional(&mut *conn)
        .await?;
        if let Some((provider, bytes)) = provider {
            self.decode::<String>("upstreamSecret", &hash(&provider), &bytes)
                .map_err(unsealed)?;
        }

        // 3. package_registries
        let registry: Option<(String, Vec<u8>)> = sqlx::query_as(
            "SELECT name, sealed_secret FROM trellis_platform.package_registries \
             WHERE sealed_secret IS NOT NULL LIMIT 1",
        )
        .fetch_optional(&mut *conn)
        .await?;
        if let Some((name, bytes)) = registry {
            self.decode::<String>("packageRegistry", &name, &bytes)
                .map_err(unsealed)?;
        }

        // 4. config_revisions
        let config_rev: Option<(String, Vec<u8>)> = sqlx::query_as(
            "SELECT target_key, sealed_secrets FROM trellis_platform.config_revisions \
             WHERE sealed_secrets IS NOT NULL LIMIT 1",
        )
        .fetch_optional(&mut *conn)
        .await?;
        if let Some((target_key, bytes)) = config_rev {
            self.decode::<serde_json::Value>("configSecrets", &target_key, &bytes)
                .map_err(unsealed)?;
        }

        // 5. tenants (sealed NATS account material)
        type SealedTenantRow = (String, Option<Vec<u8>>, Option<Vec<u8>>, Option<Vec<u8>>);
        let tenant_nats: Option<SealedTenantRow> = sqlx::query_as(
            "SELECT tenant_id, sealed_nats_account_seed, sealed_nats_signing_seed, \
                    sealed_nats_user_creds \
             FROM trellis_platform.tenants \
             WHERE sealed_nats_account_seed IS NOT NULL \
                OR sealed_nats_signing_seed IS NOT NULL \
                OR sealed_nats_user_creds IS NOT NULL \
             LIMIT 1",
        )
        .fetch_optional(&mut *conn)
        .await?;
        if let Some((tenant_id, account_seed, signing_seed, user_creds)) = tenant_nats {
            if let Some(bytes) = account_seed {
                self.decode::<String>("tenantNatsAccount", &tenant_id, &bytes)
                    .map_err(unsealed)?;
            }
            if let Some(bytes) = signing_seed {
                self.decode::<String>("tenantNatsSigning", &tenant_id, &bytes)
                    .map_err(unsealed)?;
            }
            if let Some(bytes) = user_creds {
                self.decode::<String>("tenantNatsUser", &tenant_id, &bytes)
                    .map_err(unsealed)?;
            }
        }

        // 6. installation (dpop_nonce_secret, generated TLS keys)
        type SealedInstallRow = (Option<Vec<u8>>, Option<Vec<u8>>, Option<Vec<u8>>);
        let install: Option<SealedInstallRow> = sqlx::query_as(
            "SELECT sealed_dpop_nonce_secret, sealed_ca_private_key, sealed_leaf_private_key \
             FROM trellis_platform.installation WHERE id = 1",
        )
        .fetch_optional(&mut *conn)
        .await?;
        if let Some((dpop_secret, ca_key, leaf_key)) = install {
            if let Some(bytes) = dpop_secret {
                self.unseal_raw(
                    super::nonce::DPOP_NONCE_SEAL_KIND,
                    super::nonce::DPOP_NONCE_SEAL_KEY,
                    &bytes,
                )
                .map_err(unsealed)?;
            }
            if let Some(bytes) = ca_key {
                self.authority
                    .unseal_bytes("generated_tls_ca", "installation", &bytes)
                    .map_err(|e| unsealed(StorageError::new(e.to_string())))?;
            }
            if let Some(bytes) = leaf_key {
                self.authority
                    .unseal_bytes("generated_tls_leaf", "installation", &bytes)
                    .map_err(|e| unsealed(StorageError::new(e.to_string())))?;
            }
        }

        // 7. authorization_issuers (rotated issuer seeds)
        let issuer_seed: Option<(String, Vec<u8>)> = sqlx::query_as(
            "SELECT key_id, sealed_private_seed FROM trellis_platform.authorization_issuers \
             WHERE sealed_private_seed IS NOT NULL LIMIT 1",
        )
        .fetch_optional(&mut *conn)
        .await?;
        if let Some((key_id, bytes)) = issuer_seed {
            self.authority
                .unseal_bytes("issuer_seed", &key_id, &bytes)
                .map_err(|e| unsealed(StorageError::new(e.to_string())))?;
        }

        // 8. account_flows (sealed delivery token)
        let flow_token: Option<(String, Vec<u8>)> = sqlx::query_as(
            "SELECT flow_id, sealed_delivery_token FROM trellis_platform.account_flows \
             WHERE sealed_delivery_token IS NOT NULL LIMIT 1",
        )
        .fetch_optional(&mut *conn)
        .await?;
        if let Some((flow_id, bytes)) = flow_token {
            self.decode::<String>("account-delivery-token", &flow_id, &bytes)
                .map_err(unsealed)?;
        }

        // 9. service_export_spools (sealed key)
        let spool_key: Option<(String, Vec<u8>)> = sqlx::query_as(
            "SELECT export_token_hash, sealed_key FROM trellis_platform.service_export_spools LIMIT 1",
        )
        .fetch_optional(&mut *conn)
        .await?;
        if let Some((token_hash, bytes)) = spool_key {
            self.unseal_raw("export_spool_key", &token_hash, &bytes)
                .map_err(unsealed)?;
        }

        // 10. idempotency_results (encrypted purposes)
        let idemp_rows: Vec<(String, String, String, serde_json::Value)> = sqlx::query_as(
            "SELECT purpose, signer_id, request_id, result_json \
             FROM trellis_platform.idempotency_results \
             WHERE purpose IN ( \
                 'rpc.users.passwordReset.create', \
                 'rpc.users.identityLink.create', \
                 'rpc.device.provision', \
                 'administrator.initialize', \
                 'administrator.reset' \
             )",
        )
        .fetch_all(&mut *conn)
        .await?;
        for (purpose, signer_id, request_id, result_json) in idemp_rows {
            let checked = match purpose.as_str() {
                "rpc.users.passwordReset.create" => {
                    let bytes: Vec<u8> = serde_json::from_value(result_json)
                        .map_err(|e| unsealed(StorageError::new(e.to_string())))?;
                    let key = super::super::postgres::digest(&(
                        &signer_id,
                        &request_id,
                        "password_reset",
                    ))?;
                    self.decode::<serde_json::Value>("account-response", &key, &bytes)
                        .map_err(unsealed)?;
                    true
                }
                "rpc.users.identityLink.create" => {
                    let bytes: Vec<u8> = serde_json::from_value(result_json)
                        .map_err(|e| unsealed(StorageError::new(e.to_string())))?;
                    let key = super::super::postgres::digest(&(
                        &signer_id,
                        &request_id,
                        "identity_link",
                    ))?;
                    self.decode::<serde_json::Value>("account-response", &key, &bytes)
                        .map_err(unsealed)?;
                    true
                }
                "rpc.device.provision" => {
                    let bytes: Vec<u8> = serde_json::from_value(result_json)
                        .map_err(|e| unsealed(StorageError::new(e.to_string())))?;
                    let key = super::super::postgres::digest(&(
                        &signer_id,
                        &request_id,
                        "device.provision",
                    ))?;
                    self.decode::<serde_json::Value>("device-provision-response", &key, &bytes)
                        .map_err(unsealed)?;
                    true
                }
                "administrator.reset" => {
                    let bytes: Vec<u8> = serde_json::from_value(result_json)
                        .map_err(|e| unsealed(StorageError::new(e.to_string())))?;
                    self.decode::<serde_json::Value>("administrator-reset", &request_id, &bytes)
                        .map_err(unsealed)?;
                    true
                }
                "administrator.initialize" => {
                    let result: super::super::initialization::InitializationResult =
                        serde_json::from_value(result_json)
                            .map_err(|e| unsealed(StorageError::new(e.to_string())))?;
                    if let Some(bytes) = result.setup_response.as_deref() {
                        self.decode::<serde_json::Value>(
                            "administrator-setup",
                            &result.principal_id,
                            bytes,
                        )
                        .map_err(unsealed)?;
                        true
                    } else {
                        false
                    }
                }
                _ => false,
            };
            if checked {
                break;
            }
        }
        Ok(())
    }

    pub(super) async fn store_upstream(
        &self,
        state: &str,
        flow: &super::oidc::UpstreamFlow,
        client: &str,
    ) -> Result<(), StorageError> {
        let expires = UNIX_EPOCH
            + std::time::Duration::from_secs(flow.expires_at.try_into().map_err(failure)?);
        let state_owned = state.to_owned();
        let client_owned = client.to_owned();
        let flow_value = serde_json::to_value(flow).map_err(failure)?;
        self.authority
            .transaction("oauth_store_upstream", |tx| {
                let state_owned = state_owned.clone();
                let client_owned = client_owned.clone();
                let flow_value = flow_value.clone();
                Box::pin(async move {
                    self.write(
                        tx.conn(),
                        Record {
                            kind: "upstream",
                            key: &state_owned,
                            value: &flow_value,
                            client: Some(&client_owned),
                            grant: None,
                            family: None,
                            user_code: None,
                            established: SystemTime::now(),
                            expires: Some(expires),
                        },
                    )
                    .await
                    .map_err(|e| AuthError::Broker(e.to_string()))
                })
            })
            .await
            .map_err(failure)
    }

    pub(super) async fn take_upstream(
        &self,
        state: &str,
        session: &str,
        now: i64,
    ) -> Result<super::oidc::UpstreamFlow, StorageError> {
        let state_owned = state.to_owned();
        let session_owned = session.to_owned();
        self.authority
            .transaction("oauth_take_upstream", |tx| {
                let state_owned = state_owned.clone();
                let session_owned = session_owned.clone();
                Box::pin(async move {
                    let flow: super::oidc::UpstreamFlow = self
                        .read(tx.conn(), "upstream", &state_owned)
                        .await
                        .map_err(|e| AuthError::Broker(e.to_string()))?
                        .ok_or(AuthError::Denied)?;
                    if flow.session_id != session_owned || flow.expires_at <= now {
                        return Err(AuthError::Denied);
                    }
                    sqlx::query(
                        "DELETE FROM trellis_platform.oauth_artifacts \
                         WHERE kind = 'upstream' AND lookup_hash = $1",
                    )
                    .bind(hash(&state_owned))
                    .execute(tx.conn())
                    .await?;
                    Ok(flow)
                })
            })
            .await
            .map_err(|_| StorageError::new("upstream authorization unavailable"))
    }

    /// Bind a configured upstream secret to its exact provider identity. The
    /// administrative API seals before its normal registration transaction.
    pub(crate) fn seal_upstream_client_secret(
        &self,
        provider: &str,
        secret: &str,
    ) -> Result<Vec<u8>, StorageError> {
        self.encode("upstreamSecret", &hash(provider), &secret)
    }

    pub(crate) fn upstream_client_secret(
        &self,
        provider: &str,
        sealed: Option<&[u8]>,
    ) -> Result<Option<openidconnect::ClientSecret>, StorageError> {
        sealed
            .map(|sealed| {
                self.decode::<String>("upstreamSecret", &hash(provider), sealed)
                    .map(openidconnect::ClientSecret::new)
            })
            .transpose()
    }

    pub(super) async fn store_device_selection(
        &self,
        grant: &DeviceGrant,
        selection: &super::device::DeviceSelection,
    ) -> Result<(), StorageError> {
        let device_code = grant.device_code.clone();
        let client_id = grant.client_id.as_str().to_owned();
        let created_at = grant.created_at;
        let expires_at = grant.expires_at;
        let selection_value = serde_json::to_value(selection).map_err(failure)?;
        self.authority
            .transaction("oauth_store_device_selection", |tx| {
                let device_code = device_code.clone();
                let client_id = client_id.clone();
                let selection_value = selection_value.clone();
                Box::pin(async move {
                    self.write(
                        tx.conn(),
                        Record {
                            kind: "deviceSelection",
                            key: &device_code,
                            value: &selection_value,
                            client: Some(&client_id),
                            grant: None,
                            family: None,
                            user_code: None,
                            established: created_at,
                            expires: Some(expires_at),
                        },
                    )
                    .await
                    .map_err(|e| AuthError::Broker(e.to_string()))
                })
            })
            .await
            .map_err(failure)
    }

    pub(super) async fn device_selection(
        &self,
        code: &str,
    ) -> Result<super::device::DeviceSelection, StorageError> {
        let mut conn = self.authority.pool().acquire().await.map_err(failure)?;
        self.read(&mut conn, "deviceSelection", code)
            .await?
            .ok_or_else(|| StorageError::new("device request unavailable"))
    }

    /// Persists validated public metadata without creating a registered client.
    /// Existing registration tombstones cannot be bypassed by CIMD retrieval.
    pub(super) async fn install_client_document(
        &self,
        document: &super::ClientDocument,
    ) -> Result<(), AuthError> {
        let client = document.document.to_client();
        let observed = seconds(document.observed_at).map_err(|_| AuthError::Unavailable)?;
        let expires = observed.checked_add(300).ok_or(AuthError::Unavailable)?;
        let metadata_str = serde_json::to_string(&document.metadata)?;
        let metadata_len = metadata_str.len() as i64;
        let now = seconds(SystemTime::now()).map_err(|_| AuthError::Unavailable)?;
        if expires <= now {
            return Err(AuthError::Denied);
        }
        let sealed = self
            .encode("client", &hash(client.client_id.as_str()), &client)
            .map_err(|_| AuthError::Unavailable)?;
        let observed_ns = nanos(document.observed_at).map_err(|_| AuthError::Unavailable)?;
        let client_id_str = client.client_id.as_str().to_owned();
        let revision = document.revision.clone();
        let kind = document.kind.clone();
        let metadata = document.metadata.clone();

        self.authority
            .transaction("oauth_install_client_document", |tx| {
                let client_id_str = client_id_str.clone();
                let revision = revision.clone();
                let kind = kind.clone();
                let metadata = metadata.clone();
                let sealed = sealed.clone();
                Box::pin(async move {
                    let registered: bool = sqlx::query_scalar(
                        "SELECT EXISTS(SELECT 1 FROM trellis_platform.oauth_clients WHERE client_id = $1)",
                    )
                    .bind(&client_id_str)
                    .fetch_one(tx.conn())
                    .await?;
                    if registered {
                        return Err(AuthError::Conflict(format!(
                            "client ID {client_id_str} belongs to a registered app"
                        )));
                    }
                    self.cleanup_expired_in(tx, now)
                        .await
                        .map_err(|_| AuthError::Unavailable)?;
                    let pending_changed: bool = sqlx::query_scalar(
                        "SELECT EXISTS( \
                            SELECT 1 FROM trellis_platform.cimd_clients c \
                            WHERE c.client_id = $1 AND c.metadata_digest != $2 \
                              AND EXISTS( \
                                  SELECT 1 FROM trellis_platform.oauth_artifacts a \
                                  WHERE a.client_id = c.client_id \
                                    AND a.kind IN ('authorization', 'upstream', 'device', 'deviceSelection', 'code') \
                                    AND a.expires_at > $3 \
                              ) \
                        )",
                    )
                    .bind(&client_id_str)
                    .bind(&revision)
                    .bind(now)
                    .fetch_one(tx.conn())
                    .await?;
                    if pending_changed {
                        return Err(AuthError::Conflict(format!(
                            "app {client_id_str} changed its metadata while a sign-in was under way; try again shortly"
                        )));
                    }
                    let approved: bool = sqlx::query_scalar(
                        "SELECT EXISTS( \
                            SELECT 1 FROM trellis_platform.oauth_grants g \
                            JOIN trellis_platform.login_sessions l USING (login_session_id) \
                            WHERE g.client_id = $1 \
                              AND g.revoked_at IS NULL AND g.expires_at > $2 \
                              AND l.revoked_at IS NULL AND l.expires_at > $2 \
                        )",
                    )
                    .bind(&client_id_str)
                    .bind(now)
                    .fetch_one(tx.conn())
                    .await?;
                    if !approved {
                        let (count, bytes): (i64, i64) = sqlx::query_as(
                            "SELECT COUNT(*), \
                                COALESCE(SUM(octet_length(c.metadata_json::text) + COALESCE(octet_length(a.sealed_record), 0)), 0)::BIGINT \
                             FROM trellis_platform.cimd_clients c \
                             LEFT JOIN trellis_platform.oauth_artifacts a \
                               ON a.client_id = c.client_id AND a.kind = 'client' \
                             WHERE c.client_id != $1 \
                               AND NOT EXISTS(SELECT 1 FROM trellis_platform.oauth_clients r WHERE r.client_id = c.client_id) \
                               AND NOT EXISTS( \
                                   SELECT 1 FROM trellis_platform.oauth_grants g \
                                   JOIN trellis_platform.login_sessions l USING (login_session_id) \
                                   WHERE g.client_id = c.client_id \
                                     AND g.revoked_at IS NULL AND g.expires_at > $2 \
                                     AND l.revoked_at IS NULL AND l.expires_at > $2 \
                               )",
                        )
                        .bind(&client_id_str)
                        .bind(now)
                        .fetch_one(tx.conn())
                        .await?;
                        if count >= 128
                            || bytes
                                .saturating_add(metadata_len)
                                .saturating_add(sealed.len() as i64)
                                > 16 * 1024 * 1024
                        {
                            return Err(AuthError::ResourceLimit);
                        }
                    }
                    sqlx::query(
                        "INSERT INTO trellis_platform.oauth_artifacts \
                         (lookup_hash, kind, client_id, grant_established_at_ns, sealed_record, expires_at, revision) \
                         VALUES ($1, 'client', $2, $3, $4, $5, 1) \
                         ON CONFLICT (kind, lookup_hash) \
                         DO UPDATE SET sealed_record = EXCLUDED.sealed_record, \
                             expires_at = EXCLUDED.expires_at, \
                             revision = trellis_platform.oauth_artifacts.revision + 1",
                    )
                    .bind(hash(&client_id_str))
                    .bind(&client_id_str)
                    .bind(observed_ns)
                    .bind(&sealed)
                    .bind(expires)
                    .execute(tx.conn())
                    .await?;
                    sqlx::query(
                        "INSERT INTO trellis_platform.cimd_clients \
                         (client_id, kind, metadata_digest, metadata_json, observed_at, expires_at) \
                         VALUES ($1, $2, $3, $4, $5, $6) \
                         ON CONFLICT (client_id) \
                         DO UPDATE SET kind = EXCLUDED.kind, \
                             metadata_digest = EXCLUDED.metadata_digest, \
                             metadata_json = EXCLUDED.metadata_json, \
                             observed_at = EXCLUDED.observed_at, \
                             expires_at = EXCLUDED.expires_at",
                    )
                    .bind(&client_id_str)
                    .bind(&kind)
                    .bind(&revision)
                    .bind(&metadata)
                    .bind(observed)
                    .bind(expires)
                    .execute(tx.conn())
                    .await?;
                    tx.mark_clients_changed();
                    Ok(())
                })
            })
            .await
    }

    pub(super) async fn store_authorization(
        &self,
        id: &str,
        flow: &super::portal::PortalAuthorization,
        client: Option<&str>,
    ) -> Result<(), StorageError> {
        let id_owned = id.to_owned();
        let client_owned = client.map(str::to_owned);
        let flow_value = serde_json::to_value(flow).map_err(failure)?;
        let expires = UNIX_EPOCH
            + std::time::Duration::from_secs(flow.expires_at.try_into().map_err(failure)?);
        self.authority
            .transaction("oauth_store_authorization", |tx| {
                let id_owned = id_owned.clone();
                let client_owned = client_owned.clone();
                let flow_value = flow_value.clone();
                Box::pin(async move {
                    self.write(
                        tx.conn(),
                        Record {
                            kind: "authorization",
                            key: &id_owned,
                            value: &flow_value,
                            client: client_owned.as_deref(),
                            grant: None,
                            family: None,
                            user_code: None,
                            established: SystemTime::now(),
                            expires: Some(expires),
                        },
                    )
                    .await
                    .map_err(|e| AuthError::Broker(e.to_string()))
                })
            })
            .await
            .map_err(failure)
    }

    /// Moves this browser's pending authorization `id` on from its `expected`
    /// request to `next`, in one step. A flow already used, expired, moved on
    /// by another request, or kept for another Portal session stays as it is.
    pub(super) async fn advance_authorization(
        &self,
        id: &str,
        expected: &super::portal::PortalAuthorization,
        next: &super::portal::PortalAuthorization,
        client: Option<&str>,
        now: i64,
    ) -> Result<(), StorageError> {
        let id_owned = id.to_owned();
        let expected_session = expected.session_id.clone();
        let expected_req = serde_json::to_value(&expected.request).map_err(failure)?;
        let next_value = serde_json::to_value(next).map_err(failure)?;
        let next_expires = UNIX_EPOCH
            + std::time::Duration::from_secs(next.expires_at.try_into().map_err(failure)?);
        let client_owned = client.map(str::to_owned);
        self.authority
            .transaction("oauth_advance_authorization", |tx| {
                let id_owned = id_owned.clone();
                let expected_session = expected_session.clone();
                let expected_req = expected_req.clone();
                let next_value = next_value.clone();
                let client_owned = client_owned.clone();
                Box::pin(async move {
                    let current: super::portal::PortalAuthorization = self
                        .read(tx.conn(), "authorization", &id_owned)
                        .await
                        .map_err(|e| AuthError::Broker(e.to_string()))?
                        .ok_or(AuthError::Denied)?;
                    if current.session_id != expected_session
                        || current.expires_at <= now
                        || serde_json::to_value(&current.request)? != expected_req
                    {
                        return Err(AuthError::Denied);
                    }
                    self.write(
                        tx.conn(),
                        Record {
                            kind: "authorization",
                            key: &id_owned,
                            value: &next_value,
                            client: client_owned.as_deref(),
                            grant: None,
                            family: None,
                            user_code: None,
                            established: SystemTime::now(),
                            expires: Some(next_expires),
                        },
                    )
                    .await
                    .map_err(|e| AuthError::Broker(e.to_string()))
                })
            })
            .await
            .map_err(|_| StorageError::new("authorization unavailable"))
    }

    pub(super) async fn take_authorization(
        &self,
        id: &str,
        session: &str,
        now: i64,
    ) -> Result<super::portal::PortalAuthorization, StorageError> {
        let id_owned = id.to_owned();
        let session_owned = session.to_owned();
        self.authority
            .transaction("oauth_take_authorization", |tx| {
                let id_owned = id_owned.clone();
                let session_owned = session_owned.clone();
                Box::pin(async move {
                    let flow: super::portal::PortalAuthorization = self
                        .read(tx.conn(), "authorization", &id_owned)
                        .await
                        .map_err(|e| AuthError::Broker(e.to_string()))?
                        .ok_or(AuthError::Denied)?;
                    if flow.session_id != session_owned || flow.expires_at <= now {
                        return Err(AuthError::Denied);
                    }
                    sqlx::query(
                        "DELETE FROM trellis_platform.oauth_artifacts \
                         WHERE kind = 'authorization' AND lookup_hash = $1",
                    )
                    .bind(hash(&id_owned))
                    .execute(tx.conn())
                    .await?;
                    Ok(flow)
                })
            })
            .await
            .map_err(|_| StorageError::new("authorization unavailable"))
    }

    pub(super) async fn authorization(
        &self,
        id: &str,
        session: &str,
        now: i64,
    ) -> Result<super::portal::PortalAuthorization, StorageError> {
        let mut conn = self.authority.pool().acquire().await.map_err(failure)?;
        let lookup = hash(id);
        let sealed: Option<Vec<u8>> = sqlx::query_scalar(
            "SELECT sealed_record FROM trellis_platform.oauth_artifacts \
             WHERE kind = 'authorization' AND lookup_hash = $1",
        )
        .bind(&lookup)
        .fetch_optional(&mut *conn)
        .await
        .map_err(failure)?;
        let sealed = sealed.ok_or_else(|| StorageError::new("authorization unavailable"))?;
        let mut flow: super::portal::PortalAuthorization =
            self.decode("authorization", &lookup, &sealed)?;
        if flow.session_id != session || flow.expires_at <= now {
            return Err(StorageError::new("authorization unavailable"));
        }
        if let Some(presentation) = &mut flow.presentation {
            presentation.lookup_hash = lookup;
            presentation.sealed_digest = URL_SAFE_NO_PAD.encode(Sha256::digest(&sealed));
        }
        Ok(flow)
    }

    /// The request of an authorization this browser can no longer continue,
    /// because it expired or belongs to another browser's Portal session,
    /// while its record is still kept. A used authorization has none.
    pub(super) async fn lapsed_authorization(
        &self,
        id: &str,
    ) -> Result<Option<super::portal::ConsentRequest>, StorageError> {
        let mut conn = self.authority.pool().acquire().await.map_err(failure)?;
        Ok(self
            .read::<super::portal::PortalAuthorization>(&mut conn, "authorization", id)
            .await?
            .map(|flow| flow.request))
    }

    /// The client of a pending, unexpired authorization, for Portal theming.
    pub(super) async fn authorization_client(
        &self,
        id: &str,
        now: i64,
    ) -> Result<Option<String>, StorageError> {
        let mut conn = self.authority.pool().acquire().await.map_err(failure)?;
        let row: Option<Option<String>> = sqlx::query_scalar(
            "SELECT client_id FROM trellis_platform.oauth_artifacts \
             WHERE kind = 'authorization' AND lookup_hash = $1 AND expires_at > $2",
        )
        .bind(hash(id))
        .bind(now)
        .fetch_optional(&mut *conn)
        .await
        .map_err(failure)?;
        Ok(row.flatten())
    }

    /// How someone signing in to a pending authorization may create an account:
    /// what its active registered client allows, with password sign-up also
    /// needing the installation to allow local users and local sign-up.
    /// Provider sign-up needs an active provider, which the callback checks.
    ///
    /// A Device Code sign-in asks for the account before the code, so its app
    /// is not known yet: it offers each way that at least one active Device
    /// Code (native) app allows. Entering the code then checks that app with
    /// [`Self::app_sign_up`].
    pub(super) async fn authorization_sign_up(
        &self,
        id: &str,
        now: i64,
    ) -> Result<
        trellis_runtime_apis::__types::trellis::AuthOAuthClientSignUp,
        super::super::postgres::AuthError,
    > {
        let client = self
            .authorization_client(id, now)
            .await
            .map_err(|_| AuthError::Unavailable)?;
        if let Some(client) = client {
            return self.app_sign_up(&client).await;
        }
        let mut conn = self.authority.pool().acquire().await?;
        let flow = self
            .read::<super::portal::PortalAuthorization>(&mut conn, "authorization", id)
            .await
            .map_err(|_| AuthError::Unavailable)?;
        let awaiting_code = flow.is_some_and(|flow| {
            flow.expires_at > now
                && matches!(
                    flow.request,
                    super::portal::ConsentRequest::Device {
                        device_code: None,
                        ..
                    }
                )
        });
        let mut sign_up = trellis_runtime_apis::__types::trellis::AuthOAuthClientSignUp {
            password: false,
            providers: false,
            extra: Default::default(),
        };
        if awaiting_code {
            let rows: Vec<(serde_json::Value,)> = sqlx::query_as(
                "SELECT metadata_json FROM trellis_platform.oauth_clients \
                 WHERE kind = 'native' AND state = 'active'",
            )
            .fetch_all(&mut *conn)
            .await?;
            for (metadata,) in rows {
                let app = super::super::rpc_credentials::client_sign_up(&metadata)?;
                sign_up.password |= app.password;
                sign_up.providers |= app.providers;
            }
        }
        let settings = super::super::sign_in::read(&mut conn).await?;
        sign_up.password &= settings.local_users && settings.local_sign_up;
        Ok(sign_up)
    }

    /// How the active registered app `client` lets people create an account
    /// while signing in to it, with password sign-up also needing the
    /// installation to allow local users and local sign-up.
    pub(super) async fn app_sign_up(
        &self,
        client: &str,
    ) -> Result<
        trellis_runtime_apis::__types::trellis::AuthOAuthClientSignUp,
        super::super::postgres::AuthError,
    > {
        let mut conn = self.authority.pool().acquire().await?;
        let metadata: Option<serde_json::Value> = sqlx::query_scalar(
            "SELECT metadata_json FROM trellis_platform.oauth_clients \
             WHERE client_id = $1 AND state = 'active'",
        )
        .bind(client)
        .fetch_optional(&mut *conn)
        .await?;
        let mut sign_up =
            super::super::rpc_credentials::client_sign_up(&metadata.unwrap_or_default())?;
        let settings = super::super::sign_in::read(&mut conn).await?;
        sign_up.password &= settings.local_users && settings.local_sign_up;
        Ok(sign_up)
    }

    /// Records, on the Device Code sign-in `id` this browser's Portal
    /// `session` holds, that the account `principal` is being created by
    /// `method` while it waits for its code, so entering the code can check
    /// that the device's app allows that. Any other flow is left as it is.
    pub(super) async fn note_device_sign_up(
        &self,
        id: &str,
        session: &str,
        sign_up: super::portal::DeviceSignUp,
        now: i64,
    ) -> Result<(), StorageError> {
        let Ok(flow) = self.authorization(id, session, now).await else {
            return Ok(());
        };
        let super::portal::ConsentRequest::Device {
            device_code: None,
            confirmed,
            ..
        } = flow.request
        else {
            return Ok(());
        };
        let next = super::portal::PortalAuthorization {
            presentation: None,
            session_id: flow.session_id.clone(),
            request: super::portal::ConsentRequest::Device {
                device_code: None,
                confirmed,
                signed_up: Some(sign_up),
            },
            public_jwk: flow.public_jwk.clone(),
            expires_at: flow.expires_at,
            selected_tenant_id: flow.selected_tenant_id.clone(),
        };
        self.advance_authorization(id, &flow, &next, None, now)
            .await
    }

    /// Save the displayed meaning in the same transaction that reads its policy.
    /// Updating an existing artifact cannot resurrect an already consumed flow.
    pub(super) async fn present_authorization(
        &self,
        conn: &mut PgConnection,
        id: &str,
        expected: &super::portal::PortalAuthorization,
        presentation: super::portal::ConsentPresentation,
        now: i64,
    ) -> Result<(), StorageError> {
        let mut current: super::portal::PortalAuthorization = self
            .read(&mut *conn, "authorization", id)
            .await?
            .ok_or_else(|| StorageError::new("authorization unavailable"))?;
        if current.session_id != expected.session_id
            || current.expires_at <= now
            || current.public_jwk != expected.public_jwk
            || serde_json::to_value(&current.request).map_err(failure)?
                != serde_json::to_value(&expected.request).map_err(failure)?
        {
            return Err(StorageError::new("authorization unavailable"));
        }
        current.presentation = Some(presentation);
        current.selected_tenant_id = expected.selected_tenant_id.clone();
        let lookup = hash(id);
        let sealed = self.encode("authorization", &lookup, &current)?;
        sqlx::query(
            "UPDATE trellis_platform.oauth_artifacts \
             SET sealed_record = $1, revision = revision + 1 \
             WHERE kind = 'authorization' AND lookup_hash = $2",
        )
        .bind(sealed)
        .bind(lookup)
        .execute(conn)
        .await
        .map_err(failure)?;
        Ok(())
    }

    /// Persists the user's chosen workspace tenant on an in-flight Portal
    /// authorization flow and clears any prior consent presentation so the
    /// subsequent `/consent` render evaluates capabilities in that workspace.
    pub(super) async fn select_authorization_workspace(
        &self,
        conn: &mut PgConnection,
        id: &str,
        session_id: &str,
        tenant_id: &str,
        now: i64,
    ) -> Result<(), StorageError> {
        let mut current: super::portal::PortalAuthorization = self
            .read(&mut *conn, "authorization", id)
            .await?
            .ok_or_else(|| StorageError::new("authorization unavailable"))?;
        if current.session_id != session_id || current.expires_at <= now {
            return Err(StorageError::new("authorization unavailable"));
        }
        current.selected_tenant_id = Some(tenant_id.to_owned());
        current.presentation = None;
        let lookup = hash(id);
        let sealed = self.encode("authorization", &lookup, &current)?;
        sqlx::query(
            "UPDATE trellis_platform.oauth_artifacts \
             SET sealed_record = $1, revision = revision + 1 \
             WHERE kind = 'authorization' AND lookup_hash = $2",
        )
        .bind(sealed)
        .bind(lookup)
        .execute(conn)
        .await
        .map_err(failure)?;
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn new(
        authority: Arc<PostgresAuthorizationStore>,
        key: &[u8; 32],
    ) -> Result<Self, StorageError> {
        Self::with_previous_keys(authority, key, &[])
    }

    pub(crate) fn with_previous_keys(
        authority: Arc<PostgresAuthorizationStore>,
        key: &[u8; 32],
        previous_keys: &[[u8; 32]],
    ) -> Result<Self, StorageError> {
        authority.avatar_signer().get_or_init(|| {
            Arc::new(super::super::avatars::AvatarSigner::new(
                key,
                &authority.settings.instance_id,
            ))
        });
        let primary = LessSafeKey::new(
            UnboundKey::new(&AES_256_GCM, key)
                .map_err(|_| StorageError::new("invalid OAuth sealing key"))?,
        );
        let primary_key_id = storage_key_id(key);
        let mut previous = Vec::with_capacity(previous_keys.len());
        for prev in previous_keys {
            let id = storage_key_id(prev);
            if id != primary_key_id {
                previous.push((
                    id,
                    LessSafeKey::new(
                        UnboundKey::new(&AES_256_GCM, prev)
                            .map_err(|_| StorageError::new("invalid previous OAuth sealing key"))?,
                    ),
                ));
            }
        }
        Ok(Self {
            authority,
            keyring: Arc::new(std::sync::RwLock::new(StorageKeyring {
                primary_key_id,
                primary,
                previous,
            })),
            secrets_path: None,
            secrets_stamp: Arc::new(std::sync::Mutex::new(None)),
        })
    }

    /// Open OAuth storage using the primary and any previous sealing keys from
    /// `config`'s `secrets.toml`, authenticating stored ciphertext before
    /// accepting traffic and enabling on-demand reload during online key
    /// rotation.
    pub(crate) async fn open_from_config(
        authority: Arc<PostgresAuthorizationStore>,
        config: &crate::config::RuntimeConfig,
    ) -> Result<Self, crate::RuntimeError> {
        let primary = super::super::postgres::oauth_storage_key(config)?;
        let previous: Vec<[u8; 32]> = config
            .secrets
            .previous_oauth_storage_keys
            .iter()
            .filter_map(|value| {
                URL_SAFE_NO_PAD
                    .decode(value.trim())
                    .ok()
                    .and_then(|bytes| <[u8; 32]>::try_from(bytes).ok())
            })
            .collect();
        let mut storage = Self::with_previous_keys(authority, &primary, &previous)
            .map_err(|error| crate::RuntimeError::Platform(error.to_string()))?;
        storage.secrets_path = config.secrets_path.clone();
        if storage.secrets_path.is_some() {
            storage
                .reload_keyring_from_disk()
                .map_err(|error| crate::RuntimeError::Platform(error.to_string()))?;
        }
        storage
            .verify_stored_ciphertext()
            .await
            .map_err(|error| crate::RuntimeError::Platform(error.to_string()))?;
        Ok(storage)
    }

    /// Reload the in-memory keyring if `secrets.toml` changed on disk so live
    /// writers switch to the newly rotated primary key before sealing new rows.
    fn refresh_keyring_if_changed(&self) -> Result<(), StorageError> {
        let Some(ref path) = self.secrets_path else {
            return Ok(());
        };
        let current = file_stamp(path).ok_or_else(|| {
            StorageError::new("OAuth storage secrets file unavailable for keyring reload")
        })?;
        let changed = self
            .secrets_stamp
            .lock()
            .map_err(|_| StorageError::new("OAuth keyring stamp lock unavailable"))?
            .as_ref()
            != Some(&current);
        if changed {
            self.reload_keyring_from_disk()?;
        }
        Ok(())
    }

    fn reload_keyring_from_disk(&self) -> Result<(), StorageError> {
        use std::io::Read as _;
        let Some(ref path) = self.secrets_path else {
            return Ok(());
        };
        let mut file = std::fs::File::open(path).map_err(|e| {
            StorageError::new(format!("open OAuth storage secrets file failed: {e}"))
        })?;
        let stamp = file
            .metadata()
            .ok()
            .and_then(|meta| file_stamp_from_metadata(&meta))
            .ok_or_else(|| {
                StorageError::new("stat OAuth storage secrets file failed during keyring reload")
            })?;
        let mut raw = String::new();
        file.read_to_string(&mut raw).map_err(|e| {
            StorageError::new(format!("read OAuth storage secrets file failed: {e}"))
        })?;
        let secrets = toml::from_str::<crate::config::Secrets>(&raw).map_err(|e| {
            StorageError::new(format!("parse OAuth storage secrets file failed: {e}"))
        })?;
        let primary_str = secrets
            .oauth_storage_key
            .ok_or_else(|| StorageError::new("OAuth storage key missing from secrets file"))?;
        let primary_bytes = URL_SAFE_NO_PAD
            .decode(primary_str.trim())
            .map_err(|_| StorageError::new("invalid OAuth storage key encoding"))?;
        let primary_arr: [u8; 32] = primary_bytes
            .try_into()
            .map_err(|_| StorageError::new("invalid OAuth storage key length"))?;
        let primary_unbound = UnboundKey::new(&AES_256_GCM, &primary_arr)
            .map_err(|_| StorageError::new("invalid OAuth storage key material"))?;
        let primary_key_id = storage_key_id(&primary_arr);
        let mut previous = Vec::new();
        for prev_str in &secrets.previous_oauth_storage_keys {
            if let Ok(bytes) = URL_SAFE_NO_PAD.decode(prev_str.trim()) {
                if let Ok(arr) = <[u8; 32]>::try_from(bytes) {
                    let id = storage_key_id(&arr);
                    if id != primary_key_id {
                        if let Ok(unbound) = UnboundKey::new(&AES_256_GCM, &arr) {
                            previous.push((id, LessSafeKey::new(unbound)));
                        }
                    }
                }
            }
        }
        let mut ring = self
            .keyring
            .write()
            .map_err(|_| StorageError::new("OAuth keyring lock unavailable"))?;
        *ring = StorageKeyring {
            primary_key_id,
            primary: LessSafeKey::new(primary_unbound),
            previous,
        };
        let mut guard = self
            .secrets_stamp
            .lock()
            .map_err(|_| StorageError::new("OAuth keyring stamp lock unavailable"))?;
        *guard = Some(stamp);
        Ok(())
    }

    /// Return the active primary sealing key ID.
    pub(crate) fn primary_key_id(&self) -> Result<String, StorageError> {
        self.keyring
            .read()
            .map(|ring| ring.primary_key_id.clone())
            .map_err(|_| StorageError::new("OAuth keyring unavailable"))
    }

    fn seal_raw(&self, kind: &str, key: &str, plaintext: &[u8]) -> Result<Vec<u8>, StorageError> {
        self.refresh_keyring_if_changed()?;
        let mut nonce = [0; 12];
        getrandom::fill(&mut nonce).map_err(failure)?;
        let mut buf = plaintext.to_vec();
        let associated = format!("{kind}:{key}");
        let ring = self
            .keyring
            .read()
            .map_err(|_| StorageError::new("OAuth keyring unavailable"))?;
        ring.primary
            .seal_in_place_append_tag(
                Nonce::assume_unique_for_key(nonce),
                Aad::from(associated.as_bytes()),
                &mut buf,
            )
            .map_err(|_| StorageError::new("OAuth record sealing failed"))?;
        serde_json::to_vec(&Sealed {
            key_id: Some(ring.primary_key_id.clone()),
            nonce: URL_SAFE_NO_PAD.encode(nonce),
            ciphertext: URL_SAFE_NO_PAD.encode(buf),
        })
        .map_err(failure)
    }

    fn unseal_raw(&self, kind: &str, key: &str, sealed: &[u8]) -> Result<Vec<u8>, StorageError> {
        let sealed: Sealed = serde_json::from_slice(sealed).map_err(failure)?;
        let nonce: [u8; 12] = URL_SAFE_NO_PAD
            .decode(sealed.nonce)
            .map_err(failure)?
            .try_into()
            .map_err(|_| StorageError::new("invalid OAuth record nonce"))?;
        let ciphertext_bytes = URL_SAFE_NO_PAD.decode(sealed.ciphertext).map_err(failure)?;
        let associated = format!("{kind}:{key}");
        for attempt_idx in 0..2 {
            let ring = self
                .keyring
                .read()
                .map_err(|_| StorageError::new("OAuth keyring unavailable"))?;
            if let Some(ref key_id) = sealed.key_id {
                let maybe_key = if key_id == &ring.primary_key_id {
                    Some(&ring.primary)
                } else {
                    ring.previous
                        .iter()
                        .find(|(id, _)| id == key_id)
                        .map(|(_, k)| k)
                };
                if let Some(sealing_key) = maybe_key {
                    let mut buf = ciphertext_bytes;
                    let plaintext = sealing_key
                        .open_in_place(
                            Nonce::assume_unique_for_key(nonce),
                            Aad::from(associated.as_bytes()),
                            &mut buf,
                        )
                        .map_err(|_| StorageError::new("OAuth record authentication failed"))?;
                    return Ok(plaintext.to_vec());
                }
                drop(ring);
                if attempt_idx == 0 && self.reload_keyring_from_disk().is_ok() {
                    continue;
                }
                return Err(StorageError::new("unknown OAuth record keyId"));
            }
            // Legacy blob without keyId: try primary, then previous keys.
            let mut buf = ciphertext_bytes.clone();
            if let Ok(plaintext) = ring.primary.open_in_place(
                Nonce::assume_unique_for_key(nonce),
                Aad::from(associated.as_bytes()),
                &mut buf,
            ) {
                return Ok(plaintext.to_vec());
            }
            for (_, prev_key) in &ring.previous {
                let mut attempt = ciphertext_bytes.clone();
                if let Ok(plaintext) = prev_key.open_in_place(
                    Nonce::assume_unique_for_key(nonce),
                    Aad::from(associated.as_bytes()),
                    &mut attempt,
                ) {
                    return Ok(plaintext.to_vec());
                }
            }
            drop(ring);
            if attempt_idx == 0 && self.reload_keyring_from_disk().is_ok() {
                continue;
            }
            return Err(StorageError::new("OAuth record authentication failed"));
        }
        Err(StorageError::new("OAuth record authentication failed"))
    }

    /// Re-seal all encrypted PostgreSQL blobs that are not already sealed under
    /// the active primary key ID across all encrypted `trellis_platform.*` tables.
    pub(crate) async fn reseal_all_tables(&self) -> Result<ResealReport, StorageError> {
        let primary_id = self.primary_key_id()?;
        let mut report = ResealReport::default();

        // 1. oauth_artifacts (AAD: "{kind}:{lookup_hash}")
        let artifact_keys: Vec<(String, String, Vec<u8>)> = sqlx::query_as(
            "SELECT kind, lookup_hash, sealed_record FROM trellis_platform.oauth_artifacts",
        )
        .fetch_all(self.authority.pool())
        .await
        .map_err(failure)?;
        for chunk in artifact_keys.chunks(64) {
            let chunk_vec = chunk.to_vec();
            let primary_id = primary_id.clone();
            let count = self
                .authority
                .transaction("reseal_oauth_artifacts", |tx| {
                    let chunk_vec = chunk_vec.clone();
                    let primary_id = primary_id.clone();
                    Box::pin(async move {
                        let mut n = 0usize;
                        for (kind, lookup_hash, sealed) in &chunk_vec {
                            if is_sealed_with(sealed, &primary_id) {
                                continue;
                            }
                            let plain = self
                                .unseal_raw(kind, lookup_hash, sealed)
                                .map_err(|e| AuthError::Broker(e.to_string()))?;
                            let updated = self
                                .seal_raw(kind, lookup_hash, &plain)
                                .map_err(|e| AuthError::Broker(e.to_string()))?;
                            let rows = sqlx::query(
                                "UPDATE trellis_platform.oauth_artifacts SET sealed_record = $1 \
                                 WHERE kind = $2 AND lookup_hash = $3 AND sealed_record = $4",
                            )
                            .bind(&updated)
                            .bind(kind)
                            .bind(lookup_hash)
                            .bind(sealed)
                            .execute(tx.conn())
                            .await?
                            .rows_affected();
                            if rows > 0 {
                                n += 1;
                            }
                        }
                        Ok(n)
                    })
                })
                .await
                .map_err(failure)?;
            report.oauth_artifacts += count;
        }

        // 2. oidc_providers (AAD: "upstreamSecret:{hash(provider_id)}")
        let provider_rows: Vec<(String, Vec<u8>)> = sqlx::query_as(
            "SELECT provider_id, sealed_client_secret FROM trellis_platform.oidc_providers \
             WHERE sealed_client_secret IS NOT NULL",
        )
        .fetch_all(self.authority.pool())
        .await
        .map_err(failure)?;
        for chunk in provider_rows.chunks(64) {
            let chunk_vec = chunk.to_vec();
            let primary_id = primary_id.clone();
            let count = self
                .authority
                .transaction("reseal_oidc_providers", |tx| {
                    let chunk_vec = chunk_vec.clone();
                    let primary_id = primary_id.clone();
                    Box::pin(async move {
                        let mut n = 0usize;
                        for (provider_id, sealed) in &chunk_vec {
                            if is_sealed_with(sealed, &primary_id) {
                                continue;
                            }
                            let key = hash(provider_id);
                            let plain = self
                                .unseal_raw("upstreamSecret", &key, sealed)
                                .map_err(|e| AuthError::Broker(e.to_string()))?;
                            let updated = self
                                .seal_raw("upstreamSecret", &key, &plain)
                                .map_err(|e| AuthError::Broker(e.to_string()))?;
                            let rows = sqlx::query(
                                "UPDATE trellis_platform.oidc_providers SET sealed_client_secret = $1 \
                                 WHERE provider_id = $2 AND sealed_client_secret = $3",
                            )
                            .bind(&updated)
                            .bind(provider_id)
                            .bind(sealed)
                            .execute(tx.conn())
                            .await?
                            .rows_affected();
                            if rows > 0 {
                                n += 1;
                            }
                        }
                        Ok(n)
                    })
                })
                .await
                .map_err(failure)?;
            report.oidc_providers += count;
        }

        // 3. package_registries (AAD: "packageRegistry:{name}")
        let registry_rows: Vec<(String, Vec<u8>)> = sqlx::query_as(
            "SELECT name, sealed_secret FROM trellis_platform.package_registries \
             WHERE sealed_secret IS NOT NULL",
        )
        .fetch_all(self.authority.pool())
        .await
        .map_err(failure)?;
        for chunk in registry_rows.chunks(64) {
            let chunk_vec = chunk.to_vec();
            let primary_id = primary_id.clone();
            let count = self
                .authority
                .transaction("reseal_package_registries", |tx| {
                    let chunk_vec = chunk_vec.clone();
                    let primary_id = primary_id.clone();
                    Box::pin(async move {
                        let mut n = 0usize;
                        for (name, sealed) in &chunk_vec {
                            if is_sealed_with(sealed, &primary_id) {
                                continue;
                            }
                            let plain = self
                                .unseal_raw("packageRegistry", name, sealed)
                                .map_err(|e| AuthError::Broker(e.to_string()))?;
                            let updated = self
                                .seal_raw("packageRegistry", name, &plain)
                                .map_err(|e| AuthError::Broker(e.to_string()))?;
                            let rows = sqlx::query(
                                "UPDATE trellis_platform.package_registries SET sealed_secret = $1 \
                                 WHERE name = $2 AND sealed_secret = $3",
                            )
                            .bind(&updated)
                            .bind(name)
                            .bind(sealed)
                            .execute(tx.conn())
                            .await?
                            .rows_affected();
                            if rows > 0 {
                                n += 1;
                            }
                        }
                        Ok(n)
                    })
                })
                .await
                .map_err(failure)?;
            report.package_registries += count;
        }

        // 4. config_revisions (AAD: "configSecrets:{target_key}")
        let config_rows: Vec<(String, String, i64, Vec<u8>)> = sqlx::query_as(
            "SELECT tenant_id, target_key, revision, sealed_secrets \
             FROM trellis_platform.config_revisions \
             WHERE sealed_secrets IS NOT NULL",
        )
        .fetch_all(self.authority.pool())
        .await
        .map_err(failure)?;
        for chunk in config_rows.chunks(64) {
            let chunk_vec = chunk.to_vec();
            let primary_id = primary_id.clone();
            let count = self
                .authority
                .transaction("reseal_config_revisions", |tx| {
                    let chunk_vec = chunk_vec.clone();
                    let primary_id = primary_id.clone();
                    Box::pin(async move {
                        let mut n = 0usize;
                        for (tenant_id, target_key, revision, sealed) in &chunk_vec {
                            if is_sealed_with(sealed, &primary_id) {
                                continue;
                            }
                            let plain = self
                                .unseal_raw("configSecrets", target_key, sealed)
                                .map_err(|e| AuthError::Broker(e.to_string()))?;
                            let updated = self
                                .seal_raw("configSecrets", target_key, &plain)
                                .map_err(|e| AuthError::Broker(e.to_string()))?;
                            let rows = sqlx::query(
                                "UPDATE trellis_platform.config_revisions SET sealed_secrets = $1 \
                                 WHERE tenant_id = $2 AND target_key = $3 AND revision = $4 \
                                   AND sealed_secrets = $5",
                            )
                            .bind(&updated)
                            .bind(tenant_id)
                            .bind(target_key)
                            .bind(revision)
                            .bind(sealed)
                            .execute(tx.conn())
                            .await?
                            .rows_affected();
                            if rows > 0 {
                                n += 1;
                            }
                        }
                        Ok(n)
                    })
                })
                .await
                .map_err(failure)?;
            report.config_revisions += count;
        }

        // 5. tenants (AAD: "tenantNats{Account,Signing,User}:{tenant_id}")
        type SealedTenantRow = (String, Option<Vec<u8>>, Option<Vec<u8>>, Option<Vec<u8>>);
        let tenant_rows: Vec<SealedTenantRow> = sqlx::query_as(
            "SELECT tenant_id, sealed_nats_account_seed, sealed_nats_signing_seed, \
                    sealed_nats_user_creds \
             FROM trellis_platform.tenants \
             WHERE sealed_nats_account_seed IS NOT NULL \
                OR sealed_nats_signing_seed IS NOT NULL \
                OR sealed_nats_user_creds IS NOT NULL",
        )
        .fetch_all(self.authority.pool())
        .await
        .map_err(failure)?;
        for chunk in tenant_rows.chunks(64) {
            let chunk_vec = chunk.to_vec();
            let primary_id = primary_id.clone();
            let count = self
                .authority
                .transaction("reseal_tenants", |tx| {
                    let chunk_vec = chunk_vec.clone();
                    let primary_id = primary_id.clone();
                    Box::pin(async move {
                        let mut n = 0usize;
                        for (tenant_id, account_seed, signing_seed, user_creds) in &chunk_vec {
                            if let Some(sealed) = account_seed.as_deref() {
                                if !is_sealed_with(sealed, &primary_id) {
                                    let plain = self
                                        .unseal_raw("tenantNatsAccount", tenant_id, sealed)
                                        .map_err(|e| AuthError::Broker(e.to_string()))?;
                                    let updated = self
                                        .seal_raw("tenantNatsAccount", tenant_id, &plain)
                                        .map_err(|e| AuthError::Broker(e.to_string()))?;
                                    if sqlx::query(
                                        "UPDATE trellis_platform.tenants \
                                         SET sealed_nats_account_seed = $1 \
                                         WHERE tenant_id = $2 AND sealed_nats_account_seed = $3",
                                    )
                                    .bind(&updated)
                                    .bind(tenant_id)
                                    .bind(sealed)
                                    .execute(tx.conn())
                                    .await?
                                    .rows_affected()
                                        > 0
                                    {
                                        n += 1;
                                    }
                                }
                            }
                            if let Some(sealed) = signing_seed.as_deref() {
                                if !is_sealed_with(sealed, &primary_id) {
                                    let plain = self
                                        .unseal_raw("tenantNatsSigning", tenant_id, sealed)
                                        .map_err(|e| AuthError::Broker(e.to_string()))?;
                                    let updated = self
                                        .seal_raw("tenantNatsSigning", tenant_id, &plain)
                                        .map_err(|e| AuthError::Broker(e.to_string()))?;
                                    if sqlx::query(
                                        "UPDATE trellis_platform.tenants \
                                         SET sealed_nats_signing_seed = $1 \
                                         WHERE tenant_id = $2 AND sealed_nats_signing_seed = $3",
                                    )
                                    .bind(&updated)
                                    .bind(tenant_id)
                                    .bind(sealed)
                                    .execute(tx.conn())
                                    .await?
                                    .rows_affected()
                                        > 0
                                    {
                                        n += 1;
                                    }
                                }
                            }
                            if let Some(sealed) = user_creds.as_deref() {
                                if !is_sealed_with(sealed, &primary_id) {
                                    let plain = self
                                        .unseal_raw("tenantNatsUser", tenant_id, sealed)
                                        .map_err(|e| AuthError::Broker(e.to_string()))?;
                                    let updated = self
                                        .seal_raw("tenantNatsUser", tenant_id, &plain)
                                        .map_err(|e| AuthError::Broker(e.to_string()))?;
                                    if sqlx::query(
                                        "UPDATE trellis_platform.tenants \
                                         SET sealed_nats_user_creds = $1 \
                                         WHERE tenant_id = $2 AND sealed_nats_user_creds = $3",
                                    )
                                    .bind(&updated)
                                    .bind(tenant_id)
                                    .bind(sealed)
                                    .execute(tx.conn())
                                    .await?
                                    .rows_affected()
                                        > 0
                                    {
                                        n += 1;
                                    }
                                }
                            }
                        }
                        Ok(n)
                    })
                })
                .await
                .map_err(failure)?;
            report.tenants += count;
        }

        // 6. installation (sealed_dpop_nonce_secret, sealed_ca_private_key,
        //    sealed_leaf_private_key)
        type SealedInstallRow = (Option<Vec<u8>>, Option<Vec<u8>>, Option<Vec<u8>>);
        let install_row: Option<SealedInstallRow> = sqlx::query_as(
            "SELECT sealed_dpop_nonce_secret, sealed_ca_private_key, sealed_leaf_private_key \
             FROM trellis_platform.installation WHERE id = 1",
        )
        .fetch_optional(self.authority.pool())
        .await
        .map_err(failure)?;
        if let Some((dpop_secret, ca_key, leaf_key)) = install_row {
            let primary_id = primary_id.clone();
            let count = self
                .authority
                .transaction("reseal_installation", |tx| {
                    let dpop_secret = dpop_secret.clone();
                    let ca_key = ca_key.clone();
                    let leaf_key = leaf_key.clone();
                    let primary_id = primary_id.clone();
                    Box::pin(async move {
                        let mut n = 0usize;
                        if let Some(sealed) = dpop_secret.as_deref() {
                            if !is_sealed_with(sealed, &primary_id) {
                                let plain = self
                                    .unseal_raw(
                                        super::nonce::DPOP_NONCE_SEAL_KIND,
                                        super::nonce::DPOP_NONCE_SEAL_KEY,
                                        sealed,
                                    )
                                    .map_err(|e| AuthError::Broker(e.to_string()))?;
                                let updated = self
                                    .seal_raw(
                                        super::nonce::DPOP_NONCE_SEAL_KIND,
                                        super::nonce::DPOP_NONCE_SEAL_KEY,
                                        &plain,
                                    )
                                    .map_err(|e| AuthError::Broker(e.to_string()))?;
                                if sqlx::query(
                                    "UPDATE trellis_platform.installation \
                                     SET sealed_dpop_nonce_secret = $1 \
                                     WHERE id = 1 AND sealed_dpop_nonce_secret = $2",
                                )
                                .bind(&updated)
                                .bind(sealed)
                                .execute(tx.conn())
                                .await?
                                .rows_affected()
                                    > 0
                                {
                                    n += 1;
                                }
                            }
                        }
                        if let Some(sealed) = ca_key.as_deref() {
                            if !is_sealed_with(sealed, &primary_id) {
                                let plain = self.authority.unseal_bytes(
                                    "generated_tls_ca",
                                    "installation",
                                    sealed,
                                )?;
                                let updated = self.authority.seal_bytes(
                                    "generated_tls_ca",
                                    "installation",
                                    &plain,
                                )?;
                                if sqlx::query(
                                    "UPDATE trellis_platform.installation \
                                     SET sealed_ca_private_key = $1 \
                                     WHERE id = 1 AND sealed_ca_private_key = $2",
                                )
                                .bind(&updated)
                                .bind(sealed)
                                .execute(tx.conn())
                                .await?
                                .rows_affected()
                                    > 0
                                {
                                    n += 1;
                                }
                            }
                        }
                        if let Some(sealed) = leaf_key.as_deref() {
                            if !is_sealed_with(sealed, &primary_id) {
                                let plain = self.authority.unseal_bytes(
                                    "generated_tls_leaf",
                                    "installation",
                                    sealed,
                                )?;
                                let updated = self.authority.seal_bytes(
                                    "generated_tls_leaf",
                                    "installation",
                                    &plain,
                                )?;
                                if sqlx::query(
                                    "UPDATE trellis_platform.installation \
                                     SET sealed_leaf_private_key = $1 \
                                     WHERE id = 1 AND sealed_leaf_private_key = $2",
                                )
                                .bind(&updated)
                                .bind(sealed)
                                .execute(tx.conn())
                                .await?
                                .rows_affected()
                                    > 0
                                {
                                    n += 1;
                                }
                            }
                        }
                        Ok(n)
                    })
                })
                .await
                .map_err(failure)?;
            report.installation += count;
        }

        // 7. authorization_issuers (AAD: "issuer_seed:{key_id}")
        let issuer_rows: Vec<(String, Vec<u8>)> = sqlx::query_as(
            "SELECT key_id, sealed_private_seed FROM trellis_platform.authorization_issuers \
             WHERE sealed_private_seed IS NOT NULL",
        )
        .fetch_all(self.authority.pool())
        .await
        .map_err(failure)?;
        for chunk in issuer_rows.chunks(64) {
            let chunk_vec = chunk.to_vec();
            let primary_id = primary_id.clone();
            let count = self
                .authority
                .transaction("reseal_authorization_issuers", |tx| {
                    let chunk_vec = chunk_vec.clone();
                    let primary_id = primary_id.clone();
                    Box::pin(async move {
                        let mut n = 0usize;
                        for (key_id, sealed) in &chunk_vec {
                            if is_sealed_with(sealed, &primary_id) {
                                continue;
                            }
                            let plain =
                                self.authority.unseal_bytes("issuer_seed", key_id, sealed)?;
                            let updated =
                                self.authority.seal_bytes("issuer_seed", key_id, &plain)?;
                            if sqlx::query(
                                "UPDATE trellis_platform.authorization_issuers \
                                 SET sealed_private_seed = $1 \
                                 WHERE key_id = $2 AND sealed_private_seed = $3",
                            )
                            .bind(&updated)
                            .bind(key_id)
                            .bind(sealed)
                            .execute(tx.conn())
                            .await?
                            .rows_affected()
                                > 0
                            {
                                n += 1;
                            }
                        }
                        Ok(n)
                    })
                })
                .await
                .map_err(failure)?;
            report.authorization_issuers += count;
        }

        // 8. account_flows (AAD: "account-delivery-token:{flow_id}")
        let flow_rows: Vec<(String, Vec<u8>)> = sqlx::query_as(
            "SELECT flow_id, sealed_delivery_token FROM trellis_platform.account_flows \
             WHERE sealed_delivery_token IS NOT NULL",
        )
        .fetch_all(self.authority.pool())
        .await
        .map_err(failure)?;
        for chunk in flow_rows.chunks(64) {
            let chunk_vec = chunk.to_vec();
            let primary_id = primary_id.clone();
            let count = self
                .authority
                .transaction("reseal_account_flows", |tx| {
                    let chunk_vec = chunk_vec.clone();
                    let primary_id = primary_id.clone();
                    Box::pin(async move {
                        let mut n = 0usize;
                        for (flow_id, sealed) in &chunk_vec {
                            if is_sealed_with(sealed, &primary_id) {
                                continue;
                            }
                            let plain = self
                                .unseal_raw("account-delivery-token", flow_id, sealed)
                                .map_err(|e| AuthError::Broker(e.to_string()))?;
                            let updated = self
                                .seal_raw("account-delivery-token", flow_id, &plain)
                                .map_err(|e| AuthError::Broker(e.to_string()))?;
                            if sqlx::query(
                                "UPDATE trellis_platform.account_flows \
                                 SET sealed_delivery_token = $1 \
                                 WHERE flow_id = $2 AND sealed_delivery_token = $3",
                            )
                            .bind(&updated)
                            .bind(flow_id)
                            .bind(sealed)
                            .execute(tx.conn())
                            .await?
                            .rows_affected()
                                > 0
                            {
                                n += 1;
                            }
                        }
                        Ok(n)
                    })
                })
                .await
                .map_err(failure)?;
            report.account_flows += count;
        }

        // 9. service_export_spools (AAD: "export_spool_key:{export_token_hash}")
        let spool_rows: Vec<(String, Vec<u8>)> = sqlx::query_as(
            "SELECT export_token_hash, sealed_key FROM trellis_platform.service_export_spools",
        )
        .fetch_all(self.authority.pool())
        .await
        .map_err(failure)?;
        for chunk in spool_rows.chunks(64) {
            let chunk_vec = chunk.to_vec();
            let primary_id = primary_id.clone();
            let count = self
                .authority
                .transaction("reseal_service_export_spools", |tx| {
                    let chunk_vec = chunk_vec.clone();
                    let primary_id = primary_id.clone();
                    Box::pin(async move {
                        let mut n = 0usize;
                        for (token_hash, sealed) in &chunk_vec {
                            if is_sealed_with(sealed, &primary_id) {
                                continue;
                            }
                            let plain = self
                                .unseal_raw("export_spool_key", token_hash, sealed)
                                .map_err(|e| AuthError::Broker(e.to_string()))?;
                            let updated = self
                                .seal_raw("export_spool_key", token_hash, &plain)
                                .map_err(|e| AuthError::Broker(e.to_string()))?;
                            if sqlx::query(
                                "UPDATE trellis_platform.service_export_spools \
                                 SET sealed_key = $1 \
                                 WHERE export_token_hash = $2 AND sealed_key = $3",
                            )
                            .bind(&updated)
                            .bind(token_hash)
                            .bind(sealed)
                            .execute(tx.conn())
                            .await?
                            .rows_affected()
                                > 0
                            {
                                n += 1;
                            }
                        }
                        Ok(n)
                    })
                })
                .await
                .map_err(failure)?;
            report.service_export_spools += count;
        }

        // 10. idempotency_results (5 encrypted purposes)
        let idemp_rows: Vec<(String, String, String, String, serde_json::Value)> = sqlx::query_as(
            "SELECT scope_key, purpose, signer_id, request_id, result_json \
             FROM trellis_platform.idempotency_results \
             WHERE purpose IN ( \
                 'rpc.users.passwordReset.create', \
                 'rpc.users.identityLink.create', \
                 'rpc.device.provision', \
                 'administrator.initialize', \
                 'administrator.reset' \
             )",
        )
        .fetch_all(self.authority.pool())
        .await
        .map_err(failure)?;
        for chunk in idemp_rows.chunks(64) {
            let chunk_vec = chunk.to_vec();
            let primary_id = primary_id.clone();
            let count = self
                .authority
                .transaction("reseal_idempotency_results", |tx| {
                    let chunk_vec = chunk_vec.clone();
                    let primary_id = primary_id.clone();
                    Box::pin(async move {
                        let mut n = 0usize;
                        for (scope_key, purpose, signer_id, request_id, result_json) in &chunk_vec {
                            let updated_value = match purpose.as_str() {
                                "rpc.users.passwordReset.create" => {
                                    let bytes: Vec<u8> =
                                        serde_json::from_value(result_json.clone())?;
                                    if is_sealed_with(&bytes, &primary_id) {
                                        continue;
                                    }
                                    let key = super::super::postgres::digest(&(
                                        signer_id,
                                        request_id,
                                        "password_reset",
                                    ))?;
                                    let val: serde_json::Value = self
                                        .decode("account-response", &key, &bytes)
                                        .map_err(|e| AuthError::Broker(e.to_string()))?;
                                    let sealed = self
                                        .encode("account-response", &key, &val)
                                        .map_err(|e| AuthError::Broker(e.to_string()))?;
                                    serde_json::to_value(&sealed)?
                                }
                                "rpc.users.identityLink.create" => {
                                    let bytes: Vec<u8> =
                                        serde_json::from_value(result_json.clone())?;
                                    if is_sealed_with(&bytes, &primary_id) {
                                        continue;
                                    }
                                    let key = super::super::postgres::digest(&(
                                        signer_id,
                                        request_id,
                                        "identity_link",
                                    ))?;
                                    let val: serde_json::Value = self
                                        .decode("account-response", &key, &bytes)
                                        .map_err(|e| AuthError::Broker(e.to_string()))?;
                                    let sealed = self
                                        .encode("account-response", &key, &val)
                                        .map_err(|e| AuthError::Broker(e.to_string()))?;
                                    serde_json::to_value(&sealed)?
                                }
                                "rpc.device.provision" => {
                                    let bytes: Vec<u8> =
                                        serde_json::from_value(result_json.clone())?;
                                    if is_sealed_with(&bytes, &primary_id) {
                                        continue;
                                    }
                                    let key = super::super::postgres::digest(&(
                                        signer_id,
                                        request_id,
                                        "device.provision",
                                    ))?;
                                    let val: serde_json::Value = self
                                        .decode("device-provision-response", &key, &bytes)
                                        .map_err(|e| AuthError::Broker(e.to_string()))?;
                                    let sealed = self
                                        .encode("device-provision-response", &key, &val)
                                        .map_err(|e| AuthError::Broker(e.to_string()))?;
                                    serde_json::to_value(&sealed)?
                                }
                                "administrator.reset" => {
                                    let bytes: Vec<u8> =
                                        serde_json::from_value(result_json.clone())?;
                                    if is_sealed_with(&bytes, &primary_id) {
                                        continue;
                                    }
                                    let val: serde_json::Value = self
                                        .decode("administrator-reset", request_id, &bytes)
                                        .map_err(|e| AuthError::Broker(e.to_string()))?;
                                    let sealed = self
                                        .encode("administrator-reset", request_id, &val)
                                        .map_err(|e| AuthError::Broker(e.to_string()))?;
                                    serde_json::to_value(&sealed)?
                                }
                                "administrator.initialize" => {
                                    use super::super::initialization::InitializationResult;
                                    let mut result: InitializationResult =
                                        serde_json::from_value(result_json.clone())?;
                                    let Some(setup) = result.setup_response.as_deref() else {
                                        continue;
                                    };
                                    if is_sealed_with(setup, &primary_id) {
                                        continue;
                                    }
                                    let val: serde_json::Value = self
                                        .decode("administrator-setup", &result.principal_id, setup)
                                        .map_err(|e| AuthError::Broker(e.to_string()))?;
                                    let sealed = self
                                        .encode("administrator-setup", &result.principal_id, &val)
                                        .map_err(|e| AuthError::Broker(e.to_string()))?;
                                    result.setup_response = Some(sealed);
                                    serde_json::to_value(&result)?
                                }
                                _ => continue,
                            };
                            if sqlx::query(
                                "UPDATE trellis_platform.idempotency_results \
                                 SET result_json = $1 \
                                 WHERE scope_key = $2 AND result_json = $3",
                            )
                            .bind(&updated_value)
                            .bind(scope_key)
                            .bind(result_json)
                            .execute(tx.conn())
                            .await?
                            .rows_affected()
                                > 0
                            {
                                n += 1;
                            }
                        }
                        Ok(n)
                    })
                })
                .await
                .map_err(failure)?;
            report.idempotency_results += count;
        }

        Ok(report)
    }

    pub(crate) fn decode<T: DeserializeOwned>(
        &self,
        kind: &str,
        key: &str,
        sealed: &[u8],
    ) -> Result<T, StorageError> {
        let plain = self.unseal_raw(kind, key, sealed)?;
        serde_json::from_slice(&plain).map_err(failure)
    }

    async fn read<T: DeserializeOwned>(
        &self,
        conn: &mut PgConnection,
        kind: &str,
        key: &str,
    ) -> Result<Option<T>, StorageError> {
        let key = hash(key);
        let sealed: Option<Vec<u8>> = sqlx::query_scalar(
            "SELECT sealed_record FROM trellis_platform.oauth_artifacts \
             WHERE kind = $1 AND lookup_hash = $2",
        )
        .bind(kind)
        .bind(&key)
        .fetch_optional(conn)
        .await
        .map_err(failure)?;
        sealed
            .map(|sealed| self.decode(kind, &key, &sealed))
            .transpose()
    }

    async fn write<T: Serialize>(
        &self,
        conn: &mut PgConnection,
        record: Record<'_, T>,
    ) -> Result<(), StorageError> {
        let key = hash(record.key);
        let sealed = self.encode(record.kind, &key, record.value)?;
        let family = record.family.map(hash);
        if record.kind == "refresh" {
            let family = family
                .as_ref()
                .ok_or_else(|| StorageError::new("refresh family missing"))?;
            let grant = record
                .grant
                .ok_or_else(|| StorageError::new("refresh grant missing"))?;
            let expires = record
                .expires
                .map(seconds)
                .transpose()?
                .ok_or_else(|| StorageError::new("absolute refresh expiry missing"))?;
            // Only the engine's initial refresh artifact establishes the absolute
            // family deadline. Access-token expiry is unrelated, and rotations
            // must never slide the original deadline.
            sqlx::query(
                "INSERT INTO trellis_platform.oauth_families \
                 (family_lookup_hash, tenant_id, oauth_grant_id, expires_at, revision) \
                 SELECT $1, g.tenant_id, g.oauth_grant_id, LEAST($3, g.expires_at, l.expires_at), 1 \
                 FROM trellis_platform.oauth_grants g \
                 JOIN trellis_platform.login_sessions l ON l.login_session_id = g.login_session_id \
                 WHERE g.oauth_grant_id = $2 \
                 ON CONFLICT (family_lookup_hash) DO NOTHING",
            )
            .bind(family)
            .bind(grant)
            .bind(expires)
            .execute(&mut *conn)
            .await
            .map_err(failure)?;
        }
        let expires_at = record.expires.map(seconds).transpose()?.unwrap_or(i64::MAX);
        sqlx::query(
            "INSERT INTO trellis_platform.oauth_artifacts \
             (lookup_hash, kind, client_id, user_code_hash, grant_established_at_ns, \
              family_lookup_hash, oauth_grant_id, sealed_record, expires_at, revision) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, 1) \
             ON CONFLICT (kind, lookup_hash) \
             DO UPDATE SET client_id = EXCLUDED.client_id, \
                 user_code_hash = EXCLUDED.user_code_hash, \
                 grant_established_at_ns = EXCLUDED.grant_established_at_ns, \
                 family_lookup_hash = EXCLUDED.family_lookup_hash, \
                 oauth_grant_id = EXCLUDED.oauth_grant_id, \
                 sealed_record = EXCLUDED.sealed_record, \
                 expires_at = EXCLUDED.expires_at, \
                 revision = trellis_platform.oauth_artifacts.revision + 1",
        )
        .bind(&key)
        .bind(record.kind)
        .bind(record.client)
        .bind(record.user_code)
        .bind(nanos(record.established)?)
        .bind(family)
        .bind(record.grant)
        .bind(&sealed)
        .bind(expires_at)
        .execute(conn)
        .await
        .map_err(failure)?;
        Ok(())
    }

    pub(crate) fn encode<T: Serialize>(
        &self,
        kind: &str,
        key: &str,
        value: &T,
    ) -> Result<Vec<u8>, StorageError> {
        let plaintext = serde_json::to_vec(value).map_err(failure)?;
        self.seal_raw(kind, key, &plaintext)
    }

    async fn take<T: DeserializeOwned + Send>(
        &self,
        kind: &'static str,
        key: &str,
    ) -> Result<Option<T>, StorageError> {
        let key_owned = key.to_owned();
        self.authority
            .transaction("oauth_take_artifact", |tx: &mut PgTx<'_>| {
                let key_owned = key_owned.clone();
                Box::pin(async move {
                    let value = self
                        .read(tx.conn(), kind, &key_owned)
                        .await
                        .map_err(|e| AuthError::Broker(e.to_string()))?;
                    sqlx::query(
                        "DELETE FROM trellis_platform.oauth_artifacts \
                         WHERE kind = $1 AND lookup_hash = $2",
                    )
                    .bind(kind)
                    .bind(hash(&key_owned))
                    .execute(tx.conn())
                    .await?;
                    Ok(value)
                })
            })
            .await
            .map_err(failure)
    }

    async fn revoked(
        &self,
        conn: &mut PgConnection,
        client: &ClientId,
        family: Option<&str>,
        established: SystemTime,
    ) -> Result<bool, StorageError> {
        let family_hash = family.map(hash);
        let is_revoked: bool = sqlx::query_scalar(
            "SELECT EXISTS( \
                SELECT 1 FROM trellis_platform.oauth_barriers \
                WHERE (kind = 'family' AND scope = $1) \
                   OR (kind = 'client' AND scope = $2 AND recorded_at_ns >= $3) \
            ) OR EXISTS( \
                SELECT 1 FROM trellis_platform.oauth_families \
                WHERE family_lookup_hash = $1 \
                  AND (revoked_at IS NOT NULL OR expires_at <= $4) \
            )",
        )
        .bind(family_hash)
        .bind(client.as_str())
        .bind(nanos(established)?)
        .bind(seconds(SystemTime::now())?)
        .fetch_one(conn)
        .await
        .map_err(failure)?;
        Ok(is_revoked)
    }

    async fn access(
        &self,
        conn: &mut PgConnection,
        token: &IssuedToken,
    ) -> Result<(), StorageError> {
        self.write(
            conn,
            Record {
                kind: "token",
                key: &token.access_token,
                value: token,
                client: Some(token.client_id.as_str()),
                grant: token.subject.as_deref(),
                family: token.family_id.as_deref(),
                user_code: None,
                established: token.grant_established_at,
                expires: Some(token.expires_at),
            },
        )
        .await
    }

    async fn refresh(
        &self,
        conn: &mut PgConnection,
        token: &RefreshTokenRecord,
    ) -> Result<(), StorageError> {
        self.write(
            conn,
            Record {
                kind: "refresh",
                key: &token.refresh_token,
                value: token,
                client: Some(token.client_id.as_str()),
                grant: token.subject.as_deref(),
                family: Some(&token.family_id),
                user_code: None,
                established: token.grant_established_at,
                expires: token.expires_at,
            },
        )
        .await
    }

    async fn device(
        &self,
        conn: &mut PgConnection,
        grant: &DeviceGrant,
    ) -> Result<(), StorageError> {
        self.write(
            conn,
            Record {
                kind: "device",
                key: &grant.device_code,
                value: grant,
                client: Some(grant.client_id.as_str()),
                grant: None,
                family: None,
                user_code: Some(hash(&normalize_user_code(&grant.user_code))),
                established: grant.created_at,
                expires: Some(grant.expires_at),
            },
        )
        .await
    }

    async fn code(
        &self,
        conn: &mut PgConnection,
        code: &AuthorizationCodeRecord,
    ) -> Result<(), StorageError> {
        self.write(
            conn,
            Record {
                kind: "code",
                key: &code.code,
                value: code,
                client: Some(code.client_id.as_str()),
                grant: Some(&code.subject),
                family: None,
                user_code: None,
                established: code.issued_at,
                expires: Some(code.expires_at),
            },
        )
        .await
    }

    async fn barrier(
        &self,
        conn: &mut PgConnection,
        kind: &str,
        scope: &str,
        window: RevocationWindow,
    ) -> Result<(), StorageError> {
        if scope.is_empty() {
            return Err(StorageError::new("empty OAuth revocation scope"));
        }
        sqlx::query(
            "INSERT INTO trellis_platform.oauth_barriers (kind, scope, recorded_at_ns, expires_at) \
             VALUES ($1, $2, $3, $4) \
             ON CONFLICT (kind, scope) \
             DO UPDATE SET \
                 recorded_at_ns = GREATEST(trellis_platform.oauth_barriers.recorded_at_ns, EXCLUDED.recorded_at_ns), \
                 expires_at = GREATEST(trellis_platform.oauth_barriers.expires_at, EXCLUDED.expires_at)",
        )
        .bind(kind)
        .bind(scope)
        .bind(nanos(window.recorded_at)?)
        .bind(seconds(window.until)?)
        .execute(conn)
        .await
        .map_err(failure)?;
        Ok(())
    }
}

impl Storage for OAuthStorage {
    async fn get_client(&self, client_id: &ClientId) -> Result<Option<Arc<Client>>, StorageError> {
        // A turned-off Console signs no one in, whatever answers its callback.
        if client_id.as_str() == super::super::CONSOLE_CLIENT_ID
            && self.authority.settings.console_origin.is_none()
        {
            return Ok(None);
        }
        let mut conn = self.authority.pool().acquire().await.map_err(failure)?;
        type RegisteredRow = (String, String, String, serde_json::Value, serde_json::Value);
        let registered: Option<RegisteredRow> = sqlx::query_as(
            "SELECT state, kind, display_name, redirect_uris_json, metadata_json \
             FROM trellis_platform.oauth_clients \
             WHERE client_id = $1",
        )
        .bind(client_id.as_str())
        .fetch_optional(&mut *conn)
        .await
        .map_err(failure)?;
        if let Some((state, kind, name, redirects, metadata)) = registered {
            if state != "active" {
                return Ok(None);
            }
            let mut grants = vec![
                oauth_as::GrantType::AuthorizationCode,
                oauth_as::GrantType::RefreshToken,
            ];
            if kind == "native" {
                grants.push(oauth_as::GrantType::DeviceCode);
            }
            if let Some(configured) = metadata.get("grant_types") {
                grants = configured
                    .as_array()
                    .ok_or_else(|| StorageError::new("invalid registered grant types"))?
                    .iter()
                    .map(|grant| match grant.as_str() {
                        Some("authorization_code") => Ok(oauth_as::GrantType::AuthorizationCode),
                        Some("refresh_token") => Ok(oauth_as::GrantType::RefreshToken),
                        Some("urn:ietf:params:oauth:grant-type:device_code") => {
                            Ok(oauth_as::GrantType::DeviceCode)
                        }
                        _ => Err(StorageError::new("invalid registered grant type")),
                    })
                    .collect::<Result<_, _>>()?;
            }
            // The Console's callback follows the configured origin, so
            // editing `public_origin` or `[console] origin` keeps sign-in
            // working; the address stored at installation would not.
            let redirect_uris = match &self.authority.settings.console_origin {
                Some(origin) if client_id.as_str() == super::super::CONSOLE_CLIENT_ID => {
                    super::super::console_registration(origin)
                        .map_err(failure)?
                        .redirect_uris
                }
                _ => serde_json::from_value(redirects).map_err(failure)?,
            };
            return Ok(Some(Arc::new(Client {
                client_id: client_id.clone(),
                auth: ClientAuth::Public,
                grant_types: grants,
                redirect_uris,
                allowed_scopes: oauth_as::ScopeSet::empty(),
                default_scopes: oauth_as::ScopeSet::empty(),
                name: Some(name),
                registration: None,
            })));
        }
        let now = seconds(SystemTime::now())?;
        let retained: bool = sqlx::query_scalar(
            "SELECT EXISTS( \
                SELECT 1 FROM trellis_platform.cimd_clients c \
                WHERE c.client_id = $1 \
                  AND ( \
                      c.expires_at > $2 \
                      OR EXISTS( \
                          SELECT 1 FROM trellis_platform.oauth_artifacts a \
                          WHERE a.client_id = c.client_id \
                            AND a.kind IN ('authorization', 'upstream', 'device', 'deviceSelection', 'code') \
                            AND a.expires_at > $2 \
                      ) \
                      OR EXISTS( \
                          SELECT 1 FROM trellis_platform.oauth_grants g \
                          JOIN trellis_platform.login_sessions l USING (login_session_id) \
                          WHERE g.client_id = c.client_id \
                            AND g.revoked_at IS NULL AND g.expires_at > $2 \
                            AND l.revoked_at IS NULL AND l.expires_at > $2 \
                      ) \
                  ) \
            )",
        )
        .bind(client_id.as_str())
        .bind(now)
        .fetch_one(&mut *conn)
        .await
        .map_err(failure)?;
        if !retained {
            return Ok(None);
        }
        self.read(&mut conn, "client", client_id.as_str())
            .await
            .map(|client| client.map(Arc::new))
    }

    async fn put_client(&self, _client: Client) -> Result<(), StorageError> {
        Err(StorageError::new(
            "clients are managed by Auth registration or validated CIMD intake",
        ))
    }

    async fn compare_and_swap_client(
        &self,
        _expected: &Client,
        _updated: Client,
    ) -> Result<bool, StorageError> {
        Err(StorageError::new(
            "clients are managed by Auth registration or validated CIMD intake",
        ))
    }

    async fn delete_client(
        &self,
        client_id: &ClientId,
        window: RevocationWindow,
    ) -> Result<bool, StorageError> {
        let client_id_str = client_id.as_str().to_owned();
        self.authority
            .transaction("oauth_delete_client", |tx: &mut PgTx<'_>| {
                let client_id_str = client_id_str.clone();
                Box::pin(async move {
                    let registered: bool = sqlx::query_scalar(
                        "SELECT EXISTS(SELECT 1 FROM trellis_platform.oauth_clients WHERE client_id = $1)",
                    )
                    .bind(&client_id_str)
                    .fetch_one(tx.conn())
                    .await?;
                    if registered {
                        return Err(AuthError::Invalid(
                            "registered clients are managed by the administrative Auth API".into(),
                        ));
                    }
                    self.barrier(tx.conn(), "client", &client_id_str, window)
                        .await
                        .map_err(|e| AuthError::Broker(e.to_string()))?;
                    let existed = self
                        .read::<Client>(tx.conn(), "client", &client_id_str)
                        .await
                        .map_err(|e| AuthError::Broker(e.to_string()))?
                        .is_some();
                    sqlx::query("DELETE FROM trellis_platform.oauth_artifacts WHERE client_id = $1")
                        .bind(&client_id_str)
                        .execute(tx.conn())
                        .await?;
                    sqlx::query("DELETE FROM trellis_platform.cimd_clients WHERE client_id = $1")
                        .bind(&client_id_str)
                        .execute(tx.conn())
                        .await?;
                    tx.mark_clients_changed();
                    Ok(existed)
                })
            })
            .await
            .map_err(failure)
    }

    async fn put_device_grant(&self, grant: DeviceGrant) -> Result<(), StorageError> {
        self.authority
            .transaction("oauth_put_device_grant", |tx: &mut PgTx<'_>| {
                let grant = grant.clone();
                Box::pin(async move {
                    self.device(tx.conn(), &grant)
                        .await
                        .map_err(|e| AuthError::Broker(e.to_string()))
                })
            })
            .await
            .map_err(failure)
    }

    async fn get_device_grant(
        &self,
        device_code: &str,
    ) -> Result<Option<DeviceGrant>, StorageError> {
        let mut conn = self.authority.pool().acquire().await.map_err(failure)?;
        self.read(&mut conn, "device", device_code).await
    }

    async fn find_device_grant_by_user_code(
        &self,
        normalized_user_code: &str,
    ) -> Result<Option<DeviceGrant>, StorageError> {
        let mut conn = self.authority.pool().acquire().await.map_err(failure)?;
        let sealed: Option<(String, Vec<u8>)> = sqlx::query_as(
            "SELECT lookup_hash, sealed_record \
             FROM trellis_platform.oauth_artifacts \
             WHERE kind = 'device' AND user_code_hash = $1",
        )
        .bind(hash(normalized_user_code))
        .fetch_optional(&mut *conn)
        .await
        .map_err(failure)?;
        sealed
            .map(|(key, sealed)| self.decode("device", &key, &sealed))
            .transpose()
    }

    async fn take_device_grant(
        &self,
        device_code: &str,
    ) -> Result<Option<DeviceGrant>, StorageError> {
        self.take("device", device_code).await
    }

    async fn compare_and_swap_device_grant(
        &self,
        expected: &DeviceGrantState,
        updated: DeviceGrant,
    ) -> Result<bool, StorageError> {
        let expected = expected.clone();
        self.authority
            .transaction("oauth_cas_device_grant", |tx: &mut PgTx<'_>| {
                let expected = expected.clone();
                let updated = updated.clone();
                Box::pin(async move {
                    if self
                        .read::<DeviceGrant>(tx.conn(), "device", &updated.device_code)
                        .await
                        .map_err(|e| AuthError::Broker(e.to_string()))?
                        .as_ref()
                        .map(|grant| &grant.state)
                        != Some(&expected)
                    {
                        return Ok(false);
                    }
                    self.device(tx.conn(), &updated)
                        .await
                        .map_err(|e| AuthError::Broker(e.to_string()))?;
                    Ok(true)
                })
            })
            .await
            .map_err(failure)
    }

    async fn put_authorization_code(
        &self,
        code: AuthorizationCodeRecord,
    ) -> Result<(), StorageError> {
        self.authority
            .transaction("oauth_put_authorization_code", |tx: &mut PgTx<'_>| {
                let code = code.clone();
                Box::pin(async move {
                    self.code(tx.conn(), &code)
                        .await
                        .map_err(|e| AuthError::Broker(e.to_string()))
                })
            })
            .await
            .map_err(failure)
    }

    async fn compare_and_swap_authorization_code(
        &self,
        expected: &AuthorizationCodeState,
        updated: AuthorizationCodeRecord,
    ) -> Result<bool, StorageError> {
        let expected = expected.clone();
        self.authority
            .transaction("oauth_cas_authorization_code", |tx: &mut PgTx<'_>| {
                let expected = expected.clone();
                let updated = updated.clone();
                Box::pin(async move {
                    if self
                        .read::<AuthorizationCodeRecord>(tx.conn(), "code", &updated.code)
                        .await
                        .map_err(|e| AuthError::Broker(e.to_string()))?
                        .as_ref()
                        .map(|code| &code.state)
                        != Some(&expected)
                    {
                        return Ok(false);
                    }
                    self.code(tx.conn(), &updated)
                        .await
                        .map_err(|e| AuthError::Broker(e.to_string()))?;
                    Ok(true)
                })
            })
            .await
            .map_err(failure)
    }

    async fn take_authorization_code(
        &self,
        code: &str,
    ) -> Result<Option<AuthorizationCodeRecord>, StorageError> {
        self.take("code", code).await
    }

    async fn put_token(&self, token: IssuedToken) -> Result<WriteOutcome, StorageError> {
        self.authority
            .transaction("oauth_put_token", |tx: &mut PgTx<'_>| {
                let token = token.clone();
                Box::pin(async move {
                    if self
                        .revoked(
                            tx.conn(),
                            &token.client_id,
                            token.family_id.as_deref(),
                            token.grant_established_at,
                        )
                        .await
                        .map_err(|e| AuthError::Broker(e.to_string()))?
                    {
                        return Ok(WriteOutcome::RefusedRevoked);
                    }
                    self.access(tx.conn(), &token)
                        .await
                        .map_err(|e| AuthError::Broker(e.to_string()))?;
                    Ok(WriteOutcome::Applied)
                })
            })
            .await
            .map_err(failure)
    }

    async fn get_token(&self, token: &str) -> Result<Option<Arc<IssuedToken>>, StorageError> {
        let mut conn = self.authority.pool().acquire().await.map_err(failure)?;
        self.read(&mut conn, "token", token)
            .await
            .map(|record| record.map(Arc::new))
    }

    async fn delete_token(&self, token: &str) -> Result<(), StorageError> {
        self.take::<IssuedToken>("token", token).await.map(|_| ())
    }

    async fn put_refresh_token(
        &self,
        token: RefreshTokenRecord,
    ) -> Result<WriteOutcome, StorageError> {
        self.authority
            .transaction("oauth_put_refresh_token", |tx: &mut PgTx<'_>| {
                let token = token.clone();
                Box::pin(async move {
                    if self
                        .revoked(
                            tx.conn(),
                            &token.client_id,
                            Some(&token.family_id),
                            token.grant_established_at,
                        )
                        .await
                        .map_err(|e| AuthError::Broker(e.to_string()))?
                    {
                        return Ok(WriteOutcome::RefusedRevoked);
                    }
                    self.refresh(tx.conn(), &token)
                        .await
                        .map_err(|e| AuthError::Broker(e.to_string()))?;
                    Ok(WriteOutcome::Applied)
                })
            })
            .await
            .map_err(failure)
    }

    async fn get_refresh_token(
        &self,
        token: &str,
    ) -> Result<Option<Arc<RefreshTokenRecord>>, StorageError> {
        let mut conn = self.authority.pool().acquire().await.map_err(failure)?;
        self.read(&mut conn, "refresh", token)
            .await
            .map(|record| record.map(Arc::new))
    }

    async fn rotate_refresh_token(
        &self,
        expected: &RefreshTokenRecord,
        spent: &RefreshTokenRecord,
        access: &IssuedToken,
        next: Option<&RefreshTokenRecord>,
    ) -> Result<bool, StorageError> {
        let expected = expected.clone();
        let spent = spent.clone();
        let access = access.clone();
        let next = next.cloned();
        self.authority
            .transaction("oauth_rotate_refresh_token", |tx: &mut PgTx<'_>| {
                let expected = expected.clone();
                let spent = spent.clone();
                let access = access.clone();
                let next = next.clone();
                Box::pin(async move {
                    if self
                        .read::<RefreshTokenRecord>(tx.conn(), "refresh", &expected.refresh_token)
                        .await
                        .map_err(|e| AuthError::Broker(e.to_string()))?
                        .as_ref()
                        != Some(&expected)
                        || self
                            .revoked(
                                tx.conn(),
                                &expected.client_id,
                                Some(&expected.family_id),
                                expected.grant_established_at,
                            )
                            .await
                            .map_err(|e| AuthError::Broker(e.to_string()))?
                    {
                        return Ok(false);
                    }
                    self.refresh(tx.conn(), &spent)
                        .await
                        .map_err(|e| AuthError::Broker(e.to_string()))?;
                    self.access(tx.conn(), &access)
                        .await
                        .map_err(|e| AuthError::Broker(e.to_string()))?;
                    if let Some(ref next) = next {
                        self.refresh(tx.conn(), next)
                            .await
                            .map_err(|e| AuthError::Broker(e.to_string()))?;
                    }
                    Ok(true)
                })
            })
            .await
            .map_err(failure)
    }

    async fn take_refresh_token(
        &self,
        token: &str,
    ) -> Result<Option<RefreshTokenRecord>, StorageError> {
        self.take("refresh", token).await
    }

    async fn revoke_token_family(
        &self,
        family_id: &str,
        window: RevocationWindow,
    ) -> Result<u64, StorageError> {
        let family_id_owned = family_id.to_owned();
        self.authority
            .transaction("oauth_revoke_token_family", |tx: &mut PgTx<'_>| {
                let family_id_owned = family_id_owned.clone();
                Box::pin(async move {
                    let family = hash(&family_id_owned);
                    self.barrier(tx.conn(), "family", &family, window)
                        .await
                        .map_err(|e| AuthError::Broker(e.to_string()))?;
                    let grant: Option<String> = sqlx::query_scalar(
                        "SELECT oauth_grant_id FROM trellis_platform.oauth_families \
                         WHERE family_lookup_hash = $1",
                    )
                    .bind(&family)
                    .fetch_optional(tx.conn())
                    .await?;
                    let now = seconds(window.recorded_at)
                        .map_err(|e| AuthError::Broker(e.to_string()))?;
                    sqlx::query(
                        "UPDATE trellis_platform.oauth_families \
                         SET revoked_at = COALESCE(revoked_at, $2), revision = revision + 1 \
                         WHERE family_lookup_hash = $1 AND revoked_at IS NULL",
                    )
                    .bind(&family)
                    .bind(now)
                    .execute(tx.conn())
                    .await?;
                    if let Some(grant) = grant {
                        enqueue_scope(
                            tx,
                            self.authority.tenant_id(),
                            &EnforcementScope::Grant(grant),
                            now,
                        )
                        .await?;
                    }
                    let count = sqlx::query(
                        "DELETE FROM trellis_platform.oauth_artifacts WHERE family_lookup_hash = $1",
                    )
                    .bind(&family)
                    .execute(tx.conn())
                    .await?
                    .rows_affected();
                    Ok(count)
                })
            })
            .await
            .map_err(failure)
    }

    async fn claim_replay_id(
        &self,
        replay_id: &str,
        expires_at: SystemTime,
    ) -> Result<bool, StorageError> {
        let now = SystemTime::now();
        let now_secs = seconds(now)?;
        let replay_id_owned = replay_id.to_owned();
        self.authority
            .transaction("oauth_claim_replay_id", |tx: &mut PgTx<'_>| {
                let replay_id_owned = replay_id_owned.clone();
                Box::pin(async move {
                    let key = hash(&replay_id_owned);
                    sqlx::query(
                        "DELETE FROM trellis_platform.oauth_artifacts \
                         WHERE kind = 'dpopReplay' AND lookup_hash = $1 AND expires_at <= $2",
                    )
                    .bind(&key)
                    .bind(now_secs)
                    .execute(tx.conn())
                    .await?;
                    let present: bool = sqlx::query_scalar(
                        "SELECT EXISTS( \
                            SELECT 1 FROM trellis_platform.oauth_artifacts \
                            WHERE kind = 'dpopReplay' AND lookup_hash = $1 \
                        )",
                    )
                    .bind(&key)
                    .fetch_one(tx.conn())
                    .await?;
                    if present {
                        return Ok(false);
                    }
                    self.write(
                        tx.conn(),
                        Record {
                            kind: "dpopReplay",
                            key: &replay_id_owned,
                            value: &(),
                            client: None,
                            grant: None,
                            family: None,
                            user_code: None,
                            established: now,
                            expires: Some(expires_at),
                        },
                    )
                    .await
                    .map_err(|e| AuthError::Broker(e.to_string()))?;
                    Ok(true)
                })
            })
            .await
            .map_err(failure)
    }

    async fn sweep_expired(&self, now: SystemTime) -> Result<u64, StorageError> {
        let now_secs = seconds(now)?;
        self.authority
            .transaction("oauth_sweep_expired", |tx: &mut PgTx<'_>| {
                Box::pin(async move {
                    let records = self
                        .cleanup_expired_in(&mut *tx, now_secs)
                        .await
                        .map_err(|e| AuthError::Broker(e.to_string()))?;
                    let barriers = sqlx::query(
                        "DELETE FROM trellis_platform.oauth_barriers WHERE expires_at <= $1",
                    )
                    .bind(now_secs)
                    .execute(tx.conn())
                    .await?
                    .rows_affected() as usize;
                    Ok((records + barriers) as u64)
                })
            })
            .await
            .map_err(failure)
    }
}

/// Rotate the installation's `oauth_storage_key` in `secrets.toml` and re-seal
/// all encrypted PostgreSQL records across all `trellis_platform.*` tables in
/// bounded batches. When `reseal_only` is `true`, `secrets.toml` is left
/// untouched and all encrypted rows are re-sealed under the current primary key
/// in `secrets.toml` (supporting `--reseal-only` in multi-replica deployments).
pub async fn rotate_oauth_storage_key(
    config: &crate::config::RuntimeConfig,
    explicit_new_key: Option<&str>,
    reseal_only: bool,
) -> Result<ResealReport, crate::RuntimeError> {
    let secrets_path = config
        .secrets_path
        .clone()
        .ok_or_else(|| crate::RuntimeError::Platform("RuntimeConfig has no secrets_path".into()))?;
    let mut secrets = crate::config::Secrets::load(&secrets_path)?;
    let old_key_str = secrets.oauth_storage_key.clone().ok_or_else(|| {
        crate::RuntimeError::Platform("secrets.toml has no oauth_storage_key".into())
    })?;
    let decode_key = |raw: &str| -> Result<[u8; 32], crate::RuntimeError> {
        let bytes = URL_SAFE_NO_PAD.decode(raw).map_err(|e| {
            crate::RuntimeError::Platform(format!("invalid oauth_storage_key: {e}"))
        })?;
        bytes
            .try_into()
            .map_err(|_| crate::RuntimeError::Platform("oauth_storage_key must be 32 bytes".into()))
    };
    let old_key = decode_key(&old_key_str)?;
    let mut previous_keys = Vec::new();
    for prev in &secrets.previous_oauth_storage_keys {
        previous_keys.push(decode_key(prev)?);
    }

    let write_secrets = |s: &crate::config::Secrets| -> Result<(), crate::RuntimeError> {
        use std::io::Write as _;
        #[cfg(unix)]
        let existing_meta = std::fs::metadata(&secrets_path).ok();
        let tmp = secrets_path.with_extension("toml.tmp");
        {
            let mut file = std::fs::File::create(&tmp)
                .map_err(|e| crate::RuntimeError::Platform(format!("create secrets.toml: {e}")))?;
            file.write_all(s.to_toml().as_bytes())
                .and_then(|_| file.sync_all())
                .map_err(|e| crate::RuntimeError::Platform(format!("write secrets.toml: {e}")))?;
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::{MetadataExt as _, PermissionsExt as _};
            let mode = existing_meta
                .as_ref()
                .map(|m| m.permissions().mode() & 0o777)
                .unwrap_or(0o600);
            std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(mode))
                .map_err(|e| crate::RuntimeError::Platform(format!("chmod secrets.toml: {e}")))?;
            if let Some(meta) = existing_meta.as_ref() {
                let tmp_meta = std::fs::metadata(&tmp).map_err(|e| {
                    let _ = std::fs::remove_file(&tmp);
                    crate::RuntimeError::Platform(format!("stat secrets.toml.tmp: {e}"))
                })?;
                if tmp_meta.uid() != meta.uid() || tmp_meta.gid() != meta.gid() {
                    if let Err(e) =
                        std::os::unix::fs::chown(&tmp, Some(meta.uid()), Some(meta.gid()))
                    {
                        let _ = std::fs::remove_file(&tmp);
                        return Err(crate::RuntimeError::Platform(format!(
                            "preserve ownership on secrets.toml ({}:{}): {e}",
                            meta.uid(),
                            meta.gid()
                        )));
                    }
                }
            }
        }
        std::fs::rename(&tmp, &secrets_path)
            .map_err(|e| crate::RuntimeError::Platform(format!("replace secrets.toml: {e}")))?;
        if let Some(parent) = secrets_path.parent() {
            if let Ok(dir) = std::fs::File::open(parent) {
                let _ = dir.sync_all();
            }
        }
        Ok(())
    };

    let active_key = if reseal_only {
        old_key
    } else {
        previous_keys.insert(0, old_key);
        let (new_key, new_key_str) = match explicit_new_key {
            Some(raw) => (decode_key(raw)?, raw.to_owned()),
            None => {
                let mut bytes = [0u8; 32];
                getrandom::fill(&mut bytes).map_err(|e| {
                    crate::RuntimeError::Platform(format!("generate oauth_storage_key: {e}"))
                })?;
                let encoded = URL_SAFE_NO_PAD.encode(bytes);
                (bytes, encoded)
            }
        };
        // 1. Persist new primary + old key in previous_oauth_storage_keys first so
        // any concurrent reader or crash recovery can decrypt both old and new blobs
        // and live writers switch to the new primary key before sealing new rows.
        secrets.oauth_storage_key = Some(new_key_str);
        if !secrets.previous_oauth_storage_keys.contains(&old_key_str) {
            secrets.previous_oauth_storage_keys.push(old_key_str);
        }
        write_secrets(&secrets)?;
        new_key
    };

    // 2. Connect to platform PostgreSQL and re-seal all encrypted tables in batches,
    // then run convergence passes so any row written concurrently is also re-sealed.
    let mut effective = config.clone();
    effective.secrets = secrets.clone();
    effective.secrets.oauth_storage_key = Some(URL_SAFE_NO_PAD.encode(active_key));
    effective.secrets.previous_oauth_storage_keys = previous_keys
        .iter()
        .map(|k| URL_SAFE_NO_PAD.encode(k))
        .collect();
    let auth_cfg = effective
        .auth
        .get_or_insert_with(|| crate::config::AuthConfig {
            avatar: None,
            instance_id: None,
            authorization: None,
            administration: Default::default(),
        });
    if auth_cfg.instance_id.is_none() {
        auth_cfg.instance_id = secrets.instance_id.clone();
    }
    if auth_cfg.authorization.is_none() {
        auth_cfg.authorization = Some(crate::config::AuthorizationConfig {
            context_lifetime_seconds: 300,
            allowed_clock_skew_seconds: 30,
            oauth_admission_lifetime_seconds: 300,
            issuer_activation_delay_seconds: 60,
        });
    }
    let pool = crate::storage::connect(&effective)
        .await
        .map_err(|e| crate::supervisor::RuntimeError::Platform(e.to_string()))?;
    let keys = crate::platform::callout_keys(&effective)?;
    let authority =
        Arc::new(PostgresAuthorizationStore::open(pool, &effective, keys.target_account()).await?);
    let storage = OAuthStorage::with_previous_keys(authority, &active_key, &previous_keys)
        .map_err(|e| crate::RuntimeError::Platform(e.to_string()))?;
    let mut report = storage
        .reseal_all_tables()
        .await
        .map_err(|e| crate::RuntimeError::Platform(e.to_string()))?;
    for _ in 0..3 {
        let extra = storage
            .reseal_all_tables()
            .await
            .map_err(|e| crate::RuntimeError::Platform(e.to_string()))?;
        let changed = extra.total();
        report.add_assign(extra);
        if changed == 0 {
            break;
        }
    }

    if reseal_only {
        return Ok(report);
    }

    // 3. Verify zero non-primary-key rows remain across all encrypted tables
    //    and retire `previous_oauth_storage_keys` in `secrets.toml`.
    let primary_id = storage
        .primary_key_id()
        .map_err(|e| crate::RuntimeError::Platform(e.to_string()))?;
    let mut still_old = 0usize;
    let pool = storage.authority.pool();
    for sql in [
        "SELECT sealed_record FROM trellis_platform.oauth_artifacts",
        "SELECT sealed_client_secret FROM trellis_platform.oidc_providers WHERE sealed_client_secret IS NOT NULL",
        "SELECT sealed_secret FROM trellis_platform.package_registries WHERE sealed_secret IS NOT NULL",
        "SELECT sealed_secrets FROM trellis_platform.config_revisions WHERE sealed_secrets IS NOT NULL",
        "SELECT sealed_nats_account_seed FROM trellis_platform.tenants WHERE sealed_nats_account_seed IS NOT NULL",
        "SELECT sealed_nats_signing_seed FROM trellis_platform.tenants WHERE sealed_nats_signing_seed IS NOT NULL",
        "SELECT sealed_nats_user_creds FROM trellis_platform.tenants WHERE sealed_nats_user_creds IS NOT NULL",
        "SELECT sealed_dpop_nonce_secret FROM trellis_platform.installation WHERE sealed_dpop_nonce_secret IS NOT NULL",
        "SELECT sealed_ca_private_key FROM trellis_platform.installation WHERE sealed_ca_private_key IS NOT NULL",
        "SELECT sealed_leaf_private_key FROM trellis_platform.installation WHERE sealed_leaf_private_key IS NOT NULL",
        "SELECT sealed_private_seed FROM trellis_platform.authorization_issuers WHERE sealed_private_seed IS NOT NULL",
        "SELECT sealed_delivery_token FROM trellis_platform.account_flows WHERE sealed_delivery_token IS NOT NULL",
        "SELECT sealed_key FROM trellis_platform.service_export_spools",
    ] {
        let rows: Vec<(Vec<u8>,)> = sqlx::query_as(sql)
            .fetch_all(pool)
            .await
            .map_err(|e| crate::RuntimeError::Platform(e.to_string()))?;
        for (bytes,) in rows {
            if !is_sealed_with(&bytes, &primary_id) {
                still_old += 1;
            }
        }
    }
    let idemp_rows: Vec<(String, serde_json::Value)> = sqlx::query_as(
        "SELECT purpose, result_json FROM trellis_platform.idempotency_results \
         WHERE purpose IN ( \
             'rpc.users.passwordReset.create', \
             'rpc.users.identityLink.create', \
             'rpc.device.provision', \
             'administrator.initialize', \
             'administrator.reset' \
         )",
    )
    .fetch_all(pool)
    .await
    .map_err(|e| crate::RuntimeError::Platform(e.to_string()))?;
    for (purpose, result_json) in idemp_rows {
        let is_current = if purpose == "administrator.initialize" {
            serde_json::from_value::<super::super::initialization::InitializationResult>(
                result_json,
            )
            .ok()
            .is_some_and(|result| {
                result
                    .setup_response
                    .as_deref()
                    .is_none_or(|b| is_sealed_with(b, &primary_id))
            })
        } else {
            serde_json::from_value::<Vec<u8>>(result_json)
                .ok()
                .is_some_and(|b| is_sealed_with(&b, &primary_id))
        };
        if !is_current {
            still_old += 1;
        }
    }
    if still_old > 0 {
        return Err(crate::RuntimeError::Platform(format!(
            "cannot retire previous_oauth_storage_keys while {still_old} rows are still sealed under an old key"
        )));
    }
    secrets.previous_oauth_storage_keys.clear();
    write_secrets(&secrets)?;

    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::super::portal::{ConsentRequest, PortalAuthorization};
    use super::*;
    use oauth_as::{
        authorization::AuthorizationRequest,
        cimd::{CimdPolicy, ClientIdUrl, ValidatedClientIdDocument},
        jwt::EcdsaP256Key,
    };

    async fn test_authority(
        account: &str,
    ) -> (
        trellis_local_postgres::test_harness::TestPostgres,
        Arc<PostgresAuthorizationStore>,
    ) {
        let pg = trellis_local_postgres::test_harness::TestPostgres::new().await;
        let migrator = sqlx::migrate!("./migrations/platform");
        trellis_runtime_support::postgres::run_schema_migrator(
            pg.pool(),
            "trellis_platform",
            &migrator,
        )
        .await
        .expect("migrate trellis_platform");
        let authority = Arc::new(
            PostgresAuthorizationStore::from_pool(
                pg.pool().clone(),
                ed25519_dalek::SigningKey::from_bytes(&[21; 32]),
                super::super::super::postgres::AuthSettings {
                    avatar_external_fetch_enabled: true,
                    administration: Default::default(),
                    instance_id: trellis_protocol::model::IdKind::Installation.generate(),
                    account: account.into(),
                    oauth_issuer: "https://auth.example".into(),
                    console_origin: Some("https://trellis.example".into()),
                    nats_sentinel: None,
                    authority_lifetime_seconds: 300,
                    clock_skew_seconds: 30,
                    oauth_admission_lifetime_seconds: 300,
                    issuer_activation_delay_seconds: 60,
                    login_lifetime_seconds: 86400,
                    enforcement_page_size: 128,
                    jetstream_replicas: 1,
                },
            )
            .await
            .unwrap(),
        );
        (pg, authority)
    }

    #[tokio::test]
    async fn live_consent_transactions_pin_client_capacity_until_their_own_expiry() {
        let (_pg, authority) = test_authority("cimd-retention").await;
        let now = seconds(SystemTime::now()).unwrap();
        let guest = authority.create_portal_session(now).await.unwrap();
        let engine =
            super::super::OAuthEngine::new(OAuthStorage::new(authority, &[17; 32]).unwrap())
                .await
                .unwrap();
        let key = EcdsaP256Key::generate("pending-cimd");
        let document = |client_id: &str, name: &str| {
            let metadata = serde_json::json!({
                "client_id": client_id,
                "application_type": "native",
                "client_name": name,
                "redirect_uris": ["http://127.0.0.1:9123/callback"],
                "token_endpoint_auth_method": "none",
                "grant_types": ["authorization_code", "refresh_token"],
                "response_types": ["code"]
            });
            let body = serde_json::to_vec(&metadata).unwrap();
            let mut policy = CimdPolicy::new();
            policy.redirect_uris_same_origin = false;
            let identity = ClientIdUrl::parse(client_id, &policy).unwrap();
            super::super::ClientDocument {
                document: ValidatedClientIdDocument::validate(&identity, &body, &policy).unwrap(),
                revision: URL_SAFE_NO_PAD.encode(Sha256::digest(&body)),
                metadata,
                kind: "native".into(),
                observed_at: SystemTime::now(),
            }
        };
        let mut transactions = Vec::new();
        let mut clients = Vec::new();
        for _ in 0..128 {
            let client_id = format!(
                "https://{}.example/client.json",
                ulid::Ulid::generate().to_string().to_ascii_lowercase()
            );
            engine
                .server
                .store()
                .install_client_document(&document(&client_id, "Reviewed client"))
                .await
                .unwrap();
            let pairs = vec![
                ("response_type".into(), "code".into()),
                ("client_id".into(), client_id.clone()),
                (
                    "redirect_uri".into(),
                    "http://127.0.0.1:9123/callback".into(),
                ),
                (
                    "code_challenge".into(),
                    URL_SAFE_NO_PAD.encode(Sha256::digest(
                        b"abcdefghijklmnopqrstuvwxyz0123456789ABCDEFG",
                    )),
                ),
                ("code_challenge_method".into(), "S256".into()),
                ("dpop_jkt".into(), key.public_jwk().thumbprint()),
                (
                    "authorization_details".into(),
                    serde_json::json!([
                        {"type": "trellis_capabilities", "required": [], "optional": []}
                    ])
                    .to_string(),
                ),
            ];
            let request = AuthorizationRequest::from_pairs(
                pairs
                    .iter()
                    .map(|(key, value): &(String, String)| (key.as_str(), value.as_str())),
            );
            engine
                .server
                .validate_authorization_request(&request)
                .await
                .unwrap();
            let transaction = trellis_protocol::model::IdKind::OauthTransaction.generate();
            engine
                .server
                .store()
                .store_authorization(
                    &transaction,
                    &PortalAuthorization {
                        session_id: guest.session_id.clone(),
                        request: ConsentRequest::Authorization(pairs),
                        public_jwk: serde_json::to_value(key.public_jwk()).unwrap(),
                        expires_at: now + 600,
                        presentation: None,
                        selected_tenant_id: None,
                    },
                    Some(&client_id),
                )
                .await
                .unwrap();
            transactions.push(transaction);
            clients.push(ClientId::new(client_id));
        }
        engine
            .server
            .store()
            .cleanup_expired(now + 301)
            .await
            .unwrap();
        for (transaction, client) in transactions.iter().zip(&clients) {
            assert!(engine
                .server
                .store()
                .authorization(transaction, &guest.session_id, now + 301)
                .await
                .is_ok());
            assert!(engine
                .server
                .store()
                .get_client(client)
                .await
                .unwrap()
                .is_some());
        }
        assert!(matches!(
            engine
                .server
                .store()
                .install_client_document(&document(clients[0].as_str(), "Changed client"))
                .await,
            Err(AuthError::Conflict(_))
        ));
        let overflow = format!(
            "https://{}.example/client.json",
            ulid::Ulid::generate().to_string().to_ascii_lowercase()
        );
        assert!(matches!(
            engine
                .server
                .store()
                .install_client_document(&document(&overflow, "Overflow client"))
                .await,
            Err(AuthError::ResourceLimit)
        ));
        engine
            .server
            .store()
            .sweep_expired(UNIX_EPOCH + std::time::Duration::from_secs((now + 601) as u64))
            .await
            .unwrap();
        for (transaction, client) in transactions.iter().zip(&clients) {
            assert!(engine
                .server
                .store()
                .authorization(transaction, &guest.session_id, now + 601)
                .await
                .is_err());
            assert!(engine
                .server
                .store()
                .get_client(client)
                .await
                .unwrap()
                .is_none());
        }
        engine
            .server
            .store()
            .install_client_document(&document(&overflow, "Fresh client"))
            .await
            .unwrap();
        assert!(engine
            .server
            .store()
            .get_client(&ClientId::new(overflow))
            .await
            .unwrap()
            .is_some());
    }

    #[tokio::test]
    async fn reseal_all_tables_migrates_legacy_unprefixed_blobs_and_retires_old_key() {
        let (_pg, authority) = test_authority("reseal-test").await;
        let old_key = [0x11u8; 32];
        let new_key = [0x22u8; 32];

        // Manually write a legacy blob (without `keyId`) into `oauth_artifacts`.
        let old_less_safe = LessSafeKey::new(UnboundKey::new(&AES_256_GCM, &old_key).unwrap());
        let lookup_hash = hash("legacy-artifact-1");
        let aad = format!("code:{lookup_hash}");
        let nonce_bytes = [0x33u8; 12];
        let mut plaintext =
            serde_json::to_vec(&serde_json::json!({ "secret": "v0100-data" })).unwrap();
        old_less_safe
            .seal_in_place_append_tag(
                Nonce::assume_unique_for_key(nonce_bytes),
                Aad::from(aad.as_bytes()),
                &mut plaintext,
            )
            .unwrap();
        let legacy_sealed = serde_json::to_vec(&serde_json::json!({
            "nonce": URL_SAFE_NO_PAD.encode(nonce_bytes),
            "ciphertext": URL_SAFE_NO_PAD.encode(plaintext),
        }))
        .unwrap();
        sqlx::query(
            "INSERT INTO trellis_platform.oauth_artifacts \
             (kind, lookup_hash, sealed_record, revision, expires_at) \
             VALUES ('code', $1, $2, 1, 9999999999)",
        )
        .bind(&lookup_hash)
        .bind(&legacy_sealed)
        .execute(authority.pool())
        .await
        .unwrap();

        // Also seed a tenant with old-key sealed NATS account material.
        let old_storage = OAuthStorage::new(authority.clone(), &old_key).unwrap();
        let old_tenant_seed = old_storage
            .encode("tenantNatsAccount", "krishi-dev", &"SA_OLD_TEST_SEED")
            .unwrap();
        sqlx::query(
            "INSERT INTO trellis_platform.tenants \
             (tenant_id, kind, state, title, description, nats_account_public_key, \
              sealed_nats_account_seed, quotas_json, revision, created_at, updated_at) \
             VALUES ('krishi-dev', 'workspace', 'active', 'Krishi Dev', '', 'A_TEST', \
              $1, '{}'::jsonb, 1, 1000, 1000)",
        )
        .bind(&old_tenant_seed)
        .execute(authority.pool())
        .await
        .unwrap();

        // Open with new primary + old previous key and re-seal all tables.
        let rotating =
            OAuthStorage::with_previous_keys(authority.clone(), &new_key, &[old_key]).unwrap();
        let report = rotating.reseal_all_tables().await.unwrap();
        assert_eq!(report.oauth_artifacts, 1);
        assert_eq!(report.tenants, 1);

        // Reopen with ONLY the new key (old key completely retired) and verify decryption.
        let retired = OAuthStorage::open(authority.clone(), &new_key)
            .await
            .unwrap();
        let sealed_after: Vec<u8> = sqlx::query_scalar(
            "SELECT sealed_record FROM trellis_platform.oauth_artifacts \
             WHERE kind = 'code' AND lookup_hash = $1",
        )
        .bind(&lookup_hash)
        .fetch_one(authority.pool())
        .await
        .unwrap();
        let decoded: serde_json::Value =
            retired.decode("code", &lookup_hash, &sealed_after).unwrap();
        assert_eq!(decoded, serde_json::json!({ "secret": "v0100-data" }));
    }
}
