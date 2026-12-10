//! Queries for `trellis_platform.installation`, `authorization_issuers`, and `issuer_rotations`.

use sqlx::PgConnection;

use super::super::postgres::AuthError;

/// Returns the `(key_id, sealed_private_seed)` of the currently active issuer, if any.
pub(crate) async fn current_active_issuer_seed(
    conn: &mut PgConnection,
) -> Result<Option<(String, Option<Vec<u8>>)>, AuthError> {
    let row: Option<(String, Option<Vec<u8>>)> = sqlx::query_as(
        "SELECT key_id, sealed_private_seed \
         FROM trellis_platform.authorization_issuers \
         WHERE is_current = TRUE AND state = 'active' AND revoked_at IS NULL",
    )
    .fetch_optional(conn)
    .await?;
    Ok(row)
}

/// Returns whether any row in `authorization_issuers` has `is_current = TRUE`.
pub(crate) async fn has_current_issuer(conn: &mut PgConnection) -> Result<bool, AuthError> {
    let exists: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM trellis_platform.authorization_issuers WHERE is_current = TRUE)",
    )
    .fetch_one(conn)
    .await?;
    Ok(exists)
}

/// Counts all rows in `authorization_issuers`.
pub(crate) async fn count_issuers(conn: &mut PgConnection) -> Result<i64, AuthError> {
    let count: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM trellis_platform.authorization_issuers")
            .fetch_one(conn)
            .await?;
    Ok(count)
}

/// Inserts the initial active issuer key from `secrets.toml` (no `sealed_private_seed` needed).
pub(crate) async fn insert_initial_issuer(
    conn: &mut PgConnection,
    key_id: &str,
    public_key: &str,
    now: i64,
) -> Result<(), AuthError> {
    sqlx::query(
        "INSERT INTO trellis_platform.authorization_issuers \
         (key_id, public_key, is_current, state, activated_at, maximum_acceptance_deadline, created_at) \
         VALUES ($1, $2, TRUE, 'active', $3, $3, $3)",
    )
    .bind(key_id)
    .bind(public_key)
    .bind(now)
    .execute(conn)
    .await?;
    Ok(())
}

/// Checks whether `(key_id, public_key)` is the active current issuer and returns its rotation
/// sequence.
pub(crate) async fn runtime_trust_state(
    conn: &mut PgConnection,
    tenant_id: &str,
    key_id: &str,
    public_key: &str,
    instance_id: &str,
    account: &str,
) -> Result<(bool, u64), AuthError> {
    let (is_current, sequence): (bool, i64) = sqlx::query_as(
        "SELECT \
            EXISTS( \
                SELECT 1 FROM trellis_platform.authorization_issuers \
                WHERE key_id = $1 AND public_key = $2 \
                  AND is_current = TRUE AND state = 'active' AND revoked_at IS NULL \
            ), \
            COALESCE(( \
                SELECT sequence FROM trellis_platform.issuer_rotations \
                WHERE tenant_id = $3 AND next_key_id = $1 \
                  AND trellis_instance_id = $4 AND transport_audience = $5 \
            ), 0)",
    )
    .bind(key_id)
    .bind(public_key)
    .bind(tenant_id)
    .bind(instance_id)
    .bind(account)
    .fetch_one(conn)
    .await?;
    Ok((is_current, u64::try_from(sequence).unwrap_or(0)))
}

/// Reads the sealed DPoP nonce HMAC secret from `trellis_platform.installation`.
pub(crate) async fn load_sealed_dpop_nonce_secret(
    conn: &mut PgConnection,
) -> Result<Option<Vec<u8>>, AuthError> {
    let secret: Option<Vec<u8>> = sqlx::query_scalar(
        "SELECT sealed_dpop_nonce_secret FROM trellis_platform.installation WHERE id = 1",
    )
    .fetch_optional(conn)
    .await?
    .flatten();
    Ok(secret)
}

/// Atomically sets `sealed_dpop_nonce_secret` if not already populated and returns the winning
/// value.
pub(crate) async fn ensure_sealed_dpop_nonce_secret(
    conn: &mut PgConnection,
    candidate_sealed: &[u8],
) -> Result<Vec<u8>, AuthError> {
    let secret: Vec<u8> = sqlx::query_scalar(
        "UPDATE trellis_platform.installation \
         SET sealed_dpop_nonce_secret = COALESCE(sealed_dpop_nonce_secret, $1) \
         WHERE id = 1 \
         RETURNING sealed_dpop_nonce_secret",
    )
    .bind(candidate_sealed)
    .fetch_one(conn)
    .await?;
    Ok(secret)
}

/// Shared generated installation TLS material stored in `trellis_platform.installation`.
#[derive(Clone, Debug)]
pub(crate) struct StoredGeneratedTls {
    pub(crate) ca_certificate_pem: String,
    pub(crate) sealed_ca_private_key: Vec<u8>,
    pub(crate) leaf_certificate_pem: String,
    pub(crate) sealed_leaf_private_key: Vec<u8>,
    pub(crate) tls_hosts_json: serde_json::Value,
    pub(crate) tls_leaf_not_after: i64,
    pub(crate) tls_ca_not_after: i64,
    pub(crate) tls_revision: i64,
}

/// Loads generated installation TLS material from `trellis_platform.installation`, if populated.
pub(crate) async fn load_generated_tls(
    conn: &mut PgConnection,
) -> Result<Option<StoredGeneratedTls>, AuthError> {
    type GeneratedTlsRow = (
        Option<String>,
        Option<Vec<u8>>,
        Option<String>,
        Option<Vec<u8>>,
        Option<serde_json::Value>,
        Option<i64>,
        Option<i64>,
        i64,
    );
    let row: Option<GeneratedTlsRow> = sqlx::query_as(
        "SELECT ca_certificate_pem, sealed_ca_private_key, leaf_certificate_pem, \
                sealed_leaf_private_key, tls_hosts_json, tls_leaf_not_after, \
                tls_ca_not_after, tls_revision \
         FROM trellis_platform.installation WHERE id = 1",
    )
    .fetch_optional(conn)
    .await?;

    let Some((
        Some(ca_certificate_pem),
        Some(sealed_ca_private_key),
        Some(leaf_certificate_pem),
        Some(sealed_leaf_private_key),
        Some(tls_hosts_json),
        Some(tls_leaf_not_after),
        Some(tls_ca_not_after),
        tls_revision,
    )) = row
    else {
        return Ok(None);
    };

    Ok(Some(StoredGeneratedTls {
        ca_certificate_pem,
        sealed_ca_private_key,
        leaf_certificate_pem,
        sealed_leaf_private_key,
        tls_hosts_json,
        tls_leaf_not_after,
        tls_ca_not_after,
        tls_revision,
    }))
}

/// Stores or replaces generated installation TLS material under an advisory transaction lock.
pub(crate) async fn store_generated_tls(
    conn: &mut PgConnection,
    tls: &StoredGeneratedTls,
    now: i64,
) -> Result<i64, AuthError> {
    let rev: i64 = sqlx::query_scalar(
        "UPDATE trellis_platform.installation \
         SET ca_certificate_pem = $1, \
             sealed_ca_private_key = $2, \
             leaf_certificate_pem = $3, \
             sealed_leaf_private_key = $4, \
             tls_hosts_json = $5, \
             tls_leaf_not_after = $6, \
             tls_ca_not_after = $7, \
             tls_revision = tls_revision + 1, \
             tls_updated_at = $8 \
         WHERE id = 1 \
         RETURNING tls_revision",
    )
    .bind(&tls.ca_certificate_pem)
    .bind(&tls.sealed_ca_private_key)
    .bind(&tls.leaf_certificate_pem)
    .bind(&tls.sealed_leaf_private_key)
    .bind(&tls.tls_hosts_json)
    .bind(tls.tls_leaf_not_after)
    .bind(tls.tls_ca_not_after)
    .bind(now)
    .fetch_one(conn)
    .await?;
    Ok(rev)
}
