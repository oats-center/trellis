//! Queries for `idempotency_results`, `enforcement_work`, and `post_commit_actions`.

use sqlx::PgConnection;

use super::super::postgres::AuthError;

/// Looks up a previously recorded idempotent mutation result.
pub(crate) async fn find_idempotency_result(
    conn: &mut PgConnection,
    tenant_id: &str,
    purpose: &str,
    signer_id: &str,
    request_id: &str,
) -> Result<Option<(String, serde_json::Value)>, AuthError> {
    let row: Option<(String, serde_json::Value)> = sqlx::query_as(
        "SELECT request_digest, result_json \
         FROM trellis_platform.idempotency_results \
         WHERE tenant_id = $1 AND purpose = $2 AND signer_id = $3 AND request_id = $4",
    )
    .bind(tenant_id)
    .bind(purpose)
    .bind(signer_id)
    .bind(request_id)
    .fetch_optional(conn)
    .await?;
    Ok(row)
}

/// Inserts a committed idempotent mutation result.
#[expect(clippy::too_many_arguments)]
pub(crate) async fn insert_idempotency_result(
    conn: &mut PgConnection,
    scope_key: &str,
    tenant_id: &str,
    purpose: &str,
    signer_id: &str,
    request_id: &str,
    request_digest: &str,
    result_json: &serde_json::Value,
    created_at: i64,
    expires_at: i64,
) -> Result<(), AuthError> {
    sqlx::query(
        "INSERT INTO trellis_platform.idempotency_results \
         (scope_key, tenant_id, purpose, signer_id, request_id, request_digest, result_json, created_at, expires_at) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)",
    )
    .bind(scope_key)
    .bind(tenant_id)
    .bind(purpose)
    .bind(signer_id)
    .bind(request_id)
    .bind(request_digest)
    .bind(result_json)
    .bind(created_at)
    .bind(expires_at)
    .execute(conn)
    .await?;
    Ok(())
}
