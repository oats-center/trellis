//! Queries for `trellis_platform.security_audit` and `security_audit_archives`.

use sqlx::PgConnection;

use super::super::postgres::AuthError;

/// Inserts a security audit log entry (carrying `tenant_id` for #270).
#[expect(clippy::too_many_arguments)]
pub(crate) async fn insert_audit_entry(
    conn: &mut PgConnection,
    audit_id: &str,
    tenant_id: Option<&str>,
    actor_principal_id: Option<&str>,
    kind: &str,
    target_id: &str,
    data_json: &serde_json::Value,
    created_at: i64,
) -> Result<(), AuthError> {
    sqlx::query(
        "INSERT INTO trellis_platform.security_audit \
         (audit_id, tenant_id, actor_principal_id, kind, target_id, data_json, created_at) \
         VALUES ($1, $2, $3, $4, $5, $6, $7)",
    )
    .bind(audit_id)
    .bind(tenant_id)
    .bind(actor_principal_id)
    .bind(kind)
    .bind(target_id)
    .bind(data_json)
    .bind(created_at)
    .execute(conn)
    .await?;
    Ok(())
}
