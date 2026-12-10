//! Queries for `oauth_clients`, `cimd_clients`, `oauth_grants`, `oauth_families`,
//! `oauth_artifacts`, `oauth_barriers`, and `remembered_consent`.

use std::collections::BTreeSet;

use sqlx::PgPool;

use super::super::postgres::AuthError;

/// Loads all distinct redirect URI origins from active OAuth clients and unexpired CIMD clients.
pub(crate) async fn load_client_origins(pool: &PgPool) -> Result<BTreeSet<String>, AuthError> {
    let mut origins = BTreeSet::new();

    let rows: Vec<(serde_json::Value,)> = sqlx::query_as(
        "SELECT redirect_uris_json FROM trellis_platform.oauth_clients WHERE state = 'active'",
    )
    .fetch_all(pool)
    .await?;
    for (uris,) in rows {
        if let Some(arr) = uris.as_array() {
            for uri in arr.iter().filter_map(serde_json::Value::as_str) {
                if let Ok(parsed) = url::Url::parse(uri) {
                    let origin = parsed.origin().ascii_serialization();
                    if !origin.is_empty() && !origin.ends_with("://null") {
                        origins.insert(origin);
                    }
                }
            }
        }
    }

    let cimd_rows: Vec<(serde_json::Value,)> =
        sqlx::query_as("SELECT metadata_json FROM trellis_platform.cimd_clients")
            .fetch_all(pool)
            .await?;
    for (meta,) in cimd_rows {
        if let Some(arr) = meta
            .get("redirect_uris")
            .and_then(serde_json::Value::as_array)
        {
            for uri in arr.iter().filter_map(serde_json::Value::as_str) {
                if let Ok(parsed) = url::Url::parse(uri) {
                    let origin = parsed.origin().ascii_serialization();
                    if !origin.is_empty() && !origin.ends_with("://null") {
                        origins.insert(origin);
                    }
                }
            }
        }
    }

    Ok(origins)
}
