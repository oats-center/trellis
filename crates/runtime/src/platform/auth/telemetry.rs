//! Read-only projections of Auth's durable outbox and resource lifecycle.

use super::postgres::{AuthError, PostgresAuthorizationStore};

/// One consistent snapshot; queued, retrying, and claimed effects remain pending
/// until their production completion transaction removes them.
#[derive(Debug)]
pub(crate) struct AuthorizationTelemetrySnapshot {
    pub(crate) post_commit_pending: u64,
    pub(crate) post_commit_oldest_age_seconds: f64,
    pub(crate) resources: Vec<(String, String, u64)>,
}

impl PostgresAuthorizationStore {
    /// Sample committed state without taking a writer reservation or consulting
    /// the broker. `now` and the persisted creation timestamps are Unix seconds.
    pub(crate) async fn telemetry_snapshot(
        &self,
        now: i64,
    ) -> Result<AuthorizationTelemetrySnapshot, AuthError> {
        if now < 0 {
            return Err(AuthError::Invalid("invalid snapshot time".into()));
        }
        let mut conn = self.pool().acquire().await?;
        let (post_commit_pending, oldest): (i64, Option<i64>) = sqlx::query_as(
            "SELECT count(*)::BIGINT, min(created_at) \
             FROM trellis_platform.post_commit_actions \
             WHERE failed_at IS NULL",
        )
        .fetch_one(&mut *conn)
        .await?;
        let rows: Vec<(String, String, i64)> = sqlx::query_as(
            "SELECT kind, state, count(*)::BIGINT \
             FROM trellis_platform.resources \
             GROUP BY kind, state \
             ORDER BY kind, state",
        )
        .fetch_all(&mut *conn)
        .await?;
        let resources = rows
            .into_iter()
            .map(|(kind, state, count)| (kind, state, u64::try_from(count).unwrap_or(0)))
            .collect();
        Ok(AuthorizationTelemetrySnapshot {
            post_commit_pending: u64::try_from(post_commit_pending).unwrap_or(0),
            post_commit_oldest_age_seconds: oldest
                .map_or(0.0, |created| now.saturating_sub(created).max(0) as f64),
            resources,
        })
    }
}
