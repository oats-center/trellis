//! Request records in `trellis_webhooks.*` on the shared PostgreSQL 18+ database.

use std::collections::BTreeMap;

use serde::Serialize;
use sqlx::PgPool;

use super::verify::KeyMatch;

/// The record of one request, as the API shows it.
#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Attempt {
    pub(crate) attempt_id: String,
    pub(crate) service: String,
    pub(crate) endpoint: String,
    pub(crate) received_at: String,
    pub(crate) client_address: String,
    pub(crate) method: String,
    pub(crate) body_size: String,
    pub(crate) body_sha256: String,
    pub(crate) outcome: String,
    pub(crate) reason: Option<String>,
    pub(crate) matched_key: Option<String>,
    pub(crate) verdict: Option<String>,
    pub(crate) status: Option<u32>,
    pub(crate) delivery_id: Option<String>,
    pub(crate) stored: bool,
    #[serde(skip)]
    pub(crate) stream_sequence: Option<u64>,
}

/// What became of a request, written when its outcome is known.
#[derive(Clone, Debug, Default)]
pub(crate) struct Outcome {
    pub(crate) outcome: &'static str,
    pub(crate) reason: Option<String>,
    pub(crate) matched_key: Option<&'static str>,
    pub(crate) verdict: Option<String>,
    pub(crate) status: Option<u16>,
    pub(crate) delivery_id: Option<String>,
    /// The request's verifiers reached a verdict on it. A request refused
    /// before verification, or still waiting for it, has not.
    pub(crate) reached_verification: bool,
}

/// A new record's fixed facts.
pub(crate) struct NewAttempt<'a> {
    pub(crate) attempt_id: &'a str,
    pub(crate) deployment_id: &'a str,
    pub(crate) endpoint: &'a str,
    pub(crate) received_at_ms: i64,
    pub(crate) client_address: &'a str,
    pub(crate) method: &'a str,
    pub(crate) body_size: usize,
    pub(crate) body_sha256: &'a str,
}

/// How long a deployment keeps stored requests waiting for verification,
/// and request records.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Retention {
    pub(crate) intake_ms: u64,
    pub(crate) records_ms: u64,
}

impl Default for Retention {
    fn default() -> Self {
        Self {
            intake_ms: 7 * 86_400_000,
            records_ms: 30 * 86_400_000,
        }
    }
}

/// Tenant-scoped PostgreSQL store for webhook attempt records (`trellis_webhooks.*`).
#[derive(Clone, Debug)]
pub(crate) struct Records {
    pool: PgPool,
    tenant_id: String,
}

/// Backend-neutral async repository seam for webhook intake records.
pub(crate) trait WebhookRecordsRepository: Send + Sync {
    /// Persist a newly received webhook attempt and its initial outcome.
    fn insert_attempt<'a>(
        &'a self,
        attempt: NewAttempt<'a>,
        outcome: Outcome,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<()>> + Send + 'a>>;

    /// Record the outcome of an existing webhook attempt.
    fn set_attempt_outcome<'a>(
        &'a self,
        attempt_id: &'a str,
        outcome: Outcome,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<()>> + Send + 'a>>;

    /// Look up one webhook attempt by ID.
    fn get_attempt<'a>(
        &'a self,
        attempt_id: &'a str,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Option<Attempt>>> + Send + 'a>>;

    /// Count attempts currently awaiting verification/processing.
    fn pending_attempts(
        &self,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<u64>> + Send + '_>>;
}

impl WebhookRecordsRepository for Records {
    fn insert_attempt<'a>(
        &'a self,
        attempt: NewAttempt<'a>,
        outcome: Outcome,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<()>> + Send + 'a>> {
        Box::pin(self.insert(attempt, outcome))
    }

    fn set_attempt_outcome<'a>(
        &'a self,
        attempt_id: &'a str,
        outcome: Outcome,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<()>> + Send + 'a>> {
        Box::pin(self.set_outcome(attempt_id, outcome))
    }

    fn get_attempt<'a>(
        &'a self,
        attempt_id: &'a str,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Option<Attempt>>> + Send + 'a>>
    {
        Box::pin(self.get(attempt_id))
    }

    fn pending_attempts(
        &self,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<u64>> + Send + '_>> {
        Box::pin(self.pending())
    }
}

type Result<T> = std::result::Result<T, sqlx::Error>;

fn now_ms() -> i64 {
    super::now_ms()
}

struct AttemptRow {
    attempt_id: String,
    deployment_id: String,
    endpoint: String,
    received_at: i64,
    client_address: String,
    method: String,
    body_size: i64,
    body_sha256: String,
    outcome: String,
    reason: Option<String>,
    matched_key: Option<String>,
    verdict: Option<String>,
    status: Option<i32>,
    delivery_id: Option<String>,
    stream_sequence: Option<i64>,
}

impl From<AttemptRow> for Attempt {
    fn from(row: AttemptRow) -> Self {
        Self {
            attempt_id: row.attempt_id,
            service: row.deployment_id,
            endpoint: row.endpoint,
            received_at: super::rfc3339(row.received_at),
            client_address: row.client_address,
            method: row.method,
            body_size: row.body_size.to_string(),
            body_sha256: row.body_sha256,
            outcome: row.outcome,
            reason: row.reason,
            matched_key: row.matched_key,
            verdict: row.verdict,
            status: row.status.and_then(|value| u32::try_from(value).ok()),
            delivery_id: row.delivery_id,
            stored: row.stream_sequence.is_some(),
            stream_sequence: row
                .stream_sequence
                .and_then(|value| u64::try_from(value).ok()),
        }
    }
}

impl Records {
    /// Creates a tenant-scoped webhook records store backed by `pool`.
    #[must_use]
    pub(crate) fn new(pool: PgPool, tenant_id: impl Into<String>) -> Self {
        Self {
            pool,
            tenant_id: tenant_id.into(),
        }
    }

    /// Returns a clone of this store scoped to `tenant_id`, sharing the same `PgPool`.
    #[cfg(test)]
    #[must_use]
    pub(crate) fn for_tenant(&self, tenant_id: impl Into<String>) -> Self {
        Self {
            pool: self.pool.clone(),
            tenant_id: tenant_id.into(),
        }
    }

    pub(crate) async fn insert(&self, attempt: NewAttempt<'_>, outcome: Outcome) -> Result<()> {
        let body_size = i64::try_from(attempt.body_size).unwrap_or(i64::MAX);
        let status = outcome.status.map(i32::from);
        sqlx::query!(
            r#"
            INSERT INTO trellis_webhooks.webhook_attempts (
                tenant_id, attempt_id, deployment_id, endpoint, received_at,
                client_address, method, body_size, body_sha256, outcome, reason,
                matched_key, verdict, status, delivery_id, reached_verification, updated_at
            ) VALUES (
                $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17
            )
            ON CONFLICT (tenant_id, attempt_id) DO NOTHING
            "#,
            &self.tenant_id,
            attempt.attempt_id,
            attempt.deployment_id,
            attempt.endpoint,
            attempt.received_at_ms,
            attempt.client_address,
            attempt.method,
            body_size,
            attempt.body_sha256,
            outcome.outcome,
            outcome.reason.as_deref(),
            outcome.matched_key,
            outcome.verdict.as_deref(),
            status,
            outcome.delivery_id.as_deref(),
            outcome.reached_verification,
            now_ms(),
        )
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub(crate) async fn set_outcome(&self, attempt_id: &str, outcome: Outcome) -> Result<()> {
        let status = outcome.status.map(i32::from);
        sqlx::query!(
            r#"
            UPDATE trellis_webhooks.webhook_attempts
            SET outcome = $3,
                reason = $4,
                matched_key = $5,
                verdict = $6,
                status = COALESCE($7, status),
                delivery_id = $8,
                reached_verification = $9,
                claimed_until = NULL,
                updated_at = $10
            WHERE tenant_id = $1 AND attempt_id = $2
            "#,
            &self.tenant_id,
            attempt_id,
            outcome.outcome,
            outcome.reason.as_deref(),
            outcome.matched_key,
            outcome.verdict.as_deref(),
            status,
            outcome.delivery_id.as_deref(),
            outcome.reached_verification,
            now_ms(),
        )
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub(crate) async fn set_stream_sequence(&self, attempt_id: &str, sequence: u64) -> Result<()> {
        sqlx::query!(
            r#"
            UPDATE trellis_webhooks.webhook_attempts
            SET stream_sequence = $3
            WHERE tenant_id = $1 AND attempt_id = $2
            "#,
            &self.tenant_id,
            attempt_id,
            i64::try_from(sequence).unwrap_or(i64::MAX),
        )
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Atomically claims up to `limit` pending attempts whose claim fence is
    /// absent or expired (`claimed_until IS NULL OR claimed_until <= now_ms`),
    /// using `FOR UPDATE SKIP LOCKED` so concurrent active-active replicas
    /// never claim the same attempt twice.
    #[cfg(test)]
    pub(crate) async fn claim_pending(
        &self,
        now_ms: i64,
        lease_ms: i64,
        limit: u32,
    ) -> Result<Vec<Attempt>> {
        let claimed_until = now_ms.saturating_add(lease_ms);
        let rows = sqlx::query_as!(
            AttemptRow,
            r#"
            WITH claimed AS (
                SELECT attempt_id
                FROM trellis_webhooks.webhook_attempts
                WHERE tenant_id = $1
                  AND outcome = 'pending'
                  AND (claimed_until IS NULL OR claimed_until <= $2)
                ORDER BY received_at ASC, attempt_id ASC
                LIMIT $4
                FOR UPDATE SKIP LOCKED
            )
            UPDATE trellis_webhooks.webhook_attempts AS a
            SET claimed_until = $3,
                updated_at = $2
            FROM claimed
            WHERE a.tenant_id = $1
              AND a.attempt_id = claimed.attempt_id
            RETURNING
                a.attempt_id,
                a.deployment_id,
                a.endpoint,
                a.received_at,
                a.client_address,
                a.method,
                a.body_size,
                a.body_sha256,
                a.outcome,
                a.reason,
                a.matched_key,
                a.verdict,
                a.status,
                a.delivery_id,
                a.stream_sequence
            "#,
            &self.tenant_id,
            now_ms,
            claimed_until,
            i64::from(limit),
        )
        .fetch_all(&self.pool)
        .await?;
        Ok(rows.into_iter().map(Attempt::from).collect())
    }

    /// Atomically claims a specific pending attempt by ID using
    /// `FOR UPDATE SKIP LOCKED`. Returns `true` if this replica acquired the
    /// claim, or `false` if another replica holds an active claim or the
    /// attempt is no longer pending.
    pub(crate) async fn try_claim_attempt(
        &self,
        attempt_id: &str,
        now_ms: i64,
        lease_ms: i64,
    ) -> Result<bool> {
        let claimed_until = now_ms.saturating_add(lease_ms);
        let claimed = sqlx::query_scalar!(
            r#"
            WITH claimed AS (
                SELECT attempt_id
                FROM trellis_webhooks.webhook_attempts
                WHERE tenant_id = $1
                  AND attempt_id = $2
                  AND outcome = 'pending'
                  AND (claimed_until IS NULL OR claimed_until <= $3)
                FOR UPDATE SKIP LOCKED
            )
            UPDATE trellis_webhooks.webhook_attempts AS a
            SET claimed_until = $4,
                updated_at = $3
            FROM claimed
            WHERE a.tenant_id = $1
              AND a.attempt_id = claimed.attempt_id
            RETURNING a.attempt_id
            "#,
            &self.tenant_id,
            attempt_id,
            now_ms,
            claimed_until,
        )
        .fetch_optional(&self.pool)
        .await?;
        Ok(claimed.is_some())
    }

    pub(crate) async fn get(&self, attempt_id: &str) -> Result<Option<Attempt>> {
        let row = sqlx::query_as!(
            AttemptRow,
            r#"
            SELECT
                attempt_id,
                deployment_id,
                endpoint,
                received_at,
                client_address,
                method,
                body_size,
                body_sha256,
                outcome,
                reason,
                matched_key,
                verdict,
                status,
                delivery_id,
                stream_sequence
            FROM trellis_webhooks.webhook_attempts
            WHERE tenant_id = $1 AND attempt_id = $2
            "#,
            &self.tenant_id,
            attempt_id,
        )
        .fetch_optional(&self.pool)
        .await?;
        Ok(row.map(Attempt::from))
    }

    pub(crate) async fn query(
        &self,
        deployment_id: &str,
        endpoint: Option<String>,
        outcome: Option<String>,
        since_ms: Option<i64>,
        before: Option<String>,
        limit: u32,
    ) -> Result<Vec<Attempt>> {
        let rows = sqlx::query_as!(
            AttemptRow,
            r#"
            SELECT
                attempt_id,
                deployment_id,
                endpoint,
                received_at,
                client_address,
                method,
                body_size,
                body_sha256,
                outcome,
                reason,
                matched_key,
                verdict,
                status,
                delivery_id,
                stream_sequence
            FROM trellis_webhooks.webhook_attempts
            WHERE tenant_id = $1
              AND deployment_id = $2
              AND ($3::TEXT IS NULL OR endpoint = $3)
              AND ($4::TEXT IS NULL OR outcome = $4)
              AND ($5::BIGINT IS NULL OR received_at >= $5)
              AND ($6::TEXT IS NULL OR attempt_id < $6)
            ORDER BY attempt_id DESC
            LIMIT $7
            "#,
            &self.tenant_id,
            deployment_id,
            endpoint.as_deref(),
            outcome.as_deref(),
            since_ms,
            before.as_deref(),
            i64::from(limit),
        )
        .fetch_all(&self.pool)
        .await?;
        Ok(rows.into_iter().map(Attempt::from).collect())
    }

    /// Requests per outcome received since `since_ms`.
    pub(crate) async fn counts(
        &self,
        deployment_id: &str,
        endpoint: &str,
        since_ms: i64,
    ) -> Result<Vec<(String, u64)>> {
        let rows = sqlx::query!(
            r#"
            SELECT outcome, COUNT(*) AS "count!"
            FROM trellis_webhooks.webhook_attempts
            WHERE tenant_id = $1
              AND deployment_id = $2
              AND endpoint = $3
              AND received_at >= $4
            GROUP BY outcome
            ORDER BY outcome
            "#,
            &self.tenant_id,
            deployment_id,
            endpoint,
            since_ms,
        )
        .fetch_all(&self.pool)
        .await?;
        Ok(rows
            .into_iter()
            .map(|row| {
                (
                    row.outcome,
                    u64::try_from(row.count.max(0)).unwrap_or_default(),
                )
            })
            .collect())
    }

    /// The outcome and reason of the newest request received since
    /// `since_ms` whose verifiers reached a verdict on it. A request refused
    /// before verification, such as one over the size limit, is not one.
    pub(crate) async fn latest_verdict(
        &self,
        deployment_id: &str,
        endpoint: &str,
        since_ms: i64,
    ) -> Result<Option<(String, Option<String>)>> {
        let row = sqlx::query!(
            r#"
            SELECT outcome, reason
            FROM trellis_webhooks.webhook_attempts
            WHERE tenant_id = $1
              AND deployment_id = $2
              AND endpoint = $3
              AND received_at >= $4
              AND reached_verification = TRUE
            ORDER BY attempt_id DESC
            LIMIT 1
            "#,
            &self.tenant_id,
            deployment_id,
            endpoint,
            since_ms,
        )
        .fetch_optional(&self.pool)
        .await?;
        Ok(row.map(|row| (row.outcome, row.reason)))
    }

    /// Note that a request to `endpoint` received at `matched_at_ms` matched
    /// the `key` value of secret `field`, counted toward the field's
    /// `generation`.
    pub(crate) async fn note_match(
        &self,
        deployment_id: &str,
        endpoint: &str,
        field: &str,
        generation: i64,
        key: KeyMatch,
        matched_at_ms: i64,
    ) -> Result<()> {
        sqlx::query!(
            r#"
            INSERT INTO trellis_webhooks.webhook_secret_matches (
                tenant_id, deployment_id, endpoint, field, generation, matched_key, matched_at
            ) VALUES ($1, $2, $3, $4, $5, $6, $7)
            ON CONFLICT (tenant_id, deployment_id, endpoint, field, generation, matched_key)
            DO UPDATE SET matched_at = GREATEST(
                trellis_webhooks.webhook_secret_matches.matched_at,
                EXCLUDED.matched_at
            )
            "#,
            &self.tenant_id,
            deployment_id,
            endpoint,
            field,
            generation,
            key.as_str(),
            matched_at_ms,
        )
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// When a request to `endpoint` last matched each value of its secrets,
    /// by field, generation, and `current` or `previous`.
    pub(crate) async fn matches(
        &self,
        deployment_id: &str,
        endpoint: &str,
    ) -> Result<BTreeMap<(String, i64, String), i64>> {
        let rows = sqlx::query!(
            r#"
            SELECT field, generation, matched_key, matched_at
            FROM trellis_webhooks.webhook_secret_matches
            WHERE tenant_id = $1 AND deployment_id = $2 AND endpoint = $3
            "#,
            &self.tenant_id,
            deployment_id,
            endpoint,
        )
        .fetch_all(&self.pool)
        .await?;
        Ok(rows
            .into_iter()
            .map(|row| ((row.field, row.generation, row.matched_key), row.matched_at))
            .collect())
    }

    /// For every deployment with records, whether or not it still has an
    /// endpoint: pending records older than its intake retention left the
    /// stream unverified, and records older than its record retention go. A
    /// deployment missing from `retention` uses the Trellis defaults.
    pub(crate) async fn sweep(
        &self,
        now_ms: i64,
        retention: BTreeMap<String, Retention>,
    ) -> Result<()> {
        let before =
            |retention: u64| now_ms.saturating_sub(i64::try_from(retention).unwrap_or(i64::MAX));
        let deployments = sqlx::query_scalar!(
            r#"
            SELECT DISTINCT deployment_id
            FROM trellis_webhooks.webhook_attempts
            WHERE tenant_id = $1
            "#,
            &self.tenant_id,
        )
        .fetch_all(&self.pool)
        .await?;
        for deployment_id in deployments {
            let kept = retention.get(&deployment_id).copied().unwrap_or_default();
            sqlx::query!(
                r#"
                UPDATE trellis_webhooks.webhook_attempts
                SET outcome = 'expired',
                    stream_sequence = NULL,
                    claimed_until = NULL,
                    updated_at = $4
                WHERE tenant_id = $1
                  AND deployment_id = $2
                  AND outcome = 'pending'
                  AND received_at < $3
                "#,
                &self.tenant_id,
                &deployment_id,
                before(kept.intake_ms),
                now_ms,
            )
            .execute(&self.pool)
            .await?;
            sqlx::query!(
                r#"
                DELETE FROM trellis_webhooks.webhook_attempts
                WHERE tenant_id = $1
                  AND deployment_id = $2
                  AND received_at < $3
                "#,
                &self.tenant_id,
                &deployment_id,
                before(kept.records_ms),
            )
            .execute(&self.pool)
            .await?;
        }
        Ok(())
    }

    /// Removed deployments' intake streams are gone: their requests still
    /// waiting for verification expire, and no record points into a stream.
    /// Records already updated stay as they are.
    pub(crate) async fn streams_deleted(&self, deployments: Vec<String>) -> Result<()> {
        if deployments.is_empty() {
            return Ok(());
        }
        let now = now_ms();
        for deployment_id in &deployments {
            sqlx::query!(
                r#"
                UPDATE trellis_webhooks.webhook_attempts
                SET outcome = 'expired',
                    claimed_until = NULL,
                    updated_at = $3
                WHERE tenant_id = $1
                  AND deployment_id = $2
                  AND outcome = 'pending'
                "#,
                &self.tenant_id,
                deployment_id,
                now,
            )
            .execute(&self.pool)
            .await?;
            sqlx::query!(
                r#"
                UPDATE trellis_webhooks.webhook_attempts
                SET stream_sequence = NULL
                WHERE tenant_id = $1
                  AND deployment_id = $2
                  AND stream_sequence IS NOT NULL
                "#,
                &self.tenant_id,
                deployment_id,
            )
            .execute(&self.pool)
            .await?;
        }
        Ok(())
    }

    /// Requests still waiting for verification, for the pending gauge.
    pub(crate) async fn pending(&self) -> Result<u64> {
        let count = sqlx::query_scalar!(
            r#"
            SELECT COUNT(*) AS "count!"
            FROM trellis_webhooks.webhook_attempts
            WHERE tenant_id = $1 AND outcome = 'pending'
            "#,
            &self.tenant_id,
        )
        .fetch_one(&self.pool)
        .await?;
        Ok(u64::try_from(count.max(0)).unwrap_or_default())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use trellis_local_postgres::test_harness::TestPostgres;

    use super::{NewAttempt, Outcome, Records, Retention};

    const DAY: i64 = 86_400_000;

    async fn test_records(tenant_id: &str) -> (TestPostgres, Records) {
        let pg = TestPostgres::new().await;
        crate::storage::migrate_webhooks(pg.pool())
            .await
            .expect("migrated webhooks schema");
        let records = Records::new(pg.pool().clone(), tenant_id);
        (pg, records)
    }

    async fn record(
        records: &Records,
        id: &str,
        deployment: &str,
        age: i64,
        outcome: &'static str,
    ) {
        records
            .insert(
                NewAttempt {
                    attempt_id: id,
                    deployment_id: deployment,
                    endpoint: "signed",
                    received_at_ms: super::now_ms() - age,
                    client_address: "127.0.0.1",
                    method: "POST",
                    body_size: 2,
                    body_sha256: "",
                },
                Outcome {
                    outcome,
                    ..Outcome::default()
                },
            )
            .await
            .expect("record inserted");
    }

    async fn outcome(records: &Records, id: &str) -> Option<String> {
        records
            .get(id)
            .await
            .expect("record read")
            .map(|attempt| attempt.outcome)
    }

    #[tokio::test]
    async fn records_expire_for_deployments_without_endpoints_and_isolate_tenants() {
        let (_pg, records) = test_records("tenant-a").await;
        let other = records.for_tenant("tenant-b");

        // A deployment whose last endpoint is gone keeps the Trellis defaults.
        record(
            &records,
            "WA01JA0000000000000000000001",
            "gone",
            31 * DAY,
            "accepted",
        )
        .await;
        record(
            &records,
            "WA01JA0000000000000000000002",
            "gone",
            8 * DAY,
            "pending",
        )
        .await;
        record(
            &records,
            "WA01JA0000000000000000000003",
            "gone",
            DAY,
            "accepted",
        )
        .await;
        // A deployment that chose a longer record retention keeps it.
        record(
            &records,
            "WA01JA0000000000000000000004",
            "kept",
            31 * DAY,
            "accepted",
        )
        .await;
        // One that chose a shorter one loses records sooner.
        record(
            &records,
            "WA01JA0000000000000000000005",
            "short",
            2 * 3_600_000,
            "accepted",
        )
        .await;
        // A record in another tenant with the same attempt ID stays isolated.
        record(
            &other,
            "WA01JA0000000000000000000001",
            "gone",
            DAY,
            "pending",
        )
        .await;

        let retention = BTreeMap::from([
            (
                "kept".to_owned(),
                Retention {
                    records_ms: 365 * 86_400_000,
                    ..Retention::default()
                },
            ),
            (
                "short".to_owned(),
                Retention {
                    records_ms: 3_600_000,
                    ..Retention::default()
                },
            ),
        ]);
        records
            .sweep(super::now_ms(), retention)
            .await
            .expect("swept");

        assert_eq!(
            outcome(&records, "WA01JA0000000000000000000001").await,
            None
        );
        assert_eq!(
            outcome(&records, "WA01JA0000000000000000000002")
                .await
                .as_deref(),
            Some("expired")
        );
        assert_eq!(
            outcome(&records, "WA01JA0000000000000000000003")
                .await
                .as_deref(),
            Some("accepted")
        );
        assert_eq!(
            outcome(&records, "WA01JA0000000000000000000004")
                .await
                .as_deref(),
            Some("accepted")
        );
        assert_eq!(
            outcome(&records, "WA01JA0000000000000000000005").await,
            None
        );
        assert_eq!(
            outcome(&other, "WA01JA0000000000000000000001")
                .await
                .as_deref(),
            Some("pending")
        );
    }

    #[tokio::test]
    async fn two_pool_race_claims_pending_attempts_without_duplicates() {
        let (pg, records) = test_records("tenant-ha").await;
        let base_now = 1_767_225_600_000_i64;
        let expected_ids: BTreeSet<String> = (0..12)
            .map(|i| format!("WA01JB00000000000000000000{i:02}"))
            .collect();
        for (i, id) in expected_ids.iter().enumerate() {
            records
                .insert(
                    NewAttempt {
                        attempt_id: id,
                        deployment_id: "dep.default",
                        endpoint: "signed",
                        received_at_ms: base_now + i as i64,
                        client_address: "127.0.0.1",
                        method: "POST",
                        body_size: 4,
                        body_sha256: "abc",
                    },
                    Outcome {
                        outcome: "pending",
                        ..Outcome::default()
                    },
                )
                .await
                .expect("seed pending attempt");
        }

        let race = pg.two_pool_race().await;
        let rec_a = Records::new(race.pool_a.clone(), "tenant-ha");
        let rec_b = Records::new(race.pool_b.clone(), "tenant-ha");
        let barrier_a = race.barrier.clone();
        let barrier_b = race.barrier.clone();

        let task_a = tokio::spawn(async move {
            barrier_a.wait().await;
            let mut claimed = Vec::new();
            loop {
                let batch = rec_a
                    .claim_pending(base_now + 100, 60_000, 2)
                    .await
                    .expect("pool A claim");
                if batch.is_empty() {
                    break;
                }
                claimed.extend(batch.into_iter().map(|a| a.attempt_id));
            }
            claimed
        });
        let task_b = tokio::spawn(async move {
            barrier_b.wait().await;
            let mut claimed = Vec::new();
            loop {
                let batch = rec_b
                    .claim_pending(base_now + 100, 60_000, 2)
                    .await
                    .expect("pool B claim");
                if batch.is_empty() {
                    break;
                }
                claimed.extend(batch.into_iter().map(|a| a.attempt_id));
            }
            claimed
        });

        let claimed_a = task_a.await.expect("pool A finished");
        let claimed_b = task_b.await.expect("pool B finished");
        let set_a: BTreeSet<String> = claimed_a.iter().cloned().collect();
        let set_b: BTreeSet<String> = claimed_b.iter().cloned().collect();
        assert_eq!(set_a.len(), claimed_a.len(), "pool A must not duplicate");
        assert_eq!(set_b.len(), claimed_b.len(), "pool B must not duplicate");
        assert!(
            set_a.is_disjoint(&set_b),
            "pools must never claim the same pending attempt"
        );
        let union: BTreeSet<String> = set_a.union(&set_b).cloned().collect();
        assert_eq!(union, expected_ids);

        // Once the lease expires, a single attempt race still grants the claim to exactly one pool.
        let single_id = "WA01JB0000000000000000000000";
        let race_single = pg.two_pool_race().await;
        let single_a = Records::new(race_single.pool_a, "tenant-ha");
        let single_b = Records::new(race_single.pool_b, "tenant-ha");
        let b1 = race_single.barrier.clone();
        let b2 = race_single.barrier.clone();
        let (won_a, won_b) = tokio::join!(
            async move {
                b1.wait().await;
                single_a
                    .try_claim_attempt(single_id, base_now + 70_000, 60_000)
                    .await
                    .expect("pool A single claim")
            },
            async move {
                b2.wait().await;
                single_b
                    .try_claim_attempt(single_id, base_now + 70_000, 60_000)
                    .await
                    .expect("pool B single claim")
            }
        );
        assert_ne!(
            won_a, won_b,
            "exactly one replica must win the expired-lease claim"
        );
    }
}
