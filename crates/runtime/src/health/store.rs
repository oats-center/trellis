use serde::{de::DeserializeOwned, Serialize};
use serde_json::Value;
use sqlx::{PgPool, Postgres, Transaction};
use thiserror::Error;
use time::format_description::well_known::Rfc3339;
use time::OffsetDateTime;
use trellis_runtime_apis::__types::trellis::HealthHeartbeatSample;
use trellis_runtime_apis::types::{
    HealthStatusChangedEvent, HealthStatusChangedEventHeader, HealthStatusChangedEventParticipant,
};
use trellis_runtime_support::postgres::classify_sqlx_error;
use trellis_runtime_support::Failure;

const METRIC_BUCKET_NS: i64 = 5 * 60 * 1_000_000_000;

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct HeartbeatIdentity {
    pub(crate) session_key: String,
    pub(crate) participant_kind: String,
    pub(crate) contract_id: String,
    pub(crate) contract_digest: String,
    pub(crate) deployment_id: String,
    pub(crate) instance_id: String,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct HealthChange {
    pub(crate) participant_kind: String,
    pub(crate) contract_id: String,
    pub(crate) deployment_id: String,
    pub(crate) instance_id: String,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct ProjectionCommit {
    pub(crate) revision: i64,
    pub(crate) changes: Vec<HealthChange>,
}

#[derive(Clone, Debug)]
pub(crate) struct PendingTransition {
    pub(crate) event_id: String,
    pub(crate) created_at_ns: i64,
    pub(crate) payload: Vec<u8>,
}

/// Tenant-scoped PostgreSQL store for the Health projection (`trellis_health.*`).
#[derive(Clone, Debug)]
pub(crate) struct HealthStore {
    pub(super) pool: PgPool,
    pub(super) tenant_id: String,
}

#[derive(Debug, Error)]
pub(crate) enum HealthStoreError {
    #[error("health PostgreSQL operation failed: {0}")]
    Sqlx(#[from] sqlx::Error),
    #[error("health JSON operation failed: {0}")]
    Json(#[from] serde_json::Error),
    #[error(transparent)]
    Open(#[from] crate::storage::StoreError),
    #[error("health heartbeat deadline overflow")]
    DeadlineOverflow,
    #[error("health timestamp is outside the supported range")]
    TimestampRange,
    #[error("health pagination cursor or limit is invalid")]
    InvalidPagination,
}

impl HealthStoreError {
    /// Classifies this failure for background retry loops.
    pub(crate) fn storage_failure(&self) -> Failure {
        match self {
            Self::Sqlx(error) => classify_sqlx_error(error),
            Self::Open(crate::storage::StoreError::Postgres(
                trellis_runtime_support::postgres::PostgresPoolError::Sqlx(error),
            )) => classify_sqlx_error(error),
            _ => Failure::Permanent,
        }
    }
}

#[derive(Debug)]
struct CurrentInstance {
    participant_name: String,
    reported_status: String,
    effective_status: String,
    observed_at_ns: i64,
    heartbeat_deadline_ns: i64,
    checks_json: Value,
}

struct IntervalRow<'a> {
    started_at_ns: i64,
    reported_status: &'a str,
    effective_status: &'a str,
    checks_json: &'a Value,
    reason: &'a str,
}

struct TransitionRow<'a> {
    participant_name: &'a str,
    previous_status: &'a str,
    status: &'a str,
    reported_status: &'a str,
    reason: &'a str,
    changed_at_ns: i64,
    last_seen_at_ns: i64,
    summary: Option<&'a str>,
}

impl HealthStore {
    /// Creates a tenant-scoped Health projection store backed by `pool`.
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

    /// Returns the tenant ID this store is scoped to.
    #[cfg(test)]
    #[must_use]
    pub(crate) fn tenant_id(&self) -> &str {
        &self.tenant_id
    }

    /// Returns the underlying PostgreSQL pool.
    #[must_use]
    pub(crate) fn pool(&self) -> &PgPool {
        &self.pool
    }

    /// Ensures the tenant's projection metadata row exists and returns its `projection_id`.
    pub(crate) async fn ensure_initialized(&self) -> Result<String, HealthStoreError> {
        self.ensure_projection_meta().await?;
        self.projection_id().await
    }

    /// Status events set aside because trying again cannot publish them,
    /// newest first, at most `limit`: when, and the error.
    pub(crate) async fn set_aside_transitions(
        &self,
        limit: usize,
    ) -> Result<Vec<(i64, String)>, HealthStoreError> {
        let rows = sqlx::query!(
            r#"
            SELECT set_aside_at_ns AS "set_aside_at_ns!", COALESCE(last_error, '') AS "last_error!"
            FROM trellis_health.health_transition_outbox
            WHERE tenant_id = $1 AND set_aside_at_ns IS NOT NULL
            ORDER BY set_aside_at_ns DESC
            LIMIT $2
            "#,
            &self.tenant_id,
            i64::try_from(limit).unwrap_or(i64::MAX),
        )
        .fetch_all(&self.pool)
        .await?;
        Ok(rows
            .into_iter()
            .map(|row| (row.set_aside_at_ns, row.last_error))
            .collect())
    }

    pub(crate) async fn projection_id(&self) -> Result<String, HealthStoreError> {
        let projection_id = sqlx::query_scalar!(
            r#"
            SELECT projection_id
            FROM trellis_health.health_projection_meta
            WHERE tenant_id = $1
            "#,
            &self.tenant_id,
        )
        .fetch_one(&self.pool)
        .await?;
        Ok(projection_id)
    }

    pub(crate) async fn project_sample(
        &self,
        identity: &HeartbeatIdentity,
        sample: &HealthHeartbeatSample,
        observed_at_ns: i64,
        projected_at_ns: i64,
        stream_sequence: u64,
    ) -> Result<Option<ProjectionCommit>, HealthStoreError> {
        let mut tx = self.pool.begin().await?;
        let last_sequence = sqlx::query_scalar!(
            r#"
            SELECT last_stream_sequence
            FROM trellis_health.health_projection_meta
            WHERE tenant_id = $1
            FOR UPDATE
            "#,
            &self.tenant_id,
        )
        .fetch_one(&mut *tx)
        .await?;
        let stream_sequence = i64::try_from(stream_sequence).unwrap_or(i64::MAX);
        if stream_sequence <= last_sequence {
            tx.commit().await?;
            return Ok(None);
        }

        let interval_ns = sample
            .participant
            .publish_interval_ms
            .0
             .0
            .checked_mul(2)
            .and_then(|value| value.checked_mul(1_000_000))
            .ok_or(HealthStoreError::DeadlineOverflow)?;
        let deadline_ns = observed_at_ns
            .checked_add(interval_ns)
            .ok_or(HealthStoreError::DeadlineOverflow)?;
        let checks_json = serde_json::to_value(&sample.checks)?;
        let sample_json = serde_json::to_value(sample)?;
        let current = load_current(&mut tx, &self.tenant_id, identity).await?;

        if let Some(current) = &current {
            if observed_at_ns <= current.observed_at_ns {
                update_meta_sequence(
                    &mut tx,
                    &self.tenant_id,
                    last_sequence,
                    stream_sequence,
                    observed_at_ns,
                )
                .await?;
                tx.commit().await?;
                return Ok(None);
            }
        }

        if let Some(current) = &current {
            // Health.Inspect history exposes each check's name and status.
            // Latency and diagnostic details belong to the latest sample and
            // metrics. Updating them must not split a continuous status interval.
            let statuses: fn(&Value) -> (&Value, &Value) =
                |check| (&check["name"], &check["status"]);
            let checks_changed = current
                .checks_json
                .as_array()
                .into_iter()
                .flatten()
                .map(statuses)
                .ne(checks_json.as_array().into_iter().flatten().map(statuses));
            if current.effective_status != "offline"
                && observed_at_ns > current.heartbeat_deadline_ns
            {
                close_interval(
                    &mut tx,
                    &self.tenant_id,
                    identity,
                    current.heartbeat_deadline_ns,
                )
                .await?;
                insert_interval(
                    &mut tx,
                    &self.tenant_id,
                    identity,
                    IntervalRow {
                        started_at_ns: current.heartbeat_deadline_ns,
                        reported_status: &current.reported_status,
                        effective_status: "offline",
                        checks_json: &current.checks_json,
                        reason: "deadline-expired",
                    },
                )
                .await?;
                insert_transition(
                    &mut tx,
                    &self.tenant_id,
                    identity,
                    TransitionRow {
                        participant_name: &current.participant_name,
                        previous_status: &current.effective_status,
                        status: "offline",
                        reported_status: &current.reported_status,
                        reason: "deadline-expired",
                        changed_at_ns: current.heartbeat_deadline_ns,
                        last_seen_at_ns: current.observed_at_ns,
                        summary: None,
                    },
                )
                .await?;
                close_interval(&mut tx, &self.tenant_id, identity, observed_at_ns).await?;
                insert_interval(
                    &mut tx,
                    &self.tenant_id,
                    identity,
                    IntervalRow {
                        started_at_ns: observed_at_ns,
                        reported_status: sample.reported_status.as_str(),
                        effective_status: sample.reported_status.as_str(),
                        checks_json: &checks_json,
                        reason: "heartbeat-resumed",
                    },
                )
                .await?;
                insert_transition(
                    &mut tx,
                    &self.tenant_id,
                    identity,
                    TransitionRow {
                        participant_name: &sample.participant.name,
                        previous_status: "offline",
                        status: sample.reported_status.as_str(),
                        reported_status: sample.reported_status.as_str(),
                        reason: "heartbeat-resumed",
                        changed_at_ns: observed_at_ns,
                        last_seen_at_ns: observed_at_ns,
                        summary: sample.summary.as_ref().map(AsRef::<str>::as_ref),
                    },
                )
                .await?;
            } else if current.effective_status == "offline" {
                close_interval(&mut tx, &self.tenant_id, identity, observed_at_ns).await?;
                insert_interval(
                    &mut tx,
                    &self.tenant_id,
                    identity,
                    IntervalRow {
                        started_at_ns: observed_at_ns,
                        reported_status: sample.reported_status.as_str(),
                        effective_status: sample.reported_status.as_str(),
                        checks_json: &checks_json,
                        reason: "heartbeat-resumed",
                    },
                )
                .await?;
                insert_transition(
                    &mut tx,
                    &self.tenant_id,
                    identity,
                    TransitionRow {
                        participant_name: &sample.participant.name,
                        previous_status: "offline",
                        status: sample.reported_status.as_str(),
                        reported_status: sample.reported_status.as_str(),
                        reason: "heartbeat-resumed",
                        changed_at_ns: observed_at_ns,
                        last_seen_at_ns: observed_at_ns,
                        summary: sample.summary.as_ref().map(AsRef::<str>::as_ref),
                    },
                )
                .await?;
            } else if current.effective_status != sample.reported_status.as_str() || checks_changed
            {
                close_interval(&mut tx, &self.tenant_id, identity, observed_at_ns).await?;
                insert_interval(
                    &mut tx,
                    &self.tenant_id,
                    identity,
                    IntervalRow {
                        started_at_ns: observed_at_ns,
                        reported_status: sample.reported_status.as_str(),
                        effective_status: sample.reported_status.as_str(),
                        checks_json: &checks_json,
                        reason: "heartbeat-change",
                    },
                )
                .await?;
                if current.effective_status != sample.reported_status.as_str() {
                    insert_transition(
                        &mut tx,
                        &self.tenant_id,
                        identity,
                        TransitionRow {
                            participant_name: &sample.participant.name,
                            previous_status: &current.effective_status,
                            status: sample.reported_status.as_str(),
                            reported_status: sample.reported_status.as_str(),
                            reason: "heartbeat-change",
                            changed_at_ns: observed_at_ns,
                            last_seen_at_ns: observed_at_ns,
                            summary: sample.summary.as_ref().map(AsRef::<str>::as_ref),
                        },
                    )
                    .await?;
                }
            }
        } else {
            insert_interval(
                &mut tx,
                &self.tenant_id,
                identity,
                IntervalRow {
                    started_at_ns: observed_at_ns,
                    reported_status: sample.reported_status.as_str(),
                    effective_status: sample.reported_status.as_str(),
                    checks_json: &checks_json,
                    reason: "first-sample",
                },
            )
            .await?;
        }

        let runtime_version = sample
            .participant
            .runtime_version
            .as_ref()
            .map(AsRef::<str>::as_ref);
        let version = sample
            .participant
            .version
            .as_ref()
            .map(AsRef::<str>::as_ref);
        sqlx::query!(
            r#"
            INSERT INTO trellis_health.health_latest (
                tenant_id, participant_kind, contract_id, instance_id, deployment_id, session_key,
                participant_name, contract_digest, reported_status, effective_status,
                observed_at_ns, projected_at_ns, heartbeat_deadline_ns, started_at,
                publish_interval_ms, runtime, runtime_version, version, latest_sample_json,
                stream_sequence
            ) VALUES (
                $1, $2, $3, $4, $5, $6, $7, $8, $9, $9,
                $10, $11, $12, $13, $14, $15, $16, $17, $18, $19
            )
            ON CONFLICT (tenant_id, participant_kind, contract_id, instance_id) DO UPDATE SET
                deployment_id = EXCLUDED.deployment_id,
                session_key = EXCLUDED.session_key,
                participant_name = EXCLUDED.participant_name,
                contract_digest = EXCLUDED.contract_digest,
                reported_status = EXCLUDED.reported_status,
                effective_status = EXCLUDED.effective_status,
                observed_at_ns = EXCLUDED.observed_at_ns,
                projected_at_ns = EXCLUDED.projected_at_ns,
                heartbeat_deadline_ns = EXCLUDED.heartbeat_deadline_ns,
                started_at = EXCLUDED.started_at,
                publish_interval_ms = EXCLUDED.publish_interval_ms,
                runtime = EXCLUDED.runtime,
                runtime_version = EXCLUDED.runtime_version,
                version = EXCLUDED.version,
                latest_sample_json = EXCLUDED.latest_sample_json,
                stream_sequence = EXCLUDED.stream_sequence
            "#,
            &self.tenant_id,
            &identity.participant_kind,
            &identity.contract_id,
            &identity.instance_id,
            &identity.deployment_id,
            &identity.session_key,
            sample.participant.name.as_ref(),
            &identity.contract_digest,
            sample.reported_status.as_str(),
            observed_at_ns,
            projected_at_ns,
            deadline_ns,
            sample.participant.started_at.as_str(),
            sample.participant.publish_interval_ms.0 .0,
            sample.participant.runtime.as_str(),
            runtime_version,
            version,
            &sample_json,
            stream_sequence,
        )
        .execute(&mut *tx)
        .await?;

        update_metric_buckets(&mut tx, &self.tenant_id, identity, sample, observed_at_ns).await?;
        update_meta_sequence(
            &mut tx,
            &self.tenant_id,
            last_sequence,
            stream_sequence,
            observed_at_ns,
        )
        .await?;
        let revision = sqlx::query_scalar!(
            r#"
            UPDATE trellis_health.health_projection_meta
            SET revision = revision + 1
            WHERE tenant_id = $1
            RETURNING revision
            "#,
            &self.tenant_id,
        )
        .fetch_one(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(Some(ProjectionCommit {
            revision,
            changes: vec![HealthChange {
                participant_kind: identity.participant_kind.clone(),
                contract_id: identity.contract_id.clone(),
                deployment_id: identity.deployment_id.clone(),
                instance_id: identity.instance_id.clone(),
            }],
        }))
    }

    pub(crate) async fn expire_due(
        &self,
        now_ns: i64,
    ) -> Result<Option<ProjectionCommit>, HealthStoreError> {
        let mut tx = self.pool.begin().await?;
        let _ = sqlx::query_scalar!(
            r#"
            SELECT revision
            FROM trellis_health.health_projection_meta
            WHERE tenant_id = $1
            FOR UPDATE
            "#,
            &self.tenant_id,
        )
        .fetch_one(&mut *tx)
        .await?;

        let due = sqlx::query!(
            r#"
            SELECT participant_kind, contract_id, instance_id, deployment_id,
                   participant_name, reported_status, effective_status, observed_at_ns,
                   heartbeat_deadline_ns
            FROM trellis_health.health_latest
            WHERE tenant_id = $1
              AND effective_status != 'offline'
              AND heartbeat_deadline_ns <= $2
            ORDER BY heartbeat_deadline_ns, participant_kind, contract_id, instance_id
            "#,
            &self.tenant_id,
            now_ns,
        )
        .fetch_all(&mut *tx)
        .await?;

        if due.is_empty() {
            tx.commit().await?;
            return Ok(None);
        }

        let empty_checks = Value::Array(Vec::new());
        let mut changes = Vec::with_capacity(due.len());
        for row in due {
            let identity = HeartbeatIdentity {
                participant_kind: row.participant_kind,
                contract_id: row.contract_id,
                instance_id: row.instance_id,
                deployment_id: row.deployment_id,
                session_key: String::new(),
                contract_digest: String::new(),
            };
            close_interval(
                &mut tx,
                &self.tenant_id,
                &identity,
                row.heartbeat_deadline_ns,
            )
            .await?;
            insert_interval(
                &mut tx,
                &self.tenant_id,
                &identity,
                IntervalRow {
                    started_at_ns: row.heartbeat_deadline_ns,
                    reported_status: &row.reported_status,
                    effective_status: "offline",
                    checks_json: &empty_checks,
                    reason: "deadline-expired",
                },
            )
            .await?;
            insert_transition(
                &mut tx,
                &self.tenant_id,
                &identity,
                TransitionRow {
                    participant_name: &row.participant_name,
                    previous_status: &row.effective_status,
                    status: "offline",
                    reported_status: &row.reported_status,
                    reason: "deadline-expired",
                    changed_at_ns: row.heartbeat_deadline_ns,
                    last_seen_at_ns: row.observed_at_ns,
                    summary: None,
                },
            )
            .await?;
            sqlx::query!(
                r#"
                UPDATE trellis_health.health_latest
                SET effective_status = 'offline'
                WHERE tenant_id = $1
                  AND participant_kind = $2
                  AND contract_id = $3
                  AND instance_id = $4
                "#,
                &self.tenant_id,
                &identity.participant_kind,
                &identity.contract_id,
                &identity.instance_id,
            )
            .execute(&mut *tx)
            .await?;
            changes.push(HealthChange {
                participant_kind: identity.participant_kind,
                contract_id: identity.contract_id,
                deployment_id: identity.deployment_id,
                instance_id: identity.instance_id,
            });
        }
        let revision = sqlx::query_scalar!(
            r#"
            UPDATE trellis_health.health_projection_meta
            SET revision = revision + 1
            WHERE tenant_id = $1
            RETURNING revision
            "#,
            &self.tenant_id,
        )
        .fetch_one(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(Some(ProjectionCommit { revision, changes }))
    }

    pub(crate) async fn pending_transitions(
        &self,
        limit: usize,
    ) -> Result<Vec<PendingTransition>, HealthStoreError> {
        let rows = sqlx::query!(
            r#"
            SELECT event_id, payload_json, created_at_ns
            FROM trellis_health.health_transition_outbox
            WHERE tenant_id = $1
              AND published_at_ns IS NULL
              AND set_aside_at_ns IS NULL
            ORDER BY created_at_ns
            LIMIT $2
            "#,
            &self.tenant_id,
            i64::try_from(limit).unwrap_or(i64::MAX),
        )
        .fetch_all(&self.pool)
        .await?;
        Ok(rows
            .into_iter()
            .map(|row| PendingTransition {
                event_id: row.event_id,
                created_at_ns: row.created_at_ns,
                payload: row.payload_json.into_bytes(),
            })
            .collect())
    }

    pub(crate) async fn mark_transition_published(
        &self,
        event_id: &str,
        published_at_ns: i64,
    ) -> Result<(), HealthStoreError> {
        sqlx::query!(
            r#"
            UPDATE trellis_health.health_transition_outbox
            SET published_at_ns = $3, attempts = attempts + 1, last_error = NULL
            WHERE tenant_id = $1 AND event_id = $2
            "#,
            &self.tenant_id,
            event_id,
            published_at_ns,
        )
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Sets aside a status event that trying again cannot publish: it is kept,
    /// with `error`, until retention removes it, and never published.
    pub(crate) async fn set_aside_transition(
        &self,
        event_id: &str,
        error: &str,
        now_ns: i64,
    ) -> Result<(), HealthStoreError> {
        sqlx::query!(
            r#"
            UPDATE trellis_health.health_transition_outbox
            SET set_aside_at_ns = $3, last_error = $4
            WHERE tenant_id = $1 AND event_id = $2
            "#,
            &self.tenant_id,
            event_id,
            now_ns,
            error,
        )
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub(crate) async fn mark_transition_failed(
        &self,
        event_id: &str,
        error: &str,
    ) -> Result<(), HealthStoreError> {
        sqlx::query!(
            r#"
            UPDATE trellis_health.health_transition_outbox
            SET attempts = attempts + 1, last_error = $3
            WHERE tenant_id = $1 AND event_id = $2
            "#,
            &self.tenant_id,
            event_id,
            error,
        )
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    // Only account for the next sequence. A missing earlier heartbeat may
    // still be redelivered and must not be hidden by a later notification.
    pub(crate) async fn settle_non_sample(
        &self,
        stream_sequence: u64,
        rejection: Option<(&str, i64, &str)>,
    ) -> Result<(), HealthStoreError> {
        let mut tx = self.pool.begin().await?;
        let sequence = i64::try_from(stream_sequence).unwrap_or(i64::MAX);
        if let Some((subject, observed_at_ns, reason)) = rejection {
            sqlx::query!(
                r#"
            INSERT INTO trellis_health.health_rejections (
                tenant_id, stream_sequence, subject, observed_at_ns, reason
            ) VALUES ($1, $2, $3, $4, $5)
            ON CONFLICT (tenant_id, stream_sequence) DO NOTHING
            "#,
                &self.tenant_id,
                sequence,
                subject,
                observed_at_ns,
                reason,
            )
            .execute(&mut *tx)
            .await?;
        }
        sqlx::query(
            "UPDATE trellis_health.health_projection_meta SET last_stream_sequence = $2 \
             WHERE tenant_id = $1 AND last_stream_sequence = $2::bigint - 1",
        )
        .bind(&self.tenant_id)
        .bind(sequence)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(())
    }

    pub(crate) async fn cleanup(
        &self,
        cutoff_ns: i64,
    ) -> Result<Option<ProjectionCommit>, HealthStoreError> {
        let mut tx = self.pool.begin().await?;
        let _ = sqlx::query_scalar!(
            r#"
            SELECT revision
            FROM trellis_health.health_projection_meta
            WHERE tenant_id = $1
            FOR UPDATE
            "#,
            &self.tenant_id,
        )
        .fetch_one(&mut *tx)
        .await?;

        let stale_rows = sqlx::query!(
            r#"
            SELECT participant_kind, contract_id, deployment_id, instance_id
            FROM trellis_health.health_latest
            WHERE tenant_id = $1
              AND effective_status = 'offline'
              AND observed_at_ns < $2
            "#,
            &self.tenant_id,
            cutoff_ns,
        )
        .fetch_all(&mut *tx)
        .await?;
        let stale: Vec<HealthChange> = stale_rows
            .into_iter()
            .map(|row| HealthChange {
                participant_kind: row.participant_kind,
                contract_id: row.contract_id,
                deployment_id: row.deployment_id,
                instance_id: row.instance_id,
            })
            .collect();

        for change in &stale {
            sqlx::query!(
                r#"
                DELETE FROM trellis_health.health_status_intervals
                WHERE tenant_id = $1
                  AND participant_kind = $2
                  AND contract_id = $3
                  AND instance_id = $4
                "#,
                &self.tenant_id,
                &change.participant_kind,
                &change.contract_id,
                &change.instance_id,
            )
            .execute(&mut *tx)
            .await?;
        }
        sqlx::query!(
            r#"
            DELETE FROM trellis_health.health_latest
            WHERE tenant_id = $1
              AND effective_status = 'offline'
              AND observed_at_ns < $2
            "#,
            &self.tenant_id,
            cutoff_ns,
        )
        .execute(&mut *tx)
        .await?;

        let historical_changes = sqlx::query!(
            r#"
            DELETE FROM trellis_health.health_status_intervals
            WHERE tenant_id = $1 AND ended_at_ns IS NOT NULL AND ended_at_ns < $2
            "#,
            &self.tenant_id,
            cutoff_ns,
        )
        .execute(&mut *tx)
        .await?
        .rows_affected()
            + sqlx::query!(
                r#"
                DELETE FROM trellis_health.health_metric_buckets
                WHERE tenant_id = $1 AND bucket_start_ns < $2
                "#,
                &self.tenant_id,
                cutoff_ns,
            )
            .execute(&mut *tx)
            .await?
            .rows_affected()
            + sqlx::query!(
                r#"
                DELETE FROM trellis_health.health_check_metric_buckets
                WHERE tenant_id = $1 AND bucket_start_ns < $2
                "#,
                &self.tenant_id,
                cutoff_ns,
            )
            .execute(&mut *tx)
            .await?
            .rows_affected()
            + sqlx::query!(
                r#"
                DELETE FROM trellis_health.health_rejections
                WHERE tenant_id = $1 AND observed_at_ns < $2
                "#,
                &self.tenant_id,
                cutoff_ns,
            )
            .execute(&mut *tx)
            .await?
            .rows_affected()
            + sqlx::query!(
                r#"
                DELETE FROM trellis_health.health_transition_outbox
                WHERE tenant_id = $1
                  AND COALESCE(published_at_ns, set_aside_at_ns) < $2
                "#,
                &self.tenant_id,
                cutoff_ns,
            )
            .execute(&mut *tx)
            .await?
            .rows_affected();

        if stale.is_empty() && historical_changes == 0 {
            tx.commit().await?;
            return Ok(None);
        }
        let revision = sqlx::query_scalar!(
            r#"
            UPDATE trellis_health.health_projection_meta
            SET revision = revision + 1,
                retained_from_ns = GREATEST(COALESCE(retained_from_ns, $2), $2)
            WHERE tenant_id = $1
            RETURNING revision
            "#,
            &self.tenant_id,
            cutoff_ns,
        )
        .fetch_one(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(Some(ProjectionCommit {
            revision,
            changes: stale,
        }))
    }

    async fn ensure_projection_meta(&self) -> Result<(), HealthStoreError> {
        let projection_id = trellis_protocol::model::IdKind::Projection.generate();
        sqlx::query!(
            r#"
            INSERT INTO trellis_health.health_projection_meta (tenant_id, projection_id)
            VALUES ($1, $2)
            ON CONFLICT (tenant_id) DO NOTHING
            "#,
            &self.tenant_id,
            projection_id,
        )
        .execute(&self.pool)
        .await?;
        Ok(())
    }
}

async fn load_current(
    tx: &mut Transaction<'_, Postgres>,
    tenant_id: &str,
    identity: &HeartbeatIdentity,
) -> Result<Option<CurrentInstance>, sqlx::Error> {
    let row = sqlx::query!(
        r#"
        SELECT
            participant_name,
            reported_status,
            effective_status,
            observed_at_ns,
            heartbeat_deadline_ns,
            (
                SELECT checks_json
                FROM trellis_health.health_status_intervals
                WHERE tenant_id = $1
                  AND participant_kind = $2
                  AND contract_id = $3
                  AND instance_id = $4
                  AND ended_at_ns IS NULL
            ) AS checks_json
        FROM trellis_health.health_latest
        WHERE tenant_id = $1
          AND participant_kind = $2
          AND contract_id = $3
          AND instance_id = $4
        "#,
        tenant_id,
        &identity.participant_kind,
        &identity.contract_id,
        &identity.instance_id,
    )
    .fetch_optional(&mut **tx)
    .await?;
    Ok(row.map(|row| CurrentInstance {
        participant_name: row.participant_name,
        reported_status: row.reported_status,
        effective_status: row.effective_status,
        observed_at_ns: row.observed_at_ns,
        heartbeat_deadline_ns: row.heartbeat_deadline_ns,
        checks_json: row.checks_json.unwrap_or_else(|| Value::Array(Vec::new())),
    }))
}

async fn close_interval(
    tx: &mut Transaction<'_, Postgres>,
    tenant_id: &str,
    identity: &HeartbeatIdentity,
    ended_at_ns: i64,
) -> Result<(), sqlx::Error> {
    sqlx::query!(
        r#"
        UPDATE trellis_health.health_status_intervals
        SET ended_at_ns = $5
        WHERE tenant_id = $1
          AND participant_kind = $2
          AND contract_id = $3
          AND instance_id = $4
          AND ended_at_ns IS NULL
        "#,
        tenant_id,
        &identity.participant_kind,
        &identity.contract_id,
        &identity.instance_id,
        ended_at_ns,
    )
    .execute(&mut **tx)
    .await?;
    Ok(())
}

async fn insert_interval(
    tx: &mut Transaction<'_, Postgres>,
    tenant_id: &str,
    identity: &HeartbeatIdentity,
    row: IntervalRow<'_>,
) -> Result<(), sqlx::Error> {
    sqlx::query!(
        r#"
        INSERT INTO trellis_health.health_status_intervals (
            tenant_id, participant_kind, contract_id, instance_id, deployment_id,
            started_at_ns, reported_status, effective_status, checks_json, reason
        ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
        "#,
        tenant_id,
        &identity.participant_kind,
        &identity.contract_id,
        &identity.instance_id,
        &identity.deployment_id,
        row.started_at_ns,
        row.reported_status,
        row.effective_status,
        row.checks_json,
        row.reason,
    )
    .execute(&mut **tx)
    .await?;
    Ok(())
}

async fn insert_transition(
    tx: &mut Transaction<'_, Postgres>,
    tenant_id: &str,
    identity: &HeartbeatIdentity,
    row: TransitionRow<'_>,
) -> Result<(), HealthStoreError> {
    let event_id = trellis_protocol::model::IdKind::Event.generate();
    let changed_at = rfc3339(row.changed_at_ns)?;
    let event = HealthStatusChangedEvent {
        header: HealthStatusChangedEventHeader {
            id: event_id.clone().into(),
            time: changed_at.clone(),
            extra: Default::default(),
        },
        participant: HealthStatusChangedEventParticipant {
            kind: wire(&identity.participant_kind)?,
            contract_id: identity.contract_id.clone(),
            deployment_id: identity.deployment_id.clone(),
            instance_id: identity.instance_id.clone(),
            name: row.participant_name.to_string(),
            extra: Default::default(),
        },
        previous_status: wire(row.previous_status)?,
        status: wire(row.status)?,
        reported_status: wire(row.reported_status)?,
        reason: wire(row.reason)?,
        changed_at,
        last_seen_at: rfc3339(row.last_seen_at_ns)?,
        summary: row.summary.map(|value| value.to_string().into()),
        extra: Default::default(),
    };
    let payload_json = serde_json::to_string(&event)?;
    sqlx::query!(
        r#"
        INSERT INTO trellis_health.health_transition_outbox (
            tenant_id, event_id, participant_kind, contract_id, instance_id,
            payload_json, created_at_ns
        ) VALUES ($1, $2, $3, $4, $5, $6, $7)
        "#,
        tenant_id,
        event_id,
        &identity.participant_kind,
        &identity.contract_id,
        &identity.instance_id,
        payload_json,
        row.changed_at_ns,
    )
    .execute(&mut **tx)
    .await?;
    Ok(())
}

fn wire<T: DeserializeOwned, S: Serialize>(value: S) -> Result<T, HealthStoreError> {
    Ok(serde_json::from_value(serde_json::to_value(value)?)?)
}

async fn update_metric_buckets(
    tx: &mut Transaction<'_, Postgres>,
    tenant_id: &str,
    identity: &HeartbeatIdentity,
    sample: &HealthHeartbeatSample,
    observed_at_ns: i64,
) -> Result<(), sqlx::Error> {
    let bucket_start_ns = observed_at_ns - observed_at_ns.rem_euclid(METRIC_BUCKET_NS);
    let (healthy, degraded, unhealthy): (i64, i64, i64) = match sample.reported_status.as_str() {
        "healthy" => (1, 0, 0),
        "degraded" => (0, 1, 0),
        "unhealthy" => (0, 0, 1),
        _ => (0, 0, 0),
    };
    sqlx::query!(
        r#"
        INSERT INTO trellis_health.health_metric_buckets (
            tenant_id, participant_kind, contract_id, instance_id, bucket_start_ns,
            sample_count, healthy_count, degraded_count, unhealthy_count
        ) VALUES ($1, $2, $3, $4, $5, 1, $6, $7, $8)
        ON CONFLICT (tenant_id, participant_kind, contract_id, instance_id, bucket_start_ns)
        DO UPDATE SET
            sample_count = trellis_health.health_metric_buckets.sample_count + 1,
            healthy_count = trellis_health.health_metric_buckets.healthy_count + EXCLUDED.healthy_count,
            degraded_count = trellis_health.health_metric_buckets.degraded_count + EXCLUDED.degraded_count,
            unhealthy_count = trellis_health.health_metric_buckets.unhealthy_count + EXCLUDED.unhealthy_count
        "#,
        tenant_id,
        &identity.participant_kind,
        &identity.contract_id,
        &identity.instance_id,
        bucket_start_ns,
        healthy,
        degraded,
        unhealthy,
    )
    .execute(&mut **tx)
    .await?;

    for check in &sample.checks {
        sqlx::query!(
            r#"
            INSERT INTO trellis_health.health_check_metric_buckets (
                tenant_id, participant_kind, contract_id, instance_id, bucket_start_ns, check_name,
                sample_count, ok_count, degraded_count, failed_count, latency_sum_ms, latency_max_ms
            ) VALUES ($1, $2, $3, $4, $5, $6, 1, $7, $8, $9, $10, $10)
            ON CONFLICT (
                tenant_id, participant_kind, contract_id, instance_id, bucket_start_ns, check_name
            )
            DO UPDATE SET
                sample_count = trellis_health.health_check_metric_buckets.sample_count + 1,
                ok_count = trellis_health.health_check_metric_buckets.ok_count + EXCLUDED.ok_count,
                degraded_count = trellis_health.health_check_metric_buckets.degraded_count + EXCLUDED.degraded_count,
                failed_count = trellis_health.health_check_metric_buckets.failed_count + EXCLUDED.failed_count,
                latency_sum_ms = trellis_health.health_check_metric_buckets.latency_sum_ms + EXCLUDED.latency_sum_ms,
                latency_max_ms = GREATEST(
                    trellis_health.health_check_metric_buckets.latency_max_ms,
                    EXCLUDED.latency_max_ms
                )
            "#,
            tenant_id,
            &identity.participant_kind,
            &identity.contract_id,
            &identity.instance_id,
            bucket_start_ns,
            check.name.as_ref(),
            i64::from(check.status.as_str() == "ok"),
            i64::from(check.status.as_str() == "degraded"),
            i64::from(check.status.as_str() == "failed"),
            check.latency_ms.0 .0,
        )
        .execute(&mut **tx)
        .await?;
    }
    Ok(())
}

async fn update_meta_sequence(
    tx: &mut Transaction<'_, Postgres>,
    tenant_id: &str,
    previous_sequence: i64,
    stream_sequence: i64,
    observed_at_ns: i64,
) -> Result<(), sqlx::Error> {
    let gap = previous_sequence == 0 && stream_sequence > 1
        || previous_sequence > 0 && stream_sequence > previous_sequence + 1;
    sqlx::query!(
        r#"
        UPDATE trellis_health.health_projection_meta
        SET last_stream_sequence = $2,
            gap_detected = (gap_detected OR $3),
            retained_from_ns = COALESCE(retained_from_ns, $4),
            complete_since_ns = COALESCE(complete_since_ns, $4)
        WHERE tenant_id = $1
        "#,
        tenant_id,
        stream_sequence,
        gap,
        observed_at_ns,
    )
    .execute(&mut **tx)
    .await?;
    Ok(())
}

pub(super) fn rfc3339(timestamp_ns: i64) -> Result<String, HealthStoreError> {
    OffsetDateTime::from_unix_timestamp_nanos(i128::from(timestamp_ns))
        .map_err(|_| HealthStoreError::TimestampRange)?
        .format(&Rfc3339)
        .map_err(|_| HealthStoreError::TimestampRange)
}

#[cfg(test)]
mod tests {
    use trellis_local_postgres::test_harness::TestPostgres;
    use trellis_runtime_apis::__types::CursorQuery;
    use trellis_runtime_apis::types::{
        HealthInspectRequest, HealthMetricsRequest, HealthQueryRequest,
    };

    use super::*;

    async fn test_store() -> (TestPostgres, HealthStore) {
        let pg = TestPostgres::new().await;
        crate::storage::migrate_health(pg.pool())
            .await
            .expect("apply health schema");
        let store = HealthStore::new(pg.pool().clone(), "default");
        store
            .ensure_initialized()
            .await
            .expect("initialize health store");
        (pg, store)
    }

    fn identity() -> HeartbeatIdentity {
        HeartbeatIdentity {
            session_key: "session".to_string(),
            participant_kind: "service".to_string(),
            contract_id: "example.worker@v1".to_string(),
            contract_digest: "digest".to_string(),
            deployment_id: "worker.default".to_string(),
            instance_id: "worker-1".to_string(),
        }
    }

    fn sample(id: &str) -> HealthHeartbeatSample {
        serde_json::from_value(serde_json::json!({
            "sample": { "id": id, "time": "2026-01-01T00:00:00Z" },
            "participant": {
                "contractDigest": "digest",
                "contractId": "example.worker@v1",
                "info": {},
                "instanceId": "worker-1",
                "kind": "service",
                "name": "Worker",
                "publishIntervalMs": "30000",
                "runtime": "rust",
                "startedAt": "2026-01-01T00:00:00Z"
            },
            "reportedStatus": "healthy",
            "checks": [{ "latencyMs": 1.0, "name": "nats", "status": "ok" }]
        }))
        .expect("valid heartbeat sample")
    }

    #[tokio::test]
    async fn projection_materializes_deadline_resume_and_isolates_tenants() {
        let (pg, store) = test_store().await;
        let observed = 1_767_225_600_000_000_000_i64;
        let first = store
            .project_sample(
                &identity(),
                &sample("HB01J00000000000000000000000"),
                observed,
                observed,
                1,
            )
            .await
            .expect("project first sample")
            .expect("first sample changes projection");
        assert_eq!(first.revision, 1);

        let offline = store
            .expire_due(observed + 60_000_000_000)
            .await
            .expect("expire deadline")
            .expect("deadline changes projection");
        assert_eq!(offline.revision, 2);

        // An offline notification is output, not another sample. A
        // redelivery must not consume the next heartbeat's sequence.
        store.settle_non_sample(2, None).await.unwrap();
        store.settle_non_sample(2, None).await.unwrap();
        let resumed = store
            .project_sample(
                &identity(),
                &sample("HB01J00000000000000000000001"),
                observed + 61_000_000_000,
                observed + 61_000_000_000,
                3,
            )
            .await
            .expect("project resumed sample")
            .expect("resumed sample changes projection");
        assert_eq!(resumed.revision, 3);

        // A slower check still contributes to metrics without fragmenting
        // the resumed healthy interval or publishing another transition.
        let mut slower = sample("HB01J00000000000000000000002");
        slower.checks[0].latency_ms = wire(8.0).unwrap();
        store
            .project_sample(
                &identity(),
                &slower,
                observed + 61_500_000_000,
                observed + 61_500_000_000,
                4,
            )
            .await
            .expect("project latency change")
            .expect("latest sample changes projection");
        assert_eq!(
            store
                .pending_transitions(10)
                .await
                .expect("read outbox")
                .len(),
            2
        );

        let query = store
            .query(
                &HealthQueryRequest {
                    tenant_id: None,
                    contract_ids: None,
                    deployment_ids: None,
                    page: Some(CursorQuery {
                        cursor: None,
                        limit: Some(50),
                    }),
                    participant_kinds: None,
                    search: None,
                    statuses: None,
                    extra: Default::default(),
                },
                observed + 62_000_000_000,
            )
            .await
            .expect("query health projection");
        assert_eq!(query.items.len(), 1);
        assert_eq!(query.items[0].effective_status.as_str(), "healthy");

        let other_tenant = store.for_tenant("tenant-b");
        other_tenant
            .ensure_initialized()
            .await
            .expect("initialize second tenant");
        let other_query = other_tenant
            .query(
                &HealthQueryRequest {
                    tenant_id: None,
                    contract_ids: None,
                    deployment_ids: None,
                    page: Some(CursorQuery {
                        cursor: None,
                        limit: Some(50),
                    }),
                    participant_kinds: None,
                    search: None,
                    statuses: None,
                    extra: Default::default(),
                },
                observed + 62_000_000_000,
            )
            .await
            .expect("query other tenant health projection");
        assert!(other_query.items.is_empty());

        let inspect = store
            .inspect(
                &HealthInspectRequest {
                    tenant_id: None,
                    contract_id: "example.worker@v1".to_string().into(),
                    history_limit: None,
                    history_since: None,
                    instance_id: None,
                    participant_kind: wire("service").unwrap(),
                    extra: Default::default(),
                },
                observed + 62_000_000_000,
            )
            .await
            .expect("inspect health projection")
            .expect("health participant exists");
        assert!(!inspect.projection.gap_detected);
        assert_eq!(inspect.history.len(), 3);

        let metrics = store
            .metrics(
                &HealthMetricsRequest {
                    tenant_id: None,
                    check_names: None,
                    contract_id: "example.worker@v1".to_string().into(),
                    end: rfc3339(observed + 120_000_000_000).expect("format end"),
                    instance_ids: None,
                    participant_kind: wire("service").unwrap(),
                    start: rfc3339(observed).expect("format start"),
                    step_ms: wire("300000").unwrap(),
                    extra: Default::default(),
                },
                observed + 120_000_000_000,
            )
            .await
            .expect("query health metrics");
        assert_eq!(metrics.series.len(), 1);
        assert_eq!(metrics.summary.sample_count.0, 3);
        let check = &metrics.series[0].buckets[0].checks[0];
        assert_eq!(check.latency_max_ms.0 .0, 8.0);
        assert_eq!(check.latency_average_ms.0 .0, 10.0 / 3.0);
        assert_eq!(metrics.series[0].buckets[0].offline_ms.0, 1_000);

        let intervals: i64 = sqlx::query_scalar!(
            r#"
            SELECT COUNT(*) AS "count!"
            FROM trellis_health.health_status_intervals
            WHERE tenant_id = $1
            "#,
            store.tenant_id(),
        )
        .fetch_one(pg.pool())
        .await
        .expect("count status intervals");
        assert_eq!(intervals, 3);
    }
}
