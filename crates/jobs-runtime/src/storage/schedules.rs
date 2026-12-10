//! PostgreSQL persistence and active-active `FOR UPDATE SKIP LOCKED` claiming
//! for recurring job schedules and operator overrides.

use std::collections::HashSet;

use sha2::{Digest as _, Sha256};
use sqlx::{PgConnection, Postgres, QueryBuilder, Row};
use trellis_runtime_support::schedule::{next_fire_after_ms, resolve_due_and_next_ms};

use crate::bindings::ScheduledJobBinding;

use super::{u64_to_i64, JobsStore, JobsStoreError};

/// Persisted schedule state for one `(tenant_id, deployment_id, job_type)` queue.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct JobScheduleRecord {
    /// Owning deployment ULID.
    pub deployment_id: String,
    /// Qualified service participant identity.
    pub service: String,
    /// Service-local job queue name.
    pub job_type: String,
    /// Resource binding ID digest.
    pub resource_id: String,
    /// Publish prefix for `JOBS` lifecycle events.
    pub publish_prefix: String,
    /// Maximum delivery attempts configured on the queue.
    pub max_deliver: i64,
    /// Optional creation-relative deadline in milliseconds.
    pub default_deadline_ms: Option<i64>,
    /// Contract default 5-field cron expression.
    pub default_cron: Option<String>,
    /// Contract default IANA timezone.
    pub default_timezone: Option<String>,
    /// Contract default fixed interval in milliseconds.
    pub default_every_ms: Option<u64>,
    /// Operator runtime cron override.
    pub override_cron: Option<String>,
    /// Operator runtime timezone override.
    pub override_timezone: Option<String>,
    /// Operator runtime interval override in milliseconds.
    pub override_every_ms: Option<u64>,
    /// Overlap policy (`"skip"` or `"queue"`).
    pub overlap: String,
    /// Misfire policy (`"skip"` or `"coalesce"`).
    pub misfire: String,
    /// Static JSON payload literal serialized as a JSON string.
    pub payload_json: String,
    /// Whether the schedule is paused by an operator.
    pub paused: bool,
    /// Whether the schedule binding is currently active in Auth.
    pub active: bool,
    /// Next scheduled fire time in epoch milliseconds.
    pub next_run_at_ms: Option<i64>,
    /// Most recent fired slot in epoch milliseconds.
    pub last_run_at_ms: Option<i64>,
    /// Most recent enqueued job ID.
    pub last_job_id: Option<String>,
    /// Total number of scheduled and manual runs.
    pub total_runs: u64,
    /// Total ticks skipped due to overlap policy.
    pub total_skipped_overlap: u64,
    /// Total ticks skipped due to misfire policy.
    pub total_skipped_misfire: u64,
    /// Last modification timestamp in epoch milliseconds.
    pub updated_at_ms: i64,
}

impl JobScheduleRecord {
    /// Returns whether an operator runtime override is currently active.
    #[must_use]
    pub fn is_overridden(&self) -> bool {
        self.override_cron.is_some()
            || self.override_timezone.is_some()
            || self.override_every_ms.is_some()
    }

    /// Returns `(effective_cron, effective_every_ms, effective_timezone)`.
    #[must_use]
    pub fn effective_cadence(&self) -> (Option<&str>, Option<u64>, &str) {
        if let Some(every_ms) = self.override_every_ms {
            (None, Some(every_ms), "UTC")
        } else if let Some(cron) = self.override_cron.as_deref() {
            let tz = self
                .override_timezone
                .as_deref()
                .or(self.default_timezone.as_deref())
                .unwrap_or("UTC");
            (Some(cron), None, tz)
        } else if let Some(every_ms) = self.default_every_ms {
            (None, Some(every_ms), "UTC")
        } else {
            let tz = self
                .override_timezone
                .as_deref()
                .or(self.default_timezone.as_deref())
                .unwrap_or("UTC");
            (self.default_cron.as_deref(), None, tz)
        }
    }
}

/// One due schedule atomically claimed via `FOR UPDATE SKIP LOCKED` for firing.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ClaimedDueSchedule {
    /// Schedule record snapshot (with `next_run_at_ms` already advanced in DB).
    pub schedule: JobScheduleRecord,
    /// Due slot timestamp in epoch milliseconds to record on the job trigger.
    pub fired_slot_ms: i64,
    /// Next future fire time in epoch milliseconds already persisted.
    pub next_run_at_ms: i64,
    /// Deterministic job ID already persisted as `last_job_id`.
    pub job_id: String,
    /// Deterministic `Nats-Msg-Id` deduplication key.
    pub msg_id: String,
}

/// Filter for listing persisted schedules.
#[derive(Clone, Debug, Default)]
pub struct ListSchedulesFilter {
    /// Optional service filter.
    pub service: Option<String>,
    /// Optional job type filter.
    pub job_type: Option<String>,
    /// Optional paused state filter.
    pub paused: Option<bool>,
    /// Whether to include inactive schedules.
    pub include_inactive: bool,
}

/// Portable operator schedule state carried in `trellis svc export` / `import`.
#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExportedScheduleState {
    /// Service-local job type name.
    pub job_type: String,
    /// Whether the schedule is paused.
    pub paused: bool,
    /// Optional operator cron override.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub override_cron: Option<String>,
    /// Optional operator timezone override.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub override_timezone: Option<String>,
    /// Optional operator interval override in milliseconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub override_every_ms: Option<u64>,
}

/// Computes the deterministic `J<ULID>` job ID for one scheduled fire slot.
#[must_use]
pub fn deterministic_schedule_job_id(scheduled_at_ms: i64, msg_id: &str) -> String {
    let digest = Sha256::digest(msg_id.as_bytes());
    let ts = u64::try_from(scheduled_at_ms.max(0)).unwrap_or(0) & 0x0000_FFFF_FFFF_FFFF;
    let mut rand_bytes = [0u8; 16];
    rand_bytes[6..16].copy_from_slice(&digest[..10]);
    let rand_u128 = u128::from_be_bytes(rand_bytes);
    let ulid = ulid::Ulid::from((u128::from(ts) << 80) | rand_u128);
    format!("J{ulid}")
}

const SELECT_SCHEDULE_COLUMNS: &str = "deployment_id, service, job_type, resource_id, \
    publish_prefix, max_deliver, default_deadline_ms, default_cron, default_timezone, \
    default_every_ms, override_cron, override_timezone, override_every_ms, overlap, misfire, \
    payload_json, paused, active, next_run_at_ms, last_run_at_ms, last_job_id, total_runs, \
    total_skipped_overlap, total_skipped_misfire, updated_at_ms";

fn pg_row_to_schedule(row: &sqlx::postgres::PgRow) -> Result<JobScheduleRecord, sqlx::Error> {
    let default_every_ms: Option<i64> = row.try_get(9)?;
    let override_every_ms: Option<i64> = row.try_get(12)?;
    let payload_value: serde_json::Value = row.try_get(15)?;
    let total_runs: i64 = row.try_get(21)?;
    let total_skipped_overlap: i64 = row.try_get(22)?;
    let total_skipped_misfire: i64 = row.try_get(23)?;
    Ok(JobScheduleRecord {
        deployment_id: row.try_get(0)?,
        service: row.try_get(1)?,
        job_type: row.try_get(2)?,
        resource_id: row.try_get(3)?,
        publish_prefix: row.try_get(4)?,
        max_deliver: row.try_get(5)?,
        default_deadline_ms: row.try_get(6)?,
        default_cron: row.try_get(7)?,
        default_timezone: row.try_get(8)?,
        default_every_ms: default_every_ms.and_then(|v| u64::try_from(v).ok()),
        override_cron: row.try_get(10)?,
        override_timezone: row.try_get(11)?,
        override_every_ms: override_every_ms.and_then(|v| u64::try_from(v).ok()),
        overlap: row.try_get(13)?,
        misfire: row.try_get(14)?,
        payload_json: payload_value.to_string(),
        paused: row.try_get(16)?,
        active: row.try_get(17)?,
        next_run_at_ms: row.try_get(18)?,
        last_run_at_ms: row.try_get(19)?,
        last_job_id: row.try_get(20)?,
        total_runs: u64::try_from(total_runs).unwrap_or(0),
        total_skipped_overlap: u64::try_from(total_skipped_overlap).unwrap_or(0),
        total_skipped_misfire: u64::try_from(total_skipped_misfire).unwrap_or(0),
        updated_at_ms: row.try_get(24)?,
    })
}

async fn fetch_schedule_on_conn(
    conn: &mut PgConnection,
    tenant_id: &str,
    deployment_id: &str,
    job_type: &str,
) -> Result<Option<JobScheduleRecord>, JobsStoreError> {
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT {SELECT_SCHEDULE_COLUMNS} FROM trellis_jobs.jobs_schedules \
         WHERE tenant_id = $1 AND deployment_id = $2 AND job_type = $3"
    )))
    .bind(tenant_id)
    .bind(deployment_id)
    .bind(job_type)
    .fetch_optional(conn)
    .await?;
    row.as_ref()
        .map(pg_row_to_schedule)
        .transpose()
        .map_err(JobsStoreError::from)
}

async fn has_active_scheduled_job_on_conn(
    conn: &mut PgConnection,
    tenant_id: &str,
    service: &str,
    job_type: &str,
) -> Result<bool, JobsStoreError> {
    let count: i64 = sqlx::query_scalar!(
        r#"
        SELECT COUNT(*) AS "count!"
        FROM trellis_jobs.jobs_projection
        WHERE tenant_id = $1
          AND service = $2
          AND job_type = $3
          AND state IN ('pending', 'active', 'retry')
          AND job_json->'trigger'->>'kind' = 'schedule'
        "#,
        tenant_id,
        service,
        job_type,
    )
    .fetch_one(conn)
    .await?;
    Ok(count > 0)
}

impl JobsStore {
    /// Synchronizes active scheduled job bindings from Auth into `trellis_jobs.jobs_schedules`.
    ///
    /// - New schedules initialize `next_run_at_ms` from `now_ms`.
    /// - Existing schedules update contract defaults (`default_*`, `overlap`, `misfire`,
    ///   `payload_json`, `publish_prefix`, `max_deliver`, `default_deadline_ms`), preserving
    ///   explicit operator overrides and recomputing `next_run_at_ms` only when not overridden
    ///   and cadence changed (or when `next_run_at_ms` was unset).
    /// - Previously active schedules absent from `bindings` are marked `active = FALSE`.
    pub async fn sync_schedules(
        &self,
        bindings: &[ScheduledJobBinding],
        now_ms: i64,
    ) -> Result<(), JobsStoreError> {
        let mut tx = self.begin_tx().await?;

        let mut seen: HashSet<(String, String)> = HashSet::with_capacity(bindings.len());
        for binding in bindings {
            seen.insert((binding.deployment_id.clone(), binding.job_type.clone()));
            let default_every_i64 = binding.every_ms.and_then(|v| i64::try_from(v).ok());

            let existing = fetch_schedule_on_conn(
                &mut tx,
                &self.tenant_id,
                &binding.deployment_id,
                &binding.job_type,
            )
            .await?;

            if let Some(prev) = existing {
                let default_changed = prev.default_cron != binding.cron
                    || prev.default_timezone != binding.timezone
                    || prev.default_every_ms != binding.every_ms;
                let overridden = prev.is_overridden();
                let next_run_at_ms = if prev.next_run_at_ms.is_none()
                    || (!overridden && default_changed)
                {
                    let (eff_cron, eff_every, eff_tz) = if overridden {
                        if prev.override_every_ms.is_some() {
                            (None, prev.override_every_ms, "UTC")
                        } else {
                            let cron = prev.override_cron.as_deref().or(binding.cron.as_deref());
                            let every = if cron.is_some() {
                                None
                            } else {
                                binding.every_ms
                            };
                            let tz = prev
                                .override_timezone
                                .as_deref()
                                .or(binding.timezone.as_deref())
                                .unwrap_or("UTC");
                            (cron, every, tz)
                        }
                    } else {
                        (
                            binding.cron.as_deref(),
                            binding.every_ms,
                            binding.timezone.as_deref().unwrap_or("UTC"),
                        )
                    };
                    next_fire_after_ms(eff_cron, eff_every, eff_tz, now_ms).ok()
                } else {
                    prev.next_run_at_ms
                };

                sqlx::query!(
                    r#"
                    UPDATE trellis_jobs.jobs_schedules
                    SET service = $4,
                        resource_id = $5,
                        publish_prefix = $6,
                        max_deliver = $7,
                        default_deadline_ms = $8,
                        default_cron = $9,
                        default_timezone = $10,
                        default_every_ms = $11,
                        overlap = $12,
                        misfire = $13,
                        payload_json = $14,
                        active = TRUE,
                        next_run_at_ms = $15,
                        updated_at_ms = $16
                    WHERE tenant_id = $1 AND deployment_id = $2 AND job_type = $3
                    "#,
                    &self.tenant_id,
                    &binding.deployment_id,
                    &binding.job_type,
                    &binding.service,
                    &binding.resource_id,
                    &binding.publish_prefix,
                    binding.max_deliver,
                    binding.default_deadline_ms,
                    binding.cron.as_deref(),
                    binding.timezone.as_deref(),
                    default_every_i64,
                    &binding.overlap,
                    &binding.misfire,
                    &binding.payload,
                    next_run_at_ms,
                    now_ms,
                )
                .execute(&mut *tx)
                .await?;
            } else {
                let tz = binding.timezone.as_deref().unwrap_or("UTC");
                let next_run_at_ms =
                    next_fire_after_ms(binding.cron.as_deref(), binding.every_ms, tz, now_ms).ok();
                sqlx::query!(
                    r#"
                    INSERT INTO trellis_jobs.jobs_schedules (
                        tenant_id, deployment_id, service, job_type, resource_id, publish_prefix,
                        max_deliver, default_deadline_ms, default_cron, default_timezone,
                        default_every_ms, overlap, misfire, payload_json, paused, active,
                        next_run_at_ms, updated_at_ms
                    ) VALUES (
                        $1, $2, $3, $4, $5, $6,
                        $7, $8, $9, $10,
                        $11, $12, $13, $14, FALSE, TRUE,
                        $15, $16
                    )
                    ON CONFLICT (tenant_id, deployment_id, job_type) DO UPDATE SET
                        service = EXCLUDED.service,
                        resource_id = EXCLUDED.resource_id,
                        publish_prefix = EXCLUDED.publish_prefix,
                        max_deliver = EXCLUDED.max_deliver,
                        default_deadline_ms = EXCLUDED.default_deadline_ms,
                        default_cron = EXCLUDED.default_cron,
                        default_timezone = EXCLUDED.default_timezone,
                        default_every_ms = EXCLUDED.default_every_ms,
                        overlap = EXCLUDED.overlap,
                        misfire = EXCLUDED.misfire,
                        payload_json = EXCLUDED.payload_json,
                        active = TRUE,
                        next_run_at_ms = COALESCE(trellis_jobs.jobs_schedules.next_run_at_ms, EXCLUDED.next_run_at_ms),
                        updated_at_ms = EXCLUDED.updated_at_ms
                    "#,
                    &self.tenant_id,
                    &binding.deployment_id,
                    &binding.service,
                    &binding.job_type,
                    &binding.resource_id,
                    &binding.publish_prefix,
                    binding.max_deliver,
                    binding.default_deadline_ms,
                    binding.cron.as_deref(),
                    binding.timezone.as_deref(),
                    default_every_i64,
                    &binding.overlap,
                    &binding.misfire,
                    &binding.payload,
                    next_run_at_ms,
                    now_ms,
                )
                .execute(&mut *tx)
                .await?;
            }
        }

        let active_rows = sqlx::query!(
            r#"
            SELECT deployment_id, job_type
            FROM trellis_jobs.jobs_schedules
            WHERE tenant_id = $1 AND active = TRUE
            "#,
            &self.tenant_id,
        )
        .fetch_all(&mut *tx)
        .await?;

        for row in active_rows {
            if !seen.contains(&(row.deployment_id.clone(), row.job_type.clone())) {
                sqlx::query!(
                    r#"
                    UPDATE trellis_jobs.jobs_schedules
                    SET active = FALSE, updated_at_ms = $4
                    WHERE tenant_id = $1 AND deployment_id = $2 AND job_type = $3
                    "#,
                    &self.tenant_id,
                    &row.deployment_id,
                    &row.job_type,
                    now_ms,
                )
                .execute(&mut *tx)
                .await?;
            }
        }

        tx.commit().await?;
        Ok(())
    }

    /// Lists schedules matching `filter`.
    pub async fn list_schedules(
        &self,
        filter: &ListSchedulesFilter,
    ) -> Result<Vec<JobScheduleRecord>, JobsStoreError> {
        let mut qb = QueryBuilder::<Postgres>::new("SELECT ");
        qb.push(SELECT_SCHEDULE_COLUMNS)
            .push(" FROM trellis_jobs.jobs_schedules WHERE tenant_id = ")
            .push_bind(&self.tenant_id);
        if !filter.include_inactive {
            qb.push(" AND active = TRUE");
        }
        if let Some(service) = &filter.service {
            qb.push(" AND service = ").push_bind(service);
        }
        if let Some(job_type) = &filter.job_type {
            qb.push(" AND job_type = ").push_bind(job_type);
        }
        if let Some(paused) = filter.paused {
            qb.push(" AND paused = ").push_bind(paused);
        }
        qb.push(" ORDER BY service ASC, job_type ASC, deployment_id ASC");

        let rows = qb.build().fetch_all(&self.pool).await?;
        rows.iter()
            .map(pg_row_to_schedule)
            .collect::<Result<Vec<_>, _>>()
            .map_err(JobsStoreError::from)
    }

    /// Fetches one schedule by `(service, job_type)` and optional `deployment_id`.
    pub async fn get_schedule(
        &self,
        service: &str,
        job_type: &str,
        deployment_id: Option<&str>,
    ) -> Result<Option<JobScheduleRecord>, JobsStoreError> {
        let row = if let Some(deployment_id) = deployment_id {
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "SELECT {SELECT_SCHEDULE_COLUMNS} FROM trellis_jobs.jobs_schedules \
                 WHERE tenant_id = $1 AND deployment_id = $2 AND service = $3 AND job_type = $4"
            )))
            .bind(&self.tenant_id)
            .bind(deployment_id)
            .bind(service)
            .bind(job_type)
            .fetch_optional(&self.pool)
            .await?
        } else {
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "SELECT {SELECT_SCHEDULE_COLUMNS} FROM trellis_jobs.jobs_schedules \
                 WHERE tenant_id = $1 AND service = $2 AND job_type = $3 AND active = TRUE \
                 ORDER BY updated_at_ms DESC LIMIT 1"
            )))
            .bind(&self.tenant_id)
            .bind(service)
            .bind(job_type)
            .fetch_optional(&self.pool)
            .await?
        };
        row.as_ref()
            .map(pg_row_to_schedule)
            .transpose()
            .map_err(JobsStoreError::from)
    }

    /// Lists all active, unpaused schedules with `next_run_at_ms <= now_ms`.
    pub async fn list_due_schedules(
        &self,
        now_ms: i64,
    ) -> Result<Vec<JobScheduleRecord>, JobsStoreError> {
        let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT {SELECT_SCHEDULE_COLUMNS} FROM trellis_jobs.jobs_schedules \
             WHERE tenant_id = $1 AND active = TRUE AND paused = FALSE \
               AND next_run_at_ms IS NOT NULL AND next_run_at_ms <= $2 \
             ORDER BY next_run_at_ms ASC"
        )))
        .bind(&self.tenant_id)
        .bind(now_ms)
        .fetch_all(&self.pool)
        .await?;
        rows.iter()
            .map(pg_row_to_schedule)
            .collect::<Result<Vec<_>, _>>()
            .map_err(JobsStoreError::from)
    }

    /// Atomically claims up to `limit` due schedules using `FOR UPDATE SKIP LOCKED`,
    /// evaluating misfire and overlap policies and advancing `next_run_at_ms` inside
    /// a single transaction so concurrent active-active replicas never enqueue duplicates.
    pub async fn claim_due_schedules(
        &self,
        now_ms: i64,
        limit: i64,
    ) -> Result<Vec<ClaimedDueSchedule>, JobsStoreError> {
        let mut tx = self.begin_tx().await?;

        let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT {SELECT_SCHEDULE_COLUMNS} FROM trellis_jobs.jobs_schedules \
             WHERE tenant_id = $1 AND active = TRUE AND paused = FALSE \
               AND next_run_at_ms IS NOT NULL AND next_run_at_ms <= $2 \
             ORDER BY next_run_at_ms ASC \
             LIMIT $3 \
             FOR UPDATE SKIP LOCKED"
        )))
        .bind(&self.tenant_id)
        .bind(now_ms)
        .bind(limit)
        .fetch_all(&mut *tx)
        .await?;

        let mut claimed = Vec::new();
        for row in rows {
            let mut schedule = pg_row_to_schedule(&row)?;
            let Some(due_slot_ms) = schedule.next_run_at_ms else {
                continue;
            };
            let (cron, every_ms, tz) = schedule.effective_cadence();
            let (latest_due_ms, next_future_ms) =
                match resolve_due_and_next_ms(cron, every_ms, tz, due_slot_ms, now_ms) {
                    Ok(pair) => pair,
                    Err(error) => {
                        tracing::warn!(
                            deployment_id = %schedule.deployment_id,
                            job_type = %schedule.job_type,
                            %error,
                            "invalid schedule cadence; skipping tick"
                        );
                        continue;
                    }
                };

            let missed = latest_due_ms > due_slot_ms;
            if missed && schedule.misfire == "skip" {
                sqlx::query!(
                    r#"
                    UPDATE trellis_jobs.jobs_schedules
                    SET next_run_at_ms = $4,
                        total_skipped_misfire = total_skipped_misfire + 1,
                        updated_at_ms = $5
                    WHERE tenant_id = $1 AND deployment_id = $2 AND job_type = $3
                    "#,
                    &self.tenant_id,
                    &schedule.deployment_id,
                    &schedule.job_type,
                    next_future_ms,
                    now_ms,
                )
                .execute(&mut *tx)
                .await?;
                continue;
            }

            let skipped_misfire_delta = i64::from(missed);

            if schedule.overlap == "skip"
                && has_active_scheduled_job_on_conn(
                    &mut tx,
                    &self.tenant_id,
                    &schedule.service,
                    &schedule.job_type,
                )
                .await?
            {
                sqlx::query!(
                    r#"
                    UPDATE trellis_jobs.jobs_schedules
                    SET next_run_at_ms = $4,
                        total_skipped_overlap = total_skipped_overlap + 1,
                        total_skipped_misfire = total_skipped_misfire + $5,
                        updated_at_ms = $6
                    WHERE tenant_id = $1 AND deployment_id = $2 AND job_type = $3
                    "#,
                    &self.tenant_id,
                    &schedule.deployment_id,
                    &schedule.job_type,
                    next_future_ms,
                    skipped_misfire_delta,
                    now_ms,
                )
                .execute(&mut *tx)
                .await?;
                continue;
            }

            let msg_id = format!(
                "sched:{}:{}:{}",
                schedule.deployment_id, schedule.job_type, latest_due_ms
            );
            let job_id = deterministic_schedule_job_id(latest_due_ms, &msg_id);

            sqlx::query!(
                r#"
                UPDATE trellis_jobs.jobs_schedules
                SET last_run_at_ms = $4,
                    last_job_id = $5,
                    next_run_at_ms = $6,
                    total_runs = total_runs + 1,
                    total_skipped_misfire = total_skipped_misfire + $7,
                    updated_at_ms = $8
                WHERE tenant_id = $1 AND deployment_id = $2 AND job_type = $3
                "#,
                &self.tenant_id,
                &schedule.deployment_id,
                &schedule.job_type,
                latest_due_ms,
                &job_id,
                next_future_ms,
                skipped_misfire_delta,
                now_ms,
            )
            .execute(&mut *tx)
            .await?;

            schedule.last_run_at_ms = Some(latest_due_ms);
            schedule.last_job_id = Some(job_id.clone());
            schedule.next_run_at_ms = Some(next_future_ms);
            schedule.total_runs = schedule.total_runs.saturating_add(1);
            schedule.total_skipped_misfire = schedule
                .total_skipped_misfire
                .saturating_add(u64::from(missed));
            schedule.updated_at_ms = now_ms;

            claimed.push(ClaimedDueSchedule {
                schedule,
                fired_slot_ms: latest_due_ms,
                next_run_at_ms: next_future_ms,
                job_id,
                msg_id,
            });
        }

        tx.commit().await?;
        Ok(claimed)
    }

    /// Returns whether a previous scheduled job for `(service, job_type)` is
    /// still active (`pending`, `active`, or `retry`) in `trellis_jobs.jobs_projection`.
    pub async fn has_active_scheduled_job(
        &self,
        service: &str,
        job_type: &str,
    ) -> Result<bool, JobsStoreError> {
        let mut conn = self.pool.acquire().await?;
        has_active_scheduled_job_on_conn(&mut conn, &self.tenant_id, service, job_type).await
    }

    /// Records a scheduled job fire and advances `next_run_at_ms`.
    #[expect(clippy::too_many_arguments)]
    pub async fn record_schedule_fire(
        &self,
        deployment_id: &str,
        job_type: &str,
        fired_slot_ms: i64,
        next_run_at_ms: i64,
        job_id: &str,
        skipped_misfire_delta: u64,
        now_ms: i64,
    ) -> Result<(), JobsStoreError> {
        let delta = u64_to_i64(skipped_misfire_delta);
        sqlx::query!(
            r#"
            UPDATE trellis_jobs.jobs_schedules
            SET last_run_at_ms = $4,
                last_job_id = $5,
                next_run_at_ms = $6,
                total_runs = total_runs + 1,
                total_skipped_misfire = total_skipped_misfire + $7,
                updated_at_ms = $8
            WHERE tenant_id = $1 AND deployment_id = $2 AND job_type = $3
            "#,
            &self.tenant_id,
            deployment_id,
            job_type,
            fired_slot_ms,
            job_id,
            next_run_at_ms,
            delta,
            now_ms,
        )
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Records a manual immediate trigger without altering `next_run_at_ms`.
    pub async fn record_schedule_manual_trigger(
        &self,
        deployment_id: &str,
        job_type: &str,
        job_id: &str,
        now_ms: i64,
    ) -> Result<Option<JobScheduleRecord>, JobsStoreError> {
        let mut tx = self.begin_tx().await?;
        sqlx::query!(
            r#"
            UPDATE trellis_jobs.jobs_schedules
            SET last_run_at_ms = $4,
                last_job_id = $5,
                total_runs = total_runs + 1,
                updated_at_ms = $4
            WHERE tenant_id = $1 AND deployment_id = $2 AND job_type = $3
            "#,
            &self.tenant_id,
            deployment_id,
            job_type,
            now_ms,
            job_id,
        )
        .execute(&mut *tx)
        .await?;
        let updated =
            fetch_schedule_on_conn(&mut tx, &self.tenant_id, deployment_id, job_type).await?;
        tx.commit().await?;
        Ok(updated)
    }

    /// Records a skipped tick (overlap and/or misfire) and advances `next_run_at_ms`.
    pub async fn record_schedule_skip(
        &self,
        deployment_id: &str,
        job_type: &str,
        next_run_at_ms: i64,
        skipped_overlap_delta: u64,
        skipped_misfire_delta: u64,
        now_ms: i64,
    ) -> Result<(), JobsStoreError> {
        let overlap_d = u64_to_i64(skipped_overlap_delta);
        let misfire_d = u64_to_i64(skipped_misfire_delta);
        sqlx::query!(
            r#"
            UPDATE trellis_jobs.jobs_schedules
            SET next_run_at_ms = $4,
                total_skipped_overlap = total_skipped_overlap + $5,
                total_skipped_misfire = total_skipped_misfire + $6,
                updated_at_ms = $7
            WHERE tenant_id = $1 AND deployment_id = $2 AND job_type = $3
            "#,
            &self.tenant_id,
            deployment_id,
            job_type,
            next_run_at_ms,
            overlap_d,
            misfire_d,
            now_ms,
        )
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Pauses or resumes a schedule. Resuming recomputes `next_run_at_ms` strictly
    /// after `now_ms` so paused downtime never floods catch-up runs.
    pub async fn set_schedule_paused(
        &self,
        deployment_id: &str,
        job_type: &str,
        paused: bool,
        now_ms: i64,
    ) -> Result<Option<JobScheduleRecord>, JobsStoreError> {
        let mut tx = self.begin_tx().await?;
        let Some(record) =
            fetch_schedule_on_conn(&mut tx, &self.tenant_id, deployment_id, job_type).await?
        else {
            return Ok(None);
        };
        let next_run_at_ms = if paused {
            record.next_run_at_ms
        } else {
            let (cron, every_ms, tz) = record.effective_cadence();
            next_fire_after_ms(cron, every_ms, tz, now_ms).ok()
        };
        sqlx::query!(
            r#"
            UPDATE trellis_jobs.jobs_schedules
            SET paused = $4,
                next_run_at_ms = $5,
                updated_at_ms = $6
            WHERE tenant_id = $1 AND deployment_id = $2 AND job_type = $3
            "#,
            &self.tenant_id,
            deployment_id,
            job_type,
            paused,
            next_run_at_ms,
            now_ms,
        )
        .execute(&mut *tx)
        .await?;
        let updated =
            fetch_schedule_on_conn(&mut tx, &self.tenant_id, deployment_id, job_type).await?;
        tx.commit().await?;
        Ok(updated)
    }

    /// Applies an operator runtime override (`cron`/`timezone` OR `every_ms`)
    /// and recomputes `next_run_at_ms` from `now_ms`.
    pub async fn set_schedule_override(
        &self,
        deployment_id: &str,
        job_type: &str,
        override_cron: Option<String>,
        override_timezone: Option<String>,
        override_every_ms: Option<u64>,
        now_ms: i64,
    ) -> Result<Option<JobScheduleRecord>, JobsStoreError> {
        let mut tx = self.begin_tx().await?;
        let Some(mut record) =
            fetch_schedule_on_conn(&mut tx, &self.tenant_id, deployment_id, job_type).await?
        else {
            return Ok(None);
        };
        record.override_cron = override_cron;
        record.override_timezone = override_timezone;
        record.override_every_ms = override_every_ms;
        let (cron, every_ms, tz) = record.effective_cadence();
        let next_run_at_ms = Some(next_fire_after_ms(cron, every_ms, tz, now_ms).map_err(
            |error| JobsStoreError::Validation {
                field: "cron",
                details: error.to_string(),
            },
        )?);
        let override_every_i64 = record.override_every_ms.and_then(|v| i64::try_from(v).ok());
        sqlx::query!(
            r#"
            UPDATE trellis_jobs.jobs_schedules
            SET override_cron = $4,
                override_timezone = $5,
                override_every_ms = $6,
                next_run_at_ms = $7,
                updated_at_ms = $8
            WHERE tenant_id = $1 AND deployment_id = $2 AND job_type = $3
            "#,
            &self.tenant_id,
            deployment_id,
            job_type,
            record.override_cron.as_deref(),
            record.override_timezone.as_deref(),
            override_every_i64,
            next_run_at_ms,
            now_ms,
        )
        .execute(&mut *tx)
        .await?;
        let updated =
            fetch_schedule_on_conn(&mut tx, &self.tenant_id, deployment_id, job_type).await?;
        tx.commit().await?;
        Ok(updated)
    }

    /// Clears any operator runtime override and restores the contract default cadence.
    pub async fn reset_schedule_override(
        &self,
        deployment_id: &str,
        job_type: &str,
        now_ms: i64,
    ) -> Result<Option<JobScheduleRecord>, JobsStoreError> {
        self.set_schedule_override(deployment_id, job_type, None, None, None, now_ms)
            .await
    }

    /// Exports operator pause/override state for one deployment (for `trellis svc export`).
    pub async fn export_deployment_schedules(
        &self,
        deployment_id: &str,
    ) -> Result<Vec<ExportedScheduleState>, JobsStoreError> {
        let rows = sqlx::query!(
            r#"
            SELECT job_type, paused, override_cron, override_timezone, override_every_ms
            FROM trellis_jobs.jobs_schedules
            WHERE tenant_id = $1 AND deployment_id = $2
            ORDER BY job_type ASC
            "#,
            &self.tenant_id,
            deployment_id,
        )
        .fetch_all(&self.pool)
        .await?;

        Ok(rows
            .into_iter()
            .map(|r| ExportedScheduleState {
                job_type: r.job_type,
                paused: r.paused,
                override_cron: r.override_cron,
                override_timezone: r.override_timezone,
                override_every_ms: r.override_every_ms.and_then(|v| u64::try_from(v).ok()),
            })
            .collect())
    }

    /// Imports operator pause/override state for one deployment (for `trellis svc import`).
    pub async fn import_deployment_schedules(
        &self,
        deployment_id: &str,
        service: &str,
        states: &[ExportedScheduleState],
        now_ms: i64,
    ) -> Result<(), JobsStoreError> {
        let mut tx = self.begin_tx().await?;
        for state in states {
            let override_every_i64 = state.override_every_ms.and_then(|v| i64::try_from(v).ok());
            sqlx::query!(
                r#"
                INSERT INTO trellis_jobs.jobs_schedules (
                    tenant_id, deployment_id, service, job_type, resource_id, publish_prefix,
                    paused, override_cron, override_timezone, override_every_ms,
                    active, updated_at_ms
                ) VALUES ($1, $2, $3, $4, '', '', $5, $6, $7, $8, FALSE, $9)
                ON CONFLICT (tenant_id, deployment_id, job_type) DO UPDATE SET
                    paused = EXCLUDED.paused,
                    override_cron = EXCLUDED.override_cron,
                    override_timezone = EXCLUDED.override_timezone,
                    override_every_ms = EXCLUDED.override_every_ms,
                    next_run_at_ms = NULL,
                    updated_at_ms = EXCLUDED.updated_at_ms
                "#,
                &self.tenant_id,
                deployment_id,
                service,
                &state.job_type,
                state.paused,
                state.override_cron.as_deref(),
                state.override_timezone.as_deref(),
                override_every_i64,
                now_ms,
            )
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        Ok(())
    }
}
