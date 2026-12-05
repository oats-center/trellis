//! SQLite persistence for recurring job schedules and operator overrides.

use std::collections::HashSet;

use rusqlite::{params, OptionalExtension};
use trellis_runtime_support::schedule::next_fire_after_ms;

use crate::bindings::ScheduledJobBinding;

use super::{SqliteJobsStore, SqliteJobsStoreError};

/// Persisted schedule state for one `(deployment_id, job_type)` queue.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct JobScheduleRecord {
    pub deployment_id: String,
    pub service: String,
    pub job_type: String,
    pub resource_id: String,
    pub publish_prefix: String,
    pub max_deliver: i64,
    pub default_deadline_ms: Option<i64>,
    pub default_cron: Option<String>,
    pub default_timezone: Option<String>,
    pub default_every_ms: Option<u64>,
    pub override_cron: Option<String>,
    pub override_timezone: Option<String>,
    pub override_every_ms: Option<u64>,
    pub overlap: String,
    pub misfire: String,
    pub payload_json: String,
    pub paused: bool,
    pub active: bool,
    pub next_run_at_ms: Option<i64>,
    pub last_run_at_ms: Option<i64>,
    pub last_job_id: Option<String>,
    pub total_runs: u64,
    pub total_skipped_overlap: u64,
    pub total_skipped_misfire: u64,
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

/// Filter for listing persisted schedules.
#[derive(Clone, Debug, Default)]
pub struct ListSchedulesFilter {
    pub service: Option<String>,
    pub job_type: Option<String>,
    pub paused: Option<bool>,
    pub include_inactive: bool,
}

/// Portable operator schedule state carried in `trellis svc export` / `import`.
#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExportedScheduleState {
    pub job_type: String,
    pub paused: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub override_cron: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub override_timezone: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub override_every_ms: Option<u64>,
}

const SELECT_SCHEDULE_COLUMNS: &str = "deployment_id, service, job_type, resource_id, \
    publish_prefix, max_deliver, default_deadline_ms, default_cron, default_timezone, \
    default_every_ms, override_cron, override_timezone, override_every_ms, overlap, misfire, \
    payload_json, paused, active, next_run_at_ms, last_run_at_ms, last_job_id, total_runs, \
    total_skipped_overlap, total_skipped_misfire, updated_at_ms";

fn row_to_schedule(row: &rusqlite::Row<'_>) -> rusqlite::Result<JobScheduleRecord> {
    let default_every_ms: Option<i64> = row.get(9)?;
    let override_every_ms: Option<i64> = row.get(12)?;
    let paused: i64 = row.get(16)?;
    let active: i64 = row.get(17)?;
    let total_runs: i64 = row.get(21)?;
    let total_skipped_overlap: i64 = row.get(22)?;
    let total_skipped_misfire: i64 = row.get(23)?;
    Ok(JobScheduleRecord {
        deployment_id: row.get(0)?,
        service: row.get(1)?,
        job_type: row.get(2)?,
        resource_id: row.get(3)?,
        publish_prefix: row.get(4)?,
        max_deliver: row.get(5)?,
        default_deadline_ms: row.get(6)?,
        default_cron: row.get(7)?,
        default_timezone: row.get(8)?,
        default_every_ms: default_every_ms.and_then(|v| u64::try_from(v).ok()),
        override_cron: row.get(10)?,
        override_timezone: row.get(11)?,
        override_every_ms: override_every_ms.and_then(|v| u64::try_from(v).ok()),
        overlap: row.get(13)?,
        misfire: row.get(14)?,
        payload_json: row.get(15)?,
        paused: paused != 0,
        active: active != 0,
        next_run_at_ms: row.get(18)?,
        last_run_at_ms: row.get(19)?,
        last_job_id: row.get(20)?,
        total_runs: u64::try_from(total_runs).unwrap_or(0),
        total_skipped_overlap: u64::try_from(total_skipped_overlap).unwrap_or(0),
        total_skipped_misfire: u64::try_from(total_skipped_misfire).unwrap_or(0),
        updated_at_ms: row.get(24)?,
    })
}

impl SqliteJobsStore {
    /// Synchronizes active scheduled job bindings from Auth into `jobs_schedules`.
    ///
    /// - New schedules initialize `next_run_at_ms` from `now_ms`.
    /// - Existing schedules update contract defaults (`default_*`, `overlap`, `misfire`,
    ///   `payload_json`, `publish_prefix`, `max_deliver`, `default_deadline_ms`), preserving
    ///   explicit operator overrides and recomputing `next_run_at_ms` only when not overridden
    ///   and cadence changed (or when `next_run_at_ms` was unset).
    /// - Previously active schedules absent from `bindings` are marked `active = 0`.
    pub fn sync_schedules(
        &self,
        bindings: &[ScheduledJobBinding],
        now_ms: i64,
    ) -> Result<(), SqliteJobsStoreError> {
        let mut connection = self
            .connection
            .lock()
            .map_err(|_| SqliteJobsStoreError::Poisoned)?;
        let tx = connection.transaction()?;

        let mut seen: HashSet<(String, String)> = HashSet::with_capacity(bindings.len());
        for binding in bindings {
            seen.insert((binding.deployment_id.clone(), binding.job_type.clone()));
            let payload_json =
                serde_json::to_string(&binding.payload).unwrap_or_else(|_| "{}".to_owned());
            let default_every_i64 = binding.every_ms.and_then(|v| i64::try_from(v).ok());

            let existing: Option<JobScheduleRecord> = tx
                .query_row(
                    &format!(
                        "SELECT {SELECT_SCHEDULE_COLUMNS} FROM jobs_schedules \
                         WHERE deployment_id = ?1 AND job_type = ?2"
                    ),
                    params![binding.deployment_id, binding.job_type],
                    row_to_schedule,
                )
                .optional()?;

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
                tx.execute(
                    "UPDATE jobs_schedules
                     SET service = ?3,
                         resource_id = ?4,
                         publish_prefix = ?5,
                         max_deliver = ?6,
                         default_deadline_ms = ?7,
                         default_cron = ?8,
                         default_timezone = ?9,
                         default_every_ms = ?10,
                         overlap = ?11,
                         misfire = ?12,
                         payload_json = ?13,
                         active = 1,
                         next_run_at_ms = ?14,
                         updated_at_ms = ?15
                     WHERE deployment_id = ?1 AND job_type = ?2",
                    params![
                        binding.deployment_id,
                        binding.job_type,
                        binding.service,
                        binding.resource_id,
                        binding.publish_prefix,
                        binding.max_deliver,
                        binding.default_deadline_ms,
                        binding.cron,
                        binding.timezone,
                        default_every_i64,
                        binding.overlap,
                        binding.misfire,
                        payload_json,
                        next_run_at_ms,
                        now_ms,
                    ],
                )?;
            } else {
                let tz = binding.timezone.as_deref().unwrap_or("UTC");
                let next_run_at_ms =
                    next_fire_after_ms(binding.cron.as_deref(), binding.every_ms, tz, now_ms).ok();
                tx.execute(
                    "INSERT INTO jobs_schedules (
                        deployment_id, service, job_type, resource_id, publish_prefix,
                        max_deliver, default_deadline_ms, default_cron, default_timezone,
                        default_every_ms, overlap, misfire, payload_json, paused, active,
                        next_run_at_ms, updated_at_ms
                     ) VALUES (
                        ?1, ?2, ?3, ?4, ?5,
                        ?6, ?7, ?8, ?9,
                        ?10, ?11, ?12, ?13, 0, 1,
                        ?14, ?15
                     )",
                    params![
                        binding.deployment_id,
                        binding.service,
                        binding.job_type,
                        binding.resource_id,
                        binding.publish_prefix,
                        binding.max_deliver,
                        binding.default_deadline_ms,
                        binding.cron,
                        binding.timezone,
                        default_every_i64,
                        binding.overlap,
                        binding.misfire,
                        payload_json,
                        next_run_at_ms,
                        now_ms,
                    ],
                )?;
            }
        }

        // Deactivate rows that are no longer active in Auth.
        let mut stmt =
            tx.prepare("SELECT deployment_id, job_type FROM jobs_schedules WHERE active = 1")?;
        let active_keys: Vec<(String, String)> = stmt
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
            .collect::<Result<Vec<_>, _>>()?;
        drop(stmt);
        for (deployment_id, job_type) in active_keys {
            if !seen.contains(&(deployment_id.clone(), job_type.clone())) {
                tx.execute(
                    "UPDATE jobs_schedules SET active = 0, updated_at_ms = ?3
                     WHERE deployment_id = ?1 AND job_type = ?2",
                    params![deployment_id, job_type, now_ms],
                )?;
            }
        }

        tx.commit()?;
        Ok(())
    }

    /// Lists schedules matching `filter`.
    pub fn list_schedules(
        &self,
        filter: &ListSchedulesFilter,
    ) -> Result<Vec<JobScheduleRecord>, SqliteJobsStoreError> {
        let connection = self
            .connection
            .lock()
            .map_err(|_| SqliteJobsStoreError::Poisoned)?;
        let mut sql = format!("SELECT {SELECT_SCHEDULE_COLUMNS} FROM jobs_schedules WHERE 1=1");
        let mut values: Vec<rusqlite::types::Value> = Vec::new();
        if !filter.include_inactive {
            sql.push_str(" AND active = 1");
        }
        if let Some(service) = &filter.service {
            values.push(rusqlite::types::Value::Text(service.clone()));
            sql.push_str(&format!(" AND service = ?{}", values.len()));
        }
        if let Some(job_type) = &filter.job_type {
            values.push(rusqlite::types::Value::Text(job_type.clone()));
            sql.push_str(&format!(" AND job_type = ?{}", values.len()));
        }
        if let Some(paused) = filter.paused {
            values.push(rusqlite::types::Value::Integer(i64::from(paused)));
            sql.push_str(&format!(" AND paused = ?{}", values.len()));
        }
        sql.push_str(" ORDER BY service ASC, job_type ASC, deployment_id ASC");
        let mut stmt = connection.prepare(&sql)?;
        let rows = stmt
            .query_map(rusqlite::params_from_iter(values.iter()), row_to_schedule)?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    /// Fetches one schedule by `(service, job_type)` and optional `deployment_id`.
    pub fn get_schedule(
        &self,
        service: &str,
        job_type: &str,
        deployment_id: Option<&str>,
    ) -> Result<Option<JobScheduleRecord>, SqliteJobsStoreError> {
        let connection = self
            .connection
            .lock()
            .map_err(|_| SqliteJobsStoreError::Poisoned)?;
        let record = if let Some(deployment_id) = deployment_id {
            connection
                .query_row(
                    &format!(
                        "SELECT {SELECT_SCHEDULE_COLUMNS} FROM jobs_schedules \
                         WHERE deployment_id = ?1 AND service = ?2 AND job_type = ?3"
                    ),
                    params![deployment_id, service, job_type],
                    row_to_schedule,
                )
                .optional()?
        } else {
            connection
                .query_row(
                    &format!(
                        "SELECT {SELECT_SCHEDULE_COLUMNS} FROM jobs_schedules \
                         WHERE service = ?1 AND job_type = ?2 AND active = 1 \
                         ORDER BY updated_at_ms DESC LIMIT 1"
                    ),
                    params![service, job_type],
                    row_to_schedule,
                )
                .optional()?
        };
        Ok(record)
    }

    /// Lists all active, unpaused schedules with `next_run_at_ms <= now_ms`.
    pub fn list_due_schedules(
        &self,
        now_ms: i64,
    ) -> Result<Vec<JobScheduleRecord>, SqliteJobsStoreError> {
        let connection = self
            .connection
            .lock()
            .map_err(|_| SqliteJobsStoreError::Poisoned)?;
        let mut stmt = connection.prepare(&format!(
            "SELECT {SELECT_SCHEDULE_COLUMNS} FROM jobs_schedules \
             WHERE active = 1 AND paused = 0 AND next_run_at_ms IS NOT NULL \
             AND next_run_at_ms <= ?1 \
             ORDER BY next_run_at_ms ASC"
        ))?;
        let rows = stmt
            .query_map(params![now_ms], row_to_schedule)?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    /// Returns whether a previous scheduled job for `(service, job_type)` is
    /// still active (`pending`, `active`, or `retry`) in `jobs_projection`.
    pub fn has_active_scheduled_job(
        &self,
        service: &str,
        job_type: &str,
    ) -> Result<bool, SqliteJobsStoreError> {
        let connection = self
            .connection
            .lock()
            .map_err(|_| SqliteJobsStoreError::Poisoned)?;
        let count: i64 = connection.query_row(
            "SELECT COUNT(*) FROM jobs_projection
             WHERE service = ?1
               AND job_type = ?2
               AND state IN ('pending', 'active', 'retry')
               AND json_extract(job_json, '$.trigger.kind') = 'schedule'",
            params![service, job_type],
            |row| row.get(0),
        )?;
        Ok(count > 0)
    }

    /// Records a scheduled job fire and advances `next_run_at_ms`.
    #[allow(clippy::too_many_arguments)]
    pub fn record_schedule_fire(
        &self,
        deployment_id: &str,
        job_type: &str,
        fired_slot_ms: i64,
        next_run_at_ms: i64,
        job_id: &str,
        skipped_misfire_delta: u64,
        now_ms: i64,
    ) -> Result<(), SqliteJobsStoreError> {
        let connection = self
            .connection
            .lock()
            .map_err(|_| SqliteJobsStoreError::Poisoned)?;
        let delta = i64::try_from(skipped_misfire_delta).unwrap_or(i64::MAX);
        connection.execute(
            "UPDATE jobs_schedules
             SET last_run_at_ms = ?3,
                 last_job_id = ?4,
                 next_run_at_ms = ?5,
                 total_runs = total_runs + 1,
                 total_skipped_misfire = total_skipped_misfire + ?6,
                 updated_at_ms = ?7
             WHERE deployment_id = ?1 AND job_type = ?2",
            params![
                deployment_id,
                job_type,
                fired_slot_ms,
                job_id,
                next_run_at_ms,
                delta,
                now_ms,
            ],
        )?;
        Ok(())
    }

    /// Records a manual immediate trigger without altering `next_run_at_ms`.
    pub fn record_schedule_manual_trigger(
        &self,
        deployment_id: &str,
        job_type: &str,
        job_id: &str,
        now_ms: i64,
    ) -> Result<Option<JobScheduleRecord>, SqliteJobsStoreError> {
        let connection = self
            .connection
            .lock()
            .map_err(|_| SqliteJobsStoreError::Poisoned)?;
        connection.execute(
            "UPDATE jobs_schedules
             SET last_run_at_ms = ?3,
                 last_job_id = ?4,
                 total_runs = total_runs + 1,
                 updated_at_ms = ?3
             WHERE deployment_id = ?1 AND job_type = ?2",
            params![deployment_id, job_type, now_ms, job_id],
        )?;
        let updated = connection
            .query_row(
                &format!(
                    "SELECT {SELECT_SCHEDULE_COLUMNS} FROM jobs_schedules \
                     WHERE deployment_id = ?1 AND job_type = ?2"
                ),
                params![deployment_id, job_type],
                row_to_schedule,
            )
            .optional()?;
        Ok(updated)
    }

    /// Records a skipped tick (overlap and/or misfire) and advances `next_run_at_ms`.
    pub fn record_schedule_skip(
        &self,
        deployment_id: &str,
        job_type: &str,
        next_run_at_ms: i64,
        skipped_overlap_delta: u64,
        skipped_misfire_delta: u64,
        now_ms: i64,
    ) -> Result<(), SqliteJobsStoreError> {
        let connection = self
            .connection
            .lock()
            .map_err(|_| SqliteJobsStoreError::Poisoned)?;
        let overlap_d = i64::try_from(skipped_overlap_delta).unwrap_or(i64::MAX);
        let misfire_d = i64::try_from(skipped_misfire_delta).unwrap_or(i64::MAX);
        connection.execute(
            "UPDATE jobs_schedules
             SET next_run_at_ms = ?3,
                 total_skipped_overlap = total_skipped_overlap + ?4,
                 total_skipped_misfire = total_skipped_misfire + ?5,
                 updated_at_ms = ?6
             WHERE deployment_id = ?1 AND job_type = ?2",
            params![
                deployment_id,
                job_type,
                next_run_at_ms,
                overlap_d,
                misfire_d,
                now_ms,
            ],
        )?;
        Ok(())
    }

    /// Pauses or resumes a schedule. Resuming recomputes `next_run_at_ms` strictly
    /// after `now_ms` so paused downtime never floods catch-up runs.
    pub fn set_schedule_paused(
        &self,
        deployment_id: &str,
        job_type: &str,
        paused: bool,
        now_ms: i64,
    ) -> Result<Option<JobScheduleRecord>, SqliteJobsStoreError> {
        let connection = self
            .connection
            .lock()
            .map_err(|_| SqliteJobsStoreError::Poisoned)?;
        let existing: Option<JobScheduleRecord> = connection
            .query_row(
                &format!(
                    "SELECT {SELECT_SCHEDULE_COLUMNS} FROM jobs_schedules \
                     WHERE deployment_id = ?1 AND job_type = ?2"
                ),
                params![deployment_id, job_type],
                row_to_schedule,
            )
            .optional()?;
        let Some(record) = existing else {
            return Ok(None);
        };
        let next_run_at_ms = if paused {
            record.next_run_at_ms
        } else {
            let (cron, every_ms, tz) = record.effective_cadence();
            next_fire_after_ms(cron, every_ms, tz, now_ms).ok()
        };
        connection.execute(
            "UPDATE jobs_schedules
             SET paused = ?3,
                 next_run_at_ms = ?4,
                 updated_at_ms = ?5
             WHERE deployment_id = ?1 AND job_type = ?2",
            params![
                deployment_id,
                job_type,
                i64::from(paused),
                next_run_at_ms,
                now_ms,
            ],
        )?;
        let updated = connection
            .query_row(
                &format!(
                    "SELECT {SELECT_SCHEDULE_COLUMNS} FROM jobs_schedules \
                     WHERE deployment_id = ?1 AND job_type = ?2"
                ),
                params![deployment_id, job_type],
                row_to_schedule,
            )
            .optional()?;
        Ok(updated)
    }

    /// Applies an operator runtime override (`cron`/`timezone` OR `every_ms`)
    /// and recomputes `next_run_at_ms` from `now_ms`.
    pub fn set_schedule_override(
        &self,
        deployment_id: &str,
        job_type: &str,
        override_cron: Option<String>,
        override_timezone: Option<String>,
        override_every_ms: Option<u64>,
        now_ms: i64,
    ) -> Result<Option<JobScheduleRecord>, SqliteJobsStoreError> {
        let connection = self
            .connection
            .lock()
            .map_err(|_| SqliteJobsStoreError::Poisoned)?;
        let existing: Option<JobScheduleRecord> = connection
            .query_row(
                &format!(
                    "SELECT {SELECT_SCHEDULE_COLUMNS} FROM jobs_schedules \
                     WHERE deployment_id = ?1 AND job_type = ?2"
                ),
                params![deployment_id, job_type],
                row_to_schedule,
            )
            .optional()?;
        let Some(mut record) = existing else {
            return Ok(None);
        };
        record.override_cron = override_cron;
        record.override_timezone = override_timezone;
        record.override_every_ms = override_every_ms;
        let (cron, every_ms, tz) = record.effective_cadence();
        let next_run_at_ms = Some(next_fire_after_ms(cron, every_ms, tz, now_ms).map_err(
            |error| SqliteJobsStoreError::Validation {
                field: "cron",
                details: error.to_string(),
            },
        )?);
        let override_every_i64 = record.override_every_ms.and_then(|v| i64::try_from(v).ok());
        connection.execute(
            "UPDATE jobs_schedules
             SET override_cron = ?3,
                 override_timezone = ?4,
                 override_every_ms = ?5,
                 next_run_at_ms = ?6,
                 updated_at_ms = ?7
             WHERE deployment_id = ?1 AND job_type = ?2",
            params![
                deployment_id,
                job_type,
                record.override_cron,
                record.override_timezone,
                override_every_i64,
                next_run_at_ms,
                now_ms,
            ],
        )?;
        let updated = connection
            .query_row(
                &format!(
                    "SELECT {SELECT_SCHEDULE_COLUMNS} FROM jobs_schedules \
                     WHERE deployment_id = ?1 AND job_type = ?2"
                ),
                params![deployment_id, job_type],
                row_to_schedule,
            )
            .optional()?;
        Ok(updated)
    }

    /// Clears any operator runtime override and restores the contract default cadence.
    pub fn reset_schedule_override(
        &self,
        deployment_id: &str,
        job_type: &str,
        now_ms: i64,
    ) -> Result<Option<JobScheduleRecord>, SqliteJobsStoreError> {
        self.set_schedule_override(deployment_id, job_type, None, None, None, now_ms)
    }

    /// Exports operator pause/override state for one deployment (for `trellis svc export`).
    pub fn export_deployment_schedules(
        &self,
        deployment_id: &str,
    ) -> Result<Vec<ExportedScheduleState>, SqliteJobsStoreError> {
        let connection = self
            .connection
            .lock()
            .map_err(|_| SqliteJobsStoreError::Poisoned)?;
        let mut stmt = connection.prepare(
            "SELECT job_type, paused, override_cron, override_timezone, override_every_ms
             FROM jobs_schedules
             WHERE deployment_id = ?1
             ORDER BY job_type ASC",
        )?;
        let rows = stmt
            .query_map(params![deployment_id], |row| {
                let paused: i64 = row.get(1)?;
                let override_every_ms: Option<i64> = row.get(4)?;
                Ok(ExportedScheduleState {
                    job_type: row.get(0)?,
                    paused: paused != 0,
                    override_cron: row.get(2)?,
                    override_timezone: row.get(3)?,
                    override_every_ms: override_every_ms.and_then(|v| u64::try_from(v).ok()),
                })
            })?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    /// Imports operator pause/override state for one deployment (for `trellis svc import`).
    pub fn import_deployment_schedules(
        &self,
        deployment_id: &str,
        service: &str,
        states: &[ExportedScheduleState],
        now_ms: i64,
    ) -> Result<(), SqliteJobsStoreError> {
        let connection = self
            .connection
            .lock()
            .map_err(|_| SqliteJobsStoreError::Poisoned)?;
        for state in states {
            let override_every_i64 = state.override_every_ms.and_then(|v| i64::try_from(v).ok());
            connection.execute(
                "INSERT INTO jobs_schedules (
                    deployment_id, service, job_type, resource_id, publish_prefix,
                    paused, override_cron, override_timezone, override_every_ms,
                    active, updated_at_ms
                 ) VALUES (?1, ?2, ?3, '', '', ?4, ?5, ?6, ?7, 0, ?8)
                 ON CONFLICT(deployment_id, job_type) DO UPDATE SET
                    paused = excluded.paused,
                    override_cron = excluded.override_cron,
                    override_timezone = excluded.override_timezone,
                    override_every_ms = excluded.override_every_ms,
                    next_run_at_ms = NULL,
                    updated_at_ms = excluded.updated_at_ms",
                params![
                    deployment_id,
                    service,
                    state.job_type,
                    i64::from(state.paused),
                    state.override_cron,
                    state.override_timezone,
                    override_every_i64,
                    now_ms,
                ],
            )?;
        }
        Ok(())
    }
}
