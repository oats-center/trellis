//! Settled-job retention pruning for [`SqliteJobsStore`].

use rusqlite::params;
use time::format_description::well_known::Rfc3339;
use time::OffsetDateTime;

use super::projector::{fts_row_for_job, replace_fts_row};
use super::{SqliteJobsStore, SqliteJobsStoreError};

impl SqliteJobsStore {
    /// Only completed, cancelled, expired, skipped, stale and dismissed jobs
    /// are removed. Failed and dead jobs stay, because retry and replay
    /// publish their payload from this row, and so does every job still
    /// running. Returns how many jobs were removed; fewer than `batch` means
    /// none older remain.
    pub fn prune_settled_jobs(
        &self,
        cutoff: OffsetDateTime,
        batch: u64,
    ) -> Result<u64, SqliteJobsStoreError> {
        let cutoff_ns = i64::try_from(cutoff.unix_timestamp_nanos()).map_err(|_| {
            SqliteJobsStoreError::Validation {
                field: "cutoff",
                details: "outside the representable range".to_owned(),
            }
        })?;
        let batch = i64::try_from(batch).unwrap_or(i64::MAX);
        let mut connection = self
            .connection
            .lock()
            .map_err(|_| SqliteJobsStoreError::Poisoned)?;
        let transaction = connection.transaction()?;
        let settled = {
            let mut statement = transaction.prepare(
                "SELECT service, job_type, id FROM jobs_projection \
                WHERE state IN ('completed', 'cancelled', 'expired', 'skipped', 'stale', \
                'dismissed') AND updated_at_nanos < ?1 \
                ORDER BY updated_at_nanos LIMIT ?2",
            )?;
            let rows = statement
                .query_map(params![cutoff_ns, batch], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                    ))
                })?
                .collect::<Result<Vec<_>, _>>()?;
            rows
        };
        for (service, job_type, id) in &settled {
            let old_fts = fts_row_for_job(&transaction, service, job_type, id)?;
            replace_fts_row(&transaction, old_fts.as_ref(), None)?;
            for table in [
                "jobs_projection",
                "jobs_metadata_projection",
                "jobs_lineage_projection",
                "jobs_events_projection",
                "jobs_wait_projection",
            ] {
                transaction.execute(
                    &format!(
                        "DELETE FROM {table} WHERE service = ?1 AND job_type = ?2 AND id = ?3"
                    ),
                    params![service, job_type, id],
                )?;
            }
        }
        transaction.execute(
            "DELETE FROM jobs_error_projection WHERE last_seen_nanos < ?1",
            [cutoff_ns],
        )?;
        transaction.execute(
            "DELETE FROM worker_presence_projection \
            WHERE julianday(heartbeat_at) < julianday(?1)",
            [cutoff
                .format(&Rfc3339)
                .map_err(|error| SqliteJobsStoreError::Validation {
                    field: "cutoff",
                    details: error.to_string(),
                })?],
        )?;
        transaction.commit()?;
        let _ = connection.execute_batch("PRAGMA wal_checkpoint(PASSIVE); PRAGMA optimize;");
        Ok(settled.len() as u64)
    }
}
