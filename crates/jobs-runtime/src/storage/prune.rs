//! Settled-job retention pruning for [`JobsStore`].

use time::format_description::well_known::Rfc3339;
use time::OffsetDateTime;

use super::{u64_to_i64, JobsStore, JobsStoreError};

impl JobsStore {
    /// Removes up to `batch` settled jobs last changed before `cutoff`, along
    /// with their timeline, metadata, lineage, and wait rows, and drops error
    /// aggregates and worker presence records last seen before `cutoff`.
    ///
    /// Only `completed`, `cancelled`, `expired`, `skipped`, `stale`, and
    /// `dismissed` jobs are removed. `failed` and `dead` jobs stay because
    /// retry and replay publish their payload from this row, and active/pending
    /// jobs stay while running. Returns how many jobs were removed; fewer than
    /// `batch` means no older settled jobs remain.
    pub async fn prune_settled_jobs(
        &self,
        cutoff: OffsetDateTime,
        batch: u64,
    ) -> Result<u64, JobsStoreError> {
        let cutoff_ns = i64::try_from(cutoff.unix_timestamp_nanos()).map_err(|_| {
            JobsStoreError::Validation {
                field: "cutoff",
                details: "outside the representable range".to_owned(),
            }
        })?;
        let cutoff_rfc = cutoff
            .format(&Rfc3339)
            .map_err(|error| JobsStoreError::Validation {
                field: "cutoff",
                details: error.to_string(),
            })?;
        let batch_i64 = u64_to_i64(batch);

        let mut tx = self.begin_tx().await?;

        let settled = sqlx::query!(
            r#"
            SELECT service, job_type, id
            FROM trellis_jobs.jobs_projection
            WHERE tenant_id = $1
              AND state IN ('completed', 'cancelled', 'expired', 'skipped', 'stale', 'dismissed')
              AND updated_at_nanos < $2
            ORDER BY updated_at_nanos ASC
            LIMIT $3
            FOR UPDATE SKIP LOCKED
            "#,
            &self.tenant_id,
            cutoff_ns,
            batch_i64,
        )
        .fetch_all(&mut *tx)
        .await?;

        if !settled.is_empty() {
            let services: Vec<String> = settled.iter().map(|r| r.service.clone()).collect();
            let job_types: Vec<String> = settled.iter().map(|r| r.job_type.clone()).collect();
            let ids: Vec<String> = settled.iter().map(|r| r.id.clone()).collect();

            sqlx::query!(
                r#"
                DELETE FROM trellis_jobs.jobs_wait_projection
                WHERE tenant_id = $1
                  AND (service, job_type, id) IN (
                      SELECT * FROM UNNEST($2::text[], $3::text[], $4::text[])
                  )
                "#,
                &self.tenant_id,
                &services,
                &job_types,
                &ids,
            )
            .execute(&mut *tx)
            .await?;

            sqlx::query!(
                r#"
                DELETE FROM trellis_jobs.jobs_events_projection
                WHERE tenant_id = $1
                  AND (service, job_type, id) IN (
                      SELECT * FROM UNNEST($2::text[], $3::text[], $4::text[])
                  )
                "#,
                &self.tenant_id,
                &services,
                &job_types,
                &ids,
            )
            .execute(&mut *tx)
            .await?;

            sqlx::query!(
                r#"
                DELETE FROM trellis_jobs.jobs_projection
                WHERE tenant_id = $1
                  AND (service, job_type, id) IN (
                      SELECT * FROM UNNEST($2::text[], $3::text[], $4::text[])
                  )
                "#,
                &self.tenant_id,
                &services,
                &job_types,
                &ids,
            )
            .execute(&mut *tx)
            .await?;
        }

        sqlx::query!(
            r#"
            DELETE FROM trellis_jobs.jobs_error_projection
            WHERE tenant_id = $1 AND last_seen_nanos < $2
            "#,
            &self.tenant_id,
            cutoff_ns,
        )
        .execute(&mut *tx)
        .await?;

        // Older workers could persist malformed timestamps. Discard those
        // observations without rolling back cleanup for the entire tenant.
        sqlx::query!(
            r#"
            DELETE FROM trellis_jobs.worker_presence_projection
            WHERE tenant_id = $1
              AND CASE WHEN pg_input_is_valid(heartbeat_at, 'timestamptz')
                       THEN heartbeat_at::timestamptz < ($2::text)::timestamptz
                       ELSE TRUE END
            "#,
            &self.tenant_id,
            &cutoff_rfc,
        )
        .execute(&mut *tx)
        .await?;

        tx.commit().await?;
        Ok(settled.len() as u64)
    }
}
