-- The complete job already includes its payload. Allow older publishers and
-- backups to supply the former copy, and omit it for new projection writes.
ALTER TABLE trellis_jobs.jobs_projection ALTER COLUMN payload_json DROP NOT NULL;

-- Dashboard polling needs the queue and dead letters only.
CREATE INDEX jobs_projection_queue_idx
    ON trellis_jobs.jobs_projection(tenant_id, state, queue_age_anchor_nanos) INCLUDE (deadline_nanos) WHERE state IN ('pending', 'retry', 'dead');

-- Installation-wide oldest record for storage telemetry.
CREATE INDEX jobs_projection_oldest_idx ON trellis_jobs.jobs_projection (updated_at_nanos);
