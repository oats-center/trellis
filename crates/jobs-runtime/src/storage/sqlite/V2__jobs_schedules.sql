-- Recurring job schedules and operator overrides.
CREATE TABLE IF NOT EXISTS jobs_schedules (
    deployment_id TEXT NOT NULL,
    service TEXT NOT NULL,
    job_type TEXT NOT NULL,
    resource_id TEXT NOT NULL,
    publish_prefix TEXT NOT NULL,
    max_deliver INTEGER NOT NULL DEFAULT 5,
    default_deadline_ms INTEGER,
    default_cron TEXT,
    default_timezone TEXT,
    default_every_ms INTEGER,
    override_cron TEXT,
    override_timezone TEXT,
    override_every_ms INTEGER,
    overlap TEXT NOT NULL DEFAULT 'skip',
    misfire TEXT NOT NULL DEFAULT 'skip',
    payload_json TEXT NOT NULL DEFAULT '{}',
    paused INTEGER NOT NULL DEFAULT 0,
    active INTEGER NOT NULL DEFAULT 1,
    next_run_at_ms INTEGER,
    last_run_at_ms INTEGER,
    last_job_id TEXT,
    total_runs INTEGER NOT NULL DEFAULT 0,
    total_skipped_overlap INTEGER NOT NULL DEFAULT 0,
    total_skipped_misfire INTEGER NOT NULL DEFAULT 0,
    updated_at_ms INTEGER NOT NULL,
    PRIMARY KEY (deployment_id, job_type)
);

CREATE INDEX IF NOT EXISTS idx_jobs_schedules_due
    ON jobs_schedules (active, paused, next_run_at_ms);

CREATE INDEX IF NOT EXISTS idx_jobs_schedules_service_job
    ON jobs_schedules (service, job_type);
