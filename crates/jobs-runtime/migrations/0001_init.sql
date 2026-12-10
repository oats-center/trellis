-- Trellis Jobs Projection & Schedules V1 PostgreSQL 18 schema (`trellis_jobs`).
-- Consolidated Postgres-native model: 7 tables (1:1 metadata & lineage folded into jobs_projection).

CREATE TABLE trellis_jobs.jobs_projection_checkpoint (
    tenant_id TEXT PRIMARY KEY,
    projection_id TEXT,
    last_projected_sequence BIGINT NOT NULL DEFAULT 0
);

CREATE TABLE trellis_jobs.jobs_projection (
    tenant_id TEXT NOT NULL,
    service TEXT NOT NULL,
    job_type TEXT NOT NULL,
    id TEXT NOT NULL,
    state TEXT NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    updated_at_nanos BIGINT NOT NULL,
    request_id TEXT,
    trace_id TEXT,
    traceparent TEXT,
    started_at_nanos BIGINT,
    completed_at_nanos BIGINT,
    created_at_nanos BIGINT,
    runtime_ms BIGINT,
    queue_age_anchor_nanos BIGINT,
    -- Current run enqueue and first-start timestamps preserved across replays
    -- even when timeline display pages truncate earlier history (#271).
    current_run_enqueued_at TEXT,
    current_run_started_at TEXT,
    last_error_message TEXT,
    last_error_fingerprint TEXT,
    deadline TEXT,
    deadline_nanos BIGINT,
    -- Concurrency, queue-policy, and lineage columns (folded 1:1 from metadata/lineage).
    concurrency_key TEXT,
    concurrency_key_hash TEXT,
    concurrency_instance_id TEXT,
    concurrency_heartbeat_at TEXT,
    concurrency_lease_expires_at TEXT,
    concurrency_stale_takeover_count BIGINT,
    queue_policy_outcome TEXT,
    queue_policy_reason TEXT,
    queue_policy_existing_job_id TEXT,
    queue_policy_replaced_job_id TEXT,
    parent_job_id TEXT,
    root_job_id TEXT,
    operation_id TEXT,
    trigger_kind TEXT,
    trigger_id TEXT,
    payload_json JSONB NOT NULL,
    job_json JSONB NOT NULL,
    search_text TEXT NOT NULL DEFAULT '',
    search_tsv TSVECTOR GENERATED ALWAYS AS (
        to_tsvector(
            'simple',
            coalesce(service, '') || ' ' ||
            coalesce(job_type, '') || ' ' ||
            coalesce(id, '') || ' ' ||
            coalesce(state, '') || ' ' ||
            coalesce(request_id, '') || ' ' ||
            coalesce(trace_id, '') || ' ' ||
            coalesce(traceparent, '') || ' ' ||
            coalesce(concurrency_key, '') || ' ' ||
            coalesce(queue_policy_reason, '') || ' ' ||
            coalesce(last_error_message, '') || ' ' ||
            coalesce(search_text, '')
        )
    ) STORED,
    PRIMARY KEY (tenant_id, service, job_type, id),
    UNIQUE (tenant_id, id)
);

CREATE INDEX idx_jobs_projection_workbench_updated
    ON trellis_jobs.jobs_projection (tenant_id, updated_at_nanos DESC, service ASC, job_type ASC, id ASC);
CREATE INDEX idx_jobs_projection_workbench_service_type_state
    ON trellis_jobs.jobs_projection (tenant_id, service, job_type, state, updated_at_nanos DESC);
CREATE INDEX idx_jobs_projection_created
    ON trellis_jobs.jobs_projection (tenant_id, created_at_nanos ASC, service ASC, job_type ASC, id ASC);
CREATE INDEX idx_jobs_projection_runtime
    ON trellis_jobs.jobs_projection (tenant_id, runtime_ms DESC, updated_at_nanos DESC);
CREATE INDEX idx_jobs_projection_trace
    ON trellis_jobs.jobs_projection (tenant_id, trace_id, updated_at_nanos DESC);
CREATE INDEX idx_jobs_projection_error_fingerprint
    ON trellis_jobs.jobs_projection (tenant_id, last_error_fingerprint, updated_at_nanos DESC);
CREATE INDEX idx_jobs_projection_concurrency_key
    ON trellis_jobs.jobs_projection (tenant_id, service, job_type, concurrency_key, updated_at_nanos DESC)
    WHERE concurrency_key IS NOT NULL;
CREATE INDEX idx_jobs_projection_parent
    ON trellis_jobs.jobs_projection (tenant_id, parent_job_id)
    WHERE parent_job_id IS NOT NULL;
CREATE INDEX idx_jobs_projection_root
    ON trellis_jobs.jobs_projection (tenant_id, root_job_id)
    WHERE root_job_id IS NOT NULL;
CREATE INDEX idx_jobs_projection_operation
    ON trellis_jobs.jobs_projection (tenant_id, operation_id)
    WHERE operation_id IS NOT NULL;
CREATE INDEX idx_jobs_projection_trigger
    ON trellis_jobs.jobs_projection (tenant_id, trigger_kind, updated_at_nanos DESC)
    WHERE trigger_kind IS NOT NULL;
CREATE INDEX idx_jobs_projection_search_tsv
    ON trellis_jobs.jobs_projection USING GIN (search_tsv);

CREATE TABLE trellis_jobs.worker_presence_projection (
    tenant_id TEXT NOT NULL,
    service TEXT NOT NULL,
    job_type TEXT NOT NULL,
    instance_id TEXT NOT NULL,
    concurrency BIGINT,
    version TEXT,
    heartbeat_at TEXT NOT NULL,
    record_json JSONB NOT NULL,
    PRIMARY KEY (tenant_id, service, job_type, instance_id)
);

CREATE INDEX idx_worker_presence_fresh
    ON trellis_jobs.worker_presence_projection (tenant_id, heartbeat_at DESC, service ASC, job_type ASC, instance_id ASC);

CREATE TABLE trellis_jobs.jobs_events_projection (
    tenant_id TEXT NOT NULL,
    service TEXT NOT NULL,
    job_type TEXT NOT NULL,
    id TEXT NOT NULL,
    sequence BIGINT NOT NULL,
    event_type TEXT NOT NULL,
    state TEXT NOT NULL,
    previous_state TEXT,
    timestamp TEXT NOT NULL,
    timestamp_nanos BIGINT NOT NULL,
    tries BIGINT NOT NULL,
    message TEXT,
    error_message TEXT,
    progress_json JSONB,
    logs_json JSONB,
    worker_instance_id TEXT,
    raw_event_json TEXT NOT NULL,
    projected BOOLEAN,
    reason TEXT,
    source_sequence BIGINT,
    PRIMARY KEY (tenant_id, service, job_type, id, sequence),
    UNIQUE (tenant_id, source_sequence)
);

CREATE INDEX idx_jobs_events_projection_job_time
    ON trellis_jobs.jobs_events_projection (tenant_id, service, job_type, id, timestamp_nanos ASC, sequence ASC);
CREATE INDEX idx_jobs_events_projection_id_time
    ON trellis_jobs.jobs_events_projection (tenant_id, id, timestamp_nanos ASC, sequence ASC);
CREATE INDEX idx_jobs_events_projection_type_time
    ON trellis_jobs.jobs_events_projection (tenant_id, event_type, timestamp_nanos DESC);

CREATE TABLE trellis_jobs.jobs_wait_projection (
    tenant_id TEXT NOT NULL,
    service TEXT NOT NULL,
    job_type TEXT NOT NULL,
    id TEXT NOT NULL,
    wait_id TEXT NOT NULL,
    started_at TEXT NOT NULL,
    target_kind TEXT NOT NULL,
    target_id TEXT,
    target_service TEXT,
    target_type TEXT,
    wait_edge_json JSONB NOT NULL,
    PRIMARY KEY (tenant_id, service, job_type, id, wait_id)
);

CREATE INDEX idx_jobs_wait_projection_job
    ON trellis_jobs.jobs_wait_projection (tenant_id, id, started_at ASC, wait_id ASC);
CREATE INDEX idx_jobs_wait_projection_target_job
    ON trellis_jobs.jobs_wait_projection (tenant_id, target_kind, target_id);

CREATE TABLE trellis_jobs.jobs_error_projection (
    tenant_id TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    message TEXT NOT NULL,
    first_seen TEXT NOT NULL,
    first_seen_nanos BIGINT NOT NULL,
    last_seen TEXT NOT NULL,
    last_seen_nanos BIGINT NOT NULL,
    occurrence_count BIGINT NOT NULL,
    sample_service TEXT NOT NULL,
    sample_job_type TEXT NOT NULL,
    sample_state TEXT NOT NULL,
    PRIMARY KEY (tenant_id, fingerprint)
);

CREATE INDEX idx_jobs_error_projection_last_seen
    ON trellis_jobs.jobs_error_projection (tenant_id, last_seen_nanos DESC);

-- Recurring job schedules and operator overrides.
CREATE TABLE trellis_jobs.jobs_schedules (
    tenant_id TEXT NOT NULL,
    deployment_id TEXT NOT NULL,
    service TEXT NOT NULL,
    job_type TEXT NOT NULL,
    resource_id TEXT NOT NULL,
    publish_prefix TEXT NOT NULL,
    max_deliver BIGINT NOT NULL DEFAULT 5,
    default_deadline_ms BIGINT,
    default_cron TEXT,
    default_timezone TEXT,
    default_every_ms BIGINT,
    override_cron TEXT,
    override_timezone TEXT,
    override_every_ms BIGINT,
    overlap TEXT NOT NULL DEFAULT 'skip',
    misfire TEXT NOT NULL DEFAULT 'skip',
    payload_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    paused BOOLEAN NOT NULL DEFAULT FALSE,
    active BOOLEAN NOT NULL DEFAULT TRUE,
    next_run_at_ms BIGINT,
    last_run_at_ms BIGINT,
    last_job_id TEXT,
    total_runs BIGINT NOT NULL DEFAULT 0,
    total_skipped_overlap BIGINT NOT NULL DEFAULT 0,
    total_skipped_misfire BIGINT NOT NULL DEFAULT 0,
    updated_at_ms BIGINT NOT NULL,
    PRIMARY KEY (tenant_id, deployment_id, job_type)
);

CREATE INDEX idx_jobs_schedules_due
    ON trellis_jobs.jobs_schedules (active, paused, next_run_at_ms)
    WHERE active = TRUE AND paused = FALSE AND next_run_at_ms IS NOT NULL;

CREATE INDEX idx_jobs_schedules_service_job
    ON trellis_jobs.jobs_schedules (tenant_id, service, job_type);
