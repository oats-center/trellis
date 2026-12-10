-- Trellis Health Projection V1 PostgreSQL 18 schema (`trellis_health`).

CREATE TABLE trellis_health.health_projection_meta (
    tenant_id TEXT PRIMARY KEY,
    projection_id TEXT NOT NULL,
    last_stream_sequence BIGINT NOT NULL DEFAULT 0,
    revision BIGINT NOT NULL DEFAULT 0,
    gap_detected BOOLEAN NOT NULL DEFAULT FALSE,
    retained_from_ns BIGINT,
    complete_since_ns BIGINT
);

CREATE TABLE trellis_health.health_latest (
    tenant_id TEXT NOT NULL,
    participant_kind TEXT NOT NULL,
    contract_id TEXT NOT NULL,
    instance_id TEXT NOT NULL,
    deployment_id TEXT NOT NULL,
    session_key TEXT NOT NULL,
    participant_name TEXT NOT NULL,
    contract_digest TEXT NOT NULL,
    reported_status TEXT NOT NULL,
    effective_status TEXT NOT NULL,
    observed_at_ns BIGINT NOT NULL,
    projected_at_ns BIGINT NOT NULL,
    heartbeat_deadline_ns BIGINT NOT NULL,
    started_at TEXT NOT NULL,
    publish_interval_ms BIGINT NOT NULL,
    runtime TEXT NOT NULL,
    runtime_version TEXT,
    version TEXT,
    latest_sample_json JSONB NOT NULL,
    stream_sequence BIGINT NOT NULL,
    PRIMARY KEY (tenant_id, participant_kind, contract_id, instance_id)
);

CREATE INDEX health_latest_contract_status_idx
    ON trellis_health.health_latest (tenant_id, participant_kind, contract_id, effective_status);

CREATE INDEX health_latest_deadline_idx
    ON trellis_health.health_latest (tenant_id, heartbeat_deadline_ns)
    WHERE effective_status != 'offline';

CREATE INDEX health_latest_deployment_idx
    ON trellis_health.health_latest (tenant_id, deployment_id);

CREATE TABLE trellis_health.health_status_intervals (
    interval_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    participant_kind TEXT NOT NULL,
    contract_id TEXT NOT NULL,
    instance_id TEXT NOT NULL,
    deployment_id TEXT NOT NULL,
    started_at_ns BIGINT NOT NULL,
    ended_at_ns BIGINT,
    reported_status TEXT NOT NULL,
    effective_status TEXT NOT NULL,
    checks_json JSONB NOT NULL,
    reason TEXT NOT NULL
);

CREATE UNIQUE INDEX health_status_intervals_open_idx
    ON trellis_health.health_status_intervals (tenant_id, participant_kind, contract_id, instance_id)
    WHERE ended_at_ns IS NULL;

CREATE INDEX health_status_intervals_window_idx
    ON trellis_health.health_status_intervals (tenant_id, participant_kind, contract_id, started_at_ns, ended_at_ns);

CREATE TABLE trellis_health.health_metric_buckets (
    tenant_id TEXT NOT NULL,
    participant_kind TEXT NOT NULL,
    contract_id TEXT NOT NULL,
    instance_id TEXT NOT NULL,
    bucket_start_ns BIGINT NOT NULL,
    sample_count BIGINT NOT NULL DEFAULT 0,
    healthy_count BIGINT NOT NULL DEFAULT 0,
    degraded_count BIGINT NOT NULL DEFAULT 0,
    unhealthy_count BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (tenant_id, participant_kind, contract_id, instance_id, bucket_start_ns)
);

CREATE TABLE trellis_health.health_check_metric_buckets (
    tenant_id TEXT NOT NULL,
    participant_kind TEXT NOT NULL,
    contract_id TEXT NOT NULL,
    instance_id TEXT NOT NULL,
    bucket_start_ns BIGINT NOT NULL,
    check_name TEXT NOT NULL,
    sample_count BIGINT NOT NULL DEFAULT 0,
    ok_count BIGINT NOT NULL DEFAULT 0,
    degraded_count BIGINT NOT NULL DEFAULT 0,
    failed_count BIGINT NOT NULL DEFAULT 0,
    latency_sum_ms DOUBLE PRECISION NOT NULL DEFAULT 0,
    latency_max_ms DOUBLE PRECISION NOT NULL DEFAULT 0,
    PRIMARY KEY (
        tenant_id,
        participant_kind,
        contract_id,
        instance_id,
        bucket_start_ns,
        check_name
    )
);

CREATE TABLE trellis_health.health_transition_outbox (
    tenant_id TEXT NOT NULL,
    event_id TEXT NOT NULL,
    participant_kind TEXT NOT NULL,
    contract_id TEXT NOT NULL,
    instance_id TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    created_at_ns BIGINT NOT NULL,
    published_at_ns BIGINT,
    attempts BIGINT NOT NULL DEFAULT 0,
    last_error TEXT,
    set_aside_at_ns BIGINT,
    PRIMARY KEY (tenant_id, event_id)
);

CREATE INDEX health_transition_outbox_pending_idx
    ON trellis_health.health_transition_outbox (tenant_id, created_at_ns)
    WHERE published_at_ns IS NULL AND set_aside_at_ns IS NULL;

CREATE TABLE trellis_health.health_rejections (
    tenant_id TEXT NOT NULL,
    stream_sequence BIGINT NOT NULL,
    subject TEXT NOT NULL,
    observed_at_ns BIGINT NOT NULL,
    reason TEXT NOT NULL,
    PRIMARY KEY (tenant_id, stream_sequence)
);
