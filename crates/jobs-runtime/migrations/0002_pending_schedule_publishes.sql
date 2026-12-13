-- Durable outbox for claimed scheduled job publishes (#274).
-- Claimed slots are inserted inside the same transaction that advances
-- trellis_jobs.jobs_schedules, and deleted only after JetStream acks the
-- deterministic Nats-Msg-Id publish.
CREATE TABLE trellis_jobs.pending_schedule_publishes (
    tenant_id TEXT NOT NULL,
    msg_id TEXT NOT NULL,
    deployment_id TEXT NOT NULL,
    job_type TEXT NOT NULL,
    job_id TEXT NOT NULL,
    fired_slot_ms BIGINT NOT NULL,
    schedule_json JSONB NOT NULL,
    created_at_ms BIGINT NOT NULL,
    attempts BIGINT NOT NULL DEFAULT 0,
    next_attempt_ms BIGINT NOT NULL,
    last_error TEXT,
    PRIMARY KEY (tenant_id, msg_id)
);

CREATE INDEX idx_pending_schedule_publishes_due
    ON trellis_jobs.pending_schedule_publishes (tenant_id, next_attempt_ms ASC, created_at_ms ASC);
