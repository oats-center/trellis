-- Trellis Events Projection V1 PostgreSQL 18 schema (`trellis_events`).
-- Consolidated Postgres-native model: 4 tables, 0 triggers.

CREATE TABLE trellis_events.projection_checkpoints (
    tenant_id TEXT PRIMARY KEY,
    events_stream_sequence BIGINT NOT NULL DEFAULT 0,
    dlq_stream_sequence BIGINT NOT NULL DEFAULT 0,
    metadata JSONB NOT NULL DEFAULT '{}'::jsonb
);

CREATE TABLE trellis_events.events (
    tenant_id TEXT NOT NULL,
    stream_sequence BIGINT NOT NULL,
    event_id TEXT,
    event_time TEXT NOT NULL,
    event_time_ns BIGINT NOT NULL,
    subject TEXT NOT NULL,
    owner_contract_id TEXT,
    owner_event_name TEXT,
    resolution TEXT NOT NULL,
    verification_status TEXT NOT NULL,
    publisher_kind TEXT,
    publisher_deployment_id TEXT,
    publisher_instance_id TEXT,
    publisher_participant_id TEXT,
    publisher_principal_id TEXT,
    publisher_connection_id TEXT,
    publisher_login_session_id TEXT,
    authorization_context_digest TEXT,
    trace_id TEXT,
    traceparent TEXT,
    payload_size_bytes BIGINT NOT NULL,
    payload_bytes BYTEA NOT NULL,
    headers_json JSONB NOT NULL,
    payload_json JSONB,
    payload_text TEXT,
    decode_error TEXT,
    projected_at TEXT NOT NULL,
    projected_at_ns BIGINT NOT NULL,
    PRIMARY KEY (tenant_id, stream_sequence)
);

CREATE INDEX idx_events_event_id
    ON trellis_events.events (tenant_id, event_id)
    WHERE event_id IS NOT NULL;
CREATE INDEX idx_events_event_time
    ON trellis_events.events (tenant_id, event_time_ns DESC, stream_sequence DESC);
CREATE INDEX idx_events_payload_size
    ON trellis_events.events (tenant_id, payload_size_bytes DESC, stream_sequence DESC);
CREATE INDEX idx_events_subject
    ON trellis_events.events (tenant_id, subject);
CREATE INDEX idx_events_owner
    ON trellis_events.events (tenant_id, owner_contract_id, owner_event_name);
CREATE INDEX idx_events_publisher_deployment
    ON trellis_events.events (tenant_id, publisher_deployment_id);
CREATE INDEX idx_events_publisher_participant
    ON trellis_events.events (tenant_id, publisher_participant_id);
CREATE INDEX idx_events_trace
    ON trellis_events.events (tenant_id, trace_id);
CREATE INDEX idx_events_resolution
    ON trellis_events.events (tenant_id, resolution);
CREATE INDEX idx_events_verification
    ON trellis_events.events (tenant_id, verification_status);
CREATE INDEX idx_events_authorization_context
    ON trellis_events.events (tenant_id, authorization_context_digest);
CREATE INDEX idx_events_publisher_connection
    ON trellis_events.events (tenant_id, publisher_connection_id);
CREATE INDEX idx_events_payload_json_gin
    ON trellis_events.events USING GIN (payload_json jsonb_path_ops)
    WHERE payload_json IS NOT NULL;

CREATE TABLE trellis_events.consumer_dead_letters (
    tenant_id TEXT NOT NULL,
    id TEXT NOT NULL,
    resource_id TEXT NOT NULL,
    revision BIGINT NOT NULL,
    generation BIGINT NOT NULL,
    state TEXT NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    updated_at_ns BIGINT NOT NULL,
    original_stream TEXT NOT NULL,
    original_sequence BIGINT NOT NULL,
    original_record_sequence BIGINT NOT NULL,
    event_id TEXT,
    subject TEXT NOT NULL,
    payload_bytes BYTEA NOT NULL,
    headers_json JSONB NOT NULL,
    api_id TEXT,
    event_name TEXT,
    context_digest TEXT,
    verification_status TEXT NOT NULL,
    deliveries BIGINT NOT NULL,
    last_error TEXT,
    replay_stream_sequence BIGINT,
    last_journal_sequence BIGINT NOT NULL,
    -- Ordered operator transition history [{journalSequence, revision, state, occurredAt}].
    transitions JSONB NOT NULL DEFAULT '[]'::jsonb,
    PRIMARY KEY (tenant_id, id)
);

CREATE INDEX idx_consumer_dead_letters_resource_state
    ON trellis_events.consumer_dead_letters (tenant_id, resource_id, state, updated_at_ns DESC, id);
CREATE INDEX idx_consumer_dead_letters_state
    ON trellis_events.consumer_dead_letters (tenant_id, state, updated_at_ns DESC, id);
CREATE INDEX idx_consumer_dead_letters_original
    ON trellis_events.consumer_dead_letters (tenant_id, original_stream, original_sequence);

CREATE TABLE trellis_events.consumer_dlq_commands (
    tenant_id TEXT NOT NULL,
    request_id TEXT NOT NULL,
    request_digest TEXT NOT NULL,
    dead_letter_id TEXT NOT NULL,
    revision BIGINT NOT NULL,
    generation BIGINT NOT NULL,
    state TEXT NOT NULL,
    journal_sequence BIGINT NOT NULL,
    PRIMARY KEY (tenant_id, dead_letter_id, request_id)
);
