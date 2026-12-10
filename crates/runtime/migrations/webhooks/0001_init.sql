-- Trellis Webhooks V1 PostgreSQL 18 schema (`trellis_webhooks`).
-- One record per request to a known webhook endpoint. Records never hold
-- header values, bodies, secrets, or signatures.

CREATE TABLE trellis_webhooks.webhook_attempts (
    tenant_id TEXT NOT NULL,
    attempt_id TEXT NOT NULL,
    deployment_id TEXT NOT NULL CHECK (length(deployment_id) > 0),
    endpoint TEXT NOT NULL CHECK (length(endpoint) > 0),
    received_at BIGINT NOT NULL CHECK (received_at >= 0),
    client_address TEXT NOT NULL,
    method TEXT NOT NULL,
    body_size BIGINT NOT NULL CHECK (body_size >= 0),
    body_sha256 TEXT NOT NULL,
    outcome TEXT NOT NULL CHECK (outcome IN (
        'accepted', 'ignored', 'duplicate', 'pending',
        'rejected', 'limited', 'unavailable', 'invalid_decision', 'expired'
    )),
    reason TEXT,
    matched_key TEXT CHECK (matched_key IN ('current', 'previous')),
    verdict TEXT CHECK (verdict IN ('accept', 'ignore', 'reject')),
    -- TRUE once the request's verifiers reached a verdict on it; FALSE for a
    -- request refused before verification (method, size, encoding, rate limits)
    -- or still waiting for it. Endpoint health reads only verdicts.
    reached_verification BOOLEAN NOT NULL DEFAULT FALSE,
    status INTEGER,
    delivery_id TEXT,
    -- The request's sequence in its deployment's intake stream, when stored there.
    stream_sequence BIGINT,
    -- Claim fence for FOR UPDATE SKIP LOCKED pending-attempt / delivery workers.
    claimed_until BIGINT,
    updated_at BIGINT NOT NULL CHECK (updated_at >= 0),
    PRIMARY KEY (tenant_id, attempt_id)
);

CREATE INDEX webhook_attempts_by_endpoint
    ON trellis_webhooks.webhook_attempts (tenant_id, deployment_id, endpoint, attempt_id);

CREATE INDEX webhook_attempts_by_outcome
    ON trellis_webhooks.webhook_attempts (tenant_id, outcome, received_at);

CREATE INDEX webhook_attempts_pending_claim
    ON trellis_webhooks.webhook_attempts (received_at, attempt_id)
    WHERE outcome = 'pending';

CREATE TABLE trellis_webhooks.webhook_secret_matches (
    tenant_id TEXT NOT NULL,
    deployment_id TEXT NOT NULL,
    endpoint TEXT NOT NULL,
    field TEXT NOT NULL,
    generation BIGINT NOT NULL CHECK (generation >= 0),
    matched_key TEXT NOT NULL CHECK (matched_key IN ('current', 'previous')),
    matched_at BIGINT NOT NULL CHECK (matched_at >= 0),
    PRIMARY KEY (tenant_id, deployment_id, endpoint, field, generation, matched_key)
);
