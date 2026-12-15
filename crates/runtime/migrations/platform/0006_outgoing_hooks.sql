-- One durable consumer per exact native source in a workspace. The source
-- counter fences new subscriptions out of redelivered or partially paged intake.
CREATE TABLE trellis_platform.hook_sources (
    tenant_id TEXT NOT NULL REFERENCES trellis_platform.tenants(tenant_id),
    source_id TEXT NOT NULL,
    native_api TEXT NOT NULL,
    native_generation BIGINT NOT NULL,
    event_name TEXT NOT NULL,
    subject TEXT NOT NULL,
    first_sequence BIGINT NOT NULL,
    epoch BIGINT NOT NULL,
    last_sequence BIGINT,
    last_intake BIGINT,
    possible_gap_at BIGINT,
    PRIMARY KEY (tenant_id,source_id),
    UNIQUE (tenant_id,native_api,native_generation,event_name)
);

CREATE TABLE trellis_platform.hook_destinations (
    tenant_id TEXT NOT NULL,
    subscription_id TEXT NOT NULL,
    source_id TEXT NOT NULL,
    epoch BIGINT NOT NULL,
    first_sequence BIGINT NOT NULL,
    api_id TEXT NOT NULL,
    generation BIGINT NOT NULL,
    revision BIGINT NOT NULL,
    hook TEXT NOT NULL,
    filters JSONB NOT NULL,
    url TEXT NOT NULL,
    issuer_pem TEXT,
    sealed_secret BYTEA,
    sealed_previous BYTEA,
    overlap_until BIGINT,
    version BIGINT NOT NULL DEFAULT 1,
    approved_by TEXT NOT NULL REFERENCES trellis_platform.principals(principal_id),
    created_at BIGINT NOT NULL,
    disabled_at BIGINT,
    PRIMARY KEY (tenant_id,subscription_id),
    FOREIGN KEY (tenant_id,source_id) REFERENCES trellis_platform.hook_sources(tenant_id,source_id),
    FOREIGN KEY (tenant_id,api_id,generation,revision)
        REFERENCES trellis_platform.http_revisions(tenant_id,api_id,generation,revision)
);
CREATE INDEX hook_fanout ON trellis_platform.hook_destinations(tenant_id,source_id,epoch) WHERE disabled_at IS NULL;
CREATE INDEX hook_retirement ON trellis_platform.hook_destinations(tenant_id,api_id,generation) WHERE disabled_at IS NULL;

CREATE TABLE trellis_platform.hook_intake (
    tenant_id TEXT NOT NULL,
    source_id TEXT NOT NULL,
    event_id TEXT NOT NULL,
    stream_sequence BIGINT NOT NULL,
    received_at BIGINT NOT NULL,
    selection_epoch BIGINT NOT NULL,
    next_epoch BIGINT NOT NULL DEFAULT 0,
    complete BOOLEAN NOT NULL DEFAULT FALSE,
    evidence JSONB NOT NULL,
    payload BYTEA NOT NULL,
    PRIMARY KEY (tenant_id,source_id,event_id),
    FOREIGN KEY (tenant_id,source_id) REFERENCES trellis_platform.hook_sources(tenant_id,source_id)
);
CREATE INDEX hook_intake_expiry ON trellis_platform.hook_intake(received_at) WHERE complete;

CREATE TABLE trellis_platform.hook_deliveries (
    tenant_id TEXT NOT NULL,
    delivery_id TEXT NOT NULL,
    subscription_id TEXT NOT NULL,
    source_id TEXT NOT NULL,
    event_id TEXT NOT NULL,
    body BYTEA NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('pending','sent','dead','cancelled')),
    attempts INTEGER NOT NULL DEFAULT 0,
    replays INTEGER NOT NULL DEFAULT 0,
    available_at BIGINT NOT NULL,
    created_at BIGINT NOT NULL,
    last_status INTEGER,
    lease_until BIGINT,
    PRIMARY KEY (tenant_id,delivery_id),
    UNIQUE (tenant_id,subscription_id,event_id),
    FOREIGN KEY (tenant_id,subscription_id) REFERENCES trellis_platform.hook_destinations(tenant_id,subscription_id),
    FOREIGN KEY (tenant_id,source_id,event_id) REFERENCES trellis_platform.hook_intake(tenant_id,source_id,event_id)
);
CREATE INDEX hook_delivery_due ON trellis_platform.hook_deliveries(tenant_id,available_at,delivery_id) WHERE state='pending';
CREATE INDEX hook_destination_history ON trellis_platform.hook_deliveries(tenant_id,subscription_id,delivery_id);
CREATE INDEX hook_delivery_failures ON trellis_platform.hook_deliveries(tenant_id,subscription_id,state) WHERE state IN ('dead','pending');
CREATE INDEX hook_delivery_expiry ON trellis_platform.hook_deliveries(created_at) WHERE state!='pending';
CREATE INDEX hook_delivery_evidence ON trellis_platform.hook_deliveries(tenant_id,source_id,event_id);
CREATE TABLE trellis_platform.hook_pressure (
    tenant_id TEXT PRIMARY KEY REFERENCES trellis_platform.tenants(tenant_id),
    pending INTEGER NOT NULL DEFAULT 0 CHECK (pending BETWEEN 0 AND 10000),
    bytes BIGINT NOT NULL DEFAULT 0 CHECK (bytes BETWEEN 0 AND 268435456)
);
CREATE INDEX hook_attempts ON trellis_platform.hook_deliveries(tenant_id,subscription_id,lease_until) WHERE state='pending' AND lease_until IS NOT NULL;
CREATE INDEX hook_signing_expiry ON trellis_platform.hook_destinations(overlap_until) WHERE sealed_previous IS NOT NULL;
CREATE INDEX hook_oldest_pending ON trellis_platform.hook_deliveries(tenant_id,created_at) WHERE state='pending';
CREATE INDEX hook_gap ON trellis_platform.hook_sources(tenant_id,possible_gap_at) WHERE possible_gap_at IS NOT NULL;

-- A replacement is staged alongside the active revision. Only the worker that
-- claimed the current challenge may swap in its destination and signing key.
ALTER TABLE trellis_platform.hook_destinations
    ADD COLUMN subscriber TEXT REFERENCES trellis_platform.principals(principal_id),
    ADD COLUMN customer JSONB,
    ADD COLUMN proposal JSONB,
    ADD COLUMN proposed_key BYTEA,
    ADD COLUMN verify_due BIGINT,
    ADD COLUMN verifying TEXT,
    ADD COLUMN verified BOOLEAN NOT NULL DEFAULT TRUE,
    ADD COLUMN suspended BOOLEAN NOT NULL DEFAULT FALSE;
CREATE INDEX hook_customer ON trellis_platform.hook_destinations(tenant_id,subscriber,api_id,generation,hook,subscription_id)
    WHERE subscriber IS NOT NULL;
CREATE INDEX hook_challenges ON trellis_platform.hook_destinations(tenant_id,verify_due) WHERE verify_due IS NOT NULL;

-- For delayed intake, retain the filters that applied before each broadening.
CREATE TABLE trellis_platform.hook_transitions (
    tenant_id TEXT NOT NULL,
    subscription_id TEXT NOT NULL,
    version BIGINT NOT NULL,
    last_sequence BIGINT NOT NULL,
    filters JSONB NOT NULL,
    cancelled INTEGER NOT NULL,
    changed_at BIGINT NOT NULL,
    PRIMARY KEY(tenant_id,subscription_id,version),
    FOREIGN KEY(tenant_id,subscription_id) REFERENCES trellis_platform.hook_destinations(tenant_id,subscription_id)
);
CREATE INDEX hook_transition_expiry ON trellis_platform.hook_transitions(changed_at);

CREATE FUNCTION trellis_platform.hook_allowed(workspace text, owner_id text, scope jsonb, at_second bigint)
RETURNS boolean LANGUAGE SQL STABLE AS $$
  SELECT EXISTS (
    SELECT FROM trellis_platform.http_eligible e
    JOIN trellis_platform.principals p USING(principal_id)
    JOIN trellis_platform.tenants t ON t.tenant_id=e.tenant_id
    WHERE e.tenant_id=workspace AND e.principal_id=owner_id AND p.state='active' AND t.state='active'
      AND e.capability_id=scope->'approval'->>'capability'
      AND e.identity_generation=(scope->'approval'->>'identity')::bigint
      AND e.consent_revision=(scope->'approval'->>'consent')::bigint
      AND e.api_id=scope->>'native' AND (scope->>'decision')=ANY(e.managed_hooks)
      AND (e.expires_at IS NULL OR e.expires_at>at_second))
$$;
CREATE INDEX hook_issuing_key ON trellis_platform.hook_destinations(tenant_id,(customer->>'key')) WHERE disabled_at IS NULL;
CREATE INDEX hook_unsettled_intake ON trellis_platform.hook_intake(tenant_id,received_at) WHERE NOT complete;
CREATE INDEX hook_active_mount ON trellis_platform.hook_destinations(tenant_id,(customer->>'mount')) WHERE disabled_at IS NULL;
CREATE INDEX hook_pending_mount ON trellis_platform.hook_destinations(tenant_id,(proposal->>'mount')) WHERE disabled_at IS NULL;

-- Key and subscription approvals have independent lifetimes. Review each
-- against its current capability, even after the issuing key is revoked.
CREATE INDEX hook_approval_impact ON trellis_platform.hook_destinations
    (tenant_id, (customer->'approval'->>'capability'), subscription_id)
    WHERE disabled_at IS NULL AND verified AND NOT suspended;

CREATE VIEW trellis_platform.http_consents AS
    SELECT k.tenant_id,k.key_id AS record_id,k.version,k.owner_id,c.capability_id,
           c.identity_generation,c.consent_revision,k.expires_at
    FROM trellis_platform.http_approvals c
    JOIN trellis_platform.http_keys k USING (tenant_id,key_id)
    WHERE k.verifier IS NOT NULL AND NOT k.pending_import
    UNION ALL
    SELECT tenant_id,subscription_id,version,subscriber,customer->'approval'->>'capability',
           (customer->'approval'->>'identity')::bigint,(customer->'approval'->>'consent')::bigint,NULL
    FROM trellis_platform.hook_destinations
    WHERE disabled_at IS NULL AND verified AND NOT suspended AND subscriber IS NOT NULL;

CREATE TABLE trellis_platform.http_staged_approvals (
    tenant_id TEXT NOT NULL REFERENCES trellis_platform.tenants(tenant_id),
    record_id TEXT NOT NULL,
    capability_id TEXT NOT NULL,
    package_digest TEXT NOT NULL,
    version BIGINT NOT NULL,
    identity_generation BIGINT NOT NULL,
    consent_revision BIGINT NOT NULL,
    reviewer TEXT NOT NULL REFERENCES trellis_platform.principals(principal_id),
    PRIMARY KEY (tenant_id,record_id,capability_id)
);
CREATE INDEX http_staged_activation ON trellis_platform.http_staged_approvals(capability_id,package_digest);
