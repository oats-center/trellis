-- One logical installation per generation. References from credentials and
-- publications survive retirement without following a reinstall.
CREATE TABLE trellis_platform.http_apis (
    tenant_id TEXT NOT NULL REFERENCES trellis_platform.tenants(tenant_id),
    api_id TEXT NOT NULL,
    generation BIGINT NOT NULL CHECK (generation > 0),
    revision BIGINT NOT NULL CHECK (revision > 0),
    retired BOOLEAN NOT NULL DEFAULT FALSE,
    PRIMARY KEY (tenant_id, api_id, generation)
);
CREATE UNIQUE INDEX http_apis_active ON trellis_platform.http_apis (tenant_id, api_id) WHERE NOT retired;

CREATE TABLE trellis_platform.http_revisions (
    tenant_id TEXT NOT NULL,
    api_id TEXT NOT NULL,
    generation BIGINT NOT NULL,
    revision BIGINT NOT NULL CHECK (revision > 0),
    evidence TEXT NOT NULL,
    openapi JSONB NOT NULL,
    accepted_at BIGINT NOT NULL,
    accepted_by TEXT NOT NULL REFERENCES trellis_platform.principals(principal_id),
    PRIMARY KEY (tenant_id, api_id, generation, revision),
    FOREIGN KEY (tenant_id, api_id, generation)
        REFERENCES trellis_platform.http_apis(tenant_id, api_id, generation)
);

CREATE TABLE trellis_platform.http_mounts (
    tenant_id TEXT NOT NULL,
    mount_id TEXT NOT NULL,
    api_id TEXT NOT NULL,
    generation BIGINT NOT NULL,
    revision BIGINT NOT NULL,
    segment TEXT NOT NULL CHECK (segment ~ '^[a-z0-9][a-z0-9_-]{0,127}$'),
    enabled BOOLEAN NOT NULL,
    starts_enabled BOOLEAN NOT NULL,
    origins TEXT[] NOT NULL,
    version BIGINT NOT NULL CHECK (version > 0),
    PRIMARY KEY (tenant_id, mount_id),
    FOREIGN KEY (tenant_id, api_id, generation, revision)
        REFERENCES trellis_platform.http_revisions(tenant_id, api_id, generation, revision)
);
CREATE UNIQUE INDEX http_active_segment ON trellis_platform.http_mounts(segment) WHERE enabled;
CREATE INDEX http_mounts_by_api ON trellis_platform.http_mounts(tenant_id, api_id, generation, mount_id);

-- Service accounts participate in existing policy grants. They have no login,
-- NATS credentials, deployment, instance or secrets of their own.
ALTER TABLE trellis_platform.principals DROP CONSTRAINT principals_kind_check;
ALTER TABLE trellis_platform.principals ADD CONSTRAINT principals_kind_check
    CHECK (kind IN ('user','service','device') OR (kind='service_account' AND tenant_id IS NOT NULL));
ALTER TABLE trellis_platform.principals ADD COLUMN service_account_name TEXT;
CREATE INDEX service_accounts_by_workspace ON trellis_platform.principals(tenant_id,principal_id) WHERE kind='service_account';

-- Rotation retains at most the preceding secret until the overlap deadline.
CREATE TABLE trellis_platform.http_keys (
    tenant_id TEXT NOT NULL REFERENCES trellis_platform.tenants(tenant_id),
    key_id TEXT NOT NULL,
    owner_id TEXT NOT NULL REFERENCES trellis_platform.principals(principal_id),
    name TEXT NOT NULL,
    pending_import BOOLEAN NOT NULL DEFAULT FALSE,
    verifier TEXT,
    previous_verifier TEXT,
    overlap_until BIGINT,
    expires_at BIGINT,
    version BIGINT NOT NULL DEFAULT 1 CHECK (version > 0),
    approved_by TEXT NOT NULL REFERENCES trellis_platform.principals(principal_id),
    approved_at BIGINT NOT NULL,
    last_used_at BIGINT,
    PRIMARY KEY (tenant_id,key_id),
    CHECK ((previous_verifier IS NULL) = (overlap_until IS NULL)),
    CHECK (verifier IS NOT NULL OR previous_verifier IS NULL)
);
CREATE INDEX http_keys_owner ON trellis_platform.http_keys(tenant_id,owner_id,key_id);
CREATE UNIQUE INDEX http_keys_current ON trellis_platform.http_keys(tenant_id,verifier) WHERE verifier IS NOT NULL;
CREATE UNIQUE INDEX http_keys_previous ON trellis_platform.http_keys(tenant_id,previous_verifier) WHERE previous_verifier IS NOT NULL;

CREATE TABLE trellis_platform.http_key_apis (
    tenant_id TEXT NOT NULL,
    key_id TEXT NOT NULL,
    api_id TEXT NOT NULL,
    generation BIGINT NOT NULL,
    PRIMARY KEY (tenant_id,key_id,api_id),
    FOREIGN KEY (tenant_id,key_id) REFERENCES trellis_platform.http_keys(tenant_id,key_id),
    FOREIGN KEY (tenant_id,api_id,generation) REFERENCES trellis_platform.http_apis(tenant_id,api_id,generation)
);
CREATE INDEX http_keys_by_api ON trellis_platform.http_key_apis(tenant_id,api_id,generation);

-- Grant subscription management separately from native Event subscription.
ALTER TABLE trellis_platform.capability_identities ADD COLUMN managed_hooks TEXT[] NOT NULL DEFAULT '{}';
CREATE TABLE trellis_platform.http_approvals (
    capability_tenant_id TEXT NOT NULL CHECK (capability_tenant_id IN (tenant_id,'system')),
    grants TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    key_id TEXT NOT NULL,
    capability_id TEXT NOT NULL,
    identity_generation BIGINT NOT NULL,
    consent_revision BIGINT NOT NULL,
    PRIMARY KEY (tenant_id,key_id,capability_id),
    FOREIGN KEY (tenant_id,key_id) REFERENCES trellis_platform.http_keys(tenant_id,key_id),
    FOREIGN KEY (capability_tenant_id,capability_id,identity_generation)
        REFERENCES trellis_platform.capability_identities(tenant_id,capability_id,identity_generation)
);
CREATE INDEX http_approval_impact ON trellis_platform.http_approvals(tenant_id,capability_id,identity_generation,consent_revision);

-- Restrict every branch by workspace and owner before expanding current
-- group membership. A sign-in's OIDC claims never enter this projection.
CREATE VIEW trellis_platform.http_eligible AS
WITH held AS NOT MATERIALIZED (
    SELECT d.tenant_id,d.capability_tenant_id, d.principal_id, d.capability_id, d.capability_generation, d.expires_at
    FROM trellis_platform.direct_capabilities d
    WHERE d.capability_tenant_id IN (d.tenant_id,'system')
    UNION ALL
    SELECT a.tenant_id,rc."tenantId",a.principal_id,rc."capabilityId",rc."capabilityGeneration",a.expires_at
    FROM trellis_platform.role_assignments a
    JOIN trellis_platform.roles r ON r.role_id=a.role_id AND r.identity_generation=a.role_generation AND r.state='active'
    CROSS JOIN LATERAL jsonb_to_recordset(r.capabilities_json)
        AS rc("tenantId" TEXT, "capabilityId" TEXT, "capabilityGeneration" BIGINT)
    WHERE rc."tenantId" IN (a.tenant_id,'system')
)
SELECT h.tenant_id,h.principal_id,c.tenant_id AS capability_tenant_id,c.managed_hooks,c.capability_id,c.identity_generation,c.consent_revision,c.api_id,c.grants,h.expires_at
FROM held h
JOIN trellis_platform.capability_identities g
    ON (g.tenant_id,g.capability_id,g.identity_generation)=(h.capability_tenant_id,h.capability_id,h.capability_generation)
    AND g.state='active'
CROSS JOIN LATERAL unnest(CASE WHEN g.kind='group' THEN g.member_capability_ids ELSE ARRAY[g.capability_id] END) member(id)
JOIN trellis_platform.capability_identities c ON c.tenant_id=g.tenant_id AND c.capability_id=member.id
    AND c.state='active' AND c.kind='capability';

-- Ephemeral, request-only evidence has no OAuth session or persistent principal
-- for anonymous routes. Permanent native Event evidence stays in its own path.
CREATE TABLE trellis_platform.http_contexts (
    context_digest TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL REFERENCES trellis_platform.tenants(tenant_id),
    signed_bytes BYTEA NOT NULL,
    maximum_acceptance_deadline BIGINT NOT NULL
);
CREATE INDEX http_context_expiry ON trellis_platform.http_contexts(maximum_acceptance_deadline);
ALTER TABLE trellis_platform.http_mounts ADD COLUMN anonymous_principals JSONB NOT NULL DEFAULT '{}';
ALTER TABLE trellis_platform.http_mounts ADD COLUMN control_projections JSONB NOT NULL DEFAULT '{}';
CREATE INDEX http_keys_expiry ON trellis_platform.http_keys(expires_at) WHERE verifier IS NOT NULL;
CREATE INDEX http_rotation_expiry ON trellis_platform.http_keys(overlap_until) WHERE previous_verifier IS NOT NULL;
CREATE INDEX http_context_usage ON trellis_platform.http_contexts(tenant_id);
