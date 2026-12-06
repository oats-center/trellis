-- Ordered V4 platform migration: multi-environment tenant cells, per-tenant
-- NATS accounts, quotas, lifecycle state, audit tenant tagging, and operator
-- tenant-admin entitlement projection.

-- Fix fresh v0.102.0/v0.102.1 installations where built-in control-plane
-- deployments were inserted after V3 ran and defaulted to `default`.
UPDATE auth_deployments
SET tenant_id = 'system'
WHERE lower(participant_id) LIKE 'trellis.%'
   OR lower(participant_id) IN ('platform', 'jobsruntime', 'eventsruntime', 'healthruntime')
   OR lower(title) IN ('platform', 'jobs runtime', 'events runtime', 'health runtime');

ALTER TABLE auth_tenants
    ADD COLUMN state TEXT NOT NULL DEFAULT 'active' CHECK (state IN ('active', 'disabled'));

ALTER TABLE auth_tenants
    ADD COLUMN instance_id TEXT;

ALTER TABLE auth_tenants
    ADD COLUMN nats_account_public_key TEXT;

ALTER TABLE auth_tenants
    ADD COLUMN sealed_nats_account_seed BLOB;

ALTER TABLE auth_tenants
    ADD COLUMN sealed_nats_signing_seed BLOB;

ALTER TABLE auth_tenants
    ADD COLUMN sealed_nats_user_creds BLOB;

ALTER TABLE auth_tenants
    ADD COLUMN quotas_json TEXT NOT NULL DEFAULT '{}' CHECK (json_valid(quotas_json));

ALTER TABLE auth_security_audit
    ADD COLUMN tenant_id TEXT;

CREATE INDEX auth_security_audit_tenant_idx
    ON auth_security_audit(tenant_id, created_at, audit_id);

ALTER TABLE auth_service_claims
    ADD COLUMN tenant_id TEXT NOT NULL DEFAULT 'default';

CREATE INDEX auth_service_claims_tenant_idx
    ON auth_service_claims(tenant_id);

ALTER TABLE auth_oauth_clients
    ADD COLUMN tenant_id TEXT NOT NULL DEFAULT 'default';

UPDATE auth_oauth_clients
SET tenant_id = 'system'
WHERE client_id IN ('trellis.console', 'trellis.cli');

CREATE INDEX auth_oauth_clients_tenant_idx
    ON auth_oauth_clients(tenant_id);

-- Summary of `trellis.*` control-plane capabilities held by principals inside
-- non-default workspace tenant cells, used exclusively for `trellis.console`
-- and `trellis.cli` OAuth consent and signed `trellis.adminScope.v1` emission.
CREATE TABLE auth_tenant_admin_entitlements (
    tenant_id TEXT NOT NULL REFERENCES auth_tenants(tenant_id) ON DELETE CASCADE,
    principal_id TEXT NOT NULL REFERENCES auth_principals(principal_id) ON DELETE CASCADE,
    capability_id TEXT NOT NULL,
    expires_at INTEGER,
    PRIMARY KEY (tenant_id, principal_id, capability_id)
);

CREATE INDEX auth_tenant_admin_entitlements_principal_idx
    ON auth_tenant_admin_entitlements(principal_id);
