-- Ordered V3 platform migration: first-class Trellis Tenants.
-- Seeds the built-in immutable `system` tenant (admin-only) and renameable
-- `default` workspace tenant, and adds `tenant_id` ownership columns to
-- deployments, accepted APIs, and roles.

CREATE TABLE auth_tenants (
    tenant_id TEXT PRIMARY KEY CHECK (length(tenant_id) BETWEEN 1 AND 64),
    kind TEXT NOT NULL CHECK (kind IN ('system', 'workspace')),
    title TEXT NOT NULL CHECK (length(title) BETWEEN 1 AND 256),
    description TEXT NOT NULL DEFAULT '',
    revision INTEGER NOT NULL DEFAULT 1 CHECK (revision >= 1),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);

INSERT INTO auth_tenants (tenant_id, kind, title, description, revision, created_at, updated_at)
VALUES
    ('system', 'system', 'System', 'Built-in Trellis control-plane runtimes, APIs, and administration.', 1, strftime('%s', 'now'), strftime('%s', 'now')),
    ('default', 'workspace', 'Workspace', 'Default workspace tenant for application services, APIs, and roles.', 1, strftime('%s', 'now'), strftime('%s', 'now'));

ALTER TABLE auth_deployments
    ADD COLUMN tenant_id TEXT NOT NULL DEFAULT 'default' REFERENCES auth_tenants(tenant_id);

ALTER TABLE auth_accepted_apis
    ADD COLUMN tenant_id TEXT NOT NULL DEFAULT 'default' REFERENCES auth_tenants(tenant_id);

ALTER TABLE auth_roles
    ADD COLUMN tenant_id TEXT NOT NULL DEFAULT 'default' REFERENCES auth_tenants(tenant_id);

-- Backfill built-in Trellis control-plane deployments and APIs into `system`.
UPDATE auth_deployments
SET tenant_id = 'system'
WHERE lower(participant_id) LIKE 'trellis.%'
   OR lower(participant_id) IN ('platform', 'jobsruntime', 'eventsruntime', 'healthruntime')
   OR lower(title) IN ('platform', 'jobs runtime', 'events runtime', 'health runtime');

UPDATE auth_accepted_apis
SET tenant_id = 'system'
WHERE lower(api_id) LIKE 'trellis.%';

CREATE INDEX auth_deployments_tenant ON auth_deployments(tenant_id);
CREATE INDEX auth_accepted_apis_tenant ON auth_accepted_apis(tenant_id);
CREATE INDEX auth_roles_tenant ON auth_roles(tenant_id);
