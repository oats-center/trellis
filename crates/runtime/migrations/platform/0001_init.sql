-- Trellis Platform & Auth V1 PostgreSQL 18 schema (`trellis_platform`).
-- Consolidated Postgres-native model: 53 tables, 0 triggers.
-- Shared-database multi-tenant model with installation-wide global tables,
-- `tenant_id = 'system'` built-in rows, and workspace tenant-owned rows.
-- Active-active HA columns/tables replace all local-disk custody/TLS/archive/spool files.

-- =============================================================================
-- 1. Installation & Tenants (3 tables)
-- =============================================================================

-- Single-row installation anchor: JetStream identity, bootstrap admin, sign-in
-- settings, shared DPoP nonce HMAC secret, and shared generated installation TLS.
CREATE TABLE trellis_platform.installation (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    jetstream_id TEXT NOT NULL CHECK (length(jetstream_id) = 32),
    jetstream_bound BOOLEAN NOT NULL DEFAULT FALSE,
    bootstrap_admin_principal_id TEXT,
    bootstrap_admin_created_at BIGINT CHECK (bootstrap_admin_created_at BETWEEN 0 AND 9007199254740991),
    local_users BOOLEAN NOT NULL DEFAULT TRUE,
    local_sign_up BOOLEAN NOT NULL DEFAULT FALSE,
    password_min_length INTEGER NOT NULL DEFAULT 8 CHECK (password_min_length BETWEEN 8 AND 128),
    sign_in_revision BIGINT NOT NULL DEFAULT 1 CHECK (sign_in_revision >= 1),
    sign_in_updated_at BIGINT NOT NULL DEFAULT 0,
    sealed_dpop_nonce_secret BYTEA,
    -- Shared generated installation TLS (populated only in `generated` TLS mode).
    ca_certificate_pem TEXT,
    sealed_ca_private_key BYTEA,
    leaf_certificate_pem TEXT,
    sealed_leaf_private_key BYTEA,
    tls_hosts_json JSONB,
    tls_leaf_not_after BIGINT,
    tls_ca_not_after BIGINT,
    tls_revision BIGINT NOT NULL DEFAULT 1 CHECK (tls_revision >= 1),
    tls_updated_at BIGINT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK (local_users OR NOT local_sign_up)
);

INSERT INTO trellis_platform.installation (id, jetstream_id)
VALUES (1, md5(random()::text || clock_timestamp()::text));

-- Master tenant registry (global). `system` anchors built-in control-plane rows;
-- `default` is the built-in workspace tenant. Absorbs per-tenant instance policy
-- and interrupted-restore stream ledger (#256).
CREATE TABLE trellis_platform.tenants (
    tenant_id TEXT PRIMARY KEY CHECK (length(tenant_id) BETWEEN 1 AND 64),
    kind TEXT NOT NULL CHECK (kind IN ('system', 'workspace')),
    title TEXT NOT NULL CHECK (length(title) BETWEEN 1 AND 256),
    description TEXT NOT NULL DEFAULT '',
    state TEXT NOT NULL DEFAULT 'active' CHECK (state IN ('active', 'disabled')),
    instance_id TEXT,
    nats_account_public_key TEXT,
    sealed_nats_account_seed BYTEA,
    sealed_nats_signing_seed BYTEA,
    sealed_nats_user_creds BYTEA,
    quotas_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    -- Hash of the last NATS account JWT material pushed to the broker so
    -- clearing quotas back to defaults on the sole workspace triggers a push (#260).
    applied_quotas_hash TEXT,
    -- Per-tenant offline instance retirement and enrollment secret defaults.
    instance_policy_json JSONB NOT NULL DEFAULT '{
        "retireOffline": true,
        "retireOfflineAfter": 86400,
        "retireProvisioned": false,
        "retiredRecordDays": 30,
        "firstConnectGrace": 600,
        "secretMaxInstances": 20,
        "secretEnrollmentsPerHour": 100,
        "revision": 1
    }'::jsonb,
    -- Restored JetStream snapshots keyed by stream_name -> {backupId, restoredAt} (#256).
    restored_streams_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    revision BIGINT NOT NULL DEFAULT 1 CHECK (revision >= 1),
    created_at BIGINT NOT NULL,
    updated_at BIGINT NOT NULL
);

CREATE UNIQUE INDEX tenants_nats_account_idx
    ON trellis_platform.tenants (nats_account_public_key)
    WHERE nats_account_public_key IS NOT NULL;

INSERT INTO trellis_platform.tenants (tenant_id, kind, title, description, state, revision, created_at, updated_at)
VALUES
    ('system', 'system', 'System', 'Built-in Trellis control-plane runtimes, APIs, and administration.', 'active', 1, EXTRACT(EPOCH FROM now())::BIGINT, EXTRACT(EPOCH FROM now())::BIGINT),
    ('default', 'workspace', 'Workspace', 'Default workspace tenant for application services, APIs, and roles.', 'active', 1, EXTRACT(EPOCH FROM now())::BIGINT, EXTRACT(EPOCH FROM now())::BIGINT);

CREATE TABLE trellis_platform.package_registries (
    name TEXT PRIMARY KEY CHECK (length(name) BETWEEN 1 AND 128),
    prefix TEXT NOT NULL CHECK (length(prefix) BETWEEN 1 AND 256),
    username TEXT,
    sealed_secret BYTEA,
    updated_at BIGINT NOT NULL,
    CHECK ((username IS NULL) = (sealed_secret IS NULL))
);

-- =============================================================================
-- 2. Users, Identities, OIDC & Sign-In Sessions (7 tables)
-- =============================================================================

-- Principals (global for 'user'; tenant-owned for 'service' and 'device').
-- Absorbs 1:1 user profile and avatar cache columns.
CREATE TABLE trellis_platform.principals (
    principal_id TEXT PRIMARY KEY CHECK (length(principal_id) > 0),
    kind TEXT NOT NULL CHECK (kind IN ('user', 'service', 'device')),
    tenant_id TEXT REFERENCES trellis_platform.tenants(tenant_id),
    state TEXT NOT NULL CHECK (state IN ('active', 'disabled', 'revoked')),
    created_at BIGINT NOT NULL CHECK (created_at BETWEEN 0 AND 9007199254740991),
    updated_at BIGINT NOT NULL CHECK (updated_at BETWEEN 0 AND 9007199254740991),
    version BIGINT NOT NULL CHECK (version BETWEEN 1 AND 9007199254740991),
    disabled_at BIGINT CHECK (disabled_at BETWEEN 0 AND 9007199254740991),
    revoked_at BIGINT CHECK (revoked_at BETWEEN 0 AND 9007199254740991),
    -- Optional user profile (populated for kind = 'user').
    profile_json JSONB,
    avatar_cache_json JSONB,
    avatar_bytes BYTEA CHECK (avatar_bytes IS NULL OR octet_length(avatar_bytes) BETWEEN 1 AND 131072),
    CHECK ((state = 'disabled') = (disabled_at IS NOT NULL)),
    CHECK ((state = 'revoked') = (revoked_at IS NOT NULL))
);

CREATE INDEX principals_tenant_kind
    ON trellis_platform.principals (tenant_id, kind)
    WHERE tenant_id IS NOT NULL;

CREATE TABLE trellis_platform.local_credentials (
    principal_id TEXT PRIMARY KEY REFERENCES trellis_platform.principals(principal_id) ON DELETE CASCADE,
    normalized_username TEXT NOT NULL UNIQUE CHECK (length(normalized_username) > 0),
    password_hash TEXT CHECK (password_hash IS NULL OR length(password_hash) > 0),
    hash_profile BIGINT NOT NULL CHECK (hash_profile >= 1),
    failed_attempts BIGINT NOT NULL DEFAULT 0 CHECK (failed_attempts >= 0),
    locked_until BIGINT CHECK (locked_until BETWEEN 0 AND 9007199254740991),
    password_changed_at BIGINT NOT NULL CHECK (password_changed_at BETWEEN 0 AND 9007199254740991),
    updated_at BIGINT NOT NULL CHECK (updated_at BETWEEN 0 AND 9007199254740991),
    version BIGINT NOT NULL CHECK (version BETWEEN 1 AND 9007199254740991)
);

-- Installation-wide OIDC providers; absorbs claim->role mappings atomically as JSONB.
CREATE TABLE trellis_platform.oidc_providers (
    provider_id TEXT PRIMARY KEY,
    issuer TEXT NOT NULL,
    display_name TEXT NOT NULL,
    client_id TEXT NOT NULL,
    sealed_client_secret BYTEA,
    issuer_certificate BYTEA CHECK (issuer_certificate IS NULL OR octet_length(issuer_certificate) BETWEEN 1 AND 65536),
    config_json JSONB NOT NULL,
    role_mappings_json JSONB NOT NULL DEFAULT '[]'::jsonb,
    claim_freshness_seconds BIGINT NOT NULL CHECK (claim_freshness_seconds >= 1),
    state TEXT NOT NULL CHECK (state IN ('active', 'disabled', 'deleted')),
    revision BIGINT NOT NULL CHECK (revision >= 1),
    created_at BIGINT NOT NULL,
    updated_at BIGINT NOT NULL
);

CREATE UNIQUE INDEX oidc_providers_live_issuer
    ON trellis_platform.oidc_providers (issuer)
    WHERE state != 'deleted';

CREATE TABLE trellis_platform.provider_identities (
    identity_id TEXT NOT NULL UNIQUE,
    provider TEXT NOT NULL CHECK (length(provider) > 0),
    provider_subject TEXT NOT NULL CHECK (length(provider_subject) > 0),
    principal_id TEXT NOT NULL REFERENCES trellis_platform.principals(principal_id) ON DELETE CASCADE,
    linked_at BIGINT NOT NULL CHECK (linked_at BETWEEN 0 AND 9007199254740991),
    last_seen_at BIGINT NOT NULL CHECK (last_seen_at BETWEEN 0 AND 9007199254740991),
    profile_json JSONB,
    PRIMARY KEY (provider, provider_subject)
);

CREATE TABLE trellis_platform.account_flows (
    flow_id TEXT PRIMARY KEY CHECK (length(flow_id) > 0),
    kind TEXT NOT NULL CHECK (kind IN ('admin_account', 'identity_link', 'password_reset')),
    tenant_id TEXT REFERENCES trellis_platform.tenants(tenant_id),
    token_hash TEXT NOT NULL UNIQUE CHECK (length(token_hash) = 43),
    -- Sealed reset token for notify-only delivery handoff (#269).
    sealed_delivery_token BYTEA,
    target_principal_id TEXT REFERENCES trellis_platform.principals(principal_id) ON DELETE CASCADE,
    target_provider_id TEXT,
    return_location TEXT,
    payload_json JSONB NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('pending', 'consumed', 'expired', 'revoked')),
    created_at BIGINT NOT NULL CHECK (created_at BETWEEN 0 AND 9007199254740991),
    expires_at BIGINT CHECK (expires_at BETWEEN 0 AND 9007199254740991),
    consumed_at BIGINT CHECK (consumed_at BETWEEN 0 AND 9007199254740991),
    version BIGINT NOT NULL CHECK (version BETWEEN 1 AND 9007199254740991),
    CHECK (expires_at IS NULL OR expires_at >= created_at),
    CHECK (expires_at IS NOT NULL OR kind = 'password_reset'),
    CHECK ((state = 'consumed') = (consumed_at IS NOT NULL))
);

CREATE INDEX account_flows_target_idx
    ON trellis_platform.account_flows (target_principal_id, kind, state);

CREATE TABLE trellis_platform.login_sessions (
    login_session_id TEXT PRIMARY KEY,
    principal_id TEXT NOT NULL REFERENCES trellis_platform.principals(principal_id),
    method TEXT NOT NULL CHECK (method IN ('local', 'oidc')),
    provider_id TEXT REFERENCES trellis_platform.oidc_providers(provider_id),
    upstream_issuer TEXT,
    upstream_subject TEXT,
    verified_claims_json JSONB,
    verified_roles_json JSONB NOT NULL,
    observed_at BIGINT NOT NULL,
    observation_order BIGINT NOT NULL CHECK (observation_order >= 1),
    fresh_until BIGINT,
    expires_at BIGINT NOT NULL,
    created_at BIGINT NOT NULL,
    revoked_at BIGINT,
    revision BIGINT NOT NULL CHECK (revision >= 1),
    CHECK (expires_at > created_at),
    UNIQUE (login_session_id, principal_id),
    CHECK ((method = 'oidc') = (provider_id IS NOT NULL)),
    CHECK (
        method != 'oidc' OR (
            upstream_issuer IS NOT NULL AND upstream_subject IS NOT NULL
            AND fresh_until IS NOT NULL AND verified_claims_json IS NOT NULL
        )
    )
);

CREATE INDEX login_sessions_principal
    ON trellis_platform.login_sessions (principal_id, revoked_at, expires_at);
CREATE INDEX login_sessions_provider
    ON trellis_platform.login_sessions (provider_id, principal_id, observation_order);

CREATE TABLE trellis_platform.portal_sessions (
    portal_session_id TEXT PRIMARY KEY,
    cookie_hash TEXT NOT NULL UNIQUE,
    csrf_hash TEXT NOT NULL,
    login_session_id TEXT REFERENCES trellis_platform.login_sessions(login_session_id),
    created_at BIGINT NOT NULL,
    expires_at BIGINT NOT NULL CHECK (expires_at > created_at)
);

CREATE INDEX portal_sessions_expiry
    ON trellis_platform.portal_sessions (expires_at);

-- =============================================================================
-- 3. Authorization Issuers & Rotations (2 tables)
-- =============================================================================

CREATE TABLE trellis_platform.authorization_issuers (
    key_id TEXT PRIMARY KEY CHECK (length(key_id) = 43),
    public_key TEXT NOT NULL CHECK (length(public_key) = 43),
    sealed_private_seed BYTEA,
    is_current BOOLEAN NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('active', 'retired', 'compromised')),
    activated_at BIGINT NOT NULL,
    retired_at BIGINT,
    maximum_acceptance_deadline BIGINT NOT NULL,
    created_at BIGINT NOT NULL CHECK (created_at BETWEEN 0 AND 9007199254740991),
    revoked_at BIGINT CHECK (revoked_at BETWEEN 0 AND 9007199254740991),
    CHECK (NOT is_current OR (revoked_at IS NULL AND state = 'active')),
    CHECK ((state = 'compromised') = (revoked_at IS NOT NULL)),
    CHECK (state != 'retired' OR retired_at IS NOT NULL)
);

CREATE UNIQUE INDEX authorization_current_issuer_idx
    ON trellis_platform.authorization_issuers (is_current)
    WHERE is_current = TRUE;

CREATE TABLE trellis_platform.issuer_rotations (
    tenant_id TEXT NOT NULL DEFAULT 'default' REFERENCES trellis_platform.tenants(tenant_id),
    sequence BIGINT NOT NULL CHECK (sequence >= 1),
    previous_key_id TEXT NOT NULL REFERENCES trellis_platform.authorization_issuers(key_id),
    next_key_id TEXT NOT NULL REFERENCES trellis_platform.authorization_issuers(key_id),
    trellis_instance_id TEXT NOT NULL,
    transport_audience TEXT NOT NULL,
    signed_bytes BYTEA NOT NULL,
    activated_at BIGINT NOT NULL,
    PRIMARY KEY (tenant_id, sequence),
    UNIQUE (tenant_id, next_key_id)
);

-- =============================================================================
-- 4. Packages, APIs & Capabilities Catalog (6 tables)
-- =============================================================================

-- Package evidence + its canonical evidence documents map `{digest -> {evidenceJson, createdAt}}`.
CREATE TABLE trellis_platform.package_evidence (
    tenant_id TEXT NOT NULL REFERENCES trellis_platform.tenants(tenant_id),
    package_digest TEXT NOT NULL CHECK (length(package_digest) = 43),
    platform_trusted BOOLEAN NOT NULL DEFAULT FALSE,
    accepted_at BIGINT NOT NULL CHECK (accepted_at BETWEEN 0 AND 9007199254740991),
    trusted_at BIGINT CHECK (trusted_at BETWEEN 0 AND 9007199254740991),
    trusted_by TEXT,
    documents_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    PRIMARY KEY (tenant_id, package_digest),
    CHECK ((trusted_at IS NULL) = (trusted_by IS NULL)),
    CHECK (platform_trusted OR trusted_at IS NULL)
);

CREATE TABLE trellis_platform.installed_participants (
    tenant_id TEXT NOT NULL REFERENCES trellis_platform.tenants(tenant_id),
    participant_id TEXT NOT NULL CHECK (length(participant_id) > 0),
    revision BIGINT NOT NULL CHECK (revision BETWEEN 1 AND 9007199254740991),
    participant_kind TEXT NOT NULL CHECK (participant_kind IN ('service', 'device')),
    participant_digest TEXT NOT NULL CHECK (length(participant_digest) = 43),
    needs_digest TEXT NOT NULL CHECK (length(needs_digest) = 43),
    package_digest TEXT NOT NULL,
    evidence_digest TEXT NOT NULL CHECK (length(evidence_digest) = 43),
    participant_path TEXT NOT NULL CHECK (length(participant_path) > 0),
    companion_request_id TEXT CHECK (companion_request_id IS NULL OR length(companion_request_id) > 0),
    companion_request_kind TEXT CHECK (companion_request_kind IN ('browser', 'native')),
    companion_required BOOLEAN NOT NULL,
    -- Canonical JSON preserved verbatim as TEXT.
    projection_json TEXT NOT NULL,
    installed_at BIGINT NOT NULL CHECK (installed_at BETWEEN 0 AND 9007199254740991),
    PRIMARY KEY (tenant_id, participant_id, revision),
    FOREIGN KEY (tenant_id, package_digest)
        REFERENCES trellis_platform.package_evidence(tenant_id, package_digest),
    CHECK ((companion_request_id IS NULL) = (companion_request_kind IS NULL)),
    CHECK (NOT companion_required OR companion_request_id IS NOT NULL)
);

-- Accepted APIs (`system` for `trellis.*`, workspace `tenant_id` for domain APIs).
-- Absorbs derived API actions & routes as `actions_json JSONB`.
CREATE TABLE trellis_platform.accepted_apis (
    tenant_id TEXT NOT NULL REFERENCES trellis_platform.tenants(tenant_id),
    api_id TEXT NOT NULL CHECK (length(api_id) > 0),
    generation BIGINT NOT NULL CHECK (generation >= 1),
    accepted_revision BIGINT NOT NULL CHECK (accepted_revision >= 1),
    definition_digest TEXT NOT NULL CHECK (length(definition_digest) = 43),
    -- Canonical API definition JSON preserved verbatim as TEXT.
    definition_json TEXT NOT NULL,
    actions_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    accepted_at BIGINT NOT NULL,
    accepted_by TEXT NOT NULL REFERENCES trellis_platform.principals(principal_id),
    revision BIGINT NOT NULL CHECK (revision >= 1),
    PRIMARY KEY (tenant_id, api_id),
    UNIQUE (tenant_id, api_id, generation)
);

CREATE TABLE trellis_platform.api_reviews (
    review_id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL REFERENCES trellis_platform.tenants(tenant_id),
    api_id TEXT NOT NULL,
    review_json JSONB NOT NULL,
    created_at BIGINT NOT NULL,
    expires_at BIGINT NOT NULL,
    consumed_at BIGINT
);

CREATE INDEX api_reviews_expiry ON trellis_platform.api_reviews (expires_at);
CREATE INDEX api_reviews_tenant_api ON trellis_platform.api_reviews (tenant_id, api_id);

CREATE TABLE trellis_platform.api_verification_snapshots (
    tenant_id TEXT NOT NULL REFERENCES trellis_platform.tenants(tenant_id),
    snapshot_digest TEXT NOT NULL CHECK (length(snapshot_digest) = 43),
    api_id TEXT NOT NULL,
    generation BIGINT NOT NULL CHECK (generation >= 1),
    accepted_revision BIGINT NOT NULL CHECK (accepted_revision >= 1),
    issuer_key_id TEXT NOT NULL REFERENCES trellis_platform.authorization_issuers(key_id),
    signed_bytes BYTEA NOT NULL,
    created_at BIGINT NOT NULL,
    PRIMARY KEY (tenant_id, snapshot_digest),
    UNIQUE (tenant_id, api_id, generation, accepted_revision, issuer_key_id)
);

-- Capability identities (`system` or workspace `tenant_id`).
-- Absorbs group members (`member_capability_ids TEXT[]`) and capability actions (`actions_json JSONB`).
CREATE TABLE trellis_platform.capability_identities (
    tenant_id TEXT NOT NULL REFERENCES trellis_platform.tenants(tenant_id),
    capability_id TEXT NOT NULL,
    identity_generation BIGINT NOT NULL CHECK (identity_generation >= 1),
    api_id TEXT NOT NULL,
    consent_revision BIGINT NOT NULL CHECK (consent_revision >= 1),
    title TEXT NOT NULL,
    description TEXT NOT NULL,
    grants TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('active', 'deleted')),
    created_at BIGINT NOT NULL,
    deleted_at BIGINT,
    kind TEXT NOT NULL CHECK (kind IN ('capability', 'group')),
    member_capability_ids TEXT[] NOT NULL DEFAULT '{}',
    actions_json JSONB NOT NULL DEFAULT '[]'::jsonb,
    PRIMARY KEY (tenant_id, capability_id, identity_generation),
    FOREIGN KEY (tenant_id, api_id)
        REFERENCES trellis_platform.accepted_apis(tenant_id, api_id),
    CHECK ((state = 'deleted') = (deleted_at IS NOT NULL))
);

CREATE UNIQUE INDEX capability_active_identity_idx
    ON trellis_platform.capability_identities (tenant_id, capability_id)
    WHERE state = 'active';
CREATE INDEX capability_api_idx
    ON trellis_platform.capability_identities (tenant_id, api_id, state);
CREATE INDEX capability_group_members_gin
    ON trellis_platform.capability_identities USING GIN (member_capability_ids)
    WHERE kind = 'group';

-- =============================================================================
-- 5. Roles & Grants Policy (3 tables)
-- =============================================================================

-- Roles (`system` or workspace `tenant_id`). Absorbs role_capabilities as JSONB + GIN capability_ids.
CREATE TABLE trellis_platform.roles (
    role_id TEXT NOT NULL,
    identity_generation BIGINT NOT NULL CHECK (identity_generation >= 1),
    tenant_id TEXT NOT NULL REFERENCES trellis_platform.tenants(tenant_id),
    revision BIGINT NOT NULL CHECK (revision >= 1),
    title TEXT NOT NULL CHECK (length(title) BETWEEN 1 AND 256),
    description TEXT NOT NULL CHECK (length(description) <= 4096),
    state TEXT NOT NULL CHECK (state IN ('active', 'deleted')),
    created_at BIGINT NOT NULL,
    updated_at BIGINT NOT NULL,
    assign_to_new_users BOOLEAN NOT NULL DEFAULT FALSE,
    -- [{tenantId, capabilityId, capabilityGeneration}]
    capabilities_json JSONB NOT NULL DEFAULT '[]'::jsonb,
    capability_ids TEXT[] NOT NULL DEFAULT '{}',
    PRIMARY KEY (role_id, identity_generation)
);

CREATE UNIQUE INDEX roles_active_identity_idx
    ON trellis_platform.roles (role_id)
    WHERE state = 'active';
CREATE INDEX roles_tenant_idx
    ON trellis_platform.roles (tenant_id, state);
CREATE INDEX roles_capability_ids_gin
    ON trellis_platform.roles USING GIN (capability_ids);

CREATE TABLE trellis_platform.role_assignments (
    assignment_id TEXT NOT NULL UNIQUE,
    tenant_id TEXT NOT NULL REFERENCES trellis_platform.tenants(tenant_id),
    principal_id TEXT NOT NULL REFERENCES trellis_platform.principals(principal_id),
    role_id TEXT NOT NULL,
    role_generation BIGINT NOT NULL,
    revision BIGINT NOT NULL CHECK (revision >= 1),
    expires_at BIGINT,
    created_at BIGINT NOT NULL,
    PRIMARY KEY (tenant_id, principal_id, role_id, role_generation),
    FOREIGN KEY (role_id, role_generation)
        REFERENCES trellis_platform.roles(role_id, identity_generation)
);

CREATE INDEX role_assignments_role_idx
    ON trellis_platform.role_assignments (role_id, role_generation, principal_id);
CREATE INDEX role_assignments_principal_idx
    ON trellis_platform.role_assignments (principal_id, tenant_id);

CREATE TABLE trellis_platform.direct_capabilities (
    grant_id TEXT NOT NULL UNIQUE,
    tenant_id TEXT NOT NULL REFERENCES trellis_platform.tenants(tenant_id),
    principal_id TEXT NOT NULL REFERENCES trellis_platform.principals(principal_id),
    capability_tenant_id TEXT NOT NULL REFERENCES trellis_platform.tenants(tenant_id),
    capability_id TEXT NOT NULL,
    capability_generation BIGINT NOT NULL,
    revision BIGINT NOT NULL CHECK (revision >= 1),
    expires_at BIGINT,
    created_at BIGINT NOT NULL,
    PRIMARY KEY (tenant_id, principal_id, capability_tenant_id, capability_id, capability_generation),
    FOREIGN KEY (capability_tenant_id, capability_id, capability_generation)
        REFERENCES trellis_platform.capability_identities(tenant_id, capability_id, identity_generation)
);

CREATE INDEX direct_capabilities_identity_idx
    ON trellis_platform.direct_capabilities (capability_tenant_id, capability_id, capability_generation, principal_id);

-- =============================================================================
-- 6. Deployments, Instances, Devices, Secrets, Updates & Claims (8 tables)
-- =============================================================================

-- Deployments (absorbs 1:1 deployment_bindings, deployment_instance_policies,
-- deployment-wide webhook settings, and active-active preparing_operations fence).
CREATE TABLE trellis_platform.deployments (
    deployment_id TEXT PRIMARY KEY CHECK (length(deployment_id) > 0),
    tenant_id TEXT NOT NULL REFERENCES trellis_platform.tenants(tenant_id),
    title TEXT NOT NULL CHECK (length(trim(title)) > 0),
    participant_id TEXT NOT NULL CHECK (length(participant_id) > 0),
    participant_kind TEXT NOT NULL CHECK (participant_kind IN ('service', 'device')),
    state TEXT NOT NULL CHECK (state IN ('active', 'disabled', 'revoked')),
    expires_at BIGINT CHECK (expires_at BETWEEN 0 AND 9007199254740991),
    enabled_at BIGINT CHECK (enabled_at BETWEEN 0 AND 9007199254740991),
    imported_at BIGINT CHECK (imported_at BETWEEN 0 AND 9007199254740991),
    importing BOOLEAN NOT NULL DEFAULT FALSE,
    import_digest TEXT CHECK (import_digest IS NULL OR length(import_digest) > 0),
    -- 1:1 active participant binding (formerly auth_deployment_bindings).
    binding_installed_revision BIGINT CHECK (binding_installed_revision IS NULL OR binding_installed_revision >= 1),
    implementation_digest TEXT CHECK (implementation_digest IS NULL OR length(implementation_digest) = 43),
    binding_json JSONB,
    binding_revision BIGINT CHECK (binding_revision IS NULL OR binding_revision >= 1),
    -- 1:1 deployment instance retirement overrides & webhook settings.
    instance_policy_json JSONB,
    webhook_settings_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    -- Active-active HA fence replacing in-memory `preparing_operations`.
    preparing_operations_token TEXT,
    preparing_operations_until BIGINT,
    UNIQUE (deployment_id, participant_id)
);

CREATE INDEX deployments_tenant_idx
    ON trellis_platform.deployments (tenant_id, state);

-- Unified service enrollment secrets & device provisioning secrets.
CREATE TABLE trellis_platform.enrollment_secrets (
    secret_id TEXT PRIMARY KEY CHECK (length(secret_id) > 0),
    tenant_id TEXT NOT NULL REFERENCES trellis_platform.tenants(tenant_id),
    kind TEXT NOT NULL CHECK (kind IN ('service', 'device')),
    deployment_id TEXT NOT NULL REFERENCES trellis_platform.deployments(deployment_id) ON DELETE CASCADE,
    instance_id TEXT,
    title TEXT NOT NULL DEFAULT '',
    secret_hash TEXT NOT NULL UNIQUE CHECK (length(secret_hash) = 43),
    state TEXT NOT NULL DEFAULT 'pending' CHECK (state IN ('pending', 'active', 'consumed', 'expired', 'revoked')),
    expires_at BIGINT CHECK (expires_at BETWEEN 0 AND 9007199254740991),
    max_instances BIGINT CHECK (max_instances IS NULL OR max_instances BETWEEN 1 AND 1000000),
    enrollments_per_hour BIGINT CHECK (enrollments_per_hour IS NULL OR enrollments_per_hour BETWEEN 1 AND 1000000),
    current_build_only BOOLEAN NOT NULL DEFAULT FALSE,
    created_at BIGINT NOT NULL CHECK (created_at BETWEEN 0 AND 9007199254740991),
    created_by TEXT NOT NULL DEFAULT '',
    updated_at BIGINT NOT NULL CHECK (updated_at BETWEEN 0 AND 9007199254740991),
    revision BIGINT NOT NULL CHECK (revision BETWEEN 1 AND 9007199254740991),
    last_used_at BIGINT CHECK (last_used_at BETWEEN 0 AND 9007199254740991),
    consumed_at BIGINT CHECK (consumed_at BETWEEN 0 AND 9007199254740991),
    revoked_at BIGINT CHECK (revoked_at BETWEEN 0 AND 9007199254740991)
);

CREATE INDEX enrollment_secrets_deployment_idx
    ON trellis_platform.enrollment_secrets (deployment_id, kind, secret_id);
CREATE INDEX enrollment_secrets_instance_idx
    ON trellis_platform.enrollment_secrets (instance_id)
    WHERE instance_id IS NOT NULL;

-- Instances (absorbs 1:1 provisioned_identity, device_state, device_companion,
-- config_connection, and config_report).
CREATE TABLE trellis_platform.instances (
    instance_id TEXT PRIMARY KEY CHECK (length(instance_id) > 0),
    tenant_id TEXT NOT NULL REFERENCES trellis_platform.tenants(tenant_id),
    title TEXT NOT NULL CHECK (length(trim(title)) > 0),
    deployment_id TEXT NOT NULL REFERENCES trellis_platform.deployments(deployment_id) ON DELETE CASCADE,
    principal_id TEXT NOT NULL REFERENCES trellis_platform.principals(principal_id) ON DELETE CASCADE,
    participant_id TEXT NOT NULL CHECK (length(participant_id) > 0),
    kind TEXT NOT NULL CHECK (kind IN ('service', 'device')),
    installed_revision BIGINT NOT NULL CHECK (installed_revision >= 1),
    state TEXT NOT NULL CHECK (state IN ('active', 'disabled', 'revoked', 'retired')),
    -- Device activation state (for kind = 'device': pending/active/disabled/revoked).
    device_state TEXT CHECK (device_state IS NULL OR device_state IN ('pending', 'active', 'disabled', 'revoked')),
    -- Provisioned Ed25519 identity key (formerly auth_provisioned_identities).
    identity_key_id TEXT CHECK (identity_key_id IS NULL OR length(identity_key_id) = 43),
    identity_public_key TEXT CHECK (identity_public_key IS NULL OR length(identity_public_key) = 43),
    identity_state TEXT CHECK (identity_state IS NULL OR identity_state IN ('active', 'revoked')),
    identity_revoked_at BIGINT CHECK (identity_revoked_at BETWEEN 0 AND 9007199254740991),
    -- 1:1 device companion, config connection, and config report.
    companion_json JSONB,
    companion_oauth_grant_id TEXT,
    companion_active BOOLEAN NOT NULL DEFAULT FALSE,
    config_connection_json JSONB,
    config_report_json JSONB,
    created_at BIGINT NOT NULL CHECK (created_at BETWEEN 0 AND 9007199254740991),
    updated_at BIGINT NOT NULL CHECK (updated_at BETWEEN 0 AND 9007199254740991),
    version BIGINT NOT NULL CHECK (version BETWEEN 1 AND 9007199254740991),
    enrollment_secret_id TEXT REFERENCES trellis_platform.enrollment_secrets(secret_id),
    last_seen_at BIGINT CHECK (last_seen_at BETWEEN 0 AND 9007199254740991),
    retired_at BIGINT CHECK (retired_at BETWEEN 0 AND 9007199254740991),
    retired_reason TEXT CHECK (retired_reason IN ('offline', 'stopped', 'replaced', 'secretRevoked')),
    CHECK ((state = 'retired') = (retired_at IS NOT NULL)),
    CHECK ((retired_at IS NULL) = (retired_reason IS NULL)),
    UNIQUE (instance_id, deployment_id)
);

CREATE UNIQUE INDEX instances_identity_key_id_idx
    ON trellis_platform.instances (identity_key_id)
    WHERE identity_key_id IS NOT NULL;
CREATE UNIQUE INDEX instances_identity_public_key_idx
    ON trellis_platform.instances (identity_public_key)
    WHERE identity_public_key IS NOT NULL;
CREATE UNIQUE INDEX instances_active_companion_grant_idx
    ON trellis_platform.instances (companion_oauth_grant_id)
    WHERE companion_active = TRUE AND companion_oauth_grant_id IS NOT NULL;
CREATE INDEX instances_enrollment_secret_idx
    ON trellis_platform.instances (enrollment_secret_id, state, created_at);
CREATE INDEX instances_ended_idx
    ON trellis_platform.instances (state, updated_at);
CREATE INDEX instances_tenant_deployment_idx
    ON trellis_platform.instances (tenant_id, deployment_id, state);
CREATE INDEX instances_principal_idx
    ON trellis_platform.instances (principal_id, state);

CREATE TABLE trellis_platform.identity_tombstones (
    identity_key_id TEXT PRIMARY KEY CHECK (length(identity_key_id) = 43),
    tenant_id TEXT NOT NULL REFERENCES trellis_platform.tenants(tenant_id),
    kind TEXT NOT NULL CHECK (kind IN ('service', 'device')),
    outcome TEXT NOT NULL CHECK (outcome IN ('removed', 'retired')),
    recorded_at BIGINT NOT NULL CHECK (recorded_at BETWEEN 0 AND 9007199254740991)
);

CREATE TABLE trellis_platform.device_activation_reviews (
    review_id TEXT PRIMARY KEY CHECK (length(review_id) > 0),
    tenant_id TEXT NOT NULL REFERENCES trellis_platform.tenants(tenant_id),
    principal_id TEXT NOT NULL REFERENCES trellis_platform.principals(principal_id) ON DELETE CASCADE,
    deployment_id TEXT NOT NULL REFERENCES trellis_platform.deployments(deployment_id) ON DELETE CASCADE,
    instance_id TEXT NOT NULL REFERENCES trellis_platform.instances(instance_id) ON DELETE CASCADE,
    request_digest TEXT NOT NULL CHECK (length(request_digest) = 43),
    payload_json JSONB NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('pending', 'approved', 'rejected', 'expired')),
    requested_at BIGINT NOT NULL CHECK (requested_at BETWEEN 0 AND 9007199254740991),
    expires_at BIGINT NOT NULL CHECK (expires_at BETWEEN 0 AND 9007199254740991),
    activated_by_user_principal_id TEXT,
    decided_at BIGINT CHECK (decided_at BETWEEN 0 AND 9007199254740991),
    decided_by TEXT,
    reason TEXT,
    version BIGINT NOT NULL CHECK (version BETWEEN 1 AND 9007199254740991),
    CHECK (expires_at >= requested_at),
    CHECK ((decided_at IS NULL) = (decided_by IS NULL)),
    CHECK (state NOT IN ('approved', 'rejected') OR decided_at IS NOT NULL),
    CHECK (state != 'pending' OR decided_at IS NULL)
);

CREATE INDEX device_activation_reviews_state_expiry
    ON trellis_platform.device_activation_reviews (state, expires_at);

CREATE TABLE trellis_platform.service_updates (
    update_id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL REFERENCES trellis_platform.tenants(tenant_id),
    deployment_id TEXT NOT NULL,
    instance_id TEXT NOT NULL,
    participant_id TEXT NOT NULL,
    participant_digest TEXT NOT NULL,
    -- Canonical evidence JSON preserved as TEXT.
    evidence_json TEXT NOT NULL,
    base_binding_revision BIGINT NOT NULL CHECK (base_binding_revision >= 1),
    changes_json JSONB NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('pending', 'applied', 'rejected', 'superseded')),
    requested_at BIGINT NOT NULL CHECK (requested_at BETWEEN 0 AND 9007199254740991),
    decided_at BIGINT CHECK (decided_at BETWEEN 0 AND 9007199254740991),
    decided_by TEXT,
    revision BIGINT NOT NULL CHECK (revision >= 1),
    -- Claim lease for FOR UPDATE SKIP LOCKED materialization across replicas.
    materializing_until BIGINT,
    CHECK ((state = 'pending') = (decided_at IS NULL))
);

CREATE INDEX service_updates_deployment_idx
    ON trellis_platform.service_updates (tenant_id, deployment_id, state, update_id);

CREATE TABLE trellis_platform.service_claims (
    claim_id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL REFERENCES trellis_platform.tenants(tenant_id),
    principal_id TEXT NOT NULL UNIQUE REFERENCES trellis_platform.principals(principal_id),
    identity_key_id TEXT NOT NULL UNIQUE CHECK (length(identity_key_id) = 43),
    identity_public_key TEXT NOT NULL UNIQUE CHECK (length(identity_public_key) = 43),
    title TEXT NOT NULL CHECK (length(trim(title)) > 0),
    instance_title TEXT NOT NULL CHECK (length(trim(instance_title)) > 0),
    state TEXT NOT NULL CHECK (state IN ('waiting', 'claimed', 'removed')),
    deployment_id TEXT REFERENCES trellis_platform.deployments(deployment_id),
    created_at BIGINT NOT NULL CHECK (created_at BETWEEN 0 AND 9007199254740991),
    created_by TEXT NOT NULL,
    revision BIGINT NOT NULL CHECK (revision >= 1)
);

CREATE INDEX service_claims_tenant_idx
    ON trellis_platform.service_claims (tenant_id, state);

CREATE TABLE trellis_platform.provider_certificates (
    certificate_digest TEXT PRIMARY KEY CHECK (length(certificate_digest) = 43),
    tenant_id TEXT NOT NULL REFERENCES trellis_platform.tenants(tenant_id),
    deployment_id TEXT NOT NULL REFERENCES trellis_platform.deployments(deployment_id),
    instance_id TEXT NOT NULL CHECK (length(instance_id) > 0),
    principal_id TEXT NOT NULL REFERENCES trellis_platform.principals(principal_id),
    api_id TEXT NOT NULL,
    api_generation BIGINT NOT NULL CHECK (api_generation >= 1),
    implementation_digest TEXT NOT NULL CHECK (length(implementation_digest) = 43),
    issuer_key_id TEXT NOT NULL REFERENCES trellis_platform.authorization_issuers(key_id),
    implemented_actions_json JSONB NOT NULL,
    signed_bytes BYTEA NOT NULL,
    issued_at BIGINT NOT NULL,
    expires_at BIGINT NOT NULL,
    CHECK (expires_at > issued_at)
);

CREATE INDEX provider_certificates_deployment_idx
    ON trellis_platform.provider_certificates (deployment_id, api_id, api_generation);
CREATE INDEX provider_certificates_expiry_idx
    ON trellis_platform.provider_certificates (expires_at);

-- =============================================================================
-- 7. Resources (3 tables)
-- =============================================================================

-- Resources (absorbs append-only commitment history_json JSONB).
CREATE TABLE trellis_platform.resources (
    tenant_id TEXT NOT NULL REFERENCES trellis_platform.tenants(tenant_id),
    resource_id TEXT NOT NULL CHECK (length(resource_id) = 43),
    allocation_id TEXT NOT NULL,
    owner_kind TEXT NOT NULL CHECK (owner_kind IN ('user', 'deployment')),
    owner_id TEXT NOT NULL CHECK (length(owner_id) > 0),
    participant_id TEXT CHECK (participant_id IS NULL OR length(participant_id) > 0),
    namespace_json JSONB,
    kind TEXT NOT NULL CHECK (kind IN ('consumer', 'job', 'kv', 'state', 'store', 'webhook')),
    local_name TEXT NOT NULL CHECK (length(local_name) > 0),
    commitment_json JSONB NOT NULL,
    physical_id TEXT CHECK (physical_id IS NULL OR length(physical_id) > 0),
    actual_json JSONB,
    state TEXT NOT NULL CHECK (state IN ('detached', 'destroying', 'failed', 'pending', 'ready')),
    readiness_reason TEXT,
    binding_revision BIGINT NOT NULL CHECK (binding_revision BETWEEN 1 AND 9007199254740991),
    revision BIGINT NOT NULL CHECK (revision BETWEEN 1 AND 9007199254740991),
    history_json JSONB NOT NULL DEFAULT '[]'::jsonb,
    created_at BIGINT NOT NULL CHECK (created_at BETWEEN 0 AND 9007199254740991),
    updated_at BIGINT NOT NULL CHECK (updated_at BETWEEN 0 AND 9007199254740991),
    PRIMARY KEY (tenant_id, resource_id),
    UNIQUE (tenant_id, owner_kind, owner_id, participant_id, kind, local_name),
    CHECK (updated_at >= created_at)
);

CREATE TABLE trellis_platform.resource_removals (
    tenant_id TEXT NOT NULL REFERENCES trellis_platform.tenants(tenant_id),
    actor_id TEXT NOT NULL,
    request_id TEXT NOT NULL,
    resource_id TEXT NOT NULL CHECK (length(resource_id) = 43),
    resource_revision BIGINT NOT NULL,
    physical_id TEXT NOT NULL,
    allocation_id TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('accepted', 'executing', 'completed')),
    execution_owner TEXT,
    lease_until BIGINT,
    CHECK (
        (state = 'executing' AND execution_owner IS NOT NULL AND lease_until IS NOT NULL)
        OR (state != 'executing' AND execution_owner IS NULL AND lease_until IS NULL)
    ),
    PRIMARY KEY (tenant_id, actor_id, request_id)
);

CREATE TABLE trellis_platform.resource_binding_evidence (
    tenant_id TEXT NOT NULL REFERENCES trellis_platform.tenants(tenant_id),
    owner_kind TEXT NOT NULL CHECK (owner_kind IN ('user', 'deployment')),
    owner_id TEXT NOT NULL CHECK (length(owner_id) > 0),
    participant_tenant_id TEXT NOT NULL REFERENCES trellis_platform.tenants(tenant_id),
    participant_id TEXT NOT NULL CHECK (length(participant_id) > 0),
    installed_revision BIGINT NOT NULL CHECK (installed_revision BETWEEN 1 AND 9007199254740991),
    resource_kind TEXT NOT NULL CHECK (length(resource_kind) > 0),
    local_name TEXT NOT NULL CHECK (length(local_name) > 0),
    binding_id TEXT NOT NULL CHECK (length(binding_id) > 0),
    provider_identity TEXT NOT NULL CHECK (length(provider_identity) > 0),
    actual_json JSONB,
    state TEXT NOT NULL CHECK (state IN ('available', 'unavailable', 'stale')),
    materialized_at BIGINT NOT NULL CHECK (materialized_at BETWEEN 0 AND 9007199254740991),
    error TEXT,
    PRIMARY KEY (tenant_id, owner_kind, owner_id, participant_id, installed_revision, resource_kind, local_name),
    UNIQUE (tenant_id, owner_kind, owner_id, participant_id, installed_revision, binding_id),
    FOREIGN KEY (participant_tenant_id, participant_id, installed_revision)
        REFERENCES trellis_platform.installed_participants(tenant_id, participant_id, revision)
);

-- =============================================================================
-- 8. OAuth Clients, Grants, Sessions & Authorities (11 tables, 0 triggers)
-- =============================================================================

-- OAuth clients (`system` for trellis.console/trellis.cli; workspace `tenant_id` for tenant-scoped clients).
-- Absorbs 1:1 client_config_declaration JSONB.
CREATE TABLE trellis_platform.oauth_clients (
    client_id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL REFERENCES trellis_platform.tenants(tenant_id),
    kind TEXT NOT NULL CHECK (kind IN ('browser', 'native')),
    display_name TEXT NOT NULL,
    redirect_uris_json JSONB NOT NULL,
    development BOOLEAN NOT NULL,
    implied_capabilities_json JSONB NOT NULL,
    metadata_json JSONB NOT NULL,
    config_declaration_json JSONB,
    state TEXT NOT NULL CHECK (state IN ('active', 'disabled', 'deleted')),
    revision BIGINT NOT NULL CHECK (revision >= 1),
    created_at BIGINT NOT NULL,
    updated_at BIGINT NOT NULL
);

CREATE INDEX oauth_clients_tenant_idx
    ON trellis_platform.oauth_clients (tenant_id, state);

CREATE TABLE trellis_platform.portal_themes (
    client_id TEXT PRIMARY KEY,
    theme_json JSONB NOT NULL,
    logo_format TEXT CHECK (logo_format IN ('png', 'jpeg', 'webp', 'svg')),
    logo BYTEA CHECK (logo IS NULL OR octet_length(logo) <= 262144),
    stylesheet TEXT CHECK (stylesheet IS NULL OR length(stylesheet) <= 65536),
    revision BIGINT NOT NULL CHECK (revision >= 1),
    updated_at BIGINT NOT NULL,
    CHECK ((logo IS NULL) = (logo_format IS NULL)),
    CHECK (stylesheet IS NULL OR client_id = '')
);

CREATE TABLE trellis_platform.cimd_clients (
    client_id TEXT PRIMARY KEY,
    kind TEXT NOT NULL CHECK (kind IN ('browser', 'native')),
    metadata_digest TEXT NOT NULL,
    metadata_json JSONB NOT NULL,
    observed_at BIGINT NOT NULL,
    expires_at BIGINT NOT NULL CHECK (expires_at > observed_at)
);

CREATE INDEX cimd_clients_expiry_idx ON trellis_platform.cimd_clients (expires_at);

CREATE TABLE trellis_platform.remembered_consent (
    tenant_id TEXT NOT NULL REFERENCES trellis_platform.tenants(tenant_id),
    principal_id TEXT NOT NULL REFERENCES trellis_platform.principals(principal_id),
    client_id TEXT NOT NULL,
    binding_kind TEXT NOT NULL CHECK (binding_kind IN ('browser', 'native')),
    binding_value TEXT NOT NULL,
    capability_tenant_id TEXT NOT NULL REFERENCES trellis_platform.tenants(tenant_id),
    capability_id TEXT NOT NULL,
    capability_generation BIGINT NOT NULL,
    consent_revision BIGINT NOT NULL CHECK (consent_revision >= 1),
    decision TEXT NOT NULL CHECK (decision IN ('approved', 'declined')),
    expires_at BIGINT,
    revision BIGINT NOT NULL CHECK (revision >= 1),
    updated_at BIGINT NOT NULL,
    PRIMARY KEY (
        tenant_id, principal_id, client_id, binding_kind, binding_value,
        capability_tenant_id, capability_id, capability_generation, consent_revision
    ),
    FOREIGN KEY (capability_tenant_id, capability_id, capability_generation)
        REFERENCES trellis_platform.capability_identities(tenant_id, capability_id, identity_generation)
);

CREATE INDEX remembered_consent_binding_idx
    ON trellis_platform.remembered_consent (tenant_id, principal_id, client_id, binding_kind, binding_value, expires_at);

CREATE TABLE trellis_platform.oauth_grants (
    oauth_grant_id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL REFERENCES trellis_platform.tenants(tenant_id),
    principal_id TEXT NOT NULL REFERENCES trellis_platform.principals(principal_id),
    login_session_id TEXT NOT NULL REFERENCES trellis_platform.login_sessions(login_session_id),
    client_id TEXT NOT NULL,
    binding_kind TEXT NOT NULL CHECK (binding_kind IN ('browser', 'native')),
    binding_value TEXT NOT NULL,
    durable_dpop_jkt TEXT NOT NULL CHECK (length(durable_dpop_jkt) = 43),
    public_jwk_json JSONB NOT NULL CHECK ((public_jwk_json ? 'd') = FALSE),
    required_capabilities_json JSONB NOT NULL,
    optional_capabilities_json JSONB NOT NULL,
    approved_capabilities_json JSONB NOT NULL,
    consent_basis_json JSONB NOT NULL,
    created_at BIGINT NOT NULL,
    expires_at BIGINT NOT NULL,
    revoked_at BIGINT,
    revision BIGINT NOT NULL CHECK (revision >= 1),
    CHECK (expires_at > created_at),
    UNIQUE (oauth_grant_id, principal_id),
    FOREIGN KEY (login_session_id, principal_id)
        REFERENCES trellis_platform.login_sessions(login_session_id, principal_id)
);

CREATE INDEX oauth_grants_login_idx
    ON trellis_platform.oauth_grants (login_session_id, revoked_at, expires_at);
CREATE INDEX oauth_grants_binding_idx
    ON trellis_platform.oauth_grants (tenant_id, principal_id, client_id, binding_kind, binding_value, revoked_at);
CREATE INDEX oauth_grants_client_idx
    ON trellis_platform.oauth_grants (tenant_id, client_id, revoked_at, oauth_grant_id);

CREATE TABLE trellis_platform.oauth_families (
    family_lookup_hash TEXT PRIMARY KEY CHECK (length(family_lookup_hash) = 43),
    tenant_id TEXT NOT NULL REFERENCES trellis_platform.tenants(tenant_id),
    oauth_grant_id TEXT NOT NULL REFERENCES trellis_platform.oauth_grants(oauth_grant_id),
    expires_at BIGINT NOT NULL,
    revoked_at BIGINT,
    revision BIGINT NOT NULL CHECK (revision >= 1),
    UNIQUE (family_lookup_hash, oauth_grant_id)
);

CREATE INDEX oauth_families_grant_idx
    ON trellis_platform.oauth_families (oauth_grant_id, revoked_at);

CREATE TABLE trellis_platform.oauth_artifacts (
    kind TEXT NOT NULL CHECK (kind IN (
        'authorization', 'upstream', 'code', 'device', 'deviceSelection',
        'token', 'refresh', 'dpopReplay', 'client'
    )),
    lookup_hash TEXT NOT NULL CHECK (length(lookup_hash) = 43),
    tenant_id TEXT NOT NULL DEFAULT 'default' REFERENCES trellis_platform.tenants(tenant_id),
    client_id TEXT,
    user_code_hash TEXT,
    grant_established_at_ns BIGINT NOT NULL DEFAULT 0,
    family_lookup_hash TEXT,
    oauth_grant_id TEXT REFERENCES trellis_platform.oauth_grants(oauth_grant_id),
    sealed_record BYTEA NOT NULL,
    expires_at BIGINT NOT NULL,
    revision BIGINT NOT NULL CHECK (revision >= 1),
    consumed_at BIGINT,
    PRIMARY KEY (kind, lookup_hash)
);

CREATE INDEX oauth_artifacts_expiry_idx ON trellis_platform.oauth_artifacts (expires_at);
CREATE INDEX oauth_artifacts_family_idx ON trellis_platform.oauth_artifacts (family_lookup_hash, kind);
CREATE UNIQUE INDEX oauth_artifacts_user_code_idx
    ON trellis_platform.oauth_artifacts (user_code_hash)
    WHERE user_code_hash IS NOT NULL;
CREATE INDEX oauth_artifacts_client_idx ON trellis_platform.oauth_artifacts (client_id, kind);

CREATE TABLE trellis_platform.oauth_barriers (
    kind TEXT NOT NULL CHECK (kind IN ('client', 'family')),
    scope TEXT NOT NULL,
    recorded_at_ns BIGINT NOT NULL,
    expires_at BIGINT NOT NULL,
    PRIMARY KEY (kind, scope)
);

-- Logical authorization sessions.
-- Replaces SQLite trigger-maintained `auth_session_capabilities` with `approved_capability_ids TEXT[]` (GIN),
-- and absorbs 1:1 `auth_authorization_revocations` directly (also eliminating #255 by construction).
CREATE TABLE trellis_platform.authorization_sessions (
    authorization_session_id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL REFERENCES trellis_platform.tenants(tenant_id),
    principal_id TEXT NOT NULL REFERENCES trellis_platform.principals(principal_id),
    binding_kind TEXT NOT NULL CHECK (binding_kind IN ('browser', 'native', 'service', 'device')),
    binding_key TEXT NOT NULL CHECK (length(binding_key) = 43),
    binding_json JSONB NOT NULL,
    runtime_id TEXT NOT NULL,
    session_public_key TEXT NOT NULL CHECK (length(session_public_key) = 43),
    credential_kind TEXT NOT NULL CHECK (credential_kind IN ('oauthGrant', 'provisionedIdentity')),
    oauth_grant_id TEXT REFERENCES trellis_platform.oauth_grants(oauth_grant_id),
    original_refresh_family_id TEXT,
    refresh_family_lookup_hash TEXT,
    identity_key_id TEXT,
    selected_capabilities_json JSONB NOT NULL,
    approved_capabilities_json JSONB NOT NULL,
    approved_capability_ids TEXT[] NOT NULL DEFAULT '{}',
    issued_at BIGINT NOT NULL,
    hard_deadline BIGINT NOT NULL,
    latest_context_expiry BIGINT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('active', 'superseded', 'revoked')),
    retired_at BIGINT,
    enforce_not_before BIGINT,
    -- 1:1 signed revocation record (populated when revoked/reduced).
    revocation_cutoff BIGINT,
    revocation_reason TEXT,
    revocation_mode TEXT CHECK (revocation_mode IS NULL OR revocation_mode IN ('reduction', 'hard')),
    revocation_issuer_key_id TEXT REFERENCES trellis_platform.authorization_issuers(key_id),
    revocation_signed_bytes BYTEA,
    revocation_latest_context_expiry BIGINT,
    revocation_created_at BIGINT,
    revision BIGINT NOT NULL CHECK (revision >= 1),
    CHECK (
        (credential_kind = 'oauthGrant' AND oauth_grant_id IS NOT NULL AND identity_key_id IS NULL
            AND original_refresh_family_id IS NOT NULL AND refresh_family_lookup_hash IS NOT NULL
            AND binding_kind IN ('browser', 'native'))
        OR (credential_kind = 'provisionedIdentity' AND identity_key_id IS NOT NULL
            AND oauth_grant_id IS NULL AND original_refresh_family_id IS NULL AND refresh_family_lookup_hash IS NULL
            AND binding_kind IN ('service', 'device'))
    ),
    CHECK (issued_at < hard_deadline AND latest_context_expiry <= hard_deadline),
    CHECK ((state = 'active') = (retired_at IS NULL)),
    FOREIGN KEY (oauth_grant_id, principal_id)
        REFERENCES trellis_platform.oauth_grants(oauth_grant_id, principal_id),
    FOREIGN KEY (refresh_family_lookup_hash, oauth_grant_id)
        REFERENCES trellis_platform.oauth_families(family_lookup_hash, oauth_grant_id)
);

CREATE UNIQUE INDEX authorization_session_active_runtime_idx
    ON trellis_platform.authorization_sessions (tenant_id, binding_key, runtime_id, session_public_key)
    WHERE state = 'active';
CREATE INDEX authorization_sessions_principal_idx
    ON trellis_platform.authorization_sessions (principal_id, state, authorization_session_id);
CREATE INDEX authorization_sessions_grant_idx
    ON trellis_platform.authorization_sessions (oauth_grant_id, state, authorization_session_id);
CREATE INDEX authorization_sessions_identity_idx
    ON trellis_platform.authorization_sessions (identity_key_id, state, authorization_session_id);
CREATE INDEX authorization_sessions_runtime_idx
    ON trellis_platform.authorization_sessions (runtime_id, state, authorization_session_id);
CREATE INDEX authorization_sessions_expiry_idx
    ON trellis_platform.authorization_sessions (hard_deadline, state);
CREATE INDEX authorization_sessions_active_binding_idx
    ON trellis_platform.authorization_sessions (tenant_id, binding_kind, binding_key, state, issued_at);
CREATE INDEX authorization_sessions_family_idx
    ON trellis_platform.authorization_sessions (refresh_family_lookup_hash)
    WHERE refresh_family_lookup_hash IS NOT NULL;
CREATE INDEX authorization_sessions_capabilities_gin
    ON trellis_platform.authorization_sessions USING GIN (approved_capability_ids);

-- Signed session authorities; replaces SQLite trigger-maintained `auth_session_apis` with `api_ids TEXT[]` (GIN).
CREATE TABLE trellis_platform.session_authorities (
    context_digest TEXT PRIMARY KEY CHECK (length(context_digest) = 43),
    tenant_id TEXT NOT NULL REFERENCES trellis_platform.tenants(tenant_id),
    authorization_session_id TEXT NOT NULL
        REFERENCES trellis_platform.authorization_sessions(authorization_session_id),
    issuer_key_id TEXT NOT NULL REFERENCES trellis_platform.authorization_issuers(key_id),
    signed_bytes BYTEA NOT NULL,
    api_snapshots_json JSONB NOT NULL,
    api_ids TEXT[] NOT NULL DEFAULT '{}',
    issued_at BIGINT NOT NULL,
    not_before BIGINT NOT NULL,
    expires_at BIGINT NOT NULL,
    maximum_acceptance_deadline BIGINT NOT NULL,
    projection_json JSONB NOT NULL,
    CHECK (not_before <= issued_at AND issued_at < expires_at AND expires_at <= maximum_acceptance_deadline),
    UNIQUE (context_digest, authorization_session_id)
);

CREATE INDEX session_authorities_session_expiry_idx
    ON trellis_platform.session_authorities (authorization_session_id, expires_at);
CREATE INDEX session_authorities_issuer_idx
    ON trellis_platform.session_authorities (issuer_key_id);
CREATE INDEX session_authorities_api_ids_gin
    ON trellis_platform.session_authorities USING GIN (api_ids);

CREATE TABLE trellis_platform.attachments (
    attachment_id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL REFERENCES trellis_platform.tenants(tenant_id),
    server_id TEXT NOT NULL,
    broker_client_id BIGINT NOT NULL CHECK (broker_client_id >= 1),
    authorization_session_id TEXT NOT NULL
        REFERENCES trellis_platform.authorization_sessions(authorization_session_id),
    context_digest TEXT NOT NULL,
    ephemeral_nkey TEXT NOT NULL CHECK (length(ephemeral_nkey) = 56),
    transport_policy_digest TEXT NOT NULL CHECK (length(transport_policy_digest) = 43),
    transport_policy_json JSONB NOT NULL,
    broker_user_nkey TEXT NOT NULL CHECK (length(broker_user_nkey) = 56),
    state TEXT NOT NULL CHECK (state IN ('pending', 'admitted', 'closed')),
    created_at BIGINT NOT NULL,
    admitted_at BIGINT,
    closed_at BIGINT,
    kicked_at BIGINT,
    UNIQUE (server_id, broker_client_id, attachment_id),
    FOREIGN KEY (context_digest, authorization_session_id)
        REFERENCES trellis_platform.session_authorities(context_digest, authorization_session_id)
);

CREATE INDEX attachments_session_idx
    ON trellis_platform.attachments (authorization_session_id, state, attachment_id);
CREATE INDEX attachments_broker_idx
    ON trellis_platform.attachments (server_id, broker_client_id, state);
CREATE INDEX attachments_closed_idx
    ON trellis_platform.attachments (state, context_digest);

-- =============================================================================
-- 9. Config Revisions & Webhook Endpoints (4 tables)
-- =============================================================================

CREATE TABLE trellis_platform.config_revisions (
    tenant_id TEXT NOT NULL REFERENCES trellis_platform.tenants(tenant_id),
    target_key TEXT NOT NULL CHECK (length(target_key) > 0),
    revision BIGINT NOT NULL CHECK (revision BETWEEN 1 AND 4294967295),
    deployment_id TEXT REFERENCES trellis_platform.deployments(deployment_id) ON DELETE CASCADE,
    instance_id TEXT REFERENCES trellis_platform.instances(instance_id) ON DELETE CASCADE,
    client_id TEXT REFERENCES trellis_platform.oauth_clients(client_id) ON DELETE CASCADE,
    claim_id TEXT REFERENCES trellis_platform.service_claims(claim_id) ON DELETE CASCADE,
    values_json JSONB NOT NULL,
    sealed_secrets BYTEA,
    changed_json JSONB NOT NULL,
    changed_secrets_json JSONB NOT NULL,
    created_by TEXT NOT NULL,
    created_at BIGINT NOT NULL CHECK (created_at BETWEEN 0 AND 9007199254740991),
    PRIMARY KEY (tenant_id, target_key, revision),
    CHECK (
        (deployment_id IS NOT NULL AND instance_id IS NULL AND client_id IS NULL
            AND claim_id IS NULL AND target_key = 'deployment:' || deployment_id)
        OR (deployment_id IS NOT NULL AND instance_id IS NOT NULL AND client_id IS NULL
            AND claim_id IS NULL AND target_key = 'instance:' || instance_id)
        OR (deployment_id IS NULL AND instance_id IS NULL AND client_id IS NOT NULL
            AND claim_id IS NULL AND target_key = 'client:' || client_id)
        OR (deployment_id IS NULL AND instance_id IS NULL AND client_id IS NULL
            AND claim_id IS NOT NULL AND target_key = 'claim:' || claim_id)
    )
);

CREATE TABLE trellis_platform.config_secret_generations (
    generation BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    tenant_id TEXT NOT NULL REFERENCES trellis_platform.tenants(tenant_id),
    target_key TEXT NOT NULL CHECK (length(target_key) > 0),
    field TEXT NOT NULL CHECK (length(field) > 0),
    revision BIGINT NOT NULL CHECK (revision BETWEEN 1 AND 4294967295),
    deployment_id TEXT REFERENCES trellis_platform.deployments(deployment_id) ON DELETE CASCADE,
    instance_id TEXT REFERENCES trellis_platform.instances(instance_id) ON DELETE CASCADE,
    claim_id TEXT REFERENCES trellis_platform.service_claims(claim_id) ON DELETE CASCADE,
    predecessor BIGINT,
    predecessor_revision BIGINT CHECK (predecessor_revision BETWEEN 1 AND 4294967295),
    changed_at BIGINT NOT NULL CHECK (changed_at BETWEEN 0 AND 9007199254740991),
    UNIQUE (tenant_id, target_key, field, revision),
    CHECK ((predecessor IS NULL) = (predecessor_revision IS NULL))
);

-- Webhook endpoint declarations; absorbs per-endpoint settings_json JSONB.
CREATE TABLE trellis_platform.webhook_endpoints (
    deployment_id TEXT NOT NULL REFERENCES trellis_platform.deployments(deployment_id) ON DELETE CASCADE,
    tenant_id TEXT NOT NULL REFERENCES trellis_platform.tenants(tenant_id),
    endpoint TEXT NOT NULL CHECK (length(endpoint) > 0),
    service_name TEXT NOT NULL CHECK (length(service_name) > 0),
    enabled BOOLEAN NOT NULL,
    settings_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at BIGINT NOT NULL CHECK (created_at BETWEEN 0 AND 9007199254740991),
    PRIMARY KEY (deployment_id, endpoint)
);

CREATE TABLE trellis_platform.webhook_urls (
    url_id TEXT PRIMARY KEY CHECK (length(url_id) = 28),
    tenant_id TEXT NOT NULL REFERENCES trellis_platform.tenants(tenant_id),
    deployment_id TEXT NOT NULL,
    endpoint TEXT NOT NULL,
    current BOOLEAN NOT NULL,
    created_at BIGINT NOT NULL CHECK (created_at BETWEEN 0 AND 9007199254740991),
    FOREIGN KEY (deployment_id, endpoint)
        REFERENCES trellis_platform.webhook_endpoints(deployment_id, endpoint)
        ON DELETE CASCADE
);

CREATE UNIQUE INDEX webhook_urls_current_idx
    ON trellis_platform.webhook_urls (deployment_id, endpoint)
    WHERE current = TRUE;

-- =============================================================================
-- 10. Idempotency, Queues, Security Audit & Export Spools (6 tables)
-- =============================================================================

CREATE TABLE trellis_platform.idempotency_results (
    scope_key TEXT PRIMARY KEY CHECK (length(scope_key) = 43),
    tenant_id TEXT NOT NULL DEFAULT 'default' REFERENCES trellis_platform.tenants(tenant_id),
    purpose TEXT NOT NULL CHECK (length(purpose) > 0),
    signer_id TEXT NOT NULL CHECK (length(signer_id) > 0),
    request_id TEXT NOT NULL CHECK (length(request_id) > 0),
    request_digest TEXT NOT NULL CHECK (length(request_digest) = 43),
    result_json JSONB NOT NULL,
    created_at BIGINT NOT NULL CHECK (created_at BETWEEN 0 AND 9007199254740991),
    expires_at BIGINT NOT NULL CHECK (expires_at BETWEEN 0 AND 9007199254740991),
    CHECK (expires_at >= created_at),
    UNIQUE (tenant_id, purpose, signer_id, request_id)
);

CREATE TABLE trellis_platform.enforcement_work (
    work_id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL DEFAULT 'default' REFERENCES trellis_platform.tenants(tenant_id),
    scope_kind TEXT NOT NULL,
    scope_key TEXT NOT NULL,
    scope_json JSONB NOT NULL,
    lane INTEGER NOT NULL CHECK (lane IN (0, 1)),
    cursor TEXT,
    state TEXT NOT NULL CHECK (state IN ('queued', 'running', 'completed')),
    scanned_sessions BIGINT NOT NULL DEFAULT 0 CHECK (scanned_sessions >= 0),
    retired_sessions BIGINT NOT NULL DEFAULT 0 CHECK (retired_sessions >= 0),
    pending_kicks BIGINT NOT NULL DEFAULT 0 CHECK (pending_kicks >= 0),
    failed_kicks BIGINT NOT NULL DEFAULT 0 CHECK (failed_kicks >= 0),
    next_attempt_at BIGINT NOT NULL,
    created_at BIGINT NOT NULL,
    completed_at BIGINT,
    stuck_since BIGINT,
    stuck_error TEXT,
    stuck_logged_at BIGINT
);

CREATE INDEX enforcement_work_ready_idx
    ON trellis_platform.enforcement_work (state, lane, next_attempt_at, created_at, work_id)
    WHERE state != 'completed';

CREATE TABLE trellis_platform.post_commit_actions (
    action_id TEXT PRIMARY KEY CHECK (length(action_id) = 43),
    tenant_id TEXT NOT NULL DEFAULT 'default' REFERENCES trellis_platform.tenants(tenant_id),
    kind TEXT NOT NULL CHECK (kind IN (
        'event', 'kick', 'authority_publish', 'session_revoke', 'resource_reconcile',
        'transport_reevaluate', 'providers_notice', 'issuer_notice', 'issuer_activate',
        'operation_storage_delete'
    )),
    payload_json JSONB NOT NULL,
    created_at BIGINT NOT NULL CHECK (created_at BETWEEN 0 AND 9007199254740991),
    attempts BIGINT NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    next_attempt_at BIGINT NOT NULL CHECK (next_attempt_at BETWEEN 0 AND 9007199254740991),
    claimed_until BIGINT CHECK (claimed_until BETWEEN 0 AND 9007199254740991),
    claim_token TEXT,
    last_error TEXT,
    predecessor_action_id TEXT,
    enforcement_work_id TEXT REFERENCES trellis_platform.enforcement_work(work_id),
    cursor TEXT,
    event_delivery_json JSONB,
    failed_at BIGINT CHECK (failed_at BETWEEN 0 AND 9007199254740991)
);

CREATE INDEX post_commit_actions_ready_idx
    ON trellis_platform.post_commit_actions (next_attempt_at, action_id)
    WHERE failed_at IS NULL;
CREATE INDEX post_commit_actions_predecessor_idx
    ON trellis_platform.post_commit_actions (predecessor_action_id);

CREATE TABLE trellis_platform.security_audit (
    audit_id TEXT PRIMARY KEY,
    tenant_id TEXT,
    actor_principal_id TEXT REFERENCES trellis_platform.principals(principal_id),
    kind TEXT NOT NULL,
    target_id TEXT NOT NULL,
    data_json JSONB NOT NULL,
    created_at BIGINT NOT NULL
);

CREATE INDEX security_audit_target_idx
    ON trellis_platform.security_audit (target_id, created_at, audit_id);
CREATE INDEX security_audit_tenant_idx
    ON trellis_platform.security_audit (tenant_id, created_at, audit_id);
CREATE INDEX security_audit_created_idx
    ON trellis_platform.security_audit (created_at, audit_id);

-- Signed gzipped NDJSON audit archives stored in Postgres (every row carries tenant_id for #270).
CREATE TABLE trellis_platform.security_audit_archives (
    archive_id TEXT PRIMARY KEY,
    first_audit_id TEXT NOT NULL,
    last_audit_id TEXT NOT NULL,
    first_created_at BIGINT NOT NULL,
    last_created_at BIGINT NOT NULL,
    row_count BIGINT NOT NULL CHECK (row_count >= 1),
    issuer_key_id TEXT NOT NULL REFERENCES trellis_platform.authorization_issuers(key_id),
    signature TEXT NOT NULL,
    ndjson_gzip BYTEA NOT NULL,
    created_at BIGINT NOT NULL
);

CREATE INDEX security_audit_archives_created_idx
    ON trellis_platform.security_audit_archives (created_at DESC, archive_id DESC);

-- Cross-replica 1h service export spool metadata (payload lives in NATS Object Store).
CREATE TABLE trellis_platform.service_export_spools (
    export_token_hash TEXT PRIMARY KEY CHECK (length(export_token_hash) = 43),
    tenant_id TEXT NOT NULL REFERENCES trellis_platform.tenants(tenant_id),
    deployment_id TEXT NOT NULL,
    principal_id TEXT NOT NULL REFERENCES trellis_platform.principals(principal_id),
    object_bucket TEXT NOT NULL,
    object_name TEXT NOT NULL,
    sealed_key BYTEA NOT NULL,
    byte_length BIGINT NOT NULL CHECK (byte_length >= 0),
    created_at BIGINT NOT NULL,
    expires_at BIGINT NOT NULL CHECK (expires_at > created_at)
);

CREATE INDEX service_export_spools_expiry_idx
    ON trellis_platform.service_export_spools (expires_at);
