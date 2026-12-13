-- Preserve the original signed evidence. An account-specific signature of
-- a shared API is identified by the exact source snapshot, including its issuer.
ALTER TABLE trellis_platform.api_verification_snapshots
    ADD COLUMN source_digest text,
    DROP CONSTRAINT api_verification_snapshots_tenant_id_api_id_generation_acce_key;
CREATE UNIQUE INDEX catalog_accepted_revision
    ON trellis_platform.api_verification_snapshots
    (tenant_id, api_id, generation, accepted_revision, issuer_key_id, source_digest)
    NULLS NOT DISTINCT;
CREATE UNIQUE INDEX catalog_workspace_signature
    ON trellis_platform.api_verification_snapshots (tenant_id, source_digest)
    WHERE source_digest IS NOT NULL;
CREATE INDEX catalog_verification_digest
    ON trellis_platform.api_verification_snapshots (snapshot_digest);
