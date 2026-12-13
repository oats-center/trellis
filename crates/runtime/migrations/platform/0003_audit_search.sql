-- An external database may reserve extension management for a DBA.
-- Reuse the documented index if built concurrently before upgrade.
DO $migration$
DECLARE
    trgm_schema name;
BEGIN
    BEGIN
        CREATE EXTENSION IF NOT EXISTS pg_trgm WITH SCHEMA public;
    EXCEPTION WHEN insufficient_privilege OR feature_not_supported OR undefined_file THEN
        RAISE NOTICE 'Skipping substring index: %', SQLERRM;
        RETURN;
    END;
    SELECT n.nspname INTO STRICT trgm_schema
    FROM pg_extension e JOIN pg_namespace n ON n.oid = e.extnamespace
    WHERE e.extname = 'pg_trgm';

    EXECUTE format($index$
        CREATE INDEX IF NOT EXISTS operator_audit_search
        ON trellis_platform.security_audit USING gin (
            lower(kind) %1$I.gin_trgm_ops,
            lower(target_id) %1$I.gin_trgm_ops,
            lower(coalesce(actor_principal_id, '')) %1$I.gin_trgm_ops,
            lower(data_json::text) %1$I.gin_trgm_ops
        );
    $index$, trgm_schema);
END
$migration$;
