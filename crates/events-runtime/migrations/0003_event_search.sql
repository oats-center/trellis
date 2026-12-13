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
        CREATE INDEX IF NOT EXISTS operator_event_search
        ON trellis_events.events USING gin (
            event_id %1$I.gin_trgm_ops,
            subject %1$I.gin_trgm_ops,
            owner_contract_id %1$I.gin_trgm_ops,
            owner_event_name %1$I.gin_trgm_ops,
            publisher_deployment_id %1$I.gin_trgm_ops,
            publisher_participant_id %1$I.gin_trgm_ops,
            trace_id %1$I.gin_trgm_ops
        );
    $index$, trgm_schema);
END
$migration$;
