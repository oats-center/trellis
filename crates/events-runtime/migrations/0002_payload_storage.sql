-- The event API decodes the original bytes. Older projections may still have
-- derived JSON and text columns, but no query searches their contents.
DROP INDEX trellis_events.idx_events_payload_json_gin;

-- Installation-wide oldest record for storage telemetry.
CREATE INDEX idx_events_projected_at ON trellis_events.events (projected_at_ns);
CREATE INDEX idx_dead_letters_updated_at ON trellis_events.consumer_dead_letters (updated_at_ns);
