-- Retention and recent activity span endpoints and outcomes within a workspace.
CREATE INDEX webhook_attempts_received_idx
    ON trellis_webhooks.webhook_attempts(tenant_id, received_at);
