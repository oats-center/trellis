-- A deployment determines the workspace of its instances and webhook routes.
-- Keep global deployment IDs for lookups and enforce ownership on writes.
ALTER TABLE trellis_platform.deployments
    ADD UNIQUE (tenant_id, deployment_id);

UPDATE trellis_platform.instances i SET tenant_id = d.tenant_id
FROM trellis_platform.deployments d
WHERE i.deployment_id = d.deployment_id AND i.tenant_id <> d.tenant_id;
ALTER TABLE trellis_platform.instances
    DROP CONSTRAINT instances_deployment_id_fkey,
    ADD FOREIGN KEY (tenant_id, deployment_id)
        REFERENCES trellis_platform.deployments (tenant_id, deployment_id) ON DELETE CASCADE;

UPDATE trellis_platform.webhook_endpoints e SET tenant_id = d.tenant_id
FROM trellis_platform.deployments d
WHERE e.deployment_id = d.deployment_id AND e.tenant_id <> d.tenant_id;
ALTER TABLE trellis_platform.webhook_endpoints
    DROP CONSTRAINT webhook_endpoints_deployment_id_fkey,
    ADD FOREIGN KEY (tenant_id, deployment_id)
        REFERENCES trellis_platform.deployments (tenant_id, deployment_id) ON DELETE CASCADE,
    ADD UNIQUE (tenant_id, deployment_id, endpoint);

UPDATE trellis_platform.webhook_urls u SET tenant_id = e.tenant_id
FROM trellis_platform.webhook_endpoints e
WHERE u.deployment_id = e.deployment_id AND u.endpoint = e.endpoint
    AND u.tenant_id <> e.tenant_id;
ALTER TABLE trellis_platform.webhook_urls
    DROP CONSTRAINT webhook_urls_deployment_id_endpoint_fkey,
    ADD FOREIGN KEY (tenant_id, deployment_id, endpoint)
        REFERENCES trellis_platform.webhook_endpoints (tenant_id, deployment_id, endpoint) ON DELETE CASCADE;

-- Bound maintenance by due rows and let workers claim in creation order.
CREATE INDEX oauth_families_expiry_idx
    ON trellis_platform.oauth_families(expires_at);
CREATE INDEX idempotency_results_expiry_idx
    ON trellis_platform.idempotency_results(expires_at) WHERE purpose <> 'administrator.initialize';
CREATE INDEX oauth_barriers_expiry_idx
    ON trellis_platform.oauth_barriers(expires_at);
CREATE INDEX session_authorities_deadline_idx
    ON trellis_platform.session_authorities(maximum_acceptance_deadline);
CREATE INDEX attachments_context_idx
    ON trellis_platform.attachments(context_digest);
CREATE INDEX post_commit_actions_order_idx
    ON trellis_platform.post_commit_actions(created_at, action_id) WHERE failed_at IS NULL;
CREATE INDEX post_commit_actions_reconcile_idx
    ON trellis_platform.post_commit_actions ((payload_json->>'updateId'), action_id)
    WHERE kind = 'resource_reconcile';
