-- Ordered V5 platform migration: allow bounded retention pruning of expired
-- provider certificates and add indexes for ephemeral retention sweeps and
-- provisioned-instance session superseding.

DROP TRIGGER auth_provider_certificate_retained;

CREATE INDEX auth_provider_certificates_expiry
    ON auth_provider_certificates(expires_at);

CREATE INDEX auth_attachments_closed
    ON auth_attachments(state, context_digest);

CREATE INDEX auth_authorization_sessions_active_binding
    ON auth_authorization_sessions(binding_kind, binding_key, state, issued_at);
