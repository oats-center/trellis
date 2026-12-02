-- Ordered V2 platform migration: audit query indexes, signed archive-and-compact
-- retention, and bounded session-authority / idempotency retention.

CREATE INDEX auth_security_audit_created
    ON auth_security_audit(created_at DESC, audit_id DESC);

CREATE INDEX auth_security_audit_actor
    ON auth_security_audit(actor_principal_id, created_at DESC, audit_id DESC);

CREATE INDEX auth_security_audit_kind
    ON auth_security_audit(kind, created_at DESC, audit_id DESC);

-- Retain immutability on UPDATE (auth_security_audit_immutable), while allowing
-- signed archive-and-compact retention to delete archived rows past the window.
DROP TRIGGER auth_security_audit_retained;

-- Allow bounded retention pruning of expired/retired authorities and revocations
-- past the event-verification retention window.
DROP TRIGGER auth_session_authority_retained;
DROP TRIGGER auth_authorization_revocation_retained;

CREATE INDEX auth_session_authorities_deadline
    ON auth_session_authorities(maximum_acceptance_deadline);

CREATE INDEX auth_idempotency_results_expiry
    ON auth_idempotency_results(expires_at);
