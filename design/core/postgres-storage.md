# PostgreSQL 18+ Storage & Active-Active Multi-Replica Architecture

Trellis `0.104.0` uses **PostgreSQL 18+** (`sqlx 0.9.1`, `tls-rustls-ring-native-roots`) as the sole persistent relational backend for all runtime subsystems, replacing SQLite completely. Every `trellis-server` replica connects to the same PostgreSQL database via a single top-level `[storage]` pool and serves HTTP, OAuth, AuthCallout, Webhooks, and built-in RPCs **active-active**.

## Five Fixed Schemas (73 Consolidated Tables, 0 Triggers)

Every query is explicitly schema-qualified (`<schema>.<table>`). `SET search_path` and `LISTEN`/`NOTIFY` are never used. Each schema maintains its own `<schema>._sqlx_migrations` table.

### 1. `trellis_platform` (53 tables)

Shared-database multi-tenant authority, catalog, policy, deployment, resource, OAuth, session, config, webhook declaration, outbox, audit, and export spool storage. Rows fall into three ownership classes:

- **Installation-global:** `installation` (JetStream anchor, bootstrap admin, sign-in policy, shared sealed DPoP nonce secret, shared sealed generated TLS), `tenants` (master tenant registry, per-tenant NATS account keys, `quotas_json`, `applied_quotas_hash`, `instance_policy_json`, `restored_streams_json`), `package_registries`, `principals` (global for `user` with inline `profile_json`/`avatar_cache_json`/`avatar_bytes`; tenant-owned for `service`/`device`), `local_credentials`, `oidc_providers` (with inline `role_mappings_json`), `provider_identities`, `account_flows` (with `sealed_delivery_token`), `login_sessions`, `portal_sessions`, `authorization_issuers` (with `sealed_private_seed`), `portal_themes`, `cimd_clients`, `oauth_barriers`, `security_audit_archives` (DB-backed gzipped signed NDJSON archives where every row carries `tenant_id`).
- **`system`-owned (`tenant_id = 'system'`) or workspace-owned (`tenant_id = 'default'` / `<slug>`):** `package_evidence` (inline `documents_json`), `installed_participants`, `accepted_apis` (verbatim `definition_json TEXT` + `actions_json JSONB`), `api_reviews`, `api_verification_snapshots`, `capability_identities` (`member_capability_ids TEXT[]` GIN + `actions_json`), `roles` (`capabilities_json` + `capability_ids TEXT[]` GIN), `role_assignments`, `direct_capabilities`, `oauth_clients` (inline `config_declaration_json`).
- **Workspace tenant-owned:** `issuer_rotations`, `deployments` (inline binding, instance policy, webhook settings, and active-active `preparing_operations_token`/`preparing_operations_until` fence), `enrollment_secrets` (unified service & device secrets), `instances` (inline device state, provisioned Ed25519 identity, companion, config connection & report), `identity_tombstones`, `device_activation_reviews`, `service_updates` (`materializing_until` + `FOR UPDATE SKIP LOCKED`), `service_claims`, `provider_certificates`, `resources` (inline `history_json`), `resource_removals`, `resource_binding_evidence`, `remembered_consent`, `oauth_grants`, `oauth_families`, `oauth_artifacts`, `authorization_sessions` (`approved_capability_ids TEXT[]` GIN + inline 1:1 revocation columns), `session_authorities` (`api_ids TEXT[]` GIN), `attachments`, `config_revisions`, `config_secret_generations`, `webhook_endpoints` (inline `settings_json`), `webhook_urls`, `idempotency_results`, `enforcement_work` (`FOR UPDATE SKIP LOCKED`), `post_commit_actions` (`FOR UPDATE SKIP LOCKED`), `security_audit`, `service_export_spools` (1h NATS Object Store spool metadata).

Canonical signed or digest-verified payloads (`definition_json`, `projection_json`, `evidence_json`, `signed_bytes`) are preserved verbatim as `TEXT`/`BYTEA` and never re-serialized through `JSONB`.

### 2. `trellis_webhooks` (2 tables)

- `webhook_attempts` (tenant-scoped delivery attempts with `claimed_until` for `FOR UPDATE SKIP LOCKED` multi-replica claiming)
- `webhook_secret_matches` (tenant-scoped secret match history)

### 3. `trellis_health` (7 tables)

- `health_projection_state`, `health_latest`, `health_samples` (`GENERATED ALWAYS AS IDENTITY`), `health_transition_outbox`, `health_daily_rollups`, `health_daily_rollup_state`, `health_history_pruned_before` — all partitioned by `tenant_id`.

### 4. `trellis_events` (4 tables)

- `projection_checkpoints`, `events`, `consumer_dead_letters` (with inline `transitions JSONB`), `consumer_dlq_commands` (`GENERATED ALWAYS AS IDENTITY`) — all partitioned by `tenant_id`.

### 5. `trellis_jobs` (7 tables)

- `jobs_projection_checkpoint`, `jobs_projection` (absorbing 1:1 metadata & lineage + generated `search_tsv` GIN + `current_run_enqueued_at`/`current_run_started_at`), `worker_presence_projection`, `jobs_events_projection`, `jobs_wait_projection`, `jobs_error_projection`, `jobs_schedules` (`claimed_until` for `FOR UPDATE SKIP LOCKED` active-active claiming) — all partitioned by `tenant_id`.

## Active-Active Multi-Replica Coordination

1. **Zero Standby Gating for HTTP/RPC/OAuth/AuthCallout:** Every replica connects to PostgreSQL, serves the single canonical root URL, runs `AuthCallout`, runs `OAuthEngine` with the DB-shared HMAC DPoP nonce secret, runs `Jobs`/`Events`/`Health` RPCs and `Watch` subscriptions, and claims `jobs_schedules`, `webhook_attempts`, `post_commit_actions`, `enforcement_work`, and `service_updates` concurrently via `FOR UPDATE SKIP LOCKED`.
2. **Startup Bootstrap Lease (`bootstrap.broker_reconcile`):** A short NATS KV lease serializes startup migrations, broker identity binding, NATS account JWT pushes, and generated TLS synchronization across replicas booting concurrently.
3. **Leased Single-Writer JetStream Projectors:** Each `(tenant_id, subsystem)` JetStream projector (`projector.jobs.<tenant>`, `projector.events.<tenant>`, `projector.health.<tenant>`) acquires a NATS KV lease via `run_leased_singleton`. On graceful `SIGTERM`, the lease is released immediately for sub-second failover; on `SIGKILL`, standby replicas take over when the KV TTL expires.
4. **Cross-Replica Control Bus + 30s Fallback Sweep:** Post-commit `WakeHints` publish lightweight invalidation signals on `trellis.internal.control.v1.<kind>` (evicting issuer/OIDC caches, refreshing OAuth client CORS origins, waking effect workers, and triggering tenant reconciliation), backed by a 30-second periodic DB sweep.
5. **Transaction Isolation:** Platform mutations run at `SERIALIZABLE` isolation with automatic bounded retry on SQLSTATE `40001` (`serialization_failure`) and `40P01` (`deadlock_detected`). Post-commit wake hints and audit notifications are buffered on `PgTx` and emitted strictly after `COMMIT`.

## Logical Backup & Restore (`FORMAT = 1`)

`trellis-server backup` dumps all 5 schemas inside a single `REPEATABLE READ READ ONLY` transaction (`SET LOCAL bytea_output = 'hex'`) using PostgreSQL `to_jsonb(t)` plus identity sequence high-water marks, followed by root and workspace-tenant JetStream snapshots and `secrets.toml`. `trellis-server restore` truncates and restores tables in dynamic FK topological order via `jsonb_populate_recordset` with `OVERRIDING SYSTEM VALUE`, resets identity sequences via `setval`, and records restored tenant streams in `tenants.restored_streams_json` so interrupted restores resume cleanly.
