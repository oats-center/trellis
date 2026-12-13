# PostgreSQL 17+ Storage & Active-Active Multi-Replica Architecture

Trellis uses **PostgreSQL 17+** (`sqlx 0.9.1`, `tls-rustls-ring-native-roots`) as the sole persistent relational backend for all runtime subsystems, replacing SQLite completely. Every `trellis-server` replica connects to the same PostgreSQL database via a single top-level `[storage]` pool and serves HTTP, OAuth, AuthCallout, Webhooks, and built-in RPCs **active-active**.

## Five schemas and 74 application tables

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

- `health_projection_meta` and `health_latest` hold the checkpoint and current state. `health_status_intervals` records changes. `health_metric_buckets` and `health_check_metric_buckets` aggregate measurements. `health_transition_outbox` and `health_rejections` keep publication and rejection records. All seven tables scope rows by `tenant_id`. Inspection reads the latest state, intervals and revision in one repeatable snapshot.

### 4. `trellis_events` (4 tables)

- `projection_checkpoints`, `events`, `consumer_dead_letters` (with inline `transitions JSONB`), `consumer_dlq_commands` (`GENERATED ALWAYS AS IDENTITY`) — all scoped by `tenant_id`.

### 5. `trellis_jobs` (8 tables)

- `jobs_projection_checkpoint`, `jobs_projection` (absorbing 1:1 metadata & lineage + generated `search_tsv` GIN + `current_run_enqueued_at`/`current_run_started_at`), `worker_presence_projection`, `jobs_events_projection`, `jobs_wait_projection`, `jobs_error_projection`, `jobs_schedules` (`claimed_until` for `FOR UPDATE SKIP LOCKED` active-active claiming), and `pending_schedule_publishes` for scheduled slots awaiting publication. Each row is scoped by `tenant_id`.

The job projection stores the complete job in `job_json`. Event projections keep the original payload bytes. Older rows and backups can still contain derived payload columns. New projection writes omit those copies. Schedules retain their own input because a scheduled job may not exist yet.

Within Platform, composite foreign keys tie instances and webhook endpoints to the owning deployment and URLs to the owning endpoint. The independent projection schemas can run separately. Workspace creation refuses to reuse an ID while retained projections or webhook history still refer to it.

## Active-Active Multi-Replica Coordination

1. **Zero Standby Gating for HTTP/RPC/OAuth/AuthCallout:** Every replica connects to PostgreSQL, serves the single canonical root URL, runs `AuthCallout`, runs `OAuthEngine` with the DB-shared HMAC DPoP nonce secret, runs `Jobs`/`Events`/`Health` RPCs and `Watch` subscriptions, and claims `jobs_schedules`, `webhook_attempts`, `post_commit_actions`, `enforcement_work`, and `service_updates` concurrently via `FOR UPDATE SKIP LOCKED`.
2. **Startup Bootstrap Lease (`bootstrap.broker_reconcile`):** A short NATS KV lease serializes startup migrations, broker identity binding, NATS account JWT pushes, and generated TLS synchronization across replicas booting concurrently. Shutdown interrupts acquisition and reconciliation. Losing ownership cancels the operation, and a revision-checked release confirms ownership at completion. Every role verifies the broker against the shared database before changing resources. Generated TLS also synchronizes every 12 hours under the PostgreSQL advisory lock. A leaf renewed for unchanged hosts keeps the installation CA while that CA is outside its own renewal window.
3. **Leased Single-Writer JetStream Projectors:** Each `(tenant_id, subsystem)` JetStream projector (`projector.jobs.<tenant>`, `projector.events.<tenant>`, `projector.health.<tenant>`) acquires a NATS KV lease via `run_leased_singleton`. On graceful `SIGTERM`, the lease is released immediately for sub-second failover; on `SIGKILL`, standby replicas take over when the KV TTL expires. A projector that loses renewal stops its work and returns to standby in the same process.
4. **Cross-Replica Control Bus + 30s Fallback Sweep:** Post-commit `WakeHints` publish lightweight invalidation signals on `trellis.internal.control.v1.<kind>` (evicting issuer/OIDC caches, refreshing OAuth client CORS origins, waking effect workers, and triggering tenant reconciliation), backed by a 30-second periodic DB sweep.
5. **Transaction Isolation:** Platform mutations run at `SERIALIZABLE` isolation with automatic bounded retry on SQLSTATE `40001` (`serialization_failure`) and `40P01` (`deadlock_detected`). Post-commit wake hints and audit notifications are buffered on `PgTx` and emitted strictly after `COMMIT`.

## Logical Backup & Restore (`FORMAT = 1`)

`trellis-server backup` reads all five schemas in one `REPEATABLE READ READ ONLY` transaction with hex byte output. It streams each row as PostgreSQL JSON text and records identity sequence positions. This preserves database numeric precision and bounds working memory by the largest row. The workspace list comes from that same snapshot. The backup then captures the root and corresponding workspace JetStream streams.

`trellis-server restore` checks the backup and destination before replacement. It indexes row boundaries in the dump and restores batches of whole rows in foreign-key order. It resets identity sequences and uses the deployment's workspace for instances, webhook endpoints and webhook URLs. Restoring a dump that predates scheduled publications clears the destination's pending publications.

Startup restores the staged streams before starting projectors. It tracks workspace streams across interruptions and propagates consumer reset failures so an operator can retry recovery.
