---
title: Configure PostgreSQL
description: Configure PostgreSQL 17+ for single-node and active-active multi-replica Trellis deployments.
---

Trellis requires **PostgreSQL 17 or newer** (tested on PostgreSQL 17, 18, and 19) for all runtime subsystems. Every `trellis-server` replica connects to the same PostgreSQL database and serves traffic active-active with zero local disk state.

## Configuration

Add a `[storage]` section to `config.toml`:

```toml
[storage]
url = "postgres://trellis@postgres.example.com:5432/trellis"
tls_mode = "verify-full"
ca_cert_file = "postgres/ca.crt"
password_file = "postgres/password"
max_connections = 16
connect_timeout_ms = 5000
statement_timeout_ms = 30000
```

### TLS and Credentials

- **Non-loopback PostgreSQL hosts require TLS** (`tls_mode = "require"` or `"verify-full"`). `tls_mode = "disable"` is allowed on loopback (`localhost`, `127.0.0.1`, `::1`) or when connecting over a private container network.
- Supply the password via `password_file`, `[postgres] password` in `secrets.toml`, or the connection URL (passwords are always redacted from logs and `Debug` output).

## Schemas and Permissions

Trellis manages five fixed schemas inside the configured database:

- `trellis_platform`
- `trellis_webhooks`
- `trellis_health`
- `trellis_events`
- `trellis_jobs`

Grant the Trellis database role `CREATE` on the target database so startup migrations can create and maintain those five schemas and their `_sqlx_migrations` tables.

## Local Development (`--dev`)

For local development, `trellis-server --dev` can manage an isolated local PostgreSQL 18 instance automatically:

```bash
trellis-server --dev --local-postgres /path/to/postgres-18
```

Or pass `--postgres-download` to fetch the pinned PostgreSQL 18 binary into the local cache automatically.

On shutdown, Trellis asks the managed server to finish its checkpoint. If the checkpoint stalls, Trellis requests PostgreSQL's immediate shutdown so it can stop its child processes. PostgreSQL then performs crash recovery on the next start. This applies only to managed local PostgreSQL.

## Active-Active Multi-Replica Operation

To run multiple `trellis-server` replicas behind a load balancer:

1. Point all replicas at the same PostgreSQL `[storage] url`, the same NATS cluster, and the same `secrets.toml`.
2. Every replica serves HTTP, OAuth, Portal, Console, AuthCallout, Webhooks, and built-in RPCs active-active immediately.
3. Single-writer JetStream projectors acquire per-tenant NATS KV leases and fail over automatically on `SIGTERM` or `SIGKILL`.
4. When rotating `oauth_storage_key` across replicas, run `trellis-server secrets rotate-storage-key --reseal-only` after rolling out the updated `secrets.toml` to re-seal all encrypted columns in PostgreSQL without disrupting active sessions.

## Upgrading from 0.104.1

1. Take a [complete backup](/guides/running-trellis/upkeep) and rehearse restoring it into an empty database with an isolated broker. Use `--database-url` to select the recovery database. Keep the original installation available for recovery.
2. Budget space for indexes and time for migrations. On large installations, review the [substring search indexes](#substring-search-indexes) and plan the Event index change during the maintenance window. Measure write throughput and projection lag on a representative copy. Check that `statement_timeout_ms` allows the remaining index builds to finish.
3. Schedule a maintenance window. Stop the old replicas and split roles. Start one upgraded `platform` or `all` server first. Startup checks the installation and broker, then applies forward migrations under a lease. Each split role migrates its own storage when it starts.
4. Start the remaining upgraded roles and replicas. Check readiness, workspace sign-in, webhook publication and scheduled jobs before resuming normal traffic. If you need to return to the earlier release, recover the pre-upgrade backup with its matching JetStream data. Changes since the backup will need separate recovery.

For [moves between installations](/guides/move-an-installation), run the upgraded exporter on the source. Older exports can lack the ownership information needed to restore deployments and policy in the right workspaces.

## Substring search indexes

The Console searches event metadata and audit records, including the JSON
details in the audit log. The CLI also supports audit search. Event payloads
and incoming webhook bodies are outside the event search.

Events migration `0004` removes the old seven-field search index. It
preserves existing records, including their stored bodies. New records
share routing and publisher details within a workspace. Unused source
records expire with their last Event. The default indexes support exact
Event ID lookup, sequence, chronological browsing, retention and source
references. Size sorting, filters and partial-text searches remain available.

For installations that frequently look up fragments of Event IDs and trace
IDs, a database administrator can opt into the narrower index below **after**
migration. Run each statement outside a transaction. The index adds disk use
and work per insert. Short or frequent search terms can still scan many rows.
Try narrowing the time range first.

```sql
CREATE EXTENSION IF NOT EXISTS pg_trgm;

CREATE INDEX CONCURRENTLY IF NOT EXISTS operator_event_search
ON trellis_events.events USING gin (event_id gin_trgm_ops, trace_id gin_trgm_ops);
```

The security audit has its own search index. If the audit migration could
not install the extension, a database administrator can add the index later.

```sql
CREATE INDEX CONCURRENTLY IF NOT EXISTS operator_audit_search
ON trellis_platform.security_audit USING gin (
    lower(kind) gin_trgm_ops,
    lower(target_id) gin_trgm_ops,
    lower(coalesce(actor_principal_id, '')) gin_trgm_ops,
    lower(data_json::text) gin_trgm_ops
);
```

Check that PostgreSQL reports each concurrent build as valid. A logical
Trellis backup contains the data. Reapply optional indexes after restoring
to a fresh database.

## Backup and Restore

`trellis-server backup` captures a consistent `REPEATABLE READ` logical snapshot of all five PostgreSQL schemas, all root and workspace-tenant JetStream streams, and `secrets.toml`. `trellis-server restore` restores the schemas, identity sequences, and staged JetStream snapshots cleanly.
