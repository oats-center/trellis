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

## Active-Active Multi-Replica Operation

To run multiple `trellis-server` replicas behind a load balancer:

1. Point all replicas at the same PostgreSQL `[storage] url`, the same NATS cluster, and the same `secrets.toml`.
2. Every replica serves HTTP, OAuth, Portal, Console, AuthCallout, Webhooks, and built-in RPCs active-active immediately.
3. Single-writer JetStream projectors acquire per-tenant NATS KV leases and fail over automatically on `SIGTERM` or `SIGKILL`.
4. When rotating `oauth_storage_key` across replicas, run `trellis-server secrets rotate-storage-key --reseal-only` after rolling out the updated `secrets.toml` to re-seal all encrypted columns in PostgreSQL without disrupting active sessions.

## Backup and Restore

`trellis-server backup` captures a consistent `REPEATABLE READ` logical snapshot of all five PostgreSQL schemas, all root and workspace-tenant JetStream streams, and `secrets.toml`. `trellis-server restore` restores the schemas, identity sequences, and staged JetStream snapshots cleanly.
