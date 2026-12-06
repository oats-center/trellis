---
title: Isolate environments with tenants
description: Run multiple isolated environments such as production and staging on a single Trellis server with per-tenant NATS accounts, quotas, Workspace Admins, and a unified Console.
---

# Isolate environments with tenants

A single `trellis-server` and `nats-server` installation can run multiple isolated **workspace tenants** (for example, `default` for production and `krishi-dev` for staging) without modifying your compiled Trellis services or apps.

## How tenant isolation works

- **Dedicated NATS account per workspace tenant:** Every non-default workspace tenant receives its own NATS Account (`A_<TENANT>`) pushed live to NATS via `$SYS.REQ.CLAIMS.UPDATE`, with strict subject, KV, Object Store, Job, and Event isolation.
- **Dedicated SQLite cell per workspace tenant:** Non-default workspace tenants store their operational state in `<data_dir>/tenants/<tenant_id>/{platform,jobs,health,events,webhooks}.sqlite`. The `default` workspace tenant continues using the root databases and `trellis` NATS account for zero-downtime upgrade continuity.
- **Global user directory & single Console:** Users sign in once through the root Portal. Services and apps point at `/t/<tenant>` (or an optional subdomain `<tenant>.<tenant_base_domain>`).

## Create and manage tenants

From the CLI (requires System Admin privileges):

```sh
# Create a workspace tenant with optional JetStream & connection quotas
trellis tenants create krishi-dev \
  --title "Krishi Dev" \
  --description "Staging environment" \
  --max-storage-bytes 1073741824 \
  --max-connections 200

# Inspect live resource counts and JetStream usage
trellis tenants get krishi-dev

# Suspend or resume a tenant cell
trellis tenants disable krishi-dev
trellis tenants enable krishi-dev
```

You can also manage tenants, copy endpoint URLs, view live usage, and edit quotas in the Console under **Platform → Tenants** (`/console/admin/tenants`).

## Point services and apps at a tenant

Services and apps do not need code changes or rebuilt contracts. Point them at the tenant's URL:

- **Path URL (works on your existing TLS certificate):** `https://trellis.example.org/t/krishi-dev`
- **Optional subdomain alias:** Set `tenant_base_domain = "trellis.example.org"` under `[auth]` in `config.toml` to also serve `https://krishi-dev.trellis.example.org`.

## Target a tenant from the CLI

Pass `--tenant <id>` (or set `TRELLIS_TENANT`) to any operator command, or save a default for your active CLI profile:

```sh
trellis --tenant krishi-dev svc list
trellis --tenant krishi-dev roles list
trellis --tenant krishi-dev audit list

# Or set a saved default tenant for the current profile
trellis tenants use krishi-dev
trellis tenants use --clear
```

## Move a service between tenants

Use the standard service bundle commands to migrate a service deployment (including its build, settings, secrets, KV/Store data, and waiting jobs) from one tenant to another:

```sh
trellis --tenant default svc orders export --out orders.trellis-service
trellis --tenant krishi-dev svc import orders.trellis-service
```

## Workspace Admins

Roles belong to either the `system` tenant (installation-wide administration) or a workspace tenant (such as `krishi-dev`).

- **System-Only capabilities** (`accounts.manage`, `platform.manage`, `config.manage`, `config.manageSecrets`, `accountFlows.deliver`) can only be granted to `system` roles.
- **Workspace-scopable capabilities** (such as `roles.manage`, `users.manage`, `apis.accept`, `clients.manage`, `audit.read`, and `jobs`/`events`/`health`/`webhooks` admin capabilities) can be granted to a role in a workspace tenant.
- Console and CLI sessions carry a signed `trellis.adminScope.v1` authority extension that automatically scopes Workspace Admins to their administered workspace(s).
- When a Workspace Admin creates a password reset for a user who also holds access in another tenant or `system`, Trellis withholds the raw reset token and delivers it via the blind `AccountFlow.Requested` event (`delivery: "notify"`).

## Backups and installation exports

- `trellis-server backup` and `trellis-server restore` automatically include both root databases/streams and every workspace tenant's SQLite databases and NATS JetStream streams.
- `trellis-server export` (format `2`) includes workspace tenant metadata and quotas; `trellis-server import` accepts both format `1` and format `2` exports and provisions fresh NATS account keys in the target installation.
