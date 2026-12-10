---
title: Isolate environments with tenants
description: Run multiple isolated environments such as production and staging on a single Trellis installation with shared PostgreSQL storage, per-tenant NATS accounts, quotas, Workspace Admins, and a single root URL.
---

# Isolate environments with tenants

A single Trellis installation (one PostgreSQL 17+ database and one NATS cluster, with one or more active-active `trellis-server` replicas) can run multiple isolated **workspace tenants** (for example, `default` for production and `krishi-dev` for staging) without modifying your compiled Trellis services or apps.

## How tenant isolation works

- **Dedicated NATS account per workspace tenant:** Every non-default workspace tenant receives its own NATS Account (`A_<TENANT>`) pushed live to NATS via `$SYS.REQ.CLAIMS.UPDATE`, with strict subject, KV, Object Store, Job, and Event isolation enforced by multi-account `AuthCallout`.
- **Shared PostgreSQL 17+ database:** All tenants share the five fixed PostgreSQL schemas (`trellis_platform`, `trellis_webhooks`, `trellis_health`, `trellis_events`, `trellis_jobs`), with every tenant-owned row keyed by `tenant_id`.
- **Single canonical root URL:** Users, services, devices, and apps all connect to the same root `public_origin` (no `/t/<tenant>` path prefixes or subdomain routing):
  - **Services and devices** derive their tenant automatically from their enrollment secret or provisioned identity key.
  - **Users** sign in once at the root Portal; when a user belongs to multiple workspaces (or re-authorizes with `prompt=select_account`), the Portal displays a workspace selector and stamps the chosen tenant into the signed non-critical `trellis.tenant.v1` session authority extension.

## Create and manage tenants

From the CLI (requires System Admin privileges):

```sh
# Create a workspace tenant with optional JetStream & connection quotas
trellis tenants create krishi-dev \
  --title "Krishi Dev" \
  --description "Staging environment" \
  --max-storage-bytes 1073741824 \
  --max-connections 200

# List all workspace tenants (paginates automatically with --all)
trellis tenants list --all

# Inspect live resource counts and JetStream usage
trellis tenants get krishi-dev

# Clear quotas back to defaults
trellis tenants update krishi-dev --clear-quotas

# Suspend or resume a tenant
trellis tenants disable krishi-dev
trellis tenants enable krishi-dev
```

You can also manage tenants, view live usage, and edit or clear exact byte-cap quotas in the Console under **Platform → Tenants** (`/console/admin/tenants`).

## Switch workspaces in the CLI and Console

Ordinary user/app CLI commands operate in your signed session's workspace without a `--tenant` flag. Scoped administrators can select a target workspace for admin operations with `trellis tenants use`:

```sh
trellis tenants use krishi-dev
trellis svc list
trellis roles list
trellis audit list

# Clear the saved admin workspace selection
trellis tenants use --clear
```

In the Console, use the top-bar workspace switcher to switch between workspaces you administer.

## Move a service between tenants

Use the standard service bundle commands to migrate a service deployment (including its build, settings, secrets, KV/Store data, and waiting jobs) from one tenant to another:

```sh
trellis tenants use default
trellis svc orders export --out orders.trellis-service

trellis tenants use krishi-dev
trellis svc import orders.trellis-service
```

## Workspace Admins

Roles belong to either the `system` tenant (installation-wide administration) or a workspace tenant (such as `krishi-dev`).

- **System-Only capabilities** (`accounts.manage`, `platform.manage`, `config.manage`, `config.manageSecrets`, `accountFlows.deliver`) can only be granted to `system` roles.
- **Workspace-scopable capabilities** (such as `roles.manage`, `users.manage`, `apis.accept`, `clients.manage`, `audit.read`, and `jobs`/`events`/`health`/`webhooks` admin capabilities) can be granted to a role in a workspace tenant.
- Console and CLI sessions carry a signed `trellis.adminScope.v1` authority extension computed directly from `role_assignments` and `roles`, scoping Workspace Admins to their administered workspace(s).
- When a Workspace Admin creates a password reset for a user who also holds access in another tenant or `system`, Trellis withholds the raw reset token and delivers it via the blind `AccountFlow.Requested` event (`delivery: "notify"`).

## Backups and installation exports

- `trellis-server backup` and `trellis-server restore` capture and restore a consistent `REPEATABLE READ` logical snapshot of all five PostgreSQL schemas alongside root and workspace-tenant NATS JetStream streams (`FORMAT = 1`).
- `trellis-server export` (`TRELLIS-INSTALL`, `FORMAT = 1`) carries all tenants' records and deployment bundles; `trellis-server import` provisions fresh NATS account keys in the target installation.
