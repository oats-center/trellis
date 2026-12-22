---
title: Trellis Patterns
description: High-level Trellis architecture, platform boundaries, service categories, and communication patterns.
order: 10
---

# Design: Trellis Patterns

## Prerequisites

None.

## Context

Trellis is a distributed system for aggregating, processing, and distributing
organizational data. Connected Trellis contract calls use NATS. Applications can
also use external HTTP APIs, databases, or other systems; Trellis does not
prescribe their entire communication architecture.

This document establishes the top-level cross-cutting system patterns for:

- service boundaries
- communication patterns
- platform boundaries
- the relationship between subsystem-specific pattern docs

Detailed coding, storage, type-system, observability, frontend, and capability
guidance is split into companion documents.

## Architecture

### Service Categories

| Category       | Purpose                                | Examples           |
| -------------- | -------------------------------------- | ------------------ |
| Infrastructure | Platform capabilities for all services | Auth, Jobs         |
| Ingest         | Pull external data, emit domain events | Zendesk, FoodLogiQ |
| Repository     | Persist and query domain data          | Graph, Search      |
| Processing     | Transform, enrich, derive knowledge    | Classification     |
| Egress         | Push data to external systems          | Laserfiche         |

These are example application roles, not Trellis participant kinds or required
service boundaries. Any service may subscribe to events for cache invalidation
or local state.

### Runtime Storage Identity

The platform database and its JetStream store form one durable environment. The
database records resource evidence, while JetStream holds physical consumers,
keys, objects, and other data that the evidence cannot reconstruct. The broker
keeps a persistent, non-expiring identity record, the `TRELLIS_PLATFORM_IDENTITY`
bucket, holding the installation's instance ID (`installation`) and the
JetStream identity of the platform database bound to it (`store`).

Every runtime confirms the broker before it writes anything there. It connects,
reads the record, and only then opens its lease bucket, converges its streams
or starts a subsystem:

- A role that runs the platform compares both keys with its instance ID and
  its database's marker. A different installation, a different database, or a
  missing record after the database was bound refuses startup. On a broker with
  no record, or one missing a key, it writes what is missing and marks its
  database bound.
- A role started apart from the platform has no platform database. It reads the
  record without writing and compares `installation` with its own instance ID
  from `secrets.toml`. A different installation refuses startup. While the
  broker has no record, the role waits, writing nothing, until a platform of its
  installation binds the broker.

A refusal is a startup error, not a reason to recreate resources or treat
existing evidence as ready. Restoring the matching JetStream store restores the
pairing; starting a new environment requires fresh platform and JetStream state
followed by deployment provisioning. The check detects a broker or store swap,
not every isolated missing resource within the correct store. A role apart from
the platform tells installations apart, not two copies of one installation's
secrets; only the platform's database records which JetStream it was bound to.
The NATS account update a platform start sends through the system user happens
before the check, since the runtime needs its accounts to connect at all; only
a broker whose operator issued the configured signing key accepts it.

### Platform Boundary

Trellis platform code and cloud/domain code are intentionally separate.

Rules:

- the Trellis platform repo owns protocol/runtime libraries, the `trellis`
  runtime service, jobs, Trellis-owned contracts, and contract tooling
- cloud repos own domain services, domain contracts, apps, and domain models
  unless a model is required by a Trellis-owned contract or shared Trellis
  runtime library
- `@oatscenter/trellis` is a runtime library, not a central registry for every
  service API
- service APIs are defined with the service that owns them and consumed through
  native source-package dependencies and consumer-local generated SDKs

### Communication Patterns

#### Broadcasts

A Broadcast sends one signed publication over Core NATS to all current
subscribers authorized for the same API action. It has no snapshot, replay,
storage acknowledgement, per-reader credit or application delivery receipt.
Subscription grants cover all publishers of the action. Use a separate action
or an authorized Live session when readers may see different data.

Each Rust and TypeScript listener admits at most 64 waiting Broadcast frames
and 8 MiB of signed frame payloads, including the sequence and proof. Whichever
limit binds first applies. A frame that does not fit is discarded locally and
a rate-limited warning identifies the route. Already queued frames remain in
arrival order. The reader verifies each proof when it takes the frame from the
queue. A proof that expired during the wait fails verification. Only verified
frames advance replay state. Subscriptions on a replacement connection start
with fresh queues and retain their replay watermarks.

The budget excludes the item being verified or handled, socket and transport
buffers, and application-owned data. There is no per-key replacement. Use Live
when consumption must limit publication.

The subject is `broadcast.v1.<A>.<Name>.<runtimeId>`, where `A` encodes the
qualified API ID as unpadded base64url. Auth grants a publisher only its own
runtime suffix. A subscriber receives the wildcard suffix. Both directions
use the existing Event permissions in the authorization catalog. A subscriber
checks the verified publisher runtime against the actual route.

A frame contains a 32-byte authority digest, API generation and accepted
revision (u64 each), issue time (i64 Unix seconds), 28 ASCII bytes of event ID,
64 signature bytes, a u64 publisher sequence and the JSON payload. Integers
are big-endian. SessionEvent binds the concrete subject and payload starting
with the sequence. The event timestamp is reconstructed at whole-second
precision. The receiver checks authority and freshness before updating the
highest sequence per runtime for this subscription. Duplicates and backward
steps are dropped, gaps are allowed. At the verification policy's entry limit
only expired watermarks can be evicted. An unseen publisher may therefore be
dropped under pressure.

A newly opened listener has no previous watermark. The runtime route prevents
a second authorized publisher from forwarding another sender's captured frame
under its own grant. The original sender can still repeat a valid reading within
its freshness window. Applications choose which readings remain useful.

#### Events

Events announce state changes. Publishers fire and forget.

Subject naming:

```text
events.v1.<A>.<Event>.<...tokens>
```

`A` is the unpadded base64url encoding of the event's qualified API identity
(`<package>.<api>@v<major>`). This keeps the wire subject aligned with the
generated API descriptor and its ACL identity.

Each parameter token is the unpadded base64url encoding of its canonical UTF-8
value. The signed event descriptor carries the qualified API ID, exact dotted
event name, and parameter count so overlapping textual subjects remain
unambiguous during authorization and projection.

Examples:

```text
events.v1.YWNtZS5wYXJ0bmVyQHYx.Changed.<origin>.<id>
events.v1.YWNtZS5pZGVudGl0eUB2MQ.Changed.<origin>.<id>
events.v1.YWNtZS5kb2N1bWVudEB2MQ.Uploaded.<contentType>.<partnerId>
```

Rules:

- add subject tokens only when consumers need selective subscription and the
  cardinality is bounded and stable
- token order matters; put the most-filtered tokens first
- event handlers must be idempotent because delivery is at-least-once
- direct event publish is the default; use a SQL outbox only when event
  publication must be coupled to service-local SQL state
- TypeScript services create a SQL outbox helper with
  `service.createSqlOutbox(...)`; the returned object is a plain dependency that
  handlers close over at registration rather than receiving it through handler
  arguments. The same SQL outbox also supports transactional job submission.
  Handlers receive a `job` facade alongside the `event` facade within
  `outbox.transaction(...)`.
- outbox dispatch MAY use a process-local wakeup helper to reduce latency, but
  the wakeup MUST happen after the outbox transaction commits; enqueueing a row
  inside a transaction must not directly publish work that can later roll back
- consumers should use an inbox only for handlers that are not naturally
  idempotent
- Trellis owns SQL outbox/inbox helper-table schema and versioned migration
  artifacts; services own database lifecycle, migration execution, table names,
  and transaction boundaries
- NATS KV inbox/outbox helpers provide durable dedupe/queue storage but are not
  transactional with unrelated database side effects
- process-local outbox wakeups are latency optimizations only; durable retry and
  recovery still depend on persisted outbox state and an explicit dispatch or
  recovery scan
- a prepared event transport record MUST NOT duplicate the publisher's contract
  id or contract digest
- event subscribe permissions are event-type gates, not per-entity ACLs; do not
  encode user-owned object lists into Trellis runtime permissions

#### Live observations

Live observations expose caller-visible live views that are authorized by the owning
service. A live is an **ephemeral live observation session**, not an indefinite
request/reply stream: a caller sends one bounded opening request, and after a
delivery-path activation round trip the service emits typed frames on a signed,
connection-scoped live data subject. Liveness, cumulative credit, and closure
travel as signed owner-directed controls.

Contract-owned subject naming (deployment-bound route plus runtime-derived
session subjects):

```text
live.v1.route.<b64(apiId)>.<b64(providerDeploymentId)>.<action>
<base>.observe.<b64(providerConnectionId)>.<sessionId>
live.v1.data.<b64(providerConnectionId)>.<b64(consumerConnectionId)>.<openId>.<sessionId>
```

Rules:

- use live observations when normal apps need reactive UI updates filtered by application
  authorization
- live opening routes are request/reply request subjects; live delivery is a
  signed, descriptor-derived subject, not a raw event subject and not the
  opening reply inbox
- the service owns fine-grained authorization against the authenticated caller,
  live input, and every emitted frame; every provider-origin frame is
  authenticated as the negotiated provider over its actual subject and bytes
- normal apps that use live observations do not receive raw `events.v1.*` subscribe
  permissions for the backing domain events
- live observations are transient views, not durable operations; use operations when the caller
  needs resumable workflow state or terminal completion
- an Operation observation uses the same live transport but never owns or
  cancels durable execution

See `core/live-observation-sessions.md` for the full ownership, credit,
liveness, and closure contract.

#### RPCs

RPCs query data or perform bounded synchronous operations. Caller-visible
long-running workflows use operations.

An RPC's subject carries its API's identity, base64url-encoded the way event
subjects do, followed by the action name:

```text
rpc.v1.<api-token>.<Action>
```

For `ghcr.io/acme/orders.billing@v1` and the action `Invoices.Find` that is
`rpc.v1.Z2hjci5pby9hY21lL29yZGVycy5iaWxsaW5nQHYx.Invoices.Find`. Two APIs that
share a name in different packages or workspaces therefore never share a
subject or a queue group.

Rules:

- callers use method names, not raw subjects, in normal code
- the API schema maps methods to transport subjects
- implementation details may change without changing caller-visible method names

#### Operations

Operations are caller-visible asynchronous workflows with durable state,
explicit progress, and watchable completion.

The canonical start subject carries the API identity token:

```text
operations.v1.<api-token>.<Action>
```

Only the start subject is canonical. A started Operation's reference routes its
status and control requests by API ID and owning deployment ID
(`operation.v1.<api-token>.<deployment-token>.<Action>`), so a reference a
caller restores still reaches the deployment that owns the work when several
deployments serve the API.

Rules:

- use operations when the caller must observe progress or wait across reconnects
- use RPCs for bounded synchronous work and jobs for service-private execution
  machinery
- operation control and watch semantics are defined in
  [../operations/trellis-operations.md](./../operations/trellis-operations.md)

#### Runtime subject spaces

Some subsystem-owned subject spaces are not `events.v1.*`, `rpc.v1.*`, or
`operations.v1.*`. They exist for infrastructure coordination, stream
projections, and service-private transport protocols.

Rules:

- public and cross-service boundaries must be modeled as contract-owned RPCs,
  operations, events, live observations, jobs, state, or resources rather than caller-
  authored raw subject declarations
- Trellis-owned runtime protocols may still use raw subjects behind a
  contract-owned public API; file transfer chunk subjects are an example of this
  pattern
- subsystem docs should define the semantics and naming rules for any runtime
  subject space they introduce
- examples include jobs work subjects and other platform-owned control surfaces
  described in companion docs

## Companion Documents

This document defines the high-level system style. Detailed companion docs are
split by concern:

- [platform-libraries.md](./platform-libraries.md) - package responsibilities
  and core runtime/library guidance
- [files-transfer-patterns.md](./files-transfer-patterns.md) - public files API
  and operation-native transfer patterns over NATS
- [kv-resource-patterns.md](./kv-resource-patterns.md) - KV naming, keys, TTLs,
  and projections
- [store-resource-patterns.md](./store-resource-patterns.md) - service-owned
  blob store resource patterns and runtime semantics
- [type-system-patterns.md](./type-system-patterns.md) - schemas, validation,
  `Result`, and errors
- [service-development.md](./service-development.md) - service layout,
  lifecycle, and jobs vs operations usage
- [testing-patterns.md](./testing-patterns.md) - smallest-real-boundary testing,
  live discovery, and unit-test boundaries
- [observability-patterns.md](./observability-patterns.md) - health, stats,
  docs, telemetry, and request correlation
- [frontend-svelte-patterns.md](./frontend-svelte-patterns.md) - Svelte frontend
  guidance
- [capability-patterns.md](./capability-patterns.md) - capability naming and
  deployment policy patterns
