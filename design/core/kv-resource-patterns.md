---
title: KV Resource Patterns
description: Typed KV history, commitments, CAS, and representation evolution.
---

# KV Resource Patterns

KV is participant-owned typed keyed storage. Service resources belong to the
deployment; device resources belong to the device principal. Applications use
generated handles from the connected runtime rather than raw bucket names or
binding payloads.

Declarations include title, description, value type, history, TTL, optional
capacity desires, and optional status. Desired capacities are planning hints
only: they do not grant approval, gate readiness, configure the provider, or
become reported actual limits. Approved hard commitments control provisioning.
History must be supported by the backend (currently 1..64). Capacity absence
means no finite committed application limit, not zero.

Handles support create, current value/entry reads, put, replace, checked or
unconditional delete, bounded ordered history, and watch. Revisions are explicit
opaque CAS tokens. History and watch include tombstones and preserve backend
revision/time.

Every value uses the `TRKV` envelope, format byte 1, big-endian positive u32
representation version, and generated-codec UTF-8 JSON. There is no raw JSON
fallback. For accepted representations written by this architecture, SDKs run a
direct historical-to-current migration and validate the result. Migration is per
revision, fallible, and never writes back. Corrupt or unsupported data fails
visibly rather than appearing absent or deleted.

Resource identity is stable for owner/participant/kind/name. Approved increases
to hard history or TTL retention can reconcile the owned provider in place.
Reductions that could discard retained data fail rather than mutate, destroy, or
recreate storage.

Omission performs Detach: it removes runtime authority while preserving the
allocation and its data. A compatible approved re-add reattaches it. A provider
resource found at its recorded physical name is accepted only when its ownership
marker proves that it belongs to the same catalog resource and allocation incarnation; foreign resources
are rejected and are never adopted, purged, or destroyed. Explicit Destroy is
available only for a detached catalog resource and deletes an allocation only
after that ownership proof succeeds.

Deployment version changes, Disable, and Remove never destroy participant-owned
allocations. Omitted/disabled bindings become unavailable and their catalog rows
remain visible as `detached`, including across runtime restart. There is no
omission TTL, resource garbage collector, or automatic destroy choice.

The current native KV owner supports explicit `Auth.Resources.Remove` only for
a detached resource at its expected catalog revision. It persists a manual
`destroying` intent capturing the allocation incarnation before checking the physical ownership marker and deleting
the selected KV bucket. A durable CAS execution claim with a bounded recovery lease
admits one executor; only the same manual request can reclaim an interrupted execution.
Completion is fenced by that claim, incarnation, and removal revision. Each new
allocation gets a fresh allocation ID (`AL` and a ULID) and a distinct physical bucket, so a delayed broker
deletion cannot address replacement data. Broker failure is resumed by retrying that same manual
request; startup and deployment reconciliation never resume deletion. A compatible
approved re-add uses the retained physical allocation and updates
binding evidence for the new installed participant revision. History/TTL increases
may expand retention; decreases that could lose data are rejected.

Trellis-owned runtime streams differ: their configured limits are the runtime's
retention policy. The runtime creates a missing stream and converges an existing
one to the configured age, count, and size limits in place, in either direction.
Startup rejects any existing stream whose identity, subjects, retention kind,
discard policy, or sources differ. See
[data-retention.md](./data-retention.md).
