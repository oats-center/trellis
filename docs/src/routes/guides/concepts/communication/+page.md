---
title: "Communication"
description: "RPCs, operations, events, live observations, cross-contract dependencies, and surface availability."
---

# Communication

Trellis participants communicate over NATS through native contract surfaces:
RPC for unary request/reply, Operations for durable caller-visible workflows,
Events for facts, Live observations for live observations, Consumers for durable event handling,
and Jobs for private queued execution.

<span id="rpcs-requestreply"></span>

## RPCs: request/reply

RPC is typed unary request/reply with expected generated Result-style failures.

<span id="operations-async-workflows"></span>

## Operations: async workflows

Operations persist acceptance and resume execution at least once after owner
loss.

<span id="events-jetstream-pubsub"></span>

## Events

Events are typed facts. Ephemeral listeners are live-only; Consumers are durable.

<span id="live-observations-authorized-live-views"></span>

## Live observations

A Live observation gives one caller its own stream. Choose what the provider
can skip when that caller falls behind. For example, a survey dashboard can
offer three views of the same instrument.

```trellis
live Boundary { input Site; event Delta; }
live Position { input Vehicle; event PositionFix; delivery latest; }
live Fleet { input Site; event PositionFix; }
live Preview { input Site; event Point; delivery best_effort; }
```

- **Ordered** waits for room. Use the default for successive boundary changes
  where skipping one would corrupt the drawing.
- **Latest value** suits a vehicle marker. Suppose the map pauses while
  positions 41, 42 and 43 arrive. If the receiver has verified all three,
  the next read gives the map 43. The provider also replaces a waiting
  position when the link is full. On normal completion the marker gets the
  final position even if the vehicle has stopped.
- **Best effort** skips samples that do not fit, even the final one. Use it
  for a preview that can tolerate missing points.

If a sensor delivers four readings at once, keep them as four readings.
An ordered Live provider can share a signature across up to sixteen ready
values. The first reading of a session always goes out alone. Rust polls for
ready stream items without waiting. In TypeScript, call
`await emitReady(readings).orThrow()` with an array you already have.
Leave it unchanged until the call settles. A failure may follow a published
prefix. For readings arriving one at a time, use `await emit(fix).orThrow()`.
The SDK never starts a timer to collect a group. The reader still takes one
reading at a time and returns credit for each.

For a fleet map, use ordered Live with an SDK adapter. A truck's new position
can replace its own waiting fix while a parked tractor keeps its last one.
Choose the key and pending capacity in application code. For example, a
TypeScript provider can select by vehicle before sending.

```ts
import { latestBy } from "@oatscenter/trellis";

for await (const fix of latestBy(positions, 5000, (p) => p.vehicle)) {
  await emit(fix).orThrow();
}
```

In Rust, return `trellis_rs::latest_by(positions, capacity, |p| p.vehicle.clone())`
from the handler with a `NonZeroUsize` capacity. Both SDKs can also wrap the
reader's subscription to keep slow drawing from blocking ingestion.
At capacity a new key waits for space. Allow memory for the pending objects
plus one waiting input at each end. The reader returns credit when it takes
a value into the adapter. Normal completion drains the newest pending fix
for each vehicle. Different vehicles can change relative order. Keep the
original ordered stream for trips that need every point.

Each mode checks every published frame in sequence. Replacing an unread
snapshot returns no credit until an application read advances past its slot. Include a source timestamp or counter to measure age or omissions.
Wait for space in the renderer before taking another reading. Draining into
an unbounded application queue defeats the limit. After a disconnect, open a
new observation. Record measurements separately if you need history.

<span id="cross-api-dependencies"></span>

## Participant selection and cross-API dependencies

Providers declare `implements Api;`. Callers import the API and select exact
interactions in `use Api { ... }`. Declarations and capability approvals do not
themselves grant authority; Trellis derives exact selected grants and route
subjects from verified package evidence and current bindings.

RPC/Operation/Live routes bind the API to a provider deployment. Event subjects
remain API-qualified facts. Applications never derive subjects, queue groups,
proofs, or raw transport permissions.

Operations are persisted before acceptance and resume at least once after owner
loss. Live observations are transient and cancellation routes to the accepting executor. Consumer
concurrency is local per process; retries and scoped Events DLQ/replay are
runtime-owned. Jobs remain service-private.

<span id="surface-availability"></span>

## Surface availability

Authority determines whether an action may be attempted; compatible provider
definition and current liveness determine whether it is presently available.

Every request/event carries a message-specific proof tied to its actual subject
and signed authorization context. Providers enforce the exact action and
resource scope. Direct event publication is not atomic with an application SQL
transaction; use the outbox integration when that commit boundary matters.
