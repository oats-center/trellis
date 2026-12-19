---
title: Trellis Job Management
description: Service-private durable job execution and operator lifecycle.
---

# Trellis Job Management

Jobs are service-private queued execution. Operations are the caller-visible
workflow abstraction; Jobs are not exposed as a public application API and are
not replaced by the Operation repository.

A `job` resource declares title, description, payload (optional when a
`schedule` is declared), optional result/update, deadline, retry, optional typed
keyed-concurrency policy, and an optional server-owned `schedule`. Progress,
structured logs, retries, and dead-job lifecycle are always enabled. Authored
feature switches, heartbeat, ack-wait, max-delivery, and transport knobs do not
exist.

The Rust SDK normalizes queue settings once per installed service binding.
Submissions, cancellation and workers share the service's keyed coordinator
on the same physical NATS connection. A replacement connection opens its own
bucket handle. Failed opens can be retried. Reading job updates only needs the
queue binding and a current transport lease.

### Scheduled Jobs

A `job` may declare one `schedule { ... }` block specifying either a 5-field
cron expression (`cron "0 2 * * *";`) with an optional IANA timezone
(`timezone "America/New_York";`, defaulting to `"UTC"`) or a fixed interval
(`every 5m;`, minimum `1s`, UTC-independent). For IANA timezones, spring-forward
nonexistent local times are skipped and fall-back ambiguous local times fire
once on the first occurrence.

Each active scheduler can claim due rows with `FOR UPDATE SKIP LOCKED`.
One PostgreSQL transaction advances the slot and records the pending publish.
Unchanged bindings leave the schedule and its update time untouched. A changed
binding is reconciled against the locked row and preserves operator overrides.

A publisher leases due attempts for 30 seconds and sends a standard `Created`
event with `trigger.kind = "schedule"`, `trigger.scheduledAt` and a deterministic
`Nats-Msg-Id` for the slot. It deletes the pending row after JetStream
acknowledges the publish. A failed attempt is deferred with bounded backoff.
After a crash another scheduler can retry an expired lease. Broker deduplication
applies within the stream's duplicate window. Services can still enqueue manually.

Scheduled jobs may omit `payload` (serialized as `{}` on the wire and projected
as unit/`undefined` in SDKs) or declare a `payload` type whose fields are all
optional/defaulted or satisfied by a compile-time-validated literal
`payload { ... };` inside `schedule`.

Overlap (`overlap skip;` default, or `overlap queue;`) controls whether a tick
is skipped while a previous scheduled publication is pending or a scheduled run
is projected as pending, active or retrying. Misfire
(`misfire skip;` default, or `misfire coalesce;`) controls whether downtime
across missed ticks advances directly to the next future tick or enqueues at
most one catch-up run for the latest missed slot. Operators may inspect, pause,
resume, manually trigger, and override (`cron`/`every`/`timezone`) schedules per
deployment via CLI, Console, and `trellis.jobs@v1` RPCs; explicit overrides
survive contract upgrades and carry across `trellis svc export` / `import`.

The default retry policy is five ordinary attempts with delays of 5s, 30s, 2m,
and 10m. Explicit retry has positive attempts and exactly attempts-minus-one
positive delays. Ordinary retryable handler failure uses delayed NAK and
consumes that execution budget; a retryable failure on the final allowed attempt
settles the job as Dead and acknowledges the source message. Broker delivery on
`JOBS_WORK` is unlimited (`max_deliver = -1`) so broker redeliveries caused by
keyed capacity waits, shutdown handoffs, or worker crashes never silently drop a
work message before terminal settlement; if repeated worker crashes exhaust the
configured attempts budget, the next delivery settles the job as Dead without
invoking the handler again. For a creation-relative deadline on previously
started work (or a displaced `fail-stale` attempt), the execution owner
re-enters the handler with cancellation already requested to reconcile earlier
side effects. A retryable cleanup error leaves work redeliverable after a
growing delay capped at five minutes. Successful cleanup or a `failed` cleanup
error permits terminal Expired or Stale settlement and source acknowledgement,
and the failure text is recorded. Never-started expired work
recovers a fresh fence and confirms Expired publication before releasing its
slot, without running the handler. Failed publication retains the reservation
for redelivery; confirmed terminal redelivery reconciles any remaining slot
before acknowledgement. Completed and Failed follow the same order, so a free
slot proves a finished job's event is readable, and a delivery re-reads the
job's lifecycle after taking a slot and runs nothing if it has finished. The
janitor does not settle deadlines or execute application cleanup.

A worker host outlives its broker. A receive that fails because the broker went
away or a delivery it could not settle does not stop the service: the slot waits
up to five seconds, doubling from 100 ms, and receives again on the current
connection. The unacknowledged delivery returns after its ack wait, so a job in
flight during the outage runs again and handlers must already tolerate that.
Worker panics and undecodable lifecycle records still stop the host.

A stopping service drains its worker hosts first: slots stop receiving, a
delivery received meanwhile is naked at once, and running handlers continue
until the service's stop timeout. At the deadline the remaining handlers are
cancelled for shutdown, and a shutdown-interrupted attempt is naked with no
delay, so another instance starts the job immediately instead of after the
interrupted backoff or the ack wait. The attempt does not wait for a handler
that ignores its cancellation, even one whose lease was already lost: it is
naked at once and whatever the handler returns later is discarded, never
settled. TypeScript leaves such a handler running until the process exits; Rust
drops its attempt. Hosts still starting are cancelled instead of drained.

Progress ACK maintenance is automatic for accepted keyed and unkeyed deliveries
at one third of the effective broker acknowledgement wait. It covers preflight,
handler execution, confirmed lifecycle publication, and source disposition on
the receiving transport. The broker still redelivers when progress lapses for an
ack wait, as it does when the whole process stalls. A redelivery that reaches a
host whose attempt still holds that work message goes no further there: the
broker acknowledges by stream sequence, so the running attempt's progress ACKs
and disposition cover the redelivery too, and the host neither runs the handler
again nor hands the message back. Both runtimes do this. Keyed lease
renewal is a separate fence; failure cancels local work and prevents stale
completion. Job execution and side effects are at least once.

The Console searches `Jobs.Query` by the root job ID. An exact root ID also
matches its retained descendants within the selected tenant, across services.
The graph checks lineage to discard unrelated text matches on every page.
Only `parentJobId` establishes an edge.
A missing parent stays unavailable. The bounded `Jobs.Inspect` related list
also includes matches by trace, wait, operation and concurrency key, which
can connect otherwise independent jobs.

For a pending job the Console matches recent worker check-ins by both service
and job type. An instance reporting the same job type for another service
cannot pick it up. A check-in confirms recent contact only. The worker may
already be busy. When the presence query is unavailable, the Console keeps
the ordinary waiting status.

Ordinary service workers and job references reconstruct lifecycle history through
the native `Jobs.History` RPC. The runtime derives the deployment from verified
service authority, validates the current declared queue binding, and reads only
that deployment's job subject from the existing `JOBS` stream. Requests never
accept a deployment or namespace. Pages preserve original stream sequences and a
fixed first-page upper watermark, with at most 128 entries per page; concurrent
later publications are excluded from that reconstruction. This is an authorized
read of the authoritative stream, not a projection or another history store.
The `JOBS` and `JOBS_WORK` streams keep `[jobs] history_retention_days`
(default 30) plus one day, and the projection removes settled jobs after the
retention while keeping failed, dead, and unsettled jobs. The retention is
also how long a job waits for a worker: the Jobs retention pass records
Expired for a job still Pending since it was created or replayed more than the
retention ago, before its work and lifecycle leave the streams; see
[data-retention.md](../core/data-retention.md).
Users cannot use this service-private resource route. Shared broker endpoints
`$JS.API.DIRECT.GET.JOBS` and `$JS.API.STREAM.MSG.GET.JOBS` remain denied to
ordinary identities because their payload filters are not subject-level ACLs.
Subject-addressed latest reads remain scoped to the deployment.

Native queue publish/work subject tokens include the allocation incarnation.
Detach and reattach preserve those subjects; explicit destruction followed by
recreation assigns fresh ones. Delayed sourced work from a destroyed allocation
cannot reach the replacement's durable consumer. Explicit detached-resource
removal retains shared streams and the deployment's keyed bucket, purging only
the selected queue's data through saved sequence cutoffs; delayed old purge
requests cannot erase replacement keyed state.

A keyed delivery that cannot acquire its active slot remains blocked before the
handler starts. The worker maintains the broker delivery lease with progress
ACKs, so capacity waiting neither consumes another delivery attempt nor causes
ordinary-attempt exhaustion. Handler work and keyed lease renewal begin only
after the slot is acquired. Ordinary provisioned queues use the `block` stale
policy; stale-policy selection is not an authored option.

At the key-coordinator boundary, `fail-stale` takeover fences the displaced
attempt and atomically preserves its cleanup obligation in the key record. The
new job does not publish terminal Stale for the displaced job. On redelivery,
that job waits for capacity, acquires a fresh fence, and enters its handler with
`stale-attempt` cancellation already requested. Cleanup failure preserves the
obligation for another delivery. A never-started displaced reservation needs no
handler cleanup. Only its recovered owner can publish Stale after
reconciliation; confirmed terminal settlement then removes the obligation.
Release and renewal by an old token cannot mutate the replacement owner's slot.
Stale-completion diagnostics are nonterminal and do not authorize
acknowledgement; the displaced work redelivers until its cleanup obligation is
settled. A recovered never-started reservation may transition directly from
Pending to Stale with zero attempts, without manufacturing handler execution.

Workers fold accepted durable lifecycle transitions in broker stream-sequence
order to resolve execution state and attempts. `Created` initializes the
original run; republishing it cannot reopen or reset an existing job.
Diagnostics, heartbeats, logs, and progress cannot supersede settlement or reset
attempts. A valid `Retried` opens a new run under the same job ID without
deleting history. Work deliveries retain their original lifecycle sequence
through the broker's source metadata. Deliveries predating the accepted replay
are acknowledged as old work without removing reservations or cleanup
obligations belonging to the newer run. Deferred work rereads lifecycle state
before trying acquisition again.

Jobs retains stream-first durable lifecycle, stable IDs, queue/key coordination,
projection, janitor, cancellation, progress, logs, result/error, dead jobs,
replay/dismiss, and optional live typed updates. Live updates are transient; the
durable lifecycle remains authoritative. Confirmed JetStream publication is
required before acknowledging source work. Both Rust and TypeScript lifecycle
publishers await the broker acknowledgement; typed live updates use core NATS
without requiring a durable stream.

Keyed Created and Started lifecycle events carry concurrency metadata from the
successful admission and slot-acquisition transitions. The Jobs projection uses
that evidence to associate queued and active jobs with their key; `GetKey`
requires the projection and coordinator membership to agree before returning.

The projection trusts an event's subject, not its payload. NATS confines each
deployment to its Auth-allocated `trellis.jobs.<namespace>.<queue>` prefix; the
projector resolves that prefix through Auth resource evidence and projects only
events whose service, queue, and job ID match it. Each event projects in its own
savepoint: a permanently unprojectable event, such as one reusing another
queue's job ID, is rejected and acknowledged alone, while a transient failure
fails the batch unacknowledged so it redelivers in order. Timeline rows record
their stream sequence, so redelivery after a lost acknowledgement is a no-op.

Key paths compile to typed scalar accessors. Optional or nonscalar leaves are
compile errors. Existing collision-safe key encoding and reject/coalesce/
replace-oldest queue behavior remain.

TypeScript key-state CAS conflicts use bounded randomized exponential backoff
within the existing eight-attempt limit, so competing writers do not immediately
exhaust their attempts in synchronized retry rounds. Non-conflict broker errors
still propagate without retry.

Operator Query returns finite cursor pages. Summary applies the same filters to
the full matching set and returns page-independent count, state statistics, and
optional groups; Metrics remains windowed time series. Cursor pagination
rechecks authority on each page and does not generally promise a snapshot.
