---
title: "Jobs: TypeScript"
description: "Add background job processing to a TypeScript service with retry, progress tracking, and dead-letter handling."
---

# Use jobs from TypeScript

Jobs are private participant execution. Declare a `job` resource in native IDL,
then use generated `service.jobs.<name>` handles to register handlers and create
work. Callers that need to observe a workflow use an Operation instead.

```trellis
model ReconcileInput { orderId: string; }
model ReconcileOutput { changed: bool; }

service OrdersService {
  job reconcile {
    title "Reconcile order";
    description "Repairs one order projection.";
    payload ReconcileInput;
    result ReconcileOutput;
    retry { attempts 3; backoff [5s, 30s]; }
    key_concurrency { path orderId; policy queue; }
  }
}
```

Run `trellis generate`, then register the handler before waiting on the service:

```ts
import { Result } from "@oatscenter/trellis";
import { RetryJobError } from "@oatscenter/trellis/service";

service.jobs.reconcile.handle(async ({ job }) => {
  const result = await reconcile(job.payload);
  return result
    ? Result.ok(result)
    : Result.err(new RetryJobError({ message: "reconcile unavailable" }));
});

const job = await service.jobs.reconcile.create({ orderId }).orThrow();
```

Progress, structured logs, retry, and dead-job lifecycle are always available.
The default is five ordinary attempts with delays of 5s, 30s, 2m, and 10m.
Explicit retry supplies attempts and exactly attempts-minus-one positive delays.
Delivery progress acknowledgement is automatic; there is no authored heartbeat,
ack-wait, max-delivery, or feature switch.

For keyed work, the handler does not start until the declared key slot is
acquired. Waiting workers maintain delivery progress without spending a retry or
reaching max-delivery exhaustion. A `RetryJobError` returned by ordinary handler
execution does consume the configured attempts and backoff schedule; exhausting
the configured attempts (including across repeated worker crashes) transitions
the job to `dead` in the dead-letter queue, where an administrator can replay it
with a fresh attempt budget or dismiss it.

Broker redelivery is unlimited so keyed capacity waits, shutdown handoffs,
terminal settlement, and deadline cleanup for previously started work are never
silently dropped by the broker.
Before business work, check `job.signal.aborted`: an already-aborted handler
invocation (for example after a creation-relative deadline or `stale-attempt`
displacement) must reconcile earlier side effects and return success only when
cleanup is complete. Retryable cleanup errors keep the job redeliverable, while
a non-retryable failure ends the job and records why. Never-started expired jobs confirm terminal publication before
releasing their recovered key slot, without running the handler. Publication
failure preserves the reservation for redelivery; terminal redelivery reconciles
any remaining slot.

Ordinary queues use the Block stale policy; stale-policy selection is not an
authored option. At the coordinator boundary, fail-stale takeover only fences
the old attempt. Its recovered owner must obtain a fresh slot and reconcile with
`job.signal.reason === "stale-attempt"` before publishing terminal Stale. The
new owner's fence is unaffected by the old token. An ignored stale completion is
a nonterminal diagnostic, not final acknowledgement. The work redelivers until
cleanup settles. A never-started displaced reservation settles directly from
Pending to Stale without running its handler.

Execution is at least once. Use stable job identity and idempotent side effects.
Typed updates are transient; durable progress, logs, result/error, and dead
lifecycle remain authoritative.
