import { JobCancellationToken } from "./active-job.ts";
import { AckPolicy, jetstream, jetstreamManager } from "@nats-io/jetstream";
import { Kvm } from "@nats-io/kv";
import { deadline } from "@nats-io/nats-core";
import type { TrellisTestRuntime } from "@oatscenter/trellis-testkit";
import assert from "node:assert/strict";
import { test } from "node:test";

import { startTrellisRuntime } from "../../../../../integration/_support/runtime.ts";
import { ActiveJobCancellationRegistry } from "./cancellation-registry.ts";
import {
  JobManager,
  JobProcessError,
  prepareJobSubmission,
} from "./job-manager.ts";
import {
  type JobKeyState,
  createNatsJobKeyCoordinator,
  deriveJobKey,
} from "./key-coordinator.ts";
import {
  JobsConsumerMissingError,
  ackActionForOutcome,
  getLatestLifecycleEvent,
  progressAckIntervalMs,
  startNatsWorkerHostFromBinding,
  startQueueWorkerLoop,
  toWorkerConsumer,
} from "./runtime-worker.ts";
import type { Job, JobEvent } from "./types.ts";
import { newId } from "../../../values.ts";

test("child submission inherits its running parent's trace and lineage on the real broker", async () => {
  await withBroker(async (f) => {
    const rootJobId = newId("job");
    const operationId = newId("operation");
    const parent = await f.manager.createPrepared({
      ...prepareJobSubmission({
        submissionId: newId("jobSubmission"),
        mode: "create",
        service: "svc",
        queue: "refresh",
        jobId: newId("job"),
        payload: { role: "parent" },
        createdAt: new Date().toISOString(),
      }),
      lineage: { rootJobId, operationId },
    });
    let child: Job | undefined;
    await f.host(async (active) => {
      if (Reflect.get(active.job().payload as object, "role") === "parent")
        child = await f.manager.create("refresh", { role: "child" });
      return { executed: true };
    });
    await f.settled();
    assert(child);
    const created = await f.jsm.direct.getMessage("ADAPTER_JOBS", {
      last_by_subj: `${f.binding.jobs.queues.refresh.publishPrefix}.${child.id}.created`,
    });
    assert(created);
    const childResult = created.json<JobEvent>();
    assert.deepEqual(childResult.lineage, {
      parentJobId: parent.id,
      rootJobId,
      operationId,
    });
    assert.equal(childResult.trigger?.kind, "parentJob");
    assert.equal(childResult.trigger?.parentJobId, parent.id);
    assert.equal(childResult.context.requestId, parent.context.requestId);
    assert.equal(childResult.context.traceId, parent.context.traceId);
    assert.deepEqual((await f.completed(child)).result, { executed: true });
  });
});

test("active waits persist wait edges and resume after both success and failure", async () => {
  await withBroker(async (f) => {
    const job = await f.manager.create("refresh", {});
    await f.host(async (active) => {
      assert.equal(
        await active.waitFor(
          { kind: "external", label: "successful dependency" },
          () => 7,
        ),
        7,
      );
      await assert.rejects(
        () =>
          active.waitFor(
            { kind: "external", label: "failed dependency" },
            () => {
              throw new Error("external failed");
            },
          ),
        { message: "external failed" },
      );
      return { recovered: true };
    });
    await f.settled();
    const consumer = await f.js.consumers.get("ADAPTER_JOBS", {
      filter_subjects: [
        `${f.binding.jobs.queues.refresh.publishPrefix}.${job.id}.>`,
      ],
    });
    const messages = await consumer.fetch({ max_messages: 100, expires: 1000 });
    const events: JobEvent[] = [];
    for await (const message of messages) events.push(message.json<JobEvent>());
    assert.deepEqual(
      events
        .filter(
          (event) =>
            event.eventType === "waiting" || event.eventType === "resumed",
        )
        .map((event) => event.eventType),
      ["waiting", "resumed", "waiting", "resumed"],
    );
    assert.deepEqual((await f.completed(job)).result, { recovered: true });
  });
});

test("republishing a completed prepared submission after broker deduplication does not execute it again", async () => {
  await withBroker(async (fixture) => {
    const { manager, jsm, host, settled, completed, nc, encode } = fixture;
    await jsm.streams.update("ADAPTER_JOBS", { duplicate_window: 100_000_000 });
    const submission = prepareJobSubmission({
      submissionId: newId("jobSubmission"),
      mode: "create",
      service: "svc",
      queue: "refresh",
      jobId: newId("job"),
      payload: { tenant: "duplicate" },
      createdAt: new Date().toISOString(),
    });
    let executions = 0;
    await host(async () => ({ execution: ++executions }));
    const job = await manager.createPrepared(submission);
    await settled();
    const original = await completed(job);
    for (let index = 0; index < 50_000; index++) {
      const eventType = index % 2 === 0 ? "progress" : "logged";
      nc.publish(
        `adapter.jobs.svc.refresh.${job.id}.${eventType}`,
        encode({
          ...original,
          eventType,
          state: "active",
          previousState: "active",
        }),
      );
    }
    await nc.flush();
    await waitFor(
      async () =>
        (await jsm.streams.info("ADAPTER_JOBS")).state.messages >= 50_003,
    );
    let recoveryReads = 0;
    const scanSubjects = new Set<string>();
    const reads = [
      "$JS.API.DIRECT.GET.ADAPTER_JOBS",
      "$JS.API.DIRECT.GET.ADAPTER_JOBS.>",
    ].map((subject) =>
      nc.subscribe(subject, {
        callback: (_error, message) => {
          recoveryReads++;
          if (message.subject === "$JS.API.DIRECT.GET.ADAPTER_JOBS") {
            const query = message.json<{ next_by_subj?: string }>();
            if (query.next_by_subj) scanSubjects.add(query.next_by_subj);
          }
        },
      }),
    );
    // This wait exercises the broker's actual finite deduplication contract.
    await new Promise((resolve) => setTimeout(resolve, 150));
    await manager.createPrepared(submission);
    await settled();
    await nc.flush();
    for (const subscription of reads) subscription.unsubscribe();
    assert.deepEqual(executions, 1);
    assert(
      scanSubjects.size > 0,
      "the probe must observe historical scan requests",
    );
    assert(
      [...scanSubjects].every(
        (subject) => !subject.includes("*") && !subject.includes(">"),
      ),
      `recovery must not scan observation wildcards: ${JSON.stringify([
        ...scanSubjects,
      ])}`,
    );
    assert(
      recoveryReads > 0 && recoveryReads < 32,
      `terminal recovery must exclude 50,000 observations, got ${recoveryReads} direct reads`,
    );
    assert.deepEqual((await completed(job)).result, original.result);
    assert.deepEqual(
      (await jsm.consumers.info("ADAPTER_JOBS", "worker")).ack_floor
        .consumer_seq,
      2,
    );
  });
});

test("deadline recovery excludes retained observation traffic before invoking cleanup", async () => {
  await withBroker(async (f) => {
    const manager = new JobManager({
      nc: f.js,
      jobs: {
        ...f.binding.jobs,
        queues: {
          refresh: { ...f.binding.jobs.queues.refresh, defaultDeadlineMs: 1 },
        },
      },
    });
    const job = await manager.create("refresh", {});
    const prefix = f.binding.jobs.queues.refresh.publishPrefix;
    const message = await f.jsm.direct.getMessage("ADAPTER_JOBS", {
      last_by_subj: `${prefix}.${job.id}.created`,
    });
    assert(message);
    const started: JobEvent = {
      ...JSON.parse(message.string()),
      eventType: "started",
      state: "active",
      previousState: "pending",
      tries: 1,
      startedAt: new Date().toISOString(),
      timestamp: new Date().toISOString(),
    };
    await f.js.publish(`${prefix}.${job.id}.started`, f.encode(started));
    for (let index = 0; index < 50_000; index++) {
      const eventType = index % 2 === 0 ? "progress" : "logged";
      f.nc.publish(
        `${prefix}.${job.id}.${eventType}`,
        f.encode({ ...started, eventType }),
      );
    }
    await f.nc.flush();
    await waitFor(
      async () =>
        (await f.jsm.streams.info("ADAPTER_JOBS")).state.messages >= 50_002,
    );
    let recoveryReads = 0;
    const scanSubjects = new Set<string>();
    const reads = [
      "$JS.API.DIRECT.GET.ADAPTER_JOBS",
      "$JS.API.DIRECT.GET.ADAPTER_JOBS.>",
    ].map((subject) =>
      f.nc.subscribe(subject, {
        callback: (_error, message) => {
          recoveryReads++;
          if (message.subject === "$JS.API.DIRECT.GET.ADAPTER_JOBS") {
            const query = message.json<{ next_by_subj?: string }>();
            if (query.next_by_subj) scanSubjects.add(query.next_by_subj);
          }
        },
      }),
    );
    let cleanups = 0;
    await f.host(async (active) => {
      assert.deepEqual(
        active.cancellationToken().reason(),
        "deadline-exceeded",
      );
      cleanups++;
      return { reconciled: true };
    });
    await f.settled();
    await f.nc.flush();
    for (const subscription of reads) subscription.unsubscribe();
    assert.deepEqual(cleanups, 1);
    assert(
      scanSubjects.size > 0,
      "the probe must observe historical scan requests",
    );
    assert(
      [...scanSubjects].every(
        (subject) => !subject.includes("*") && !subject.includes(">"),
      ),
      `recovery must not scan observation wildcards: ${JSON.stringify([
        ...scanSubjects,
      ])}`,
    );
    assert(
      recoveryReads > 0 && recoveryReads < 32,
      `deadline cleanup must exclude observations, got ${recoveryReads} direct reads`,
    );
    assert.deepEqual(
      (await getLatestLifecycleEvent(f.jsm.direct, "ADAPTER_JOBS", prefix, job))
        ?.state,
      "expired",
    );
  });
});

// Production worker kernel and adapters, with case-owned authenticated NATS.
// Full resource provisioning and generation handoff belong to live integration.
test("a duplicate prepared publication is retired without repeating an active handler", async () => {
  await withBroker(async ({ manager, jsm, host, settled }) => {
    await jsm.streams.update("ADAPTER_JOBS", { duplicate_window: 100_000_000 });
    const entered = Promise.withResolvers<void>();
    const release = Promise.withResolvers<void>();
    const submission = prepareJobSubmission({
      submissionId: newId("jobSubmission"),
      mode: "create",
      service: "svc",
      queue: "refresh",
      jobId: newId("job"),
      payload: { tenant: "active-duplicate" },
      createdAt: new Date().toISOString(),
    });
    let executions = 0;
    await host(async () => {
      const execution = ++executions;
      if (execution === 1) {
        entered.resolve();
        await release.promise;
      }
      return { execution };
    }, 2);
    try {
      await manager.createPrepared(submission);
      await deadline(entered.promise, 5_000);
      await new Promise((resolve) => setTimeout(resolve, 150));
      await manager.createPrepared(submission);
      await waitFor(async () => {
        const info = await jsm.consumers.info("ADAPTER_JOBS", "worker");
        return (
          info.delivered.consumer_seq >= 2 &&
          info.num_pending === 0 &&
          info.num_ack_pending === 1
        );
      });
      assert.deepEqual(executions, 1);
    } finally {
      release.resolve();
    }
    await settled();
  });
});

async function withBroker(
  run: (fixture: Awaited<ReturnType<typeof brokerFixture>>) => Promise<void>,
  keyed = false,
) {
  let nats: TrellisTestRuntime | undefined;
  let fixture: Awaited<ReturnType<typeof brokerFixture>> | undefined;
  try {
    nats = await startTrellisRuntime();
    fixture = await brokerFixture(nats, keyed);
    await run(fixture);
  } finally {
    try {
      await Promise.all(fixture?.workers.map((worker) => worker.stop()) ?? []);
    } finally {
      await nats?.stop();
    }
  }
}

async function brokerFixture(nats: TrellisTestRuntime, keyed: boolean) {
  const nc = await nats.connectNats();
  const js = jetstream(nc);
  const jsm = await jetstreamManager(nc);
  const prefix = "adapter.jobs.svc.refresh";
  const queue = {
    queueType: "refresh",
    publishPrefix: prefix,
    workSubject: `${prefix}.*.created`,
    consumerName: "worker",
    payload: { schema: "RefreshPayload" },
    maxDeliver: 2,
    backoffMs: [100],
    ackWaitMs: 100,
    ...(keyed
      ? {
          keyConcurrency: {
            key: ["/tenant"],
            maxActive: 1,
            heartbeatIntervalMs: 30_000,
            heartbeatTtlMs: 120_000,
            stalePolicy: "fail-stale" as const,
          },
          queue: { maxQueuedPerKey: 2, whenFull: "reject" as const },
        }
      : {}),
  };
  const binding = {
    workStream: "ADAPTER_JOBS",
    jobs: {
      serviceName: "svc",
      namespace: "svc",
      queues: { refresh: queue },
    },
  };
  await jsm.streams.add({
    name: "ADAPTER_JOBS",
    subjects: [`${prefix}.>`],
    allow_direct: true,
  });
  await jsm.consumers.add("ADAPTER_JOBS", {
    durable_name: "worker",
    ack_policy: AckPolicy.Explicit,
    ack_wait: 100_000_000,
    max_deliver: 2,
    filter_subjects: [`${prefix}.*.created`, `${prefix}.*.retried`],
  });
  const kvm = new Kvm(nc);
  const projection = await kvm.create("WORKER_PROJECTION");
  const keys = keyed ? await kvm.create("JOBS_KEYS_svc") : undefined;
  const manager = new JobManager({
    nc: js,
    jobs: binding.jobs,
    keyCoordinator: keyed ? createNatsJobKeyCoordinator(nc) : undefined,
  });
  const workers: Array<{ stop(): Promise<void> }> = [];
  const encode = (value: unknown) =>
    new TextEncoder().encode(JSON.stringify(value));
  const lifecycle = (job: Job) =>
    getLatestLifecycleEvent(jsm.direct, "ADAPTER_JOBS", prefix, job);
  const projected = async (job: Job): Promise<Job | undefined> => {
    const entry = await projection.get(job.id);
    return entry ? JSON.parse(entry.string()) : undefined;
  };
  const event = async (
    job: Job,
    eventType: JobEvent["eventType"],
    state: JobEvent["state"],
  ) => {
    await js.publish(
      `${prefix}.${job.id}.${eventType}`,
      encode({
        jobId: job.id,
        service: job.service,
        jobType: job.type,
        context: job.context,
        payload: job.payload,
        maxTries: job.maxTries,
        tries: 0,
        timestamp: new Date().toISOString(),
        eventType,
        state,
        ...(eventType === "retried" ? { previousState: "failed" } : {}),
        ...(eventType === "skipped" ? { previousState: "pending" } : {}),
      } satisfies JobEvent),
    );
  };
  const keyState = async (payload: unknown) => {
    assert(keys);
    const derived = await deriveJobKey({
      service: "svc",
      jobType: "refresh",
      payload,
      template: ["/tenant"],
    });
    const entry = await keys.get(derived.kvKey);
    assert(entry);
    return JSON.parse(entry.string()) as JobKeyState;
  };
  const completed = async (job: Job) => {
    const msg = await jsm.direct.getMessage("ADAPTER_JOBS", {
      last_by_subj: `${prefix}.${job.id}.completed`,
    });
    assert(msg);
    return JSON.parse(msg.string()) as JobEvent;
  };
  const settled = () =>
    waitFor(async () => {
      const info = await jsm.consumers.info("ADAPTER_JOBS", "worker");
      return info.num_pending === 0 && info.num_ack_pending === 0;
    });
  const host = async (
    handler: Parameters<typeof startNatsWorkerHostFromBinding>[1]["handler"],
    concurrency = 1,
  ) => {
    const worker = await startNatsWorkerHostFromBinding(binding, {
      nats: nc,
      manager,
      instanceId: "worker",
      handler,
      queueConcurrency: { refresh: concurrency },
      getProjectedJob: projected,
    });
    workers.push(worker);
    return worker;
  };
  const slot = async (
    handler: Parameters<typeof startQueueWorkerLoop>[0]["handler"],
    readLifecycle = true,
    readProjection = projected,
  ) => {
    const consumer = toWorkerConsumer(
      await js.consumers.get("ADAPTER_JOBS", "worker"),
    );
    const worker = await startQueueWorkerLoop({
      cancellationRegistry: new ActiveJobCancellationRegistry(),
      acquireSession: () =>
        Promise.resolve({
          manager,
          consumer,
          getProjectedJob: readProjection,
          getLatestLifecycleEvent: readLifecycle ? lifecycle : undefined,
          release() {},
        }),
      handler,
      backoffMs: [100],
      deferralBackoffMs: 1_000,
      progressAckIntervalMs: progressAckIntervalMs(queue),
    });
    workers.push(worker);
    return worker;
  };
  return {
    nats,
    nc,
    js,
    jsm,
    binding,
    manager,
    projection,
    keys,
    encode,
    event,
    keyState,
    completed,
    settled,
    host,
    slot,
    workers,
  };
}

async function waitFor(predicate: () => Promise<boolean>): Promise<void> {
  const until = performance.now() + 5_000;
  while (performance.now() < until) {
    if (await predicate()) return;
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
  throw new Error("worker broker state did not converge within 5 seconds");
}

test("terminal projected work is acknowledged without handler execution", () =>
  withBroker(async (f) => {
    const job = await f.manager.create("refresh", {});
    await f.projection.put(job.id, f.encode({ ...job, state: "cancelled" }));
    await f.slot(
      () => Promise.reject(new Error("terminal work executed")),
      false,
    );
    await f.settled();
    const info = await f.jsm.streams.info("ADAPTER_JOBS", {
      subjects_filter: `${f.binding.jobs.queues.refresh.publishPrefix}.${job.id}.started`,
    });
    assert.deepEqual(
      info.state.messages,
      1,
      "only the original creation is retained",
    );
  }));

test("latest durable lifecycle wins over a stale terminal projection", () =>
  withBroker(async (f) => {
    const job = await f.manager.create("refresh", {});
    await f.projection.put(job.id, f.encode({ ...job, state: "cancelled" }));
    await f.event(job, "started", "active");
    await f.host(() => Promise.resolve({ refreshed: true }));
    await f.settled();
    assert.deepEqual((await f.completed(job)).result, { refreshed: true });
  }));

test("progress acknowledgements keep a held handler's job reserved", () =>
  withBroker(async (f) => {
    // Exhausted deliveries also leave the broker's pending list, so only an
    // unlimited budget makes settlement prove the attempt's ACK.
    await f.jsm.consumers.update("ADAPTER_JOBS", "worker", { max_deliver: -1 });
    const job = await f.manager.create("refresh", {});
    const entered = Promise.withResolvers<void>();
    const release = Promise.withResolvers<void>();
    const acks: Array<{ subject: string; body: string; at: number }> = [];
    const observer = f.nc.subscribe("$JS.ACK.ADAPTER_JOBS.worker.>", {
      callback: (_error, message) => {
        acks.push({
          subject: message.subject,
          body: message.string(),
          at: performance.now(),
        });
      },
    });
    await f.nc.flush();
    try {
      await f.host(async () => {
        entered.resolve();
        await release.promise;
        return { held: true };
      });
      await deadline(entered.promise, 5_000);
      // The broker redelivers whenever progress lapses for an ack wait, and a
      // loaded runner can deschedule this process for that long, so nothing
      // here depends on the broker not redelivering. The runtime owns the
      // progress ACKs: while the handler is held past several ack waits, the
      // receipt keeps sending them and nothing settles or hands back the job.
      const ackWaitMs = f.binding.jobs.queues.refresh.ackWaitMs;
      await waitFor(() => {
        const progress = acks.filter((ack) => ack.body === "+WPI");
        return Promise.resolve(
          progress.length >= 4 &&
            progress.at(-1)!.at - progress[0]!.at > 3 * ackWaitMs,
        );
      });
      const receipt = acks[0]!.subject;
      assert.deepEqual(
        acks.filter((ack) => ack.subject !== receipt || ack.body !== "+WPI"),
        [],
        "only the held receipt's progress ACKs leave before it finishes",
      );
      assert.deepEqual(
        (await f.jsm.consumers.info("ADAPTER_JOBS", "worker")).num_ack_pending,
        1,
      );
      release.resolve();
      await f.settled();
      await f.nc.flush();
      assert.deepEqual(
        acks
          .filter((ack) => ack.body !== "+WPI")
          .map(({ subject, body }) => ({ subject, body })),
        [{ subject: receipt, body: "+ACK" }],
        "the held receipt's ACK settles the job",
      );
      assert.deepEqual((await f.completed(job)).tries, 1);
    } finally {
      observer.unsubscribe();
      release.resolve();
    }
  }));

test("a redelivery of a job its host still runs is left to the running attempt", () =>
  withBroker(async (f) => {
    // Exhausted deliveries also leave the broker's pending list, so only an
    // unlimited budget makes settlement prove the running attempt's ACK.
    await f.jsm.consumers.update("ADAPTER_JOBS", "worker", { max_deliver: -1 });
    const job = await f.manager.create("refresh", {});
    const entered = Promise.withResolvers<void>();
    const release = Promise.withResolvers<void>();
    let handlers = 0;
    try {
      await f.host(async () => {
        handlers++;
        entered.resolve();
        await release.promise;
        return { once: true };
      }, 2);
      await deadline(entered.promise, 5_000);
      // Stall this process past several ack waits, as a descheduled host
      // does. No progress ACK leaves it, so the broker redelivers the running
      // job into this host's spare slot.
      const stalledUntil =
        performance.now() + 4 * f.binding.jobs.queues.refresh.ackWaitMs;
      while (performance.now() < stalledUntil);
      // A spare slot that leaves the redelivery alone pulls again; one that
      // runs the job does not.
      await waitFor(async () => {
        const info = await f.jsm.consumers.info("ADAPTER_JOBS", "worker");
        return (
          handlers > 1 ||
          (info.delivered.consumer_seq >= 2 && info.num_waiting === 1)
        );
      });
      assert.deepEqual(
        handlers,
        1,
        "the redelivery must not run the job again",
      );
      release.resolve();
      // The running attempt's ACK settles the redelivered message too.
      await f.settled();
      assert.deepEqual((await f.completed(job)).result, { once: true });
      assert.deepEqual(handlers, 1);
    } finally {
      release.resolve();
    }
  }));

test("a real projection outage NAKs work and the slot processes later deliveries", () =>
  withBroker(async (f) => {
    const job = await f.manager.create("refresh", {});
    const readerConnection = await f.nats.connectNats();
    let projection = await new Kvm(readerConnection).open("WORKER_PROJECTION");
    await readerConnection.close();
    await assert.rejects(() => projection.get(job.id));
    await f.slot(
      () => Promise.resolve({ recovered: true }),
      false,
      async (work) => {
        const entry = await projection.get(work.id);
        return entry ? JSON.parse(entry.string()) : undefined;
      },
    );
    await waitFor(
      async () =>
        (await f.jsm.consumers.info("ADAPTER_JOBS", "worker")).delivered
          .consumer_seq >= 1,
    );
    await waitFor(
      async () =>
        (await f.jsm.consumers.info("ADAPTER_JOBS", "worker")).num_waiting ===
        1,
    );
    const failedAt = performance.now();
    await waitFor(() => Promise.resolve(performance.now() - failedAt > 350));
    assert.deepEqual(
      (await f.jsm.consumers.info("ADAPTER_JOBS", "worker")).delivered
        .consumer_seq,
      1,
      "the delayed NAK must defer redelivery beyond several ordinary ack waits",
    );
    projection = f.projection;
    const later = await f.manager.create("refresh", {});
    await f.settled();
    assert.deepEqual(
      (await f.completed(job)).result,
      { recovered: true },
      "real projection failure must leave the source job available",
    );
    assert.deepEqual((await f.completed(later)).result, { recovered: true });
    assert.deepEqual(
      (await f.jsm.consumers.info("ADAPTER_JOBS", "worker")).delivered
        .consumer_seq,
      3,
      "one failed read, a later job, and redelivery must all be accounted",
    );
  }));

test("exhausting configured attempts transitions a retryable job directly to dead and ACKs the source", () =>
  withBroker(async (f) => {
    await f.jsm.consumers.update("ADAPTER_JOBS", "worker", { max_deliver: -1 });
    let handled = 0;
    const job = await f.manager.create("refresh", {});
    await f.host(() => {
      handled++;
      return Promise.reject(JobProcessError.retryable(`retry ${handled}`));
    });
    await f.settled();
    const retry = await f.jsm.direct.getMessage("ADAPTER_JOBS", {
      last_by_subj: `${f.binding.jobs.queues.refresh.publishPrefix}.${job.id}.retry`,
    });
    assert(retry);
    assert.deepEqual(JSON.parse(retry.string()).tries, 1);
    assert.deepEqual(handled, 2);
    const dead = await getLatestLifecycleEvent(
      f.jsm.direct,
      "ADAPTER_JOBS",
      f.binding.jobs.queues.refresh.publishPrefix,
      job,
    );
    assert.deepEqual(dead?.eventType, "dead");
    assert.deepEqual(dead?.tries, 2);
    assert.deepEqual(dead?.error, "retry 2");
    const info = await f.jsm.consumers.info("ADAPTER_JOBS", "worker");
    assert.deepEqual(info.delivered.consumer_seq, 2);
    assert.deepEqual(
      info.ack_floor.stream_seq,
      1,
      "the final ordinary attempt must settle dead and ACK the source",
    );
  }));

test("crash redelivery past configured attempts settles dead without re-entering the handler", () =>
  withBroker(async (f) => {
    await f.jsm.consumers.update("ADAPTER_JOBS", "worker", { max_deliver: -1 });
    let handled = 0;
    const job = await f.manager.create("refresh", {});
    await f.host(() => {
      handled++;
      return Promise.reject(new Error(`unhandled worker crash ${handled}`));
    });
    await f.settled();
    assert.deepEqual(handled, 2);
    const dead = await getLatestLifecycleEvent(
      f.jsm.direct,
      "ADAPTER_JOBS",
      f.binding.jobs.queues.refresh.publishPrefix,
      job,
    );
    assert.deepEqual(dead?.eventType, "dead");
    assert.deepEqual(dead?.tries, 2);
    const info = await f.jsm.consumers.info("ADAPTER_JOBS", "worker");
    assert.deepEqual(info.delivered.consumer_seq, 3);
    assert.deepEqual(info.ack_floor.stream_seq, 1);
  }));

test("terminal lifecycle is ACKed and removes its queued KV reservation", () =>
  withBroker(async (f) => {
    const payload = { tenant: "a" };
    const job = await f.manager.create("refresh", payload);
    assert.deepEqual(
      (await f.keyState(payload)).queued.map((entry) => entry.jobId),
      [job.id],
    );
    await f.event(job, "skipped", "skipped");
    await f.host(() => Promise.resolve({ cleaned: true }));
    await f.settled();
    const terminal = await getLatestLifecycleEvent(
      f.jsm.direct,
      "ADAPTER_JOBS",
      f.binding.jobs.queues.refresh.publishPrefix,
      job,
    );
    assert.deepEqual(
      terminal?.state,
      "skipped",
      "terminal work must not execute",
    );
    assert.deepEqual((await f.keyState(payload)).queued, []);
    const next = await f.manager.create("refresh", payload);
    await f.settled();
    assert.deepEqual((await f.completed(next)).state, "completed");
  }, true));

test("terminal work redelivers until its real key bucket recovers and cleanup completes", () =>
  withBroker(async (f) => {
    const payload = { tenant: "a" };
    const job = await f.manager.create("refresh", payload);
    const persisted = await f.keyState(payload);
    const key = await deriveJobKey({
      service: "svc",
      jobType: "refresh",
      payload,
      template: ["/tenant"],
    });
    await f.jsm.consumers.update("ADAPTER_JOBS", "worker", { max_deliver: -1 });
    await f.event(job, "skipped", "skipped");
    await f.jsm.streams.delete("KV_JOBS_KEYS_svc");
    const worker = await f.host(() =>
      Promise.reject(new Error("terminal work executed")),
    );
    await waitFor(
      async () =>
        (await f.jsm.consumers.info("ADAPTER_JOBS", "worker")).delivered
          .consumer_seq >= 2,
    );
    const info = await f.jsm.consumers.info("ADAPTER_JOBS", "worker");
    assert.deepEqual(
      info.ack_floor.stream_seq,
      0,
      "cleanup outage must leave the source unacknowledged",
    );
    await worker.stop();
    const restored = await new Kvm(f.nc).create("JOBS_KEYS_svc");
    await restored.put(key.kvKey, f.encode(persisted));
    await f.host(() => Promise.reject(new Error("terminal work executed")));
    await f.settled();
    assert.deepEqual((await f.keyState(payload)).queued, []);
    assert.deepEqual(
      (await f.jsm.consumers.info("ADAPTER_JOBS", "worker")).ack_floor
        .stream_seq,
      1,
      "successful cleanup must acknowledge the source",
    );
    assert.deepEqual(
      (
        await getLatestLifecycleEvent(
          f.jsm.direct,
          "ADAPTER_JOBS",
          f.binding.jobs.queues.refresh.publishPrefix,
          job,
        )
      )?.state,
      "skipped",
      "recovery must not execute terminal business work",
    );
  }, true));

test("keyed capacity deferral reserves work without NAK until a real KV slot releases", () =>
  withBroker(async (f) => {
    const payload = { tenant: "a" };
    const first = await f.manager.create("refresh", payload);
    const entered = Promise.withResolvers<void>();
    const release = Promise.withResolvers<void>();
    const executions: string[] = [];
    const acknowledgements: string[] = [];
    const progressingReceipts = new Set<string>();
    const progress = f.nc.subscribe("$JS.ACK.>", {
      callback: (_error, message) => {
        if (message.subject.includes(".ADAPTER_JOBS.worker.")) {
          const ack = message.string();
          acknowledgements.push(ack);
          if (ack === "+WPI") progressingReceipts.add(message.subject);
        }
      },
    });
    await f.nc.flush();
    try {
      await f.host(async (active) => {
        executions.push(active.job().id);
        if (active.job().id === first.id) {
          entered.resolve();
          await release.promise;
        }
        return { id: active.job().id };
      }, 2);
      await deadline(entered.promise, 5_000);
      // Key concurrency does not promise FIFO acquisition. Establish the held
      // active slot before submitting the job whose deferral is being tested.
      const second = await f.manager.create("refresh", payload);
      await waitFor(
        async () =>
          (await f.jsm.consumers.info("ADAPTER_JOBS", "worker"))
            .num_ack_pending === 2,
      );
      const since = performance.now();
      // Keep the key occupied across several actual broker AckWait periods.
      // Receipt retention sends progress, not capacity-deferral NAKs; physical
      // redelivery after a scheduler pause is a separate transport concern.
      await waitFor(() =>
        Promise.resolve(
          performance.now() - since >
            3 * f.binding.jobs.queues.refresh.ackWaitMs &&
            progressingReceipts.size >= 2,
        ),
      );
      const state = await f.keyState(payload);
      assert.deepEqual(
        state.active.map((entry) => entry.jobId),
        [first.id],
      );
      assert.deepEqual(
        state.queued.map((entry) => entry.jobId),
        [second.id],
      );
      assert.deepEqual(executions, [first.id]);
      assert(!acknowledgements.some((ack) => ack.startsWith("-NAK")));
      release.resolve();
      await f.settled();
      assert.deepEqual(executions, [first.id, second.id]);
      assert.deepEqual((await f.completed(second)).tries, 1);
      assert.deepEqual((await f.keyState(payload)).active, []);
    } finally {
      release.resolve();
      progress.unsubscribe();
    }
  }, true));

test("a failed cleanup ends a job instead of redelivering it forever", () =>
  withBroker(async (f) => {
    await f.jsm.consumers.update("ADAPTER_JOBS", "worker", { max_deliver: -1 });
    (
      f.binding.jobs.queues.refresh as { defaultDeadlineMs?: number }
    ).defaultDeadlineMs = 80;
    const job = await f.manager.create("refresh", { tenant: "a" });
    let entries = 0;
    await f.host(async (active) => {
      entries += 1;
      if (!active.signal.aborted) {
        await new Promise<void>((resolve) =>
          active.signal.addEventListener("abort", () => resolve(), {
            once: true,
          }),
        );
      }
      throw JobProcessError.failed("cannot undo the partial run");
    });
    await f.settled();
    const ended = await f.jsm.direct.getMessage("ADAPTER_JOBS", {
      last_by_subj: `adapter.jobs.svc.refresh.${job.id}.expired`,
    });
    assert(ended);
    assert.match(
      (JSON.parse(ended.string()) as JobEvent).error ?? "",
      /cannot undo the partial run/,
    );
    assert.equal(entries, 1);
  }));

test("a finished keyed job's event is stored before its slot is freed", () =>
  withBroker(async (f) => {
    const payload = { tenant: "a" };
    const job = await f.manager.create("refresh", payload);
    const seen: string[] = [];
    const watcher = f.nc.subscribe("$KV.JOBS_KEYS_svc.>", {
      callback: (_error, message) => {
        const state = JSON.parse(message.string()) as JobKeyState;
        if (state.active.length === 0 && state.queued.length === 0) {
          seen.push("slot-freed");
        }
      },
    });
    const completed = f.nc.subscribe(
      `adapter.jobs.svc.refresh.${job.id}.completed`,
      {
        callback: () => {
          seen.push("completed");
        },
      },
    );
    await f.nc.flush();
    try {
      await f.host(async (active) => ({ id: active.job().id }));
      await f.settled();
      await waitFor(() => Promise.resolve(seen.length >= 2));
      assert.deepEqual(seen, ["completed", "slot-freed"]);
    } finally {
      watcher.unsubscribe();
      completed.unsubscribe();
    }
  }, true));

test("a stale delivery that takes a finished job's free slot does not run it again", () =>
  withBroker(async (f) => {
    const payload = { tenant: "a" };
    const job = await f.manager.create("refresh", payload);
    await f.host(async (active) => ({ id: active.job().id }));
    await f.settled();
    let ran = false;
    const outcome = await f.manager.processWithHeartbeat(
      job,
      new JobCancellationToken(),
      () => Promise.resolve(),
      () => {
        ran = true;
        return Promise.resolve({ id: job.id });
      },
      {
        // What the delivery read before the first delivery finished.
        latestState: "active",
        workEventType: "created",
        instanceId: "worker",
        isSettled: async () =>
          (
            await getLatestLifecycleEvent(
              f.jsm.direct,
              "ADAPTER_JOBS",
              "adapter.jobs.svc.refresh",
              job,
            )
          )?.state === "completed",
      },
    );
    assert.equal(ran, false);
    assert.equal(outcome.outcome, "deferred");
    assert.deepEqual((await f.keyState(payload)).active, []);
  }, true));

test("manual retry of failed keyed work reacquires a real KV slot without create admission", () =>
  withBroker(async (f) => {
    const payload = { tenant: "a" };
    const job = await f.manager.create("refresh", payload);
    const failedHost = await f.host(() =>
      Promise.reject(JobProcessError.failed("invalid input")),
    );
    await f.settled();
    await failedHost.stop();
    const latest = await getLatestLifecycleEvent(
      f.jsm.direct,
      "ADAPTER_JOBS",
      f.binding.jobs.queues.refresh.publishPrefix,
      job,
    );
    assert.deepEqual(latest?.state, "failed");
    assert.deepEqual((await f.keyState(payload)).active, []);
    assert.deepEqual((await f.keyState(payload)).queued, []);
    // The ordinary admin retry envelope does not perform another create admission.
    await f.event(job, "retried", "pending");
    await f.host(() => Promise.resolve({ recovered: true }));
    await f.settled();
    assert.deepEqual((await f.completed(job)).result, { recovered: true });
    assert.deepEqual((await f.keyState(payload)).active, []);
  }, true));

test("missing approved consumer fails closed against actual JetStream", () =>
  withBroker(async (f) => {
    await f.jsm.consumers.delete("ADAPTER_JOBS", "worker");
    await assert.rejects(
      () => f.host(() => Promise.resolve({})),
      JobsConsumerMissingError,
    );
    await f.manager.create("refresh", {});
    const info = await f.jsm.streams.info("ADAPTER_JOBS");
    assert.deepEqual(
      info.state.messages,
      1,
      "queued work remains retained without a worker",
    );
    assert.deepEqual(
      info.state.consumer_count,
      0,
      "host must not silently recreate missing approved consumer",
    );
  }));

test("invalid implementation concurrency rejects against real broker", () =>
  withBroker(async (f) => {
    await assert.rejects(
      () => f.host(() => Promise.resolve({}), 0),
      (error: unknown) =>
        error instanceof Error &&
        error.message.includes("expected a positive integer"),
    );
    const job = await f.manager.create("refresh", {});
    await f.host(() => Promise.resolve({ valid: true }));
    await f.settled();
    assert.deepEqual((await f.completed(job)).result, { valid: true });
  }));

test("ackActionForOutcome maps dispositions including final exhaustion", () => {
  assert.deepEqual(
    ackActionForOutcome({
      outcome: "deferred",
      tries: 1,
      reason: "active-limit",
    }),
    "nak",
  );
  assert.deepEqual(
    ackActionForOutcome({ outcome: "retry", tries: 1, error: "retry" }),
    "nak",
  );
  assert.deepEqual(
    ackActionForOutcome({ outcome: "retry", tries: 2, error: "retry" }),
    "nak",
  );
  assert.deepEqual(
    ackActionForOutcome({ outcome: "completed", tries: 1, result: {} }),
    "ack",
  );
});

test("progress ACK cadence floors and clamps to whole milliseconds", () => {
  const queue = {
    queueType: "refresh",
    ackWaitMs: 1_000,
    backoffMs: [],
    publishPrefix: "adapter.jobs.svc.refresh",
    workSubject: "trellis.work.svc.refresh",
    consumerName: "worker",
    maxDeliver: 2,
    payload: { schema: "RefreshPayload" },
  };
  for (const wait of [1, 2, 5]) {
    assert.deepEqual(progressAckIntervalMs({ ...queue, backoffMs: [wait] }), 1);
  }
  assert.deepEqual(
    progressAckIntervalMs({ ...queue, backoffMs: [3_000] }),
    1_000,
  );
  assert.deepEqual(progressAckIntervalMs(queue), 333);
});

test("progress ACK cadence rejects sub-millisecond policies", () => {
  for (const wait of [0, 0.5]) {
    assert.throws(
      () =>
        progressAckIntervalMs({
          queueType: "refresh",
          ackWaitMs: 1_000,
          backoffMs: [wait],
          publishPrefix: "adapter.jobs.svc.refresh",
          workSubject: "trellis.work.svc.refresh",
          consumerName: "worker",
          maxDeliver: 2,
          payload: { schema: "RefreshPayload" },
        }),
      (error: unknown) =>
        error instanceof Error &&
        error.message.includes("positive whole millisecond"),
    );
  }
});
