import assert from "node:assert/strict";
import { Readable, Writable } from "node:stream";
import { buffer } from "node:stream/consumers";
import { TextDecoderStream } from "node:stream/web";
import { spawnTracked } from "./_support/process.ts";
import { test } from "node:test";
import { AckPolicy, jetstream, jetstreamManager } from "@nats-io/jetstream";
import { Kvm } from "@nats-io/kv";
import { credsAuthenticator, deadline } from "@nats-io/nats-core";
import { connect } from "@nats-io/transport-node";
import { RetryJobError, TrellisService } from "@oatscenter/trellis/service";
import { Result, newId } from "@oatscenter/trellis";
import { codecs } from "@oatscenter/trellis/generated";
import { inspect } from "node:util";
import {
  apps,
  participants,
} from "../../integration/fixtures/runtime/packages/runtime-trellis/index.js";
import {
  JobManager,
  JobProcessError,
} from "../packages/trellis/service/runtime/internal_jobs/job-manager.ts";
import {
  getLatestLifecycleEvent,
  startNatsWorkerHostFromBinding,
} from "../packages/trellis/service/runtime/internal_jobs/runtime-worker.ts";
import {
  createNatsJobKeyCoordinator,
  deriveJobKey,
  normalizeJobKeyPolicy,
} from "../packages/trellis/service/runtime/internal_jobs/key-coordinator.ts";
import type { JobKeyState } from "../packages/trellis/service/runtime/internal_jobs/key-coordinator.ts";
import { rustFixtureArgv, withTrellisRuntime } from "./_support/runtime.ts";
import { adminParticipant } from "../packages/trellis-testkit/src/admin/methods.ts";
import type { StartNatsWorkerHostOptions } from "../packages/trellis/service/runtime/internal_jobs/runtime-worker.ts";
import { TcpProxy } from "../packages/trellis-testkit/src/runtime.ts";
import { NativeTransportGate } from "../packages/trellis-testkit/src/native_gate.ts";

test("concurrent keyed admissions retain every accepted job across coordinators", async () => {
  await withTrellisRuntime(async (runtime) => {
    const nc = await connect({
      servers: runtime.natsUrl,
      authenticator: credsAuthenticator(
        await runtime.natsCredentials("trellis"),
      ),
    });
    try {
      const kv = await new Kvm(nc).create("JOBS_KEYS_contention");
      const coordinators = Array.from({ length: 4 }, () =>
        createNatsJobKeyCoordinator(nc),
      );
      const policy = normalizeJobKeyPolicy({
        keyConcurrency: { key: ["/key"] },
        queue: { maxQueuedPerKey: 32, whenFull: "reject" },
      });
      const payload = { key: "shared" };
      const ids = Array.from({ length: 32 }, () => newId("job"));
      const outcomes = await Promise.allSettled(
        ids.map((jobId, index) =>
          coordinators[index % coordinators.length].admitCreate({
            service: "contention",
            jobType: "work",
            jobId,
            payload,
            context: {
              requestId: jobId,
              traceId: "0123456789abcdef0123456789abcdef",
              traceparent:
                "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01",
            },
            createdAt: new Date().toISOString(),
            policy,
            strictCreate: true,
          }),
        ),
      );
      for (const outcome of outcomes) {
        assert(outcome.status === "fulfilled", inspect(outcome));
        assert.deepEqual(outcome.value.kind, "accepted");
      }
      const derived = await deriveJobKey({
        service: "contention",
        jobType: "work",
        payload,
        template: policy.key,
      });
      const queued = (await kv.get(derived.kvKey))!.json<JobKeyState>().queued;
      assert.deepEqual(queued.map((job) => job.jobId).sort(), ids.sort());
    } finally {
      await nc.close();
    }
  });
});

test("native Rust worker starts on a provisioned queue and retries cleanup beyond the ordinary budget", async () => {
  await withTrellisRuntime(async (runtime) => {
    const identity = await runtime.registerService({
      name: "native-job-reconciliation",
      contract: participants.Provider.participant,
    });
    const [command, ...args] = rustFixtureArgv("jobs");
    const child = spawnTracked(command, args, {
      env: {
        ...process.env,
        TRELLIS_URL: runtime.trellisUrl,
        TRELLIS_CA_CERTIFICATE: runtime.caCertificatePath,
        TRELLIS_IDENTITY_SEED: identity.seed,
      },
    });
    let exited = false;
    const output = Promise.all([
      child.exited,
      buffer(child.stdout),
      buffer(child.stderr),
    ]).then(([value, stdout, stderr]) => {
      exited = true;
      return { ...value, stdout, stderr };
    });
    try {
      await runtime.waitFor(() => exited, { timeoutMs: 60_000 });
      const result = await output;
      assert.deepEqual(result.code, 0, new TextDecoder().decode(result.stderr));
    } finally {
      if (!exited) child.kill("SIGKILL");
      await output;
    }
  });
});

for (const terminal of ["failed", "dead"] as const) {
  test(`one-slot keyed ${terminal} replay retires the old unacknowledged delivery before running the new run`, async () => {
    await withTrellisRuntime(
      async (runtime) => {
        const identity = await runtime.registerService({
          name: `keyed-${terminal}-replay`,
          contract: participants.Provider.participant,
        });
        const admin = await runtime.connectClient({
          name: `keyed-${terminal}-admin`,
          contract: apps.JobsAdmin.request,
        });
        const gate = runtime.nativeTransportGate();
        const originalFrame = gate.onClientFrame.bind(gate);
        const heldAck = Promise.withResolvers<string>();
        let drop = true;
        const forwarded: string[] = [];
        gate.onClientFrame = (connection, op, raw) => {
          const held = originalFrame(connection, op, raw);
          if (
            op.kind === "pub" &&
            op.subject.startsWith("$JS.ACK.JOBS_WORK.") &&
            new TextDecoder().decode(raw).endsWith("+ACK\r\n")
          ) {
            if (drop) {
              heldAck.resolve(op.subject);
              return true;
            }
            forwarded.push(op.subject);
          }
          return held;
        };
        let service = await TrellisService.connect({
          trellisUrl: runtime.trellisUrl,
          participant: participants.Provider.participant,
          seed: identity.seed,
        }).orThrow();
        let executions = 0;
        service.jobs.replayWork.handle(
          () => {
            executions++;
            if (terminal === "failed") throw new Error("original run failed");
            return Promise.resolve(Result.err(new RetryJobError()));
          },
          { concurrency: 1 },
        );
        let exited = service.wait();
        try {
          const job = await service.jobs.replayWork
            .create({ value: terminal })
            .orThrow();
          const oldAck = await deadline(heldAck.promise, 10_000);
          await runtime.waitFor(
            async () =>
              (await admin.inspect({ id: job.id }).orThrow()).job.state ===
              terminal,
          );
          await service.stop();
          await exited;
          const before = executions;
          if (terminal === "failed")
            await admin.retry({ id: job.id }).orThrow();
          else await admin.replayDlq({ id: job.id }).orThrow();
          // Leave the existing delivery overdue before receiving again, so the
          // broker schedules its redelivery ahead of the newly sourced replay.
          const due = performance.now() + 300;
          await runtime.waitFor(() => performance.now() >= due);
          drop = false;
          service = await TrellisService.connect({
            trellisUrl: runtime.trellisUrl,
            participant: participants.Provider.participant,
            seed: identity.seed,
          }).orThrow();
          service.jobs.replayWork.handle(
            ({ job }) => {
              executions++;
              return Promise.resolve(Result.ok(job.payload));
            },
            { concurrency: 1 },
          );
          exited = service.wait();
          await runtime
            .waitFor(
              async () =>
                (await admin.inspect({ id: job.id }).orThrow()).job.state ===
                "completed",
            )
            .catch(async (cause) => {
              const state = (await admin.inspect({ id: job.id }).orThrow()).job
                .state;
              throw new Error(
                `Replay did not complete: state=${state}, executions=${executions}, before=${before}, acknowledgements=${JSON.stringify(
                  forwarded,
                )}`,
                { cause },
              );
            });
          await runtime
            .waitFor(() => forwarded.length >= 2)
            .catch((cause) => {
              throw new Error(
                `Missing delivery acknowledgements: original=${oldAck}, forwarded=${JSON.stringify(
                  forwarded,
                )}, executions=${executions}, before=${before}`,
                { cause },
              );
            });
          assert.deepEqual(
            Number(forwarded[0].split(".").at(-4)),
            Number(oldAck.split(".").at(-4)),
            "the old delivery must be retired first",
          );
          assert.deepEqual(executions, before + 1);
        } finally {
          drop = false;
          await service.stop();
          await exited;
          gate.onClientFrame = originalFrame;
        }
      },
      { interruptibleNativeProxy: true },
    );
  });
}

test("native worker killed after key persistence but before Started recovers expiration and unblocks the next job", async () => {
  await withTrellisRuntime(
    async (runtime) => {
      const identity = await runtime.registerService({
        name: "native-pre-started",
        contract: participants.Provider.participant,
      });
      const submitterIdentity = await runtime.services.createInstance({
        name: "native-pre-started-submitter",
        contract: participants.Provider.participant,
      });
      const service = await TrellisService.connect({
        trellisUrl: runtime.trellisUrl,
        participant: participants.Provider.participant,
        seed: submitterIdentity.seed,
      }).orThrow();
      const serviceExit = service.wait();
      const nc = await connect({
        servers: runtime.natsUrl,
        authenticator: credsAuthenticator(
          await runtime.natsCredentials("trellis"),
        ),
      });
      const [command, ...args] = rustFixtureArgv("jobs");
      const start = () => {
        const child = spawnTracked(command, args, {
          env: {
            ...process.env,
            TRELLIS_URL: runtime.trellisUrl,
            TRELLIS_CA_CERTIFICATE: runtime.caCertificatePath,
            TRELLIS_IDENTITY_SEED: identity.seed,
            TRELLIS_PRE_STARTED_WORK: "1",
          },
        });
        child.stderr.pipe(process.stderr);
        const lines: string[] = [];
        const output = (async () => {
          let pending = "";
          for await (const text of Readable.toWeb(child.stdout).pipeThrough(
            new TextDecoderStream(),
          )) {
            pending += text;
            const complete = pending.split("\n");
            pending = complete.pop()!;
            lines.push(...complete);
          }
        })();
        let exited = false;
        const status = child.exited.then((value) => {
          exited = true;
          return value;
        });
        return { child, lines, output, status, exited: () => exited };
      };
      let worker = start();
      const gate = runtime.nativeTransportGate();
      let hold: ReturnType<typeof gate.armResponseHold> | undefined;
      try {
        await runtime.waitFor(
          () => {
            if (worker.exited()) {
              throw new Error("native worker exited before readiness");
            }
            return worker.lines.includes("ready");
          },
          { timeoutMs: 60_000 },
        );
        const connection = await runtime.waitFor(() =>
          gate
            .connections()
            .find(
              (candidate) =>
                !candidate.closed &&
                candidate.subs.some(
                  (sub) =>
                    sub.subject.startsWith("trellis.jobs.") &&
                    sub.subject.endsWith(".cancelled"),
                ),
            ),
        );
        hold = gate.armResponseHold("$KV.JOBS_KEYS_", connection.id);
        const abandoned = await service.jobs.preStartedWork
          .create({
            key: "shared",
            value: "abandoned",
          })
          .orThrow();
        let held: Awaited<typeof hold.held> | undefined;
        const response = hold.held.then((value) => {
          held = value;
        });
        await runtime.waitFor(() => held !== undefined);
        await response;
        assert(held);
        const [bucket, ...keyParts] = held.requestSubject
          .slice("$KV.".length)
          .split(".");
        const key = keyParts.join(".");
        const kv = await new Kvm(nc).open(bucket);
        const entry = await kv.get(key);
        assert(entry);
        const persisted = JSON.parse(entry.string()) as JobKeyState;
        assert(persisted.active.some((slot) => slot.jobId === abandoned.id));
        assert.deepEqual((await abandoned.get().orThrow()).tries, 0);
        // The real broker persisted acquisition, but its ACK never reached the
        // worker, so this SIGKILL deterministically precedes Started.
        worker.child.kill("SIGKILL");
        await Promise.all([worker.status, worker.output]);
        worker.child.stdin.end();
        await hold.release();
        hold = undefined;
        const deadline = (await abandoned.get().orThrow()).deadline;
        assert(deadline);
        await runtime.waitFor(() => Date.now() >= Date.parse(deadline), {
          timeoutMs: 10_000,
        });
        // Expired is durable before the recovering worker receives its publish
        // ACK. Kill it in that second window, then let terminal redelivery clean
        // the still-owned slot rather than ACKing it away.
        hold = gate.armResponseHold("trellis.jobs.");
        let expirationHeld = false;
        void hold.held.then(() => (expirationHeld = true));
        worker = start();
        await runtime.waitFor(() => expirationHeld, { timeoutMs: 150_000 });
        assert(
          (await kv.get(key))!
            .json<JobKeyState>()
            .active.some((slot) => slot.jobId === abandoned.id),
        );
        worker.child.kill("SIGKILL");
        await Promise.all([worker.status, worker.output]);
        worker.child.stdin.end();
        await hold.release();
        hold = undefined;
        worker = start();
        await runtime.waitFor(
          async () => (await abandoned.get().orThrow()).state === "expired",
          {
            timeoutMs: 150_000,
          },
        );
        await runtime.waitFor(
          async () =>
            !(await kv.get(key))!
              .json<JobKeyState>()
              .active.some((slot) => slot.jobId === abandoned.id),
          { timeoutMs: 150_000 },
        );
        const settledEntry = await kv.get(key);
        assert(settledEntry);
        const settled = JSON.parse(settledEntry.string()) as JobKeyState;
        assert(!settled.active.some((slot) => slot.jobId === abandoned.id));
        assert(!worker.lines.includes("handler abandoned"));
        const next = await service.jobs.preStartedWork
          .create({
            key: "shared",
            value: "next",
          })
          .orThrow();
        assert.deepEqual((await next.wait().orThrow()).state, "completed");
        const writer = Writable.toWeb(worker.child.stdin).getWriter();
        await writer.write(new TextEncoder().encode("stop\n"));
        await writer.close();
        await runtime.waitFor(worker.exited, { timeoutMs: 10_000 });
        assert.equal((await worker.status).code, 0);
      } finally {
        if (!worker.exited()) worker.child.kill("SIGKILL");
        await Promise.allSettled([
          hold?.release(),
          worker.status,
          worker.output,
          worker.child.stdin.end(),
        ]);
        await nc.close();
        await service.stop();
        await serviceExit;
      }
    },
    { interruptibleNativeProxy: true },
  );
});

test("native failed retry and dead-letter replay execute again while historical terminal events remain", async () => {
  await withTrellisRuntime(async (runtime) => {
    const identity = await runtime.registerService({
      name: "native-job-replay",
      contract: participants.Provider.participant,
    });
    const admin = await runtime.connectClient({
      name: "native-replay-admin",
      contract: apps.JobsAdmin.request,
    });
    const nc = await connect({
      servers: runtime.natsUrl,
      authenticator: credsAuthenticator(
        await runtime.natsCredentials("trellis"),
      ),
    });
    const [command, ...args] = rustFixtureArgv("jobs");
    const child = spawnTracked(command, args, {
      env: {
        ...process.env,
        TRELLIS_URL: runtime.trellisUrl,
        TRELLIS_CA_CERTIFICATE: runtime.caCertificatePath,
        TRELLIS_IDENTITY_SEED: identity.seed,
        TRELLIS_REPLAY_WORK: "1",
      },
    });
    child.stderr.pipe(process.stderr);
    const lines: string[] = [];
    const output = (async () => {
      let pending = "";
      for await (const text of Readable.toWeb(child.stdout).pipeThrough(
        new TextDecoderStream(),
      )) {
        pending += text;
        const complete = pending.split("\n");
        pending = complete.pop()!;
        lines.push(...complete);
      }
    })();
    try {
      await runtime.waitFor(
        () =>
          lines.filter((line) => line.startsWith("submitted ")).length === 2,
      );
      const jsm = await jetstreamManager(nc);
      for (const [name, terminal] of [
        ["retry", "failed"],
        ["replay", "dead"],
      ] as const) {
        const id = lines
          .find((line) => line.startsWith(`submitted ${name} `))!
          .split(" ")[2];
        await runtime.waitFor(
          async () =>
            (await admin.query({}).orThrow()).items.find((job) => job.id === id)
              ?.state === terminal,
        );
        const subject = `trellis.jobs.*.*.${id}.${terminal}`;
        const historical = await jsm.streams.getMessage("JOBS", {
          last_by_subj: subject,
        });
        assert(historical);
        const workSubject = historical.subject
          .replace("trellis.jobs.", "trellis.work.")
          .split(".")
          .slice(0, -2)
          .join(".");
        const consumers = await jsm.consumers.list("JOBS_WORK").next();
        const receiver = consumers.find(
          (consumer) => consumer.config.filter_subject === workSubject,
        );
        assert(receiver);
        const received = (await jsm.consumers.info("JOBS_WORK", receiver.name))
          .delivered.consumer_seq;
        if (name === "retry") {
          await admin.retry({ id }).orThrow();
        } else await admin.replayDlq({ id }).orThrow();
        await runtime.waitFor(
          async () =>
            (await jsm.consumers.info("JOBS_WORK", receiver.name)).delivered
              .consumer_seq > received,
        );
        await runtime.waitFor(
          async () =>
            (await admin.query({}).orThrow()).items.find((job) => job.id === id)
              ?.state === "completed",
        );
        const completed = (await admin.inspect({ id }).orThrow()).job;
        assert(completed.result);
        assert.deepEqual(
          JSON.parse(new TextDecoder().decode(completed.result)),
          {
            value: name,
          },
        );
        assert.deepEqual(
          lines.filter((line) => line.startsWith(`execute ${name} `)).length,
          name === "retry" ? 2 : 3,
        );
        const retained = await jsm.streams.getMessage("JOBS", {
          last_by_subj: subject,
        });
        assert(retained);
        assert.deepEqual(retained.seq, historical.seq);
      }
    } finally {
      child.kill("SIGKILL");
      await child.exited;
      await output;
      await nc.close();
    }
  });
});

for (const ordering of [
  "before-settlement",
  "after-settlement",
  "never-started",
]) {
  const wasStarted = ordering !== "never-started";
  const lateCompletion = ordering === "after-settlement";
  test(
    lateCompletion
      ? "late stale completion cannot restart settled work after coordination cleanup and before source acknowledgement"
      : wasStarted
        ? "TypeScript takeover preserves cleanup across failure and cannot release the new owner's fence"
        : "pre-Started takeover settles through the worker and Jobs admin projection without execution",
    async () => {
      await withTrellisRuntime(async (runtime) => {
        const admin = await runtime.connectClient({
          name: "takeover-admin",
          contract: adminParticipant,
        });
        // Run on a queue Auth really allocated: Jobs projects only events
        // whose subject and payload belong to the publishing deployment.
        const provider = await runtime.registerService({
          name: "takeover",
          contract: participants.Provider.participant,
        });
        const evidence = await runtime.connectClient({
          name: "takeover-evidence",
          contract: apps.JobEvidenceReader.request,
        });
        const allocated = (
          await evidence
            .resourceBindingsQuery({
              kind: "jobQueue",
              ownerId: codecs.ulid.decode(provider.deploymentId),
            })
            .orThrow()
        ).items.find((row) => row.localName === "keyedWork");
        assert(allocated?.job && allocated.participantId);
        const serviceName = allocated.participantId;
        const { namespace, publishPrefix: prefix } = allocated.job;
        const nc = await connect({
          servers: runtime.natsUrl,
          authenticator: credsAuthenticator(
            await runtime.natsCredentials("trellis"),
          ),
        });
        const finishA = Promise.withResolvers<{ key: string }>();
        const finishB = Promise.withResolvers<{ key: string }>();
        const gate = new NativeTransportGate();
        const proxy = lateCompletion
          ? await TcpProxy.start(runtime.natsUrl, {
              gate,
              scheme: "tls",
              tls: () => runtime.brokerTls(),
            })
          : undefined;
        const recoveryNc = proxy
          ? await connect({
              servers: proxy.url,
              authenticator: credsAuthenticator(
                await runtime.natsCredentials("trellis"),
              ),
            })
          : nc;
        let held:
          ReturnType<NativeTransportGate["armResponseHold"]> | undefined;
        let worker:
          | Awaited<ReturnType<typeof startNatsWorkerHostFromBinding>>
          | undefined;
        let recoveryWorker: typeof worker;
        try {
          const kvm = new Kvm(nc);
          const keys = await kvm.create(`JOBS_KEYS_${namespace}`);
          const effects = await kvm.create("TAKEOVER_EFFECTS");
          const jsm = await jetstreamManager(nc);
          await jsm.consumers.add("JOBS", {
            durable_name: "takeover-work",
            ack_policy: AckPolicy.Explicit,
            ack_wait: 1_000_000_000,
            max_deliver: -1,
            filter_subject: `${prefix}.*.created`,
          });
          const keyConcurrency = {
            key: ["key"],
            maxActive: 1,
            heartbeatIntervalMs: 10_000,
            heartbeatTtlMs: 30_000,
            stalePolicy: "fail-stale" as const,
          };
          const queue = { maxQueuedPerKey: 2, whenFull: "reject" as const };
          const jobs = {
            serviceName,
            namespace,
            queues: {
              keyedWork: {
                queueType: "keyedWork",
                publishPrefix: prefix,
                workSubject: `${prefix}.*.created`,
                consumerName: "takeover-work",
                payload: { schema: "KeyedValue" },
                result: { schema: "KeyedValue" },
                maxDeliver: 2,
                backoffMs: [250],
                ackWaitMs: 1_000,
                keyConcurrency,
                queue,
              },
            },
          };
          let now = "2026-10-01T00:00:00.000Z";
          const publisher = jetstream(nc);
          const owner = new JobManager<unknown, { key: string }>({
            nc: publisher,
            jobs,
            keyCoordinator: createNatsJobKeyCoordinator(nc),
            meta: { nextJobId: () => newId("job"), nowIso: () => now },
          });
          const a = await owner.create("keyedWork", { key: "shared" });
          const aStarted = Promise.withResolvers<void>();
          const bStarted = Promise.withResolvers<void>();
          let cleanupAttempts = 0;
          let aExecutions = 0;
          if (!wasStarted) {
            const acquired = await createNatsJobKeyCoordinator(
              nc,
            ).acquireActiveSlot({
              // Key coordination is scoped by the queue's namespace, as the
              // job manager does.
              service: namespace,
              jobType: "keyedWork",
              jobId: a.id,
              payload: a.payload,
              context: a.context,
              lifecycleState: a.state,
              tries: 1,
              instanceId: "crashed-before-started",
              now,
              policy: normalizeJobKeyPolicy({ keyConcurrency, queue }),
            });
            assert.deepEqual(acquired.kind, "acquired");
            now = "2026-10-01T00:00:31.000Z";
          }
          let b = !wasStarted
            ? await owner.create("keyedWork", { key: "shared" })
            : undefined;
          if (b) {
            await jsm.consumers.update("JOBS", "takeover-work", {
              filter_subject: `${prefix}.${b.id}.created`,
            });
          }
          const options = {
            nats: nc,
            instanceId: "takeover-worker",
            queueConcurrency: { keyedWork: 2 },
            manager: owner,
            getLatestLifecycleEvent: (job) =>
              getLatestLifecycleEvent(jsm.direct, "JOBS", prefix, job),
            handler: async (active) => {
              if (active.job().id === a.id) {
                if (active.cancellationToken().reason() === "stale-attempt") {
                  cleanupAttempts++;
                  if (cleanupAttempts === 1) {
                    throw JobProcessError.retryable("cleanup interrupted");
                  }
                  await effects.delete("A");
                  return { key: "shared" };
                }
                aExecutions++;
                await effects.put("A", new TextEncoder().encode("working"));
                aStarted.resolve();
                return await finishA.promise;
              }
              await effects.put("B", new TextEncoder().encode("working"));
              bStarted.resolve();
              return await finishB.promise;
            },
          } satisfies StartNatsWorkerHostOptions<{ key: string }>;
          worker = await startNatsWorkerHostFromBinding(
            {
              workStream: "JOBS",
              jobs,
            },
            options,
          );
          let enteredA = false;
          void aStarted.promise.then(() => (enteredA = true));
          if (wasStarted) {
            await runtime.waitFor(() => enteredA);
            now = "2026-10-01T00:00:31.000Z";
            b = await owner.create("keyedWork", { key: "shared" });
          }
          assert(b);
          let enteredB = false;
          void bStarted.promise.then(() => (enteredB = true));
          await runtime.waitFor(() => enteredB);
          const afterTakeover = await (
            await jetstreamManager(nc)
          ).streams.getMessage("JOBS", {
            last_by_subj: `${prefix}.${a.id}.>`,
          });
          assert(afterTakeover);
          assert.deepEqual(
            afterTakeover.json<{ state: string }>().state,
            wasStarted ? "active" : "pending",
          );
          const keyNames = await keys.keys();
          const key = (await Array.fromAsync(keyNames))[0];
          assert(key);
          const taken = (await keys.get(key))!.json<JobKeyState>();
          assert(taken.cleanupPending.includes(a.id));
          const bToken = taken.active.find(
            (slot) => slot.jobId === b.id,
          )?.slotToken;
          assert(bToken);
          if (!lateCompletion) finishA.resolve({ key: "shared" });
          if (wasStarted && !lateCompletion) {
            await runtime.waitFor(
              async () =>
                !!(await jsm.direct
                  .getMessage("JOBS", {
                    last_by_subj: `${prefix}.${a.id}.staleCompletionIgnored`,
                  })
                  .catch(() => undefined)),
            );
            await runtime.waitFor(
              async () =>
                (await jsm.consumers.info("JOBS", "takeover-work")).delivered
                  .consumer_seq >= 3,
            );
            assert.deepEqual(
              (await jsm.consumers.info("JOBS", "takeover-work"))
                .num_ack_pending,
              2,
            );
          } else {
            if (lateCompletion) {
              finishB.resolve({ key: "shared" });
              await runtime.waitFor(
                async () =>
                  (
                    await getLatestLifecycleEvent(
                      jsm.direct,
                      "JOBS",
                      prefix,
                      b!,
                    )
                  )?.state === "completed",
              );
              held = gate.armResponseHold(`$KV.JOBS_KEYS_${namespace}.`);
            }
            await jsm.consumers.add("JOBS", {
              durable_name: "takeover-recovery",
              ack_policy: AckPolicy.Explicit,
              max_deliver: -1,
              ack_wait: 1_000_000_000,
              filter_subject: `${prefix}.${a.id}.created`,
            });
            recoveryWorker = await startNatsWorkerHostFromBinding(
              {
                workStream: "JOBS",
                jobs: {
                  ...jobs,
                  queues: {
                    work: {
                      ...jobs.queues.keyedWork,
                      consumerName: "takeover-recovery",
                      workSubject: `${prefix}.${a.id}.created`,
                    },
                  },
                },
              },
              {
                ...options,
                nats: recoveryNc,
                instanceId: "recovered-before-started",
                manager: new JobManager<unknown, { key: string }>({
                  nc: jetstream(recoveryNc),
                  jobs,
                  keyCoordinator: createNatsJobKeyCoordinator(recoveryNc),
                  meta: {
                    nextJobId: () => newId("job"),
                    nowIso: () => now,
                  },
                }),
              },
            );
            await runtime.waitFor(
              async () =>
                (await jsm.consumers.info("JOBS", "takeover-recovery"))
                  .delivered.consumer_seq >= 1,
            );
            if (lateCompletion) {
              // Hold real KV replies until terminal settlement has also cleared
              // the cleanup obligation. Its source ACK cannot yet be sent.
              while (true) {
                let observed = false;
                void held!.held.then(() => (observed = true));
                await runtime.waitFor(() => observed);
                const state = (await keys.get(key))!.json<JobKeyState>();
                if (
                  !state.cleanupPending.includes(a.id) &&
                  !state.active.some((slot) => slot.jobId === a.id)
                )
                  break;
                const released = held!.release();
                held = gate.armResponseHold(`$KV.JOBS_KEYS_${namespace}.`);
                await released;
              }
              assert.deepEqual(
                (await getLatestLifecycleEvent(jsm.direct, "JOBS", prefix, a))
                  ?.state,
                "stale",
              );
              assert.deepEqual(
                (await jsm.consumers.info("JOBS", "takeover-recovery"))
                  .num_ack_pending,
                1,
              );
              const stoppingRecovery = recoveryWorker.stop();
              await recoveryNc.close();
              await held!.release();
              await stoppingRecovery;
              recoveryWorker = undefined;
              finishA.resolve({ key: "shared" });
              await runtime.waitFor(
                async () =>
                  !!(await jsm.direct
                    .getMessage("JOBS", {
                      last_by_subj: `${prefix}.${a.id}.staleCompletionIgnored`,
                    })
                    .catch(() => undefined)),
              );
              // Restart the interrupted durable receiver without changing state.
              recoveryWorker = await startNatsWorkerHostFromBinding(
                {
                  workStream: "JOBS",
                  jobs: {
                    ...jobs,
                    queues: {
                      work: {
                        ...jobs.queues.keyedWork,
                        consumerName: "takeover-recovery",
                        workSubject: `${prefix}.${a.id}.created`,
                      },
                    },
                  },
                },
                options,
              );
            }
          }
          if (!lateCompletion) {
            assert.deepEqual(
              (await keys.get(key))!
                .json<JobKeyState>()
                .active.find((slot) => slot.jobId === b.id)?.slotToken,
              bToken,
            );
          }
          if (!lateCompletion) {
            assert.deepEqual(cleanupAttempts, 0, "B still owns the key");
          }
          if (wasStarted && !lateCompletion) assert(await effects.get("A"));
          finishB.resolve({ key: "shared" });
          if (!lateCompletion) {
            await runtime.waitFor(
              async () =>
                (await getLatestLifecycleEvent(jsm.direct, "JOBS", prefix, a))
                  ?.eventType === "stale",
            );
          }
          await runtime.waitFor(
            async () =>
              (await jsm.consumers.info("JOBS", "takeover-work"))
                .num_ack_pending === 0,
          );
          if (recoveryWorker) {
            await runtime.waitFor(
              async () =>
                (await jsm.consumers.info("JOBS", "takeover-recovery"))
                  .num_ack_pending === 0,
            );
          }
          assert.deepEqual(cleanupAttempts, wasStarted ? 2 : 0);
          assert.deepEqual(aExecutions, wasStarted ? 1 : 0);
          await runtime.waitFor(
            async () =>
              (await admin.jobsQuery({}).orThrow()).items.find(
                (item) => item.id === a.id,
              )?.state === "stale",
          );
          const terminal = await (
            await jetstreamManager(nc)
          ).streams.getMessage("JOBS", {
            last_by_subj: `${prefix}.${a.id}.stale`,
          });
          assert(terminal);
          assert.deepEqual(terminal.json<{ state: string }>().state, "stale");
          if (wasStarted) {
            assert.deepEqual((await effects.get("A"))?.operation, "DEL");
          }
          assert.deepEqual((await effects.get("B"))?.string(), "working");
          const final = (await keys.get(key))!.json<JobKeyState>();
          assert(!final.cleanupPending.includes(a.id));
          assert(!final.active.some((slot) => slot.jobId === a.id));
        } finally {
          finishA.resolve({ key: "shared" });
          finishB.resolve({ key: "shared" });
          await worker?.stop();
          await recoveryWorker?.stop();
          await held?.release();
          if (proxy) {
            await recoveryNc.close();
            proxy.stop();
          }
          await nc.close();
        }
      });
    },
  );
}

test("expired work with a persisted pre-Started slot releases a block-policy key without running its handler", async () => {
  await withTrellisRuntime(async (runtime) => {
    const nc = await connect({
      servers: runtime.natsUrl,
      authenticator: credsAuthenticator(
        await runtime.natsCredentials("trellis"),
      ),
    });
    try {
      // This exercises the production manager and coordination adapter at the
      // real KV boundary. Acquire persists the crash window before Started;
      // the successor opens a new coordinator rather than retaining the lease.
      await new Kvm(nc).create("JOBS_KEYS_recovery");
      await (
        await jetstreamManager(nc)
      ).streams.add({
        name: "RECOVERY_EVENTS",
        subjects: ["recovery.>"],
        allow_direct: true,
      });
      const jsm = await jetstreamManager(nc);
      await jsm.consumers.add("RECOVERY_EVENTS", {
        durable_name: "recovery-work",
        ack_policy: AckPolicy.Explicit,
        ack_wait: 1_000_000_000,
        max_deliver: -1,
        filter_subject: "recovery.work.*.created",
      });
      const keyConcurrency = {
        key: ["key"],
        maxActive: 1,
        heartbeatIntervalMs: 100,
        heartbeatTtlMs: 1_000,
        stalePolicy: "block" as const,
      };
      const queue = { maxQueuedPerKey: 1, whenFull: "reject" as const };
      const policy = normalizeJobKeyPolicy({ keyConcurrency, queue });
      let now = "2026-10-01T00:00:00.000Z";
      const jobs = {
        serviceName: "recovery",
        namespace: "recovery",
        queues: {
          work: {
            queueType: "work",
            publishPrefix: "recovery.work",
            workSubject: "recovery.work.*.created",
            consumerName: "recovery-work",
            payload: { schema: "KeyedValue" },
            result: { schema: "KeyedValue" },
            maxDeliver: 2,
            backoffMs: [250],
            ackWaitMs: 1_000,
            defaultDeadlineMs: 1_000,
            keyConcurrency,
            queue,
          },
        },
      };
      const publisher = jetstream(nc);
      const original = createNatsJobKeyCoordinator(nc);
      const manager = new JobManager<unknown, { key: string }>({
        nc: publisher,
        jobs,
        keyCoordinator: original,
        meta: { nextJobId: () => newId("job"), nowIso: () => now },
      });
      const abandoned = await manager.create("work", { key: "shared" });
      const acquired = await original.acquireActiveSlot({
        service: "recovery",
        jobType: "work",
        jobId: abandoned.id,
        payload: abandoned.payload,
        context: abandoned.context,
        lifecycleState: abandoned.state,
        tries: 1,
        instanceId: "lost-owner",
        now,
        policy,
      });
      assert.deepEqual(acquired.kind, "acquired");
      const keys = await new Kvm(nc).open("JOBS_KEYS_recovery");
      const names = await Array.fromAsync(await keys.keys());
      const retained = (await keys.get(names[0]))!;
      const invalid: Record<string, unknown> = retained.json();
      delete invalid.cleanupPending;
      const invalidBytes = JSON.stringify(invalid);
      await keys.update(names[0], invalidBytes, retained.revision);
      const fresh = new JobManager<unknown, { key: string }>({
        nc: publisher,
        jobs,
        keyCoordinator: createNatsJobKeyCoordinator(nc),
        meta: { nextJobId: () => newId("job"), nowIso: () => now },
      });
      await assert.rejects(
        () => fresh.create("work", { key: "shared" }),
        (error: unknown) =>
          error instanceof Error &&
          error.message.includes("Invalid keyed job state"),
      );
      assert.deepEqual(
        (await keys.get(names[0]))!.string(),
        invalidBytes,
        "rejected admission must not overwrite retained ownership",
      );
      await keys.put(names[0], retained.value);
      now = "2026-10-01T00:00:02.000Z";
      // Real broker publication failure: no stream captures Expired until the
      // lifecycle route is restored. The work consumer and key KV stay intact.
      await jsm.streams.update("RECOVERY_EVENTS", {
        subjects: ["recovery.work.*.created", "recovery.work.*.heartbeat"],
      });
      let abandonedExecutions = 0;
      const start = () => {
        const successor = new JobManager<unknown, { key: string }>({
          nc: publisher,
          jobs,
          keyCoordinator: createNatsJobKeyCoordinator(nc),
          meta: { nextJobId: () => newId("job"), nowIso: () => now },
        });
        return startNatsWorkerHostFromBinding(
          {
            workStream: "RECOVERY_EVENTS",
            jobs,
          },
          {
            nats: nc,
            instanceId: "recovery-worker",
            manager: successor,
            getLatestLifecycleEvent: (job) =>
              getLatestLifecycleEvent(
                jsm.direct,
                "RECOVERY_EVENTS",
                "recovery.work",
                job,
              ),
            handler: (active) => {
              if (active.job().id === abandoned.id) abandonedExecutions++;
              return Promise.resolve({ key: "shared" });
            },
          },
        );
      };
      let worker = await start();
      try {
        await runtime.waitFor(
          async () =>
            (await jsm.consumers.info("RECOVERY_EVENTS", "recovery-work"))
              .delivered.consumer_seq >= 2,
        );
        await worker.stop();
        assert(
          (await keys.get(names[0]))!
            .json<JobKeyState>()
            .active.some((slot) => slot.jobId === abandoned.id),
          "failed expiration must retain a usable fenced reservation",
        );
        now = "2026-10-01T00:00:04.000Z";
        await jsm.streams.update("RECOVERY_EVENTS", {
          subjects: ["recovery.>"],
        });
        worker = await start();
        await runtime.waitFor(
          async () =>
            (
              await getLatestLifecycleEvent(
                jsm.direct,
                "RECOVERY_EVENTS",
                "recovery.work",
                abandoned,
              )
            )?.state === "expired",
        );
        await runtime.waitFor(
          async () =>
            (await jsm.consumers.info("RECOVERY_EVENTS", "recovery-work"))
              .num_ack_pending === 0,
        );
        assert.deepEqual(abandonedExecutions, 0);
        const next = await fresh.create("work", { key: "shared" });
        await runtime.waitFor(
          async () =>
            (
              await getLatestLifecycleEvent(
                jsm.direct,
                "RECOVERY_EVENTS",
                "recovery.work",
                next,
              )
            )?.state === "completed",
        );
      } finally {
        await worker.stop();
      }
      // The old fence cannot mutate the successor's now-settled coordination.
      assert(acquired.kind === "acquired");
      assert.deepEqual(
        (
          await original.releaseActiveSlot({
            service: "recovery",
            jobType: "work",
            jobId: abandoned.id,
            lease: {
              key: acquired.key,
              keyHash: acquired.keyHash,
              slotToken: acquired.slotToken,
              policy,
            },
            now,
          })
        ).kind,
        "staleCompletion",
      );
    } finally {
      await nc.close();
    }
  });
});

test("jobs rerun automatically after a handler failure and after their worker dies mid-run", async () => {
  await withTrellisRuntime(async (runtime) => {
    const firstIdentity = await runtime.registerService({
      name: "restart-first",
      contract: participants.Provider.participant,
    });
    const secondIdentity = await runtime.services.createInstance({
      name: "restart-second",
      contract: participants.Provider.participant,
    });
    // A separate instance submits and observes jobs without handling them.
    const submitterIdentity = await runtime.services.createInstance({
      name: "restart-submitter",
      contract: participants.Provider.participant,
    });
    const submitter = await TrellisService.connect({
      trellisUrl: runtime.trellisUrl,
      participant: participants.Provider.participant,
      seed: submitterIdentity.seed,
    }).orThrow();
    const submitterExit = submitter.wait();
    const [command, ...args] = rustFixtureArgv("jobs");
    const start = (role: string, seed: string) => {
      const child = spawnTracked(command, args, {
        env: {
          ...process.env,
          TRELLIS_URL: runtime.trellisUrl,
          TRELLIS_CA_CERTIFICATE: runtime.caCertificatePath,
          TRELLIS_IDENTITY_SEED: seed,
          TRELLIS_RESTART_WORK: role,
        },
      });
      child.stderr.pipe(process.stderr);
      const lines: string[] = [];
      const output = (async () => {
        let pending = "";
        for await (const text of Readable.toWeb(child.stdout).pipeThrough(
          new TextDecoderStream(),
        )) {
          pending += text;
          const complete = pending.split("\n");
          pending = complete.pop()!;
          lines.push(...complete);
        }
      })();
      let exited = false;
      const status = child.exited.then((value) => {
        exited = true;
        return value;
      });
      const ready = runtime.waitFor(
        () => {
          if (exited) throw new Error(`${role} worker exited before readiness`);
          return lines.includes("ready");
        },
        { timeoutMs: 60_000 },
      );
      return { child, lines, output, status, ready };
    };
    const admin = await runtime.connectClient({
      name: "restart-admin",
      contract: apps.JobsAdmin.request,
    });
    const first = start("first", firstIdentity.seed);
    let second: ReturnType<typeof start> | undefined;
    let third: ReturnType<typeof start> | undefined;
    let fourth: ReturnType<typeof start> | undefined;
    let recovered: ReturnType<typeof start> | undefined;
    try {
      await first.ready;

      // A retryable handler failure is retried without any operator action.
      const flaky = await submitter.jobs.restartWork
        .create({ value: "flaky" })
        .orThrow();
      await runtime.waitFor(
        async () => (await flaky.get().orThrow()).state === "completed",
        { timeoutMs: 60_000 },
      );
      const flakyJob = await flaky.get().orThrow();
      assert.deepEqual(flakyJob.tries, 2);
      assert.deepEqual(flakyJob.result, { value: "flaky" });
      assert.deepEqual(
        first.lines.filter((line) => line.startsWith("execute flaky ")),
        ["execute flaky first 1", "execute flaky first 2"],
      );

      // A worker that dies mid-handler never settles its job; the broker
      // redelivers it and a replacement worker completes it.
      const crash = await submitter.jobs.restartWork
        .create({ value: "crash" })
        .orThrow();
      await runtime.waitFor(
        () => first.lines.includes("execute crash first 1"),
        { timeoutMs: 30_000 },
      );
      second = start("second", secondIdentity.seed);
      await second.ready;
      first.child.kill("SIGKILL");
      await Promise.all([first.status, first.output]);
      await runtime.waitFor(
        async () => (await crash.get().orThrow()).state === "completed",
        { timeoutMs: 60_000 },
      );
      const crashJob = await crash.get().orThrow();
      assert.deepEqual(crashJob.tries, 2);
      assert.deepEqual(crashJob.result, { value: "crash" });
      assert(
        second.lines.includes("execute crash second 2"),
        second.lines.join("\n"),
      );

      // Repeated worker crashes stop at the configured attempts budget (3) and
      // settle dead on redelivery without re-entering the crashing handler.
      const crashExhaust = await submitter.jobs.restartWork
        .create({ value: "crash-exhaust" })
        .orThrow();
      await runtime.waitFor(
        () => second!.lines.includes("execute crash-exhaust second 1"),
        { timeoutMs: 30_000 },
      );
      third = start("third", firstIdentity.seed);
      await third.ready;
      second.child.kill("SIGKILL");
      await Promise.all([second.status, second.output]);
      await runtime.waitFor(
        () => third!.lines.includes("execute crash-exhaust third 2"),
        { timeoutMs: 30_000 },
      );
      fourth = start("fourth", secondIdentity.seed);
      await fourth.ready;
      third.child.kill("SIGKILL");
      await Promise.all([third.status, third.output]);
      await runtime.waitFor(
        () => fourth!.lines.includes("execute crash-exhaust fourth 3"),
        { timeoutMs: 30_000 },
      );
      recovered = start("recovered", firstIdentity.seed);
      await recovered.ready;
      fourth.child.kill("SIGKILL");
      await Promise.all([fourth.status, fourth.output]);
      await runtime.waitFor(
        async () => (await crashExhaust.get().orThrow()).state === "dead",
        { timeoutMs: 60_000 },
      );
      const deadExhaust = await crashExhaust.get().orThrow();
      assert.deepEqual(deadExhaust.tries, 3);
      assert.deepEqual(
        recovered.lines.filter((line) =>
          line.startsWith("execute crash-exhaust "),
        ),
        [],
        "the 4th redelivery after 3 crashed attempts must settle dead without invoking the handler",
      );

      // Replaying from DLQ grants a fresh attempt budget and completes.
      await runtime.waitFor(
        async () =>
          (await admin.inspect({ id: crashExhaust.id }).orThrow()).job.state ===
          "dead",
      );
      await admin.replayDlq({ id: crashExhaust.id }).orThrow();
      await runtime.waitFor(
        async () =>
          (await admin.inspect({ id: crashExhaust.id }).orThrow()).job.state ===
          "completed",
        { timeoutMs: 60_000 },
      );
      assert.deepEqual(
        recovered.lines.filter((line) =>
          line.startsWith("execute crash-exhaust "),
        ),
        ["execute crash-exhaust recovered 1"],
      );
    } finally {
      for (const worker of [first, second, third, fourth, recovered]) {
        if (!worker) continue;
        if (worker.child.exitCode === null && worker.child.signalCode === null)
          worker.child.kill("SIGKILL");
        await Promise.all([worker.status, worker.output]);
      }
      await submitter.stop();
      await submitterExit;
    }
  });
});

test("a rejected Jobs event at the stream tail does not stall key lookups", async () => {
  await withTrellisRuntime(async (runtime) => {
    const identity = await runtime.registerService({
      name: "key-horizon",
      contract: participants.Provider.participant,
    });
    const admin = await runtime.connectClient({
      name: "key-horizon-admin",
      contract: apps.JobsAdmin.request,
    });
    const service = await TrellisService.connect({
      trellisUrl: runtime.trellisUrl,
      participant: participants.Provider.participant,
      seed: identity.seed,
    }).orThrow();
    service.jobs.keyedWork.handle(({ job }) =>
      Promise.resolve(Result.ok(job.payload)),
    );
    const serviceExit = service.wait().catch((error: unknown) => error);
    // The runtime's own credentials can publish anywhere on the stream, as a
    // misbehaving or compromised publisher could on its queue.
    const nc = await connect({
      servers: runtime.natsUrl,
      authenticator: credsAuthenticator(
        await runtime.natsCredentials("trellis"),
      ),
    });
    try {
      const job = await service.jobs.keyedWork
        .create({ key: "horizon", value: "horizon" })
        .orThrow();
      assert.deepEqual((await job.wait().orThrow()).state, "completed");
      const projected = await runtime.waitFor(
        async () =>
          (await admin.query({}).orThrow()).items.find(
            (row) => row.id === job.id && row.state === "completed",
          ) ?? false,
      );
      const lookup = {
        service: projected.service,
        type: projected.type,
        key: "horizon",
      };
      await admin.getKey(lookup).orThrow();

      // A copy of the job's last event that claims another service is
      // rejected by the projector, and is now the stream's newest message.
      const jsm = await jetstreamManager(nc);
      const last = await jsm.streams.getMessage("JOBS", {
        last_by_subj: `trellis.jobs.*.*.${job.id}.completed`,
      });
      assert(last);
      const forged = {
        ...last.json<Record<string, unknown>>(),
        service: "elsewhere",
      };
      await jetstream(nc).publish(last.subject, JSON.stringify(forged));

      const started = Date.now();
      const key = await admin.getKey(lookup).orThrow();
      assert.deepEqual(key.active, []);
      assert(
        Date.now() - started < 3_000,
        "the lookup waited for an event the projector will never accept",
      );
    } finally {
      await nc.close();
      await service.stop();
      await serviceExit;
    }
  });
});
