/** Live openings and activations end within their deadlines. */
import assert from "node:assert/strict";
import { join } from "node:path";
import { test } from "node:test";
import { deadline } from "@nats-io/nats-core";
import { TransportError } from "@oatscenter/trellis";
import { TrellisService } from "@oatscenter/trellis/service";
import {
  apis,
  apps,
  participants,
} from "../../integration/fixtures/runtime/packages/runtime-trellis/index.js";
import { spawnTracked } from "./_support/process.ts";
import {
  authorizeRustNativeLogin,
  rustFixtureArgv,
  withTrellisRuntime,
} from "./_support/runtime.ts";

const WATCH = apis.runtime.API.actions["live:Watch"].subject;

test("a Live opening resend that wakes after the caller's timeout is never sent", async () => {
  await withTrellisRuntime(
    async (runtime) => {
      const gate = runtime.nativeTransportGate();
      const openingsSent = () =>
        gate
          .connections()
          .flatMap((connection) => connection.outboundContexts)
          .filter((publication) => publication.subject === WATCH).length;
      const identity = await runtime.registerService({
        name: "live-deadline-provider",
        contract: participants.Provider.participant,
      });
      const client = await runtime.connectClient({
        name: "live-deadline-caller",
        contract: apps.Caller.request,
        timeout: 3_000,
      });
      let stopService: (() => Promise<void>) | undefined;
      try {
        // With no provider the broker explicitly permits resending. Stall
        // the event loop during the longer backoff so the next scheduled
        // resend wakes after the original deadline.
        const started = Date.now();
        const late = client.runtimeWatch({});
        await new Promise((resolve) => setTimeout(resolve, 2_000));
        const sentBeforeStall = openingsSent();
        assert(sentBeforeStall >= 2, "the opening was resending");
        while (Date.now() < started + 3_200);
        const outcome = await late;
        assert(outcome.isErr());
        assert(outcome.error instanceof TransportError, String(outcome.error));
        assert.equal(outcome.error.code, "trellis.live.setup_timeout");

        const service = await TrellisService.connect({
          trellisUrl: runtime.trellisUrl,
          participant: participants.Provider.participant,
          seed: identity.seed,
        }).orThrow();
        stopService = async () => {
          await service.stop();
          await service.wait();
        };
        await service.handleWatch(async ({ emit }) => {
          await emit({ value: "ready" }).orThrow();
        });

        // A later opening on the same connection reaches the provider, so
        // anything the late opening had sent passed the transport before it.
        const ready = await client.runtimeWatch({}).orThrow();
        try {
          const event = await ready[Symbol.asyncIterator]().next();
          assert(!event.done);
          assert.deepEqual(event.value, { value: "ready" });
        } finally {
          await ready[Symbol.asyncDispose]();
        }
        assert.equal(
          openingsSent() - sentBeforeStall,
          1,
          "an opening was sent after the caller's timeout",
        );
      } finally {
        await client.connection.close();
        await stopService?.();
      }
    },
    { interruptibleNativeProxy: true },
  );
});

test("a Watch delivered during reconnect waits for the provider's admission to commit", async () => {
  await withTrellisRuntime(
    async (runtime) => {
      const gate = runtime.nativeTransportGate();
      const identity = await runtime.registerService({
        name: "live-recover-provider",
        contract: participants.Provider.participant,
      });
      const service = await TrellisService.connect({
        trellisUrl: runtime.trellisUrl,
        participant: participants.Provider.participant,
        seed: identity.seed,
      }).orThrow();
      let starts = 0;
      await service.handleWatch(async ({ emit }) => {
        starts++;
        await emit({ value: "restored" }).orThrow();
      });
      const client = await runtime.connectClient({
        name: "live-recover-viewer",
        contract: apps.Caller.request,
      });
      try {
        const original = gate
          .connections()
          .find(
            (c) => !c.closed && c.subs.some((sub) => sub.subject === WATCH),
          );
        assert(original);
        gate.arm(WATCH);
        runtime.dropNativeConnection(original.id);
        const replacement = await deadline(gate.barrierHeld(), 10_000);
        const delivered = gate.waitForDelivery(WATCH, replacement);
        const result = Promise.resolve(client.runtimeWatch({}));
        await deadline(delivered, 10_000);
        // The broker routes the Watch before acknowledging the provider's SUB.
        // Keep the barrier held across a real server exchange.
        await runtime.callAdminRpc("authCapabilitiesList", {});
        assert.equal(starts, 0);
        await gate.release();
        const watch = (await deadline(result, 10_000)).orThrow();
        try {
          assert.deepEqual((await deadline(watch.next(), 10_000)).value, {
            value: "restored",
          });
          assert.equal(starts, 1);
        } finally {
          await watch.close();
        }
      } finally {
        await gate.release();
        await client.connection.close();
        await service.stop();
        await service.wait();
      }
    },
    { interruptibleNativeProxy: true },
  );
});

test("Live recovers lost opening messages without premature delivery or duplicate sources", async () => {
  await withTrellisRuntime(
    async (runtime) => {
      const gate = runtime.nativeTransportGate();
      const identity = await runtime.registerService({
        name: "live-refused-provider",
        contract: participants.Provider.participant,
      });
      const service = await TrellisService.connect({
        trellisUrl: runtime.trellisUrl,
        participant: participants.Provider.participant,
        seed: identity.seed,
      }).orThrow();
      let starts = 0;
      const finish = Promise.withResolvers<void>();
      await service.handleWatch(async ({ emit }) => {
        starts++;
        await emit({ value: "ready" }).orThrow();
        if (starts === 2) await finish.promise;
      });
      const client = await runtime.connectClient({
        name: "live-refused-caller",
        contract: apps.Caller.request,
      });
      // Lose the initial delivery challenge, leaving the signed offer intact.
      // The next publication on that route must still find the source idle.
      const forward = gate.onClientFrame.bind(gate);
      let dropped: string | undefined;
      let startsAtRetry: number | undefined;
      gate.onClientFrame = (connection, op, raw) => {
        const held = forward(connection, op, raw);
        if (op.kind === "pub" && op.subject.startsWith("live.v1.data.")) {
          if (!dropped) {
            dropped = op.subject;
            return true;
          }
          if (op.subject === dropped) startsAtRetry ??= starts;
        }
        return held;
      };
      try {
        const recovered = await client.runtimeWatch({}).orThrow();
        const droppedPulse = gate.dropNextRequest(`${WATCH}.observe.`);
        assert.deepEqual((await recovered.next()).value, { value: "ready" });
        assert((await recovered.next()).done);
        await deadline(droppedPulse, 5_000);
        assert.equal(startsAtRetry, 0);
        assert.equal(starts, 1);
        gate.onClientFrame = forward;

        // Withhold the first pulse acknowledgement while DATA arrives.
        // The reader must stay parked until a verified retry succeeds.
        const delayed = await client.runtimeWatch({}).orThrow();
        const hold = gate.armResponseHold(`${WATCH}.observe.`);
        try {
          const first = delayed.next();
          const { requestSubject } = await deadline(hold.held, 5_000);
          const retry = gate.waitForDelivery(requestSubject);
          assert.equal(
            await deadline(
              Promise.race([
                first.then(() => "premature"),
                retry.then(() => "retry"),
              ]),
              10_000,
            ),
            "retry",
          );
          assert.deepEqual((await deadline(first, 5_000)).value, {
            value: "ready",
          });
          assert.equal(starts, 2, "a pulse retry cannot restart the source");
        } finally {
          finish.resolve();
          await hold.release();
        }
        assert((await delayed.next()).done);

        const refused = gate.refuseNextSubscription("live.v1.data.");
        const observation = await client.runtimeWatch({}).orThrow();
        const started = Date.now();
        const first = observation.next().then(
          (next) => next,
          (error: unknown) => error,
        );
        const end = await Promise.race([
          observation.closed,
          new Promise<"open">((resolve) =>
            setTimeout(() => resolve("open"), 10_000),
          ),
        ]);
        assert(end !== "open", "the refused Live session never ended");
        assert.equal(end.reason, "disconnected");
        assert.match(String(end.error), /data subscription failed/);
        assert.match(await refused, /^live\.v1\.data\./);
        // Its 15 s activation reservation never runs out first.
        const elapsed = Date.now() - started;
        assert(elapsed < 3_000, `ended ${elapsed} ms after activation began`);
        assert(
          (await first) instanceof Error,
          "the caller's read reports the end",
        );
        assert.equal(
          starts,
          2,
          "a refused subscription cannot start another source",
        );
      } finally {
        gate.onClientFrame = forward;
        await client.connection.close();
        await service.stop();
        await service.wait();
      }
    },
    { interruptibleNativeProxy: true },
  );
});

test("a Rust Live session whose data subscription is refused during opening ends at once", async () => {
  await withTrellisRuntime(
    async (runtime) => {
      const gate = runtime.nativeTransportGate();
      const identity = await runtime.registerService({
        name: "live-refused-rust-provider",
        contract: participants.Provider.participant,
      });
      const service = await TrellisService.connect({
        trellisUrl: runtime.trellisUrl,
        participant: participants.Provider.participant,
        seed: identity.seed,
      }).orThrow();
      await service.handleWatch(async ({ emit }) => {
        await emit({ value: "ready" }).orThrow();
      });
      const callerArgv = rustFixtureArgv("caller");
      const caller = spawnTracked(callerArgv[0], callerArgv.slice(1), {
        env: {
          ...process.env,
          TRELLIS_URL: runtime.trellisUrl,
          TRELLIS_CA_CERTIFICATE: runtime.caCertificatePath,
          TRELLIS_CALLER_MODE: "live-activation",
          XDG_CONFIG_HOME: join(runtime.workdir, "rust-caller-config"),
        },
      });
      caller.stderr.pipe(process.stderr);
      let output = "";
      caller.stdout.on("data", (chunk: Buffer) => {
        output += chunk.toString();
      });
      try {
        await runtime.waitFor(() => /^NATIVE_LOGIN .+\n/m.test(output), {
          timeoutMs: 60_000,
        });
        const refused = gate.refuseNextSubscription("live.v1.data.");
        await authorizeRustNativeLogin(runtime, output, apps.Caller.request);
        await runtime.waitFor(() => output.includes("prepared\n"), {
          timeoutMs: 60_000,
        });
        caller.stdin.write("activate\n");
        const end = await runtime.waitFor(
          () => {
            const line = output
              .split("\n")
              .find((candidate) => candidate.startsWith('{"error"'));
            return line
              ? (JSON.parse(line) as {
                  first: string;
                  reason: string;
                  error: string | null;
                  ms: number;
                })
              : false;
          },
          { timeoutMs: 20_000 },
        );
        assert.equal(end.reason, "disconnected", JSON.stringify(end));
        assert.match(String(end.error), /the broker refused it/);
        // Its 15 s activation reservation never runs out first.
        assert(end.ms < 3_000, `ended ${end.ms} ms after activation began`);
        assert.match(
          end.first,
          /^Some\(Err\(/,
          "the caller's read reports the end",
        );
        assert.match(await refused, /^live\.v1\.data\./);
      } finally {
        caller.kill("SIGKILL");
        await caller.exited;
        await service.stop();
        await service.wait();
      }
    },
    { interruptibleNativeProxy: true },
  );
});

test("a prepared Rust Live session first read after the caller's timeout can recover a lost pulse", async () => {
  await withTrellisRuntime(
    async (runtime) => {
      const identity = await runtime.registerService({
        name: "live-late-read-provider",
        contract: participants.Provider.participant,
      });
      const service = await TrellisService.connect({
        trellisUrl: runtime.trellisUrl,
        participant: participants.Provider.participant,
        seed: identity.seed,
      }).orThrow();
      await service.handleWatch(async ({ emit }) => {
        await emit({ value: "ready" }).orThrow();
      });
      const callerArgv = rustFixtureArgv("caller");
      const caller = spawnTracked(callerArgv[0], callerArgv.slice(1), {
        env: {
          ...process.env,
          TRELLIS_URL: runtime.trellisUrl,
          TRELLIS_CA_CERTIFICATE: runtime.caCertificatePath,
          TRELLIS_CALLER_MODE: "live-activation",
          XDG_CONFIG_HOME: join(runtime.workdir, "rust-caller-config"),
        },
      });
      caller.stderr.pipe(process.stderr);
      let output = "";
      caller.stdout.on("data", (chunk: Buffer) => {
        output += chunk.toString();
      });
      try {
        await runtime.waitFor(() => /^NATIVE_LOGIN .+\n/m.test(output), {
          timeoutMs: 60_000,
        });
        await authorizeRustNativeLogin(runtime, output, apps.Caller.request);
        await runtime.waitFor(() => output.includes("prepared\n"), {
          timeoutMs: 60_000,
        });
        // The caller's 5 s request timeout bounds the opening exchange, which
        // began before "prepared". The session's 15 s reservation began with it,
        // and the first read comes after the timeout but well within that.
        await new Promise((resolve) => setTimeout(resolve, 5_500));
        const droppedPulse = runtime
          .nativeTransportGate()
          .dropNextRequest(`${WATCH}.observe.`);
        caller.stdin.write("activate\n");
        const end = await runtime.waitFor(
          () => {
            const line = output
              .split("\n")
              .find((candidate) => candidate.startsWith('{"error"'));
            return line
              ? (JSON.parse(line) as {
                  first: string;
                  reason: string;
                  error: string | null;
                })
              : false;
          },
          { timeoutMs: 20_000 },
        );
        await deadline(droppedPulse, 5_000);
        assert.equal(end.error, null, JSON.stringify(end));
        assert.match(end.first, /^Some\(Ok\(.*"ready"/);
      } finally {
        caller.kill("SIGKILL");
        await caller.exited;
        await service.stop();
        await service.wait();
      }
    },
    { interruptibleNativeProxy: true },
  );
});

test("every Rust Live session in a burst of data subscription refusals ends at once", async () => {
  await withTrellisRuntime(
    async (runtime) => {
      const gate = runtime.nativeTransportGate();
      const identity = await runtime.registerService({
        name: "live-refused-burst-provider",
        contract: participants.Provider.participant,
      });
      // A provider holds at most 16 sessions per caller, so two replicas of
      // one deployment carry more sessions than that on one caller connection.
      const replicas = await Promise.all(
        ["a", "b"].map(async (replica) => {
          const service = await TrellisService.connect({
            trellisUrl: runtime.trellisUrl,
            participant: participants.Provider.participant,
            name: `live-refused-burst-${replica}`,
            seed: identity.seed,
          }).orThrow();
          await service.handleWatch(async ({ emit }) => {
            await emit({ value: "ready" }).orThrow();
          });
          return service;
        }),
      );
      // More refusals at once than any fixed-size backlog of refusal notices
      // on the connection would hold.
      const sessions = 24;
      const callerArgv = rustFixtureArgv("caller");
      const caller = spawnTracked(callerArgv[0], callerArgv.slice(1), {
        env: {
          ...process.env,
          TRELLIS_URL: runtime.trellisUrl,
          TRELLIS_CA_CERTIFICATE: runtime.caCertificatePath,
          TRELLIS_CALLER_MODE: "live-activation",
          TRELLIS_CALLER_SESSIONS: String(sessions),
          XDG_CONFIG_HOME: join(runtime.workdir, "rust-caller-config"),
        },
      });
      caller.stderr.pipe(process.stderr);
      let output = "";
      caller.stdout.on("data", (chunk: Buffer) => {
        output += chunk.toString();
      });
      try {
        await runtime.waitFor(() => /^NATIVE_LOGIN .+\n/m.test(output), {
          timeoutMs: 60_000,
        });
        const refused = gate.refuseNextSubscriptions("live.v1.data.", sessions);
        await authorizeRustNativeLogin(runtime, output, apps.Caller.request);
        await runtime.waitFor(() => output.includes("prepared\n"), {
          timeoutMs: 60_000,
        });
        caller.stdin.write("activate\n");
        const ends = await runtime.waitFor(
          () => {
            const lines = output
              .split("\n")
              .filter((candidate) => candidate.startsWith('{"error"'));
            return lines.length === sessions
              ? lines.map(
                  (line) =>
                    JSON.parse(line) as {
                      reason: string;
                      error: string | null;
                      ms: number;
                    },
                )
              : false;
          },
          { timeoutMs: 30_000 },
        );
        for (const end of ends) {
          assert.equal(end.reason, "disconnected", JSON.stringify(end));
          assert.match(String(end.error), /the broker refused it/);
          // Its 15 s activation reservation never runs out first.
          assert(end.ms < 3_000, `ended ${end.ms} ms after activation began`);
        }
        assert.equal(new Set(await refused).size, sessions);
      } finally {
        caller.kill("SIGKILL");
        await caller.exited;
        await Promise.all(
          replicas.map(async (service) => {
            await service.stop();
            await service.wait();
          }),
        );
      }
    },
    { interruptibleNativeProxy: true },
  );
});
