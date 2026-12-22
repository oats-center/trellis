/** A finite RPC is never sent after its deadline, first send or resend. */
import assert from "node:assert/strict";
import { test } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { type BaseError } from "@oatscenter/result";
import { Result, TransportError } from "@oatscenter/trellis";
import { TrellisService } from "@oatscenter/trellis/service";
import {
  apis,
  apps,
  participants,
} from "../../integration/fixtures/runtime/packages/runtime-trellis/index.js";
import { withTrellisRuntime } from "./_support/runtime.ts";

const ECHO = apis.runtime.API.actions["rpc:Echo"].subject;

test("a request whose deadline passes before it is sent is never sent", async () => {
  await withTrellisRuntime(
    async (runtime) => {
      const gate = runtime.nativeTransportGate();
      const echoesSent = () =>
        gate
          .connections()
          .flatMap((connection) => connection.outboundContexts)
          .filter((publication) => publication.subject === ECHO).length;
      const identity = await runtime.registerService({
        name: "deadline-provider",
        contract: participants.Provider.participant,
      });
      const client = await runtime.connectClient({
        name: "deadline-caller",
        contract: apps.Caller.request,
      });
      let stopService: (() => Promise<void>) | undefined;
      try {
        const assertTimedOut = (outcome: Result<unknown, BaseError>) => {
          assert(outcome.isErr());
          assert(
            outcome.error instanceof TransportError,
            String(outcome.error),
          );
          assert.equal(outcome.error.code, "trellis.request.timeout");
        };

        // With no provider the broker answers no-responders and the request is
        // resent after 100, 200, 400, and 800 ms; its last resend waits 1000 ms
        // and would go out at about 2.5 s. A caller whose event loop is busy
        // from 2 s until after its 3 s deadline wakes with that resend overdue.
        const started = Date.now();
        const resent = client.echo({ value: "resent" }, { timeout: 3_000 });
        await new Promise((resolve) => setTimeout(resolve, 2_000));
        const sentBeforeStall = echoesSent();
        assert(sentBeforeStall >= 2, "the request was resending");
        while (Date.now() < started + 3_200);
        assertTimedOut(await resent);

        const service = await TrellisService.connect({
          trellisUrl: runtime.trellisUrl,
          participant: participants.Provider.participant,
          seed: identity.seed,
        }).orThrow();
        stopService = async () => {
          await service.stop();
          await service.wait();
        };
        const received: string[] = [];
        await service.handleEcho(async ({ input }) => {
          received.push(input.value);
          if (input.value === "delayed") await delay(3_200);
          return Result.ok(input);
        });
        assert.deepEqual(await client.echo({ value: "ready" }).orThrow(), {
          value: "ready",
        });

        // Stall the caller's event loop before the asynchronous transport
        // acquisition can resume. The first publish must recheck the deadline
        // even when a timer cannot run until after the stall.
        const late = client.echo({ value: "late" }, { timeout: 50 });
        const resumeAt = Date.now() + 75;
        while (Date.now() < resumeAt);
        assertTimedOut(await late);

        // A later request on the same connection is received and answered, so
        // anything the late request or the overdue resend had sent reached
        // the broker and provider before it.
        assert.deepEqual(await client.echo({ value: "normal" }).orThrow(), {
          value: "normal",
        });
        assert.deepEqual(
          { received, sentAfterDeadline: echoesSent() - sentBeforeStall - 2 },
          { received: ["ready", "normal"], sentAfterDeadline: 0 },
        );
        // A slow downstream call can outlive the explicit three-second
        // deadline above while fitting within the default session budget.
        assert.deepEqual(await client.echo({ value: "delayed" }).orThrow(), {
          value: "delayed",
        });
      } finally {
        await client.connection.close();
        await stopService?.();
      }
    },
    { interruptibleNativeProxy: true },
  );
});

test("a request in flight when its connection closes ends as closed and leaves nothing behind", async () => {
  await withTrellisRuntime(
    async (runtime) => {
      await runtime.registerService({
        name: "closing-provider",
        contract: participants.Provider.participant,
      });
      const client = await runtime.connectClient({
        name: "closing-caller",
        contract: apps.Caller.request,
      });
      const gate = runtime.nativeTransportGate();
      // The caller is the only proxied participant; its admitted generation is
      // the open connection carrying subscriptions.
      const connection = await runtime.waitFor(
        () =>
          gate
            .connections()
            .filter((candidate) => !candidate.closed && candidate.subs.length)
            .at(-1) ?? false,
        { timeoutMs: 30_000 },
      );
      const unhandled: unknown[] = [];
      const record = (reason: unknown) => unhandled.push(reason);
      process.on("unhandledRejection", record);
      try {
        // Observe an actual publication and lose it on the wire so there
        // can be no reply. Hold the drain flush to distinguish logical
        // closure from a later socket close or request timeout.
        const dropped = gate.dropNextRequest(ECHO);
        const started = Date.now();
        const request = client.echo({ value: "closing" }, { timeout: 1_500 });
        assert.equal(await Promise.race([dropped, request]), ECHO);
        const drain = gate.holdNextPong(connection.id);
        const closing = client.connection.close();
        try {
          assert.equal(
            await Promise.race([
              drain.held.then(() => "held"),
              closing.then(() => "closed"),
            ]),
            "held",
          );
          const outcome = await request;
          assert(outcome.isErr());
          assert(
            outcome.error instanceof TransportError,
            String(outcome.error),
          );
          assert.equal(outcome.error.code, "trellis.request.closed");
        } finally {
          await drain.release();
          await closing;
        }
        // Past the request's deadline nothing it started is still running: no
        // deadline timer fires and no settlement is left unhandled.
        await new Promise((resolve) =>
          setTimeout(resolve, started + 2_000 - Date.now()),
        );
        assert.deepEqual(unhandled.map(String), []);
      } finally {
        process.off("unhandledRejection", record);
        await client.connection.close();
      }
    },
    { interruptibleNativeProxy: true },
  );
});
