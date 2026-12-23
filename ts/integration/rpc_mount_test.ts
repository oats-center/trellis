import assert from "node:assert/strict";
import { test } from "node:test";
import { deadline } from "@nats-io/nats-core";
import { Result } from "@oatscenter/trellis";
import { TrellisService } from "@oatscenter/trellis/service";
import {
  apis,
  participants,
} from "../../integration/fixtures/runtime/packages/runtime-trellis/index.js";
import { withTrellisRuntime } from "./_support/runtime.ts";

test("an RPC mount rejects when the broker never confirms its subscription", async () => {
  await withTrellisRuntime(
    async (runtime) => {
      const identity = await runtime.registerService({
        name: "mount-provider",
        contract: participants.Provider.participant,
      });
      const service = await TrellisService.connect({
        trellisUrl: runtime.trellisUrl,
        participant: participants.Provider.participant,
        name: "mount-provider",
        seed: identity.seed,
      }).orThrow();
      const serviceExit = service.wait().catch((error: unknown) => error);
      const gate = runtime.nativeTransportGate();
      try {
        // The service is the only proxied participant; its admitted
        // generation is the open connection carrying subscriptions.
        const connection = await runtime.waitFor(
          () =>
            gate
              .connections()
              .filter((candidate) => !candidate.closed && candidate.subs.length)
              .at(-1) ?? false,
          { timeoutMs: 30_000 },
        );
        // Hold the broker's answer to the mount's flush, then lose the
        // connection: the subscription was never confirmed, so the mount
        // must fail rather than report a responder that may not exist.
        const hold = gate.holdNextPong(connection.id);
        const mounted = service
          .handleEcho(({ input }) => Result.ok(input))
          .then(
            () => undefined,
            (error: unknown) => error,
          );
        await hold.held;
        runtime.interruptNativeTransport();
        const outcome = await mounted;
        assert(outcome instanceof Error, `the mount resolved: ${outcome}`);
      } finally {
        runtime.restoreNativeTransport();
        await service.stop();
        await serviceExit;
      }
    },
    { interruptibleNativeProxy: true },
  );
});

test("RPC provider shutdown finishes when the broker drain acknowledgement is lost", async () => {
  await withTrellisRuntime(
    async (runtime) => {
      const contract = participants.EchoProvider.participant;
      const identity = await runtime.registerService({
        name: "drain-provider",
        contract,
      });
      const service = await TrellisService.connect({
        trellisUrl: runtime.trellisUrl,
        participant: contract,
        seed: identity.seed,
      }).orThrow();
      const exit = service.wait();
      const gate = runtime.nativeTransportGate();
      let hold: ReturnType<typeof gate.holdNextPong> | undefined;
      try {
        await service.handleEcho(({ input }) => Result.ok(input));
        await service.ready;
        const connection = gate
          .connections()
          .find(
            (c) =>
              !c.closed &&
              c.subs.some(
                (s) =>
                  s.subject === apis.runtime.API.actions["rpc:Echo"].subject,
              ),
          );
        assert(connection);
        hold = gate.holdNextPong(connection.id);
        const stopped = service.stop();
        await deadline(hold.held, 5_000);
        // Finishing before the service's 25s shutdown limit proves intake
        // released its generation without waiting for the missing PONG.
        await deadline(Promise.all([stopped, exit]), 10_000);
      } finally {
        await hold?.release();
        await service.stop();
        await exit;
      }
    },
    { interruptibleNativeProxy: true },
  );
});
