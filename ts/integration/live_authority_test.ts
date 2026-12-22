/**
 * Real-boundary live authority acceptance.
 *
 * Exercises continued observed authority against an actual runtime: a quiet
 * active observation must end when its caller authority is revoked, without
 * waiting for another domain frame, and the provider source must settle.
 */

import { deadline } from "@nats-io/nats-core";
import { TrellisService } from "@oatscenter/trellis/service";
import assert from "node:assert/strict";
import { test } from "node:test";
import { codecs } from "@oatscenter/trellis/generated";
import { adminParticipant } from "../packages/trellis-testkit/src/admin/methods.ts";

import {
  apps,
  participants,
} from "../../integration/fixtures/runtime/packages/runtime-trellis/index.js";
import { repoTrellisSource, withTrellisRuntime } from "./_support/runtime.ts";
import { newId } from "@oatscenter/trellis";

/** Built server binary supplied by the live test harness. */

test("G02/T14 revoking the caller fences quiet and partially read live observations", async () => {
  await withTrellisRuntime(
    async (runtime) => {
      const admin = await runtime.connectClient({
        name: "live-authority-admin",
        contract: adminParticipant,
      });
      let starts = 0;
      let cleanups = 0;

      const identity = await runtime.registerService({
        name: "live-authority",
        contract: participants.Provider.participant,
      });
      const service = await TrellisService.connect({
        trellisUrl: runtime.trellisUrl,
        participant: participants.Provider.participant,
        name: "live-authority",
        seed: identity.seed,
      }).orThrow();
      const serviceExit = service.wait().catch((error: unknown) => error);
      // Both sources go quiet, one with unread values in a signed group.
      await service.handleWatch(async ({ emit, emitReady, signal }) => {
        if (++starts === 1) await emit({ value: "quiet-session" }).orThrow();
        else
          await emitReady(
            ["first", "second", "third", "fourth"].map((value) => ({ value })),
          ).orThrow();
        if (!signal.aborted)
          await new Promise<void>((resolve) => {
            signal.addEventListener("abort", () => resolve(), { once: true });
          });
        cleanups += 1;
      });

      const client = await runtime.connectClient({
        name: "live-authority-caller",
        contract: apps.Caller.request,
      });
      try {
        const handle = await client.runtimeWatch({}).orThrow();
        assert.deepEqual((await handle.next()).value, {
          value: "quiet-session",
        });
        const partial = await client.runtimeWatch({}).orThrow();
        assert.deepEqual((await partial.next()).value, { value: "first" });
        assert.deepEqual((await partial.next()).value, { value: "second" });

        const session = client.ownAuthority.current;
        assert(session?.loginSessionId);
        const revoke = {
          loginSessionId: codecs.ulid.decode(session.loginSessionId),
          idempotencyKey: newId("idempotencyKey"),
        };
        await admin.sessionsRevoke(revoke).orThrow();

        // Both must close without another poll. No verified, buffered
        // reading may be handed to the application after revocation.
        const ends = await deadline(
          Promise.all([handle.closed, partial.closed]),
          20_000,
        );
        for (const end of ends) assert.notEqual(end.reason, "complete");
        const next = await partial.next().catch((error: unknown) => {
          assert(error instanceof Error);
          return { done: true };
        });
        assert(next.done);
        await runtime.waitFor(() => cleanups === 2, { timeoutMs: 15_000 });
      } finally {
        await client.connection.close();
        await service.stop();
        assert.deepEqual(await serviceExit, undefined);
      }
    },
    {
      trellis: { source: repoTrellisSource() },
    },
  );
});

test("an expired reader cannot resume inside a verified group before its timers run", async () => {
  await withTrellisRuntime(
    async (runtime) => {
      const contract = participants.Provider.participant;
      const identity = await runtime.registerService({
        name: "live-pause",
        contract,
      });
      const service = await TrellisService.connect({
        trellisUrl: runtime.trellisUrl,
        participant: contract,
        name: "live-pause",
        seed: identity.seed,
      }).orThrow();
      const exit = service.wait().catch((error: unknown) => error);
      try {
        await service.handleWatch(async ({ emitReady, signal }) => {
          await emitReady(
            ["first", "second", "third"].map((value) => ({ value })),
          ).orThrow();
          if (!signal.aborted)
            await new Promise<void>((resolve) =>
              signal.addEventListener("abort", () => resolve(), { once: true }),
            );
        });
        const client = await runtime.connectClient({
          name: "live-pause-caller",
          contract: apps.Caller.request,
        });
        try {
          const stream = await client.runtimeWatch({}).orThrow();
          assert.equal((await stream.next()).value?.value, "first");
          assert.equal((await stream.next()).value?.value, "second");
          // Simulate suspension of this reader's event loop until the actual
          // signed deadline. An async wait would let renewal and the pump run.
          const authority = client.ownAuthority.current;
          assert(authority);
          const remaining = authority.expiresAt * 1000 - Date.now();
          assert(remaining > 0 && remaining <= 31_000);
          Atomics.wait(
            new Int32Array(new SharedArrayBuffer(4)),
            0,
            0,
            remaining + 1,
          );
          await assert.rejects(stream.next(), {
            code: "authorization_expired",
          });
        } finally {
          await client.connection.close();
        }
      } finally {
        await service.stop();
        assert.equal(await exit, undefined);
      }
    },
    { authorization: { contextLifetimeSeconds: 30 } },
  );
});
