import assert from "node:assert/strict";
import { test } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { Result } from "@oatscenter/trellis";
import { TrellisService } from "@oatscenter/trellis/service";
import type { TrellisTestRuntime } from "@oatscenter/trellis-testkit";
import {
  apps,
  participants,
} from "../../integration/fixtures/runtime/packages/runtime-trellis/index.js";
import { withTrellisRuntime } from "./_support/runtime.ts";

/**
 * Wait, with nothing asking for the transport, until the client's reconnect
 * attempts on the native path are at least 3.5 s apart: the idle backoff has
 * reached its long steps and the next scheduled attempt is 8 s away. Returns
 * the gaps between the attempts it saw.
 */
async function awaitIdleBackoff(
  runtime: TrellisTestRuntime,
): Promise<number[]> {
  const gaps: number[] = [];
  let seen = runtime.nativeConnectionAttempts();
  let seenAt: number | undefined;
  const deadline = Date.now() + 30_000;
  while (Date.now() < deadline) {
    await delay(10);
    const attempts = runtime.nativeConnectionAttempts();
    if (attempts === seen) continue;
    const now = Date.now();
    if (seenAt !== undefined) gaps.push(now - seenAt);
    seen = attempts;
    seenAt = now;
    if ((gaps.at(-1) ?? 0) >= 3_500) return gaps;
  }
  throw new Error(`idle backoff never reached 4 s; gaps ${gaps.join(", ")}`);
}

test(
  "idle recovery probes a lost broker briefly, then waiting requests share retries during long backoff",
  { timeout: 120_000 },
  async () => {
    await withTrellisRuntime(
      async (runtime) => {
        await runtime.registerService({
          name: "recovery-demand-provider",
          contract: participants.Provider.participant,
        });
        const client = await runtime.connectClient({
          name: "recovery-demand",
          contract: apps.Caller.request,
          timeout: 3_000,
        });
        try {
          await client.state.saved.set({ value: "kept" }).orThrow();

          // Restart the broker and Trellis while the native path stays down,
          // so the outage outlasts the restart and the idle client climbs its
          // backoff without any request asking for the transport.
          runtime.interruptNativeTransport();
          await runtime.restart();
          const idleGaps = await awaitIdleBackoff(runtime);
          assert(
            idleGaps.length <= 15 && idleGaps.every((gap) => gap >= 200),
            `idle client flooded the broker: ${idleGaps.join(", ")}`,
          );

          // The broker is back and the next idle attempt is 8 s away. A
          // request with a 3 s timeout succeeds only because it asks for an
          // attempt right away.
          runtime.restoreNativeTransport();
          const stored = await client.state.saved.get().orThrow();
          assert.deepEqual(stored?.value, { value: "kept" });

          // A burst of requests during an outage retries about once per
          // second, not once per request and not on the idle schedule.
          runtime.interruptNativeTransport();
          const recoveryGaps = await awaitIdleBackoff(runtime);
          assert(
            recoveryGaps.some((gap) => gap < 800),
            `no subsecond attempt while idle: ${recoveryGaps.join(", ")}`,
          );
          const before = runtime.nativeConnectionAttempts();
          const burst = await Promise.all(
            Array.from({ length: 20 }, () => client.state.saved.get()),
          );
          const attempts = runtime.nativeConnectionAttempts() - before;
          assert(burst.every((result) => result.isErr()));
          assert(
            attempts >= 2 && attempts <= 4,
            `20 requests waiting 3 s made ${attempts} attempts`,
          );

          runtime.restoreNativeTransport();
          const recovered = await client.state.saved.get().orThrow();
          assert.deepEqual(recovered?.value, { value: "kept" });
        } finally {
          runtime.restoreNativeTransport();
          await client.connection.close();
        }
      },
      { interruptibleNativeProxy: true },
    );
  },
);

test(
  "a service's heartbeats follow the idle backoff through an outage",
  { timeout: 120_000 },
  async () => {
    await withTrellisRuntime(
      async (runtime) => {
        const identity = await runtime.registerService({
          name: "recovery-background-provider",
          contract: participants.Provider.participant,
        });
        const service = await TrellisService.connect({
          trellisUrl: runtime.trellisUrl,
          participant: participants.Provider.participant,
          seed: identity.seed,
        }).orThrow();
        await service.handleEcho(({ input }) => Result.ok(input));
        try {
          // A heartbeat falls due every 10 s and waits up to 30 s for a
          // connection, so through a long outage one is nearly always waiting.
          // Waiting heartbeats must not hold the service to once-a-second
          // attempts: once the backoff reaches its long steps it stays there.
          const sockets = runtime
            .nativeTransportGate()
            .connections()
            .filter((connection) => !connection.closed).length;
          assert(sockets > 0);
          runtime.interruptNativeTransport();
          // Intake and background sockets have independent jitter. Count every
          // accepted attempt, including simultaneous ones. Once each socket
          // is in long backoff, any 3.5 s window can contain at most one
          // attempt per socket, even with a heartbeat waiting.
          const started = performance.now();
          const attempts: number[] = [];
          let seen = runtime.nativeConnectionAttempts();
          while (performance.now() - started < 32_000) {
            await delay(10);
            const count = runtime.nativeConnectionAttempts();
            const elapsed = performance.now() - started;
            if (elapsed >= 16_000) {
              for (let i = seen; i < count; i++) attempts.push(elapsed);
            }
            seen = count;
          }
          assert(attempts.length >= sockets, "idle recovery stopped probing");
          for (let i = sockets; i < attempts.length; i++) {
            assert(
              attempts[i] - attempts[i - sockets] >= 3_500,
              `too many attempts for ${sockets} sockets during idle backoff: ${attempts.join(", ")}`,
            );
          }

          // The service recovers once the path is back and serves again.
          runtime.restoreNativeTransport();
          const client = await runtime.connectClient({
            name: "recovery-background-caller",
            contract: apps.Caller.request,
            timeout: 15_000,
          });
          try {
            // Its next attempt can be up to 8 s away.
            const echoed = await runtime.waitFor(async () => {
              const result = await client.echo({ value: "after" });
              return result.isOk() ? result.take() : undefined;
            });
            assert.deepEqual(echoed, { value: "after" });
          } finally {
            await client.connection.close();
          }
        } finally {
          runtime.restoreNativeTransport();
          await service.stop();
        }
      },
      { interruptibleNativeProxy: true },
    );
  },
);
