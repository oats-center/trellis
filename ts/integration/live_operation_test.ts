import {
  TransportError,
  UnexpectedError,
  ValidationError,
} from "@oatscenter/trellis";
import { TrellisService } from "@oatscenter/trellis/service";
import assert from "node:assert/strict";
import { test } from "node:test";

import {
  apis,
  apps,
  participants,
} from "../../integration/fixtures/runtime/packages/runtime-trellis/index.js";
import { withTrellisRuntime } from "./_support/runtime.ts";

const UPDATES = 129;
const BATCH = 16;
const TWO_HEARTBEATS_MS = 21_000;

test("V3 Operation observation delivers typed updates then terminal", async () => {
  await withTrellisRuntime(async (runtime) => {
    const identity = await runtime.registerService({
      name: "v3-operation-provider",
      contract: participants.Provider.participant,
    });
    const service = await TrellisService.connect({
      trellisUrl: runtime.trellisUrl,
      participant: participants.Provider.participant,
      seed: identity.seed,
    }).orThrow();
    let executions = 0;
    await service.handleWork(async ({ input, op }) => {
      executions += 1;
      await op.started().orThrow();
      let emitted = 0;
      while (emitted < UPDATES) {
        // Each application acknowledgement releases at most one 16-update
        // batch, so the observer is active before any transient update flows.
        const accepted = await op.nextSignal("Continue").orThrow();
        if (emitted === 0) {
          await op
            .progress({
              value: "checkpoint",
              nested: { count: 7n, payload: new Uint8Array([7, 8, 9]) },
            })
            .orThrow();
        }
        const batch = Math.min(BATCH, UPDATES - emitted);
        for (let index = 0; index < batch; index += 1) {
          emitted += 1;
          await op
            .emitUpdate({
              value: `u${emitted}`,
              nested: {
                count: BigInt(emitted),
                payload: new Uint8Array([1, 2, emitted % 251]),
              },
            })
            .orThrow();
        }
        await op.acknowledgeSignal(accepted.sequence).orThrow();
      }
      // Stay nonterminal across two fresh observer heartbeat exchanges, then
      // complete through the ordinary operation lifecycle.
      const finish = await op.nextSignal("Continue").orThrow();
      await op.acknowledgeSignal(finish.sequence).orThrow();
      await new Promise((resolve) => setTimeout(resolve, TWO_HEARTBEATS_MS));
      return await op.complete({ value: `done:${input.value}` }).orThrow();
    });
    const serviceExit = service.wait();
    const caller = await runtime.connectClient({
      name: "v3-operation-caller",
      contract: apps.Caller.request,
    });
    try {
      const handle = await caller.work({ value: "observe" }).start().orThrow();
      const subscription = await handle.live({ updates: true }).orThrow();
      const updates: string[] = [];
      let initialSnapshotObserved = false;
      let checkpointObserved = false;
      let terminalState: string | undefined;
      let terminalOutput: string | undefined;
      let observationEnded = false;
      let observationError: unknown;
      const pump = (async () => {
        for await (const event of subscription as AsyncIterable<{
          type: string;
          update?: { value: string };
          progress?: {
            value: string;
            nested: { count: bigint; payload: Uint8Array };
          };
          snapshot?: {
            id: string;
            revision: number;
            state: string;
            output?: { value: string };
            error?: { type: string; message: string };
          };
        }>) {
          if (event.snapshot !== undefined) initialSnapshotObserved = true;
          if (event.type === "update") {
            updates.push(event.update?.value ?? "");
          } else if (event.type === "progress") {
            assert.deepEqual(event.progress, {
              value: "checkpoint",
              nested: { count: 7n, payload: new Uint8Array([7, 8, 9]) },
            });
            checkpointObserved = true;
          } else if (event.type === "completed") {
            terminalState = event.snapshot?.state;
            terminalOutput = event.snapshot?.output?.value;
            // Do not break: let the normal transport END complete the stream.
          } else if (event.type === "failed" || event.type === "cancelled") {
            throw new Error(
              `operation ended ${event.type}: ${JSON.stringify({
                id: event.snapshot?.id,
                revision: event.snapshot?.revision,
                state: event.snapshot?.state,
                error:
                  event.snapshot?.error === undefined
                    ? undefined
                    : {
                        type: event.snapshot.error.type,
                        message: event.snapshot.error.message,
                      },
              })}`,
            );
          }
        }
      })();
      void pump.then(
        () => {
          observationEnded = true;
        },
        (cause: unknown) => {
          observationEnded = true;
          observationError = cause;
        },
      );
      // Opening returns a prepared, demand-activated observation. The initial
      // snapshot proves both backend subscriptions are installed before the
      // handler is allowed to publish transient updates.
      await runtime.waitFor(() => {
        if (observationError !== undefined) throw observationError;
        return initialSnapshotObserved;
      });
      const batches = Math.ceil(UPDATES / BATCH);
      for (let index = 0; index < batches; index += 1) {
        await handle.signal("Continue", { value: "continue" }).orThrow();
        const expected = Math.min((index + 1) * BATCH, UPDATES);
        try {
          await runtime.waitFor(
            () => {
              if (observationError !== undefined) throw observationError;
              if (observationEnded && updates.length < expected) {
                throw new Error(
                  "observation ended before the acknowledged batch",
                );
              }
              return updates.length >= expected;
            },
            { timeoutMs: 30_000 },
          );
        } catch (cause) {
          throw new Error(
            `batch ${index + 1}: received ${updates.length}/${expected} updates; ended=${observationEnded}; checkpoint=${checkpointObserved}`,
            { cause },
          );
        }
        if (index === 0) {
          await runtime.waitFor(() => checkpointObserved);
        }
      }
      await handle.signal("Continue", { value: "continue" }).orThrow();
      await pump;

      assert.deepEqual(updates.length, UPDATES, "every typed update delivered");
      for (let index = 0; index < UPDATES; index += 1) {
        assert.deepEqual(
          updates[index],
          `u${index + 1}`,
          "updates stay ordered",
        );
      }
      assert.deepEqual(
        terminalState,
        "completed",
        "terminal business snapshot",
      );
      assert.deepEqual(
        terminalOutput,
        "done:observe",
        "terminal business output",
      );
      const outcome = await subscription.closed;
      assert.deepEqual(
        outcome.reason,
        "complete",
        "the subscription completes with a normal transport END",
      );
      assert.deepEqual(
        executions,
        1,
        "one business execution, no observer restart",
      );
    } finally {
      await caller.connection.close();
      await service.stop();
      await serviceExit;
    }
  });
});

test("an operation watch is fenced by its connection close", async () => {
  await withTrellisRuntime(async (runtime) => {
    const identity = await runtime.registerService({
      name: "v3-operation-owner-provider",
      contract: participants.Provider.participant,
    });
    const service = await TrellisService.connect({
      trellisUrl: runtime.trellisUrl,
      participant: participants.Provider.participant,
      seed: identity.seed,
    }).orThrow();
    await service.handleWork(async ({ op }) => {
      await op.started().orThrow();
      // Stay nonterminal until the owning caller stops.
      for (;;) {
        const accepted = await op.nextSignal("Continue").orThrow();
        await op.acknowledgeSignal(accepted.sequence).orThrow();
      }
    });
    const serviceExit = service.wait().then(
      () => ({ kind: "stopped" as const }),
      (error: unknown) => ({ kind: "failed" as const, error }),
    );
    let caller:
      | Awaited<
          ReturnType<typeof runtime.connectClient<typeof apps.Caller.request>>
        >
      | undefined;
    const failures: unknown[] = [];
    try {
      caller = await runtime.connectClient({
        name: "v3-operation-owner-caller",
        contract: apps.Caller.request,
      });
      const handle = await caller
        .work({ value: "ownership" })
        .start()
        .orThrow();
      const subscription = await handle.live({ updates: true }).orThrow();
      const iterator = subscription[Symbol.asyncIterator]();
      await iterator.next();
      // Attach the rejection handler before closing so the test never creates
      // its own unhandled rejection; an unowned close still shows as `threw`.
      const settled = iterator.next().then(
        (result) => ({ kind: "ended" as const, done: result.done === true }),
        (error: unknown) => ({ kind: "threw" as const, error }),
      );
      await caller.connection.close();
      assert.deepEqual(
        await settled,
        { kind: "ended", done: true },
        "closing the transport must end an owned operation watch",
      );
      assert.deepEqual(
        (await subscription.closed).reason,
        "cancelled",
        "the terminal outcome is the bounded local cancellation",
      );
    } catch (error) {
      failures.push(error);
    } finally {
      await caller?.connection.close().catch((error) => failures.push(error));
      await service.stop().catch((error) => failures.push(error));
      const exit = await serviceExit;
      if (exit.kind === "failed") failures.push(exit.error);
    }
    if (failures.length === 1) throw failures[0];
    if (failures.length > 1) {
      throw new AggregateError(
        failures,
        "Operation watch body or cleanup failed",
      );
    }
  });
});

test("start observationSignal detaches observation without cancelling durable operation", async () => {
  await withTrellisRuntime(async (runtime) => {
    const identity = await runtime.registerService({
      name: "v3-operation-detach-provider",
      contract: participants.Provider.participant,
    });
    const service = await TrellisService.connect({
      trellisUrl: runtime.trellisUrl,
      participant: participants.Provider.participant,
      seed: identity.seed,
    }).orThrow();
    await service.handleWork(async ({ input, op }) => {
      await op.started().orThrow();
      await op
        .progress({
          value: "running",
          nested: { count: 1n, payload: new Uint8Array([1]) },
        })
        .orThrow();
      const accepted = await op.nextSignal("Continue").orThrow();
      await op.acknowledgeSignal(accepted.sequence).orThrow();
      return await op.complete({ value: `done:${input.value}` }).orThrow();
    });
    const serviceExit = service.wait();
    const caller = await runtime.connectClient({
      name: "v3-operation-detach-caller",
      contract: apps.Caller.request,
    });
    try {
      const obsController = new AbortController();
      const handle = await caller
        .work({ value: "detach" })
        .onProgress(() => {
          obsController.abort();
        })
        .start(undefined, { observationSignal: obsController.signal })
        .orThrow();
      const outcome = await handle.observationClosed;
      assert.equal(outcome?.reason, "cancelled");

      await handle.signal("Continue", { value: "go" }).orThrow();
      const snapshot = await handle.wait().orThrow();
      assert.equal(snapshot.state, "completed");
      assert.deepEqual(snapshot.output, { value: "done:detach" });
    } finally {
      await caller.connection.close();
      await service.stop();
      await serviceExit;
    }
  });
});

test("cancel({ signal }) aborts waiting with TransportError while cancellation finishes", async () => {
  await withTrellisRuntime(async (runtime) => {
    const identity = await runtime.registerService({
      name: "v3-operation-cancel-abort-provider",
      contract: participants.Provider.participant,
    });
    const service = await TrellisService.connect({
      trellisUrl: runtime.trellisUrl,
      participant: participants.Provider.participant,
      seed: identity.seed,
    }).orThrow();
    const cancelStarted = Promise.withResolvers<void>();
    const releaseCleanup = Promise.withResolvers<void>();
    await service.handleWork(async ({ op }) => {
      await op.started().orThrow();
      await op.cancel().orThrow();
      cancelStarted.resolve();
      await releaseCleanup.promise;
    });
    const serviceExit = service.wait();
    const caller = await runtime.connectClient({
      name: "v3-operation-cancel-abort-caller",
      contract: apps.Caller.request,
    });
    try {
      const handle = await caller
        .work({ value: "cancel-abort" })
        .start()
        .orThrow();
      const cancelController = new AbortController();
      const cancelPromise = handle.cancel({ signal: cancelController.signal });
      await cancelStarted.promise;
      cancelController.abort();

      const cancelResult = await cancelPromise;
      assert(cancelResult.isErr());
      assert(cancelResult.error instanceof TransportError);
      assert.equal(cancelResult.error.code, "trellis.operation.cancel_aborted");

      releaseCleanup.resolve();
      const terminal = await handle.wait().orThrow();
      assert.equal(terminal.state, "cancelled");
    } finally {
      releaseCleanup.resolve();
      await caller.connection.close();
      await service.stop();
      await serviceExit;
    }
  });
});

test("synchronous encode throws return UnexpectedError and invalid event prepare returns ValidationError", async () => {
  await withTrellisRuntime(async (runtime) => {
    const identity = await runtime.registerService({
      name: "v3-operation-encode-provider",
      contract: participants.Provider.participant,
    });
    const service = await TrellisService.connect({
      trellisUrl: runtime.trellisUrl,
      participant: participants.Provider.participant,
      seed: identity.seed,
    }).orThrow();
    await service.handleWork(async ({ op }) => {
      await op.started().orThrow();
      const accepted = await op.nextSignal("Continue").orThrow();
      await op.acknowledgeSignal(accepted.sequence).orThrow();
      return await op.complete({ value: "ok" }).orThrow();
    });
    const serviceExit = service.wait();
    const caller = await runtime.connectClient({
      name: "v3-operation-encode-caller",
      contract: apps.Caller.request,
    });
    try {
      const throwingInput = {
        get value(): string {
          throw new Error("encode boom");
        },
      };
      const startResult = await caller.work(throwingInput).start();
      assert(startResult.isErr());
      assert(startResult.error instanceof UnexpectedError);

      const handle = await caller.work({ value: "live" }).start().orThrow();
      const signalResult = await handle.signal("Continue", throwingInput);
      assert(signalResult.isErr());
      assert(signalResult.error instanceof UnexpectedError);

      await handle.signal("Continue", { value: "finish" }).orThrow();
      const terminal = await handle.wait().orThrow();
      assert.equal(terminal.state, "completed");

      const prepared = caller.publishChanged.prepare(
        JSON.parse('{"value":123}'),
      );
      assert(prepared.isErr());
      assert(prepared.error instanceof ValidationError);
    } finally {
      await caller.connection.close();
      await service.stop();
      await serviceExit;
    }
  });
});

test("FailedOperationEvent decodes declared domain errors into their generated class", async () => {
  await withTrellisRuntime(async (runtime) => {
    const identity = await runtime.registerService({
      name: "finite-op-error-provider",
      contract: participants.FiniteProvider.participant,
    });
    const service = await TrellisService.connect({
      trellisUrl: runtime.trellisUrl,
      participant: participants.FiniteProvider.participant,
      seed: identity.seed,
    }).orThrow();
    await service.handleHoldDeclaredOp(async ({ op }) => {
      await op.started().orThrow();
      return await op
        .fail(new apis.finite.Rejected({ value: "boom" }))
        .orThrow();
    });
    const serviceExit = service.wait();
    const caller = await runtime.connectClient({
      name: "finite-op-error-caller",
      contract: apps.FiniteCallerAgent.request,
    });
    try {
      let callbackError: unknown;
      const handle = await caller
        .holdDeclaredOp({ value: "trigger" })
        .onFailed((ev) => {
          callbackError = ev.error;
        })
        .start()
        .orThrow();
      const terminal = await handle.wait().orThrow();
      assert.equal(terminal.state, "failed");
      await handle.observationClosed;
      assert(
        callbackError instanceof apis.finite.Rejected,
        `expected Rejected in onFailed, got ${String(callbackError)}`,
      );
      assert.equal(callbackError.payload.value, "boom");

      let liveError: unknown;
      const sub = await handle.live().orThrow();
      try {
        for await (const ev of sub) {
          if (ev.type === "failed") {
            liveError = ev.error;
          }
        }
      } finally {
        await sub[Symbol.asyncDispose]();
      }
      assert(
        liveError instanceof apis.finite.Rejected,
        `expected Rejected in live(), got ${String(liveError)}`,
      );
      assert.equal(liveError.payload.value, "boom");
    } finally {
      await caller.connection.close();
      await service.stop();
      await serviceExit;
    }
  });
});
