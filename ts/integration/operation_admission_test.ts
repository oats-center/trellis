import { TrellisService } from "@oatscenter/trellis/service";
import assert from "node:assert/strict";
import { test } from "node:test";

import {
  apps,
  participants,
} from "../../integration/fixtures/runtime/packages/runtime-trellis/index.js";
import { withTrellisRuntime } from "./_support/runtime.ts";
import { newId } from "@oatscenter/trellis";

test("concurrent admission preserves cancellation, frozen input and creator", async () => {
  await withTrellisRuntime(async (runtime) => {
    const identity = await runtime.registerService({
      name: "atomic-admission",
      contract: participants.Provider.participant,
    });
    const replica = await runtime.services.createInstance({
      name: "atomic-admission-replica",
      contract: participants.Provider.participant,
    });
    const services = await Promise.all(
      [identity, replica].map((instance) =>
        TrellisService.connect({
          trellisUrl: runtime.trellisUrl,
          participant: participants.Provider.participant,
          name: "atomic-admission",
          seed: instance.seed,
        }).orThrow(),
      ),
    );
    const client = await runtime.connectClient({
      name: "atomic-admission-caller",
      contract: apps.Caller.request,
    });
    const foreignIdentity = await runtime.registerService({
      name: "atomic-admission-foreign-caller",
      deployment: "foreign-caller",
      contract: participants.OperationCaller.participant,
    });
    const foreign = await TrellisService.connect({
      trellisUrl: runtime.trellisUrl,
      participant: participants.OperationCaller.participant,
      name: "atomic-admission-foreign-caller",
      seed: foreignIdentity.seed,
    }).orThrow();
    let businessExecutions = 0;
    let expectedInput = "";
    let creator: string | undefined;
    let cleanupEntered = Promise.withResolvers<void>();
    let releaseCleanup = Promise.withResolvers<void>();
    for (const service of services) {
      await service.handleWork(async ({ input, caller, signal }) => {
        assert.deepEqual(input.value, expectedInput);
        assert(caller.type === "verified");
        const identity = `${caller.principalId}:${JSON.stringify(caller.binding)}`;
        creator ??= identity;
        assert.deepEqual(identity, creator);
        if (!signal.aborted) {
          businessExecutions++;
          await new Promise<void>((resolve) => {
            signal.addEventListener("abort", () => resolve(), { once: true });
          });
        }
        cleanupEntered.resolve();
        await releaseCleanup.promise;
      });
    }
    await services[0].handleUpload(async ({ input, signal, transfer, op }) => {
      if (signal.aborted) return;
      if (!transfer) throw new Error("ordinary upload requires a transfer");
      const body = await transfer.stream().orThrow();
      const store = await services[0].store.files.open().orThrow();
      await store.put(input.value, body).orThrow();
      return await op.complete(input).orThrow();
    });
    try {
      for (let round = 0; round < 4; round++) {
        const invocationId = newId("operation");
        expectedInput = `frozen-${invocationId}`;
        businessExecutions = 0;
        cleanupEntered = Promise.withResolvers<void>();
        releaseCleanup = Promise.withResolvers<void>();
        const admissions = await Promise.all(
          Array.from({ length: 12 }, (_, index) =>
            client
              .work({ value: expectedInput })
              .start(undefined, {
                invocationId,
                cancellationRequested: (index + round) % 3 === 0,
              })
              .orThrow(),
          ),
        );
        const operation = admissions[0];
        for (const admission of admissions) {
          assert.deepEqual(admission.id, invocationId);
        }
        await cleanupEntered.promise;
        assert(businessExecutions <= 1);
        assert.deepEqual((await operation.get().orThrow()).state, "pending");
        const conflicting = await Promise.all([
          client.work({ value: "different-input" }).start(undefined, {
            invocationId,
            cancellationRequested: true,
          }),
          foreign.work({ value: expectedInput }).start(undefined, {
            invocationId,
            cancellationRequested: true,
          }),
        ]);
        for (const conflict of conflicting) assert(conflict.isErr());
        await client
          .work({ value: expectedInput })
          .start(undefined, {
            invocationId,
          })
          .orThrow();
        releaseCleanup.resolve();
        const terminal = await operation.wait().orThrow();
        assert.deepEqual(terminal.state, "cancelled");
        for (const admission of admissions) {
          assert.deepEqual(await admission.get().orThrow(), terminal);
        }
        assert(businessExecutions <= 1);
      }
      const contestedId = newId("operation");
      expectedInput = `contested-${contestedId}`;
      businessExecutions = 0;
      creator = undefined;
      cleanupEntered = Promise.withResolvers<void>();
      releaseCleanup = Promise.withResolvers<void>();
      const contested = await Promise.all([
        client.work({ value: expectedInput }).start(undefined, {
          invocationId: contestedId,
          cancellationRequested: true,
        }),
        foreign.work({ value: expectedInput }).start(undefined, {
          invocationId: contestedId,
          cancellationRequested: true,
        }),
      ]);
      const winners = contested.filter((outcome) => outcome.isOk());
      assert.deepEqual(winners.length, 1);
      const winner = winners[0];
      assert(winner.isOk());
      await cleanupEntered.promise;
      assert.deepEqual(businessExecutions, 0);
      releaseCleanup.resolve();
      assert.deepEqual(
        (await winner.orThrow().wait().orThrow()).state,
        "cancelled",
      );
      const bytes = Uint8Array.from(
        { length: 131073 },
        (_, index) => index % 251,
      );
      const upload = await client
        .upload({ value: "admission-upload" })
        .transfer(bytes)
        .start()
        .orThrow();
      const uploaded = await upload.wait().orThrow();
      assert.deepEqual(uploaded.terminal.state, "completed");
      assert.deepEqual(uploaded.terminal.output, { value: "admission-upload" });
      assert.deepEqual(uploaded.transferred.size, bytes.length);
      const stored = await services[0].store.files
        .waitFor("admission-upload")
        .orThrow();
      assert.deepEqual(await stored.bytes().orThrow(), bytes);
    } finally {
      releaseCleanup.resolve();
      await client.connection.close();
      await foreign.stop();
      await foreign.wait();
      await Promise.all(services.map((service) => service.stop()));
      await Promise.all(services.map((service) => service.wait()));
    }
  });
});
