/**
 * Real-boundary live flow acceptance.
 *
 * Ordered handoff under a real consumption pause, bounded window pressure and
 * contiguous credit behaviour across an actual broker, provider and caller.
 */

import { deadline } from "@nats-io/nats-core";
import { latestBy } from "@oatscenter/trellis";
import { TrellisService } from "@oatscenter/trellis/service";
import assert from "node:assert/strict";
import { test } from "node:test";

import {
  apps,
  participants,
} from "../../integration/fixtures/runtime/packages/runtime-trellis/index.js";
import { liveVerifyServerProof } from "../packages/trellis/auth/message_digests.ts";
import { repoTrellisSource, withTrellisRuntime } from "./_support/runtime.ts";

/** Built server binary supplied by the live test harness. */

const runtimeOptions = {
  trellis: { source: repoTrellisSource() },
};

test("T03 a consumption pause fills the window and resumes in order", async () => {
  await withTrellisRuntime(async (runtime) => {
    // Alternate plain, escaped and multibyte values while earlier signed
    // frames are still queued. Each publication must retain its own bytes.
    const frames = Array.from({ length: 1_024 }, (_, i) => ({
      value: i % 2 ? `frame-${i + 1}` : `"測定"\n🌱 ${i + 1}`,
    }));
    let emitted = 0;
    const seen: unknown[] = [];
    let peak = 0;
    const identity = await runtime.registerService({
      name: `live-flow-${crypto.randomUUID()}`,
      contract: participants.Provider.participant,
    });
    const service = await TrellisService.connect({
      trellisUrl: runtime.trellisUrl,
      participant: participants.Provider.participant,
      name: `live-flow-${crypto.randomUUID()}`,
      seed: identity.seed,
    }).orThrow();
    const serviceExit = service.wait().catch((error: unknown) => error);
    await service.handleWatch(async ({ emitReady }) => {
      // Emit as fast as credit allows; the bounded window must apply
      // backpressure while the consumer is paused.
      for (let offset = 0; offset < frames.length; offset += 16) {
        const ready = frames.slice(offset, offset + 16);
        await emitReady(ready).orThrow();
        emitted += ready.length;
        peak = Math.max(peak, emitted - seen.length);
      }
    });

    const client = await runtime.connectClient({
      name: "live-flow-caller",
      contract: apps.Caller.request,
    });
    try {
      const handle = await client.runtimeWatch({}).orThrow();
      const iterator = handle[Symbol.asyncIterator]();
      // A paused reader allows a bounded initial burst. After it drains,
      // further frames must resume.
      const first = await iterator.next();
      assert(!first.done);
      seen.push(first.value);
      await runtime.waitFor(() => emitted >= 512, { timeoutMs: 10000 });
      const initial = emitted;
      assert(initial < frames.length);
      while (seen.length < initial) {
        const next = await iterator.next();
        assert(!next.done);
        seen.push(next.value);
      }
      await runtime.waitFor(() => emitted > initial, { timeoutMs: 10000 });
      for await (const item of handle) seen.push(item);

      assert(peak <= 512, `provider ran ${peak} frames ahead of the reader`);
      assert.deepEqual(seen, frames);
    } finally {
      await client.connection.close();
      await service.stop();
      assert.deepEqual(await serviceExit, undefined);
    }
  }, runtimeOptions);
});

test("ready batches carry every reading in order and stop when left", async () => {
  await withTrellisRuntime(async (runtime) => {
    const frames = Array.from({ length: 700 }, (_, i) => ({
      value: `reading ${i}`,
    }));
    const identity = await runtime.registerService({
      name: "batch-provider",
      contract: participants.Provider.participant,
    });
    const service = await TrellisService.connect({
      trellisUrl: runtime.trellisUrl,
      participant: participants.Provider.participant,
      name: "batch-provider",
      seed: identity.seed,
    }).orThrow();
    const serviceExit = service.wait().catch((error: unknown) => error);
    await service.handleWatch(async ({ emitReady }) => {
      await emitReady(frames).orThrow();
    });
    const client = await runtime.connectClient({
      name: "batch-caller",
      contract: apps.Caller.request,
    });
    try {
      const seen: unknown[] = [];
      let shared = 0;
      const whole = await client.runtimeWatch({}).orThrow();
      for await (const batch of whole.batches()) {
        assert(batch.length > 0);
        if (batch.length > 1) shared++;
        seen.push(...batch);
      }
      assert.deepEqual(seen, frames);
      assert(shared > 0, "ready readings arrive together");
      assert.equal((await whole.closed).reason, "complete");

      const left = await client.runtimeWatch({}).orThrow();
      for await (const batch of left.batches()) {
        assert.deepEqual(batch[0], frames[0]);
        break;
      }
      assert.equal((await left.closed).reason, "cancelled");
    } finally {
      await client.connection.close();
      await service.stop();
      assert.deepEqual(await serviceExit, undefined);
    }
  }, runtimeOptions);
});

test("T12 large bodies stay ordered under the bounded byte window", async () => {
  await withTrellisRuntime(async (runtime) => {
    const totalFrames = 24;
    // Each value is too large to share a proof. Sixteen would fit in 1 MiB
    // only without their proofs, so fifteen fit. This never hits the slot cap.
    const padding = "p".repeat(65_500);
    let emitted = 0;
    const identity = await runtime.registerService({
      name: `live-flow-${crypto.randomUUID()}`,
      contract: participants.Provider.participant,
    });
    const service = await TrellisService.connect({
      trellisUrl: runtime.trellisUrl,
      participant: participants.Provider.participant,
      name: `live-flow-${crypto.randomUUID()}`,
      seed: identity.seed,
    }).orThrow();
    const serviceExit = service.wait().catch((error: unknown) => error);
    await service.handleWatch(async ({ emitReady }) => {
      for (let frame = 1; frame <= totalFrames; frame += 4) {
        await emitReady(
          Array.from({ length: 4 }, (_, i) => ({
            value: `${padding}:${frame + i}`,
          })),
        ).orThrow();
        emitted += 4;
      }
    });

    const client = await runtime.connectClient({
      name: "live-flow-caller",
      contract: apps.Caller.request,
    });
    try {
      const handle = await client.runtimeWatch({}).orThrow();
      let seen = 0;
      for await (const item of handle) {
        assert.equal(item.value, `${padding}:${++seen}`);
        if (seen === 1 || seen === 5) {
          await runtime.waitFor(() => emitted >= seen + 15, {
            timeoutMs: 10_000,
          });
          assert.equal(emitted, seen + 15);
        }
      }
      assert.equal(seen, totalFrames);
    } finally {
      await client.connection.close();
      await service.stop();
      assert.deepEqual(await serviceExit, undefined);
    }
  }, runtimeOptions);
});

test("concurrent Watches reject forged and sibling DATA and the survivor continues", async () => {
  await withTrellisRuntime(async (runtime) => {
    const identity = await runtime.registerService({
      name: "proof-provider",
      contract: participants.Provider.participant,
    });
    const service = await TrellisService.connect({
      trellisUrl: runtime.trellisUrl,
      participant: participants.Provider.participant,
      seed: identity.seed,
    }).orThrow();
    const exit = service.wait().catch((error: unknown) => error);
    const release = Promise.withResolvers<void>();
    const finish = Promise.withResolvers<void>();
    let starts = 0;
    await service.handleWatch(async ({ emit, emitReady }) => {
      const stream = ++starts;
      await emit({ value: "start" }).orThrow();
      if (stream === 2) await deadline(release.promise, 10_000);
      await emitReady([
        { value: stream === 1 ? "old" : "fresh" },
        { value: "tail" },
      ]).orThrow();
      if (stream === 1) {
        await deadline(finish.promise, 15000);
        await emit({ value: "survivor" }).orThrow();
      }
    });
    const client = await runtime.connectClient({
      name: "proof-caller",
      contract: apps.Caller.request,
    });
    const nc = await runtime.connectNats();
    const keys = new Map<string, string>();
    const packets: Array<{ subject: string; bytes: Buffer }> = [];
    nc.subscribe("live.v1.data.>", {
      callback(error, msg) {
        if (error) throw error;
        const key = msg.headers?.get("session-key");
        if (key) keys.set(msg.subject, key);
        if (msg.data[0] === 0x44 || msg.data[0] === 0x47)
          packets.push({ subject: msg.subject, bytes: Buffer.from(msg.data) });
      },
    });
    try {
      await nc.flush();
      const first = await client.runtimeWatch({}).orThrow();
      const active = first[Symbol.asyncIterator]();
      assert.equal(
        (await deadline(active.next(), 10000)).value?.value,
        "start",
      );
      assert.equal((await deadline(active.next(), 10000)).value?.value, "old");
      assert.equal((await deadline(active.next(), 10000)).value?.value, "tail");
      const second = await client.runtimeWatch({}).orThrow();
      const it = second[Symbol.asyncIterator]();
      assert.equal((await deadline(it.next(), 10_000)).value?.value, "start");
      await runtime.waitFor(() => packets.length >= 3, { timeoutMs: 5000 });
      const [, old, current] = packets;
      assert.notEqual(old.subject, current.subject);
      assert.equal(current.bytes[0], 0x44, "the first reading travels alone");
      assert.equal(
        old.bytes[0],
        0x47,
        "exercise a shared proof across two readings",
      );
      // Check the captured proof directly. A replay alone would also
      // be dropped by the duplicate sequence check.
      const key = keys.get(old.subject);
      assert(key);
      const body = old.bytes.subarray(0, -96);
      const verify = (payload: Buffer) =>
        liveVerifyServerProof(
          old.bytes.subarray(-64).toString("base64url"),
          old.bytes.subarray(-96, -64).toString("base64url"),
          old.subject,
          payload,
          key,
        );
      await verify(body);
      for (const index of [0, 8, 9, 13, 14, body.length - 3]) {
        const altered = Buffer.from(body);
        altered[index] ^= 1;
        await assert.rejects(verify(altered));
      }
      nc.publish(old.subject, old.bytes);
      // "old" has exactly the next expected sequence and the same signing key.
      nc.publish(current.subject, old.bytes);
      const forged = Buffer.from(old.bytes);
      forged.writeBigUInt64BE(4096n, 1);
      nc.publish(old.subject, forged);
      nc.publish(current.subject, forged);
      nc.publish(current.subject, current.bytes.subarray(0, 12));
      nc.publish(current.subject, current.bytes);
      await nc.flush();
      release.resolve();
      assert.equal((await deadline(it.next(), 10_000)).value?.value, "fresh");
      assert.equal((await deadline(it.next(), 10_000)).value?.value, "tail");
      assert.equal((await deadline(it.next(), 10_000)).done, true);
      finish.resolve();
      assert.equal(
        (await deadline(active.next(), 10000)).value?.value,
        "survivor",
      );
      assert.equal((await deadline(active.next(), 10000)).done, true);
    } finally {
      finish.resolve();
      release.resolve();
      await client.connection.close();
      await service.stop();
      assert.equal(await exit, undefined);
    }
  });
});

test("quiet latest sources flush each pending key while best effort discards a blocked tail", async () => {
  await withTrellisRuntime(async (runtime) => {
    const identity = await runtime.registerService({
      name: "live-sampling",
      contract: participants.Provider.participant,
    });
    const service = await TrellisService.connect({
      trellisUrl: runtime.trellisUrl,
      participant: participants.Provider.participant,
      seed: identity.seed,
    }).orThrow();
    const exit = service.wait();
    const finished = Promise.withResolvers<void>();
    const idle = Promise.withResolvers<void>();
    const previewed = Promise.withResolvers<void>();
    const fleetRead = Promise.withResolvers<void>();
    try {
      // These bodies can exhaust the byte budget even with a modest frame limit.
      const padding = "x".repeat(130_000);
      await service.handleLatest(async ({ emit }) => {
        for (let i = 0; i < 40; i++)
          await emit({ value: padding + i }).orThrow();
        finished.resolve();
        await idle.promise;
      });
      await service.handlePreview(async ({ emit }) => {
        for (let i = 0; i < 40; i++)
          await emit({ value: padding + i }).orThrow();
        previewed.resolve();
      });
      // More independent keys than the window must pause the source,
      // never evict a parked vehicle. Keep the source open until all arrive.
      const parked = Array.from({ length: 40 }, (_, i) => String(i));
      const moving = ["__proto__", "", "田"];
      await service.handleFleet(async ({ emit }) => {
        function* snapshots() {
          for (const vehicle of parked) yield { vehicle, value: "parked" };
          for (let i = 0; i < 60; i++)
            yield { vehicle: moving[i % 3]!, value: padding + i };
        }
        for await (const fix of latestBy(
          snapshots(),
          3,
          (item) => item.vehicle,
        )) {
          await emit(fix).orThrow();
        }
        await deadline(fleetRead.promise, 15000);
      });
      const client = await runtime.connectClient({
        name: "sample-view",
        contract: apps.TransferCaller.request,
      });
      try {
        for (const method of ["latest", "preview"] as const) {
          const watch = await client[method]({}).orThrow();
          const reader = watch[Symbol.asyncIterator]();
          const first = await reader.next();
          let last = Number(first.value?.value.slice(padding.length));
          if (method === "preview") assert.equal(last, 0);
          else assert(last >= 0 && last < 39);
          await deadline(
            method === "latest" ? finished.promise : previewed.promise,
            10000,
          );
          let count = 1;
          for await (const { value } of watch) {
            const sample = Number(value.slice(padding.length));
            assert(sample > last);
            last = sample;
            count++;
            if (sample === 39) idle.resolve();
          }
          assert(count < 40);
          if (method === "latest") assert.equal(last, 39);
          else assert(last < 39);
        }
        const fleet = await client.fleet({}).orThrow();
        const fixes = new Map<string, string>();
        for await (const { vehicle, value } of fleet) {
          const previous = fixes.get(vehicle);
          if (previous !== undefined)
            assert(Number(value.slice(padding.length)) > Number(previous));
          fixes.set(
            vehicle,
            value === "parked" ? value : value.slice(padding.length),
          );
          if (
            fixes.size === parked.length + moving.length &&
            moving.every((key, i) => fixes.get(key) === String(57 + i))
          )
            fleetRead.resolve();
        }
        for (const vehicle of parked)
          assert.equal(fixes.get(vehicle), "parked");
        for (const [i, vehicle] of moving.entries())
          assert.equal(fixes.get(vehicle), String(57 + i));
      } finally {
        fleetRead.resolve();
        idle.resolve();
        await client.connection.close();
      }
    } finally {
      idle.resolve();
      await service.stop();
      await exit;
    }
  }, runtimeOptions);
});

test("losing every credit only delays an ordered reader until the next challenge", async () => {
  await withTrellisRuntime(
    async (runtime) => {
      // More than the 512-reading window, so delivery cannot finish
      // unless the provider learns the reader's cursors.
      const frames = Array.from({ length: 768 }, (_, i) => ({ value: `${i}` }));
      const identity = await runtime.registerService({
        name: `live-flow-${crypto.randomUUID()}`,
        contract: participants.Provider.participant,
      });
      const service = await TrellisService.connect({
        trellisUrl: runtime.trellisUrl,
        participant: participants.Provider.participant,
        name: `live-flow-${crypto.randomUUID()}`,
        seed: identity.seed,
      }).orThrow();
      const serviceExit = service.wait().catch((error: unknown) => error);
      await service.handleWatch(async ({ emitReady }) => {
        await emitReady(frames).orThrow();
      });
      // Credit is the only control sent without a reply subject. Discard it on
      // the wire as a network that loses the message would.
      const gate = runtime.nativeTransportGate();
      const forward = gate.onClientFrame.bind(gate);
      let lost = 0;
      gate.onClientFrame = (connection, op, raw) => {
        const held = forward(connection, op, raw);
        if (
          op.kind !== "pub" ||
          op.reply ||
          !op.subject.startsWith("live.v1.route.") ||
          !op.subject.includes(".observe.")
        )
          return held;
        lost++;
        return true;
      };
      const client = await runtime.connectClient({
        name: "live-flow-caller",
        contract: apps.Caller.request,
      });
      try {
        const seen: unknown[] = [];
        for await (const item of await client.runtimeWatch({}).orThrow())
          seen.push(item);
        assert.deepEqual(seen, frames);
        assert(lost > 0, "the reader sent credit that never arrived");
      } finally {
        gate.onClientFrame = forward;
        await client.connection.close();
        await service.stop();
        assert.deepEqual(await serviceExit, undefined);
      }
    },
    { ...runtimeOptions, interruptibleNativeProxy: true },
  );
});
