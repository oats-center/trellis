import assert from "node:assert/strict";
import { createInterface } from "node:readline";
import { test } from "node:test";
import { TrellisService } from "@oatscenter/trellis/service";
import { participants } from "../../integration/fixtures/runtime/packages/runtime-trellis/index.js";
import { spawnTracked } from "./_support/process.ts";
import { rustFixtureArgv, withTrellisRuntime } from "./_support/runtime.ts";

test("broadcast isolates publishers and verifies the route before accepting a sequence", async () => {
  await withTrellisRuntime(async (runtime) => {
    const broker = await runtime.connectNats();
    const captured: { subject: string; data: Uint8Array }[] = [];
    const cleanup: (() => Promise<void>)[] = [];
    const source = async (name: string) => {
      const participant = participants.PositionSource.participant;
      const { seed } = await runtime.registerService({
        name,
        contract: participant,
      });
      const service = await TrellisService.connect({
        trellisUrl: runtime.trellisUrl,
        participant,
        seed,
      }).orThrow();
      cleanup.push(async () => {
        await service.stop();
      });
      return service;
    };
    try {
      const a = await source("sender-a");
      const b = await source("sender-b");
      const participant = participants.PositionDisplay.participant;
      const { seed } = await runtime.registerService({
        name: "display",
        contract: participant,
      });
      const display = await TrellisService.connect({
        trellisUrl: runtime.trellisUrl,
        participant,
        seed,
      }).orThrow();
      cleanup.push(async () => {
        await display.stop();
      });
      broker.subscribe("broadcast.v1.*.Position.*", {
        callback(error, msg) {
          assert.ifError(error);
          captured.push({ subject: msg.subject, data: msg.data.slice() });
        },
      });
      await broker.flush();
      await a.publishPosition({ site: "a", value: "before" }).orThrow();
      await b.publishPosition({ site: "b", value: "before" }).orThrow();
      await runtime.waitFor(() => captured.length === 2);
      const [first, second] = captured;
      assert.notEqual(first.subject, second.subject);
      const seen: string[] = [];
      await display
        .onPosition(({ event }) => {
          seen.push(event.value);
        })
        .orThrow();
      // The new reader has no watermark. A copied signature must fail even
      // though both subjects belong to authorized publishers of this action.
      broker.publish(second.subject, first.data);
      const corrupt = first.data.slice();
      corrupt[corrupt.length - 3] ^= 1;
      broker.publish(first.subject, corrupt);
      await broker.flush();
      // A burst must leave room for Node to service I/O before the last
      // publish completes, even when the caller queues every send at once.
      let serviced = false;
      setImmediate(() => {
        serviced = true;
      });
      const values = Array.from({ length: 32 }, (_, i) => String(i));
      await Promise.all(
        values.map((value) =>
          a.publishPosition({ site: "a", value }).orThrow(),
        ),
      );
      assert.ok(serviced, "publication starved the event loop");
      await runtime.waitFor(
        () =>
          seen.includes(values.at(-1)!) &&
          captured.length === values.length + 4,
      );
      const last = captured.at(-1)!;
      broker.publish(last.subject, last.data);
      await broker.flush();
      await b.publishPosition({ site: "b", value: "done" }).orThrow();
      await runtime.waitFor(() => seen.includes("done"));
      assert.deepEqual(seen, [...values, "done"]);
    } finally {
      await broker.close();
      await Promise.all(cleanup.map((stop) => stop()));
    }
  });
});

test("stalled Rust and Node Broadcast readers bound both backlog and bytes without slowing a sibling", async () => {
  await withTrellisRuntime(async (runtime) => {
    const publisher = participants.PositionSource.participant;
    const display = participants.PositionDisplay.participant;
    const source = await runtime.registerService({
      name: "source",
      contract: publisher,
    });
    const node = await runtime.registerService({
      name: "wall",
      contract: display,
    });
    const native = await runtime.registerService({
      name: "desk",
      contract: display,
    });
    await using cleanup = new AsyncDisposableStack();
    const sender = await TrellisService.connect({
      participant: publisher,
      seed: source.seed,
      trellisUrl: runtime.trellisUrl,
    }).orThrow();
    cleanup.defer(async () => {
      await sender.stop();
    });
    const receiver = await TrellisService.connect({
      participant: display,
      seed: node.seed,
      trellisUrl: runtime.trellisUrl,
    }).orThrow();
    cleanup.defer(async () => {
      await receiver.stop();
    });
    const [bin, ...args] = rustFixtureArgv("events");
    const child = spawnTracked(bin, args, {
      env: {
        ...process.env,
        TRELLIS_URL: runtime.trellisUrl,
        TRELLIS_CA_CERTIFICATE: runtime.caCertificatePath,
        TRELLIS_IDENTITY_SEED: native.seed,
        BROADCAST_READERS: "true",
      },
    });
    cleanup.defer(async () => {
      child.kill();
      await child.exited;
    });
    child.stderr.pipe(process.stderr, { end: false });
    const nativeFast: string[] = [],
      nativeSlow: string[] = [];
    let ready = false;
    createInterface({ input: child.stdout }).on("line", (line) => {
      if (line === "readers-ready") ready = true;
      if (line.startsWith("fast ")) nativeFast.push(line.slice(5));
      if (line.startsWith("slow ")) nativeSlow.push(line.slice(5));
    });
    const fast: string[] = [],
      slow: string[] = [];
    let gate = Promise.withResolvers<void>();
    cleanup.defer(() => gate.resolve());
    await receiver
      .onPosition(async ({ event }) => {
        slow.push(event.site);
        if (event.site === "hold") await gate.promise;
      })
      .orThrow();
    await receiver
      .onPosition(({ event }) => {
        fast.push(event.site);
      })
      .orThrow();
    const publish = (site: string, value = "reading") =>
      sender.publishPosition({ site, value }).orThrow();
    await runtime.waitFor(() => ready);
    for (const [count, bytes, kept] of [
      [80, 16, 64],
      [3, 3 * 1024 * 1024, 2],
    ]) {
      slow.length = fast.length = nativeSlow.length = nativeFast.length = 0;
      gate = Promise.withResolvers<void>();
      await publish("hold");
      await runtime.waitFor(
        () =>
          slow.includes("hold") &&
          nativeSlow.includes("hold") &&
          fast.includes("hold") &&
          nativeFast.includes("hold"),
      );
      const expected = Array.from({ length: count }, (_, i) => String(i));
      const value = "x".repeat(bytes);
      for (const site of expected) {
        await publish(site, value);
        if (bytes > 1024 || Number(site) % 16 === 15)
          await runtime.waitFor(
            () => fast.includes(site) && nativeFast.includes(site),
          );
      }
      await publish("release", value);
      await runtime.waitFor(
        () => fast.includes("release") && nativeFast.includes("release"),
      );
      gate.resolve();
      await runtime.waitFor(
        () => slow.includes("0") && nativeSlow.includes("0"),
      );
      await publish("end");
      await runtime.waitFor(() =>
        [slow, fast, nativeSlow, nativeFast].every((items) =>
          items.includes("end"),
        ),
      );
      assert.deepEqual(fast, ["hold", ...expected, "release", "end"]);
      assert.deepEqual(nativeFast, fast);
      assert.deepEqual(slow, ["hold", ...expected.slice(0, kept), "end"]);
      assert.deepEqual(nativeSlow, slow);
    }
    assert.equal((await child.exited).code, 0);
  });
});
