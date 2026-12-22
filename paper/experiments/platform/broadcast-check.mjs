// A privileged observer injects negative cases only in this disposable installation.
// All publishers and listeners use real contract grants and session proofs.
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { createInterface } from "node:readline";
import { jetstreamManager } from "@nats-io/jetstream";
import { newId } from "@oatscenter/trellis";
import { codecs } from "@oatscenter/trellis/generated";
import { participants } from "../../../integration/fixtures/runtime/packages/runtime-trellis/index.js";
import { withTrellisRuntime } from "../../../ts/integration/_support/runtime.ts";

import { TrellisService } from "@oatscenter/trellis/service";

await withTrellisRuntime(async (runtime) => {
  const services = [];
  const open = async (name, participant) => {
    const identity = await runtime.registerService({
      name,
      contract: participant,
    });
    const service = await TrellisService.connect({
      trellisUrl: runtime.trellisUrl,
      participant,
      seed: identity.seed,
    }).orThrow();
    const exit = service.wait().catch((error) => error);
    services.push({ service, exit });
    return { service, identity, exit };
  };
  const broker = await runtime.connectNats();
  const captured = [];
  const monitor = broker.subscribe("broadcast.v1.*.Position.*", {
    callback(error, msg) {
      if (error) throw error;
      captured.push({ subject: msg.subject, data: Buffer.from(msg.data) });
    },
  });
  await broker.flush();
  const children = [];
  const openNative = async (name) => {
    const id = await runtime.registerService({
      name,
      contract: participants.PositionDisplay.participant,
    });
    const child = spawn("target/release/survey-observers", ["reader"], {
      stdio: ["pipe", "pipe", "inherit"],
      env: {
        ...process.env,
        ORIGIN: runtime.trellisUrl,
        NODE_EXTRA_CA_CERTS: runtime.caCertificatePath,
      },
    });
    children.push({ child, stopped: once(child, "exit") });
    const rust = [];
    createInterface({ input: child.stdout }).on("line", (line) =>
      rust.push(line),
    );
    child.stdin.write(id.seed + "\n");
    await runtime.waitFor(() => rust.length > 0 || child.exitCode !== null);
    assert.equal(rust.shift(), "ready");

    return rust;
  };
  try {
    const source = await open(
      "source",
      participants.PositionSource.participant,
    );
    const next = await open("next", participants.PositionSource.participant);
    const reader = await open(
      "reader",
      participants.PositionDisplay.participant,
    );
    const node = [];
    await reader.service
      .onPosition(
        ({ event }) => {
          node.push(event.value);
        },
        {},
        { mode: "ephemeral" },
      )
      .orThrow();
    const rust = await openNative("native");
    const durable = await reader.service.onPosition(
      () => {},
      {},
      { mode: "durable" },
    );
    assert(durable.isErr());
    assert.equal(durable.error.name, "ValidationError");
    await source.service
      .publishPosition({ site: "a", value: "first" })
      .orThrow();
    await runtime.waitFor(
      () =>
        node.includes("first") && rust.includes("first") && captured.length > 0,
    );
    const [{ subject, data }] = captured;
    const manager = await jetstreamManager(broker);
    assert.deepEqual(await manager.streams.names(subject).next(), []);
    console.log(
      "Both readers received the signed publication outside JetStream. No broadcast data was retained.",
    );

    // A forged high sequence must never move the replay watermark.
    broker.publish(subject, data);
    broker.publish(subject, data.subarray(0, 80));
    const invalid = Buffer.from(data);
    invalid.writeBigUInt64BE(900n, 148);
    broker.publish(subject, invalid);
    await broker.flush();
    await source.service
      .publishPosition({ site: "a", value: "second" })
      .orThrow();
    await runtime.waitFor(
      () => node.includes("second") && rust.includes("second"),
    );
    assert.deepEqual(node, ["first", "second"]);
    assert.deepEqual(rust, node);
    console.log(
      "Rust and Node dropped duplicates, truncated frames and invalid proofs and delivered the next valid reading.",
    );

    // A fresh reader has no sequence history for this authority. It must
    // independently reject a once-valid frame after publisher revocation.
    await runtime.services.disableInstance({
      instanceId: codecs.ulid.decode(source.identity.instanceId),
      expectedRevision: 1n,
      idempotencyKey: newId("idempotencyKey"),
    });
    await runtime.waitFor(async () =>
      (
        await runtime.callAdminRpc("authAuthorizationSessionsList", {
          state: "revoked",
        })
      ).items.some(
        (session) =>
          session.binding.kind === "service" &&
          session.binding.instanceId === source.identity.instanceId,
      ),
    );
    // Only the incumbent readers see the original, so the new readers
    // cannot reject the altered copy on sequence history alone.
    await next.service.publishPosition({ site: "a", value: "ahead" }).orThrow();
    await runtime.waitFor(
      () =>
        node.includes("ahead") &&
        rust.includes("ahead") &&
        captured.at(-1).data.subarray(156).includes("ahead"),
    );
    const { subject: nextSubject, data: original } = captured.at(-1);
    assert.notEqual(nextSubject, subject);
    const changed = Buffer.from(original);
    changed.write("false", changed.indexOf("ahead", 156));
    const lateRust = await openNative("native-fresh");
    const fresh = await open("fresh", participants.PositionDisplay.participant);
    const late = [];
    await fresh.service
      .onPosition(
        ({ event }) => {
          late.push(event.value);
        },
        {},
        { mode: "ephemeral" },
      )
      .orThrow();
    broker.publish(subject, data);
    broker.publish(nextSubject, changed);
    // An intact reading cannot be transplanted onto the other writer’s subject.
    broker.publish(subject, original);
    await broker.flush();
    await next.service
      .publishPosition({ site: "a", value: "replacement" })
      .orThrow();
    await runtime.waitFor(
      () =>
        node.includes("replacement") &&
        rust.includes("replacement") &&
        late.includes("replacement") &&
        lateRust.includes("replacement"),
    );
    assert.deepEqual(late, ["replacement"]);
    assert.deepEqual(lateRust, late);
    assert(
      Date.now() / 1000 - Number(data.readBigInt64BE(48)) < 30,
      "revocation check must precede proof expiry",
    );
    assert.deepEqual(node, ["first", "second", "ahead", "replacement"]);
    assert.deepEqual(rust, node);
    console.log(
      "Fresh Rust and Node readers rejected a revoked proof and a modified payload. Both SDKs accepted a new authorized publisher.",
    );
  } finally {
    monitor.unsubscribe();
    await broker.close();
    for (const { child } of children) child.stdin.end();
    await Promise.all(
      services.map(async ({ service, exit }) => {
        await service.stop();
        await exit;
      }),
    );
    for (const { stopped } of children) assert.equal((await stopped)[0], 0);
  }
});
