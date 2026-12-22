import { TrellisService } from "@oatscenter/trellis/service";
import assert from "node:assert/strict";
import { createPrivateKey, createPublicKey, sign, verify } from "node:crypto";
import { createInterface } from "node:readline";
import { setTimeout as delay } from "node:timers/promises";
import { getHeapStatistics } from "node:v8";
import { participants } from "../../../integration/fixtures/runtime/packages/runtime-trellis/index.js";

const [role, delivery] = process.argv.slice(2);
const core = delivery === "core";
const broadcast = delivery === "broadcast";
const shared = core || delivery === "events" || broadcast;
const commands = createInterface({ input: process.stdin })[
  Symbol.asyncIterator
]();
const { value: seed } = await commands.next();
const [servers, creds, subject, jwk] = core ? JSON.parse(seed) : [];
let key;
let sequence = 0n;
if (core)
  key = (role === "provider" ? createPrivateKey : createPublicKey)({
    format: "jwk",
    key: jwk,
  });
const connect = async () => {
  if (core) {
    const nats = await import("@nats-io/transport-node");
    return nats.connect({
      servers,
      authenticator: nats.credsAuthenticator(Buffer.from(creds)),
    });
  }
  return TrellisService.connect({
    trellisUrl: process.env.ORIGIN,
    ...(process.env.OBSERVE_LONG_HEALTH === "1" && role === "viewer"
      ? { runtime: { health: { publishIntervalMs: 600_000 } } }
      : {}),
    participant: (role === "provider"
      ? shared
        ? broadcast
          ? participants.PositionSource
          : participants.EventClient
        : participants.EchoProvider
      : shared
        ? broadcast
          ? participants.PositionDisplay
          : participants.EventSubscriberService
        : participants.StreamSender
    ).participant,
    seed,
  }).orThrow();
};
// Each of the 50 service instances owns one shutdown listener per signal.
if (role === "viewer") process.setMaxListeners(55);
const services = [];
const streams = [];
const listeners = new Set();
if (role === "provider") {
  const provider = await connect();
  services.push(provider);
  if (!shared)
    await provider.handleWatch(async ({ emit, signal }) => {
      const done = Promise.withResolvers();
      const listener = { pending: Promise.resolve() };
      listeners.add(listener);
      signal.addEventListener("abort", done.resolve, { once: true });
      listener.push = (reading) => {
        listener.pending = listener.pending.then(() => emit(reading).orThrow());
        listener.pending.catch(done.reject);
      };
      try {
        listener.push({ value: "ready" });
        await done.promise;
      } finally {
        listeners.delete(listener);
      }
    });
}
console.log("ready");
try {
  for await (const line of commands) {
    const [op, n, perConnection = 1] = JSON.parse(line);
    if (role === "provider") {
      if (op === 0) {
        const { user, system } = process.cpuUsage();
        console.log(
          JSON.stringify([
            user + system,
            getHeapStatistics().total_allocated_bytes,
            listeners.size,
          ]),
        );
        continue;
      }
      const origin = process.hrtime.bigint();
      for (let i = 0; i < op; i++) {
        const due = origin + BigInt(i * n) * 1000000n;
        while (process.hrtime.bigint() < due)
          await delay(Math.max(1, Number(due - process.hrtime.bigint()) / 1e6));
        const reading = Object.freeze({
          value:
            String(due).padStart(20, "0") +
            String(i).padStart(6, "0") +
            "x".repeat(shared ? 91 : 102),
        });
        if (core) {
          const seq = Buffer.alloc(8);
          seq.writeBigUInt64BE(++sequence);
          const body = Buffer.from(JSON.stringify({ site: "a", ...reading }));
          const signature = sign(
            null,
            Buffer.concat([Buffer.from(subject), seq, body]),
            key,
          );
          services[0].publish(subject, Buffer.concat([seq, body, signature]));
        } else if (broadcast)
          await services[0]
            .publishPosition({ site: "a", ...reading })
            .orThrow();
        else if (shared)
          await services[0].publishAlpha({ site: "a", ...reading }).orThrow();
        else for (const listener of listeners) listener.push(reading);
      }
    } else if (op === "stats") {
      const { user, system } = process.cpuUsage();
      console.log(
        JSON.stringify([
          user + system,
          getHeapStatistics().total_allocated_bytes,
        ]),
      );
    } else if (op === "connect" || op === "dial" || op === "open") {
      const next = streams.length;
      await Promise.all(
        Array.from({ length: n }, async (_, index) => {
          const service =
            op === "open"
              ? services[Math.floor((next + index) / perConnection)]
              : await connect();
          if (op !== "open") services.push(service);
          if (op === "dial") return;
          if (shared) {
            const subscription = {};
            if (core) {
              let last = 0n;
              service.subscribe(subject, {
                callback(error, message) {
                  if (error) throw error;
                  const frame = Buffer.from(message.data);
                  assert.equal(frame.length, 212);
                  assert(
                    verify(
                      null,
                      Buffer.concat([
                        Buffer.from(message.subject),
                        frame.subarray(0, -64),
                      ]),
                      key,
                      frame.subarray(-64),
                    ),
                  );
                  const current = frame.readBigUInt64BE();
                  if (last) assert.equal(current, last + 1n);
                  last = current;
                  subscription.receive(JSON.parse(frame.subarray(8, -64)));
                },
              });
              await service.flush();
            } else if (broadcast)
              await service
                .onPosition(({ event }) => subscription.receive(event))
                .orThrow();
            else
              await service
                .onAlpha(
                  ({ event }) => subscription.receive(event),
                  {},
                  { mode: "ephemeral" },
                )
                .orThrow();
            streams.push(subscription);
            return;
          }
          const stream = await service.watch({}).orThrow();
          const iter = stream[Symbol.asyncIterator]();
          assert.equal((await iter.next()).value.value, "ready");
          streams.push({ stream, iter });
        }),
      );
      console.log("connected");
    } else if (op === "release") {
      await streams.pop().stream.close().orThrow();
      console.log("released");
    } else if (op === "probe" || op === "probeAgain") {
      if (op === "probe") services.push(await connect());
      const result = await services.at(-1).watch({});
      if (result.isErr()) console.log(result.error.code);
      else {
        const stream = result.orThrow();
        const iter = stream[Symbol.asyncIterator]();
        assert.equal((await iter.next()).value.value, "ready");
        await stream.close().orThrow();
        console.log("delivered");
      }
    } else if (op === "limit") {
      const result = await services[0].watch({});
      assert(result.isErr());
      assert.equal(result.error.code, "trellis.live.resource_exhausted");
      console.log(result.error.code);
    } else {
      const ages = [];
      const tasks = streams.map(async (subscription) => {
        if (shared) {
          const done = Promise.withResolvers();
          let i = 0;
          subscription.receive = ({ site, value }) => {
            const now = process.hrtime.bigint();
            try {
              const due = BigInt(value.slice(0, 20));
              assert.equal(site, "a");
              assert.equal(
                value.slice(20),
                String(i).padStart(6, "0") + "x".repeat(91),
              );
              assert(now >= due);
              ages.push(Number(now - due) / 1e6);
              if (++i === n) done.resolve();
            } catch (error) {
              done.reject(error);
            }
          };
          return done.promise;
        }
        const { iter } = subscription;
        for (let i = 0; i < n; i++) {
          const {
            value: { value },
          } = await iter.next();
          const now = process.hrtime.bigint();
          const due = BigInt(value.slice(0, 20));
          assert.equal(
            value.slice(20),
            String(i).padStart(6, "0") + "x".repeat(102),
          );
          assert(now >= due);
          ages.push(Number(now - due) / 1e6);
        }
      });
      console.log("reading");
      const timer = setTimeout(() => {
        throw new Error(
          "Missing deliveries: " + (streams.length * n - ages.length),
        );
      }, 30000);
      try {
        await Promise.all(tasks);
      } finally {
        clearTimeout(timer);
      }
      console.log(JSON.stringify(ages));
    }
  }
} finally {
  if (!shared)
    await Promise.all(streams.map(({ stream }) => stream.close().orThrow()));
  await Promise.all(
    services.map(async (s) => {
      if (core) return s.close();
      await s.stop();
      await s.wait();
    }),
  );
}
