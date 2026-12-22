// This file runs only in a disposable Linux network namespace.
import assert from "node:assert/strict";
import { createInterface } from "node:readline";
import { once } from "node:events";
import { execFileSync, spawn } from "node:child_process";
import { ok } from "@oatscenter/result";
import { createHash, sign, verify } from "node:crypto";
import { join } from "node:path";
import { readFileSync, readlinkSync } from "node:fs";
import { setTimeout as delay } from "node:timers/promises";
import { deadline } from "@nats-io/nats-core";
import { connectAsync } from "mqtt";
import { TrellisService } from "@oatscenter/trellis/service";
import { traceOpening } from "./trace-opening.mjs";
import { NativeTransportGate } from "../../../ts/packages/trellis-testkit/src/native_gate.ts";
import { trustInstallationCa } from "../../../ts/packages/trellis-testkit/src/tls_trust.ts";
import { TcpProxy } from "../../../ts/packages/trellis-testkit/src/runtime.ts";
import {
  apps,
  participants,
} from "../../../integration/fixtures/runtime/packages/runtime-trellis/index.js";

const clock = () => performance.now();
const tc = (args) => execFileSync("tc", args.split(" "), { encoding: "utf8" });

/** Measure delivery across a transport cut on a shaped link. */
export async function field(
  runtime,
  broker,
  tls,
  run,
  rows,
  parentNetwork,
  mode,
) {
  assert(
    parentNetwork && parentNetwork !== readlinkSync("/proc/self/ns/net"),
    "run via run-link.sh",
  );
  const directDownload = [
    "node-download-direct",
    "rust-download-direct",
  ].includes(mode);
  const download =
    directDownload || mode === "node-download" || mode === "rust-download";
  const fleet = mode === "rust-fleet" || mode === "node-fleet";
  const count = Number(process.argv[8]);
  if (fleet) assert(Number.isSafeInteger(count) && count >= 1 && count <= 64);
  const matched = mode === "node-open" || mode === "rust-open";
  assert(
    fleet ||
      download ||
      matched ||
      ["pair", "profile", "direct", "rust-direct", "rust-profile"].includes(
        mode,
      ),
  );
  const outageMs = Number(process.argv[7]);
  assert(Number.isSafeInteger(outageMs) && outageMs > 0 && outageMs <= 60000);
  const direct = directDownload || mode === "direct" || mode === "rust-direct";
  const paths = mode === "pair" ? ["live", "mqtt-signed"] : ["live"];
  if (run % 2 === 0) paths.reverse();
  for (const path of paths) {
    await using cleanup = new AsyncDisposableStack();
    const live = path === "live";
    let proxy = live
      ? undefined
      : await TcpProxy.start(`mqtts://127.0.0.1:${broker}`, {
          scheme: "mqtts",
        });
    if (proxy) cleanup.defer(() => proxy.stop());
    let rust, port, gate;
    if (mode.startsWith("rust-")) {
      const child = spawn(
        "target/release/survey-link",
        fleet ? [mode, String(count)] : [download ? "rust-download" : mode],
        {
          stdio: ["pipe", "pipe", "inherit"],
        },
      );
      const exit = once(child, "exit");
      cleanup.defer(async () => {
        if (child.exitCode === null && child.signalCode === null) child.kill();
        await exit;
      });
      const lines = createInterface({ input: child.stdout })[
        Symbol.asyncIterator
      ]();
      const first = await deadline(lines.next(), 30000);
      const info = /^PORT ([0-9]+) (.+)$/.exec(first.value);
      assert(info);
      port = info[1];
      if (!direct) {
        let tls;
        if (fleet || matched || download) {
          // Both matched paths observe the ordinary NATS frames on a
          // testkit proxy that verifies TLS with this installation's CA.
          const certs = join(info[2], "certificates");
          trustInstallationCa(join(certs, "ca.crt"));
          gate = new NativeTransportGate();
          tls = () => ({
            certificate: readFileSync(join(certs, "server.crt"), "utf8"),
            privateKey: readFileSync(join(certs, "server.key"), "utf8"),
          });
        }
        proxy = await TcpProxy.start("tls://127.0.0.1:" + port, {
          scheme: "tls",
          gate,
          tls,
        });
        cleanup.defer(() => proxy.stop());
        port = new URL(proxy.url).port;
      }
      rust = { child, lines, exit, workdir: info[2] };
    } else {
      port = new URL(
        proxy?.url ?? (direct ? runtime.natsUrl : runtime.nativeProxyUrl()),
      ).port;
    }
    tc(
      "qdisc add dev lo root handle 1: prio bands 3 priomap 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0",
    );
    cleanup.defer(() => tc("qdisc del dev lo root"));
    for (const [i, field] of ["sport", "dport"].entries()) {
      const band = i + 2;
      tc(
        `qdisc add dev lo parent 1:${band} handle ${band}0: netem delay 10ms rate 100mbit limit 4096`,
      );
      tc(
        `filter add dev lo protocol ip parent 1: prio ${band} u32 match ip protocol 6 0xff match ip ${field} ${port} 0xffff flowid 1:${band}`,
      );
    }
    const bytes = () =>
      JSON.parse(tc("-s -j qdisc show dev lo"))
        .filter((q) => q.kind === "netem")
        .reduce((n, q) => n + q.bytes, 0);
    let restored, connected, trace, refusedDials;
    if (matched || fleet) {
      gate ??= runtime.nativeTransportGate();
      trace = traceOpening({
        gate,
        port,
        cleanup,
        run,
        readLog: rust
          ? () =>
              readFileSync(
                join(rust.workdir, "logs/trellis-server.log"),
                "utf8",
              )
          : () => runtime.controlPlaneOutput(),
      });
      for (const method of ["onClientFrame", "onServerFrame"]) {
        const original = gate[method];
        gate[method] = function (id, op, raw) {
          if (restored !== undefined)
            trace.frame(id, op, clock() - restored, raw);
          return original.call(this, id, op, raw);
        };
        cleanup.defer(() => {
          gate[method] = original;
        });
      }
    }
    let service;
    if (live && !rust) {
      const identity = await runtime.registerService({
        name: "sensor",
        contract: participants.Provider.participant,
      });
      service = await TrellisService.connect({
        trellisUrl: runtime.trellisUrl,
        participant: participants.Provider.participant,
        seed: identity.seed,
      }).orThrow();
      const exit = service.wait();
      cleanup.defer(async () => {
        await service.stop();
        await exit;
      });
    }
    if (fleet) {
      const fresh = new Map();
      let read;
      if (rust) {
        rust.child.stdin.write(proxy.url + "\n");
        const enrollment = 60000 * Math.floor((count - 1) / 12);
        const warm = await deadline(
          rust.lines.next(),
          enrollment + 30000 + 5000 * count,
        );
        assert.equal(warm.value, "CUT");
      } else {
        let seq = 0;
        await service.handleWatch(({ emit }) =>
          emit({ value: String(++seq).padEnd(128, "x") }).orThrow(),
        );
        const viewers = [];
        for (let i = 0; i < count; i++) {
          // Respect the shared address's OAuth budget before measurement.
          if (i > 0 && i % 12 === 0) await delay(60000);
          const viewer = await runtime.connectClient({
            name: "viewer-" + i,
            contract: apps.TransferCaller.request,
            timeout: 15000,
          });
          cleanup.defer(() => viewer.connection.close());
          viewers.push(viewer);
        }
        read = async (phase) => {
          const expected = new Set(
            viewers.map((_, i) =>
              String(phase * count + i + 1).padEnd(128, "x"),
            ),
          );
          await Promise.all(
            viewers.map(async (viewer, i) => {
              let received = 0;
              for await (const { value } of await viewer.watch({}).orThrow()) {
                if (phase) fresh.set(i, clock() - restored);
                assert(expected.delete(value), "duplicate or stale reading");
                received++;
              }
              assert.equal(received, 1);
            }),
          );
          assert.equal(expected.size, 0);
        };
        await deadline(read(0), 30000);
      }
      const attempts = () =>
        rust ? proxy.attempts : runtime.nativeConnectionAttempts();
      trace.cut();
      const before = attempts();
      if (rust) proxy.interrupt();
      else runtime.interruptNativeTransport();
      await delay(outageMs);
      const refused = attempts() - before;
      restored = clock();
      trace.restore(restored);
      if (rust) {
        proxy.restore();
        rust.child.stdin.end("restore\n");
        for (let i = 0; i < count; i++) {
          const { value } = await deadline(rust.lines.next(), 30000);
          const match = /^FRESH (\d+)$/.exec(value);
          assert(match);
          fresh.set(+match[1], clock() - restored);
        }
        trace.reportTransactions();
        assert.equal((await deadline(rust.exit, 30000))[0], 0);
      } else {
        runtime.restoreNativeTransport();
        await deadline(read(1), 30000);
        trace.reportTransactions();
      }
      const stages = trace.fleet(count);
      for (let i = 0; i < count; i++) {
        assert(fresh.has(i));
        rows.push(
          [
            run,
            rust ? "rust" : "node",
            count,
            outageMs,
            refused,
            ...stages,
            i,
            fresh.get(i),
          ].join(","),
        );
      }
      continue;
    }
    if (rust && (proxy || download)) {
      if (directDownload) rust.child.stdin.end("ready\n");
      else rust.child.stdin.write(proxy.url + "\n");
      const readDownload = async (phase) => {
        const { value } = await deadline(rust.lines.next(), 30000);
        const [kind, ...fields] = value.split(" ");
        assert.equal(kind, "DOWNLOAD");
        assert.equal(+fields[0], 4 * 1024 * 1024);
        rows.push([run, "rust", phase, ...fields].join(","));
      };
      if (download) await readDownload(directDownload ? "direct" : "warm");
      if (directDownload) {
        assert.equal((await deadline(rust.exit, 30000))[0], 0);
        continue;
      }
      assert.equal((await deadline(rust.lines.next(), 30000)).value, "CUT");
      trace?.cut();
      const before = proxy.attempts;
      proxy.interrupt();
      await delay(outageMs);
      const refused = proxy.attempts - before;
      restored = clock();
      trace?.restore(restored);
      proxy.restore();
      rust.child.stdin.end("restore\n");
      if (download) {
        await readDownload("restored");
        assert.equal((await deadline(rust.exit, 30000))[0], 0);
        continue;
      }
      const first = deadline(rust.lines.next(), 30000);
      while (
        proxy.attempts === before + refused &&
        clock() - restored < 30000 &&
        rust.child.exitCode === null
      )
        await delay(2);
      const dial = clock() - restored;
      assert.equal((await first).value, "FRESH");
      const fresh = clock() - restored;
      const result = trace?.finish(fresh);
      assert.equal((await deadline(rust.exit, 30000))[0], 0);
      if (matched) {
        rows.push(result);
        console.log(["CUT", run, refused].join(","));
      } else rows.push([run, outageMs, refused, dial, fresh].join(","));
      continue;
    }
    if (rust) {
      rust.child.stdin.end("ready\n");
      let startBytes;
      const samples = [];
      for (let i = 0; i < 120; i++) {
        const { value } = await deadline(
          rust.lines.next(),
          i === 0 ? 30000 : 5000,
        );
        const [kind, index, sent, received] = value.split(" ");
        assert.equal(kind, "SAMPLE");
        assert.equal(+index, i);
        if (i === 19) startBytes = bytes();
        if (i >= 20)
          samples.push([run, path, "before", i, sent, received, "", "", ""]);
      }
      samples[0][6] = bytes() - startBytes;
      assert.equal((await deadline(rust.exit, 15000))[0], 0);
      for (const sample of samples) rows.push(sample.join(","));
      continue;
    }
    const events = [];
    const record = (what, value = 0) =>
      events.push([run, what, clock(), value]);
    if (mode === "profile") {
      // Time the existing testkit proxy after the cut. Forward every frame
      // unchanged. Only the operation class and connection number are logged.
      const gate = runtime.nativeTransportGate();
      const opened = gate.connectionOpened;
      const pending = new Map();
      gate.connectionOpened = function (writer) {
        const id = opened.call(this, writer);
        if (restored && !connected) record("tls-ready", id);
        return id;
      };
      cleanup.defer(() => {
        gate.connectionOpened = opened;
      });
      for (const method of ["onClientFrame", "onServerFrame"]) {
        const original = gate[method];
        gate[method] = function (id, op, raw) {
          if (restored && !connected) {
            let kind = op.kind;
            if (kind === "pub" && op.reply) {
              kind = op.subject.startsWith("trellis.auth.admission.")
                ? "admission"
                : op.subject === "$SYS.REQ.USER.INFO"
                  ? "user-info"
                  : "request";
              pending.set(op.reply, kind);
            } else if (kind === "msg" && pending.has(op.subject)) {
              kind = pending.get(op.subject) + "-reply";
              pending.delete(op.subject);
            }
            record((method === "onClientFrame" ? "out-" : "in-") + kind, id);
          }
          return original.call(this, id, op, raw);
        };
        cleanup.defer(() => {
          gate[method] = original;
        });
      }
      // Observe broker-side traffic outside the shaped proxy. Record only
      // time, action and size, never subjects, proofs or payloads.
      const monitor = await runtime.connectNats();
      cleanup.defer(() => monitor.close());
      const replies = new Set();
      const observe = (err, msg) => {
        if (err) throw err;
        if (msg.subject.startsWith("_INBOX.") && !replies.delete(msg.subject))
          return;
        if (msg.reply) replies.add(msg.reply);
        const body =
          msg.data[0] === 0x44 || msg.data[0] === 0x47
            ? { type: "data" }
            : msg.data[0] === 0x43
              ? { type: "credit" }
              : msg.json();
        record(
          [body.type, body.action ?? body.code].filter(Boolean).join("-"),
          msg.data.length + (msg.headers?.encode().length ?? 0),
        );
      };
      monitor.subscribe("live.v1.>", { callback: observe });
      monitor.subscribe("_INBOX.trellis.*.*", { callback: observe });
      await monitor.flush();
    }
    let open, interrupt, restore, produce, deliver;
    const ready = [];
    if (live) {
      let payload, expected;
      if (download) {
        payload = Buffer.alloc(4 * 1024 * 1024);
        for (let i = 0; i < payload.length; i++) payload[i] = i % 251;
        expected =
          "SHA-256=" + createHash("sha256").update(payload).digest("base64url");
        await service.handleGenerate(async ({ input, context }) => {
          assert.equal(context.caller.type, "verified");
          const transfer = await service
            .createTransfer({
              direction: "receive",
              stream: (async function* () {
                yield payload;
              })(),
              info: {
                key: "generated",
                size: payload.length,
                digest: expected,
                updatedAt: new Date().toISOString(),
                contentType: "application/octet-stream",
                metadata: {},
              },
              context,
            })
            .orThrow();
          return ok({ ...input, transfer });
        });
      } else
        await service.handleWatch(({ emit }) =>
          produce((value) => emit({ value }).orThrow()),
        );
      const caller = await runtime.connectClient({
        name: "viewer",
        contract: apps.TransferCaller.request,
        timeout: 15000,
      });
      cleanup.defer(() => caller.connection.close());
      if (download) {
        for (const phase of directDownload
          ? ["direct"]
          : ["warm", "restored"]) {
          if (phase === "restored") {
            runtime.interruptNativeTransport();
            await delay(outageMs);
            runtime.restoreNativeTransport();
          }
          const start = clock();
          const output = await caller.generate({ value: phase }).orThrow();
          assert(output.transfer);
          const grant = clock() - start;
          const stream = await caller
            .transfer(output.transfer)
            .stream()
            .orThrow();
          const hash = createHash("sha256");
          let size = 0;
          for await (const chunk of stream) {
            size += chunk.length;
            hash.update(chunk);
          }
          assert.equal(size, payload.length);
          assert.equal("SHA-256=" + hash.digest("base64url"), expected);
          const total = clock() - start;
          rows.push(
            [run, "node", phase, size, grant, total - grant, total].join(","),
          );
        }
        continue;
      }
      for (const peer of [caller, service]) {
        const reconnected = Promise.withResolvers();
        ready.push(reconnected.promise);
        cleanup.defer(
          peer.connection.subscribe((status) => {
            if (
              status.phase === "connected" &&
              status.transport?.event === "reconnect"
            ) {
              record(peer === caller ? "caller-ready" : "service-ready");
              reconnected.resolve();
            }
          }),
        );
      }
      open = async () => {
        for await (const reading of await caller.watch({}).orThrow())
          deliver(reading);
      };
      interrupt = () => runtime.interruptNativeTransport();
      restore = () => runtime.restoreNativeTransport();
    } else {
      const peers = [];
      for (const clientId of ["viewer", "sensor"]) {
        const client = await connectAsync(proxy.url, {
          clientId,
          protocolVersion: 5,
          clean: true,
          resubscribe: false,
          reconnectPeriod: 1000,
          ca: tls.ca,
          cert: tls.clientCert,
          key: tls.clientKey,
        });
        peers.push(client);
        cleanup.defer(() => client.endAsync(true));
        const reconnected = Promise.withResolvers();
        ready.push(reconnected.promise);
        client.once("connect", reconnected.resolve);
      }
      const [reader, writer] = peers;
      reader.on("message", (_topic, body) => {
        const { value, signature } = JSON.parse(body);
        assert(
          verify(
            null,
            Buffer.from(value),
            tls.verifyingKey,
            Buffer.from(signature, "base64url"),
          ),
        );
        deliver({ value });
      });
      open = async () => {
        const [grant] = await reader.subscribeAsync("direct", { qos: 1 });
        assert.equal(grant.qos, 1);
        await produce((value) =>
          writer.publishAsync(
            "direct",
            JSON.stringify({
              value,
              signature: sign(
                null,
                Buffer.from(value),
                tls.signingKey,
              ).toString("base64url"),
            }),
            { qos: 1 },
          ),
        );
      };
      interrupt = () => proxy.interrupt();
      restore = () => proxy.restore();
    }
    for (const phase of direct ? ["before"] : ["before", "after"]) {
      const count = matched ? 1 : phase === "before" ? 120 : 20;
      const sent = [],
        received = [];
      const full = Promise.withResolvers();
      const cut = Promise.withResolvers();
      let startBytes;
      produce = async (send) => {
        const start = clock();
        for (let i = 0; i < count; i++) {
          const wait = start + i * 50 - clock();
          if (wait > 0) await delay(wait);
          const value = (phase + i.toString().padStart(4, "0")).padEnd(
            128,
            "x",
          );
          if (!i) record("first-send");
          sent.push(clock());
          await send(value);
        }
        if (!direct && !matched && phase === "before") await cut.promise;
      };
      deliver = ({ value }) => {
        const index = received.length;
        assert.equal(
          value,
          (phase + index.toString().padStart(4, "0")).padEnd(128, "x"),
        );
        if (!index) record("first-receive");
        received.push(clock());
        if (index === 19 && phase === "before") startBytes = bytes();
        if (received.length === count) full.resolve();
      };
      let interrupted = false;
      record("start-" + phase);
      const feed = open().catch((error) => {
        if (!live || !interrupted || error.code !== "disconnected") throw error;
      });
      await deadline(
        Promise.race([full.promise, feed.then(() => full.promise)]),
        30000,
      );
      if (matched) {
        await deadline(feed, 15000);
        if (phase === "before") {
          trace.cut();
          const before = runtime.nativeConnectionAttempts();
          interrupt();
          await delay(outageMs);
          refusedDials = runtime.nativeConnectionAttempts() - before;
          restored = clock();
          trace.restore(restored);
          restore();
        } else {
          rows.push(trace.finish(received[0] - restored));
          console.log(["CUT", run, refusedDials].join(","));
        }
        continue;
      }
      const delta = phase === "before" ? bytes() - startBytes : undefined;
      if (!direct && phase === "before") {
        assert(delta > 0);
        record("cut");
        if (mode === "profile") {
          let attempts = runtime.nativeConnectionAttempts();
          const timer = setInterval(() => {
            const next = runtime.nativeConnectionAttempts();
            if (next !== attempts) record("dial", next - attempts);
            attempts = next;
          }, 2);
          cleanup.defer(() => clearInterval(timer));
        }
        interrupted = true;
        interrupt();
        cut.resolve();
        await delay(outageMs);
        // Keep only new conflict counts from the bounded diagnostic tails.
        // The server rate-limits warnings, so counts are lower bounds.
        const transactions = () =>
          new Set(
            runtime
              .controlPlaneOutput()
              .split("\n")
              .filter(
                (line) =>
                  line.includes("retrying serializable platform transaction") ||
                  line.includes("platform transaction committed"),
              ),
          );
        const prior = mode === "profile" ? transactions() : undefined;
        restored = clock();
        record("restore");
        restore();
        await deadline(Promise.all(ready), 30000);
        connected = clock();
        record("connected");
        if (prior) {
          const recent = [...transactions()].filter((line) => !prior.has(line));
          for (const op of ["admit_connection", "own_context"]) {
            record(
              "conflicts-" + op,
              recent.filter(
                (line) =>
                  line.includes(op) && line.includes("retrying serializable"),
              ).length,
            );
            for (const line of recent) {
              if (
                !line.includes("platform transaction committed") ||
                !line.includes(op)
              )
                continue;
              // The bounded tail can begin partway through a JSON log line.
              let fields;
              try {
                fields = JSON.parse(line).fields;
              } catch {
                continue;
              }
              if (fields?.op !== op) continue;
              for (const key of ["attempts", "elapsed_us", "retry_us"]) {
                if (Number.isSafeInteger(fields[key]))
                  record(op + "-" + key, fields[key]);
              }
            }
          }
        }
      }
      await deadline(feed, 15000);
      for (let i = phase === "before" ? 20 : 0; i < count; i++) {
        rows.push(
          [
            run,
            path,
            phase,
            i,
            sent[i],
            received[i],
            i === 20 ? delta : "",
            i === 0 ? restored : "",
            i === 0 ? connected : "",
          ].join(","),
        );
      }
      console.log(run, path, phase, count);
    }
    if (mode === "profile")
      for (const event of events) console.log("TRACE," + event.join(","));
  }
}
