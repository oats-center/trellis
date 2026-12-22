import assert from "node:assert/strict";
import { setTimeout as delay } from "node:timers/promises";
import { spawn } from "node:child_process";
import { generateKeyPairSync, randomUUID } from "node:crypto";
import { once } from "node:events";
import { readFileSync, appendFileSync } from "node:fs";
import { createInterface } from "node:readline";
import { participants } from "../../../integration/fixtures/runtime/packages/runtime-trellis/index.js";
import { withTrellisRuntime } from "../../../ts/integration/_support/runtime.ts";

const [language, output, mode, grouping] = process.argv.slice(2);
const pooled = grouping === "pooled";
const silence = grouping === "silence";
const readers = grouping === "readers" || silence;
const boundary = grouping === "boundary";
const registry = grouping === "registry";
const core = mode === "core";
const broadcast = mode === "broadcast";
const fanout = grouping === "fanout";
const shared = core || mode === "events" || broadcast;
assert(["rust", "node"].includes(language));
assert(shared || mode === "setup" || mode === "live");
assert(
  !grouping ||
    ((broadcast || core) && fanout) ||
    pooled ||
    (shared && readers) ||
    (mode === "live" && (boundary || registry)),
);
const bytes = () =>
  Number(readFileSync("/proc/net/dev", "utf8").match(/lo:\s+(\d+)/)[1]);
await withTrellisRuntime(async (runtime) => {
  assert(["node", "rust"].includes(language));
  const viewers = [];
  const readerStats = async () => {
    const values = await Promise.all(
      viewers.map(async (v) => {
        v.send("stats", 0);
        return JSON.parse(await v.read());
      }),
    );
    const totals = values.reduce(
      ([cpu, alloc], [c, a]) => [cpu + c, alloc + a],
      [0, 0],
    );
    return totals;
  };
  let provider;
  const failures = [];
  const launch = async (role, seed) => {
    const rust = (role === "provider" || fanout) && language === "rust";
    const child = spawn(
      rust ? "target/release/survey-observers" : process.execPath,
      rust
        ? shared
          ? [role === "viewer" ? mode + "-reader" : mode]
          : []
        : [
            "paper/experiments/platform/observer-worker.mjs",
            role,
            shared ? mode : "live",
          ],
      {
        stdio: ["pipe", "pipe", "inherit"],
        env: {
          ...process.env,
          ORIGIN: runtime.trellisUrl,
          NODE_EXTRA_CA_CERTS: runtime.caCertificatePath,
        },
      },
    );
    const lines = createInterface({ input: child.stdout })[
      Symbol.asyncIterator
    ]();
    const exited = once(child, "exit");
    const worker = {
      pid: child.pid,
      send: (...args) => child.stdin.write(JSON.stringify(args) + "\n"),
      async read(expected) {
        const { done, value } = await lines.next();
        assert(!done, role + " exited unexpectedly");
        if (expected) assert.equal(value, expected);
        return value;
      },
      async stop() {
        child.stdin.end();
        const [code] = await exited;
        assert.equal(code, 0);
      },
      rss: () =>
        Number(
          readFileSync("/proc/" + child.pid + "/smaps_rollup", "utf8").match(
            /Rss:\s+(\d+)/,
          )[1],
        ),
    };
    if (role === "provider") provider = worker;
    else viewers.push(worker);
    child.stdin.write(seed + "\n");
    await worker.read("ready");
    worker.base = worker.rss();
    return worker;
  };
  try {
    let sender, viewer;
    const subject = "survey." + randomUUID();
    if (core) {
      // Local transport control only. No Trellis admission in this arm.
      const creds = Buffer.from(
        await runtime.natsCredentials("trellis"),
      ).toString();
      const { publicKey, privateKey } = generateKeyPairSync("ed25519");
      const key = privateKey.export({ format: "jwk" });
      const signingKey =
        language === "rust" ? Array.from(Buffer.from(key.d, "base64url")) : key;
      sender = {
        seed: JSON.stringify([runtime.natsUrl, creds, subject, signingKey]),
      };
      viewer = {
        seed: JSON.stringify([
          runtime.natsUrl,
          creds,
          subject,
          fanout && language === "rust"
            ? Array.from(Buffer.from(key.x, "base64url"))
            : publicKey.export({ format: "jwk" }),
        ]),
      };
    } else {
      sender = await runtime.registerService({
        name: "source",
        contract: (shared
          ? broadcast
            ? participants.PositionSource
            : participants.EventClient
          : participants.EchoProvider
        ).participant,
      });
      viewer = await runtime.registerService({
        name: "reader",
        contract: (shared
          ? broadcast
            ? participants.PositionDisplay
            : participants.EventSubscriberService
          : participants.StreamSender
        ).participant,
      });
    }
    await launch("provider", sender.seed);
    if (mode === "setup") {
      const group = await launch("viewer", viewer.seed);
      for (const phase of ["dial", "open"]) {
        for (let batch = 1; batch <= 5; batch++) {
          const [readerStart, readerHeap] = await readerStats();
          provider.send(0, 0);
          const [start, heap] = JSON.parse(await provider.read());
          const initial = provider.rss(),
            initialViewer = group.rss();
          const before = bytes();
          group.send(phase, 10);
          await group.read("connected");
          const traffic = bytes() - before;
          provider.send(0, 0);
          const [finish, endHeap, active] = JSON.parse(await provider.read());
          const [readerEnd, readerEndHeap] = await readerStats();
          assert.equal(active, phase === "dial" ? 0 : batch * 10);
          appendFileSync(
            output,
            JSON.stringify({
              language,
              phase,
              batch,
              connections: 10,
              traffic,
              cpuUs: finish - start,
              allocated: endHeap - heap,
              rssChange: provider.rss() - initial,
              readerCpuUs: readerEnd - readerStart,
              readerAllocated: readerEndHeap - readerHeap,
              readerRssChange: group.rss() - initialViewer,
            }) + "\n",
          );
        }
      }
      return;
    }
    const baseline = provider.rss();
    let connected = 0,
      nextWindow = 0;
    let reads = 0;
    const registryMonitor = registry ? await runtime.connectNats() : undefined;
    if (registryMonitor) {
      registryMonitor.subscribe(
        "$JS.API.STREAM.MSG.GET.KV_TRELLIS_AUTH_MATERIAL",
        {
          callback(error, msg) {
            if (error) throw error;
            if (
              msg
                .json()
                .last_by_subj?.startsWith("$KV.TRELLIS_AUTH_MATERIAL.context.")
            )
              reads++;
          },
        },
      );
      await registryMonitor.flush();
    }
    const sizes = fanout
      ? [1, 32]
      : registry
        ? [100, 300]
        : boundary
          ? [256]
          : pooled || readers
            ? [1000]
            : shared
              ? [10, 64, 100, 1000]
              : mode === "live"
                ? [100, 1000]
                : [1, 10, 64];
    for (const size of sizes) {
      // One connection per reader process in both languages. Keep discovery
      // and subscription setup outside the timed publication windows.
      while (connected < size) {
        if (fanout) {
          const batch = Math.min(8, size - connected);
          await Promise.all(
            Array.from({ length: batch }, async () => {
              const reader = await launch("viewer", viewer.seed);
              if (language === "node") {
                reader.send("connect", 1);
                await reader.read("connected");
              }
            }),
          );
          connected += batch;
          continue;
        }
        // Respect the installation's per-IP discovery budget. All clients use
        // loopback, including the setup tools. Pace only the setup phase.
        while (performance.now() < nextWindow)
          await delay(nextWindow - performance.now());
        const windowStart = performance.now();
        const end = Math.min(
          size,
          connected +
            (connected % 50 ? 50 - (connected % 50) : pooled ? 200 : 100),
        );
        const starts = [];
        for (let i = connected; i < end; i += 50) starts.push(i);
        await Promise.all(
          starts.map(async (i) => {
            const group =
              i % 50 ? viewers.at(-1) : await launch("viewer", viewer.seed);
            if (pooled) {
              group.send("dial", 5);
              await group.read("connected");
            }
            for (let k = i; k < Math.min(i + 50, end); k += 10) {
              if (pooled) group.send("open", 10, 10);
              else group.send("connect", Math.min(10, end - k));
              await group.read("connected");
            }
          }),
        );
        connected = end;
        console.error("connected", connected);
        if (registry) console.error("authority reads so far", reads);
        if (
          (mode === "live" || mode === "events" || broadcast) &&
          !pooled &&
          connected % 100 === 0 &&
          connected < 1000
        )
          nextWindow = windowStart + 65000;
      }
      if (boundary) {
        provider.send(0, 0);
        const [, , active] = JSON.parse(await provider.read());
        assert.equal(active, size);
        const probe = viewers.at(-1);
        probe.send("probe");
        const result = await probe.read();
        console.error("opening 257", result);
        viewers[0].send("release");
        await viewers[0].read("released");
        const closedAt = performance.now();
        probe.send("probeAgain");
        const afterRelease = await probe.read();
        const elapsedMs = performance.now() - closedAt;
        console.error("after release", afterRelease);
        // Contrast the immediate attempt with a separate opening after the
        // protocol's five-second close exchange. Preserve both outcomes.
        await delay(Math.max(1, 5100 - elapsedMs));
        const probeAtMs = performance.now() - closedAt;
        probe.send("probeAgain");
        const afterCloseExchange = await probe.read();
        console.error("after close exchange", afterCloseExchange);
        appendFileSync(
          output,
          JSON.stringify({
            language,
            active,
            result,
            afterRelease,
            elapsedMs,
            probeAtMs,
            afterCloseExchange,
          }) + "\n",
        );
        return;
      }
      if (!shared && size === 64) {
        viewers[0].send("limit");
        await viewers[0].read("trellis.live.resource_exhausted");
        console.error("opening 65 refused");
      }
      const monitor = await runtime.connectNats();
      const subjects = new Set();
      let frames = 0,
        body = 0;
      const sub = monitor.subscribe(
        core
          ? subject
          : broadcast
            ? "broadcast.v1.*.Position.*"
            : shared
              ? "events.v1.*.Alpha"
              : "live.v1.>",
        {
          callback(err, msg) {
            if (err) throw err;
            if (shared || msg.data[0] === 0x44 || msg.data[0] === 0x47) {
              subjects.add(msg.subject);
              frames++;
              body += msg.data.length;
            }
          },
        },
      );
      await monitor.flush();
      for (let run = 0; run <= 3; run++) {
        if (readers && run) {
          const [before, alloc] = await readerStats();
          const initial = bytes();
          const start = performance.now();
          await delay(4500);
          const durationMs = performance.now() - start;
          const traffic = bytes() - initial;
          const [end, allocated] = await readerStats();
          appendFileSync(
            output + ".idle",
            JSON.stringify({
              run,
              durationMs,
              traffic,
              readerCpuUs: end - before,
              readerAllocated: allocated - alloc,
            }) + "\n",
          );
        }
        for (const [count, period] of run
          ? [...(size === 1000 ? [[10, 500]] : []), [40, 50], [64, 0]]
          : [[8, 0]]) {
          const [readerCpu, readerAlloc] = await readerStats();
          await Promise.all(
            viewers.map((v) => {
              v.send("read", count);
              return v.read("reading");
            }),
          );
          provider.send(0, 0);
          const [cpu, alloc, active] = JSON.parse(await provider.read());
          assert.equal(active, shared ? 0 : size);
          const initialReads = reads;
          const wire = bytes();
          provider.send(count, period);
          const ages = (
            await Promise.all(
              viewers.map(async (v) => JSON.parse(await v.read())),
            )
          ).flat();
          const traffic = bytes() - wire;
          provider.send(0, 0);
          const [endCpu, endAlloc] = JSON.parse(await provider.read());
          const [afterCpu, afterAlloc] = await readerStats();
          assert.equal(ages.length, size * count);
          if (run === 0) {
            await sub.drain();
            await monitor.close();
            assert.equal(frames, shared ? count : ages.length);
            assert.equal(subjects.size, shared ? 1 : size);
            continue;
          }
          ages.sort((a, b) => a - b);
          const percentile = (p) => ages[Math.ceil(ages.length * p) - 1];
          const row = {
            language,
            delivery: shared ? mode : "live",
            connections: pooled ? size / 10 : size,
            size,
            run,
            count,
            period,
            ...(fanout ? { delivered: ages.length } : {}),
            baseline,
            rss: provider.rss(),
            frames,
            subjects: subjects.size,
            frameBytes: body / frames,
            readerCpuUs: afterCpu - readerCpu,
            readerAllocated: afterAlloc - readerAlloc,
            readerRssIncrease: viewers.reduce(
              (sum, v) => sum + v.rss() - v.base,
              0,
            ),
            cpuUs: endCpu - cpu,
            allocated: endAlloc - alloc,
            traffic,
            ...(registry ? { authorityReads: reads - initialReads } : {}),
            p50: percentile(0.5),
            p95: percentile(0.95),
            p99: percentile(0.99),
            max: ages.at(-1),
          };
          console.error(size, run, period, row.p95.toFixed(2));
          appendFileSync(output, JSON.stringify(row) + "\n");
        }
      }
    }
    if (silence) {
      const { measureSilence } = await import("./silence.mjs");
      await measureSilence(runtime, viewers, bytes, output);
    }
    await registryMonitor?.close();
  } catch (error) {
    failures.push(error);
  } finally {
    // Keep the first delivery failure even when clients also fail to close.
    const stopped = await Promise.allSettled(viewers.map((v) => v.stop()));
    for (const result of stopped)
      if (result.status === "rejected") failures.push(result.reason);
    if (provider) await provider.stop().catch((error) => failures.push(error));
    if (failures.length)
      throw new AggregateError(failures, "Observer benchmark failed", {
        cause: failures[0],
      });
  }
});
