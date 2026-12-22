// Split-process signed Watch. Run from the repo root in plain Node on Linux.
import assert from "node:assert/strict";
import { execFileSync, fork } from "node:child_process";
import { createPublicKey, verify } from "node:crypto";
import { Worker } from "node:worker_threads";
import { channel } from "node:diagnostics_channel";
import { once } from "node:events";
import { readFileSync, readdirSync, realpathSync } from "node:fs";
import { mkdir, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { connect, credsAuthenticator } from "@nats-io/transport-node";
import { ok } from "@oatscenter/result";
import { TrellisService } from "@oatscenter/trellis/service";
import { z } from "zod";
import { loadHttpTls } from "../../../benchmarks/runtime/http_security.ts";
import {
  apps,
  participants,
} from "../../../integration/fixtures/runtime/packages/runtime-trellis/index.js";
import { withTrellisRuntime } from "../../../ts/integration/_support/runtime.ts";
import {
  Data,
  watchHash,
  groupSize,
  values,
  longWatch,
  prepareTls,
  startSignedProvider,
  connectGrpc,
  connectGrpcEdge,
  signedQuery,
} from "./signed.mjs";

import { retainedVerifier } from "./verifier.mjs";

const strict = new Set(["core", "grpc-pool", "grpc-single", "grpc-strict"]);
const defaults = ["grpc-pool", "live"];

async function provide() {
  const [{ dir, trellisUrl, seed, broker }] = await once(process, "message");
  await using cleanup = new AsyncDisposableStack();
  const service = await TrellisService.connect({
    participant: participants.Provider.participant,
    name: "comparison",
    seed,
    trellisUrl,
  }).orThrow();
  const exit = service.wait();
  cleanup.defer(async () => {
    await service.stop();
    await exit;
  });
  await service.handleEcho(({ input }) => ok(input));
  // The long run starts with a ready source. Keep setup of the full input
  // outside first-reading latency, even at sixteen simultaneous opens.
  const readings = longWatch ? values.map((value) => ({ value })) : undefined;
  await service.handleWatch(async ({ emitReady }) => {
    await emitReady(readings ?? values.map((value) => ({ value }))).orThrow();
  });
  const tls = await loadHttpTls(dir);
  const producer = await startSignedProvider(tls, cleanup);
  if (broker) {
    const nc = await connect({
      servers: broker.url,
      authenticator: credsAuthenticator(broker.creds),
    });
    cleanup.defer(() => nc.close());
    let turn;
    nc.subscribe("bench.request", {
      callback: async (err, msg) => {
        if (err) throw err;
        const query = Data.service.Watch.requestDeserialize(
          Buffer.from(msg.data),
        );
        assert(query.proofs && msg.reply === `bench.watch.${query.nonce}`);
        let sent = 0;
        for (const group of producer.groups(query)) {
          nc.publish(msg.reply, Data.service.Watch.responseSerialize(group));
          const before = sent;
          sent += group.values.length;
          if (!before || Math.floor(before / 8) !== Math.floor(sent / 8)) {
            turn ??= new Promise((resolve) =>
              setImmediate(() => {
                turn = undefined;
                resolve();
              }),
            );
            await turn;
          }
        }
        nc.publish(msg.reply);
      },
    });
    await nc.flush();
  }
  const done = once(process, "disconnect");
  process.send({
    port: producer.port,
    key: producer.provider.publicKey.export({ format: "jwk" }),
  });
  await done;
}

// Only the benchmark uses these isolated testkit credentials. Derive the
// reply subject from the authenticated nonce and check the full stream below.
async function* coreWatch(nc, query) {
  const reply = `bench.watch.${query.nonce}`;
  const sub = nc.subscribe(reply);
  try {
    nc.publish("bench.request", Data.service.Watch.requestSerialize(query), {
      reply,
    });
    for await (const msg of sub) {
      if (!msg.data.length) return;
      yield Data.service.Watch.responseDeserialize(
        Buffer.from(msg.data.buffer, msg.data.byteOffset, msg.data.byteLength),
      );
    }
    throw new Error("Core NATS stream closed before completion");
  } finally {
    sub.unsubscribe();
  }
}

async function watch(
  path,
  { caller, nc, grpc, tls, publicKey, verifier, grpcVerify },
  handoffs,
) {
  let count = 0,
    first,
    last;
  const check = (value) => {
    assert.equal(value, values[count]);
    handoffs?.push(performance.now());
    if (++count === 1) first = performance.now();
    if (count === values.length) last = performance.now();
  };
  const start = performance.now();
  if (path === "live-batch") {
    const live = await caller.watch({}).orThrow();
    for await (const batch of live.batches())
      for (const item of batch) check(item.value);
  } else if (path === "live") {
    for await (const item of await caller.watch({}).orThrow())
      check(item.value);
  } else {
    const plain = path === "grpc-plain";
    const single = plain || path === "grpc-single";
    const { hash, q } = signedQuery(
      "Watch",
      single ? "single" : "",
      tls,
      !plain,
    );
    let firstIndex = 0;
    const pending = [];
    const deliver = async () => {
      const { readings, verified } = pending.shift();
      assert(await verified);
      for (const value of readings) check(value);
    };
    for await (const { values: readings, signature } of path === "core"
      ? coreWatch(nc, q)
      : grpc.Watch(q)) {
      assert(firstIndex < values.length);
      assert.equal(
        readings.length,
        firstIndex === 0 || single
          ? 1
          : Math.min(groupSize, values.length - firstIndex),
      );
      if (plain) {
        for (const value of readings) check(value);
        firstIndex += readings.length;
        continue;
      }
      const digest = watchHash(hash, firstIndex, readings);
      if (path === "core" || path === "grpc-pool" || path === "grpc-single") {
        pending.push({ readings, verified: grpcVerify(signature, digest) });
        // Never hold the first handoff for later replies. Bound lookahead
        // after it and release only the verified prefix in stream order.
        if (firstIndex === 0 || pending.length === 4) await deliver();
      } else {
        if (path === "grpc-strict")
          verifier.verifyProofDigest(signature, digest);
        else
          assert(
            verify(
              null,
              digest,
              publicKey,
              Buffer.from(signature, "base64url"),
            ),
          );
        for (const value of readings) check(value);
      }
      firstIndex += readings.length;
    }
    while (pending.length) await deliver();
  }
  const end = performance.now();
  assert.equal(count, values.length);
  return [start, first - start, last - start, end - start];
}

// Locate only processes started by this installation. Node's testkit uses
// a managed broker, so it can be a grandchild of the benchmark process.
function processes(pid) {
  const children = new Map();
  for (const task of readdirSync(`/proc/${pid}/task`)) {
    try {
      const ids = readFileSync(
        `/proc/${pid}/task/${task}/children`,
        "utf8",
      ).trim();
      if (!ids) continue;
      for (const id of ids.split(" "))
        children.set(realpathSync(`/proc/${id}/exe`), id);
    } catch (e) {
      if (e.code !== "ENOENT") throw e;
    }
  }
  return children;
}

async function run(
  runtime,
  run,
  seconds,
  windows,
  streams,
  traces,
  gaps,
  writes,
  paths,
) {
  await using cleanup = new AsyncDisposableStack();
  const { seed } = await runtime.registerService({
    name: "comparison",
    contract: participants.Provider.participant,
  });
  const dir = join(runtime.workdir, "signed-load");
  await prepareTls(dir);
  const tls = await loadHttpTls(dir);
  const child = fork(import.meta.filename, ["provider"], {
    serialization: "advanced",
    env: { ...process.env, NODE_EXTRA_CA_CERTS: runtime.caCertificatePath },
  });
  const exit = once(child, "exit");
  cleanup.defer(async () => {
    if (child.connected) child.disconnect();
    const deadline = setTimeout(() => child.kill("SIGKILL"), 15000);
    try {
      const [code, signal] = await exit;
      assert.equal(code, 0, signal ?? "provider failed");
    } finally {
      clearTimeout(deadline);
    }
  });
  const ready = once(child, "message", { signal: AbortSignal.timeout(45000) });
  child.send({
    dir,
    trellisUrl: runtime.trellisUrl,
    broker: paths.includes("core")
      ? {
          url: runtime.natsUrl,
          creds: await runtime.natsCredentials("trellis"),
        }
      : undefined,
    seed,
  });
  const [{ port, key }] = await Promise.race([
    ready,
    exit.then(() => {
      throw Error("provider ended before ready");
    }),
  ]);
  const caller = await runtime.connectClient({
    name: "observer",
    contract: apps.TransferCaller.request,
  });
  cleanup.defer(() => caller.connection.close());
  const nc = await runtime.connectNats();
  const grpc = connectGrpc(port, tls, cleanup);
  const viaEdge = paths.some((path) => path.endsWith("-edge"));
  const edge = viaEdge
    ? await connectGrpcEdge(dir, port, tls, cleanup)
    : undefined;
  assert(!viaEdge || edge, "set CONTROL_GRPC_EDGE for routed paths");
  const modes = paths.map((path) => path.replace(/-edge$/, ""));
  const clients = {
    caller,
    nc,
    grpc,
    tls,
    verifier: modes.some((path) => strict.has(path))
      ? await retainedVerifier(key.x)
      : undefined,
    publicKey: createPublicKey({ key, format: "jwk" }),
  };
  if (clients.verifier) cleanup.defer(() => clients.verifier.release());
  if (
    modes.includes("core") ||
    modes.includes("grpc-pool") ||
    modes.includes("grpc-single")
  ) {
    // Match Live's two lanes and capacity. Workers process synchronous
    // verifyProofDigest calls in FIFO order. Any failed check aborts the run.
    const workers = await Promise.all(
      [0, 1].map(async () => {
        const worker = new Worker(
          new URL("./grpc-worker.mjs", import.meta.url),
          { workerData: key.x },
        );
        cleanup.defer(() => worker.terminate());
        const pending = [];
        assert.deepEqual(await once(worker, "message"), ["ready"]);
        worker.on("message", (valid) => pending.shift()(valid));
        return { worker, pending };
      }),
    );
    let cursor = 0;
    clients.grpcVerify = (signature, digest) => {
      const { worker, pending } = workers[cursor++ % workers.length];
      if (pending.length >= 32) {
        clients.verifier.verifyProofDigest(signature, digest);
        return true;
      }
      return new Promise((resolve) => {
        pending.push(resolve);
        const copy = new Uint8Array(digest);
        worker.postMessage({ signature, digest: copy }, [copy.buffer]);
      });
    };
  }
  const routed = edge && { ...clients, grpc: edge.grpc };
  const children = processes(process.pid);
  const server = children.get(
    realpathSync(z.string().parse(process.env.TRELLIS_TEST_SERVER_BIN)),
  );
  assert(server, "missing testkit server");
  const pidFile = join(
    runtime.workdir,
    "config",
    "trellis",
    "var",
    "run",
    "nats-server.pid",
  );
  const nats = z.coerce
    .number()
    .int()
    .positive()
    .parse(readFileSync(pidFile, "utf8").trim());
  assert.match(readFileSync(`/proc/${nats}/comm`, "utf8"), /^nats-server/);
  console.error(
    execFileSync(`/proc/${nats}/exe`, ["--version"], {
      encoding: "utf8",
    }).trim(),
  );
  const hz = Number(execFileSync("getconf", ["CLK_TCK"]));
  // Linux syscw covers every descriptor in the process. Read at window
  // boundaries so counters add no per-frame hooks to the transport.
  const writeCounts = () =>
    [process.pid, child.pid].map((pid) => {
      const io = readFileSync(`/proc/${pid}/io`, "utf8");
      const calls = /^syscw: (\d+)$/m.exec(io);
      const bytes = /^wchar: (\d+)$/m.exec(io);
      assert(calls && bytes);
      return [Number(calls[1]), Number(bytes[1])];
    });
  const cpu = () =>
    [process.pid, child.pid, nats, server, edge?.pid].map((pid) => {
      if (pid === undefined) return 0;
      const stat = readFileSync(`/proc/${pid}/stat`, "utf8");
      const fields = stat.slice(stat.lastIndexOf(")") + 2).split(" ");
      return ((Number(fields[11]) + Number(fields[12])) * 1000) / hz;
    });

  // Use separate diagnostic calls for wire counts and delivery gaps.
  // The observer only records matching Live replies in this isolated runtime.
  const replies = new Set();
  const observe = (err, msg) => {
    if (err) throw err;
    if (msg.subject.startsWith("_INBOX.") && !replies.delete(msg.subject))
      return;
    if (msg.reply) replies.add(msg.reply);
    if (msg.data[0] === 0x44 || msg.data[0] === 0x47) {
      assert(!msg.headers && msg.data.length > 105);
      const seq = Buffer.from(msg.data).readBigUInt64BE(1);
      traces.push([run, "data", "", seq, msg.data.length, 0].join(","));
      return;
    }
    if (msg.data[0] === 0x43) {
      assert(!msg.headers && !msg.reply && msg.data.length === 113);
      const cursor = Buffer.from(msg.data).readBigUInt64BE(9);
      traces.push([run, "credit", "", cursor, msg.data.length, 0].join(","));
      return;
    }
    assert(msg.headers?.get("proof") || msg.headers?.get("trellis-live-proof"));
    const body = msg.json();
    traces.push(
      [
        run,
        body.type,
        body.action ?? body.code ?? "",
        body.seq ?? body.consumedSeq ?? "",
        msg.data.length,
        msg.headers?.encode().length ?? 0,
      ].join(","),
    );
  };
  if (!longWatch) {
    const routes = nc.subscribe("live.v1.>", { callback: observe });
    const responses = nc.subscribe("_INBOX.trellis.*.*", { callback: observe });
    await nc.flush();
    await watch("live", clients);
    await nc.flush();
    routes.unsubscribe();
    responses.unsubscribe();
    await nc.flush();
    for (const path of ["grpc", "live"]) {
      for (let stream = 1; stream <= 12; stream++) {
        const handoffs = [];
        await watch(path, clients, handoffs);
        for (let i = 1; i < handoffs.length; i++) {
          gaps.push(
            [
              run,
              path,
              stream,
              i,
              (handoffs[i] - handoffs[i - 1]).toFixed(6),
            ].join(","),
          );
        }
      }
    }
  }
  if (seconds === "gaps") return;
  const profiles = channel("trellis.benchmark.watch");
  const levels = longWatch ? [1, 16] : [1, 4, 8, 16];
  const startPath = (run - 1) % paths.length;
  const order = edge
    ? [...paths.slice(startPath), ...paths.slice(0, startPath)]
    : run % 2
      ? paths
      : paths.toReversed();
  for (let i = 0; i < levels.length; i++) {
    const concurrency = levels[(i + run - 1) % levels.length];
    for (const path of order) {
      // Both routes exercise the identical request and verification loop.
      const mode = path.replace(/-edge$/, "");
      const endpoints = path === mode ? clients : routed;
      for (const warmup of [true, false]) {
        if (longWatch && warmup && i > 0) continue;
        const samples = [];
        // An optional preload can sample threads outside the timed window.
        let finish;
        if (!warmup && profiles.hasSubscribers) {
          const window = { run, path, concurrency };
          profiles.publish(window);
          finish = await window.start?.();
        }
        const initialWrites = writeCounts();
        const before = cpu();
        const startNs = process.hrtime.bigint();
        const start = performance.now();
        const duration = (warmup ? 1 : seconds) * 1000;
        const lanes = Array.from(
          { length: warmup && longWatch ? 1 : concurrency },
          async () => {
            do {
              const [t, first, last, end] = await watch(mode, endpoints);
              samples.push([t - start, first, last, end]);
            } while (!longWatch && performance.now() - start < duration);
          },
        );
        let timer;
        try {
          await Promise.race([
            Promise.all(lanes),
            new Promise((_, reject) => {
              timer = setTimeout(
                () => reject(Error(path + " window stalled")),
                longWatch ? 120000 : duration + 10000,
              );
            }),
          ]);
        } finally {
          clearTimeout(timer);
        }
        const elapsed = (performance.now() - start) / 1000;
        const usage = cpu().map((ms, i) => ms - before[i]);
        if (warmup) continue;
        const finalWrites = writeCounts();
        if (process.execArgv.includes("--cpu-prof")) {
          console.error(
            [
              "profile",
              run,
              path,
              concurrency,
              process.pid,
              child.pid,
              startNs,
              Math.round(elapsed * 1e9),
            ].join(","),
          );
        }
        if (finish) await finish(samples.length * values.length);
        for (const [i, [calls, bytes]] of finalWrites.entries()) {
          writes.push(
            [
              run,
              path,
              concurrency,
              i === 0 ? "caller" : "provider",
              samples.length,
              calls - initialWrites[i][0],
              bytes - initialWrites[i][1],
            ].join(","),
          );
        }
        windows.push(
          [
            run,
            path,
            concurrency,
            samples.length,
            values.length,
            elapsed,
            ...usage,
          ].join(","),
        );
        for (const sample of samples)
          streams.push([run, path, concurrency, ...sample].join(","));
        console.error(
          run,
          path,
          concurrency,
          Math.round((samples.length * values.length) / elapsed),
          "items/s",
        );
      }
    }
  }
}

if (process.argv[2] === "provider") await provide();
else {
  const [dir, seconds, runs, ...selected] = z
    .tuple([
      z.string().min(1),
      z.union([z.literal("gaps"), z.coerce.number().int().positive()]),
      z.coerce.number().int().positive(),
    ])
    .rest(
      z.enum([
        ...defaults,
        "grpc",
        "live-batch",
        "core",
        "grpc-strict",
        "grpc-single",
        "grpc-plain",
        "grpc-single-edge",
        "grpc-plain-edge",
        "grpc-edge",
        "grpc-pool-edge",
        "grpc-strict-edge",
      ]),
    )
    .parse(process.argv.slice(2));
  const paths = selected.length ? selected : defaults;
  await mkdir(dir, { recursive: true });
  const writes = ["run,path,concurrency,side,streams,syscw,wchar"];
  const windows = [
    "run,path,concurrency,streams,items_per_stream,elapsed_s,caller_ms,provider_ms,nats_ms,server_ms,proxy_ms",
  ];
  const streams = ["run,path,concurrency,start_ms,first_ms,last_ms,end_ms"];
  const gaps = ["run,path,stream,after_item,gap_ms"];
  const traces = ["run,type,action_or_code,seq,body_bytes,header_bytes"];
  for (let n = 1; n <= runs; n++) {
    await withTrellisRuntime((runtime) =>
      run(runtime, n, seconds, windows, streams, traces, gaps, writes, paths),
    );
    const outputs =
      seconds === "gaps"
        ? { traces, gaps }
        : { windows, streams, traces, gaps, process_writes: writes };
    for (const [file, rows] of Object.entries(outputs))
      await writeFile(join(dir, file + ".csv"), rows.join("\n") + "\n");
  }
}
