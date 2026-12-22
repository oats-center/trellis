// One producer, one observer, fresh brokers and sidecars for each run.
import assert from "node:assert/strict";
import { execFileSync, spawn } from "node:child_process";
import { randomBytes, sign, verify } from "node:crypto";
import { once } from "node:events";
import { tmpdir } from "node:os";
import { mkdir, mkdtemp, rm, readFile, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import { join, resolve } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { createInbox, deadline } from "@nats-io/nats-core";
import { TrellisService } from "@oatscenter/trellis/service";
import { connectAsync } from "mqtt";
import { z } from "zod";
import {
  generateHttpTls,
  loadHttpTls,
} from "../../../benchmarks/runtime/http_security.ts";
import {
  apps,
  participants,
} from "../../../integration/fixtures/runtime/packages/runtime-trellis/index.js";
import { withTrellisRuntime } from "../../../ts/integration/_support/runtime.ts";

const { MOSQUITTO, DAPRD } = z
  .object({
    MOSQUITTO: z.string().default("mosquitto"),
    DAPRD: z.string().default("daprd"),
  })
  .parse(process.env);
const [, , output, repetitions = "5", runtimeName = "node"] = process.argv;
assert(["node", "rust", "field"].includes(runtimeName));
assert(output && Number.isInteger(+repetitions) && +repetitions > 0);
const host = "127.0.0.1";
const windowStudy = runtimeName !== "field" && process.argv[5] === "window";
const paths = windowStudy
  ? ["live", "nats-signed"]
  : ["mqtt", "dapr", "live", "mqtt-signed", "dapr-signed", "nats-signed"];
const rows = [
  runtimeName === "field"
    ? ["node-fleet", "rust-fleet"].includes(process.argv[6])
      ? "run,sdk,viewers,outage_ms,attempts_during_cut,last_accept_ms,last_admission_ms,provider_sub_ms,viewer,fresh_ms"
      : [
            "node-download",
            "rust-download",
            "node-download-direct",
            "rust-download-direct",
          ].includes(process.argv[6])
        ? "run,sdk,phase,bytes,grant_ms,download_ms,total_ms"
        : ["node-open", "rust-open"].includes(process.argv[6])
          ? "run,first_request_ms,provider_sub_ms,no_responders,successful_request_ms,offer_ms,fresh_ms"
          : process.argv[6] === "rust-profile"
            ? "run,outage_ms,attempts_during_cut,restore_to_dial_ms,restore_to_fresh_ms"
            : "run,path,phase,index,send_ms,receive_ms,bytes,restore_ms,connected_ms"
    : "run,path,mode,index,send_ms,receive_ms,arrival",
];
const topics = { mqtt: "direct", dapr: "sidecar" };

async function port(app) {
  const server = app ?? createServer();
  server.listen(0, host);
  await once(server, "listening");
  const { port } = server.address();
  if (!app) await new Promise((resolve) => server.close(resolve));
  return port;
}

async function measure(runtime, run) {
  await using cleanup = new AsyncDisposableStack();
  const workdir =
    runtime?.workdir ?? (await mkdtemp(join(tmpdir(), "survey-")));
  if (!runtime)
    cleanup.defer(() => rm(workdir, { recursive: true, force: true }));
  const dir = join(workdir, "platform");
  await generateHttpTls(dir);
  const tls = await loadHttpTls(dir);
  const broker = await port();
  let failure;
  const fail = (error) => {
    failure ??= error;
  };
  let deliver;
  function launch(bin, args) {
    const child = spawn(bin, args, {
      cwd: dir,
      stdio: ["ignore", "inherit", "inherit"],
    });
    const done = once(child, "exit");
    let stopping = false;
    done.then(([code, signal]) => {
      if (!stopping) fail(Error(`${bin} stopped: ${code ?? signal}`));
    }, fail);
    cleanup.defer(async () => {
      stopping = true;
      child.kill();
      try {
        await deadline(done, 5000);
      } catch {
        child.kill("SIGKILL");
        await done;
      }
    });
  }
  await writeFile(
    join(dir, "mosquitto.conf"),
    [
      `listener ${broker} ${host}`,
      "allow_anonymous true",
      "require_certificate true",
      "set_tcp_nodelay true",
      "cafile ca.pem",
      "certfile server.pem",
      "keyfile server.key",
      "log_type notice",
      "",
    ].join("\n"),
  );
  launch(MOSQUITTO, ["-c", "mosquitto.conf"]);
  if (runtimeName === "field") {
    const { field } = await import("./link.mjs");
    await field(
      runtime,
      broker,
      tls,
      run,
      rows,
      process.argv[5],
      process.argv[6],
    );
    if (failure) throw failure;
    return;
  }
  let writer, appPort, rust;
  if (!runtime) {
    appPort = await port();
    const program = resolve("target/release/survey-telemetry");
    rust = spawn(
      program,
      [
        dir,
        String(broker),
        String(appPort),
        String(run),
        ...(windowStudy ? ["window"] : []),
      ],
      {
        stdio: ["pipe", "inherit", "inherit"],
      },
    );
    const done = once(rust, "exit");
    done.then(([code]) => {
      if (code !== 0) fail(Error("Rust peer exited " + code));
    }, fail);
    cleanup.defer(async () => {
      if (rust.exitCode === null) rust.kill();
      await done;
    });
    rust.done = done;
  } else {
    const connect = async (clientId) => {
      const client = await connectAsync(`mqtts://${host}:${broker}`, {
        clientId,
        protocolVersion: 5,
        clean: true,
        reconnectPeriod: 0,
        connectTimeout: 3000,
        ca: tls.ca,
        cert: tls.clientCert,
        key: tls.clientKey,
      });
      client.on("error", fail);
      client.stream.setNoDelay(true);
      cleanup.defer(() => client.endAsync(true));
      return client;
    };
    let reader;
    for (let n = 0; !reader; n++) {
      try {
        reader = await connect("observer");
      } catch (error) {
        if (n >= 50 || error.code !== "ECONNREFUSED") throw error;
        await delay(25);
      }
    }
    writer = await connect("sensor");
    const [grant] = await reader.subscribeAsync(topics.mqtt, { qos: 1 });
    assert.equal(grant.qos, 1);
    reader.on("message", (topic, bytes, packet) => {
      try {
        assert.equal(topic, topics.mqtt);
        assert.equal(packet.qos, 1);
        deliver(JSON.parse(bytes));
      } catch (e) {
        fail(e);
      }
    });
    const app = createServer(async (req, res) => {
      try {
        if (req.url === "/dapr/subscribe") {
          res.setHeader("content-type", "application/json");
          res.end(
            JSON.stringify([
              { pubsubname: "survey", topic: topics.dapr, route: "/read" },
            ]),
          );
          return;
        }
        if (req.url !== "/read") {
          res.writeHead(404).end();
          return;
        }
        const chunks = [];
        for await (const chunk of req) chunks.push(chunk);
        const event = JSON.parse(Buffer.concat(chunks));
        assert.equal(event.topic, topics.dapr);
        deliver(event.data);
        res.writeHead(204).end();
      } catch (error) {
        fail(error);
        res.writeHead(500).end();
      }
    });
    appPort = await port(app);
    cleanup.defer(
      () =>
        new Promise((resolve) => {
          app.close(resolve);
          app.closeAllConnections();
        }),
    );
  }
  const resources = join(dir, "resources");
  await mkdir(resources);
  const metadata = Object.entries({
    url: `ssl://${host}:${broker}`,
    qos: "1",
    retain: "false",
    cleanSession: "true",
    caCert: tls.ca.toString(),
    clientCert: tls.clientCert.toString(),
    clientKey: tls.clientKey.toString(),
  }).map(([name, value]) => ({ name, value }));
  await writeFile(
    join(resources, "mqtt.yaml"),
    JSON.stringify({
      apiVersion: "dapr.io/v1alpha1",
      kind: "Component",
      metadata: { name: "survey" },
      spec: { type: "pubsub.mqtt", version: "v1", metadata },
    }),
    { mode: 0o600 },
  );
  let publish;
  for (const name of windowStudy ? [] : ["viewer", "publisher"]) {
    const http = await port();
    launch(DAPRD, [
      "--app-id",
      name,
      "--resources-path",
      resources,
      "--enable-metrics=false",
      "--dapr-listen-addresses",
      host,
      "--dapr-internal-grpc-listen-address",
      host,
      "--dapr-public-listen-address",
      host,
      "--dapr-public-port",
      String(await port()),
      "--dapr-http-port",
      String(http),
      "--dapr-grpc-port",
      String(await port()),
      "--dapr-internal-grpc-port",
      String(await port()),
      "--log-level",
      "warn",
      ...(name === "viewer" ? ["--app-port", String(appPort)] : []),
    ]);
    const base = `http://${host}:${http}/v1.0`;
    const limit = performance.now() + 15000;
    for (;;) {
      if (failure) throw failure;
      const health = await fetch(base + "/healthz", {
        signal: AbortSignal.timeout(1000),
      }).catch(() => undefined);
      if (health?.ok) break;
      await health?.body?.cancel();
      assert(performance.now() < limit, name + " sidecar not ready");
      await delay(50);
    }
    publish = base + "/publish/survey/" + topics.dapr;
  }

  if (rust) {
    rust.stdin.end((publish ?? "") + "\n");
    const [code] = await deadline(rust.done, 90000);
    assert.equal(code, 0);
    if (failure) throw failure;
    rows.push((await readFile(join(dir, "rust.csv"), "utf8")).trimEnd());
    return;
  }

  const identity = await runtime.registerService({
    name: "sensor",
    contract: participants.Provider.participant,
  });
  const service = await TrellisService.connect({
    trellisUrl: runtime.trellisUrl,
    participant: participants.Provider.participant,
    seed: identity.seed,
  }).orThrow();
  const exit = service.wait();
  cleanup.defer(async () => {
    await service.stop();
    await exit;
  });
  let source;
  await service.handleWatch(({ emit }) =>
    source((value) => emit({ value }).orThrow()),
  );
  const caller = await runtime.connectClient({
    name: "viewer",
    contract: apps.TransferCaller.request,
  });
  cleanup.defer(() => caller.connection.close());

  const publisher = await runtime.connectNats();
  cleanup.defer(() => publisher.close());
  const receiver = await runtime.connectNats();
  cleanup.defer(() => receiver.close());
  const subject = createInbox();
  receiver.subscribe(subject, {
    callback(error, msg) {
      try {
        if (error) throw error;
        deliver(msg.json());
      } catch (e) {
        fail(e);
      }
    },
  });
  await receiver.flush();
  if (windowStudy)
    execFileSync("bash", ["paper/experiments/platform/run-window.sh", "start"]);

  for (let i = 0; i < paths.length; i++) {
    const path = paths[(i + run - 1) % paths.length];
    const [transport, signed] = path.split("-");
    const modes = windowStudy
      ? [
          ["warm", 256, 0],
          ["w63", 63, 0],
          ["w64", 64, 0],
          ["w65", 65, 0],
          ["w128", 128, 0],
          ["w256", 256, 0],
          ["w512", 512, 0],
          ["w1024", 1024, 0],
        ]
      : [
          ["warm", 32, 0],
          ["paced", 100, 50],
          ["burst", 256, 0],
          ["parallel", 256, 0],
        ];
    for (const [mode, count, interval] of modes) {
      if (mode === "parallel" && (transport === "live" || transport === "nats"))
        continue;
      const nonce = randomBytes(12).toString("hex");
      const values = Array.from({ length: count }, (_, i) =>
        `${nonce}-${String(i).padStart(4, "0")}`.padEnd(128, "x"),
      );
      const sent = [],
        seen = new Map();
      const complete = Promise.withResolvers();
      deliver = ({ value, signature }) => {
        if (signed)
          assert(
            verify(
              null,
              Buffer.from(value),
              tls.verifyingKey,
              Buffer.from(signature, "base64url"),
            ),
          );
        const index = Number(value.slice(25, 29));
        assert.equal(value, values[index]);
        assert(!seen.has(index), "duplicate delivery");
        seen.set(index, performance.now());
        if (seen.size === count) complete.resolve();
      };
      source = async (send) => {
        const start = performance.now();
        // Emitting concurrently on a Watch is forbidden. Exercise the
        // separate pipelined publish APIs only on the broker controls.
        if (mode === "parallel") {
          for (let i = 0; i < count; i += 16) {
            await Promise.all(
              values.slice(i, i + 16).map((value) => {
                sent.push(performance.now());
                return send(value);
              }),
            );
          }
          return;
        }
        for (const [i, value] of values.entries()) {
          const wait = start + interval * i - performance.now();
          if (wait > 0) await delay(wait);
          sent.push(performance.now());
          await send(value);
        }
      };
      if (transport === "live") {
        for await (const item of await caller.watch({}).orThrow())
          deliver(item);
      } else {
        await source(async (value) => {
          const body = JSON.stringify({
            value,
            signature: signed
              ? sign(null, Buffer.from(value), tls.signingKey).toString(
                  "base64url",
                )
              : undefined,
          });
          if (transport === "mqtt")
            await writer.publishAsync(topics.mqtt, body, {
              qos: 1,
              retain: false,
            });
          else if (transport === "nats") publisher.publish(subject, body);
          else {
            const response = await fetch(publish, {
              method: "POST",
              body,
              headers: { "content-type": "application/json" },
              signal: AbortSignal.timeout(5000),
            });
            assert.equal(response.status, 204, await response.text());
          }
        });
      }
      if (failure) throw failure;
      await deadline(complete.promise, 5000).catch((error) => {
        throw failure ?? error;
      });
      if (failure) throw failure;
      assert.equal(sent.length, count);
      if (mode !== "warm") {
        let arrival = 0;
        for (const [i, when] of seen)
          rows.push(
            [
              run,
              path,
              mode,
              i,
              (sent[i] - sent[0]).toFixed(6),
              (when - sent[0]).toFixed(6),
              arrival++,
            ].join(","),
          );
        console.log(
          run,
          path,
          mode,
          count,
          (Math.max(...seen.values()) - sent[0]).toFixed(2),
        );
      }
    }
  }
}
for (let run = 1; run <= Number(repetitions); run++) {
  if (
    runtimeName === "field" &&
    [
      "rust-direct",
      "rust-profile",
      "rust-open",
      "rust-download",
      "rust-download-direct",
      "rust-fleet",
    ].includes(process.argv[6])
  ) {
    const { field } = await import("./link.mjs");
    await field(
      undefined,
      undefined,
      undefined,
      run,
      rows,
      process.argv[5],
      process.argv[6],
    );
  } else if (runtimeName === "rust") await measure(undefined, run);
  else if (
    runtimeName === "field" &&
    ["node-fleet", "node-download", "node-download-direct"].includes(
      process.argv[6],
    )
  ) {
    const { field } = await import("./link.mjs");
    await withTrellisRuntime(
      (runtime) =>
        field(
          runtime,
          undefined,
          undefined,
          run,
          rows,
          process.argv[5],
          process.argv[6],
        ),
      { interruptibleNativeProxy: process.argv[6] !== "node-download-direct" },
    );
  } else
    await withTrellisRuntime((runtime) => measure(runtime, run), {
      interruptibleNativeProxy:
        runtimeName === "field" && process.argv[6] !== "direct",
    });
  if (windowStudy)
    execFileSync("bash", ["paper/experiments/platform/run-window.sh", "stop"], {
      stdio: "inherit",
    });
  await writeFile(output, rows.join("\n") + "\n");
}
