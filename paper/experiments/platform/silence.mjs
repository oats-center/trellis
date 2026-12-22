// Additional measurement after timed deliveries, only inside run-observers.sh's
// network namespace. Retain aggregate byte counters, never endpoint addresses.
import { participants } from "../../../integration/fixtures/runtime/packages/runtime-trellis/index.js";
import { execFileSync } from "node:child_process";
import { appendFileSync } from "node:fs";
import { setTimeout as delay } from "node:timers/promises";

/** Sum TCP counters by local endpoint pair in an isolated namespace. */
export function socketTotals(pids) {
  const rows = execFileSync("ss", ["-HntipO", "state", "established"], {
    encoding: "utf8",
    maxBuffer: 32 * 1024 * 1024,
  })
    .trim()
    .split("\n");
  const result = {};
  // NATS can see IPv4-mapped IPv6 addresses on the other end of a
  // viewer socket. Only loopback is up, so join on the two TCP ports.
  const peers = new Map();
  const sockets = rows.map((row) => {
    const [, , src, dst] = row.trim().split(/\s+/);
    const local = src.split(":").at(-1);
    const remote = dst.split(":").at(-1);
    const pid = Number(row.match(/\bpid=(\d+)/)?.[1]);
    const name = row.match(/users:\(\("([^"]+)"/)?.[1] ?? "other";
    const role = pids.has(pid)
      ? "reader"
      : pid === process.pid
        ? "driver"
        : name.startsWith("nats-server")
          ? "nats"
          : name;
    peers.set(local + " " + remote, role);
    return {
      local,
      remote,
      role,
      sent: Number(row.match(/\bbytes_sent:(\d+)/)?.[1] ?? 0),
    };
  });
  for (const { role, local, remote, sent } of sockets) {
    const peer = peers.get(remote + " " + local) ?? "unknown";
    const tally = (result[role + " to " + peer] ??= { sockets: 0, bytes: 0 });
    tally.sockets++;
    tally.bytes += sent;
  }
  return result;
}

/** Compare the full loopback counter with data on the viewers' actual TCP sockets. */
export async function measureSilence(runtime, viewers, bytes, output) {
  const pids = new Set(viewers.map((v) => v.pid));
  const sockets = () => socketTotals(pids);
  const before = sockets();
  let previous = bytes(),
    startTime = performance.now();
  const intervals = [];
  for (let window = 0; window < 7; window++) {
    await delay(4500);
    const time = performance.now(),
      total = bytes();
    intervals.push({ durationMs: time - startTime, traffic: total - previous });
    previous = total;
    startTime = time;
  }
  appendFileSync(
    output + ".sockets",
    JSON.stringify({
      monitored: false,
      prior: before,
      end: sockets(),
      intervals,
    }) + "\n",
  );
  const monitor = await runtime.connectNats();
  let counts = {};
  try {
    for (const [name, subject] of Object.entries({
      health: "events.v1.*.Heartbeat",
      revocations: "$KV.TRELLIS_AUTH_REVOCATIONS.>",
      material: "$JS.API.STREAM.MSG.GET.KV_TRELLIS_AUTH_MATERIAL",
      broadcast: "broadcast.v1.>",
    })) {
      monitor.subscribe(subject, {
        callback(error, msg) {
          if (error) throw error;
          const record = (counts[name] ??= { messages: 0, bytes: 0 });
          record.messages++;
          if (
            name === "health" &&
            msg.json().participant?.contractId ===
              participants.PositionDisplay.participant.identity
          )
            record.readers = (record.readers ?? 0) + 1;
          record.bytes += msg.data.length + (msg.headers?.encode().length ?? 0);
        },
      });
    }
    await monitor.flush();
    const prior = sockets();
    const start = performance.now();
    let initial = bytes(),
      last = start;
    counts = {};
    for (let i = 1; i <= 65; i++) {
      await delay(Math.max(1, start + 1000 * i - performance.now()));
      const now = performance.now(),
        total = bytes();
      appendFileSync(
        output + ".silence",
        JSON.stringify({
          second: i,
          durationMs: now - last,
          traffic: total - initial,
          counts,
        }) + "\n",
      );
      initial = total;
      last = now;
      counts = {};
    }
    const end = sockets();
    appendFileSync(
      output + ".sockets",
      JSON.stringify({ monitored: true, prior, end }) + "\n",
    );
  } finally {
    await monitor.close();
  }

  // Run separately so the diagnostics themselves do not inflate the TCP figures.
  const { resolvePostgresDistribution } =
    await import("../../../ts/packages/trellis-testkit/src/postgres.ts");
  const dir = await resolvePostgresDistribution();
  const stats = () =>
    JSON.parse(
      execFileSync(
        dir + "/bin/psql",
        [
          "-XAt",
          "-v",
          "ON_ERROR_STOP=1",
          runtime.postgresUrl,
          "-c",
          `SELECT json_object_agg(schemaname || '.' || relname, json_build_object(
      'scans',seq_scan, 'visited',seq_tup_read, 'fetched',idx_tup_fetch,
      'inserted',n_tup_ins,'updated',n_tup_upd)) FROM pg_stat_user_tables`,
        ],
        {
          encoding: "utf8",
          env: { ...process.env, LD_LIBRARY_PATH: dir + "/lib" },
        },
      ),
    );
  const initialStats = stats();
  await delay(33000);
  const deltas = {};
  for (const [table, fields] of Object.entries(stats())) {
    const delta = Object.fromEntries(
      Object.entries(fields).map(([key, n]) => [
        key,
        n - (initialStats[table]?.[key] ?? 0),
      ]),
    );
    if (Object.values(delta).some(Boolean)) deltas[table] = delta;
  }
  appendFileSync(output + ".tables", JSON.stringify(deltas) + "\n");
}
