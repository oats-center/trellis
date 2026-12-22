import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { readFile, writeFile } from "node:fs/promises";
import { setTimeout as delay } from "node:timers/promises";
import { latestBy } from "@oatscenter/trellis";
import { TrellisService } from "@oatscenter/trellis/service";
import {
  apps,
  participants,
} from "../../../integration/fixtures/runtime/packages/runtime-trellis/index.js";
import { withTrellisRuntime } from "../../../ts/integration/_support/runtime.ts";

const run = Number(process.argv[2]);
const scale = Boolean(process.argv[4]);
const coalesce = process.argv[4] !== "ordered-scale";
const capacity = scale ? 5000 : 8;
const byVehicle = (position) => position.vehicle;
const digits = scale ? 5 : 4;
const width = scale ? 4 : 2;
const rows = [];
await withTrellisRuntime(async (runtime) => {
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
  try {
    let source;
    const handler = ({ emit }) => source(emit);
    await service.handleWatch(handler);
    await service.handleLatest(handler);
    await service.handlePreview(handler);
    await service.handleFleet(handler);
    const caller = await runtime.connectClient({
      name: "viewer",
      contract: apps.TransferCaller.request,
    });
    const monitor = await runtime.connectNats();
    try {
      execFileSync("bash", [
        "paper/experiments/platform/run-window.sh",
        "start",
      ]);
      const paths = [
        ["ordered", "watch"],
        ["latest", "latest"],
        ["best_effort", "preview"],
        ["keyed", "fleet"],
      ];
      // Name, vehicles, readings, aggregate Hz (zero for bursts), reader delay in ms.
      const cases = scale
        ? JSON.parse(
            await readFile(
              new URL("./fleet-scale.json", import.meta.url),
              "utf8",
            ),
          )
        : [
            ["warm", 8, 128, 0, 0],
            ["burst", 8, 1024, 0, 0],
            ["slow", 8, 200, 200, 12],
            ["paced", 8, 60, 20, 0],
          ];
      if (scale) {
        paths.splice(0, paths.length, [
          coalesce ? "keyed" : "ordered",
          "fleet",
        ]);
        cases.push(...cases.splice(1, ((run - 1) * 3) % (cases.length - 1)));
      }
      for (const [name, fleet, count, hz, read] of cases) {
        const step = hz ? Math.round(1e9 / hz) / 1e6 : 0;
        const vehicle = (i) => {
          let id = i % fleet;
          if (name === "grouped") id = Math.floor(i / (count / fleet));
          else if (scale && name !== "rounds" && i > 0)
            id = 1 + ((i - 1) % (fleet - 1));
          else if (!scale && i > 40) id = 1 + (i % 7);
          return String(id).padStart(width, "0");
        };
        for (let offset = 0; offset < paths.length; offset++) {
          const [mode, method] = paths[(run - 1 + offset) % paths.length];
          const keyed = method === "fleet";
          const values = Array.from({ length: count }, (_, i) =>
            (String(i).padStart(digits, "0") + vehicle(i)).padEnd(
              keyed ? 128 - 13 - width : 128,
              "x",
            ),
          );
          let start;
          const sent = [],
            seen = new Map();
          source = async (emit) => {
            start = performance.now();
            async function* readings() {
              for (const [i, value] of values.entries()) {
                const due = start + i * step;
                while (performance.now() < due)
                  await delay(Math.max(1, due - performance.now()));
                sent.push(performance.now() - start);
                yield keyed ? { value, vehicle: vehicle(i) } : { value };
              }
            }
            const stream =
              keyed && coalesce
                ? latestBy(readings(), capacity, byVehicle)
                : readings();
            for await (const reading of stream) await emit(reading).orThrow();
          };
          let data = 0,
            credits = 0;
          const traffic = monitor.subscribe("live.v1.>", {
            callback(err, msg) {
              if (err) throw err;
              if (msg.data[0] === 0x44) data++;
              else if (msg.data[0] === 0x47) data += msg.data[9];
              if (msg.data[0] === 0x43) credits++;
            },
          });
          await monitor.flush();
          const last = new Map();
          const watch = await caller[method]({}).orThrow();
          const received =
            keyed && coalesce ? latestBy(watch, capacity, byVehicle) : watch;
          for await (const { value, vehicle: key } of received) {
            const now = performance.now();
            const i = Number(value.slice(0, digits));
            assert.equal(value, values[i]);
            if (keyed) assert.equal(key, vehicle(i));
            assert(i > (last.get(key) ?? -1));
            last.set(key, i);
            seen.set(i, now - start);
            if (read) await delay(read);
          }
          const end = performance.now() - start;
          await traffic.drain();
          assert(data >= seen.size);
          if (!keyed && mode !== "latest") assert.equal(data, seen.size);
          assert.equal(sent.length, count);
          if (!keyed && mode !== "latest") assert(seen.has(0));
          if (mode !== "best_effort") assert(seen.has(count - 1));
          if (keyed) {
            const expected = new Map();
            for (let i = 0; i < count; i++) expected.set(vehicle(i), i);
            assert.deepEqual(last, expected);
          }
          if (mode === "ordered") assert.equal(seen.size, count);
          if (name !== "warm")
            for (const [i, emit] of sent.entries())
              rows.push(
                [
                  run,
                  name,
                  mode,
                  i,
                  i * step,
                  emit.toFixed(6),
                  seen.get(i)?.toFixed(6),
                  end.toFixed(6),
                  data,
                  credits,
                  vehicle(i),
                ].join(","),
              );
        }
      }
    } finally {
      await monitor.close();
      await caller.connection.close();
    }
  } finally {
    await service.stop();
    await exit;
  }
});
await writeFile(process.argv[3], rows.join("\n") + "\n");
