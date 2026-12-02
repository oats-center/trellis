import { performance } from "node:perf_hooks";
import { writeFileSync } from "node:fs";
import { CreditScheduler } from "../../ts/packages/trellis/data_plane/credit.ts";
import { SenderWindow } from "../../ts/packages/trellis/data_plane/flow.ts";
import {
  initializeProtocolWasm,
  protocolBindings,
} from "../../ts/packages/trellis/auth/protocol_wasm.ts";

interface BenchCase {
  name: string;
  iterations: number;
  fn: () => void;
}

interface BenchResult {
  name: string;
  iterations: number;
  nsPerOpMedian: number;
  nsPerOpP95: number;
  heapDeltaBytes: number;
}

function runBench(entry: BenchCase, samples = 7, warmups = 2): BenchResult {
  for (let w = 0; w < warmups; w++) {
    for (let i = 0; i < entry.iterations; i++) entry.fn();
  }
  const heapBefore = process.memoryUsage().heapUsed;
  const perOpNs: number[] = [];
  for (let s = 0; s < samples; s++) {
    const start = performance.now();
    for (let i = 0; i < entry.iterations; i++) entry.fn();
    const elapsedMs = performance.now() - start;
    perOpNs.push((elapsedMs * 1_000_000) / entry.iterations);
  }
  const heapAfter = process.memoryUsage().heapUsed;
  perOpNs.sort((a, b) => a - b);
  const median = perOpNs[Math.floor(perOpNs.length / 2)] ?? 0;
  const p95 =
    perOpNs[Math.min(perOpNs.length - 1, Math.floor(perOpNs.length * 0.95))] ??
    0;
  return {
    name: entry.name,
    iterations: entry.iterations,
    nsPerOpMedian: Number(median.toFixed(2)),
    nsPerOpP95: Number(p95.toFixed(2)),
    heapDeltaBytes: heapAfter - heapBefore,
  };
}

await initializeProtocolWasm();

const creditScheduler = new CreditScheduler({
  frameStep: 8,
  byteStep: 64 * 1024,
  maxDelayMs: 50,
});

const senderWindow = new SenderWindow({
  maxFrameBytes: 64 * 1024,
  windowFrames: 32,
  windowBytes: 256 * 1024,
});
let seq = 0n;

const wasmCredit = new (protocolBindings().CreditSchedulerHandle)(
  8,
  64 * 1024,
  50,
);
const wasmWindow = new (protocolBindings().SenderWindowHandle)(
  64 * 1024,
  32,
  256 * 1024,
);
const wasmDeadlines = protocolBindings().LiveDeadlinesHandle.reserved(1000);
wasmDeadlines.commit_active(1500, true);
const wasmControl = new (protocolBindings().TransferControlTrackerHandle)();
wasmControl.observe(1n, true, false);
let wasmSeq = 0n;
let controlSeq = 1n;

const cases: BenchCase[] = [
  {
    name: "ts/credit-scheduler/note-due-clear",
    iterations: 50_000,
    fn: () => {
      creditScheduler.notePending(1000, 1, 4096);
      creditScheduler.isDue(1050);
      creditScheduler.clear();
    },
  },
  {
    name: "wasm/credit-scheduler/note-due-clear",
    iterations: 50_000,
    fn: () => {
      wasmCredit.note_pending(1000, 1, 4096);
      wasmCredit.is_due(1050);
      wasmCredit.clear();
    },
  },
  {
    name: "ts/sender-window/validate-commit-ack",
    iterations: 50_000,
    fn: () => {
      seq += 1n;
      senderWindow.validateFrameSlot(4096);
      senderWindow.commitFrame(seq, 4096);
      senderWindow.applyCredit(seq, seq);
    },
  },
  {
    name: "wasm/sender-window/validate-commit-ack",
    iterations: 50_000,
    fn: () => {
      wasmSeq += 1n;
      wasmWindow.validate_frame_slot(4096, 64 * 1024);
      wasmWindow.commit_frame(wasmSeq, 4096);
      wasmWindow.apply_credit(wasmSeq, wasmSeq, false, 0n, 0n);
    },
  },
  {
    name: "wasm/live-deadlines/evaluate-next-due",
    iterations: 50_000,
    fn: () => {
      wasmDeadlines.note_consumption(2000, 1);
      wasmDeadlines.next_due();
      wasmDeadlines.evaluate(2050);
      wasmDeadlines.credit_sent();
    },
  },
  {
    name: "wasm/transfer-control/observe-monotonic",
    iterations: 50_000,
    fn: () => {
      controlSeq += 1n;
      wasmControl.observe(controlSeq, false, false);
    },
  },
  {
    name: "wasm/handle-lifecycle/create-and-free",
    iterations: 10_000,
    fn: () => {
      const h = new (protocolBindings().CreditSchedulerHandle)(8, -1, 50);
      h.free();
    },
  },
  {
    name: "wasm/scalar-only/transfer-negotiate-max-frame",
    iterations: 50_000,
    fn: () => {
      protocolBindings().transfer_negotiate_max_frame_bytes(65536, 131072);
    },
  },
  {
    name: "wasm/string-boundary/pagination-query-digest",
    iterations: 20_000,
    fn: () => {
      protocolBindings().pagination_query_digest(
        "acme.orders@v1:list",
        '{"limit":50}',
      );
    },
  },
];

const results = cases.map((c) => runBench(c));
wasmCredit.free();
wasmWindow.free();
const wasmRevocation = new (protocolBindings().RevocationWindowHandle)(4096);
results.push(
  runBench({
    name: "wasm/revocation-window/admit-evaluate",
    iterations: 200_000,
    fn: () => {
      wasmRevocation.admit_entry(true, 1_700_000_000, 300);
      wasmRevocation.evaluate(false, 1_700_000_000);
    },
  }),
);
const proto = protocolBindings();
results.push(
  runBench({
    name: "wasm/job-key-slot/admission-decision",
    iterations: 200_000,
    fn: () => {
      proto.key_slot_heartbeat_stale(1_000, 15_000, 30_000);
      proto.key_slot_admission_decision(1, 2, 0, 10, true, false);
    },
  }),
);
wasmRevocation.free();
wasmDeadlines.free();
wasmControl.free();

const outputArg = process.argv.find((arg) => arg.startsWith("--output="));
if (outputArg) {
  const path = outputArg.slice("--output=".length);
  writeFileSync(path, JSON.stringify({ results }, null, 2) + "\n");
}

for (const r of results) {
  console.log(
    `${r.name.padEnd(46)} median=${r.nsPerOpMedian.toFixed(1).padStart(8)} ns/op  p95=${r.nsPerOpP95.toFixed(1).padStart(8)} ns/op  heapDelta=${r.heapDeltaBytes}`,
  );
}
