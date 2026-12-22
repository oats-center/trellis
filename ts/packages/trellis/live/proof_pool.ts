import type { Worker } from "node:worker_threads";

type Resolve = (result: boolean | undefined) => void;
type Lane = { worker: Worker; pending: Map<number, Resolve>; ready: boolean };

// Only use workers from the unbundled Node SDK. Browsers, bundles and
// runtimes without worker support use the retained verifier directly.
const threads =
  typeof process !== "undefined" &&
  process.release?.name === "node" &&
  /^file:.*\/proof_pool\.[jt]s$/.test(import.meta.url)
    ? process.getBuiltinModule?.("node:worker_threads")
    : undefined;
const lanes = new Map<number, Lane>();
let serial = 0;
let disabled = false;
let idle: NodeJS.Timeout | undefined;

/** Speculate on one immutable proof. An unavailable result requires inline verification. */
export function checkAhead(
  subject: string,
  data: Uint8Array,
  key: string,
): Promise<boolean | undefined> | undefined {
  if (!threads || disabled) return;
  const id = serial++;
  const slot = id % 2;
  let lane = lanes.get(slot);
  if (!lane) {
    try {
      const url = new URL(
        import.meta.url.replace(/proof_pool\.([jt]s)$/, "proof_worker.$1"),
      );
      const worker = new threads.Worker(url);
      const pending = new Map<number, Resolve>();
      const created = { worker, pending, ready: false };
      const stop = () => {
        if (lanes.get(slot) === created) disabled = true;
        for (const resolve of pending.values()) resolve(undefined);
        pending.clear();
      };
      worker.on("error", stop);
      worker.on("exit", stop);
      worker.on(
        "message",
        (result: "ready" | { id: number; valid: boolean }) => {
          if (result === "ready") {
            created.ready = true;
            return;
          }
          pending.get(result.id)?.(result.valid);
          pending.delete(result.id);
          if (!pending.size) worker.unref();
        },
      );
      worker.unref();
      lanes.set(slot, created);
      lane = created;
    } catch {
      disabled = true;
      return;
    }
  }
  if (idle) idle.refresh();
  else
    idle = setTimeout(() => {
      idle = undefined;
      for (const entry of lanes.values()) void entry.worker.terminate();
      lanes.clear();
    }, 10_000).unref();
  // Keep round-robin ordering on ties. A slow or still starting worker
  // should not force the caller to verify inline while its peer has room.
  const other = lanes.get(1 - slot);
  if (other?.ready && (!lane.ready || other.pending.size < lane.pending.size))
    lane = other;
  if (!lane.ready || lane.pending.size >= 32) return;
  const { worker, pending } = lane;
  return new Promise((resolve) => {
    if (!pending.size) worker.ref();
    pending.set(id, resolve);
    try {
      // A NATS view may share its backing buffer with other frames.
      const copy = new Uint8Array(data);
      worker.postMessage({ id, subject, data: copy, key }, [copy.buffer]);
    } catch {
      pending.delete(id);
      if (!pending.size) worker.unref();
      resolve(undefined);
    }
  });
}
