import { protocolBindings } from "../auth/protocol_wasm.ts";

/** Internal policy; undefined byteStep disables the byte threshold for Live. */
export type CreditPolicy = {
  frameStep: number;
  byteStep?: number;
  maxDelayMs: number;
};

type WasmCreditScheduler = InstanceType<
  ReturnType<typeof protocolBindings>["CreditSchedulerHandle"]
>;

const creditSchedulerFinalizer = new FinalizationRegistry<WasmCreditScheduler>(
  (handle) => {
    try {
      handle.free();
    } catch {
      // Already freed explicitly via dispose().
    }
  },
);

/** One pending credit deadline; the endpoint owns its latest cumulative cursor. */
export class CreditScheduler {
  #handle: WasmCreditScheduler | undefined;

  /** Use the owning protocol's unchanged scheduling policy. */
  constructor(policy: CreditPolicy) {
    const bindings = protocolBindings();
    const handle = new bindings.CreditSchedulerHandle(
      policy.frameStep,
      policy.byteStep ?? -1,
      policy.maxDelayMs,
    );
    this.#handle = handle;
    creditSchedulerFinalizer.register(this, handle, this);
  }

  /** Schedule from cumulative unreported counts, not per-call consumption deltas. */
  notePending(nowMs: number, frames: number, bytes: number): void {
    this.#handle?.note_pending(nowMs, frames, bytes);
  }

  /** Force terminal/context-renewal credit without postponing an earlier deadline. */
  force(nowMs: number): void {
    this.#handle?.force(nowMs);
  }

  /** Earliest deadline for the owner's timer. */
  nextDue(): number | undefined {
    const due = this.#handle?.next_due_ms();
    return due === undefined || Number.isNaN(due) ? undefined : due;
  }

  /** Whether latest cumulative credit should be handed off now. */
  isDue(nowMs: number): boolean {
    return this.#handle?.is_due(nowMs) ?? false;
  }

  /** Clear after handoff or teardown; in-flight coalescing stays endpoint-owned. */
  clear(): void {
    this.#handle?.clear();
  }

  /** Deterministically release the underlying WASM state handle. */
  dispose(): void {
    const handle = this.#handle;
    if (!handle) return;
    this.#handle = undefined;
    creditSchedulerFinalizer.unregister(this);
    handle.free();
  }
}
