// Monotonic deadline owner shared by the live provider and consumer drivers.
//
// Delegates all phase, deadline, and action evaluation to the shared Rust
// `LiveDeadlinesHandle` via `protocol-wasm` so Rust and TypeScript SDKs
// execute the exact same monotonic state machine.

import { protocolBindings } from "../auth/protocol_wasm.ts";

/** Live-session phase tracked by the deadline owner. */
export type LiveDeadlinePhase =
  | "offered"
  | "prepared"
  | "activating"
  | "active"
  | "draining"
  | "closing"
  | "closed";

/** Typed action returned by {@link LiveDeadlines.evaluate}. */
export type DeadlineAction =
  | "reservation_expired"
  | "challenge_due"
  | "challenge_retry"
  | "peer_inactive"
  | "consumer_stalled"
  | "credit_due"
  | "close_exchange_elapsed"
  | "cleanup_grace_elapsed";

const PHASE_BY_CODE: readonly LiveDeadlinePhase[] = [
  "offered",
  "prepared",
  "activating",
  "active",
  "draining",
  "closing",
  "closed",
];

const ACTION_BY_CODE: readonly (DeadlineAction | undefined)[] = [
  undefined,
  "reservation_expired",
  "challenge_due",
  "challenge_retry",
  "peer_inactive",
  "consumer_stalled",
  "credit_due",
  "close_exchange_elapsed",
  "cleanup_grace_elapsed",
];

type WasmLiveDeadlines = ReturnType<
  ReturnType<typeof protocolBindings>["LiveDeadlinesHandle"]["reserved"]
>;

const liveDeadlinesFinalizer = new FinalizationRegistry<WasmLiveDeadlines>(
  (handle) => {
    try {
      handle.free();
    } catch {
      // Already freed explicitly via dispose().
    }
  },
);

/**
 * Internal monotonic clock dependency.
 *
 * Ordinary connection constructors always select {@link productionLiveClock};
 * test modules may inject a manual clock. It is never a user-facing option.
 */
export interface LiveClock {
  nowMs(): number;
  scheduleAt(deadlineMs: number, run: () => void): () => void;
}

/** Production clock: monotonic `performance.now()` and rechecked `setTimeout`. */
export const productionLiveClock: LiveClock = {
  nowMs: () => performance.now(),
  scheduleAt(deadlineMs, run) {
    const handle = setTimeout(run, Math.max(0, deadlineMs - performance.now()));
    return () => clearTimeout(handle);
  },
};

/** Production live-session deadline state backed by shared Rust `protocol-wasm`. */
export class LiveDeadlines {
  #handle: WasmLiveDeadlines | undefined;

  private constructor(handle: WasmLiveDeadlines) {
    this.#handle = handle;
    liveDeadlinesFinalizer.register(this, handle, this);
  }

  #requireHandle(): WasmLiveDeadlines {
    if (!this.#handle) {
      throw new Error("LiveDeadlines has been disposed");
    }
    return this.#handle;
  }

  /** Create one offered provider reservation with an absolute deadline. */
  static reserved(nowMs: number): LiveDeadlines {
    const bindings = protocolBindings();
    return new LiveDeadlines(bindings.LiveDeadlinesHandle.reserved(nowMs));
  }

  /** Create one prepared consumer handle with an absolute deadline. */
  static prepared(nowMs: number): LiveDeadlines {
    const bindings = protocolBindings();
    return new LiveDeadlines(bindings.LiveDeadlinesHandle.prepared(nowMs));
  }

  /**
   * Create one prepared consumer handle from an already-started reservation.
   *
   * The consumer's opening budget begins before the opening exchange, so the
   * pump installs the same absolute deadline rather than restarting it.
   */
  static preparedUntil(deadlineMs: number): LiveDeadlines {
    const bindings = protocolBindings();
    return new LiveDeadlines(
      bindings.LiveDeadlinesHandle.prepared_until(deadlineMs),
    );
  }

  get phase(): LiveDeadlinePhase {
    return PHASE_BY_CODE[this.#requireHandle().phase()] ?? "closed";
  }

  get generation(): number {
    return this.#requireHandle().generation();
  }

  outstandingChallenge(): string | undefined {
    return this.#requireHandle().outstanding_challenge();
  }

  /** Enter ACTIVATING and issue one challenge to retry until answered. */
  beginActivating(nowMs: number, challengeId: string): void {
    this.#requireHandle().begin_activating(nowMs, challengeId);
  }

  /** Commit ACTIVE on the first valid fresh round trip. */
  commitActive(nowMs: number, provider: boolean): void {
    this.#requireHandle().commit_active(nowMs, provider);
  }

  /** Record one fresh challenge answer / matching acknowledgement. */
  freshRoundTrip(nowMs: number, provider: boolean): void {
    this.#requireHandle().fresh_round_trip(nowMs, provider);
  }

  /** Install one new challenge nonce and arm its retry. */
  beginChallenge(nowMs: number, challengeId: string): void {
    this.#requireHandle().begin_challenge(nowMs, challengeId);
  }

  /** Re-arm the retry for the same outstanding challenge. */
  rearmChallengeRetry(nowMs: number): void {
    this.#requireHandle().rearm_challenge_retry(nowMs);
  }

  /** Record that application data became outstanding after an empty period. */
  dataAdmitted(nowMs: number): void {
    this.#requireHandle().data_admitted(nowMs);
  }

  /** Record real consumption progress and arm the credit schedule. */
  noteConsumption(nowMs: number, newlyConsumed: number): void {
    this.#requireHandle().note_consumption(nowMs, newlyConsumed);
  }

  /** Reset the consumption-stall clock without scheduling consumer credit. */
  noteStallReset(nowMs: number): void {
    this.#requireHandle().note_stall_reset(nowMs);
  }

  /** Disable the consumption deadline once nothing is outstanding. */
  outstandingCleared(): void {
    this.#requireHandle().outstanding_cleared();
  }

  /** Record that accumulated credit was handed off. */
  creditSent(): void {
    this.#requireHandle().credit_sent();
  }

  /** Wake the existing cumulative control after a local context replacement. */
  promptCredit(nowMs: number): void {
    this.#requireHandle().prompt_credit(nowMs);
  }

  /** Wake the existing challenge (or its retry) after provider renewal. */
  promptChallenge(nowMs: number): void {
    this.#requireHandle().prompt_challenge(nowMs);
  }

  /** Consume the cleanup-grace deadline once it fired. */
  markCleanupGraceElapsed(): void {
    this.#requireHandle().mark_cleanup_grace_elapsed();
  }

  /** Enter DRAINING after a verified normal end with queued items. */
  beginDraining(): void {
    this.#requireHandle().begin_draining();
  }

  /** Enter CLOSING with one absolute close exchange and one cleanup grace. */
  beginClosing(nowMs: number): void {
    this.#requireHandle().begin_closing(nowMs);
  }

  /** Enter CLOSED, bump the generation and retain only the receipt window. */
  closed(nowMs: number): void {
    this.#requireHandle().closed(nowMs);
  }

  /** Return whether the bounded receipt has expired. */
  tombstoneExpired(nowMs: number): boolean {
    return this.#requireHandle().tombstone_expired(nowMs);
  }

  /** Return the earliest pending deadline, if any. */
  nextDue(): number | undefined {
    const due = this.#requireHandle().next_due();
    return Number.isNaN(due) ? undefined : due;
  }

  /** Evaluate the next due action at `nowMs`. */
  evaluate(nowMs: number): DeadlineAction | undefined {
    return ACTION_BY_CODE[this.#requireHandle().evaluate(nowMs)];
  }

  /** Deterministically release the underlying WASM state handle. */
  dispose(): void {
    const handle = this.#handle;
    if (!handle) return;
    this.#handle = undefined;
    liveDeadlinesFinalizer.unregister(this);
    handle.free();
  }
}

/**
 * One owned timer that invokes `onDue` at the next scheduled deadline.
 *
 * `arm` replaces any pending schedule; `dispose` invalidates queued callbacks
 * by generation and clears the timer. A callback that wakes early re-arms
 * itself until the real monotonic deadline is reached.
 */
export class LiveTimer {
  readonly #clock: LiveClock;
  readonly #onDue: () => void;
  #clear: (() => void) | undefined;
  #generation = 0;
  #deadline: number | undefined;

  constructor(clock: LiveClock, onDue: () => void) {
    this.#clock = clock;
    this.#onDue = onDue;
  }

  /** Keep an earlier wake when a deadline moves out. Recheck before acting. */
  arm(deadlineMs: number | undefined): void {
    const previous = this.#deadline;
    this.#deadline = deadlineMs;
    if (
      deadlineMs !== undefined &&
      previous !== undefined &&
      deadlineMs >= previous
    )
      return;
    this.#clear?.();
    this.#clear = undefined;
    const generation = ++this.#generation;
    if (deadlineMs === undefined) return;
    this.#clear = this.#clock.scheduleAt(deadlineMs, () => {
      if (generation !== this.#generation) return;
      const due = this.#deadline;
      this.#clear = undefined;
      this.#deadline = undefined;
      if (due === undefined) return;
      if (this.#clock.nowMs() < due) {
        this.arm(due);
        return;
      }
      this.#onDue();
    });
  }

  /** Invalidate queued callbacks and clear the timer. */
  dispose(): void {
    this.arm(undefined);
  }
}
