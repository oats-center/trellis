// Consumer-side live subscription core and public owned handle.

import { AsyncResult, UnexpectedError } from "@oatscenter/result";
import type { LiveDesc } from "../participant_runtime/api.ts";
import { liveConstants, sampleWindows } from "./protocol.ts";
import {
  LiveCancellation,
  type LiveCloseReceipt,
  LiveEnd,
  LiveStreamError,
} from "./types.ts";
import { type LiveTelemetryKind, LiveTelemetryOwner } from "./telemetry.ts";

const C = liveConstants();

/** One verified application item. */
export type Admitted<T> = {
  value: T;
  encodedLen: number;
};

/**
 * One verified publication in sequence order. An undefined member was filtered
 * or superseded. The byte charge is released after its last member is read.
 */
type Slot<T> = {
  values: (T | undefined)[];
  next: number;
  charge: number;
  superseded: boolean;
};

/** Consumer-visible session phase. */
export type ConsumerPhase =
  "prepared" | "activating" | "active" | "draining" | "closing" | "closed";

/** Local usage error for an unsupported iterator call. */
export class LiveUsageError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "LiveUsageError";
  }
}

/** Bounded receipt describing the outcome of an explicit close. */
export type { LiveCloseReceipt };

/**
 * Queue and cursors for one consumer session.
 *
 * The queue is the single bounded ingress; count and encoded bytes stay within
 * the negotiated window. Local counters are safe integers and leave as `bigint`
 * wire cursors, so they cannot wrap at 65,535.
 */
export class ConsumerCore<T> {
  readonly sessionId: string;
  readonly start = Promise.withResolvers<void>();
  readonly #started = Promise.withResolvers<void>();
  #slots: Slot<T>[] = [];
  #queuedBytes = 0;
  #supersededBytes = 0;
  #end: LiveEnd | undefined;
  #pendingEnd: LiveEnd | undefined;
  #consumed = 0;
  #received = 0;
  #released = 0;
  #phase: ConsumerPhase = "prepared";
  #cancelled = false;
  #errorReported = false;
  #waiter: (() => void) | undefined;
  /** Wake the owning pump after an actual handoff or filtered release. */
  onConsumption?: () => void;
  /** First consumed cursor for which the waiting pump has work to do. */
  wakeAt = 0;
  /** Released byte total for which the waiting pump has work to do. */
  wakeAtBytes = Infinity;
  readonly #endWaiters: Array<(end: LiveEnd) => void> = [];
  readonly #telemetry: LiveTelemetryOwner;

  readonly sampleWindow: bigint;
  readonly coalesce: boolean;

  constructor(
    sessionId: string,
    kind: LiveTelemetryKind,
    delivery: LiveDesc["delivery"] = "ordered",
  ) {
    this.sampleWindow = sampleWindows[delivery];
    this.coalesce = delivery === "latest";
    this.sessionId = sessionId;
    this.#telemetry = new LiveTelemetryOwner(kind, "consumer");
  }

  /** This endpoint's single telemetry owner. */
  get telemetry(): LiveTelemetryOwner {
    return this.#telemetry;
  }

  /** Resolve the internal start gate; the first `next()` calls this. */
  notifyStart(): void {
    if (this.#startedResolved) return;
    this.#startedResolved = true;
    this.#started.resolve();
    this.start.resolve();
  }

  #startedResolved = false;
  readonly #active = Promise.withResolvers<void>();
  #activeResolved = false;

  /** Wait until the first iteration installs the activation path. */
  waitStart(): Promise<void> {
    return this.#started.promise;
  }

  /** Wait until the delivery path is confirmed active. */
  waitActive(): Promise<void> {
    return this.#active.promise;
  }

  get phase(): ConsumerPhase {
    return this.#phase;
  }

  setPhase(phase: ConsumerPhase): void {
    if (this.#phase === phase) return;
    this.#phase = phase;
    switch (phase) {
      case "prepared":
        this.#telemetry.prepared();
        break;
      case "activating":
        this.#telemetry.activating();
        break;
      case "active":
        this.#telemetry.active();
        if (!this.#activeResolved) {
          this.#activeResolved = true;
          this.#active.resolve();
        }
        break;
      case "draining":
        this.#telemetry.draining();
        break;
      case "closing":
        this.#telemetry.closing();
        break;
      case "closed":
        break;
    }
    this.wake();
  }

  get cancelled(): boolean {
    return this.#cancelled;
  }

  /** Admit one verified application item within the wire window. */
  admit(item: Admitted<T>): boolean {
    return this.admitGroup([item.value], item.encodedLen);
  }

  /**
   * Record one verified frame deliberately filtered from the application.
   *
   * The frame keeps its ordered slot, so the consumed prefix cannot advance
   * past an earlier unread value. Returns `false` when the bounded slot window
   * cannot admit the marker.
   */
  releaseFiltered(): boolean {
    return this.admitGroup([undefined], 0);
  }

  /**
   * Admit the readings of one verified publication under its single charge.
   *
   * Returns `false` when the bounded window cannot hold it.
   */
  admitGroup(values: (T | undefined)[], charge: number): boolean {
    if (this.#received - this.#consumed + values.length > C.windowFrames)
      return false;
    if (this.#queuedBytes + this.#supersededBytes + charge > C.windowBytes)
      return false;
    let delta = charge;
    if (this.coalesce) {
      // Release only the superseded payload. Its sequence remains charged
      // until the reader takes the newest verified snapshot.
      const last = this.#slots.at(-1);
      if (last && !last.superseded && values[0] !== undefined) {
        delta -= last.charge;
        this.#supersededBytes += last.charge;
        last.values = [undefined];
        last.superseded = true;
      }
    }
    this.#slots.push({ values, next: 0, charge, superseded: false });
    this.#queuedBytes += delta;
    this.#received += values.length;
    if (delta) this.#telemetry.buffered(delta);
    this.wake();
    return true;
  }

  hasQueued(): boolean {
    return this.#slots.length > 0;
  }

  /**
   * Take the next application item, advancing the contiguous consumed prefix
   * across any filtered slots in front of it.
   */
  consume(): { value: T } | undefined {
    const taken = this.consumeReady(1);
    return taken.length ? { value: taken[0] } : undefined;
  }

  /**
   * Take up to `limit` readings of the first publication holding one, and
   * advance the contiguous consumed prefix past them and any filtered slots
   * on both sides. Never advance past another unread value.
   */
  consumeReady(limit: number): T[] {
    const taken: T[] = [];
    let slot: Slot<T> | undefined;
    let from: Slot<T> | undefined;
    const before = this.#consumed;
    outer: while ((slot = this.#slots[0])) {
      while (slot.next < slot.values.length) {
        const value = slot.values[slot.next];
        if (value !== undefined) {
          if (taken.length === limit || (from && from !== slot)) break outer;
          from = slot;
          taken.push(value);
          slot.values[slot.next] = undefined;
        }
        slot.next++;
        this.#consumed++;
      }
      this.#slots.shift();
      this.#released += slot.charge;
      if (slot.superseded) this.#supersededBytes -= slot.charge;
      else if (slot.charge) {
        this.#queuedBytes -= slot.charge;
        this.#telemetry.buffered(-slot.charge);
      }
    }
    if (
      this.#consumed > before &&
      (this.#consumed >= this.wakeAt || this.#released >= this.wakeAtBytes)
    )
      this.onConsumption?.();
    return taken;
  }

  consumedSeq(): bigint {
    return BigInt(this.#consumed);
  }

  /** Cumulative byte charge of completely consumed publications. */
  releasedBytes(): number {
    return this.#released;
  }

  receivedSeq(): bigint {
    return BigInt(this.#received);
  }

  queuedBytes(): number {
    return this.#queuedBytes;
  }

  /** Record one verified remote normal end, pending until the queue drains. */
  setPendingEnd(end: LiveEnd): void {
    this.#pendingEnd ??= end;
    this.wake();
  }

  /** Register a one-shot terminal observer, called immediately if closed. */
  onEnd(callback: (end: LiveEnd) => void): void {
    const existing = this.#end;
    if (existing) {
      callback(existing);
      return;
    }
    this.#endWaiters.push(callback);
  }

  /** Commit one terminal outcome once; later calls are ignored. */
  commitEnd(end: LiveEnd): void {
    if (this.#end) return;
    this.#end = end;
    this.#phase = "closed";
    this.#telemetry.end(end);
    this.#pendingEnd = undefined;
    this.wake();
    this.start.resolve();
    this.#started.resolve();
    const waiters = this.#endWaiters.splice(0);
    for (const waiter of waiters) waiter(end);
  }

  committedEnd(): LiveEnd | undefined {
    return this.#end;
  }

  pendingEnd(): LiveEnd | undefined {
    return this.#pendingEnd;
  }

  discardQueue(): void {
    this.#slots = [];
    this.#supersededBytes = 0;
    if (this.#queuedBytes > 0) {
      this.#telemetry.buffered(-this.#queuedBytes);
    }
    this.#queuedBytes = 0;
  }

  /** Actual local cleanup completed; remove the session and pending gauge. */
  cleanupFinished(): void {
    this.#telemetry.cleanupFinished();
  }

  /** Retained local cleanup exceeded the shared grace. */
  cleanupExceededGrace(): void {
    this.#telemetry.cleanupExceededGrace();
  }

  /** Resolve a pending normal end once the queue is empty. */
  drainComplete(): boolean {
    if (this.#end?.isComplete() !== true) return false;
    return this.#slots.length === 0;
  }

  /** Promote a pending normal end to the committed outcome once drained. */
  commitDrainIfComplete(): void {
    if (this.#pendingEnd && this.#slots.length === 0) {
      const pending = this.#pendingEnd;
      this.#pendingEnd = undefined;
      this.commitEnd(pending);
    }
  }

  cancel(): void {
    this.#cancelled = true;
    this.wake();
    this.start.resolve();
    this.#started.resolve();
  }

  reportedError(): boolean {
    return this.#errorReported;
  }

  markErrorReported(): void {
    this.#errorReported = true;
  }

  /** Wake the application's pending poll, if any. */
  wake(): void {
    const waiter = this.#waiter;
    this.#waiter = undefined;
    waiter?.();
  }

  /** Register the single pending application waiter. */
  setWaiter(waiter: () => void): void {
    this.#waiter = waiter;
  }
}

/**
 * Public owned live subscription.
 *
 * Implements the single-consumer iterator contract: `[Symbol.asyncIterator]`
 * returns this, one `next()` may be pending, `closed` resolves once and never
 * rejects, and `close()` returns a bounded receipt.
 */
export class LiveSubscription<T> implements AsyncIterableIterator<T> {
  readonly #core: ConsumerCore<T>;
  readonly #cancellation: LiveCancellation;
  readonly #closeFn: () => Promise<LiveCloseReceipt>;
  readonly #fence:
    (() => LiveEnd | undefined | Promise<LiveEnd | undefined>) | undefined;
  readonly #closed = Promise.withResolvers<LiveEnd>();
  #closedResolved = false;
  #nextPending = false;
  #activated = false;
  #permit: { [Symbol.dispose](): void } | undefined;
  #closePromise: Promise<LiveCloseReceipt> | undefined;

  constructor(
    core: ConsumerCore<T>,
    cancellation: LiveCancellation,
    closeFn: () => Promise<LiveCloseReceipt>,
    permit?: { [Symbol.dispose](): void },
    fence?: () => LiveEnd | undefined | Promise<LiveEnd | undefined>,
  ) {
    this.#core = core;
    this.#cancellation = cancellation;
    this.#closeFn = closeFn;
    this.#permit = permit;
    this.#fence = fence;
    this.#core.onEnd((end) => this.#resolveClosed(end));
  }

  #resolveClosed(end: LiveEnd, releasePermit = true): void {
    if (this.#closedResolved) return;
    this.#closedResolved = true;
    if (releasePermit) this.#releasePermit();
    this.#closed.resolve(end);
  }

  #releasePermit(): void {
    this.#permit?.[Symbol.dispose]();
    this.#permit = undefined;
  }

  /**
   * Resolves once and never rejects. Normal completion follows the last
   * reading and verified END. Call `close()` to await remote cleanup as well.
   */
  get closed(): Promise<LiveEnd> {
    return this.#closed.promise;
  }

  /** Resolves once the delivery path is confirmed active. */
  get active(): Promise<void> {
    return this.#core.waitActive();
  }

  get activated(): boolean {
    return this.#activated;
  }

  [Symbol.asyncIterator](): AsyncIterableIterator<T> {
    return this;
  }

  next(): Promise<IteratorResult<T>> {
    return this.#take(() => this.#core.consume());
  }

  /**
   * Read the same observation in ready batches instead of one at a time.
   *
   * Each batch holds the next one or more readings that already arrived
   * together, in order; it never waits for more. The batches share this
   * subscription's single reader, so use one form of iteration at a time.
   * Taking a batch counts all of its readings as read for flow control.
   */
  batches(): AsyncIterableIterator<T[]> {
    const iterator: AsyncIterableIterator<T[]> = {
      [Symbol.asyncIterator]: () => iterator,
      next: () =>
        this.#take(() => {
          const value = this.#core.consumeReady(Infinity);
          return value.length ? { value } : undefined;
        }),
      return: async () => {
        await this.return();
        return { done: true, value: undefined };
      },
    };
    return iterator;
  }

  async #take<R>(
    consume: () => { value: R } | undefined,
  ): Promise<IteratorResult<R>> {
    if (this.#nextPending) {
      throw new LiveUsageError("concurrent next() is not supported");
    }
    this.#nextPending = true;
    try {
      if (!this.#activated) {
        this.#activated = true;
        this.#core.notifyStart();
      }
      while (true) {
        if (this.#cancellation.aborted || this.#core.cancelled) {
          this.#core.discardQueue();
          this.#core.cancel();
          return { done: true, value: undefined };
        }
        // An application can pause inside a group and resume before the
        // pump's expiry timer runs. Check again at every public handoff.
        const pending = this.#fence?.();
        const fenced = pending && (await pending);
        if (fenced) {
          this.#core.discardQueue();
          this.#core.commitEnd(fenced);
        }
        const end = this.#core.committedEnd();
        if (end && !end.isComplete()) {
          this.#core.discardQueue();
          if (end.error && !this.#core.reportedError()) {
            this.#core.markErrorReported();
            throw end.error;
          }
          return { done: true, value: undefined };
        }
        if (this.#activePhase()) {
          const item = consume();
          if (item) {
            // Handing out the last queued value commits a pending normal end
            // immediately; the application need not poll once more.
            this.#core.commitDrainIfComplete();
            return { done: false, value: item.value };
          }
        }
        this.#core.commitDrainIfComplete();
        if (this.#core.drainComplete()) {
          return { done: true, value: undefined };
        }
        await new Promise<void>((resolve) => {
          this.#core.setWaiter(resolve);
          if (
            (this.#activePhase() && this.#core.hasQueued()) ||
            this.#core.committedEnd()
          ) {
            resolve();
          }
        });
      }
    } finally {
      this.#nextPending = false;
    }
  }

  #activePhase(): boolean {
    const phase = this.#core.phase;
    return phase === "active" || phase === "draining";
  }

  /** Run the one bounded close exchange, shared by every close path. */
  #runClose(): Promise<LiveCloseReceipt> {
    this.#closePromise ??= this.#closeFn();
    return this.#closePromise;
  }

  /** Synchronously fence this session; no new yields or publications. */
  fence(): void {
    this.#cancel();
  }

  #cancel(): void {
    this.#cancellation.cancel();
    this.#core.discardQueue();
    this.#core.cancel();
    // A pending normal end is not a successful committed result once queued
    // data is discarded; the permit stays until the close exchange settles.
    // The local terminal is committed into the core so the public `closed`
    // outcome, the iteration result and the telemetry owner share one source
    // of truth (a prepared cancellation must still record one live end).
    const end = this.#core.committedEnd() ?? new LiveEnd("cancelled");
    this.#core.commitEnd(end);
    this.#resolveClosed(end, false);
  }

  async #settleClose(): Promise<LiveCloseReceipt> {
    try {
      return await this.#runClose();
    } finally {
      this.#releasePermit();
    }
  }

  /** Cancellation-safe iterator return; never hangs behind a pending next. */
  async return(value?: unknown): Promise<IteratorResult<T>> {
    this.#cancel();
    try {
      await this.#settleClose();
    } catch {
      // Remote confirmation is best-effort and already bounded.
    }
    return { done: true, value: value as T };
  }

  async throw(error?: unknown): Promise<IteratorResult<T>> {
    return await this.return(error);
  }

  /**
   * Explicitly close the observation.
   *
   * After normal completion this awaits the existing cleanup receipt.
   * Returns the bounded close receipt directly; use `.orThrow()` or await the
   * result. This is intentionally not an `async` wrapper.
   */
  close(): AsyncResult<LiveCloseReceipt, UnexpectedError> {
    this.#cancel();
    return AsyncResult.try(() => this.#settleClose());
  }

  async [Symbol.asyncDispose](): Promise<void> {
    this.#cancel();
    await this.#settleClose().catch(() => {
      // Disposal is best-effort; the bounded close exchange already ran.
    });
  }
}

/** Build one abnormal consumer terminal outcome. */
export function consumerFailure(code: string, message: string): LiveEnd {
  const reason =
    code === "consumer_slow"
      ? "consumer_slow"
      : code === "delivery_gap"
        ? "delivery_gap"
        : code === "authorization_unavailable"
          ? "authorization_lost"
          : code === "permission_denied" ||
              code === "authorization_revoked" ||
              code === "authorization_expired"
            ? "authorization_lost"
            : code === "setup_timeout"
              ? "setup_timeout"
              : code === "peer_lost"
                ? "peer_lost"
                : code === "disconnected"
                  ? "disconnected"
                  : "protocol_error";
  return new LiveEnd(reason, new LiveStreamError(code, message));
}
