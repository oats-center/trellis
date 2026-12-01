/**
 * The waits between attempts of work that keeps failing: `firstMs` after the
 * first failure, doubling with each further failure up to `longestMs`, and
 * back to `firstMs` once the work succeeds.
 *
 * Retry loops in the SDK share this so they all wait the same way (see
 * `design/core/engineering-patterns.md`). It is internal to the package.
 */
export class Backoff {
  readonly #firstMs: number;
  readonly #longestMs: number;
  #failures = 0;

  /** Waits that start at `firstMs` and double up to `longestMs`. */
  constructor(firstMs: number, longestMs: number) {
    this.#firstMs = firstMs;
    this.#longestMs = longestMs;
  }

  /** The wait the next failure returns, in milliseconds, without counting one. */
  get nextDelayMs(): number {
    return Math.min(
      this.#firstMs * 2 ** Math.min(this.#failures, 31),
      this.#longestMs,
    );
  }

  /** Counts a failure and returns how long to wait, in milliseconds, before trying again. */
  failed(): number {
    const delay = this.nextDelayMs;
    this.#failures += 1;
    return delay;
  }

  /** Starts the waits over after the work succeeded. */
  succeeded(): void {
    this.#failures = 0;
  }
}

/**
 * Lets repeated failure logs through at most once per interval while counting
 * repeats held back between logged lines, matching `LogLimit` in Rust.
 */
export class LogLimit {
  readonly #everyMs: number;
  #lastMs: number | undefined;
  #held = 0;

  /** Lets a line through at most once every `everyMs` (default 60s). */
  constructor(everyMs = 60_000) {
    this.#everyMs = everyMs;
  }

  /**
   * Whether to log the failure now: returns how many repeats were held back
   * since the last logged line (`0` on the first failure), or `undefined` to
   * hold this repeat back.
   */
  admit(nowMs = performance.now()): number | undefined {
    if (this.#lastMs !== undefined && nowMs - this.#lastMs < this.#everyMs) {
      this.#held += 1;
      return undefined;
    }
    this.#lastMs = nowMs;
    const held = this.#held;
    this.#held = 0;
    return held;
  }

  /**
   * Records that the work succeeded. Returns `true` when at least one failure
   * had been logged since the last recovery, so the next failure logs at once.
   */
  recovered(): boolean {
    this.#held = 0;
    const hadFailure = this.#lastMs !== undefined;
    this.#lastMs = undefined;
    return hadFailure;
  }
}
