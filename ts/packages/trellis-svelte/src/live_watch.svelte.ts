import {
  watchLive,
  type LiveWatch,
  type LiveWatchOptions,
  type LiveWatchStatus,
  type LiveWatchStatusDetail,
} from "@oatscenter/trellis";

/** Options accepted by `LiveWatchController.start`. */
export type LiveWatchControllerOptions<T> = Omit<
  LiveWatchOptions<T>,
  "onItem"
> & {
  /**
   * Optional per-item handler. Even when omitted, each delivered item is
   * stored on `controller.latest`.
   */
  onItem?: (item: T) => void | Promise<void>;
};

/**
 * Svelte 5 rune controller around `watchLive`.
 *
 * Automatically reconnects on transient live failures (`peer_lost`,
 * `disconnected`, `setup_timeout`, `binding_changed`, `TransportError`) with
 * backoff and tab-visibility awareness, exposing only non-recoverable failures
 * on `error`.
 */
export class LiveWatchController<T> {
  #status = $state<LiveWatchStatus>("closed");
  #latest = $state.raw<T | undefined>(undefined);
  #error = $state.raw<unknown>(undefined);
  #reconnectAttempt = $state(0);
  #retryInMs = $state<number | undefined>(undefined);
  #watch: LiveWatch | undefined;
  #generation = 0;

  /** Current lifecycle status of the live watch. */
  get status(): LiveWatchStatus {
    return this.#status;
  }

  /** Most recent item delivered by the stream, if any. */
  get latest(): T | undefined {
    return this.#latest;
  }

  /** Non-recoverable error that stopped the watch, if `status === "error"`. */
  get error(): unknown {
    return this.#error;
  }

  /** 1-based consecutive reconnect attempt count while reconnecting, or `0`. */
  get reconnectAttempt(): number {
    return this.#reconnectAttempt;
  }

  /** Scheduled reconnect delay in milliseconds while reconnecting, if any. */
  get retryInMs(): number | undefined {
    return this.#retryInMs;
  }

  /** True while the live stream is actively connected. */
  get isLive(): boolean {
    return this.#status === "live";
  }

  /** True while recovering from a transient disconnect or tab sleep. */
  get isReconnecting(): boolean {
    return this.#status === "reconnecting";
  }

  /**
   * Starts (or restarts) the live watch with the given options.
   * Any previously active watch owned by this controller is stopped first.
   */
  start(options: LiveWatchControllerOptions<T>): void {
    this.#stopCurrent();
    const generation = ++this.#generation;
    this.#error = undefined;
    this.#reconnectAttempt = 0;
    this.#retryInMs = undefined;
    this.#status = "connecting";

    this.#watch = watchLive<T>({
      ...options,
      onItem: async (item) => {
        if (generation !== this.#generation) return;
        this.#latest = item;
        await options.onItem?.(item);
      },
      onStatus: (
        nextStatus: LiveWatchStatus,
        detail?: LiveWatchStatusDetail,
      ) => {
        if (generation !== this.#generation) return;
        this.#status = nextStatus;
        if (nextStatus === "reconnecting") {
          this.#reconnectAttempt =
            detail?.attempt ?? this.#reconnectAttempt + 1;
          this.#retryInMs = detail?.retryInMs;
        } else {
          this.#reconnectAttempt = 0;
          this.#retryInMs = undefined;
        }
        options.onStatus?.(nextStatus, detail);
      },
      onError: (cause) => {
        if (generation !== this.#generation) return;
        this.#error = cause;
        options.onError?.(cause);
      },
    });
    if (generation === this.#generation) {
      this.#status = this.#watch.status;
    }
  }

  /** Wakes a pending reconnect immediately, or retries an errored watch. */
  retry(): void {
    if (!this.#watch) return;
    if (this.#status === "error") {
      this.#error = undefined;
    }
    this.#watch.retry();
  }

  /** Stops the active watch and cancels any pending reconnect timer. */
  stop(): void {
    ++this.#generation;
    this.#stopCurrent();
    this.#status = "closed";
    this.#reconnectAttempt = 0;
    this.#retryInMs = undefined;
  }

  /** Alias for `stop()`, matching `OwnAuthorityController.dispose()`. */
  dispose(): void {
    this.stop();
  }

  #stopCurrent(): void {
    const existing = this.#watch;
    this.#watch = undefined;
    existing?.stop();
  }
}
