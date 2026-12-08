import {
  BaseError,
  isErr,
  isOk,
  Result,
  type AsyncResult,
} from "@oatscenter/result";
import { Backoff } from "../backoff.ts";
import { TransportError } from "../errors/index.ts";
import type { LiveEndReasonWire } from "../auth/protocol_wasm.ts";
import { LiveUsageError } from "./subscription.ts";
import { LiveEnd, LiveStreamError } from "./types.ts";

/** Recoverable `LiveStreamError.code` values that warrant automatic reconnect. */
const RECOVERABLE_LIVE_ERROR_CODES = new Set<string>([
  "peer_lost",
  "disconnected",
  "setup_timeout",
  "binding_changed",
  "session_not_found",
  "closed",
  "delivery_gap",
  "consumer_slow",
  "resource_exhausted",
  "authorization_unavailable",
  "authorization_expired",
]);

/** Recoverable `LiveEnd.reason` values when no `LiveStreamError` is attached. */
const RECOVERABLE_LIVE_END_REASONS = new Set<LiveEndReasonWire>([
  "peer_lost",
  "disconnected",
  "setup_timeout",
  "binding_changed",
  "consumer_slow",
  "delivery_gap",
  "resource_exhausted",
]);

/**
 * Returns whether a live stream failure is transient and can be recovered by
 * opening a fresh subscription with backoff.
 *
 * Transient failures include peer inactivity (`peer_lost`, e.g. after browser
 * tab sleep or service restart), transport disconnects, setup timeouts,
 * binding rollovers, delivery gaps, slow-consumer resets, and temporary
 * admission or authorization unavailability. Permanent failures such as
 * `permission_denied`, `authorization_revoked`, `invalid_request`,
 * `protocol_error`, `LiveUsageError`, and domain errors return `false`.
 */
export function isRecoverableLiveError(error: unknown): boolean {
  if (error instanceof LiveUsageError) return false;
  if (error instanceof LiveStreamError) {
    return RECOVERABLE_LIVE_ERROR_CODES.has(error.code);
  }
  if (error instanceof LiveEnd) {
    return isRecoverableLiveEnd(error);
  }
  if (error instanceof TransportError) {
    return true;
  }
  return false;
}

/**
 * Returns whether a committed `LiveEnd` outcome is transient and can be
 * recovered by opening a fresh subscription.
 */
export function isRecoverableLiveEnd(end: LiveEnd): boolean {
  if (end.error) return isRecoverableLiveError(end.error);
  return RECOVERABLE_LIVE_END_REASONS.has(end.reason);
}

/** Lifecycle status of a reconnecting live watch. */
export type LiveWatchStatus =
  "connecting" | "live" | "reconnecting" | "closed" | "error";

/** Detail provided when a live watch enters `"reconnecting"`. */
export type LiveWatchStatusDetail = {
  /** 1-based consecutive reconnect attempt number. */
  readonly attempt: number;
  /** Scheduled backoff delay before the next open attempt, in milliseconds. */
  readonly retryInMs: number;
  /** Recoverable error that triggered the reconnect. */
  readonly cause: unknown;
};

/** Context passed to `onOpen` each time a live subscription opens. */
export type LiveWatchOpenContext = {
  /** True when this open recovered from an earlier drop rather than the initial connect. */
  readonly reconnect: boolean;
};

/** Minimal stream shape accepted by `watchLive` (satisfied by `LiveSubscription<T>`). */
export type LiveWatchStream<T> = AsyncIterable<T> & {
  close?: () => unknown;
  readonly closed?: Promise<LiveEnd>;
  readonly active?: Promise<void>;
};

/** Return shapes accepted by `LiveWatchOptions.open`. */
export type LiveWatchOpenResult<T> =
  | AsyncResult<LiveWatchStream<T>, BaseError>
  | Promise<LiveWatchStream<T> | Result<LiveWatchStream<T>, BaseError>>
  | Result<LiveWatchStream<T>, BaseError>
  | LiveWatchStream<T>;

/** Configuration for `watchLive`. */
export type LiveWatchOptions<T> = {
  /**
   * Opens one live subscription. Accepts a generated Trellis `AsyncResult`,
   * a `Result`, or a `Promise` resolving to a `LiveSubscription<T>`.
   */
  open: (signal: AbortSignal) => LiveWatchOpenResult<T>;
  /** Called for each delivered item in stream order. */
  onItem: (item: T) => void | Promise<void>;
  /** Called each time a subscription opens (both initial connect and reconnects). */
  onOpen?: (context: LiveWatchOpenContext) => void;
  /** Called when the provider finishes the stream normally (`complete`). */
  onComplete?: () => void;
  /**
   * Called when the watch stops because of a non-recoverable error.
   * Transient errors like `peer_lost` and transport disconnects do not invoke
   * `onError`; they trigger automatic reconnection instead.
   */
  onError?: (error: unknown) => void;
  /** Called whenever the watch status changes. */
  onStatus?: (status: LiveWatchStatus, detail?: LiveWatchStatusDetail) => void;
  /**
   * Override whether an error triggers automatic reconnect.
   * Defaults to `isRecoverableLiveError`.
   */
  shouldReconnect?: (error: unknown) => boolean;
  /** External cancellation signal that stops the watch when aborted. */
  signal?: AbortSignal;
  /** Initial reconnect delay in milliseconds (default `500`). */
  initialBackoffMs?: number;
  /** Maximum reconnect delay in milliseconds (default `30_000`). */
  maxBackoffMs?: number;
  /**
   * When `true` (default), pauses reconnect attempts while `document.visibilityState === "hidden"`
   * and resumes immediately when the tab becomes visible or the browser comes online.
   */
  pauseWhenHidden?: boolean;
};

/** Handle returned by `watchLive` for inspecting status and stopping the watch. */
export type LiveWatch = {
  /** Current lifecycle status of the watch. */
  readonly status: LiveWatchStatus;
  /** Non-recoverable error that stopped the watch, if `status === "error"`. */
  readonly error: unknown;
  /** Wakes a pending reconnect backoff immediately, or restarts an errored watch. */
  retry(): void;
  /** Stops the watch, aborts any in-flight open, closes the active stream, and cancels timers. */
  stop(): void;
  /** Resolves once the watch has permanently stopped (closed or errored). */
  readonly done: Promise<void>;
  /** Disposes the watch (alias for `stop()`). */
  [Symbol.dispose](): void;
};

function isResultLike(value: unknown): value is Result<unknown, BaseError> {
  return (
    value instanceof Result ||
    (typeof value === "object" &&
      value !== null &&
      typeof (value as { orThrow?: unknown }).orThrow === "function" &&
      (isOk(value as Result<unknown, BaseError>) ||
        isErr(value as Result<unknown, BaseError>)))
  );
}

async function resolveOpenStream<T>(
  raw: LiveWatchOpenResult<T>,
): Promise<LiveWatchStream<T>> {
  const awaited = await raw;
  if (isResultLike(awaited)) {
    if (isErr(awaited)) {
      throw awaited.error;
    }
    return awaited.orThrow() as LiveWatchStream<T>;
  }
  return awaited;
}

function isDocumentHidden(): boolean {
  return (
    typeof document !== "undefined" && document.visibilityState === "hidden"
  );
}

/**
 * Maintains a resilient live subscription that automatically recovers from
 * transient failures (`peer_lost`, `disconnected`, `setup_timeout`,
 * `binding_changed`, `TransportError`, etc.) with exponential backoff and
 * browser tab-visibility awareness.
 *
 * Normal provider completion (`complete`) closes the watch cleanly without
 * reconnecting. Non-recoverable failures (such as `permission_denied`,
 * `authorization_revoked`, or `invalid_request`) stop the watch and invoke
 * `onError`.
 */
export function watchLive<T>(options: LiveWatchOptions<T>): LiveWatch {
  const shouldReconnect = options.shouldReconnect ?? isRecoverableLiveError;
  const pauseWhenHidden = options.pauseWhenHidden ?? true;
  const initialBackoffMs = Math.max(0, options.initialBackoffMs ?? 500);
  const backoff = new Backoff(
    initialBackoffMs,
    Math.max(0, options.maxBackoffMs ?? 30_000),
  );

  let status: LiveWatchStatus = "connecting";
  let terminalError: unknown = undefined;
  let stopped = false;
  let hasOpenedOnce = false;
  let hadFailure = false;
  let reconnectAttempt = 0;
  let attemptController: AbortController | undefined;
  let activeStream: LiveWatchStream<T> | undefined;
  let activeIterator: AsyncIterator<T> | undefined;
  let wakeWaiter: (() => void) | undefined;
  let currentRunId = 0;

  let done = Promise.withResolvers<void>();

  function setStatus(
    next: LiveWatchStatus,
    detail?: LiveWatchStatusDetail,
  ): void {
    status = next;
    options.onStatus?.(next, detail);
  }

  function disposeStream(
    stream: LiveWatchStream<T>,
    iterator?: AsyncIterator<T>,
  ): void {
    void stream.active?.catch(() => {});
    void stream.closed?.catch(() => {});
    if (stream.close) {
      try {
        const result = stream.close();
        if (
          result &&
          typeof (result as PromiseLike<unknown>).then === "function"
        ) {
          void Promise.resolve(result).catch(() => {
            // Best-effort close on teardown or reconnect.
          });
        }
      } catch {
        // Best-effort close on teardown or reconnect.
      }
      return;
    }
    try {
      const target = iterator ?? stream[Symbol.asyncIterator]();
      if (target.return) {
        void Promise.resolve(target.return()).catch(() => {
          // Best-effort iterator return on teardown.
        });
      }
    } catch {
      // Best-effort iterator return on teardown.
    }
  }

  function closeActiveStream(): void {
    const stream = activeStream;
    const iterator = activeIterator;
    activeStream = undefined;
    activeIterator = undefined;
    if (stream) {
      disposeStream(stream, iterator);
    } else if (iterator?.return) {
      try {
        void Promise.resolve(iterator.return()).catch(() => {
          // Best-effort iterator return on teardown.
        });
      } catch {
        // Best-effort iterator return on teardown.
      }
    }
  }

  function stop(): void {
    if (stopped) return;
    stopped = true;
    attemptController?.abort();
    attemptController = undefined;
    closeActiveStream();
    const wake = wakeWaiter;
    wakeWaiter = undefined;
    wake?.();
    if (status !== "closed" && status !== "error") {
      setStatus("closed");
    }
  }

  function waitUntilReconnect(delayMs: number): Promise<void> {
    if (stopped) return Promise.resolve();
    return new Promise<void>((resolve) => {
      let timer: ReturnType<typeof setTimeout> | undefined;
      let settled = false;

      const finish = () => {
        if (settled) return;
        settled = true;
        if (timer !== undefined) {
          clearTimeout(timer);
          timer = undefined;
        }
        if (wakeWaiter === finish) {
          wakeWaiter = undefined;
        }
        if (typeof document !== "undefined") {
          document.removeEventListener("visibilitychange", onVisibilityChange);
        }
        if (typeof window !== "undefined") {
          window.removeEventListener("online", onOnline);
        }
        resolve();
      };

      const startTimer = () => {
        if (settled || timer !== undefined) return;
        timer = setTimeout(finish, delayMs);
      };

      const onVisibilityChange = () => {
        if (settled || stopped) return;
        if (!isDocumentHidden()) {
          finish();
        }
      };

      const onOnline = () => {
        if (settled || stopped) return;
        if (!pauseWhenHidden || !isDocumentHidden()) {
          finish();
        }
      };

      wakeWaiter = finish;

      if (typeof document !== "undefined") {
        document.addEventListener("visibilitychange", onVisibilityChange);
      }
      if (typeof window !== "undefined") {
        window.addEventListener("online", onOnline);
      }

      if (!pauseWhenHidden || !isDocumentHidden()) {
        startTimer();
      }
    });
  }

  const onExternalAbort = () => {
    stop();
  };
  if (options.signal) {
    if (options.signal.aborted) {
      stopped = true;
      setStatus("closed");
    } else {
      options.signal.addEventListener("abort", onExternalAbort, { once: true });
    }
  }

  async function run(
    runId: number,
    runDone: PromiseWithResolvers<void>,
  ): Promise<void> {
    try {
      while (!stopped && runId === currentRunId) {
        if (pauseWhenHidden && isDocumentHidden()) {
          await waitUntilReconnect(0);
          if (stopped || runId !== currentRunId) break;
        }

        setStatus("connecting");
        const controller = new AbortController();
        attemptController = controller;

        let stream: LiveWatchStream<T>;
        try {
          stream = await resolveOpenStream(options.open(controller.signal));
        } catch (openError) {
          if (attemptController === controller) {
            attemptController = undefined;
          }
          if (stopped || controller.signal.aborted || runId !== currentRunId)
            break;
          if (!shouldReconnect(openError)) {
            terminalError = openError;
            stopped = true;
            setStatus("error");
            options.onError?.(openError);
            break;
          }
          hadFailure = true;
          reconnectAttempt += 1;
          const retryInMs = backoff.failed();
          setStatus("reconnecting", {
            attempt: reconnectAttempt,
            retryInMs,
            cause: openError,
          });
          await waitUntilReconnect(retryInMs);
          continue;
        }

        if (stopped || controller.signal.aborted || runId !== currentRunId) {
          disposeStream(stream);
          break;
        }

        activeStream = stream;
        const isReconnect = hasOpenedOnce || hadFailure;
        hasOpenedOnce = true;
        hadFailure = false;

        let streamError: unknown = undefined;
        let hasStreamError = false;
        let callbackError: unknown = undefined;
        let hasCallbackError = false;
        let backoffReset = false;
        const resetBackoff = () => {
          if (backoffReset) return;
          backoffReset = true;
          reconnectAttempt = 0;
          backoff.succeeded();
        };

        try {
          const iterator = stream[Symbol.asyncIterator]();
          activeIterator = iterator;

          if (stream.active) {
            void stream.active
              .then(() => {
                if (
                  activeStream === stream &&
                  !stopped &&
                  !controller.signal.aborted &&
                  runId === currentRunId
                ) {
                  resetBackoff();
                }
              })
              .catch(() => {
                // Activation failures are surfaced through stream iteration.
              });
          }

          try {
            setStatus("live");
            options.onOpen?.({ reconnect: isReconnect });
          } catch (err) {
            callbackError = err;
            hasCallbackError = true;
          }

          if (
            !hasCallbackError &&
            !stopped &&
            !controller.signal.aborted &&
            runId === currentRunId
          ) {
            while (
              !stopped &&
              !controller.signal.aborted &&
              runId === currentRunId
            ) {
              let step: IteratorResult<T>;
              try {
                step = await iterator.next();
              } catch (err) {
                streamError = err;
                hasStreamError = true;
                break;
              }
              if (step.done) break;
              resetBackoff();
              if (
                stopped ||
                controller.signal.aborted ||
                runId !== currentRunId
              )
                break;
              try {
                await options.onItem(step.value);
              } catch (err) {
                callbackError = err;
                hasCallbackError = true;
                break;
              }
            }
          }
        } finally {
          if (attemptController === controller) {
            attemptController = undefined;
          }
          closeActiveStream();
        }

        if (stopped || controller.signal.aborted || runId !== currentRunId)
          break;

        if (hasCallbackError) {
          terminalError = callbackError;
          stopped = true;
          setStatus("error");
          options.onError?.(callbackError);
          break;
        }

        if (hasStreamError) {
          if (!shouldReconnect(streamError)) {
            terminalError = streamError;
            stopped = true;
            setStatus("error");
            options.onError?.(streamError);
            break;
          }
          hadFailure = true;
          reconnectAttempt += 1;
          const retryInMs = backoff.failed();
          setStatus("reconnecting", {
            attempt: reconnectAttempt,
            retryInMs,
            cause: streamError,
          });
          await waitUntilReconnect(retryInMs);
          continue;
        }

        // Stream reached EOF without throwing: inspect committed LiveEnd when available.
        const end = stream.closed ? await stream.closed : undefined;
        if (stopped || controller.signal.aborted || runId !== currentRunId)
          break;
        if (!end || end.isComplete()) {
          stopped = true;
          setStatus("closed");
          options.onComplete?.();
          break;
        }
        if (end.reason === "cancelled") {
          stopped = true;
          setStatus("closed");
          break;
        }
        const eofCause: unknown = end.error ?? end;
        if (end.reason === "local_shutdown" || shouldReconnect(eofCause)) {
          hadFailure = true;
          reconnectAttempt += 1;
          const retryInMs = backoff.failed();
          setStatus("reconnecting", {
            attempt: reconnectAttempt,
            retryInMs,
            cause: eofCause,
          });
          await waitUntilReconnect(retryInMs);
          continue;
        }
        terminalError = eofCause;
        stopped = true;
        setStatus("error");
        options.onError?.(eofCause);
        break;
      }
    } finally {
      if (runId === currentRunId) {
        if (options.signal) {
          options.signal.removeEventListener("abort", onExternalAbort);
        }
        if (status !== "closed" && status !== "error") {
          setStatus("closed");
        }
      }
      runDone.resolve();
    }
  }

  const initialRunId = ++currentRunId;
  let runPromise: Promise<void> = stopped
    ? Promise.resolve()
    : run(initialRunId, done);
  if (stopped) {
    done.resolve();
  }

  function retry(): void {
    if (wakeWaiter) {
      const wake = wakeWaiter;
      wakeWaiter = undefined;
      wake();
      return;
    }
    if (status === "error" && !options.signal?.aborted) {
      stopped = false;
      terminalError = undefined;
      reconnectAttempt = 0;
      backoff.succeeded();
      done = Promise.withResolvers<void>();
      const nextRunId = ++currentRunId;
      if (options.signal) {
        options.signal.addEventListener("abort", onExternalAbort, {
          once: true,
        });
      }
      runPromise = run(nextRunId, done);
    }
  }

  void runPromise;

  return {
    get status() {
      return status;
    },
    get error() {
      return terminalError;
    },
    retry,
    stop,
    get done() {
      return done.promise;
    },
    [Symbol.dispose]() {
      stop();
    },
  };
}
