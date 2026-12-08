import assert from "node:assert/strict";
import { test } from "node:test";
import { AsyncResult } from "@oatscenter/result";

import { TransportError } from "../errors/index.ts";
import {
  ConsumerCore,
  LiveSubscription,
  LiveUsageError,
} from "./subscription.ts";
import {
  LiveCancellation,
  type LiveCloseReceipt,
  LiveEnd,
  LiveStreamError,
} from "./types.ts";
import {
  isRecoverableLiveEnd,
  isRecoverableLiveError,
  watchLive,
  type LiveWatchStatus,
} from "./watch.ts";

function makeSubscription<T>(
  onClose?: () => void,
  initialPhase: "active" | "activating" = "active",
): {
  core: ConsumerCore<T>;
  sub: LiveSubscription<T>;
} {
  const core = new ConsumerCore<T>("session", "standalone");
  core.setPhase(initialPhase);
  const sub = new LiveSubscription(core, new LiveCancellation(), () => {
    onClose?.();
    const receipt: LiveCloseReceipt = {
      end: core.committedEnd() ?? new LiveEnd("cancelled"),
      remote: "not-required",
      cleanup: "complete",
    };
    return Promise.resolve(receipt);
  });
  return { core, sub };
}

test("isRecoverableLiveError and isRecoverableLiveEnd distinguish transient from permanent failures", () => {
  for (const code of [
    "peer_lost",
    "disconnected",
    "setup_timeout",
    "binding_changed",
    "session_not_found",
    "delivery_gap",
    "consumer_slow",
    "resource_exhausted",
    "authorization_unavailable",
    "authorization_expired",
  ]) {
    assert.equal(
      isRecoverableLiveError(new LiveStreamError(code, code)),
      true,
      `expected ${code} to be recoverable`,
    );
  }

  assert.equal(
    isRecoverableLiveError(
      new TransportError({
        code: "trellis.transport.disconnected",
        message: "nats disconnected",
        hint: "wait for reconnect",
      }),
    ),
    true,
  );
  assert.equal(isRecoverableLiveEnd(new LiveEnd("peer_lost")), true);
  assert.equal(isRecoverableLiveEnd(new LiveEnd("complete")), false);
  assert.equal(
    isRecoverableLiveEnd(
      new LiveEnd(
        "authorization_lost",
        new LiveStreamError("permission_denied", "forbidden"),
      ),
    ),
    false,
  );

  for (const code of [
    "permission_denied",
    "authorization_revoked",
    "invalid_request",
    "unsupported_protocol",
    "payload_too_large",
    "protocol_error",
  ]) {
    assert.equal(
      isRecoverableLiveError(new LiveStreamError(code, code)),
      false,
      `expected ${code} to be non-recoverable`,
    );
  }
  assert.equal(isRecoverableLiveError(new LiveUsageError("bad call")), false);
  assert.equal(isRecoverableLiveError(new Error("boom")), false);
});

test("watchLive recovers from peer_lost without surfacing an error and resumes on a fresh subscription", async () => {
  const items: string[] = [];
  const opens: boolean[] = [];
  const statuses: LiveWatchStatus[] = [];
  const errors: unknown[] = [];
  let completed = false;
  let openCount = 0;

  let firstCore: ConsumerCore<string> | undefined;

  const watch = watchLive<string>({
    initialBackoffMs: 5,
    maxBackoffMs: 20,
    pauseWhenHidden: false,
    open: () => {
      openCount += 1;
      const { core, sub } = makeSubscription<string>();
      if (openCount === 1) {
        firstCore = core;
        core.admit({ value: "first", encodedLen: 5 });
      } else {
        core.admit({ value: "recovered", encodedLen: 9 });
        core.setPhase("draining");
        core.setPendingEnd(new LiveEnd("complete"));
      }
      return AsyncResult.ok(sub);
    },
    onOpen: ({ reconnect }) => opens.push(reconnect),
    onItem: (item) => {
      items.push(item);
      if (item === "first") {
        firstCore?.commitEnd(
          new LiveEnd(
            "peer_lost",
            new LiveStreamError(
              "peer_lost",
              "live provider silent past the inactivity bound",
            ),
          ),
        );
      }
    },
    onStatus: (s) => statuses.push(s),
    onError: (e) => errors.push(e),
    onComplete: () => {
      completed = true;
    },
  });

  await watch.done;

  assert.deepEqual(items, ["first", "recovered"]);
  assert.deepEqual(opens, [false, true]);
  assert.deepEqual(errors, []);
  assert.equal(completed, true);
  assert.equal(watch.status, "closed");
  assert.equal(watch.error, undefined);
  assert.ok(statuses.includes("reconnecting"));
});

test("watchLive retries recoverable AsyncResult open errors with backoff and succeeds once available", async () => {
  const retryDelays: number[] = [];
  const items: number[] = [];
  let attempts = 0;

  const watch = watchLive<number>({
    initialBackoffMs: 5,
    maxBackoffMs: 20,
    pauseWhenHidden: false,
    open: () => {
      attempts += 1;
      if (attempts < 3) {
        return AsyncResult.err(
          new TransportError({
            code: "trellis.transport.unavailable",
            message: "service restarting",
            hint: "retry",
          }),
        );
      }
      const { core, sub } = makeSubscription<number>();
      core.admit({ value: 42, encodedLen: 2 });
      core.setPhase("draining");
      core.setPendingEnd(new LiveEnd("complete"));
      return AsyncResult.ok(sub);
    },
    onItem: (item) => {
      items.push(item);
    },
    onStatus: (status, detail) => {
      if (status === "reconnecting" && detail) {
        retryDelays.push(detail.retryInMs);
      }
    },
  });

  await watch.done;

  assert.equal(attempts, 3);
  assert.deepEqual(retryDelays, [5, 10]);
  assert.deepEqual(items, [42]);
  assert.equal(watch.status, "closed");
});

test("watchLive stops on non-recoverable permission_denied and allows manual retry", async () => {
  const errors: unknown[] = [];
  const items: string[] = [];
  let attempts = 0;

  const watch = watchLive<string>({
    initialBackoffMs: 5,
    pauseWhenHidden: false,
    open: () => {
      attempts += 1;
      if (attempts === 1) {
        const { core, sub } = makeSubscription<string>();
        core.commitEnd(
          new LiveEnd(
            "authorization_lost",
            new LiveStreamError("permission_denied", "not allowed"),
          ),
        );
        return AsyncResult.ok(sub);
      }
      const { core, sub } = makeSubscription<string>();
      core.admit({ value: "after-retry", encodedLen: 11 });
      core.setPhase("draining");
      core.setPendingEnd(new LiveEnd("complete"));
      return AsyncResult.ok(sub);
    },
    onItem: (item) => {
      items.push(item);
    },
    onError: (cause) => {
      errors.push(cause);
    },
  });

  await watch.done;

  assert.equal(attempts, 1);
  assert.equal(watch.status, "error");
  assert.equal(errors.length, 1);
  assert.ok(watch.error instanceof LiveStreamError);
  assert.equal(watch.error.code, "permission_denied");

  // Manual retry restarts cleanly.
  const finished = Promise.withResolvers<void>();
  watch.retry();
  const poll = setInterval(() => {
    if (watch.status === "closed") {
      clearInterval(poll);
      finished.resolve();
    }
  }, 5);
  await finished.promise;

  assert.equal(attempts, 2);
  assert.deepEqual(items, ["after-retry"]);
  assert.equal(watch.error, undefined);
});

test("watchLive stop() closes the active subscription and cancels reconnect without error", async () => {
  let closedCount = 0;
  const errors: unknown[] = [];
  const opened = Promise.withResolvers<void>();

  const watch = watchLive<string>({
    initialBackoffMs: 5_000,
    pauseWhenHidden: false,
    open: () => {
      const { sub } = makeSubscription<string>(() => {
        closedCount += 1;
      });
      return AsyncResult.ok(sub);
    },
    onOpen: () => opened.resolve(),
    onItem: () => {},
    onError: (cause) => errors.push(cause),
  });

  await opened.promise;
  assert.equal(watch.status, "live");

  watch.stop();
  await watch.done;

  assert.equal(watch.status, "closed");
  assert.equal(closedCount, 1);
  assert.deepEqual(errors, []);
});

test("watchLive external AbortSignal aborts an in-flight open cleanly", async () => {
  const controller = new AbortController();
  const errors: unknown[] = [];
  let sawAbort = false;

  const watch = watchLive<string>({
    signal: controller.signal,
    pauseWhenHidden: false,
    open: (signal) =>
      new Promise((_, reject) => {
        signal.addEventListener("abort", () => {
          sawAbort = true;
          reject(new Error("aborted"));
        });
      }),
    onItem: () => {},
    onError: (cause) => errors.push(cause),
  });

  controller.abort();
  await watch.done;

  assert.equal(sawAbort, true);
  assert.equal(watch.status, "closed");
  assert.deepEqual(errors, []);
});

test("watchLive reconnects after graceful provider local_shutdown EOF (#239)", async () => {
  const items: string[] = [];
  const opens: boolean[] = [];
  const errors: unknown[] = [];
  let completed = false;
  let openCount = 0;
  let firstCore: ConsumerCore<string> | undefined;

  const watch = watchLive<string>({
    initialBackoffMs: 5,
    maxBackoffMs: 20,
    pauseWhenHidden: false,
    open: () => {
      openCount += 1;
      const { core, sub } = makeSubscription<string>();
      if (openCount === 1) {
        firstCore = core;
        core.admit({ value: "before-restart", encodedLen: 14 });
      } else {
        core.admit({ value: "after-restart", encodedLen: 13 });
        core.setPhase("draining");
        core.setPendingEnd(new LiveEnd("complete"));
      }
      return AsyncResult.ok(sub);
    },
    onOpen: ({ reconnect }) => opens.push(reconnect),
    onItem: (item) => {
      items.push(item);
      if (item === "before-restart") {
        // Error-free graceful provider shutdown produces ordinary EOF with reason "local_shutdown".
        firstCore?.commitEnd(new LiveEnd("local_shutdown"));
      }
    },
    onError: (cause) => errors.push(cause),
    onComplete: () => {
      completed = true;
    },
  });

  await watch.done;

  assert.deepEqual(items, ["before-restart", "after-restart"]);
  assert.deepEqual(opens, [false, true]);
  assert.deepEqual(errors, []);
  assert.equal(completed, true);
  assert.equal(watch.status, "closed");
});

test("watchLive reports reconnect=true on first successful open after initial failure (#240)", async () => {
  const opens: boolean[] = [];
  let attempts = 0;

  const watch = watchLive<string>({
    initialBackoffMs: 5,
    pauseWhenHidden: false,
    open: () => {
      attempts += 1;
      if (attempts === 1) {
        return AsyncResult.err(
          new TransportError({
            code: "trellis.transport.unavailable",
            message: "starting",
            hint: "retry",
          }),
        );
      }
      const { core, sub } = makeSubscription<string>();
      core.setPhase("draining");
      core.setPendingEnd(new LiveEnd("complete"));
      return AsyncResult.ok(sub);
    },
    onOpen: ({ reconnect }) => opens.push(reconnect),
    onItem: () => {},
  });

  await watch.done;
  assert.deepEqual(opens, [true]);
});

test("watchLive keeps increasing backoff across immediate activation failures (#243)", async () => {
  const retryDelays: number[] = [];
  let attempts = 0;

  const watch = watchLive<string>({
    initialBackoffMs: 5,
    maxBackoffMs: 40,
    pauseWhenHidden: false,
    open: () => {
      attempts += 1;
      const { core, sub } = makeSubscription<string>(
        undefined,
        attempts <= 3 ? "activating" : "active",
      );
      if (attempts <= 3) {
        core.commitEnd(
          new LiveEnd(
            "setup_timeout",
            new LiveStreamError("setup_timeout", "activation timed out"),
          ),
        );
      } else {
        core.admit({ value: "ok", encodedLen: 2 });
        core.setPhase("draining");
        core.setPendingEnd(new LiveEnd("complete"));
      }
      return AsyncResult.ok(sub);
    },
    onItem: () => {},
    onStatus: (status, detail) => {
      if (status === "reconnecting" && detail) {
        retryDelays.push(detail.retryInMs);
      }
    },
  });

  await watch.done;
  assert.deepEqual(retryDelays, [5, 10, 20]);
});

test("watchLive refreshes done promise after manual retry (#245)", async () => {
  let attempts = 0;
  const items: string[] = [];

  const watch = watchLive<string>({
    initialBackoffMs: 5,
    pauseWhenHidden: false,
    open: () => {
      attempts += 1;
      const { core, sub } = makeSubscription<string>();
      if (attempts === 1) {
        core.commitEnd(
          new LiveEnd(
            "authorization_lost",
            new LiveStreamError("permission_denied", "forbidden"),
          ),
        );
      } else {
        setTimeout(() => {
          core.admit({ value: "retried", encodedLen: 7 });
          core.setPhase("draining");
          core.setPendingEnd(new LiveEnd("complete"));
        }, 15);
      }
      return AsyncResult.ok(sub);
    },
    onItem: (item) => {
      items.push(item);
    },
  });

  await watch.done;
  assert.equal(watch.status, "error");
  assert.deepEqual(items, []);

  watch.retry();
  await watch.done;
  assert.equal(watch.status, "closed");
  assert.deepEqual(items, ["retried"]);
});

test("watchLive notifies closed immediately when started with pre-aborted signal (#246)", async () => {
  const controller = new AbortController();
  controller.abort();
  let opened = 0;
  const statuses: LiveWatchStatus[] = [];

  const watch = watchLive<string>({
    signal: controller.signal,
    pauseWhenHidden: false,
    open: () => {
      opened += 1;
      const { sub } = makeSubscription<string>();
      return AsyncResult.ok(sub);
    },
    onItem: () => {},
    onStatus: (s) => statuses.push(s),
  });

  await watch.done;
  assert.equal(opened, 0);
  assert.equal(watch.status, "closed");
  assert.deepEqual(statuses, ["closed"]);
});

test("watchLive closes the opened subscription if onOpen throws (#247)", async () => {
  let closedCount = 0;
  const errors: unknown[] = [];

  const watch = watchLive<string>({
    pauseWhenHidden: false,
    open: () => {
      const { sub } = makeSubscription<string>(() => {
        closedCount += 1;
      });
      return AsyncResult.ok(sub);
    },
    onOpen: () => {
      throw new Error("onOpen boom");
    },
    onItem: () => {},
    onError: (cause) => errors.push(cause),
  });

  await watch.done;
  assert.equal(closedCount, 1);
  assert.equal(watch.status, "error");
  assert.equal(errors.length, 1);
  assert.match(String(errors[0]), /onOpen boom/);
});

test("watchLive closes return()-only async iterators when onOpen throws (#247)", async () => {
  let returnCalled = 0;
  const errors: unknown[] = [];

  const watch = watchLive<string>({
    pauseWhenHidden: false,
    open: () => ({
      [Symbol.asyncIterator]() {
        return {
          next: () => new Promise<IteratorResult<string>>(() => {}),
          return: () => {
            returnCalled += 1;
            return Promise.resolve({ done: true, value: undefined });
          },
        };
      },
    }),
    onOpen: () => {
      throw new Error("iterator onOpen boom");
    },
    onItem: () => {},
    onError: (cause) => errors.push(cause),
  });

  await watch.done;
  assert.equal(returnCalled, 1);
  assert.equal(watch.status, "error");
  assert.equal(errors.length, 1);
});

test("watchLive retry() called synchronously inside onError keeps new done pending (#245)", async () => {
  let attempts = 0;
  const items: string[] = [];
  let retriedDone: Promise<void> | undefined;

  const watch = watchLive<string>({
    initialBackoffMs: 5,
    pauseWhenHidden: false,
    open: () => {
      attempts += 1;
      const { core, sub } = makeSubscription<string>();
      if (attempts === 1) {
        core.commitEnd(
          new LiveEnd(
            "authorization_lost",
            new LiveStreamError("permission_denied", "forbidden"),
          ),
        );
      } else {
        setTimeout(() => {
          core.admit({ value: "from-onError-retry", encodedLen: 18 });
          core.setPhase("draining");
          core.setPendingEnd(new LiveEnd("complete"));
        }, 25);
      }
      return AsyncResult.ok(sub);
    },
    onItem: (item) => {
      items.push(item);
    },
    onError: () => {
      watch.retry();
      retriedDone = watch.done;
    },
  });

  // Wait for the first error + synchronous retry inside onError, then await the retried run's done.
  await new Promise((resolve) => setTimeout(resolve, 5));
  assert.ok(retriedDone, "onError should have triggered retry()");
  assert.deepEqual(items, [], "retried run should still be active");
  await retriedDone;
  assert.deepEqual(items, ["from-onError-retry"]);
  assert.equal(watch.status, "closed");
});

test("watchLive does not reset backoff on late activation failures before active phase (#243)", async () => {
  const retryDelays: number[] = [];
  let attempts = 0;

  const watch = watchLive<string>({
    initialBackoffMs: 5,
    maxBackoffMs: 40,
    pauseWhenHidden: false,
    open: () => {
      attempts += 1;
      const { core, sub } = makeSubscription<string>(
        undefined,
        attempts <= 2 ? "activating" : "active",
      );
      if (attempts <= 2) {
        setTimeout(() => {
          core.commitEnd(
            new LiveEnd(
              "setup_timeout",
              new LiveStreamError("setup_timeout", "slow activation failed"),
            ),
          );
        }, 60);
      } else {
        core.admit({ value: "ok", encodedLen: 2 });
        core.setPhase("draining");
        core.setPendingEnd(new LiveEnd("complete"));
      }
      return AsyncResult.ok(sub);
    },
    onItem: () => {},
    onStatus: (status, detail) => {
      if (status === "reconnecting" && detail) {
        retryDelays.push(detail.retryInMs);
      }
    },
  });

  await watch.done;
  assert.deepEqual(retryDelays, [5, 10]);
});

test("watchLive disposes a late-resolving return()-only stream after stop() (#251)", async () => {
  let returnCalled = 0;
  const openGate = Promise.withResolvers<void>();

  const watch = watchLive<string>({
    pauseWhenHidden: false,
    open: async () => {
      await openGate.promise;
      return {
        [Symbol.asyncIterator]() {
          return {
            next: () => new Promise<IteratorResult<string>>(() => {}),
            return: () => {
              returnCalled += 1;
              return Promise.resolve({ done: true, value: undefined });
            },
          };
        },
      };
    },
    onItem: () => {},
  });

  watch.stop();
  openGate.resolve();
  await watch.done;
  assert.equal(returnCalled, 1);
  assert.equal(watch.status, "closed");
});

test("watchLive ignores rejections on a custom stream active promise (#252)", async () => {
  let unhandled = false;
  const onUnhandled = () => {
    unhandled = true;
  };
  process.once("unhandledRejection", onUnhandled);
  try {
    const watch = watchLive<string>({
      pauseWhenHidden: false,
      open: () => ({
        active: Promise.reject(new Error("custom activation rejected")),
        async *[Symbol.asyncIterator]() {
          yield "ok";
        },
      }),
      onItem: () => {},
    });

    await watch.done;
    await new Promise((resolve) => setTimeout(resolve, 10));
    assert.equal(unhandled, false);
    assert.equal(watch.status, "closed");
  } finally {
    process.removeListener("unhandledRejection", onUnhandled);
  }
});

test("watchLive ignores rejected active promise on a late-arriving stream after stop() (#252)", async () => {
  let unhandled = false;
  const onUnhandled = () => {
    unhandled = true;
  };
  const openGate = Promise.withResolvers<void>();
  process.once("unhandledRejection", onUnhandled);
  try {
    const watch = watchLive<string>({
      pauseWhenHidden: false,
      open: async () => {
        await openGate.promise;
        return {
          active: Promise.reject(new Error("late activation rejected")),
          async *[Symbol.asyncIterator]() {
            yield "never";
          },
        };
      },
      onItem: () => {},
    });

    watch.stop();
    openGate.resolve();
    await watch.done;
    await new Promise((resolve) => setTimeout(resolve, 10));
    assert.equal(unhandled, false);
    assert.equal(watch.status, "closed");
  } finally {
    process.removeListener("unhandledRejection", onUnhandled);
  }
});
