import { deepEqual, equal } from "node:assert/strict";
import { test } from "node:test";
import { watchLive } from "@oatscenter/trellis";

import { IntervalTimer, RefreshScheduler } from "./live_refresh.ts";

function delay(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

test("U11 continuous events cannot starve a coalesced refresh", async () => {
  let refreshes = 0;
  const scheduler = new RefreshScheduler({
    onRefresh: () => {
      refreshes += 1;
      return Promise.resolve();
    },
    delayMs: 10,
  });

  for (let index = 0; index < 20; index += 1) {
    scheduler.notify();
    await delay(1);
  }
  await delay(30);
  equal(
    refreshes >= 1,
    true,
    "a burst still refreshes within the original window",
  );
  scheduler.dispose();
});

test("U11 one in-flight read plus one trailing refresh", async () => {
  let refreshes = 0;
  let release = () => {};
  const scheduler = new RefreshScheduler({
    delayMs: 1,
    onRefresh: async () => {
      refreshes += 1;
      if (refreshes === 1) {
        await new Promise<void>((resolve) => {
          release = resolve;
        });
      }
    },
  });

  scheduler.notify();
  await delay(5);
  equal(refreshes, 1);
  scheduler.notify();
  scheduler.notify();
  release();
  await delay(15);
  equal(
    refreshes,
    2,
    "events during a read produce exactly one trailing refresh",
  );
  scheduler.dispose();
});

test("U11 disposal stops timers and retries", async () => {
  let refreshes = 0;
  const scheduler = new RefreshScheduler({
    delayMs: 5,
    onRefresh: () => {
      refreshes += 1;
      return Promise.resolve();
    },
  });
  scheduler.notify();
  scheduler.dispose();
  await delay(20);
  equal(refreshes, 0);
});

test("U11 a suspended scope cancels its pending refresh", async () => {
  let refreshes = 0;
  let allowed = false;
  const scheduler = new RefreshScheduler({
    delayMs: 5,
    canRefresh: () => allowed,
    onRefresh: () => {
      refreshes += 1;
      return Promise.resolve();
    },
  });
  scheduler.notify();
  await delay(15);
  equal(refreshes, 0);
  allowed = true;
  await scheduler.refreshNow();
  equal(refreshes, 1);
  scheduler.dispose();
});

test("Z07 one in-flight read plus one trailing refresh uses the newest query", async () => {
  const seen: string[] = [];
  let query = "old";
  let release = () => {};
  const scheduler = new RefreshScheduler({
    delayMs: 1,
    onRefresh: async () => {
      seen.push(query);
      if (seen.length === 1) {
        await new Promise<void>((resolve) => {
          release = resolve;
        });
      }
    },
  });

  const first = scheduler.refreshNow();
  await delay(5);
  deepEqual(seen, ["old"]);
  query = "new";
  scheduler.notify();
  scheduler.notify();
  release();
  await first;
  await delay(15);
  deepEqual(seen, ["old", "new"]);
  scheduler.dispose();
});

test("Z08 an immediate refresh cancels a pending timer instead of reading twice", async () => {
  let refreshes = 0;
  const scheduler = new RefreshScheduler({
    delayMs: 40,
    onRefresh: () => {
      refreshes += 1;
      return Promise.resolve();
    },
  });
  scheduler.notify();
  await scheduler.refreshNow();
  equal(refreshes, 1);
  await delay(60);
  equal(refreshes, 1, "the coalesced timer must not fire after refreshNow");
  scheduler.dispose();
});

test("V12 a hidden notification refreshes once on resume without a new event", async () => {
  let refreshes = 0;
  let visible = false;
  const scheduler = new RefreshScheduler({
    delayMs: 5,
    canRefresh: () => visible,
    onRefresh: () => {
      refreshes += 1;
      return Promise.resolve();
    },
  });

  scheduler.notify();
  await delay(20);
  equal(refreshes, 0, "a hidden scope does not read");

  visible = true;
  scheduler.resume();
  await delay(10);
  equal(refreshes, 1, "recovery refreshes without another feed event");

  // A clean scope resumes nothing, so repeated recovery signals cannot cause
  // duplicate reads.
  scheduler.resume();
  scheduler.resume();
  await delay(20);
  equal(refreshes, 1, "repeated resumes do not duplicate a satisfied refresh");
  scheduler.dispose();
});

test("U15 interval timer does not stack its reads and pauses while blocked", async () => {
  let ticks = 0;
  let running = 0;
  let peak = 0;
  const allowed = false;
  const timer = new IntervalTimer({
    intervalMs: 5,
    canRun: () => allowed,
    tick: async () => {
      running += 1;
      peak = Math.max(peak, running);
      await delay(20);
      ticks += 1;
      running -= 1;
    },
  });
  timer.start();
  await delay(40);
  timer.dispose();
  equal(ticks, 0, "a suspended scope never reads");
  equal(peak, 0);
});

test("U15 interval timer runs one read at a time", async () => {
  let running = 0;
  let peak = 0;
  let ticks = 0;
  const timer = new IntervalTimer({
    intervalMs: 5,
    tick: async () => {
      running += 1;
      peak = Math.max(peak, running);
      await delay(15);
      ticks += 1;
      running -= 1;
    },
  });
  timer.start();
  await delay(50);
  timer.dispose();
  equal(peak, 1, "interval tick never overlaps itself");
  equal(ticks > 0, true);
});

test("U15 a manual refresh cannot overlap the interval read", async () => {
  let running = 0;
  let peak = 0;
  const timer = new IntervalTimer({
    intervalMs: 5,
    tick: async () => {
      running += 1;
      peak = Math.max(peak, running);
      await delay(15);
      running -= 1;
    },
  });
  timer.start();
  await timer.refreshNow();
  await timer.refreshNow();
  await delay(20);
  timer.dispose();
  equal(peak, 1);
});

test("Events watch ready frame reconciles a change written between initial read and subscription (#249)", async () => {
  const serverEvents = ["initial"];
  let rendered: string[] = [];
  const refreshedWithGap = Promise.withResolvers<void>();
  const subscribeGate = Promise.withResolvers<void>();

  const scheduler = new RefreshScheduler({
    delayMs: 5,
    onRefresh: async () => {
      rendered = [...serverEvents];
      if (rendered.includes("during-gap")) {
        refreshedWithGap.resolve();
      }
    },
  });

  // 1. Initial page read completes before the live subscription opens.
  await scheduler.refreshNow();
  deepEqual(rendered, ["initial"]);

  // 2. Start the live watch (slow first open) and mutate server state during the gap.
  const watch = watchLive<{ events: unknown[]; lastStreamSequence: number }>({
    pauseWhenHidden: false,
    open: async (signal) => {
      await subscribeGate.promise;
      const closed = Promise.withResolvers<void>();
      signal.addEventListener("abort", () => closed.resolve(), { once: true });
      return {
        close: () => closed.resolve(),
        async *[Symbol.asyncIterator]() {
          // Provider emits the empty ready frame once subscribed, then no further events.
          yield { events: [], lastStreamSequence: 0 };
          await closed.promise;
        },
      };
    },
    onItem: () => scheduler.notify(),
  });

  serverEvents.push("during-gap");
  subscribeGate.resolve();

  // 3. The ready frame alone must trigger a refresh that picks up the gap change.
  await refreshedWithGap.promise;
  deepEqual(rendered, ["initial", "during-gap"]);

  watch.stop();
  await watch.done;
  scheduler.dispose();
});
