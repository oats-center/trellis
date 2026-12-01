import assert from "node:assert/strict";
import { test } from "node:test";
import { jetstreamManager } from "@nats-io/jetstream";
import { startTrellisRuntime } from "../../integration/_support/runtime.ts";
import type { TrellisTestRuntime } from "@oatscenter/trellis-testkit";
import { KVError } from "./errors/KVError.ts";
import { Result, UnexpectedError } from "@oatscenter/result";

import {
  decodeResourceValue,
  encodeResourceValue,
  type KvRepresentation,
  TypedKV,
} from "./kv.ts";
import { fixedTransportProvider } from "./transport/generations.ts";

const current: KvRepresentation<{ count: number }> = {
  version: 2,
  codec: {
    encode: (value) => value,
    decode: (value) => {
      if (
        !value ||
        typeof value !== "object" ||
        typeof Reflect.get(value, "count") !== "number"
      )
        throw new Error("invalid current value");
      return { count: Reflect.get(value, "count") as number };
    },
  },
  migrations: {
    1: {
      encode: (value) => value,
      decode: (value) => value,
    },
  },
};

function countOf(value: unknown): number {
  if (!value || typeof value !== "object") throw new Error("invalid value");
  const count = Reflect.get(value, "count");
  if (typeof count !== "number") throw new Error("invalid count");
  return count;
}

test("resource envelope is strict and current values round trip", async () => {
  const encoded = encodeResourceValue(current, { count: 3 });
  assert.deepEqual(new TextDecoder().decode(encoded.subarray(0, 4)), "TRKV");
  assert.deepEqual(await decodeResourceValue(current, {}, encoded), {
    count: 3,
  });
  await assert.rejects(() =>
    decodeResourceValue(current, {}, new Uint8Array([1, 2, 3])),
  );
});

test("resource migration is direct, fallible, and read-only", async () => {
  const historical = encodeResourceValue(
    { ...current, version: 1 },
    {
      count: 2,
    },
  );
  let calls = 0;
  assert.deepEqual(
    await decodeResourceValue(
      current,
      {
        1: (value) => {
          calls += 1;
          return { count: countOf(value) + 1 };
        },
      },
      historical,
    ),
    { count: 3 },
  );
  assert.deepEqual(calls, 1);

  await assert.rejects(() =>
    decodeResourceValue(
      current,
      {
        1: () =>
          Result.err(new UnexpectedError({ cause: new Error("failed") })),
      },
      historical,
    ),
  );
});

test("bucket watch initializes last values, delivers changes and stops on abort", async () => {
  let nats: TrellisTestRuntime | undefined;
  const abort = new AbortController();
  try {
    nats = await startTrellisRuntime();
    const nc = await nats.connectNats();
    const kv = await TypedKV.open(
      fixedTransportProvider(nc),
      "watch_bucket",
      current,
      { history: 5 },
    ).orThrow();
    await kv.put("first", { count: 1 }).orThrow();
    await kv.put("first", { count: 2 }).orThrow();
    await kv.put("second", { count: 3 }).orThrow();
    const watcher = (
      await kv
        .watch(undefined, {
          signal: AbortSignal.any([abort.signal, AbortSignal.timeout(15_000)]),
        })
        .orThrow()
    )[Symbol.asyncIterator]();
    const initial = new Map<string, number | undefined>();
    for (let i = 0; i < 2; i++) {
      const next = await watcher.next();
      const entry = next.value!.orThrow();
      initial.set(entry.key, entry.value?.count);
    }
    assert.deepEqual(
      initial,
      new Map([
        ["first", 2],
        ["second", 3],
      ]),
    );
    await kv.put("first", { count: 4 }).orThrow();
    const update = (await watcher.next()).value!.orThrow();
    assert.deepEqual([update.key, update.value?.count], ["first", 4]);
    await kv.delete("second").orThrow();
    const deleted = (await watcher.next()).value!.orThrow();
    assert.deepEqual([deleted.key, deleted.operation], ["second", "delete"]);
    const pending = watcher.next();
    abort.abort();
    assert.deepEqual((await pending).done, true);
  } finally {
    abort.abort();
    await nats?.stop();
  }
});

test("KV keys exposes the broker error if its bucket disappears", async () => {
  let nats: TrellisTestRuntime | undefined;
  try {
    nats = await startTrellisRuntime();
    const nc = await nats.connectNats();
    const kv = (
      await TypedKV.open(
        fixedTransportProvider(nc),
        "missing_after_open",
        current,
      )
    ).orThrow();
    await kv.put("present", { count: 1 }).orThrow();
    assert.deepEqual(await Array.fromAsync((await kv.keys()).orThrow()), [
      "present",
    ]);

    await (await jetstreamManager(nc)).streams.delete("KV_missing_after_open");
    let failure: unknown;
    try {
      await Array.fromAsync((await kv.keys()).orThrow());
    } catch (error) {
      failure = error;
    }
    assert(failure instanceof KVError);
    assert.deepEqual(failure.operation, "keys");
    assert.deepEqual(failure.message.includes("not found"), true);
  } finally {
    await nats?.stop();
  }
});

test("TypedKV exposes opaque string revisions for create, replace, history order, and checked delete", async () => {
  let nats: TrellisTestRuntime | undefined;
  try {
    nats = await startTrellisRuntime();
    const nc = await nats.connectNats();
    const kv = await TypedKV.open(
      fixedTransportProvider(nc),
      "cas_revisions",
      current,
      { history: 5 },
    ).orThrow();

    const created = await kv.create("entry", { count: 1 }).orThrow();
    assert.equal(typeof created.revision, "string");
    assert(created.revision.length > 0);

    const replaced = await kv
      .replace("entry", created.revision, { count: 2 })
      .orThrow();
    assert.equal(typeof replaced.revision, "string");
    assert.notEqual(replaced.revision, created.revision);

    const stale = await kv.replace("entry", created.revision, { count: 99 });
    assert(stale.isErr());
    assert(stale.error instanceof KVError);

    const history = await kv.history("entry").orThrow();
    assert.deepEqual(
      history.map((entry) => entry.value?.count),
      [1, 2],
    );

    const staleDelete = await kv.delete("entry", created.revision);
    assert(staleDelete.isErr());

    await kv.delete("entry", replaced.revision).orThrow();
    assert.equal(await kv.get("entry").orThrow(), undefined);
  } finally {
    await nats?.stop();
  }
});

test("KV watch early return before first next stops JetStream consumer and releases transport lease", async () => {
  let nats: TrellisTestRuntime | undefined;
  try {
    nats = await startTrellisRuntime();
    const nc = await nats.connectNats();
    const baseProvider = fixedTransportProvider(nc);
    let activeLeases = 0;
    let releasedLeases = 0;
    const trackedProvider: typeof baseProvider = {
      ...baseProvider,
      acquireFor: async (requirement, options) => {
        const lease = await baseProvider.acquireFor(requirement, options);
        activeLeases += 1;
        return {
          ...lease,
          release: () => {
            activeLeases -= 1;
            releasedLeases += 1;
            lease.release();
          },
        };
      },
    };
    const kv = await TypedKV.open(
      trackedProvider,
      "early_return_bucket",
      current,
      { history: 5 },
    ).orThrow();
    await kv.put("item", { count: 1 }).orThrow();
    assert.equal(activeLeases, 0);
    const releasedBeforeWatch = releasedLeases;

    const jsm = await jetstreamManager(nc);
    const iterator = (await kv.watch("item").orThrow())[Symbol.asyncIterator]();
    assert.equal(activeLeases, 1);
    assert.equal(releasedLeases, releasedBeforeWatch);
    await nats.waitFor(async () => {
      const active = await jsm.consumers.list("KV_early_return_bucket").next();
      return active.length === 1 && active[0]?.push_bound === true;
    });

    const closed = await iterator.return?.();
    assert.deepEqual(closed, { value: undefined, done: true });
    assert.equal(activeLeases, 0);
    assert.equal(releasedLeases, releasedBeforeWatch + 1);

    await nats.waitFor(async () => {
      const remaining = await jsm.consumers
        .list("KV_early_return_bucket")
        .next();
      return remaining.length === 0 || remaining.every((c) => !c.push_bound);
    });
  } finally {
    await nats?.stop();
  }
});
