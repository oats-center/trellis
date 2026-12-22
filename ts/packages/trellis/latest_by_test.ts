import assert from "node:assert/strict";
import { test } from "node:test";
import { latestBy } from "./index.ts";

test("a full map accepts replacements, preserves the quiet key and drains before source failure", async () => {
  const started = Promise.withResolvers<void>();
  const failure = new Error("source disconnected");
  async function* source() {
    yield ["a", 1] as const;
    yield ["b", 1] as const;
    yield ["a", 2] as const;
    yield ["b", 2] as const;
    yield ["a", 3] as const;
    started.resolve();
    yield ["c", 1] as const;
    throw failure;
  }
  const output = latestBy(source(), 2, ([key]) => key);
  assert.deepEqual((await output.next()).value, ["a", 1]);
  await started.promise;
  assert.deepEqual((await output.next()).value, ["b", 2]);
  assert.deepEqual((await output.next()).value, ["a", 3]);
  assert.deepEqual((await output.next()).value, ["c", 1]);
  await assert.rejects(output.next(), (err) => err === failure);
  assert((await output.next()).done);
});

test("stopping during a quiet read closes the input and settles the pending read", async () => {
  const input = Promise.withResolvers<IteratorResult<number>>();
  const source: AsyncIterableIterator<number> = {
    [Symbol.asyncIterator]() {
      return this;
    },
    next() {
      return input.promise;
    },
    async return() {
      input.resolve({ done: true, value: undefined });
      return { done: true, value: undefined };
    },
  };
  const output = latestBy(source, 1, (n) => n);
  const read = output.next();
  await output.return?.();
  assert((await read).done);
  assert((await input.promise).done);
});
