import assert from "node:assert/strict";
import { test } from "node:test";
import { AsyncResult, Result, UnexpectedError } from "@oatscenter/result";
import { TrellisTasks } from "./tasks.ts";

test("TrellisTasks prunes settled tasks and resolves wait when empty", async () => {
  const tasks = new TrellisTasks({});
  await tasks.wait().orThrow();

  let resolveFirst!: (value: Result<void, UnexpectedError>) => void;
  const firstPromise = new Promise<Result<void, UnexpectedError>>((resolve) => {
    resolveFirst = resolve;
  });
  tasks.add("worker", new AsyncResult(firstPromise));
  assert.throws(
    () => tasks.add("worker", AsyncResult.ok(undefined)),
    /Task worker already running/,
  );

  resolveFirst(Result.ok(undefined));
  await tasks.wait().orThrow();

  tasks.add(
    "worker",
    AsyncResult.err(new UnexpectedError({ cause: new Error("transient") })),
  );
  await Promise.resolve();
  await Promise.resolve();
  tasks.add("worker", AsyncResult.ok(undefined));
  await tasks.wait().orThrow();
});
