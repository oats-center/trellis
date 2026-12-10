import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { test } from "node:test";
import { parse, stringify } from "smol-toml";
import type { TrellisTestRuntime } from "@oatscenter/trellis-testkit";

import { adminParticipant } from "../packages/trellis-testkit/src/admin/methods.ts";
import { resolvePostgresDistribution } from "../packages/trellis-testkit/src/postgres.ts";
import { withTrellisRuntime } from "./_support/runtime.ts";
import { newId } from "@oatscenter/trellis";

/**
 * Lines trellis-server logs each time a pass of Auth `work` fails.
 */
function failures(
  runtime: TrellisTestRuntime,
  work: string,
  message = "Auth work failed; it will run again",
): number {
  return runtime
    .controlPlaneOutput()
    .split("\n")
    .filter(
      (line) => line.includes(message) && line.includes(`"work":"${work}"`),
    ).length;
}

/** Connects an admin client to the runtime. */
function connectAdmin(runtime: TrellisTestRuntime, name: string) {
  return runtime.connectClient({ name, contract: adminParticipant });
}

/** Revokes the client's authorization session and waits for it to be enforced. */
async function revocationEnforced(
  runtime: TrellisTestRuntime,
  client: Awaited<ReturnType<typeof connectAdmin>>,
): Promise<void> {
  const before = await client.sessionsMe({}).orThrow();
  await runtime.callAdminRpc("authAuthorizationSessionsRevoke", {
    authorizationSessionId: before.authorizationSessionId,
    idempotencyKey: newId("idempotencyKey"),
  });
  await runtime.waitFor(
    async () => {
      const result = await client.sessionsMe({}, { timeout: 1000 });
      return (
        result.isOk() &&
        result.orThrow().authorizationSessionId !==
          before.authorizationSessionId
      );
    },
    { timeoutMs: 30_000 },
  );
}

/** Holds an ACCESS EXCLUSIVE lock on `table` in an open psql transaction. */
async function holdTableLock(
  postgresUrl: string,
  table: string,
): Promise<{ release: () => Promise<void> }> {
  const postgresDir = await resolvePostgresDistribution();
  const libDir = join(postgresDir, "lib");
  const libKey =
    process.platform === "darwin" ? "DYLD_LIBRARY_PATH" : "LD_LIBRARY_PATH";
  const env: Record<string, string> = {
    ...(process.env as Record<string, string>),
    [libKey]: process.env[libKey] ? `${libDir}:${process.env[libKey]}` : libDir,
  };
  const child = spawn(
    join(postgresDir, "bin/psql"),
    ["--no-psqlrc", "-X", "-v", "ON_ERROR_STOP=1", "-qAt", "-d", postgresUrl],
    { env, stdio: ["pipe", "pipe", "pipe"] },
  );
  const exited = once(child, "exit");
  let output = "";
  const locked = new Promise<void>((resolve, reject) => {
    child.stdout.on("data", (chunk: Buffer) => {
      output += chunk.toString("utf8");
      if (output.includes("LOCKED")) resolve();
    });
    child.stderr.on("data", (chunk: Buffer) => {
      output += chunk.toString("utf8");
    });
    child.once("exit", (code) => {
      reject(
        new Error(`psql exited before acquiring lock (${code}): ${output}`),
      );
    });
  });
  child.stdin.write(
    `BEGIN;\nLOCK TABLE ${table} IN ACCESS EXCLUSIVE MODE;\nSELECT 'LOCKED';\n`,
  );
  await locked;
  return {
    release: async () => {
      if (child.exitCode === null) {
        child.stdin.write("ROLLBACK;\n");
        child.stdin.end();
        await exited;
      }
    },
  };
}

// Another process holds an exclusive lock on Auth's post-commit actions table
// longer than `statement_timeout_ms`, so Auth background work fails while the
// lock is held. trellis-server must log the failure and try again rather than
// stop: once the lock is released it still answers, and a revocation made
// afterwards is still enforced.
test(
  "a table lock held on the Auth database past statement_timeout does not stop trellis-server",
  { timeout: 180_000 },
  async () => {
    await withTrellisRuntime(async (runtime) => {
      const configPath = join(
        runtime.workdir,
        "config",
        "trellis",
        "config.toml",
      );
      const config = parse(await readFile(configPath, "utf8"));
      const storage = config.storage;
      assert(storage && typeof storage === "object" && !Array.isArray(storage));
      Object.assign(storage, { statement_timeout_ms: 2000 });
      await writeFile(configPath, stringify(config));
      await runtime.restart();

      const client = await connectAdmin(runtime, "storage-lock-recovery");
      const lock = await holdTableLock(
        runtime.postgresUrl,
        "trellis_platform.post_commit_actions",
      );
      try {
        await runtime.waitFor(
          () => failures(runtime, "Auth background work") >= 2,
          { timeoutMs: 60_000 },
        );
      } finally {
        await lock.release();
      }
      await revocationEnforced(runtime, client);
      await client.connection.close();
    });
  },
);
