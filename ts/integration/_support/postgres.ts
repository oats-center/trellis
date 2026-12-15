import { spawn } from "node:child_process";
import { once } from "node:events";
import { join } from "node:path";
import { resolvePostgresDistribution } from "../../packages/trellis-testkit/src/postgres.ts";

/** Holds an ACCESS EXCLUSIVE lock on `table` in an open psql transaction. */
export async function holdTableLock(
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
