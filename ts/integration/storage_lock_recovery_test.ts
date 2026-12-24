import { credsAuthenticator } from "@nats-io/nats-core";
import { jetstreamManager } from "@nats-io/jetstream";
import { connect } from "@nats-io/transport-node";
import {
  apps,
  participants,
} from "../../integration/fixtures/runtime/packages/runtime-trellis/index.js";
import {
  execPostgresSql,
  queryPostgresJson,
} from "../packages/trellis-testkit/src/postgres.ts";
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

test("Events projection drains a backlog without redelivery when a retired publisher lacks a cutoff", async () => {
  await withTrellisRuntime(async (runtime) => {
    await runtime.registerService({
      name: "projector",
      contract: participants.EventService.participant,
    });
    const reader = await connectAdmin(runtime, "projector-reader");
    const old = await runtime.connectClient({
      name: "old",
      contract: apps.Alpha.request,
    });
    const current = await runtime.connectClient({
      name: "current",
      contract: apps.Alpha.request,
    });
    const broker = await connect({
      servers: runtime.natsUrl,
      authenticator: credsAuthenticator(
        await runtime.natsCredentials("trellis"),
      ),
    });
    try {
      const manager = await jetstreamManager(broker);
      const projector = (await manager.consumers.list("trellis").next()).find(
        (consumer) => consumer.name.startsWith("events-projector-"),
      );
      assert(projector);
      const backlog = Array.from({ length: 240 }, (_, i) =>
        old.publishAlpha.prepare({ site: "lag", value: String(i) }).orThrow(),
      );
      const next = current.publishAlpha
        .prepare({ site: "lag", value: "next" })
        .orThrow();
      // Hold the checkpoint while the real publication's session passes
      // into the state left by disconnected-session cleanup.
      const lock = await holdTableLock(
        runtime.postgresUrl,
        "trellis_events.projection_checkpoints",
      );
      try {
        // Accumulate several pulls behind the same stalled checkpoint.
        for (let i = 0; i < backlog.length; i += 12) {
          await Promise.all(
            backlog
              .slice(i, i + 12)
              .map((event) => old.publishPrepared(event).orThrow()),
          );
        }
        const source = await manager.streams.getMessage("trellis", {
          last_by_subj: next.subject,
        });
        const digest = source?.header?.get("authorization-context");
        assert(digest);
        await execPostgresSql(
          runtime.postgresUrl,
          `
          UPDATE trellis_platform.authorization_sessions
             SET state = 'superseded', retired_at = extract(epoch FROM now())::bigint, revision = revision + 1
           WHERE authorization_session_id = (SELECT authorization_session_id FROM trellis_platform.session_authorities WHERE context_digest = '${digest}')`,
        );
        await current.publishPrepared(next).orThrow();
      } finally {
        await lock.release();
      }
      await runtime.waitFor(
        async () => {
          const rows = await queryPostgresJson(
            runtime.postgresUrl,
            `
          SELECT 1 FROM trellis_events.projection_checkpoints c
          JOIN trellis_events.events e USING (tenant_id)
          WHERE e.event_id = '${next.header.id}' AND c.events_stream_sequence >= e.stream_sequence`,
          );
          return rows.length > 0;
        },
        { timeoutMs: 20_000 },
      );
      const stored = await queryPostgresJson<{ event_id: string }>(
        runtime.postgresUrl,
        `SELECT event_id FROM trellis_events.events
          WHERE verification_status = 'auth-unavailable'`,
      );
      assert.deepEqual(
        stored.map((row) => row.event_id).sort(),
        backlog.map((event) => event.header.id).sort(),
      );
      // On this fresh stream every redelivery consumes an extra consumer
      // sequence without advancing the stream's sequence.
      const { delivered } = await manager.consumers.info(
        "trellis",
        projector.name,
      );
      assert.equal(
        delivered.consumer_seq - projector.delivered.consumer_seq,
        delivered.stream_seq - projector.delivered.stream_seq,
      );
      for (const [eventId, status] of [
        [backlog[0].header.id, "auth-unavailable"],
        [next.header.id, "verified"],
      ] as const) {
        const detail = await reader.eventsInspect({ eventId }).orThrow();
        assert.equal(detail.event.row.verificationStatus, status);
        assert.equal(
          Boolean(detail.event.row.publisherKind),
          status === "verified",
        );
      }
    } finally {
      await broker.close();
      await Promise.all([
        old.connection.close(),
        current.connection.close(),
        reader.connection.close(),
      ]);
    }
  });
});
