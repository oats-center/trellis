import assert from "node:assert/strict";
import { test } from "node:test";

import { adminParticipant } from "../packages/trellis-testkit/src/admin/methods.ts";
import {
  execPostgresSql,
  queryPostgresJson,
} from "../packages/trellis-testkit/src/postgres.ts";
import { withTrellisRuntime } from "./_support/runtime.ts";
import { newId } from "@oatscenter/trellis";

// The Auth database refuses, for good, to finish one revocation's publication
// effect (a trigger another process added aborts its removal). That effect
// must be set aside, logged once at error with its ID, and must not hold back
// the work after it: the kicks queued behind it still run, and another
// client's revocation is enforced too.
// This catches an effect that fails the same way on every attempt being tried
// forever, with the kicks that wait for it never sent.
test(
  "an Auth effect that cannot finish is set aside and the effects after it run",
  { timeout: 180_000 },
  async () => {
    await withTrellisRuntime(async (runtime) => {
      const poisoned = await runtime.connectClient({
        name: "set-aside-poisoned",
        contract: adminParticipant,
      });
      const other = await runtime.connectClient({
        name: "set-aside-other",
        contract: adminParticipant,
      });
      const poisonedSession = (await poisoned.sessionsMe({}).orThrow())
        .authorizationSessionId;
      const otherSession = (await other.sessionsMe({}).orThrow())
        .authorizationSessionId;

      try {
        await execPostgresSql(
          runtime.postgresUrl,
          "CREATE OR REPLACE FUNCTION trellis_platform.refuse_effect_fn() RETURNS TRIGGER AS $$ " +
            "BEGIN RAISE EXCEPTION 'effect refused'; END; $$ LANGUAGE plpgsql; " +
            "CREATE TRIGGER refuse_effect BEFORE DELETE ON trellis_platform.post_commit_actions " +
            "FOR EACH ROW WHEN (OLD.kind = 'session_revoke' AND " +
            `OLD.payload_json->>'authorizationSessionId' = '${poisonedSession}') ` +
            "EXECUTE FUNCTION trellis_platform.refuse_effect_fn();",
        );
        for (const session of [poisonedSession, otherSession]) {
          await runtime.callAdminRpc("authAuthorizationSessionsRevoke", {
            authorizationSessionId: session,
            idempotencyKey: newId("idempotencyKey"),
          });
        }

        // Both revoked sessions end.
        for (const [client, session] of [
          [poisoned, poisonedSession],
          [other, otherSession],
        ] as const) {
          await runtime.waitFor(
            async () => {
              const result = await client.sessionsMe({}, { timeout: 1000 });
              return (
                result.isOk() &&
                result.orThrow().authorizationSessionId !== session
              );
            },
            { timeoutMs: 30_000 },
          );
        }

        const [effect] = await queryPostgresJson<{
          id: string;
          failed: number | null;
          reason: string | null;
        }>(
          runtime.postgresUrl,
          "SELECT action_id AS id, failed_at AS failed, last_error AS reason " +
            "FROM trellis_platform.post_commit_actions WHERE kind = 'session_revoke' AND " +
            `payload_json->>'authorizationSessionId' = '${poisonedSession}'`,
        );
        assert(effect, "the refused effect is kept for inspection");
        assert.notEqual(effect.failed, null, "the refused effect is set aside");
        assert.match(String(effect.reason), /effect refused/);
        const logged = runtime
          .controlPlaneOutput()
          .split("\n")
          .filter(
            (line) =>
              line.includes(effect.id) &&
              line.includes("Auth effect set aside"),
          );
        assert.equal(logged.length, 1, logged.join("\n"));
        assert.match(logged[0]!, /"level":"ERROR"/);

        // The kicks queued behind the set-aside effect ran and finished.
        await runtime.waitFor(
          async () => {
            const [row] = await queryPostgresJson<{ pending: number }>(
              runtime.postgresUrl,
              "SELECT count(*)::int AS pending FROM trellis_platform.post_commit_actions " +
                "WHERE kind = 'kick' AND " +
                `payload_json->>'authorizationSessionId' = '${poisonedSession}'`,
            );
            return (row?.pending ?? 0) === 0;
          },
          { timeoutMs: 30_000 },
        );
      } finally {
        await execPostgresSql(
          runtime.postgresUrl,
          "DROP TRIGGER IF EXISTS refuse_effect ON trellis_platform.post_commit_actions; " +
            "DROP FUNCTION IF EXISTS trellis_platform.refuse_effect_fn();",
        );
      }
      await poisoned.connection.close();
      await other.connection.close();
    });
  },
);
