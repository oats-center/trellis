import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { dirname, join } from "node:path";

import { createServer } from "node:https";
import { test } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { ok } from "@oatscenter/result";
import { createAuth, newId } from "@oatscenter/trellis";
import { TrellisService } from "@oatscenter/trellis/service";
import { participants } from "../../../integration/fixtures/http-provider/packages/http-provider/index.js";
import { withTrellisRuntime } from "./runtime.ts";
import { types } from "../../packages/trellis-testkit/trellis/index.js";
import { generateSessionSeed } from "../../packages/trellis-testkit/src/auth/random.ts";
import { apps } from "../../../integration/fixtures/runtime/packages/runtime-trellis/index.js";
import { publish, rustProvider, startReplica } from "./http_bridge.ts";
import { z } from "zod";

test("resumed HTTP work stays scoped to its owner and workspace through delivery retries and mount rollback", async () => {
  const directory = dirname(z.string().parse(process.env.SSL_CERT_FILE));
  let allow = true;
  const attempts: number[] = [];
  const messages: Buffer[] = [];
  const system: Buffer[] = [];
  let challenges = 0;
  let previousChallenge: Buffer | undefined;
  const replacement: string[] = [];
  const receiver = createServer(
    {
      cert: await readFile(join(directory, "cert")),
      key: await readFile(join(directory, "key")),
    },
    async (req, res) => {
      const chunks: Buffer[] = [];
      for await (const chunk of req) chunks.push(Buffer.from(chunk));
      const body = Buffer.concat(chunks);
      if (req.headers["trellis-webhook-type"] === "challenge") {
        challenges++;
        assert.deepEqual(Object.keys(JSON.parse(body.toString())), [
          "challenge",
        ]);
        const reply = challenges === 3 ? previousChallenge : body;
        previousChallenge = body;
        res.writeHead(200).end(challenges === 1 ? "{}" : reply);
      } else if (req.url === "/unavailable") {
        res.writeHead(503).end();
      } else if (req.url === "/replacement") {
        replacement.push(JSON.parse(body.toString()).value);
        res.writeHead(204).end();
      } else if (req.url === "/all") {
        system.push(body);
        res.writeHead(204).end();
      } else {
        messages.push(body);
        allow = false;
        res.writeHead(503).end();
      }
    },
  );
  await new Promise<void>((resolve, reject) =>
    receiver.once("error", reject).listen(443, "192.52.193.1", resolve),
  );
  try {
    await withTrellisRuntime(async (runtime) => {
      const name = "http-provider";
      const participant = participants.Provider.participant;
      const { seed } = await runtime.registerService({
        name,
        contract: participant,
      });
      const connect = () =>
        TrellisService.connect({
          trellisUrl: runtime.trellisUrl,
          name,
          participant,
          seed,
        }).orThrow();

      const startRust = await rustProvider(runtime);
      const native = await runtime.connectClient({
        name: "native",
        contract: apps.Caller.request,
      });
      let service = await connect();
      let replica: Awaited<ReturnType<typeof startReplica>> | undefined;
      const rust = startRust();
      let staged: typeof service | undefined;
      try {
        const {
          install,
          issued,
          exchange,
          publication,
          serviceAccountId,
          accountRevision,
          issueAccount,
        } = await publish(runtime, "http-provider");
        const second = await issueAccount("Another customer");
        let secret = issued.secret;
        assert(secret && second.issued.secret);
        const idempotency = () => newId("idempotencyKey");
        const tenantId = "staging";
        await runtime.callAdminRpc("authTenantsCreate", {
          tenantId,
          title: "Staging",
          idempotencyKey: idempotency(),
        });
        // The broker account is reconciled after workspace creation. Wait
        // for a routed query before provisioning anything into that account.
        await runtime.waitFor(async () =>
          runtime
            .callAdminRpc("webhooksEndpointsList", { tenantId })
            .catch(() => undefined),
        );
        const { deployment } = await runtime.callAdminRpc(
          "authDeploymentsCreate",
          {
            title: "Staging provider",
            tenantId,
            kind: "service",
            participantId: participant.identity,
            packageEvidence: types.AuthPackageEvidenceCodec.decode(
              participant.packageEvidence,
            ),
            acknowledgeSharedApis: true,
            idempotencyKey: idempotency(),
          },
        );
        const stagingSeed = generateSessionSeed();
        const identity = await createAuth({ sessionKeySeed: stagingSeed });
        await runtime.callAdminRpc("authServiceInstancesProvision", {
          deploymentId: deployment.deploymentId,
          identityPublicKey: identity.sessionKey,
          title: "Staging provider",
          idempotencyKey: idempotency(),
        });
        staged = await TrellisService.connect({
          trellisUrl: runtime.trellisUrl,
          participant,
          seed: stagingSeed,
        }).orThrow();
        await staged.handlePing(() => ok({ value: "staging" }));
        const staging = await install("Partner", "staging", tenantId);
        replica = await startReplica(runtime);
        const base = replica.url;
        const viaReplica = (path: string) => new URL(path, base).href;
        await runtime.waitFor(async () => {
          const ping = await exchange(
            viaReplica("/api/staging/ping"),
            undefined,
            "GET",
          );
          return (
            ping.status === 200 && JSON.parse(ping.body).value === "staging"
          );
        });
        assert.equal((await exchange(staging.path, secret)).status, 401);
        let started = false;
        await service.handleWork(async ({ op }) => {
          await op.started().orThrow();
          started = true;
          return op.defer();
        });
        await service.handleAuthorizeSubscriptionMyChanges(({ input }) =>
          ok({
            allow:
              input.subscriber === serviceAccountId &&
              input.input.value === "match",
            constraints: { value: "match" },
          }),
        );
        const destination = "https://192.52.193.1";
        await runtime.callAdminRpc("authHttpHooksCreate", {
          apiId: publication.apiId,
          generation: publication.generation,
          revision: publication.revision,
          hook: "Changes",
          filters: {},
          url: destination + "/all",
          issuerPem: await readFile(join(directory, "ca"), "utf8"),
          idempotencyKey: idempotency(),
        });
        const path = "/api/demo/_trellis/hooks/Mine/subscriptions";
        const proposal = {
          url: destination + "/events",
          input: { value: "match" },
        };
        const denied = await exchange(
          path,
          second.issued.secret,
          "POST",
          proposal,
        );
        assert.equal(denied.status, 403, denied.body);
        const created = await exchange(path, secret, "POST", proposal);
        assert.equal(created.status, 202, created.body);
        const { subscriptionId, statusUrl: subscription } = JSON.parse(
          created.body,
        );
        // Pace customer management calls at the documented ten per second,
        // including status reads while a challenge is pending.
        let next = 0;
        const manage = async (
          method: string,
          payload?: object,
          suffix = "",
        ) => {
          const wait = next - performance.now();
          if (wait > 0) await delay(wait);
          next = performance.now() + 100;
          return exchange(subscription + suffix, secret, method, payload);
        };
        const record = async () => {
          const response = await manage("GET");
          assert.equal(response.status, 200, response.body);
          return JSON.parse(response.body);
        };
        const status = async () => (await record()).status;
        await runtime.waitFor(async () => (await status()) === "failed");
        assert.equal((await manage("POST", {}, "/verify")).status, 202);
        await runtime.waitFor(async () => (await status()) === "verified");
        assert.equal(challenges, 2);
        await staged.publishChanged({ value: "staging" }).orThrow();
        await service.publishChanged({ value: "other" }).orThrow();
        const before = await native.echo({ value: "before" }).orThrow();
        assert.equal(before.value, "Rust received before");
        const work = await exchange("/api/demo/work", secret, "POST", {
          value: "match",
        });
        assert.equal(work.status, 202, work.body);
        const location = work.location;
        assert(location);
        await runtime.waitFor(() => started);
        const rotated = await runtime.callAdminRpc("authHttpKeysRotate", {
          serviceAccountId,
          keyId: issued.keyId,
          expectedRevision: issued.revision,
          overlapSeconds: 0,
          idempotencyKey: idempotency(),
        });
        assert(rotated.secret);
        assert.equal(
          (await exchange(viaReplica(location), secret, "GET")).status,
          401,
        );
        secret = rotated.secret;
        await service.stop();
        await service.wait();
        service = await connect();
        const results = new Map<string, string>();
        await service.handleEcho(({ context, input }) => {
          assert(context.caller.type === "verified");
          if (context.caller.principalKind === "service") return ok(input);
          return ok({
            value: results.get(context.caller.principalId) ?? "empty",
          });
        });
        await service.handleAuthorizeSubscriptionMyChanges(({ input }) =>
          ok({
            allow:
              input.subscriber === serviceAccountId &&
              input.input.value === "wider",
            constraints: {},
          }),
        );
        await service.handleAuthorizeDeliveryMyChanges(({ input }) => {
          attempts.push(input.attempt);
          return ok({ deliver: allow });
        });
        await service.handleWork(async ({ input, op, caller, resuming }) => {
          assert(resuming);
          assert(caller.type === "verified");
          results.set(caller.principalId, input.value);
          await service.publishChanged(input).orThrow();
          return await op.complete(input).orThrow();
        });
        await runtime.waitFor(
          async () => {
            const poll = await exchange(
              viaReplica(location),
              rotated.secret,
              "GET",
            );
            return (
              poll.status === 200 &&
              JSON.parse(poll.body).output?.value === "match"
            );
          },
          { timeoutMs: 45000 },
        );
        assert.equal(
          (await exchange(viaReplica(location), second.issued.secret, "GET"))
            .status,
          404,
        );
        const result = async (key: string) =>
          JSON.parse((await exchange(viaReplica("/api/demo/echo"), key)).body)
            .value;
        assert.equal(await result(secret), "match");
        assert.equal(await result(second.issued.secret), "empty");
        await runtime.waitFor(() => system.length >= 2);
        assert.deepEqual(
          system.map((b) => JSON.parse(b.toString()).value).sort(),
          ["match", "other"],
        );
        const history = () =>
          runtime.callAdminRpc("authHttpHooksDeliveries", {
            subscriptionId,
          });
        await runtime.waitFor(async () =>
          (await history()).items.some((i) => i.state === "cancelled"),
        );
        assert.deepEqual(attempts, [1, 2]);
        assert.deepEqual(
          messages.map((b) => JSON.parse(b.toString())),
          [{ value: "match" }],
        );
        // A stale challenge cannot activate a replacement. Narrowing the
        // scope must also cancel retries, even after the owner widens it again.
        allow = true;
        const change = async (url: string, filters: Record<string, string>) => {
          const updated = await manage("PUT", {
            url: destination + url,
            filters,
            input: { value: "wider" },
            revision: (await record()).revision,
          });
          assert.equal(updated.status, 202, updated.body);
        };
        await change("/unavailable", {});
        await runtime.waitFor(async () => (await status()) === "failed");
        assert.equal((await record()).url, proposal.url);
        assert.equal((await manage("POST", {}, "/verify")).status, 202);
        await runtime.waitFor(async () => (await status()) === "verified");
        const pendingRetry = async (value: string) => {
          await service.publishChanged({ value }).orThrow();
          await runtime.waitFor(async () =>
            (await history()).items.some(
              (item) => item.state === "pending" && item.attempts > 0,
            ),
          );
        };
        await pendingRetry("excluded");
        await change("/unavailable", { value: "match" });
        await runtime.waitFor(async () => (await status()) === "verified");
        await change("/unavailable", {});
        await runtime.waitFor(async () => (await status()) === "verified");
        assert.equal((await record()).pending, 0);
        await pendingRetry("old");
        await change("/replacement", {});
        await runtime.waitFor(async () => (await status()) === "verified");
        assert.equal((await record()).pending, 0);
        await service.publishChanged({ value: "fresh" }).orThrow();
        await runtime.waitFor(() => replacement.length > 0);
        assert.deepEqual(replacement, ["fresh"]);
        assert.equal(
          (await history()).items.filter((item) => item.state === "cancelled")
            .length,
          3,
        );
        const disabled = await runtime.callAdminRpc(
          "authServiceAccountsSetEnabled",
          {
            accountId: serviceAccountId,
            enabled: false,
            expectedRevision: accountRevision,
            idempotencyKey: idempotency(),
          },
        );
        assert.equal((await manage("GET")).status, 401);
        await runtime.callAdminRpc("authServiceAccountsSetEnabled", {
          accountId: serviceAccountId,
          enabled: true,
          expectedRevision: disabled.revision,
          idempotencyKey: idempotency(),
        });
        assert.equal(await status(), "suspended");
        assert.equal((await manage("DELETE")).status, 204);
        assert.equal(
          (
            await runtime.callAdminRpc("authHttpMountsDisable", {
              mountId: publication.mounts[0].mountId,
              expectedVersion: publication.mounts[0].version,
              idempotencyKey: idempotency(),
            })
          ).mounts[0].enabled,
          false,
        );
        assert.equal((await exchange("/api/demo/echo", secret)).status, 404);
        assert.equal(
          (await service.echo({ value: "native" }).orThrow()).value,
          "native",
        );
        const after = await native.echo({ value: "after" }).orThrow();
        assert.equal(after.value, "Rust received after");
      } finally {
        rust.kill("SIGTERM");
        await Promise.all([
          rust.exited,
          native.connection.close(),
          staged?.stop(),
          service.stop(),
          replica?.close(),
        ]);
      }
    });
  } finally {
    await new Promise<void>((resolve) => receiver.close(() => resolve()));
  }
});
