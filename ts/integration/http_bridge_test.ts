import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { dirname, join } from "node:path";
import { createHmac } from "node:crypto";
import { createServer } from "node:https";
import { test } from "node:test";
import { ok } from "@oatscenter/result";
import { newId } from "@oatscenter/trellis";
import { TrellisService } from "@oatscenter/trellis/service";
import { connect } from "node:http2";
import { publish, rustProvider, startReplica } from "./_support/http_bridge.ts";
import { holdTableLock } from "./_support/postgres.ts";
import { jetstreamManager } from "@nats-io/jetstream";
import { Kvm } from "@nats-io/kv";
import { queryPostgresJson } from "../packages/trellis-testkit/src/postgres.ts";
import { liveConnections, withTrellisRuntime } from "./_support/runtime.ts";
import {
  apps as tools,
  participants as bridge,
} from "../../integration/fixtures/http-provider/packages/http-provider/index.js";

const idempotency = () => newId("idempotencyKey");

test("a published HTTP client reaches a native provider and keeps Operation ownership across key rotation", async () => {
  await withTrellisRuntime(async (runtime) => {
    const name = "http-provider";
    const participant = bridge.Provider.participant;
    const { seed, deploymentId, instanceId } = await runtime.registerService({
      name,
      contract: participant,
    });
    const service = await TrellisService.connect({
      trellisUrl: runtime.trellisUrl,
      name,
      participant,
      seed,
    }).orThrow();
    const callers: string[] = [];
    try {
      await service.handleEcho(({ input, context }) => {
        assert(context.caller.type === "verified");
        callers.push(
          [
            context.caller.principalKind,
            context.caller.principalId,
            context.caller.http?.keyId,
          ].join(":"),
        );
        return ok(input);
      });
      const decisions: string[] = [];
      await service.handlePing((call) => {
        assert(call.context.caller.type === "verified");
        assert.equal(call.context.caller.principalKind, "anonymous");
        return ok({ value: "ready" });
      });
      await service.handleAuthorizeDeliveryMyChanges(({ input }) =>
        ok({ deliver: input.payload.value === "match" }),
      );
      await service.handleAuthorizeSubscriptionMyChanges((call) => {
        const { input, context } = call;
        assert(context.caller.type === "verified");
        assert.equal(context.caller.principalKind, "service");
        assert.equal(context.caller.http?.keyId, undefined);
        decisions.push(input.subscriber);
        return ok({
          allow: input.input.value !== "refuse",
          constraints: { value: "match" },
        });
      });
      await service.handleWork(async ({ input, op }) => {
        await op.started().orThrow();
        return await op.complete({ value: `work:${input.value}` }).orThrow();
      });
      const {
        install,
        exchange,
        issued,
        issuance,
        serviceAccountId,
        capabilities,
        path,
        publication,
      } = await publish(runtime, "http-provider");
      const ping = await exchange("/api/demo/ping", undefined, "GET");
      assert.equal(ping.status, 200, ping.body);
      assert.deepEqual(JSON.parse(ping.body), { value: "ready" });
      assert.equal(
        (await exchange("/api/demo/ping", "invalid", "GET")).status,
        401,
      );
      assert(issued.secret);
      const replay = await runtime.callAdminRpc("authHttpKeysIssue", issuance);
      assert.equal(replay.secret, undefined);
      assert.equal(replay.keyId, issued.keyId);
      const response = await exchange(path, issued.secret);
      assert.equal(response.status, 200, response.body);
      assert.deepEqual(JSON.parse(response.body), { value: "hello" });
      assert.deepEqual(callers, [
        `serviceAccount:${serviceAccountId}:${issued.keyId}`,
      ]);
      const alternate = await install("Alternate", "alternate");
      assert.equal((await exchange(alternate.path, issued.secret)).status, 403);
      const { user } = await runtime.callAdminRpc("authUsersResolve", {});
      for (const capability of capabilities) {
        await runtime.callAdminRpc("authCapabilityGrantsGrant", {
          principalId: user.principalId,
          capabilityId: capability.capabilityId,
          expectedRevision: 0n,
          idempotencyKey: idempotency(),
        });
      }
      const personal = await runtime.callAdminRpc("authHttpKeysIssue", {
        name: "My client",
        apis: issuance.apis,
        approvals: capabilities,
        idempotencyKey: idempotency(),
      });
      assert(personal.secret);
      const subscriptions = "/api/demo/_trellis/hooks/Mine/subscriptions";
      const proposal = {
        url: "https://receiver.invalid/changes",
        input: { value: "match" },
      };
      assert.equal(
        (
          await exchange(subscriptions, issued.secret, "POST", {
            ...proposal,
            url: "https://127.0.0.1/",
          })
        ).status,
        400,
      );
      const denied = await exchange(subscriptions, issued.secret, "POST", {
        ...proposal,
        input: { value: "refuse" },
      });
      assert.equal(denied.status, 403, denied.body);
      assert.equal(
        (
          await exchange(subscriptions, issued.secret, "POST", {
            ...proposal,
            filters: { value: "other" },
          })
        ).status,
        403,
      );
      const pending = await exchange(
        subscriptions,
        issued.secret,
        "POST",
        proposal,
      );
      assert.equal(pending.status, 202, pending.body);
      const { statusUrl: resource, signingSecret } = JSON.parse(pending.body);
      assert(signingSecret);
      assert.deepEqual(decisions, [
        serviceAccountId,
        serviceAccountId,
        serviceAccountId,
      ]);
      assert.equal(
        (await exchange(resource, personal.secret, "GET")).status,
        404,
      );
      await runtime.waitFor(async () => {
        const state = await exchange(resource, issued.secret, "GET");
        assert.equal(state.status, 200, state.body);
        const record = JSON.parse(state.body);
        assert.equal(record.signingSecret, undefined);
        assert.equal(record.active, false);
        return record.status === "failed";
      });
      assert.equal(
        (await exchange(resource + "/verify", issued.secret)).status,
        202,
      );
      assert.equal(
        (await exchange(resource, issued.secret, "DELETE")).status,
        204,
      );
      const mine = await exchange(path, personal.secret);
      assert.equal(mine.status, 200, mine.body);
      assert.equal(
        callers.at(-1),
        `user:${user.principalId}:${personal.keyId}`,
      );
      const start = await exchange("/api/demo/work", issued.secret);
      assert.equal(start.status, 202, start.body);
      assert(start.location);
      const other = await exchange(start.location, personal.secret, "GET");
      assert.equal(other.status, 404, other.body);
      const rotated = await runtime.callAdminRpc("authHttpKeysRotate", {
        serviceAccountId,
        keyId: issued.keyId,
        expectedRevision: issued.revision,
        overlapSeconds: 0,
        idempotencyKey: idempotency(),
      });
      assert(rotated.secret);
      assert.equal((await exchange(path, issued.secret)).status, 401);
      const location = start.location;
      await runtime.waitFor(async () => {
        const status = await exchange(location, rotated.secret, "GET");
        assert.equal(status.status, 200, status.body);
        return JSON.parse(status.body).output?.value === "work:hello";
      });
      await runtime.callAdminRpc("authHttpKeysRevoke", {
        serviceAccountId,
        keyId: issued.keyId,
        expectedRevision: rotated.revision,
        idempotencyKey: idempotency(),
      });
      assert.equal((await exchange(path, rotated.secret)).status, 401);
      assert.equal(callers.length, 2);
      const tls = dirname(runtime.caCertificatePath);
      const deliveries: {
        id: string;
        event: string;
        timestamp: string;
        signature: string;
        body: Buffer;
      }[] = [];
      const receiver = createServer(
        {
          cert: await readFile(join(tls, "server.crt")),
          key: await readFile(join(tls, "server.key")),
        },
        async (req, res) => {
          const chunks: Buffer[] = [];
          for await (const chunk of req) chunks.push(Buffer.from(chunk));
          deliveries.push({
            id: String(req.headers["trellis-delivery-id"]),
            event: String(req.headers["trellis-event-id"]),
            timestamp: String(req.headers["trellis-timestamp"]),
            signature: String(req.headers["trellis-signature"]),
            body: Buffer.concat(chunks),
          });
          res
            .writeHead(
              deliveries.length === 1
                ? 503
                : deliveries.length === 3
                  ? 400
                  : 204,
            )
            .end();
        },
      );
      await new Promise<void>((resolve, reject) =>
        receiver.once("error", reject).listen(0, "127.0.0.1", resolve),
      );
      try {
        const address = receiver.address();
        assert(address && typeof address === "object");
        const created = await runtime.callAdminRpc("authHttpHooksCreate", {
          apiId: publication.apiId,
          generation: publication.generation,
          revision: publication.revision,
          hook: "Changes",
          url: `https://127.0.0.1:${address.port}/changes`,
          issuerPem: runtime.caCertificate,
          filters: { value: "match" },
          idempotencyKey: idempotency(),
        });
        assert(created.signingSecret);
        const { subscriptionId } = created;
        await service.publishChanged({ value: "skip" }).orThrow();
        // Interrupt the fan-out transaction after verification and advance
        // the broker floor. Only the durable cursor can now deliver this Event.
        const manager = await jetstreamManager(await runtime.connectNats());
        const lock = await holdTableLock(
          runtime.postgresUrl,
          "trellis_platform.hook_pressure",
        );
        try {
          await service.publishChanged({ value: "match" }).orThrow();
          const waiting = `FROM pg_locks WHERE database=(SELECT oid FROM pg_database WHERE datname=current_database())
            AND relation='trellis_platform.hook_pressure'::regclass
            AND mode='RowExclusiveLock' AND NOT granted`;
          await runtime.waitFor(
            async () =>
              (
                await queryPostgresJson(
                  runtime.postgresUrl,
                  "SELECT pid " + waiting,
                )
              ).length > 0,
          );
          await manager.streams.purge("trellis");
          const cancelled = await queryPostgresJson<{ cancelled: boolean }>(
            runtime.postgresUrl,
            "SELECT pg_cancel_backend(pid) AS cancelled " + waiting,
          );
          assert(cancelled.some((row) => row.cancelled));
        } finally {
          await lock.release();
        }
        await runtime.waitFor(() => deliveries.length >= 2, {
          timeoutMs: 25000,
        });
        const hooks = await runtime.callAdminRpc("authHttpHooksList", {});
        assert(
          hooks.items.find((hook) => hook.subscriptionId === subscriptionId)
            ?.possibleGap,
        );
        const [first, retry] = deliveries;
        assert.equal(first.id, retry.id);
        assert.deepEqual(first.body, retry.body);
        assert.deepEqual(JSON.parse(first.body.toString()), { value: "match" });
        const sign = (delivery: typeof first, secret: string) =>
          createHmac("sha256", Buffer.from(secret, "base64url"))
            .update(`${delivery.timestamp}.${delivery.id}.${delivery.event}.`)
            .update(delivery.body)
            .digest("hex");
        assert.equal(first.signature, sign(first, created.signingSecret));
        const change = await runtime.callAdminRpc("authHttpHooksRotate", {
          subscriptionId,
          expectedRevision: created.revision,
          idempotencyKey: idempotency(),
        });
        assert(change.signingSecret);
        await service.publishChanged({ value: "match" }).orThrow();
        const history = () =>
          runtime.callAdminRpc("authHttpHooksDeliveries", { subscriptionId });
        await runtime.waitFor(async () =>
          (await history()).items.some((d) => d.state === "dead"),
        );
        const failed = deliveries[2];
        assert.deepEqual(failed.signature.split(","), [
          sign(failed, change.signingSecret),
          sign(failed, created.signingSecret),
        ]);
        const dead = (await history()).items.find((d) => d.state === "dead");
        assert(dead);
        await runtime.callAdminRpc("authHttpHooksReplay", {
          deliveryId: dead.deliveryId,
          idempotencyKey: idempotency(),
        });
        await runtime.waitFor(
          async () =>
            (await history()).items.filter((d) => d.state === "sent").length ===
            2,
        );
        assert.deepEqual(
          deliveries.map((d) => d.id),
          [first.id, first.id, failed.id, failed.id],
        );
        await runtime.callAdminRpc("authHttpHooksDisable", {
          subscriptionId,
          expectedRevision: change.revision,
          idempotencyKey: idempotency(),
        });
      } finally {
        await new Promise<void>((resolve) => receiver.close(() => resolve()));
      }
      // Only the machine key reviewed for the new terms survives. The
      // administrator cannot silently extend a user's personal consent.
      // A workspace can also grant access to an API owned by system.
      const builtin = "trellis.auth.v1:users.read";
      await runtime.callAdminRpc("authCapabilityGrantsGrant", {
        principalId: serviceAccountId,
        capabilityId: builtin,
        expectedRevision: 0n,
        idempotencyKey: idempotency(),
      });
      const mixed = await runtime.callAdminRpc("authHttpKeysScope", {
        serviceAccountId,
      });
      assert(mixed.capabilities.some((c) => c.capabilityId === builtin));
      const machine = await runtime.callAdminRpc("authHttpKeysIssue", {
        ...issuance,
        approvals: mixed.capabilities,
        name: "Continuing import",
        idempotencyKey: idempotency(),
      });
      assert(machine.secret);
      // A key can use an included role independently, or the complete role
      // with one approval. Exercise both through the actual HTTPS listener.
      const { accountId: operator } = await runtime.callAdminRpc(
        "authServiceAccountsCreate",
        {
          name: "Operator",
          idempotencyKey: idempotency(),
        },
      );
      const operatorRole = "localhost/http-provider.runtime.v1:operator";
      const worker = "localhost/http-provider.runtime.v1:worker";
      await runtime.callAdminRpc("authCapabilityGrantsGrant", {
        principalId: operator,
        capabilityId: operatorRole,
        expectedRevision: 0n,
        idempotencyKey: idempotency(),
      });
      const scope = await runtime.callAdminRpc("authHttpKeysScope", {
        serviceAccountId: operator,
      });
      for (const id of [operatorRole, worker]) {
        const approval = scope.capabilities.find((c) => c.capabilityId === id);
        assert(approval);
        const key = await runtime.callAdminRpc("authHttpKeysIssue", {
          ...issuance,
          name: id === operatorRole ? "Full" : "Work only",
          serviceAccountId: operator,
          approvals: [approval],
          idempotencyKey: idempotency(),
        });
        assert(key.secret);
        assert.equal(
          (await exchange(path, key.secret)).status,
          id === operatorRole ? 200 : 403,
        );
      }
      // The same principal is entitled to both roles. A native caller
      // gets Echo only when it also asked for and received Operator.
      for (const approved of [false, true]) {
        const client = await runtime.connectClient({
          name: approved ? "partner-operator" : "partner-worker",
          contract: tools.PartnerTool.request,
          approvedCapabilities: approved ? [worker, operatorRole] : [worker],
        });
        assert.equal(
          client.availability().capabilities[operatorRole],
          approved,
        );
        const result = await client.echo({ value: "answer" });
        if (approved) assert.equal(result.orThrow().value, "answer");
        else assert(result.isErr());
      }
      const fixture = new URL(
        "../../integration/fixtures/http-provider/",
        import.meta.url,
      );
      const proposed = await runtime.callAdminRpc("authPackagesResolve", {
        root: {
          manifest: await readFile(new URL("trellis.toml", fixture), "utf8"),
          files: [
            {
              path: "contract.trellis",
              text: (
                await readFile(new URL("contract.trellis", fixture), "utf8")
              ).replace(
                "The caller may echo values.",
                "The caller may echo and inspect values.",
              ),
            },
          ],
        },
      });
      assert(proposed.packageEvidence);
      const candidate = {
        apiId: "localhost/http-provider.runtime@v1",
        packageEvidence: proposed.packageEvidence,
      };
      const preview = await runtime.callAdminRpc(
        "authHttpKeysPreview",
        candidate,
      );
      assert.deepEqual(
        preview.records.map((r) => r.recordId),
        [machine.keyId],
      );
      await runtime.callAdminRpc("authHttpKeysStage", {
        review: candidate,
        selections: [preview.records[0].selection],
        idempotencyKey: idempotency(),
      });
      const { review: change } = await runtime.callAdminRpc(
        "authApisReview",
        candidate,
      );
      // The operator reviews the same role as the key holder, once.
      assert.deepEqual(
        change.capabilityChanges.map((item) => item.capabilityId),
        ["localhost/http-provider.runtime.v1:echo"],
      );
      const attachment = async () =>
        (await liveConnections(runtime, deploymentId)).find(
          (entry) => entry.instanceId === instanceId,
        )?.attachmentId;
      const original = await attachment();
      assert(original);
      await runtime.callAdminRpc("authApisAccept", {
        reviewId: change.reviewId,
        canonicalDigest: change.canonicalDigest,
        expectedGeneration: change.currentGeneration ?? 0n,
        expectedAcceptedRevision: change.currentAcceptedRevision ?? 0n,
        roleEdits: [],
        mappingEdits: [],
        idempotencyKey: idempotency(),
      });
      assert.equal((await exchange(path, personal.secret)).status, 403);
      // This provider also consumes the Echo role. Changed consent retires
      // its connection. Wait until it can answer before sending the POST.
      await runtime.waitFor(async () => {
        const current = await attachment();
        if (!current || current === original) return false;
        const result = await service.echo({ value: "ready" });
        return result.isOk() && result.orThrow().value === "ready";
      });
      const approved = await exchange(path, machine.secret);
      assert.equal(approved.status, 200, approved.body);
      const [mount] = publication.mounts;
      await runtime.callAdminRpc("authHttpMountsDisable", {
        mountId: mount.mountId,
        expectedVersion: mount.version,
        idempotencyKey: idempotency(),
      });
      assert.equal((await exchange(path, machine.secret)).status, 404);
      const native = await service.echo({ value: "native" });
      assert.equal(native.orThrow().value, "native");
      await runtime.callAdminRpc("authHttpApisRetire", {
        apiId: publication.apiId,
        generation: publication.generation,
        revision: publication.revision,
        idempotencyKey: idempotency(),
      });
      await install("Partner", "demo");
      assert.equal((await exchange(path, machine.secret)).status, 403);
      assert.equal(
        (await exchange("/api/demo/ping", undefined, "GET")).status,
        200,
      );
    } finally {
      await service.stop();
    }
  });
});

test("Rust resumes an HTTP Operation after authority expiry and another replica enforces revocation over HTTP/2", async () => {
  await withTrellisRuntime(
    async (runtime) => {
      const start = await rustProvider(runtime);
      const secondary = await startReplica(runtime);
      let provider = start();
      const session = connect(secondary.url, { ca: runtime.caCertificate });
      try {
        const { exchange, issued, serviceAccountId, path, publication } =
          await publish(runtime, "runtime-trellis");
        assert(issued.secret);
        const original = issued.secret;
        const ready = () =>
          runtime.waitFor(async () => {
            if (provider.exitCode !== null)
              throw new Error("Rust provider exited");
            const echo = await exchange(path, original, "POST", {
              value: "from TypeScript",
            });
            return (
              echo.status === 200 &&
              JSON.parse(echo.body).value === "Rust received from TypeScript"
            );
          });
        await ready();
        const begin = await exchange("/api/demo/work", original, "POST", {
          value: "resume",
        });
        assert.equal(begin.status, 202, begin.body);
        assert(begin.location);
        const location = begin.location;
        await runtime.waitFor(
          async () =>
            JSON.parse((await exchange(location, original, "GET")).body)
              .progress?.value === "persisted",
        );
        const authority = await new Kvm(await runtime.connectNats()).open(
          "TRELLIS_AUTH_MATERIAL",
        );
        const contexts = await queryPostgresJson<{ digest: string }>(
          runtime.postgresUrl,
          "SELECT context_digest AS digest FROM trellis_platform.http_contexts",
        );
        assert(contexts.length > 0);
        const retained = async () =>
          Promise.all(
            contexts.map((c) => authority.get("context." + c.digest)),
          );
        assert((await retained()).every(Boolean));
        provider.kill("SIGKILL");
        await provider.exited;
        provider = start();
        await ready();
        const rotated = await runtime.callAdminRpc("authHttpKeysRotate", {
          serviceAccountId,
          keyId: issued.keyId,
          expectedRevision: issued.revision,
          overlapSeconds: 0,
          idempotencyKey: idempotency(),
        });
        assert(rotated.secret);
        const token = rotated.secret;
        await runtime.waitFor(
          async () => (await retained()).every((entry) => entry === null),
          { timeoutMs: 45000 },
        );
        const poll = () =>
          new Promise<{ status: number; body: string }>((resolve, reject) => {
            const request = session.request({
              ":method": "GET",
              ":path": location,
              authorization: "Bearer " + token,
            });
            let body = "";
            request.on("response", (headers) => {
              request
                .setEncoding("utf8")
                .on("data", (part) => (body += part))
                .on("end", () =>
                  resolve({ status: headers[":status"] ?? 0, body }),
                );
            });
            request.on("error", reject);
            request.end();
          });
        await runtime.waitFor(
          async () => {
            const result = await poll();
            return (
              result.status === 200 &&
              JSON.parse(result.body).output?.value === "resumed"
            );
          },
          { timeoutMs: 120000 },
        );
        const cancel = await exchange("/api/demo/work", token);
        assert.equal(cancel.status, 202, cancel.body);
        assert(cancel.location);
        const [mount] = publication.mounts;
        await runtime.callAdminRpc("authHttpMountsApply", {
          apiId: publication.apiId,
          generation: publication.generation,
          revision: publication.revision,
          mountId: mount.mountId,
          segment: mount.segment,
          startsEnabled: false,
          origins: mount.origins,
          expectedVersion: mount.version,
          idempotencyKey: idempotency(),
        });
        assert.equal((await exchange("/api/demo/work", token)).status, 404);
        const cancellationUrl = cancel.location;
        const cancelled = await exchange(cancellationUrl, token, "DELETE");
        assert.equal(cancelled.status, 200, cancelled.body);
        // A cancellation request can return before the executor stops.
        await runtime.waitFor(async () => {
          const state = await exchange(cancellationUrl, token, "GET");
          return (
            state.status === 200 && JSON.parse(state.body).state === "cancelled"
          );
        });
        await runtime.callAdminRpc("authHttpKeysRevoke", {
          serviceAccountId,
          keyId: issued.keyId,
          expectedRevision: rotated.revision,
          idempotencyKey: idempotency(),
        });
        assert.equal((await poll()).status, 401);
      } finally {
        session.destroy();
        provider.kill("SIGKILL");
        await Promise.all([provider.exited, secondary.close()]);
      }
    },
    {
      authorization: { contextLifetimeSeconds: 30, allowedClockSkewSeconds: 2 },
    },
  );
});
