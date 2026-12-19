import {
  copyFile,
  mkdir,
  readFile,
  symlink,
  writeFile,
} from "node:fs/promises";
import { join } from "node:path";
import { reserveLocalPort } from "../../packages/trellis-testkit/src/ports.ts";
import { spawnTracked } from "./process.ts";
import { participants } from "../../../integration/fixtures/runtime/packages/runtime-trellis/index.js";
import { repoTrellisSource, rustFixtureArgv } from "./runtime.ts";
import assert from "node:assert/strict";
import { request } from "node:https";
import { newId } from "@oatscenter/trellis";
import type { TrellisTestRuntime } from "@oatscenter/trellis-testkit";

const idempotency = () => newId("idempotencyKey");

/** Publish the selected provider through Auth and return a plain HTTPS client. */
export async function publish(
  runtime: TrellisTestRuntime,
  provider: "http-provider" | "runtime-trellis",
) {
  const hooks = provider === "http-provider";
  const exchange = (
    path: string,
    token?: string,
    method = "POST",
    payload: object = { value: "hello" },
  ) =>
    new Promise<{ status: number; body: string; location?: string }>(
      (resolve, reject) => {
        const r = request(
          new URL(path, runtime.trellisUrl),
          {
            method,
            ca: runtime.caCertificate,
            headers: {
              "content-type": "application/json",
              ...(token ? { authorization: "Bearer " + token } : {}),
            },
          },
          (res) => {
            let body = "";
            res.setEncoding("utf8");
            res.on("data", (chunk) => (body += chunk));
            res.on("end", () =>
              resolve({
                status: res.statusCode ?? 0,
                body,
                location: res.headers.location,
              }),
            );
          },
        );
        r.on("error", reject);
        r.end(
          method === "POST" || method === "PUT"
            ? JSON.stringify(payload)
            : undefined,
        );
      },
    );
  const { packageEvidence } = await runtime.callAdminRpc(
    "authPackagesResolve",
    {
      root: {
        manifest: `[package]
name = "bridge"
version = "1.0.0"
[sources]
main = "main.trellis"
[dependencies]
fixture = { package = "${provider}", path = "../${hooks ? "http-provider" : "runtime"}" }`,
        files: [
          {
            path: "main.trellis",
            text: `import { runtime } from fixture;
http Partner@v1 {
 title "Partner";
 description "Echo and Work";
 post "/echo" { rpc runtime.Echo; }
 post "/work" { operation runtime.Work; }
 ${
   hooks
     ? `get "/ping" { rpc runtime.Ping; anonymous; }
 hook Changes { event runtime.Changed; }
 hook Mine { hook runtime.MyChanges; }`
     : ""
 }
}
http Alternate@v1 {
 title "Alternate";
 description "A distinct integration with the same provider.";
 post "/echo" { rpc runtime.Echo; }
}`,
          },
        ],
      },
    },
  );
  assert(packageEvidence);
  const install = async (name: string, segment: string, tenantId?: string) => {
    const apiId = "localhost/bridge." + name + "@v1";
    const review = await runtime.callAdminRpc("authHttpApisReview", {
      tenantId,
      apiId,
      packageEvidence,
    });
    const installed = await runtime.callAdminRpc("authHttpApisInstall", {
      tenantId,
      apiId,
      packageEvidence,
      reviewDigest: review.reviewDigest,
      idempotencyKey: idempotency(),
    });
    const path = `/api/${segment}/echo`;
    assert.equal((await exchange(path)).status, 404);
    const publication = await runtime.callAdminRpc("authHttpMountsApply", {
      tenantId,
      apiId,
      generation: installed.generation,
      revision: installed.revision,
      segment,
      origins: ["https://partner.example"],
      startsEnabled: true,
      idempotencyKey: idempotency(),
    });
    return { path, publication, openapi: review.openapi };
  };
  const { path, publication, openapi } = await install("Partner", "demo");
  assert.equal((await exchange(path)).status, 401);
  const issueAccount = async (name: string) => {
    const { accountId: serviceAccountId, revision: accountRevision } =
      await runtime.callAdminRpc("authServiceAccountsCreate", {
        name,
        idempotencyKey: idempotency(),
      });
    const grants = hooks
      ? ["echo", "worker", "subscriber"]
      : ["echo.call", "operations.work"];
    for (const grant of grants) {
      await runtime.callAdminRpc("authCapabilityGrantsGrant", {
        principalId: serviceAccountId,
        capabilityId: `localhost/${provider}.runtime.v1:${grant}`,
        expectedRevision: 0n,
        idempotencyKey: idempotency(),
      });
    }
    const { capabilities } = await runtime.callAdminRpc("authHttpKeysScope", {
      serviceAccountId,
    });
    const issuance = {
      serviceAccountId,
      apis: [{ apiId: publication.apiId, generation: publication.generation }],
      approvals: capabilities,
      name: "Import",
      idempotencyKey: idempotency(),
    };
    const issued = await runtime.callAdminRpc("authHttpKeysIssue", issuance);
    assert(issued.secret);
    return {
      issued,
      issuance,
      serviceAccountId,
      capabilities,
      accountRevision,
    };
  };
  return {
    install,
    exchange,
    issueAccount,
    path,
    publication,
    openapi,
    ...(await issueAccount("Importer")),
  };
}

/** Start a second platform process sharing the installation’s origin, data and broker. */
export async function startReplica(runtime: TrellisTestRuntime) {
  const primary = join(runtime.workdir, "config", "trellis");
  const root = join(runtime.workdir, "replica");
  const config = await readFile(join(primary, "config.toml"), "utf8");
  await mkdir(root, { mode: 0o700 });
  await copyFile(join(primary, "secrets.toml"), join(root, "secrets.toml"));
  await symlink(join(primary, "nats"), join(root, "nats"), "dir");
  const listener = await reserveLocalPort();
  const base = new URL(runtime.trellisUrl);
  base.port = String(listener.port);
  const next = config
    .replace("managed = true", "managed = false")
    .replace(/^port = \d+$/m, "port = " + listener.port);
  await writeFile(join(root, "config.toml"), next, { mode: 0o600 });
  await listener.releaseForSpawn();
  const replica = spawnTracked(repoTrellisSource().server, [
    "--config",
    root,
    "--dev",
    "platform",
  ]);
  let log = "";
  replica.stderr.on("data", (c) => (log = (log + c).slice(-3400)));
  replica.stdout.on("data", (c) => (log = (log + c).slice(-3400)));
  const close = async () => {
    replica.kill("SIGTERM");
    await replica.exited;
    await listener.release();
  };
  try {
    await runtime.waitFor(async () => {
      if (replica.exitCode !== null) throw new Error(log);
      return await new Promise<boolean>((resolve) => {
        const r = request(
          new URL("/readyz", base),
          { ca: runtime.caCertificate },
          (res) => {
            res.resume();
            resolve(res.statusCode === 200);
          },
        );
        r.on("error", () => resolve(false));
        r.end();
      });
    });
    return { url: base.href, close };
  } catch (e) {
    await close();
    throw new Error(log, { cause: e });
  }
}

/** Register one Rust provider identity and reuse it across process restarts. */
export async function rustProvider(runtime: TrellisTestRuntime) {
  const identity = await runtime.registerService({
    name: "rust",
    contract: participants.OperationProvider.participant,
  });
  return () => {
    const child = spawnTracked(
      "setsid",
      rustFixtureArgv("trellis-runtime-acceptance"),
      {
        env: {
          ...process.env,
          TRELLIS_URL: runtime.trellisUrl,
          TRELLIS_CA_CERTIFICATE: runtime.caCertificatePath,
          TRELLIS_IDENTITY_SEED: identity.seed,
          TRELLIS_NATS_URL: runtime.natsUrl,
        },
      },
    );
    child.stderr.pipe(process.stderr);
    child.stdout.pipe(process.stdout);
    return child;
  };
}
