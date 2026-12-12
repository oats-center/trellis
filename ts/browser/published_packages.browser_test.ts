// Services pre-approved from their published Trellis packages: the CLI and the
// Console name a release in a real OCI registry, Auth pulls and checks it, and
// a service running that build connects with nothing left to approve.

import assert from "node:assert/strict";
import { execFile, spawn, type ChildProcess } from "node:child_process";
import { once } from "node:events";
import {
  cp,
  mkdir,
  mkdtemp,
  readdir,
  readFile,
  rm,
  symlink,
  writeFile,
} from "node:fs/promises";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { chromium } from "playwright";
import { codecs } from "@oatscenter/trellis/generated";
import type { TrellisTestRuntime } from "@oatscenter/trellis-testkit";

import type { participants as FixtureParticipants } from "../../integration/fixtures/runtime/packages/runtime-trellis/index.js";
import { withTrellisRuntime } from "../integration/_support/runtime.ts";
import { queryPostgresJson } from "../packages/trellis-testkit/src/postgres.ts";
import { browserTrustEnvironment } from "../packages/trellis-testkit/src/tls_trust.ts";
import { TrellisService } from "../packages/trellis/service/mod.ts";
import {
  browserRuntimeOptions,
  launchProfile,
  loginCliAsAdministrator,
  startedServices,
} from "./browser_test_support.ts";
import {
  openConsoleAsRuntimeAdmin,
  waitForConsoleShell,
  wireNatsGate,
} from "./console_test_support.ts";
import { API as authApi } from "../packages/trellis/internal_sdk/generated/apis/auth/mod.js";

const repo = fileURLToPath(new URL("../../", import.meta.url));
const run = promisify(execFile);

/**
 * A CNCF Distribution registry on a free loopback port, storing in `root`.
 * With `htpasswd`, every request must sign in as a user that file lists.
 */
async function startRegistry(
  root: string,
  htpasswd?: string,
): Promise<{
  host: string;
  stop: () => Promise<void>;
}> {
  const binary = process.env.TRELLIS_TEST_REGISTRY_BIN;
  assert.ok(
    binary,
    "supply the pinned registry (scripts/run-browser-tests.sh)",
  );
  const port = await new Promise<number>((resolve, reject) => {
    const server = createServer();
    server.once("error", reject);
    server.listen(0, "127.0.0.1", () => {
      const address = server.address();
      server.close(() =>
        resolve(typeof address === "object" && address ? address.port : 0),
      );
    });
  });
  const host = `127.0.0.1:${port}`;
  await mkdir(join(root, "storage"), { recursive: true });
  const config = join(root, "config.yml");
  await writeFile(
    config,
    `version: 0.1\nlog:\n  level: error\nstorage:\n  filesystem:\n    rootdirectory: ${join(root, "storage")}\nhttp:\n  addr: ${host}\n${htpasswd ? `auth:\n  htpasswd:\n    realm: trellis-test\n    path: ${htpasswd}\n` : ""}`,
  );
  const child: ChildProcess = spawn(binary, ["serve", config], {
    stdio: "ignore",
  });
  const deadline = Date.now() + 15_000;
  for (;;) {
    try {
      const { status } = await fetch(`http://${host}/v2/`);
      if (status === 200 || status === 401) break;
    } catch {
      // Not listening yet.
    }
    if (Date.now() > deadline) throw new Error("the registry never started");
    await new Promise((resolve) => setTimeout(resolve, 100));
  }
  return {
    host,
    stop: async () => {
      if (child.exitCode === null) {
        child.kill("SIGTERM");
        await once(child, "exit");
      }
    },
  };
}

/**
 * The runtime fixture as runtime-trellis 0.100.0 and the pinned fixture as
 * 0.100.1, both published to `workspace` with the producer-built CLI as a
 * service's own pipeline would, and the participants each release generates.
 * A published package's workspace is part of its identity, so the services
 * run the builds generated here, not the checked-in `localhost` fixtures.
 * Both depend on the built-in `trellis` package, which the CLI takes from its
 * own build and Auth from the server's.
 */
async function publishFixtures(
  workdir: string,
  workspace: string,
  login?: { username: string; password: string },
): Promise<{
  digests: Record<string, string>;
  provider: (typeof FixtureParticipants)["Provider"]["participant"];
  keeper: (typeof FixtureParticipants)["GrantKeeper"]["participant"];
  extended: (typeof FixtureParticipants)["Provider"]["participant"];
}> {
  const binary = process.env.TRELLIS_TEST_CLI_BIN;
  assert.ok(binary, "supply a producer-built CLI");
  // The publisher's own Docker login, never the machine's; without one it
  // pushes and pulls anonymously.
  const docker = join(workdir, "docker-config");
  await mkdir(docker, { recursive: true });
  if (login)
    await writeFile(
      join(docker, "config.json"),
      JSON.stringify({
        auths: {
          [workspace.split("/")[0]]: {
            auth: Buffer.from(`${login.username}:${login.password}`).toString(
              "base64",
            ),
          },
        },
      }),
    );
  const env = {
    ...process.env,
    TRELLIS_CACHE: join(workdir, "package-cache"),
    DOCKER_CONFIG: docker,
  };
  const manifest = await readFile(
    join(repo, "crates/builtin-contracts/trellis.toml"),
    "utf8",
  );
  const version = /^version = "([^"]+)"/m.exec(manifest)?.[1];
  assert.ok(version);
  // The generated packages import the SDK the way the checked-in ones do.
  await symlink(join(repo, "node_modules"), join(workdir, "node_modules"));
  const fixture = async (from: string, release: string) => {
    const directory = join(workdir, "publish", `runtime-${release}`);
    await mkdir(directory, { recursive: true });
    await cp(
      join(repo, from, "contract.trellis"),
      join(directory, "contract.trellis"),
    );
    await writeFile(
      join(directory, "trellis.toml"),
      `[package]\nname = "runtime-trellis"\nworkspace = "${workspace}"\nversion = "${release}"\n\n[sources]\nruntime = "contract.trellis"\n\n[generate.typescript]\noutput = "packages/runtime-trellis"\n\n[dependencies]\ntrellis = { package = "trellis", version = "=${version}" }\n`,
    );
    return directory;
  };
  const digests: Record<string, string> = {};
  const generated: Array<typeof FixtureParticipants> = [];
  for (const directory of [
    await fixture("integration/fixtures/runtime", "0.100.0"),
    await fixture("integration/fixtures/runtime-pinned", "0.100.1"),
  ]) {
    await run(binary, ["update", "--root", directory], { env });
    const published = JSON.parse(
      (
        await run(
          binary,
          ["--format", "json", "publish", "--root", directory],
          {
            env,
          },
        )
      ).stdout,
    );
    digests[`${published.name}@${published.version}`] = published.digest;
    const module = await import(
      pathToFileURL(join(directory, "packages/runtime-trellis/index.js")).href
    );
    generated.push(module.participants);
  }
  return {
    digests,
    provider: generated[0].Provider.participant,
    keeper: generated[0].GrantKeeper.participant,
    extended: generated[1].Provider.participant,
  };
}

/**
 * Copy one release to another repository of the same registry, as someone who
 * can push there but does not own the release's workspace could.
 */
async function copyRelease(
  host: string,
  from: string,
  to: string,
  tag: string,
): Promise<void> {
  const accept = { accept: "application/vnd.oci.image.manifest.v1+json" };
  const manifest = await (
    await fetch(`http://${host}/v2/${from}/manifests/${tag}`, {
      headers: accept,
    })
  ).text();
  const parsed = JSON.parse(manifest);
  for (const { digest } of [parsed.config, ...parsed.layers]) {
    const mounted = await fetch(
      `http://${host}/v2/${to}/blobs/uploads/?mount=${digest}&from=${from}`,
      { method: "POST" },
    );
    assert.equal(mounted.status, 201, `mounting ${digest}`);
  }
  const put = await fetch(`http://${host}/v2/${to}/manifests/${tag}`, {
    method: "PUT",
    headers: { "content-type": "application/vnd.oci.image.manifest.v1+json" },
    body: manifest,
  });
  assert.equal(put.status, 201);
}

/** Whether the deployment has any service update, waiting or decided. */
async function updates(runtime: TrellisTestRuntime, deploymentId: string) {
  const { items } = await runtime.callAdminRpc("authServiceUpdatesList", {
    deploymentId: codecs.ulid.decode(deploymentId),
  });
  return items;
}

test("the CLI installs a published package so its service connects at once, and refuses a tampered one", async () => {
  const services = startedServices();
  let stopRegistry = async () => {};
  try {
    await withTrellisRuntime(async (runtime) => {
      const registry = await startRegistry(join(runtime.workdir, "registry"));
      stopRegistry = registry.stop;
      const workspace = `${registry.host}/packages`;
      const package_ = `${workspace}/runtime-trellis`;
      const {
        digests,
        provider: PROVIDER,
        keeper: KEEPER,
        extended: EXTENDED,
      } = await publishFixtures(runtime.workdir, workspace);

      const browser = await chromium.launch({
        headless: true,
        env: browserTrustEnvironment(),
      });
      let cli: Awaited<ReturnType<typeof loginCliAsAdministrator>>;
      try {
        cli = await loginCliAsAdministrator(runtime, await browser.newPage());
      } finally {
        await browser.close();
      }
      const binary = process.env.TRELLIS_TEST_CLI_BIN!;
      const failing = async (...args: string[]) => {
        const error = await run(binary, ["--format", "json", ...args], {
          env: { ...process.env, XDG_CONFIG_HOME: cli.directory },
          timeout: 15_000,
        }).then(
          () => assert.fail(`${args.join(" ")} succeeded`),
          (error: { stderr: string }) => error.stderr,
        );
        return error;
      };

      // A package is pulled from its workspace, so a bare name names none.
      assert.match(
        await failing(
          "svc",
          "early",
          "create",
          "--package",
          "runtime-trellis@0.100.0",
          "--participant",
          PROVIDER.identity,
        ),
        /full identity/,
      );

      // The fixture declares many services; --participant picks one.
      const created = await cli.run(
        "svc",
        "from-package",
        "create",
        "--package",
        `${package_}@0.100.0`,
        "--participant",
        PROVIDER.identity,
      );
      const deploymentId: string = created.deployment.deploymentId;
      assert.equal(created.deployment.participantId, PROVIDER.identity);
      assert.equal(created.deployment.implementationDigest, PROVIDER.digest);
      const first = await cli.run("svc", "from-package", "provision");
      const running = services.add(
        TrellisService.connect({
          trellisUrl: runtime.trellisUrl,
          participant: PROVIDER,
          seed: first.instanceSeed,
          signal: services.signal,
        }).orThrow(),
      );
      // Its build is the installed one: it connects, and submits nothing.
      await (await running).stop();
      assert.deepEqual(await updates(runtime, deploymentId), []);

      // Installing the next release before rolling it out lets the new build
      // connect at once, though it asks for storage the old one never had.
      const applied = await cli.run(
        "svc",
        "from-package",
        "apply",
        "--package",
        `${package_}@0.100.1`,
      );
      assert.equal(applied.deployment.implementationDigest, EXTENDED.digest);
      const second = await cli.run("svc", "from-package", "provision", "--new");
      await services.add(
        TrellisService.connect({
          trellisUrl: runtime.trellisUrl,
          participant: EXTENDED,
          seed: second.instanceSeed,
          signal: services.signal,
        }).orThrow(),
      );
      assert.deepEqual(await updates(runtime, deploymentId), []);

      // A release pinned by its manifest digest installs that exact release,
      // here another service of the same package.
      const pinned = await cli.run(
        "svc",
        "pinned",
        "create",
        "--package",
        `${package_}@${digests[`${package_}@0.100.0`]}`,
        "--participant",
        KEEPER.identity,
      );
      assert.equal(pinned.deployment.implementationDigest, KEEPER.digest);
      // Whoever can push to another repository can copy the release there,
      // but it still declares its own workspace, so it is not that package.
      await copyRelease(
        registry.host,
        "packages/runtime-trellis",
        "elsewhere/runtime-trellis",
        "0.100.0",
      );
      assert.match(
        await failing(
          "svc",
          "mismatched",
          "create",
          "--package",
          `${registry.host}/elsewhere/runtime-trellis@0.100.0`,
          "--participant",
          KEEPER.identity.replace("/packages/", "/elsewhere/"),
        ),
        /not the release asked for/,
      );

      // Change the stored source layer of 0.100.0 under the registry; the
      // registry serves it unchanged, and Auth refuses what doesn't match.
      const manifest = await (
        await fetch(
          `http://${registry.host}/v2/packages/runtime-trellis/manifests/0.100.0`,
          { headers: { accept: "application/vnd.oci.image.manifest.v1+json" } },
        )
      ).json();
      const layer: string = manifest.layers[0].digest.slice("sha256:".length);
      const stored = join(
        runtime.workdir,
        "registry/storage/docker/registry/v2/blobs/sha256",
        layer.slice(0, 2),
        layer,
        "data",
      );
      const bytes = await readFile(stored);
      bytes[600] ^= 0xff;
      await writeFile(stored, bytes);
      assert.match(
        await failing(
          "svc",
          "tampered",
          "create",
          "--package",
          `${package_}@0.100.0`,
          "--participant",
          KEEPER.identity,
        ),
        /digest/i,
      );
      // Nothing refused was added.
      const { deployments } = await cli.run("svc", "list");
      const titles = deployments.map((item: { title: string }) => item.title);
      for (const refused of ["early", "mismatched", "tampered"])
        assert.equal(titles.includes(refused), false, refused);
      assert.ok(titles.includes("pinned"));
    }, browserRuntimeOptions());
  } finally {
    await services.stop();
    await stopRegistry();
  }
});

test("the Console adds a service from a published package and installs its next release", async () => {
  const services = startedServices();
  let stopRegistry = async () => {};
  try {
    await withTrellisRuntime(async (runtime) => {
      const registry = await startRegistry(join(runtime.workdir, "registry"));
      stopRegistry = registry.stop;
      const workspace = `${registry.host}/packages`;
      const package_ = `${workspace}/runtime-trellis`;
      const { provider: PROVIDER, extended: EXTENDED } = await publishFixtures(
        runtime.workdir,
        workspace,
      );
      const context = await launchProfile(runtime);
      try {
        const page = await context.newPage();
        const wired = await wireNatsGate(page);
        await openConsoleAsRuntimeAdmin(page, runtime);

        await page.goto(`${runtime.consoleUrl}/console/admin/services/new`, {
          waitUntil: "domcontentloaded",
        });
        await waitForConsoleShell(page);
        await page.getByLabel("Name", { exact: true }).fill("console-package");
        await page.getByLabel("From a published package").check();
        // A public registry needs no registry added: the package's full
        // identity says where it is pulled from.
        await page.getByLabel("Package", { exact: true }).fill(package_);
        await page.getByLabel("Version", { exact: true }).fill("0.100.0");
        await page
          .getByRole("button", { name: "Look up package", exact: true })
          .click();
        const review = page.getByRole("region", { name: "Published package" });
        await review.getByText(`${package_} 0.100.0`).waitFor();
        await review.getByText(/Built with trellis /).waitFor();
        // Looking it up again, as after republishing that version, drops the
        // release found before until Auth answers again.
        const pull = authApi.actions["rpc:Packages.Pull"].subject;
        const repeated = wired.gate.armNextReply(pull);
        await page
          .getByRole("button", { name: "Look up package", exact: true })
          .click();
        await repeated;
        assert.equal(await review.count(), 0);
        assert.equal(
          await page
            .getByRole("button", { name: "Add service", exact: true })
            .isDisabled(),
          true,
          "Add service stayed enabled while the release was looked up again",
        );
        wired.releaseToPage();
        await review.getByText(`${package_} 0.100.0`).waitFor();
        await page.getByLabel("Which service").selectOption(PROVIDER.identity);
        await page
          .getByRole("button", { name: "Add service", exact: true })
          .click();
        const dialog = page.getByRole("dialog", {
          name: "Save the service's key",
        });
        const seed = (
          await dialog.getByLabel("Service key").textContent()
        )?.trim();
        assert.ok(seed);
        await dialog
          .getByRole("button", { name: "I've saved it", exact: true })
          .click();
        await page
          .getByRole("link", { name: "Open service", exact: true })
          .click();
        await page
          .getByRole("heading", { name: "console-package", exact: true })
          .waitFor({ state: "visible", timeout: 30_000 });
        const deploymentId = new URL(page.url()).pathname.split("/").at(-1)!;

        // The build the Console installed is the one the service runs.
        const running = services.add(
          TrellisService.connect({
            trellisUrl: runtime.trellisUrl,
            participant: PROVIDER,
            seed,
            signal: services.signal,
          }).orThrow(),
        );
        await (await running).stop();
        assert.deepEqual(await updates(runtime, deploymentId), []);

        // The service page installs the next release ahead of its rollout,
        // while a refresh that read the service before it is still running.
        const get = authApi.actions["rpc:Deployments.Get"].subject;
        const pendingRefresh = wired.gate.armNextReply(get);
        await page.evaluate(() => {
          document.dispatchEvent(new Event("visibilitychange"));
        });
        await pendingRefresh;
        await page
          .getByRole("button", {
            name: "From a published package",
            exact: true,
          })
          .click();
        const install = page.getByRole("form", {
          name: "Install a published build",
        });
        await install.getByLabel("Package", { exact: true }).fill(package_);
        await install.getByLabel("Version", { exact: true }).fill("0.100.1");
        await install
          .getByRole("button", { name: "Look up package", exact: true })
          .click();
        await install
          .getByRole("region", { name: "Published package" })
          .getByText(`${package_} 0.100.1`)
          .waitFor();
        await install
          .getByRole("button", { name: "Install build", exact: true })
          .click();
        await page.getByText(`Installed ${package_} 0.100.1.`).waitFor();
        // That refresh finishes before the next one starts; the page still
        // shows the build just installed, not the one it read.
        const next = wired.gate.armNextReply(get);
        wired.releaseToPage();
        await page.evaluate(() => {
          document.dispatchEvent(new Event("visibilitychange"));
        });
        await next;
        assert.equal(
          await page.locator("dd", { hasText: EXTENDED.digest }).count(),
          1,
          "a refresh that started before the install replaced its build",
        );
        wired.releaseToPage();
        const { deployment } = await runtime.callAdminRpc(
          "authDeploymentsGet",
          {
            deploymentId: codecs.ulid.decode(deploymentId),
          },
        );
        assert.equal(deployment.implementationDigest, EXTENDED.digest);
      } finally {
        await context.close();
      }
    }, browserRuntimeOptions());
  } finally {
    await services.stop();
    await stopRegistry();
  }
});

test("Auth signs in to a private registry with the sealed secret an administrator stored", async () => {
  // A bcrypt hash of PASSWORD, as `htpasswd -B` writes it.
  const USERNAME = "publisher";
  const PASSWORD = "registry-test-secret";
  const HASH = "$2b$05$Z6yQM36nPqzMTeONgCReBeU6B2YD4r4HOk5lFyTCYiWK4HiAZ3Tti";
  let stopRegistry = async () => {};
  await withTrellisRuntime(async (runtime) => {
    try {
      const root = join(runtime.workdir, "registry");
      await mkdir(root, { recursive: true });
      await writeFile(join(root, "htpasswd"), `${USERNAME}:${HASH}\n`);
      const registry = await startRegistry(root, join(root, "htpasswd"));
      stopRegistry = registry.stop;
      const prefix = `${registry.host}/packages`;
      const { keeper: KEEPER } = await publishFixtures(
        runtime.workdir,
        prefix,
        {
          username: USERNAME,
          password: PASSWORD,
        },
      );
      const browser = await chromium.launch({
        headless: true,
        env: browserTrustEnvironment(),
      });
      let cli: Awaited<ReturnType<typeof loginCliAsAdministrator>>;
      try {
        cli = await loginCliAsAdministrator(runtime, await browser.newPage());
      } finally {
        await browser.close();
      }
      const create = (title: string) =>
        cli.run(
          "svc",
          title,
          "create",
          "--package",
          `${prefix}/runtime-trellis@0.100.0`,
          "--participant",
          KEEPER.identity,
        );

      // Without a registry added for its workspace, Auth pulls anonymously
      // and is turned away.
      await assert.rejects(create("anonymous"), /couldn't pull/);

      const secret = join(runtime.workdir, "registry-secret");
      await writeFile(secret, `${PASSWORD}\n`);
      await cli.run(
        "registries",
        "set",
        "private",
        "--prefix",
        prefix,
        "--username",
        USERNAME,
        "--secret-file",
        secret,
      );
      const created = await create("signed-in");
      assert.equal(created.deployment.implementationDigest, KEEPER.digest);

      // The secret is never returned, and never stored as written.
      const listed = await cli.run("registries", "list");
      assert.equal(
        listed.registries.find(
          (item: { name: string }) => item.name === "private",
        ).username,
        USERNAME,
      );
      assert.doesNotMatch(JSON.stringify(listed), new RegExp(PASSWORD));
      const [stored] = await queryPostgresJson<{
        sealed_len: number;
        leaks_password: boolean;
      }>(
        runtime.postgresUrl,
        `SELECT octet_length(sealed_secret)::int AS sealed_len, ` +
          `position(convert_to('${PASSWORD}', 'UTF8') in sealed_secret) > 0 AS leaks_password ` +
          `FROM trellis_platform.package_registries WHERE name = 'private'`,
      );
      assert.ok(
        stored && stored.sealed_len > 0,
        "the registry secret is stored sealed",
      );
      assert.equal(
        stored.leaks_password,
        false,
        "the sealed column must not contain plaintext",
      );
      const pgBase = join(runtime.workdir, "postgres", "base");
      const pgFiles = await readdir(pgBase, {
        recursive: true,
        withFileTypes: true,
      });
      let checkedFiles = 0;
      for (const entry of pgFiles) {
        if (!entry.isFile()) continue;
        checkedFiles += 1;
        const full = join(entry.parentPath, entry.name);
        assert.equal((await readFile(full)).includes(PASSWORD), false, full);
      }
      assert.ok(checkedFiles > 0, "the runtime keeps its state in PostgreSQL");
    } finally {
      await stopRegistry();
    }
  }, browserRuntimeOptions());
});

test("trellis publish allows publishing an older version line after a newer prerelease while keeping published versions immutable", async () => {
  const workdir = await mkdtemp(join(tmpdir(), "trellis-publish-order-"));
  const registry = await startRegistry(join(workdir, "registry"));
  try {
    const binary = process.env.TRELLIS_TEST_CLI_BIN;
    assert.ok(binary, "supply a producer-built CLI");
    const env = {
      ...process.env,
      TRELLIS_CACHE: join(workdir, "cache"),
      DOCKER_CONFIG: join(workdir, "docker"),
    };
    const workspace = `${registry.host}/packages`;

    const writePkg = async (
      dir: string,
      version: string,
      modelBody: string,
    ) => {
      await mkdir(dir, { recursive: true });
      await writeFile(
        join(dir, "trellis.toml"),
        `[package]\nname = "order-test"\nworkspace = "${workspace}"\nversion = "${version}"\n\n[sources]\nmain = "main.trellis"\n`,
      );
      await writeFile(join(dir, "main.trellis"), modelBody);
      await run(binary, ["update", "--root", dir], { env });
    };

    const newerDir = join(workdir, "v1.7.0-admin.1");
    await writePkg(newerDir, "1.7.0-admin.1", "model Item { id: string; }\n");
    const newer = JSON.parse(
      (
        await run(binary, ["--format", "json", "publish", "--root", newerDir], {
          env,
        })
      ).stdout,
    );
    assert.equal(newer.version, "1.7.0-admin.1");
    assert.equal(newer.changed, true);

    const olderDir = join(workdir, "v1.6.3");
    await writePkg(olderDir, "1.6.3", "model Item { id: string; }\n");
    const older = JSON.parse(
      (
        await run(binary, ["--format", "json", "publish", "--root", olderDir], {
          env,
        })
      ).stdout,
    );
    assert.equal(older.version, "1.6.3");
    assert.equal(older.changed, true);

    // Republishing the same version with identical bytes is idempotent.
    const same = JSON.parse(
      (
        await run(binary, ["--format", "json", "publish", "--root", olderDir], {
          env,
        })
      ).stdout,
    );
    assert.equal(same.changed, false);

    // Republishing the same version with different content is still refused.
    await writePkg(
      olderDir,
      "1.6.3",
      "model Item { id: string; extra: string; }\n",
    );
    await assert.rejects(
      run(binary, ["--format", "json", "publish", "--root", olderDir], { env }),
      /already exists with[\s\S]*different content/,
    );
  } finally {
    await registry.stop();
    await rm(workdir, { recursive: true, force: true });
  }
});
