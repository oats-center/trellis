import assert from "node:assert/strict";
import { readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { participants } from "../../integration/fixtures/http-provider/packages/http-provider/index.js";
import { publish } from "../integration/_support/http_bridge.ts";
import { holdTableLock } from "../integration/_support/postgres.ts";
import { queryPostgresJson } from "../packages/trellis-testkit/src/postgres.ts";
import { newId } from "@oatscenter/trellis";
import { API as authApi } from "../packages/trellis/internal_sdk/generated/apis/auth/mod.js";
import { test } from "node:test";
import { withTrellisRuntime } from "../integration/_support/runtime.ts";
import {
  browserRuntimeOptions,
  launchProfile,
  loginCliAsAdministrator,
} from "./browser_test_support.ts";
import {
  assertNoBrowserErrors,
  captureBrowserErrors,
  openConsoleAsRuntimeAdmin,
  waitForConsoleShell,
} from "./console_test_support.ts";

test("CLI consent survives activation and Console keys remain manageable when the API picker fails", async () => {
  await withTrellisRuntime(async (runtime) => {
    await runtime.ensureAdmin();
    const context = await launchProfile(runtime);
    try {
      const cli = await loginCliAsAdministrator(
        runtime,
        await context.newPage(),
      );
      const created = await cli.run("http", "create-account", "Warehouse");
      await runtime.registerService({
        name: "http-provider",
        contract: participants.Provider.participant,
      });
      const { serviceAccountId, issued, install, exchange } = await publish(
        runtime,
        "http-provider",
      );
      const alternate = await install("Alternate", "other");
      const root = cli.directory;
      const fixture = new URL(
        "../../integration/fixtures/http-provider/",
        import.meta.url,
      );
      await writeFile(
        join(root, "trellis.toml"),
        await readFile(new URL("trellis.toml", fixture)),
      );
      const changed = "The caller may echo and inspect values.";
      const contract = await readFile(
        new URL("contract.trellis", fixture),
        "utf8",
      );
      await writeFile(
        join(root, "contract.trellis"),
        contract.replace("The caller may echo values.", changed) +
          `
http Partner@v1 {
  title "Partner";
  description "Partner access.";
  post "/echo" { rpc runtime.Echo; }
  post "/work" { operation runtime.Work; }
}`,
      );
      await cli.run("update", "--root", root);
      const source = ["Partner", "--root", root];
      await cli.run("http", "review", ...source);
      const { records } = await cli.run("http", "preview", ...source);
      assert.equal(records.length, 1);
      assert.equal(records[0].recordId, issued.keyId);
      await cli.run(
        "http",
        "preview",
        ...source,
        "--approve",
        records[0].selection,
      );
      await cli.run("apis", "accept", "--source", root);
      const { keys } = await runtime.callAdminRpc("authHttpKeysList", {
        serviceAccountId,
      });
      assert(keys[0].approvals.some((a) => a.grants === changed));
      const page = await context.newPage();
      const errors = await captureBrowserErrors(page);
      await openConsoleAsRuntimeAdmin(page, runtime);
      await page.goto(`${runtime.consoleUrl}/console/admin/http`, {
        waitUntil: "domcontentloaded",
      });
      await waitForConsoleShell(page);
      const main = page.locator("main");
      const button = (name: string) =>
        main.getByRole("button", { name, exact: true });
      await main.getByRole("button", { name: /Partner.*demo/ }).click();
      await main.getByText("/ping", { exact: true }).waitFor();
      await button("Publish a path").click();
      await main.getByLabel("Base path").fill("partner");
      page.once("dialog", (dialog) => void dialog.accept());
      await button("Publish").click();
      await main.getByText("/api/partner", { exact: true }).waitFor();
      assert.equal((await exchange("/api/partner/echo")).status, 401);

      await main
        .getByRole("link", { name: "Service accounts", exact: true })
        .click();
      await runtime.callAdminRpc(
        "authRolesPut",
        authApi.actions["rpc:Roles.Put"].input.decode({
          expectedRevision: "0",
          title: "Warehouse operators",
          description: "Run work and call the echo route.",
          capabilityIds: ["localhost/http-provider.runtime.v1:operator"],
          assignToNewUsers: false,
          idempotencyKey: newId("idempotencyKey"),
        }),
      );
      await button("Warehouse").click();
      await button("Add roles").click();
      await main
        .getByRole("checkbox", { name: "Warehouse operators", exact: true })
        .check();
      const inherited = main.getByRole("checkbox", {
        name: "Echo",
        exact: true,
      });
      assert(await inherited.isChecked());
      assert(await inherited.isDisabled());
      page.once("dialog", (dialog) => dialog.accept());
      await button("Give 1 role").click();
      const removeRole = main
        .getByRole("listitem")
        .filter({ hasText: "Warehouse operators" })
        .getByRole("button", { name: "Remove", exact: true });
      await removeRole.waitFor();
      const accountScope = () =>
        runtime.callAdminRpc("authHttpKeysScope", {
          serviceAccountId: created.accountId,
        });
      assert.deepEqual(
        (await accountScope()).capabilities.map((c) => c.capabilityId),
        [
          "localhost/http-provider.runtime.v1:echo",
          "localhost/http-provider.runtime.v1:operator",
          "localhost/http-provider.runtime.v1:worker",
        ],
      );
      page.once("dialog", (dialog) => dialog.accept());
      await removeRole.click();
      await removeRole.waitFor({ state: "hidden" });
      assert.equal((await accountScope()).capabilities.length, 0);
      await button("Add roles").click();
      await main.getByRole("searchbox", { name: "Filter roles" }).fill("Echo");
      await main.getByRole("checkbox", { name: "Echo", exact: true }).check();
      page.once("dialog", (dialog) => dialog.accept());
      await button("Give 1 role").click();
      await button("Add roles").waitFor();
      const granted = await accountScope();
      assert.deepEqual(
        granted.capabilities.map((c) => c.capabilityId),
        ["localhost/http-provider.runtime.v1:echo"],
      );
      await button("Service accounts").click();
      await button("API keys for Importer").click();
      await button("New key").click();
      await main.getByLabel("Key name").fill("Echo only");
      const picker = main.getByRole("combobox", { name: "HTTP API" });
      await picker.selectOption("localhost/bridge.Partner@v1");
      await main.getByRole("checkbox", { name: "Work", exact: true }).check();
      await picker.selectOption(alternate.publication.apiId);
      await main.getByRole("checkbox", { name: "Echo", exact: true }).check();
      await main.getByLabel("Routes for Echo").click();
      await main.getByText("POST /echo", { exact: true }).waitFor();
      await button("Selected (1)").click();
      assert.ok(
        await main
          .getByRole("checkbox", { name: "Echo", exact: true })
          .isChecked(),
      );
      await button("Issue key").click();
      await button("I’ve saved it").click();
      const afterIssue = await runtime.callAdminRpc("authHttpKeysList", {
        serviceAccountId,
      });
      const echo = afterIssue.keys.find((k) => k.name === "Echo only");
      assert.deepEqual(
        echo?.apis.map((a) => a.apiId),
        [alternate.publication.apiId],
      );
      assert.deepEqual(
        echo?.approvals.map((a) => a.grants),
        [changed],
      );
      await button("Actions for Import").waitFor();
      // Fail only the API picker query while the administrator has a key open.
      const lock = await holdTableLock(
        runtime.postgresUrl,
        "trellis_platform.http_apis",
      );
      try {
        await main
          .getByRole("button", { name: "New key", exact: true })
          .click();
        await runtime.waitFor(async () =>
          (
            await queryPostgresJson<{ cancelled: boolean }>(
              runtime.postgresUrl,
              `SELECT pg_cancel_backend(pid) AS cancelled FROM pg_locks
              WHERE database=(SELECT oid FROM pg_database WHERE datname=current_database())
                AND relation='trellis_platform.http_apis'::regclass
                AND mode='AccessShareLock' AND NOT granted`,
            )
          ).some((row) => row.cancelled),
        );
        await main.getByText(/couldn’t load key access or APIs/i).waitFor();
      } finally {
        await lock.release();
      }
      await button("Actions for Import").click();
      page.once("dialog", (dialog) => void dialog.accept());
      await button("Revoke key").click();
      await main.getByText("Revoked", { exact: true }).waitFor();
      const revoked = await runtime.callAdminRpc("authHttpKeysList", {
        serviceAccountId,
      });
      assert.equal(
        revoked.keys.find((k) => k.keyId === issued.keyId)?.revoked,
        true,
      );
      await main
        .getByRole("button", { name: "Service accounts", exact: true })
        .click();
      await button("Actions for Warehouse").click();
      page.once("dialog", (dialog) => void dialog.accept());
      await button("Disable account").click();
      await main
        .getByRole("row")
        .filter({ hasText: "Warehouse" })
        .getByText("Disabled")
        .waitFor();
      const list = await cli.run("http", "accounts");
      const account = list.accounts.find(
        (a: { accountId: string }) => a.accountId === created.accountId,
      );
      assert.equal(account.enabled, false);
      await assertNoBrowserErrors(errors);
    } finally {
      await context.close();
    }
  }, browserRuntimeOptions());
});

test("retiring the last API on the final page returns to installed APIs", async () => {
  await withTrellisRuntime(async (runtime) => {
    await runtime.ensureAdmin();
    await runtime.registerService({
      name: "http-provider",
      contract: participants.Provider.participant,
    });
    const names = Array.from(
      { length: 51 },
      (_, i) => "Catalog" + String(i + 1).padStart(2, "0"),
    );
    const { packageEvidence } = await runtime.callAdminRpc(
      "authPackagesResolve",
      {
        root: {
          manifest: `[package]
name = "catalog"
version = "1.0.0"
[sources]
main = "main.trellis"
[dependencies]
fixture = { package = "http-provider", path = "../http-provider" }`,
          files: [
            {
              path: "main.trellis",
              text: `import { runtime } from fixture;
${names
  .map(
    (name) => `http ${name}@v1 {
 title "${name}";
 description "Catalog entry.";
 post "/echo" { rpc runtime.Echo; }
}`,
  )
  .join("\n")}`,
            },
          ],
        },
      },
    );
    assert(packageEvidence);
    for (const name of names) {
      const source = { apiId: `localhost/catalog.${name}@v1`, packageEvidence };
      const { reviewDigest } = await runtime.callAdminRpc(
        "authHttpApisReview",
        source,
      );
      await runtime.callAdminRpc("authHttpApisInstall", {
        ...source,
        reviewDigest,
        idempotencyKey: newId("idempotencyKey"),
      });
    }
    const context = await launchProfile(runtime);
    try {
      const page = await context.newPage();
      await openConsoleAsRuntimeAdmin(page, runtime);
      await page.goto(`${runtime.consoleUrl}/console/admin/http`, {
        waitUntil: "domcontentloaded",
      });
      await waitForConsoleShell(page);
      const main = page.locator("main");
      const button = (name: string | RegExp) =>
        main.getByRole("button", { name });
      await button("Next page").click();
      await button(/Catalog51/).click();
      await button("API actions").click();
      page.once("dialog", (dialog) => void dialog.accept());
      await button("Retire API").click();
      await button(/Catalog01/).waitFor();
      assert.equal(await button(/Catalog51/).count(), 0);
      await button(/Catalog01/).click();
      await main.getByText("/echo", { exact: true }).waitFor();
    } finally {
      await context.close();
    }
  }, browserRuntimeOptions());
});
