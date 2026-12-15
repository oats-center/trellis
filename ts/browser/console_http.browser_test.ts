import assert from "node:assert/strict";
import { readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { participants } from "../../integration/fixtures/http-provider/packages/http-provider/index.js";
import { publish } from "../integration/_support/http_bridge.ts";
import { holdTableLock } from "../integration/_support/postgres.ts";
import { queryPostgresJson } from "../packages/trellis-testkit/src/postgres.ts";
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
      const { serviceAccountId, issued } = await publish(
        runtime,
        "http-provider",
      );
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
      const owner = main.getByRole("combobox", { name: "Key owner" });
      await owner.selectOption({ label: "Importer" });
      await main.getByText("Import · Active").waitFor();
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
        await main
          .getByText(/couldn’t load key permissions or APIs/i)
          .waitFor();
      } finally {
        await lock.release();
      }
      await main.getByText("Import · Active").click();
      page.once("dialog", (dialog) => void dialog.accept());
      await main.getByRole("button", { name: "Revoke", exact: true }).click();
      await main.getByText("Import · Revoked").waitFor();
      const revoked = await runtime.callAdminRpc("authHttpKeysList", {
        serviceAccountId,
      });
      assert.equal(revoked.keys[0].revoked, true);
      await main
        .getByRole("button", { name: "Service accounts", exact: true })
        .click();
      await main.getByText("Warehouse · Enabled").click();
      page.once("dialog", (dialog) => void dialog.accept());
      await main.getByRole("button", { name: "Disable", exact: true }).click();
      await main.getByText("Warehouse · Disabled").waitFor();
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
