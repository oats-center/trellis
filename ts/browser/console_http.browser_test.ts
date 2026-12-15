import assert from "node:assert/strict";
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

test("the Console disables the same service account created by the HTTP CLI", async () => {
  await withTrellisRuntime(async (runtime) => {
    await runtime.ensureAdmin();
    const context = await launchProfile(runtime);
    try {
      const cli = await loginCliAsAdministrator(
        runtime,
        await context.newPage(),
      );
      const created = await cli.run("http", "create-account", "Warehouse");
      const page = await context.newPage();
      const errors = await captureBrowserErrors(page);
      await openConsoleAsRuntimeAdmin(page, runtime);
      await page.goto(`${runtime.consoleUrl}/console/admin/http`, {
        waitUntil: "domcontentloaded",
      });
      await waitForConsoleShell(page);
      const main = page.locator("main");
      await main
        .getByRole("button", { name: "Service accounts", exact: true })
        .click();
      await main.getByText("Warehouse · Enabled").click();
      page.once("dialog", (dialog) => void dialog.accept());
      await main.getByRole("button", { name: "Disable", exact: true }).click();
      await main.getByText("Warehouse · Disabled").waitFor();
      const list = await cli.run("http", "accounts");
      assert.equal(list.accounts[0].accountId, created.accountId);
      assert.equal(list.accounts[0].enabled, false);
      await assertNoBrowserErrors(errors);
    } finally {
      await context.close();
    }
  }, browserRuntimeOptions());
});
