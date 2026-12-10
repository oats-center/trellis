import assert from "node:assert/strict";
import { test } from "node:test";

import { withTrellisRuntime } from "../integration/_support/runtime.ts";
import {
  BROWSER_ADMIN,
  browserRuntimeOptions,
  launchProfile,
  openConsole,
} from "./browser_test_support.ts";

test("Console creates a workspace tenant, isolates roles via the top-bar workspace switcher, and disables/enables the cell", async () => {
  await withTrellisRuntime(async (runtime) => {
    const context = await launchProfile(runtime);
    try {
      const page = await context.newPage();
      await openConsole(page, runtime, BROWSER_ADMIN);

      // 1. Open /console/admin/tenants and create `krishi-dev` with quotas.
      await page.goto(`${runtime.consoleUrl}/console/admin/tenants`);
      await page.getByRole("row").filter({ hasText: "default" }).waitFor();
      await page
        .getByRole("button", { name: "New tenant", exact: true })
        .click();
      await page.getByLabel("Tenant ID").fill("krishi-dev");
      await page.getByLabel("Display name").fill("Krishi Dev");
      await page.getByLabel("Description").fill("Staging workspace");
      await page.getByLabel("Max storage", { exact: true }).fill("64");
      await page
        .getByRole("button", { name: "Create tenant", exact: true })
        .click();

      const devRow = page.getByRole("row").filter({ hasText: "krishi-dev" });
      await devRow.waitFor();
      await devRow.getByText("Active", { exact: true }).waitFor();
      await devRow.getByText("Staging workspace", { exact: true }).waitFor();

      // 2. Top-bar workspace switcher appears and switches to `krishi-dev`.
      const switcher = page.getByTestId("tenant-switcher").locator("select");
      await switcher.waitFor();
      await switcher.selectOption("krishi-dev");

      // 3. Create a role while scoped to `krishi-dev` and verify it is isolated from `default`.
      await page.goto(`${runtime.consoleUrl}/console/admin/roles/new`);
      await page
        .getByLabel("Title", { exact: true })
        .fill("Krishi Dev Operator");
      const authGroup = page.getByRole("group", { name: "Auth", exact: true });
      await authGroup.getByRole("checkbox", { name: /^Your account/ }).check();
      await page
        .getByRole("button", { name: "Save role", exact: true })
        .click();
      await page.getByText("Krishi Dev Operator", { exact: true }).waitFor();

      // Switch back to `default` -> `Krishi Dev Operator` must not appear in `default`.
      await switcher.selectOption("default");
      await page.getByRole("heading", { name: "Roles", exact: true }).waitFor();
      // Wait for roles table to settle after tenant switch remount.
      await page.waitForTimeout(500);
      assert.equal(
        await page.getByText("Krishi Dev Operator", { exact: true }).count(),
        0,
        "role created in krishi-dev must not appear in default workspace",
      );

      // Switch back to `krishi-dev` -> `Krishi Dev Operator` reappears.
      await switcher.selectOption("krishi-dev");
      await page.getByText("Krishi Dev Operator", { exact: true }).waitFor();

      // 4. Disable `krishi-dev` and verify state updates, then re-enable.
      await page.goto(`${runtime.consoleUrl}/console/admin/tenants`);
      await devRow
        .getByRole("button", { name: "Disable", exact: true })
        .click();
      const modal = page.getByRole("dialog");
      await modal.waitFor();
      await modal.getByRole("textbox").fill("krishi-dev");
      await modal
        .getByRole("button", { name: "Disable tenant", exact: true })
        .click();
      await devRow.getByText("Disabled", { exact: true }).waitFor();

      await devRow.getByRole("button", { name: "Enable", exact: true }).click();
      await devRow.getByText("Active", { exact: true }).waitFor();
    } finally {
      await context.close();
    }
  }, browserRuntimeOptions());
});
