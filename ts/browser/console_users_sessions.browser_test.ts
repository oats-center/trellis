// Console user and session journeys. Real runtime, real generated client.

import assert from "node:assert/strict";
import { test } from "node:test";
import { writeFile } from "node:fs/promises";
import { join } from "node:path";
import { chromium } from "playwright";
import { browserTrustEnvironment } from "../packages/trellis-testkit/src/tls_trust.ts";
import { ulid } from "ulid";
import { codecs } from "@oatscenter/trellis/generated";
import { API as authApi } from "../packages/trellis/internal_sdk/generated/apis/auth/mod.js";

import { participants } from "../../integration/fixtures/runtime/packages/runtime-trellis/index.js";
import { participants as removed } from "../../integration/fixtures/runtime-removed/packages/runtime-trellis/index.js";
import { types } from "../packages/trellis-testkit/trellis/index.js";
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
  wireNatsGate,
} from "./console_test_support.ts";
import { newId } from "@oatscenter/trellis";

test("an empty later page of users still offers the previous page", async () => {
  await withTrellisRuntime(async (runtime) => {
    await runtime.ensureAdmin();
    const suffix = ulid().toLowerCase();
    // One more than a page, so the list has a second page.
    for (let index = 0; index < 51; index++)
      await runtime.callAdminRpc("authUsersCreate", {
        idempotencyKey: newId("idempotencyKey"),
        displayName: `Paged ${index} ${suffix}`,
        username: `paged-${index}-${suffix}`,
      });

    const context = await launchProfile(runtime);
    try {
      const page = await context.newPage();
      await openConsoleAsRuntimeAdmin(page, runtime);
      await page.goto(`${runtime.consoleUrl}/console/admin/users`, {
        waitUntil: "domcontentloaded",
      });
      await waitForConsoleShell(page);
      const rows = page.locator(".users-row");
      await runtime.waitFor(async () => (await rows.count()) === 50, {
        timeoutMs: 30_000,
      });
      await page.getByRole("button", { name: "Next page" }).click();
      await runtime.waitFor(async () => (await rows.count()) < 50, {
        timeoutMs: 30_000,
      });

      // Every user is active, so this page shows nothing when filtered.
      await page
        .getByLabel("Filter by status")
        .selectOption({ label: "Inactive" });
      await page
        .getByText("No users found")
        .waitFor({ state: "visible", timeout: 30_000 });
      const previous = page.getByRole("button", { name: "Previous page" });
      await previous.waitFor({ state: "visible", timeout: 5_000 });
      assert.equal(await previous.isEnabled(), true);
      await previous.click();
      await page
        .getByLabel("Filter by status")
        .selectOption({ label: "All statuses" });
      await runtime.waitFor(async () => (await rows.count()) === 50, {
        timeoutMs: 30_000,
      });
    } finally {
      await context.close();
    }
  }, browserRuntimeOptions());
});

test("a late reply to an earlier user search does not replace newer results", async () => {
  await withTrellisRuntime(async (runtime) => {
    await runtime.ensureAdmin();
    const suffix = ulid().toLowerCase();
    for (const name of ["alpha", "beta"])
      await runtime.callAdminRpc("authUsersCreate", {
        idempotencyKey: newId("idempotencyKey"),
        displayName: `Search ${name} ${suffix}`,
        username: `search-${name}-${suffix}`,
      });

    const context = await launchProfile(runtime);
    try {
      const page = await context.newPage();
      const wired = await wireNatsGate(page);
      try {
        await openConsoleAsRuntimeAdmin(page, runtime);
        await page.goto(`${runtime.consoleUrl}/console/admin/users`, {
          waitUntil: "domcontentloaded",
        });
        await waitForConsoleShell(page);
        const rows = page.locator(".users-row");
        await rows.first().waitFor({ state: "visible", timeout: 30_000 });
        const search = page.getByLabel("Search users");

        const held = wired.gate.armNextReply(
          authApi.actions["rpc:Users.List"].subject,
        );
        await search.fill(`search-alpha-${suffix}`);
        await search.press("Enter");
        await held;
        await wired.gate.waitHeld();
        await search.fill(`search-beta-${suffix}`);
        await search.press("Enter");
        // The first page lists both users; wait for the newer search's own
        // result, which narrows the list to one row.
        await runtime.waitFor(
          async () =>
            (await rows.count()) === 1 &&
            (await rows
              .filter({ hasText: `Search beta ${suffix}` })
              .count()) === 1,
          { timeoutMs: 30_000 },
        );

        // The earlier search's reply now arrives after the newer one and must
        // not replace the newer results.
        wired.releaseToPage();
        const stale = await rows
          .filter({ hasText: `Search alpha ${suffix}` })
          .waitFor({ state: "visible", timeout: 3_000 })
          .then(
            () => true,
            () => false,
          );
        assert.equal(stale, false, "the stale search results were shown");
        assert.equal(await rows.count(), 1);
        await rows
          .filter({ hasText: `Search beta ${suffix}` })
          .waitFor({ state: "visible" });
      } finally {
        wired.gate.dispose();
      }
    } finally {
      await context.close();
    }
  }, browserRuntimeOptions());
});

test("B25 users list renders and exact edit reloads on query change", async () => {
  await withTrellisRuntime(async (runtime) => {
    await runtime.ensureAdmin();
    await runtime.callAdminRpc(
      "authRolesPut",
      authApi.actions["rpc:Roles.Put"].input.decode({
        expectedRevision: "0",
        title: "Directory readers",
        description:
          "Look up people in the directory without changing their accounts.",
        capabilityIds: ["trellis.auth.v1:directoryReader"],
        assignToNewUsers: false,
        idempotencyKey: newId("idempotencyKey"),
      }),
    );
    const username = `ct-b25-${ulid()}`.toLowerCase();
    const otherUsername = `ct-b25-other-${ulid()}`.toLowerCase();
    const created = await runtime.callAdminRpc("authUsersCreate", {
      email: "ct-b25@example.com",
      idempotencyKey: newId("idempotencyKey"),
      image: null,
      displayName: "Console B25",
      username,
    });
    const userId = created.user.principalId;
    assert.ok(userId);
    const other = await runtime.callAdminRpc("authUsersCreate", {
      email: "ct-b25-other@example.com",
      idempotencyKey: newId("idempotencyKey"),
      image: null,
      displayName: "Console B25 Other",
      username: otherUsername,
    });

    const context = await launchProfile(runtime);
    try {
      const page = await context.newPage();
      const errors = await captureBrowserErrors(page);
      await openConsoleAsRuntimeAdmin(page, runtime);

      await page.goto(`${runtime.consoleUrl}/console/admin/users`, {
        waitUntil: "domcontentloaded",
      });
      await waitForConsoleShell(page);
      await page.getByRole("heading", { name: "Users", exact: true }).waitFor({
        state: "visible",
        timeout: 30_000,
      });

      await page.goto(
        `${runtime.consoleUrl}/console/admin/users/edit?userId=${userId}`,
        { waitUntil: "domcontentloaded" },
      );
      await waitForConsoleShell(page);
      await page
        .getByRole("heading", {
          name: username,
          exact: true,
          level: 1,
        })
        .waitFor({
          state: "visible",
          timeout: 30_000,
        });
      await page.evaluate((id) => {
        const link = document.createElement("a");
        link.href = `/console/admin/users/edit?userId=${encodeURIComponent(
          id,
        )}`;
        (document.querySelector("main") ?? document.body).append(link);
        link.click();
      }, other.user.principalId);
      await page
        .getByRole("heading", {
          name: otherUsername,
          exact: true,
          level: 1,
        })
        .waitFor({
          state: "visible",
          timeout: 30_000,
        });
      await page
        .getByLabel("Display name", { exact: true })
        .fill("Updated B25 Other");
      await page
        .getByRole("button", { name: "Save profile", exact: true })
        .click();
      await page.getByText("Profile updated.", { exact: true }).waitFor({
        state: "visible",
        timeout: 30_000,
      });
      await page
        .getByRole("tab", { name: "Roles & Access", exact: true })
        .click();
      // Every user has their own account without being given it, so its
      // role shows as held.
      const auth = page.getByRole("group", { name: "Auth", exact: true });
      const account = auth.getByRole("checkbox", { name: /^Your account/ });
      await page
        .getByRole("button", { name: "Add roles", exact: true })
        .click();
      await account.waitFor();
      assert.ok(await account.isChecked());
      assert.ok(await account.isDisabled());
      await page.getByRole("button", { name: "Cancel", exact: true }).click();
      await page
        .getByRole("button", { name: "Add roles", exact: true })
        .click();
      const search = page.getByRole("searchbox", { name: "Filter roles" });
      await search.fill("Directory reader");
      const reader = page.getByRole("checkbox", {
        name: "Directory readers",
        exact: true,
      });
      await page.getByLabel("Roles in Directory readers").click();
      await page
        .getByRole("listitem")
        .filter({ hasText: "Auth · Directory reader" })
        .waitFor();
      await reader.check();
      await search.fill("Administrator");
      await reader.waitFor({ state: "hidden" });
      const administrator = page.getByRole("checkbox", {
        name: "Administrator",
        exact: true,
      });
      await administrator.check();
      await page
        .getByRole("button", { name: "Selected (2)", exact: true })
        .click();
      assert.ok(await reader.isChecked());
      assert.ok(await administrator.isChecked());
      page.once("dialog", (dialog) => dialog.accept());
      await page
        .getByRole("button", { name: "Give 2 roles", exact: true })
        .click();
      for (const title of ["Directory readers", "Administrator"])
        await page
          .getByRole("listitem")
          .filter({ hasText: title })
          .getByRole("button", { name: "Remove", exact: true })
          .waitFor();
      await page.goto(
        `${runtime.consoleUrl}/console/admin/users/edit?userId=${userId}`,
        {
          waitUntil: "domcontentloaded",
        },
      );
      await waitForConsoleShell(page);
      await page
        .getByRole("heading", {
          name: username,
          exact: true,
          level: 1,
        })
        .waitFor({
          state: "visible",
          timeout: 30_000,
        });
      assert.deepEqual(
        await page.getByLabel("Display name", { exact: true }).inputValue(),
        "Console B25",
      );
      await page.goto(
        `${runtime.consoleUrl}/console/admin/users/edit?userId=${other.user.principalId}`,
        {
          waitUntil: "domcontentloaded",
        },
      );
      await waitForConsoleShell(page);
      await page
        .getByRole("heading", {
          name: otherUsername,
          exact: true,
          level: 1,
        })
        .waitFor({ state: "visible" });
      assert.deepEqual(
        await page.getByLabel("Display name", { exact: true }).inputValue(),
        "Updated B25 Other",
      );
      await assertNoBrowserErrors(errors);
    } finally {
      await context.close();
    }
  }, browserRuntimeOptions());
});

test("B27 a disabled user stays disabled after a metadata edit", async () => {
  await withTrellisRuntime(async (runtime) => {
    await runtime.ensureAdmin();
    const username = `ct-b27-${ulid()}`.toLowerCase();
    const created = await runtime.callAdminRpc("authUsersCreate", {
      email: "ct-b27@example.com",
      idempotencyKey: newId("idempotencyKey"),
      image: null,
      displayName: "Console B27",
      username,
    });
    const userId = created.user.principalId;

    const context = await launchProfile(runtime);
    try {
      const page = await context.newPage();
      await openConsoleAsRuntimeAdmin(page, runtime);
      await page.goto(
        `${runtime.consoleUrl}/console/admin/users/edit?userId=${userId}`,
        { waitUntil: "domcontentloaded" },
      );
      await waitForConsoleShell(page);
      const main = page.locator("main");
      await main.getByRole("checkbox", { name: /^Enabled/ }).uncheck();
      await main
        .getByRole("button", { name: "Save profile", exact: true })
        .click();
      await page.getByText("Profile updated.", { exact: true }).waitFor({
        state: "visible",
      });
      await page.reload({ waitUntil: "domcontentloaded" });
      await main
        .getByRole("heading", { name: username, exact: true, level: 1 })
        .waitFor();
      assert.equal(
        await main.getByRole("checkbox", { name: /^Enabled/ }).isChecked(),
        false,
      );
      await main
        .getByLabel("Display name", { exact: true })
        .fill("Console B27 edited");
      await main
        .getByRole("button", { name: "Save profile", exact: true })
        .click();
      await page.getByText("Profile updated.", { exact: true }).waitFor({
        state: "visible",
        timeout: 30_000,
      });
      await page.reload({ waitUntil: "domcontentloaded" });
      await waitForConsoleShell(page);
      await main
        .getByRole("heading", {
          name: username,
          exact: true,
          level: 1,
        })
        .waitFor({
          state: "visible",
          timeout: 30_000,
        });
      assert.deepEqual(
        await main.getByLabel("Display name", { exact: true }).inputValue(),
        "Console B27 edited",
      );
      assert.deepEqual(
        await main.getByRole("checkbox", { name: /^Enabled/ }).isChecked(),
        false,
      );
    } finally {
      await context.close();
    }
  }, browserRuntimeOptions());
});

test("an expired role shows when it ended, and Renew gives its access back", async () => {
  await withTrellisRuntime(async (runtime) => {
    await runtime.ensureAdmin();
    const username = `ct-renew-${ulid()}`.toLowerCase();
    const created = await runtime.callAdminRpc("authUsersCreate", {
      email: "ct-renew@example.com",
      idempotencyKey: newId("idempotencyKey"),
      image: null,
      displayName: "Console renew",
      username,
    });
    const userId = created.user.principalId;
    const capability = "trellis.auth.v1:directoryReader";
    const { role } = await runtime.callAdminRpc(
      "authRolesPut",
      authApi.actions["rpc:Roles.Put"].input.decode({
        expectedRevision: "0",
        title: `Renewed readers ${ulid()}`,
        description: "",
        capabilityIds: [capability],
        assignToNewUsers: false,
        idempotencyKey: newId("idempotencyKey"),
      }),
    );
    // The role lasts a moment, then gives nothing.
    const endsAt = new Date(Date.now() + 2_000);
    await runtime.callAdminRpc(
      "authRoleAssignmentsAssign",
      authApi.actions["rpc:RoleAssignments.Assign"].input.decode({
        principalId: userId,
        roleId: role.roleId,
        expiresAt: endsAt.toISOString(),
        expectedRevision: "0",
        idempotencyKey: newId("idempotencyKey"),
      }),
    );
    const holds = async () =>
      (
        await runtime.callAdminRpc(
          "authPrincipalsEffectiveAccess",
          authApi.actions["rpc:Principals.EffectiveAccess"].input.decode({
            principalId: userId,
          }),
        )
      ).capabilities.some(
        (item) => item.definition.identity.capabilityId === capability,
      );
    await runtime.waitFor(async () => ((await holds()) ? undefined : true));

    const context = await launchProfile(runtime);
    try {
      const page = await context.newPage();
      await openConsoleAsRuntimeAdmin(page, runtime);
      await page.goto(
        `${runtime.consoleUrl}/console/admin/users/edit?userId=${userId}`,
        { waitUntil: "domcontentloaded" },
      );
      await waitForConsoleShell(page);
      const main = page.locator("main");
      await main
        .getByRole("tab", { name: "Roles & Access", exact: true })
        .click();
      const row = main.getByRole("listitem").filter({ hasText: role.title });
      await row.getByText(/· ended\s/).waitFor({ timeout: 30_000 });
      page.once("dialog", (dialog) => void dialog.accept());
      await row.getByRole("button", { name: "Renew", exact: true }).click();
      // Renewed with no end, the row shows the role as held.
      await row
        .filter({
          hasNot: page.getByRole("button", { name: "Renew", exact: true }),
        })
        .getByRole("button", { name: "Remove", exact: true })
        .waitFor({ timeout: 30_000 });
      assert.equal(await row.getByText(/· (ended|until)\s/).count(), 0);
      assert.equal(await holds(), true);
      // Removal must use the renewed assignment's revision, not its initial one.
      page.once("dialog", (dialog) => void dialog.accept());
      await row.getByRole("button", { name: "Remove", exact: true }).click();
      await runtime.waitFor(async () => ((await holds()) ? undefined : true));
    } finally {
      await context.close();
    }
  }, browserRuntimeOptions());
});

test("a role batch that partly fails finishes after Refresh without regranting", async () => {
  await withTrellisRuntime(async (runtime) => {
    await runtime.ensureAdmin();
    const username = `ct-batch-${ulid()}`.toLowerCase();
    const created = await runtime.callAdminRpc("authUsersCreate", {
      email: "ct-batch@example.com",
      idempotencyKey: newId("idempotencyKey"),
      image: null,
      displayName: "Console batch",
      username,
    });
    const userId = created.user.principalId;

    const context = await launchProfile(runtime);
    try {
      const page = await context.newPage();
      await openConsoleAsRuntimeAdmin(page, runtime);
      await page.goto(
        `${runtime.consoleUrl}/console/admin/users/edit?userId=${userId}`,
        { waitUntil: "domcontentloaded" },
      );
      await waitForConsoleShell(page);
      const main = page.locator("main");
      await main
        .getByRole("heading", { name: username, exact: true, level: 1 })
        .waitFor({ state: "visible", timeout: 30_000 });
      await main
        .getByRole("tab", { name: "Roles & Access", exact: true })
        .click();
      await main
        .getByRole("button", { name: "Add roles", exact: true })
        .click();
      await main.getByRole("checkbox", { name: /^Monitor health/ }).check();
      await main.getByRole("checkbox", { name: /^Operate jobs/ }).check();
      // Another administrator gives one of them first, so this batch can only
      // partly succeed.
      await runtime.callAdminRpc("authCapabilityGrantsGrant", {
        principalId: userId,
        capabilityId: "trellis.jobs.v1:operator",
        expectedRevision: 0n,
        idempotencyKey: newId("idempotencyKey"),
      });
      page.once("dialog", (dialog) => dialog.accept());
      await main
        .getByRole("button", { name: "Give 2 roles", exact: true })
        .click();
      const notice = main.locator(".alert-error, [role=alert]");
      await notice.first().waitFor({ state: "visible", timeout: 30_000 });

      const refresh = main.getByRole("button", {
        name: "Refresh",
        exact: true,
      });
      await refresh.click();
      // The form stays mounted while the access list is refreshed.
      await refresh.and(page.locator(":enabled")).waitFor();
      const give = main.getByRole("button", {
        name: /^Give \d* ?roles?$/,
      });
      await give.waitFor({ state: "visible", timeout: 30_000 });
      if (await give.isEnabled()) {
        page.once("dialog", (dialog) => dialog.accept());
        await give.click();
      }
      const granted = async () =>
        (
          await runtime.callAdminRpc("authCapabilityGrantsList", {
            principalId: userId,
          })
        ).items
          .map((grant) => grant.capability.capabilityId)
          .sort();
      assert.deepEqual(
        await runtime.waitFor(async () => {
          const ids = await granted();
          return ids.length === 2 ? ids : undefined;
        }),
        ["trellis.health.v1:monitor", "trellis.jobs.v1:operator"],
      );
      // Nothing it already gave is offered again, and nothing failed.
      await runtime.waitFor(async () =>
        !(await give.isVisible()) || !(await give.isEnabled())
          ? true
          : undefined,
      );
      assert.equal(await notice.count(), 0);
      // Remove just the direct grant made here, keeping the other admin's grant.
      const monitor = main.getByRole("listitem").filter({
        hasText: "Monitor health",
      });
      page.once("dialog", (dialog) => void dialog.accept());
      await monitor
        .getByRole("button", { name: "Remove", exact: true })
        .click();
      assert.deepEqual(
        await runtime.waitFor(async () => {
          const ids = await granted();
          return ids.length === 1 ? ids : undefined;
        }),
        ["trellis.jobs.v1:operator"],
      );
    } finally {
      await context.close();
    }
  }, browserRuntimeOptions());
});

test("an API role whose earlier version the user held is still given after Refresh", async () => {
  await withTrellisRuntime(async (runtime) => {
    await runtime.ensureAdmin();
    const username = `ct-again-${ulid()}`.toLowerCase();
    const created = await runtime.callAdminRpc("authUsersCreate", {
      email: "ct-again@example.com",
      idempotencyKey: newId("idempotencyKey"),
      image: null,
      displayName: "Console again",
      username,
    });
    const userId = created.user.principalId;
    // The user holds Sample observer, which the API then drops and brings
    // back: the grant they kept is for a version that no longer exists.
    const alpha = "localhost/runtime-trellis.events.v1:sampleObserver";
    await runtime.contracts.install({
      contract: participants.EventService.participant,
    });
    await runtime.callAdminRpc("authCapabilityGrantsGrant", {
      principalId: userId,
      capabilityId: alpha,
      expectedRevision: 0n,
      idempotencyKey: newId("idempotencyKey"),
    });
    for (const contract of [
      removed.EventService.participant,
      participants.EventService.participant,
    ]) {
      const { review } = await runtime.callAdminRpc("authApisReview", {
        apiId: "localhost/runtime-trellis.events@v1",
        packageEvidence: types.AuthPackageEvidenceCodec.decode(
          contract.packageEvidence,
        ),
      });
      await runtime.callAdminRpc("authApisForceReplace", {
        reviewId: review.reviewId,
        canonicalDigest: review.canonicalDigest,
        expectedGeneration: review.currentGeneration ?? 0n,
        expectedAcceptedRevision: review.currentAcceptedRevision ?? 0n,
        acknowledgeBreakage: true,
        acknowledgeConsentImpact: true,
        roleEdits: [],
        mappingEdits: [],
        idempotencyKey: newId("idempotencyKey"),
      });
    }
    const current = (
      await runtime.callAdminRpc("authCapabilitiesList", {
        apiId: "localhost/runtime-trellis.events@v1",
      })
    ).items.find((item) => item.identity.capabilityId === alpha)?.identity;
    assert(current, "the API brought Sample observer back");

    const context = await launchProfile(runtime);
    try {
      const page = await context.newPage();
      await openConsoleAsRuntimeAdmin(page, runtime);
      await page.goto(
        `${runtime.consoleUrl}/console/admin/users/edit?userId=${userId}`,
        { waitUntil: "domcontentloaded" },
      );
      await waitForConsoleShell(page);
      const main = page.locator("main");
      await main
        .getByRole("heading", { name: username, exact: true, level: 1 })
        .waitFor({ state: "visible", timeout: 30_000 });
      await main
        .getByRole("tab", { name: "Roles & Access", exact: true })
        .click();
      await main
        .getByRole("button", { name: "Add roles", exact: true })
        .click();
      await main.getByRole("checkbox", { name: /^Monitor health/ }).check();
      await main.getByRole("checkbox", { name: /^Sample observer/ }).check();
      // Another administrator gives the first one meanwhile, so the batch
      // stops before Sample observer.
      await runtime.callAdminRpc("authCapabilityGrantsGrant", {
        principalId: userId,
        capabilityId: "trellis.health.v1:monitor",
        expectedRevision: 0n,
        idempotencyKey: newId("idempotencyKey"),
      });
      page.once("dialog", (dialog) => dialog.accept());
      await main
        .getByRole("button", { name: "Give 2 roles", exact: true })
        .click();
      await main
        .locator(".alert-error, [role=alert]")
        .first()
        .waitFor({ state: "visible", timeout: 30_000 });

      await main.getByRole("button", { name: "Refresh", exact: true }).click();
      page.once("dialog", (dialog) => dialog.accept());
      await main
        .getByRole("button", { name: "Give 1 role", exact: true })
        .click();
      await runtime.waitFor(async () =>
        (
          await runtime.callAdminRpc("authCapabilityGrantsList", {
            principalId: userId,
          })
        ).items.some(
          (grant) =>
            grant.capability.capabilityId === alpha &&
            grant.capability.identityGeneration === current.identityGeneration,
        )
          ? true
          : undefined,
      );
    } finally {
      await context.close();
    }
  }, browserRuntimeOptions());
});

test("B28 user creation rotates the one-time setup receipt", async () => {
  await withTrellisRuntime(async (runtime) => {
    const context = await launchProfile(runtime);
    try {
      const page = await context.newPage();
      const errors = await captureBrowserErrors(page);
      await openConsoleAsRuntimeAdmin(page, runtime);
      await page.goto(`${runtime.consoleUrl}/console/admin/users/new`, {
        waitUntil: "domcontentloaded",
      });
      await waitForConsoleShell(page);

      const main = page.locator("main");
      const username = `ct-b28-${ulid()}`.toLowerCase();
      await main.getByRole("textbox").nth(0).fill(username);
      await main.getByRole("textbox").nth(1).fill("Console B28");
      await main.getByRole("button", { name: "Create user" }).click();

      // The account is reported as created, independent of the setup step.
      await page.getByText("Account created").first().waitFor({
        state: "visible",
        timeout: 30_000,
      });
      // This administrator is permitted the setup step, so the terminal state
      // is the ready receipt. Wait for that actual condition rather than
      // counting headings while the separate setup request is still running.
      await page.getByText("Password setup link").first().waitFor({
        state: "visible",
        timeout: 30_000,
      });
      assert.deepEqual(
        await page
          .getByRole("button", { name: "Create user", exact: true })
          .count(),
        0,
        "the account was created, so the create form must not be re-offered",
      );
      const firstId = await main
        .locator(".trellis-identifier")
        .first()
        .innerText();
      const firstUrl = await page
        .getByLabel("Password setup link")
        .inputValue();
      await page.getByRole("button", { name: "Create another user" }).click();
      assert.deepEqual(await page.getByLabel("Password setup link").count(), 0);
      const secondUsername = `ct-b28-next-${ulid()}`.toLowerCase();
      await main.getByRole("textbox").nth(0).fill(secondUsername);
      await main.getByRole("textbox").nth(1).fill("Console B28 Next");
      await main.getByRole("button", { name: "Create user" }).click();
      await page.getByText("Account created").first().waitFor({
        state: "visible",
        timeout: 30_000,
      });
      await page.getByText("Password setup link").first().waitFor({
        state: "visible",
        timeout: 30_000,
      });
      const secondId = await main
        .locator(".trellis-identifier")
        .first()
        .innerText();
      assert.deepEqual(secondId !== firstId, true);
      assert.deepEqual(
        (await page.getByLabel("Password setup link").inputValue()) ===
          firstUrl,
        false,
      );
      await main.getByRole("link", { name: "Roles & Access" }).click();
      await main
        .getByRole("heading", { name: secondUsername, exact: true })
        .waitFor();
      await main
        .getByRole("button", { name: "Add roles", exact: true })
        .click();
      await main
        .getByRole("checkbox", { name: "Administrator", exact: true })
        .waitFor();
      await page.goto(`${runtime.consoleUrl}/console/admin/users`, {
        waitUntil: "domcontentloaded",
      });
      await waitForConsoleShell(page);
      await page.getByLabel("Search users").fill(username);
      await page.getByLabel("Search users").press("Enter");
      await page.getByRole("cell", { name: username, exact: true }).waitFor({
        state: "visible",
        timeout: 30_000,
      });
      await assertNoBrowserErrors(errors);
    } finally {
      await context.close();
    }
  }, browserRuntimeOptions());
});

test("a password reset receipt clears its token when closed", async () => {
  await withTrellisRuntime(async (runtime) => {
    const created = await runtime.callAdminRpc("authUsersCreate", {
      idempotencyKey: newId("idempotencyKey"),
      displayName: "Console N07",
      username: `ct-n07-${ulid()}`,
    });
    const context = await launchProfile(runtime);
    try {
      const page = await context.newPage();
      await openConsoleAsRuntimeAdmin(page, runtime);
      await page.goto(`${runtime.consoleUrl}/console/admin/users`, {
        waitUntil: "domcontentloaded",
      });
      await waitForConsoleShell(page);
      assert(created.user.account);
      await page.getByLabel("Search users").fill(created.user.account.username);
      await page.getByLabel("Search users").press("Enter");
      const row = page.locator(".users-row", {
        hasText: created.user.account.username,
      });
      await row.waitFor({ state: "visible", timeout: 30_000 });
      await row.getByRole("button", { name: "Actions" }).click();
      await row.getByRole("button", { name: "Reset password" }).click();
      await page.getByLabel("Password reset link", { exact: true }).waitFor({
        state: "visible",
        timeout: 30_000,
      });
      const url = await page
        .getByLabel("Password reset link", { exact: true })
        .inputValue();
      assert.deepEqual(url.length > 0, true);
      await page
        .getByRole("button", {
          name: "Close password reset link dialog",
        })
        .click();
      await page.getByLabel("Password reset link", { exact: true }).waitFor({
        state: "detached",
      });
    } finally {
      await context.close();
    }
  }, browserRuntimeOptions());
});

// A refused save rereads the user. The draft stays as typed, the display
// name someone else saved meanwhile shows beside it, and nothing is saved
// until the operator chooses. This catches a second Save that overwrites the
// other change because the reread moved the draft onto its revision.
test("N09 a stale user edit shows the concurrent update beside it and saves only what the operator chose", async () => {
  await withTrellisRuntime(async (runtime) => {
    const username = `ct-n09-${ulid()}`.toLowerCase();
    const created = await runtime.callAdminRpc("authUsersCreate", {
      idempotencyKey: newId("idempotencyKey"),
      displayName: "Original name",
      username,
    });
    const userId = created.user.principalId;
    const savedName = async () =>
      (await runtime.callAdminRpc("authUsersGet", { userId })).user.displayName;
    const context = await launchProfile(runtime);
    try {
      const page = await context.newPage();
      await openConsoleAsRuntimeAdmin(page, runtime);
      await page.goto(
        `${runtime.consoleUrl}/console/admin/users/edit?userId=${userId}`,
        { waitUntil: "domcontentloaded" },
      );
      await waitForConsoleShell(page);
      const name = page.getByLabel("Display name", { exact: true });
      await name.fill("Operator draft");

      const secondPage = await context.newPage();
      await secondPage.goto(
        `${runtime.consoleUrl}/console/admin/users/edit?userId=${userId}`,
        { waitUntil: "domcontentloaded" },
      );
      await waitForConsoleShell(secondPage);
      await secondPage
        .getByLabel("Display name", { exact: true })
        .fill("Concurrent edit");
      await secondPage
        .getByRole("button", { name: "Save profile", exact: true })
        .click();
      await secondPage
        .getByText("Profile updated.", { exact: true })
        .waitFor({ state: "visible", timeout: 30_000 });

      const save = page.getByRole("button", {
        name: "Save profile",
        exact: true,
      });
      await save.click();
      const conflicts = page.getByRole("group", {
        name: "Changed while you were editing",
      });
      const conflict = conflicts.getByRole("listitem", {
        name: "Display name changed meanwhile",
      });
      await conflict.waitFor({ state: "visible", timeout: 30_000 });
      assert.equal(
        await conflict.locator('[data-draft="mine"]').innerText(),
        "Operator draft",
      );
      assert.equal(
        await conflict.locator('[data-draft="saved"]').innerText(),
        "Concurrent edit",
      );
      assert.equal(await name.inputValue(), "Operator draft");
      assert.equal(await save.isDisabled(), true);
      assert.equal(await savedName(), "Concurrent edit");

      // Taking the saved name leaves nothing to save.
      await conflict
        .getByRole("button", { name: "Use saved for Display name" })
        .click();
      await conflicts.waitFor({ state: "hidden" });
      assert.equal(await name.inputValue(), "Concurrent edit");
      assert.equal(await save.isDisabled(), true);
      await name.fill("Operator draft");
      await save.click();
      await page
        .getByText("Profile updated.", { exact: true })
        .waitFor({ state: "visible", timeout: 30_000 });
      assert.equal(await savedName(), "Operator draft");
    } finally {
      await context.close();
    }
  }, browserRuntimeOptions());
});

// The sign-ins panel rereads the account after a link and after a refused
// change, and a refused delete rereads it too. Each reread happened while the
// operator had unsaved profile edits that someone else's change raced. This
// catches a reread that moves the typed display name onto the newer revision,
// so Save silently overwrites the other administrator's name, and a refused
// delete that throws the typed edits away.
test("rereads of a user keep unsaved profile edits and never save over a name changed meanwhile", async () => {
  await withTrellisRuntime(async (runtime) => {
    await runtime.ensureAdmin();
    const username = `ct-reread-${ulid()}`.toLowerCase();
    const created = await runtime.callAdminRpc("authUsersCreate", {
      idempotencyKey: newId("idempotencyKey"),
      displayName: "Original name",
      username,
    });
    const userId = created.user.principalId;
    const read = async () =>
      (await runtime.callAdminRpc("authUsersGet", { userId })).user;
    // What another administrator does meanwhile, from their own session.
    const otherAdmin = async (change: {
      displayName?: string;
      enabled: boolean;
    }) => {
      const user = await read();
      assert(user.account);
      await runtime.callAdminRpc("authUsersUpdate", {
        userId,
        ...(change.displayName === undefined
          ? {}
          : {
              displayName: change.displayName,
              expectedProfileRevision: user.account.profileRevision,
            }),
        enabled: change.enabled,
        expectedRevision: user.account.principal.revision,
        idempotencyKey: newId("idempotencyKey"),
      });
    };

    const context = await launchProfile(runtime);
    try {
      // An issuer nobody answers on: the panel only needs a provider to link.
      const cli = await loginCliAsAdministrator(
        runtime,
        await context.newPage(),
      );
      const secretFile = join(runtime.workdir, `oidc-secret-${ulid()}`);
      await writeFile(secretFile, "unused");
      await cli.run(
        "sign-in",
        "providers",
        "add",
        "--name",
        "Company",
        "--issuer",
        "https://127.0.0.1:9/",
        "--client-id",
        "console-reread",
        "--client-secret-file",
        secretFile,
      );
      const page = await context.newPage();
      const errors = await captureBrowserErrors(page);
      await openConsoleAsRuntimeAdmin(page, runtime);
      await page.goto(
        `${runtime.consoleUrl}/console/admin/users/edit?userId=${userId}`,
        { waitUntil: "domcontentloaded" },
      );
      await waitForConsoleShell(page);
      const main = page.locator("main");
      const name = main.getByLabel("Display name", { exact: true });
      const enabled = main.getByLabel("Enabled");
      const save = main.getByRole("button", {
        name: "Save profile",
        exact: true,
      });
      const conflicts = main.getByRole("group", {
        name: "Changed while you were editing",
      });
      await name.fill("Mine");
      await enabled.uncheck();
      await otherAdmin({ displayName: "Theirs", enabled: true });

      // Linking a sign-in rereads the account.
      await main.getByRole("tab", { name: "Sign-in", exact: true }).click();
      const subjectValue = `subject-${ulid()}`;
      const subject = main.getByLabel("Subject", { exact: true });
      await subject.fill(subjectValue);
      await main
        .getByRole("button", { name: "Link sign-in", exact: true })
        .click();
      await main
        .getByRole("listitem")
        .filter({ hasText: subjectValue })
        .waitFor();
      await main.getByRole("tab", { name: /^Profile/ }).click();
      const conflict = conflicts.getByRole("listitem", {
        name: "Display name changed meanwhile",
      });
      await conflict.waitFor({ state: "visible", timeout: 30_000 });
      assert.equal(
        await conflict.locator('[data-draft="mine"]').innerText(),
        "Mine",
      );
      assert.equal(
        await conflict.locator('[data-draft="saved"]').innerText(),
        "Theirs",
      );
      // The switch nobody else touched stays as typed.
      assert.equal(await enabled.isChecked(), false);
      assert.equal(await name.inputValue(), "Mine");
      assert.equal(await save.isDisabled(), true);
      assert.equal((await read()).displayName, "Theirs");

      // Keeping theirs over the name saved meanwhile is the operator's call.
      await conflict
        .getByRole("button", { name: "Keep yours for Display name" })
        .click();
      await conflicts.waitFor({ state: "hidden" });
      await save.click();
      await main
        .getByText("Profile updated.", { exact: true })
        .waitFor({ state: "visible", timeout: 30_000 });
      const kept = await read();
      assert.equal(kept.displayName, "Mine");
      assert.equal(kept.account?.principal.enabled, false);

      // A refused delete rereads the account and keeps what was typed.
      await name.fill("Draft again");
      await otherAdmin({ enabled: true });
      await main
        .getByRole("button", { name: "Delete account", exact: true })
        .click();
      const dialog = page.getByRole("dialog", { name: "Delete this account?" });
      await dialog.getByRole("textbox").fill(username);
      await dialog
        .getByRole("button", { name: "Delete account", exact: true })
        .click();
      await runtime.waitFor(
        async () => (await enabled.isChecked()) || undefined,
      );
      assert.equal(await name.inputValue(), "Draft again");
      assert.equal(await conflicts.count(), 0);
      assert.equal(await save.isDisabled(), false);
      assert.equal((await read()).principalId, userId);
      await assertNoBrowserErrors(errors);
    } finally {
      await context.close();
    }
  }, browserRuntimeOptions());
});

test("B30 session and connection URLs use canonical IDs with no first-row fallback", async () => {
  await withTrellisRuntime(async (runtime) => {
    const context = await launchProfile(runtime);
    try {
      const page = await context.newPage();
      await openConsoleAsRuntimeAdmin(page, runtime);

      // A missing session target must render unavailable, not select row one.
      await page.goto(
        `${runtime.consoleUrl}/console/admin/sessions/revoke?authorizationSessionId=${newId("session")}`,
        { waitUntil: "domcontentloaded" },
      );
      await waitForConsoleShell(page);
      await page
        .getByText("This session has already ended or doesn't exist.", {
          exact: false,
        })
        .first()
        .waitFor({
          state: "visible",
          timeout: 30_000,
        });

      // A missing connection target behaves the same way.
      await page.goto(
        `${runtime.consoleUrl}/console/admin/sessions/kick?attachmentId=${newId("attachment")}`,
        { waitUntil: "domcontentloaded" },
      );
      await waitForConsoleShell(page);
      await page
        .getByText("This session has already ended or doesn't exist.", {
          exact: false,
        })
        .first()
        .waitFor({
          state: "visible",
          timeout: 30_000,
        });
    } finally {
      await context.close();
    }
  }, browserRuntimeOptions());
});

test("N03 query-only client navigation clears session and connection targets", async () => {
  await withTrellisRuntime(async (runtime) => {
    const context = await launchProfile(runtime);
    try {
      const page = await context.newPage();
      const errors = await captureBrowserErrors(page);
      await openConsoleAsRuntimeAdmin(page, runtime);
      await page.goto(`${runtime.consoleUrl}/console/admin/sessions/revoke`, {
        waitUntil: "domcontentloaded",
      });
      await waitForConsoleShell(page);
      const sessionId = await page
        .getByLabel("Session", { exact: true })
        .locator("option")
        .nth(1)
        .getAttribute("value");
      assert.ok(sessionId);
      await page.evaluate(() => {
        const marker = document.createElement("div");
        marker.id = "same-document-marker";
        document.body.append(marker);
      });
      const navigate = async (path: string) => {
        await page.evaluate((href) => {
          const anchor = document.createElement("a");
          anchor.href = href;
          anchor.textContent = "Navigate to target";
          document.body.append(anchor);
          anchor.click();
          anchor.remove();
        }, `${runtime.consoleUrl}/console${path}`);
      };
      await navigate(
        `/admin/sessions/revoke?authorizationSessionId=${encodeURIComponent(sessionId)}`,
      );
      await page
        .getByLabel("Session", { exact: true })
        .and(page.locator("input"))
        .waitFor({ state: "visible", timeout: 30_000 });
      assert.deepEqual(
        await page.getByLabel("Session", { exact: true }).inputValue(),
        sessionId,
      );
      await page
        .locator("main")
        .getByRole("button", {
          name: /^Sign out$/,
        })
        .click();
      await page.locator("dialog[open]").waitFor({ state: "visible" });
      await navigate(
        `/admin/sessions/revoke?authorizationSessionId=${newId("session")}`,
      );
      await page
        .getByText("This session has already ended or doesn't exist.", {
          exact: false,
        })
        .first()
        .waitFor({
          state: "visible",
          timeout: 30_000,
        });
      await page
        .locator("dialog[open]")
        .locator(".modal-action")
        .getByRole("button", { name: "Cancel", exact: true })
        .click();
      await page.locator("dialog[open]").waitFor({ state: "hidden" });
      assert.deepEqual(
        await page
          .locator("main")
          .getByRole("button", { name: "Sign out", exact: true })
          .count(),
        0,
      );
      assert.deepEqual(await page.locator("#same-document-marker").count(), 1);
      await navigate(
        `/admin/sessions/revoke?authorizationSessionId=${encodeURIComponent(sessionId)}`,
      );
      await page.getByLabel("Session", { exact: true }).waitFor({
        state: "visible",
        timeout: 30_000,
      });
      assert.deepEqual(
        await page.getByLabel("Session", { exact: true }).inputValue(),
        sessionId,
      );
      await navigate("/admin/sessions/kick");
      const connectionId = await page
        .getByLabel("Connection", { exact: true })
        .locator("option")
        .nth(1)
        .getAttribute("value");
      assert.ok(connectionId);
      await navigate(
        `/admin/sessions/kick?attachmentId=${encodeURIComponent(connectionId)}`,
      );
      await page
        .getByLabel("Connection", { exact: true })
        .and(page.locator("input"))
        .waitFor({ state: "visible", timeout: 30_000 });
      assert.deepEqual(
        await page.getByLabel("Connection", { exact: true }).inputValue(),
        connectionId,
      );
      await navigate(
        `/admin/sessions/kick?attachmentId=${newId("attachment")}`,
      );
      await page
        .getByText("This session has already ended or doesn't exist.", {
          exact: false,
        })
        .first()
        .waitFor({
          state: "visible",
          timeout: 30_000,
        });
      assert.deepEqual(
        await page
          .locator("main")
          .getByRole("button", { name: "Disconnect", exact: true })
          .count(),
        0,
      );
      assert.deepEqual(await page.locator("#same-document-marker").count(), 1);
      await assertNoBrowserErrors(errors);
    } finally {
      await context.close();
    }
  }, browserRuntimeOptions());
});

test("N03 switching targets during A confirmation revokes only B", async () => {
  await withTrellisRuntime(async (runtime) => {
    const contextA = await launchProfile(runtime);
    const contextB = await chromium.launchPersistentContext(
      join(runtime.workdir, "browser-profile-b"),
      { headless: true, env: browserTrustEnvironment() },
    );
    try {
      const pageA = await contextA.newPage();
      const pageB = await contextB.newPage();
      const errors = await captureBrowserErrors(pageA);
      await openConsoleAsRuntimeAdmin(pageA, runtime);
      const initialSessions = await runtime.callAdminRpc(
        "authAuthorizationSessionsList",
        { page: { limit: 100 } },
      );
      const sessionA = initialSessions.items.find(
        (item) => item.binding.clientId === "trellis.console",
      )?.authorizationSessionId;
      assert(sessionA);
      await openConsoleAsRuntimeAdmin(pageB, runtime);
      const laterSessions = await runtime.callAdminRpc(
        "authAuthorizationSessionsList",
        { page: { limit: 100 } },
      );
      const sessionB = laterSessions.items.find(
        (item) =>
          item.binding.clientId === "trellis.console" &&
          item.authorizationSessionId !== sessionA,
      )?.authorizationSessionId;
      assert(sessionB);
      assert.deepEqual(sessionA === sessionB, false);

      await pageA.goto(
        `${runtime.consoleUrl}/console/admin/sessions/revoke?authorizationSessionId=${sessionA}`,
        { waitUntil: "domcontentloaded" },
      );
      await waitForConsoleShell(pageA);
      await pageA
        .getByLabel("Session", { exact: true })
        .and(pageA.locator("input"))
        .waitFor({ state: "visible" });
      await pageA
        .locator("main")
        .getByRole("button", { name: "Sign out", exact: true })
        .click();
      const dialog = pageA.locator("dialog[open]");
      await dialog.waitFor({ state: "visible" });
      await pageA.evaluate((href) => {
        const marker = document.createElement("div");
        marker.id = "same-document-marker";
        document.body.append(marker);
        const anchor = document.createElement("a");
        anchor.href = href;
        document.body.append(anchor);
        anchor.click();
        anchor.remove();
      }, `${runtime.consoleUrl}/console/admin/sessions/revoke?authorizationSessionId=${sessionB}`);
      await runtime.waitFor(
        async () =>
          (await pageA.getByLabel("Session", { exact: true }).inputValue()) ===
          sessionB,
      );
      await dialog
        .getByRole("button", { name: "Sign out", exact: true })
        .click();
      await dialog.waitFor({ state: "hidden", timeout: 30_000 });
      assert.deepEqual(
        await pageA.getByLabel("Session", { exact: true }).inputValue(),
        sessionB,
      );
      assert.deepEqual(await pageA.locator("#same-document-marker").count(), 1);
      await pageA
        .locator("main")
        .getByRole("button", { name: "Sign out", exact: true })
        .click();
      await dialog.waitFor({ state: "visible" });
      await dialog
        .getByRole("button", { name: "Sign out", exact: true })
        .click();
      await pageA.getByText("Signed out.", { exact: false }).waitFor();
      const finalSessions = await runtime.callAdminRpc(
        "authAuthorizationSessionsList",
        { page: { limit: 100 } },
      );
      assert.equal(
        finalSessions.items.find(
          (item) => item.authorizationSessionId === sessionB,
        )?.state,
        "revoked",
      );
      assert.equal(
        finalSessions.items.find(
          (item) => item.authorizationSessionId === sessionA,
        )?.state,
        "active",
      );
      await assertNoBrowserErrors(errors);
    } finally {
      await contextB.close();
      await contextA.close();
    }
  }, browserRuntimeOptions());
});

test("B31 cancelling a revoke confirmation keeps its session active", async () => {
  await withTrellisRuntime(async (runtime) => {
    await runtime.ensureAdmin();
    const context = await launchProfile(runtime);
    try {
      const page = await context.newPage();
      await openConsoleAsRuntimeAdmin(page, runtime);

      await page.goto(`${runtime.consoleUrl}/console/admin/sessions/revoke`, {
        waitUntil: "domcontentloaded",
      });
      await waitForConsoleShell(page);
      const firstOption = await page
        .getByLabel("Session", { exact: true })
        .locator("option")
        .nth(1)
        .getAttribute("value");
      assert.deepEqual(typeof firstOption, "string");
      if (!firstOption) throw new Error("Expected an active session to revoke");
      await page
        .getByLabel("Session", { exact: true })
        .selectOption(firstOption);
      await page
        .locator("main")
        .getByRole("button", { name: "Sign out", exact: true })
        .first()
        .click();
      await page.getByRole("button", { name: "Cancel" }).first().click();
      await page.reload({ waitUntil: "domcontentloaded" });
      await waitForConsoleShell(page);
      await page
        .getByLabel("Session", { exact: true })
        .selectOption(firstOption);
      const sessions = await runtime.callAdminRpc(
        "authAuthorizationSessionsList",
        { page: { limit: 100 } },
      );
      assert.equal(
        sessions.items.find(
          (item) => item.authorizationSessionId === firstOption,
        )?.state,
        "active",
      );
    } finally {
      await context.close();
    }
  }, browserRuntimeOptions());
});

test("B33 kicking a connection leaves the session valid", async () => {
  await withTrellisRuntime(async (runtime) => {
    const contextA = await launchProfile(runtime);
    const contextB = await chromium.launchPersistentContext(
      join(runtime.workdir, "browser-profile-b"),
      { headless: true, env: browserTrustEnvironment() },
    );
    try {
      const pageA = await contextA.newPage();
      const pageB = await contextB.newPage();
      await openConsoleAsRuntimeAdmin(pageA, runtime);
      const initialSessions = await runtime.callAdminRpc(
        "authAuthorizationSessionsList",
        { page: { limit: 100 } },
      );
      const initialIds = new Set(
        initialSessions.items.map((item) => item.authorizationSessionId),
      );
      await openConsoleAsRuntimeAdmin(pageB, runtime);
      const laterSessions = await runtime.callAdminRpc(
        "authAuthorizationSessionsList",
        { page: { limit: 100 } },
      );
      const newSessions = new Set(
        laterSessions.items
          .filter(
            (item) =>
              item.binding.clientId === "trellis.console" &&
              !initialIds.has(item.authorizationSessionId),
          )
          .map((item) => item.authorizationSessionId),
      );
      const admitted = await runtime.callAdminRpc("authConnectionsList", {
        state: "admitted",
        page: { limit: 100 },
      });
      const sessionB = admitted.items.find((item) =>
        newSessions.has(item.authorizationSessionId),
      )?.authorizationSessionId;
      assert.ok(sessionB);
      const before = await runtime.callAdminRpc("authConnectionsList", {
        authorizationSessionId: codecs.ulid.decode(sessionB),
        state: "admitted",
        page: { limit: 100 },
      });
      const connectionB = before.items[0]?.attachmentId;
      assert.ok(connectionB);

      await pageA.goto(
        `${runtime.consoleUrl}/console/admin/sessions/kick?attachmentId=${connectionB}`,
        { waitUntil: "domcontentloaded" },
      );
      await waitForConsoleShell(pageA);
      await pageA
        .getByLabel("Connection", { exact: true })
        .and(pageA.locator("input"))
        .waitFor({ state: "visible", timeout: 30_000 });
      await pageA
        .getByRole("button", { name: "Disconnect", exact: true })
        .click();
      const dialog = pageA.locator("dialog[open]");
      await dialog.waitFor({ state: "visible" });
      await dialog
        .getByRole("button", { name: "Disconnect", exact: true })
        .click();
      await runtime.waitFor(
        async () => {
          const after = await runtime.callAdminRpc("authConnectionsList", {
            authorizationSessionId: codecs.ulid.decode(sessionB),
            state: "admitted",
            page: { limit: 100 },
          });
          return after.items.every(
            (entry) => entry.attachmentId !== connectionB,
          )
            ? true
            : undefined;
        },
        { timeoutMs: 30_000 },
      );
      await pageA.goto(`${runtime.consoleUrl}/console/admin/sessions/revoke`, {
        waitUntil: "domcontentloaded",
      });
      await waitForConsoleShell(pageA);
      const optionB = pageA
        .getByLabel("Session", { exact: true })
        .locator(`option[value="${sessionB}"]`);
      await optionB.waitFor({ state: "attached", timeout: 30_000 });
      await pageA.getByLabel("Session", { exact: true }).selectOption(sessionB);
      const sessions = await runtime.callAdminRpc(
        "authAuthorizationSessionsList",
        { page: { limit: 100 } },
      );
      assert.equal(
        sessions.items.find((item) => item.authorizationSessionId === sessionB)
          ?.state,
        "active",
      );
    } finally {
      await contextB.close();
      await contextA.close();
    }
  }, browserRuntimeOptions());
});
