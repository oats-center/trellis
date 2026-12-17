import assert from "node:assert/strict";
import { execFile, spawn } from "node:child_process";
import { once } from "node:events";
import { mkdir } from "node:fs/promises";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { test } from "node:test";
import { promisify } from "node:util";
import { ulid } from "ulid";
import { chromium, type Page } from "playwright";
import { browserTrustEnvironment } from "../packages/trellis-testkit/src/tls_trust.ts";
import type { TrellisTestRuntime } from "@oatscenter/trellis-testkit";
import { withTrellisRuntime } from "../integration/_support/runtime.ts";
import {
  browserRuntimeOptions,
  createOrdinaryUserWithPassword,
  launchProfile,
  loginCliAsAdministrator,
  waitForConsoleConnected,
} from "./browser_test_support.ts";

/**
 * Starts `trellis login` in its own configuration and opens its printed link
 * in `page`, which shows the account step first.
 */
async function openCliLogin(runtime: TrellisTestRuntime, page: Page) {
  const binary = process.env.TRELLIS_TEST_CLI_BIN;
  assert.ok(binary, "supply a producer-built CLI");
  const directory = join(runtime.workdir, `cli-${ulid()}`);
  await mkdir(directory);
  const env = { ...process.env, XDG_CONFIG_HOME: directory };
  const login = spawn(
    binary,
    [
      "--format",
      "json",
      "login",
      runtime.trellisUrl,
      "--ca-certificate",
      runtime.caCertificatePath,
    ],
    { env, stdio: ["ignore", "pipe", "pipe"] },
  );
  const exited = once(login, "exit");
  const progress = createInterface({ input: login.stderr });
  let challenge: { loginUrl: string; userCode: string } | undefined;
  for await (const line of progress) {
    if (line.startsWith("{")) {
      challenge = JSON.parse(line);
      break;
    }
  }
  assert.ok(challenge);
  await page.goto(challenge.loginUrl);
  const { userCode } = challenge;
  return {
    /** Types the CLI's code and confirms the device, up to the consent. */
    async enterCode(): Promise<void> {
      await page.getByLabel("Code", { exact: true }).fill(userCode);
      await page.getByRole("button", { name: "Continue", exact: true }).click();
      await page
        .getByRole("button", { name: "Yes, this is my device", exact: true })
        .click();
    },
    /** The principal the CLI signed in as, once it finishes. */
    async principal(): Promise<string> {
      try {
        assert.equal((await exited)[0], 0);
      } finally {
        login.kill("SIGTERM");
        progress.close();
      }
      const { stdout } = await promisify(execFile)(
        binary,
        ["--format", "json", "whoami"],
        { env, timeout: 15_000 },
      );
      return JSON.parse(stdout).principal.principalId;
    },
  };
}

/** Allows everything the consent page offers that the person may grant. */
async function allow(page: Page): Promise<void> {
  for (const checkbox of await page.getByRole("checkbox").all())
    if (await checkbox.isEnabled()) await checkbox.check();
  await page.getByRole("button", { name: "Allow", exact: true }).click();
  const management = page.getByRole("button", {
    name: "Allow management",
    exact: true,
  });
  const done = page.getByText("Your device is connected");
  if (
    (await Promise.race([
      management.waitFor().then(() => "management"),
      done.waitFor().then(() => "done"),
    ])) === "management"
  )
    await management.click();
  await done.waitFor();
}

test("someone already signed in to the Portal sees who, and can sign a CLI in as someone else", async () => {
  await withTrellisRuntime(async (runtime) => {
    await runtime.ensureAdmin();
    const other = { username: "dana", password: "dana-portal-password" };
    const danaId = await createOrdinaryUserWithPassword(runtime, {
      ...other,
      name: "Dana Other",
    });
    const context = await launchProfile(runtime);
    try {
      const page = await context.newPage();
      page.setDefaultTimeout(30_000);
      // The administrator signs in once; this browser stays signed in.
      const first = await loginCliAsAdministrator(runtime, page);
      const adminId = (await first.run("whoami")).principal.principalId;

      // With access already settled, confirmation is on by default.
      await page.goto(`${runtime.consoleUrl}/console`);
      await page.getByRole("link", { name: /^Continue as / }).click();
      await waitForConsoleConnected(page);
      await page.goto(`${runtime.consoleUrl}/console/admin/sign-in`);
      const settings = page.getByRole("region", { name: "Sign-in settings" });
      await settings
        .getByRole("switch", { name: "Skip account confirmation" })
        .check();
      await settings.getByRole("button", { name: "Save", exact: true }).click();
      await page.getByText("Sign-in settings saved.").waitFor();

      // Carry the Portal login into two new browsers with no Console session.
      const browser = await chromium.launch({
        headless: true,
        env: browserTrustEnvironment(),
      });
      try {
        const cookies = (await context.cookies()).filter((cookie) =>
          cookie.name.startsWith("__Host-trellis-portal"),
        );
        const direct = await browser.newContext();
        await direct.addCookies(cookies);
        const automatic = await direct.newPage();
        const shown: string[] = [];
        automatic.on("framenavigated", (frame) => {
          if (frame === automatic.mainFrame())
            shown.push(new URL(frame.url()).pathname);
        });
        await automatic.goto(`${runtime.consoleUrl}/console`);
        await waitForConsoleConnected(automatic);
        assert(
          !shown.includes("/login") && !shown.includes("/consent"),
          shown.join(" "),
        );
        await direct.close();

        // Explicit account selection takes precedence over the saved setting.
        const asking = await browser.newContext();
        await asking.addCookies(cookies);
        const choosing = await asking.newPage();
        choosing.setDefaultTimeout(30_000);
        await choosing.route(
          (url) => url.pathname === "/authorize",
          (route) => {
            const url = new URL(route.request().url());
            url.searchParams.set("prompt", "select_account");
            return route.continue({ url: url.href });
          },
        );
        await choosing.goto(`${runtime.consoleUrl}/console`);
        await choosing
          .getByRole("heading", { name: /^Continue to / })
          .waitFor();
        await choosing.getByRole("link", { name: /^Continue as / }).click();
        await waitForConsoleConnected(choosing);
      } finally {
        await browser.close();
      }

      // Another CLI link shows the signed-in administrator. Choosing another
      // account signs in again for the same request, which the CLI receives.
      // Its account step names the administrator; using a different account
      // signs in afresh and returns to the code step of the same sign-in.
      const switched = await openCliLogin(runtime, page);
      const account = page.locator(".account");
      await account
        .getByText(runtime.adminUsername, { exact: true })
        .waitFor({ state: "visible" });
      await page
        .getByRole("button", { name: "Use a different account" })
        .click();
      await page.getByLabel("Username", { exact: true }).fill(other.username);
      await page.getByLabel("Password", { exact: true }).fill(other.password);
      await page.getByRole("button", { name: "Sign in", exact: true }).click();
      await page
        .getByText("Signed in as Dana Other (dana)")
        .waitFor({ state: "visible" });
      await switched.enterCode();
      await page
        .getByText("Signed in as Dana Other (dana)")
        .waitFor({ state: "visible" });
      await allow(page);
      assert.equal(await switched.principal(), danaId);

      // Without choosing, the next sign-in shows and continues as whoever is
      // signed in now.
      const kept = await openCliLogin(runtime, page);
      await account.getByText("Dana Other", { exact: true }).waitFor();
      await account.getByText("dana", { exact: true }).waitFor();
      await page.getByRole("link", { name: "Continue", exact: true }).click();
      await kept.enterCode();
      await page
        .getByText("Signed in as Dana Other (dana)")
        .waitFor({ state: "visible" });
      await allow(page);
      assert.equal(await kept.principal(), danaId);
      assert.notEqual(danaId, adminId);

      // The administrator's own CLI login is untouched by the switch.
      assert.equal((await first.run("whoami")).principal.principalId, adminId);
    } finally {
      await context.close();
    }
  }, browserRuntimeOptions());
});
