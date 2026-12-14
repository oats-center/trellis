import { strictEqual } from "node:assert/strict";
import { mkdir, writeFile } from "node:fs/promises";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import { chromium } from "playwright";
import { browserTrustEnvironment } from "../packages/trellis-testkit/src/tls_trust.ts";
import { withTrellisRuntime } from "../integration/_support/runtime.ts";
import { browserRuntimeOptions } from "./browser_test_support.ts";

test("the Console signs in without asking for access and uses the real authenticated client", async () => {
  await withTrellisRuntime(async (runtime) => {
    const application = runtime.consoleUrl;
    const username = runtime.adminUsername;
    const password = runtime.adminPassword;
    const origin = new URL(application).origin;
    const browser = await chromium.launch({
      headless: true,
      env: browserTrustEnvironment(),
    });
    const page = await browser.newPage();
    // The token exchange and local verification of the signed admission
    // must agree even when the browser is well ahead of the issuer.
    await page.clock.install({ time: Date.now() + 90_000 });
    const diagnostics: string[] = [];
    page.on("console", (message) =>
      diagnostics.push(`console ${message.type()}: ${message.text()}`),
    );
    page.on("pageerror", (error) =>
      diagnostics.push(`pageerror: ${error.message}`),
    );
    page.on("request", (request) =>
      diagnostics.push(
        `${request.method()} ${new URL(request.url()).origin}${new URL(request.url()).pathname}`,
      ),
    );
    page.on("response", (response) =>
      diagnostics.push(
        `${response.status()} ${new URL(response.url()).origin}${new URL(response.url()).pathname}`,
      ),
    );
    page.on("requestfailed", (request) =>
      diagnostics.push(
        `failed ${new URL(request.url()).pathname}: ${request.failure()?.errorText}`,
      ),
    );
    try {
      page.setDefaultTimeout(10000);
      page.setDefaultNavigationTimeout(10000);
      let callback: URL | undefined;
      let asked = false;
      page.on("request", (request) => {
        const url = new URL(request.url());
        if (url.searchParams.has("code") && url.searchParams.has("state"))
          callback = url;
      });
      page.on("response", (response) => {
        // A consent page is served as a page; skipping it is a redirect.
        if (
          new URL(response.url()).pathname.endsWith("/consent") &&
          response.status() === 200
        )
          asked = true;
      });
      await page.goto(new URL("/console/admin/users", origin).href);
      await page
        .getByRole("heading", { name: "Sign in", exact: true })
        .waitFor();
      await page.getByLabel("Username", { exact: true }).fill(username);
      await page.getByLabel("Password", { exact: true }).fill(password);
      await page.getByRole("button", { name: "Sign in", exact: true }).click();
      await page.waitForURL(
        (url) =>
          url.origin === origin && url.pathname === "/console/admin/users",
      );
      await page
        .getByRole("cell", { name: username, exact: true })
        .first()
        .waitFor();
      // The Console ships with Trellis, so it never shows a consent page.
      strictEqual(asked, false);
      strictEqual(callback?.origin, origin);
      strictEqual(callback?.pathname, "/console/login");
      // Reopen the saved grant on a slow clock. The new session must use
      // its own measurement when it authenticates and reads Users.
      await page.clock.setSystemTime(Date.now() - 90_000);
      await page.reload();
      await page
        .getByRole("cell", { name: username, exact: true })
        .first()
        .waitFor();
      // Reusing an existing username reaches Users.Create's declared conflict,
      // which the Console shows as Auth says it; it must leave the protected
      // account unchanged and the client usable.
      await page.getByRole("link", { name: "New user", exact: true }).click();
      await page.getByLabel(/Username/).fill(username);
      await page
        .getByRole("textbox", { name: /^Name\b/i })
        .fill("Duplicate account must not be created");
      await page
        .getByRole("button", { name: "Create user", exact: true })
        .click();
      await page
        .getByText(`username ${username.toLowerCase()} is already taken`, {
          exact: false,
        })
        .waitFor();
      strictEqual(
        await page.getByText("Account created", { exact: true }).count(),
        0,
      );
      await page
        .getByRole("link", { name: "Back to users", exact: true })
        .click();
      await page
        .getByRole("cell", { name: username, exact: true })
        .first()
        .waitFor();
      await page.goto(new URL("/console/admin/apis", origin).href);
      // Trellis searches the whole catalog by what people read.
      const search = page.getByLabel("Search APIs", { exact: true });
      await search.fill("no such api anywhere");
      await search.press("Enter");
      await page.getByText("No APIs match", { exact: true }).waitFor();
      // Emptying the box brings the whole catalog back.
      await search.fill("");
      await page.getByRole("link", { name: /^Trellis Auth\b/ }).waitFor();
      await search.fill("trellis auth");
      await search.press("Enter");
      await page.getByRole("link", { name: /^Trellis Auth\b/ }).click();
      await page
        .getByLabel("Find an action", { exact: true })
        .fill("Users.Create");
      await page
        .getByRole("list", { name: "Actions tree" })
        .getByRole("button", { name: /^Create\b/ })
        .click();
      await page
        .getByText("Create an account. It gets the roles marked for new users.")
        .first()
        .waitFor();
      await page
        .getByText("Manage accounts", { exact: false })
        .first()
        .waitFor();
      await page.locator("code", { hasText: /^username$/ }).waitFor();
      await page.getByRole("tab", { name: "IDL", exact: true }).click();
      await page
        .locator("pre")
        .filter({ hasText: "/// Create an account." })
        .waitFor();
      await page.goto(new URL("/console/admin/users", origin).href);
      await page.getByLabel("Open user menu", { exact: true }).click();
      await page
        .getByRole("button", { name: "Sign out", exact: true })
        .waitFor();
      const revoked = page.waitForResponse(
        (response) =>
          new URL(response.url()).pathname === "/revoke" &&
          response.request().method() === "POST",
      );
      const reauthorize = page.waitForRequest((request) => {
        const url = new URL(request.url());
        return (
          url.searchParams.get("response_type") === "code" &&
          url.searchParams.get("client_id") === "trellis.console"
        );
      });
      const [response] = await Promise.all([
        revoked,
        reauthorize,
        (async () => {
          await page
            .getByRole("button", { name: "Sign out", exact: true })
            .click();
        })(),
      ]);
      strictEqual(response.status(), 200);
      // Signing out of the Console ends the Portal login too, so authorization
      // asks who is signing in instead of returning to the same account.
      await page.getByLabel("Username", { exact: true }).waitFor();
      // NATS refusing the connection fails sign-in after OAuth succeeded; a
      // corrupted CONNECT signature gets that refusal from the real broker.
      // Starting over must end that app session and the Portal login, or the
      // retry signs straight back in and fails the same way.
      await page.routeWebSocket(/.*/, (socket) => {
        const broker = socket.connectToServer();
        socket.onMessage((message) => {
          const text = message.toString();
          if (!text.startsWith("CONNECT ")) return broker.send(message);
          const tampered = text.replace(/"sig":"(.)/, (_, first: string) =>
            first === "A" ? '"sig":"B' : '"sig":"A',
          );
          broker.send(
            typeof message === "string" ? tampered : Buffer.from(tampered),
          );
        });
      });
      await page.getByLabel("Username", { exact: true }).fill(username);
      await page.getByLabel("Password", { exact: true }).fill(password);
      await page.getByRole("button", { name: "Sign in", exact: true }).click();
      await page
        .getByText("Sign-in could not be completed", { exact: false })
        .waitFor();
      await page
        .getByRole("button", { name: "Sign in again", exact: true })
        .click();
      await page.getByLabel("Username", { exact: true }).waitFor();
    } catch (error) {
      const results = fileURLToPath(
        new URL("./test-results/", import.meta.url),
      );
      await mkdir(results, { recursive: true });
      await page.screenshot({
        path: `${results}console-signout-failure.png`,
        fullPage: true,
      });
      await writeFile(
        `${results}console-signout-failure.html`,
        await page.content(),
      );
      await writeFile(
        `${results}console-signout-network.log`,
        diagnostics.join("\n"),
      );
      console.error(await page.locator("body").innerText());
      throw error;
    } finally {
      await browser.close();
    }
  }, browserRuntimeOptions());
});
