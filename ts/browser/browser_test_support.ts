import assert from "node:assert/strict";
import { execFile, spawn } from "node:child_process";
import { once } from "node:events";
import { mkdir } from "node:fs/promises";
import { createInterface } from "node:readline";
import { promisify } from "node:util";
import { ulid } from "ulid";
import { type BrowserContext, chromium, type Page } from "playwright";
import { browserTrustEnvironment } from "../packages/trellis-testkit/src/tls_trust.ts";
import { join } from "node:path";
import type { TrellisTestRuntime } from "@oatscenter/trellis-testkit";
import type { TrellisTestRuntimeStartOptions } from "@oatscenter/trellis-testkit";

import { repoTrellisSource } from "../integration/_support/runtime.ts";
import { newId } from "@oatscenter/trellis";

/** Local administrator credentials created through the browser bootstrap page. */
export const BROWSER_ADMIN = {
  username: "admin",
  password: "browser-admin-password",
};

/** Returns the prebuilt server binary required by browser acceptance tests. */
export function prebuiltServer(): string {
  const server = process.env["TRELLIS_TEST_SERVER_BIN"];
  if (server === undefined) {
    throw new Error(
      "TRELLIS_TEST_SERVER_BIN must point to a prebuilt trellis-server",
    );
  }
  return server;
}

/** Runtime options that run the prebuilt control-plane binary. */
export function browserRuntimeOptions(
  options: Partial<TrellisTestRuntimeStartOptions> = {},
): Partial<TrellisTestRuntimeStartOptions> {
  return {
    ...options,
    adminPassword: options.adminPassword ?? BROWSER_ADMIN.password,
    trellis: {
      ...options.trellis,
      source: options.trellis?.source ?? repoTrellisSource(),
    },
  };
}

/** A service a test started: connected, or `undefined` if its connect failed. */
type StartedService = Promise<{ stop(): Promise<void> } | undefined>;

/**
 * Tracks the services a test connects so a failed step cannot leave one
 * running. Pass `signal` to each `TrellisService.connect` and `add` the
 * result; `stop` aborts the connects still waiting, for approval or settings,
 * and stops the ones that connected. Call `stop` while the runtime is still
 * up, so connected services stop against a live Trellis.
 */
export function startedServices() {
  const abort = new AbortController();
  const started: StartedService[] = [];
  return {
    signal: abort.signal,
    /**
     * Records a connect and returns it unchanged. The connect is observed
     * here, so one that fails before `stop`, such as a connect still waiting
     * for settings when the runtime shuts down, is never an unhandled
     * rejection. A caller that awaits the returned promise still sees the
     * failure.
     */
    add<T extends { stop(): Promise<void> }>(connecting: Promise<T>) {
      started.push(
        connecting.then(
          (service) => service,
          () => undefined,
        ),
      );
      return connecting;
    },
    /** Aborts unfinished connects, then stops every connected service. */
    async stop() {
      abort.abort(new Error("The test ended before this service connected"));
      for (const service of await Promise.all(started)) await service?.stop();
    },
  };
}

/** Launches a persistent Chromium profile owned by the test runtime workdir. */
export async function launchProfile(
  runtime: TrellisTestRuntime,
): Promise<BrowserContext> {
  return await chromium.launchPersistentContext(
    join(runtime.workdir, "browser-profile"),
    { headless: true, env: browserTrustEnvironment() },
  );
}

/** A Portal page a sign-in or approval flow can show next. */
type PortalStep = "signIn" | "confirmAccount" | "approval" | "administration";

/** Whether `url` is one of the Portal's sign-in or approval pages. */
function onPortalStep(url: URL): boolean {
  return (
    url.protocol === "about:" ||
    (/^\/(login|consent|authorize|device|device-enrollment|account|portal)(\/|$)/.test(
      url.pathname,
    ) &&
      !["/device/complete", "/device-enrollment/complete"].includes(
        url.pathname,
      ))
  );
}

/**
 * Waits for whichever of `steps` the Portal shows next, or for the flow to
 * leave the Portal ("done"). All are awaited at once, so a slow page is never
 * mistaken for one the flow skipped.
 */
async function nextPortalStep(
  page: Page,
  steps: readonly PortalStep[],
  timeoutMs: number,
): Promise<PortalStep | "done"> {
  const locators: Record<PortalStep, ReturnType<Page["getByLabel"]>> = {
    signIn: page.getByLabel("Username", { exact: true }),
    confirmAccount: page.getByRole("link", {
      name: /^Continue(\s+as\s+.+)?$/,
    }),
    approval: page.getByRole("button", { name: "Allow", exact: true }),
    administration: page.getByRole("button", {
      name: "Allow management",
      exact: true,
    }),
  };
  return await Promise.any([
    ...steps.map((step) =>
      locators[step]
        .first()
        .waitFor({ state: "visible", timeout: timeoutMs })
        .then(() => step),
    ),
    page
      .waitForURL((url) => !onPortalStep(url), { timeout: timeoutMs })
      .then(() => "done" as const),
  ]);
}

/** Clicks the portal consent approval button when the flow asks for approval. */
export async function approveConsentIfRequired(
  page: Page,
  timeoutMs = 60_000,
): Promise<void> {
  const step = await nextPortalStep(
    page,
    ["confirmAccount", "approval", "administration"],
    timeoutMs,
  );
  if (step === "confirmAccount") {
    await page
      .getByRole("link", { name: /^Continue(\s+as\s+.+)?$/ })
      .first()
      .click();
    await approveConsentIfRequired(page, timeoutMs);
  } else if (step === "approval") {
    for (const choice of await page.getByRole("checkbox").all()) {
      if (await choice.isEnabled()) await choice.check();
    }
    await page.getByRole("button", { name: "Allow", exact: true }).click();
    await confirmAdministrationIfAsked(page, timeoutMs);
  } else if (step === "administration") {
    await confirmAdministrationIfAsked(page, timeoutMs);
  }
}

/** Completes the portal's separate confirmation step for administration, when shown. */
export async function confirmAdministrationIfAsked(
  page: Page,
  timeoutMs = 60_000,
): Promise<void> {
  if ((await nextPortalStep(page, ["administration"], timeoutMs)) !== "done")
    await page
      .getByRole("button", { name: "Allow management", exact: true })
      .click();
}

/**
 * Takes a device's Device Code sign-in through the Portal as a person does:
 * opens `verificationUri`, signs in with `credentials` when asked or else
 * continues as the account already signed in, types `userCode`, and confirms
 * the device is theirs. With `deviceName`, the confirmation step must show it
 * as the name the device gave. The page is then on the consent step.
 */
export async function enterDeviceCode(
  page: Page,
  verificationUri: string,
  userCode: string,
  credentials: { username: string; password: string },
  deviceName?: string,
): Promise<void> {
  await page.goto(verificationUri);
  const signIn = page.getByLabel("Username", { exact: true });
  const account = page.getByRole("heading", { name: "Device activation" });
  const step = await Promise.any([
    signIn.waitFor().then(() => "signIn" as const),
    account.waitFor().then(() => "account" as const),
  ]);
  if (step === "signIn") {
    await signIn.fill(credentials.username);
    await page
      .getByLabel("Password", { exact: true })
      .fill(credentials.password);
    await page.getByRole("button", { name: "Sign in" }).click();
  } else {
    await page.getByRole("link", { name: "Continue", exact: true }).click();
  }
  await page.getByLabel("Code", { exact: true }).fill(userCode);
  await page.getByRole("button", { name: "Continue", exact: true }).click();
  if (deviceName !== undefined) {
    await page.getByRole("heading", { name: "Is this your device?" }).waitFor();
    assert.equal(
      await page
        .locator('.device-details dt:text-is("Device says it is") + dd')
        .innerText(),
      deviceName,
    );
  }
  await page
    .getByRole("button", { name: "Yes, this is my device", exact: true })
    .click();
}

/** Completes the local sign-in form when the portal displays it. */
export async function signInIfPrompted(
  page: Page,
  credentials: { username: string; password: string },
  timeoutMs = 60_000,
): Promise<void> {
  const step = await nextPortalStep(
    page,
    ["signIn", "confirmAccount", "approval", "administration"],
    timeoutMs,
  );
  if (step === "signIn") {
    await page
      .getByLabel("Username", { exact: true })
      .fill(credentials.username);
    await page
      .getByLabel("Password", { exact: true })
      .fill(credentials.password);
    await page.getByRole("button", { name: "Sign in" }).click();
  }
  await approveConsentIfRequired(page, timeoutMs);
}

/**
 * Completes a real portal password-reset link without creating a new browser
 * context. Used by journeys that then sign in as the created user.
 */
export async function completePasswordResetThroughPortal(
  page: Page,
  resetUrl: string,
  password: string,
): Promise<void> {
  await completePasswordReset(page, resetUrl, password);
}

/**
 * Opens the console as an ordinary username/password account. The harness admin
 * is ensured first so the portal has a real account to sign in against.
 */
export async function openConsoleAsCredentials(
  page: Page,
  runtime: TrellisTestRuntime,
  credentials: { username: string; password: string },
): Promise<void> {
  await runtime.ensureAdmin();
  await openConsole(page, runtime, credentials);
}

/** Sets the initialized administrator's password through its one-time account link. */
export async function completeAdminBootstrapInBrowser(
  page: Page,
  runtime: TrellisTestRuntime,
  credentials: { username: string; password: string } = BROWSER_ADMIN,
): Promise<void> {
  await page.goto(await runtime.bootstrapUrl(), {
    waitUntil: "domcontentloaded",
  });
  await page
    .getByLabel("New password", { exact: true })
    .fill(credentials.password);
  await page
    .getByRole("button", {
      name: "Set password",
      exact: true,
    })
    .click();
  await page
    .getByText("Your new password is set")
    .waitFor({ state: "visible" });
  await page.goto(`${runtime.consoleUrl}/console`, {
    waitUntil: "domcontentloaded",
  });
}

/** Completes console entry whether the portal prompts for sign-in, consent, or attaches directly. */
export async function completeConsoleEntry(
  page: Page,
  credentials: { username: string; password: string },
): Promise<void> {
  const ready = waitForConsoleConnected(page)
    .then(() => "ready" as const)
    .catch(() => "waiting" as const);
  const form = page
    .getByLabel("Username", { exact: true })
    .first()
    .waitFor({ state: "visible", timeout: 60_000 })
    .then(() => "form" as const);
  const confirmAccount = page
    .getByRole("link", { name: /^Continue(\s+as\s+.+)?$/ })
    .first()
    .waitFor({ state: "visible", timeout: 60_000 })
    .then(() => "confirmAccount" as const);
  const approval = page
    .getByRole("button", { name: "Allow", exact: true })
    .waitFor({ state: "visible", timeout: 60_000 })
    .then(() => "approval" as const);

  const outcome = await Promise.race([ready, form, confirmAccount, approval]);
  if (outcome === "form") {
    await page
      .getByLabel("Username", { exact: true })
      .fill(credentials.username);
    await page
      .getByLabel("Password", { exact: true })
      .fill(credentials.password);
    await page.getByRole("button", { name: "Sign in" }).click();
  }
  await approveConsentIfRequired(page);
  await waitForConsoleConnected(page);
}

/** Completes a password-reset link in the portal and returns the fixed username when shown. */
export async function completePasswordReset(
  page: Page,
  resetUrl: string,
  password: string,
): Promise<string | undefined> {
  const flowId = new URL(resetUrl).pathname.split("/").filter(Boolean).at(-1);
  const pageUrl = new URL("/login/account/password", resetUrl);
  pageUrl.searchParams.set("flowId", flowId ?? "");
  await page.goto(pageUrl.toString(), { waitUntil: "domcontentloaded" });
  const passwordFields = page.locator('input[autocomplete="new-password"]');
  await passwordFields.first().waitFor({ state: "visible", timeout: 30_000 });
  assert.deepEqual(await passwordFields.count(), 2);
  // The form is rendered once its password fields are; a fixed username
  // shows with them or not at all.
  const usernameField = page.locator('input[autocomplete="username"]');
  const username = (await usernameField.isVisible())
    ? await usernameField.inputValue()
    : undefined;
  await passwordFields.first().fill(password);
  await passwordFields.nth(1).fill(password);
  await page.getByRole("button", { name: /password/i }).click();
  await page
    .getByText("Password saved")
    .waitFor({ state: "visible", timeout: 30_000 });
  return username;
}

/** Opens the console and completes any sign-in or consent it prompts for. */ export async function openConsole(
  page: Page,
  runtime: TrellisTestRuntime,
  credentials: { username: string; password: string },
): Promise<void> {
  await page.goto(`${runtime.consoleUrl}/console`, {
    waitUntil: "domcontentloaded",
  });
  await completeConsoleEntry(page, credentials);
}

/** Waits for the authenticated console shell without requiring admin navigation. */
export async function waitForConsoleConnected(
  page: Page,
  timeoutMs = 60_000,
): Promise<void> {
  await page
    .waitForURL(/\/console(\/|$)/, { timeout: timeoutMs })
    .catch(async (cause: unknown) => {
      throw new Error(
        `Console navigation failed at ${page.url()}: ${await page.locator("body").innerText()}`,
        { cause },
      );
    });
  const deadline = Date.now() + timeoutMs;
  let lastText = "";
  while (Date.now() < deadline) {
    lastText = await page
      .locator("body")
      .innerText()
      .catch(() => "");
    // Only the signed-in shell has the search box, and it covers the page
    // with a notice whenever it isn't connected.
    if (
      lastText.includes("Search Trellis") &&
      !lastText.includes("Reconnecting to Trellis") &&
      !lastText.includes("Can't reach Trellis")
    )
      return;
    await new Promise((resolve) => setTimeout(resolve, 250));
  }
  const preview = lastText.replace(/\s+/g, " ").trim().slice(0, 400);
  throw new Error(
    `the console did not reach the connected state (url=${page.url()}, body=${JSON.stringify(preview)})`,
  );
}

/** Waits for the authenticated console shell with its authorized navigation. */
export async function waitForConsoleReady(
  page: Page,
  timeoutMs = 60_000,
): Promise<void> {
  await waitForConsoleConnected(page, timeoutMs);
  await page
    .getByRole("link", { name: "Overview" })
    .waitFor({ state: "visible", timeout: timeoutMs });
}

/** Creates a local-password user with no role or grant: only their own account. */
export async function createOrdinaryUserWithPassword(
  runtime: TrellisTestRuntime,
  user: { username: string; password: string; name?: string },
) {
  const created = await runtime.callAdminRpc("authUsersCreate", {
    idempotencyKey: newId("idempotencyKey"),
    displayName: user.name ?? user.username,
    username: user.username,
    password: user.password,
  });
  return created.user.principalId;
}

/**
 * Signs the producer-built CLI in as the runtime administrator through the
 * device flow, allowing everything it asks for, and returns its configuration
 * directory (inside the runtime workdir) and a runner for its JSON commands.
 */
export async function loginCliAsAdministrator(
  runtime: TrellisTestRuntime,
  page: Page,
  { allowOptional = true }: { allowOptional?: boolean } = {},
): Promise<{
  directory: string;
  run: (...args: string[]) => Promise<any>;
}> {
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
  try {
    let challenge: { loginUrl: string; userCode: string } | undefined;
    for await (const line of progress) {
      if (line.startsWith("{")) {
        challenge = JSON.parse(line);
        break;
      }
    }
    assert.ok(challenge);
    await enterDeviceCode(page, challenge.loginUrl, challenge.userCode, {
      username: runtime.adminUsername,
      password: runtime.adminPassword,
    });
    await page
      .getByRole("heading", { name: /wants to use your account/ })
      .waitFor();
    // Optional access starts selected, administration aside.
    for (const checkbox of await page.getByRole("checkbox").all())
      if (await checkbox.isEnabled())
        await (allowOptional ? checkbox.check() : checkbox.uncheck());
    await page.getByRole("button", { name: "Allow", exact: true }).click();
    await confirmAdministrationIfAsked(page);
    assert.equal((await exited)[0], 0);
  } finally {
    login.kill("SIGTERM");
    progress.close();
  }
  const run = async (...args: string[]) =>
    JSON.parse(
      (
        await promisify(execFile)(binary, ["--format", "json", ...args], {
          env,
          timeout: 15_000,
        })
      ).stdout,
    );
  return { directory, run };
}
