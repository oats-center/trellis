import assert from "node:assert/strict";
import { once } from "node:events";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import { type Browser, chromium, type Page } from "playwright";
import { ulid } from "ulid";
import { build } from "vite";

import {
  apps,
  participants,
} from "../../integration/fixtures/consent-review/packages/consent-review/index.js";
import { withTrellisRuntime } from "../integration/_support/runtime.ts";
import { browserTrustEnvironment } from "../packages/trellis-testkit/src/tls_trust.ts";
import {
  browserRuntimeOptions,
  loginCliAsAdministrator,
} from "./browser_test_support.ts";
import { newId } from "@oatscenter/trellis";

type Module = {
  BrowserOAuthClient: typeof import("../packages/trellis/auth/browser/oauth.ts").BrowserOAuthClient;
};

test("the consent page offers only what the person can have, names them and each choice, and returning sign-ins skip it", async () => {
  const directory = await mkdtemp(join(tmpdir(), "trellis-consent-review-"));
  const root = fileURLToPath(new URL("../../", import.meta.url));
  try {
    const entry = join(directory, "entry.ts");
    await writeFile(
      entry,
      `export { BrowserOAuthClient } from ${JSON.stringify(`${root}/ts/packages/trellis/auth/browser/oauth.ts`)};`,
    );
    await build({
      configFile: false,
      logLevel: "error",
      build: {
        outDir: directory,
        emptyOutDir: false,
        lib: { entry, formats: ["es"], fileName: () => "app.js" },
        rollupOptions: { output: { inlineDynamicImports: true } },
      },
    });
    const source = await readFile(join(directory, "app.js"));
    const server = createServer((request, response) => {
      const script = request.url === "/app.js";
      response.writeHead(200, {
        "Content-Type": script ? "text/javascript" : "text/html",
      });
      response.end(
        script ? source : "<!doctype html><title>Consent review</title>",
      );
    });
    server.listen(0, "127.0.0.1");
    await once(server, "listening");
    const address = server.address();
    assert(address && typeof address !== "string");
    const origin = `http://127.0.0.1:${address.port}`;
    let browser: Browser | undefined;
    try {
      await withTrellisRuntime(async (runtime) => {
        await runtime.registerService({
          name: "consent-review",
          contract: participants.Provider.participant,
        });
        const password = "consent-review-password";
        const { user } = await runtime.callAdminRpc("authUsersCreate", {
          username: "asha",
          password,
          displayName: "Asha Rao",
          email: "asha@example.com",
          idempotencyKey: newId("idempotencyKey"),
        });
        const { requiredCapabilities, optionalCapabilities } =
          apps.Reviewer.request;
        const plans = optionalCapabilities.find((id) =>
          id.endsWith(":plans.edit"),
        );
        assert(plans);
        // The person may have everything the app asks for except crop plans.
        const grant = async (capabilityId: string) =>
          await runtime.callAdminRpc("authCapabilityGrantsGrant", {
            principalId: user.principalId,
            capabilityId,
            expectedRevision: 0n,
            idempotencyKey: newId("idempotencyKey"),
          });
        for (const capabilityId of [
          ...requiredCapabilities,
          ...optionalCapabilities,
        ])
          if (capabilityId !== plans) await grant(capabilityId);
        const manage = optionalCapabilities.find((id) =>
          id.endsWith(":accounts.manage"),
        );
        assert(manage);
        const ordinary = optionalCapabilities.filter((id) => id !== manage);
        const withoutPlans = ordinary.filter((id) => id !== plans);

        const register = async (
          title: string,
          impliedConsent: string[] = [],
          existing?: string,
        ) => {
          const clientId = existing ?? ulid();
          await runtime.callAdminRpc("authOAuthClientsPut", {
            clientId,
            kind: "browser",
            title,
            description: "Real browser consent review acceptance",
            redirectUris: [`${origin}/callback`],
            development: true,
            impliedConsent,
            expectedRevision: existing ? 1n : 0n,
            idempotencyKey: newId("idempotencyKey"),
          });
          return clientId;
        };
        const returning = await register("Field notes");
        const fresh = await register("Crop planner");
        const office = await register("Farm office");

        browser = await chromium.launch({
          headless: true,
          env: browserTrustEnvironment(),
        });
        const page = await browser.newPage();
        page.setDefaultTimeout(15_000);
        // Pages the browser actually showed. Approving without asking
        // redirects from the consent URL before anything renders there.
        const shown: string[] = [];
        page.on("framenavigated", (frame) => {
          if (frame === page.mainFrame()) {
            const url = new URL(frame.url());
            if (
              url.pathname === "/consent" &&
              url.searchParams.get("account") === "confirm"
            )
              shown.push("/consent?account=confirm");
            else shown.push(url.pathname);
          }
        });
        await page.goto(origin);

        /** Starts a sign-in to `clientId` asking for `optional`. */
        const signIn = async (
          clientId: string,
          optional: readonly string[],
          askAgain = false,
        ) => {
          const url = await page.evaluate(
            async ({
              issuer,
              origin,
              clientId,
              required,
              optional,
              askAgain,
            }) => {
              const module: Module = await import(`${origin}/app.js`);
              const oauth = (
                await module.BrowserOAuthClient.open({
                  issuer,
                  clientId,
                  credentialHandle: clientId,
                })
              ).unwrapOrElse((error) => {
                throw error;
              });
              const url = (
                await oauth.authorize(
                  `${origin}/callback`,
                  { required, optional },
                  { askAgain },
                )
              ).unwrapOrElse((error) => {
                throw error;
              });
              oauth.store.close();
              return url;
            },
            {
              issuer: runtime.trellisUrl,
              origin,
              clientId,
              required: requiredCapabilities,
              optional,
              askAgain,
            },
          );
          shown.length = 0;
          await page.goto(url);
          const continueLink = page.getByRole("link", {
            name: /^Continue(\s+as\s+.+)?$/,
          });
          if (await continueLink.isVisible()) {
            await continueLink.click();
          }
        };
        const returnedToApp = async () => {
          await page.waitForURL(
            (url) => url.origin === origin && url.pathname === "/callback",
          );
          const callback = new URL(page.url());
          assert(callback.searchParams.get("code"), callback.href);
        };
        const allow = async (current: Page) => {
          for (const choice of await current.getByRole("checkbox").all())
            if (await choice.isEnabled()) await choice.check();
          await current
            .getByRole("button", { name: "Allow", exact: true })
            .click();
          await returnedToApp();
        };
        const consent = page.getByRole("main");

        // First sign-in: the page asks, naming the person and each choice.
        await signIn(returning, withoutPlans);
        await page.getByLabel("Username", { exact: true }).fill("asha");
        await page.getByLabel("Password", { exact: true }).fill(password);
        await page
          .getByRole("button", { name: "Sign in", exact: true })
          .click();
        await page
          .getByRole("heading", {
            name: "Field notes wants to use your account",
          })
          .waitFor();
        const signedIn = await consent
          .getByText(/^Signed in as /)
          .textContent();
        assert.equal(signedIn?.trim(), "Signed in as Asha Rao (asha)");
        // The APIs share a "records" area, so each API heads its own.
        await consent
          .getByRole("heading", { name: "Crops", exact: true })
          .waitFor();
        // Two APIs are titled "Fields": each keeps its own section, told
        // apart by its API ID, holding only its own choices.
        const fieldsHeadings = consent.getByRole("heading", {
          name: /^Fields\b/,
        });
        await fieldsHeadings.nth(1).waitFor();
        assert.equal(await fieldsHeadings.count(), 2);
        const sections: { name: string; choices: string }[] = [];
        for (const heading of await fieldsHeadings.all())
          sections.push({
            name: (await heading.innerText()).replace(/\s+/g, " ").trim(),
            choices: await heading
              .locator("xpath=following-sibling::ul[1]")
              .innerText(),
          });
        // Each heading names the API's ID beneath the shared title.
        assert.notEqual(sections[0]?.name, sections[1]?.name);
        for (const section of sections)
          assert.match(section.name, /^Fields \S+$/, section.name);
        const holding = (title: string) =>
          sections
            .filter((section) => section.choices.includes(title))
            .map((section) => section.name);
        const fieldRecords = holding("Change field records");
        const mappedFields = holding("See mapped fields");
        assert.equal(fieldRecords.length, 1, JSON.stringify(sections));
        assert.equal(mappedFields.length, 1, JSON.stringify(sections));
        assert.notEqual(fieldRecords[0], mappedFields[0]);
        // What the app requires is listed as what approving grants, with no
        // checkbox; each optional choice has one.
        await consent.getByText("See field records", { exact: true }).waitFor();
        assert.equal(
          await consent
            .getByRole("checkbox", { name: /^See field records\b/ })
            .count(),
          0,
        );
        for (const title of ["Change field records", "See crop records"])
          await consent
            .getByRole("checkbox", { name: new RegExp(`^${title}\\b`) })
            .waitFor();
        await allow(page);

        // Signing in again with the same request skips the page.
        await signIn(returning, withoutPlans);
        await returnedToApp();
        assert(!shown.includes("/consent"), shown.join(" "));

        // So does a request whose only addition is optional access the
        // person can't be granted.
        await signIn(returning, ordinary);
        await returnedToApp();
        assert(!shown.includes("/consent"), shown.join(" "));

        // A viewer can consent to inspection, but overlapping actions
        // cannot make the responder role available.
        const viewer = "trellis.jobs.v1:viewer";
        const responder = "trellis.jobs.v1:responder";
        await grant(viewer);
        const jobs = await register("Job dashboard");
        await signIn(jobs, [viewer, responder]);
        const inspect = consent.getByRole("checkbox", {
          name: "Job viewer",
          exact: true,
        });
        await inspect.waitFor();
        assert.equal(
          await consent.getByText("Job responder", { exact: true }).count(),
          0,
        );
        await allow(page);
        await signIn(jobs, [viewer, responder]);
        await returnedToApp();
        assert(!shown.includes("/consent"), shown.join(" "));

        // Another app asking for the same never offers what the person
        // can't have, not even as a disabled choice.
        await signIn(fresh, ordinary);
        await page
          .getByRole("heading", {
            name: "Crop planner wants to use your account",
          })
          .waitFor();
        await consent
          .getByRole("checkbox", { name: /^See crop records\b/ })
          .waitFor();
        assert.equal(await consent.getByText("Change crop plans").count(), 0);
        assert.equal(
          await consent.getByText("Not available to you").count(),
          0,
        );
        await allow(page);

        // The operator allows one ordinary optional capability, one the
        // person lacks and one administrative capability. Only additional
        // choices can be cleared. Check the actual token after both flows.
        const edit = ordinary.find((id) => id.endsWith(":records.edit"));
        assert(edit);
        const trusted = await register("Trusted reviewer", [
          ...requiredCapabilities,
          edit,
          plans,
          manage,
        ]);
        const admin = await browser.newPage();
        const { run } = await loginCliAsAdministrator(runtime, admin);
        await run("sign-in", "set", "--skip-account-confirmation");
        // An unrelated edit from a client that omits this option preserves it.
        await run("sign-in", "set", "--password-min-length", "10");
        await admin.close();
        for (const mixed of [false, true]) {
          await signIn(
            trusted,
            mixed ? optionalCapabilities : [edit, plans, manage],
          );
          if (mixed) {
            await consent
              .getByRole("checkbox", { name: /^See crop records/ })
              .waitFor();
            await consent.getByRole("button", { name: "Clear all" }).click();
            await consent
              .getByRole("button", { name: "Allow", exact: true })
              .click();
          } else {
            assert(
              !shown.some((path) => path.startsWith("/consent")),
              shown.join(" "),
            );
          }
          await returnedToApp();
          const granted = await page.evaluate(
            async ({ issuer, clientId }) => {
              const module: Module = await import(`${location.origin}/app.js`);
              const oauth = (
                await module.BrowserOAuthClient.open({
                  issuer,
                  clientId,
                  credentialHandle: clientId,
                })
              ).orThrow();
              try {
                return (await oauth.complete()).orThrow().value
                  .authorizationDetails?.[0];
              } finally {
                oauth.store.close();
              }
            },
            { issuer: runtime.trellisUrl, clientId: trusted },
          );
          assert.deepEqual(granted?.required, requiredCapabilities);
          assert.deepEqual(granted?.optional.toSorted(), [edit, manage].sort());
        }

        // Remembered answers also settle the remaining choices. The same
        // sign-in setting applies to another registered app in this browser.
        await signIn(trusted, optionalCapabilities);
        await returnedToApp();
        assert(
          !shown.some((path) => path.startsWith("/consent")),
          shown.join(" "),
        );
        await signIn(returning, ordinary);
        await returnedToApp();
        assert(
          !shown.some((path) => path.startsWith("/consent")),
          shown.join(" "),
        );

        await run("sign-in", "set", "--no-skip-account-confirmation");
        await signIn(returning, ordinary);
        await returnedToApp();
        assert(shown.includes("/consent?account=confirm"), shown.join(" "));

        // Removing preapproval while the form is open requires a fresh
        // decision. The previous form never asked about field edits.
        await signIn(trusted, optionalCapabilities, true);
        const fieldEdit = consent.getByRole("checkbox", {
          name: /^Change field records/,
        });
        await consent
          .getByRole("checkbox", { name: /^See crop records/ })
          .waitFor();
        assert.equal(await fieldEdit.count(), 0);
        await register(
          "Trusted reviewer",
          [...requiredCapabilities, manage],
          trusted,
        );
        await page.getByRole("button", { name: "Allow", exact: true }).click();
        await fieldEdit.waitFor();
        await allow(page);

        // Once the person may have crop plans, the returning app asks about it.
        await grant(plans);
        await signIn(returning, ordinary);
        await consent
          .getByRole("checkbox", { name: /^Change crop plans\b/ })
          .waitFor();
        assert(
          shown.some((entry) => entry.startsWith("/consent")),
          shown.join(" "),
        );
        await allow(page);

        // Administration starts checked like any other optional access.
        // Declined, it starts unchecked when the app asks again.
        const administration = consent.getByRole("checkbox", {
          name: /^Manage accounts\b/,
        });
        await signIn(office, [manage]);
        await administration.waitFor();
        assert.equal(await administration.isChecked(), true);
        await administration.uncheck();
        await page.getByRole("button", { name: "Allow", exact: true }).click();
        await returnedToApp();
        await signIn(office, [manage], true);
        await administration.waitFor();
        assert.equal(await administration.isChecked(), false);
      }, browserRuntimeOptions());
    } finally {
      await browser?.close();
      await new Promise<void>((resolve, reject) =>
        server.close((error) => (error ? reject(error) : resolve())),
      );
    }
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});
