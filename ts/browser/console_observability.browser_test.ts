// Console observability journeys. Real runtime, real generated client.

import assert from "node:assert/strict";
import { test } from "node:test";
import { AckPolicy, jetstreamManager } from "@nats-io/jetstream";
import { ulid } from "ulid";

import {
  apps,
  participants,
} from "../../integration/fixtures/runtime/packages/runtime-trellis/index.js";
import { Result, newId } from "@oatscenter/trellis";
import { TrellisService } from "@oatscenter/trellis/service";
import type { TrellisTestRuntime } from "@oatscenter/trellis-testkit";
import { API as eventsApi } from "../packages/trellis/internal_sdk/generated/apis/events/mod.js";
import { adminParticipant } from "../packages/trellis-testkit/src/admin/methods.ts";
import { withTrellisRuntime } from "../integration/_support/runtime.ts";
import {
  browserRuntimeOptions,
  completeConsoleEntry,
  createOrdinaryUserWithPassword,
  launchProfile,
  openConsole,
} from "./browser_test_support.ts";
import {
  assertNoBrowserErrors,
  captureBrowserErrors,
  fixtureName,
  openConsoleAsRuntimeAdmin,
  waitForConsoleShell,
  wireNatsGate,
} from "./console_test_support.ts";

/**
 * Seeds a connected service provider so jobs, events, and health have real
 * records. The returned handle must stop before runtime teardown.
 */
async function seedProvider(
  runtime: TrellisTestRuntime,
  label: string,
  holdWork?: Promise<void>,
) {
  const displayName = fixtureName(label);
  const key = await runtime.registerService({
    name: displayName,
    contract: participants.Provider.participant,
    deployment: displayName,
    // Tests seed several of these side by side, one deployment each.
    acknowledgeSharedApis: true,
  });
  const service = await TrellisService.connect({
    trellisUrl: runtime.trellisUrl,
    participant: participants.Provider.participant,
    name: displayName,
    seed: key.seed,
  }).orThrow();
  await service.handleEcho(({ input }) => Result.ok(input));
  service.jobs.work.handle(async ({ job }) => {
    if (holdWork && job.payload.value === "running") await holdWork;
    return Result.ok(job.payload);
  });
  // A job type whose every job fails, beside the one that succeeds.
  service.jobs.replayWork.handle(() => {
    throw new Error("replay work always fails");
  });
  void service.wait().catch(() => {});
  return {
    deploymentId: key.deploymentId,
    displayName,
    service,
    async stop() {
      await service.stop();
    },
  };
}

const EVENTS_QUERY = eventsApi.actions["rpc:Query"].subject;
const EVENTS_METRICS = eventsApi.actions["rpc:Metrics"].subject;
const EVENTS_DIAGNOSTICS = eventsApi.actions["rpc:Diagnostics"].subject;
const EVENTS_CONSUMERS_QUERY = eventsApi.actions["rpc:Consumers.Query"].subject;
const EVENTS_CONSUMERS_INSPECT =
  eventsApi.actions["rpc:Consumers.Inspect"].subject;
const EVENTS_DEAD_LETTERS_QUERY =
  eventsApi.actions["rpc:DeadLetters.Query"].subject;
const EVENTS_DEAD_LETTERS_INSPECT =
  eventsApi.actions["rpc:DeadLetters.Inspect"].subject;
const EVENTS_DEAD_LETTERS_DISMISS =
  eventsApi.actions["rpc:DeadLetters.Dismiss"].subject;
const EVENTS_PAGE_QUERIES = [
  EVENTS_QUERY,
  EVENTS_METRICS,
  EVENTS_DIAGNOSTICS,
  EVENTS_CONSUMERS_QUERY,
  EVENTS_CONSUMERS_INSPECT,
  EVENTS_DEAD_LETTERS_QUERY,
  EVENTS_DEAD_LETTERS_INSPECT,
];

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

test("Jobs keeps the state summary across filters and restores all types on return to Overview", async () => {
  await withTrellisRuntime(async (runtime) => {
    const hold = Promise.withResolvers<void>();
    const seeded = await seedProvider(runtime, "jobs-overview", hold.promise);
    try {
      const work = await seeded.service.jobs.work
        .create({ value: "completed" })
        .orThrow();
      await work.wait().orThrow();
      const replay = await seeded.service.jobs.replayWork
        .create({ value: "fails" })
        .orThrow();
      await replay.wait();
      await seeded.service.jobs.work.create({ value: "running" }).orThrow();
      const queued = await seeded.service.jobs.work
        .create({ value: "queued" })
        .orThrow();

      const context = await launchProfile(runtime);
      try {
        const page = await context.newPage();
        const errors = await captureBrowserErrors(page);
        await openConsoleAsRuntimeAdmin(page, runtime);
        await page.goto(`${runtime.consoleUrl}/console/admin/jobs`, {
          waitUntil: "domcontentloaded",
        });
        await waitForConsoleShell(page);
        const main = page.locator("main");
        const summary = main.locator('[aria-label="Jobs status summary"]');
        const failed = summary
          .getByRole("button", { name: /Needs attention/ })
          .filter({ hasText: "1 failed" });
        const finished = summary.getByRole("button", { name: /Finished/ });
        const overview = main.getByRole("tab", { name: "Overview" });
        const completedRow = main.locator(
          `a[href="/console/admin/jobs/${encodeURIComponent(work.id)}"]`,
        );
        await failed.waitFor({ state: "visible", timeout: 30_000 });
        const waiting = summary.getByRole("button", { name: /Waiting/ });
        await waiting.click();
        const queuedRow = main
          .getByRole("row")
          .filter({ has: page.locator(`a[href$="/jobs/${queued.id}"]`) });
        await queuedRow
          .filter({ hasText: /Last check-in for this queue/ })
          .waitFor();
        const serviceLink = queuedRow.getByRole("link", {
          name: seeded.displayName,
        });
        assert.equal(
          await serviceLink.getAttribute("href"),
          `/console/admin/services/${seeded.deploymentId}`,
        );
        hold.resolve();
        await finished.click();
        await completedRow.waitFor({ state: "visible", timeout: 30_000 });
        assert.equal(
          await main
            .locator(
              `a[href="/console/admin/jobs/${encodeURIComponent(replay.id)}"]`,
            )
            .count(),
          0,
        );
        // The list is filtered by state but the summary still includes failures.
        await failed.waitFor({ state: "visible", timeout: 15_000 });

        await overview.click();
        await main.getByRole("button", { name: "Work", exact: true }).click();
        await main
          .locator(".trellis-chip.active", { hasText: "Work" })
          .waitFor({ state: "visible", timeout: 15_000 });
        await completedRow.waitFor({ state: "visible", timeout: 30_000 });
        await summary
          .getByText("All good", { exact: true })
          .waitFor({ state: "visible", timeout: 15_000 });
        await overview.click();
        await failed.waitFor({ state: "visible", timeout: 15_000 });
        await failed.click();
        await main
          .locator(
            `a[href="/console/admin/jobs/${encodeURIComponent(replay.id)}"]`,
          )
          .waitFor({ state: "visible", timeout: 30_000 });
        await assertNoBrowserErrors(errors);
      } finally {
        await context.close();
      }
    } finally {
      hold.resolve();
      await seeded.stop();
    }
  }, browserRuntimeOptions());
});

test("Jobs connects the root, siblings and descendants beyond the inspection sample", async () => {
  await withTrellisRuntime(async (runtime) => {
    const name = fixtureName("lineage");
    const identity = await runtime.registerService({
      name,
      contract: participants.Provider.participant,
      deployment: name,
    });
    const service = await TrellisService.connect({
      trellisUrl: runtime.trellisUrl,
      name,
      seed: identity.seed,
      participant: participants.Provider.participant,
    }).orThrow();
    const ids = new Map<string, string>();
    try {
      await service.handleEcho(({ input }) => Result.ok(input));
      service.jobs.replayWork.handle(({ job }) =>
        Promise.resolve(Result.ok(job.payload)),
      );
      service.jobs.work.handle(async ({ job }) => {
        const key = job.payload.value;
        ids.set(key, job.ref.id);
        if (key === "sibling-3") throw new Error("One branch failed");
        const children =
          key === "root"
            ? ["middle", ...Array.from({ length: 9 }, (_, i) => "sibling-" + i)]
            : key === "middle"
              ? ["child"]
              : key === "child"
                ? ["leaf"]
                : [];
        for (const value of children)
          await service.jobs.work.create({ value }).orThrow();
        return Result.ok(job.payload);
      });
      void service.wait().catch(() => {});
      const root = await service.jobs.work.create({ value: "root" }).orThrow();
      const other = await service.jobs.work
        .create({ value: "independent" })
        .orThrow();
      const admin = await runtime.connectClient({
        name: "family-reader",
        contract: adminParticipant,
      });
      await runtime.waitFor(
        async () => {
          const result = await admin.jobsQuery({ search: root.id }).orThrow();
          return (
            result.items.length === 13 &&
            result.items.every(
              (item) =>
                item.state === "completed" ||
                item.state === "failed" ||
                item.state === "dead",
            )
          );
        },
        { timeoutMs: 30000 },
      );
      const middle = ids.get("middle")!;
      const leaf = ids.get("leaf")!;
      const context = await launchProfile(runtime);
      try {
        const page = await context.newPage();
        const errors = await captureBrowserErrors(page);
        await openConsoleAsRuntimeAdmin(page, runtime);
        await page.goto(`${runtime.consoleUrl}/console/admin/jobs/${middle}`, {
          waitUntil: "domcontentloaded",
        });
        await waitForConsoleShell(page);
        const graph = page.getByRole("navigation", { name: "Job family" });
        const link = (id: string) => graph.locator(`a[href$="/${id}"]`);
        await runtime.waitFor(
          async () => (await graph.getByRole("link").count()) === 13,
        );
        await page
          .getByRole("button", { name: "Fit all", exact: true })
          .click();
        await runtime.waitFor(async () =>
          graph.evaluate(
            (el) =>
              el.scrollWidth <= el.clientWidth + 1 &&
              el.scrollHeight <= el.clientHeight + 1,
          ),
        );
        await page
          .getByRole("button", { name: "Center job", exact: true })
          .click();
        assert.equal(await link(other.id).count(), 0);
        assert.match(await link(root.id).innerText(), /Parent/);
        assert.match(await link(leaf).innerText(), /Grandchild/);
        assert.match(
          await link(ids.get("sibling-3")!).innerText(),
          /Sibling[\s\S]*Failed/,
        );
        assert.equal(await link(middle).getAttribute("aria-current"), "page");
        await link(leaf).click();
        await page
          .getByLabel("Input as JSON", { exact: true })
          .filter({ hasText: "leaf" })
          .waitFor();
        await graph.getByRole("link", { name: /Grandparent/ }).waitFor();
        assert.equal(await link(leaf).getAttribute("aria-current"), "page");
        await assertNoBrowserErrors(errors);
      } finally {
        await context.close();
      }
    } finally {
      await service.stop();
    }
  }, browserRuntimeOptions());
});

test("Security audit follows a failed password attempt to the successful retry and actor activity", async () => {
  await withTrellisRuntime(async (runtime) => {
    const context = await launchProfile(runtime);
    try {
      const page = await context.newPage();
      const errors = await captureBrowserErrors(page);
      await runtime.ensureAdmin();
      await page.goto(`${runtime.consoleUrl}/console`);
      const rejected = "wrong-" + ulid();
      await page
        .getByLabel("Username", { exact: true })
        .fill(runtime.adminUsername);
      await page.getByLabel("Password", { exact: true }).fill(rejected);
      await page.getByRole("button", { name: "Sign in", exact: true }).click();
      await page.waitForURL(
        (url) => url.searchParams.get("error") === "login_failed",
      );
      await completeConsoleEntry(page, {
        username: runtime.adminUsername,
        password: runtime.adminPassword,
      });
      await page.goto(`${runtime.consoleUrl}/console/admin/audit`, {
        waitUntil: "domcontentloaded",
      });
      await waitForConsoleShell(page);
      const main = page.getByRole("main");
      await main
        .getByRole("button", { name: "Failed sign-ins", exact: true })
        .click();
      await main
        .getByRole("button", {
          name: /Failed sign-in.*Password.*Incorrect username or password.*Unverified/,
        })
        .click();
      const data = main.getByLabel("Event data as JSON", { exact: true });
      const references = main.getByText("IDs and event data", { exact: true });
      const account = main.locator("dl").getByRole("link").first();
      await account.waitFor();
      const accountName = await account.innerText();
      await references.click();
      const failure = JSON.parse(await data.innerText());
      assert.ok(!JSON.stringify(failure).includes(rejected));
      await main.getByRole("button", { name: "Follow session" }).click();
      const signIn = main
        .getByRole("button", { name: /Password sign-in/ })
        .first();
      await signIn.click();
      await references.click();
      const payload = JSON.parse(await data.innerText());
      assert.equal(failure.sessionId, payload[0]);
      assert.equal(failure.attemptedPrincipalId, payload[1]);
      const actor = payload[1];
      await main.getByRole("button", { name: "Show actor activity" }).click();
      await main
        .getByRole("button", { name: /App access approved/ })
        .first()
        .click();
      await main
        .locator("dl")
        .getByRole("link", { name: accountName })
        .waitFor();
      await main
        .locator("dl")
        .getByText("Trellis Console", { exact: true })
        .waitFor();
      await main.getByRole("button", { name: "Clear filters" }).click();
      const search = main.getByRole("searchbox", { name: "Search audit log" });
      await search.fill(ulid());
      await search.press("Enter");
      await main.getByText("No matching events").waitFor();
      await search.fill(actor);
      await search.press("Enter");
      await signIn.click();
      await account.click();
      await page.waitForURL((url) => url.searchParams.get("userId") === actor);
      await main
        .getByRole("heading", { name: accountName, exact: true, level: 1 })
        .waitFor();
      await assertNoBrowserErrors(errors);
    } finally {
      await context.close();
    }
  }, browserRuntimeOptions());
});

test("B41 Events renders its primary query table", async () => {
  await withTrellisRuntime(async (runtime) => {
    const seeded = await seedProvider(runtime, "b41-provider");
    try {
      await seeded.service.publishChanged({ value: "b41-event" }).orThrow();
      const context = await launchProfile(runtime);
      try {
        const page = await context.newPage();
        const errors = await captureBrowserErrors(page);
        await openConsoleAsRuntimeAdmin(page, runtime);
        await assertNoBrowserErrors(errors);
        await page.goto(`${runtime.consoleUrl}/console/admin/events`, {
          waitUntil: "domcontentloaded",
        });
        await waitForConsoleShell(page);
        const main = page.locator("main");
        await main
          .getByRole("heading", {
            name: "Events",
            exact: true,
            level: 1,
          })
          .waitFor({ state: "visible", timeout: 30_000 });
        // Choosing an event type on the overview opens the log filtered to
        // it; the filter sends only its identity, while the metrics row it
        // comes from carries bigint counts.
        const eventType = main
          .locator(".event-types button")
          .filter({ hasText: "Changed" })
          .first();
        await eventType.waitFor({ state: "visible", timeout: 30_000 });
        const typeName = await eventType.locator("strong").innerText();
        await eventType.click();
        await main
          .getByRole("tab", { name: "Event log", selected: true })
          .waitFor({ state: "visible", timeout: 15_000 });
        await main
          .locator(".trellis-chip.active", { hasText: typeName })
          .waitFor({ state: "visible", timeout: 15_000 });
        await main
          .locator(
            `tbody tr[data-event-type="localhost/runtime-trellis.runtime@v1 / Changed"][data-publisher="${seeded.deploymentId}"]`,
          )
          .first()
          .waitFor({ state: "visible", timeout: 30_000 });
        assert.equal(new URL(page.url()).searchParams.get("view"), "log");
        await assertNoBrowserErrors(errors);
      } finally {
        await context.close();
      }
    } finally {
      await seeded.stop();
    }
  }, browserRuntimeOptions());
});

test("N13 Events refreshes a verified provider event during continuous publication", async () => {
  await withTrellisRuntime(async (runtime) => {
    const seeded = await seedProvider(runtime, "n13-provider");
    try {
      const context = await launchProfile(runtime);
      try {
        const page = await context.newPage();
        await openConsoleAsRuntimeAdmin(page, runtime);
        await page.goto(
          `${runtime.consoleUrl}/console/admin/events?focus=all`,
          {
            waitUntil: "domcontentloaded",
          },
        );
        await waitForConsoleShell(page);
        const main = page.locator("main");
        await main.getByText("Recent events", { exact: true }).first().waitFor({
          state: "visible",
          timeout: 30_000,
        });
        await main
          .getByText(/^Updated /)
          .first()
          .waitFor({
            state: "visible",
            timeout: 30_000,
          });
        await main.getByText("Live", { exact: true }).first().waitFor({
          state: "visible",
          timeout: 30_000,
        });
        const publishedEvent = main.locator(
          `tbody tr[data-event-type="localhost/runtime-trellis.runtime@v1 / Changed"][data-publisher="${seeded.deploymentId}"]`,
        );
        assert.deepEqual(await publishedEvent.count(), 0);

        let stopProducing = false;
        let producerDone = false;
        const producer = (async () => {
          try {
            for (let index = 0; !stopProducing; index++) {
              await seeded.service
                .publishChanged({
                  value: `n13-event-${index}`,
                })
                .orThrow();
              await new Promise((resolve) => setTimeout(resolve, 75));
            }
          } finally {
            producerDone = true;
          }
        })();
        try {
          await Promise.race([
            publishedEvent.first().waitFor({
              state: "visible",
              timeout: 20_000,
            }),
            producer,
          ]);
          await publishedEvent
            .first()
            .getByText("Verified", { exact: true })
            .waitFor({
              state: "visible",
              timeout: 5_000,
            });
          assert.deepEqual(producerDone, false);
        } finally {
          stopProducing = true;
          await producer;
        }
      } finally {
        await context.close();
      }
    } finally {
      await seeded.stop();
    }
  }, browserRuntimeOptions());
});

test("B44 Health renders its real participant query", async () => {
  await withTrellisRuntime(async (runtime) => {
    const seeded = await seedProvider(runtime, "b44-provider");
    try {
      const context = await launchProfile(runtime);
      try {
        const page = await context.newPage();
        const errors = await captureBrowserErrors(page);
        await openConsoleAsRuntimeAdmin(page, runtime);
        await assertNoBrowserErrors(errors);
        await page.goto(`${runtime.consoleUrl}/console/admin/health-events`, {
          waitUntil: "domcontentloaded",
        });
        await waitForConsoleShell(page);
        const main = page.locator("main");
        await main
          .getByRole("heading", {
            name: "Health",
            exact: true,
          })
          .waitFor({ state: "visible", timeout: 30_000 });
        const provider = main.getByRole("row").filter({
          has: page.getByRole("button", { name: seeded.displayName }),
        });
        await provider
          .getByRole("cell", { name: "1 of 1 running", exact: true })
          .waitFor({ state: "visible", timeout: 30_000 });
        // Storage reports this installation's measured streams and databases.
        const storage = main.getByTestId("storage");
        // A switched label can mislead an operator into believing that
        // application history expires with the much shorter Health stream.
        const nc = await runtime.connectNats();
        try {
          const { streams } = await jetstreamManager(nc);
          for (const [name, label, unit] of [
            ["trellis", "Event stream", "days"],
            ["TRELLIS_HEALTH", "Health reports", "hours"],
          ] as const) {
            const { config } = await streams.info(name);
            const hours = config.max_age / 3_600_000_000_000;
            const duration = unit === "days" ? hours / 24 : hours;
            const row = storage.getByRole("row").filter({ hasText: label });
            await row
              .getByRole("cell", { name: `${duration} ${unit}`, exact: true })
              .waitFor({ state: "visible" });
            assert.match(await row.innerText(), /\d B|KB|MB|GB/);
          }
        } finally {
          await nc.close();
        }
        await storage
          .getByRole("row")
          .filter({ hasText: "Event history" })
          .waitFor({ state: "visible" });
        // NATS storage shows what Trellis stores and reserves against the
        // broker's limit, which a test broker on a large disk keeps healthy.
        const jetstream = storage.getByTestId("jetstream");
        await jetstream.waitFor({ state: "visible" });
        assert.match(
          await jetstream.innerText(),
          /Server storage\s+[\d.]+ \w?B used, [\d.]+ \w?B reserved of [\d.]+ \w?B/,
        );
        assert.match(await jetstream.innerText(), /Healthy/);
        await assertNoBrowserErrors(errors);
      } finally {
        await context.close();
      }
    } finally {
      await seeded.stop();
    }
  }, browserRuntimeOptions());
});

test("B45 a completed job appears during continuous updates", async () => {
  await withTrellisRuntime(async (runtime) => {
    const seeded = await seedProvider(runtime, "b45-provider");
    try {
      const context = await launchProfile(runtime);
      try {
        const page = await context.newPage();
        await openConsoleAsRuntimeAdmin(page, runtime);
        await page.goto(`${runtime.consoleUrl}/console/admin/jobs`, {
          waitUntil: "domcontentloaded",
        });
        await waitForConsoleShell(page);
        const main = page.locator("main");
        await main.getByText("Job types", { exact: true }).first().waitFor({
          state: "visible",
          timeout: 30_000,
        });

        await main
          .getByRole("button", { name: /Finished/ })
          .first()
          .click();
        await main.locator(".jobs-updated").waitFor({ state: "visible" });
        await main.getByText("Live", { exact: true }).first().waitFor({
          state: "visible",
          timeout: 10_000,
        });
        let producerDone = false;
        let stopProducer = false;
        const createdJobIds = new Set<string>();
        let firstCreated = () => {};
        let firstCompletion: Promise<unknown> | undefined;
        const firstJob = new Promise<void>((resolve) => {
          firstCreated = resolve;
        });
        const producer = (async () => {
          try {
            for (let index = 0; !stopProducer; index += 1) {
              const created = await seeded.service.jobs.work
                .create({
                  value: `b45-${index}`,
                })
                .orThrow();
              createdJobIds.add(created.id);
              if (index === 0) {
                firstCompletion = created.wait().orThrow();
                firstCreated();
              }
              await new Promise((resolve) => setTimeout(resolve, 75));
            }
          } finally {
            producerDone = true;
          }
        })();
        try {
          await Promise.race([firstJob, producer]);
          await Promise.race([firstCompletion!, producer]);
          const visibleProduced = async () => {
            const hrefs = await main
              .locator('a[href^="/console/admin/jobs/"]')
              .evaluateAll((links) =>
                links.map((link) => link.getAttribute("href")),
              );
            return hrefs.some(
              (href) =>
                href !== null &&
                createdJobIds.has(
                  decodeURIComponent(href.slice("/console/admin/jobs/".length)),
                ),
            );
          };
          try {
            await Promise.race([
              runtime.waitFor(visibleProduced, { timeoutMs: 20_000 }),
              producer,
            ]);
          } catch (cause) {
            const liveMatch = await visibleProduced();
            const status = await main
              .locator(".jobs-updated")
              .allTextContents();
            await main
              .getByRole("button", { name: "Refresh", exact: true })
              .first()
              .click();
            let manualMatch = false;
            try {
              await runtime.waitFor(visibleProduced, { timeoutMs: 8_000 });
              manualMatch = true;
            } catch {
              /* Preserve the original failure. */
            }
            console.error("B45 persisted-visibility check", {
              producedCount: createdJobIds.size,
              liveMatch,
              manualMatch,
              status,
            });
            throw cause;
          }
          assert.deepEqual(
            producerDone,
            false,
            "a job must appear while the producer is still active",
          );
        } finally {
          stopProducer = true;
          await producer;
        }
      } finally {
        await context.close();
      }
    } finally {
      await seeded.stop();
    }
  }, browserRuntimeOptions());
});

test("B47 overview refresh shows a service that connected after the first load", async () => {
  await withTrellisRuntime(async (runtime) => {
    const context = await launchProfile(runtime);
    try {
      const page = await context.newPage();
      const errors = await captureBrowserErrors(page);
      await openConsoleAsRuntimeAdmin(page, runtime);
      await assertNoBrowserErrors(errors);
      await page.goto(`${runtime.consoleUrl}/console/admin`, {
        waitUntil: "domcontentloaded",
      });
      await waitForConsoleShell(page);
      const main = page.locator("main");
      await main
        .getByRole("heading", { name: "Overview", exact: true })
        .waitFor({ state: "visible", timeout: 30_000 });

      await main
        .getByText(/^Updated /)
        .first()
        .waitFor({
          state: "visible",
          timeout: 30_000,
        });
      // A newly connected service adds a session; Refresh must show it.
      const sessionsTile = main.getByRole("link", { name: /^Sessions\b/ });
      const sessionCount = async () =>
        Number(/Sessions\s+(\d+)/.exec(await sessionsTile.innerText())?.[1]);
      await runtime.waitFor(async () => Number.isFinite(await sessionCount()));
      const before = await sessionCount();
      const fresh = await seedProvider(runtime, "b47-fresh-instance");
      try {
        await runtime.waitFor(
          async () => {
            await main
              .getByRole("button", { name: "Refresh", exact: true })
              .click();
            return (await sessionCount()) > before;
          },
          { timeoutMs: 30_000 },
        );
        await assertNoBrowserErrors(errors);
      } finally {
        await fresh.stop();
      }
    } finally {
      await context.close();
    }
  }, browserRuntimeOptions());
});

test("Z10 Events visibility recovery refreshes a retained notification", async () => {
  await withTrellisRuntime(async (runtime) => {
    const seeded = await seedProvider(runtime, "z10-provider");
    try {
      const context = await launchProfile(runtime);
      try {
        const page = await context.newPage();
        await openConsoleAsRuntimeAdmin(page, runtime);
        await page.goto(
          `${runtime.consoleUrl}/console/admin/events?focus=all`,
          { waitUntil: "domcontentloaded" },
        );
        await waitForConsoleShell(page);
        const main = page.locator("main");
        await main.getByText("Recent events", { exact: true }).first().waitFor({
          state: "visible",
          timeout: 30_000,
        });
        await main.getByText("Live", { exact: true }).first().waitFor({
          state: "visible",
          timeout: 30_000,
        });
        const publishedEvent = main.locator(
          `tbody tr[data-event-type="localhost/runtime-trellis.runtime@v1 / Changed"][data-publisher="${seeded.deploymentId}"]`,
        );
        assert.deepEqual(await publishedEvent.count(), 0);

        await page.evaluate(() => {
          Object.defineProperty(document, "visibilityState", {
            configurable: true,
            get: () => "hidden",
          });
          Object.defineProperty(document, "hidden", {
            configurable: true,
            get: () => true,
          });
          document.dispatchEvent(new Event("visibilitychange"));
        });
        await seeded.service
          .publishChanged({ value: `z10-event-${ulid()}` })
          .orThrow();
        await new Promise((resolve) => setTimeout(resolve, 500));
        assert.deepEqual(
          await publishedEvent.count(),
          0,
          "a hidden page must not apply the snapshot until it is visible again",
        );

        await page.evaluate(() => {
          Object.defineProperty(document, "visibilityState", {
            configurable: true,
            get: () => "visible",
          });
          Object.defineProperty(document, "hidden", {
            configurable: true,
            get: () => false,
          });
          document.dispatchEvent(new Event("visibilitychange"));
        });
        await publishedEvent.first().waitFor({
          state: "visible",
          timeout: 60_000,
        });
      } finally {
        await context.close();
      }
    } finally {
      await seeded.stop();
    }
  }, browserRuntimeOptions());
});

test("Z06 permitted Events data survives denied consumer-management authority", async () => {
  await withTrellisRuntime(async (runtime) => {
    await runtime.ensureAdmin();
    const credentials = {
      username: `z06-${ulid().toLowerCase().slice(-8)}`,
      password: "z06-ordinary-password",
    };
    const principalId = await createOrdinaryUserWithPassword(
      runtime,
      credentials,
    );
    for (const capabilityId of [
      "trellis.events.v1:events.query",
      "trellis.events.v1:metrics.read",
    ]) {
      const current = await runtime.callAdminRpc("authCapabilityGrantsList", {
        principalId,
        capabilityId,
      });
      await runtime.callAdminRpc("authCapabilityGrantsGrant", {
        principalId,
        capabilityId,
        expectedRevision: current.items[0]?.revision ?? 0n,
        idempotencyKey: newId("idempotencyKey"),
      });
    }
    const seeded = await seedProvider(runtime, "z06-provider");
    const marker = `z06-event-${ulid()}`;
    try {
      await seeded.service.publishChanged({ value: marker }).orThrow();
      const reader = await runtime.connectClient({
        name: fixtureName("z06-reader"),
        contract: apps.Observer.request,
      });
      await runtime.waitFor(
        async () => {
          const items = (
            await reader
              .eventsQuery({
                publisherDeploymentId: seeded.deploymentId,
                window: "1h",
              })
              .orThrow()
          ).items;
          return items.length > 0 ? true : undefined;
        },
        { timeoutMs: 30_000 },
      );

      const context = await launchProfile(runtime);
      try {
        const page = await context.newPage();
        const errors = await captureBrowserErrors(page);
        await openConsole(page, runtime, credentials);
        await waitForConsoleShell(page);
        await page.getByRole("button", { name: "Open user menu" }).click();
        await page.getByText("Member", { exact: true }).first().waitFor({
          state: "visible",
          timeout: 30_000,
        });

        await assertNoBrowserErrors(errors);
        await page.goto(
          `${runtime.consoleUrl}/console/admin/events?focus=all`,
          { waitUntil: "domcontentloaded" },
        );
        await waitForConsoleShell(page);
        const main = page.locator("main");
        await main
          .getByRole("heading", {
            name: "Events",
            exact: true,
            level: 1,
          })
          .waitFor({ state: "visible", timeout: 30_000 });
        const publishedEvent = main.locator(
          `tbody tr[data-event-type="localhost/runtime-trellis.runtime@v1 / Changed"][data-publisher="${seeded.deploymentId}"]`,
        );
        await publishedEvent.first().waitFor({
          state: "visible",
          timeout: 30_000,
        });

        const ledger = main.locator('[aria-label="Event health summary"]');
        const consumers = ledger.locator("button").filter({
          hasText: "Services behind",
        });
        await runtime.waitFor(
          async () =>
            (await consumers.locator("strong").innerText()).trim() ===
            "Unavailable",
          { timeoutMs: 15_000 },
        );
        assert.deepEqual(
          await consumers.locator("small").innerText(),
          "Unavailable right now",
        );
        const eventFlow = ledger.locator("button").filter({
          hasText: "Published",
        });
        const eventTotal = Number(
          (await eventFlow.locator("strong").innerText()).trim(),
        );
        assert(
          Number.isFinite(eventTotal) && eventTotal > 0,
          "the permitted metrics summary stays numeric while consumers are denied",
        );
        await main
          .getByRole("button", { name: "Refresh", exact: true })
          .click();
        await publishedEvent.first().waitFor({ state: "visible" });
        await runtime.waitFor(
          async () =>
            (await consumers.locator("strong").innerText()).trim() ===
            "Unavailable",
          { timeoutMs: 15_000 },
        );
        assert.deepEqual(
          await consumers.locator("small").innerText(),
          "Unavailable right now",
        );
        assert.deepEqual(new URL(page.url()).pathname, "/console/admin/events");
        assert.deepEqual(await page.getByText("Sign in required").count(), 0);
        await assertNoBrowserErrors(errors);
      } finally {
        await context.close();
      }
    } finally {
      await seeded.stop();
    }
  }, browserRuntimeOptions());
});

test("Z07 deferred page refresh stays single-flight under live invalidation", async () => {
  await withTrellisRuntime(async (runtime) => {
    const seeded = await seedProvider(runtime, "z07-deferred-provider");
    try {
      const context = await launchProfile(runtime);
      try {
        const page = await context.newPage();
        const errors = await captureBrowserErrors(page);
        const wired = await wireNatsGate(page);
        try {
          await openConsoleAsRuntimeAdmin(page, runtime);
          await assertNoBrowserErrors(errors);
          await page.goto(
            `${runtime.consoleUrl}/console/admin/events?focus=all`,
            { waitUntil: "domcontentloaded" },
          );
          await waitForConsoleShell(page);
          const main = page.locator("main");
          await main
            .getByRole("heading", {
              name: "Events",
              exact: true,
              level: 1,
            })
            .waitFor({ state: "visible", timeout: 30_000 });
          await main.getByText("Live", { exact: true }).first().waitFor({
            state: "visible",
            timeout: 30_000,
          });
          await main
            .getByText(/^Updated /)
            .first()
            .waitFor({
              state: "visible",
              timeout: 30_000,
            });
          // Let the initial Live-watch onOpen coalesced refresh (250ms) finish
          // so it cannot fire mid-click, claim the armed gate, and disable the
          // Refresh button until rpcTimeout expires.
          await sleep(400);
          const refreshButton = main.getByRole("button", {
            name: "Refresh",
            exact: true,
          });
          await runtime.waitFor(
            async () => ((await refreshButton.isEnabled()) ? true : undefined),
            { timeoutMs: 15_000 },
          );

          const mark = wired.gate.requestMark();
          const held = wired.gate.armNextReply(EVENTS_QUERY);
          await refreshButton.click();
          await held;
          await wired.gate.waitHeld();
          for (let index = 0; index < 3; index++) {
            await seeded.service
              .publishChanged({
                value: `z07-held-${index}-${ulid()}`,
              })
              .orThrow();
          }
          await sleep(400);
          assert.deepEqual(
            wired.gate.requestsSince(mark, [EVENTS_QUERY]),
            1,
            "live invalidations must not start a second Query group",
          );

          const trailing = wired.gate.armNextReply(EVENTS_QUERY);
          wired.releaseToPage();
          await trailing;
          assert.deepEqual(
            wired.gate.requestsSince(mark, [EVENTS_QUERY]),
            2,
            "exactly one trailing Query group follows the held refresh",
          );
          wired.releaseToPage();
          await main
            .getByText(/^Updated /)
            .first()
            .waitFor({
              state: "visible",
              timeout: 30_000,
            });
          await assertNoBrowserErrors(errors);
        } finally {
          wired.gate.dispose();
        }
      } finally {
        await context.close();
      }
    } finally {
      await seeded.stop();
    }
  }, browserRuntimeOptions());
});

test("Z08 page discards superseded results and drains the latest query", async () => {
  await withTrellisRuntime(async (runtime) => {
    const seededA = await seedProvider(runtime, "z08-a");
    const seededB = await seedProvider(runtime, "z08-b");
    try {
      // Publish before the page loads and confirm projection through the
      // ordinary generated query, so establishing the initial rows does not
      // depend on a first live invalidation racing the initial snapshot.
      await seededA.service
        .publishChanged({ value: `z08-a-${ulid()}` })
        .orThrow();
      await seededB.service
        .publishChanged({ value: `z08-b-${ulid()}` })
        .orThrow();
      const reader = await runtime.connectClient({
        name: fixtureName("z08-reader"),
        contract: apps.Observer.request,
      });
      await runtime.waitFor(
        async () => {
          const a = (
            await reader
              .eventsQuery({
                publisherDeploymentId: seededA.deploymentId,
                window: "1h",
              })
              .orThrow()
          ).items;
          const b = (
            await reader
              .eventsQuery({
                publisherDeploymentId: seededB.deploymentId,
                window: "1h",
              })
              .orThrow()
          ).items;
          return a.length > 0 && b.length > 0 ? true : undefined;
        },
        { timeoutMs: 60_000 },
      );

      const context = await launchProfile(runtime);
      try {
        const page = await context.newPage();
        const errors = await captureBrowserErrors(page);
        const wired = await wireNatsGate(page);
        try {
          await openConsoleAsRuntimeAdmin(page, runtime);
          await assertNoBrowserErrors(errors);
          await page.goto(
            `${runtime.consoleUrl}/console/admin/events?focus=all`,
            { waitUntil: "domcontentloaded" },
          );
          await waitForConsoleShell(page);
          const main = page.locator("main");
          await main.getByText("Live", { exact: true }).first().waitFor({
            state: "visible",
            timeout: 30_000,
          });
          const search = main.getByPlaceholder("Search events");
          const rowA = main.locator(
            `tbody tr[data-event-type="localhost/runtime-trellis.runtime@v1 / Changed"][data-publisher="${seededA.deploymentId}"]`,
          );
          const rowB = main.locator(
            `tbody tr[data-event-type="localhost/runtime-trellis.runtime@v1 / Changed"][data-publisher="${seededB.deploymentId}"]`,
          );
          await rowA.first().waitFor({ state: "visible", timeout: 60_000 });
          await rowB.first().waitFor({ state: "visible", timeout: 60_000 });

          // Commit real metadata scope A through the search control.
          await search.fill(seededA.deploymentId);
          await search.press("Enter");
          await runtime.waitFor(async () => (await rowB.count()) === 0, {
            timeoutMs: 15_000,
          });
          await rowA.first().waitFor({ state: "visible", timeout: 15_000 });

          // Trigger a live refresh of A. If an earlier live update claims the
          // gate first, the same A query is held and we can still commit B.
          // Clicking Refresh here can block on the held query until it times out.
          const mark = wired.gate.requestMark();
          const heldA = wired.gate.armNextReply(EVENTS_QUERY);
          await seededA.service
            .publishChanged({ value: `z08-refresh-${ulid()}` })
            .orThrow();
          await heldA;

          // Commit B while A's read is pending: it must be queued, not parallel.
          await search.fill(seededB.deploymentId);
          await search.press("Enter");
          assert.deepEqual(await search.inputValue(), seededB.deploymentId);
          assert.deepEqual(
            wired.gate.requestsSince(mark, [EVENTS_QUERY]),
            1,
            "committing B must not dispatch a parallel Query group",
          );

          const heldB = wired.gate.armNextReply(EVENTS_QUERY);
          wired.releaseToPage();
          await heldB;
          assert.deepEqual(
            wired.gate.requestsSince(mark, [EVENTS_QUERY]),
            2,
            "exactly one B Query follows the discarded A reply",
          );
          assert.deepEqual(
            await rowA.count(),
            0,
            "late A must not populate B while B is still held",
          );
          await main.getByText("Loading events").waitFor({
            state: "visible",
            timeout: 15_000,
          });
          wired.releaseToPage();
          await rowB.first().waitFor({ state: "visible", timeout: 15_000 });
          assert.deepEqual(await rowA.count(), 0);
          assert.deepEqual(await search.inputValue(), seededB.deploymentId);

          await assertNoBrowserErrors(errors);
        } finally {
          wired.gate.dispose();
        }
      } finally {
        await context.close();
      }
    } finally {
      await seededB.stop();
      await seededA.stop();
    }
  }, browserRuntimeOptions());
});

test("Z09 Events page disposes an in-flight dead-letter dismissal without follow-up", async () => {
  await withTrellisRuntime(async (runtime) => {
    const displayName = fixtureName("z09-events");
    const key = await runtime.registerService({
      name: displayName,
      contract: participants.EventService.participant,
      deployment: displayName,
      // Tests seed several of these side by side, one deployment each.
      acknowledgeSharedApis: true,
    });
    const service = await TrellisService.connect({
      trellisUrl: runtime.trellisUrl,
      participant: participants.EventService.participant,
      name: displayName,
      seed: key.seed,
    }).orThrow();
    const attempts: bigint[] = [];
    const successes: string[] = [];
    await service
      .onAlpha(
        async ({ event }) => {
          attempts.push(BigInt(Date.now()));
          if (event.value === "fail") {
            throw new Error("fixture handler failure");
          }
          successes.push(event.value);
        },
        {},
        { mode: "durable", group: "events" },
      )
      .orThrow();
    // The declared consumer group covers Alpha and Beta; the pump only starts
    // once every declared event has a registration.
    await service
      .onBeta(() => {}, {}, { mode: "durable", group: "events" })
      .orThrow();
    await service.handleDeliveryStats(() =>
      Result.ok({
        active: 0n,
        attempts: [...attempts],
        maxActive: 0n,
        successes: [...successes],
      }),
    );
    void service.wait().catch(() => {});
    try {
      const alpha = await runtime.connectClient({
        name: fixtureName("z09-alpha"),
        contract: apps.Alpha.request,
      });
      // The consumer only receives events published after it is attached, so
      // prove attachment with one ordinary successful delivery first.
      await runtime.waitFor(
        async () => {
          const stats = await alpha.deliveryStats({}, { timeout: 1_000 });
          return stats.isOk();
        },
        { timeoutMs: 60_000 },
      );
      const consumer = await runtime.waitFor(
        async () => {
          const entry = (await runtime.events.consumersQuery({})).items.find(
            (item) => item.deploymentId === key.deploymentId,
          );
          return entry ?? false;
        },
        { timeoutMs: 60_000 },
      );
      await alpha.publishAlpha({ site: "z09", value: "ready" }).orThrow();
      await runtime.waitFor(
        async () => {
          const stats = await alpha.deliveryStats({}, { timeout: 1_000 });
          return stats.isOk() && stats.orThrow().successes.includes("ready");
        },
        { timeoutMs: 30_000 },
      );
      await alpha.publishAlpha({ site: "z09", value: "fail" }).orThrow();
      const deadLetter = await runtime.waitFor(
        async () => {
          const rows = (
            await runtime.events.deadLettersQuery({
              resourceId: consumer.resourceId,
              state: ["dead"],
            })
          ).items;
          return rows[0] ?? false;
        },
        { timeoutMs: 60_000 },
      );

      const context = await launchProfile(runtime);
      try {
        const page = await context.newPage();
        const errors = await captureBrowserErrors(page);
        const wired = await wireNatsGate(page);
        try {
          await openConsoleAsRuntimeAdmin(page, runtime);
          await assertNoBrowserErrors(errors);
          await page.goto(`${runtime.consoleUrl}/console/admin/events`, {
            waitUntil: "domcontentloaded",
          });
          await waitForConsoleShell(page);
          const main = page.locator("main");
          await main
            .getByRole("heading", {
              name: "Events",
              exact: true,
              level: 1,
            })
            .waitFor({ state: "visible", timeout: 30_000 });
          const deadLetterRow = main.locator(
            `[data-dead-letter="${deadLetter.deadLetterId}"]`,
          );
          await deadLetterRow.waitFor({ state: "visible", timeout: 30_000 });
          const held = wired.gate.armNextReply(EVENTS_DEAD_LETTERS_DISMISS);
          await deadLetterRow
            .getByRole("button", { name: "Dismiss", exact: true })
            .click();
          await page
            .getByRole("button", { name: "Dismiss", exact: true })
            .last()
            .click();
          await held;
          const committed = await runtime.waitFor(
            async () => {
              const rows = (
                await runtime.events.deadLettersQuery({
                  resourceId: consumer.resourceId,
                })
              ).items.filter(
                (row) => row.deadLetterId === deadLetter.deadLetterId,
              );
              const row = rows[0];
              return row && row.state !== "dead" ? row : false;
            },
            { timeoutMs: 15_000 },
          );
          assert(committed.state !== "dead", "dismiss commits on the server");

          // Ensure the page is scrolled to the top before opening the top-bar
          // popover menu so clicking Account does not trigger a scroll event
          // that dismisses ActionMenu.
          await page.evaluate(() => window.scrollTo(0, 0));
          await page.getByRole("button", { name: "Open user menu" }).click();
          await page
            .getByRole("banner")
            .getByRole("link", {
              name: "Account",
              exact: true,
            })
            .click();
          await page
            .getByRole("heading", {
              name: "Your account",
              exact: true,
            })
            .waitFor({ state: "visible", timeout: 30_000 });
          assert.deepEqual(
            await main
              .getByRole("heading", {
                name: "Events",
                exact: true,
                level: 1,
              })
              .count(),
            0,
          );

          const mark = wired.gate.requestMark();
          wired.releaseToPage();
          await sleep(1200);
          assert.deepEqual(
            wired.gate.requestsSince(mark, EVENTS_PAGE_QUERIES),
            0,
            "disposed Events page must not follow up",
          );
          assert.deepEqual(
            wired.gate.requestsSince(mark, [EVENTS_DEAD_LETTERS_DISMISS]),
            0,
          );
          const stillCommitted = (
            await runtime.events.deadLettersQuery({
              resourceId: consumer.resourceId,
            })
          ).items.find((row) => row.deadLetterId === deadLetter.deadLetterId);
          assert(stillCommitted, "dismiss remains committed");
          assert.deepEqual(stillCommitted.state, committed.state);
          // The same document and WebSocket stayed alive through SPA navigation.
          await main
            .getByRole("heading", {
              name: "Your account",
              exact: true,
            })
            .waitFor({ state: "visible", timeout: 15_000 });

          // Scope-change variant: a held dismissal must not touch a new scope.
          await alpha.publishAlpha({ site: "z09", value: "fail" }).orThrow();
          const second = await runtime.waitFor(
            async () => {
              const rows = (
                await runtime.events.deadLettersQuery({
                  resourceId: consumer.resourceId,
                })
              ).items.filter(
                (row) =>
                  row.deadLetterId !== deadLetter.deadLetterId &&
                  row.state === "dead",
              );
              return rows[0] ?? false;
            },
            { timeoutMs: 60_000 },
          );
          await assertNoBrowserErrors(errors);
          // Hold live data frames (including the initial Events.Watch ready
          // frame) before navigating so the quiet window isolates the
          // continuation of the dismissal itself.
          wired.gate.pauseLive();
          await page.goto(`${runtime.consoleUrl}/console/admin/events`, {
            waitUntil: "domcontentloaded",
          });
          await waitForConsoleShell(page);
          await main
            .getByRole("heading", {
              name: "Events",
              exact: true,
              level: 1,
            })
            .waitFor({ state: "visible", timeout: 30_000 });
          const secondRow = main.locator(
            `[data-dead-letter="${second.deadLetterId}"]`,
          );
          await secondRow.waitFor({ state: "visible", timeout: 30_000 });
          const heldSecond = wired.gate.armNextReply(
            EVENTS_DEAD_LETTERS_DISMISS,
          );
          await secondRow
            .getByRole("button", { name: "Dismiss", exact: true })
            .click();
          await page
            .getByRole("button", { name: "Dismiss", exact: true })
            .last()
            .click();
          await heldSecond;
          const secondCommitted = await runtime.waitFor(
            async () => {
              const rows = (
                await runtime.events.deadLettersQuery({
                  resourceId: consumer.resourceId,
                })
              ).items.filter((row) => row.deadLetterId === second.deadLetterId);
              const row = rows[0];
              return row && row.state !== "dead" ? row : false;
            },
            { timeoutMs: 15_000 },
          );

          await main.getByRole("button", { name: "15m", exact: true }).click();
          await main
            .getByRole("heading", { name: "Failed deliveries", exact: true })
            .waitFor({ state: "visible", timeout: 15_000 });
          await runtime.waitFor(
            async () =>
              await main
                .getByRole("button", { name: "Refresh", exact: true })
                .isEnabled(),
            { timeoutMs: 15_000 },
          );
          const variantMark = wired.gate.requestMark();
          wired.releaseToPage();
          await sleep(1200);
          assert.deepEqual(
            wired.gate.requestsSince(variantMark, EVENTS_PAGE_QUERIES),
            0,
            "an obsolete dismissal continuation must not refresh the new scope",
          );
          wired.resumeLiveToPage();
          assert.deepEqual(
            await secondRow.count(),
            0,
            "the new scope shows the committed dismissal",
          );
          assert.deepEqual(
            await main.getByText("Outcome unknown.", { exact: false }).count(),
            0,
          );
          const secondStill = (
            await runtime.events.deadLettersQuery({
              resourceId: consumer.resourceId,
            })
          ).items.find((row) => row.deadLetterId === second.deadLetterId);
          assert(secondStill, "the second dismissal remains committed");
          assert.deepEqual(secondStill.state, secondCommitted.state);
          assert.deepEqual(
            new URL(page.url()).pathname,
            "/console/admin/events",
          );
          await assertNoBrowserErrors(errors);
        } finally {
          wired.gate.dispose();
        }
      } finally {
        await context.close();
      }
    } finally {
      await service.stop();
    }
  }, browserRuntimeOptions());
});

test("dismissing a delivery another administrator retried meanwhile is refused and shows it gone", async () => {
  await withTrellisRuntime(async (runtime) => {
    const displayName = fixtureName("raced-dead-letter");
    const key = await runtime.registerService({
      name: displayName,
      contract: participants.EventService.participant,
      deployment: displayName,
      acknowledgeSharedApis: true,
    });
    const service = await TrellisService.connect({
      trellisUrl: runtime.trellisUrl,
      participant: participants.EventService.participant,
      name: displayName,
      seed: key.seed,
    }).orThrow();
    // The handler fails "fail" until the retry, which then succeeds.
    let failing = true;
    const successes: string[] = [];
    await service
      .onAlpha(
        async ({ event }) => {
          if (event.value === "fail" && failing) {
            throw new Error("fixture handler failure");
          }
          successes.push(event.value);
        },
        {},
        { mode: "durable", group: "events" },
      )
      .orThrow();
    await service
      .onBeta(() => {}, {}, { mode: "durable", group: "events" })
      .orThrow();
    await service.handleDeliveryStats(() =>
      Result.ok({
        active: 0n,
        attempts: [],
        maxActive: 0n,
        successes: [...successes],
      }),
    );
    void service.wait().catch(() => {});
    try {
      const alpha = await runtime.connectClient({
        name: fixtureName("raced-alpha"),
        contract: apps.Alpha.request,
      });
      // The consumer only receives events published after it is attached.
      await runtime.waitFor(
        async () => {
          const stats = await alpha.deliveryStats({}, { timeout: 1_000 });
          return stats.isOk();
        },
        { timeoutMs: 60_000 },
      );
      const consumer = await runtime.waitFor(
        async () =>
          (await runtime.events.consumersQuery({})).items.find(
            (item) => item.deploymentId === key.deploymentId,
          ) ?? false,
        { timeoutMs: 60_000 },
      );
      await alpha.publishAlpha({ site: "raced", value: "ready" }).orThrow();
      await runtime.waitFor(
        async () => {
          const stats = await alpha.deliveryStats({}, { timeout: 1_000 });
          return stats.isOk() && stats.orThrow().successes.includes("ready");
        },
        { timeoutMs: 30_000 },
      );
      await alpha.publishAlpha({ site: "raced", value: "fail" }).orThrow();
      const deadLetter = await runtime.waitFor(
        async () =>
          (
            await runtime.events.deadLettersQuery({
              resourceId: consumer.resourceId,
              state: ["dead"],
            })
          ).items[0] ?? false,
        { timeoutMs: 60_000 },
      );

      const context = await launchProfile(runtime);
      try {
        const page = await context.newPage();
        const wired = await wireNatsGate(page);
        try {
          await openConsoleAsRuntimeAdmin(page, runtime);
          // Hold live data frames (including the initial Events.Watch ready
          // frame) before navigating so only the page's own refusal-triggered
          // reread can show that another administrator retried the delivery.
          wired.gate.pauseLive();
          await page.goto(`${runtime.consoleUrl}/console/admin/events`, {
            waitUntil: "domcontentloaded",
          });
          await waitForConsoleShell(page);
          const main = page.locator("main");
          const row = main.locator(
            `[data-dead-letter="${deadLetter.deadLetterId}"]`,
          );
          await row
            .getByRole("button", { name: "Dismiss", exact: true })
            .waitFor({ state: "visible", timeout: 30_000 });
          // A second administrator retries the delivery, which succeeds,
          // while this page still shows it failed.
          failing = false;
          await runtime.events.deadLettersReplay({
            resourceId: deadLetter.resourceId,
            deadLetterId: deadLetter.deadLetterId,
            expectedRevision: deadLetter.revision,
            requestId: newId("request"),
          });
          await runtime.waitFor(
            async () =>
              (
                await runtime.events.deadLettersQuery({
                  resourceId: consumer.resourceId,
                  state: ["resolved"],
                })
              ).items.some(
                (item) => item.deadLetterId === deadLetter.deadLetterId,
              ),
            { timeoutMs: 60_000 },
          );
          // The stale dismissal is refused, says why, and the page shows the
          // delivery as it is now: no longer waiting for a decision.
          await row
            .getByRole("button", { name: "Dismiss", exact: true })
            .click();
          await page
            .getByRole("button", { name: "Dismiss", exact: true })
            .last()
            .click();
          await main.getByText("not dismissible").waitFor({ timeout: 15_000 });
          await row.waitFor({ state: "detached", timeout: 15_000 });
          assert.equal(
            await main.getByText("not dismissible").isVisible(),
            true,
          );
          wired.resumeLiveToPage();
        } finally {
          wired.gate.dispose();
        }
      } finally {
        await context.close();
      }
    } finally {
      await service.stop();
    }
  }, browserRuntimeOptions());
});

test("Z11 Events renders before its delivery panels, which load one page at a time", async () => {
  await withTrellisRuntime(async (runtime) => {
    const displayName = fixtureName("z11-events");
    const key = await runtime.registerService({
      name: displayName,
      contract: participants.EventService.participant,
      deployment: displayName,
      acknowledgeSharedApis: true,
    });
    const service = await TrellisService.connect({
      trellisUrl: runtime.trellisUrl,
      participant: participants.EventService.participant,
      name: displayName,
      seed: key.seed,
    }).orThrow();
    const successes: string[] = [];
    await service
      .onAlpha(
        async ({ event }) => {
          if (event.value.startsWith("fail")) {
            throw new Error("fixture handler failure");
          }
          successes.push(event.value);
        },
        {},
        { mode: "durable", group: "events" },
      )
      .orThrow();
    await service
      .onBeta(() => {}, {}, { mode: "durable", group: "events" })
      .orThrow();
    await service.handleDeliveryStats(() =>
      Result.ok({
        active: 0n,
        attempts: [],
        maxActive: 0n,
        successes: [...successes],
      }),
    );
    void service.wait().catch(() => {});
    const broker = await runtime.connectNats();
    try {
      const alpha = await runtime.connectClient({
        name: fixtureName("z11-alpha"),
        contract: apps.Alpha.request,
      });
      await runtime.waitFor(
        async () => (await alpha.deliveryStats({}, { timeout: 1_000 })).isOk(),
        { timeoutMs: 60_000 },
      );
      const consumer = await runtime.waitFor(
        async () =>
          (await runtime.events.consumersQuery({})).items.find(
            (item) => item.deploymentId === key.deploymentId,
          ) ?? false,
        { timeoutMs: 60_000 },
      );
      await alpha.publishAlpha({ site: "z11", value: "ready" }).orThrow();
      await runtime.waitFor(
        async () => {
          const stats = await alpha.deliveryStats({}, { timeout: 1_000 });
          return stats.isOk() && stats.orThrow().successes.includes("ready");
        },
        { timeoutMs: 30_000 },
      );

      // More failed deliveries and more consumers than one panel page holds.
      const failures = 21;
      for (let index = 0; index < failures; index++) {
        await alpha
          .publishAlpha({ site: "z11", value: `fail-${index}` })
          .orThrow();
      }
      const manager = await jetstreamManager(broker);
      // Cross the maximum single-request limit with real broker consumers.
      for (let start = 0; start < 520; start += 20) {
        await Promise.all(
          Array.from({ length: 20 }, (_, offset) =>
            manager.consumers.add("trellis", {
              durable_name: `z11-outside-${start + offset}`,
              ack_policy: AckPolicy.Explicit,
              filter_subject: "events.v1.>",
            }),
          ),
        );
      }
      await runtime.waitFor(
        async () => {
          const rows = (
            await runtime.events.deadLettersQuery({
              resourceId: consumer.resourceId,
              state: ["dead"],
              page: { limit: 100 },
            })
          ).items;
          return rows.length >= failures ? true : undefined;
        },
        { timeoutMs: 120_000 },
      );

      const context = await launchProfile(runtime);
      try {
        const page = await context.newPage();
        const errors = await captureBrowserErrors(page);
        const wired = await wireNatsGate(page);
        try {
          await openConsoleAsRuntimeAdmin(page, runtime);
          await assertNoBrowserErrors(errors);
          // Hold both panel replies after the real server produced them.
          const heldConsumers = wired.gate.armNextReply(EVENTS_CONSUMERS_QUERY);
          const heldDeadLetters = wired.gate.armNextReply(
            EVENTS_DEAD_LETTERS_QUERY,
          );
          await page.goto(
            `${runtime.consoleUrl}/console/admin/events?view=log`,
            {
              waitUntil: "domcontentloaded",
            },
          );
          await waitForConsoleShell(page);
          await heldConsumers;
          await heldDeadLetters;
          const main = page.locator("main");
          await main
            .locator("tbody tr[data-event-type]")
            .first()
            .waitFor({ state: "visible", timeout: 30_000 });
          const ledger = main.locator('[aria-label="Event health summary"]');
          assert.deepEqual(
            (
              await ledger
                .locator("button")
                .filter({ hasText: "Services behind" })
                .locator("strong")
                .innerText()
            ).trim(),
            "…",
            "the consumer reply is still held while the event list shows",
          );

          await main.getByRole("tab", { name: "Overview" }).click();
          const failed = main.locator("#failed-deliveries");
          const services = main.locator(".consumer-health");
          await failed.getByText("Loading…").waitFor({ state: "visible" });
          await services.getByText("Loading…").waitFor({ state: "visible" });

          wired.releaseToPage();
          const failedRows = failed.locator("[data-dead-letter]");
          const serviceRows = services.locator(".service-list > li");
          await failedRows
            .first()
            .waitFor({ state: "visible", timeout: 15_000 });
          await serviceRows
            .first()
            .waitFor({ state: "visible", timeout: 15_000 });
          assert.deepEqual(await failedRows.count(), 20);
          assert.deepEqual(await serviceRows.count(), 20);

          await failed
            .getByRole("button", { name: "Show more failed deliveries" })
            .click();
          await runtime.waitFor(
            async () =>
              (await failedRows.count()) >= failures ? true : undefined,
            { timeoutMs: 15_000 },
          );
          const ids = await failedRows.evaluateAll((items) =>
            items.map((item) => item.getAttribute("data-dead-letter")),
          );
          assert.deepEqual(new Set(ids).size, ids.length);
          await failed
            .getByRole("button", { name: "Show more failed deliveries" })
            .waitFor({ state: "detached", timeout: 15_000 });

          const more = services.getByRole("button", {
            name: "Show more services",
          });
          for (let depth = 40; depth <= 500; depth += 20) {
            await more.click();
            await serviceRows.nth(depth - 1).waitFor({ state: "attached" });
          }
          // A refresh that starts while the next page is in flight must
          // honor the operator's request to expand the service list.
          const moreServices = wired.gate.armNextReply(EVENTS_CONSUMERS_QUERY);
          await more.click();
          await moreServices;
          await main
            .getByRole("button", { name: "Refresh", exact: true })
            .click();
          wired.releaseToPage();
          await serviceRows
            .nth(519)
            .waitFor({ state: "attached", timeout: 15_000 });
          await more.click();
          await serviceRows
            .nth(520)
            .waitFor({ state: "attached", timeout: 15_000 });
          await assertNoBrowserErrors(errors);
        } finally {
          wired.gate.dispose();
        }
      } finally {
        await context.close();
      }
    } finally {
      await broker.close();
      await service.stop();
    }
  }, browserRuntimeOptions());
});

test("Z12 a service's failed deliveries stay counted while the page focuses another service", async () => {
  await withTrellisRuntime(async (runtime) => {
    const connectEventService = async (label: string, fails: boolean) => {
      const displayName = fixtureName(label);
      const key = await runtime.registerService({
        name: displayName,
        contract: participants.EventService.participant,
        deployment: displayName,
        acknowledgeSharedApis: true,
      });
      const service = await TrellisService.connect({
        trellisUrl: runtime.trellisUrl,
        participant: participants.EventService.participant,
        name: displayName,
        seed: key.seed,
      }).orThrow();
      const values: string[] = [];
      await service
        .onAlpha(
          async ({ event }) => {
            if (fails && event.value === "fail") {
              throw new Error("fixture handler failure");
            }
            values.push(event.value);
          },
          {},
          { mode: "durable", group: "events" },
        )
        .orThrow();
      await service
        .onBeta(() => {}, {}, { mode: "durable", group: "events" })
        .orThrow();
      await service.handleDeliveryStats(() =>
        Result.ok({ active: 0n, attempts: [], maxActive: 0n, successes: [] }),
      );
      void service.wait().catch(() => {});
      return { displayName, deploymentId: key.deploymentId, service, values };
    };
    const failing = await connectEventService("z12-failing", true);
    const healthy = await connectEventService("z12-healthy", false);
    try {
      const alpha = await runtime.connectClient({
        name: fixtureName("z12-alpha"),
        contract: apps.Alpha.request,
      });
      const failingConsumer = await runtime.waitFor(
        async () => {
          const items = (await runtime.events.consumersQuery({})).items;
          const failingItem = items.find(
            (item) => item.deploymentId === failing.deploymentId,
          );
          const healthyItem = items.find(
            (item) => item.deploymentId === healthy.deploymentId,
          );
          return failingItem && healthyItem ? failingItem : false;
        },
        { timeoutMs: 60_000 },
      );
      // Each consumer only receives events published after it is attached.
      await runtime.waitFor(
        async () => {
          await alpha.publishAlpha({ site: "z12", value: "ready" }).orThrow();
          await sleep(200);
          return (
            failing.values.includes("ready") && healthy.values.includes("ready")
          );
        },
        { timeoutMs: 60_000 },
      );
      await alpha.publishAlpha({ site: "z12", value: "fail" }).orThrow();
      const deadLetter = await runtime.waitFor(
        async () =>
          (
            await runtime.events.deadLettersQuery({
              resourceId: failingConsumer.resourceId,
              state: ["dead"],
            })
          ).items[0] ?? false,
        { timeoutMs: 60_000 },
      );

      const context = await launchProfile(runtime);
      try {
        const page = await context.newPage();
        const errors = await captureBrowserErrors(page);
        await openConsoleAsRuntimeAdmin(page, runtime);
        await page.goto(`${runtime.consoleUrl}/console/admin/events`, {
          waitUntil: "domcontentloaded",
        });
        await waitForConsoleShell(page);
        const main = page.locator("main");
        const services = main.locator(".consumer-health");
        const failingRow = services
          .locator(".service-row")
          .filter({ hasText: failing.displayName });
        const healthyRow = services
          .locator(".service-row")
          .filter({ hasText: healthy.displayName });
        await healthyRow.waitFor({ state: "visible", timeout: 30_000 });
        await failingRow.waitFor({ state: "visible", timeout: 30_000 });

        // Focus the healthy service: the failed-delivery list narrows to it,
        // so the failing service's dead letter is no longer loaded.
        await healthyRow.click();
        await main
          .locator(`[data-dead-letter="${deadLetter.deadLetterId}"]`)
          .waitFor({ state: "detached", timeout: 15_000 });
        await main
          .locator("#failed-deliveries")
          .getByText("Loading…")
          .waitFor({ state: "detached", timeout: 15_000 });
        const summary = (await failingRow.innerText()).trim();
        assert.match(summary, /1 failed/);
        assert.doesNotMatch(summary, /Nothing waiting/);
        await assertNoBrowserErrors(errors);
      } finally {
        await context.close();
      }
    } finally {
      await failing.service.stop();
      await healthy.service.stop();
    }
  }, browserRuntimeOptions());
});
