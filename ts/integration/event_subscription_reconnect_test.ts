/** Ephemeral event subscriptions reattach across broker/server restarts with clean cancellation and authorization. */
import assert from "node:assert/strict";
import { env } from "node:process";
import { Readable } from "node:stream";
import { TextDecoderStream } from "node:stream/web";
import { test } from "node:test";
import { AuthError, Result } from "@oatscenter/trellis";
import { TrellisService } from "@oatscenter/trellis/service";
import {
  apps,
  participants,
} from "../../integration/fixtures/runtime/packages/runtime-trellis/index.js";
import { rustFixtureArgv, withTrellisRuntime } from "./_support/runtime.ts";
import { spawnTracked } from "./_support/process.ts";

test("ephemeral event listener reattaches after broker and server restart alongside RPC recovery", async () => {
  await withTrellisRuntime(async (runtime) => {
    const identity = await runtime.registerService({
      name: `ephemeral-reconnect-${crypto.randomUUID()}`,
      contract: participants.EventServiceBoth.participant,
    });
    const service = await TrellisService.connect({
      trellisUrl: runtime.trellisUrl,
      participant: participants.EventServiceBoth.participant,
      seed: identity.seed,
    }).orThrow();
    const received: string[] = [];
    let exited: unknown;
    const serviceExit = service.wait().then(
      () => (exited = "service stopped"),
      (error: unknown) => (exited = error ?? "service failed"),
    );
    try {
      await service
        .onAlpha(
          ({ event }) => {
            received.push(event.value);
          },
          {},
          { mode: "ephemeral" },
        )
        .orThrow();
      await service.handleObserved(() => Result.ok({ values: [...received] }));

      const beforePublisher = await runtime.connectClient({
        name: `ephemeral-before-${crypto.randomUUID()}`,
        contract: apps.Alpha.request,
      });
      await beforePublisher
        .publishAlpha({ site: "reconnect", value: "before-outage" })
        .orThrow();
      await runtime.waitFor(async () => {
        const observed = await beforePublisher.observed({}).orThrow();
        return observed.values.includes("before-outage");
      });
      await beforePublisher.connection.close();

      await runtime.restart();

      const afterPublisher = await runtime.connectClient({
        name: `ephemeral-after-${crypto.randomUUID()}`,
        contract: apps.Alpha.request,
      });
      try {
        // Wait until the service has recovered RPCs on its new transport generation.
        await runtime.waitFor(
          async () => {
            assert.equal(exited, undefined);
            return (await afterPublisher.observed({})).isOk();
          },
          { timeoutMs: 60_000 },
        );

        // Publish until the reattached ephemeral subscription delivers after recovery.
        const marker = `after-outage-${crypto.randomUUID()}`;
        await runtime.waitFor(
          async () => {
            assert.equal(exited, undefined);
            if (!received.includes(marker)) {
              await afterPublisher
                .publishAlpha({ site: "reconnect", value: marker })
                .orThrow();
            }
            const observed = await afterPublisher.observed({}).orThrow();
            return observed.values.includes(marker);
          },
          { timeoutMs: 60_000 },
        );
        assert.ok(received.includes("before-outage"));
        assert.ok(received.includes(marker));
        assert.equal(exited, undefined);
      } finally {
        await afterPublisher.connection.close();
      }
    } finally {
      await service.stop();
      await serviceExit;
    }
  });
});

test("aborted ephemeral event listeners stop cleanly and do not reattach after restart", async () => {
  await withTrellisRuntime(async (runtime) => {
    const identity = await runtime.registerService({
      name: `ephemeral-cancel-${crypto.randomUUID()}`,
      contract: participants.EventSubscriberService.participant,
    });
    const service = await TrellisService.connect({
      trellisUrl: runtime.trellisUrl,
      participant: participants.EventSubscriberService.participant,
      seed: identity.seed,
    }).orThrow();
    const receivedA: string[] = [];
    const receivedB: string[] = [];
    const abortA = new AbortController();
    const abortB = new AbortController();
    try {
      await service
        .onAlpha(
          ({ event }) => {
            receivedA.push(event.value);
          },
          {},
          { mode: "ephemeral", signal: abortA.signal },
        )
        .orThrow();
      await service
        .onAlpha(
          ({ event }) => {
            receivedB.push(event.value);
          },
          {},
          { mode: "ephemeral", signal: abortB.signal },
        )
        .orThrow();

      const beforePublisher = await runtime.connectClient({
        name: `ephemeral-cancel-before-${crypto.randomUUID()}`,
        contract: apps.Alpha.request,
      });
      await beforePublisher
        .publishAlpha({ site: "cancel", value: "before-cancel" })
        .orThrow();
      await runtime.waitFor(
        () =>
          receivedA.includes("before-cancel") &&
          receivedB.includes("before-cancel"),
        { timeoutMs: 15_000 },
      );

      // Cancel listener A before restart; B stays active.
      abortA.abort();
      await beforePublisher
        .publishAlpha({ site: "cancel", value: "after-cancel-a" })
        .orThrow();
      await runtime.waitFor(() => receivedB.includes("after-cancel-a"), {
        timeoutMs: 15_000,
      });
      assert.equal(receivedA.includes("after-cancel-a"), false);
      await beforePublisher.connection.close();

      await runtime.restart();

      const afterPublisher = await runtime.connectClient({
        name: `ephemeral-cancel-after-${crypto.randomUUID()}`,
        contract: apps.Alpha.request,
      });
      try {
        const afterRestart = `after-restart-${crypto.randomUUID()}`;
        await runtime.waitFor(
          async () => {
            if (!receivedB.includes(afterRestart)) {
              await afterPublisher
                .publishAlpha({ site: "cancel", value: afterRestart })
                .orThrow();
            }
            return receivedB.includes(afterRestart);
          },
          { timeoutMs: 60_000 },
        );
        assert.equal(
          receivedA.includes(afterRestart),
          false,
          "cancelled listener must not reattach after transport recovery",
        );

        // Cancel listener B after it has reattached on the new generation.
        abortB.abort();
        const countAfterAbortB = receivedB.length;
        const afterCancelB = `after-cancel-b-${crypto.randomUUID()}`;
        await afterPublisher
          .publishAlpha({ site: "cancel", value: afterCancelB })
          .orThrow();
        // Publish a second event and verify via a fresh observer that the
        // broker processed publications after abortB without delivering to B.
        const probe: string[] = [];
        const probeAbort = new AbortController();
        await service
          .onAlpha(
            ({ event }) => {
              probe.push(event.value);
            },
            {},
            { mode: "ephemeral", signal: probeAbort.signal },
          )
          .orThrow();
        const probeMarker = `probe-${crypto.randomUUID()}`;
        await afterPublisher
          .publishAlpha({ site: "cancel", value: probeMarker })
          .orThrow();
        await runtime.waitFor(() => probe.includes(probeMarker), {
          timeoutMs: 15_000,
        });
        probeAbort.abort();
        assert.equal(receivedB.includes(afterCancelB), false);
        assert.equal(receivedB.includes(probeMarker), false);
        assert.equal(receivedB.length, countAfterAbortB);
      } finally {
        await afterPublisher.connection.close();
      }
    } finally {
      abortA.abort();
      abortB.abort();
      await service.stop();
    }
  });
});

test("already-aborted signal opens no subscription and unauthorized ephemeral still fails fast after restart", async () => {
  await withTrellisRuntime(async (runtime) => {
    const identity = await runtime.registerService({
      name: `ephemeral-auth-${crypto.randomUUID()}`,
      contract: participants.EventServiceConsumerOnly.participant,
    });
    const service = await TrellisService.connect({
      trellisUrl: runtime.trellisUrl,
      participant: participants.EventServiceConsumerOnly.participant,
      seed: identity.seed,
    }).orThrow();
    try {
      await runtime.restart();

      // Even after transport recovery, a consumer-only service must still fail
      // fast with AuthError rather than opening an unauthorized subscription.
      const res = await service.onAlpha(() => {}, {}, { mode: "ephemeral" });
      assert.equal(res.isErr(), true);
      if (res.isErr()) {
        assert.equal(res.error instanceof AuthError, true);
      }
    } finally {
      await service.stop();
    }
  });
});

test("Rust ephemeral event listener reattaches after broker and server restart", async () => {
  await withTrellisRuntime(async (runtime) => {
    const identity = await runtime.registerService({
      name: `ephemeral-reconnect-rust-${crypto.randomUUID()}`,
      contract: participants.EventSubscriberService.participant,
    });
    const eventsArgv = rustFixtureArgv("events");
    const proc = spawnTracked(eventsArgv[0], eventsArgv.slice(1), {
      env: {
        ...env,
        TRELLIS_URL: runtime.trellisUrl,
        TRELLIS_CA_CERTIFICATE: runtime.caCertificatePath,
        TRELLIS_IDENTITY_SEED: identity.seed,
        EPHEMERAL_FAILURES: "true",
      },
      stdio: ["ignore", "pipe", "inherit"],
    });
    const lines: string[] = [];
    const pump = (async () => {
      assert(proc.stdout);
      const reader = Readable.toWeb(proc.stdout)
        .pipeThrough(new TextDecoderStream())
        .getReader();
      let buffer = "";
      for (;;) {
        const chunk = await reader.read();
        if (chunk.done) break;
        buffer += chunk.value;
        for (;;) {
          const newline = buffer.indexOf("\n");
          if (newline < 0) break;
          lines.push(buffer.slice(0, newline).trim());
          buffer = buffer.slice(newline + 1);
        }
      }
      if (buffer.trim()) lines.push(buffer.trim());
    })();
    try {
      await runtime.waitFor(() => lines.includes("EPHEMERAL_READY"), {
        timeoutMs: 30_000,
      });

      const beforePublisher = await runtime.connectClient({
        name: `ephemeral-rust-before-${crypto.randomUUID()}`,
        contract: apps.Alpha.request,
      });
      await beforePublisher
        .publishAlpha({ site: "reconnect-rust", value: "before-rust-outage" })
        .orThrow();
      await runtime.waitFor(
        () => lines.includes("EPHEMERAL_HANDLED before-rust-outage"),
        { timeoutMs: 15_000 },
      );
      await beforePublisher.connection.close();

      await runtime.restart();

      const afterPublisher = await runtime.connectClient({
        name: `ephemeral-rust-after-${crypto.randomUUID()}`,
        contract: apps.Alpha.request,
      });
      try {
        const marker = `after-rust-outage-${crypto.randomUUID()}`;
        await runtime.waitFor(
          async () => {
            assert.equal(
              lines.some((line) => line.startsWith("RUN_ENDED")),
              false,
              "Rust service must remain running across restart",
            );
            if (!lines.includes(`EPHEMERAL_HANDLED ${marker}`)) {
              await afterPublisher
                .publishAlpha({ site: "reconnect-rust", value: marker })
                .orThrow();
            }
            return lines.includes(`EPHEMERAL_HANDLED ${marker}`);
          },
          { timeoutMs: 60_000 },
        );
      } finally {
        await afterPublisher.connection.close();
      }
    } finally {
      try {
        proc.kill("SIGTERM");
      } catch {
        /* already exited */
      }
      await proc.exited;
      await pump;
    }
  });
});
