import assert from "node:assert/strict";
import { test } from "node:test";
import { createInterface } from "node:readline";
import { mkdir } from "node:fs/promises";
import { join } from "node:path";
import type { Readable } from "node:stream";
import { ulid } from "ulid";
import { TrellisService } from "@oatscenter/trellis/service";
import {
  apis,
  apps,
  participants,
} from "../../integration/fixtures/runtime/packages/runtime-trellis/index.js";
import { spawnTracked } from "./_support/process.ts";
import {
  authorizeRustNativeLogin,
  rustFixtureArgv,
  withTrellisRuntime,
} from "./_support/runtime.ts";

test(
  "Rust and TypeScript providers accept and refuse the same Operation invocation IDs",
  { timeout: 180_000 },
  async () => {
    await withTrellisRuntime(
      async (runtime) => {
        const nativeIdentity = await runtime.registerService({
          name: "invocation-native",
          deployment: "invocation-native",
          contract: participants.OperationProvider.participant,
        });
        const nodeIdentity = await runtime.registerService({
          name: "invocation-node",
          deployment: "invocation-node",
          contract: participants.OperationProvider.participant,
          acknowledgeSharedApis: true,
        });
        const lines = (output: Readable) => {
          const seen: string[] = [];
          const done = (async () => {
            for await (const line of createInterface({ input: output }))
              seen.push(line);
          })();
          return { seen, done };
        };
        const native = spawnTracked(
          "setsid",
          rustFixtureArgv("operation_target"),
          {
            env: {
              ...process.env,
              TRELLIS_URL: runtime.trellisUrl,
              TRELLIS_CA_CERTIFICATE: runtime.caCertificatePath,
              TRELLIS_IDENTITY_SEED: nativeIdentity.seed,
            },
          },
        );
        native.stderr.pipe(process.stderr);
        const nativeOutput = lines(native.stdout);
        const service = await TrellisService.connect({
          trellisUrl: runtime.trellisUrl,
          participant: participants.OperationProvider.participant,
          seed: nodeIdentity.seed,
          name: "invocation-node",
        }).orThrow();
        // The app the probe signs in through.
        await runtime.registerClient({
          name: "invocation-probe",
          contract: apps.Caller.request,
        });
        const custody = join(runtime.workdir, "invocation-probe");
        await mkdir(custody, { mode: 0o700 });
        const probe = spawnTracked(
          "setsid",
          rustFixtureArgv("operation_target", ["--probe"]),
          {
            env: {
              ...process.env,
              TRELLIS_URL: runtime.trellisUrl,
              TRELLIS_CA_CERTIFICATE: runtime.caCertificatePath,
              TRELLIS_NATIVE_CLIENT_ID: apps.Caller.request.id,
              XDG_CONFIG_HOME: custody,
            },
          },
        );
        probe.stderr.pipe(process.stderr);
        const probeOutput = lines(probe.stdout);
        try {
          await service.handleWork(async ({ input, signal, op }) => {
            if (signal.aborted) return;
            await op.complete({ value: `typescript:${input.value}` }).orThrow();
          });
          await runtime.waitFor(() =>
            nativeOutput.seen.includes('{"ready":"provider"}'),
          );
          const canonical = apis.runtime.API.actions["operation:Work"].subject;
          const gate = runtime.nativeTransportGate();
          await runtime.waitFor(
            () =>
              gate
                .connections()
                .filter(
                  (connection) =>
                    !connection.closed &&
                    connection.subs.some((sub) => sub.subject === canonical),
                ).length === 2,
          );
          await runtime.waitFor(() =>
            probeOutput.seen.some((line) => line.startsWith("NATIVE_LOGIN ")),
          );
          await authorizeRustNativeLogin(
            runtime,
            probeOutput.seen.join("\n"),
            apps.Caller.request,
          );
          await runtime.waitFor(() =>
            probeOutput.seen.includes('{"ready":"probe"}'),
          );

          // What the provider of `deploymentId` does with a start that names
          // `invocationId`, sent as is, without the client's own check:
          // `accepted`, `refused` with an error reply, or what else happened.
          const outcome = async (
            deploymentId: string,
            invocationId: string,
          ) => {
            const before = probeOutput.seen.length;
            probe.stdin.write(
              `${JSON.stringify({ deploymentId, invocationId, value: "probe" })}\n`,
            );
            // Longer than the probe's own request timeout, so a start no
            // provider answers is reported rather than lost.
            const reply = await runtime.waitFor(
              () =>
                probeOutput.seen
                  .slice(before)
                  .map((line) => JSON.parse(line) as Record<string, unknown>)
                  .find(
                    (line) =>
                      line.probe === invocationId &&
                      line.deploymentId === deploymentId,
                  ),
              { timeoutMs: 30_000 },
            );
            return reply.outcome;
          };
          const id = () => ulid();
          const cases: [string, string, "accepted" | "refused"][] = [
            ["an operation ID", `O${id()}`, "accepted"],
            ["a bare ID, as earlier releases made", id(), "accepted"],
            ["a user ID", `U${id()}`, "refused"],
            ["a session ID", `SE${id()}`, "refused"],
            ["a prefix no kind has", `ZZ${id()}`, "refused"],
            ["a three-letter prefix", `OOO${id()}`, "refused"],
            ["a lowercase ID", id().toLowerCase(), "refused"],
            ["an ID past the last ULID", `8${id().slice(1)}`, "refused"],
          ];
          for (const [what, invocationId, expected] of cases) {
            assert.deepEqual(
              {
                rust: await outcome(nativeIdentity.deploymentId, invocationId),
                typescript: await outcome(
                  nodeIdentity.deploymentId,
                  invocationId,
                ),
              },
              { rust: expected, typescript: expected },
              `${what}: ${invocationId}`,
            );
          }
          probe.stdin.end();
          assert.equal((await probe.exited).code, 0);
          native.stdin.end("stop\n");
          assert.equal((await native.exited).code, 0);
        } finally {
          // Each fixture stops on its own when its input ends.
          if (native.exitCode === null) native.stdin.end("stop\n");
          if (probe.exitCode === null) probe.stdin.end();
          await Promise.all([
            native.exited,
            probe.exited,
            nativeOutput.done,
            probeOutput.done,
          ]);
          await service.stop();
          await service.wait();
        }
      },
      { interruptibleNativeProxy: true },
    );
  },
);
