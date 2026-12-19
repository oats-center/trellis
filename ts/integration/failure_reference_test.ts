/**
 * The reference a caller is shown for a failure finds the failure's one log
 * line in the process that failed, and that line names the request, the trace
 * and the cause. Each case reads the real output of a TypeScript service, a
 * Rust service or trellis-server. RPCs, Operations, jobs and event deliveries
 * are covered in both languages.
 */
import assert from "node:assert/strict";
import { execPath } from "node:process";
import { after, before, test } from "node:test";
import { fileURLToPath } from "node:url";

import { context, trace, propagation, SpanKind } from "@opentelemetry/api";
import { AsyncLocalStorageContextManager } from "@opentelemetry/context-async-hooks";
import { W3CTraceContextPropagator } from "@opentelemetry/core";
import {
  BasicTracerProvider,
  InMemorySpanExporter,
  SimpleSpanProcessor,
} from "@opentelemetry/sdk-trace-base";
import { isOk } from "@oatscenter/result";
import { parseId, Result } from "@oatscenter/trellis";
import { RetryJobError, TrellisService } from "@oatscenter/trellis/service";
import { codecs } from "@oatscenter/trellis/generated";
import { connectNativeClient } from "@oatscenter/trellis/native";
import type { TrellisTestRuntime } from "@oatscenter/trellis-testkit";
import { ulid } from "ulid";

import {
  apps,
  participants,
} from "../../integration/fixtures/runtime/packages/runtime-trellis/index.js";
import { TraceCollector } from "./_support/trace_collector.ts";
import { spawnTracked } from "./_support/process.ts";
import { rustFixtureArgv, withTrellisRuntime } from "./_support/runtime.ts";

// Callers in this process trace their requests, so each request and event
// carries a W3C trace context the way a traced application's does.
const spans = new InMemorySpanExporter();
trace.setGlobalTracerProvider(
  new BasicTracerProvider({
    spanProcessors: [new SimpleSpanProcessor(spans)],
  }),
);
propagation.setGlobalPropagator(new W3CTraceContextPropagator());
context.setGlobalContextManager(new AsyncLocalStorageContextManager().enable());

// OTLP wire kinds include UNSPECIFIED and differ from the JS SDK's SpanKind.
const otlpKind = { server: 2, client: 3, producer: 4, consumer: 5 };
const collector = new TraceCollector();
let telemetry: Record<string, string>;
before(async () => {
  telemetry = await collector.start();
});
after(async () => {
  await collector.stop();
});

function withTracedRuntime(
  run: (runtime: TrellisTestRuntime) => Promise<void>,
) {
  return withTrellisRuntime(run, {
    trellis: { environment: { set: telemetry } },
  });
}

/** Join failures by the IDs actually visible to the caller and operator.
 * Follow a second call into a durable job and back across the NATS broker. */
async function verifyTrace(
  runtime: TrellisTestRuntime,
  reference: ReturnType<typeof references>,
  failureSpan: unknown,
  jobId: string,
  jobTrace: unknown,
  jobSpan: unknown,
) {
  const exported = collector.spans;
  const worker = () =>
    exported.find((s) => s.traceId === jobTrace && s.spanId === jobSpan);
  const failed = () =>
    exported.find(
      (s) => s.traceId === reference.traceId && s.spanId === failureSpan,
    );
  const producer = () =>
    exported.find(
      (s) =>
        s.attributes["trellis.job.id"] === jobId &&
        s.kind === otlpKind.producer,
    );
  const history = () =>
    exported.find(
      (s) =>
        s.parentSpanId === producer()?.spanId &&
        s.attributes["rpc.method"] === "History" &&
        s.kind === otlpKind.client,
    );
  const child = (parent: (typeof exported)[number] | undefined, kind: number) =>
    parent &&
    exported.find(
      (s) =>
        s.traceId === parent.traceId &&
        s.parentSpanId === parent.spanId &&
        s.kind === kind,
    );
  const historyServer = () => child(history(), otlpKind.server);
  const authClient = () => child(historyServer(), otlpKind.client);
  const authServer = () => child(authClient(), otlpKind.server);
  assert.equal(typeof failureSpan, "string");
  assert.equal(typeof jobSpan, "string");
  // Export batches from the two processes arrive independently.
  await runtime
    .waitFor(() => worker() && failed() && authServer(), { timeoutMs: 20_000 })
    .catch((cause) => {
      throw new Error(
        "Incomplete trace for job " +
          jobId +
          " and request " +
          reference.requestId +
          "\n" +
          exported
            .map((s) => [s.traceId, s.parentSpanId, s.spanId, s.name].join(" "))
            .join("\n"),
        { cause },
      );
    });
  const error = failed();
  const attempt = worker();
  const created = producer();
  const lookup = history();
  assert(error && attempt && created && lookup);
  const caller = spans
    .getFinishedSpans()
    .find(
      (s) =>
        s.spanContext().traceId === reference.traceId &&
        s.spanContext().spanId === error.parentSpanId,
    );
  assert(caller);
  assert.equal(caller.attributes["trellis.request.id"], reference.requestId);
  assert.equal(error.attributes["trellis.request.id"], reference.requestId);
  assert.equal(error.kind, otlpKind.server);
  assert.equal(error.status?.code, 2);
  assert.equal(error.attributes["rpc.method"], "Echo");
  assert.equal(
    error.attributes["rpc.service"],
    caller.attributes["rpc.service"],
  );
  const submit = exported.find(
    (s) => s.traceId === created.traceId && s.spanId === created.parentSpanId,
  );
  assert(submit && submit.attributes["rpc.method"] === "Echo");
  assert(
    spans
      .getFinishedSpans()
      .some(
        (s) =>
          s.spanContext().traceId === submit.traceId &&
          s.spanContext().spanId === submit.parentSpanId,
      ),
  );
  assert.equal(attempt.kind, otlpKind.consumer);
  assert.equal(attempt.status?.code, 2);
  assert.equal(attempt.attributes["trellis.job.id"], jobId);
  assert.equal(
    attempt.attributes["trellis.request.id"],
    created.attributes["trellis.request.id"],
  );
  assert(
    attempt.links.some(
      (link) =>
        link.spanId === created.spanId && link.traceId === created.traceId,
    ),
  );
  assert.equal(lookup.traceId, created.traceId);
  const handler = historyServer();
  const authorization = authClient();
  const query = authServer();
  assert(handler && authorization && query);
  assert.equal(handler.service, "trellis-server");
  for (const [client, server, method] of [
    [lookup, handler, "trellis.jobs@v1:History"],
    [authorization, query, "trellis.auth@v1:ResourceBindings.Query"],
  ] as const) {
    assert(client.name.includes(method), client.name);
    assert(server.name.includes(method), server.name);
    assert.equal(server.attributes["trellis.route"], method);
    assert.equal(server.attributes["trellis.outcome"], "ok");
    assert.equal(server.status?.code, 1);
    assert(client.attributes["trellis.request.id"]);
    assert.equal(
      server.attributes["trellis.request.id"],
      client.attributes["trellis.request.id"],
    );
  }
  assert.notEqual(
    handler.attributes["trellis.request.id"],
    query.attributes["trellis.request.id"],
  );
}

const CAUSE = "the fixture's store is unreachable";

/** The IDs a caller can quote from a failed call. */
function references(error: unknown): {
  id: string;
  requestId: string;
  traceId: string;
} {
  assert(
    typeof error === "object" &&
      error !== null &&
      "toSerializable" in error &&
      typeof error.toSerializable === "function",
    String(error),
  );
  const data = error.toSerializable() as {
    id?: unknown;
    traceId?: unknown;
    context?: { requestId?: unknown };
    remoteError?: {
      id?: unknown;
      traceId?: unknown;
      context?: { requestId?: unknown };
    };
  };
  const wire = data.remoteError ?? data;
  const { id, traceId } = wire;
  const requestId = wire.context?.requestId;
  assert.equal(typeof id, "string", JSON.stringify(data));
  assert.equal(typeof requestId, "string", JSON.stringify(data));
  assert.equal(typeof traceId, "string", JSON.stringify(data));
  // The reference and the request ID name their kinds, whichever process
  // made them.
  assert(isOk(parseId(id as string, "errorReference")), String(id));
  assert(isOk(parseId(requestId as string, "request")), String(requestId));
  // The trace is the caller's own, not one the server made up.
  assert(
    spans
      .getFinishedSpans()
      .some((span) => span.spanContext().traceId === traceId),
    `trace ${String(traceId)} was not started by this caller`,
  );
  return {
    id: id as string,
    requestId: requestId as string,
    traceId: traceId as string,
  };
}

/** The output lines that carry `id`, once there are `count` of them. */
async function linesWith(
  runtime: TrellisTestRuntime,
  output: () => string,
  id: string,
  count = 1,
): Promise<string[]> {
  const matching = () =>
    output()
      .split("\n")
      .filter((line) => line.includes(id));
  await runtime.waitFor(() => matching().length >= count, {
    timeoutMs: 30_000,
  });
  const lines = matching();
  assert.equal(lines.length, count, lines.join("\n"));
  return lines;
}

/** The one output line that carries `id`, waiting for it to be written. */
async function lineWith(
  runtime: TrellisTestRuntime,
  output: () => string,
  id: string,
): Promise<string> {
  return (await linesWith(runtime, output, id))[0]!;
}

/** Whether a trace was started by a caller in this process. */
function tracedHere(traceId: unknown): boolean {
  return spans
    .getFinishedSpans()
    .some((span) => span.spanContext().traceId === traceId);
}

/** The value of `field` in a Rust `fmt` log line. */
function rustField(line: string, field: string): string | undefined {
  return new RegExp(` ${field}="?([^" ]+)"?`).exec(line)?.[1];
}

/** Reads a child's stdout and stderr into one string. */
function captured(child: {
  stdout: NodeJS.ReadableStream;
  stderr: NodeJS.ReadableStream;
}): () => string {
  let output = "";
  child.stdout.on("data", (chunk: Buffer) => (output += chunk.toString()));
  child.stderr.on("data", (chunk: Buffer) => (output += chunk.toString()));
  return () => output;
}

/** Publishes inside a span, as a traced application does. */
async function publishTraced(publish: () => Promise<unknown>): Promise<void> {
  await trace
    .getTracer("failure-reference-test")
    .startActiveSpan("publish", async (span) => {
      try {
        await publish();
      } finally {
        span.end();
      }
    });
}

/** A valid W3C trace ID. */
const TRACE_ID = /^(?!0{32})[0-9a-f]{32}$/;

// The durable consumer of the event fixtures delivers an event three times.
const EVENT_DELIVERIES = 3;

test("TypeScript RPC, Operation, job and event failures are each logged once under their reference", async () => {
  await withTracedRuntime(async (runtime) => {
    const identity = await runtime.registerService({
      name: "failing-echo",
      contract: participants.Provider.participant,
    });
    const eventIdentity = await runtime.registerService({
      name: "events-ts",
      contract: participants.EventService.participant,
    });
    const events = spawnTracked(
      execPath,
      [
        fileURLToPath(
          new URL(
            "../../integration/fixtures/runtime/events.ts",
            import.meta.url,
          ),
        ),
        runtime.trellisUrl,
        eventIdentity.seed,
      ],
      {
        env: {
          ...process.env,
          NODE_EXTRA_CA_CERTS: runtime.caCertificatePath,
        },
      },
    );
    const eventOutput = captured(events);
    let output = "";
    const child = spawnTracked(
      execPath,
      [
        fileURLToPath(
          new URL(
            "../../integration/fixtures/runtime/failing_echo.ts",
            import.meta.url,
          ),
        ),
        runtime.trellisUrl,
        identity.seed,
      ],
      {
        env: {
          ...process.env,
          ...telemetry,
          NODE_EXTRA_CA_CERTS: runtime.caCertificatePath,
        },
      },
    );
    child.stdout.on("data", (chunk: Buffer) => (output += chunk.toString()));
    child.stderr.on("data", (chunk: Buffer) => (output += chunk.toString()));
    try {
      const client = await runtime.connectClient({
        name: "failure-caller",
        contract: apps.Caller.request,
      });
      await runtime.waitFor(
        async () => (await client.echo({ value: "ready" })).isOk(),
        { timeoutMs: 60_000 },
      );
      const failed = await client.echo({ value: "fail" });
      assert(failed.isErr());
      const reference = references(failed.error);

      const line = JSON.parse(
        await lineWith(runtime, () => output, reference.id),
      ) as Record<string, unknown>;
      assert.equal(line.error_id, reference.id);
      assert.equal(line.request_id, reference.requestId);
      assert.equal(line.trace_id, reference.traceId);
      assert(String(line.route).endsWith("Echo"), String(line.route));
      assert.equal(typeof line.caller_principal, "string");
      assert.equal(typeof line.caller_session, "string");
      assert.deepEqual(line.cause, [
        { type: "Error", message: `echo failed: ${CAUSE}` },
      ]);
      // The cause stays in the log: the caller's error never carries it.
      assert(!JSON.stringify(failed.error).includes(CAUSE));

      // A cause that cannot be serialized still leaves the caller its error
      // and reference, and its line a plain description of the cause. The
      // service goes on answering.
      const unprintable = await client.echo({ value: "unprintable" });
      assert(unprintable.isErr());
      const unprintableReference = references(unprintable.error);
      const unprintableLine = JSON.parse(
        await lineWith(runtime, () => output, unprintableReference.id),
      ) as Record<string, unknown>;
      assert.equal(unprintableLine.request_id, unprintableReference.requestId);
      assert.deepEqual(unprintableLine.cause, [
        { type: "Error", message: "echo failed" },
        { type: "object", message: "[object Object]" },
      ]);
      assert((await client.echo({ value: "after" })).isOk());

      // A failed Operation's snapshot carries the error ID and trace; the line
      // adds the Operation ID, the caller that started it and the cause.
      const work = await client.work({ value: "fail" }).start().orThrow();
      const failedWork = await work.wait().orThrow();
      assert.equal(failedWork.state, "failed");
      const workError = failedWork.error as
        { id?: unknown; traceId?: unknown } | undefined;
      assert.equal(typeof workError?.id, "string", JSON.stringify(failedWork));
      assert(tracedHere(workError?.traceId), JSON.stringify(failedWork));
      const workLine = JSON.parse(
        await lineWith(runtime, () => output, String(workError?.id)),
      ) as Record<string, unknown>;
      assert.equal(workLine.operation_id, failedWork.id);
      assert.equal(workLine.trace_id, workError?.traceId);
      assert(String(workLine.route).endsWith("Work"), String(workLine.route));
      assert.equal(workLine.caller_principal, line.caller_principal);
      assert.equal(workLine.caller_session, line.caller_session);
      assert.deepEqual(workLine.cause, [
        { type: "Error", message: `work failed: ${CAUSE}` },
      ]);
      assert(!JSON.stringify(failedWork).includes(CAUSE));

      // The worker has its own trace, linked to the job producer.
      const jobId = (await client.echo({ value: "job" }).orThrow()).value;
      const jobLine = JSON.parse(
        await lineWith(runtime, () => output, `"job_id":"${jobId}"`),
      ) as Record<string, unknown>;
      assert.match(String(jobLine.trace_id), TRACE_ID, JSON.stringify(jobLine));
      assert.equal(typeof jobLine.request_id, "string");
      await verifyTrace(
        runtime,
        reference,
        line.span_id,
        jobId,
        jobLine.trace_id,
        jobLine.span_id,
      );
      assert.deepEqual(jobLine.cause, [
        { type: "Error", message: `job failed: ${CAUSE}` },
      ]);

      // Each delivery of a failing event logs one line under the event's ID,
      // with the publisher's trace.
      const alpha = await runtime.connectClient({
        name: "failing-alpha",
        contract: apps.Alpha.request,
      });
      await runtime.waitFor(
        async () => (await alpha.observed({}, { timeout: 1000 })).isOk(),
        { timeoutMs: 60_000 },
      );
      await publishTraced(() =>
        alpha.publishAlpha({ site: "one", value: "fail" }).orThrow(),
      );
      await runtime.waitFor(() => eventOutput().includes('"event_id":"'));
      const eventId = /"event_id":"([^"]+)"/.exec(eventOutput())?.[1];
      assert(eventId, eventOutput());
      assert(isOk(parseId(eventId, "event")), eventId);
      const deliveries = (
        await linesWith(
          runtime,
          eventOutput,
          `"event_id":"${eventId}"`,
          EVENT_DELIVERIES,
        )
      ).map((text) => JSON.parse(text) as Record<string, unknown>);
      assert.deepEqual(
        deliveries.map((delivery) => delivery.delivery),
        [1, 2, 3],
      );
      for (const delivery of deliveries) {
        assert(
          String(delivery.route).endsWith("Alpha"),
          String(delivery.route),
        );
        assert(tracedHere(delivery.trace_id), JSON.stringify(delivery));
        assert.deepEqual(delivery.cause, [
          { type: "Error", message: "fixture handler failure" },
        ]);
      }

      // A handler failure whose cause cannot be serialized is logged with a
      // plain description and still retried.
      await publishTraced(() =>
        alpha.publishAlpha({ site: "one", value: "unprintable" }).orThrow(),
      );
      const otherEvent = () =>
        [...eventOutput().matchAll(/"event_id":"([^"]+)"/g)]
          .map((match) => match[1])
          .find((id) => id !== eventId);
      await runtime.waitFor(() => otherEvent() !== undefined);
      const unprintableEventId = otherEvent()!;
      const retried = (
        await linesWith(
          runtime,
          eventOutput,
          `"event_id":"${unprintableEventId}"`,
          EVENT_DELIVERIES,
        )
      ).map((text) => JSON.parse(text) as Record<string, unknown>);
      assert.deepEqual(
        retried.map((delivery) => delivery.delivery),
        [1, 2, 3],
      );
      for (const delivery of retried) {
        assert.deepEqual(delivery.cause, [
          { type: "Error", message: "fixture handler failure" },
          { type: "object", message: "[object Object]" },
        ]);
      }
    } finally {
      child.kill("SIGTERM");
      events.kill("SIGTERM");
      await child.exited;
      await events.exited;
    }
  });
});

test("Rust RPC, Operation, job and event failures are each logged once under their reference", async () => {
  await withTracedRuntime(async (runtime) => {
    const identity = await runtime.registerService({
      name: "rust",
      contract: participants.OperationProvider.participant,
    });
    const eventIdentity = await runtime.registerService({
      name: "events",
      contract: participants.EventService.participant,
    });
    const events = spawnTracked(rustFixtureArgv("events")[0]!, [], {
      env: {
        ...process.env,
        TRELLIS_URL: runtime.trellisUrl,
        TRELLIS_CA_CERTIFICATE: runtime.caCertificatePath,
        TRELLIS_IDENTITY_SEED: eventIdentity.seed,
        REVERSE: "false",
        RUST_LOG: "info",
        NO_COLOR: "1",
      },
    });
    const eventOutput = captured(events);
    let output = "";
    const child = spawnTracked(
      rustFixtureArgv("trellis-runtime-acceptance")[0]!,
      [],
      {
        env: {
          ...process.env,
          TRELLIS_URL: runtime.trellisUrl,
          TRELLIS_CA_CERTIFICATE: runtime.caCertificatePath,
          ...telemetry,
          TRELLIS_IDENTITY_SEED: identity.seed,
          RUST_LOG: "info",
          NO_COLOR: "1",
        },
      },
    );
    child.stdout.on("data", (chunk: Buffer) => (output += chunk.toString()));
    child.stderr.on("data", (chunk: Buffer) => (output += chunk.toString()));
    try {
      const client = await runtime.connectClient({
        name: "failure-caller",
        contract: apps.Caller.request,
      });
      await runtime.waitFor(
        async () => (await client.echo({ value: "from TypeScript" })).isOk(),
        { timeoutMs: 120_000 },
      );
      const failed = await client.echo({ value: "fail" });
      assert(failed.isErr());
      const reference = references(failed.error);

      const line = await lineWith(runtime, () => output, reference.id);
      assert.match(line, / ERROR /);
      assert(line.includes(`request_id="${reference.requestId}"`), line);
      assert(line.includes(`trace_id="${reference.traceId}"`), line);
      assert(line.includes(`error=echo failed: ${CAUSE}`), line);
      assert(line.includes("caller_principal="), line);
      assert(!JSON.stringify(failed.error).includes(CAUSE));

      // A handler that panics fails only its own request: the caller gets
      // its reference, the line has the panic's message, and the next call
      // is served.
      const panicked = await client.echo({ value: "panic" });
      assert(panicked.isErr());
      const panicReference = references(panicked.error);
      const panicLine = await lineWith(
        runtime,
        () => output,
        panicReference.id,
      );
      assert.match(panicLine, / ERROR /);
      assert(panicLine.includes("fixture echo panic"), panicLine);
      assert(!JSON.stringify(panicked.error).includes("fixture echo panic"));
      assert(
        (await client.echo({ value: "from TypeScript" })).isOk(),
        "the service answers after a handler panic",
      );

      const work = await client.work({ value: "failure" }).start().orThrow();
      const failedWork = await work.wait().orThrow();
      assert.equal(failedWork.state, "failed");
      const workError = failedWork.error as
        { id?: unknown; traceId?: unknown } | undefined;
      assert.equal(typeof workError?.id, "string", JSON.stringify(failedWork));
      assert(tracedHere(workError?.traceId), JSON.stringify(failedWork));
      const workLine = await lineWith(
        runtime,
        () => output,
        String(workError?.id),
      );
      assert.match(workLine, / ERROR /);
      assert.equal(rustField(workLine, "operation_id"), failedWork.id);
      assert.equal(rustField(workLine, "trace_id"), workError?.traceId);
      assert.equal(
        rustField(workLine, "caller_principal"),
        rustField(line, "caller_principal"),
      );
      assert(workLine.includes("domain failure"), workLine);
      assert(!JSON.stringify(failedWork).includes("domain failure"));

      // An Operation whose handler panics fails with a reference, like one
      // that returns an error.
      const panicWork = await client.work({ value: "panic" }).start().orThrow();
      const panickedWork = await panicWork.wait().orThrow();
      assert.equal(panickedWork.state, "failed");
      const panicWorkError = panickedWork.error as { id?: unknown } | undefined;
      assert.equal(typeof panicWorkError?.id, "string");
      const panicWorkLine = await lineWith(
        runtime,
        () => output,
        String(panicWorkError?.id),
      );
      assert(panicWorkLine.includes("fixture work panic"), panicWorkLine);

      const jobId = (await client.echo({ value: "job" }).orThrow()).value;
      const jobLine = await lineWith(
        runtime,
        () => output,
        `job_id="${jobId}"`,
      );
      assert.match(jobLine, / ERROR /);
      assert.match(rustField(jobLine, "trace_id") ?? "", TRACE_ID, jobLine);
      assert(jobLine.includes("unexpected fail"), jobLine);
      await verifyTrace(
        runtime,
        reference,
        rustField(line, "span_id"),
        jobId,
        rustField(jobLine, "trace_id"),
        rustField(jobLine, "span_id"),
      );

      // A job whose handler panics fails with the panic's message, and the
      // worker goes on.
      const panicJobId = (await client.echo({ value: "panic-job" }).orThrow())
        .value;
      const panicJobLine = await lineWith(
        runtime,
        () => output,
        `job_id="${panicJobId}"`,
      );
      assert(panicJobLine.includes("fixture job panic"), panicJobLine);

      const alpha = await runtime.connectClient({
        name: "failing-alpha",
        contract: apps.Alpha.request,
      });
      await runtime.waitFor(
        async () => (await alpha.observed({}, { timeout: 1000 })).isOk(),
        { timeoutMs: 120_000 },
      );
      await publishTraced(() =>
        alpha.publishAlpha({ site: "one", value: "fail" }).orThrow(),
      );
      await runtime.waitFor(() => eventOutput().includes("event_id="));
      const eventId = rustField(
        eventOutput()
          .split("\n")
          .find((text) => text.includes("event_id="))!,
        "event_id",
      );
      assert(eventId, eventOutput());
      assert(isOk(parseId(eventId, "event")), eventId);
      const deliveries = await linesWith(
        runtime,
        eventOutput,
        `event_id="${eventId}"`,
        EVENT_DELIVERIES,
      );
      assert.deepEqual(
        deliveries.map((text) => rustField(text, "delivery")),
        ["1", "2", "3"],
      );
      for (const delivery of deliveries) {
        assert(tracedHere(rustField(delivery, "trace_id")), delivery);
        assert(delivery.includes("fixture handler failure"), delivery);
      }

      // A durable event handler that panics is retried like one that fails.
      await publishTraced(() =>
        alpha.publishAlpha({ site: "one", value: "panic" }).orThrow(),
      );
      const otherEvent = () =>
        eventOutput()
          .split("\n")
          .map((text) => rustField(text, "event_id"))
          .find((id) => id !== undefined && id !== eventId);
      await runtime.waitFor(() => otherEvent() !== undefined);
      const panicDeliveries = await linesWith(
        runtime,
        eventOutput,
        `event_id="${otherEvent()}"`,
        EVENT_DELIVERIES,
      );
      assert.deepEqual(
        panicDeliveries.map((text) => rustField(text, "delivery")),
        ["1", "2", "3"],
      );
      for (const delivery of panicDeliveries) {
        assert(delivery.includes("fixture handler panic"), delivery);
      }
    } finally {
      child.kill("SIGTERM");
      events.kill("SIGTERM");
      await child.exited;
      await events.exited;
    }
  });
});

test("a job submitted without a parent links each retry and its downstream RPCs to a real producer", async () => {
  await withTrellisRuntime(async (runtime) => {
    const identity = await runtime.registerService({
      name: "trace-retry",
      contract: participants.Provider.participant,
    });
    const service = await TrellisService.connect({
      trellisUrl: runtime.trellisUrl,
      participant: participants.Provider.participant,
      name: "trace-retry",
      seed: identity.seed,
    }).orThrow();
    let running: Promise<unknown> | undefined;
    try {
      await service.handleEcho(async ({ input }) => Result.ok(input));
      let calls = 0;
      service.jobs.work.handle(async ({ job }) => {
        const answer = await service.echo(job.payload).orThrow();
        if (++calls === 1) return Result.err(new RetryJobError());
        return Result.ok(answer);
      });
      running = service.wait().catch((error: unknown) => error);
      const job = await service.jobs.work.create({ value: "retry" }).orThrow();
      const done = await job.wait().orThrow();
      assert.equal(done.state, "completed");
      assert.equal(calls, 2);
      // The terminal event can arrive before the worker closes its span.
      const attempts = () =>
        spans
          .getFinishedSpans()
          .filter(
            (s) =>
              s.attributes["trellis.job.id"] === job.id &&
              s.kind === SpanKind.CONSUMER,
          );
      await runtime.waitFor(() => attempts().length === 2);
      const all = spans.getFinishedSpans();
      const created = all.find(
        (s) =>
          s.attributes["trellis.job.id"] === job.id &&
          s.kind === SpanKind.PRODUCER,
      );
      assert(created);
      assert.equal(
        new Set(attempts().map((s) => s.spanContext().traceId)).size,
        2,
      );
      for (const attempt of attempts()) {
        assert(
          attempt.links.some(
            ({ context }) =>
              context.traceId === created.spanContext().traceId &&
              context.spanId === created.spanContext().spanId,
          ),
        );
        const client = all.find(
          (s) =>
            s.parentSpanContext?.spanId === attempt.spanContext().spanId &&
            s.attributes["rpc.method"] === "Echo",
        );
        assert(client);
        const server = all.find(
          (s) => s.parentSpanContext?.spanId === client.spanContext().spanId,
        );
        assert(server);
        assert.equal(
          server.spanContext().traceId,
          attempt.spanContext().traceId,
        );
        assert.equal(
          server.attributes["trellis.request.id"],
          client.attributes["trellis.request.id"],
        );
      }
    } finally {
      await service.stop();
      if (running) assert.equal(await running, undefined);
    }
  });
});

test("a refused Auth call is logged once in trellis-server under the reference its caller gets", async () => {
  await withTracedRuntime(async (runtime) => {
    const user = await runtime.createUser({ name: "Reference Reader" });
    await runtime.grantUserCapabilities({
      user,
      capabilityIds: apps.DirectoryCaller.request.requiredCapabilities,
    });
    const login = await runtime.registerClient({
      name: "Reference reader",
      contract: apps.DirectoryCaller.request,
      user,
    });
    const client = await connectNativeClient({
      ...login,
      request: apps.DirectoryCaller.request,
    }).orThrow();
    try {
      const missing = codecs.ulid.decode(`U${ulid()}`);
      const failed = await client.usersGet({ userId: missing });
      assert(failed.isErr());
      const reference = references(failed.error);

      const line = JSON.parse(
        await lineWith(
          runtime,
          () => runtime.controlPlaneOutput(),
          reference.id,
        ),
      ) as { level: string; fields: Record<string, unknown> };
      assert.equal(line.level, "INFO");
      assert.equal(line.fields.error_id, reference.id);
      assert.equal(line.fields.request_id, reference.requestId);
      assert.equal(line.fields.trace_id, reference.traceId);
      const server = () =>
        collector.spans.find(
          (s) =>
            s.traceId === reference.traceId && s.spanId === line.fields.span_id,
        );
      await runtime.waitFor(() => server() !== undefined);
      const refused = server();
      assert(refused);
      assert.equal(
        refused.attributes["trellis.request.id"],
        reference.requestId,
      );
      assert.equal(refused.attributes["rpc.method"], "Users.Get");
      assert.equal(refused.status?.code, 2);
      assert(
        spans
          .getFinishedSpans()
          .some(
            (s) =>
              s.spanContext().traceId === reference.traceId &&
              s.spanContext().spanId === refused.parentSpanId,
          ),
      );
      assert(
        String(line.fields.route).endsWith("Users.Get"),
        String(line.fields.route),
      );
      assert.equal(line.fields.code, "not_found");
      assert.equal(
        line.fields.caller_principal,
        codecs.ulid.decode(user.principalId),
      );
      assert(
        String(line.fields.error).includes(missing),
        String(line.fields.error),
      );
    } finally {
      await client.connection.close();
    }
  });
});
