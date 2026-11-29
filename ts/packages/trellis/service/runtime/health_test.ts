import assert from "node:assert/strict";
import { test } from "node:test";
import Value from "typebox/value";

import { HealthHeartbeatSampleCodec } from "../../internal_sdk/generated/types/_internal/p0.js";
import { createHealthHeartbeatSample, ServiceHealthRuntime } from "./health.ts";
import { HealthResponseSchema } from "./health_schemas.ts";

test("health heartbeat codecs round-trip duration and participant data", () => {
  const heartbeat = createHealthHeartbeatSample({
    serviceName: "activity",
    instanceId: "instance-1",
    contractId: "trellis.audit@v1",
    contractDigest: "digest",
    startedAt: "2026-01-01T00:00:00.000Z",
    publishIntervalMs: 30_000,
    checks: [{ name: "nats", status: "ok", latencyMs: 1 }],
    info: {
      version: "1.2.3",
      info: { build: "abc123" },
    },
  });

  assert.deepEqual(heartbeat.participant.publishIntervalMs, 30_000n);
  const encoded = HealthHeartbeatSampleCodec.encode(heartbeat);
  assert(encoded && typeof encoded === "object");
  const participant = Reflect.get(encoded, "participant");
  assert(participant && typeof participant === "object");
  assert.deepEqual(Reflect.get(participant, "publishIntervalMs"), "30000");
  assert.deepEqual(HealthHeartbeatSampleCodec.decode(encoded), heartbeat);
  assert.deepEqual(heartbeat.reportedStatus, "healthy");
});

test("ServiceHealth aggregates registered checks and info", async () => {
  const health = new ServiceHealthRuntime({
    serviceName: "activity",
    contractId: "trellis.audit@v1",
    contractDigest: "digest",
    publishIntervalMs: 30_000,
  });

  health.setInfo({
    version: "1.2.3",
    info: { build: "abc123" },
  });
  health.add("nats", () => ({ status: "ok" }));
  health.add("db", () => ({
    status: "failed",
    summary: "connection timeout",
  }));

  const response = await health.response();
  const heartbeat = await health.sample();

  // One failed check makes the participant unhealthy although the built-in
  // connection check passes.
  assert.deepEqual(response.status, "unhealthy");
  assert.deepEqual(response.checks.length, 2);
  assert.deepEqual(heartbeat.participant.contractId, "trellis.audit@v1");
  assert.deepEqual(heartbeat.participant.version, "1.2.3");
  assert.deepEqual(heartbeat.reportedStatus, "unhealthy");
  assert.deepEqual(heartbeat.summary, "1 check failing");
  assert.equal(heartbeat.participant.runtime, "node");
  assert.equal(heartbeat.participant.runtimeVersion, process.version);

  // A degraded check, with none failed, makes it degraded.
  health.add("db", () => ({ status: "ok" }));
  health.add("cache", () => ({
    status: "degraded",
    summary: "serving from one replica",
  }));
  const degraded = await health.sample();
  assert.deepEqual(degraded.reportedStatus, "degraded");
  assert.deepEqual(degraded.summary, "1 check degraded");
  assert.deepEqual((await health.response()).status, "degraded");
});

test("health wire schemas accept additive fields", () => {
  assert(
    Value.Check(HealthResponseSchema, {
      status: "healthy",
      service: "activity",
      timestamp: "2026-01-01T00:00:00.000Z",
      checks: [
        {
          name: "nats",
          status: "ok",
          latencyMs: 1,
          region: "primary",
        },
      ],
      requestId: "req_123",
    }),
  );
  assert.deepEqual(
    HealthHeartbeatSampleCodec.decode({
      sample: {
        id: "HB01J00000000000000000000000",
        time: "2026-01-01T00:00:00.000Z",
        source: "activity",
      },
      participant: {
        name: "activity",
        kind: "service",
        instanceId: "instance-1",
        contractId: "trellis.audit@v1",
        contractDigest: "digest",
        startedAt: "2026-01-01T00:00:00.000Z",
        publishIntervalMs: "30000",
        runtime: "node",
        region: "primary",
      },
      reportedStatus: "healthy",
      checks: [
        {
          name: "nats",
          status: "ok",
          latencyMs: 1,
          region: "primary",
        },
      ],
      requestId: "req_123",
    }).reportedStatus,
    "healthy",
  );
});
