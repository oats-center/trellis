import assert from "node:assert/strict";
import test from "node:test";
import {
  detectUnitSpec,
  fromWireUnit,
  pickDisplayUnit,
  toWireUnit,
} from "./units.ts";

test("detects duration wire units from camelCase, snake_case, and descriptions", () => {
  assert.equal(detectUnitSpec("timeoutMs", "Timeout")?.wireUnit.id, "ms");
  assert.equal(
    detectUnitSpec("retry_delay_ms", "Retry delay")?.wireUnit.id,
    "ms",
  );
  assert.equal(detectUnitSpec("ttlSeconds", "Cache TTL")?.wireUnit.id, "s");
  assert.equal(
    detectUnitSpec("sessionWindow", "Session window", "Lifetime in seconds")
      ?.wireUnit.id,
    "s",
  );
  assert.equal(
    detectUnitSpec("pollMinutes", "Poll interval")?.wireUnit.id,
    "min",
  );
  assert.equal(
    detectUnitSpec("retireHours", "Retire after")?.wireUnit.id,
    "hr",
  );
});

test("detects byte-size wire units and ignores plain numbers", () => {
  assert.equal(
    detectUnitSpec("maxUploadBytes", "Max upload")?.wireUnit.id,
    "B",
  );
  assert.equal(
    detectUnitSpec("body_limit_bytes", "Body limit")?.wireUnit.id,
    "B",
  );
  assert.equal(detectUnitSpec("maxFileMb", "Max file size")?.wireUnit.id, "MB");
  assert.equal(detectUnitSpec("maxRetries", "Max retries"), null);
  assert.equal(detectUnitSpec("port", "Listen port"), null);
});

test("picks cleanest display unit and round-trips wire conversions", () => {
  const byteSpec = detectUnitSpec("maxUploadBytes", "Max upload")!;
  const fiftyMb = 50 * 1024 * 1024;
  const chosenByteUnit = pickDisplayUnit(fiftyMb, byteSpec);
  assert.equal(chosenByteUnit.id, "MB");
  assert.equal(fromWireUnit(fiftyMb, byteSpec.wireUnit, chosenByteUnit), 50);
  assert.equal(
    toWireUnit(50, chosenByteUnit, byteSpec.wireUnit, true),
    fiftyMb,
  );

  const durationSpec = detectUnitSpec("timeoutMs", "Timeout")!;
  const fiveMinutesMs = 5 * 60 * 1000;
  const chosenDurationUnit = pickDisplayUnit(fiveMinutesMs, durationSpec);
  assert.equal(chosenDurationUnit.id, "min");
  assert.equal(
    fromWireUnit(fiveMinutesMs, durationSpec.wireUnit, chosenDurationUnit),
    5,
  );
  assert.equal(
    toWireUnit(5, chosenDurationUnit, durationSpec.wireUnit, true),
    fiveMinutesMs,
  );
});
