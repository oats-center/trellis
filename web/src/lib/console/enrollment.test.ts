import assert from "node:assert/strict";
import { test } from "node:test";
import {
  formatLocalDateInput,
  formatRetirementDuration,
  hoursFromRetirementSeconds,
  localDateToExpiry,
  secondsFromRetirementHours,
} from "./enrollment.ts";

test("date input parses as local end of day and round-trips across timezones", () => {
  const originalTz = process.env.TZ;
  process.env.TZ = "America/Chicago";
  try {
    // 2026-06-15 23:59:59 CDT (UTC-5) -> 2026-06-16T04:59:59Z
    const expiry = localDateToExpiry("2026-06-15");
    assert.equal(expiry, "2026-06-16T04:59:59Z");
    assert.equal(formatLocalDateInput(expiry), "2026-06-15");
    // Midnight UTC on the 15th is still the 14th in Chicago.
    assert.equal(formatLocalDateInput("2026-06-15T00:00:00Z"), "2026-06-14");
    assert.equal(localDateToExpiry(""), undefined);
    assert.equal(localDateToExpiry("2026-02-30"), undefined);
  } finally {
    if (originalTz === undefined) delete process.env.TZ;
    else process.env.TZ = originalTz;
  }
});

test("sub-hour and fractional retirement durations format cleanly and preserve exact seconds", () => {
  assert.equal(formatRetirementDuration(86400), "24 hours");
  assert.equal(formatRetirementDuration(3600), "1 hour");
  assert.equal(formatRetirementDuration(5400), "1 hour 30 minutes");
  assert.equal(formatRetirementDuration(1800), "30 minutes");
  assert.equal(formatRetirementDuration(45), "45 seconds");

  const halfHour = hoursFromRetirementSeconds(1800);
  assert.equal(halfHour, 0.5);
  assert.equal(secondsFromRetirementHours(halfHour, 1800), 1800);

  const ninetyMinutes = hoursFromRetirementSeconds(5400);
  assert.equal(ninetyMinutes, 1.5);
  assert.equal(secondsFromRetirementHours(ninetyMinutes, 5400), 5400);
  assert.equal(secondsFromRetirementHours(0.75, 1800), 2700);
  assert.equal(secondsFromRetirementHours(2, 5400), 7200);
});
