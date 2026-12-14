import assert from "node:assert/strict";
import { test } from "node:test";

import { clockOffsetFromResponse } from "./oauth_core.ts";
import { correctedIatSeconds, estimateMidpointClockOffsetMs } from "./time.ts";

test("estimateMidpointClockOffsetMs uses the request midpoint", () => {
  assert.deepEqual(
    estimateMidpointClockOffsetMs({
      requestStartedAtMs: 1_000,
      responseReceivedAtMs: 1_400,
      serverNowSeconds: 2,
    }),
    800,
  );
});

test("an OAuth clock sample just before a second boundary covers newly issued peer authority", () => {
  const issuedAt = 1_700_000_001;
  const response = new Response(null, {
    headers: { Date: new Date(issuedAt * 1000 - 10).toUTCString() },
  });
  for (const drift of [-90_000, 90_000]) {
    const local = issuedAt * 1000 + drift;
    const offset = clockOffsetFromResponse(response, local - 15, local - 5);
    assert.equal(correctedIatSeconds(local + 5, offset), issuedAt);
  }
});
