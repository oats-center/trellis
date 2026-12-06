import assert from "node:assert/strict";
import { test } from "node:test";
import { retryAfterMsFromResponse } from "../auth/oauth_core.ts";
import { AuthError } from "../errors/AuthError.ts";
import { rateLimitRetryDelayMs } from "./generations.ts";

test("retryAfterMsFromResponse parses seconds, HTTP dates, and clamps bounds", () => {
  const now = Date.UTC(2026, 11, 6, 17, 0, 0);
  assert.equal(
    retryAfterMsFromResponse(
      new Response(null, { status: 429, headers: { "Retry-After": "60" } }),
      now,
    ),
    60_000,
  );
  assert.equal(
    retryAfterMsFromResponse(
      new Response(null, { status: 429, headers: { "Retry-After": "0" } }),
      now,
    ),
    1_000,
  );
  assert.equal(
    retryAfterMsFromResponse(
      new Response(null, { status: 429, headers: { "Retry-After": "9999" } }),
      now,
    ),
    300_000,
  );
  assert.equal(
    retryAfterMsFromResponse(
      new Response(null, {
        status: 429,
        headers: { "Retry-After": new Date(now + 15_000).toUTCString() },
      }),
      now,
    ),
    15_000,
  );
  assert.equal(
    retryAfterMsFromResponse(new Response(null, { status: 429 }), now),
    undefined,
  );
});

test("rateLimitRetryDelayMs honors Retry-After and falls back to bounded backoff on 429/OAuthBusy", () => {
  const withHeader = new AuthError({
    reason: "OAuthUnavailable",
    context: { status: 429, retryAfterMs: 45_000 },
  });
  assert.equal(rateLimitRetryDelayMs(withHeader, 1), 45_000);
  assert.equal(
    rateLimitRetryDelayMs(new Error("wrapped", { cause: withHeader }), 1),
    45_000,
  );

  const withoutHeader = new AuthError({ reason: "OAuthBusy" });
  assert.equal(rateLimitRetryDelayMs(withoutHeader, 1), 10_000);
  assert.equal(rateLimitRetryDelayMs(withoutHeader, 2), 20_000);
  assert.equal(rateLimitRetryDelayMs(withoutHeader, 4), 60_000);

  const nonRateLimit = new AuthError({
    reason: "OAuthUnavailable",
    context: { status: 503 },
  });
  assert.equal(rateLimitRetryDelayMs(nonRateLimit, 1), undefined);
});
