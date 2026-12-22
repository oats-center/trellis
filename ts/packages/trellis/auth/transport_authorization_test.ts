import assert from "node:assert/strict";
import { test } from "node:test";

import vectors from "../../../../integration/fixtures/protocol/transport-authorization/vectors.json" with { type: "json" };
import {
  classifyTransportAuthorizationWasm,
  prepareTransportPolicy,
  transportAuthorizationDigestWasm,
  type TransportAuthorizationV1,
  type TransportPolicyClass,
} from "./protocol_wasm.ts";

type Case = {
  name: string;
  admitted: TransportAuthorizationV1;
  allowed: TransportAuthorizationV1;
  now: number;
  class: TransportPolicyClass;
  reverseClass?: TransportPolicyClass;
};

type DigestCase = {
  name: string;
  policy: TransportAuthorizationV1;
  digest: string;
};

test("shared transport vectors classify identically in TypeScript over WASM", async () => {
  const cases = (vectors as { cases: Case[] }).cases;
  assert(cases.length > 0, "shared vectors must cover behavior");
  for (const testCase of cases) {
    assert.deepEqual(
      await classifyTransportAuthorizationWasm(
        testCase.admitted,
        testCase.allowed,
        testCase.now,
      ),
      testCase.class,
      testCase.name,
    );
    if (testCase.reverseClass) {
      assert.deepEqual(
        await classifyTransportAuthorizationWasm(
          testCase.allowed,
          testCase.admitted,
          testCase.now,
        ),
        testCase.reverseClass,
        `${testCase.name} (reverse)`,
      );
    }
  }
});

test("shared transport digests match the cross-language fixture", async () => {
  const digests = (vectors as { digests: DigestCase[] }).digests;
  assert(digests.length > 0);
  for (const entry of digests) {
    assert.deepEqual(
      await transportAuthorizationDigestWasm(entry.policy),
      entry.digest,
      entry.name,
    );
  }
});

test("repeated coverage checks observe expiry and a narrowed caller policy", async () => {
  const admitted = prepareTransportPolicy({
    format: vectors.format,
    account: "AACCOUNT",
    publishAllow: ["orders.*"],
    subscribeAllow: [],
    response: null,
    hardExpiresAt: 1200,
  });
  const allowed = structuredClone(admitted);
  assert.equal(
    await classifyTransportAuthorizationWasm(admitted, allowed, 1198),
    "current",
  );
  allowed.publishAllow[0] = "orders.one";
  assert.equal(
    await classifyTransportAuthorizationWasm(admitted, allowed, 1199),
    "reduction_required",
  );
  allowed.publishAllow[0] = "orders.*";
  assert.equal(
    await classifyTransportAuthorizationWasm(admitted, allowed, 1199),
    "current",
  );
  assert.equal(
    await classifyTransportAuthorizationWasm(admitted, allowed, 1200),
    "reduction_required",
  );
});
