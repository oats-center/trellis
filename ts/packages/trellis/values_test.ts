import assert from "node:assert/strict";
import { test } from "node:test";

import { isErr, isOk } from "@oatscenter/result";

import {
  ID_PREFIXES,
  type IdKind,
  newBareUlid,
  newId,
  parseBareUlid,
  parseId,
  parseUlid,
} from "./values.ts";

test("an ID parses only with its kind's prefix, kept as given", () => {
  const bare = "01ARZ3NDEKTSV4RRFFQ69G5FAV";
  for (const text of [`S${bare}`, `D${bare}`]) {
    const parsed = parseId(text, "serviceDeployment", "deviceDeployment");
    assert.ok(isOk(parsed), text);
    assert.equal(parsed.take() as string, text);
  }
  // A bare ULID, another kind's prefix, lowercase, or anything that would
  // change a NATS subject is refused.
  for (const text of [
    bare,
    `U${bare}`,
    `SI${bare}`,
    `s${bare}`,
    bare.toLowerCase(),
    `S${bare}.>`,
    `S*${bare}`,
    `SXY${bare}`,
    "",
  ]) {
    assert.ok(
      isErr(parseId(text, "serviceDeployment", "deviceDeployment")),
      text,
    );
  }
  const job = newId("job") as string;
  assert.match(job, /^J[0-7][0-9A-HJKMNP-TV-Z]{25}$/);
  assert.ok(isOk(parseId(job, "job")));
  assert.ok(isErr(parseId(job, "operation")));
});

test("the formerly bare kinds parse only with their own prefix", () => {
  const kinds: IdKind[] = [
    "request",
    "errorReference",
    "event",
    "audit",
    "idempotencyKey",
    "allocation",
    "installation",
    "webhookDelivery",
    "webhookAttempt",
    "heartbeat",
    "oauthGrant",
    "portalSession",
    "oauthTransaction",
  ];
  for (const kind of kinds) {
    const made = newId(kind) as string;
    const prefix = ID_PREFIXES[kind];
    assert.equal(made.slice(0, 2), prefix);
    assert.ok(isOk(parseId(made, kind)), made);
    const other = kind === "request" ? "errorReference" : "request";
    const ulid = made.slice(2);
    for (const wrong of [
      ulid,
      made.toLowerCase(),
      `${prefix.toLowerCase()}${ulid}`,
      `${ID_PREFIXES[other]}${ulid}`,
      made.slice(0, -1),
      `${made}0`,
    ]) {
      assert.ok(isErr(parseId(wrong, kind)), wrong);
    }
  }
});

test("the IDL ulid needs a prefix and a service's bare_ulid has none", () => {
  const bare = newBareUlid() as string;
  assert.ok(isErr(parseUlid(bare)));
  assert.ok(isOk(parseBareUlid(bare)));
  const job = newId("job") as string;
  assert.ok(isOk(parseUlid(job)));
  assert.ok(isErr(parseBareUlid(job)));
  assert.ok(isErr(parseBareUlid(bare.toLowerCase())));
});
