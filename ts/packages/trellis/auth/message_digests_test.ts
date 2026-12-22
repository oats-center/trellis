import assert from "node:assert/strict";
import { generateKeyPairSync, sign } from "node:crypto";
import { test } from "node:test";

import {
  liveServerProofDigest,
  sessionEventSigningDigest,
  sessionRequestSigningDigest,
  sessionResponseSigningDigest,
  transferDataPrefix,
  transferFrameDigest,
  transferServerProofDigest,
} from "./message_digests.ts";
import type {
  SessionEvent,
  SessionRequest,
  SessionResponse,
  TransferFrameDescriptor,
} from "./protocol_wasm.ts";
import { base64urlEncode } from "./utils.ts";
import { createSha256 } from "../sha256.ts";
import {
  verifyProofDigest,
  transferFrameDigest as wasmFrameDigest,
  transferServerProofDigest as wasmServerDigest,
} from "./protocol_wasm.ts";
import vectors from "../../../../integration/fixtures/protocol/message-digests/vectors.json" with { type: "json" };

type Vector = {
  kind: string;
  payloadHex: string;
  previousHex?: string;
  digest: string;
  contextDigest?: string;
  subject?: string;
  descriptor?: TransferFrameDescriptor;
  request?: SessionRequest;
  event?: SessionEvent;
  response?: SessionResponse;
};

const bytes = (hex: string) =>
  Uint8Array.from(hex.match(/../g) ?? [], (byte) => Number.parseInt(byte, 16));

test("interleaved provider signatures must match both the current key and digest", async () => {
  const first = generateKeyPairSync("ed25519");
  const second = generateKeyPairSync("ed25519");
  const a = first.publicKey.export({ format: "jwk" }).x;
  const b = second.publicKey.export({ format: "jwk" }).x;
  assert(a && b);
  const frame = (vectors as Vector[]).find((v) => v.kind === "liveServerProof");
  assert(frame?.contextDigest && frame.subject);
  const digest = await liveServerProofDigest(
    frame.contextDigest,
    frame.subject,
    bytes(frame.payloadHex),
  );
  const proof = sign(null, digest, first.privateKey).toString("base64url");
  verifyProofDigest(proof, digest, a);
  const changed = new Uint8Array(digest);
  changed[0] ^= 1;
  assert.throws(() => verifyProofDigest(proof, changed, a));
  assert.throws(() => verifyProofDigest(proof, digest, b));
  // The signature would be valid if a binding silently truncated the digest
  // or accepted a padded public key.
  assert.throws(() =>
    verifyProofDigest(proof, new Uint8Array([...digest, 0]), a),
  );
  assert.throws(() => verifyProofDigest(proof, digest, a + "="));
  verifyProofDigest(
    sign(null, digest, second.privateKey).toString("base64url"),
    digest,
    b,
  );
  verifyProofDigest(proof, digest, a);
});

test("native per-message digests equal the pinned Rust protocol vectors", async () => {
  for (const vector of vectors as Vector[]) {
    let payload: Uint8Array = bytes(vector.payloadHex);
    if (vector.previousHex !== undefined) {
      const previous = bytes(vector.previousHex);
      const hash = createSha256();
      hash.update(previous);
      hash.update(payload);
      payload = transferDataPrefix(
        previous.length,
        payload.length,
        hash.snapshot(),
      );
      const wasm =
        vector.kind === "transferFrame"
          ? wasmFrameDigest(vector.descriptor!, payload)
          : wasmServerDigest(
              vector.contextDigest!,
              vector.subject!,
              vector.descriptor!,
              payload,
            );
      assert.equal(base64urlEncode(wasm), vector.digest);
    }
    const digest =
      vector.kind === "transferFrame"
        ? await transferFrameDigest(vector.descriptor!, payload)
        : vector.kind === "transferServerProof"
          ? await transferServerProofDigest(
              vector.contextDigest!,
              vector.subject!,
              vector.descriptor!,
              payload,
            )
          : vector.kind === "liveServerProof"
            ? await liveServerProofDigest(
                vector.contextDigest!,
                vector.subject!,
                payload,
              )
            : vector.kind === "sessionRequest"
              ? await sessionRequestSigningDigest(vector.request!, payload)
              : vector.kind === "sessionEvent"
                ? await sessionEventSigningDigest(vector.event!, payload)
                : await sessionResponseSigningDigest(vector.response!, payload);
    assert.equal(base64urlEncode(digest), vector.digest, vector.kind);
  }
});

test("repeated publications bind the current authority, route and event bytes", async () => {
  const vector = (vectors as Vector[]).find((v) => v.kind === "sessionEvent");
  assert(vector?.event);
  const event = { ...vector.event };
  const payload = bytes(vector.payloadHex);
  const descriptor = {};
  const digest = async () =>
    base64urlEncode(
      await sessionEventSigningDigest(event, payload, descriptor),
    );
  for (const change of [
    { authorityDigest: base64urlEncode(new Uint8Array(32)) },
    { apiId: "other.v1@v1" },
    { apiGeneration: "4" },
    { acceptedRevision: "6" },
    { action: "event.Updated" },
    { subject: "events.v1.other.Changed" },
    { eventId: "EV01J0000000000000000000000C" },
    { eventTime: "2026-10-22T12:00:01.000Z" },
    { issuedAt: event.issuedAt + 1 },
  ]) {
    assert.equal(await digest(), vector.digest);
    Object.assign(event, change);
    assert.notEqual(await digest(), vector.digest);
    Object.assign(event, vector.event);
  }
  payload[0] ^= 1;
  assert.notEqual(await digest(), vector.digest);
});

test("a DATA proof binds prior bytes, current bytes, boundaries, sequence and subject", async () => {
  const [, frame, server] = vectors as Vector[];
  const previous = bytes(frame.previousHex!);
  const payload = bytes(frame.payloadHex);
  const hash = createSha256();
  hash.update(previous);
  const candidate = hash.copy();
  candidate.update(payload);
  const prefix = transferDataPrefix(
    previous.length,
    payload.length,
    candidate.snapshot(),
  );
  const changed = payload.slice();
  changed[0] ^= 1;
  const bad = hash.copy();
  bad.update(changed);
  previous[0] ^= 1;
  const altered = createSha256();
  altered.update(previous);
  altered.update(payload);
  for (const invalid of [
    transferDataPrefix(previous.length, payload.length, bad.snapshot()),
    transferDataPrefix(previous.length, payload.length, altered.snapshot()),
    transferDataPrefix(
      previous.length - 1,
      payload.length + 1,
      candidate.snapshot(),
    ),
  ]) {
    assert.notEqual(
      base64urlEncode(await transferFrameDigest(frame.descriptor!, invalid)),
      frame.digest,
    );
  }
  hash.update(payload);
  assert.equal(
    base64urlEncode(
      await transferFrameDigest(
        frame.descriptor!,
        transferDataPrefix(previous.length, payload.length, hash.digest()),
      ),
    ),
    frame.digest,
  );
  assert.notEqual(
    base64urlEncode(
      await transferFrameDigest(
        { ...frame.descriptor!, sequence: "3" },
        prefix,
      ),
    ),
    frame.digest,
  );
  await assert.rejects(
    transferFrameDigest({ ...frame.descriptor!, sequence: "0" }, prefix),
  );
  await assert.rejects(
    transferServerProofDigest(
      server.contextDigest!,
      server.subject!.replace("download", "upload"),
      server.descriptor!,
      prefix,
    ),
  );
});
