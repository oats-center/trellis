import assert from "node:assert/strict";
import { test } from "node:test";
// Live control hashing serves requests: load the provider protocol build.
import "./protocol_wasm_provider.ts";

import {
  liveDataSubject,
  liveDataSubscription,
  liveGenerateNonce,
  liveLogicalControlHash,
  liveObserveSubject,
  liveObserveWildcardSubject,
  liveParseControl,
  liveParseFrame,
  liveParseU64s,
  liveValidateSubject,
} from "./protocol_wasm.ts";
import {
  liveServerProofDigest,
  liveVerifyServerProof,
} from "./message_digests.ts";
import { trellisCrypto } from "./crypto.ts";
import { base64urlEncode, utf8 } from "./utils.ts";
import vectors from "../../../../integration/fixtures/protocol/live-protocol/vectors.json" with { type: "json" };

type ProofVector = {
  name: string;
  keySeedHex: string;
  contextDigest: string;
  subject: string;
  bodyUtf8: string;
  proof: string;
};

test("provider server-message proofs match the pinned language-neutral vectors", async () => {
  const sender = {};
  const receiver = {};
  for (const vector of vectors as ProofVector[]) {
    const keySeed = new Uint8Array(
      (vector.keySeedHex.match(/../g) ?? []).map((byte) =>
        Number.parseInt(byte, 16),
      ),
    );
    const signer = await (await trellisCrypto()).signerFromSeed(keySeed);
    const publicKey = signer.publicKey;
    const body = utf8(vector.bodyUtf8);
    const digest = await liveServerProofDigest(
      vector.contextDigest,
      vector.subject,
      body,
      sender,
    );
    const signature = await signer.sign(digest);
    assert.deepEqual(
      base64urlEncode(signature),
      vector.proof,
      `${vector.name}: TS signature must equal the pinned Rust proof`,
    );
    await liveVerifyServerProof(
      vector.proof,
      vector.contextDigest,
      vector.subject,
      body,
      publicKey,
      receiver,
    );
    // A permissive decoder would recover the same signature when the
    // unused bits in its final base64url character are nonzero.
    const alias =
      vector.proof.slice(0, -1) +
      String.fromCharCode(vector.proof.charCodeAt(vector.proof.length - 1) + 1);
    for (const malformed of [alias, vector.proof + "=="]) {
      await assert.rejects(
        liveVerifyServerProof(
          malformed,
          vector.contextDigest,
          vector.subject,
          body,
          publicKey,
          receiver,
        ),
      );
    }
    // A proof from before renewal must fail even on the same data subject.
    await assert.rejects(
      liveVerifyServerProof(
        vector.proof,
        base64urlEncode(new Uint8Array(32)),
        vector.subject,
        body,
        publicKey,
        receiver,
      ),
    );
    await assert.rejects(
      liveVerifyServerProof(
        vector.proof,
        vector.contextDigest,
        `${vector.subject}x`,
        body,
        publicKey,
        sender,
      ),
    );
  }
});

test("overlapping proofs on one session bind each body independently", async () => {
  const { contextDigest, subject } = vectors[0]!;
  const session = {};
  const bodies = [utf8("first"), utf8("second"), utf8("third")];
  const concurrent = await Promise.all(
    bodies.map((body) =>
      liveServerProofDigest(contextDigest, subject, body, session),
    ),
  );
  for (const [index, body] of bodies.entries()) {
    assert.deepEqual(
      concurrent[index],
      await liveServerProofDigest(contextDigest, subject, body),
    );
  }
});

test("live subject derivation, nonces, and counters agree with Rust", () => {
  const nonce = liveGenerateNonce("session");
  assert.match(nonce, /^LS[0-7][0-9A-HJKMNP-TV-Z]{25}$/);
  assert.deepEqual(liveParseU64s("0"), 0);
  assert.deepEqual(liveParseU64s("18446744073709551615"), 18446744073709551615);
  for (const invalid of ["", "00", "01", "+1", "-1", "1.0"]) {
    assert.throws(() => liveParseU64s(invalid), Error, invalid);
  }

  const provider = "provider-connection";
  const consumer = "consumer-connection";
  const open = liveGenerateNonce("open");
  const dataSubject = liveDataSubject(provider, consumer, open, nonce);
  assert.equal(
    liveDataSubscription(consumer, open),
    `live.v1.data.*.${base64urlEncode(utf8(consumer))}.${open}.*`,
  );
  assert.throws(() => liveDataSubscription(consumer, nonce));
  assert.deepEqual(
    dataSubject,
    `live.v1.data.${base64urlEncode(utf8(provider))}.${base64urlEncode(
      utf8(consumer),
    )}.${open}.${nonce}`,
  );
  liveValidateSubject(dataSubject);
  const base = "live.v1.route.YXBpQHYx.ZGVwLTAx.Watch";
  assert.deepEqual(
    liveObserveSubject(base, provider, nonce),
    `${base}.observe.${base64urlEncode(utf8(provider))}.${nonce}`,
  );
  assert.deepEqual(
    liveObserveWildcardSubject(base, provider),
    `${base}.observe.${base64urlEncode(utf8(provider))}.*`,
  );
  assert.throws(() => liveValidateSubject("live.v1.data.*.x.y.z"));
});

test("live control and frame parsing is strict across the shared bridge", () => {
  const session = liveGenerateNonce("session");
  const challenge = liveGenerateNonce("challenge");
  const control = `{"format":"trellis.live.v1","type":"control","sessionId":"${session}","controlSeq":"2","action":"pulse","challengeId":"${challenge}","receivedSeq":"4","consumedSeq":"4"}`;
  const parsed = liveParseControl(utf8(control));
  assert.deepEqual(parsed.action, "pulse");
  assert.deepEqual(parsed.controlSeq, "2");
  const firstHash = liveLogicalControlHash(utf8(control));
  assert.notEqual(
    firstHash,
    liveLogicalControlHash(
      utf8(control.replace('"consumedSeq":"4"', '"consumedSeq":"3"')),
    ),
  );
  assert.throws(() => liveParseControl(utf8(control.replace('"2"', '"02"'))));
  assert.throws(() =>
    liveParseControl(utf8(control.replace('"pulse"', '"unknown"'))),
  );

  const data = {
    format: "trellis.live.v1",
    type: "data",
    sessionId: session,
    seq: "1",
    value: { text: "oats 🌾", nested: [false, null, 1] },
  };
  const encoded = utf8(JSON.stringify(data));
  const { value, ...envelope } = data;
  const reordered = utf8(JSON.stringify({ value, ...envelope }, null, 2));
  for (const body of [encoded, reordered]) {
    assert.deepEqual(liveParseFrame(body, body.length), data);
    assert.throws(() => liveParseFrame(body, body.length - 1));
  }
  for (const extra of [
    { seq: "01" },
    { sessionId: challenge },
    { unknown: true },
  ]) {
    assert.throws(() =>
      liveParseFrame(utf8(JSON.stringify({ ...data, ...extra })), 1_048_576),
    );
  }
  const frame = `{"format":"trellis.live.v1","type":"challenge","sessionId":"${session}","challengeId":"${challenge}","lastSentSeq":"0"}`;
  const parsedFrame = liveParseFrame(utf8(frame), 1_048_576);
  assert.deepEqual(parsedFrame.type, "challenge");
  assert.throws(() =>
    liveParseFrame(
      utf8(frame.replace('"lastSentSeq":"0"', '"lastSentSeq":"00"')),
      1_048_576,
    ),
  );
  const end = `{"format":"trellis.live.v1","type":"end","sessionId":"${session}","finalSeq":"1","terminal":{"reason":"complete","error":null}}`;
  assert.deepEqual(liveParseFrame(utf8(end), 1_048_576).type, "end");
  assert.throws(() =>
    liveParseFrame(utf8(end.replace('"complete"', '"peer_lost"')), 1_048_576),
  );
});
