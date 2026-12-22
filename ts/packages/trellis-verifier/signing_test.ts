import assert from "node:assert/strict";
import { generateKeyPairSync, verify } from "node:crypto";
import { test } from "node:test";
import { liveServerProofDigest } from "../trellis/auth/message_digests.ts";
import { createAuth } from "../trellis/auth/session_auth.ts";

test("native Live signatures remain bound to the session key, subject and DATA", async () => {
  const keys = [generateKeyPairSync("ed25519"), generateKeyPairSync("ed25519")];
  const sessions = await Promise.all(
    keys.map(({ privateKey }) =>
      createAuth({ sessionKeySeed: privateKey.export({ format: "jwk" }).d! }),
    ),
  );
  const context = Buffer.alloc(32, 1).toString("base64url");
  const frame = Buffer.from('D\x00\x00\x00\x00\x00\x00\x00\x01{"value":"ok"}');
  const digest = await liveServerProofDigest(
    context,
    "live.v1.data.first",
    frame,
  );
  const other = await liveServerProofDigest(
    context,
    "live.v1.data.other",
    frame,
  );
  for (const i of [0, 1, 0]) {
    const auth = sessions[i]!;
    const proof = auth.signLiveData!(digest);
    assert(verify(null, digest, keys[i]!.publicKey, proof));
    assert(!verify(null, digest, keys[1 - i]!.publicKey, proof));
    assert(!verify(null, other, keys[i]!.publicKey, proof));
    assert.throws(() => auth.signLiveData!(digest.subarray(1)));
  }
});
