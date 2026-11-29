import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import "../../../ts/packages/trellis/auth/protocol_wasm_provider.ts";
import { initializeProtocolWasmSync } from "../../../ts/packages/trellis/auth/protocol_wasm.ts";
import { readFile } from "node:fs/promises";
import { createResponseProof } from "../../../ts/packages/trellis/auth/proof.ts";
import { sessionResponseSigningDigest } from "../../../ts/packages/trellis/auth/message_digests.ts";
import { trellisCrypto } from "../../../ts/packages/trellis/auth/crypto.ts";
import {
  authenticateProviderCertificateWasm,
  verifySessionResponseWasm,
} from "../../../ts/packages/trellis/auth/protocol_wasm.ts";
import { create_session_authority_handle } from "../../../ts/packages/trellis/auth/protocol_wasm/provider/trellis_protocol_wasm.js";

initializeProtocolWasmSync();
const fixture = JSON.parse(await readFile(process.argv[2], "utf8"));
const encoder = new TextEncoder();
const signer = await (
  await trellisCrypto()
).signerFromSeed(
  new Uint8Array(Buffer.from(fixture.providerSeed, "base64url")),
);
assert.equal(
  await createResponseProof(
    signer,
    fixture.verification.response,
    encoder.encode(fixture.payload),
  ),
  fixture.verification.proof,
);
const handle = create_session_authority_handle(
  JSON.stringify(fixture.authorityVerification),
  encoder.encode(JSON.stringify(fixture.authority)),
);
// Callers authenticate the provider certificate once, when they fetch it.
const certificate = await authenticateProviderCertificateWasm(
  encoder.encode(JSON.stringify(fixture.verification.certificate)),
  {
    issuer: fixture.verification.certificateIssuer,
    trellisInstanceId: fixture.authorityVerification.trellisInstanceId,
    audienceNatsAccount: fixture.authorityVerification.audienceNatsAccount,
    nowUnixSeconds: fixture.verification.policy.nowUnixSeconds,
  },
);
try {
  const verify = (input = fixture.verification, payload = fixture.payload) =>
    verifySessionResponseWasm({
      ...input,
      certificate: certificate.handle,
      providerHandle: handle,
      payloadSha256: createHash("sha256").update(payload).digest(),
    });
  const accepted = await verify();
  assert.equal(accepted.ok, true);
  assert.deepEqual(accepted.response, fixture.verification.response);
  assert.equal(
    Buffer.from(
      await sessionResponseSigningDigest(
        fixture.verification.response,
        encoder.encode(fixture.payload),
      ),
    ).toString("base64url"),
    fixture.digest,
  );
  assert.equal(
    (await verify(fixture.verification, "broker-substituted result")).ok,
    false,
  );
  assert.equal(
    (await verify({ ...fixture.verification, receivedSubject: "_INBOX.other" }))
      .ok,
    false,
  );
  assert.equal(
    (await verify({ ...fixture.verification, knownRevoked: true })).ok,
    false,
  );
  const replayed = structuredClone(fixture.verification);
  replayed.pendingRequest.requestId = "RQ01JY0000000000000000000099";
  assert.equal((await verify(replayed)).ok, false);
  const unimplemented = structuredClone(fixture.verification);
  unimplemented.action.name = "Documents.Delete";
  assert.equal((await verify(unimplemented)).ok, false);
} finally {
  handle.free();
}
