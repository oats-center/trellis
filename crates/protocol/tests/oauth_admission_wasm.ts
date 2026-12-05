import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { verifyOAuthAdmissionWasm } from "../../../ts/packages/trellis/auth/protocol_wasm.ts";

const fixture = JSON.parse(await readFile(process.argv[2], "utf8"));
const verify = (signed = fixture.signed, verification = fixture.verification) =>
  verifyOAuthAdmissionWasm(
    new TextEncoder().encode(JSON.stringify(signed)),
    verification,
  );

const accepted = await verify();
assert.equal(accepted.ok, true);
if (!accepted.ok) throw new Error("OAuth admission rejected");
assert.deepEqual(accepted.admission, fixture.signed);
assert.equal(
  Object.isFrozen(accepted.admission.credential.transportPublicKey),
  true,
);
// Consumers cannot mutate verified identity after the trust decision.
assert.throws(() =>
  Object.assign(accepted.admission.credential, { principalId: "other" }),
);
assert.throws(() =>
  Object.assign(accepted.admission.credential.transportPublicKey, {
    publicKey: "other",
  }),
);
assert.throws(() =>
  Object.assign(accepted.admission.credential.binding, {
    nativeDpopJkt: "other",
  }),
);

for (const schemeCase of [fixture.ed25519, fixture.mtls]) {
  const okScheme = await verify(schemeCase.signed, schemeCase.verification);
  assert.equal(okScheme.ok, true);
  if (!okScheme.ok) throw new Error("Scheme OAuth admission rejected");
  assert.deepEqual(okScheme.admission, schemeCase.signed);
  assert.equal(
    Object.isFrozen(okScheme.admission.credential.transportPublicKey),
    true,
  );
}

// Up to 5 seconds of client clock lag behind `notBefore` (1000) is tolerated.
for (const skewedNow of [999, 995]) {
  const skewed = await verify(fixture.signed, {
    ...fixture.verification,
    nowUnixSeconds: skewedNow,
  });
  assert.equal(skewed.ok, true);
}

for (const patch of [
  { trellisInstanceId: "IN01JY0000000000000000000009" },
  { transportAudience: "other-account" },
  {
    transportPublicKey: { scheme: "nkey-ed25519", publicKey: "other-key" },
  },
  {
    transportPublicKey: {
      scheme: "ed25519",
      publicKey: Buffer.alloc(32, 1).toString("base64url"),
    },
  },
  { nowUnixSeconds: 994 },
  { nowUnixSeconds: 1_060 },
  { maximumLifetimeSeconds: 59 },
  { issuer: { ...fixture.verification.issuer, state: "revoked" } },
]) {
  const result = await verify(fixture.signed, {
    ...fixture.verification,
    ...patch,
  });
  assert.equal(result.ok, false);
  if (!result.ok) assert.equal(result.error.code, "ScopeMismatch");
}
for (const patch of [
  { principalId: "U01JY0000000000000000000009" },
  { clientId: "https://other.example/native.json" },
  { runtimeId: Buffer.alloc(16, 42).toString("base64url") },
]) {
  const forged = structuredClone(fixture.signed);
  Object.assign(forged.credential, patch);
  const result = await verify(forged);
  assert.equal(result.ok, false);
  if (!result.ok) assert.equal(result.error.code, "InvalidSignature");
}
// Signed documents are strict even though ordinary discovery JSON is open.
assert.equal(
  (await verify({ ...fixture.signed, unsignedExtension: true })).ok,
  false,
);
assert.equal(
  (await verify(fixture.signed, { ...fixture.verification, extra: true })).ok,
  false,
);
const unknownScheme = structuredClone(fixture.signed);
unknownScheme.credential.transportPublicKey = {
  scheme: "unknown-scheme",
  publicKey: "abc",
};
assert.equal((await verify(unknownScheme)).ok, false);
const extraSchemeField = structuredClone(fixture.signed);
extraSchemeField.credential.transportPublicKey.extra = true;
assert.equal((await verify(extraSchemeField)).ok, false);
const legacyFlat = structuredClone(fixture.signed);
legacyFlat.credential.audienceNatsAccount =
  legacyFlat.credential.transportAudience;
legacyFlat.credential.ephemeralNkey =
  legacyFlat.credential.transportPublicKey.publicKey;
delete legacyFlat.credential.transportAudience;
delete legacyFlat.credential.transportPublicKey;
assert.equal((await verify(legacyFlat)).ok, false);
