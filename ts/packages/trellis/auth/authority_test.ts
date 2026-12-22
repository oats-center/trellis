import assert from "node:assert/strict";
import { createHash, createPrivateKey, sign as signEd25519 } from "node:crypto";
import { test } from "node:test";
import nacl from "tweetnacl";
import { SessionAuthorityOwner } from "./authority.ts";

const CROCKFORD = "0123456789ABCDEFGHJKMNPQRSTVWXYZ";

function makeId(prefix: string, index: number): string {
  let n = index;
  let suffix = "";
  for (let i = 0; i < 16; i += 1) {
    suffix = CROCKFORD[n & 31]! + suffix;
    n = Math.floor(n / 32);
  }
  return `${prefix}01ARZ3NDEK${suffix}`;
}

function canonicalJson(value: unknown): string {
  if (value === null || typeof value !== "object") {
    return JSON.stringify(value);
  }
  if (Array.isArray(value)) {
    return `[${value.map((item) => canonicalJson(item)).join(",")}]`;
  }
  const entries = Object.entries(value as Record<string, unknown>)
    .filter(([, entryValue]) => entryValue !== undefined)
    .sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0));
  return `{${entries
    .map(
      ([key, entryValue]) =>
        `${JSON.stringify(key)}:${canonicalJson(entryValue)}`,
    )
    .join(",")}}`;
}

function signedJsonDigest(domain: string, value: unknown): Uint8Array {
  const domainBytes = Buffer.from(domain, "utf8");
  const jsonBytes = Buffer.from(canonicalJson(value), "utf8");
  const headerA = Buffer.allocUnsafe(4);
  headerA.writeUInt32BE(domainBytes.length, 0);
  const headerB = Buffer.allocUnsafe(4);
  headerB.writeUInt32BE(jsonBytes.length, 0);
  return createHash("sha256")
    .update(headerA)
    .update(domainBytes)
    .update(headerB)
    .update(jsonBytes)
    .digest();
}

function makeEd25519Signer(seedByte: number) {
  const seed = Buffer.alloc(32, seedByte);
  const keyPair = nacl.sign.keyPair.fromSeed(seed);
  const pkcs8 = Buffer.concat([
    Buffer.from("302e020100300506032b657004220420", "hex"),
    seed,
  ]);
  const privateKey = createPrivateKey({
    key: pkcs8,
    format: "der",
    type: "pkcs8",
  });
  const publicKey = Buffer.from(keyPair.publicKey).toString("base64url");
  const keyId = createHash("sha256")
    .update(keyPair.publicKey)
    .digest("base64url");
  return {
    keyId,
    publicKey,
    sign(digest: Uint8Array): string {
      return signEd25519(null, digest, privateKey).toString("base64url");
    },
  };
}

test("a retained authority recovers after mirror overflow and stops authorizing on revocation or expiry", async () => {
  const issuer = makeEd25519Signer(7);
  const sessionKey = makeEd25519Signer(9);
  const instanceId = makeId("IN", 1);
  const account = "test-account";
  const runtimeId = Buffer.alloc(16, 3).toString("base64url");
  const ownSessionId = makeId("SE", 2);
  let clock = 1_000;

  const owner = new SessionAuthorityOwner({
    instanceId,
    account,
    issuers: [
      { keyId: issuer.keyId, publicKey: issuer.publicKey, state: "active" },
    ],
    now: () => clock,
  });

  const authorityUnsigned = {
    format: "trellis.session-authority.v1",
    issuerKeyId: issuer.keyId,
    trellisInstanceId: instanceId,
    transportAudience: account,
    principalId: makeId("P", 3),
    principalKind: "service",
    binding: {
      kind: "service",
      deploymentId: makeId("S", 4),
      instanceId: makeId("SI", 5),
      participantId: "svc.example",
    },
    authorizationSessionId: ownSessionId,
    runtimeId,
    sessionPublicKey: sessionKey.publicKey,
    inboxPrefix: "_INBOX.test",
    capabilities: [],
    apis: [],
    providerBindings: [],
    issuedAt: 1_000,
    notBefore: 1_000,
    expiresAt: 1_300,
    extensions: {},
    critical: [],
  };
  const signedAuthority = {
    ...authorityUnsigned,
    signature: issuer.sign(
      signedJsonDigest("trellis.session-authority.v1", authorityUnsigned),
    ),
  };

  const ownLease = await owner.installOwn(
    Buffer.from(JSON.stringify(signedAuthority)),
    {
      runtimeId,
      sessionPublicKey: sessionKey.publicKey,
      binding: {
        kind: "service",
        deploymentId: authorityUnsigned.binding.deploymentId,
        instanceId: authorityUnsigned.binding.instanceId,
        participantId: "svc.example",
      },
    },
  );
  ownLease.assertCurrent();

  // The retained verifier trusts the certified session key, even when the
  // issuer can produce a valid signature over the very same bytes.
  const digest = createHash("sha256").update("first frame").digest();
  const nextDigest = createHash("sha256").update("next frame").digest();
  const proof = sessionKey.sign(digest);
  ownLease.verifyProofDigest(proof, digest);
  assert.throws(() => ownLease.verifyProofDigest(issuer.sign(digest), digest));
  assert.throws(() => ownLease.verifyProofDigest(proof, nextDigest));
  assert.throws(() => ownLease.verifyProofDigest(proof + "=", digest));
  ownLease.verifyProofDigest(sessionKey.sign(nextDigest), nextDigest);

  let notifications = 0;
  const unlisten = owner.subscribeChanges(() => {
    notifications += 1;
  });

  const signRevocation = (sessionId: string, latestContextExpiry: number) => {
    const unsigned = {
      format: "trellis.session-revocation.v1",
      issuerKeyId: issuer.keyId,
      trellisInstanceId: instanceId,
      transportAudience: account,
      authorizationSessionId: sessionId,
      effectiveCutoff: 1_000,
      reason: "revoked",
      issuedAt: 1_000,
      latestContextExpiry,
      extensions: {},
      critical: [],
    };
    return Buffer.from(
      JSON.stringify({
        ...unsigned,
        signature: issuer.sign(
          signedJsonDigest("trellis.session-revocation.v1", unsigned),
        ),
      }),
    );
  };

  for (let i = 0; i < 4096; i += 1) {
    const sessionId = makeId("SE", 100 + i);
    await owner.observeRevocation(
      signRevocation(sessionId, i < 2048 ? 1_050 : 1_100),
    );
  }
  assert.equal(notifications, 4096);
  notifications = 0;
  assert.equal(owner.isRevoked(makeId("SE", 100)), true);
  assert.equal(owner.isRevoked(ownSessionId), false);
  ownLease.assertCurrent();

  await assert.rejects(
    () => owner.observeRevocation(signRevocation(makeId("SE", 5000), 1_200)),
    Error,
  );
  assert.equal(notifications, 1);
  assert.throws(() => ownLease.assertCurrent(), Error);

  // Before latestContextExpiry (1200), overflow remains fenced even if time advances to 1100.
  clock = 1_100;
  assert.equal(owner.isRevoked(makeId("SE", 100)), false);
  assert.throws(() => ownLease.assertCurrent(), Error);

  // Advancing to latestContextExpiry clears the timed overflow and lets new revocations be stored.
  clock = 1_200;
  ownLease.assertCurrent();
  // The same lease and clock second must see a newly authenticated retirement.
  await owner.observeRevocation(signRevocation(ownSessionId, 1_300));
  assert.equal(owner.isRevoked(ownSessionId), true);
  assert.throws(() => ownLease.assertCurrent(), Error);

  // Once the mirror can forget the retirement, the lease itself has expired.
  clock = 1_300;
  assert.equal(owner.isRevoked(ownSessionId), false);
  assert.throws(() => ownLease.assertCurrent(), Error);

  unlisten();
  ownLease.release();
  assert.throws(() => ownLease.verifyProofDigest(proof, digest));
  owner.stop();
  owner.stop();
});
