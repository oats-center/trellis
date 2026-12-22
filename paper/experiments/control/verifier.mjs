// Certify the control provider's existing Ed25519 key once, outside the timer.
// This exercises Live's retained verifier on exactly the same gRPC messages.
import { generateKeyPairSync, hash, randomBytes, sign } from "node:crypto";
import { SessionAuthorityOwner } from "../../../ts/packages/trellis/auth/authority.ts";
import { canonicalizeJsonValue } from "../../../ts/packages/trellis/auth/utils.ts";

/** Issue a local, unprivileged benchmark authority for the provider's public key. */
export async function retainedVerifier(sessionPublicKey) {
  const issuer = generateKeyPairSync("ed25519");
  const publicKey = issuer.publicKey.export({ format: "jwk" }).x;
  const keyId = hash(
    "sha256",
    Buffer.from(publicKey, "base64url"),
    "base64url",
  );
  const instanceId = "IN01ARZ3NDEK0000000000000001",
    account = "benchmark";
  const owner = new SessionAuthorityOwner({
    instanceId,
    account,
    issuers: [{ keyId, publicKey, state: "active" }],
  });
  const now = Math.floor(Date.now() / 1000);
  const runtimeId = randomBytes(16).toString("base64url");
  const binding = {
    kind: "service",
    deploymentId: "S01ARZ3NDEK0000000000000004",
    instanceId: "SI01ARZ3NDEK0000000000000005",
    participantId: "svc.example",
  };
  const authority = {
    format: "trellis.session-authority.v1",
    issuerKeyId: keyId,
    trellisInstanceId: instanceId,
    transportAudience: account,
    principalId: "P01ARZ3NDEK0000000000000003",
    principalKind: "service",
    binding,
    authorizationSessionId: "SE01ARZ3NDEK0000000000000002",
    runtimeId,
    sessionPublicKey,
    inboxPrefix: "_INBOX.benchmark",
    capabilities: [],
    apis: [],
    providerBindings: [],
    issuedAt: now,
    notBefore: now,
    expiresAt: now + 300,
    extensions: {},
    critical: [],
  };
  const transcript = [
    authority.format,
    canonicalizeJsonValue(authority),
  ].flatMap((value) => {
    const bytes = Buffer.from(value);
    const length = Buffer.alloc(4);
    length.writeUInt32BE(bytes.length);
    return [length, bytes];
  });
  const signature = sign(
    null,
    hash("sha256", Buffer.concat(transcript), "buffer"),
    issuer.privateKey,
  ).toString("base64url");
  return owner.installOwn(
    Buffer.from(JSON.stringify({ ...authority, signature })),
    { runtimeId, sessionPublicKey, binding },
  );
}
