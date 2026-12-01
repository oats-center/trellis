import assert from "node:assert/strict";
import { generateKeyPairSync } from "node:crypto";
import { test } from "node:test";
import { base64urlEncode } from "./auth/utils.ts";
import { decodeTransferGrant, TransferError } from "./index.ts";

function randomEd25519Key(): string {
  const { publicKey } = generateKeyPairSync("ed25519");
  return base64urlEncode(
    publicKey.export({ type: "spki", format: "der" }).subarray(-32),
  );
}

test("untrusted malformed transfer grants return a typed error rather than throwing", () => {
  const cyclic: { self?: unknown } = {};
  cyclic.self = cyclic;
  for (const value of [undefined, null, {}, "not a grant", cyclic]) {
    const decoded = decodeTransferGrant(value);
    assert(decoded.isErr());
    assert(decoded.error instanceof TransferError);
  }
});

test("decodeTransferGrant accepts tagged nats-stream grants and rejects flat or unknown transports", () => {
  const transferId = "TR00000000000000000000000000";
  const provider = base64urlEncode(new TextEncoder().encode("provider"));
  const consumer = base64urlEncode(new TextEncoder().encode("consumer"));
  const valid = {
    format: "trellis.transfer.v1",
    type: "TransferGrant",
    direction: "send",
    service: "files",
    origin: {
      apiId: "trellis.files@v1",
      action: { kind: "rpc", name: "Upload", direction: "call" },
    },
    transferId,
    expiresAt: "2030-01-01T00:00:00Z",
    provider: { connectionId: "provider", sessionKey: randomEd25519Key() },
    consumer: { connectionId: "consumer", sessionKey: randomEd25519Key() },
    transport: {
      kind: "nats-stream",
      dataSubject: `transfer.v1.upload.data.${provider}.${consumer}.${transferId}`,
      controlSubject: `transfer.v1.control.${provider}.${consumer}.${transferId}`,
      signalSubject: `transfer.v1.signal.${provider}.${consumer}.${transferId}`,
      maxFrameBytes: 4096,
      windowFrames: 8,
      windowBytes: 32768,
    },
  };

  const ok = decodeTransferGrant(valid);
  assert(ok.isOk());
  const grant = ok.orThrow();
  assert.equal(grant.transport.kind, "nats-stream");
  assert.equal(grant.transport.controlSubject, valid.transport.controlSubject);

  const flat = { ...valid, ...valid.transport };
  delete (flat as { transport?: unknown }).transport;
  assert(decodeTransferGrant(flat).isErr());

  const unsupported = {
    ...valid,
    transport: {
      kind: "presigned-https",
      url: "https://example.invalid/upload",
    },
  };
  assert(decodeTransferGrant(unsupported).isErr());
});
