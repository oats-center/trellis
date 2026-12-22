/**
 * Native constructions of the per-message proof digests.
 *
 * These run on every DATA frame, Live message, request, response and event,
 * so they hash with the host's native SHA-256 instead of crossing into the
 * protocol WASM. Each must stay byte-identical to `trellis-protocol`; the
 * pinned vectors in `integration/fixtures/protocol/message-digests` are
 * checked by both the Rust protocol tests and this SDK's tests. Validation
 * that decides authority stays in the shared protocol: a verifier recomputes
 * every digest there, so a signer here only signs its own messages.
 *
 * @internal
 * @module
 */
import {
  type SessionEvent,
  type SessionRequest,
  type SessionResponse,
  transferConstants,
  type TransferFrameDescriptor,
  transferFrameDigest as sharedTransferFrameDigest,
  transferServerProofDigest as sharedTransferServerProofDigest,
  transferVerifyServerProof as sharedTransferVerifyServerProof,
  verifyProofDigest,
} from "./protocol_wasm.ts";
import { trellisCrypto } from "./crypto.ts";
import { base64urlDecode, base64urlEncode } from "./utils.ts";

const TRANSFER_PREFIX_DOMAIN_V1 = "trellis.transfer-prefix.v1";
/** DATA commitment header, a single canonical base64url value. */
export const TRANSFER_PREFIX_HEADER = "trellis-transfer-prefix";

/** Pack the frame boundaries and SHA-256 of all bytes through this DATA frame. */
export function transferDataPrefix(
  offset: number,
  length: number,
  digest: Uint8Array,
): Uint8Array {
  if (
    !Number.isSafeInteger(offset) ||
    offset < 0 ||
    !Number.isSafeInteger(length) ||
    length <= 0 ||
    !Number.isSafeInteger(offset + length) ||
    digest.length !== 32
  )
    throw new Error("invalid transfer prefix");
  const prefix = new Uint8Array(48);
  const view = new DataView(prefix.buffer);
  view.setBigUint64(0, BigInt(offset));
  view.setBigUint64(8, BigInt(length));
  prefix.set(digest, 16);
  return prefix;
}
const TRANSFER_SERVER_PROOF_DOMAIN_V1 = "trellis.transfer-server-proof.v1";
const LIVE_SERVER_PROOF_DOMAIN_V1 = "trellis.live-server-proof.v1";
const MESSAGE_REQUEST_DOMAIN_V1 = "trellis.message.request.v1";
const MESSAGE_EVENT_DOMAIN_V1 = "trellis.message.event.v1";
const MESSAGE_RESPONSE_DOMAIN_V1 = "trellis.message.response.v1";
const DOWNLOAD_DATA_PREFIX = "transfer.v1.download.data.";

// Synchronous native hashing on Node, Deno and Bun; WebCrypto elsewhere.
const nodeCrypto =
  typeof process === "undefined"
    ? undefined
    : process.getBuiltinModule?.("node:crypto");
const encoder = new TextEncoder();

async function sha256(data: Uint8Array): Promise<Uint8Array> {
  if (nodeCrypto?.hash) return nodeCrypto.hash("sha256", data, "buffer");
  if (nodeCrypto) {
    return nodeCrypto.createHash("sha256").update(data).digest();
  }
  return (await trellisCrypto()).sha256(data);
}

/** Frame the short transcript in one buffer. Bulk payloads enter only as hashes. */
function lengthPrefixed(components: readonly Uint8Array[]): Uint8Array {
  let size = 4 * components.length;
  for (const component of components) size += component.length;
  const out = new Uint8Array(size);
  const view = new DataView(out.buffer);
  let offset = 0;
  for (const component of components) {
    view.setUint32(offset, component.length);
    out.set(component, offset + 4);
    offset += 4 + component.length;
  }
  return out;
}

function fixed(value: string, length: number, field: string): Uint8Array {
  const bytes =
    "fromBase64" in Uint8Array && typeof Uint8Array.fromBase64 === "function"
      ? Uint8Array.fromBase64(value, { alphabet: "base64url" })
      : base64urlDecode(value);
  if (bytes.length !== length || base64urlEncode(bytes) !== value) {
    throw new Error(
      `${field} must be a canonical ${length}-byte base64url value`,
    );
  }
  return bytes;
}

function u64(value: string, field: string): Uint8Array {
  if (!/^(0|[1-9][0-9]*)$/.test(value)) {
    throw new Error(`${field} must be a canonical decimal counter`);
  }
  const parsed = BigInt(value);
  if (parsed > 0xffff_ffff_ffff_ffffn) throw new Error(`${field} overflows`);
  const out = new Uint8Array(8);
  new DataView(out.buffer).setBigUint64(0, parsed);
  return out;
}

function i64(value: number, field: string): Uint8Array {
  if (!Number.isSafeInteger(value))
    throw new Error(`${field} must be an integer`);
  const out = new Uint8Array(8);
  new DataView(out.buffer).setBigInt64(0, BigInt(value));
  return out;
}

function validateDataDescriptor(
  descriptor: TransferFrameDescriptor,
  payload: Uint8Array,
): void {
  // `TR`, then 128 random bits as 26 uppercase Crockford base32 characters.
  if (!/^TR[0-7][0-9A-HJKMNP-TV-Z]{25}$/.test(descriptor.transferId)) {
    throw new Error("transferId must be TR followed by 128 random bits");
  }
  if (
    descriptor.kind !== "data" ||
    descriptor.terminal !== undefined ||
    (descriptor.direction !== "send" && descriptor.direction !== "receive") ||
    descriptor.sequence === "0" ||
    payload.length !== 48
  ) {
    throw new Error("invalid DATA sequence, size or terminal metadata");
  }
}

async function dataFrameDigest(
  descriptor: TransferFrameDescriptor,
  payload: Uint8Array,
): Promise<Uint8Array> {
  validateDataDescriptor(descriptor, payload);
  const view = new DataView(
    payload.buffer,
    payload.byteOffset,
    payload.byteLength,
  );
  const offset = view.getBigUint64(0);
  const length = view.getBigUint64(8);
  if (
    length === 0n ||
    length > BigInt(transferConstants().maxFrameBytes) ||
    offset + length > 0xffffffffffffffffn ||
    (descriptor.sequence === "1") !== (offset === 0n)
  ) {
    throw new Error("invalid DATA boundaries");
  }
  u64(descriptor.sequence, "sequence");
  // The canonical JSON of a DATA descriptor: four string members in key order.
  const canonical = `{"direction":"${descriptor.direction}","kind":"data","sequence":"${descriptor.sequence}","transferId":"${descriptor.transferId}"}`;
  return await sha256(
    lengthPrefixed([
      encoder.encode(TRANSFER_PREFIX_DOMAIN_V1),
      encoder.encode(canonical),
      payload,
    ]),
  );
}

/**
 * Digest the packed prefix for DATA and the raw payload for all other kinds.
 * Receivers must match the signed prefix to their own bytes before handoff.
 */
export async function transferFrameDigest(
  descriptor: TransferFrameDescriptor,
  payload: Uint8Array,
): Promise<Uint8Array> {
  if (descriptor.kind !== "data") {
    return sharedTransferFrameDigest(descriptor, payload);
  }
  return await dataFrameDigest(descriptor, payload);
}

/** Digest the packed DATA prefix or raw EOF or signal bytes for a provider signature. */
export async function transferServerProofDigest(
  contextDigest: string,
  subject: string,
  descriptor: TransferFrameDescriptor,
  payload: Uint8Array,
): Promise<Uint8Array> {
  if (descriptor.kind !== "data") {
    return sharedTransferServerProofDigest(
      contextDigest,
      subject,
      descriptor,
      payload,
    );
  }
  const tokens = subject.startsWith(DOWNLOAD_DATA_PREFIX)
    ? subject.slice(DOWNLOAD_DATA_PREFIX.length).split(".")
    : [];
  if (
    descriptor.direction !== "receive" ||
    tokens.length !== 3 ||
    tokens[2] !== descriptor.transferId
  ) {
    throw new Error(
      "provider proof must address this transfer's download DATA subject",
    );
  }
  for (const token of tokens.slice(0, 2)) {
    const identity = new TextDecoder("utf-8", { fatal: true }).decode(
      base64urlDecode(token),
    );
    if (
      !/^[A-Za-z0-9_-]+$/.test(token) ||
      base64urlEncode(encoder.encode(identity)) !== token ||
      identity.length === 0 ||
      identity.trim() !== identity
    ) {
      throw new Error("invalid logical identity token");
    }
  }
  const context = fixed(contextDigest, 32, "contextDigest");
  return await sha256(
    lengthPrefixed([
      encoder.encode(TRANSFER_SERVER_PROOF_DOMAIN_V1),
      context,
      encoder.encode(subject),
      await dataFrameDigest(descriptor, payload),
    ]),
  );
}

// One template per active sender or receiver. A refreshed context replaces
// the previous template. No frame bytes or signatures are retained.
const liveProofTemplates = new WeakMap<
  object,
  { contextDigest: string; subject: string; bytes: Uint8Array }
>();

/**
 * Digest a caller signs for one Live credit. The subject binds the session and
 * the body carries cumulative cursors, so no nonce or timestamp is needed.
 */
export async function liveCreditProofDigest(
  subject: string,
  signed: Uint8Array,
): Promise<Uint8Array> {
  return await sha256(
    lengthPrefixed([
      encoder.encode("trellis.live-credit-proof.v1"),
      encoder.encode(subject),
      signed,
    ]),
  );
}

/** Digest a provider signs for one Live server message. */
export async function liveServerProofDigest(
  contextDigest: string,
  subject: string,
  rawBody: Uint8Array,
  session?: object,
): Promise<Uint8Array> {
  const cached = session && liveProofTemplates.get(session);
  let transcript: Uint8Array;
  if (cached?.contextDigest === contextDigest && cached.subject === subject) {
    transcript = cached.bytes;
  } else {
    transcript = lengthPrefixed([
      encoder.encode(LIVE_SERVER_PROOF_DOMAIN_V1),
      fixed(contextDigest, 32, "contextDigest"),
      encoder.encode(subject),
      new Uint8Array(32),
    ]);
    if (session)
      liveProofTemplates.set(session, {
        contextDigest,
        subject,
        bytes: transcript,
      });
  }
  // Native hashes finish before another proof can reuse this slot. The
  // asynchronous fallback needs its own copy across the WebCrypto awaits.
  if (nodeCrypto?.hash) {
    const bodyHash = nodeCrypto.hash("sha256", rawBody, "buffer");
    transcript.set(bodyHash, transcript.length - bodyHash.length);
    return nodeCrypto.hash("sha256", transcript, "buffer");
  }
  if (session) transcript = transcript.slice();
  const bodyHash = await sha256(rawBody);
  transcript.set(bodyHash, transcript.length - bodyHash.length);
  return sha256(transcript);
}

/** Verify a provider's Live server-message proof over exact bytes. */
export async function liveVerifyServerProof(
  proof: string,
  contextDigest: string,
  subject: string,
  rawBody: Uint8Array,
  providerKey: string,
  session?: object,
): Promise<void> {
  verifyProofDigest(
    proof,
    await liveServerProofDigest(contextDigest, subject, rawBody, session),
    providerKey,
  );
}

/** Verify a provider signature. DATA also requires matching the locally computed prefix. */
export async function transferVerifyServerProof(
  proof: string,
  contextDigest: string,
  subject: string,
  descriptor: TransferFrameDescriptor,
  payload: Uint8Array,
  providerKey: string,
): Promise<void> {
  if (descriptor.kind !== "data") {
    sharedTransferVerifyServerProof(
      proof,
      contextDigest,
      subject,
      descriptor,
      payload,
      providerKey,
    );
    return;
  }
  verifyProofDigest(
    proof,
    await transferServerProofDigest(
      contextDigest,
      subject,
      descriptor,
      payload,
    ),
    providerKey,
  );
}

/** SHA-256 of exact payload bytes, for the shared verifiers. */
export async function payloadSha256(payload: Uint8Array): Promise<Uint8Array> {
  return await sha256(payload);
}

/** Digest a caller signs for one request publication. */
export async function sessionRequestSigningDigest(
  request: SessionRequest,
  payload: Uint8Array,
): Promise<Uint8Array> {
  return await sha256(
    lengthPrefixed([
      encoder.encode(MESSAGE_REQUEST_DOMAIN_V1),
      fixed(request.authorityDigest, 32, "authorityDigest"),
      encoder.encode(request.apiId),
      u64(request.apiGeneration, "apiGeneration"),
      u64(request.acceptedRevision, "acceptedRevision"),
      encoder.encode(request.action),
      encoder.encode(request.subject),
      encoder.encode(request.replySubject ?? ""),
      encoder.encode(request.requestId),
      i64(request.issuedAt, "issuedAt"),
      await sha256(payload),
    ]),
  );
}

// Keep only the last encoded route for a publishing descriptor. These bytes
// carry no permission decision. The caller authorizes every publication.
const eventRoutes = new WeakMap<
  object,
  { event: SessionEvent; components: Uint8Array[] }
>();

/** Digest a publisher signs for one event publication. */
export async function sessionEventSigningDigest(
  event: SessionEvent,
  payload: Uint8Array,
  descriptor?: object,
): Promise<Uint8Array> {
  const previous = descriptor && eventRoutes.get(descriptor);
  let route: Uint8Array[];
  if (
    previous &&
    previous.event.authorityDigest === event.authorityDigest &&
    previous.event.apiId === event.apiId &&
    previous.event.apiGeneration === event.apiGeneration &&
    previous.event.acceptedRevision === event.acceptedRevision &&
    previous.event.action === event.action &&
    previous.event.subject === event.subject
  ) {
    route = previous.components;
  } else {
    route = [
      encoder.encode(MESSAGE_EVENT_DOMAIN_V1),
      fixed(event.authorityDigest, 32, "authorityDigest"),
      encoder.encode(event.apiId),
      u64(event.apiGeneration, "apiGeneration"),
      u64(event.acceptedRevision, "acceptedRevision"),
      encoder.encode(event.action),
      encoder.encode(event.subject),
    ];
    if (descriptor)
      eventRoutes.set(descriptor, { event: { ...event }, components: route });
  }
  return await sha256(
    lengthPrefixed([
      ...route,
      encoder.encode(event.eventId),
      encoder.encode(event.eventTime),
      i64(event.issuedAt, "issuedAt"),
      await sha256(payload),
    ]),
  );
}

/** Digest a provider signs for one response to an opening request. */
export async function sessionResponseSigningDigest(
  response: SessionResponse,
  payload: Uint8Array,
): Promise<Uint8Array> {
  return await sha256(
    lengthPrefixed([
      encoder.encode(MESSAGE_RESPONSE_DOMAIN_V1),
      encoder.encode(response.trellisInstanceId),
      encoder.encode(response.transportAudience),
      fixed(response.providerAuthorityDigest, 32, "providerAuthorityDigest"),
      fixed(
        response.providerCertificateDigest,
        32,
        "providerCertificateDigest",
      ),
      encoder.encode(response.apiId),
      u64(response.apiGeneration, "apiGeneration"),
      encoder.encode(response.action),
      fixed(response.requestAuthorityDigest, 32, "requestAuthorityDigest"),
      encoder.encode(response.requestId),
      fixed(response.requestProofDigest, 32, "requestProofDigest"),
      encoder.encode(response.subject),
      encoder.encode(response.kind),
      await sha256(payload),
      i64(response.issuedAt, "issuedAt"),
    ]),
  );
}
