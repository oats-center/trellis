/**
 * Protocol-owned Trellis session keys and proof helpers.
 *
 * @module
 */

export {
  type BrowserAuthRecoveryClassification,
  type BrowserAuthRecoveryKind,
  classifyBrowserAuthError,
  isRecoverableBrowserAuthError,
} from "./browser_recovery.ts";
export {
  buildDeviceActivationPayload,
  deriveDeviceConfirmationCode,
  deriveDeviceIdentity,
  waitForDeviceActivation,
} from "./device_activation.ts";
export { SessionAuthorityOwner } from "./authority.ts";
// All transcript framing and authenticated verification is owned by Rust/WASM.
export {
  createEventProof,
  createProof,
  createResponseProof,
  type RequestSignature,
} from "./proof.ts";
export {
  type SessionRequest,
  type SessionEvent,
  type SessionResponse,
  type TransportPublicKey,
  type VerifySessionResponseArgs,
  type VerifySessionResponseResult,
  verifySessionRequestWasm,
  verifySessionResponseWasm,
} from "./protocol_wasm.ts";
export {
  parseSessionProof,
  SESSION_PROOF_FORMAT_V1,
  type SessionProof,
  type SessionProofInput,
  type SessionProofPolicy,
  type SessionProofPurpose,
  sessionProofRequestDigest,
  sessionProofSigningDigest,
  signSessionProof,
  verifySessionProof,
} from "./session_proof.ts";
export {
  classifyTransportAuthorizationWasm,
  TRANSPORT_AUTHORIZATION_FORMAT_V1,
  transportAuthorizationDigestWasm,
  type TransportAuthorizationV1,
  type TransportPolicyClass,
} from "./protocol_wasm.ts";
export {
  createAuth,
  type NatsConnectOptions,
  type TrellisAuth,
} from "./session_auth.ts";
export { correctedIatSeconds, estimateMidpointClockOffsetMs } from "./time.ts";
export { trellisIdFromOriginId } from "./trellis_id.ts";
export {
  base64urlDecode,
  base64urlEncode,
  canonicalizeJsonValue,
  sha256,
  toArrayBuffer,
  utf8,
} from "./utils.ts";
