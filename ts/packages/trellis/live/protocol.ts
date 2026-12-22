export {
  type LiveConstants,
  liveConstants,
  type LiveControlResponse,
  type LiveControlWire,
  liveDataSubject,
  liveDataSubscription,
  type LiveEndReasonWire,
  type LiveErrorCodeWire,
  type LiveFrameWire,
  liveGenerateNonce,
  liveLogicalControlHash,
  liveLogicalOpenHash,
  liveNegotiateMaxDataBodyBytes,
  liveObserveSubject,
  liveObserveWildcardSubject,
  type LiveOfferWire,
  liveParseControl,
  liveParseControlResponse,
  liveParseFrame,
  liveParseOffer,
  liveParseU64s,
  liveValidateSubject,
  type LiveWireTerminal,
} from "../auth/protocol_wasm.ts";
export {
  liveCreditProofDigest,
  liveServerProofDigest,
  liveVerifyServerProof,
} from "../auth/message_digests.ts";

/** Maximum number of ordered readings sharing a DATA proof. */
export const MAX_GROUP = 16;
/** Largest grouped DATA body; a larger reading always travels alone. */
export const MAX_GROUP_BYTES = 65_536;
/** DATA contains a tag and unsigned big-endian first sequence. */
export const DATA_PREFIX_BYTES = 1 + 8;
/** Raw authority digest and Ed25519 proof counted in the DATA credit window. */
export const DATA_TRAILER_BYTES = 32 + 64;

/** Tag, received and consumed cursors, authority digest and Ed25519 proof. */
export const CREDIT_BYTES = 1 + 8 + 8 + 32 + 64;

/** Outstanding samples within the negotiated limits. Ordered uses the full negotiated window. */
export const sampleWindows = {
  ordered: 0n,
  latest: 16n,
  best_effort: 6n,
} as const;
