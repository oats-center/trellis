import { sha256 as portableSha256 } from "@noble/hashes/sha256";

/** Incremental SHA-256; every backend produces identical digests. @internal */
export type IncrementalSha256 = {
  update(data: Uint8Array): void;
  digest(): Uint8Array;
  /** Fork a candidate before authenticating a received frame. */
  copy(): IncrementalSha256;
  /** Finalize a copy without consuming this stream. */
  snapshot(): Uint8Array;
};

// `node:crypto` is reachable synchronously on Node, Deno and Bun through
// `process.getBuiltinModule`. Browsers have no incremental WebCrypto digest, so
// they keep the portable implementation. This is a runtime capability choice;
// both backends compute the same SHA-256.
const nodeCrypto =
  typeof process === "undefined"
    ? undefined
    : process.getBuiltinModule?.("node:crypto");

/** Whether the native `node:crypto` backend is available. @internal */
export const nativeSha256 = nodeCrypto !== undefined;

/** Start one incremental SHA-256 with the fastest available backend. @internal */
export function createSha256(): IncrementalSha256 {
  return wrap(nodeCrypto?.createHash("sha256") ?? portableSha256.create());
}

function wrap(
  hash: import("node:crypto").Hash | ReturnType<typeof portableSha256.create>,
): IncrementalSha256 {
  return {
    update(data) {
      hash.update(data);
    },
    copy() {
      return wrap("copy" in hash ? hash.copy() : hash.clone());
    },
    snapshot() {
      return ("copy" in hash ? hash.copy() : hash.clone()).digest();
    },
    digest() {
      return hash.digest();
    },
  };
}
