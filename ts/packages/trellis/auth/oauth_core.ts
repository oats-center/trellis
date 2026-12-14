import { AuthError } from "../errors/AuthError.ts";
import { correctedIatSeconds, estimateMidpointClockOffsetMs } from "./time.ts";
import type { RuntimeAuthorizationTrust } from "./authority.ts";
import {
  verifyOAuthAdmissionWasm,
  type SignedOAuthAdmission,
  type TransportPublicKey,
} from "./protocol_wasm.ts";
import { base64urlEncode, sha256, toArrayBuffer, utf8 } from "./utils.ts";

/**
 * The OAuth steps the browser and native clients share: response bounds, DPoP
 * proofs, the token request with its nonce challenge, and admission
 * verification. Each client keeps its own custody and error mapping.
 */

/** Read at most 64 KiB of an OAuth response as JSON. */
export async function boundedJson(response: Response): Promise<unknown> {
  if (!response.body) throw new AuthError({ reason: "InvalidOAuthResponse" });
  const reader = response.body.getReader();
  const chunks: Uint8Array[] = [];
  let length = 0;
  try {
    while (true) {
      const next = await reader.read();
      if (next.done) break;
      length += next.value.byteLength;
      if (length > 65536)
        throw new AuthError({ reason: "InvalidOAuthResponse" });
      chunks.push(next.value);
    }
  } finally {
    await reader.cancel();
  }
  const bytes = new Uint8Array(length);
  let offset = 0;
  for (const chunk of chunks) {
    bytes.set(chunk, offset);
    offset += chunk.length;
  }
  return JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(bytes));
}

/** A P-256 DPoP key: its public JWK and an ES256 signer over raw bytes. */
export type DpopKey = Readonly<{
  publicJwk: JsonWebKey;
  sign(bytes: Uint8Array<ArrayBuffer>): Promise<ArrayBuffer | Uint8Array>;
}>;

/** RFC 7638 thumbprint of a P-256 public JWK. */
export async function dpopThumbprint(jwk: JsonWebKey): Promise<string> {
  const { crv, kty, x, y } = jwk;
  return base64urlEncode(
    await sha256(utf8(JSON.stringify({ crv, kty, x, y }))),
  );
}

/** Estimate `serverTimeMs - localTimeMs` from an HTTP `Date` response header. */
export function clockOffsetFromResponse(
  response: Response,
  sentAtMs: number,
  receivedAtMs: number,
): number | undefined {
  const dateHeader = response.headers.get("date");
  const serverDateMs = dateHeader ? Date.parse(dateHeader) : Number.NaN;
  if (!Number.isFinite(serverDateMs)) return undefined;
  // Date identifies a whole second. If it overlaps the request, the clocks
  // can already agree. Advancing a synchronized clock could date a signed
  // event in the next second, across a revocation cutoff.
  if (serverDateMs <= receivedAtMs && sentAtMs < serverDateMs + 1000) return 0;
  return estimateMidpointClockOffsetMs({
    requestStartedAtMs: sentAtMs,
    responseReceivedAtMs: receivedAtMs,
    // When correction is needed, the end of the reported second covers
    // peers issued authority just across a second boundary.
    serverNowSeconds: (serverDateMs + 999) / 1000,
  });
}

/** RFC 9449 proof carrying the Trellis runtime ID and session NKey thumbprint. */
export async function createDpopProof(
  key: DpopKey,
  endpoint: string,
  runtimeId: string,
  sessionPublicKey: string,
  nonce?: string,
  clockOffsetMs = 0,
): Promise<string> {
  const htu = new URL(endpoint);
  htu.search = "";
  htu.hash = "";
  const header = base64urlEncode(
    utf8(JSON.stringify({ typ: "dpop+jwt", alg: "ES256", jwk: key.publicJwk })),
  );
  const sessionThumbprint = base64urlEncode(
    await sha256(
      utf8(JSON.stringify({ crv: "Ed25519", kty: "OKP", x: sessionPublicKey })),
    ),
  );
  const claims = base64urlEncode(
    utf8(
      JSON.stringify({
        jti: crypto.randomUUID(),
        htm: "POST",
        htu: htu.href,
        iat: correctedIatSeconds(Date.now(), clockOffsetMs),
        trellis_runtime_id: runtimeId,
        trellis_nats_jkt: sessionThumbprint,
        ...(nonce === undefined ? {} : { nonce }),
      }),
    ),
  );
  const input = `${header}.${claims}`;
  const signature = new Uint8Array(
    await key.sign(new Uint8Array(toArrayBuffer(utf8(input)))),
  );
  return `${input}.${base64urlEncode(signature)}`;
}

/** A token-endpoint response after any DPoP nonce challenge was answered. */
export type TokenResponse = Readonly<{
  status: number;
  ok: boolean;
  data: unknown;
  /** The latest server nonce, for the next request to the same endpoint. */
  nonce?: string;
  /** Estimated `serverTimeMs - localTimeMs` from the response's `Date` header. */
  clockOffsetMs?: number;
  /** Server-requested retry delay in ms from `Retry-After` on HTTP 429. */
  retryAfterMs?: number;
}>;

/** Parse an HTTP `Retry-After` header (seconds or HTTP-date) into bounded ms. */
export function retryAfterMsFromResponse(
  response: Response,
  nowMs = Date.now(),
): number | undefined {
  const raw = response.headers.get("Retry-After")?.trim();
  if (!raw) return undefined;
  let delayMs: number | undefined;
  if (/^\d+$/.test(raw)) {
    delayMs = Number(raw) * 1_000;
  } else {
    const parsedDate = Date.parse(raw);
    if (Number.isFinite(parsedDate)) {
      delayMs = parsedDate - nowMs;
    }
  }
  if (delayMs === undefined || !Number.isFinite(delayMs)) return undefined;
  return Math.max(1_000, Math.min(delayMs, 300_000));
}

/** One bounded `DPoP-Nonce` value, or undefined. @internal */
export function usableNonce(value: string | null): string | undefined {
  return value && value.length <= 1024 && !value.includes(",")
    ? value
    : undefined;
}

/** The request options Trellis's own HTTPS requests use. @internal */
export type HttpRequest = {
  method?: string;
  headers?: Record<string, string>;
  body?: string | URLSearchParams;
  signal?: AbortSignal;
  redirect?: RequestRedirect;
  credentials?: RequestCredentials;
};

/** The part of `fetch` Trellis's own HTTPS requests use. @internal */
export type HttpFetch = (
  input: string | URL,
  init?: HttpRequest,
) => Promise<Response>;

/**
 * POST a DPoP-bound form, answering a `use_dpop_nonce` challenge. Each attempt
 * signs a fresh proof; a challenge precedes any artifact consumption, so the
 * retry never replays a spent credential.
 */
export async function postWithDpop(options: {
  endpoint: string;
  form: URLSearchParams;
  key: DpopKey;
  runtimeId: string;
  sessionPublicKey: string;
  nonce?: string;
  /** Optional `serverTimeMs - localTimeMs` offset learned from discovery. */
  clockOffsetMs?: number;
  signal: AbortSignal;
  /** Defaults to `fetch`. */
  fetch?: HttpFetch;
}): Promise<TokenResponse> {
  let nonce = options.nonce;
  let clockOffsetMs = options.clockOffsetMs;
  for (let attempt = 0; attempt < 3; attempt++) {
    const proof = await createDpopProof(
      options.key,
      options.endpoint,
      options.runtimeId,
      options.sessionPublicKey,
      nonce,
      clockOffsetMs ?? 0,
    );
    const sentAtMs = Date.now();
    const response = await (options.fetch ?? fetch)(options.endpoint, {
      method: "POST",
      body: options.form,
      headers: { DPoP: proof },
      credentials: "omit",
      redirect: "error",
      signal: options.signal,
    });
    const receivedAtMs = Date.now();
    const measuredOffset = clockOffsetFromResponse(
      response,
      sentAtMs,
      receivedAtMs,
    );
    const previousOffset = clockOffsetMs;
    if (measuredOffset !== undefined) clockOffsetMs = measuredOffset;
    // A rate limiter, often a proxy, refuses before reading the request and
    // need not send a JSON body.
    if (response.status === 429)
      return {
        status: 429,
        ok: false,
        data: undefined,
        clockOffsetMs,
        retryAfterMs: retryAfterMsFromResponse(response, receivedAtMs),
      };
    const data = await boundedJson(response);
    const challenge = usableNonce(response.headers.get("DPoP-Nonce"));
    const errorCode =
      typeof data === "object" && data !== null
        ? (data as { error?: unknown }).error
        : undefined;
    const asksForNonce =
      response.status === 400 && errorCode === "use_dpop_nonce";
    if (asksForNonce && challenge && challenge !== nonce) {
      nonce = challenge;
      continue;
    }
    // If DPoP failed before the client knew the server's clock and the server
    // returned a significantly different Date header, retry once with the
    // corrected iat (a failed DPoP check never consumes the code/refresh token).
    const clockCorrected =
      response.status === 400 &&
      errorCode === "invalid_dpop_proof" &&
      measuredOffset !== undefined &&
      (previousOffset === undefined ||
        Math.abs(measuredOffset - previousOffset) >= 5_000);
    if (clockCorrected) {
      if (challenge) nonce = challenge;
      continue;
    }
    return {
      status: response.status,
      ok: response.ok,
      data,
      nonce: challenge,
      clockOffsetMs,
    };
  }
  throw new AuthError({ reason: "OAuthRecoveryRequired" });
}

/**
 * Verify a signed OAuth admission against current trust. If it does not
 * verify, refresh issuer trust once (the issuer may have rotated while the
 * request was in flight) and verify again.
 */
export async function verifyAdmission(options: {
  admission: string;
  transportPublicKey: TransportPublicKey;
  nowUnixSeconds: () => number;
  trust: () => RuntimeAuthorizationTrust;
  refreshTrust: () => Promise<void>;
}): Promise<
  | {
      ok: true;
      admission: SignedOAuthAdmission;
      trust: RuntimeAuthorizationTrust;
    }
  | { ok: false }
> {
  const verify = async (trust: RuntimeAuthorizationTrust) =>
    await verifyOAuthAdmissionWasm(utf8(options.admission), {
      issuer: trust.issuer,
      trellisInstanceId: trust.instanceId,
      transportAudience: trust.account,
      transportPublicKey: options.transportPublicKey,
      nowUnixSeconds: options.nowUnixSeconds(),
      maximumLifetimeSeconds: 300,
    });
  let trust = options.trust();
  let verified = await verify(trust);
  if (!verified.ok) {
    await options.refreshTrust();
    trust = options.trust();
    verified = await verify(trust);
  }
  return verified.ok
    ? { ok: true, admission: verified.admission, trust }
    : { ok: false };
}
