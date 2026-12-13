import { isIP } from "node:net";
import { err, isErr, ok, type Result } from "@oatscenter/result";
import { z } from "zod";
import { fromPublic } from "@nats-io/nkeys";
import type { RuntimeAuthorizationTrust } from "../auth/authority.ts";
import { base64urlDecode, base64urlEncode, sha256 } from "../auth/utils.ts";
import { parseId } from "../values.ts";
import { AuthError } from "../errors/AuthError.ts";
import {
  boundedJson,
  clockOffsetFromResponse,
  retryAfterMsFromResponse,
  usableNonce,
} from "../auth/oauth_core.ts";
import {
  installationFetch,
  trustNamedEndpoints,
} from "./certificate_acceptance.ts";

const metadataSchema = z.object({
  issuer: z.string(),
  trellis: z.object({
    trellisInstanceId: z.string().min(1),
    transportAudience: z.string().min(1),
    natsEndpoints: z.array(z.string()).min(1),
    authorityFormat: z.literal("trellis.session-authority.v1"),
    admissionFormat: z.literal("trellis.oauth-admission.v1"),
    issuers: z
      .array(
        z.object({
          keyId: z.string().min(1),
          publicKey: z.string().min(1),
          state: z.enum(["active", "retired", "revoked"]),
        }),
      )
      .min(1),
    rotationSequence: z.string().regex(/^(0|[1-9][0-9]*)$/),
    requiredAuthorizationDetailsTypes: z
      .array(z.literal("trellis_capabilities"))
      .min(1),
    natsSentinel: z.string().min(1),
  }),
});

/** RFC 9728 protected resource metadata, as the Console's address serves it. */
const resourceSchema = z.object({
  resource: z.string(),
  authorization_servers: z.tuple([z.string()]),
});

/**
 * The issuer an HTTPS address names (HTTP only for literal loopback hosts).
 * Metadata lives under the issuer.
 */
function issuerOf(address: string): string {
  const url = new URL(address);
  const host = url.hostname.replace(/^\[|\]$/g, "");
  const loopback =
    host === "localhost" ||
    host === "::1" ||
    (isIP(host) === 4 && host.startsWith("127."));
  if (
    url.username ||
    url.password ||
    url.search ||
    url.hash ||
    (url.protocol !== "https:" && !(url.protocol === "http:" && loopback))
  )
    throw new AuthError({ reason: "InvalidIssuer" });
  return `${url.origin}${url.pathname.replace(/\/+$/, "")}`;
}

/** Explicit selected issuer, native transport addresses, and initial trust pin. */
export type NativeOAuthServer = Readonly<{
  issuer: string;
  /** Native NATS addresses, or the WebSocket ones when the Trellis advertises only those. */
  natsServers: readonly string[];
  trust: RuntimeAuthorizationTrust;
  /** Sentinel user JWT every connection presents so NATS hands it to Trellis's auth callout. */
  natsSentinel: string;
  /** The token endpoint's current DPoP nonce, when the issuer offers it, so the first token request needs no challenge. */
  dpopNonce?: string;
  /** Estimated `serverTimeMs - localTimeMs` from the discovery response `Date` header. */
  clockOffsetMs?: number;
}>;

/** Decode a bounded OAuth response before interpreting its protocol fields. @internal */
/** Discover only the selected HTTPS origin (literal loopback HTTP is allowed), without redirects. Retained custody never repins from discovery. */
export async function discoverNativeOAuth(
  origin: string,
  options: { signal?: AbortSignal; identityKeyId?: string } = {},
): Promise<Result<NativeOAuthServer, AuthError>> {
  try {
    const get = (url: string, authorizationServer = true) =>
      installationFetch(url, {
        headers:
          authorizationServer && options.identityKeyId
            ? { "Trellis-Identity-Key-Id": options.identityKeyId }
            : undefined,
        redirect: "error",
        credentials: "omit",
        signal: AbortSignal.any([
          AbortSignal.timeout(30000),
          ...(options.signal ? [options.signal] : []),
        ]),
      });
    let issuer = issuerOf(origin);
    let sentAtMs = Date.now();
    let response = await get(
      `${issuer}/.well-known/oauth-authorization-server`,
    );
    let receivedAtMs = Date.now();
    if (response.status === 429) {
      const retryAfterMs = retryAfterMsFromResponse(response, receivedAtMs);
      throw new AuthError({
        reason: "OAuthBusy",
        context: {
          status: 429,
          ...(retryAfterMs !== undefined ? { retryAfterMs } : {}),
        },
      });
    }
    if (
      !response.ok ||
      !response.headers.get("Content-Type")?.startsWith("application/json")
    ) {
      // The Console's address names its sign-in in protected resource
      // metadata (RFC 9728), so people can log in with the address they use.
      const named = await get(
        `${issuer}/.well-known/oauth-protected-resource`,
        false,
      );
      if (!named.ok) throw new AuthError({ reason: "OAuthUnavailable" });
      const resource = resourceSchema.parse(await boundedJson(named));
      if (issuerOf(resource.resource) !== issuer)
        throw new AuthError({ reason: "InvalidIssuer" });
      const address = issuer;
      issuer = issuerOf(resource.authorization_servers[0]);
      await trustNamedEndpoints(address, [issuer]);
      sentAtMs = Date.now();
      response = await get(`${issuer}/.well-known/oauth-authorization-server`);
      receivedAtMs = Date.now();
      if (response.status === 429) {
        const retryAfterMs = retryAfterMsFromResponse(response, receivedAtMs);
        throw new AuthError({
          reason: "OAuthBusy",
          context: {
            status: 429,
            ...(retryAfterMs !== undefined ? { retryAfterMs } : {}),
          },
        });
      }
      if (!response.ok) throw new AuthError({ reason: "OAuthUnavailable" });
    }
    const dpopNonce = usableNonce(response.headers.get("DPoP-Nonce"));
    const clockOffsetMs = clockOffsetFromResponse(
      response,
      sentAtMs,
      receivedAtMs,
    );
    const metadata = metadataSchema.parse(await boundedJson(response));
    if (metadata.issuer !== issuer)
      throw new AuthError({ reason: "InvalidIssuer" });
    if (isErr(parseId(metadata.trellis.trellisInstanceId, "installation")))
      throw new AuthError({ reason: "InvalidIssuer" });
    if (
      !metadata.trellis.transportAudience.startsWith("A") ||
      fromPublic(metadata.trellis.transportAudience).getPublicKey() !==
        metadata.trellis.transportAudience
    )
      throw new AuthError({ reason: "InvalidIssuer" });
    for (const issuer of metadata.trellis.issuers) {
      const bytes = base64urlDecode(issuer.publicKey);
      if (
        bytes.length !== 32 ||
        base64urlEncode(bytes) !== issuer.publicKey ||
        base64urlEncode(await sha256(bytes)) !== issuer.keyId
      )
        throw new AuthError({ reason: "InvalidIssuer" });
    }
    const active = metadata.trellis.issuers.filter(
      (key) => key.state === "active",
    );
    if (
      active.length !== 1 ||
      new Set(metadata.trellis.issuers.map((key) => key.keyId)).size !==
        metadata.trellis.issuers.length
    )
      throw new AuthError({ reason: "InvalidIssuer" });
    for (const server of metadata.trellis.natsEndpoints) {
      const endpoint = new URL(server);
      if (
        !["nats:", "tls:", "ws:", "wss:"].includes(endpoint.protocol) ||
        !endpoint.hostname ||
        endpoint.username ||
        endpoint.password ||
        // A WebSocket may be served at a path; native endpoints have none.
        (endpoint.pathname &&
          endpoint.pathname !== "/" &&
          !["ws:", "wss:"].includes(endpoint.protocol)) ||
        endpoint.search ||
        endpoint.hash
      )
        throw new AuthError({ reason: "InvalidIssuer" });
    }
    // Native NATS is preferred; a Trellis that keeps it private advertises
    // only its WebSocket. One connection can't mix the two.
    await trustNamedEndpoints(issuer, metadata.trellis.natsEndpoints);
    const native = metadata.trellis.natsEndpoints.filter((server) =>
      /^(nats|tls):/.test(server),
    );
    const nativeServers =
      native.length > 0 ? native : [...metadata.trellis.natsEndpoints];
    if (nativeServers.length === 0)
      throw new AuthError({ reason: "InvalidIssuer" });
    return ok({
      issuer,
      natsServers: nativeServers,
      trust: {
        instanceId: metadata.trellis.trellisInstanceId,
        account: metadata.trellis.transportAudience,
        issuer: active[0],
        rotationSequence: metadata.trellis.rotationSequence,
      },
      natsSentinel: metadata.trellis.natsSentinel,
      ...(dpopNonce ? { dpopNonce } : {}),
      ...(clockOffsetMs !== undefined ? { clockOffsetMs } : {}),
    });
  } catch (cause) {
    return err(
      cause instanceof AuthError
        ? cause
        : new AuthError({
            reason: options.signal?.aborted
              ? "OAuthCancelled"
              : "OAuthUnavailable",
          }),
    );
  }
}
