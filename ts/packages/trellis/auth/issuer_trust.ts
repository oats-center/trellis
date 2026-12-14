import { AuthError } from "../errors/AuthError.ts";
import type { HttpFetch } from "./oauth_core.ts";
import { issuerChainSchema, signedBytes } from "./protocol_wasm.ts";
import {
  SessionAuthorityOwner,
  type RuntimeAuthorizationTrust,
} from "./authority.ts";

/** Authenticate a discovery hint from the credential's existing pin, without consuming OAuth credentials. */
export async function authenticateIssuerChain(
  issuer: string,
  anchor: RuntimeAuthorizationTrust,
  target: RuntimeAuthorizationTrust,
  {
    signal,
    existingOwner,
    request = fetch,
    now,
  }: {
    signal?: AbortSignal;
    existingOwner?: SessionAuthorityOwner;
    request?: HttpFetch;
    now?: () => number;
  },
): Promise<SessionAuthorityOwner> {
  const owner =
    existingOwner ??
    new SessionAuthorityOwner({
      instanceId: anchor.instanceId,
      account: anchor.account,
      issuers: [anchor.issuer],
      rotationSequence: anchor.rotationSequence,
      now,
    });
  try {
    if (
      anchor.instanceId !== target.instanceId ||
      anchor.account !== target.account ||
      BigInt(target.rotationSequence) < BigInt(anchor.rotationSequence)
    )
      throw new Error("issuer scope or sequence mismatch");
    if (anchor.issuer.keyId !== target.issuer.keyId) {
      const url = new URL(
        `${issuer.replace(/\/+$/, "")}/.well-known/trellis/issuer-chain`,
      );
      url.search = new URLSearchParams({
        pinnedKeyId: anchor.issuer.keyId,
        targetKeyId: target.issuer.keyId,
      }).toString();
      const response = await request(url, {
        credentials: "omit",
        redirect: "error",
        signal: AbortSignal.any([
          AbortSignal.timeout(30000),
          ...(signal ? [signal] : []),
        ]),
      });
      if (!response.ok || !response.body)
        throw new Error("issuer chain unavailable");
      const reader = response.body.getReader();
      const chunks: Uint8Array[] = [];
      let length = 0;
      try {
        while (true) {
          const next = await reader.read();
          if (next.done) break;
          length += next.value.length;
          if (length > 1024 * 1024)
            throw new Error("issuer chain budget exceeded");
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
      const chain = issuerChainSchema.parse(
        JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(bytes)),
      );
      for (const rotation of chain.rotations) {
        // A connected session sharing this owner may already have installed
        // the link, on Auth's issuer notice. The sequence is only a lookup
        // hint; the final trust check below still requires the target.
        const { sequence }: { sequence?: unknown } = JSON.parse(rotation);
        if (
          typeof sequence === "string" &&
          /^[0-9]{1,20}$/.test(sequence) &&
          BigInt(sequence) <= BigInt(owner.trustSnapshot.rotationSequence)
        )
          continue;
        try {
          await owner.acceptIssuerRotation(signedBytes(rotation));
        } catch (cause) {
          // The connected session may install the same link while this one
          // waits its turn; the final trust check below still decides.
          if (
            typeof sequence !== "string" ||
            !/^[0-9]{1,20}$/.test(sequence) ||
            BigInt(sequence) > BigInt(owner.trustSnapshot.rotationSequence)
          )
            throw cause;
        }
      }
    }
    const verified = owner.trustForCredential(anchor);
    if (
      verified.issuer.keyId !== target.issuer.keyId ||
      verified.issuer.publicKey !== target.issuer.publicKey ||
      verified.rotationSequence !== target.rotationSequence
    )
      throw new Error("issuer chain does not reach discovery target");
    return owner;
  } catch {
    if (!existingOwner) owner.stop();
    throw new AuthError({ reason: "OAuthTrustUnavailable" });
  }
}
