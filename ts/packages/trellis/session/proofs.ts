import {
  headers as natsHeaders,
  type Msg,
  type MsgHdrs,
} from "@nats-io/nats-core";
import { err, ok, Result } from "@oatscenter/result";
import { Pointer } from "typebox/value";
import {
  sessionRequestSigningDigest,
  sessionResponseSigningDigest,
} from "../auth/message_digests.ts";
import type { SessionRequest, SessionResponse } from "../auth/protocol_wasm.ts";
import { UnexpectedError, ValidationError } from "../errors/index.ts";
import { encodeEventSubjectParameterToken } from "../helpers.ts";
import type {
  PermissionAtom as DescriptorPermissionAtom,
  RuntimeApi,
} from "../participant_runtime/api.ts";
import { newId } from "../values.ts";
import type { RequestProofResult, SessionContext } from "./context.ts";
import { causeLogData, causeMessage, payloadByteLength } from "./helpers.ts";
import { toCatalogAction, type VerifiedCaller } from "./local_authorization.ts";
import { base64urlEncode } from "./wire.ts";

/** Retained verified opening used to certify replies for one incoming message. */
export type RetainedVerifiedRequest = {
  request: SessionRequest;
  digest: string;
};

/** Substitutes `{path}` placeholders in a subject template and encodes tokens. */
export function templateSubject(
  subject: string,
  data: unknown,
  allowWildcards = false,
): Result<string, ValidationError> {
  // Find all template placeholders and check if values exist
  const placeholders = subject.match(/\{([^}]+)\}/g) || [];
  for (const placeholder of placeholders) {
    const key = placeholder.slice(1, -1); // Remove { and }
    const value = Pointer.Get(data, key);

    if ((value === undefined || value === null) && !allowWildcards) {
      return err(
        new ValidationError({
          errors: [
            {
              path: key,
              message: "Missing required data for subject template",
            },
          ],
          context: { key },
        }),
      );
    }
    if (
      value !== undefined &&
      value !== null &&
      value !== "*" &&
      ((typeof value !== "string" && typeof value !== "number") ||
        (typeof value === "number" &&
          (!Number.isFinite(value) ||
            (Number.isInteger(value) && !Number.isSafeInteger(value)))))
    ) {
      return err(
        new ValidationError({
          errors: [
            {
              path: key,
              message: "Subject template values must be strings or numbers",
            },
          ],
          context: { key },
        }),
      );
    }
  }

  const result = subject.replace(/\{([^}]+)\}/g, (_, key) => {
    const value = Pointer.Get(data, key);
    if (allowWildcards && value === "*") {
      return "*";
    }
    if (allowWildcards && (value === undefined || value === null)) {
      return "*";
    }
    return encodeEventSubjectParameterToken(
      `${Object.is(value, -0) ? 0 : value}`,
    );
  });

  return ok(result);
}

/** Retains the exact verified opening for certified replies from RPC and Operation handlers. */
export async function rememberVerifiedRequest(
  replyRequests: WeakMap<Msg, RetainedVerifiedRequest>,
  msg: Msg,
  caller: VerifiedCaller,
  permission: DescriptorPermissionAtom,
): Promise<void> {
  const request: SessionRequest = {
    authorityDigest: caller.authorityDigest,
    apiId: `${permission.apiId}@${permission.apiVersion}`,
    apiGeneration: msg.headers!.get("Trellis-Api-Generation")!,
    acceptedRevision: msg.headers!.get("Trellis-Accepted-Revision")!,
    action: permission.surfaceName,
    subject: msg.subject,
    replySubject: msg.reply!,
    issuedAt: Number(msg.headers!.get("iat")),
    requestId: msg.headers!.get("request-id")!,
  };
  replyRequests.set(msg, {
    request,
    digest: base64urlEncode(
      await sessionRequestSigningDigest(request, msg.data),
    ),
  });
}

/** Signs a response against its retained verified opening before publishing it. */
export async function respondWithPayload<TA extends RuntimeApi, TRequests>(
  ctx: SessionContext<TA, TRequests>,
  replyRequests: WeakMap<Msg, RetainedVerifiedRequest>,
  msg: Msg,
  payload: string,
  options: { headers?: MsgHdrs } | undefined,
  context: {
    method?: string;
    responseKind: "success" | "error";
  },
): Promise<Result<void, UnexpectedError>> {
  const responseBytes = payloadByteLength(payload);
  try {
    const opening = replyRequests.get(msg);
    if (opening) {
      const owner = ctx.auth.authorityOwner;
      if (!owner) throw new Error("session authority owner unavailable");
      const own = owner.own();
      try {
        const binding = own.authority.providerBindings.find(
          (binding) =>
            binding.apiId === opening.request.apiId &&
            binding.generation === opening.request.apiGeneration,
        );
        if (!binding)
          throw new Error("provider certificate is not in verified authority");
        const response: SessionResponse = {
          trellisInstanceId: owner.instanceId,
          transportAudience: owner.account,
          providerAuthorityDigest: own.digest,
          providerCertificateDigest: binding.providerCertificateDigest,
          apiId: opening.request.apiId,
          apiGeneration: binding.generation,
          action: opening.request.action,
          requestAuthorityDigest: opening.request.authorityDigest,
          requestId: opening.request.requestId,
          requestProofDigest: opening.digest,
          subject: msg.reply!,
          kind: context.responseKind,
          issuedAt: ctx.currentIat(),
        };
        const proof = base64urlEncode(
          await ctx.auth.sign(
            await sessionResponseSigningDigest(
              response,
              new TextEncoder().encode(payload),
            ),
          ),
        );
        own.assertCurrent();
        const responseHeaders = options?.headers ?? natsHeaders();
        responseHeaders.set(
          "Trellis-Session-Response",
          JSON.stringify(response),
        );
        responseHeaders.set("proof", proof);
        options = { ...options, headers: responseHeaders };
      } finally {
        own.release();
      }
    }
    msg.respond(payload, options);
    return ok(undefined);
  } catch (cause) {
    const error = new UnexpectedError({
      cause,
      context: {
        method: context.method,
        responseKind: context.responseKind,
        subject: msg.subject,
        reply: msg.reply,
        responseBytes,
        causeMessage: causeMessage(cause),
      },
    });
    ctx.log.error(
      {
        method: context.method,
        responseKind: context.responseKind,
        subject: msg.subject,
        reply: msg.reply,
        responseBytes,
        cause: causeLogData(cause),
      },
      "Failed to send RPC response",
    );
    return err(error);
  }
}

/** Creates a context-bound request proof for an exact subject, payload, and reply. */
export async function createRequestProof<TA extends RuntimeApi, TRequests>(
  ctx: SessionContext<TA, TRequests>,
  subject: string,
  payload: string,
  reply: string,
  permission: DescriptorPermissionAtom,
  role: "consumer" | "provider" = "consumer",
): Promise<RequestProofResult> {
  const owner = ctx.auth.authorityOwner;
  if (!owner) throw new Error("session authority owner unavailable");
  const own = owner.own();
  try {
    const contextDigest = own.digest;
    const payloadBytes = new TextEncoder().encode(payload);
    const iat = ctx.currentIat();
    const requestId = newId("request");
    const apiId = `${permission.apiId}@${permission.apiVersion}`;
    const api = own.authority.apis.find((api) => api.apiId === apiId);
    if (!api) throw new Error("request API is not in verified authority");
    if (role === "provider")
      await own.authorizeProvider(
        apiId,
        api.generation,
        toCatalogAction(permission),
      );
    else await own.authorize(apiId, toCatalogAction(permission));
    const request: SessionRequest = {
      authorityDigest: contextDigest,
      apiId,
      apiGeneration: api.generation,
      acceptedRevision: api.acceptedRevision,
      action: permission.surfaceName,
      subject,
      replySubject: reply,
      issuedAt: iat,
      requestId,
    };
    const digest = await sessionRequestSigningDigest(request, payloadBytes);
    const sigBytes = await ctx.auth.sign(digest);
    own.assertCurrent();
    return {
      proof: base64urlEncode(sigBytes),
      iat,
      requestId,
      contextDigest,
      request,
      requestProofDigest: base64urlEncode(digest),
    };
  } finally {
    own.release();
  }
}
