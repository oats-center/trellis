import {
  createInbox,
  headers as natsHeaders,
  type Msg,
} from "@nats-io/nats-core";
import {
  AsyncResult,
  BaseError,
  err,
  isErr,
  ok,
  Result,
} from "@oatscenter/result";
import {
  AuthorityUnavailableError,
  type PendingSessionRequest,
} from "../auth/authority.ts";
import type { SessionResponse } from "../auth/protocol_wasm.ts";
import { Backoff } from "../backoff.ts";
import { type JsonValue, parse } from "../codec.ts";
import { TransportError, UnexpectedError } from "../errors/index.ts";
import { RemoteError, TrellisErrorDataSchema } from "../errors/RemoteError.ts";
import { API as AUTH_API } from "../internal_sdk/generated/apis/auth/mod.js";
import { API as JOBS_HISTORY_API } from "../internal_sdk/generated/apis/jobs/mod.js";
import type {
  AuthAppConfigResponse,
  AuthOwnConfigResponse,
  AuthServiceUpdateResponse,
  JobsHistoryRequest,
  JobsHistoryResponse,
} from "../internal_sdk/generated/types/index.js";
import type {
  PermissionAtom as DescriptorPermissionAtom,
  RuntimeApi,
} from "../participant_runtime/api.ts";
import { permission as actionPermission } from "../participant_runtime/participant.ts";
import type { ConfigOutcome } from "../service/config.ts";
import {
  createNatsHeaderCarrier,
  injectTraceContext,
  recordCatalogDuration,
  recordRpcAttempt,
  type Span,
  SpanStatusCode,
  startClientSpan,
  trellisRoute,
  withSpanAsync,
} from "../telemetry/mod.ts";
import type { TransportLease } from "../transport/generations.ts";
import type {
  AcquireRequestTransportArgs,
  BuiltRpcContext,
  RequestProofResult,
  SessionContext,
} from "./context.ts";
import {
  reconstructDeclaredRpcError,
  recordRuntimeError,
} from "./handler_errors.ts";
import {
  isBrowserAuthRequiredError,
  isRuntimeRpcErrorDesc,
  signedBefore,
} from "./helpers.ts";
import { toCatalogAction } from "./local_authorization.ts";
import type { RequestOpts } from "./types.ts";
import {
  classifyRequestTransportFailure,
  createTransportError,
  encodeRuntimeSchema,
  mapTransportAcquireFailure,
  outcomeForFailure,
  parseRuntimeSchema,
  requestFailedTransportError,
  safeJson,
  SERVICE_AVAILABILITY_WAIT_MS,
} from "./wire.ts";

/** Looks up a contract RPC descriptor and dispatches a client RPC request. */
export function requestRpc<TA extends RuntimeApi, TRequests>(
  ctx: SessionContext<TA, TRequests>,
  method: string,
  input: unknown,
  opts?: RequestOpts,
): AsyncResult<unknown, BaseError> {
  const rpcApi = ctx.api["rpc"] as Record<string, unknown>;
  const rpcCtx = rpcApi[method] as BuiltRpcContext | undefined;
  if (!rpcCtx) {
    return AsyncResult.from(
      Promise.resolve(
        err(
          new UnexpectedError({
            cause: ctx.unknownApiError("RPC method", method.toString()),
            context: { method: method.toString() },
          }),
        ),
      ),
    );
  }

  return requestBuiltRpcUnknown(ctx, method, input, rpcCtx, opts);
}

/** Dispatches a built-in or contract RPC with an `unknown` output type. */
export function requestBuiltRpcUnknown<TA extends RuntimeApi, TRequests>(
  ctx: SessionContext<TA, TRequests>,
  method: string,
  input: unknown,
  rpcCtx: BuiltRpcContext,
  opts?: RequestOpts,
): AsyncResult<unknown, BaseError> {
  return requestBuiltRpc(ctx, method, input, rpcCtx, opts);
}

/** Encodes, sends, verifies, and decodes one client-side RPC request. */
export function requestBuiltRpc<
  TOutput,
  TA extends RuntimeApi = RuntimeApi,
  TRequests = unknown,
>(
  ctx: SessionContext<TA, TRequests>,
  method: string,
  input: unknown,
  rpcCtx: BuiltRpcContext,
  opts?: RequestOpts,
): AsyncResult<TOutput, BaseError> {
  return AsyncResult.from(
    (async () => {
      ctx.log.trace(
        { method: String(method) },
        `Calling ${method.toString()}.`,
      );

      const msg = encodeRuntimeSchema(rpcCtx.input, input).take();
      if (isErr(msg)) {
        recordRuntimeError(msg.error, {
          surface: "rpc",
          direction: "client",
          operation: method,
          phase: "request_encoding",
        });
        return msg;
      }

      const subject = ctx.template(rpcCtx.subject, input).take();
      if (isErr(subject)) {
        recordRuntimeError(subject.error, {
          surface: "rpc",
          direction: "client",
          operation: method,
          phase: "request_encoding",
        });
        return subject;
      }
      const route = trellisRoute("rpc", method);
      const span = startClientSpan(route, rpcCtx.permission);
      const attempt = async (): Promise<Result<TOutput, BaseError>> => {
        const msgResult = await requestMessage(ctx, {
          method,
          route,
          subject,
          payload: msg,
          timeout: opts?.timeout ?? ctx.timeout,
          signal: opts?.signal,
          callerCapabilities: rpcCtx.callerCapabilities,
          permission: rpcCtx.permission,
          span,
        });
        const response = msgResult.take();
        if (isErr(response)) {
          recordRuntimeError(response.error, {
            surface: "rpc",
            direction: "client",
            operation: method,
            phase: "request_send",
          });
          return response;
        }

        if (response.headers?.get("status") === "error") {
          const json = safeJson(response).take();
          if (isErr(json)) {
            const error = requestFailedTransportError({
              code: "trellis.request.invalid_response",
              message: "Trellis returned an invalid response.",
              hint: "Retry the request. If it keeps happening, check the Trellis capability handling this request.",
              method,
              subject,
              cause: json.error.cause,
            });
            recordRuntimeError(error, {
              surface: "rpc",
              direction: "client",
              operation: method,
              phase: "response_decoding",
            });
            return err(error);
          }

          const errorData = parse(TrellisErrorDataSchema, json).take();
          if (isErr(errorData)) {
            const error = requestFailedTransportError({
              code: "trellis.request.invalid_response",
              message: "Trellis returned an invalid response.",
              hint: "Retry the request. If it keeps happening, check the Trellis capability handling this request.",
              method,
              subject,
              cause: errorData.error,
            });
            recordRuntimeError(error, {
              surface: "rpc",
              direction: "client",
              operation: method,
              phase: "response_decoding",
            });
            return err(error);
          }

          const declaredErrorTypes = Array.isArray(rpcCtx.declaredErrorTypes)
            ? rpcCtx.declaredErrorTypes.filter(
                (value): value is string => typeof value === "string",
              )
            : rpcCtx.errors;
          const runtimeErrors = Array.isArray(rpcCtx.runtimeErrors)
            ? rpcCtx.runtimeErrors.filter(isRuntimeRpcErrorDesc)
            : undefined;
          const reconstructed = reconstructDeclaredRpcError(
            declaredErrorTypes,
            runtimeErrors,
            errorData,
            json,
          );
          if (reconstructed) {
            await handleBrowserAuthRequired(ctx, reconstructed);
            recordRuntimeError(new RemoteError({ error: errorData }), {
              surface: "rpc",
              direction: "client",
              operation: method,
              phase: "remote_error",
            });
            return err(reconstructed);
          }

          const remoteError = new RemoteError({ error: errorData });
          await handleBrowserAuthRequired(ctx, remoteError);
          recordRuntimeError(remoteError, {
            surface: "rpc",
            direction: "client",
            operation: method,
            phase: "remote_error",
          });
          return err(remoteError);
        }

        const json = safeJson(response).take();
        if (isErr(json)) {
          const error = requestFailedTransportError({
            code: "trellis.request.invalid_response",
            message: "Trellis returned an invalid response.",
            hint: "Retry the request. If it keeps happening, check the Trellis capability handling this request.",
            method,
            subject,
            cause: json.error.cause,
          });
          recordRuntimeError(error, {
            surface: "rpc",
            direction: "client",
            operation: method,
            phase: "response_decoding",
          });
          return err(error);
        }

        const outputResult = parseRuntimeSchema(rpcCtx.output, json).take();
        if (isErr(outputResult)) {
          recordRuntimeError(outputResult.error, {
            surface: "rpc",
            direction: "client",
            operation: method,
            phase: "response_decoding",
          });
          return err(outputResult.error);
        }

        return ok(outputResult as TOutput);
      };

      return await withSpanAsync(span, async () => {
        // One logical RPC duration including retries, serialization, and final
        // decode. The attempt counter remains the transport-attempt boundary.
        const logicalStartedAt = performance.now();
        const recordLogicalOutcome = (outcome: string): void => {
          span.setAttribute("trellis.outcome", outcome);
          recordCatalogDuration(
            "trellis.rpc.client.duration",
            performance.now() - logicalStartedAt,
            { "trellis.route": route, "trellis.outcome": outcome },
          );
        };
        try {
          const result = await attempt();
          const value = result.take();
          const outcome = isErr(value) ? outcomeForFailure(value.error) : "ok";
          if (isErr(value)) {
            span.setStatus({
              code: SpanStatusCode.ERROR,
              message: outcome,
            });
          } else {
            span.setStatus({ code: SpanStatusCode.OK });
          }
          recordLogicalOutcome(outcome);
          return result;
        } catch (cause) {
          const unexpected =
            cause instanceof TransportError
              ? cause
              : new UnexpectedError({ cause });
          span.setStatus({
            code: SpanStatusCode.ERROR,
            message: "error",
          });
          recordLogicalOutcome("error");
          recordRuntimeError(unexpected, {
            surface: "rpc",
            direction: "client",
            operation: method,
            phase: "unexpected",
          });
          return err(unexpected);
        } finally {
          span.end();
        }
      });
    })(),
  );
}

/** Triggers the browser session-not-found callback when an RPC reports auth required. */
export async function handleBrowserAuthRequired<
  TA extends RuntimeApi,
  TRequests,
>(ctx: SessionContext<TA, TRequests>, error: unknown): Promise<void> {
  if (!ctx.onSessionNotFound || !isBrowserAuthRequiredError(error)) {
    return;
  }

  await ctx.onSessionNotFound();
}

/**
 * Acquire the physical transport for one finite request attempt.
 *
 * When generation routing is installed, the exact generation covering the
 * request is leased for the whole exchange; otherwise the single fixed
 * connection is returned with a no-op release. Acquisition failures become
 * ordinary request transport errors, never `transport_upgrade_required`.
 */
export async function acquireRequestTransport<TA extends RuntimeApi, TRequests>(
  ctx: SessionContext<TA, TRequests>,
  args: AcquireRequestTransportArgs,
): Promise<Result<TransportLease, TransportError>> {
  try {
    const authority = ctx.ownAuthority;
    if (authority && !authority.current) {
      const signal = AbortSignal.any([
        ...(args.signal ? [args.signal] : []),
        AbortSignal.timeout(Math.max(0, args.deadlineMs - Date.now())),
      ]);
      // Authority returns only after the transport recovers, so this wait
      // asks the transport to retry a lost broker promptly.
      const releaseDemand = ctx.transport.demandRecovery();
      await new Promise<void>((resolve, reject) => {
        let unsubscribe = () => {};
        const changed = () => {
          if (!authority.current && !ctx.transport.isClosed()) return;
          unsubscribe();
          signal.removeEventListener("abort", aborted);
          resolve();
        };
        const aborted = () => {
          unsubscribe();
          signal.removeEventListener("abort", aborted);
          reject(
            requestFailedTransportError({
              code: args.signal?.aborted
                ? "trellis.request.cancelled"
                : "trellis.request.timeout",
              message: args.signal?.aborted
                ? "The request was cancelled."
                : "The client timed out waiting for verified authority before sending the request.",
              context: args.signal?.aborted
                ? undefined
                : { timeoutPhase: "authority" },
              hint: "Wait for verified authority before making another request.",
              method: args.method,
              subject: args.subject,
              cause: args.signal?.aborted
                ? signal.reason
                : (ctx.transport.lastRecoveryFailure?.() ?? signal.reason),
            }),
          );
        };
        signal.addEventListener("abort", aborted, { once: true });
        unsubscribe = authority.subscribe(changed);
        // subscribe invokes synchronously; recheck after retaining cleanup.
        if (signal.aborted) aborted();
        else changed();
      }).finally(releaseDemand);
    }
  } catch (cause) {
    return err(
      cause instanceof TransportError
        ? cause
        : mapTransportAcquireFailure({ ...args, cause }),
    );
  }
  if (!ctx.adaptiveTransport) {
    if (ctx.nats().isClosed()) {
      return err(
        requestFailedTransportError({
          code: "trellis.request.closed",
          message: "The Trellis connection is closed.",
          hint: "Connect to Trellis again before making another request.",
          method: args.method,
          subject: args.subject,
        }),
      );
    }
    return ok(await ctx.transport.acquireCurrent());
  }
  let lease: TransportLease;
  try {
    lease = await ctx.transport.acquireFor(
      {
        publish: [args.subject],
        subscribe: [`${ctx.inboxPrefix}.>`],
      },
      {
        ...(args.signal ? { signal: args.signal } : {}),
        deadlineMs: args.deadlineMs,
      },
    );
  } catch (cause) {
    return err(
      mapTransportAcquireFailure({
        method: args.method,
        subject: args.subject,
        callerCapabilities: args.callerCapabilities,
        cause,
      }),
    );
  }
  return ok(lease);
}

/** Sends one signed NATS request and verifies the signed provider response. */
export async function requestMessage<TA extends RuntimeApi, TRequests>(
  ctx: SessionContext<TA, TRequests>,
  args: {
    method?: string;
    /** Bounded registered-route token for attempt accounting. */
    route?: string;
    subject: string;
    payload: string;
    permission: DescriptorPermissionAtom;
    timeout: number;
    signal?: AbortSignal;
    callerCapabilities?: readonly string[];
    span?: Span;
    expectedDeploymentId?: string;
  },
): Promise<Result<Msg, TransportError>> {
  const recordAttempt = (outcome: string): void => {
    if (args.route !== undefined) recordRpcAttempt(args.route, outcome);
  };
  {
    if (args.signal?.aborted) {
      return err(
        classifyRequestTransportFailure({
          method: args.method,
          subject: args.subject,
          callerCapabilities: args.callerCapabilities,
          cause:
            args.signal.reason ??
            new DOMException("Request aborted", "AbortError"),
        }),
      );
    }
    // Acquire and publish once. A potentially executed request is never replayed.
    const deadlineMs = Date.now() + args.timeout;
    let lease: TransportLease;
    let reply: string;
    let authHeaders: RequestProofResult;
    for (;;) {
      const acquired = await ctx.acquireRequestTransport({
        method: args.method,
        subject: args.subject,
        deadlineMs,
        signal: args.signal,
        callerCapabilities: args.callerCapabilities,
      });
      const acquiredTransport = acquired.take();
      if (isErr(acquiredTransport)) {
        recordAttempt(
          acquiredTransport.error.code === "trellis.request.cancelled"
            ? "cancelled"
            : acquiredTransport.error.code === "trellis.request.timeout"
              ? "timeout"
              : "unavailable",
        );
        return err(acquiredTransport.error);
      }
      lease = acquiredTransport;
      // Create the exact reply inbox before signing so the proof binds the
      // reply subject the response arrives on.
      reply = createInbox(ctx.inboxPrefix);
      try {
        // Signing may read cold authorization material over the network;
        // the caller's budget bounds it. A request signed too late is
        // never sent.
        const signed = await signedBefore(
          ctx.createRequestProof(
            args.subject,
            args.payload,
            reply,
            args.permission,
          ),
          deadlineMs,
        );
        if (!signed) {
          lease.release();
          recordAttempt("timeout");
          return err(
            requestFailedTransportError({
              code: "trellis.request.timeout",
              message: `The client timed out after ${args.timeout} ms before signing the request. It was not sent.`,
              hint: "Check your connection and try again, or allow a longer timeout.",
              context: { timeoutPhase: "signing", timeoutMs: args.timeout },
              method: args.method,
              subject: args.subject,
            }),
          );
        }
        // A connection that closed while signing has sent nothing: wait
        // for the next admitted generation within the deadline, as below.
        if (lease.nc.isClosed() || lease.nc.isDraining()) {
          lease.release();
          continue;
        }
        authHeaders = signed;
        break;
      } catch (cause) {
        lease.release();
        // The connection was lost while signing, before anything was sent:
        // wait for the next admitted generation within the deadline.
        if (cause instanceof AuthorityUnavailableError) continue;
        throw cause;
      }
    }
    const { nc, release } = lease;
    try {
      const headers = natsHeaders();
      headers.set("authorization-context", authHeaders.contextDigest);
      headers.set("session-key", ctx.auth.sessionKey);
      headers.set("proof", authHeaders.proof);
      headers.set("iat", String(authHeaders.iat));
      headers.set("request-id", authHeaders.requestId);
      args.span?.setAttribute("trellis.request.id", authHeaders.requestId);
      headers.set(
        "Trellis-Session-Request",
        JSON.stringify(authHeaders.request),
      );
      headers.set("Trellis-Api-Generation", authHeaders.request.apiGeneration);
      headers.set(
        "Trellis-Accepted-Revision",
        authHeaders.request.acceptedRevision,
      );
      injectTraceContext(createNatsHeaderCarrier(headers), args.span);

      let waitFailure:
        | {
            cause: unknown;
            kind: "cancelled" | "timeout";
          }
        | undefined;
      const result = await AsyncResult.try(async () => {
        const response = Promise.withResolvers<Msg>();
        // The promise is awaited only once the request is sent. When the
        // connection closes first, subscribing or publishing throws and that
        // error is the outcome, so a watcher that settles the promise
        // afterwards must not surface as an unhandled rejection.
        response.promise.catch(() => undefined);
        const owner = ctx.auth.authorityOwner;
        if (!owner) throw new Error("session authority owner unavailable");
        const pending: PendingSessionRequest = {
          request: authHeaders.request,
          proofDigest: authHeaders.requestProofDigest,
          action: toCatalogAction(args.permission),
          expectedDeploymentId: args.expectedDeploymentId ?? null,
        };
        let verified = false;
        let verifying = 0;
        // Invocation deduplication does not span deployments, so the request
        // is sent again only when the broker reports that no provider
        // received it: a provider reconnecting is briefly absent.
        const waitUntil = Math.min(
          deadlineMs,
          Date.now() + SERVICE_AVAILABILITY_WAIT_MS,
        );
        const pause = new Backoff(100, 1_000);
        let resend: ReturnType<typeof setTimeout> | undefined;
        const expire = () => {
          waitFailure = {
            cause: new DOMException("Request timed out", "TimeoutError"),
            kind: "timeout",
          };
          response.reject(waitFailure.cause);
        };
        const send = () => {
          resend = undefined;
          // Transport acquisition, proof creation, or a late resend timer can
          // run past the deadline. A request sent then could execute work
          // the caller has already been told timed out, so it is not sent.
          if (Date.now() >= deadlineMs) {
            expire();
            return;
          }
          if (ctx.transport.isClosed()) {
            response.reject(
              new Error("connection closed before RPC publication"),
            );
            return;
          }
          nc.publish(args.subject, authHeaders.payloadBytes, {
            headers,
            reply,
          });
        };
        const abort = () => {
          waitFailure = {
            cause:
              args.signal?.reason ??
              new DOMException("Request aborted", "AbortError"),
            kind: "cancelled",
          };
          response.reject(waitFailure.cause);
        };
        // A closed or draining connection refuses this subscription, so the
        // deadline timer and abort listener are set only after it exists.
        const subscription = nc.subscribe(reply, {
          callback: (error, message) => {
            if (error) response.reject(error);
            else if (
              message.data.length === 0 &&
              message.headers?.code === 503
            ) {
              if (
                !args.signal?.aborted &&
                resend === undefined &&
                Date.now() + pause.nextDelayMs < waitUntil
              ) {
                resend = setTimeout(send, pause.failed());
              } else {
                response.reject(new Error("no responders"));
              }
            } else if (!verified && verifying < 8) {
              // Unauthenticated traffic cannot consume the pending opening.
              verifying++;
              void (async () => {
                const encoded = message.headers?.values(
                  "Trellis-Session-Response",
                );
                const proofs = message.headers?.values("proof");
                if (
                  encoded?.length !== 1 ||
                  proofs?.length !== 1 ||
                  encoded[0].length > 16 * 1024
                )
                  return;
                const signed = JSON.parse(encoded[0]) as SessionResponse;
                await owner.verifyResponse(
                  signed,
                  message.data,
                  proofs[0],
                  message.subject,
                  pending,
                );
                if (
                  signed.kind !==
                  (message.headers?.get("status") === "error"
                    ? "error"
                    : "success")
                )
                  return;
                if (
                  !verified &&
                  Date.now() < deadlineMs &&
                  !args.signal?.aborted
                ) {
                  verified = true;
                  response.resolve(message);
                }
              })()
                .catch(() => undefined)
                .finally(() => {
                  verifying--;
                });
            }
          },
        });
        // NATS noMux requests abandon their promise when connection closure
        // cancels the subscription timer. Bind settlement to this subscription.
        subscription.closed.then((error) => {
          response.reject(
            error ?? new Error("connection closed before RPC response"),
          );
        });
        // Publish denials arrive on this generation's own status stream, not
        // the reply inbox. Watch the leased connection, never a mutable
        // logical default.
        const stopWatching = lease.watchStatus((event) => {
          const error = (event as { error?: unknown } | null)?.error;
          if (
            error instanceof Error &&
            ((error.name === "PermissionViolationError" &&
              Reflect.get(error, "operation") === "publish" &&
              Reflect.get(error, "subject") === args.subject) ||
              error.name === "AuthorizationError" ||
              error.name === "UserAuthenticationExpiredError")
          )
            response.reject(error);
        });
        // A logical close can precede the subscription's physical drain by
        // a full request deadline. Settle now and detach on every exit.
        const stopClosing = ctx.transport.subscribeClose?.(() =>
          response.reject(new Error("connection closed before RPC response")),
        );
        const timer = setTimeout(expire, Math.max(1, deadlineMs - Date.now()));
        args.signal?.addEventListener("abort", abort, { once: true });
        try {
          if (args.signal?.aborted) {
            abort();
          } else {
            send();
          }
          return await response.promise;
        } finally {
          verified = true;
          clearTimeout(timer);
          clearTimeout(resend);
          args.signal?.removeEventListener("abort", abort);
          stopWatching();
          stopClosing?.();
          subscription.unsubscribe();
        }
      });

      if (result.isOk()) {
        recordAttempt("ok");
        return ok(result.take() as Msg);
      }

      const cause = result.error.cause;
      if (waitFailure && cause === waitFailure.cause) {
        recordAttempt(waitFailure.kind);
        return err(
          requestFailedTransportError({
            code: `trellis.request.${waitFailure.kind}`,
            message:
              waitFailure.kind === "cancelled"
                ? "The request wait was cancelled."
                : `The client timed out after ${args.timeout} ms waiting for a verified reply. The request may still complete.`,
            hint:
              waitFailure.kind === "cancelled"
                ? "Stopping the wait does not undo work already accepted by the service."
                : "Check your connection and confirm the outcome before retrying.",
            context:
              waitFailure.kind === "timeout"
                ? { timeoutPhase: "reply", timeoutMs: args.timeout }
                : undefined,
            cause,
            method: args.method,
            subject: args.subject,
          }),
        );
      }
      if (ctx.transport.isClosed()) {
        // Closing the connection ended the request: its subscription or
        // publish was refused, or its reply subscription closed.
        recordAttempt("unavailable");
        return err(
          requestFailedTransportError({
            code: "trellis.request.closed",
            message: "The Trellis connection is closed.",
            hint: "Connect to Trellis again before making another request.",
            cause,
            method: args.method,
            subject: args.subject,
          }),
        );
      }
      const message = cause instanceof Error ? cause.message : String(cause);

      ctx.log.warn(
        { method: args.method, subject: args.subject, error: message },
        "NATS request failed",
      );
      recordAttempt(
        args.signal?.aborted
          ? "cancelled"
          : /timeout/i.test(message)
            ? "timeout"
            : "unavailable",
      );
      return err(
        classifyRequestTransportFailure({
          method: args.method,
          subject: args.subject,
          callerCapabilities: args.callerCapabilities,
          cause,
        }),
      );
    } finally {
      release();
    }
  }
}

/** Sends a JSON request for operation start/control routes and decodes the reply. */
export function requestJson<TA extends RuntimeApi, TRequests>(
  ctx: SessionContext<TA, TRequests>,
  subject: string,
  body: JsonValue,
  route: string,
  permission: DescriptorPermissionAtom,
  expectedDeploymentId?: string,
): AsyncResult<JsonValue, TransportError | UnexpectedError> {
  return AsyncResult.from(
    (async () => {
      const span = startClientSpan(route, permission);
      let outcome = "error";
      return await withSpanAsync(span, async () => {
        try {
          const payload = JSON.stringify(body);
          const response = (
            await requestMessage(ctx, {
              route,
              subject,
              payload,
              permission,
              timeout: ctx.timeout,
              span,
              expectedDeploymentId,
            })
          ).take();
          if (isErr(response)) {
            span.setStatus({
              code: SpanStatusCode.ERROR,
              message: response.error.message,
            });
            recordRuntimeError(response.error, {
              surface: "operation",
              direction: "client",
              operation: "requestJson",
              phase: "request_send",
            });
            return response;
          }

          const json = safeJson(response).take();
          if (isErr(json)) {
            const error = createTransportError({
              code: "trellis.request.invalid_response",
              message: "Trellis returned an invalid response.",
              hint: "Retry the request. If it keeps happening, reconnect to Trellis and try again.",
              cause: json.error.cause,
              context: { subject },
            });
            span.setStatus({
              code: SpanStatusCode.ERROR,
              message: error.message,
            });
            recordRuntimeError(error, {
              surface: "operation",
              direction: "client",
              operation: "requestJson",
              phase: "response_decoding",
            });
            return err(error);
          }

          if (response.headers?.get("status") === "error") {
            span.setStatus({ code: SpanStatusCode.ERROR });
            const errorData = parse(TrellisErrorDataSchema, json).take();
            if (isErr(errorData)) {
              return err(
                createTransportError({
                  code: "trellis.request.invalid_response",
                  message:
                    "Trellis returned an invalid operation error response.",
                  hint: "Inspect the provider's operation error response.",
                  cause: errorData.error,
                  context: { subject },
                }),
              );
            }
            return err(
              createTransportError({
                code: "trellis.operation.remote_error",
                message: errorData.message,
                hint: "Inspect the provider error and its context.",
                context: {
                  subject,
                  remoteErrorType: errorData.type,
                  remoteContext: errorData.context,
                },
              }),
            );
          }

          outcome = "ok";
          span.setStatus({ code: SpanStatusCode.OK });
          return ok(json);
        } catch (cause) {
          const error = new UnexpectedError({ cause });
          span.setStatus({
            code: SpanStatusCode.ERROR,
            message: "operation transport failure",
          });
          recordRuntimeError(error, {
            surface: "operation",
            direction: "client",
            operation: "requestJson",
            phase: "unexpected",
          });
          return err(error);
        } finally {
          span.setAttribute("trellis.outcome", outcome);
          span.end();
        }
      });
    })(),
  );
}

/** Reads authoritative history for a verified deployment-owned job. */
export async function requestJobHistory<TA extends RuntimeApi, TRequests>(
  ctx: SessionContext<TA, TRequests>,
  input: JobsHistoryRequest,
): Promise<JobsHistoryResponse> {
  const action = JOBS_HISTORY_API.actions["rpc:History"];
  return await requestBuiltRpc<JobsHistoryResponse, TA, TRequests>(
    ctx,
    "History",
    input,
    {
      subject: action.subject,
      permission: actionPermission(JOBS_HISTORY_API.identity, action, "call"),
      input: action.input,
      output: action.output,
      callerCapabilities: [],
      errors: action.errors.map((error) => error.type),
      declaredErrorTypes: action.errors.map((error) => error.type),
      runtimeErrors: action.errors,
    },
  ).orThrow();
}

/** Submits a service's own build or reads submission status via Auth. */
export async function requestServiceUpdate<TA extends RuntimeApi, TRequests>(
  ctx: SessionContext<TA, TRequests>,
  method: "ServiceUpdates.Submit" | "ServiceUpdates.Status",
  input:
    { participantId: string; packageEvidence: unknown } | { updateId: string },
): Promise<AuthServiceUpdateResponse> {
  const action = AUTH_API.actions[`rpc:${method}`];
  return await requestBuiltRpc<AuthServiceUpdateResponse, TA, TRequests>(
    ctx,
    method,
    input,
    {
      subject: action.subject,
      permission: actionPermission(AUTH_API.identity, action, "call"),
      input: action.input,
      output: action.output,
      callerCapabilities: [],
      errors: action.errors.map((error) => error.type),
      declaredErrorTypes: action.errors.map((error) => error.type),
      runtimeErrors: action.errors,
    },
  ).orThrow();
}

/** Reads this service's or device's own configuration from Auth. */
export async function requestOwnConfig<TA extends RuntimeApi, TRequests>(
  ctx: SessionContext<TA, TRequests>,
  atConnect: boolean,
): Promise<AuthOwnConfigResponse> {
  const action = AUTH_API.actions["rpc:Config.Own.Get"];
  return await requestBuiltRpc<AuthOwnConfigResponse, TA, TRequests>(
    ctx,
    "Config.Own.Get",
    { atConnect },
    {
      subject: action.subject,
      permission: actionPermission(AUTH_API.identity, action, "call"),
      input: action.input,
      output: action.output,
      callerCapabilities: [],
      errors: action.errors.map((error) => error.type),
      declaredErrorTypes: action.errors.map((error) => error.type),
      runtimeErrors: action.errors,
    },
  ).orThrow();
}

/** Reports configuration application outcome back to Auth. */
export async function reportOwnConfig<TA extends RuntimeApi, TRequests>(
  ctx: SessionContext<TA, TRequests>,
  outcome: ConfigOutcome,
): Promise<void> {
  const action = AUTH_API.actions["rpc:Config.Own.Report"];
  await requestBuiltRpc<Record<string, never>, TA, TRequests>(
    ctx,
    "Config.Own.Report",
    {
      ...(outcome.revision.deployment === undefined
        ? {}
        : { revision: outcome.revision.deployment }),
      ...(outcome.revision.instance === undefined
        ? {}
        : { instanceRevision: outcome.revision.instance }),
      state: outcome.state,
      fields: [...outcome.fields],
      ...(outcome.reason === undefined ? {} : { reason: outcome.reason }),
    },
    {
      subject: action.subject,
      permission: actionPermission(AUTH_API.identity, action, "call"),
      input: action.input,
      output: action.output,
      callerCapabilities: [],
      errors: action.errors.map((error) => error.type),
      declaredErrorTypes: action.errors.map((error) => error.type),
      runtimeErrors: action.errors,
    },
  ).orThrow();
}

/** Retires this enrolled service instance via Auth. */
export async function requestRetireOwn<TA extends RuntimeApi, TRequests>(
  ctx: SessionContext<TA, TRequests>,
): Promise<void> {
  const action = AUTH_API.actions["rpc:ServiceInstances.RetireOwn"];
  await requestBuiltRpc<Record<string, never>, TA, TRequests>(
    ctx,
    "ServiceInstances.RetireOwn",
    {},
    {
      subject: action.subject,
      permission: actionPermission(AUTH_API.identity, action, "call"),
      input: action.input,
      output: action.output,
      callerCapabilities: [],
      errors: action.errors.map((error) => error.type),
      declaredErrorTypes: action.errors.map((error) => error.type),
      runtimeErrors: action.errors,
    },
  ).orThrow();
}

/** Reads the signed-in app's own settings from Auth. */
export async function requestAppConfig<TA extends RuntimeApi, TRequests>(
  ctx: SessionContext<TA, TRequests>,
): Promise<AuthAppConfigResponse> {
  const action = AUTH_API.actions["rpc:Config.App.Get"];
  return await requestBuiltRpc<AuthAppConfigResponse, TA, TRequests>(
    ctx,
    "Config.App.Get",
    {},
    {
      subject: action.subject,
      permission: actionPermission(AUTH_API.identity, action, "call"),
      input: action.input,
      output: action.output,
      callerCapabilities: [],
      errors: action.errors.map((error) => error.type),
      declaredErrorTypes: action.errors.map((error) => error.type),
      runtimeErrors: action.errors,
    },
  ).orThrow();
}
