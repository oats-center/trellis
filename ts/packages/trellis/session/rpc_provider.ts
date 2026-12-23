import {
  deadline,
  headers as natsHeaders,
  type Msg,
  type NatsConnection,
} from "@nats-io/nats-core";
import {
  AsyncResult,
  BaseError,
  err,
  isErr,
  type MaybeAsync,
  ok,
  Result,
} from "@oatscenter/result";
import type { VerifiedAuthority } from "../auth/authority.ts";
import { encodeSchema } from "../codec.ts";
import {
  TransportError,
  UnexpectedError,
  ValidationError,
} from "../errors/index.ts";
import {
  routeQueueGroup,
  type RuntimeApi,
} from "../participant_runtime/api.ts";
import {
  createNatsHeaderCarrier,
  extractTraceContext,
  recordCatalogDuration,
  recordCatalogUpDown,
  SpanStatusCode,
  startServerSpan,
  trellisRoute,
  withSpanAsync,
} from "../telemetry/mod.ts";
import type { TransportLease } from "../transport/generations.ts";
import type {
  RpcObservation,
  RpcRegistration,
  SessionContext,
} from "./context.ts";
import type { MethodsOf, RpcDescriptorOf } from "./contract_types.ts";
import type {
  HandlerFn,
  HandlerTrellis,
  MaybePromise,
  ProcessedRpcResponse,
  RpcHandlerContext,
} from "./facades.ts";
import {
  annotateHandlerBoundaryError,
  callerErrorData,
  logFailure,
  recordRuntimeError,
} from "./handler_errors.ts";
import {
  activeTraceId,
  causeMessage,
  ingressRetiredError,
  payloadByteLength,
  traceIdFromTraceparent,
} from "./helpers.ts";
import {
  type SessionCaller,
  verifyLocalAuthorization,
} from "./local_authorization.ts";
import type {
  GenerationIntakeInstall,
  ProviderGenerationAttachment,
  ProviderIngress,
} from "./types.ts";
import { outcomeForFailure, parseRuntimeSchema, safeJson } from "./wire.ts";

/** Mounts an RPC handler onto the session and confirms broker subscriptions. */
export async function mountRpc<TA extends RuntimeApi, TRequests>(
  ctx: SessionContext<TA, TRequests>,
  method: string,
  fn: (args: {
    input: unknown;
    context: RpcHandlerContext;
    client: HandlerTrellis<TA, TRequests>;
  }) => MaybePromise<Result<unknown, BaseError>>,
): Promise<void> {
  const methodName = method as MethodsOf<TA>;
  const rpcCtx = ctx.api["rpc"][methodName];
  if (!rpcCtx) {
    throw ctx.unknownApiError("RPC method", method.toString());
  }
  const task = handleRpc(
    ctx,
    methodName,
    fn as HandlerFn<TA, MethodsOf<TA>, TA, HandlerTrellis<TA, TRequests>>,
  );
  ctx.tasks.add(methodName, task);
  // On generations the task is just the broker acknowledgement; on a fixed
  // connection it is the long-running intake and must not be awaited. A
  // subscription the broker never confirmed may have no responder, so that
  // failure rejects the mount.
  if (ctx.adaptiveTransport) {
    const mounted = await task;
    if (isErr(mounted)) throw mounted.error;
  }
}

/** Registers an RPC handler and installs its NATS queue subscription(s). */
export function handleRpc<TA extends RuntimeApi, TRequests>(
  ctx: SessionContext<TA, TRequests>,
  method: MethodsOf<TA>,
  fn: HandlerFn<TA, MethodsOf<TA>, TA, HandlerTrellis<TA, TRequests>>,
  subjectData: Record<string, unknown> = {},
): AsyncResult<void, ValidationError | UnexpectedError> {
  // Get API details
  const rpcCtx = ctx.api["rpc"][method] as RpcDescriptorOf<TA, MethodsOf<TA>>;

  const subject = ctx.template(rpcCtx.subject, subjectData, true).take();
  if (isErr(subject)) {
    return AsyncResult.lift(subject);
  }

  const handlerTrellis = ctx.createHandlerTrellis();

  ctx.log.info(
    { method: String(method) },
    `Mounting ${method.toString()} RPC handler`,
  );
  const registration: RpcRegistration<TA, TRequests> = {
    method,
    ctx: rpcCtx,
    subject,
    fn,
    handlerTrellis,
  };
  ctx.rpcRegistrations.set(method, registration);

  if (ctx.adaptiveTransport) {
    // Logical provider core: the handler is registered once and every
    // admitted generation gets its own queue-grouped ingress subscription,
    // so overlapping generations deliver each request exactly once.
    const flushed: Promise<void>[] = [];
    for (const ingress of ctx.providerIngress.values()) {
      if (ingress.retired) continue;
      ingress.retireFns.push(installRpcIngress(ctx, ingress, registration));
      flushed.push(ingress.nc.flush());
    }
    // Registration is usable only once the broker has acknowledged SUB.
    return AsyncResult.try(async () => {
      await Promise.all(flushed);
    });
  }

  const sub = ctx.nats().subscribe(subject, {
    queue: routeQueueGroup(subject),
  });
  return runRpcIntake(ctx, sub, registration);
}

/** Registers a framework-owned per-generation intake installer. */
export async function declareGenerationIntake<TA extends RuntimeApi, TRequests>(
  ctx: SessionContext<TA, TRequests>,
  id: string,
  install: GenerationIntakeInstall,
): Promise<void> {
  ctx.generationIntakes.set(id, install);
  if (!ctx.adaptiveTransport) return;
  for (const ingress of ctx.providerIngress.values()) {
    if (ingress.retired) continue;
    const installed = await install({
      id: ingress.id,
      nc: ingress.nc,
      contextDigest: ingress.contextDigest,
      retainAuthority: ingress.retainAuthority,
      lease: ingress.lease,
    });
    ingress.retireFns.push({
      intakeId: id,
      drain: installed.drain,
      done: installed.done,
    });
    ingress.disposeFns.push({ intakeId: id, dispose: installed.dispose });
    // Registration is usable only once the broker has acknowledged SUB.
    await ingress.nc.flush();
  }
}

/** Retracts one framework intake registration and stops its installed intake. */
export async function retractFrameworkIntake<TA extends RuntimeApi, TRequests>(
  ctx: SessionContext<TA, TRequests>,
  id: string,
): Promise<void> {
  ctx.generationIntakes.delete(id);
  if (!ctx.adaptiveTransport) return;
  const pending: Promise<void>[] = [];
  for (const ingress of ctx.providerIngress.values()) {
    const retired = ingress.retireFns.filter((entry) => entry.intakeId === id);
    if (retired.length > 0) {
      ingress.retireFns = ingress.retireFns.filter(
        (entry) => entry.intakeId !== id,
      );
      for (const entry of retired) {
        pending.push(
          (async () => {
            await entry.drain();
            await entry.done;
          })(),
        );
      }
    }
    const disposed = ingress.disposeFns.filter(
      (entry) => entry.intakeId === id,
    );
    if (disposed.length > 0) {
      ingress.disposeFns = ingress.disposeFns.filter(
        (entry) => entry.intakeId !== id,
      );
      for (const entry of disposed) {
        // Invoke inside an async wrapper so a synchronous throw in `dispose`
        // is a rejection for this entry, not an abort of the whole retraction.
        pending.push(
          (async () => await entry.dispose())().catch(() => undefined),
        );
      }
    }
  }
  await Promise.allSettled(pending);
}

/** Installs (or reinstalls) provider ingress for one admitted generation. */
export async function installProviderIngress<TA extends RuntimeApi, TRequests>(
  ctx: SessionContext<TA, TRequests>,
  target: {
    id: number;
    nc: NatsConnection;
    contextDigest: string;
    retainAuthority?: () => VerifiedAuthority;
    lease?: () => TransportLease;
    registerDisposal?: (handle: ProviderGenerationAttachment) => boolean;
  },
): Promise<ProviderGenerationAttachment> {
  const existing = ctx.providerIngress.get(target.id);
  if (existing && !existing.retired) {
    return attachmentFor(ctx, target.id);
  }
  const ingress: ProviderIngress = existing ?? {
    id: target.id,
    nc: target.nc,
    contextDigest: target.contextDigest,
    lease: target.lease,
    retireFns: [],
    disposeFns: [],
  };
  ctx.providerIngress.set(target.id, ingress);
  if (!existing) {
    // First installation only: register the concrete scope now, before any
    // await, so the retained ingress is always owned and disposable even if a
    // later install step fails partway. A false result means the generation is
    // already retired and the manager has taken over this scope's cleanup.
    const accepted = target.registerDisposal?.(attachmentFor(ctx, target.id));
    if (accepted === false) {
      ingress.retireFns = [];
      ingress.disposeFns = [];
      throw ingressRetiredError(target.id);
    }
  }
  // Reactivation of a drained survivor: reinstall only generic intake
  // (RPC serve + framework intake) before the first await so a partial
  // install is always discoverable and disposable. Live/control/session
  // owners registered outside generic intake are preserved.
  const reinstateGeneric = existing?.retired === true;
  // Reactivation must never resurrect a scope whose disposal has begun; the
  // manager only asks for reactivation of a non-disposing survivor, and this
  // guards the reset from being reached any other way. The manager's
  // `#disposing` boundary is the authority for irreversibility.
  if (existing?.disposing) {
    throw ingressRetiredError(target.id);
  }
  let liveEntries: ProviderIngress["retireFns"] = [];
  if (reinstateGeneric) {
    liveEntries = ingress.retireFns.filter((entry) => entry.owner === "live");
    ingress.retireFns = ingress.retireFns.filter(
      (entry) => entry.owner !== "rpc" && entry.intakeId === undefined,
    );
    // Replacing generic intake does not release its accepted work. Keep every
    // previous framework disposal owner until this physical generation ends,
    // so forced loss also reaches attempts retained by a replaced intake.
  } else {
    ingress.retireFns = [];
    ingress.disposeFns = [];
  }
  ingress.nc = target.nc;
  ingress.contextDigest = target.contextDigest;
  ingress.retainAuthority = target.retainAuthority;
  ingress.lease = target.lease;
  ingress.retired = false;
  ingress.intakeStopped = undefined;
  ingress.disposing = undefined;
  ingress.intakeLease = target.lease?.();
  // Fence for resources created across an install await: the owner scope may
  // have been force-retired while a subscription/consumer was being set up.
  // Identity alone is not enough — `disposeProviderIngress` flags `disposing`
  // and snapshots `disposeFns` before it deletes the map entry, so a pending
  // installer that resolves in that window would push a new owner after the
  // snapshot and have it wiped without cleanup. Retired or disposing scopes
  // therefore reject further installation too.
  const stillOwned = (): boolean =>
    ctx.providerIngress.get(ingress.id) === ingress &&
    !ingress.retired &&
    !ingress.disposing;
  try {
    // Reinstall the live providers' generic open intake on the same provider
    // first, under the same owned rollback: their control subscription,
    // retained authority, and accepted sessions are preserved, not duplicated,
    // and a partial reopen is retired like any other partial generic install.
    for (const entry of liveEntries) {
      if (!entry.reopen) continue;
      const reopened = await entry.reopen();
      entry.drain = reopened.drain;
      entry.done = reopened.done;
      if (!stillOwned()) {
        await releaseDetached(ctx, entry.drain);
        throw ingressRetiredError(target.id);
      }
    }
    for (const registration of ctx.rpcRegistrations.values()) {
      ingress.retireFns.push(installRpcIngress(ctx, ingress, registration));
    }
    let subscriptionsFlushed = false;
    if (!reinstateGeneric) {
      for (const registration of ctx.liveRegistrations.values()) {
        // The open intake and the provider's disposal are recorded when it
        // subscribes, before the install's broker flush, so a stop that
        // begins during the flush retires the intake at once and ends the
        // sessions it took as `local_shutdown`.
        let entry: ProviderIngress["retireFns"][number] | undefined;
        const installed = await registration.install({
          id: ingress.id,
          nc: ingress.nc,
          contextDigest: ingress.contextDigest,
          retainAuthority: ingress.retainAuthority,
          lease: ingress.lease,
          registerIntake: (intake) =>
            (entry = recordLiveIntake(ingress, intake)),
        });
        if (!stillOwned()) {
          // A retired generation already holds the provider's disposal,
          // recorded with its intake, and releases the control/authority
          // scope once its sessions end. Once disposal has begun, release
          // the open subscription and that scope here, or the subscription
          // would keep accepting sessions on a disposed generation.
          if (
            ctx.providerIngress.get(ingress.id) !== ingress ||
            ingress.disposing
          ) {
            await releaseDetached(ctx, installed.drain, installed.dispose);
          }
          throw ingressRetiredError(target.id);
        }
        if (entry) entry.reopen = installed.reopen;
        // The Live installer waits for a PONG on this same connection.
        // That also covers every RPC subscription queued before it.
        subscriptionsFlushed = true;
      }
    }
    for (const [intakeId, intake] of ctx.generationIntakes) {
      subscriptionsFlushed = false;
      const installed = await intake({
        id: ingress.id,
        nc: ingress.nc,
        contextDigest: ingress.contextDigest,
        retainAuthority: ingress.retainAuthority,
        lease: ingress.lease,
      });
      if (!stillOwned()) {
        await releaseDetached(ctx, installed.dispose);
        throw ingressRetiredError(target.id);
      }
      ingress.retireFns.push({
        intakeId,
        drain: installed.drain,
        done: installed.done,
      });
      ingress.disposeFns.push({
        intakeId,
        dispose: installed.dispose,
      });
    }
    // Keep the broker barrier for survivor reactivation, RPC-only
    // generations and any intake installed after the last Live route.
    if (!subscriptionsFlushed) await target.nc.flush();
  } catch (cause) {
    // Retain the partially installed attachment: registered intake may have
    // accepted work. Stop new deliveries and keep it discoverable so the
    // owner's retire/dispose settles what was accepted instead of detaching
    // it. The candidate is still reported as failed.
    retireIngress(ingress);
    throw cause;
  }
  return attachmentFor(ctx, target.id);
}

/** Builds a generation attachment handle backed by `providerIngress`. */
export function attachmentFor<TA extends RuntimeApi, TRequests>(
  ctx: SessionContext<TA, TRequests>,
  id: number,
): ProviderGenerationAttachment {
  const ingresses = ctx.providerIngress;
  return {
    retireIntake: () => ctx.retireProviderIngress(id),
    get intakeStopped() {
      return ingresses.get(id)?.intakeStopped ?? Promise.resolve();
    },
    dispose: () => ctx.disposeProviderIngress(id),
  };
}

/**
 * Record a Live open intake and its provider's disposal on its generation,
 * so a stop's sweep ends the sessions it accepts before its install
 * finishes. An intake that subscribes after the generation was retired or
 * began disposal is retired at once, and the generation's intake-stopped
 * promise waits for it too.
 */
export function recordLiveIntake(
  ingress: ProviderIngress,
  intake: {
    drain: () => Promise<void>;
    done: Promise<void>;
    dispose: () => Promise<void>;
  },
): ProviderIngress["retireFns"][number] {
  const entry = {
    owner: "live" as const,
    drain: intake.drain,
    done: intake.done,
  };
  ingress.retireFns.push(entry);
  ingress.disposeFns.push({ owner: "live", dispose: intake.dispose });
  if (ingress.retired || ingress.disposing) {
    const drained = intake.drain().then(() => intake.done);
    ingress.intakeStopped = Promise.allSettled([
      ingress.intakeStopped,
      drained,
    ]).then(() => undefined);
  }
  return entry;
}

/** Stop new intake and record when every outstanding intake loop settles. */
export function retireIngress(ingress: ProviderIngress): void {
  if (ingress.retired) return;
  ingress.retired = true;
  // Capture this retirement's own scope: a later reactivation installs a new
  // intake lease and loop set, and this retirement must release exactly the
  // lease and loops it retired, never the reinstalled pin.
  const retiredLease = ingress.intakeLease;
  const done = ingress.retireFns.map(async (entry) => {
    await entry.drain();
    return await entry.done;
  });
  ingress.intakeStopped = Promise.allSettled(done).then(() => {
    retiredLease?.release();
    if (ingress.intakeLease === retiredLease) ingress.intakeLease = undefined;
  });
}

/** Stops new provider intake on one generation. */
export function retireProviderIngress<TA extends RuntimeApi, TRequests>(
  ctx: SessionContext<TA, TRequests>,
  id: number,
): void {
  const ingress = ctx.providerIngress.get(id);
  if (!ingress) return;
  retireIngress(ingress);
}

/** Releases one generation's provider resources. */
export async function disposeProviderIngress<TA extends RuntimeApi, TRequests>(
  ctx: SessionContext<TA, TRequests>,
  id: number,
): Promise<void> {
  const ingress = ctx.providerIngress.get(id);
  if (!ingress) return;
  if (ingress.disposing) {
    await ingress.disposing;
    return;
  }
  ingress.disposing = (async () => {
    // Release the ingress-lifetime pin and run coherent per-generation
    // disposal. The graceful caller has already awaited intake; a forced path
    // invokes disposal without blocking on accepted work.
    const disposingLease = ingress.intakeLease;
    disposingLease?.release();
    if (ingress.intakeLease === disposingLease) {
      ingress.intakeLease = undefined;
    }
    await Promise.allSettled(
      ingress.disposeFns.map(async (entry) => await entry.dispose()),
    );
    ingress.disposeFns.length = 0;
    ctx.providerIngress.delete(id);
  })();
  await ingress.disposing;
}

/**
 * Release resources an owner created across an install await after its scope
 * was force-retired. Every cleanup is attempted even if another fails, and
 * failures are reported, never silently dropped.
 */
async function releaseDetached<TA extends RuntimeApi, TRequests>(
  ctx: SessionContext<TA, TRequests>,
  ...cleanups: Array<() => Promise<void> | void>
): Promise<void> {
  const results = await Promise.allSettled(
    cleanups.map(async (cleanup) => await cleanup()),
  );
  for (const result of results) {
    if (result.status === "rejected") {
      ctx.log.warn(
        { error: result.reason },
        "detached provider intake cleanup failed",
      );
    }
  }
}

function installRpcIngress<TA extends RuntimeApi, TRequests>(
  ctx: SessionContext<TA, TRequests>,
  ingress: ProviderIngress,
  registration: RpcRegistration<TA, TRequests>,
): ProviderIngress["retireFns"][number] {
  const sub = ingress.nc.subscribe(registration.subject, {
    queue: routeQueueGroup(registration.subject),
  });
  const completion = Promise.withResolvers<void>();
  const intake = runRpcIntake(ctx, sub, registration, ingress.lease);
  ctx.tasks.add(
    // Unique per install so a survivor reactivation can reinstall its RPC
    // intake without colliding with the drained install's retained task.
    `rpc:${ingress.id}:${registration.method}:${ctx.nextRpcTaskSeq()}`,
    intake,
  );
  // `done` resolves when the intake loop itself finishes consuming buffered
  // messages, independent of when `drain()` protocol-flushes.
  intake.then(
    () => completion.resolve(),
    () => completion.resolve(),
  );
  return {
    owner: "rpc",
    drain: async () => {
      try {
        // Bound the broker flush, never the handler already holding a lease.
        await deadline(sub.drain(), 2_000);
      } catch (error) {
        if (sub.isClosed()) return;
        sub.unsubscribe();
        ctx.log.warn(
          { error, method: registration.method, generation: ingress.id },
          "RPC drain failed, unsubscribed from the retiring transport",
        );
      }
    },
    done: completion.promise,
  };
}

function runRpcIntake<TA extends RuntimeApi, TRequests>(
  ctx: SessionContext<TA, TRequests>,
  sub: ReturnType<NatsConnection["subscribe"]>,
  registration: RpcRegistration<TA, TRequests>,
  /** Pin the generation that accepted this callback through its reply. */
  leaseFactory?: () => TransportLease,
): AsyncResult<void, ValidationError | UnexpectedError> {
  const { method, ctx: rpcCtx, fn, handlerTrellis } = registration;
  return AsyncResult.try(async () => {
    for await (const msg of sub) {
      let lease: TransportLease | undefined;
      if (leaseFactory) {
        try {
          lease = leaseFactory();
        } catch (error) {
          // A lost generation must leave the queue group immediately.
          sub.unsubscribe();
          ctx.log.warn(
            { error, method },
            "Stopped RPC intake on a lost transport",
          );
          break;
        }
      }
      try {
        const observed: RpcObservation = {};
        const resultPromise = await processRpcMessage(
          ctx,
          method,
          rpcCtx,
          msg,
          fn,
          handlerTrellis,
          observed,
        );
        const result = resultPromise.take();

        if (isErr(result)) {
          await respondWithError(ctx, msg, result.error, {
            method: String(method),
            ...observed,
          });
          continue;
        }

        const sent = await ctx.respondWithPayload(
          msg,
          result.payload,
          undefined,
          {
            method: String(method),
            responseKind: "success",
          },
        );
        if (sent.isErr()) {
          const responseBytes = payloadByteLength(result.payload);
          const message = causeMessage(sent.error.cause);
          await respondWithError(
            ctx,
            msg,
            new TransportError({
              code: "trellis.rpc.response_send_failed",
              message: message.includes("max_payload")
                ? "Trellis RPC response exceeded NATS max_payload."
                : "Trellis could not send the RPC response.",
              hint: "Reduce the requested page size or use a narrower RPC that does not include large detail payloads.",
              cause: sent.error.cause,
              context: {
                method: String(method),
                subject: msg.subject,
                responseBytes,
                causeMessage: message,
              },
            }),
            { method: String(method), responseBytes },
          );
          continue;
        }

        if (result.afterReply.length > 0) {
          for (const task of result.afterReply) {
            try {
              await task();
            } catch (error) {
              ctx.log.error(
                { method: String(method), error },
                "RPC after-reply task failed",
              );
            }
          }
        }
      } finally {
        lease?.release();
      }
    }
  });
}

async function processRpcMessage<TA extends RuntimeApi, TRequests>(
  ctx: SessionContext<TA, TRequests>,
  method: MethodsOf<TA>,
  rpcCtx: RpcDescriptorOf<TA, MethodsOf<TA>>,
  msg: Msg,
  fn: HandlerFn<TA, MethodsOf<TA>, TA, HandlerTrellis<TA, TRequests>>,
  handlerTrellis: HandlerTrellis<TA, TRequests>,
  observed: RpcObservation,
): Promise<Result<ProcessedRpcResponse, BaseError>> {
  ctx.log.debug(
    { method: String(method), subject: msg.subject },
    "Processing RPC message",
  );

  // Extract trace context from incoming NATS headers
  const parentContext = extractTraceContext(
    createNatsHeaderCarrier({
      get: (k: string) => msg.headers?.get(k) ?? undefined,
      set: () => {}, // Server doesn't need to set headers on incoming messages
    }),
  );

  // Start a server span for this RPC handler
  const serverRoute = trellisRoute("rpc", method);
  const span = startServerSpan(serverRoute, parentContext, rpcCtx.permission);
  const incomingTraceId = traceIdFromTraceparent(
    msg.headers?.get("traceparent"),
  );
  observed.traceId = activeTraceId(span) ?? incomingTraceId;

  if (span.isRecording()) observed.spanId = span.spanContext().spanId;
  const serverStartedAt = performance.now();
  recordCatalogUpDown("trellis.rpc.server.inflight", 1, {
    "trellis.route": serverRoute,
  });
  const finishServerObservation = (
    outcome:
      | "ok"
      | "declared_error"
      | "invalid"
      | "denied"
      | "rate_limited"
      | "timeout"
      | "unavailable"
      | "cancelled"
      | "error",
  ): void => {
    span.setAttribute("trellis.outcome", outcome);
    recordCatalogUpDown("trellis.rpc.server.inflight", -1, {
      "trellis.route": serverRoute,
    });
    recordCatalogDuration(
      "trellis.rpc.server.duration",
      performance.now() - serverStartedAt,
      { "trellis.route": serverRoute, "trellis.outcome": outcome },
    );
  };

  // Execute the handler within the span's context
  return withSpanAsync(span, async () => {
    const afterReply: (() => MaybePromise<void>)[] = [];
    const execute = async (): Promise<
      Result<ProcessedRpcResponse, BaseError>
    > => {
      let caller: SessionCaller;
      let callerInboxPrefix = "_INBOX";
      const handlerRequestIdFromHeader = msg.headers?.get("request-id") ?? "";
      if (
        handlerRequestIdFromHeader &&
        handlerRequestIdFromHeader.length <= 128
      )
        span.setAttribute("trellis.request.id", handlerRequestIdFromHeader);
      const handlerTraceIdFromHeader = traceIdFromTraceparent(
        msg.headers?.get("traceparent"),
      );

      const authRequired = rpcCtx.authRequired ?? true;
      if (!authRequired) {
        caller = {
          type: "internal",
          capabilities: [],
        };
      } else {
        const auth = await verifyLocalAuthorization({
          kind: "request",
          cache: ctx.auth.authorityOwner,
          message: msg,
          permission: rpcCtx.permission,
          requiredCapabilities: rpcCtx.callerCapabilities,
        });
        const authValue = auth.take();
        if (isErr(authValue)) {
          span.setStatus({
            code: SpanStatusCode.ERROR,
            message: authValue.error.message,
          });
          recordRuntimeError(authValue.error, {
            surface: "rpc",
            direction: "server",
            operation: String(method),
            phase: "auth",
          });
          return err(authValue.error);
        }
        caller = authValue;
        observed.caller = {
          principal: authValue.principalId,
          session: authValue.authorizationSessionId,
        };
        callerInboxPrefix = authValue.inboxPrefix;
        await ctx.rememberVerifiedRequest(msg, authValue, rpcCtx.permission);
      }

      const jsonData = safeJson(msg).take();
      if (isErr(jsonData)) {
        ctx.log.warn(
          { method, error: jsonData.error.message },
          "Failed to parse JSON",
        );
        span.setStatus({
          code: SpanStatusCode.ERROR,
          message: "Failed to parse JSON",
        });
        recordRuntimeError(jsonData.error, {
          surface: "rpc",
          direction: "server",
          operation: String(method),
          phase: "parse",
        });
        return jsonData;
      }
      const parsedInput = parseRuntimeSchema(rpcCtx.input, jsonData).take();
      if (isErr(parsedInput)) {
        span.setStatus({
          code: SpanStatusCode.ERROR,
          message: "Input validation failed",
        });
        recordRuntimeError(parsedInput.error, {
          surface: "rpc",
          direction: "server",
          operation: String(method),
          phase: "input_validation",
        });
        return parsedInput;
      }

      span.setAttribute("auth.caller.type", caller.type);
      if (caller.type === "verified") {
        span.setAttribute("auth.principal.kind", caller.principalKind);
        span.setAttribute("auth.principal.id", caller.principalId);
        span.setAttribute("auth.runtime.id", caller.runtimeId);
        span.setAttribute(
          "auth.authorization_session.id",
          caller.authorizationSessionId,
        );
        if (caller.loginSessionId) {
          span.setAttribute("auth.login_session.id", caller.loginSessionId);
        }
        if (
          caller.binding.kind === "service" ||
          caller.binding.kind === "device"
        ) {
          span.setAttribute(
            "auth.participant.id",
            caller.binding.participantId,
          );
          span.setAttribute("auth.deployment.id", caller.binding.deploymentId);
          span.setAttribute("auth.instance.id", caller.binding.instanceId);
        }
      }

      const invokeHandler = fn as (args: {
        input: unknown;
        context: RpcHandlerContext;
        client: HandlerTrellis<TA, TRequests>;
      }) => MaybeAsync<unknown, BaseError>;
      const handlerResultWrapped = await AsyncResult.try(
        async () =>
          await Promise.resolve(
            invokeHandler({
              input: parsedInput,
              context: {
                caller,
                sessionKey:
                  caller.type === "verified" ? caller.sessionPublicKey : "",
                inboxPrefix: callerInboxPrefix,
                permission: rpcCtx.permission,
                requiredCapabilities: rpcCtx.callerCapabilities,
                requestId: handlerRequestIdFromHeader || undefined,
                traceId: handlerTraceIdFromHeader || undefined,
                afterReply: (task) => afterReply.push(task),
              },
              client: handlerTrellis,
            }),
          ),
      );

      if (handlerResultWrapped.isErr()) {
        const error = annotateHandlerBoundaryError(handlerResultWrapped.error, {
          method: String(method),
          requestId: msg.headers?.get("request-id"),
          service: ctx.name,
          contractId: ctx.contractId,
          contractDigest: ctx.contractDigest,
          traceId: activeTraceId(span) ?? incomingTraceId,
        });
        // The reply path logs this failure once, under its error ID.
        span.setStatus({
          code: SpanStatusCode.ERROR,
          message: "handler failed",
        });
        recordRuntimeError(error, {
          surface: "rpc",
          direction: "server",
          operation: String(method),
          phase: "handler_throw",
        });
        return err(error);
      }

      const handlerResult = handlerResultWrapped.take() as {
        take: () => unknown;
      };
      const handlerOutcome = handlerResult.take();
      if (isErr(handlerOutcome)) {
        const error = annotateHandlerBoundaryError(handlerOutcome.error, {
          method: String(method),
          requestId: msg.headers?.get("request-id"),
          service: ctx.name,
          contractId: ctx.contractId,
          contractDigest: ctx.contractDigest,
          traceId: activeTraceId(span) ?? incomingTraceId,
        });
        // The reply path logs this failure once, under its error ID.
        span.setStatus({
          code: SpanStatusCode.ERROR,
          message: "handler error",
        });
        recordRuntimeError(error, {
          surface: "rpc",
          direction: "server",
          operation: String(method),
          phase: "handler_result",
        });
        return err(error);
      }

      const encoded = encodeSchema(rpcCtx.output, handlerOutcome).take();
      if (isErr(encoded)) {
        span.setStatus({
          code: SpanStatusCode.ERROR,
          message: "Output encoding failed",
        });
        recordRuntimeError(encoded.error, {
          surface: "rpc",
          direction: "server",
          operation: String(method),
          phase: "output_encoding",
        });
        return encoded;
      }

      span.setStatus({ code: SpanStatusCode.OK });
      return ok({ payload: encoded, afterReply });
    };

    let outcome: ReturnType<typeof outcomeForFailure> | "ok" = "error";
    try {
      const result = await execute();
      if (isErr(result)) {
        result.error.withTraceId(activeTraceId(span) ?? incomingTraceId);
        outcome = outcomeForFailure(result.error);
      } else {
        outcome = "ok";
      }
      return result;
    } catch (error) {
      span.setStatus({ code: SpanStatusCode.ERROR });
      throw error;
    } finally {
      finishServerObservation(outcome);
      span.end();
    }
  });
}

/** Logs and publishes a signed error reply for a previously verified request. */
export async function respondWithError<TA extends RuntimeApi, TRequests>(
  ctx: SessionContext<TA, TRequests>,
  msg: Msg,
  error: Error | BaseError,
  context: { method?: string; responseBytes?: number } & RpcObservation = {},
): Promise<void> {
  // One error ID, in the reply and in the one log line for this failure.
  const requestId = msg.headers?.get("request-id") || undefined;
  const traceId =
    context.traceId ?? traceIdFromTraceparent(msg.headers?.get("traceparent"));
  const trellisError = annotateHandlerBoundaryError(error, {
    ...(context.method === undefined ? {} : { method: context.method }),
    requestId,
    service: ctx.name,
    contractId: ctx.contractId,
    contractDigest: ctx.contractDigest,
    traceId,
  });
  const route =
    context.method ??
    (typeof trellisError.getContext().live === "string"
      ? (trellisError.getContext().live as string)
      : undefined);
  logFailure(ctx.log, trellisError, {
    ...(route === undefined ? {} : { route }),
    ...(requestId === undefined ? {} : { requestId }),
    ...(traceId === undefined ? {} : { traceId }),
    service: ctx.name,
    ...(context.caller === undefined ? {} : { caller: context.caller }),
    ...(context.spanId === undefined ? {} : { spanId: context.spanId }),
    ...(context.responseBytes === undefined
      ? {}
      : { extra: { response_bytes: context.responseBytes } }),
  });

  const errorData = callerErrorData(trellisError);
  const hdrs = natsHeaders();
  hdrs.set("status", "error");

  const serialized = Result.try(() => JSON.stringify(errorData));
  if (serialized.isErr()) {
    ctx.log.error(
      { error: serialized.error },
      "Failed to serialize error response",
    );
    await ctx.respondWithPayload(
      msg,
      '{"type":"UnexpectedError","message":"Failed to serialize error"}',
      { headers: hdrs },
      { method: context.method, responseKind: "error" },
    );
    return;
  }
  await ctx.respondWithPayload(
    msg,
    serialized.take() as string,
    { headers: hdrs },
    { method: context.method, responseKind: "error" },
  );
}
