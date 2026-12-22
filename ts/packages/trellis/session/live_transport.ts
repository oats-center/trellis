import type { Msg, NatsConnection } from "@nats-io/nats-core";
import {
  AsyncResult,
  BaseError,
  err,
  isErr,
  ok,
  Result,
} from "@oatscenter/result";
import type { VerifiedAuthority } from "../auth/authority.ts";
import type { JsonValue } from "../codec.ts";
import {
  TransportError,
  UnexpectedError,
  type SchemaValidationError,
  type ValidationError,
} from "../errors/index.ts";
import { LiveAuthorityGuard } from "../live/authority.ts";
import { openLive, openLiveOperationWatch } from "../live/client_open.ts";
import { LiveProvider, parseLiveOpen } from "../live/provider.ts";
import type { LiveSubscription } from "../live/subscription.ts";
import { LiveStreamError } from "../live/types.ts";
import type { LiveDesc } from "../participant.ts";
import {
  type PermissionAtom as DescriptorPermissionAtom,
  routeQueueGroup,
  type RuntimeApi,
} from "../participant_runtime/api.ts";
import type { TransportLease } from "../transport/generations.ts";
import type { SessionContext } from "./context.ts";
import {
  annotateHandlerBoundaryError,
  isResultLike,
  logFailure,
  recordRuntimeError,
} from "./handler_errors.ts";
import { traceIdFromTraceparent } from "./helpers.ts";
import {
  type LocalAuthorizationRequestMessage,
  type SessionCaller,
  toCatalogAction,
  verifyLocalAuthorization,
} from "./local_authorization.ts";
import type {
  LiveHandlerContext,
  LiveSubscribeOpts,
  ProviderIngress,
} from "./types.ts";
import {
  callerOwnsReply,
  createTransportError,
  encodeRuntimeSchema,
  MAX_PENDING_OPENINGS,
  parseRuntimeSchema,
} from "./wire.ts";

/** Authenticates an incoming Live open or control request. */
export async function authenticateLiveRequest<TA extends RuntimeApi, TRequests>(
  ctx: SessionContext<TA, TRequests>,
  args: {
    msg: LocalAuthorizationRequestMessage;
    permission: DescriptorPermissionAtom | undefined;
    requiredCapabilities: readonly string[];
  },
): Promise<Result<SessionCaller, BaseError>> {
  return await verifyLocalAuthorization({
    kind: "request",
    cache: ctx.auth.authorityOwner,
    message: args.msg,
    permission: args.permission,
    requiredCapabilities: args.requiredCapabilities,
  });
}

/** Subscribes to a Live observation as a client. */
export function subscribeLive<
  TInput,
  TEvent,
  TA extends RuntimeApi = RuntimeApi,
  TRequests = unknown,
>(
  ctx: SessionContext<TA, TRequests>,
  live: string,
  descriptor: LiveDesc,
  input: TInput,
  opts?: LiveSubscribeOpts,
): AsyncResult<LiveSubscription<TEvent>, BaseError> {
  let transport: { nc: NatsConnection; release(): void } | undefined;
  let subscription: LiveSubscription<TEvent> | undefined;
  const closeOnNats = () => {
    subscription?.close();
    ctx.liveClosers.delete(closeOnNats);
  };
  return AsyncResult.from(
    (async (): Promise<Result<LiveSubscription<TEvent>, BaseError>> => {
      const payload = encodeRuntimeSchema(descriptor.input, input).take();
      if (isErr(payload)) {
        recordRuntimeError(payload.error, {
          surface: "live",
          direction: "client",
          operation: live,
          phase: "request_encoding",
        });
        return payload;
      }
      const subject = ctx
        .template(descriptor.subject, input as Record<string, unknown>)
        .take();
      if (isErr(subject)) {
        recordRuntimeError(subject.error, {
          surface: "live",
          direction: "client",
          operation: live,
          phase: "request_template",
        });
        return subject;
      }
      if (opts?.signal?.aborted) {
        const error = createTransportError({
          code: "trellis.live.subscribe_aborted",
          message:
            "The live subscription was aborted before Trellis acknowledged it.",
          hint: "Retry the subscription if the live observation is still needed.",
          context: { live, subject },
        });
        return err(error);
      }
      const abort = () => {
        const current = subscription;
        current?.fence();
        if (current)
          void current
            .close()
            .take()
            .catch(() => undefined);
      };
      try {
        const cache = ctx.auth.authorityOwner;
        if (!cache) {
          throw new LiveStreamError(
            "authorization_unavailable",
            "provider authorization cache is required for live observations",
          );
        }
        // Cancellation is live before the first awaited open allocation.
        // Fencing is synchronous and local; the bounded close exchange that
        // follows is what tells the provider to abort its own handler, so a
        // consumer abort must not leave the provider waiting out peer
        // inactivity.
        opts?.signal?.addEventListener("abort", abort, { once: true });
        if (opts?.signal?.aborted) {
          throw new LiveStreamError("cancelled", "live open was aborted");
        }
        const acquired = (
          await ctx.acquireRequestTransport({
            method: live,
            subject,
            deadlineMs: Date.now() + ctx.timeout,
            signal: opts?.signal,
          })
        ).take();
        if (isErr(acquired)) {
          opts?.signal?.removeEventListener("abort", abort);
          recordRuntimeError(acquired.error, {
            surface: "live",
            direction: "client",
            operation: live,
            phase: "handshake",
          });
          return acquired;
        }
        transport = acquired;
        if (opts?.signal?.aborted) {
          throw new LiveStreamError("cancelled", "live open was aborted");
        }
        subscription = await openLive(
          {
            nats: transport.nc,
            inboxPrefix: ctx.inboxPrefix,
            timeoutMs: ctx.timeout,
            sessionKey: ctx.auth.sessionKey,
            live: ctx.connection.live,
            sign: ctx.auth.signLiveData ?? ctx.auth.sign,
            createRequestProof: (s, p, r) =>
              ctx.createRequestProof(s, p, r, descriptor.permission),
            authority: {
              cache,
              apiId: `${descriptor.permission.apiId}@${descriptor.permission.apiVersion}`,
              action: toCatalogAction(descriptor.permission),
              localContextDigest: ctx.contextDigest(),
            },
            decodeEvent: (value) => {
              const parsed = parseRuntimeSchema(
                descriptor.event,
                value as JsonValue,
              ).take();
              if (isErr(parsed)) throw parsed.error;
              return parsed as TEvent;
            },
          },
          subject,
          payload,
          descriptor.delivery,
        );
        // The abort listener was installed before the open; a signal that
        // fired during it is observed here. The bounded close exchange tells
        // the provider to abort its handler instead of waiting out peer
        // inactivity for a session the caller never received.
        if (opts?.signal?.aborted) {
          subscription.fence();
          void subscription
            .close()
            .take()
            .catch(() => undefined);
          throw new LiveStreamError("cancelled", "live open was aborted");
        }
        ctx.liveClosers.add(closeOnNats);
        // The endpoint's own telemetry owner records the Live metrics
        // projection from the same local state; no second accounting here.
        void subscription.closed.then(() => {
          transport?.release();
          opts?.signal?.removeEventListener("abort", abort);
          ctx.liveClosers.delete(closeOnNats);
        });
        return ok(subscription!);
      } catch (cause) {
        opts?.signal?.removeEventListener("abort", abort);
        if (subscription) {
          void subscription.closed.then(() => transport?.release());
        } else {
          transport?.release();
        }
        const error =
          cause instanceof TransportError
            ? cause
            : cause instanceof LiveStreamError
              ? createTransportError({
                  code: `trellis.live.${cause.code}`,
                  message: cause.message,
                  hint: "Retry the subscription. If it keeps failing, check Trellis runtime health.",
                  cause,
                  context: { live, subject },
                })
              : createTransportError({
                  code: "trellis.live.subscribe_failed",
                  message:
                    "Trellis could not subscribe to the live observation.",
                  hint: "Retry the subscription. If it keeps failing, check Trellis runtime health.",
                  cause,
                  context: { live, subject },
                });
        recordRuntimeError(error, {
          surface: "live",
          direction: "client",
          operation: live,
          phase: "handshake",
        });
        return err(error);
      }
    })(),
  );
}

/** Registers a Live provider handler across fixed or generation-aware transports. */
export async function handleLive<
  TInput,
  TEvent,
  TA extends RuntimeApi = RuntimeApi,
  TRequests = unknown,
>(
  ctx: SessionContext<TA, TRequests>,
  live: string,
  descriptor: LiveDesc,
  handler: (
    context: LiveHandlerContext<TInput, TEvent>,
  ) => unknown | Promise<unknown>,
): Promise<void> {
  const subject = ctx.template(descriptor.subject, {}, true).take();
  if (isErr(subject)) throw subject.error;
  const cache = ctx.auth.authorityOwner;
  if (!cache) {
    throw createTransportError({
      code: "trellis.live.listen_failed",
      message: "Trellis could not listen for live requests.",
      hint: "Provider authorization cache is required for live observations.",
      context: { live, subject },
    });
  }
  const start = (target: {
    id: number;
    nc: NatsConnection;
    contextDigest: string;
    retainAuthority?: () => VerifiedAuthority;
    lease?: () => TransportLease;
    registerIntake?: (intake: {
      drain: () => Promise<void>;
      done: Promise<void>;
      dispose: () => Promise<void>;
    }) => void;
  }) =>
    startLiveProvider(ctx, {
      ...target,
      live,
      subject,
      descriptor,
      handler,
    });
  // A logical registration installs a provider per admitted generation, so a
  // new opening routes to the generation that admits it while an already
  // accepted session keeps its own generation's provider.
  if (!ctx.adaptiveTransport) {
    await start({
      id: 0,
      nc: ctx.nats(),
      contextDigest: ctx.contextDigest(),
      lease: undefined,
    });
    return;
  }
  ctx.liveRegistrations.set(live, { install: start });
  for (const ingress of ctx.providerIngress.values()) {
    if (ingress.retired) continue;
    let entry: ProviderIngress["retireFns"][number] | undefined;
    const installed = await start({
      id: ingress.id,
      nc: ingress.nc,
      contextDigest: ingress.contextDigest,
      retainAuthority: ingress.retainAuthority,
      lease: ingress.lease,
      registerIntake: (intake) =>
        (entry = ctx.recordLiveIntake(ingress, intake)),
    });
    if (entry) entry.reopen = installed.reopen;
  }
}

/**
 * Build one generation's admitted live provider and its intake.
 *
 * The live-open subscription is generic intake (retired when the generation is
 * superseded). The control subscription serves only the sessions this
 * generation accepted and is retired when the generation physically closes.
 * Each accepted session pins this generation through its `lease` until it
 * terminates.
 */
async function startLiveProvider<
  TInput,
  TEvent,
  TA extends RuntimeApi = RuntimeApi,
  TRequests = unknown,
>(
  ctx: SessionContext<TA, TRequests>,
  args: {
    id: number;
    nc: NatsConnection;
    contextDigest: string;
    retainAuthority?: () => VerifiedAuthority;
    lease?: () => TransportLease;
    /**
     * Records the open intake and the provider's disposal on its generation
     * as soon as it subscribes, so a retirement during the install's broker
     * flush drains the intake and a stop then ends the sessions it took.
     */
    registerIntake?: (intake: {
      drain: () => Promise<void>;
      done: Promise<void>;
      dispose: () => Promise<void>;
    }) => void;
    live: string;
    subject: string;
    descriptor: LiveDesc;
    handler: (
      context: LiveHandlerContext<TInput, TEvent>,
    ) => unknown | Promise<unknown>;
  },
): Promise<{
  drain: () => Promise<void>;
  done: Promise<void>;
  reopen: () =>
    | { drain: () => Promise<void>; done: Promise<void> }
    | Promise<{ drain: () => Promise<void>; done: Promise<void> }>;
  dispose: () => Promise<void>;
}> {
  const { id, nc, contextDigest, lease, live, subject, descriptor, handler } =
    args;
  const cache = ctx.auth.authorityOwner;
  if (!cache) {
    throw createTransportError({
      code: "trellis.live.listen_failed",
      message: "Trellis could not listen for live requests.",
      hint: "Provider authorization cache is required for live observations.",
      context: { live, subject },
    });
  }
  let verification: Promise<void> | undefined;
  const ownGuard = await LiveAuthorityGuard.retain(
    cache,
    contextDigest,
    {
      kind: "local-provider",
      apiId: `${descriptor.permission.apiId}@${descriptor.permission.apiVersion}`,
      action: toCatalogAction(descriptor.permission),
    },
    args.retainAuthority,
    {
      stageReconnect: (pending) => {
        verification = pending;
        // A synchronous subscription failure can dispose us before the join.
        void pending.catch(() => undefined);
      },
    },
  );
  const own = ownGuard.identity;
  if (own.binding.kind !== "service" && own.binding.kind !== "device") {
    ownGuard.release();
    throw new Error("live provider requires a provisioned binding");
  }
  const refreshOwnAuthority = async (): Promise<void> => {
    const current = ctx.contextDigest();
    if (!current) {
      throw new Error(
        "no current authorization context to refresh live authority",
      );
    }
    const candidate = await ownGuard.prepareReplacement(current);
    const lost = ownGuard.commitReplacement(candidate);
    if (lost !== undefined) {
      throw new Error(`live own authority replacement rejected: ${lost}`);
    }
  };
  const provider = new LiveProvider({
    nats: nc,
    lease,
    identity: {
      connectionId: own.runtimeId,
      sessionKey: own.sessionPublicKey,
      principalId: own.principalId,
      participantId: own.binding.participantId,
      deploymentId: own.binding.deploymentId,
      instanceId: own.binding.instanceId,
    },
    sign: (digest) => Promise.resolve(ctx.auth.sign(digest)),
    signLiveData: ctx.auth.signLiveData,
    ownGuard,
    refreshOwnAuthority,
    action: toCatalogAction(descriptor.permission),
    retainCallerAuthority: (digest, action) =>
      LiveAuthorityGuard.retain(cache, digest, {
        kind: "observer",
        apiId: `${descriptor.permission.apiId}@${descriptor.permission.apiVersion}`,
        action,
      }),
    manager: ctx.connection.live,
  });
  let controlSub: ReturnType<NatsConnection["subscribe"]> | undefined;
  // Generic live-open intake. Re-creatable so a survivor reactivation can
  // reinstall the open subscription on the same provider without duplicating
  // the provider or disturbing accepted sessions/receipts.
  const openIntake = (): {
    drain: () => Promise<void>;
    unsubscribe: () => void;
    done: Promise<void>;
  } => {
    const openSub = nc.subscribe(subject, {
      queue: routeQueueGroup(subject),
    });
    const openDone = Promise.withResolvers<void>();
    const openTask = AsyncResult.try(async () => {
      // Admission bound before any verification work is spawned: an unbounded
      // set of attacker-supplied openings must not create unbounded tasks.
      let inFlight = 0;
      for await (const msg of openSub) {
        if (inFlight >= MAX_PENDING_OPENINGS) continue;
        inFlight += 1;
        void acceptLiveOpen(
          ctx,
          live,
          descriptor,
          msg,
          handler,
          provider,
        ).finally(() => {
          inFlight -= 1;
        });
      }
    });
    ctx.tasks.add(`live:${id}:${live}:open:${ctx.nextLiveTaskSeq()}`, openTask);
    openTask.then(
      () => openDone.resolve(),
      () => openDone.resolve(),
    );
    return {
      drain: () => openSub.drain().catch(() => undefined),
      unsubscribe: () => openSub.unsubscribe(),
      done: openDone.promise,
    };
  };
  let open: ReturnType<typeof openIntake> | undefined;
  // Safe to repeat, and run again after a failed install has already
  // disposed the provider: the generation's own disposal calls it too.
  const dispose = async (): Promise<void> => {
    void controlSub?.drain().catch(() => undefined);
    await provider.dispose();
    ownGuard.release();
  };
  try {
    controlSub = nc.subscribe(provider.wildcardSubject(subject));
    // Registered once this generation can actually receive control on the
    // route, so takeover reaches a generation that has not yet served a
    // session; `dispose()` unregisters it transactionally on failure.
    provider.registerRoute(subject);
    open = openIntake();
    args.registerIntake?.({ ...open, dispose });
    // Registration is usable only once the broker has acknowledged SUB, as
    // for RPC handlers: an opening sent right after it must find the route.
    // The bounded intake can verify callers while the local certificate is
    // read. Offers await candidate publication, gated on both checks here.
    await Promise.all([nc.flush(), verification]);
  } catch (cause) {
    const error = createTransportError({
      code: "trellis.live.listen_failed",
      message: "Trellis could not listen for live requests.",
      hint: "Check the service deployment digest and runtime permissions, then restart the service.",
      cause,
      context: { live, subject },
    });
    recordRuntimeError(error, {
      surface: "live",
      direction: "server",
      operation: live,
      phase: "listen",
    });
    // Clean up the partial install. A subscription created before the
    // failure would otherwise be replayed after a reconnect and take
    // openings for a provider whose control loop never started. Remove both,
    // let the opening loop finish, then unregister the provider and release
    // its retained own authority rather than leaking the guard.
    controlSub?.unsubscribe();
    if (open) {
      open.unsubscribe();
      await open.done;
    }
    await provider.dispose().catch(() => undefined);
    ownGuard.release();
    throw error;
  }
  const controlTask = AsyncResult.try(async () => {
    for await (const msg of controlSub) {
      await provider.handleControl(msg, async (controlMsg) => {
        const caller = await authenticateLiveRequest(ctx, {
          msg: controlMsg,
          permission: descriptor.permission,
          requiredCapabilities: descriptor.subscribeCapabilities,
        });
        const callerValue = caller.take();
        if (isErr(callerValue) || callerValue.type !== "verified") {
          return undefined;
        }
        return {
          connectionId: callerValue.runtimeId,
          sessionKey: callerValue.sessionPublicKey,
          principalId: callerValue.principalId,
          binding: callerValue.binding,
          contextDigest: callerValue.authorityDigest,
        };
      });
    }
  });
  ctx.tasks.add(
    `live:${id}:${live}:control:${ctx.nextLiveTaskSeq()}`,
    controlTask,
  );
  return {
    drain: () => open!.drain(),
    done: open!.done,
    reopen: async () => {
      // Adopt the session's current authorization context before admitting new
      // sessions on a reactivated survivor whose original context may have
      // been superseded by the reduction. A failure to establish verified
      // current authority propagates so the caller rolls the reinstall back
      // rather than admitting fresh sessions under stale evidence.
      await refreshOwnAuthority();
      return (open = openIntake());
    },
    dispose,
  };
}

async function acceptLiveOpen<
  TInput,
  TEvent,
  TA extends RuntimeApi = RuntimeApi,
  TRequests = unknown,
>(
  ctx: SessionContext<TA, TRequests>,
  live: string,
  descriptor: LiveDesc,
  msg: Msg,
  handler: (
    context: LiveHandlerContext<TInput, TEvent>,
  ) => unknown | Promise<unknown>,
  provider: LiveProvider,
): Promise<void> {
  let replyOwned = false;
  try {
    const caller = await authenticateLiveRequest(ctx, {
      msg,
      permission: descriptor.permission,
      requiredCapabilities: descriptor.subscribeCapabilities,
    });
    const callerValue = caller.take();
    if (isErr(callerValue) || callerValue.type !== "verified") {
      // An unverified caller cannot prove its reply destination, so it gets
      // no denial, validation error, or offer on any subject.
      return;
    }
    if (!callerOwnsReply(msg.reply, callerValue.inboxPrefix)) {
      // Never disclose to or reflect onto a destination outside the verified
      // caller's inbox prefix.
      return;
    }
    replyOwned = true;
    const opening = parseLiveOpen(msg.data);
    if (!opening) {
      await ctx.respondWithError(
        msg,
        createTransportError({
          code: "trellis.live.invalid_request",
          message: "Live opening is not a live open envelope.",
          hint: "Use the live Live client.",
          context: { live },
        }),
      );
      return;
    }
    const parsed = parseRuntimeSchema(
      descriptor.input,
      opening.input as JsonValue,
    ).take();
    if (isErr(parsed)) {
      await ctx.respondWithError(msg, parsed.error);
      return;
    }
    const subject = ctx.template(descriptor.subject, {}, true).take();
    if (isErr(subject)) {
      await ctx.respondWithError(msg, subject.error);
      return;
    }
    await provider.offer(
      msg,
      subject,
      {
        openId: opening.openId,
        receiveMaxPayloadBytes: opening.receiveMaxPayloadBytes,
      },
      {
        connectionId: callerValue.runtimeId,
        sessionKey: callerValue.sessionPublicKey,
        principalId: callerValue.principalId,
        binding: callerValue.binding,
        contextDigest: callerValue.authorityDigest,
      },
      async ({ emitEncoded, signal }) => {
        // A handler's failure is unexpected: it is logged once under a new
        // error ID and the caller's session ends with that reference only,
        // as an RPC caller gets. Runtime Live failures pass through.
        const failed = (cause: unknown): LiveStreamError => {
          const traceId = traceIdFromTraceparent(
            msg.headers?.get("traceparent"),
          );
          const requestId = msg.headers?.get("request-id") || undefined;
          const error = annotateHandlerBoundaryError(cause, {
            live,
            requestId,
            service: ctx.name,
            contractId: ctx.contractId,
            contractDigest: ctx.contractDigest,
            traceId,
          });
          logFailure(ctx.log, error, {
            route: live,
            ...(requestId === undefined ? {} : { requestId }),
            ...(traceId === undefined ? {} : { traceId }),
            service: ctx.name,
            caller: {
              principal: callerValue.principalId,
              session: callerValue.authorizationSessionId,
            },
          });
          return new LiveStreamError(
            "source_failed",
            `An unexpected error has occurred. Reference: ${error.id}`,
          );
        };
        const emitReady = (events: readonly TEvent[]) =>
          AsyncResult.from(
            (async () => {
              let result: Result<
                void,
                SchemaValidationError | ValidationError | UnexpectedError
              > = ok(undefined);
              // Validate lazily. Waiting for credit never builds a second queue.
              function* encoded() {
                for (const event of events) {
                  const payload = encodeRuntimeSchema(
                    descriptor.event,
                    event,
                  ).take();
                  if (isErr(payload)) {
                    result = payload;
                    return;
                  }
                  yield payload;
                }
              }
              await emitEncoded(encoded());
              return result;
            })(),
          );
        let returned: unknown;
        try {
          returned = await handler({
            input: parsed as TInput,
            caller: callerValue,
            signal,
            emit: (event) => emitReady([event]),
            emitReady,
          });
        } catch (cause) {
          if (signal.aborted || cause instanceof LiveStreamError) throw cause;
          throw failed(cause);
        }
        if (isResultLike(returned) && returned.isErr()) {
          throw failed(returned.error);
        }
      },
      "standalone",
      descriptor.delivery,
    );
  } catch (cause) {
    if (!replyOwned) return;
    const error = annotateHandlerBoundaryError(cause, {
      live,
      requestId: msg.headers?.get("request-id"),
      service: ctx.name,
      contractId: ctx.contractId,
      contractDigest: ctx.contractDigest,
      traceId: traceIdFromTraceparent(msg.headers?.get("traceparent")),
    });
    await ctx.respondWithError(msg, error);
  }
}

/** Opens a live watch subscription for an operation's control route. */
export function watchJson<T, TA extends RuntimeApi, TRequests>(
  ctx: SessionContext<TA, TRequests>,
  subject: string,
  body: JsonValue,
  decodeEvent: (value: unknown) => T | undefined,
  observePermission: DescriptorPermissionAtom | undefined,
  expectedDeploymentId: string | undefined,
  operationSubject: string,
): AsyncResult<LiveSubscription<T>, TransportError | UnexpectedError> {
  return AsyncResult.from(
    (async () => {
      const record =
        body && typeof body === "object" && !Array.isArray(body)
          ? (body as { operationId?: unknown; includeUpdates?: unknown })
          : undefined;
      if (typeof record?.operationId !== "string") {
        const error = createTransportError({
          code: "trellis.watch.failed",
          message: "Operation watch requires a durable operation id.",
          hint: "Retry watching the operation with a valid operation id.",
          context: { subject },
        });
        recordRuntimeError(error, {
          surface: "operation",
          direction: "client",
          operation: "watchJson",
          phase: "request_encoding",
        });
        return err(error);
      }
      if (!subject.endsWith(".control")) {
        const error = createTransportError({
          code: "trellis.watch.failed",
          message: "Operation watch must open on the control route.",
          hint: "Use the operation control subject for watch.",
          context: { subject },
        });
        recordRuntimeError(error, {
          surface: "operation",
          direction: "client",
          operation: "watchJson",
          phase: "request_encoding",
        });
        return err(error);
      }
      const cache = ctx.auth.authorityOwner;
      if (!cache || !observePermission) {
        const error = createTransportError({
          code: "trellis.watch.failed",
          message: "The operation watch authority is unavailable.",
          hint: "Reconnect to Trellis before watching the operation.",
          context: { subject },
        });
        recordRuntimeError(error, {
          surface: "operation",
          direction: "client",
          operation: "watchJson",
          phase: "request_encoding",
        });
        return err(error);
      }
      let transport: { nc: NatsConnection; release(): void } | undefined;
      try {
        const acquired = (
          await ctx.acquireRequestTransport({
            subject,
            deadlineMs: Date.now() + ctx.timeout,
          })
        ).take();
        if (isErr(acquired)) {
          recordRuntimeError(acquired.error, {
            surface: "operation",
            direction: "client",
            operation: "watchJson",
            phase: "handshake",
          });
          return acquired;
        }
        transport = acquired;
        const subscription = await openLiveOperationWatch(
          {
            nats: transport.nc,
            inboxPrefix: ctx.inboxPrefix,
            timeoutMs: ctx.timeout,
            sessionKey: ctx.auth.sessionKey,
            live: ctx.connection.live,
            sign: ctx.auth.signLiveData ?? ctx.auth.sign,
            createRequestProof: (s, p, r) =>
              ctx.createRequestProof(s, p, r, observePermission),
            authority: {
              cache,
              apiId: `${observePermission.apiId}@${observePermission.apiVersion}`,
              action: toCatalogAction(observePermission),
              localContextDigest: ctx.contextDigest(),
              expectedDeploymentId,
            },
            decodeEvent,
          },
          operationSubject,
          subject,
          {
            operationId: record.operationId,
            includeUpdates: record.includeUpdates === true,
          },
        );
        // Own the watch like a standalone live open, but fence only a clean
        // local close: an involuntary transport error keeps its loss outcome.
        const closeOnNats = (terminal: void | Error) => {
          if (!(terminal instanceof Error)) subscription.close();
          ctx.liveClosers.delete(closeOnNats);
        };
        ctx.liveClosers.add(closeOnNats);
        void subscription.closed.then(() => {
          transport?.release();
          ctx.liveClosers.delete(closeOnNats);
        });
        return ok(subscription);
      } catch (cause) {
        transport?.release();
        const error =
          cause instanceof TransportError
            ? cause
            : cause instanceof LiveStreamError
              ? createTransportError({
                  code: cause.codeString(),
                  message: cause.message,
                  hint: "Retry watching the operation. If it keeps failing, check Trellis runtime health.",
                  cause,
                  context: { subject, operationId: record.operationId },
                })
              : createTransportError({
                  code: "trellis.watch.failed",
                  message: "Trellis could not start the operation watch.",
                  hint: "Retry watching the operation. If it keeps failing, reconnect to Trellis and try again.",
                  cause,
                  context: { subject, operationId: record.operationId },
                });
        recordRuntimeError(error, {
          surface: "operation",
          direction: "client",
          operation: "watchJson",
          phase: "handshake",
        });
        return err(error);
      }
    })(),
  );
}

/** Ends every Live session this provider owns as `local_shutdown`. */
export async function endLiveSessions<TA extends RuntimeApi, TRequests>(
  ctx: SessionContext<TA, TRequests>,
): Promise<void> {
  await Promise.allSettled(
    [...ctx.providerIngress.values()].flatMap((ingress) =>
      ingress.disposeFns
        .filter((entry) => entry.owner === "live")
        .map(async (entry) => await entry.dispose()),
    ),
  );
}
