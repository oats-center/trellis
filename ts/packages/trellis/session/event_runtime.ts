import { jetstream } from "@nats-io/jetstream";
import {
  headers as natsHeaders,
  type Msg,
  type NatsConnection,
} from "@nats-io/nats-core";
import {
  AsyncResult,
  BaseError,
  err,
  isErr,
  ok,
  Result,
} from "@oatscenter/result";
import { ulid } from "ulid";
import { sessionEventSigningDigest } from "../auth/message_digests.ts";
import type {
  OriginalEventPublication,
  SessionEvent,
} from "../auth/protocol_wasm.ts";
import type { JsonValue } from "../codec.ts";
import {
  AuthError,
  SchemaValidationError,
  TransportError,
  UnexpectedError,
  ValidationError,
} from "../errors/index.ts";
import {
  type ResourceExhaustedError,
  resourceExhausted,
} from "../errors/ResourceExhaustedError.ts";
import { logger } from "../globals.ts";
import type { RuntimeApi } from "../participant_runtime/api.ts";
import {
  createNatsHeaderCarrier,
  injectTraceContext,
  recordCatalogDuration,
  trellisRoute,
} from "../telemetry/mod.ts";
import type { TransportLease } from "../transport/generations.ts";
import { newId } from "../values.ts";
import type { SessionContext } from "./context.ts";
import type {
  EventDescriptorOf,
  EventOf,
  EventsOf,
  PreparedTrellisEvent,
} from "./contract_types.ts";
import { createEventListenerContext } from "./events.ts";
import type { EventCallback } from "./facades.ts";
import {
  annotateHandlerBoundaryError,
  isResultLike,
  logFailure,
  recordRuntimeError,
} from "./handler_errors.ts";
import {
  eventHeaderId,
  signedBefore,
  traceIdFromTraceparent,
} from "./helpers.ts";
import {
  toCatalogAction,
  type VerifiedCaller,
  verifyLocalAuthorization,
} from "./local_authorization.ts";
import type { EventOpts } from "./types.ts";
import {
  base64urlEncode,
  encodeRuntimeSchema,
  mapTransportAcquireFailure,
  parseRuntimeSchema,
  requestFailedTransportError,
} from "./wire.ts";

/** Builds a stable event subject, encoded payload, and publish headers. */
export function prepareEvent<TA extends RuntimeApi, TRequests>(
  ctx: SessionContext<TA, TRequests>,
  event: string,
  data: Record<string, unknown>,
): Result<PreparedTrellisEvent, ValidationError | UnexpectedError> {
  try {
    const eventName = event as EventsOf<TA>;
    const eventCtx = ctx.api["events"][eventName] as EventDescriptorOf<
      TA,
      typeof eventName
    >;
    if (!eventCtx) {
      const error = new UnexpectedError({
        cause: ctx.unknownApiError("event", event.toString()),
        context: { event: event.toString() },
      });
      recordRuntimeError(error, {
        surface: "event",
        direction: "publisher",
        operation: event,
        phase: "prepare",
      });
      return err(error);
    }

    const subject = ctx.template(eventCtx.subject, data).take();
    if (isErr(subject)) {
      logger.error({ err: subject.error }, "Failed to template event.");
      recordRuntimeError(subject.error, {
        surface: "event",
        direction: "publisher",
        operation: event,
        phase: "request_encoding",
      });
      return subject;
    }

    const header = {
      id: newId("event"),
      time: new Date().toISOString(),
    };
    const payload = Object.freeze({ ...data });
    const msg = encodeRuntimeSchema(eventCtx.event, payload).take();
    if (isErr(msg)) {
      logger.error({ err: msg.error }, "Failed to encode event.");
      const error =
        msg.error instanceof SchemaValidationError
          ? new ValidationError({
              errors: msg.error.issues.map((issue) => ({
                path: issue.path,
                message: issue.message,
              })),
              cause: msg.error,
            })
          : msg.error;
      recordRuntimeError(error, {
        surface: "event",
        direction: "publisher",
        operation: event,
        phase: "request_encoding",
      });
      return err(error);
    }

    const headers = natsHeaders();
    injectTraceContext(createNatsHeaderCarrier(headers));

    const headerRecord: Record<string, string> = {};
    for (const [key, value] of headers) {
      headerRecord[key] = value.join(",");
    }
    headerRecord["Trellis-Event-Descriptor"] = eventCtx.descriptorIdentity;

    return ok(
      Object.freeze({
        event: event.toString(),
        descriptorIdentity: eventCtx.descriptorIdentity,
        subject,
        header: Object.freeze(header),
        payload,
        encodedPayload: msg,
        headers: Object.freeze(headerRecord),
      }),
    );
  } catch (cause) {
    const error = new UnexpectedError({
      cause,
      context: { event: event.toString() },
    });
    recordRuntimeError(error, {
      surface: "event",
      direction: "publisher",
      operation: event,
      phase: "prepare",
    });
    return err(error);
  }
}

/** Publishes a previously prepared event without regenerating its metadata. */
export function publishPreparedEvent<TA extends RuntimeApi, TRequests>(
  ctx: SessionContext<TA, TRequests>,
  event: PreparedTrellisEvent,
): AsyncResult<
  void,
  TransportError | ResourceExhaustedError | UnexpectedError
> {
  return AsyncResult.from(
    (async () => {
      const startedAt = performance.now();
      const route = trellisRoute("event", event.descriptorIdentity);
      const finish = (outcome: "ok" | "error"): void => {
        recordCatalogDuration(
          "trellis.event.publish.duration",
          performance.now() - startedAt,
          {
            "trellis.route": route,
            "trellis.delivery": "durable",
            "trellis.outcome": outcome,
          },
        );
      };
      // Generation acquisition and the publish+ack share one deadline.
      const deadlineMs = Date.now() + ctx.timeout;
      let lease: TransportLease | undefined;
      if (ctx.adaptiveTransport) {
        try {
          lease = await ctx.transport.acquireFor(
            { publish: [event.subject] },
            { deadlineMs },
          );
        } catch (cause) {
          finish("error");
          const error = mapTransportAcquireFailure({
            subject: event.subject,
            cause,
          });
          recordRuntimeError(error, {
            surface: "event",
            direction: "publisher",
            operation: event.event,
            phase: "publish",
          });
          return err(error);
        }
      }
      try {
        const headers = natsHeaders();
        for (const [key, value] of Object.entries(event.headers)) {
          headers.set(key, value);
        }
        headers.set("Nats-Msg-Id", event.header.id);
        headers.set("Trellis-Event-Time", event.header.time);
        headers.set("Trellis-Event-Descriptor", event.descriptorIdentity);
        // Signing may read cold authorization material over the network.
        // An event signed after the deadline is never sent: the caller is
        // told it timed out, so it must not be published. Nothing between
        // this check and the publish yields.
        const proof = await signedBefore(
          createEventProof(ctx, event),
          deadlineMs,
        );
        if (!proof || Date.now() >= deadlineMs) {
          finish("error");
          const error = requestFailedTransportError({
            code: "trellis.request.timeout",
            message:
              "The event was not published: its deadline passed before it was signed.",
            hint: "Publish it again, or allow a longer timeout.",
            subject: event.subject,
            context: { event: event.event },
          });
          recordRuntimeError(error, {
            surface: "event",
            direction: "publisher",
            operation: event.event,
            phase: "publish",
          });
          return err(error);
        }
        headers.set("proof", proof.proof);
        headers.set("authorization-context", proof.contextDigest);
        headers.set("Trellis-Api-Generation", proof.apiGeneration);
        headers.set("Trellis-Accepted-Revision", proof.acceptedRevision);
        headers.set("Trellis-Session-Event", JSON.stringify(proof.event));
        headers.set("session-key", ctx.auth.sessionKey);

        logger.trace(
          { subject: event.subject },
          `Publishing ${event.event} event.`,
        );
        const js = lease ? jetstream(lease.nc) : ctx.js();
        await js.publish(event.subject, event.encodedPayload, {
          headers,
          timeout: Math.max(1, deadlineMs - Date.now()),
        });
        finish("ok");
        return ok(undefined);
      } catch (cause) {
        finish("error");
        const error =
          resourceExhausted("events", event.subject, cause) ??
          new UnexpectedError({
            cause,
            context: { event: event.event },
          });
        recordRuntimeError(error, {
          surface: "event",
          direction: "publisher",
          operation: event.event,
          phase: "publish",
        });
        return err(error);
      } finally {
        lease?.release();
      }
    })(),
  );
}

/** Prepares and publishes an event in one step. */
export function publishEvent<TA extends RuntimeApi, TRequests>(
  ctx: SessionContext<TA, TRequests>,
  event: string,
  data: Record<string, unknown>,
): AsyncResult<
  void,
  ValidationError | TransportError | ResourceExhaustedError | UnexpectedError
> {
  const prepared = prepareEvent(ctx, event, data).take();
  if (isErr(prepared)) {
    return AsyncResult.from<
      never,
      | ValidationError
      | TransportError
      | ResourceExhaustedError
      | UnexpectedError
    >(Promise.resolve(prepared));
  }
  return publishPreparedEvent(ctx, prepared);
}

/** Registers a durable or ephemeral event listener. */
export function listenEvent<
  TA extends RuntimeApi,
  TRequests,
  E extends EventsOf<TA>,
>(
  ctx: SessionContext<TA, TRequests>,
  event: E,
  subjectData: Record<string, unknown>,
  fn: EventCallback<EventOf<TA, E>>,
  opts?: EventOpts,
): AsyncResult<
  void,
  AuthError | ValidationError | TransportError | UnexpectedError
> {
  return AsyncResult.from(
    (async () => {
      try {
        const eventName = event as EventsOf<TA>;
        const eventCtx = ctx.api["events"][eventName] as EventDescriptorOf<
          TA,
          typeof eventName
        >;
        if (!eventCtx) {
          return err(
            new UnexpectedError({
              cause: ctx.unknownApiError("event", event.toString()),
              context: { event: event.toString() },
            }),
          );
        }
        const subject = ctx
          .template(eventCtx.subject, subjectData, true)
          .take();
        if (isErr(subject)) return subject;

        if (opts?.mode === "ephemeral") {
          // A declared durable consumer grants Consume authority only. Raw
          // ephemeral observation needs its own Event Subscribe need; fail
          // fast rather than sitting on a subscription the broker will not
          // deliver to.
          const need =
            (eventCtx as { descriptorName?: string }).descriptorName ??
            `event:${eventName}`;
          if (
            ctx.ephemeralEventNeeds !== undefined &&
            !ctx.ephemeralEventNeeds.has(need)
          ) {
            return err(
              new AuthError({
                reason: "insufficient_permissions",
                message:
                  `ephemeral event delivery for '${eventName}' requires an Event Subscribe authority; ` +
                  "a declared consumer grants durable delivery only",
                context: { event: String(eventName), requiredNeed: need },
              }),
            );
          }
          // An ephemeral observation pins one generation for its lifetime: the
          // subscription is opened and closed on the same physical connection.
          let lease: TransportLease | undefined;
          if (ctx.adaptiveTransport) {
            try {
              lease = await ctx.transport.acquireFor(
                { subscribe: [subject] },
                {
                  ...(opts.signal ? { signal: opts.signal } : {}),
                  // Bound opening with the normal request budget instead of an
                  // unbounded adoption wait when no signal is supplied.
                  deadlineMs: Date.now() + ctx.timeout,
                },
              );
            } catch (cause) {
              return err(mapTransportAcquireFailure({ subject, cause }));
            }
          }
          return await startEphemeralEvent(
            ctx,
            eventName,
            eventCtx,
            subject,
            fn,
            opts.signal,
            lease,
          );
        }

        const groupResult = ctx.durableEvents.resolveGroup(eventName, opts);
        const group = groupResult.take();
        if (isErr(group)) return group;

        ctx.durableEvents.register({
          group,
          event: eventName,
          ctx: eventCtx,
          subject,
          fn,
          signal: opts?.signal,
        });
        return ok(undefined);
      } catch (cause) {
        return err(
          new UnexpectedError({
            cause,
            context: { event: event.toString() },
          }),
        );
      }
    })(),
  );
}

/** Answers a webhook endpoint's decide calls on its runtime subject. */
export function serveWebhookDecide<TA extends RuntimeApi, TRequests>(
  ctx: SessionContext<TA, TRequests>,
  subject: string,
  decide: (request: unknown) => Promise<unknown>,
  signal?: AbortSignal,
): AsyncResult<void, UnexpectedError> {
  return AsyncResult.try(async () => {
    let lease: TransportLease | undefined;
    if (ctx.adaptiveTransport) {
      lease = await ctx.transport.acquireFor(
        { subscribe: [subject] },
        {
          ...(signal ? { signal } : {}),
          deadlineMs: Date.now() + ctx.timeout,
        },
      );
    }
    const nc = lease?.nc ?? ctx.nats();
    const sub = nc.subscribe(subject, { queue: "trellis.webhooks.decide" });
    signal?.addEventListener(
      "abort",
      () => {
        sub.unsubscribe();
        lease?.release();
      },
      { once: true },
    );
    await nc.flush();
    void (async () => {
      try {
        for await (const msg of sub) {
          let request: unknown;
          try {
            request = msg.json();
            const reply = await decide(request);
            msg.respond(JSON.stringify(reply));
          } catch (cause) {
            // The delivery ID is the reference Console's webhook records show.
            const delivery =
              typeof request === "object" && request !== null
                ? (request as { delivery?: { deliveryId?: unknown } }).delivery
                : undefined;
            logFailure(ctx.log, new UnexpectedError({ cause }), {
              route: msg.subject,
              service: ctx.name,
              extra: {
                delivery_id:
                  typeof delivery?.deliveryId === "string"
                    ? delivery.deliveryId
                    : undefined,
              },
            });
          }
        }
      } finally {
        lease?.release();
      }
    })();
  });
}

async function startEphemeralEvent<TA extends RuntimeApi, TRequests>(
  ctx: SessionContext<TA, TRequests>,
  event: EventsOf<TA>,
  eventCtx: EventDescriptorOf<TA, EventsOf<TA>>,
  subject: string,
  fn: EventCallback<EventOf<TA, EventsOf<TA>>>,
  signal?: AbortSignal,
  lease?: TransportLease,
): Promise<Result<void, ValidationError | UnexpectedError>> {
  const nc = lease?.nc ?? ctx.nats();
  let sub: ReturnType<NatsConnection["subscribe"]> | undefined;
  try {
    sub = nc.subscribe(subject);
    if (signal) {
      if (signal.aborted) {
        sub.unsubscribe();
        lease?.release();
        return ok(undefined);
      }
      signal.addEventListener(
        "abort",
        () => {
          sub?.unsubscribe();
          lease?.release();
        },
        { once: true },
      );
    }
    // The broker has the subscription once a round trip returns, so an
    // event published after this resolves, from any connection, arrives.
    await nc.flush();
  } catch (cause) {
    if (sub) {
      sub.unsubscribe();
    }
    lease?.release();
    return err(
      new UnexpectedError({
        cause,
        context: { event: String(event), subject },
      }),
    );
  }

  const task = AsyncResult.try(async () => {
    try {
      for await (const msg of sub) {
        const proofResult = await validateEventProof(ctx, event, eventCtx, msg);
        const proofValue = proofResult.take();
        if (isErr(proofValue)) {
          ctx.log.warn(
            { error: proofValue.error, event, subject: msg.subject },
            "Event auth validation failed",
          );
          continue;
        }

        const parsedEvent = parseEventMessage(ctx, event, eventCtx, msg);
        const m = parsedEvent.take();
        if (isErr(m)) {
          ctx.log.error({ error: m.error }, "Event validation failed");
          recordRuntimeError(m.error, {
            surface: "event",
            direction: "consumer",
            operation: String(event),
            phase: "input_validation",
          });
          continue;
        }

        const handlerResult = await invokeEventHandler(ctx, {
          event,
          payload: m,
          mode: "ephemeral",
          message: msg,
          fn,
        });
        const handlerValue = handlerResult.take();
        if (isErr(handlerValue)) {
          recordRuntimeError(handlerValue.error, {
            surface: "event",
            direction: "consumer",
            operation: String(event),
            phase: "handler_result",
          });
          logFailure(ctx.log, handlerValue.error, {
            route: String(event),
            service: ctx.name,
            traceId: traceIdFromTraceparent(msg.headers?.get("traceparent")),
            extra: {
              event_id: eventHeaderId(msg.headers),
              subject: msg.subject,
            },
          });
        }
      }
    } finally {
      lease?.release();
    }
  });

  ctx.tasks.add(`event:${event}:${ulid()}`, task);
  return ok(undefined);
}

/** Invokes a durable or ephemeral event handler with boundary error annotation and metrics. */
export async function invokeEventHandler<TA extends RuntimeApi, TRequests>(
  ctx: SessionContext<TA, TRequests>,
  args: {
    event: EventsOf<TA>;
    payload: unknown;
    mode: "durable" | "ephemeral";
    group?: string;
    message: Pick<Msg, "headers" | "subject"> & object;
    fn: EventCallback<EventOf<TA, EventsOf<TA>>>;
  },
): Promise<Result<void, BaseError>> {
  const annotation = {
    event: String(args.event),
    service: ctx.name,
    contractId: ctx.contractId,
    contractDigest: ctx.contractDigest,
    traceId: traceIdFromTraceparent(args.message.headers?.get("traceparent")),
  };
  // One handler-delivery attempt including its existing verification and
  // disposition boundary.
  const route = trellisRoute("consumer", String(args.event));
  const startedAt = performance.now();
  const finish = (outcome: string): void => {
    recordCatalogDuration(
      "trellis.event.process.duration",
      performance.now() - startedAt,
      { "trellis.route": route, "trellis.outcome": outcome },
    );
  };
  try {
    const result = await Promise.resolve(
      args.fn(
        args.payload as EventOf<TA, EventsOf<TA>>,
        createEventListenerContext({
          subject: args.message.subject,
          mode: args.mode,
          ...(args.group ? { group: args.group } : {}),
          message: args.message,
        }),
      ),
    );
    const outcome = isResultLike(result) ? result.take() : result;
    if (isErr(outcome)) {
      finish("retry");
      return err(annotateHandlerBoundaryError(outcome.error, annotation));
    }
    finish("ok");
    return ok(undefined);
  } catch (cause) {
    finish("error");
    return err(annotateHandlerBoundaryError(cause, annotation));
  }
}

/** Parses and schema-validates an incoming event message payload. */
export function parseEventMessage<TA extends RuntimeApi, TRequests>(
  ctx: SessionContext<TA, TRequests>,
  event: EventsOf<TA>,
  eventCtx: EventDescriptorOf<TA, EventsOf<TA>>,
  msg: Pick<Msg, "json" | "subject">,
): Result<unknown, SchemaValidationError | ValidationError | UnexpectedError> {
  const jsonData = Result.try<JsonValue>(() => msg.json());
  const json = jsonData.take();
  if (isErr(json)) {
    ctx.log.error(
      { error: json.error, event, subject: msg.subject },
      "Event parse failed",
    );
    return json;
  }

  return parseRuntimeSchema(eventCtx.event, json);
}

/** Validates an incoming event's cryptographic proof and publisher authority. */
export async function validateEventProof<TA extends RuntimeApi, TRequests>(
  ctx: SessionContext<TA, TRequests>,
  _event: EventsOf<TA>,
  descriptor: EventDescriptorOf<TA, EventsOf<TA>>,
  msg: Pick<Msg, "data" | "headers" | "subject">,
  originalPublication?: OriginalEventPublication,
): Promise<Result<VerifiedCaller, BaseError>> {
  return await verifyLocalAuthorization({
    kind: "event",
    cache: ctx.auth.authorityOwner,
    message: msg,
    originalPublication,
    permission: descriptor.publishPermission,
    descriptorIdentity: descriptor.descriptorIdentity,
    requiredCapabilities: descriptor.publishCapabilities,
  });
}

async function createEventProof<TA extends RuntimeApi, TRequests>(
  ctx: SessionContext<TA, TRequests>,
  event: PreparedTrellisEvent,
): Promise<{
  proof: string;
  contextDigest: string;
  apiGeneration: string;
  acceptedRevision: string;
  event: SessionEvent;
}> {
  const owner = ctx.auth.authorityOwner;
  if (!owner) throw new Error("session authority owner unavailable");
  const own = owner.own();
  try {
    const permission = ctx.api.events[event.event]?.publishPermission;
    if (!permission) throw new Error("event descriptor unavailable");
    const apiId = `${permission.apiId}@${permission.apiVersion}`;
    const api = own.authority.apis.find((api) => api.apiId === apiId);
    if (!api) throw new Error("event API is not in verified authority");
    await own.authorize(apiId, toCatalogAction(permission));
    const signedEvent: SessionEvent = {
      authorityDigest: own.digest,
      apiId,
      apiGeneration: api.generation,
      acceptedRevision: api.acceptedRevision,
      action: permission.surfaceName,
      subject: event.subject,
      eventId: event.header.id,
      eventTime: event.header.time,
      // Signed now, under the authority current now, however long ago the
      // event was prepared.
      issuedAt: ctx.currentIat(),
    };
    const digest = await sessionEventSigningDigest(
      signedEvent,
      new TextEncoder().encode(event.encodedPayload),
    );
    const proof = base64urlEncode(await ctx.auth.sign(digest));
    own.assertCurrent();
    return {
      proof,
      contextDigest: own.digest,
      event: signedEvent,
      apiGeneration: api.generation,
      acceptedRevision: api.acceptedRevision,
    };
  } finally {
    own.release();
  }
}
