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
import { admittedPolicyCovers } from "../auth/authorization/transport_state.ts";
import { sessionEventSigningDigest } from "../auth/message_digests.ts";
import type {
  OriginalEventPublication,
  SessionEvent,
} from "../auth/protocol_wasm.ts";
import { Backoff, LogLimit } from "../backoff.ts";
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
import {
  TransportGenerationManager,
  type TransportLease,
} from "../transport/generations.ts";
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
  base64urlDecode,
  base64urlEncode,
  encodeRuntimeSchema,
  mapTransportAcquireFailure,
  parseRuntimeSchema,
  requestFailedTransportError,
} from "./wire.ts";

// A serial enqueue chain per connection and descriptor keeps concurrent
// signers in publication order. Sessions do not share sequence state.
type BroadcastPublisher = {
  sequence: bigint;
  pending: Promise<void>;
  sentThisTurn: number;
  nextTurn: Promise<void> | undefined;
};
const broadcasts = new WeakMap<object, Map<string, BroadcastPublisher>>();
const signatureOffset = 84;
const sequenceOffset = 148;
const bodyOffset = 156;
const publicationEncoder = new TextEncoder();

/** Builds a stable event subject, encoded payload, and publish headers. */
export function prepareEvent<TA extends RuntimeApi, TRequests>(
  ctx: SessionContext<TA, TRequests>,
  event: string,
  data: Record<string, unknown>,
): Result<PreparedTrellisEvent, ValidationError | UnexpectedError> {
  return encodePublication(ctx, event, data, false);
}

function encodePublication<TA extends RuntimeApi, TRequests>(
  ctx: SessionContext<TA, TRequests>,
  event: string,
  data: Record<string, unknown>,
  immediate: boolean,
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

    const broadcast = subject.startsWith("broadcast.v1.");
    if (!immediate && broadcast) {
      return err(
        new ValidationError({
          errors: [
            {
              path: "event",
              message: "Broadcasts cannot be prepared for an outbox",
            },
          ],
        }),
      );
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

    // Broadcast carries its proof in the frame and sends no NATS headers.
    const headerRecord: Record<string, string> = {};
    if (!broadcast) {
      const headers = natsHeaders();
      injectTraceContext(createNatsHeaderCarrier(headers));
      for (const [key, value] of headers) {
        headerRecord[key] = value.join(",");
      }
      headerRecord["Trellis-Event-Descriptor"] = eventCtx.descriptorIdentity;
    }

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
  if (event.subject.startsWith("broadcast.v1.")) {
    return AsyncResult.from(
      Promise.resolve(
        err(
          new UnexpectedError({
            cause: new Error("Broadcast cannot be published from an outbox"),
          }),
        ),
      ),
    );
  }
  return dispatch(ctx, event);
}

function dispatch<TA extends RuntimeApi, TRequests>(
  ctx: SessionContext<TA, TRequests>,
  event: PreparedTrellisEvent,
  broadcast?: { sequence: bigint; deadline: number },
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
            "trellis.delivery": broadcast ? "broadcast" : "durable",
            "trellis.outcome": outcome,
          },
        );
      };
      // Generation acquisition and the publish+ack share one deadline.
      const deadlineMs = broadcast?.deadline ?? Date.now() + ctx.timeout;
      let target = event.subject;
      if (broadcast) {
        try {
          const own = ctx.auth.authorityOwner?.own();
          if (!own) throw new Error("publisher authority unavailable");
          try {
            target += "." + own.authority.runtimeId;
          } finally {
            own.release();
          }
        } catch (cause) {
          finish("error");
          return err(new UnexpectedError({ cause }));
        }
      }
      let lease: TransportLease | undefined;
      if (ctx.adaptiveTransport) {
        try {
          lease = await ctx.transport.acquireFor(
            { publish: [target] },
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
        // Signing may read cold authorization material over the network.
        // An event signed after the deadline is never sent: the caller is
        // told it timed out, so it must not be published. Nothing between
        // this check and the publish yields.
        const bytes = publicationEncoder.encode(event.encodedPayload);
        let frame: Uint8Array | undefined;
        if (broadcast) {
          frame = new Uint8Array(bodyOffset + bytes.length);
          new DataView(frame.buffer).setBigUint64(
            sequenceOffset,
            broadcast.sequence,
          );
          frame.set(bytes, bodyOffset);
        }
        const proof = await signedBefore(
          createEventProof(
            ctx,
            event,
            target,
            frame?.subarray(sequenceOffset) ?? bytes,
          ),
          deadlineMs,
        );
        if (!proof || Date.now() >= deadlineMs) {
          finish("error");
          const error = requestFailedTransportError({
            code: "trellis.request.timeout",
            message:
              "The client timed out before signing the event. It was not published.",
            hint: "Publish it again, or allow a longer timeout.",
            subject: event.subject,
            context: { event: event.event, timeoutPhase: "signing" },
          });
          recordRuntimeError(error, {
            surface: "event",
            direction: "publisher",
            operation: event.event,
            phase: "publish",
          });
          return err(error);
        }
        if (frame) {
          const view = new DataView(frame.buffer);
          frame.set(base64urlDecode(proof.contextDigest));
          view.setBigUint64(32, BigInt(proof.apiGeneration));
          view.setBigUint64(40, BigInt(proof.acceptedRevision));
          view.setBigInt64(48, BigInt(proof.event.issuedAt));
          publicationEncoder.encodeInto(
            proof.event.eventId,
            frame.subarray(56, signatureOffset),
          );
          frame.set(proof.signature, signatureOffset);
          (lease?.nc ?? ctx.nats()).publish(target, frame);
          finish("ok");
          return ok(undefined);
        }
        const headers = natsHeaders();
        for (const [key, value] of Object.entries(event.headers)) {
          headers.set(key, value);
        }
        headers.set("Nats-Msg-Id", event.header.id);
        headers.set("Trellis-Event-Time", event.header.time);
        headers.set("Trellis-Event-Descriptor", event.descriptorIdentity);
        headers.set("proof", base64urlEncode(proof.signature));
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
  const prepared = encodePublication(ctx, event, data, true).take();
  if (isErr(prepared)) {
    return AsyncResult.from<
      never,
      | ValidationError
      | TransportError
      | ResourceExhaustedError
      | UnexpectedError
    >(Promise.resolve(prepared));
  }
  if (!prepared.subject.startsWith("broadcast.v1."))
    return publishPreparedEvent(ctx, prepared);
  const channels = broadcasts.get(ctx) ?? new Map<string, BroadcastPublisher>();
  broadcasts.set(ctx, channels);
  const state: BroadcastPublisher = channels.get(event) ?? {
    sequence: 0n,
    pending: Promise.resolve(),
    sentThisTurn: 0,
    nextTurn: undefined,
  };
  channels.set(event, state);
  const deadline = Date.now() + ctx.timeout;
  const result = state.pending.then(async () => {
    // Let Node flush socket writes during a run of immediately ready sends.
    // Wait inside the serial chain, before taking a lease. Sparse sends and
    // the last send in a burst never wait for another publication.
    if (typeof setImmediate === "function") {
      if (state.sentThisTurn >= 8) await state.nextTurn;
      if (state.sentThisTurn++ === 0) {
        state.nextTurn = new Promise<void>((resolve) => {
          setImmediate(() => {
            state.sentThisTurn = 0;
            state.nextTurn = undefined;
            resolve();
          });
        });
      }
    }
    if (state.sequence >= 0xffffffffffffffffn)
      return err(
        new UnexpectedError({
          cause: new Error("broadcast sequence exhausted"),
        }),
      );
    return await dispatch(ctx, prepared, {
      sequence: ++state.sequence,
      deadline,
    });
  });
  state.pending = result.then(
    () => undefined,
    () => undefined,
  );
  return AsyncResult.from(result);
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

        const broadcast = subject.startsWith("broadcast.v1.");
        if (
          broadcast &&
          (opts?.mode === "durable" || opts?.group !== undefined)
        )
          return err(
            new ValidationError({
              errors: [
                { path: "mode", message: "Broadcast has no durable consumer" },
              ],
            }),
          );
        if (broadcast || opts?.mode === "ephemeral") {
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
          return await startEphemeralEvent(
            ctx,
            eventName,
            eventCtx,
            subject,
            fn,
            opts?.signal,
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
    const opened = await openManagedSubscription({
      ctx,
      subject,
      subscribe: (nc) =>
        nc.subscribe(subject, { queue: "trellis.webhooks.decide" }),
      signal,
      label: `webhook-decide:${subject}`,
      taskPrefix: "webhook-decide",
      onMessage: async (msg) => {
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
      },
    });
    const value = opened.take();
    if (isErr(value)) throw value.error;
  });
}

async function startEphemeralEvent<TA extends RuntimeApi, TRequests>(
  ctx: SessionContext<TA, TRequests>,
  event: EventsOf<TA>,
  eventCtx: EventDescriptorOf<TA, EventsOf<TA>>,
  subject: string,
  fn: EventCallback<EventOf<TA, EventsOf<TA>>>,
  signal?: AbortSignal,
): Promise<
  Result<void, AuthError | ValidationError | TransportError | UnexpectedError>
> {
  const broadcast = subject.startsWith("broadcast.v1.");
  const history = new Map<string, { sequence: bigint; until: number }>();
  const drops = new LogLimit();
  const route = broadcast ? subject + ".*" : subject;
  type Frame = { subject: string; data: Uint8Array };
  return await openManagedSubscription({
    ctx,
    subject: route,
    subscribe: (nc): Inbox<Frame | Msg> => {
      if (!broadcast) return nc.subscribe(route);

      // Iterator subscriptions queue in nats.js before the first await. Use
      // a callback so admission precedes verification and handler execution.
      const pending: Frame[] = [];
      let bytes = 0;
      let wake: (() => void) | undefined;
      let closed = false;
      let failure: Error | undefined;
      const finish = (cause?: Error | void) => {
        if (closed) return;
        closed = true;
        if (cause) failure = cause;
        pending.length = 0;
        wake?.();
      };
      const sub = nc.subscribe(route, {
        callback(error, msg) {
          if (error) return finish(error);
          if (closed || msg.headers || msg.data.byteLength <= bodyOffset)
            return;
          const size = msg.data.byteLength;
          if (pending.length >= 64 || bytes + size > 8 * 1024 * 1024) {
            const held = drops.admit();
            if (held !== undefined)
              ctx.log.warn(
                { subject: route, size, held },
                "Broadcast inbox full, dropped incoming message",
              );
            return;
          }
          // Do not retain a view into a shared transport buffer.
          pending.push({
            subject: msg.subject,
            data: new Uint8Array(msg.data),
          });
          bytes += size;
          wake?.();
          wake = undefined;
        },
      });
      void sub.closed.then(finish);
      return {
        unsubscribe() {
          finish();
          sub.unsubscribe();
        },
        async *[Symbol.asyncIterator]() {
          try {
            while (!closed) {
              const next = pending.shift();
              if (next) {
                bytes -= next.data.byteLength;
                yield next;
              } else {
                await new Promise<void>((resolve) => {
                  wake = resolve;
                });
              }
            }
            if (failure) throw failure;
          } finally {
            finish();
            sub.unsubscribe();
          }
        },
      };
    },
    signal,
    label: `event:${String(event)}`,
    taskPrefix: `event:${String(event)}`,
    onMessage: async (msg) => {
      let message: Pick<Msg, "subject" | "headers" | "json">;
      if (!("json" in msg)) {
        const owner = ctx.auth.authorityOwner;
        const permission = eventCtx.publishPermission;
        const frame = msg.data;
        if (!owner || !permission) return;
        const view = new DataView(
          frame.buffer,
          frame.byteOffset,
          frame.byteLength,
        );
        const issuedAt = Number(view.getBigInt64(48));
        const sequence = view.getBigUint64(sequenceOffset);
        if (issuedAt < 0 || issuedAt > 8640000000000 || !sequence) return;
        const eventTime = new Date(issuedAt * 1000).toISOString();
        const eventId = new TextDecoder().decode(
          frame.subarray(56, signatureOffset),
        );
        const action = toCatalogAction(permission);
        let runtime: string;
        try {
          const caller = await owner.verifyEvent(
            {
              authorityDigest: base64urlEncode(frame.subarray(0, 32)),
              apiId: `${permission.apiId}@${permission.apiVersion}`,
              apiGeneration: String(view.getBigUint64(32)),
              acceptedRevision: String(view.getBigUint64(40)),
              action: action.name,
              subject: msg.subject,
              eventId,
              eventTime,
              issuedAt,
            },
            frame.subarray(sequenceOffset),
            base64urlEncode(frame.subarray(signatureOffset, sequenceOffset)),
            action,
          );
          runtime = caller.runtimeId;
        } catch {
          return;
        }
        if (msg.subject !== subject + "." + runtime) return;
        const policy = owner.policy();
        if (history.size >= policy.maximumEntries) {
          for (const [key, record] of history)
            if (record.until < policy.nowUnixSeconds) history.delete(key);
          if (history.size >= policy.maximumEntries && !history.has(runtime))
            return;
        }
        const previous = history.get(runtime);
        if (previous && sequence <= previous.sequence) return;
        history.set(runtime, {
          sequence,
          until: Math.max(
            previous?.until ?? 0,
            issuedAt + policy.allowedClockSkewSeconds,
          ),
        });
        const headers = natsHeaders();
        headers.set("Nats-Msg-Id", eventId);
        headers.set("Trellis-Event-Time", eventTime);
        message = {
          subject: msg.subject,
          headers,
          json: () =>
            JSON.parse(
              new TextDecoder("utf-8", { fatal: true }).decode(
                frame.subarray(bodyOffset),
              ),
            ),
        };
      } else {
        message = msg;
        const proofResult = await validateEventProof(ctx, event, eventCtx, msg);
        const proofValue = proofResult.take();
        if (isErr(proofValue)) {
          ctx.log.warn(
            { error: proofValue.error, event, subject: msg.subject },
            "Event auth validation failed",
          );
          return;
        }
      }
      const parsedEvent = parseEventMessage(ctx, event, eventCtx, message);
      const m = parsedEvent.take();
      if (isErr(m)) {
        ctx.log.error({ error: m.error }, "Event validation failed");
        recordRuntimeError(m.error, {
          surface: "event",
          direction: "consumer",
          operation: String(event),
          phase: "input_validation",
        });
        return;
      }

      const handlerResult = await invokeEventHandler(ctx, {
        event,
        payload: m,
        mode: "ephemeral",
        message,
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
          traceId: traceIdFromTraceparent(message.headers?.get("traceparent")),
          extra: {
            event_id: eventHeaderId(message.headers),
            subject: msg.subject,
          },
        });
      }
    },
  });
}

function sleepAbortable(ms: number, signal: AbortSignal): Promise<void> {
  if (signal.aborted) return Promise.resolve();
  return new Promise<void>((resolve) => {
    const finish = () => {
      clearTimeout(timer);
      signal.removeEventListener("abort", finish);
      resolve();
    };
    const timer = setTimeout(finish, ms);
    signal.addEventListener("abort", finish, { once: true });
  });
}

function waitForDifferentPublication(
  manager: TransportGenerationManager,
  previousId: number,
  signal: AbortSignal,
): Promise<void> {
  if (signal.aborted || manager.isClosed()) return Promise.resolve();
  return new Promise<void>((resolve) => {
    let settled = false;
    let unpublish: (() => void) | undefined;
    const finish = () => {
      if (settled) return;
      settled = true;
      signal.removeEventListener("abort", finish);
      unpublish?.();
      resolve();
    };
    signal.addEventListener("abort", finish, { once: true });
    unpublish = manager.subscribePublication((publishedId) => {
      if (publishedId !== previousId) finish();
    });
    if (settled) unpublish();
  });
}

type Inbox<T> = AsyncIterable<T> & { unsubscribe(): void };

async function openManagedSubscription<
  TA extends RuntimeApi,
  TRequests,
  T,
>(args: {
  ctx: SessionContext<TA, TRequests>;
  subject: string;
  subscribe: (nc: NatsConnection) => Inbox<T>;
  signal?: AbortSignal;
  label: string;
  taskPrefix: string;
  onMessage: (msg: T) => Promise<void>;
}): Promise<
  Result<void, AuthError | ValidationError | TransportError | UnexpectedError>
> {
  const { ctx, subject, subscribe, signal, label, taskPrefix, onMessage } =
    args;
  if (signal?.aborted) return ok(undefined);

  const manager =
    ctx.adaptiveTransport && ctx.transport instanceof TransportGenerationManager
      ? ctx.transport
      : undefined;

  if (!manager) {
    let lease: TransportLease | undefined;
    if (ctx.adaptiveTransport) {
      try {
        lease = await ctx.transport.acquireFor(
          { subscribe: [subject] },
          {
            ...(signal ? { signal } : {}),
            deadlineMs: Date.now() + ctx.timeout,
          },
        );
      } catch (cause) {
        return err(mapTransportAcquireFailure({ subject, cause }));
      }
    }
    const nc = lease?.nc ?? ctx.nats();
    let sub: Inbox<T> | undefined;
    try {
      sub = subscribe(nc);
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
      await nc.flush();
    } catch (cause) {
      sub?.unsubscribe();
      lease?.release();
      return err(
        new UnexpectedError({
          cause,
          context: { label, subject },
        }),
      );
    }
    const task = AsyncResult.try(async () => {
      try {
        for await (const msg of sub) {
          await onMessage(msg);
        }
      } finally {
        lease?.release();
      }
    });
    ctx.tasks.add(`${taskPrefix}:${ulid()}`, task);
    return ok(undefined);
  }

  let initialLease: TransportLease;
  try {
    initialLease = await manager.acquireFor(
      { subscribe: [subject] },
      {
        ...(signal ? { signal } : {}),
        deadlineMs: Date.now() + ctx.timeout,
      },
    );
  } catch (cause) {
    return err(mapTransportAcquireFailure({ subject, cause }));
  }

  const initialGen = manager
    .readyGenerations()
    .find((generation) => generation.nc === initialLease.nc);
  if (
    initialGen &&
    !(await admittedPolicyCovers(
      initialGen.admittedPolicy,
      { subscribe: [subject] },
      ctx.currentIat(),
    ))
  ) {
    initialLease.release();
    return err(
      new AuthError({
        reason: "insufficient_permissions",
        message: `subscription for '${subject}' is not authorized by current transport policy`,
        context: { label, subject },
      }),
    );
  }

  let initialSub: Inbox<T> | undefined;
  const abortInitialFlush = () => initialSub?.unsubscribe();
  try {
    initialSub = subscribe(initialLease.nc);
    if (signal?.aborted) {
      initialSub.unsubscribe();
      initialLease.release();
      return ok(undefined);
    }
    signal?.addEventListener("abort", abortInitialFlush, { once: true });
    // The broker has the subscription once a round trip returns, so an
    // event published after this resolves, from any connection, arrives.
    await initialLease.nc.flush();
    if (signal?.aborted) {
      initialSub.unsubscribe();
      initialLease.release();
      return ok(undefined);
    }
  } catch (cause) {
    initialSub?.unsubscribe();
    initialLease.release();
    return err(
      new UnexpectedError({
        cause,
        context: { label, subject },
      }),
    );
  } finally {
    signal?.removeEventListener("abort", abortInitialFlush);
  }

  const task = AsyncResult.try(async () => {
    const stopController = new AbortController();
    const stopSignal = stopController.signal;
    const onExternalAbort = () => stopController.abort(signal?.reason);
    if (signal) {
      if (signal.aborted) {
        stopController.abort(signal.reason);
      } else {
        signal.addEventListener("abort", onExternalAbort, { once: true });
      }
    }
    const unsubscribeClose = manager.subscribeClose(() =>
      stopController.abort(new Error("transport closed")),
    );

    const backoff = new Backoff(250, 10_000);
    const logLimit = new LogLimit(60_000);
    let active:
      | {
          lease: TransportLease;
          sub: Inbox<T>;
          generationId: number | undefined;
        }
      | undefined = {
      lease: initialLease,
      sub: initialSub,
      generationId: initialGen?.id,
    };
    let reattaching = false;

    try {
      while (!stopSignal.aborted && !manager.isClosed()) {
        if (!active) {
          let lease: TransportLease | undefined;
          try {
            lease = await manager.acquireFor(
              { subscribe: [subject] },
              { signal: stopSignal, background: true },
            );
            if (stopSignal.aborted || manager.isClosed()) {
              lease.release();
              break;
            }
            const generation = manager
              .readyGenerations()
              .find((candidate) => candidate.nc === lease!.nc);
            if (!generation || lease.nc.isClosed()) {
              lease.release();
              await sleepAbortable(backoff.failed(), stopSignal);
              continue;
            }
            if (
              !(await admittedPolicyCovers(
                generation.admittedPolicy,
                { subscribe: [subject] },
                ctx.currentIat(),
              ))
            ) {
              lease.release();
              const held = logLimit.admit();
              if (held !== undefined) {
                ctx.log.warn(
                  {
                    subject,
                    label,
                    generationId: generation.id,
                    ...(held > 0 ? { held } : {}),
                  },
                  "Subscription authority unavailable on current generation; waiting for authorized generation",
                );
              }
              await waitForDifferentPublication(
                manager,
                generation.id,
                stopSignal,
              );
              continue;
            }
            const sub = subscribe(lease.nc);
            const abortFlush = () => sub.unsubscribe();
            stopSignal.addEventListener("abort", abortFlush, { once: true });
            try {
              if (stopSignal.aborted) {
                sub.unsubscribe();
                lease.release();
                break;
              }
              await lease.nc.flush();
            } catch (cause) {
              sub.unsubscribe();
              lease.release();
              throw cause;
            } finally {
              stopSignal.removeEventListener("abort", abortFlush);
            }
            if (stopSignal.aborted || manager.isClosed()) {
              sub.unsubscribe();
              lease.release();
              break;
            }
            backoff.succeeded();
            if (reattaching && logLimit.recovered()) {
              ctx.log.info(
                { subject, label, generationId: generation.id },
                "Subscription reattached after transport recovery",
              );
            }
            reattaching = false;
            active = { lease, sub, generationId: generation.id };
          } catch (cause) {
            lease?.release();
            if (stopSignal.aborted || manager.isClosed()) break;
            const held = logLimit.admit();
            if (held !== undefined) {
              ctx.log.warn(
                {
                  error: cause,
                  subject,
                  label,
                  ...(held > 0 ? { held } : {}),
                },
                "Subscription reattach failed; retrying",
              );
            }
            await sleepAbortable(backoff.failed(), stopSignal);
            continue;
          }
        }

        const { lease, sub, generationId } = active;
        active = undefined;
        const closeSub = () => sub.unsubscribe();
        stopSignal.addEventListener("abort", closeSub, { once: true });
        const unpublish = manager.subscribePublication((publishedId) => {
          if (
            publishedId !== undefined &&
            generationId !== undefined &&
            publishedId !== generationId
          ) {
            closeSub();
          }
        });
        if (stopSignal.aborted || lease.nc.isClosed()) {
          closeSub();
        }
        try {
          for await (const msg of sub) {
            if (stopSignal.aborted) break;
            await onMessage(msg);
          }
        } catch (cause) {
          if (!stopSignal.aborted && !manager.isClosed()) {
            const held = logLimit.admit();
            if (held !== undefined) {
              ctx.log.warn(
                {
                  error: cause,
                  subject,
                  label,
                  ...(held > 0 ? { held } : {}),
                },
                "Subscription interrupted; reattaching",
              );
            }
          }
        } finally {
          unpublish();
          stopSignal.removeEventListener("abort", closeSub);
          sub.unsubscribe();
          lease.release();
        }
        reattaching = true;
      }
    } finally {
      if (active) {
        active.sub.unsubscribe();
        active.lease.release();
      }
      unsubscribeClose();
      signal?.removeEventListener("abort", onExternalAbort);
    }
  });

  ctx.tasks.add(`${taskPrefix}:${ulid()}`, task);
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
  target: string,
  payload: Uint8Array,
): Promise<{
  signature: Uint8Array;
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
      subject: target,
      eventId: event.header.id,
      eventTime: event.header.time,
      // Signed now, under the authority current now, however long ago the
      // event was prepared.
      issuedAt: ctx.currentIat(),
    };
    if (target !== event.subject)
      signedEvent.eventTime = new Date(
        signedEvent.issuedAt * 1000,
      ).toISOString();
    const digest = await sessionEventSigningDigest(
      signedEvent,
      payload,
      target !== event.subject ? permission : undefined,
    );
    const signature = await ctx.auth.sign(digest);
    own.assertCurrent();
    return {
      signature,
      contextDigest: own.digest,
      event: signedEvent,
      apiGeneration: api.generation,
      acceptedRevision: api.acceptedRevision,
    };
  } finally {
    own.release();
  }
}
