import type { LiveDesc } from "../participant_runtime/api.ts";
import { base64urlDecode, base64urlEncode } from "../auth/utils.ts";
import { checkAhead } from "./proof_pool.ts";
import type { RequestProofResult } from "../session/context.ts";
import {
  headers as natsHeaders,
  type Msg,
  type NatsConnection,
  type Subscription,
} from "@nats-io/nats-core";
import { TransportError } from "../errors/TransportError.ts";
import { SERVICE_AVAILABILITY_WAIT_MS } from "../session/wire.ts";
import { encodeEventSubjectParameterToken } from "../helpers.ts";
import {
  DATA_PREFIX_BYTES,
  MAX_GROUP,
  MAX_GROUP_BYTES,
  DATA_TRAILER_BYTES,
  liveConstants,
  type LiveFrameWire,
  type LiveControlResponse,
  liveDataSubject,
  liveDataSubscription,
  liveGenerateNonce,
  liveNegotiateMaxDataBodyBytes,
  liveObserveSubject,
  type LiveOfferWire,
  liveParseControlResponse,
  liveParseFrame,
  liveParseOffer,
  liveVerifyServerProof,
  CREDIT_BYTES,
  liveCreditProofDigest,
} from "./protocol.ts";
import type { CatalogActionIdentity } from "../auth/protocol_wasm.ts";
import type { SessionAuthorityOwner } from "../auth/authority.ts";
import type { LiveTelemetryOwner } from "./telemetry.ts";
import {
  authorityLostEnd,
  authorityLostFrom,
  LiveAuthorityGuard,
  type LiveAuthorityLost,
  type PinnedPeerIdentity,
} from "./authority.ts";
import {
  type LiveClock,
  LiveDeadlines,
  productionLiveClock,
} from "./deadlines.ts";
import { ConsumerCore, LiveSubscription } from "./subscription.ts";
import {
  LiveCancellation,
  type LiveCloseReceipt,
  LiveEnd,
  LiveStreamError,
} from "./types.ts";
import type { LiveSessionManager } from "./manager.ts";
import { Backoff } from "../backoff.ts";

export const LIVE_VERSION = "trellis.live.v1";

const C = liveConstants();

/** Live session kind advertised on a signed offer. */
export type LiveSessionKind = "standalone" | "operation";

/** Independently resolved binding and identity for one live open. */
export type LiveOpenAuthority = {
  cache: SessionAuthorityOwner;
  apiId: string;
  /** Exact descriptor-derived Subscribe or Observe permission atom. */
  action: CatalogActionIdentity;
  /** Opener's actual current installed context digest. */
  localContextDigest: string;
  /** For established Operation observation only; canonical new openings select no deployment. */
  expectedDeploymentId?: string;
};

/** Host dependencies supplied by the owning connection. */
export type LiveOpenHost<T> = {
  nats: NatsConnection;
  inboxPrefix: string;
  timeoutMs: number;
  sessionKey: string;
  live: LiveSessionManager;
  createRequestProof: (
    subject: string,
    payload: string,
    reply: string,
  ) => Promise<RequestProofResult>;
  /** Sign one 32-byte digest with this caller's session key. */
  sign: (digest: Uint8Array) => Uint8Array | Promise<Uint8Array>;
  /** Mandatory selected binding and retained-authority inputs. */
  authority: LiveOpenAuthority;
  decodeEvent: (value: unknown) => T | undefined;
  /** Internal monotonic clock; production connections omit it. */
  clock?: LiveClock;
};

/** Read the three exact, singleton proof fields in one pass over NATS headers. */
function serverProofHeaders(headers: Msg["headers"]) {
  if (!headers) return;
  let contextDigest, sessionKey, proof;
  for (const [name, values] of headers) {
    switch (name) {
      case "authorization-context":
        if (values.length !== 1 || contextDigest !== undefined) return;
        contextDigest = values[0];
        break;
      case "session-key":
        if (values.length !== 1 || sessionKey !== undefined) return;
        sessionKey = values[0];
        break;
      case "trellis-live-proof":
        if (values.length !== 1 || proof !== undefined) return;
        proof = values[0];
        break;
    }
  }
  if (contextDigest && sessionKey && proof)
    return { contextDigest, sessionKey, proof };
}

function inbox(prefix: string): string {
  return `${prefix}.${liveGenerateNonce("open")}`;
}

/** Restore the ordinary request headers for verification. */
export function proofHeaders(
  proof: Omit<RequestProofResult, "payloadBytes" | "requestProofDigest">,
  sessionKey: string,
) {
  const headers = natsHeaders();
  headers.append("proof", proof.proof);
  headers.append("iat", String(proof.iat));
  headers.append("request-id", proof.requestId);
  headers.append("Trellis-Session-Request", JSON.stringify(proof.request));
  headers.append("authorization-context", proof.contextDigest);
  headers.append("session-key", sessionKey);
  headers.append("Trellis-Api-Generation", proof.request.apiGeneration);
  headers.append("Trellis-Accepted-Revision", proof.request.acceptedRevision);
  return headers;
}

function sleepUntil(clock: LiveClock, deadlineMs: number): Promise<void> {
  return new Promise((resolve) => {
    const clear = clock.scheduleAt(deadlineMs, () => {
      clear();
      resolve();
    });
  });
}

async function withTimeout<U>(
  clock: LiveClock,
  timeoutMs: number,
  work: Promise<U>,
): Promise<U | undefined> {
  let clear: (() => void) | undefined;
  const timeout = new Promise<undefined>((resolve) => {
    clear = clock.scheduleAt(clock.nowMs() + timeoutMs, () =>
      resolve(undefined),
    );
  });
  try {
    return await Promise.race([work, timeout]);
  } finally {
    clear?.();
  }
}

async function request(
  host: LiveOpenHost<unknown>,
  subject: string,
  payload: string,
  deadlineMs: number,
): Promise<{ msg: Msg; requestId: string }> {
  const reply = inbox(host.inboxPrefix);
  const proof = await host.createRequestProof(subject, payload, reply);
  const headers = proofHeaders(proof, host.sessionKey);
  // The request proof pins the exact public authority digest. Large
  // openings and authorities keep using the registry.
  if (subject.startsWith("live.v1.route.")) {
    const hint = host.authority.cache.openingAuthority(proof.contextDigest);
    if (
      hint &&
      proof.payloadBytes.length + hint.length + 4096 <=
        (host.nats.info?.max_payload ?? 0)
    )
      headers.append("trellis-live-authority", hint);
  }
  const clock = host.clock ?? productionLiveClock;
  const sub = host.nats.subscribe(reply);
  const replies = sub[Symbol.asyncIterator]();
  // The opening is sent again only when the broker reports that no provider
  // received it, as for requests.
  const waitUntil = Math.min(
    clock.nowMs() + SERVICE_AVAILABILITY_WAIT_MS,
    deadlineMs,
  );
  // Cover a provider still restoring subscriptions. Only a broker
  // no-responders reply permits another attempt with the same opening.
  // Check more frequently while intake is returning. Space the later
  // retries out to keep eight pauses and 320 ms of total sleep.
  const shortRetries = [20, 20, 20, 20, 60, 60, 60, 60];
  const pause = new Backoff(80, 1_000);
  try {
    let received: Msg | undefined;
    for (;;) {
      // Proof creation or a late resend timer can run past the deadline. An
      // opening sent then would reserve a provider session for a caller that
      // has already been told it timed out, so it is not sent.
      if (clock.nowMs() >= deadlineMs) {
        throw new LiveStreamError(
          "setup_timeout",
          "live opening reservation elapsed",
        );
      }
      host.nats.publish(subject, proof.payloadBytes, {
        headers,
        reply,
      });
      received = await withTimeout(
        clock,
        Math.min(host.timeoutMs, Math.max(1, deadlineMs - clock.nowMs())),
        replies.next().then((next) => (next.done ? undefined : next.value)),
      );
      if (received?.headers?.code !== 503) break;
      const retryAt = clock.nowMs() + (shortRetries.shift() ?? pause.failed());
      if (retryAt >= waitUntil) break;
      await sleepUntil(clock, retryAt);
    }
    if (!received) {
      throw new LiveStreamError("setup_timeout", "live request timed out");
    }
    if (received.headers?.code === 503) {
      throw new TransportError({
        code: "trellis.request.unavailable",
        message: "Trellis could not reach the requested service.",
        hint: "Check that the target service is installed and reachable, then try again.",
        context: { subject, noResponders: true },
      });
    }
    return { msg: received, requestId: proof.requestId };
  } finally {
    sub.unsubscribe();
  }
}

/** Open one live Live session and return a prepared handle. */
export async function openLive<T>(
  host: LiveOpenHost<T>,
  subject: string,
  inputJson: string,
  delivery?: LiveDesc["delivery"],
): Promise<LiveSubscription<T>> {
  const openId = liveGenerateNonce("open");
  const maxPayload = Number(host.nats.info?.max_payload ?? C.windowBytes);
  const body = JSON.stringify({
    format: LIVE_VERSION,
    type: "open",
    openId,
    receiveMaxPayloadBytes: maxPayload,
    input: JSON.parse(inputJson),
  });
  return await openLiveSession(
    host,
    subject,
    subject,
    "standalone",
    body,
    openId,
    delivery,
  );
}

/** Open one Operation-watch live session on the existing control route. */
export async function openLiveOperationWatch<T>(
  host: LiveOpenHost<T>,
  operationSubject: string,
  controlSubject: string,
  args: { operationId: string; includeUpdates?: boolean },
): Promise<LiveSubscription<T>> {
  const openId = liveGenerateNonce("open");
  const maxPayload = Number(host.nats.info?.max_payload ?? C.windowBytes);
  const body = JSON.stringify({
    action: "watch",
    operationId: args.operationId,
    ...(args.includeUpdates ? { includeUpdates: true } : {}),
    observation: {
      format: LIVE_VERSION,
      type: "open",
      openId,
      receiveMaxPayloadBytes: maxPayload,
    },
  });
  return await openLiveSession(
    host,
    controlSubject,
    operationSubject,
    "operation",
    body,
    openId,
  );
}

type ConsumerSession = {
  seq: bigint;
  endReceipt?: Promise<LiveCloseReceipt>;
};

async function openLiveSession<T>(
  host: LiveOpenHost<T>,
  requestSubject: string,
  expectedBaseSubject: string,
  expectedKind: LiveSessionKind,
  body: string,
  openId: string,
  delivery?: LiveDesc["delivery"],
): Promise<LiveSubscription<T>> {
  if (!host.live.isAvailable()) {
    throw new LiveStreamError("disconnected", "live manager is unavailable");
  }
  const clock = host.clock ?? productionLiveClock;
  // The local opening/reservation budget starts before the opening exchange
  // and does not restart when the first next() runs.
  const startedMs = clock.nowMs();
  const deadline = startedMs + C.openReservationMs;
  const permit = host.live.admitConsumer();
  let localGuard: LiveAuthorityGuard | undefined;
  let providerGuard: LiveAuthorityGuard | undefined;
  let deliverySub: Subscription | undefined;
  try {
    const retainedLocal = await LiveAuthorityGuard.retain(
      host.authority.cache,
      host.authority.localContextDigest,
      {
        kind: "observer",
        apiId: host.authority.apiId,
        action: host.authority.action,
      },
    );
    localGuard = retainedLocal;
    // SUB and OPEN share one connection. Until the signed offer pins the
    // exact sender and session, hold only bounded control candidates.
    const ingress = new MsgIngress();
    deliverySub = host.nats.subscribe(
      liveDataSubscription(retainedLocal.identity.runtimeId, openId),
      {
        callback: (error, msg) => {
          if (error) ingress.close(error);
          else ingress.push(msg);
        },
      },
    );
    // The opening exchange is a request, so the caller's timeout bounds it as
    // it bounds any other request; activation keeps the full reservation.
    const response = await request(
      host,
      requestSubject,
      body,
      Math.min(deadline, startedMs + host.timeoutMs),
    );
    const verified = await verifyOffer(
      host,
      expectedBaseSubject,
      openId,
      expectedKind,
      response.msg,
      response.requestId,
      deadline,
      retainedLocal,
    );
    const retainedProvider = verified.providerGuard;
    providerGuard = retainedProvider;
    const offer = verified.offer;
    const core = new ConsumerCore<T>(offer.sessionId, expectedKind, delivery);
    ingress.subject = offer.dataSubject;
    const cancellation = new LiveCancellation();
    const session: ConsumerSession = { seq: 0n };
    const closeFn = async (): Promise<LiveCloseReceipt> => {
      if (core.committedEnd()?.isComplete() && session.endReceipt) {
        return session.endReceipt;
      }
      try {
        return await closeExchange(
          host,
          offer,
          core,
          session,
          clock,
          retainedProvider,
        );
      } finally {
        retainedLocal.release();
        retainedProvider.release();
      }
    };
    const reconcileFence = async (): Promise<LiveEnd | undefined> => {
      const localLost = await retainedLocal.reconcile();
      if (localLost) return authorityLostEnd(localLost);
      const peerLost = await retainedProvider.reconcile();
      if (peerLost) return authorityLostEnd(peerLost);
      return undefined;
    };
    const subscription = new LiveSubscription(
      core,
      cancellation,
      closeFn,
      {
        [Symbol.dispose]() {
          // On normal completion the pump still owns the receipt exchange.
          if (!core.committedEnd()?.isComplete()) permit[Symbol.dispose]();
        },
      },
      () =>
        core.committedEnd() ||
        (retainedLocal.isCurrent() && retainedProvider.isCurrent())
          ? undefined
          : reconcileFence(),
    );
    permit.attach(() => {
      subscription.fence();
      void subscription
        .close()
        .orThrow()
        .catch(() => {
          // Connection teardown may prevent remote confirmation; cleanup is bounded.
        });
    });
    void runPump(
      ingress,
      host,
      core,
      cancellation,
      offer,
      session,
      clock,
      deadline,
      retainedLocal,
      retainedProvider,
    )
      .catch((error) => {
        // Defensive: a pump rejection outside its own terminal paths must still
        // commit one bounded end rather than surfacing as an unhandled promise.
        core.commitEnd(
          new LiveEnd(
            "disconnected",
            new LiveStreamError("disconnected", String(error)),
          ),
        );
      })
      .finally(() => {
        deliverySub?.unsubscribe();
        if (!cancellation.aborted || core.committedEnd()?.isComplete()) {
          retainedLocal.release();
          retainedProvider.release();
          permit[Symbol.dispose]();
        }
        core.cleanupFinished();
      });
    return subscription;
  } catch (cause) {
    deliverySub?.unsubscribe();
    localGuard?.release();
    providerGuard?.release();
    permit[Symbol.dispose]();
    throw cause;
  }
}

/** Map one guard-retention failure into a bounded setup error. */
function guardSetupError(lost: LiveAuthorityLost): LiveStreamError {
  const end = authorityLostEnd(lost);
  return (
    end.error ??
    new LiveStreamError(
      lost === "expired"
        ? "authorization_expired"
        : "authorization_unavailable",
      `live authority is not usable: ${lost}`,
    )
  );
}

/** The opener's pinned local identity used to bind an offer's consumer tuple. */
type OfferClaimLocal = PinnedPeerIdentity;

/**
 * Verify the deployment and consumer claims of a parsed, proof-verified live
 * offer against the independently selected provider binding and the opener's
 * pinned local identity. This is the production decision; its tests call the
 * same function.
 */
export function verifyOfferClaims(args: {
  offer: LiveOfferWire;
  localContextDigest: string | undefined;
  local: OfferClaimLocal;
}): void {
  const { offer, local } = args;
  // The offered consumer tuple must be the opener's actual current local
  // identity, resolved before the offer was accepted.
  if (
    !args.localContextDigest ||
    offer.consumer.connectionId !== local.runtimeId ||
    offer.consumer.sessionKey !==
      encodeEventSubjectParameterToken(local.sessionPublicKey) ||
    offer.consumer.principalId !== local.principalId ||
    Object.entries(local.binding).some(
      ([key, value]) => Reflect.get(offer.consumer.binding, key) !== value,
    ) ||
    Object.keys(local.binding).length !==
      Object.keys(offer.consumer.binding).length
  ) {
    throw new LiveStreamError(
      "protocol_error",
      "offer consumer does not match the opening caller",
    );
  }
}

async function verifyOffer(
  host: LiveOpenHost<unknown>,
  baseSubject: string,
  openId: string,
  expectedKind: LiveSessionKind,
  response: Msg,
  requestId: string,
  deadlineMs: number,
  localGuard: LiveAuthorityGuard,
): Promise<{ offer: LiveOfferWire; providerGuard: LiveAuthorityGuard }> {
  let offer: LiveOfferWire;
  try {
    offer = liveParseOffer(response.data);
  } catch {
    // A signed open-error or any non-offer body is a setup failure.
    const decoded = safeCode(response.data);
    throw new LiveStreamError(
      decoded ?? "invalid_request",
      `live open rejected with '${decoded ?? "invalid_request"}'`,
    );
  }
  if (offer.kind !== expectedKind) {
    throw new LiveStreamError("protocol_error", "offer session kind mismatch");
  }
  if (offer.openId !== openId) {
    throw new LiveStreamError(
      "protocol_error",
      "offer answers a different logical open",
    );
  }
  if (offer.requestId !== requestId) {
    throw new LiveStreamError(
      "protocol_error",
      "offer answers a different opening request",
    );
  }
  const signed = serverProofHeaders(response.headers);
  if (!signed) {
    throw new LiveStreamError(
      "protocol_error",
      "offer omitted or duplicated proof headers",
    );
  }
  const { contextDigest, sessionKey, proof } = signed;
  await liveVerifyServerProof(
    proof,
    contextDigest,
    response.subject,
    response.data,
    sessionKey,
  );
  if (
    encodeEventSubjectParameterToken(sessionKey) !== offer.provider.sessionKey
  ) {
    throw new LiveStreamError(
      "protocol_error",
      "offer signer does not match its advertised identity",
    );
  }
  const authority = host.authority;
  // Bind every advertised provider field to the verified signed context and
  // retain that evidence for the whole session.
  let providerGuard: LiveAuthorityGuard;
  // Hints replace only the two immutable registry reads. Verify against the
  // signed context digest, then its certified provider binding, as usual.
  const hint = (name: string) => {
    const values = response.headers?.values(name);
    if (!values?.length) return undefined;
    if (
      values.length !== 1 ||
      values[0].length > 32 * 1024 ||
      !/^[A-Za-z0-9_-]+$/.test(values[0])
    )
      throw new LiveStreamError(
        "protocol_error",
        "invalid offer evidence header",
      );
    return base64urlDecode(values[0]);
  };
  const provider = await authority.cache.peer(
    contextDigest,
    hint("trellis-live-authority"),
  );
  try {
    const binding = provider.authority.binding;
    if (
      (binding.kind !== "service" && binding.kind !== "device") ||
      binding.participantId !== offer.provider.participantId ||
      binding.deploymentId !== offer.provider.deploymentId ||
      (authority.expectedDeploymentId !== undefined &&
        binding.deploymentId !== authority.expectedDeploymentId) ||
      binding.instanceId !== offer.provider.instanceId
    ) {
      throw new LiveStreamError(
        "protocol_error",
        "offer provider binding mismatch",
      );
    }
    providerGuard = await LiveAuthorityGuard.retain(
      authority.cache,
      contextDigest,
      {
        kind: "peer-provider",
        apiId: authority.apiId,
        generation:
          localGuard.apis.find((api) => api.apiId === authority.apiId)
            ?.generation ?? "",
        action: authority.action,
        expected: {
          runtimeId: offer.provider.connectionId,
          sessionPublicKey: sessionKey,
          principalId: offer.provider.principalId,
          binding,
        },
      },
      undefined,
      { certificate: hint("trellis-live-certificate") },
    );
  } catch (error) {
    throw guardSetupError(authorityLostFrom(error) ?? "unavailable");
  } finally {
    provider.release();
  }
  try {
    const clock = host.clock ?? productionLiveClock;
    if (clock.nowMs() >= deadlineMs) {
      throw new LiveStreamError(
        "setup_timeout",
        "live opening reservation elapsed",
      );
    }
    // Any provider certified for this logical API may answer the opening.
    // The established session then pins that authenticated owner's identity.
    verifyOfferClaims({
      offer,
      localContextDigest: authority.localContextDigest,
      local: localGuard.identity,
    });
    if (
      liveDataSubject(
        offer.provider.connectionId,
        offer.consumer.connectionId,
        openId,
        offer.sessionId,
      ) !== offer.dataSubject
    ) {
      throw new LiveStreamError(
        "protocol_error",
        "offer data subject is not canonical",
      );
    }
    if (
      liveObserveSubject(
        offer.baseSubject,
        offer.provider.connectionId,
        offer.sessionId,
      ) !== offer.controlSubject
    ) {
      throw new LiveStreamError(
        "protocol_error",
        "offer control subject is not canonical",
      );
    }
    if (offer.baseSubject !== baseSubject) {
      throw new LiveStreamError(
        "protocol_error",
        "offer base subject does not match",
      );
    }
    if (
      offer.limits.windowFrames !== C.windowFrames ||
      offer.limits.windowBytes !== C.windowBytes
    ) {
      throw new LiveStreamError(
        "protocol_error",
        "offer limits do not match the shared protocol",
      );
    }
    // Validate the advertised DATA body bound against what the consumer can
    // establish locally; the provider's broker limit is never inferred from
    // the consumer's own connection.
    const consumerMaxPayload = Number(host.nats.info?.max_payload ?? 0);
    if (consumerMaxPayload <= 0) {
      throw new LiveStreamError(
        "protocol_error",
        "consumer NATS payload limit is unavailable",
      );
    }
    const advertised = offer.limits.maxDataBodyBytes;
    let localCeiling: number;
    try {
      localCeiling = liveNegotiateMaxDataBodyBytes(
        consumerMaxPayload,
        consumerMaxPayload,
      );
    } catch {
      throw new LiveStreamError(
        "protocol_error",
        "consumer NATS payload limit is too small for live data",
      );
    }
    if (
      !Number.isSafeInteger(advertised) ||
      advertised <= 0 ||
      advertised > localCeiling
    ) {
      throw new LiveStreamError(
        "protocol_error",
        "offer DATA body limit is not independently acceptable",
      );
    }
    return { offer, providerGuard };
  } catch (error) {
    providerGuard.release();
    throw error;
  }
}

function safeCode(raw: Uint8Array): string | undefined {
  try {
    const value = JSON.parse(new TextDecoder().decode(raw)) as {
      code?: string;
    };
    return typeof value.code === "string" ? value.code : undefined;
  } catch {
    return undefined;
  }
}

// NATS creates a new payload view on each access. Use one for accounting,
// parsing and signature verification, and defer header decoding to the pump.
type IncomingFrame = {
  msg: Msg;
  data: Uint8Array;
  checked?: Promise<boolean | undefined>;
};

/** Bounded callback ingress preserving delivery order. */
class MsgIngress {
  #queue: IncomingFrame[] = [];
  subject?: string;
  start?: (frame: IncomingFrame) => void;
  overflow?: () => void;
  readonly ended = Promise.withResolvers<void>();
  #bytes = 0;
  #closed = false;
  #failure: unknown;
  onReady?: () => void;

  get closed(): boolean {
    return this.#closed;
  }

  push(msg: Msg): void {
    if (this.#closed || (this.subject && msg.subject !== this.subject)) return;
    const data = msg.data;
    if (!this.start) {
      if (
        this.#queue.length >= 8 ||
        data[0] !== 0x7b ||
        data.length > C.maxControlBodyBytes
      )
        return;
      // Bound the metadata held along with an unverified candidate.
      let remaining =
        C.maxControlBodyBytes - msg.subject.length - (msg.reply?.length ?? 0);
      for (const [name, values] of msg.headers ?? []) {
        for (const value of values) remaining -= name.length + value.length + 4;
        if (remaining < 0) return;
      }
      if (remaining < 0) return;
    }
    if (
      this.#queue.length >= C.windowFrames + 8 ||
      this.#bytes + data.length > C.windowBytes + 8 * C.maxControlBodyBytes
    ) {
      this.overflow?.();
      return;
    }
    const frame = { msg, data };
    this.#queue.push(frame);
    if (this.#queue.length <= 4) this.start?.(frame);
    this.#bytes += data.length;
    this.onReady?.();
  }

  /** Shift the oldest retained message; never waits and never discards. */
  tryNext(activationPending: boolean): IncomingFrame | undefined {
    // A signed END may arrive while the first pulse reply is still in flight.
    // Preserve order and leave DATA queued until activation is verified.
    if (activationPending && this.#queue[0]?.data[0] !== 0x7b) return undefined;
    const msg = this.#queue.shift();
    if (msg) this.#bytes -= msg.data.length;
    if (this.#queue.length >= 4) this.start?.(this.#queue[3]);
    return msg;
  }

  /** Why the subscription feeding this ingress failed, if it did. */
  get failure(): unknown {
    return this.#failure;
  }

  close(failure?: unknown): void {
    if (this.#closed) return;
    this.#closed = true;
    this.#failure = failure;
    this.ended.resolve();
    this.onReady?.();
  }
}

async function runPump<T>(
  ingress: MsgIngress,
  host: LiveOpenHost<T>,
  core: ConsumerCore<T>,
  cancellation: LiveCancellation,
  offer: LiveOfferWire,
  session: ConsumerSession,
  clock: LiveClock,
  deadlineMs: number,
  localGuard: LiveAuthorityGuard,
  providerGuard: LiveAuthorityGuard,
): Promise<void> {
  await withTimeout(
    clock,
    Math.max(0, deadlineMs - clock.nowMs()),
    Promise.race([
      core.waitStart(),
      cancellation.cancelled(),
      ingress.ended.promise,
    ]),
  );
  if (cancellation.aborted || core.committedEnd()) return;
  if (clock.nowMs() >= deadlineMs) {
    core.commitEnd(
      new LiveEnd(
        "setup_timeout",
        new LiveStreamError(
          "setup_timeout",
          "live reservation expired before first read",
        ),
      ),
    );
    return;
  }
  // The pump has one pending wait. Racing a fresh promise against a
  // session-long cancellation or authority signal on every idle turn keeps
  // all the losing reactions alive until the session ends.
  let resume: (() => void) | undefined;
  const wake = () => {
    const waiter = resume;
    resume = undefined;
    waiter?.();
  };
  let armed: number | undefined;
  let clearTimer: (() => void) | undefined;
  // Expiry sends no notification, so a quiet pump must wake for it.
  let expiry = Infinity;
  let expiryOf: string | undefined;
  const waitForWork = (due = Infinity) =>
    new Promise<void>((resolve) => {
      resume = resolve;
      // A local drain no longer depends on the provider's authority.
      const draining = core.phase === "draining";
      const authority = `${draining}${localGuard.contextDigest}${providerGuard.contextDigest}`;
      if (authority !== expiryOf) {
        expiryOf = authority;
        expiry =
          clock.nowMs() +
          Math.min(
            localGuard.remainingMs,
            draining ? Infinity : providerGuard.remainingMs,
          );
      }
      due = Math.min(due, expiry);
      if (due === armed) return;
      clearTimer?.();
      armed = due;
      clearTimer = clock.scheduleAt(due, () => {
        armed = undefined;
        clearTimer = undefined;
        expiryOf = undefined;
        wake();
      });
    });
  let controlContextDigest = localGuard.contextDigest;
  const unsubscribeLocal = localGuard.subscribeChanges(wake);
  const unsubscribePeer = providerGuard.subscribeChanges(wake);
  cancellation.signal.addEventListener("abort", wake);
  core.onEnd(wake);
  const decoder = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });
  ingress.overflow = () =>
    core.commitEnd(
      new LiveEnd(
        "consumer_slow",
        new LiveStreamError("consumer_slow", "bounded live ingress exceeded"),
      ),
    );
  ingress.start = (frame) => {
    const { msg, data } = frame;
    if (
      (data[0] === 0x44 || data[0] === 0x47) &&
      data.length > DATA_PREFIX_BYTES + DATA_TRAILER_BYTES &&
      data.length <= Math.min(4096, offer.limits.maxDataBodyBytes) &&
      msg.subject === offer.dataSubject &&
      !msg.headers
    ) {
      frame.checked = checkAhead(
        msg.subject,
        data,
        providerGuard.identity.sessionPublicKey,
      );
    }
  };
  // Credit waits for a socket turn at the next yield boundary.
  let creditQueued = false;
  const localFence = async (): Promise<boolean> => {
    const localLost = await localGuard.reconcile();
    if (localLost) {
      core.discardQueue();
      core.commitEnd(authorityLostEnd(localLost));
      return true;
    }
    return false;
  };
  const authorityFence = async (): Promise<boolean> => {
    if (await localFence()) return true;
    const peerLost = await providerGuard.reconcile();
    if (peerLost) {
      core.discardQueue();
      core.commitEnd(authorityLostEnd(peerLost));
      return true;
    }
    return false;
  };
  // The data subscription fails only when the broker refuses or ends it, so
  // no provider frame can reach this session any more.
  const subscriptionFailed = (): void => {
    core.commitEnd(
      new LiveEnd(
        "disconnected",
        new LiveStreamError(
          "disconnected",
          `live data subscription failed: ${String(ingress.failure)}`,
        ),
      ),
    );
  };
  type Activation = {
    sub: Subscription;
    settled: boolean;
    timedOut: boolean;
    reply?: LiveControlResponse | undefined;
  };
  let activation: Activation | undefined;
  try {
    if (ingress.closed) {
      subscriptionFailed();
      return;
    }
    if (await authorityFence()) return;
    core.setPhase("activating");
    const deadlines = LiveDeadlines.preparedUntil(deadlineMs);

    ingress.onReady = wake;
    core.onConsumption = wake;
    const sampleStep = (core.sampleWindow + 1n) / 2n;
    let lastCreditSent = 0n;
    let lastCreditBytes = 0;
    let lastLargeFrame = 0n;
    let lastProgress = 0n;
    let nextExpected = 1n;
    let waitingChallenge: string | undefined;
    // The provider re-sends an unanswered challenge unchanged, so one can
    // arrive again after this pump answered it. Every control sequence must
    // reach the provider in order, and it consumes a sequence only for a
    // control it accepts, so a copy is answered with the same logical pulse,
    // never a new one: a second pulse for the challenge would be refused
    // without consuming its sequence and leave every later control a gap.
    let answered:
      | { control: Record<string, string>; challengeId: string; acked: boolean }
      | undefined;
    while (true) {
      core.commitDrainIfComplete();
      if (core.committedEnd()) return;
      if (cancellation.aborted) {
        core.discardQueue();
        core.commitEnd(new LiveEnd("cancelled"));
        return;
      }
      const draining = core.phase === "draining";
      if (
        !localGuard.isCurrent() ||
        (!draining && !providerGuard.isCurrent())
      ) {
        if (await (draining ? localFence() : authorityFence())) return;
        // The asynchronous refresh may have overlapped a cancellation or end.
        continue;
      }
      if (draining) {
        core.wakeAt = 0;
        // Data ingress and peer pulse work are stopped; only the bounded local
        // drain, its stall deadline and the local guard remain. Real handoff
        // progress re-arms the stall clock.
        if (core.drainComplete()) {
          core.commitDrainIfComplete();
          return;
        }
        const now = clock.nowMs();
        if (core.consumedSeq() > lastProgress) {
          lastProgress = core.consumedSeq();
          deadlines.noteStallReset(now);
        }
        const due = deadlines.nextDue();
        if (due === undefined || due > now) {
          await waitForWork(due);
        } else if (deadlines.evaluate(now) === "consumer_stalled") {
          core.discardQueue();
          core.commitEnd(
            new LiveEnd(
              "consumer_slow",
              new LiveStreamError(
                "consumer_slow",
                "live draining queue was not consumed",
              ),
            ),
          );
          return;
        }
        continue;
      }

      if (activation?.settled) {
        const { reply, timedOut } = activation;
        activation = undefined;
        if (timedOut && answered && clock.nowMs() < deadlineMs) {
          // Retry with a fresh proof, preserving the logical sequence and nonce.
          waitingChallenge = answered.challengeId;
          continue;
        }
        if (
          reply?.kind === "ack" &&
          reply.body.state === "active" &&
          clock.nowMs() < deadlineMs &&
          answered
        ) {
          answered.acked = true;
          deadlines.commitActive(clock.nowMs(), false);
          core.setPhase("active");
        } else {
          core.commitEnd(
            new LiveEnd(
              "setup_timeout",
              new LiveStreamError(
                "setup_timeout",
                "live activation was not confirmed",
              ),
            ),
          );
          return;
        }
      }
      if (waitingChallenge !== undefined && !activation) {
        const challengeId = waitingChallenge;
        waitingChallenge = undefined;
        if (answered?.challengeId !== challengeId) {
          answered = {
            challengeId,
            acked: false,
            control: {
              action: "pulse",
              controlSeq: nextSeq(session).toString(),
              challengeId,
              receivedSeq: core.receivedSeq().toString(),
              consumedSeq: core.consumedSeq().toString(),
            },
          };
        } else if (answered.acked) {
          continue;
        }
        const pulse = answered;
        if (core.phase === "activating") {
          const attemptDeadline = Math.min(
            deadlineMs,
            clock.nowMs() + C.controlTimeoutMs,
          );
          let timedOut = false;
          const attempt = await publishControl(
            host,
            core,
            offer,
            pulse.control,
            attemptDeadline,
            providerGuard,
            (reason) => {
              timedOut = reason === "reply_timeout_or_subscription_ended";
            },
          );
          if (!attempt) {
            core.commitEnd(
              new LiveEnd(
                "setup_timeout",
                new LiveStreamError(
                  "setup_timeout",
                  "live pulse could not be sent",
                ),
              ),
            );
            return;
          }
          const pending: Activation = {
            sub: attempt.sub,
            settled: false,
            timedOut: false,
          };
          activation = pending;
          void attempt.response.then((reply) => {
            pending.timedOut = timedOut;
            pending.reply = reply;
            pending.settled = true;
            wake();
          });
        } else {
          const response = await controlAttempt(
            host,
            core,
            offer,
            pulse.control,
            undefined,
            providerGuard,
          );
          if (response?.kind === "ack" && response.body.state === "active") {
            pulse.acked = true;
            deadlines.freshRoundTrip(clock.nowMs(), false);
          }
        }
        continue;
      }

      // Account for every handoff that occurred during a request. A context
      // renewal also needs a fresh proof when the cursors haven't advanced.
      const now = clock.nowMs();
      if (core.phase === "active") {
        const consumed = core.consumedSeq();
        const unreported = Number(consumed - lastCreditSent);
        if (consumed > lastProgress) {
          lastProgress = consumed;
          deadlines.noteConsumption(now, unreported);
        }
        // Both ends know the whole window, so half of it in readings or bytes
        // is enough. Only return the prefix already handed off.
        if (
          localGuard.contextDigest !== controlContextDigest ||
          core.releasedBytes() - lastCreditBytes >= C.ackByteThreshold ||
          // A waiting latest snapshot needs prompt credit. Keep best effort
          // batched even when full to avoid refilling on every slow read.
          (core.sampleWindow > 0n &&
            consumed > lastCreditSent &&
            (consumed - lastCreditSent >= sampleStep ||
              (core.coalesce &&
                core.receivedSeq() - lastCreditSent >= core.sampleWindow))) ||
          (lastLargeFrame > lastCreditSent && consumed > lastCreditSent)
        ) {
          deadlines.promptCredit(now);
        }
      }
      // Check already-due actions before shifting a queued message. A timer
      // scheduled for "now" cannot fire during a burst of microtasks.
      const due = deadlines.nextDue();
      if (due !== undefined && due <= now) {
        const action = deadlines.evaluate(now);
        switch (action) {
          case "reservation_expired":
            core.commitEnd(
              new LiveEnd(
                "setup_timeout",
                new LiveStreamError(
                  "setup_timeout",
                  "live activation did not complete within the reservation",
                ),
              ),
            );
            return;
          case "peer_inactive":
            core.commitEnd(
              new LiveEnd(
                "peer_lost",
                new LiveStreamError(
                  "peer_lost",
                  "live provider silent past the inactivity bound",
                ),
              ),
            );
            return;
          case "credit_due": {
            deadlines.creditSent();
            // Credit is cumulative and never acknowledged. A later update
            // supersedes it, and each acknowledged pulse repeats the cursors.
            const consumed = core.consumedSeq();
            lastCreditBytes = core.releasedBytes();
            const data = new Uint8Array(CREDIT_BYTES);
            const view = new DataView(data.buffer);
            data[0] = 0x43;
            view.setBigUint64(1, core.receivedSeq());
            view.setBigUint64(9, consumed);
            controlContextDigest = localGuard.contextDigest;
            data.set(base64urlDecode(controlContextDigest), 17);
            data.set(
              await host.sign(
                await liveCreditProofDigest(
                  offer.controlSubject,
                  data.subarray(0, 49),
                ),
              ),
              49,
            );
            host.nats.publish(offer.controlSubject, data);
            core.telemetry.frame("control", "send");
            lastCreditSent = consumed;
            creditQueued = true;
            break;
          }
          default:
            break;
        }
        continue;
      }
      const msg = ingress.tryNext(activation !== undefined);
      if (!msg) {
        if (ingress.closed) {
          subscriptionFailed();
          return;
        }
        // The first unreported handoff starts the credit delay. After that
        // only a full step can make credit due before the timer fires.
        const consumed = core.consumedSeq();
        core.wakeAt =
          core.sampleWindow !== 0n || lastLargeFrame > lastCreditSent
            ? 0
            : Number(lastCreditSent) +
              (consumed === lastCreditSent ? 1 : C.ackFrameThreshold);
        core.wakeAtBytes = lastCreditBytes + C.ackByteThreshold;
        // No async boundary between checking the queues and installing
        // the waiter. Recheck all current state after every wake.
        await waitForWork(due);
        continue;
      }
      if (msg.msg.subject !== offer.dataSubject) continue;
      let frame:
        | Exclude<LiveFrameWire, { type: "data" }>
        | {
            type: "data";
            sessionId: string;
            seq: bigint;
            count: number;
          };
      const grouped = msg.data[0] === 0x47;
      const compact = grouped || msg.data[0] === 0x44;
      try {
        if (compact) {
          const { data } = msg;
          if (
            data.length <= DATA_PREFIX_BYTES + DATA_TRAILER_BYTES ||
            data.length > offer.limits.maxDataBodyBytes ||
            msg.msg.headers
          ) {
            core.telemetry.rejection("invalid_protocol");
            continue;
          }
          const view = new DataView(data.buffer, data.byteOffset, data.length);
          const seq = view.getBigUint64(1);
          const count = grouped ? view.getUint8(DATA_PREFIX_BYTES) : 1;
          if (
            seq === 0n ||
            (grouped &&
              (offer.kind !== "standalone" ||
                core.sampleWindow !== 0n ||
                seq === 1n ||
                count < 2 ||
                count > MAX_GROUP ||
                data.length > MAX_GROUP_BYTES ||
                seq + BigInt(count) > 1n << 64n))
          ) {
            core.telemetry.rejection("invalid_protocol");
            continue;
          }
          if (seq < nextExpected) continue;
          frame = { type: "data", sessionId: offer.sessionId, seq, count };
        } else {
          const control = liveParseFrame(msg.data, 0);
          if (control.type === "data") {
            core.telemetry.rejection("invalid_protocol");
            continue;
          }
          frame = control;
        }
      } catch {
        core.telemetry.rejection("invalid_protocol");
        continue;
      }
      if (
        !(await verifyProviderFrame(
          offer,
          msg,
          frame.sessionId,
          providerGuard,
          compact,
        ))
      ) {
        core.telemetry.rejection("invalid_signature");
        continue;
      }
      if (frame.type === "data") {
        const seq = frame.seq;
        let values: unknown[];
        try {
          const json: unknown = JSON.parse(
            decoder.decode(
              msg.data.subarray(
                DATA_PREFIX_BYTES + (grouped ? 1 : 0),
                -DATA_TRAILER_BYTES,
              ),
            ),
          );
          if (grouped) {
            if (!Array.isArray(json) || json.length !== frame.count)
              throw new RangeError("invalid DATA group");
            values = json;
          } else {
            values = [json];
          }
        } catch {
          core.telemetry.rejection("invalid_protocol");
          continue;
        }
        core.telemetry.frame("data", "receive");
        if (seq > nextExpected) {
          core.commitEnd(
            new LiveEnd(
              "delivery_gap",
              new LiveStreamError("delivery_gap", "live delivery sequence gap"),
            ),
          );
          return;
        }
        if (!localGuard.isCurrent() && (await localFence())) return;
        if (cancellation.signal.aborted) continue;
        try {
          // Validate the entire authenticated group before making any member visible.
          const decoded = values.map((value) => host.decodeEvent(value));
          nextExpected += BigInt(frame.count);
          // A large publication leaves little room for the next one.
          if (msg.data.length * 16 > C.windowBytes)
            lastLargeFrame = nextExpected - 1n;
          if (!core.admitGroup(decoded, msg.data.length)) {
            core.commitEnd(
              new LiveEnd(
                "consumer_slow",
                new LiveStreamError(
                  "consumer_slow",
                  "bounded live ingress exceeded",
                ),
              ),
            );
            return;
          }
          // Give socket reads and outbound credit an event-loop
          // turn during long bursts of already-buffered DATA verification.
          if (
            creditQueued &&
            (seq - 1n) / 8n !== (nextExpected - 1n) / 8n &&
            typeof setImmediate === "function"
          ) {
            creditQueued = false;
            await new Promise<void>((resolve) => setImmediate(resolve));
          }
        } catch (error) {
          core.commitEnd(
            new LiveEnd(
              "protocol_error",
              error instanceof LiveStreamError
                ? error
                : new LiveStreamError("protocol_error", String(error)),
            ),
          );
          return;
        }
        continue;
      }
      core.telemetry.frame("control", "receive");
      if (frame.type === "challenge") {
        if (BigInt(frame.lastSentSeq) > core.receivedSeq()) {
          core.commitEnd(
            new LiveEnd(
              "delivery_gap",
              new LiveStreamError(
                "delivery_gap",
                "live challenge referred to unreceived data",
              ),
            ),
          );
          return;
        }
        // A provider retries this same challenge until it gets a pulse.
        waitingChallenge = frame.challengeId;
      } else if (frame.type === "end") {
        if (BigInt(frame.finalSeq) !== core.receivedSeq()) {
          core.commitEnd(
            new LiveEnd(
              "delivery_gap",
              new LiveStreamError(
                "delivery_gap",
                "live end did not follow the complete sequence",
              ),
            ),
          );
          return;
        }
        // Queue the signed acknowledgement before the next open can compete
        // for the connection. The reply only confirms remote cleanup.
        const endAck = await publishControl(
          host,
          core,
          offer,
          {
            action: "end-ack",
            controlSeq: nextSeq(session).toString(),
            finalSeq: frame.finalSeq,
            receivedSeq: core.receivedSeq().toString(),
            consumedSeq: core.consumedSeq().toString(),
          },
          clock.nowMs() + C.closeExchangeMs,
          providerGuard,
        ).catch(() => undefined);
        const end = frame.terminal.error
          ? new LiveEnd(
              frame.terminal.reason,
              new LiveStreamError(
                frame.terminal.error.code,
                frame.terminal.error.message,
              ),
            )
          : new LiveEnd(frame.terminal.reason);
        if (end.isComplete()) {
          session.endReceipt = (async (): Promise<LiveCloseReceipt> => {
            const result = await endAck?.response;
            if (result?.kind === "ack" && result.body.state === "closed") {
              return {
                end,
                remote: "confirmed",
                cleanup: result.body.cleanup ?? "unknown",
              };
            }
            return { end, remote: "unconfirmed", cleanup: "unknown" };
          })();
          core.setPendingEnd(end);
          core.setPhase("draining");
          lastProgress = core.consumedSeq();
          deadlines.beginDraining();
          deadlines.dataAdmitted(clock.nowMs());
          core.commitDrainIfComplete();
          await session.endReceipt;
        } else {
          // The caller learns of an abnormal end at once; the provider's
          // acknowledgement of the end-ack only settles its cleanup, and a
          // provider that has shut down may never send it.
          core.commitEnd(end);
          await endAck?.response;
          return;
        }
      }
    }
  } catch (error) {
    core.commitEnd(
      new LiveEnd(
        "disconnected",
        new LiveStreamError("disconnected", String(error)),
      ),
    );
  } finally {
    clearTimer?.();
    cancellation.signal.removeEventListener("abort", wake);
    unsubscribeLocal();
    unsubscribePeer();
    core.onConsumption = undefined;
    activation?.sub.unsubscribe();
    ingress.onReady = undefined;
    ingress.close();
  }
}

function nextSeq(session: { seq: bigint }): bigint {
  session.seq += 1n;
  return session.seq;
}

async function verifyProviderFrame(
  offer: LiveOfferWire,
  { msg, data, checked }: IncomingFrame,
  sessionId: string,
  providerGuard: LiveAuthorityGuard,
  compact: boolean,
): Promise<boolean> {
  if (sessionId !== offer.sessionId || msg.subject !== offer.dataSubject)
    return false;
  let contextDigest: string;
  try {
    if (compact) {
      const verified = await checked;
      if (verified === false) return false;
      contextDigest = base64urlEncode(data.subarray(-DATA_TRAILER_BYTES, -64));
      if (verified === undefined) {
        await providerGuard.verifyServerProof(
          base64urlEncode(data.subarray(-64)),
          contextDigest,
          msg.subject,
          data.subarray(0, -DATA_TRAILER_BYTES),
          offer,
        );
      }
    } else {
      const signed = serverProofHeaders(msg.headers);
      if (
        !signed ||
        signed.sessionKey !== providerGuard.identity.sessionPublicKey
      )
        return false;
      contextDigest = signed.contextDigest;
      await providerGuard.verifyServerProof(
        signed.proof,
        contextDigest,
        msg.subject,
        data,
        offer,
      );
    }
  } catch {
    return false;
  }
  // A later frame may carry an identity-preserving refreshed context; retain
  // its exact coverage before the frame is admitted.
  if (contextDigest !== providerGuard.contextDigest) {
    let candidate: LiveAuthorityGuard;
    try {
      candidate = await providerGuard.prepareReplacement(contextDigest);
    } catch {
      return false;
    }
    if (providerGuard.commitReplacement(candidate)) return false;
  }
  return (
    providerGuard.isCurrent() || (await providerGuard.reconcile()) === undefined
  );
}

async function controlAttempt(
  ...args: Parameters<typeof publishControl>
): Promise<LiveControlResponse | undefined> {
  return (await publishControl(...args))?.response;
}

async function publishControl(
  host: LiveOpenHost<unknown>,
  core: { telemetry: LiveTelemetryOwner },
  offer: LiveOfferWire,
  control: Record<string, string>,
  deadlineMs: number | undefined,
  providerGuard: LiveAuthorityGuard,
  onFailure?: (reason: string) => void,
): Promise<
  | { sub: Subscription; response: Promise<LiveControlResponse | undefined> }
  | undefined
> {
  const failed = (reason: string): undefined => {
    onFailure?.(reason);
    return undefined;
  };
  const reply = inbox(host.inboxPrefix);
  const payload = JSON.stringify({
    format: LIVE_VERSION,
    type: "control",
    sessionId: offer.sessionId,
    ...control,
  });
  const proof = await host.createRequestProof(
    offer.controlSubject,
    payload,
    reply,
  );
  const clock = host.clock ?? productionLiveClock;
  // An explicit deadline bounds the opening/close budget. Post-activation
  // controls (pulse, end-ack) pass no absolute deadline: the opening
  // reservation must not expire a session that is already active.
  const remaining =
    deadlineMs === undefined
      ? Number.POSITIVE_INFINITY
      : deadlineMs - clock.nowMs();
  if (remaining <= 0) return failed("close_budget_elapsed");
  const sub = host.nats.subscribe(reply);
  try {
    host.nats.publish(offer.controlSubject, proof.payloadBytes, {
      headers: proofHeaders(proof, host.sessionKey),
      reply,
    });
    core.telemetry.frame("control", "send");
  } catch {
    sub.unsubscribe();
    return failed("control_exchange_exception");
  }
  const response = (async (): Promise<LiveControlResponse | undefined> => {
    try {
      const received = await withTimeout(
        clock,
        control.action === "pulse" && deadlineMs !== undefined
          ? remaining
          : Math.min(host.timeoutMs, remaining),
        sub[Symbol.asyncIterator]()
          .next()
          .then((next) => (next.done ? undefined : next.value)),
      );
      if (!received) return failed("reply_timeout_or_subscription_ended");
      const signed = serverProofHeaders(received.headers);
      const responseBytes = received.data;
      if (!signed) {
        return failed("reply_missing_proof_headers");
      }
      const { contextDigest, sessionKey, proof: proofHeader } = signed;
      if (sessionKey !== providerGuard.identity.sessionPublicKey) {
        return failed("reply_provider_identity_mismatch");
      }
      try {
        await providerGuard.verifyServerProof(
          proofHeader,
          contextDigest,
          received.subject,
          responseBytes,
        );
      } catch {
        return failed("reply_proof_rejected");
      }
      let response: LiveControlResponse;
      try {
        response = liveParseControlResponse(responseBytes);
      } catch {
        return failed("reply_parse_rejected");
      }
      if (response.body.sessionId !== offer.sessionId) {
        return failed("reply_session_mismatch");
      }
      if (response.body.controlSeq !== control.controlSeq) {
        return failed("reply_control_sequence_mismatch");
      }
      if (response.body.requestId !== proof.requestId) {
        return failed("reply_request_mismatch");
      }
      if (response.kind === "ack" && response.body.action !== control.action) {
        return failed("reply_action_mismatch");
      }
      // Only a verified reply to this attempt may replace the provider context.
      if (contextDigest !== providerGuard.contextDigest) {
        let candidate: LiveAuthorityGuard;
        try {
          candidate = await providerGuard.prepareReplacement(contextDigest);
        } catch (error) {
          return failed(
            `reply_provider_replacement_preparation_${
              authorityLostFrom(error) ?? "rejected"
            }`,
          );
        }
        const replacementLost = providerGuard.commitReplacement(candidate);
        if (replacementLost) {
          return failed(`reply_provider_replacement_${replacementLost}`);
        }
      }
      const authorityLost = await providerGuard.reconcile();
      if (authorityLost) {
        return failed(`reply_provider_reconciliation_${authorityLost}`);
      }
      return response;
    } catch {
      return failed("control_exchange_exception");
    } finally {
      sub.unsubscribe();
    }
  })();
  return { sub, response };
}

async function closeExchange<T>(
  host: LiveOpenHost<T>,
  offer: LiveOfferWire,
  core: ConsumerCore<T>,
  session: ConsumerSession,
  clock: LiveClock,
  providerGuard: LiveAuthorityGuard,
): Promise<LiveCloseReceipt> {
  const end = core.committedEnd() ?? new LiveEnd("cancelled");
  // One absolute close budget across every attempt, retry and wait. The
  // logical close body and sequence stay identical across retries; only the
  // fresh proof, request id and reply change.
  const deadline = clock.nowMs() + C.closeExchangeMs;
  const closeSeq = nextSeq(session).toString();
  let cleanup: "complete" | "incomplete" | "unknown" = "unknown";
  let remote: "confirmed" | "unconfirmed" = "unconfirmed";
  let firstFailure: string | undefined;
  let lastFailure = "no_attempt_completed";
  while (clock.nowMs() < deadline) {
    const response = await controlAttempt(
      host,
      core,
      offer,
      {
        action: "close",
        reason: "cancelled",
        controlSeq: closeSeq,
        receivedSeq: core.receivedSeq().toString(),
        consumedSeq: core.consumedSeq().toString(),
      },
      deadline,
      providerGuard,
      (reason) => {
        firstFailure ??= reason;
        lastFailure = reason;
      },
    );
    if (response) {
      lastFailure =
        response.kind === "error"
          ? `owner_error_${response.body.code}`
          : `owner_state_${response.body.state}`;
    }
    // Only a verified matching closed result establishes remote confirmation.
    if (
      response &&
      response.kind === "ack" &&
      response.body.state === "closed"
    ) {
      cleanup =
        response.body.cleanup === "complete"
          ? "complete"
          : response.body.cleanup === "incomplete"
            ? "incomplete"
            : "unknown";
      remote = "confirmed";
      break;
    }
    if (
      response &&
      response.kind === "error" &&
      response.body.code === "session_not_found"
    ) {
      break;
    }
    const remaining = deadline - clock.nowMs();
    if (remaining <= 0) break;
    await sleepUntil(
      clock,
      clock.nowMs() + Math.min(C.closeRetryMs, remaining),
    );
  }
  if (remote === "unconfirmed") {
    // Do not include signed payloads, proof headers, or keys in diagnostics.
    console.warn("Trellis Live close was not remotely confirmed", {
      firstFailure,
      lastFailure,
      connectionClosed: host.nats.isClosed(),
    });
  }
  return { end, remote, cleanup };
}
