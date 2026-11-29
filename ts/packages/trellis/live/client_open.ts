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
  liveConstants,
  type LiveControlResponse,
  liveDataSubject,
  liveGenerateNonce,
  liveNegotiateMaxDataBodyBytes,
  liveObserveSubject,
  type LiveOfferWire,
  liveParseControlResponse,
  liveParseFrame,
  liveParseOffer,
  liveVerifyServerProof,
} from "./protocol.ts";
import type {
  CatalogActionIdentity,
  SessionRequest,
} from "../auth/protocol_wasm.ts";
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

/** Fresh request proof material for one live control or open. */
export type LiveProof = {
  proof: string;
  iat: number;
  requestId: string;
  contextDigest: string;
  request: SessionRequest;
  requestProofDigest: string;
};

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
  ) => Promise<LiveProof>;
  /** Mandatory selected binding and retained-authority inputs. */
  authority: LiveOpenAuthority;
  decodeEvent: (value: unknown) => T | undefined;
  /** Internal monotonic clock; production connections omit it. */
  clock?: LiveClock;
};

/** Extract exactly one non-empty security header; duplicates are rejected. */
function singletonHeader(
  headers: Msg["headers"],
  name: string,
): string | undefined {
  const values = headers?.values(name) ?? [];
  return values.length === 1 && values[0].length > 0 ? values[0] : undefined;
}

function inbox(prefix: string): string {
  return `${prefix}.${liveGenerateNonce("open")}`;
}

function proofHeaders(proof: LiveProof, sessionKey: string) {
  const headers = natsHeaders();
  headers.set("proof", proof.proof);
  headers.set("iat", String(proof.iat));
  headers.set("request-id", proof.requestId);
  headers.set("Trellis-Session-Request", JSON.stringify(proof.request));
  headers.set("authorization-context", proof.contextDigest);
  headers.set("session-key", sessionKey);
  headers.set("Trellis-Api-Generation", proof.request.apiGeneration);
  headers.set("Trellis-Accepted-Revision", proof.request.acceptedRevision);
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
  const clock = host.clock ?? productionLiveClock;
  const sub = host.nats.subscribe(reply);
  const replies = sub[Symbol.asyncIterator]();
  // The opening is sent again only when the broker reports that no provider
  // received it, as for requests.
  const waitUntil = Math.min(
    clock.nowMs() + SERVICE_AVAILABILITY_WAIT_MS,
    deadlineMs,
  );
  const pause = new Backoff(100, 1_000);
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
      host.nats.publish(subject, payload, {
        headers: proofHeaders(proof, host.sessionKey),
        reply,
      });
      received = await withTimeout(
        clock,
        Math.min(host.timeoutMs, Math.max(1, deadlineMs - clock.nowMs())),
        replies.next().then((next) => (next.done ? undefined : next.value)),
      );
      if (
        received?.headers?.code !== 503 ||
        clock.nowMs() + pause.nextDelayMs >= waitUntil
      )
        break;
      await new Promise<void>((resolve) => {
        const clear = clock.scheduleAt(clock.nowMs() + pause.failed(), () => {
          clear();
          resolve();
        });
      });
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

async function openLiveSession<T>(
  host: LiveOpenHost<T>,
  requestSubject: string,
  expectedBaseSubject: string,
  expectedKind: LiveSessionKind,
  body: string,
  openId: string,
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
    const core = new ConsumerCore<T>(offer.sessionId, expectedKind);
    const cancellation = new LiveCancellation();
    const session = { seq: 0n };
    const closeFn = async (): Promise<LiveCloseReceipt> => {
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
    const fence = async (): Promise<LiveEnd | undefined> => {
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
      permit,
      fence,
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
        core.cleanupFinished();
      });
    return subscription;
  } catch (cause) {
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
  const contextDigest = singletonHeader(
    response.headers,
    "authorization-context",
  );
  const sessionKey = singletonHeader(response.headers, "session-key");
  const proof = singletonHeader(response.headers, "trellis-live-proof");
  if (!contextDigest || !sessionKey || !proof) {
    throw new LiveStreamError(
      "protocol_error",
      "offer omitted or duplicated proof headers",
    );
  }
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
  const provider = await authority.cache.peer(contextDigest);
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

/** Bounded callback ingress preserving delivery order. */
class MsgIngress {
  #queue: Msg[] = [];
  #bytes = 0;
  #messageWaiter: ((state: "message" | "closed") => void) | undefined;
  #closed = false;
  #failure: unknown;

  push(msg: Msg): boolean {
    if (this.#queue.length + 1 > C.windowFrames + 8) return false;
    if (
      this.#bytes + msg.data.length >
      C.windowBytes + 8 * C.maxControlBodyBytes
    ) {
      return false;
    }
    this.#queue.push(msg);
    this.#bytes += msg.data.length;
    const waiter = this.#messageWaiter;
    this.#messageWaiter = undefined;
    waiter?.("message");
    return true;
  }

  /** Shift the oldest retained message; never waits and never discards. */
  tryNext(): Msg | undefined {
    const msg = this.#queue.shift();
    if (msg) this.#bytes -= msg.data.length;
    return msg;
  }

  /**
   * Resolve with `"message"` once a message is retained, or with `"closed"`
   * once the ingress is closed and every retained message has been read.
   */
  waitMessage(): Promise<"message" | "closed"> {
    if (this.#queue.length > 0) return Promise.resolve("message");
    if (this.#closed) return Promise.resolve("closed");
    return new Promise((resolve) => {
      this.#messageWaiter = resolve;
    });
  }

  /** Why the subscription feeding this ingress failed, if it did. */
  get failure(): unknown {
    return this.#failure;
  }

  close(failure?: unknown): void {
    if (this.#closed) return;
    this.#closed = true;
    this.#failure = failure;
    const waiter = this.#messageWaiter;
    this.#messageWaiter = undefined;
    waiter?.(this.#queue.length > 0 ? "message" : "closed");
  }
}

async function runPump<T>(
  host: LiveOpenHost<T>,
  core: ConsumerCore<T>,
  cancellation: LiveCancellation,
  offer: LiveOfferWire,
  session: { seq: bigint },
  clock: LiveClock,
  deadlineMs: number,
  localGuard: LiveAuthorityGuard,
  providerGuard: LiveAuthorityGuard,
): Promise<void> {
  await Promise.race([core.waitStart(), cancellation.cancelled()]);
  if (cancellation.aborted) return;
  let changeResolvers = Promise.withResolvers<void>();
  let controlContextDigest = localGuard.contextDigest;
  const unsubscribeLocal = localGuard.subscribeChanges(() =>
    changeResolvers.resolve(),
  );
  const unsubscribePeer = providerGuard.subscribeChanges(() =>
    changeResolvers.resolve(),
  );
  const ingress = new MsgIngress();
  let subscription: Subscription | undefined;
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
  try {
    subscription = host.nats.subscribe(offer.dataSubject, {
      callback: (error, msg) => {
        if (error) {
          ingress.close(error);
          return;
        }
        if (!ingress.push(msg)) {
          core.commitEnd(
            new LiveEnd(
              "consumer_slow",
              new LiveStreamError(
                "consumer_slow",
                "bounded live ingress exceeded",
              ),
            ),
          );
        }
      },
    });
    if (!(await flush(host.nats))) {
      core.commitEnd(
        new LiveEnd(
          "disconnected",
          new LiveStreamError(
            "disconnected",
            "live data subscription could not be flushed",
          ),
        ),
      );
      return;
    }
    if (await authorityFence()) return;
    core.setPhase("activating");
    const deadlines = LiveDeadlines.preparedUntil(deadlineMs);

    // Activation: bounded fresh-proof retries within the absolute reservation.
    const activateSeq = nextSeq(session).toString();
    let activated = false;
    while (!activated) {
      const response = await Promise.race([
        controlAttempt(
          host,
          core,
          offer,
          {
            action: "activate",
            controlSeq: activateSeq,
            receivedSeq: "0",
            consumedSeq: "0",
          },
          deadlineMs,
          providerGuard,
        ),
        ingress
          .waitMessage()
          .then((state) => (state === "message" ? "frame" : "closed")),
      ]);
      // A provider frame before the reply, such as the END of a session its
      // stopping provider ended, is read by the loop below.
      if (response === "frame") break;
      if (response === "closed") {
        subscriptionFailed();
        return;
      }
      if (
        response &&
        response.kind === "ack" &&
        response.body.state !== "closed"
      ) {
        activated = true;
        break;
      }
      if (response && response.kind === "error") {
        core.commitEnd(
          new LiveEnd(
            "setup_timeout",
            new LiveStreamError(response.body.code, "live activation rejected"),
          ),
        );
        return;
      }
      if (clock.nowMs() >= deadlineMs) {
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
      }
    }

    let lastCreditSent = 0n;
    let nextExpected = 1n;
    // One logical credit control outstanding at a time: retries reuse its
    // identical body and sequence, and newer consumption is coalesced. Its
    // sequence is taken when it is first sent, so a credit cancelled before
    // it went out leaves no gap ahead of the close.
    let pendingCredit:
      { seq?: string; received: string; consumed: string } | undefined;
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
      const draining = core.phase === "draining";
      if (await (draining ? localFence() : authorityFence())) return;
      if (draining) {
        // Data ingress and peer pulse work are stopped; only the bounded local
        // drain, its stall deadline and the local guard remain. Real handoff
        // progress re-arms the stall clock.
        if (core.drainComplete()) {
          core.commitDrainIfComplete();
          return;
        }
        const stall = createDeadlineWaiter(clock, deadlines.nextDue());
        try {
          const winner = await Promise.race([
            cancellation.cancelled().then(() => "cancel" as const),
            new Promise<"end">((resolve) => core.onEnd(() => resolve("end"))),
            stall.promise.then(() => "timer" as const),
            changeResolvers.promise.then(() => "change" as const),
          ]);
          if (winner === "cancel") {
            core.discardQueue();
            core.commitEnd(new LiveEnd("cancelled"));
            return;
          }
          if (winner === "change") {
            changeResolvers = Promise.withResolvers();
            continue;
          }
          if (winner === "end") {
            changeResolvers = Promise.withResolvers();
            continue;
          }
          if (deadlines.evaluate(clock.nowMs()) === "consumer_stalled") {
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
        } finally {
          stall.dispose();
        }
        continue;
      }

      // Recover any consumption that advanced while the pump was busy.
      const consumedNow = core.consumedSeq();
      if (consumedNow > lastCreditSent) {
        deadlines.noteConsumption(
          clock.nowMs(),
          Number(consumedNow - lastCreditSent),
        );
      }

      let winner: "cancel" | "credit" | "timer" | "msg" | "change" | "closed";
      let message = ingress.tryNext();
      if (message) {
        winner = "msg";
      } else {
        const waiter = createDeadlineWaiter(clock, deadlines.nextDue());
        try {
          winner = await Promise.race([
            cancellation.cancelled().then(() => "cancel" as const),
            core.waitCredit().then(() => "credit" as const),
            waiter.promise.then(() => "timer" as const),
            ingress
              .waitMessage()
              .then((state) => (state === "message" ? "msg" : "closed")),
            changeResolvers.promise.then(() => "change" as const),
          ]);
        } finally {
          waiter.dispose();
        }
        if (winner === "msg") message = ingress.tryNext();
      }
      if (winner === "closed") {
        subscriptionFailed();
        return;
      }
      if (winner === "cancel") {
        core.discardQueue();
        core.commitEnd(new LiveEnd("cancelled"));
        return;
      }
      if (winner === "credit") continue;
      if (winner === "change") {
        changeResolvers = Promise.withResolvers();
        if (await authorityFence()) return;
        if (localGuard.contextDigest !== controlContextDigest) {
          controlContextDigest = localGuard.contextDigest;
          // Credit is sent only once active; while activating, the
          // activation pulse is already signed under the new context.
          if (!pendingCredit && core.phase === "active") {
            pendingCredit = {
              received: core.receivedSeq().toString(),
              consumed: core.consumedSeq().toString(),
            };
          }
          deadlines.promptCredit(clock.nowMs());
        }
        continue;
      }
      if (winner === "timer") {
        const action = deadlines.evaluate(clock.nowMs());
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
            if (!pendingCredit) {
              const consumed = core.consumedSeq();
              if (consumed > lastCreditSent) {
                pendingCredit = {
                  received: core.receivedSeq().toString(),
                  consumed: consumed.toString(),
                };
              }
            }
            if (pendingCredit) {
              pendingCredit.seq ??= nextSeq(session).toString();
              const response = await controlAttempt(
                host,
                core,
                offer,
                {
                  action: "ack",
                  controlSeq: pendingCredit.seq,
                  receivedSeq: pendingCredit.received,
                  consumedSeq: pendingCredit.consumed,
                },
                undefined,
                providerGuard,
              );
              if (response && response.kind === "ack") {
                lastCreditSent = BigInt(pendingCredit.consumed);
                pendingCredit = undefined;
              } else {
                // Retain the logical control and re-arm one bounded retry.
                deadlines.noteConsumption(clock.nowMs(), 0);
              }
            }
            break;
          }
          default:
            break;
        }
        continue;
      }
      const msg = message;
      if (!msg) continue;
      if (await authorityFence()) return;
      let frame;
      try {
        frame = liveParseFrame(msg.data, offer.limits.maxDataBodyBytes);
      } catch {
        core.telemetry.rejection("invalid_protocol");
        continue;
      }
      if (
        !(await verifyProviderFrame(offer, msg, frame.sessionId, providerGuard))
      ) {
        core.telemetry.rejection("invalid_signature");
        continue;
      }
      core.telemetry.frame("control", "receive");
      if (frame.type === "data") {
        core.telemetry.frame("data", "receive");

        const seq = BigInt(frame.seq);
        if (seq > nextExpected) {
          core.commitEnd(
            new LiveEnd(
              "delivery_gap",
              new LiveStreamError("delivery_gap", "live delivery sequence gap"),
            ),
          );
          return;
        }
        if (seq < nextExpected) continue;
        nextExpected = seq + 1n;
        try {
          const value = host.decodeEvent(frame.value);
          if (value === undefined) {
            if (!core.releaseFiltered()) {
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
            continue;
          }
          if (!core.admit({ value, encodedLen: msg.data.length })) {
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
      } else if (frame.type === "challenge") {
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
        if (answered?.challengeId !== frame.challengeId) {
          answered = {
            challengeId: frame.challengeId,
            acked: false,
            control: {
              action: "pulse",
              controlSeq: nextSeq(session).toString(),
              challengeId: frame.challengeId,
              receivedSeq: core.receivedSeq().toString(),
              consumedSeq: core.consumedSeq().toString(),
            },
          };
        } else if (answered.acked) {
          continue;
        }
        const pulse = answered;
        const response = await controlAttempt(
          host,
          core,
          offer,
          pulse.control,
          undefined,
          providerGuard,
        );
        if (
          response &&
          response.kind === "ack" &&
          response.body.state === "active"
        ) {
          pulse.acked = true;
          if (core.phase === "activating") {
            deadlines.commitActive(clock.nowMs(), false);
            core.setPhase("active");
          } else {
            deadlines.freshRoundTrip(clock.nowMs(), false);
          }
        }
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
        const endAck = controlAttempt(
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
          undefined,
          providerGuard,
        );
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
          await endAck;
          core.setPendingEnd(end);
          core.setPhase("draining");
          deadlines.beginDraining();
          deadlines.dataAdmitted(clock.nowMs());
        } else {
          // The caller learns of an abnormal end at once; the provider's
          // acknowledgement of the end-ack only settles its cleanup, and a
          // provider that has shut down may never send it.
          core.commitEnd(end);
          void endAck.catch(() => undefined);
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
    unsubscribeLocal();
    unsubscribePeer();
    ingress.close();
    subscription?.unsubscribe();
  }
}

type DeadlineWaiter = { promise: Promise<void>; dispose: () => void };

function createDeadlineWaiter(
  clock: LiveClock,
  deadlineMs: number | undefined,
): DeadlineWaiter {
  if (deadlineMs === undefined) {
    return { promise: new Promise<void>(() => {}), dispose: () => {} };
  }
  let disposed = false;
  let clear: (() => void) | undefined;
  const promise = new Promise<void>((resolve) => {
    clear = clock.scheduleAt(deadlineMs, () => {
      if (!disposed) resolve();
    });
  });
  return {
    promise,
    dispose: () => {
      disposed = true;
      clear?.();
    },
  };
}

function nextSeq(session: { seq: bigint }): bigint {
  session.seq += 1n;
  return session.seq;
}

async function verifyProviderFrame(
  offer: LiveOfferWire,
  msg: Msg,
  sessionId: string,
  providerGuard: LiveAuthorityGuard,
): Promise<boolean> {
  const contextDigest = singletonHeader(msg.headers, "authorization-context");
  const sessionKey = singletonHeader(msg.headers, "session-key");
  const proof = singletonHeader(msg.headers, "trellis-live-proof");
  if (!proof || !contextDigest || !sessionKey) return false;
  if (sessionKey !== providerGuard.identity.sessionPublicKey) return false;
  if (sessionId !== offer.sessionId) return false;
  try {
    await liveVerifyServerProof(
      proof,
      contextDigest,
      msg.subject,
      msg.data,
      sessionKey,
    );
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
  return (await providerGuard.reconcile()) === undefined;
}

async function controlAttempt(
  host: LiveOpenHost<unknown>,
  core: { telemetry: LiveTelemetryOwner },
  offer: LiveOfferWire,
  control: Record<string, string>,
  deadlineMs: number | undefined,
  providerGuard: LiveAuthorityGuard,
  onFailure?: (reason: string) => void,
): Promise<LiveControlResponse | undefined> {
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
  // controls (credit, pulse, end-ack) pass no absolute deadline: the opening
  // reservation must not expire a session that is already active.
  const remaining =
    deadlineMs === undefined
      ? Number.POSITIVE_INFINITY
      : deadlineMs - clock.nowMs();
  if (remaining <= 0) return failed("close_budget_elapsed");
  const sub = host.nats.subscribe(reply);
  try {
    host.nats.publish(offer.controlSubject, payload, {
      headers: proofHeaders(proof, host.sessionKey),
      reply,
    });
    core.telemetry.frame("control", "send");
    const received = await withTimeout(
      clock,
      Math.min(host.timeoutMs, remaining),
      sub[Symbol.asyncIterator]()
        .next()
        .then((next) => (next.done ? undefined : next.value)),
    );
    if (!received) return failed("reply_timeout_or_subscription_ended");
    const contextDigest = singletonHeader(
      received.headers,
      "authorization-context",
    );
    const sessionKey = singletonHeader(received.headers, "session-key");
    const proofHeader = singletonHeader(received.headers, "trellis-live-proof");
    if (!contextDigest || !sessionKey || !proofHeader) {
      return failed("reply_missing_proof_headers");
    }
    if (sessionKey !== providerGuard.identity.sessionPublicKey) {
      return failed("reply_provider_identity_mismatch");
    }
    try {
      await liveVerifyServerProof(
        proofHeader,
        contextDigest,
        received.subject,
        received.data,
        sessionKey,
      );
    } catch {
      return failed("reply_proof_rejected");
    }
    // Retain an identity-preserving provider refresh before trusting it.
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
    let response: LiveControlResponse;
    try {
      response = liveParseControlResponse(received.data);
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
    return response;
  } catch {
    return failed("control_exchange_exception");
  } finally {
    sub.unsubscribe();
  }
}

async function closeExchange<T>(
  host: LiveOpenHost<T>,
  offer: LiveOfferWire,
  core: ConsumerCore<T>,
  session: { seq: bigint },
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

async function flush(nats: NatsConnection): Promise<boolean> {
  try {
    await nats.flush();
    return true;
  } catch {
    return false;
  }
}
