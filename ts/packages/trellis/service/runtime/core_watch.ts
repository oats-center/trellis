import type { NatsConnection } from "@nats-io/nats-core";
import { isErr } from "@oatscenter/result";
import type { VerifiedAuthority } from "../../auth/authority.ts";
import { LiveAuthorityGuard } from "../../live/authority.ts";
import {
  LiveProvider,
  type ProviderAuthorityPort,
} from "../../live/provider.ts";
import { controlSubject as operationControlSubject } from "../../operations.ts";
import {
  type DurableOperationRecord,
  safeJson,
  toCatalogAction,
  type VerifiedCaller,
  verifyLocalAuthorization,
} from "../../session.ts";
import type { TransportLease } from "../../transport/generations.ts";
import type { CoreOperationContext } from "./core_context.ts";
import {
  ensureOperationRecovery,
  subscribeOperationRecord,
} from "./core_recovery.ts";
import {
  CANONICAL_POSITIVE_INTEGER,
  type OperationLiveObservation,
  OperationObserverArbiter,
  type RegisteredRuntimeOperationDesc,
} from "./core_support.ts";
import { decodeOperationValue, encodeOperationValue } from "./core_updates.ts";

export async function createOperationLiveProvider(
  rt: CoreOperationContext,
  ctx: RegisteredRuntimeOperationDesc,
  target: {
    nc: NatsConnection;
    lease?: () => TransportLease;
    retainAuthority?: () => VerifiedAuthority;
  },
): Promise<OperationLiveObservation | undefined> {
  const cache = rt.host.auth.authorityOwner;
  // Candidate installs borrow their verified private authority through the
  // ingress target. Ordinary registration uses current installed authority,
  // never a survivor's historical CONNECT digest, which may be superseded.
  // The observation socket and transport lease still belong to this generation.
  const digest =
    typeof rt.host.auth.contextDigest === "function"
      ? rt.host.auth.contextDigest()
      : rt.host.auth.contextDigest;
  if (!cache || !digest) return undefined;
  const observe = ctx.permissions?.observe;
  if (!observe) return undefined;
  const apiId = `${observe.apiId}@${observe.apiVersion}`;
  const action = toCatalogAction(observe);
  const ownGuard = await LiveAuthorityGuard.retain(
    cache,
    digest,
    {
      kind: "local-provider",
      apiId,
      action,
    },
    target.retainAuthority,
  );
  let provider: LiveProvider | undefined;
  let observeSub: ReturnType<NatsConnection["subscribe"]> | undefined;
  try {
    const own = ownGuard.identity;
    if (own.binding.kind !== "service")
      throw new Error("operation provider binding unavailable");
    provider = new LiveProvider({
      nats: target.nc,
      // Each admitted observation session pins the generation that served it.
      lease: target.lease,
      identity: {
        connectionId: own.runtimeId,
        sessionKey: own.sessionPublicKey,
        principalId: own.principalId,
        participantId: own.binding.participantId,
        deploymentId: own.binding.deploymentId,
        instanceId: own.binding.instanceId,
      },
      sign: async (bytes) => await rt.host.auth.sign(bytes),
      signLiveData: rt.host.auth.signLiveData,
      ownGuard,
      refreshOwnAuthority: async () => {
        const current =
          typeof rt.host.auth.contextDigest === "function"
            ? rt.host.auth.contextDigest()
            : rt.host.auth.contextDigest;
        if (!current) return;
        const candidate = await ownGuard.prepareReplacement(current);
        if (ownGuard.commitReplacement(candidate)) {
          throw new Error("own authority replacement was rejected");
        }
      },
      action,
      retainCallerAuthority: (callerDigest, action) =>
        LiveAuthorityGuard.retain(cache, callerDigest, {
          kind: "observer",
          apiId,
          action,
        }),
      manager: rt.host.connection.live,
    });
    const boundSubject = operationControlSubject(
      ctx,
      own.binding.deploymentId,
    ).slice(0, -".control".length);
    observeSub = target.nc.subscribe(provider.wildcardSubject(boundSubject));
    // Register at readiness so this generation owns the route's retained
    // receipts even before it has served a session; dispose() unregisters
    // transactionally on a failed install.
    provider.registerRoute(boundSubject);
  } catch (cause) {
    // Roll back a partial provider so a failed candidate leaves no retained
    // authority, wildcard control subscription, or manager registration
    // behind. Terminate/unregister first, then release authority.
    void observeSub?.drain().catch(() => undefined);
    await provider?.dispose().catch(() => undefined);
    ownGuard.release();
    throw cause;
  }
  const observeDone = (async () => {
    for await (const msg of observeSub) {
      await provider.handleControl(msg, async (controlMsg) => {
        // Live authenticates the reconstructed control transcript and signs its own
        // receipt. No operation RPC response or invocation input is involved.
        const verified = await verifyLocalAuthorization({
          kind: "request",
          cache,
          message: controlMsg,
          permission: observe,
          requiredCapabilities: ctx.observeCapabilities ?? [],
        });
        const caller = verified.take();
        if (isErr(caller) || caller.type !== "verified") return undefined;
        return {
          connectionId: caller.runtimeId,
          sessionKey: caller.sessionPublicKey,
          principalId: caller.principalId,
          binding: caller.binding,
          contextDigest: caller.authorityDigest,
        };
      });
    }
  })();
  return {
    provider,
    // Retained until physical retirement so already-admitted observation
    // sessions keep their control channel; drained only when the generation
    // closes. Ordered so each owned session's signed END is published with a
    // live guard before the authority is released; idempotent on repeat.
    close: async () => {
      void observeSub.drain().catch(() => undefined);
      await provider.dispose().catch(() => undefined);
      await observeDone.catch(() => undefined);
      ownGuard.release();
    },
  };
}

export async function runOperationWatchSource(
  rt: CoreOperationContext,
  args: {
    operation: string;
    ctx: RegisteredRuntimeOperationDesc;
    operationId: string;
    includeUpdates: boolean;
    caller: VerifiedCaller;
    /**
     * The live session's caller-authority port, replaced in place on an
     * identity-preserving caller refresh, so the durable watch follows the
     * caller's renewed authority instead of expiring with its opening digest.
     */
    callerAuthority: () => ProviderAuthorityPort;
    emit: (value: unknown) => Promise<void>;
    signal: AbortSignal;
  },
): Promise<void> {
  const {
    operation,
    ctx,
    operationId,
    includeUpdates,
    caller,
    callerAuthority,
    emit,
    signal,
  } = args;
  if (signal.aborted) throw new Error("operation watch aborted");
  const cache = rt.host.auth.authorityOwner;
  const observe = ctx.permissions?.observe;
  if (!cache || !observe) throw new Error("authorization unavailable");
  // The observer authority is the live session's port, which the provider
  // replaces in place on an identity-preserving caller refresh; `caller` is
  // only the opening evidence recorded on the session.
  let updateSub: ReturnType<NatsConnection["subscribe"]> | undefined;
  let updateLease: TransportLease | undefined;
  let unsubscribeRecord: (() => void) | undefined;
  let updates: Promise<void> = Promise.resolve();
  let terminalSeen = false;
  let stopped = false;
  type PendingWatchEvent =
    { kind: "record"; record: DurableOperationRecord } | { kind: "deleted" };
  let pendingEvent: PendingWatchEvent | undefined;
  let watchLost = false;
  let wake: (() => void) | undefined;
  const triggerWake = () => {
    const notify = wake;
    wake = undefined;
    notify?.();
  };
  const onWatchLost = () => {
    watchLost = true;
    triggerWake();
  };
  const onRecoveryAbort = () => {
    triggerWake();
  };
  const stop = () => {
    stopped = true;
    updateSub?.unsubscribe();
    unsubscribeRecord?.();
    unsubscribeRecord = undefined;
    rt.operationWatchLostWaiters.delete(onWatchLost);
    rt.operationRecoveryAbort.signal.removeEventListener(
      "abort",
      onRecoveryAbort,
    );
    triggerWake();
  };
  signal.addEventListener("abort", stop, { once: true });
  // Both backend sources funnel through this single arbiter; the provider's
  // concurrent-emit rule is never violated, snapshots conflate to the latest
  // authoritative value, and admitted updates are never dropped.
  const arbiter = new OperationObserverArbiter(emit);

  try {
    if (rt.operationRecoveryInstall) {
      await rt.operationRecoveryInstall;
    } else {
      await ensureOperationRecovery(rt);
    }
    if (signal.aborted) throw new Error("operation watch aborted");
    if (
      rt.operationRecoveryAbort.signal.aborted ||
      rt.operationRecoveryIndexes.size === 0
    ) {
      throw new Error("operation watch source ended");
    }
    // Observation owns a live carrier independently of execution. The old
    // executor's pin may already be disconnected while its durable lease
    // awaits takeover; all admitted carriers receive the same update subject.
    if (includeUpdates && rt.transport) {
      updateLease = await rt.transport.acquireCurrent({ signal });
    }
    const watchNats = updateLease?.nc ?? rt.nats;
    updateSub = includeUpdates
      ? watchNats.subscribe(
          `${operationControlSubject(ctx, rt.operationDeploymentId ?? "").slice(0, -".control".length)}.updates.${operationId}`,
        )
      : undefined;
    // Subscribe to the shared recovery watcher before reading the baseline
    // record so no KV revision change between load and wait can be missed.
    unsubscribeRecord = subscribeOperationRecord(rt, operationId, (record) => {
      if (!record) {
        pendingEvent = { kind: "deleted" };
      } else if (
        !pendingEvent ||
        pendingEvent.kind === "deleted" ||
        record.revision >= pendingEvent.record.revision
      ) {
        pendingEvent = { kind: "record", record };
      }
      triggerWake();
    });
    rt.operationWatchLostWaiters.add(onWatchLost);
    rt.operationRecoveryAbort.signal.addEventListener(
      "abort",
      onRecoveryAbort,
      { once: true },
    );
    if (signal.aborted) throw new Error("operation watch aborted");
    if (updateSub) await watchNats.flush();
    const current = await rt.host.loadOperationRecord(operationId);
    if (
      !current ||
      current.deploymentId !== rt.operationDeploymentId ||
      !rt.matchesOperationRoute(current, operation, ctx, caller)
    ) {
      throw rt.operationNotFoundError(operationId);
    }
    await arbiter.snapshot({ kind: "snapshot", snapshot: current.snapshot });
    rt.log.debug(
      {
        operationId,
        transferredBytes: current.snapshot.transfer?.transferredBytes,
        revision: current.snapshot.revision,
      },
      "Operation observer initial snapshot emitted",
    );
    if (
      current.snapshot.state === "completed" ||
      current.snapshot.state === "failed" ||
      current.snapshot.state === "cancelled"
    ) {
      return;
    }

    let ownerEpoch = 0;
    let updateSequence = 0;
    let revision = current.revision;
    let lastSnapshot = JSON.stringify(current.snapshot);
    updates = updateSub
      ? (async () => {
          for await (const updateMsg of updateSub) {
            if (signal.aborted) break;
            if (callerAuthority().checkNow() || terminalSeen) {
              stop();
              break;
            }
            const providerAuthorization = await verifyLocalAuthorization({
              kind: "provider-request",
              cache: rt.host.auth.authorityOwner,
              message: updateMsg,
              permission: observe,
              requiredCapabilities: [],
            });
            const provider = providerAuthorization.take();
            if (isErr(provider)) continue;
            const decoded = safeJson(updateMsg).take();
            if (
              isErr(decoded) ||
              !decoded ||
              typeof decoded !== "object" ||
              Array.isArray(decoded)
            )
              continue;
            const envelope = decoded as Record<string, unknown>;
            const latest = await rt.host.loadOperationRecord(operationId);
            const executor = envelope.ownerExecutorId;
            const connectionId = envelope.ownerConnectionId;
            const epoch =
              typeof envelope.ownerEpoch === "string" &&
              CANONICAL_POSITIVE_INTEGER.test(envelope.ownerEpoch)
                ? Number(envelope.ownerEpoch)
                : NaN;
            const sequence =
              typeof envelope.sequence === "string" &&
              CANONICAL_POSITIVE_INTEGER.test(envelope.sequence)
                ? Number(envelope.sequence)
                : NaN;
            const parsedUpdate = decodeOperationValue(
              ctx,
              "update",
              envelope.update,
            ).take();
            // A verified peer's update that does not match the declared codec
            // is a protocol failure, not silently discarded traffic.
            if (isErr(parsedUpdate)) {
              throw new Error(
                "operation update did not match the declared codec",
              );
            }
            if (
              typeof executor !== "string" ||
              typeof connectionId !== "string" ||
              typeof envelope.occurredAt !== "string" ||
              envelope.operationId !== operationId ||
              envelope.apiId !== latest?.apiId ||
              envelope.operation !== latest?.operation ||
              envelope.deploymentId !== rt.operationDeploymentId ||
              !latest ||
              !rt.matchesOperationRoute(latest, operation, ctx, caller) ||
              latest.snapshot.state === "completed" ||
              latest.snapshot.state === "failed" ||
              latest.snapshot.state === "cancelled" ||
              latest.cancelRequestedAt ||
              Date.parse(latest.leaseExpiresAt) <= Date.now() ||
              latest.ownerEpoch !== epoch ||
              latest.ownerInstanceId !== executor ||
              latest.ownerConnectionId !== connectionId ||
              provider.binding.kind !== "service" ||
              provider.binding.participantId !== rt.host.contractId ||
              provider.binding.deploymentId !== rt.operationDeploymentId ||
              provider.runtimeId !== latest.ownerConnectionId ||
              !Number.isSafeInteger(epoch) ||
              !Number.isSafeInteger(sequence) ||
              epoch < ownerEpoch ||
              (epoch === ownerEpoch && sequence <= updateSequence)
            )
              continue;
            ownerEpoch = epoch;
            updateSequence = sequence;
            const wireUpdate = encodeOperationValue(
              ctx,
              "update",
              parsedUpdate,
            ).take();
            if (isErr(wireUpdate)) {
              throw new Error("operation update could not be re-encoded");
            }
            if (terminalSeen) break;
            if (
              !arbiter.update({
                kind: "event",
                sequence: latest.sequence,
                event: {
                  type: "update",
                  operationId,
                  sequence,
                  timestamp: envelope.occurredAt,
                  update: wireUpdate,
                  snapshot: latest.snapshot,
                },
              })
            ) {
              // The bounded observer buffer cannot admit another valid update:
              // fail only this observer with a slow-consumer outcome.
              throw new Error("operation observer update buffer overflow");
            }
          }
        })()
      : Promise.resolve();

    for (;;) {
      if (signal.aborted) throw new Error("operation watch aborted");
      if (rt.operationRecoveryAbort.signal.aborted || stopped) {
        if (callerAuthority().checkNow()) {
          throw new Error("authorization unavailable");
        }
        throw new Error("operation watch source ended");
      }
      let nextRecord: DurableOperationRecord;
      const event = pendingEvent;
      pendingEvent = undefined;
      if (event) {
        if (event.kind === "deleted") {
          throw new Error("operation watch source ended");
        }
        nextRecord = event.record;
      } else if (watchLost) {
        watchLost = false;
        if (
          rt.operationRecoveryAbort.signal.aborted ||
          rt.operationRecoveryIndexes.size === 0
        ) {
          throw new Error("operation watch source ended");
        }
        const reloaded = await rt.host.loadOperationRecord(operationId);
        if (signal.aborted) throw new Error("operation watch aborted");
        if (
          !reloaded ||
          reloaded.deploymentId !== rt.operationDeploymentId ||
          !rt.matchesOperationRoute(reloaded, operation, ctx, caller)
        ) {
          throw new Error("operation watch source ended");
        }
        nextRecord = reloaded;
      } else {
        if (rt.operationRecoveryIndexes.size === 0) {
          throw new Error("operation watch source ended");
        }
        await new Promise<void>((resolve) => {
          wake = () => {
            wake = undefined;
            resolve();
          };
        });
        continue;
      }
      if (nextRecord.revision <= revision) continue;
      revision = nextRecord.revision;
      if (!rt.matchesOperationRoute(nextRecord, operation, ctx, caller)) {
        throw new Error("operation watch source ended");
      }
      if (callerAuthority().checkNow()) {
        throw new Error("authorization unavailable");
      }
      const terminal =
        nextRecord.snapshot.state === "completed" ||
        nextRecord.snapshot.state === "failed" ||
        nextRecord.snapshot.state === "cancelled";
      // Lease-only writes advance the storage revision without changing the
      // business snapshot; they must not invent progress.
      const snapshotJson = JSON.stringify(nextRecord.snapshot);
      if (snapshotJson === lastSnapshot && !terminal) continue;
      lastSnapshot = snapshotJson;
      if (terminal) {
        // Freeze further update admission before the authoritative terminal
        // snapshot; already admitted updates are already queued ahead of it.
        terminalSeen = true;
      }
      await arbiter.snapshot({
        kind: "snapshot",
        snapshot: nextRecord.snapshot,
      });
      rt.log.debug(
        {
          operationId,
          transferredBytes: nextRecord.snapshot.transfer?.transferredBytes,
          revision: nextRecord.snapshot.revision,
        },
        "Operation observer durable snapshot emitted",
      );
      if (terminal) return;
    }
  } finally {
    stop();
    signal.removeEventListener("abort", stop);
    await updates.catch(() => {});
    updateLease?.release();
  }
}
