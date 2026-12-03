import type { TrellisServiceRuntime } from "./core.ts";
import { type NatsConnection } from "@nats-io/nats-core";
import {
  type PermissionAtom,
  type RuntimeApi,
} from "../../participant_runtime/api.ts";
import { AsyncResult, BaseError } from "@oatscenter/result";

import { TransferError } from "../../errors/index.ts";
import { LiveProvider } from "../../live/provider.ts";
import {
  recordTrellisError,
  type TrellisErrorMetricAttributes,
} from "../../telemetry/mod.ts";
import {
  type HandlerFn,
  type MethodsOf,
  type OperationInputOf,
  type OperationOutputOf,
  type OperationProgressOf,
  type OperationRegistration,
  type OperationsOf,
  type OperationTransferContextOf,
  type OperationTransferHandle,
  type OperationUpdateOf,
  type RuntimeOperationDesc,
  type RuntimeOperationSnapshot,
  type TrellisOpts,
} from "../../session.ts";
import { type TransportLease } from "../../transport/generations.ts";
import { type FileInfo, type SendTransferGrant } from "../../transfer.ts";

export type TrellisServiceRuntimeOpts<TA extends RuntimeApi> = Omit<
  TrellisOpts<TA>,
  "api"
> & {
  api: TA;
  inboxPrefix: string;
  transferSupport?: RuntimeOperationTransferSupport;
  operationDeploymentId?: string;
  operationConnectionId?: string;
};

export type TrellisServiceRuntimeFor<TA extends RuntimeApi = RuntimeApi> = Omit<
  TrellisServiceRuntime,
  "mount" | "operationHandle"
> & {
  mount<M extends MethodsOf<TA>>(
    method: M,
    fn: HandlerFn<TA, M>,
  ): Promise<void>;
  operationHandle<O extends OperationsOf<TA>>(
    operation: O,
  ): OperationRegistration<
    OperationInputOf<TA, O>,
    OperationProgressOf<TA, O>,
    OperationOutputOf<TA, O>,
    OperationTransferContextOf<TA, O>,
    BaseError,
    OperationUpdateOf<TA, O>
  >;
};

export type RegisteredRuntimeOperationDesc = RuntimeOperationDesc & {
  permissions: RuntimeApi["operations"][string]["permissions"];
  callerCapabilities?: readonly string[];
  observeCapabilities?: readonly string[];
  cancelCapabilities?: readonly string[];
  controlCapabilities?: readonly string[];
};

export type RuntimeOperationTransferSession = {
  grant: SendTransferGrant;
  storageKey: string;
  transfer: OperationTransferHandle;
  /** Ends a `stream` upload its finished handler never completed reading. */
  release?: () => void;
};

export type RuntimeOperationTransferSupport = {
  openOperationTransfer(args: {
    sessionKey: string;
    connectionId: string;
    contextDigest: string;
    permission: PermissionAtom;
    requiredCapabilities: readonly string[];
    operationId: string;
    expiresInMs: number;
    maxBytes?: number;
    /** Deliver bytes to the running handler instead of staging them. */
    stream?: boolean;
    commit?: (
      stored: { info: FileInfo; storageKey: string },
      progress: NonNullable<RuntimeOperationSnapshot["transfer"]>,
    ) => Promise<void>;
    onError?: (error: TransferError) => Promise<void>;
    onProgress?: (
      progress: NonNullable<RuntimeOperationSnapshot["transfer"]>,
    ) => void;
  }): AsyncResult<RuntimeOperationTransferSession, TransferError>;
  /** Reads the exact committed attempt key without re-initiating a transfer. */
  openStagedOperation(
    stagingKey: string,
    committed: FileInfo,
  ): AsyncResult<OperationTransferHandle, TransferError>;
};

export type RuntimeOperationFence = Readonly<{
  ownerInstanceId: string;
  ownerConnectionId: string;
  ownerEpoch: number;
}>;

export const CANONICAL_POSITIVE_INTEGER = /^[1-9][0-9]*$/u;

/** Maximum admitted-but-not-yet-emitted observer entries. */
const OBSERVER_ARBITER_BOUND = 16;

/**
 * Serializes one Operation observer's backend notifications.
 *
 * A snapshot waiting to be emitted is coalesced to the latest authoritative
 * one; admitted updates are never dropped. The bounded buffer rejects further
 * updates so only that observer fails with a slow-consumer outcome.
 */
export class OperationObserverArbiter {
  readonly #emit: (value: unknown) => Promise<void>;
  readonly #updates: unknown[] = [];
  #pendingSnapshot: unknown | undefined;
  #snapshotDeferred: PromiseWithResolvers<void> | undefined;
  #draining = false;
  #failed = false;

  constructor(emit: (value: unknown) => Promise<void>) {
    this.#emit = emit;
  }

  /** Queue one authoritative snapshot, coalescing with a pending one. */
  snapshot(value: unknown): Promise<void> {
    this.#pendingSnapshot = value;
    // Capture the deferred locally: the drain loop starts synchronously inside
    // `#kick` and may clear `#snapshotDeferred` before this returns.
    const deferred = (this.#snapshotDeferred ??= Promise.withResolvers<void>());
    this.#kick();
    return deferred.promise;
  }

  /** Admit one transient update; false means the bound was exceeded. */
  update(value: unknown): boolean {
    if (this.#failed || this.#updates.length >= OBSERVER_ARBITER_BOUND) {
      return false;
    }
    this.#updates.push(value);
    this.#kick();
    return true;
  }

  #kick(): void {
    if (this.#draining || this.#failed) return;
    this.#draining = true;
    void (async () => {
      try {
        while (true) {
          const nextUpdate = this.#updates.shift();
          if (nextUpdate !== undefined) {
            await this.#emit(nextUpdate);
            continue;
          }
          if (this.#pendingSnapshot !== undefined) {
            const deferred = this.#snapshotDeferred;
            const value = this.#pendingSnapshot;
            this.#pendingSnapshot = undefined;
            this.#snapshotDeferred = undefined;
            await this.#emit(value);
            deferred?.resolve();
            continue;
          }
          // Clear the draining flag and re-check without awaiting, so a
          // snapshot or update queued during the last emit is never lost.
          this.#draining = false;
          if (
            this.#updates.length === 0 &&
            this.#pendingSnapshot === undefined
          ) {
            return;
          }
          this.#draining = true;
        }
      } catch {
        this.#failed = true;
        this.#updates.splice(0);
        this.#snapshotDeferred?.reject(
          new Error("operation observer emit failed"),
        );
        this.#snapshotDeferred = undefined;
      } finally {
        this.#draining = false;
      }
    })();
  }
}

export function traceIdFromTraceparent(
  traceparent: string | undefined,
): string | undefined {
  const [version, traceId, parentId, flags, extra] =
    traceparent?.split("-") ?? [];
  if (
    extra !== undefined ||
    !/^[0-9a-f]{2}$/u.test(version ?? "") ||
    version === "ff" ||
    !/^[0-9a-f]{32}$/u.test(traceId ?? "") ||
    traceId === "00000000000000000000000000000000" ||
    !/^[0-9a-f]{16}$/u.test(parentId ?? "") ||
    parentId === "0000000000000000" ||
    !/^[0-9a-f]{2}$/u.test(flags ?? "")
  ) {
    return undefined;
  }
  return traceId;
}

export function recordOperationServiceError(
  error: unknown,
  attributes: TrellisErrorMetricAttributes,
): void {
  recordTrellisError(error, {
    messagingSystem: "nats",
    surface: "operation",
    direction: "server",
    ...attributes,
  });
}

export function isOperationRevisionConflict(cause: unknown): boolean {
  const message =
    cause instanceof Error
      ? `${cause.message} ${
          cause.cause instanceof Error ? cause.cause.message : ""
        }`.toLowerCase()
      : "";
  return (
    message.includes("operation revision conflict") ||
    message.includes("wrong last sequence") ||
    message.includes("wrong last revision") ||
    message.includes("revision mismatch") ||
    message.includes("sequence mismatch")
  );
}

/**
 * Whether a verified caller is the creator of one durable operation.
 *
 * Observation and control authority is scoped to the exact creating principal
 * and authenticated application/deployment binding. A foreign principal or
 * binding is denied — the operation is not disclosed to a guesser.
 */
export function operationObserveAuthorized(
  runtime: {
    creatorPrincipalId: string;
    creatorBinding: import("../../auth/protocol_wasm.ts").SessionBinding;
  },
  caller?: {
    principalId: string;
    binding: import("../../auth/protocol_wasm.ts").SessionBinding;
  },
): boolean {
  return (
    !caller ||
    (runtime.creatorPrincipalId === caller.principalId &&
      Object.entries(runtime.creatorBinding).length ===
        Object.entries(caller.binding).length &&
      Object.entries(runtime.creatorBinding).every(
        ([key, value]) => Reflect.get(caller.binding, key) === value,
      ))
  );
}

/**
 * Whether a durable-operation update's executor fence still owns the operation.
 *
 * A legitimately signed internal update from a former executor — a stale epoch,
 * or a different instance — is rejected before any outer Live delivery.
 */
export function operationOwnerFenceHolds(
  runtime: { ownerInstanceId: string; ownerEpoch: number },
  fence: { ownerInstanceId: string; ownerEpoch: number },
): boolean {
  return (
    runtime.ownerInstanceId === fence.ownerInstanceId &&
    runtime.ownerEpoch === fence.ownerEpoch
  );
}

/**
 * Decouples per-generation intake subscriptions from a single shared consumer
 * loop, so a subscription can be installed on every admitted generation while
 * the operation protocol logic stays registered once. @internal
 */
export function createOperationIntakeQueue<T>(
  release?: (item: T) => void,
): AsyncIterable<T> & {
  push(value: T): void;
  close(): void;
} {
  const items: T[] = [];
  let wake: (() => void) | undefined;
  let closed = false;
  return {
    push(value) {
      if (closed) {
        // The consumer is gone: release any held pin immediately.
        release?.(value);
        return;
      }
      items.push(value);
      const resume = wake;
      wake = undefined;
      resume?.();
    },
    close() {
      closed = true;
      // Release every delivery that was accepted but never consumed.
      while (items.length > 0) release?.(items.shift() as T);
      const resume = wake;
      wake = undefined;
      resume?.();
    },
    async *[Symbol.asyncIterator]() {
      // Each delivery's held generation lease is retained through its full
      // handling and released when the consumer advances past it, unless an
      // accepted execution took ownership (which clears the lease).
      let previous: T | undefined;
      let started = false;
      const releasePrevious = () => {
        if (!started) return;
        release?.(previous as T);
        started = false;
        previous = undefined;
      };
      try {
        while (true) {
          // The consumer asked for the next item: the previous delivery's
          // handling is complete, so release its held generation pin now.
          if (items.length === 0) {
            releasePrevious();
            if (closed) return;
            await new Promise<void>((resolve) => {
              wake = resolve;
            });
          }
          while (items.length > 0) {
            releasePrevious();
            const item = items.shift() as T;
            previous = item;
            started = true;
            yield item;
          }
        }
      } finally {
        releasePrevious();
      }
    },
  };
}

/**
 * One message received by an operation intake, tagged with its receiving
 * generation and holding that generation's lease until handling completes.
 */
export type OperationIntakeDelivery = {
  nc: NatsConnection;
  lease?: TransportLease;
};

/**
 * One generation's operation observation provider and the cleanup for its
 * wildcard control subscription, retained until the generation retires.
 */
export type OperationLiveObservation = {
  provider: LiveProvider;
  /**
   * Ordered disposal: terminate owned sessions (publishing their signed ENDs),
   * then release retained authority. Idempotent on repeat.
   */
  close: () => Promise<void>;
};
