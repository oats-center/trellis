import type { Msg, MsgHdrs, NatsConnection } from "@nats-io/nats-core";
import type { Context } from "@opentelemetry/api";
import {
  BaseError,
  type BaseErrorSchema,
  err,
  type Result,
} from "@oatscenter/result";
import type { VerifiedAuthority } from "../../auth/authority.ts";
import type { SessionRequest } from "../../auth/protocol_wasm.ts";
import {
  OperationAlreadyTerminalError,
  OperationNotFoundError,
  type UnexpectedError,
} from "../../errors/index.ts";
import type { LoggerLike } from "../../globals.ts";
import type { TypedKV } from "../../kv.ts";
import type { OperationRefData } from "../../operations.ts";
import type {
  PermissionAtom,
  RuntimeApi,
} from "../../participant_runtime/api.ts";
import {
  callerErrorData,
  type DurableOperationRecord,
  logFailure,
  type RuntimeOperationRecord,
  type RuntimeOperationSnapshot,
  type Trellis,
  type TrellisAuth,
  type TrellisMode,
  type VerifiedCaller,
} from "../../session.ts";
import type {
  TransportLease,
  TrellisTransportProvider,
} from "../../transport/generations.ts";
import {
  type OperationIntakeDelivery,
  operationObserveAuthorized,
  type RegisteredRuntimeOperationDesc,
  type RuntimeOperationFence,
  type RuntimeOperationTransferSession,
  type RuntimeOperationTransferSupport,
} from "./core_support.ts";

export type CoreExecutionObservation = {
  fence: RuntimeOperationFence;
  attemptContext: Context;
  finish: (
    outcome:
      | "completed"
      | "failed"
      | "cancelled"
      | "lease_lost"
      | "interrupted"
      | "error",
  ) => void;
};

export type CoreGenerationIntakeTarget = {
  id: number;
  nc: NatsConnection;
  contextDigest: string;
  retainAuthority?: () => VerifiedAuthority;
  lease?: () => TransportLease;
};

export type CoreGenerationIntakeInstall = (
  target: CoreGenerationIntakeTarget,
) => Promise<{
  drain: () => Promise<void>;
  done: Promise<void>;
  dispose: () => Promise<void>;
}>;

/**
 * Typed bridge into the `Trellis` base class members needed by the internal
 * service-runtime operation modules.
 */
export interface CoreRuntimeHost {
  readonly name: string;
  readonly contractId: string | undefined;
  readonly contractDigest: string | undefined;
  readonly api: RuntimeApi;
  readonly auth: TrellisAuth;
  readonly connection: Trellis<RuntimeApi, TrellisMode>["connection"];
  readonly adaptiveTransport: boolean;
  loadOperationRecord(
    operationId: string,
  ): Promise<DurableOperationRecord | null>;
  superLoadOperationRecord(
    operationId: string,
  ): Promise<DurableOperationRecord | null>;
  saveOperationRecord(
    runtime: RuntimeOperationRecord,
    createOnly?: boolean,
  ): Promise<void>;
  operationStoreHandle(): Promise<TypedKV<DurableOperationRecord>>;
  declareGenerationIntake(
    id: string,
    install: CoreGenerationIntakeInstall,
  ): Promise<void>;
  retractFrameworkIntake(id: string): Promise<void>;
  rememberVerifiedRequest(
    msg: Msg,
    caller: VerifiedCaller,
    permission: PermissionAtom,
  ): Promise<void>;
  respondWithPayload(
    msg: Msg,
    payload: string,
    options: { headers?: MsgHdrs } | undefined,
    context: {
      method?: string;
      responseKind: "success" | "error";
    },
  ): Promise<Result<void, UnexpectedError>>;
  respondWithError(msg: Msg, error: Error | BaseError): Promise<void>;
  createRequestProof(
    subject: string,
    payload: string,
    reply: string,
    permission: PermissionAtom,
    role?: "consumer" | "provider",
  ): Promise<{
    proof: string;
    iat: number;
    requestId: string;
    contextDigest: string;
    request: SessionRequest;
  }>;
}

/**
 * Internal state container and shared fence/transport/error helpers for
 * `TrellisServiceRuntime`'s operation subsystems.
 */
export class CoreOperationContext {
  readonly host: CoreRuntimeHost;
  readonly nats: NatsConnection;
  readonly log: LoggerLike;
  readonly transferSupport?: RuntimeOperationTransferSupport;
  /**
   * Logical transport provider owning this runtime's physical generations. When
   * present, runtime lifecycle and cross-connection requests resolve through it
   * rather than the initial physical socket, which may itself be reaped.
   */
  readonly transport?: TrellisTransportProvider;
  readonly operationOwnerId: string;
  readonly operationConnectionId: string;
  readonly operationDeploymentId?: string;

  readonly operations = new Map<string, RuntimeOperationRecord>();
  readonly activeOperationFences = new Map<string, RuntimeOperationFence>();
  readonly runningOperationHandlers = new Set<string>();
  readonly operationExecutions = new Map<string, Promise<void>>();
  readonly operationReconciliation = new Map<
    string,
    (
      operationId: string,
      ownerEpoch?: number,
    ) => Promise<RuntimeOperationSnapshot>
  >();
  readonly operationTransferSessions = new Map<
    string,
    RuntimeOperationTransferSession
  >();
  readonly executionObservations = new Map<
    RuntimeOperationRecord,
    CoreExecutionObservation
  >();
  readonly operationUpdateSequences = new Map<string, number>();
  // Mounted operation-control subscriptions, keyed by control subject, with the
  // loop that serves them. Shutdown leaves this queue group and settles the
  // loops and any detached cancel task before the connection drains.
  readonly mountedOperationControls = new Map<
    string,
    { unsubscribe: () => void; loop: Promise<unknown> }
  >();
  readonly operationControlTasks = new Set<Promise<unknown>>();
  /** Coalesces concurrent per-operation control-loop installs by subject. */
  readonly operationControlInstalls = new Map<string, Promise<void>>();
  /**
   * Per accepted operation, the receiving generation's connection and a lease
   * that pins that generation through terminal work. Released when the
   * operation's fence is released.
   */
  readonly operationTransport = new Map<
    string,
    { nc: NatsConnection; lease?: TransportLease }
  >();
  /** Closes shared operation intake queues, releasing any queued delivery pins. */
  readonly operationIntakeClosers = new Set<() => void>();
  /** Lease renewal timers of executions this process owns; stopping ends them. */
  readonly operationLeaseHeartbeats = new Set<ReturnType<typeof setInterval>>();
  readonly operationRecoverers = new Map<
    string,
    (record: DurableOperationRecord) => Promise<void>
  >();
  readonly operationRecoveryIndexes = new Set<{
    nc: NatsConnection;
    records: Map<string, DurableOperationRecord>;
  }>();
  readonly operationRecordWaiters = new Map<
    string,
    Set<(record: DurableOperationRecord | undefined) => void>
  >();
  readonly operationWatchLostWaiters = new Set<() => void>();
  readonly operationTransportCloseWaiters = new WeakMap<
    NatsConnection,
    Set<() => void>
  >();
  readonly operationCancellationWatches = new Map<string, () => void>();
  readonly operationRecoveryAbort = new AbortController();
  operationRecoveryInstall?: Promise<void>;
  operationRecoveryScan?: ReturnType<typeof setInterval>;
  operationRecoveryTask?: Promise<void>;
  /** Drains fixed-connection intake subscriptions on stop. */
  readonly operationIntakeDrains = new Set<() => Promise<void>>();

  constructor(args: {
    host: CoreRuntimeHost;
    nats: NatsConnection;
    log: LoggerLike;
    transport?: TrellisTransportProvider;
    transferSupport?: RuntimeOperationTransferSupport;
    operationOwnerId: string;
    operationConnectionId: string;
    operationDeploymentId?: string;
  }) {
    this.host = args.host;
    this.nats = args.nats;
    this.log = args.log;
    this.transport = args.transport;
    this.transferSupport = args.transferSupport;
    this.operationOwnerId = args.operationOwnerId;
    this.operationConnectionId = args.operationConnectionId;
    this.operationDeploymentId = args.operationDeploymentId;
  }

  /**
   * Whether the runtime's logical transport is already closed. Resolved through
   * the provider's logical lifecycle, never a raw seed socket that may itself
   * have been reaped.
   */
  transportClosed(): boolean {
    return this.transport?.isClosed() ?? this.nats.isClosed();
  }

  operationFence(runtime: RuntimeOperationRecord): RuntimeOperationFence {
    return {
      ownerInstanceId: runtime.ownerInstanceId,
      ownerConnectionId: runtime.ownerConnectionId,
      ownerEpoch: runtime.ownerEpoch,
    };
  }

  ownsOperation(
    durable: Pick<
      DurableOperationRecord,
      "ownerInstanceId" | "ownerConnectionId" | "ownerEpoch" | "leaseExpiresAt"
    >,
    fence: RuntimeOperationFence,
  ): boolean {
    return (
      durable.ownerInstanceId === fence.ownerInstanceId &&
      durable.ownerConnectionId === fence.ownerConnectionId &&
      durable.ownerEpoch === fence.ownerEpoch &&
      Date.parse(durable.leaseExpiresAt) > Date.now()
    );
  }

  releaseOperationFence(
    operationId: string,
    fence: RuntimeOperationFence,
  ): void {
    const active = this.activeOperationFences.get(operationId);
    if (
      active?.ownerInstanceId === fence.ownerInstanceId &&
      active.ownerConnectionId === fence.ownerConnectionId &&
      active.ownerEpoch === fence.ownerEpoch
    ) {
      this.log.debug(
        { operationId, ...fence },
        "Operation owner fence released",
      );
      this.activeOperationFences.delete(operationId);
      this.operationTransferSessions.delete(operationId);
      this.operationUpdateSequences.delete(
        `${operationId}:${fence.ownerEpoch}`,
      );
      const watchKey = `${operationId}:${fence.ownerInstanceId}:${fence.ownerConnectionId}:${fence.ownerEpoch}`;
      const stopWatch = this.operationCancellationWatches.get(watchKey);
      if (stopWatch) {
        stopWatch();
      }
      this.releaseOperationTransport(operationId);
    } else {
      this.log.debug(
        {
          operationId,
          ...fence,
          activeOwnerEpoch: active?.ownerEpoch,
        },
        "Operation owner fence release did not match active owner",
      );
    }
  }

  /** Release the receiving-generation pin once an operation can no longer run. */
  releaseOperationTransport(operationId: string): void {
    const held = this.operationTransport.get(operationId);
    if (!held) return;
    this.operationTransport.delete(operationId);
    held.lease?.release();
    this.log.debug(
      {
        operationId,
        physicalClientId: held.nc.info?.client_id,
        leased: held.lease !== undefined,
      },
      "Operation execution transport pin released",
    );
  }

  /** The connection that should carry this operation's execution support traffic. */
  operationNats(operationId: string): NatsConnection {
    const pinned = this.operationTransport.get(operationId)?.nc;
    if (pinned) return pinned;
    // An operation that is not pinned to the generation that accepted it (for
    // example one recovered on this process) uses the current admitted
    // generation, never the initial seed socket, which may already be reaped.
    if (this.host.adaptiveTransport && this.transport) {
      return this.transport.currentNats();
    }
    return this.nats;
  }

  /**
   * Transfer an accepted delivery's already-held generation lease to the
   * operation execution so it is retained through terminal cleanup.
   *
   * The lease is acquired when the delivery is enqueued, never here: an
   * execution must not begin after a failed acquisition, and the receiving
   * generation is the one that accepted the start. When the operation is
   * already pinned (recovery/replay) this delivery's lease is left in place for
   * the consumer to release.
   */
  pinOperationTransport(
    operationId: string,
    nc: NatsConnection,
    delivery: OperationIntakeDelivery,
  ): void {
    if (this.operationTransport.has(operationId)) return;
    const lease = delivery.lease;
    delivery.lease = undefined;
    this.operationTransport.set(operationId, { nc, lease });
    this.log.debug(
      {
        operationId,
        ...this.activeOperationFences.get(operationId),
        physicalClientId: nc.info?.client_id,
        leased: lease !== undefined,
      },
      "Accepted operation execution transport pin captured",
    );
  }

  /** The runtime's own current authorization context digest, if any. */
  operationContextDigest(): string {
    const digest = this.host.auth.contextDigest;
    if (typeof digest === "function") return digest() ?? "";
    return digest ?? "";
  }

  async queueOperationFrame<T>(
    runtime: RuntimeOperationRecord,
    task: () => Promise<T>,
  ): Promise<T> {
    const previous = runtime.frameQueue;
    let release: (() => void) | undefined;
    runtime.frameQueue = new Promise<void>((resolve) => {
      release = resolve;
    });
    await previous;
    try {
      return await task();
    } finally {
      release?.();
    }
  }

  /**
   * Logs a failure once, under the error ID its caller sees, and returns what
   * the caller may see: the IDs without the cause. A failed Operation's line
   * names the caller that started it and the trace it started in.
   */
  operationFailureData(
    target: string,
    error: BaseError,
    runtime?: RuntimeOperationRecord,
  ): BaseErrorSchema {
    const context = error.getContext();
    const traceId = runtime?.telemetry?.traceparent.split("-")[1];
    logFailure(this.log, error, {
      ...(typeof context.operation === "string"
        ? { route: context.operation }
        : runtime
          ? { route: runtime.operation }
          : {}),
      ...(error.toSerializable().traceId === undefined && traceId
        ? { traceId }
        : {}),
      service: this.host.name,
      ...(runtime
        ? {
            caller: {
              principal: runtime.caller.principalId,
              session: runtime.caller.authorizationSessionId,
            },
          }
        : {}),
      extra: { operation_id: target },
    });
    return callerErrorData(error);
  }

  operationNotFoundError(operationId: string): OperationNotFoundError {
    return new OperationNotFoundError({ operationId });
  }

  operationAlreadyTerminalError(
    runtime: RuntimeOperationRecord | DurableOperationRecord,
  ): OperationAlreadyTerminalError {
    return new OperationAlreadyTerminalError({
      operationId:
        "invocationId" in runtime ? runtime.invocationId : runtime.id,
      state: runtime.snapshot.state,
      operation: runtime.operation,
      service: runtime.snapshot.service,
    });
  }

  matchesOperationRoute(
    runtime: RuntimeOperationRecord | DurableOperationRecord,
    operation: string,
    ctx: RegisteredRuntimeOperationDesc,
    caller?: VerifiedCaller,
  ): boolean {
    const invocationId =
      "invocationId" in runtime ? runtime.invocationId : runtime.id;
    const apiId = `${ctx.permissions?.invoke.apiId ?? ""}@${
      ctx.permissions?.invoke.apiVersion ?? ""
    }`;
    return (
      runtime.apiId === apiId &&
      runtime.operation === operation &&
      runtime.snapshot.id === invocationId &&
      runtime.snapshot.operation === operation &&
      operationObserveAuthorized(runtime, caller)
    );
  }

  rejectSignalWaiters(runtime: RuntimeOperationRecord): void {
    const result = err(this.operationAlreadyTerminalError(runtime));
    for (const waiter of runtime.signalWaiters) {
      waiter(result);
    }
    runtime.signalWaiters.clear();
  }
}

/** The resumable reference of a running operation, as callers receive it. */
export function operationRef(
  runtime: RuntimeOperationRecord,
): OperationRefData {
  return {
    id: runtime.id,
    service: runtime.service,
    operation: runtime.operation,
    deploymentId: runtime.deploymentId,
  };
}
