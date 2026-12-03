import type {
  TrellisServiceSession,
  SurfaceGroupName,
  SurfaceKeysForGroup,
  SurfaceLeafName,
} from "./service.ts";
// Every service serves requests: select the provider protocol build before
// anything uses the protocol.
import "../../auth/protocol_wasm_provider.ts";
import { type NatsConnection } from "@nats-io/nats-core";
import type { VerifiedAuthority } from "../../auth/authority.ts";
import type { StoreError } from "../../errors/index.ts";
import { TypedKV } from "../../kv.ts";
import {
  type StoreOperationError,
  type StoreWaitOptions,
  TypedStore,
  type TypedStoreEntry,
} from "../../store.ts";
import { Type } from "typebox";
import { ContractResourceBindingsSchema } from "../../participant_runtime/schemas.ts";
import {
  type TransportLease,
  type TrellisTransportProvider,
} from "../../transport/generations.ts";
import type { InferSchemaType } from "../../participant.ts";
import type { RuntimeApi } from "../../participant_runtime/api.ts";
import type {
  ParticipantJobsMetadata,
  ParticipantKvMetadata,
} from "../../participant_runtime/metadata.ts";
import { type GeneratedParticipant } from "../../participant_runtime/participant.ts";
import { lowerCamelSurfaceName } from "../../participant_runtime/surface_names.ts";
import {
  AsyncResult,
  BaseError,
  type MaybeAsync,
  Result,
} from "@oatscenter/result";
import {
  type ServiceHealthCheckFn,
  type ServiceHealthInfoFn,
} from "./health.ts";
import { type ServiceReadinessOpts } from "./lifecycle.ts";
import type { EventDesc } from "../../participant.ts";
import type {
  EventListenerContext,
  EventOpts,
  HandlerTrellis,
  LiveEventOf,
  LiveHandlerContext,
  LiveInputOf,
  LivesOf,
  OperationHandlerContext,
  OperationHandlerErrorOf,
  OperationOutputOf,
  OperationProgressOf,
  OperationRegistration as RootOperationRegistration,
  OperationTransferContextOf,
  OperationUpdateOf,
  ProviderGenerationAttachment,
  RpcHandlerContext,
  RpcHandlerErrorOf,
} from "../../session.ts";
import { logger as noopLogger, type LoggerLike } from "../../globals.ts";
import { type ProviderHandlerClient } from "../../provider.ts";
import { serviceRuntimeLogger } from "./logger.ts";
import { UnexpectedError, ValidationError } from "../../errors/index.ts";
import {
  ActiveJob as PublicActiveJob,
  type JobHandlerOptions,
  JobRef,
  type JobSubmitOutcome,
  type JobUpdatesOptions,
  type JobUpdateSubscription,
  JobWorkerHostAdapter,
} from "../../jobs.ts";
import { normalizeJobKeyPolicy } from "./internal_jobs/key-coordinator.ts";
import type {
  JobKeyConcurrencyBinding,
  JobQueuePolicyBinding,
} from "./internal_jobs/key-coordinator.ts";
import type {
  JobsBinding,
  JobsQueueBinding,
} from "./internal_jobs/bindings.ts";
import {
  type OutboxDispatcherOptions,
  type OutboxJobDispatchOutcome,
  type OutboxMessage,
  type SqlDialect,
  type SqlExecutor,
  type SqlOutboxTables,
} from "../outbox_inbox.ts";
import { type TrellisServiceEnrollmentOpts } from "./enrollment.ts";

export const ServiceSignedAuthorizationSchema = Type.Object({
  participantId: Type.String(),
  participantDigest: Type.String(),
  resourceRuntime: ContractResourceBindingsSchema,
});

export type ResourceBindingJobsQueue = {
  queueType: string;
  publishPrefix: string;
  workSubject: string;
  consumerName: string;
  payload: { schema: string };
  update?: { schema: string };
  updatesPrefix?: string;
  result?: { schema: string };
  maxDeliver: number;
  backoffMs: number[];
  ackWaitMs: number;
  defaultDeadlineMs?: number;
  keyConcurrency?: JobKeyConcurrencyBinding;
  queue?: JobQueuePolicyBinding;
};

export type ResourceBindingJobs = {
  serviceName: string;
  namespace: string;
  workStream?: string;
  queues: Record<string, ResourceBindingJobsQueue>;
};

export function normalizeResourceJobsBinding(
  binding: ResourceBindingJobs,
): JobsBinding {
  const queues: Record<string, JobsQueueBinding> = {};
  for (const [name, queue] of Object.entries(binding.queues)) {
    const baseQueue = baseJobsQueueBinding(queue);
    if (!queue.keyConcurrency) {
      queues[name] = {
        ...baseQueue,
        ...(queue.queue ? { queue: normalizeQueuePolicy(queue.queue) } : {}),
      };
      continue;
    }

    const policy = normalizeJobKeyPolicy({
      keyConcurrency: queue.keyConcurrency,
      queue: queue.queue,
    });
    queues[name] = {
      ...baseQueue,
      keyConcurrency: {
        key: policy.key,
        maxActive: policy.maxActive,
        heartbeatIntervalMs: policy.heartbeatIntervalMs,
        heartbeatTtlMs: policy.heartbeatTtlMs,
        stalePolicy: policy.stalePolicy,
      },
      queue: policy.queue,
    };
  }
  return {
    serviceName: binding.serviceName,
    namespace: binding.namespace,
    queues,
  };
}

export function baseJobsQueueBinding(
  queue: ResourceBindingJobsQueue,
): Omit<JobsQueueBinding, "keyConcurrency" | "queue"> {
  return {
    queueType: queue.queueType,
    publishPrefix: queue.publishPrefix,
    workSubject: queue.workSubject,
    consumerName: queue.consumerName,
    payload: queue.payload,
    ...(queue.update ? { update: queue.update } : {}),
    ...(queue.updatesPrefix ? { updatesPrefix: queue.updatesPrefix } : {}),
    ...(queue.result ? { result: queue.result } : {}),
    maxDeliver: queue.maxDeliver ?? 5,
    backoffMs: queue.backoffMs ?? [5_000, 30_000, 120_000, 600_000],
    ackWaitMs: queue.ackWaitMs ?? 5_000,
    ...(queue.defaultDeadlineMs !== undefined
      ? { defaultDeadlineMs: queue.defaultDeadlineMs }
      : {}),
  };
}

export function normalizeQueuePolicy(
  queue: JobQueuePolicyBinding,
): JobsQueueBinding["queue"] {
  return {
    maxQueuedPerKey: queue.maxQueuedPerKey ?? 0,
    whenFull: queue.whenFull ?? "reject",
  };
}

export type ResourceBindingEventConsumer = {
  stream: string;
  consumerName: string;
  resourceId: string;
  filterSubjects: string[];
  replay: "new" | "all";
  concurrency: number;
  ackWaitMs: number;
  maxDeliver: number;
  backoffMs: number[];
  replayBinding: { stream: string; consumerName: string };
};

export type RpcMethodName<TA extends RuntimeApi> = keyof TA["rpc"] & string;
export type RpcMethodInput<
  TA extends RuntimeApi,
  M extends RpcMethodName<TA>,
> = InferSchemaType<TA["rpc"][M]["input"]>;
export type RpcMethodOutput<
  TA extends RuntimeApi,
  M extends RpcMethodName<TA>,
> = InferSchemaType<TA["rpc"][M]["output"]>;
export type TrellisServiceRuntimeCreateOpts<
  TOwnedApi extends RuntimeApi,
  TTrellisApi extends RuntimeApi | undefined = TOwnedApi,
> = {
  log?: LoggerLike | false;
  timeout?: number;
  stream?: string;
  api: TOwnedApi;
  trellisApi?: TTrellisApi;
  version?: string;
  health?: TrellisServiceHealthOpts;
  readiness?: ServiceReadinessOpts;
  stopTimeoutMs?: number;
};

export type TrellisServiceHealthOpts = {
  publishIntervalMs?: number;
};

export type TrellisServiceRuntimeOpts = {
  log?: LoggerLike | false;
  timeout?: number;
  stream?: string;
  version?: string;
  health?: TrellisServiceHealthOpts;
  /** A readiness probe: a file and/or an HTTP endpoint that report serving. */
  readiness?: ServiceReadinessOpts;
  /**
   * How long a stop waits for requests, event deliveries and jobs in flight
   * before it hands the rest back to other instances. 25 seconds by default,
   * inside Kubernetes' default 30-second grace period.
   */
  stopTimeoutMs?: number;
};

export function resolveServiceLogger(log?: LoggerLike | false): LoggerLike {
  return log === false ? noopLogger : (log ?? serviceRuntimeLogger);
}

export function surfaceGroupName(key: string): string {
  return lowerCamelIdent(key.split(".")[0] ?? key);
}

export function surfaceLeafName(key: string): string {
  const parts = key.split(".");
  parts.shift();
  return lowerCamelIdent(parts.length === 0 ? key : parts.join("."));
}

export function lowerCamelIdent(value: string): string {
  return lowerCamelSurfaceName(value) || "_";
}

export function addSurfaceLeaf<TLeaf>(
  surface: Record<string, Record<string, TLeaf>>,
  key: string,
  leaf: TLeaf,
): void {
  const group = surfaceGroupName(key);
  surface[group] ??= {};
  surface[group][surfaceLeafName(key)] = leaf;
}

export type ResourceBindingKV = {
  bucket: string;
  history: number;
  ttlMs: number;
  maxValueBytes?: number;
};

export type ResourceBindingStore = {
  name: string;
  ttlMs: number;
  maxObjectBytes?: number;
  maxTotalBytes?: number;
};

export type ResourceBindings = {
  kv: Record<string, ResourceBindingKV>;
  store: Record<string, ResourceBindingStore>;
  jobs?: ResourceBindingJobs;
  eventConsumers?: Record<string, ResourceBindingEventConsumer>;
};

export const storeHandleConstructorToken: unique symbol = Symbol(
  "StoreHandle.constructorToken",
);

export const trellisServiceConstructorToken: unique symbol = Symbol(
  "TrellisService.constructorToken",
);

/**
 * Internal provider-ingress handle carried on a connected service session.
 *
 * Lets the service runtime install and retire per-generation provider intake
 * without widening the public `TrellisServiceSession` surface. @internal
 */
export const SERVICE_PROVIDER_INGRESS: unique symbol = Symbol(
  "trellis.service.providerIngress",
);

/**
 * Logical transport lifetime of a connected service.
 *
 * Installed after the generation manager exists. Its `closed()` resolves when
 * the logical connection ends (explicit close or an authoritative terminal
 * failure), not when one physical generation is reaped. @internal
 */
/** @internal The live settings handle, when the participant declares settings. */
export const SERVICE_CONFIG: unique symbol = Symbol("trellis.service.config");
/** Retires an enrolled instance with a memory-only key at a graceful stop. @internal */
export const SERVICE_RETIRE_OWN: unique symbol = Symbol(
  "trellis.service.retireOwn",
);

export const SERVICE_TRANSPORT_LIFETIME: unique symbol = Symbol(
  "trellis.service.transportLifetime",
);

/** Logical transport lifetime surface used by the service wait loop. @internal */
export type ServiceTransportLifetime = {
  closed(): Promise<void | Error>;
  isClosed(): boolean;
  retireAllIntake(): Promise<void>;
};

/** @internal */
export type ServiceProviderIngress = {
  install(target: {
    id: number;
    nc: NatsConnection;
    contextDigest: string;
    retainAuthority?: () => VerifiedAuthority;
    lease?: () => TransportLease;
    /**
     * Push each owning ingress's concrete cleanup scope into the manager before
     * async work, so cleanup is never a fallible late lookup. @internal
     */
    registerDisposal?: (handle: ProviderGenerationAttachment) => boolean;
  }): Promise<void>;
  /** Stop generic intake on a superseded generation. */
  retireIntake(id: number): void;
};

/** One Trellis surface that owns per-generation provider ingress. @internal */
export type ProviderIngressOwner = {
  installProviderIngress(
    target: Parameters<ServiceProviderIngress["install"]>[0],
  ): Promise<ProviderGenerationAttachment>;
  retireProviderIngress(id: number): void;
  /** Stops taking durable deliveries; resolves once those in hand are acked. */
  drainEventListeners(): Promise<void>;
  /** Hands the durable deliveries still in hand back at once. */
  abandonEventDeliveries(): void;
  /** Resolves once every started durable consumer exists at the broker. */
  eventListenersAttached(): Promise<void>;
  /** Takes no durable delivery until `serveEventDeliveries()`. */
  holdEventDeliveries(): void;
  /** Takes durable deliveries from here on. */
  serveEventDeliveries(): void;
  /** Ends every owned Live session as `local_shutdown`. */
  endLiveSessions(): Promise<void>;
};

export abstract class StoreHandle {
  abstract readonly binding: ResourceBindingStore;

  abstract open(): AsyncResult<TypedStore, StoreError>;

  /**
   * Waits for a staged object to appear in the bound store and returns its entry.
   */
  abstract waitFor(
    key: string,
    options?: StoreWaitOptions,
  ): AsyncResult<TypedStoreEntry, StoreOperationError>;
}

export class InternalStoreHandle extends StoreHandle {
  readonly binding: ResourceBindingStore;
  readonly #transport: TrellisTransportProvider;
  readonly #acquireTimeoutMs: number;
  readonly #alias: string;

  constructor(
    transport: TrellisTransportProvider,
    acquireTimeoutMs: number,
    alias: string,
    binding: ResourceBindingStore,
    token: typeof storeHandleConstructorToken,
  ) {
    super();
    if (token !== storeHandleConstructorToken) {
      throw new TypeError(
        "StoreHandle instances are created by TrellisService",
      );
    }
    this.#transport = transport;
    this.#acquireTimeoutMs = acquireTimeoutMs;
    this.#alias = alias;
    this.binding = binding;
  }

  open(): AsyncResult<TypedStore, StoreError> {
    return TypedStore.open(this.#transport, this.binding.name, {
      ttlMs: this.binding.ttlMs,
      maxObjectBytes: this.binding.maxObjectBytes,
      maxTotalBytes: this.binding.maxTotalBytes,
      bindOnly: true,
      acquireTimeoutMs: this.#acquireTimeoutMs,
      resourceName: this.#alias,
    });
  }

  /**
   * Waits for a staged object to appear in the bound store and returns its entry.
   */
  waitFor(
    key: string,
    options: StoreWaitOptions = {},
  ): AsyncResult<TypedStoreEntry, StoreOperationError> {
    return this.open().andThen((store) => store.waitFor(key, options));
  }
}

export function openServiceKvBindings<TKv extends ParticipantKvMetadata>(args: {
  /** Logical transport provider the handle acquires a generation from. */
  transport: TrellisTransportProvider;
  /** Budget for acquiring a generation on a finite resource operation. */
  acquireTimeoutMs: number;
  /**
   * Current resource bindings, re-read on every access so a resource that
   * materializes after connect becomes usable on the same attachment.
   */
  bindings: () => Readonly<Record<string, ResourceBindingKV>>;
  contractKv: TKv;
}): ServiceKvFacade<TKv> {
  const handles = new Map<
    string,
    { bucket: string; handle: TypedKV<unknown> }
  >();
  const facade: Record<string, unknown> = {};
  for (const [alias, metadata] of Object.entries(args.contractKv)) {
    Object.defineProperty(facade, alias, {
      enumerable: true,
      get: () => {
        const binding = args.bindings()[alias];
        if (!binding) {
          if (!metadata.required) return undefined;
          throw new Error(`Required KV binding '${alias}' is unavailable`);
        }
        const cached = handles.get(alias);
        if (cached && cached.bucket === binding.bucket) return cached.handle;
        const handle = TypedKV.bind(
          args.transport,
          binding.bucket,
          metadata.schema,
          {
            history: binding.history,
            ttl: binding.ttlMs,
            maxValueBytes: binding.maxValueBytes,
            bindOnly: true,
            isCurrent: () => args.bindings()[alias]?.bucket === binding.bucket,
            acquireTimeoutMs: args.acquireTimeoutMs,
            resourceName: alias,
          },
        ) as TypedKV<unknown>;
        handles.set(alias, { bucket: binding.bucket, handle });
        return handle;
      },
    });
  }
  return facade as ServiceKvFacade<TKv>;
}

export type TrellisServiceConnectOpts<
  TOwnedApi extends RuntimeApi = RuntimeApi,
  TTrellisApi extends RuntimeApi | undefined = TOwnedApi,
> = {
  /** Trellis HTTPS origin, or literal loopback HTTP origin for local development. */
  trellisUrl: string;
  participant: GeneratedServiceParticipant<TOwnedApi, TTrellisApi>;
  name?: string;
  /**
   * Provisioned service identity. Without it the service enrolls itself with
   * `enrollment` or `TRELLIS_ENROLLMENT_SECRET`; giving both is an error.
   */
  seed?: string;
  /** Enroll as a new instance with the deployment's enrollment secret. */
  enrollment?: TrellisServiceEnrollmentOpts;
  /** Discovery and connection timeout in milliseconds. */
  timeout?: number;
  /** Cancels discovery and connection establishment. */
  signal?: AbortSignal;
  /** Controls automatic telemetry initialization. Enabled by default. */
  telemetry?: TrellisServiceConnectTelemetryOpts;
  /** Configures the connected service runtime. */
  runtime?: TrellisServiceRuntimeOpts;
};

/** Controls automatic telemetry initialization for `TrellisService.connect()`. */
export type TrellisServiceConnectTelemetryOpts =
  | false
  | {
      /** Whether automatic telemetry initialization is enabled. Defaults to `true`. */
      enabled?: boolean;
    };

export type ServiceKvFacade<TKv extends ParticipantKvMetadata> = {
  [K in keyof TKv]: TKv[K]["required"] extends false
    ? TypedKV<TKv[K]["value"]> | undefined
    : TypedKV<TKv[K]["value"]>;
};

export type ServiceHandlerResources<
  TKv extends ParticipantKvMetadata,
  TJobs extends ParticipantJobsMetadata,
  TTrellisApi extends RuntimeApi,
> = {
  kv: ServiceKvFacade<TKv>;
  store: Record<string, StoreHandle>;
  jobs: ServiceJobsFacadeOf<TJobs, Trellis<TTrellisApi, TKv, TJobs>>;
};

export type Trellis<
  TTrellisApi extends RuntimeApi,
  TKv extends ParticipantKvMetadata = ParticipantKvMetadata,
  TJobs extends ParticipantJobsMetadata = ParticipantJobsMetadata,
> = HandlerTrellis<TTrellisApi> &
  ServiceHandlerResources<TKv, TJobs, TTrellisApi>;

export type GeneratedServiceParticipant<
  TOwnedApi extends RuntimeApi,
  TTrellisApi extends RuntimeApi | undefined,
  TJobs extends ParticipantJobsMetadata = ParticipantJobsMetadata,
  TKv extends ParticipantKvMetadata = ParticipantKvMetadata,
> = Omit<
  GeneratedParticipant,
  "companion" | "kind" | "requiredCapabilities"
> & {
  readonly kind: "service";
  readonly requiredCapabilities: readonly string[];
  readonly optionalCapabilities: readonly string[];
  readonly __runtimeTypes?: {
    ownedApi: TOwnedApi;
    api: TTrellisApi;
    jobs: TJobs;
    kv: TKv;
  };
};

export type ParticipantOwnedApi<
  TContract extends GeneratedServiceParticipant<
    RuntimeApi,
    RuntimeApi | undefined,
    ParticipantJobsMetadata
  >,
> = TContract extends {
  readonly __runtimeTypes?: { ownedApi: infer TOwnedApi };
}
  ? Extract<TOwnedApi, RuntimeApi>
  : RuntimeApi;

export type ParticipantTrellisApi<
  TContract extends GeneratedServiceParticipant<
    RuntimeApi,
    RuntimeApi | undefined,
    ParticipantJobsMetadata
  >,
> = TContract extends {
  readonly __runtimeTypes?: { api: infer TApi };
}
  ? Extract<TApi, RuntimeApi>
  : ParticipantOwnedApi<TContract>;

export type ParticipantJobsOf<
  TContract extends GeneratedServiceParticipant<
    RuntimeApi,
    RuntimeApi | undefined,
    ParticipantJobsMetadata,
    ParticipantKvMetadata
  >,
> = TContract extends { readonly __runtimeTypes?: { jobs: infer TJobs } }
  ? Extract<TJobs, ParticipantJobsMetadata>
  : Record<string, never>;

export type ParticipantKvOf<
  TContract extends GeneratedServiceParticipant<
    RuntimeApi,
    RuntimeApi | undefined,
    ParticipantJobsMetadata,
    ParticipantKvMetadata
  >,
> = TContract extends { readonly __runtimeTypes?: { kv: infer TKv } }
  ? Extract<TKv, ParticipantKvMetadata>
  : Record<string, never>;

/**
 * Flat, contract-selected client supplied to every public service callback.
 *
 * It exposes only selected outbound actions plus owned publishers, the bound
 * KV/Store resources, queues with the handler callback rebound to this client,
 * and the connection/availability utilities. Registration and lifecycle
 * methods live on the connected service instead.
 */
export type ServiceHandlerClient<
  TContract extends GeneratedServiceParticipant<
    RuntimeApi,
    RuntimeApi | undefined,
    ParticipantJobsMetadata,
    ParticipantKvMetadata
  >,
> = ProviderHandlerClient<
  TContract,
  TrellisServiceSession<
    ParticipantOwnedApi<TContract>,
    ParticipantTrellisApi<TContract>,
    ParticipantJobsOf<TContract>,
    ParticipantKvOf<TContract>
  >
>;

export type ParticipantEventName<
  TContract extends GeneratedServiceParticipant<
    RuntimeApi,
    RuntimeApi | undefined,
    ParticipantJobsMetadata
  >,
> = ServiceEventName<ParticipantTrellisApi<TContract>>;

export type ContractOperationName<
  TContract extends GeneratedServiceParticipant<
    RuntimeApi,
    RuntimeApi | undefined,
    ParticipantJobsMetadata
  >,
> = keyof ParticipantOwnedApi<TContract>["operations"] & string;

export type ContractLiveName<
  TContract extends GeneratedServiceParticipant<
    RuntimeApi,
    RuntimeApi | undefined,
    ParticipantJobsMetadata
  >,
> = LivesOf<ParticipantOwnedApi<TContract>>;

export type ContractJobName<
  TContract extends GeneratedServiceParticipant<
    RuntimeApi,
    RuntimeApi | undefined,
    ParticipantJobsMetadata,
    ParticipantKvMetadata
  >,
> = keyof ParticipantJobsOf<TContract> & string;

/** Typed RPC handler function for an extracted Trellis service handler. */
/**
 * Names of the RPCs a generated service participant owns, for example
 * `"Orders.Create"`; the `M` of {@link RpcHandler}.
 */
export type RpcName<
  TContract extends GeneratedServiceParticipant<
    RuntimeApi,
    RuntimeApi | undefined,
    ParticipantJobsMetadata,
    ParticipantKvMetadata
  >,
> = RpcMethodName<ParticipantOwnedApi<TContract>>;

export type RpcHandler<
  TContract extends GeneratedServiceParticipant<
    RuntimeApi,
    RuntimeApi | undefined,
    ParticipantJobsMetadata,
    ParticipantKvMetadata
  >,
  M extends RpcMethodName<ParticipantOwnedApi<TContract>>,
> = ({
  input,
  context,
  client,
}: {
  input: RpcMethodInput<ParticipantOwnedApi<TContract>, M>;
  context: RpcHandlerContext;
  client: ServiceHandlerClient<TContract>;
}) =>
  | Promise<
      Result<
        RpcMethodOutput<ParticipantOwnedApi<TContract>, M>,
        RpcHandlerErrorOf<ParticipantOwnedApi<TContract>, M>
      >
    >
  | Result<
      RpcMethodOutput<ParticipantOwnedApi<TContract>, M>,
      RpcHandlerErrorOf<ParticipantOwnedApi<TContract>, M>
    >;

/** Typed event listener function for an extracted Trellis service listener. */
export type ServiceEventHandler<
  TContract extends GeneratedServiceParticipant<
    RuntimeApi,
    RuntimeApi | undefined,
    ParticipantJobsMetadata,
    ParticipantKvMetadata
  >,
  E extends ParticipantEventName<TContract>,
> = (args: {
  event: ServiceEventOf<ParticipantTrellisApi<TContract>, E>;
  context: EventListenerContext;
  client: ServiceHandlerClient<TContract>;
}) => MaybeAsync<void, BaseError>;

/** Typed operation handler function for an extracted Trellis service handler. */
export type OperationHandler<
  TContract extends GeneratedServiceParticipant<
    RuntimeApi,
    RuntimeApi | undefined,
    ParticipantJobsMetadata,
    ParticipantKvMetadata
  >,
  O extends ContractOperationName<TContract>,
> = (
  args: OperationHandlerContext<
    InferSchemaType<ParticipantOwnedApi<TContract>["operations"][O]["input"]>,
    OperationProgressOf<ParticipantOwnedApi<TContract>, O>,
    OperationOutputOf<ParticipantOwnedApi<TContract>, O>,
    OperationTransferContextOf<ParticipantOwnedApi<TContract>, O>,
    OperationHandlerErrorOf<ParticipantOwnedApi<TContract>, O>,
    OperationUpdateOf<ParticipantOwnedApi<TContract>, O>
  > & {
    client: ServiceHandlerClient<TContract>;
  },
) => unknown | Promise<unknown>;

/** Typed live handler function for an extracted Trellis service handler. */
export type LiveHandler<
  TContract extends GeneratedServiceParticipant<
    RuntimeApi,
    RuntimeApi | undefined,
    ParticipantJobsMetadata,
    ParticipantKvMetadata
  >,
  F extends ContractLiveName<TContract>,
> = (
  context: LiveHandlerContext<
    LiveInputOf<ParticipantOwnedApi<TContract>, F>,
    LiveEventOf<ParticipantOwnedApi<TContract>, F>
  > & { client: ServiceHandlerClient<TContract> },
) => unknown | Promise<unknown>;

/** Typed job handler function for an extracted Trellis service job. */
export type JobHandler<
  TContract extends GeneratedServiceParticipant<
    RuntimeApi,
    RuntimeApi | undefined,
    ParticipantJobsMetadata,
    ParticipantKvMetadata
  >,
  K extends ContractJobName<TContract>,
> = (args: {
  job: PublicActiveJob<
    ParticipantJobsOf<TContract>[K]["payload"],
    ParticipantJobsOf<TContract>[K]["result"],
    ParticipantJobsOf<TContract>[K]["update"]
  >;
  client: ServiceHandlerClient<TContract>;
}) => Promise<Result<ParticipantJobsOf<TContract>[K]["result"], BaseError>>;

/** Typed health info function for an extracted service health handler. */
export type HealthInfoHandler = ServiceHealthInfoFn;

/** Typed health check function for an extracted service health handler. */
export type HealthCheckHandler = ServiceHealthCheckFn;

/**
 * One service job queue whose worker callback receives `TClient`.
 */
export type ServiceJobQueue<TPayload, TResult, TUpdate, TClient> = {
  create(
    payload: TPayload,
  ): AsyncResult<JobRef<TPayload, TResult, TUpdate>, BaseError>;
  submit(
    payload: TPayload,
  ): AsyncResult<JobSubmitOutcome<TPayload, TResult, TUpdate>, BaseError>;
  updates(
    jobId: string,
    options?: JobUpdatesOptions,
  ): AsyncResult<JobUpdateSubscription<TUpdate>, BaseError>;
  handle(
    handler: (args: {
      job: PublicActiveJob<TPayload, TResult, TUpdate>;
      client: TClient;
    }) => Promise<Result<TResult, BaseError>>,
    options?: JobHandlerOptions,
  ): void;
};

/**
 * Jobs facade that rebinds every queue's worker callback to `TClient`.
 */
export type ServiceJobsFacadeOf<
  TJobs extends ParticipantJobsMetadata,
  TClient,
> = {
  [K in keyof TJobs]: ServiceJobQueue<
    TJobs[K]["payload"],
    TJobs[K]["result"],
    TJobs[K]["update"],
    TClient
  >;
};

export type ServiceEventName<TA extends RuntimeApi> = keyof TA["events"] &
  string;
export type ServiceEventOf<
  TA extends RuntimeApi,
  E extends ServiceEventName<TA>,
> =
  TA["events"][E] extends EventDesc<infer TEvent>
    ? InferSchemaType<TEvent>
    : never;
export type ServiceEventPayloadOf<
  TA extends RuntimeApi,
  E extends ServiceEventName<TA>,
> = ServiceEventOf<TA, E> & Record<string, unknown>;

/** Runs SQL outbox work inside a caller-owned service database transaction. */
export type SqlOutboxTransactionRunner<TTx> = <TResult>(
  work: (context: {
    tx: TTx;
    executor: SqlExecutor;
  }) => Promise<TResult> | TResult,
) => Promise<TResult>;

/** Options shared by all Trellis SQL outbox service bindings. */
export type TrellisServiceSqlOutboxCommonOptions = {
  /** SQL dialect used by the Trellis helper tables. */
  readonly dialect: SqlDialect;
  /** Optional Trellis helper-table names; omitted names use Trellis defaults. */
  readonly tables?: Partial<SqlOutboxTables>;
  /** Optional process-local dispatcher tuning. */
  readonly dispatcher?: OutboxDispatcherOptions;
};

/** Options for binding a Trellis service to generic caller-owned SQL storage. */
export type TrellisServiceSqlOutboxExecutorOptions<TTx> =
  TrellisServiceSqlOutboxCommonOptions & {
    /** Non-transactional executor used by the process-local dispatcher. */
    readonly executor: SqlExecutor;
    /** Service-owned transaction runner for handler-scoped work. */
    readonly transaction: SqlOutboxTransactionRunner<TTx>;
  };

/** Options for binding a Trellis service to caller-owned SQL outbox storage. */
export type TrellisServiceSqlOutboxOptions<TTx> =
  TrellisServiceSqlOutboxExecutorOptions<TTx>;

/** Typed transaction-scoped event facade that enqueues prepared events. */
export type SqlOutboxEventEnqueueFacade<
  TEventApi extends RuntimeApi = RuntimeApi,
> = {
  readonly [TGroup in SurfaceGroupName<ServiceEventName<TEventApi>>]: {
    readonly [
      E in SurfaceKeysForGroup<
        ServiceEventName<TEventApi>,
        TGroup
      > as SurfaceLeafName<E>
    ]: {
      enqueue(
        event: ServiceEventPayloadOf<TEventApi, E>,
      ): AsyncResult<OutboxMessage, ValidationError | UnexpectedError>;
    };
  };
};

/** Returned by outbox.job.<queue>.create/submit inside a transaction. */
export type SqlOutboxJobSubmission = {
  readonly submissionId: string;
  readonly jobId: string;
  readonly queue: string;
  readonly mode: "create" | "submit";
};

/** Transaction-scoped facade for enqueuing job creation/submission intents. */
export type SqlOutboxJobEnqueueFacade<TJobs extends ParticipantJobsMetadata> = {
  readonly [K in keyof TJobs]: {
    create(
      payload: TJobs[K]["payload"],
    ): AsyncResult<SqlOutboxJobSubmission, ValidationError | UnexpectedError>;
    submit(
      payload: TJobs[K]["payload"],
    ): AsyncResult<SqlOutboxJobSubmission, ValidationError | UnexpectedError>;
  };
};

/** Context supplied to `outbox.transaction(...)` work callbacks. */
export type SqlOutboxTransactionContext<
  TTx,
  TEventApi extends RuntimeApi = RuntimeApi,
  TJobs extends ParticipantJobsMetadata = ParticipantJobsMetadata,
> = {
  /** Service-owned transaction object supplied by the configured runner. */
  readonly tx: TTx;
  /** Transaction-scoped typed event enqueue facade. */
  readonly event: SqlOutboxEventEnqueueFacade<TEventApi>;
  /** Transaction-scoped typed job enqueue facade. */
  readonly job: SqlOutboxJobEnqueueFacade<TJobs>;
};

/** Startup-created SQL outbox dependency for transactional event/job enqueue. */
export type SqlOutbox<
  TTx,
  TEventApi extends RuntimeApi = RuntimeApi,
  TJobs extends ParticipantJobsMetadata = ParticipantJobsMetadata,
> = {
  /**
   * Runs service DB work and typed event/job enqueue operations in one SQL
   * transaction, notifying the dispatcher once after a successful commit.
   */
  transaction<TResult>(
    work: (
      context: SqlOutboxTransactionContext<TTx, TEventApi, TJobs>,
    ) => Promise<TResult> | TResult,
  ): AsyncResult<TResult, ValidationError | UnexpectedError>;
  /** Returns the durable queue-admission outcome once a job submission dispatches. */
  jobSubmissionOutcome(
    submissionId: string,
  ): AsyncResult<OutboxJobDispatchOutcome | undefined, UnexpectedError>;
};

export const MANAGED_JOB_WORKERS = Symbol("trellis.managedJobWorkers");

export type ManagedJobWorkers = {
  start(): AsyncResult<JobWorkerHostAdapter, BaseError>;
  /** Stop taking jobs; resolves once every running job has settled. */
  drain(): Promise<void>;
  stop(): AsyncResult<void, BaseError>;
};

export type ManagedJobsFacade<
  TJobs extends ParticipantJobsMetadata,
  TClient,
> = ServiceJobsFacadeOf<TJobs, TClient> & {
  [MANAGED_JOB_WORKERS]: ManagedJobWorkers;
};

export type ServiceHandleOperationLeaf = ((
  handler: (context: unknown) => unknown,
) => Promise<void>) &
  Pick<
    RootOperationRegistration<unknown, unknown, unknown, undefined, BaseError>,
    "control" | "reconcile"
  >;

export type ServiceHandleFacade = {
  readonly rpc: Record<
    string,
    Record<string, (handler: (args: unknown) => unknown) => Promise<void>>
  >;
  readonly live: Record<
    string,
    Record<string, (handler: (args: unknown) => unknown) => Promise<void>>
  >;
  readonly operation: Record<
    string,
    Record<string, ServiceHandleOperationLeaf>
  >;
};

export type ServiceEventPublishLeaf = {
  prepare(
    event: Record<string, unknown>,
  ): ReturnType<HandlerTrellis<RuntimeApi>["prepare"]>;
  publish(
    event: Record<string, unknown>,
  ): ReturnType<HandlerTrellis<RuntimeApi>["publish"]>;
};

export type ServiceEventLeaf = ServiceEventPublishLeaf & {
  listen(
    handler: (
      event: unknown,
      context: EventListenerContext,
    ) => MaybeAsync<void, BaseError>,
    subjectData?: Record<string, unknown>,
    opts?: EventOpts,
  ): AsyncResult<void, ValidationError | UnexpectedError>;
};
