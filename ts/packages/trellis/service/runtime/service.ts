// Every service serves requests: select the provider protocol build before
// anything uses the protocol.
import "../../auth/protocol_wasm_provider.ts";
import { jetstream } from "@nats-io/jetstream";
import { renderUnicodeCompact } from "uqr";
import { type NatsConnection } from "@nats-io/nats-core";
import {
  observeTrellisConnection,
  type TrellisAvailability,
} from "../../connection.ts";
import {
  TrellisServiceRuntime,
  type TrellisServiceRuntimeFor,
} from "./core.ts";
import type { TrellisAuth as SessionAuth } from "../../auth/session_auth.ts";
import { connectProvisioned } from "../../auth/connection.ts";
import { acceptServerCertificateFor } from "../../native/certificate_acceptance.ts";
import { discoverNativeOAuth } from "../../native/discovery.ts";
import { Type } from "typebox";
import { ContractResourceBindingsSchema } from "../../participant_runtime/schemas.ts";
import {
  fixedTransportProvider,
  type TransportLease,
  type TrellisTransportProvider,
} from "../../transport/generations.ts";
import type { InferSchemaType } from "../../participant.ts";
import type { RuntimeApi } from "../../participant_runtime/api.ts";
import type {
  ParticipantJobsMetadata,
  ParticipantKvMetadata,
} from "../../participant_runtime/metadata.ts";
import type { ContractEventConsumers } from "../../participant_runtime/schemas.ts";
import {
  getParticipantRuntime,
  participantAvailability,
} from "../../participant_runtime/participant.ts";
import { type ConnectedActionName } from "../../participant_runtime/surface_names.ts";
import { AsyncResult, BaseError, isErr, Result } from "@oatscenter/result";
import { Value } from "typebox/value";
import { type ServiceHealth, ServiceHealthRuntime } from "./health.ts";
import { ServiceLifecycle, type ServicePhase } from "./lifecycle.ts";
import { createHealthHeartbeatPublisher } from "../../health_transport.ts";
import { API as WEBHOOKS_API } from "../../internal_sdk/generated/apis/webhooks/mod.js";
import { webhookHealthCheck } from "../../webhooks.ts";
import type {
  ActiveEventFacade,
  ActiveEventPublishFacade,
  HandlerTrellis,
  LiveEventOf,
  LiveInputOf,
  LiveRegistration as RootLiveRegistration,
  OperationHandlerContext,
  OperationHandlerErrorOf,
  OperationOutputOf,
  OperationProgressOf,
  OperationRegistration as RootOperationRegistration,
  OperationTransferContextOf,
  OperationUpdateOf,
  PreparedTrellisEvent,
  ProviderGenerationAttachment,
  RpcHandlerContext,
  RpcHandlerErrorOf,
} from "../../session.ts";
import { createTrellisInternal } from "../../session.ts";
import { type DownloadSource, ServiceTransfer } from "./transfer.ts";
import { type LoggerLike } from "../../globals.ts";
import {
  createProviderRuntime,
  PROVIDER_CALLER,
  SERVICE_DEPLOYMENT_ID,
  type ProviderCaller,
  type ProviderRuntime,
} from "../../provider.ts";
import {
  ConfigHandle,
  loadConfig,
  ownReading,
  type ParticipantConfig,
} from "../config.ts";
import { API as AUTH_API } from "../../internal_sdk/generated/apis/auth/mod.js";
import type { AuthOwnConfigResponse } from "../../internal_sdk/generated/types/index.js";
import {
  AuthError,
  TransferError,
  TransportError,
  UnexpectedError,
  ValidationError,
} from "../../errors/index.ts";
import { type ResourceExhaustedError } from "../../errors/ResourceExhaustedError.ts";
import type { ReceiveTransferGrant } from "../../transfer.ts";
import {
  ActiveJob as PublicActiveJob,
  JobNotEnqueuedError,
} from "../../jobs.ts";
import { JobManager as InternalJobManager } from "./internal_jobs/job-manager.ts";
import { readJobHistory } from "./internal_jobs/history.ts";
import { createNatsJobKeyCoordinator } from "./internal_jobs/key-coordinator.ts";
import type {
  JobKeyConcurrencyBinding,
  JobQueuePolicyBinding,
} from "./internal_jobs/key-coordinator.ts";
import {
  type PreparedJobSubmission as InternalPreparedJobSubmission,
  PreparedJobSubmissionSchema,
} from "./internal_jobs/types.ts";
import {
  observeNatsTrellisConnection,
  startConnectionTelemetry,
  transitionConnectionAvailability,
  type TrellisConnection,
} from "../../connection.ts";
import {
  OutboxDispatcher,
  type OutboxDispatchRuntime,
  type SqlDialect,
  SqlOutboxRepository,
  type SqlOutboxTables,
} from "../outbox_inbox.ts";
import { initTelemetry } from "../../telemetry/init.ts";
import {
  connectWithServiceIdentity,
  serviceIdentityStatus,
  type TrellisServiceEnrollmentOpts,
} from "./enrollment.ts";
import { Backoff } from "../../backoff.ts";
import {
  addSurfaceLeaf,
  InternalStoreHandle,
  normalizeResourceJobsBinding,
  openServiceKvBindings,
  resolveServiceLogger,
  type GeneratedServiceParticipant,
  type OperationHandler,
  type ResourceBindings,
  type ServiceJobsFacadeOf,
  type ServiceProviderIngress,
  type SqlOutbox,
  type SqlOutboxTransactionContext,
  type SqlOutboxTransactionRunner,
  type Trellis,
  type TrellisServiceConnectTelemetryOpts,
  type TrellisServiceRuntimeOpts,
  type TrellisServiceSqlOutboxExecutorOptions,
  type TrellisServiceSqlOutboxOptions,
  SERVICE_CONFIG,
  SERVICE_PROVIDER_INGRESS,
  SERVICE_RETIRE_OWN,
  SERVICE_TRANSPORT_LIFETIME,
  StoreHandle,
} from "./service_types.ts";
import {
  createSqlOutboxBaseExecutor,
  createSqlOutboxEventEnqueueFacade,
  createSqlOutboxJobEnqueueFacade,
  createSqlOutboxTransactionRunner,
  resolveSqlOutboxTables,
  toUnexpectedError,
} from "./service_outbox.ts";
import { createJobsFacade, operationOutputsEqual } from "./service_jobs.ts";

const ServiceSignedAuthorizationSchema = Type.Object({
  participantId: Type.String(),
  participantDigest: Type.String(),
  resourceRuntime: ContractResourceBindingsSchema,
});

type ResourceBindingJobsQueue = {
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

type ResourceBindingJobs = {
  serviceName: string;
  namespace: string;
  workStream?: string;
  queues: Record<string, ResourceBindingJobsQueue>;
};

export * from "./service_types.ts";
import type {
  ContractOperationName,
  ManagedJobWorkers,
  ParticipantJobsOf,
  ParticipantKvOf,
  ParticipantOwnedApi,
  ParticipantTrellisApi,
  ProviderIngressOwner,
  RpcMethodInput,
  RpcMethodName,
  RpcMethodOutput,
  ServiceEventPublishLeaf,
  ServiceHandleFacade,
  ServiceHandleOperationLeaf,
  ServiceHandlerResources,
  ServiceKvFacade,
  ServiceTransportLifetime,
  TrellisServiceRuntimeCreateOpts,
} from "./service_types.ts";
import {
  MANAGED_JOB_WORKERS,
  storeHandleConstructorToken,
  trellisServiceConstructorToken,
} from "./service_types.ts";

function createServiceEventPublishFacade<TA extends RuntimeApi>(outbound: {
  readonly api: TA;
  prepare(
    event: string,
    data: Record<string, unknown>,
  ): ReturnType<HandlerTrellis<TA>["prepare"]>;
  publish(
    event: string,
    data: Record<string, unknown>,
  ): ReturnType<HandlerTrellis<TA>["publish"]>;
}): ActiveEventPublishFacade<TA> {
  const surface: Record<string, Record<string, ServiceEventPublishLeaf>> = {};
  for (const event of Object.keys(outbound.api.events ?? {})) {
    addSurfaceLeaf(surface, event, {
      prepare: (payload) => outbound.prepare(event, payload),
      publish: (payload) => outbound.publish(event, payload),
    });
  }
  return surface as ActiveEventPublishFacade<TA>;
}

export type SurfaceGroupName<T extends string> =
  T extends `${infer Head}.${string}`
    ? ConnectedActionName<Head>
    : ConnectedActionName<T>;
export type SurfaceLeafName<T extends string> =
  T extends `${string}.${infer Tail}`
    ? ConnectedActionName<Tail>
    : ConnectedActionName<T>;
export type SurfaceKeysForGroup<
  TKeys extends string,
  TGroup extends string,
> = TKeys extends string
  ? SurfaceGroupName<TKeys> extends TGroup
    ? TKeys
    : never
  : never;

type TypedServiceHandleFacade<
  TOwnedApi extends RuntimeApi,
  TTrellisApi extends RuntimeApi,
  TKv extends ParticipantKvMetadata,
  TJobs extends ParticipantJobsMetadata,
> = {
  readonly rpc: {
    readonly [TGroup in SurfaceGroupName<RpcMethodName<TOwnedApi>>]: {
      readonly [
        M in SurfaceKeysForGroup<
          RpcMethodName<TOwnedApi>,
          TGroup
        > as SurfaceLeafName<M>
      ]: (
        handler: RpcHandleFn<TOwnedApi, TTrellisApi, M, TKv, TJobs>,
      ) => Promise<void>;
    };
  };
  readonly live: {
    readonly [TGroup in SurfaceGroupName<keyof TOwnedApi["lives"] & string>]: {
      readonly [
        F in SurfaceKeysForGroup<
          keyof TOwnedApi["lives"] & string,
          TGroup
        > as SurfaceLeafName<F>
      ]: (
        handler: LiveHandleFn<TOwnedApi, TTrellisApi, F, TKv, TJobs>,
      ) => Promise<void>;
    };
  };
  readonly operation: {
    readonly [
      TGroup in SurfaceGroupName<keyof TOwnedApi["operations"] & string>
    ]: {
      readonly [
        O in SurfaceKeysForGroup<
          keyof TOwnedApi["operations"] & string,
          TGroup
        > as SurfaceLeafName<O>
      ]: OperationHandleFn<TOwnedApi, TTrellisApi, O, TKv, TJobs>;
    };
  };
};

type RpcHandleFn<
  TOwnedApi extends RuntimeApi,
  TTrellisApi extends RuntimeApi,
  M extends RpcMethodName<TOwnedApi>,
  TKv extends ParticipantKvMetadata,
  TJobs extends ParticipantJobsMetadata,
> = (args: {
  input: RpcMethodInput<TOwnedApi, M>;
  context: RpcHandlerContext;
  client: Trellis<TTrellisApi, TKv, TJobs>;
}) =>
  | Promise<
      Result<RpcMethodOutput<TOwnedApi, M>, RpcHandlerErrorOf<TOwnedApi, M>>
    >
  | Result<RpcMethodOutput<TOwnedApi, M>, RpcHandlerErrorOf<TOwnedApi, M>>;

type LiveHandleFn<
  TOwnedApi extends RuntimeApi,
  TTrellisApi extends RuntimeApi,
  F extends keyof TOwnedApi["lives"] & string,
  TKv extends ParticipantKvMetadata,
  TJobs extends ParticipantJobsMetadata,
> = (context: {
  input: LiveInputOf<TOwnedApi, F>;
  caller: unknown;
  signal: AbortSignal;
  emit(
    event: LiveEventOf<TOwnedApi, F>,
  ): AsyncResult<void, ValidationError | UnexpectedError>;
  client: Trellis<TTrellisApi, TKv, TJobs>;
}) => unknown | Promise<unknown>;

type OperationHandleFn<
  TOwnedApi extends RuntimeApi,
  TTrellisApi extends RuntimeApi,
  O extends keyof TOwnedApi["operations"] & string,
  TKv extends ParticipantKvMetadata,
  TJobs extends ParticipantJobsMetadata,
> = OperationControlRegistration<TOwnedApi, O> &
  ((
    handler: (
      context: OperationHandlerContext<
        InferSchemaType<TOwnedApi["operations"][O]["input"]>,
        OperationProgressOf<TOwnedApi, O>,
        OperationOutputOf<TOwnedApi, O>,
        OperationTransferContextOf<TOwnedApi, O>,
        OperationHandlerErrorOf<TOwnedApi, O>,
        OperationUpdateOf<TOwnedApi, O>
      > & { client: Trellis<TTrellisApi, TKv, TJobs> },
    ) => unknown | Promise<unknown>,
  ) => Promise<void>);

/** Owner-fenced control and owner-routed reconciliation for a service operation. */
export type OperationControlRegistration<
  TOwnedApi extends RuntimeApi,
  O extends keyof TOwnedApi["operations"] & string,
> = Pick<
  RootOperationRegistration<
    InferSchemaType<TOwnedApi["operations"][O]["input"]>,
    OperationProgressOf<TOwnedApi, O>,
    OperationOutputOf<TOwnedApi, O>,
    OperationTransferContextOf<TOwnedApi, O>,
    OperationHandlerErrorOf<TOwnedApi, O>,
    OperationUpdateOf<TOwnedApi, O>
  >,
  "control" | "reconcile"
>;

type ServiceOperationRegistration<
  TOwnedApi extends RuntimeApi,
  TTrellisApi extends RuntimeApi,
  O extends keyof TOwnedApi["operations"] & string,
  TKv extends ParticipantKvMetadata = ParticipantKvMetadata,
  TJobs extends ParticipantJobsMetadata = ParticipantJobsMetadata,
> = OperationControlRegistration<TOwnedApi, O> & {
  handle(
    handler: (
      args: OperationHandlerContext<
        InferSchemaType<TOwnedApi["operations"][O]["input"]>,
        OperationProgressOf<TOwnedApi, O>,
        OperationOutputOf<TOwnedApi, O>,
        OperationTransferContextOf<TOwnedApi, O>,
        OperationHandlerErrorOf<TOwnedApi, O>,
        OperationUpdateOf<TOwnedApi, O>
      > & { client: Trellis<TTrellisApi, TKv, TJobs> },
    ) => unknown | Promise<unknown>,
  ): Promise<void>;
};

/**
 * Public connected-provider operation registration: the callable `handleXxx`
 * plus owner-fenced `control`/`reconcile`.
 */
export type OperationRegistration<
  TContract extends GeneratedServiceParticipant<
    RuntimeApi,
    RuntimeApi | undefined,
    ParticipantJobsMetadata,
    ParticipantKvMetadata
  >,
  O extends ContractOperationName<TContract>,
> = ((handler: OperationHandler<TContract, O>) => Promise<void>) &
  OperationControlRegistration<ParticipantOwnedApi<TContract>, O>;

export type LiveRegistration<
  TOwnedApi extends RuntimeApi,
  F extends keyof TOwnedApi["lives"] & string,
> = RootLiveRegistration<LiveInputOf<TOwnedApi, F>, LiveEventOf<TOwnedApi, F>>;

export type TrellisServiceConnectArgs<
  TContract extends GeneratedServiceParticipant<
    RuntimeApi,
    RuntimeApi | undefined,
    ParticipantJobsMetadata,
    ParticipantKvMetadata
  >,
> = {
  /** Trellis HTTPS origin, or literal loopback HTTP origin for local development. */
  trellisUrl: string;
  participant: TContract;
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

/** Connected provider runtime inferred from a service contract. */
export type ConnectedTrellisService<
  TContract extends GeneratedServiceParticipant<
    RuntimeApi,
    RuntimeApi | undefined,
    ParticipantJobsMetadata,
    ParticipantKvMetadata
  >,
> = ProviderRuntime<
  TContract,
  TrellisServiceSession<
    ParticipantOwnedApi<TContract>,
    ParticipantTrellisApi<TContract>,
    ParticipantJobsOf<TContract>,
    ParticipantKvOf<TContract>
  >
>;

/**
 * @internal Shared by Trellis-owned service bootstrap paths.
 */
export function createConnectedService<
  TOwnedApi extends RuntimeApi,
  TTrellisApi extends RuntimeApi,
  TJobs extends ParticipantJobsMetadata = ParticipantJobsMetadata,
  TKv extends ParticipantKvMetadata = ParticipantKvMetadata,
>(args: {
  name: string;
  auth: SessionAuth;
  nc: NatsConnection;
  /**
   * Logical transport provider owning this service's physical generations.
   * When present, outbound work and provider ingress follow the current
   * generation instead of one fixed `nc`. @internal
   */
  transport?: TrellisTransportProvider;
  /** Current admitted physical connection, falling back to the initial `nc`. @internal */
  activeNats?: () => NatsConnection;
  inboxPrefix: string;
  contextDigest: string | (() => string);
  operationConnectionId: string;
  contractId?: string;
  contractDigest?: string;
  participantDigest?: string;
  contractJobs: TJobs;
  contractKv: TKv;
  contractEventConsumers?: ContractEventConsumers;
  apiBindings?: Readonly<Record<string, unknown>>;
  /** `event:<Name>` subscribe needs explicitly declared by this participant. */
  ephemeralEventNeeds?: ReadonlySet<string>;
  runtime: TrellisServiceRuntimeCreateOpts<TOwnedApi, TTrellisApi>;
  bindings: ResourceBindings;
  /**
   * Live resource bindings, re-read so a resource that materializes after
   * connect is reachable through the service resource facade. @internal
   */
  liveBindings?: () => ResourceBindings;
  /**
   * Shared transport-admission gate for this service. Every outbound surface
   * (RPC, Live, events, operations) and every resource check consults it.
   * @internal
   */
  availability: TrellisAvailability;
  healthIdentity?: {
    instanceId: string;
    deploymentId: string;
  };
  /** Additional raw-transport hook for application-level bookkeeping. @internal */
  onTransportEvent?: (event: unknown) => void;
  /** Process-local connection handle started before the transport connected. @internal */
  telemetry?: ReturnType<typeof startConnectionTelemetry>;
  /** The process's lifecycle, started before the transport connected. @internal */
  lifecycle?: ServiceLifecycle;
  /** Live settings, whose rejections the `settings` health check reports. @internal */
  config?: ConfigHandle<Record<string, unknown>>;
}): Promise<TrellisServiceSession<TOwnedApi, TTrellisApi, TJobs, TKv>> {
  const resolvedLog = resolveServiceLogger(args.runtime.log);
  const lifecycle =
    args.lifecycle ?? new ServiceLifecycle(args.runtime.readiness, resolvedLog);
  const liveBindings = args.liveBindings ?? (() => args.bindings);
  // Resource handles follow the logical connection's current generation; a
  // runtime without a generation manager wraps its single connection.
  const serviceTransport: TrellisTransportProvider =
    args.transport ?? fixedTransportProvider(args.nc);
  const acquireTimeoutMs = args.runtime.timeout ?? 30_000;
  const onTransportEvent = (event: unknown) => {
    args.onTransportEvent?.(event);
  };
  const connection = args.transport
    ? observeTrellisConnection({
        kind: "service",
        transport: args.transport,
        availability: args.availability,
        onTransportEvent,
        log: false,
        lifecycleLog: {
          log: resolvedLog,
          context: { service: args.name },
        },
        ...(args.telemetry ? { telemetry: args.telemetry } : {}),
      })
    : observeNatsTrellisConnection({
        kind: "service",
        nc: args.nc,
        availability: args.availability,
        onTransportEvent,
        log: false,
        lifecycleLog: {
          log: resolvedLog,
          context: { service: args.name },
        },
        ...(args.telemetry ? { telemetry: args.telemetry } : {}),
      });
  const currentApi = (args.runtime.trellisApi ??
    args.runtime.api) as TOwnedApi & TTrellisApi;
  const runtimeApi = currentApi as TOwnedApi & TTrellisApi;

  const runtime = TrellisServiceRuntime.create(
    args.name,
    args.nc,
    {
      sessionKey: args.auth.sessionKey,
      sign: args.auth.sign,
      contextDigest: args.contextDigest,
      authorityOwner: args.auth.authorityOwner,
    },
    {
      log: resolvedLog,
      timeout: args.runtime.timeout,
      stream: args.runtime.stream,
      api: runtimeApi,
      contractId: args.contractId,
      contractDigest: args.contractDigest,
      inboxPrefix: args.inboxPrefix,
      connection,
      transferSupport: {
        openOperationTransfer: (transferArgs) =>
          getTransfer().createOperationUpload(transferArgs),
        openStagedOperation: (storageKey, committed) =>
          getTransfer().openStagedOperation(storageKey, committed),
      },
      operationDeploymentId: args.healthIdentity?.deploymentId,
      operationConnectionId: args.operationConnectionId,
      // The operation runtime owns per-generation start/reconcile intake through
      // the same generation provider as the outbound framework surfaces.
      ...(args.transport ? { transport: args.transport } : {}),
    },
  );

  const outbound = createTrellisInternal<TTrellisApi>(
    args.name,
    args.nc,
    {
      sessionKey: args.auth.sessionKey,
      sign: args.auth.sign,
      contextDigest: args.contextDigest,
      authorityOwner: args.auth.authorityOwner,
    },
    {
      log: resolvedLog,
      timeout: args.runtime.timeout,
      stream: args.runtime.stream,
      api: runtimeApi,
      contractId: args.contractId,
      contractDigest: args.contractDigest,
      inboxPrefix: args.inboxPrefix,
      eventConsumers: {
        metadata: args.contractEventConsumers,
        bindings: args.bindings.eventConsumers,
      },
      ephemeralEventNeeds: args.ephemeralEventNeeds ?? new Set(),
      ...(args.transport ? { transport: args.transport } : {}),
      connection,
    },
  );

  const resources: {
    transfer?: ServiceTransfer;
    handlerResources?: ServiceHandlerResources<TKv, TJobs, TTrellisApi>;
  } = {};
  const getTransfer = (): ServiceTransfer => {
    if (!resources.transfer) {
      throw new Error("service transfer helper accessed before initialization");
    }
    return resources.transfer;
  };
  const getHandlerResources = (): ServiceHandlerResources<
    TKv,
    TJobs,
    TTrellisApi
  > => {
    if (!resources.handlerResources) {
      throw new Error(
        "service resource handles accessed before initialization",
      );
    }
    return resources.handlerResources;
  };

  const handlerTrellis: Trellis<TTrellisApi, TKv, TJobs> = {
    rpc: outbound.rpc,
    event: createServiceEventPublishFacade(outbound),
    live: outbound.live,
    operation: outbound.operation,
    request: outbound.request.bind(outbound),
    prepare: (event, data) => outbound.prepare(event, data),
    publish: (event, data) => outbound.publish(event, data),
    publishPrepared: (event) => outbound.publishPrepared(event),
    stopEventListeners: () => outbound.stopEventListeners(),
    get kv() {
      return getHandlerResources().kv;
    },
    get store() {
      return getHandlerResources().store;
    },
    get jobs() {
      return getHandlerResources().jobs;
    },
  };

  const health = new ServiceHealthRuntime({
    serviceName: args.name,
    instanceId: args.healthIdentity?.instanceId,
    contractId: args.contractId ?? "unknown",
    contractDigest: args.participantDigest ?? "unknown",
    publishIntervalMs: args.runtime.health?.publishIntervalMs ?? 30_000,
    phase: () => lifecycle.phase,
  });
  health.add("nats", () => ({
    status:
      serviceTransport.isClosed() || serviceTransport.currentNats().isClosed()
        ? "failed"
        : "ok",
    ...(serviceTransport.isClosed()
      ? { summary: "NATS connection closed" }
      : {}),
  }));

  // A revision the service's own checks rejected degrades its health until
  // one is accepted.
  const settings = args.config;
  if (settings) health.add("settings", () => settings.healthCheck());

  // Each webhook endpoint feeds the service's health with the check Trellis
  // keeps for it, so a wrong or missing secret shows on the service.
  if (args.healthIdentity) {
    for (const [name, consumer] of Object.entries(
      args.contractEventConsumers ?? {},
    )) {
      if (!consumer.uses?.[WEBHOOKS_API.identity]) continue;
      health.add(
        `webhook:${name}`,
        webhookHealthCheck(
          serviceTransport,
          args.inboxPrefix,
          args.healthIdentity.deploymentId,
          name,
        ),
      );
    }
  }

  const heartbeatEnabled = args.healthIdentity !== undefined;
  let healthPublishTimer: ReturnType<typeof setInterval> | undefined;
  const healthPublishingAbort = new AbortController();
  const publishHealthSample = createHealthHeartbeatPublisher({
    nc: args.nc,
    auth: args.auth,
    transport: serviceTransport,
    inboxPrefix: args.inboxPrefix,
  });
  let publishingHeartbeat: Promise<void> | undefined;
  let publishAgain = false;
  const publishHealthHeartbeat = (): Promise<void> => {
    if (!args.healthIdentity || healthPublishingAbort.signal.aborted) {
      return Promise.resolve();
    }
    if (publishingHeartbeat) {
      // A sample taken before a phase change would hide it; send another.
      publishAgain = true;
      return publishingHeartbeat;
    }
    publishingHeartbeat = (async () => {
      let lease: TransportLease | undefined;
      try {
        lease = await serviceTransport.acquireCurrent({
          signal: healthPublishingAbort.signal,
          deadlineMs: Date.now() + acquireTimeoutMs,
          background: true,
        });
        if (healthPublishingAbort.signal.aborted) return;
        const sample = await health.sample();
        if (healthPublishingAbort.signal.aborted) return;
        // Pin the admitted generation through sampling and the JetStream PubAck.
        await publishHealthSample(sample);
      } catch (error) {
        resolvedLog.warn(
          { error },
          "Failed to build or publish health heartbeat",
        );
      } finally {
        lease?.release();
        publishingHeartbeat = undefined;
      }
      if (publishAgain) {
        publishAgain = false;
        await publishHealthHeartbeat();
      }
    })();
    return publishingHeartbeat;
  };
  const stopHealthPublishing = (): Promise<void> => {
    healthPublishingAbort.abort();
    if (healthPublishTimer !== undefined) {
      clearInterval(healthPublishTimer);
      healthPublishTimer = undefined;
    }
    // Already-published work finishes its PubAck before service teardown; stop
    // cancels pending admission and never acquires a replacement generation.
    return publishingHeartbeat ?? Promise.resolve();
  };

  const kv = openServiceKvBindings({
    transport: serviceTransport,
    acquireTimeoutMs,
    bindings: () => liveBindings().kv ?? {},
    contractKv: args.contractKv,
  });

  const operationTransfer = new ServiceTransfer({
    log: resolvedLog,
    name: args.name,
    connectionId: args.operationConnectionId,
    transport: serviceTransport,
    auth: { ...args.auth, contextDigest: args.contextDigest },
    stores: Object.fromEntries(
      Object.entries(args.bindings.store ?? {}).map(([alias, binding]) => [
        alias,
        new InternalStoreHandle(
          serviceTransport,
          acquireTimeoutMs,
          alias,
          binding,
          storeHandleConstructorToken,
        ),
      ]),
    ),
    ...(args.healthIdentity
      ? {
          operationStagingBucket: `trellis_operation_staging_${args.healthIdentity.deploymentId}`,
        }
      : {}),
  });

  const service = Reflect.construct(TrellisServiceSession, [
    args.name,
    args.auth,
    args.nc,
    runtime,
    outbound.event,
    outbound,
    handlerTrellis,
    kv,
    args.contractJobs,
    args.bindings,
    operationTransfer,
    health,
    stopHealthPublishing,
    connection,
    serviceTransport,
    acquireTimeoutMs,
    resolvedLog,
    lifecycle,
    args.runtime.stopTimeoutMs ?? 25_000,
    trellisServiceConstructorToken,
  ]) as TrellisServiceSession<TOwnedApi, TTrellisApi, TJobs, TKv>;
  resources.handlerResources = {
    kv: service.kv,
    store: service.store,
    jobs: service.jobs,
  };
  resources.transfer = operationTransfer;
  Object.defineProperty(service, SERVICE_DEPLOYMENT_ID, {
    value: args.healthIdentity?.deploymentId,
  });

  if (heartbeatEnabled) {
    // A phase change is reported at once, so a watcher sees it move.
    lifecycle.subscribe(() => void publishHealthHeartbeat());
    // So is what became of a revision of its settings.
    settings?.onOutcome(() => void publishHealthHeartbeat());
    // Generation 1 activates after construction, so admission must not block it.
    void publishHealthHeartbeat();
    healthPublishTimer = setInterval(() => {
      void publishHealthHeartbeat();
    }, health.publishIntervalMs);
    void serviceTransport
      .closed()
      .then(stopHealthPublishing, stopHealthPublishing);
  }

  return Promise.resolve(service);
}

export type RegisteredJobHandler<TPayload, TResult> = (
  job: PublicActiveJob<TPayload, TResult, unknown>,
) => Promise<Result<TResult, BaseError>>;

function connectServiceSession<
  const TContract extends GeneratedServiceParticipant<
    RuntimeApi,
    RuntimeApi | undefined,
    ParticipantJobsMetadata,
    ParticipantKvMetadata
  >,
>(
  args: TrellisServiceConnectArgs<TContract>,
): AsyncResult<
  TrellisServiceSession<
    ParticipantOwnedApi<TContract>,
    ParticipantTrellisApi<TContract>,
    ParticipantJobsOf<TContract>,
    ParticipantKvOf<TContract>
  >,
  AuthError | TransportError | UnexpectedError
> {
  return AsyncResult.from(
    (async () => {
      let connected: Awaited<ReturnType<typeof connectProvisioned>> | undefined;
      let lifecycle: ServiceLifecycle | undefined;
      const telemetry = startConnectionTelemetry("service");
      try {
        const name = args.name ?? args.participant.identity;
        lifecycle = new ServiceLifecycle(
          args.runtime?.readiness,
          resolveServiceLogger(args.runtime?.log),
        );
        if (args.telemetry !== false && args.telemetry?.enabled !== false)
          await initTelemetry(name);
        let ingress: ServiceProviderIngress | undefined;
        // A development Trellis's own certificate is accepted like a browser
        // would: by its fingerprint, asked once and remembered.
        await acceptServerCertificateFor(
          args.trellisUrl,
          args.participant.identity,
        );
        const discovered = await discoverNativeOAuth(args.trellisUrl, {
          signal: args.signal,
        });
        if (isErr(discovered)) throw discovered.error;
        const server = discovered.unwrapOrElse(() => {
          throw new Error("Native discovery result narrowed incorrectly");
        });
        const provisioned = {
          servers: [...server.natsServers],
          trellisInstanceId: server.trust.instanceId,
          transportAudience: server.trust.account,
          issuers: [server.trust.issuer],
          rotationSequence: server.trust.rotationSequence,
          natsSentinel: server.natsSentinel,
          seed: "",
          timeout: args.timeout,
          signal: args.signal,
        };
        const connect = () =>
          connectProvisioned(provisioned, "service", {
            onPreActivate: async (generation, retainAuthority) => {
              if (ingress) {
                // Readmitted with only the right to submit a build, this
                // build no longer answers for its instance: the deployment
                // moved past it. It stops rather than linger without
                // authority; a current build installs itself on connect.
                const lease = retainAuthority();
                const metadata =
                  lease.authority.extensions["trellis.nativeParticipant.v1"];
                lease.release();
                if (
                  metadata &&
                  typeof metadata === "object" &&
                  !Array.isArray(metadata) &&
                  metadata.participantDigest === ""
                ) {
                  const error = new Error(
                    "This build is no longer installed for its instance; restart it with the deployment's current build",
                  );
                  void connected?.manager.terminate(error);
                  throw error;
                }
              }
              await ingress?.install({
                id: generation.id,
                nc: generation.nc,
                contextDigest: generation.contextDigest,
                retainAuthority,
                lease: () => generation.lease(),
                registerDisposal: (handle) =>
                  generation.registerDisposal(handle),
              });
            },
            onDrain: (generation) => ingress?.retireIntake(generation.id),
          });
        const identity = await connectWithServiceIdentity({
          seed: args.seed,
          enrollment: args.enrollment,
          trellisUrl: server.issuer,
          origin: new URL(server.issuer).origin,
          signal: args.signal,
          participantId: args.participant.identity,
          participantDigest: args.participant.digest,
          log: resolveServiceLogger(args.runtime?.log),
          connect: async (seed) => {
            provisioned.seed = seed;
            connected = await connect();
            return connected;
          },
        });
        connected = identity.connected;
        let own = connected.owner.own();
        let binding = own.authority.binding;
        own.release();
        let authorization = Value.Parse(
          ServiceSignedAuthorizationSchema,
          connected.context.registry.authorization,
        );
        // A build whose participant differs from the instance's installed
        // revision submits itself, then connects again under the new revision.
        // A service claim has nothing installed yet, so whatever connects
        // first submits itself the same way.
        while (
          binding.kind === "service" &&
          (binding.participantId === "" ||
            binding.participantId === args.participant.identity) &&
          authorization.participantDigest !== args.participant.digest
        ) {
          await awaitServiceUpdate(
            connected,
            args.participant,
            resolveServiceLogger(args.runtime?.log),
            (text) => lifecycle?.status(text),
            args.signal,
          );
          await connected.manager.close();
          connected = await connect();
          own = connected.owner.own();
          binding = own.authority.binding;
          own.release();
          authorization = Value.Parse(
            ServiceSignedAuthorizationSchema,
            connected.context.registry.authorization,
          );
        }
        if (binding.kind !== "service")
          throw new Error("ServiceBindingRequired");
        if (
          binding.participantId !== args.participant.identity ||
          authorization.participantId !== binding.participantId
        )
          throw new Error("ServiceImplementationMismatch");
        const contract = getParticipantRuntime(args.participant);
        const manager = connected.manager;
        const owner = connected.owner;
        const configFields = args.participant.config ?? {};
        let config: ConfigHandle<Record<string, unknown>> | undefined;
        let readOwnConfig:
          ((atConnect: boolean) => Promise<AuthOwnConfigResponse>) | undefined;
        if (Object.keys(configFields).length > 0) {
          const configClient = createTrellisInternal(
            args.participant.identity,
            manager.currentNats(),
            {
              sessionKey: connected.auth.sessionKey,
              sign: connected.auth.sign,
              contextDigest: () => owner.ownDigest ?? "",
              authorityOwner: connected.auth.authorityOwner,
            },
            { inboxPrefix: connected.inboxPrefix, transport: manager },
          );
          readOwnConfig = (atConnect) =>
            configClient.requestOwnConfig(atConnect);
          config = await loadConfig({
            participantId: args.participant.identity,
            fields: configFields,
            read: readOwnConfig,
            report: (outcome) => configClient.reportOwnConfig(outcome),
            log: resolveServiceLogger(args.runtime?.log),
            status: (text) => lifecycle?.status(text),
            ...(args.signal ? { signal: args.signal } : {}),
          });
        }
        const service = await createConnectedService<
          ParticipantOwnedApi<TContract>,
          ParticipantTrellisApi<TContract>,
          ParticipantJobsOf<TContract>,
          ParticipantKvOf<TContract>
        >({
          name,
          nc: manager.currentNats(),
          auth: connected.auth,
          inboxPrefix: connected.inboxPrefix,
          contextDigest: () => owner.ownDigest ?? "",
          operationConnectionId: connected.context.runtimeId,
          contractId: binding.participantId,
          contractDigest: authorization.participantDigest,
          participantDigest: authorization.participantDigest,
          contractJobs: contract.jobs as ParticipantJobsOf<TContract>,
          contractKv: contract.kv as ParticipantKvOf<TContract>,
          contractEventConsumers: contract.eventConsumers,
          ephemeralEventNeeds: participantEphemeralEventNeeds(args.participant),
          runtime: {
            ...args.runtime,
            api: contract.ownedApi as ParticipantOwnedApi<TContract>,
            trellisApi: contract.api as ParticipantTrellisApi<TContract>,
          },
          bindings: {
            ...authorization.resourceRuntime,
            kv: authorization.resourceRuntime.kv ?? {},
            store: authorization.resourceRuntime.store ?? {},
          },
          liveBindings: () => {
            const resources = Value.Parse(
              ServiceSignedAuthorizationSchema,
              connected!.context.registry.authorization,
            ).resourceRuntime;
            return {
              ...resources,
              kv: resources.kv ?? {},
              store: resources.store ?? {},
            };
          },
          availability: participantAvailability(
            args.participant,
            authorization.resourceRuntime,
          ),
          healthIdentity: {
            instanceId: binding.instanceId,
            deploymentId: binding.deploymentId,
          },
          transport: manager,
          activeNats: () => manager.currentNats(),
          telemetry,
          lifecycle,
          ...(config ? { config } : {}),
        });
        ingress = service[SERVICE_PROVIDER_INGRESS];
        const generation = manager.currentGeneration();
        if (!generation) throw new Error("AdmissionUnavailable");
        await ingress.install({
          id: generation.id,
          nc: generation.nc,
          contextDigest: generation.contextDigest,
          lease: () => generation.lease(),
          registerDisposal: (handle) => generation.registerDisposal(handle),
        });
        service[SERVICE_TRANSPORT_LIFETIME] = manager;
        if (identity.enrolled) {
          // An enrolled instance that cannot reconnect may have been retired
          // while it was away; its key then never connects again, so the
          // service ends and a restart enrolls a new instance.
          let away = 0;
          let checking = false;
          const watch = setInterval(() => {
            if (manager.isClosed()) return clearInterval(watch);
            if (manager.currentGeneration()) return void (away = 0);
            if (++away < 2 || checking) return;
            checking = true;
            serviceIdentityStatus({
              trellisUrl: server.issuer,
              origin: new URL(server.issuer).origin,
              seed: identity.seed,
            })
              .then((state) => {
                if (state !== "retired" && state !== "removed") return;
                clearInterval(watch);
                void manager.terminate(
                  new Error(
                    "This instance was retired or removed while it was disconnected; start the process again to enroll a new instance",
                  ),
                );
              })
              .catch(() => {})
              .finally(() => {
                checking = false;
              });
          }, 2_500);
          watch.unref?.();
          void manager.closed().finally(() => clearInterval(watch));
        }
        if (identity.retireOnStop) {
          // The key lives only in this process, so its instance could never
          // connect again once the process ends.
          const retiring = createTrellisInternal(
            args.participant.identity,
            manager.currentNats(),
            {
              sessionKey: connected.auth.sessionKey,
              sign: connected.auth.sign,
              contextDigest: () => owner.ownDigest ?? "",
              authorityOwner: connected.auth.authorityOwner,
            },
            { inboxPrefix: connected.inboxPrefix, transport: manager },
          );
          service[SERVICE_RETIRE_OWN] = () => retiring.requestRetireOwn();
        }
        if (config && readOwnConfig) {
          const read = readOwnConfig;
          service[SERVICE_CONFIG] = config;
          config.watch({
            transport: manager,
            subject: AUTH_API.actions["event:Config.Changed"].subject,
            matches: (event) =>
              event.deploymentId === binding.deploymentId &&
              (event.instanceId === undefined ||
                event.instanceId === binding.instanceId),
            read: async (atConnect) => ownReading(await read(atConnect)),
            timeoutMs: args.runtime?.timeout ?? 30_000,
          });
          // A connection that ends without stop() must not leave the watch retrying.
          const watching = config;
          void manager.closed().finally(() => watching.retire());
        }
        transitionConnectionAvailability(service.connection, true, "connected");
        return Result.ok(service);
      } catch (cause) {
        telemetry.dispose();
        lifecycle?.set("stopped");
        await connected?.manager.close();
        return Result.err(
          cause instanceof AuthError || cause instanceof TransportError
            ? cause
            : toUnexpectedError(cause),
        );
      }
    })(),
  );
}

/**
 * Submit this build's IDL to Auth and wait until it is installed for this
 * instance. An update that asks for new access waits for an administrator;
 * its review link is logged and printed as a terminal QR code.
 */
async function awaitServiceUpdate(
  connected: Awaited<ReturnType<typeof connectProvisioned>>,
  participant: { identity: string; packageEvidence: unknown },
  log: LoggerLike,
  status: (text: string) => void,
  signal?: AbortSignal,
): Promise<void> {
  const client = createTrellisInternal(
    participant.identity,
    connected.manager.currentNats(),
    {
      sessionKey: connected.auth.sessionKey,
      sign: connected.auth.sign,
      contextDigest: () => connected.owner.ownDigest ?? "",
      authorityOwner: connected.auth.authorityOwner,
    },
    { inboxPrefix: connected.inboxPrefix, transport: connected.manager },
  );
  const submit = async () =>
    (
      await client.requestServiceUpdate("ServiceUpdates.Submit", {
        participantId: participant.identity,
        packageEvidence: participant.packageEvidence,
      })
    ).update;
  try {
    let update = await submit();
    let shown: string | undefined;
    const backoff = new Backoff(1_000, 15_000);
    for (;;) {
      if (update.state === "applied") return;
      if (update.state === "rejected")
        throw new Error(
          `An administrator rejected this build's update (${update.reviewUrl ?? `trellis svc ${update.deploymentId} updates`})`,
        );
      if (update.state === "superseded") {
        update = await submit();
        continue;
      }
      if (shown !== update.updateId) {
        shown = update.updateId;
        const reviewUrl = update.reviewUrl;
        status(
          `Waiting for approval: ${reviewUrl ?? `trellis svc ${update.deploymentId} approve`}`,
        );
        log.warn(
          { participant: participant.identity, reviewUrl },
          "This build asks for new access; waiting for an administrator to approve it",
        );
        console.error(
          reviewUrl === undefined
            ? `\n${participant.identity} needs an administrator to approve its update with\n  trellis svc ${update.deploymentId} approve`
            : `\n${participant.identity} needs an administrator to approve its update.\nOpen ${reviewUrl}\nor scan:\n${renderUnicodeCompact(reviewUrl)}`,
        );
      }
      // An abort during the last Status request has already fired.
      signal?.throwIfAborted();
      await new Promise<void>((resolve, reject) => {
        const abort = () => {
          clearTimeout(timer);
          reject(signal?.reason);
        };
        const timer = setTimeout(() => {
          signal?.removeEventListener("abort", abort);
          resolve();
        }, backoff.failed());
        signal?.addEventListener("abort", abort, { once: true });
      });
      update = (
        await client.requestServiceUpdate("ServiceUpdates.Status", {
          updateId: update.updateId,
        })
      ).update;
    }
  } catch (cause) {
    // Approval retires this session, sometimes before Submit's reply arrives.
    // Connecting again shows whether the update installed; if not, Submit
    // returns the same update.
    if (cause instanceof TransportError) return;
    throw cause;
  }
}

/**
 * Collect the `event:<Name>` descriptor names this participant explicitly
 * declares as subscribe needs. A declared durable consumer is not included:
 * `Consume` and `Subscribe` are independent authorities.
 */
function participantEphemeralEventNeeds(
  participant: unknown,
): ReadonlySet<string> {
  const needs = new Set<string>();
  const uses = Reflect.get(participant as object, "uses");
  if (!Array.isArray(uses)) return needs;
  for (const entry of uses) {
    const actions = Reflect.get(entry as object, "actions");
    if (!Array.isArray(actions)) continue;
    for (const action of actions) {
      const descriptorName = Reflect.get(action as object, "descriptorName");
      const direction = Reflect.get(action as object, "direction");
      if (
        direction === "subscribe" &&
        typeof descriptorName === "string" &&
        descriptorName.startsWith("event:")
      ) {
        needs.add(descriptorName);
      }
    }
  }
  return needs;
}

/** Connected session implementation backing the public service type. */
export class TrellisServiceSession<
  TOwnedApi extends RuntimeApi = RuntimeApi,
  TTrellisApi extends RuntimeApi = TOwnedApi,
  TJobs extends ParticipantJobsMetadata = ParticipantJobsMetadata,
  TKv extends ParticipantKvMetadata = ParticipantKvMetadata,
> {
  readonly name: string;
  readonly auth: SessionAuth;
  readonly #runtime: TrellisServiceRuntimeFor<TOwnedApi & TTrellisApi>;
  readonly #nc: NatsConnection;
  readonly #handlerTrellis: Trellis<TTrellisApi, TKv, TJobs>;
  declare readonly [PROVIDER_CALLER]: ProviderCaller;
  declare readonly [SERVICE_PROVIDER_INGRESS]: ServiceProviderIngress;
  declare [SERVICE_TRANSPORT_LIFETIME]: ServiceTransportLifetime;
  declare [SERVICE_CONFIG]: ConfigHandle<Record<string, unknown>> | undefined;
  declare [SERVICE_RETIRE_OWN]: (() => Promise<void>) | undefined;

  /** Settings Trellis keeps for this service. */
  get config(): ParticipantConfig<Record<string, unknown>> {
    // A service without settings still has a handle of its own, so what it
    // registers or derives goes with it when it stops.
    return (this[SERVICE_CONFIG] ??= new ConfigHandle<Record<string, unknown>>(
      {},
      { values: {}, revision: {} },
      this.#log,
    ));
  }
  /** Event lifecycle surface for service startup listeners and publishers. */
  readonly event: ActiveEventFacade<TTrellisApi>;
  readonly kv: ServiceKvFacade<TKv>;
  readonly store: Record<string, StoreHandle>;
  readonly jobs: ServiceJobsFacadeOf<TJobs, Trellis<TTrellisApi, TKv, TJobs>>;
  readonly health: ServiceHealth;
  readonly handle: TypedServiceHandleFacade<TOwnedApi, TTrellisApi, TKv, TJobs>;
  /** Framework-neutral lifecycle handle for the service runtime connection. */
  readonly connection: TrellisConnection;
  readonly #operationTransfer: ServiceTransfer;
  readonly #stopHealthPublishing: () => Promise<void>;
  readonly #managedJobWorkers: ManagedJobWorkers;
  readonly #contractJobs: TJobs;
  readonly #jobsBinding?: ResourceBindingJobs;
  readonly #ownedOutboxDispatchers = new Set<OutboxDispatcher>();
  readonly #log: LoggerLike;
  readonly #lifecycle: ServiceLifecycle;
  readonly #stopTimeoutMs: number;
  /** Handler registrations still subscribing; serving waits for them. */
  readonly #registrations = new Set<Promise<unknown>>();
  /** The first registration that failed; the service then never serves. */
  #registrationFailure?: { error: unknown };
  /**
   * Provider intake being installed, by generation id. A stop retires it at
   * once and waits for the work it took.
   */
  readonly #installing = new Map<Promise<void>, number>();
  /** Set when a stop begins: no generation takes new intake after that. */
  #intakeFenced = false;
  #waitPromise?: Promise<void>;
  #stopPromise?: Promise<void>;

  private constructor(
    name: string,
    auth: SessionAuth,
    nc: NatsConnection,
    runtime: TrellisServiceRuntimeFor<TOwnedApi & TTrellisApi>,
    event: ActiveEventFacade<TTrellisApi>,
    providerCaller: ProviderCaller,
    handlerTrellis: Trellis<TTrellisApi, TKv, TJobs>,
    kv: ServiceKvFacade<TKv>,
    contractJobs: TJobs,
    bindings: ResourceBindings,
    operationTransfer: ServiceTransfer,
    health: ServiceHealthRuntime,
    stopHealthPublishing: () => Promise<void>,
    connection: TrellisConnection,
    transport: TrellisTransportProvider,
    acquireTimeoutMs: number,
    log: LoggerLike,
    lifecycle: ServiceLifecycle,
    stopTimeoutMs: number,
    token: typeof trellisServiceConstructorToken,
  ) {
    if (token !== trellisServiceConstructorToken) {
      throw new TypeError("TrellisService instances are created by connect()");
    }
    const storeBindings = bindings.store ?? {};
    this.name = name;
    this.auth = auth;
    this.#nc = nc;
    this.#log = log;
    this.#lifecycle = lifecycle;
    this.#stopTimeoutMs = stopTimeoutMs;
    this.#runtime = runtime;
    this.#handlerTrellis = handlerTrellis;
    Object.defineProperty(this, PROVIDER_CALLER, {
      value: providerCaller,
    });
    // Durable deliveries, like jobs, wait until the service serves.
    (providerCaller as ProviderIngressOwner).holdEventDeliveries();
    Object.defineProperty(this, SERVICE_PROVIDER_INGRESS, {
      value: {
        // Both the outbound framework surfaces and the operation runtime own
        // per-generation intake on the same generation.
        install: async (target) => {
          // A stopping service takes no new work on a later generation either.
          if (this.#intakeFenced) return;
          const outbound = providerCaller as ProviderIngressOwner;
          // Each owner registers its intake here before its first await, so a
          // stop can wait for the work even of an install it cut short.
          const attached: ProviderGenerationAttachment[] = [];
          const owned: typeof target = {
            ...target,
            registerDisposal: (handle) => {
              attached.push(handle);
              return target.registerDisposal?.(handle) ?? true;
            },
          };
          const installing = (async () => {
            try {
              attached.push(await outbound.installProviderIngress(owned));
              if (!this.#intakeFenced)
                attached.push(
                  await this.#runtime.installProviderIngress(owned),
                );
            } catch (error) {
              // Retired by the stop partway through: nothing more to install.
              if (!this.#intakeFenced) throw error;
            }
            // A stop that began meanwhile retired this intake; wait for the
            // work it took before it did.
            if (this.#intakeFenced)
              await Promise.allSettled(
                attached.map((attachment) => attachment.intakeStopped),
              );
          })();
          this.#installing.set(installing, target.id);
          try {
            await installing;
          } finally {
            this.#installing.delete(installing);
          }
        },
        retireIntake: (id) => this.#retireIntake(id),
      } satisfies ServiceProviderIngress,
    });
    this.event = event;
    this.kv = kv;
    this.store = Object.fromEntries(
      Object.entries(storeBindings).map(([alias, binding]) => [
        alias,
        new InternalStoreHandle(
          transport,
          acquireTimeoutMs,
          alias,
          binding,
          storeHandleConstructorToken,
        ),
      ]),
    );
    this.#operationTransfer = operationTransfer;
    const jobs = createJobsFacade<TJobs, Trellis<TTrellisApi, TKv, TJobs>>({
      serviceName: name,
      contractId: health.contractId,
      contractDigest: health.contractDigest,
      log,
      nc,
      contractJobs,
      transport,
      acquireTimeoutMs,
      intakeOwner: this.#runtime,
      readHistory: (queue, jobId) =>
        readJobHistory(
          (input) => this.#runtime.requestJobHistory(input),
          queue,
          jobId,
        ),
      client: handlerTrellis,
      jobsBinding: bindings.jobs,
      workStream: bindings.jobs?.workStream,
    });
    this.jobs = jobs;
    this.#managedJobWorkers = jobs[MANAGED_JOB_WORKERS];
    this.#contractJobs = contractJobs;
    this.#jobsBinding = bindings.jobs;
    this.health = health;
    this.handle = this.#createHandleFacade() as TypedServiceHandleFacade<
      TOwnedApi,
      TTrellisApi,
      TKv,
      TJobs
    >;
    this.connection = connection;
    this.#stopHealthPublishing = stopHealthPublishing;
  }

  /**
   * Creates an explicit SQL outbox helper for service-owned transactions.
   * Services should create this at startup and close over it in handlers.
   */
  createSqlOutbox<TTx>(
    options: TrellisServiceSqlOutboxExecutorOptions<TTx>,
  ): SqlOutbox<TTx, TTrellisApi, TJobs> {
    const binding = this.#createSqlOutboxBinding(options);
    return this.#createSqlOutbox(binding);
  }

  /** Publishes a prepared event through the service runtime connection. */
  publishPrepared(
    event: PreparedTrellisEvent,
  ): AsyncResult<
    void,
    TransportError | ResourceExhaustedError | UnexpectedError
  > {
    return this.#handlerTrellis.publishPrepared(event);
  }

  /** Stops new provider intake on one generation, for both intake owners. */
  #retireIntake(id: number): void {
    (this[PROVIDER_CALLER] as ProviderIngressOwner).retireProviderIngress(id);
    this.#runtime.retireProviderIngress(id);
  }

  /** Keeps a registration until it settles, so serving can wait for it. */
  #registering<T>(registration: Promise<T>): Promise<T> {
    this.#registrations.add(registration);
    void registration.then(
      () => this.#registrations.delete(registration),
      (error: unknown) => {
        this.#registrations.delete(registration);
        this.#registrationFailure ??= { error };
      },
    );
    return registration;
  }

  #createHandleFacade(): ServiceHandleFacade {
    const rpc: ServiceHandleFacade["rpc"] = {};
    for (const method of Object.keys(this.#runtime.api.rpc ?? {})) {
      addSurfaceLeaf(rpc, method, (handler) =>
        this.#registering(
          this.#runtime.mountRuntime(
            method,
            async ({ input, context }) =>
              await Promise.resolve(
                (
                  handler as (
                    args: unknown,
                  ) =>
                    | Promise<Result<unknown, BaseError>>
                    | Result<unknown, BaseError>
                )({
                  input,
                  context,
                  client: this.#handlerTrellis,
                }),
              ),
          ),
        ),
      );
    }

    const live: ServiceHandleFacade["live"] = {};
    for (const liveName of Object.keys(this.#runtime.api.lives ?? {})) {
      addSurfaceLeaf(live, liveName, (handler) =>
        this.#registering(
          this.#runtime.liveHandle(liveName).handle((context) =>
            (handler as (args: unknown) => unknown | Promise<unknown>)({
              ...context,
              client: this.#handlerTrellis,
            }),
          ),
        ),
      );
    }

    const operation: Record<
      string,
      Record<string, ServiceHandleOperationLeaf>
    > = {};
    for (const operationName of Object.keys(
      this.#runtime.api.operations ?? {},
    )) {
      const registration = this.#operation(
        operationName as keyof TOwnedApi["operations"] & string,
      );
      const leaf: ServiceHandleOperationLeaf = Object.assign(
        (handler: (context: unknown) => unknown) =>
          this.#registering(
            registration.handle((context) =>
              handler({
                ...context,
                client: this.#handlerTrellis,
              }),
            ),
          ),
        { control: registration.control, reconcile: registration.reconcile },
      );
      addSurfaceLeaf(operation, operationName, leaf);
    }

    return { rpc, live, operation };
  }

  #createSqlOutboxBinding<TTx>(options: TrellisServiceSqlOutboxOptions<TTx>): {
    readonly dialect: SqlDialect;
    readonly tables: SqlOutboxTables;
    readonly transaction: SqlOutboxTransactionRunner<TTx>;
    readonly dispatcher: OutboxDispatcher;
    readonly repository: SqlOutboxRepository;
  } {
    const tables = resolveSqlOutboxTables(options.tables);
    const executor = createSqlOutboxBaseExecutor(options);
    const repository = new SqlOutboxRepository(
      executor,
      options.dialect,
      tables,
    );
    const dispatchRuntime: OutboxDispatchRuntime = {
      publishPreparedEvent: (event) =>
        this.#handlerTrellis.publishPrepared(event),
      dispatchJobSubmission: (message) =>
        AsyncResult.from(
          (async () => {
            try {
              if (!this.#jobsBinding) {
                return Result.ok({
                  kind: "invalid",
                  error: "Jobs bindings are unavailable",
                });
              }
              const jobsBinding = normalizeResourceJobsBinding(
                this.#jobsBinding,
              );
              const queueBinding = jobsBinding.queues[message.name];
              if (!queueBinding) {
                return Result.ok({
                  kind: "invalid",
                  error: `Jobs binding for queue '${message.name}' is unavailable`,
                });
              }

              let submission: InternalPreparedJobSubmission;
              try {
                submission = Value.Parse(
                  PreparedJobSubmissionSchema,
                  JSON.parse(message.payload),
                );
              } catch (cause) {
                return Result.ok({
                  kind: "invalid",
                  error: cause instanceof Error ? cause.message : String(cause),
                });
              }
              const expectedMode =
                message.kind === "job.create" ? "create" : "submit";
              const expectedSubject = `${queueBinding.publishPrefix}.${submission.jobId}.created`;
              if (
                submission.submissionId !== message.id ||
                submission.mode !== expectedMode ||
                submission.service !== jobsBinding.serviceName ||
                submission.queue !== message.name ||
                message.subject !== expectedSubject ||
                message.headers["request-id"] !==
                  submission.context.requestId ||
                message.headers.traceparent !==
                  submission.context.traceparent ||
                message.headers.tracestate !== submission.context.tracestate
              ) {
                return Result.ok({
                  kind: "invalid",
                  error: "Outbox job submission metadata is inconsistent",
                });
              }

              const manager = new InternalJobManager<unknown, unknown>({
                nc: jetstream(this.#nc),
                jobs: jobsBinding,
                keyCoordinator: createNatsJobKeyCoordinator(this.#nc),
              });
              if (submission.mode === "create") {
                const job = await manager.createPrepared(submission);
                return Result.ok({ kind: "accepted", jobId: job.id });
              }

              const outcome = await manager.submitPrepared(submission);
              if (outcome.kind === "accepted") {
                return Result.ok({
                  kind: outcome.kind,
                  jobId: outcome.job.id,
                  ...(outcome.key ? { key: outcome.key } : {}),
                });
              }
              if (outcome.kind === "replaced") {
                return Result.ok({
                  kind: outcome.kind,
                  jobId: outcome.job.id,
                  key: outcome.key,
                  replaced: outcome.replaced,
                });
              }
              return Result.ok(outcome);
            } catch (cause) {
              if (cause instanceof JobNotEnqueuedError) {
                return Result.ok({
                  kind: "rejected",
                  reason: cause.reason,
                  key: cause.key,
                  active: cause.active,
                  queued: cause.queued,
                  limit: cause.limit,
                  ...(cause.existingJobId
                    ? { existingJobId: cause.existingJobId }
                    : {}),
                });
              }
              if (cause instanceof ValidationError) {
                return Result.ok({ kind: "invalid", error: cause.message });
              }
              if (cause instanceof UnexpectedError) {
                return Result.err(cause);
              }
              return Result.err(toUnexpectedError(cause));
            }
          })(),
        ),
    };
    const dispatcher = new OutboxDispatcher(
      repository,
      dispatchRuntime,
      options.dispatcher,
    );
    this.#ownedOutboxDispatchers.add(dispatcher);
    return {
      dialect: options.dialect,
      tables,
      transaction: createSqlOutboxTransactionRunner(options),
      dispatcher,
      repository,
    };
  }

  #createSqlOutbox<TTx>(binding: {
    readonly dialect: SqlDialect;
    readonly tables: SqlOutboxTables;
    readonly transaction: SqlOutboxTransactionRunner<TTx>;
    readonly dispatcher: OutboxDispatcher;
    readonly repository: SqlOutboxRepository;
  }): SqlOutbox<TTx, TTrellisApi, TJobs> {
    return {
      jobSubmissionOutcome: (submissionId: string) =>
        AsyncResult.from(
          (async () => {
            try {
              const message = await binding.repository.get(submissionId);
              if (message?.state !== "dispatched") {
                return Result.ok(undefined);
              }
              const outcome = message.outcome;
              if (
                !outcome ||
                typeof outcome !== "object" ||
                !("kind" in outcome) ||
                typeof outcome.kind !== "string"
              ) {
                return Result.err(
                  toUnexpectedError(
                    new Error(
                      `Outbox job submission '${submissionId}' has no valid outcome`,
                    ),
                  ),
                );
              }
              return Result.ok({ ...outcome, kind: outcome.kind });
            } catch (cause) {
              return Result.err(toUnexpectedError(cause));
            }
          })(),
        ),
      transaction: <TResult>(
        work: (
          context: SqlOutboxTransactionContext<TTx, TTrellisApi, TJobs>,
        ) => Promise<TResult> | TResult,
      ) =>
        AsyncResult.from(
          (() => {
            let enqueued = 0;
            const toResultError = (
              cause: unknown,
            ): Result<TResult, ValidationError | UnexpectedError> => {
              if (
                cause instanceof ValidationError ||
                cause instanceof UnexpectedError
              ) {
                return Result.err(cause);
              }
              return Result.err(toUnexpectedError(cause));
            };
            let transaction: Promise<TResult>;
            try {
              transaction = binding.transaction<TResult>(({ tx, executor }) => {
                const repository = new SqlOutboxRepository(
                  executor,
                  binding.dialect,
                  binding.tables,
                );
                const event = createSqlOutboxEventEnqueueFacade({
                  event: this.event,
                  repository,
                  onEnqueued: () => {
                    enqueued += 1;
                  },
                });
                const job = createSqlOutboxJobEnqueueFacade({
                  contractJobs: this.#contractJobs,
                  jobsBinding: this.#jobsBinding,
                  repository,
                  onEnqueued: () => {
                    enqueued += 1;
                  },
                });
                return work({ tx, event, job });
              });
            } catch (cause) {
              return Promise.resolve(toResultError(cause));
            }
            return transaction.then((result) => {
              if (enqueued > 0) binding.dispatcher.notify();
              return Result.ok(result);
            }, toResultError);
          })(),
        ),
    };
  }

  /**
   * Creates a short-lived receive transfer grant for the caller of an RPC.
   *
   * Pass the handler's `context`; the grant is bound to that verified caller's
   * session, connection, authority and the request's permission. Bytes come
   * from `store` and `key`, or from any `stream` whose `info` declares its size
   * and SHA-256 digest up front. The grant binds that metadata; bytes that end
   * differently fail the transfer.
   */
  createTransfer(
    args: {
      direction: "receive";
      context: RpcHandlerContext;
      expiresInMs?: number;
    } & DownloadSource,
  ): AsyncResult<ReceiveTransferGrant, TransferError> {
    const { caller, permission, requiredCapabilities, inboxPrefix } =
      args.context;
    if (caller.type !== "verified") {
      return AsyncResult.err(
        new TransferError({
          operation: "initiateDownload",
          cause: new Error("A receive transfer needs a verified caller"),
        }),
      );
    }
    return AsyncResult.from(
      this.#operationTransfer.initiateDownload({
        ...(args.stream
          ? { stream: args.stream, info: args.info }
          : { store: args.store, key: args.key }),
        sessionKey: caller.sessionPublicKey,
        connectionId: caller.runtimeId,
        contextDigest: caller.authorityDigest,
        permission,
        requiredCapabilities,
        inboxPrefix,
        expiresInMs: args.expiresInMs ?? 60_000,
      }),
    );
  }

  /**
   * Completes an operation from Trellis-owned runtime code that resolves
   * an operation from a separate RPC handler.
   *
   * @internal
   */
  completeOperation(
    operationId: string,
    output: unknown,
  ): AsyncResult<unknown, BaseError> {
    return AsyncResult.from(
      (async () => {
        const completed = await this.#runtime.operations
          .complete(operationId, output)
          .take();
        if (!isErr(completed)) return Result.ok(completed);

        const current = await this.#runtime.operations.get(operationId).take();
        if (!isErr(current) && current.state === "completed") {
          if (!operationOutputsEqual(current.output, output)) {
            return Result.err(
              new UnexpectedError({
                cause: new Error(
                  "operation already completed with different output",
                ),
              }),
            );
          }
          return Result.ok(current);
        }

        return Result.err(completed.error);
      })(),
    );
  }

  static connect<
    const TContract extends GeneratedServiceParticipant<
      RuntimeApi,
      RuntimeApi | undefined,
      ParticipantJobsMetadata,
      ParticipantKvMetadata
    >,
  >(
    args: TrellisServiceConnectArgs<TContract>,
  ): AsyncResult<
    ConnectedTrellisService<TContract>,
    AuthError | TransportError | UnexpectedError
  > {
    return AsyncResult.from(
      (async () => {
        const connected = await connectServiceSession(args);
        if (isErr(connected)) {
          return connected;
        }
        const service = connected.unwrapOrElse(() => {
          throw new Error("Connected service result narrowed incorrectly");
        });
        return Result.ok(createProviderRuntime(service, args.participant));
      })(),
    );
  }

  /**
   * Resolves the first time the service serves: connected, its build
   * installed, and every handler, job worker and consumer registered before
   * `wait()` taking work. It never resolves for a service that stops first.
   */
  get ready(): Promise<void> {
    return this.#lifecycle.ready;
  }

  /** Where the service is in its lifecycle now. */
  get phase(): ServicePhase {
    return this.#lifecycle.phase;
  }

  /**
   * Serves until the service stops, then resolves; rejects when its
   * connection ends for good, before serving too, or without serving when a
   * handler registered before it could not subscribe. It also rejects with
   * the error of a stop that fails. SIGTERM and SIGINT stop it gracefully
   * while it waits, as `stop()` does, and the process then exits once nothing
   * holds it open, or 5 seconds after the stop timeout at the latest, even if
   * the stop has not finished. A stop a signal began that fails is logged and
   * reported through this rejection, never left unhandled. A second signal
   * ends the process at once.
   */
  async wait(): Promise<void> {
    this.#waitPromise ??= (async () => {
      const unhandle = this.#handleStopSignals();
      const transport = this[SERVICE_TRANSPORT_LIFETIME];
      const closed = transport?.closed() ?? this.#nc.closed();
      try {
        const outbound = this[PROVIDER_CALLER] as ProviderIngressOwner;
        const started = (async () => {
          await Promise.allSettled([...this.#registrations]);
          // A handler that could not subscribe takes no work, so the service
          // never serves without it.
          if (this.#registrationFailure) throw this.#registrationFailure.error;
          // Serving waits until the broker has every durable consumer.
          await outbound.eventListenersAttached();
        })();
        // A connection that closes first ends the wait: it never serves.
        const closedFirst = await Promise.race([
          started.then(() => false),
          closed.then(() => true),
        ]);
        if (!closedFirst && !this.#stopPromise && !transport?.isClosed()) {
          // Jobs and durable deliveries flow from here on, with requests.
          await this.#managedJobWorkers.start().orThrow();
          outbound.serveEventDeliveries();
          // Serving follows the connection: lost, it reconnects and is not
          // ready meanwhile; recovered, it serves again.
          const follow = () => {
            if (this.#stopPromise) return;
            this.#lifecycle.set(
              this.connection.status.phase === "connected"
                ? "serving"
                : "connecting",
            );
          };
          this.connection.subscribe(follow);
          follow();
          // Every check and derive registered before wait() has run, so the
          // starting revision's outcome is final and Auth hears it now.
          this[SERVICE_CONFIG]?.started();
        }
        // Supervise the logical connection: an authoritative terminal failure of
        // the logical transport must stop the service. A single physical
        // generation being reaped is not a stop.
        const ended = await closed;
        if (ended instanceof Error) {
          throw ended;
        }
        if (!this.#stopPromise) {
          throw new Error("Trellis service connection closed unexpectedly");
        }
      } finally {
        await this.stop();
        unhandle();
      }
    })();

    await this.#waitPromise;
  }

  #handleStopSignals(): () => void {
    let received = false;
    const onSignal = (signal: NodeJS.Signals) => {
      if (received) {
        // Asked twice: end now, with the status the signal itself gives.
        process.exit(signal === "SIGINT" ? 130 : 143);
      }
      received = true;
      this.#log.info(
        { service: this.name, signal },
        "Stopping: finishing the work in flight",
      );
      // A signal asks the process to end. Neither a handler still running
      // past the deadline nor a stop that never finishes may keep it alive:
      // 5 seconds after the stop timeout the process exits, which leaves the
      // code after wait() a few seconds. The timer never delays a process that
      // ends on its own.
      setTimeout(() => process.exit(), this.#stopTimeoutMs + 5_000).unref();
      // wait() rejects with a failed stop, so the application handles it
      // there; this promise is logged, never left unhandled to kill the
      // process outside that path.
      this.stop().catch((error: unknown) => {
        this.#log.error(
          { service: this.name, signal, error },
          "Stopping after the signal failed",
        );
      });
    };
    const unhandle = () => {
      process.off("SIGTERM", onSignal);
      process.off("SIGINT", onSignal);
    };
    process.on("SIGTERM", onSignal);
    process.on("SIGINT", onSignal);
    return unhandle;
  }

  /**
   * Stops the service gracefully. It takes no new requests, jobs or event
   * deliveries, so other instances get them, and ends its Live streams so
   * their callers can open them again elsewhere. It then waits up to
   * `stopTimeoutMs` for the requests, deliveries and jobs it holds; whatever
   * is still running then is handed back at once for another instance, and
   * the connection closes.
   */
  async stop(): Promise<void> {
    this.#stopPromise ??= (async () => {
      this.#intakeFenced = true;
      // Intake still being installed takes nothing from here on either.
      for (const id of this.#installing.values()) this.#retireIntake(id);
      this.#lifecycle.set("stopping");
      this[SERVICE_CONFIG]?.stop();
      const transport = this[SERVICE_TRANSPORT_LIFETIME];
      const outbound = this[PROVIDER_CALLER] as ProviderIngressOwner;
      const runtime = this.#runtime;
      if (transport && !transport.isClosed()) {
        let timer: ReturnType<typeof setTimeout> | undefined;
        const deadline = new Promise<void>((resolve) => {
          timer = setTimeout(resolve, this.#stopTimeoutMs);
        });
        const settled = Promise.allSettled([
          transport.retireAllIntake(),
          ...this.#installing.keys(),
          this.#managedJobWorkers.drain(),
          outbound.drainEventListeners(),
          outbound.endLiveSessions(),
          runtime.endLiveSessions(),
        ]);
        await Promise.race([settled, deadline]);
        clearTimeout(timer);
        // Past the deadline, what still runs goes back for another instance.
        outbound.abandonEventDeliveries();
      }
      this.connection.stopObserving();
      this.#handlerTrellis.stopEventListeners();
      for (const dispatcher of this.#ownedOutboxDispatchers) {
        dispatcher.stop();
      }
      this.#ownedOutboxDispatchers.clear();

      // Name a shutdown phase that stalls, so a stuck stop is diagnosable.
      let phase = "health publishing";
      let phaseStarted = Date.now();
      let warned = "";
      const watchdog = setInterval(() => {
        if (warned === phase || Date.now() - phaseStarted < 10_000) return;
        warned = phase;
        this.#log.warn(
          { service: this.name, phase, elapsedMs: Date.now() - phaseStarted },
          "Service stop is still waiting on a shutdown phase",
        );
      }, 1_000);
      const enter = (next: string) => {
        phase = next;
        phaseStarted = Date.now();
      };
      try {
        await this.#stopHealthPublishing();
      } finally {
        try {
          enter("job workers");
          await this.#managedJobWorkers.stop().orThrow();
        } finally {
          try {
            enter("operation transfers");
            await this.#operationTransfer.stop();
          } finally {
            try {
              const retire = this[SERVICE_RETIRE_OWN];
              if (retire && transport && !transport.isClosed()) {
                enter("instance retirement");
                try {
                  await retire();
                } catch (error) {
                  // Timed retirement removes the instance later instead.
                  this.#log.warn(
                    { service: this.name, error },
                    "Could not retire this instance at stop",
                  );
                }
              }
              // Nothing is served any more, so the clients and pools built
              // from settings can go.
              enter("settings");
              await this[SERVICE_CONFIG]?.retire();
              enter("runtime");
              await this.#runtime.stop();
            } finally {
              try {
                enter("connection close");
                await this.connection.close();
              } finally {
                clearInterval(watchdog);
                this.#lifecycle.set("stopped");
              }
            }
          }
        }
      }
    })();

    await this.#stopPromise;
  }

  #operation<O extends keyof TOwnedApi["operations"] & string>(
    operation: O,
  ): ServiceOperationRegistration<TOwnedApi, TTrellisApi, O, TKv, TJobs> {
    const registration = this.#runtime.operationHandle(
      operation,
    ) as RootOperationRegistration<
      InferSchemaType<TOwnedApi["operations"][O]["input"]>,
      OperationProgressOf<TOwnedApi, O>,
      OperationOutputOf<TOwnedApi, O>,
      OperationTransferContextOf<TOwnedApi, O>,
      BaseError
    >;

    return {
      control: (operationId) =>
        registration.control(operationId) as ReturnType<
          OperationControlRegistration<TOwnedApi, O>["control"]
        >,
      reconcile: (operationId) => registration.reconcile(operationId),
      handle: (
        handler: (
          args: OperationHandlerContext<
            InferSchemaType<TOwnedApi["operations"][O]["input"]>,
            OperationProgressOf<TOwnedApi, O>,
            OperationOutputOf<TOwnedApi, O>,
            OperationTransferContextOf<TOwnedApi, O>,
            BaseError
          > & { client: Trellis<TTrellisApi, TKv, TJobs> },
        ) => unknown | Promise<unknown>,
      ) =>
        registration.handle((context) =>
          handler({
            ...context,
            client: this.#handlerTrellis,
          }),
        ),
    };
  }
}

/** Public factory for connecting a descriptor-defined Trellis service. */
export class TrellisService {
  private constructor() {}

  /** Connects a service and returns its provider-only runtime facade. */
  static connect<
    const TContract extends GeneratedServiceParticipant<
      RuntimeApi,
      RuntimeApi | undefined,
      ParticipantJobsMetadata,
      ParticipantKvMetadata
    >,
  >(
    args: TrellisServiceConnectArgs<TContract>,
  ): AsyncResult<
    ConnectedTrellisService<TContract>,
    AuthError | TransportError | UnexpectedError
  > {
    return TrellisServiceSession.connect(args);
  }
}
