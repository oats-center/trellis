// Every service serves requests: select the provider protocol build before
// anything uses the protocol.
import "../../auth/protocol_wasm_provider.ts";
import { jetstream } from "@nats-io/jetstream";
import { type NatsConnection } from "@nats-io/nats-core";
import { type TrellisServiceRuntimeFor } from "./core.ts";
import type { TrellisAuth as SessionAuth } from "../../auth/session_auth.ts";
import type {
  ConnectedTrellisService,
  OperationControlRegistration,
  ServiceOperationRegistration,
  TrellisServiceConnectArgs,
  TypedServiceHandleFacade,
} from "./service.ts";
import { connectServiceSession } from "./service.ts";
import { type TrellisTransportProvider } from "../../transport/generations.ts";
import type { InferSchemaType } from "../../participant.ts";
import type { RuntimeApi } from "../../participant_runtime/api.ts";
import type {
  ParticipantJobsMetadata,
  ParticipantKvMetadata,
} from "../../participant_runtime/metadata.ts";
import { AsyncResult, BaseError, isErr, Result } from "@oatscenter/result";
import { Value } from "typebox/value";
import { type ServiceHealth, ServiceHealthRuntime } from "./health.ts";
import { ServiceLifecycle, type ServicePhase } from "./lifecycle.ts";
import type {
  ActiveEventFacade,
  OperationHandlerContext,
  OperationOutputOf,
  OperationProgressOf,
  OperationRegistration as RootOperationRegistration,
  OperationTransferContextOf,
  PreparedTrellisEvent,
  ProviderGenerationAttachment,
  RpcHandlerContext,
} from "../../session.ts";
import { type DownloadSource, ServiceTransfer } from "./transfer.ts";
import { type LoggerLike } from "../../globals.ts";
import {
  createProviderRuntime,
  PROVIDER_CALLER,
  type ProviderCaller,
} from "../../provider.ts";
import { ConfigHandle, type ParticipantConfig } from "../config.ts";
import {
  AuthError,
  TransferError,
  TransportError,
  UnexpectedError,
  ValidationError,
} from "../../errors/index.ts";
import { type ResourceExhaustedError } from "../../errors/ResourceExhaustedError.ts";
import type { ReceiveTransferGrant } from "../../transfer.ts";
import { JobNotEnqueuedError } from "../../jobs.ts";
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
import { type TrellisConnection } from "../../connection.ts";
import {
  OutboxDispatcher,
  type OutboxDispatchRuntime,
  type SqlDialect,
  SqlOutboxRepository,
  type SqlOutboxTables,
} from "../outbox_inbox.ts";
import {
  addSurfaceLeaf,
  InternalStoreHandle,
  normalizeResourceJobsBinding,
  type GeneratedServiceParticipant,
  type ResourceBindings,
  type ServiceJobsFacadeOf,
  type ServiceProviderIngress,
  type SqlOutbox,
  type SqlOutboxTransactionContext,
  type SqlOutboxTransactionRunner,
  type Trellis,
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

import type {
  ManagedJobWorkers,
  ProviderIngressOwner,
  ServiceHandleFacade,
  ServiceHandleOperationLeaf,
  ServiceKvFacade,
  ServiceTransportLifetime,
} from "./service_types.ts";
import {
  MANAGED_JOB_WORKERS,
  storeHandleConstructorToken,
  trellisServiceConstructorToken,
} from "./service_types.ts";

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
