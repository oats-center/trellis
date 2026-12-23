import { jetstream, type JetStreamClient } from "@nats-io/jetstream";
import type { Msg, MsgHdrs, NatsConnection } from "@nats-io/nats-core";
import { AsyncResult, BaseError, Result } from "@oatscenter/result";
import type { VerifiedAuthority } from "./auth/authority.ts";
import { TrellisConnection } from "./connection.ts";
import {
  AuthError,
  TransportError,
  UnexpectedError,
  ValidationError,
} from "./errors/index.ts";
import type { ResourceExhaustedError } from "./errors/ResourceExhaustedError.ts";
import { logger, type LoggerLike } from "./globals.ts";
import type {
  AuthAppConfigResponse,
  AuthOwnConfigResponse,
  AuthServiceUpdateResponse,
  JobsHistoryRequest,
  JobsHistoryResponse,
} from "./internal_sdk/generated/types/index.js";
import { type ResourceMigrations, TypedKV } from "./kv.ts";
import type { LiveSubscription } from "./live/subscription.ts";
import { OperationInvoker } from "./operations.ts";
import { PromotedOwnAuthorityView } from "./own_authority.ts";
import type {
  PermissionAtom as DescriptorPermissionAtom,
  RuntimeApi,
} from "./participant_runtime/api.ts";
import type { ConfigOutcome } from "./service/config.ts";
import type {
  LiveRegistrationEntry,
  RpcRegistration,
  RequestProofResult,
  SessionContext,
} from "./session/context.ts";
import type {
  EventOf,
  EventsOf,
  LiveDescriptorOf,
  LiveEventOf,
  LiveInputOf,
  LivesOf,
  MethodsOf,
  OperationsOf,
  PreparedTrellisEvent,
  RequestInputOf,
  RequestMethodOf,
  RequestOutputOf,
  RpcRequestShapes,
  RuntimeStateStores,
} from "./session/contract_types.ts";
import { DurableEventConsumers } from "./session/durable_events.ts";
import {
  invokeEventHandler,
  listenEvent,
  parseEventMessage,
  prepareEvent,
  publishEvent,
  publishPreparedEvent,
  serveWebhookDecide,
  validateEventProof,
} from "./session/event_runtime.ts";
import {
  internalEphemeralEventNeeds,
  internalEventConsumers,
  type InternalizedTrellisOpts,
  type TrellisInternalOpts,
} from "./session/events.ts";
import {
  createOperationHandle,
  createStateFacade,
} from "./session/facade_builders.ts";
import {
  type ActiveEventFacade,
  type ActiveEventPublishFacade,
  type ActiveLiveFacade,
  type ActiveOperationFacade,
  type ActiveRpcFacade,
  type ActiveRpcHandleFacade,
  addSurfaceLeaf,
  type EventCallback,
  type HandlerFn,
  type HandlerTrellis,
  type MaybePromise,
  type RpcHandlerContext,
  type RuntimeEventLeaf,
  type RuntimeEventPublishLeaf,
  type RuntimeLiveLeaf,
  type RuntimeOperationLeaf,
  type RuntimeRpcLeaf,
  type SurfaceGroups,
} from "./session/facades.ts";
import { EMPTY_TRELLIS_API } from "./session/helpers.ts";
import {
  endLiveSessions,
  handleLive,
  subscribeLive,
} from "./session/live_transport.ts";
import type { VerifiedCaller } from "./session/local_authorization.ts";
import {
  loadOperationRecord,
  openOperationStoreHandle,
  type OperationStoreState,
  saveOperationRecord,
} from "./session/operation_store.ts";
import type {
  DurableOperationRecord,
  OperationSurface,
  RuntimeOperationDesc,
  RuntimeOperationRecord,
} from "./session/operations.ts";
import {
  createRequestProof,
  rememberVerifiedRequest,
  respondWithPayload,
  type RetainedVerifiedRequest,
  templateSubject,
} from "./session/proofs.ts";
import {
  acquireRequestTransport,
  reportOwnConfig,
  requestAppConfig,
  requestBuiltRpc,
  requestJobHistory,
  requestOwnConfig,
  requestRetireOwn,
  requestRpc,
  requestServiceUpdate,
} from "./session/rpc_client.ts";
import {
  declareGenerationIntake,
  disposeProviderIngress,
  installProviderIngress,
  mountRpc,
  recordLiveIntake,
  respondWithError,
  retireProviderIngress,
  retractFrameworkIntake,
} from "./session/rpc_provider.ts";
import type { StateFacade } from "./session/state.ts";
import type {
  EventOpts,
  GenerationIntakeInstall,
  LiveHandlerContext,
  LiveInputBuilder,
  LiveRegistration,
  LiveSubscribeOpts,
  ProviderGenerationAttachment,
  ProviderIngress,
  RequestOpts,
  TrellisAuth,
  TrellisMode,
  TrellisOpts,
} from "./session/types.ts";
import { TrellisTasks } from "./tasks.ts";
import {
  createTransferHandle,
  type ReceiveTransferGrant,
  type ReceiveTransferHandle,
  type SendTransferGrant,
  type SendTransferHandle,
  type TransferGrant,
} from "./transfer.ts";
import {
  fixedTransportProvider,
  type TransportLease,
  type TrellisTransportProvider,
} from "./transport/generations.ts";

export {
  verifyLocalAuthorization,
  toCatalogAction,
} from "./session/local_authorization.ts";
export type {
  VerifiedCaller,
  InternalCaller,
  SessionCaller,
} from "./session/local_authorization.ts";
export {
  safeJson,
  classifyRequestTransportFailure,
  createActionUnavailableError,
  base64urlEncode,
  base64urlDecode,
  toArrayBuffer,
  sha256,
} from "./session/wire.ts";
export type {
  GenerationIntakeTarget,
  GenerationIntakeInstallResult,
  GenerationIntakeInstall,
  ProviderGenerationAttachment,
  TrellisSigner,
  TrellisAuth,
  TrellisMode,
  TrellisOpts,
  RequestOpts,
  EventOpts,
  LiveSubscribeOpts,
  LiveInputBuilder,
  LiveHandlerContext,
  LiveRegistration,
} from "./session/types.ts";
export type {
  RuntimeStateStoreShape,
  RuntimeStateStores,
  RuntimeStateStoresForContract,
  MethodsOf,
  RpcMethodNameOf,
  OperationsOf,
  LivesOf,
  RpcInputOf,
  RpcOutputOf,
  OperationHandlerErrorOf,
  TrellisEventHeader,
  TrellisEventMessage,
  PreparedTrellisEvent,
  LiveInputOf,
  LiveEventOf,
  OperationInputOf,
  OperationProgressOf,
  OperationUpdateOf,
  OperationOutputOf,
  RpcRequestErrorOf,
  RpcHandlerErrorOf,
  EventName,
  EventType,
  EventPayload,
} from "./session/contract_types.ts";
export {
  isOperationDeferred,
  buildRuntimeOperationSnapshot,
  isTerminalRuntimeOperationSnapshot,
} from "./session/operations.ts";
export type {
  OperationRuntimeHandle,
  OperationDeferred,
  AcceptedOperation,
  OperationTransferHandle,
  OperationHandlerContext,
  OperationRegistration,
  OperationTransferContextOf,
  OperationSurface,
  RuntimeOperationDesc,
  RuntimeOperationSignal,
  RuntimeOperationSignalWaiter,
  RuntimeOperationTransferProgress,
  RuntimeOperationState,
  RuntimeOperationSnapshot,
  RuntimeOperationRecord,
  DurableOperationRecord,
  RuntimeOperationAcceptedEnvelope,
  RuntimeOperationControlRequest,
  RuntimeOperationController,
} from "./session/operations.ts";
export {
  StateConflictError,
  ResourceUnavailableError,
  StateHandle,
} from "./session/state.ts";
export type {
  StateValue,
  ValueStateStoreClient,
  StateFacade,
  StateResourceCalls,
  StateRegistration,
  StateWatch,
} from "./session/state.ts";
export {
  isResultLike,
  annotateHandlerBoundaryError,
  callerErrorData,
  logFailure,
} from "./session/handler_errors.ts";
export type {
  FailureLogFields,
  HandlerErrorAnnotationContext,
} from "./session/handler_errors.ts";
export type { EventListenerContext } from "./session/events.ts";
export type {
  ActiveRpcFacade,
  ActiveEventFacade,
  ActiveEventPublishFacade,
  ActiveLiveFacade,
  ActiveOperationFacade,
  ActiveRpcHandleFacade,
  LiveSurface,
  RpcHandlerContext,
  HandlerTrellis,
  HandlerKvFacade,
  HandlerStoreHandle,
  HandlerJobQueue,
  HandlerJobsFacade,
  HandlerTrellisForContract,
  HandlerFn,
} from "./session/facades.ts";

export type { NatsConnection } from "@nats-io/nats-core";

/**
 * Creates a Trellis runtime with bootstrap-resolved bindings.
 *
 * @internal
 */
export function createTrellisInternal<
  TA extends RuntimeApi = RuntimeApi,
  TMode extends TrellisMode = "client",
  TState extends RuntimeStateStores = RuntimeStateStores,
>(
  name: string,
  nats: NatsConnection,
  auth: TrellisAuth,
  opts?: TrellisInternalOpts<TA>,
): Trellis<TA, TMode, TState> {
  const { eventConsumers, ephemeralEventNeeds, inboxPrefix, ...publicOpts } =
    opts ?? {};
  const internalOpts: InternalizedTrellisOpts<TA> = {
    ...publicOpts,
    [internalEventConsumers]: eventConsumers,
    [internalEphemeralEventNeeds]: ephemeralEventNeeds,
  };
  return new Trellis<TA, TMode, TState>(
    name,
    nats,
    auth,
    internalOpts,
    inboxPrefix,
  );
}

export class Trellis<
  TA extends RuntimeApi = RuntimeApi,
  TMode extends TrellisMode = "client",
  TState extends RuntimeStateStores = {},
  TRequests = RpcRequestShapes<TA>,
> {
  readonly name: string;
  readonly timeout: number;
  readonly stream: string;
  readonly state: StateFacade<TState>;
  readonly rpc: ActiveRpcFacade<TA>;
  readonly event: ActiveEventFacade<TA>;
  readonly live: ActiveLiveFacade<TA>;
  readonly handle: { readonly rpc: ActiveRpcHandleFacade<TA, TRequests> };
  /** Framework-neutral lifecycle handle for this Trellis runtime connection. */
  readonly connection: TrellisConnection;
  readonly contractId?: string;
  readonly contractDigest?: string;

  #transport: TrellisTransportProvider;
  #operationFacade?: ActiveOperationFacade<TA>;
  #adaptiveTransport: boolean;
  #auth: TrellisAuth;
  #inboxPrefix: string;
  readonly api: TA;
  #replyRequests = new WeakMap<Msg, RetainedVerifiedRequest>();
  #log: LoggerLike;
  readonly #durableEvents: DurableEventConsumers<TA>;
  #tasks: TrellisTasks;
  #rpcTaskSeq = 0;
  #liveTaskSeq = 0;
  #hasExplicitApi: boolean;
  #onSessionNotFound?: () => MaybePromise<void>;
  #operationStoreState: OperationStoreState = {};
  #ephemeralEventNeeds?: ReadonlySet<string>;
  #liveClosers = new Set<(terminal: void | Error) => void>();
  #resourceGeneration: () => number;
  #resourceAvailability: (name: string) => boolean;
  #stateMigrations: Readonly<
    Record<string, ResourceMigrations<unknown> | undefined>
  >;
  /**
   * Logical provider core: registered RPC handlers survive every transport
   * generation. Ingress subscriptions are installed per generation.
   */
  #rpcRegistrations = new Map<string, RpcRegistration<TA, TRequests>>();
  /**
   * Logical provider core: registered live handlers survive every transport
   * generation. Each holds a per-generation installer that builds the admitted
   * provider from that generation's exact context.
   */
  #liveRegistrations = new Map<string, LiveRegistrationEntry>();
  /**
   * Internal framework surfaces (operations) that install their own generic
   * intake per admitted generation through the shared provider-ingress
   * mechanism instead of subscribing on a fixed connection.
   */
  #generationIntakes = new Map<string, GenerationIntakeInstall>();
  /**
   * One installed provider ingress per admitted generation, keyed by the
   * generation id the owning runtime reports.
   */
  #providerIngress = new Map<number, ProviderIngress>();
  readonly #ctx: SessionContext<TA, TRequests>;

  /** Current owner-backed, catalog-verified advisory identity and action projection. */
  readonly ownAuthority: PromotedOwnAuthorityView | undefined;

  constructor(
    name: string, // Must be unique for a service
    nats: NatsConnection,
    auth: TrellisAuth,
    opts?: TrellisOpts<TA>,
    inboxPrefix = "_INBOX",
  ) {
    const internalOpts = opts as InternalizedTrellisOpts<TA> | undefined;
    const api = opts?.api;

    this.name = name;
    this.#adaptiveTransport = opts?.transport !== undefined;
    this.#transport = opts?.transport ?? fixedTransportProvider(nats);
    const liveClosers = this.#liveClosers;
    void this.#transport.closed().then((terminal) => {
      for (const close of liveClosers) close(terminal);
      liveClosers.clear();
    });
    this.#auth = auth as TrellisAuth;
    this.#inboxPrefix = inboxPrefix;
    this.api = (api ?? EMPTY_TRELLIS_API) as TA;
    this.#log = (opts?.log ?? logger).child({ lib: "trellis" });
    // Internal service requests can run before a connection handle exists.
    const kind = opts?.connection?.status.kind;
    this.timeout =
      opts?.timeout ??
      (kind === "client" || kind === "device" ? 30_000 : 5_000);
    this.stream = opts?.stream ?? "trellis";
    this.contractId = opts?.contractId;
    this.contractDigest = opts?.contractDigest;
    this.#hasExplicitApi = api !== undefined;
    this.#onSessionNotFound = opts?.onSessionNotFound;
    this.#resourceGeneration = opts?.resourceGeneration ?? (() => 0);
    this.#resourceAvailability = opts?.resourceAvailability ?? (() => true);
    this.#stateMigrations = opts?.stateMigrations ?? {};
    this.#ephemeralEventNeeds = internalOpts?.[internalEphemeralEventNeeds];
    this.connection =
      opts?.connection ?? new TrellisConnection({ kind: "client" });
    if (auth.authorityOwner) {
      const view = new PromotedOwnAuthorityView(auth.authorityOwner, this.api);
      this.ownAuthority = view;
      void view.refresh().catch(() => undefined);
      void this.#transport.closed().then(() => view.close());
    }

    this.#tasks = new TrellisTasks({ log: this.#log });
    const trellis = this;
    this.#ctx = {
      get name() {
        return trellis.name;
      },
      get timeout() {
        return trellis.timeout;
      },
      get stream() {
        return trellis.stream;
      },
      get contractId() {
        return trellis.contractId;
      },
      get contractDigest() {
        return trellis.contractDigest;
      },
      get api() {
        return trellis.api;
      },
      get connection() {
        return trellis.connection;
      },
      get ownAuthority() {
        return trellis.ownAuthority;
      },
      get auth() {
        return trellis.#auth;
      },
      get inboxPrefix() {
        return trellis.#inboxPrefix;
      },
      get log() {
        return trellis.#log;
      },
      get transport() {
        return trellis.#transport;
      },
      get adaptiveTransport() {
        return trellis.#adaptiveTransport;
      },
      get tasks() {
        return trellis.#tasks;
      },
      get durableEvents() {
        return trellis.#durableEvents;
      },
      get ephemeralEventNeeds() {
        return trellis.#ephemeralEventNeeds;
      },
      get liveClosers() {
        return trellis.#liveClosers;
      },
      get rpcRegistrations() {
        return trellis.#rpcRegistrations;
      },
      get liveRegistrations() {
        return trellis.#liveRegistrations;
      },
      get generationIntakes() {
        return trellis.#generationIntakes;
      },
      get providerIngress() {
        return trellis.#providerIngress;
      },
      get onSessionNotFound() {
        return trellis.#onSessionNotFound;
      },
      nats: () => trellis.#nats,
      js: () => trellis.#js,
      nextRpcTaskSeq: () => trellis.#rpcTaskSeq++,
      nextLiveTaskSeq: () => trellis.#liveTaskSeq++,
      currentIat: () => trellis.#currentIat(),
      contextDigest: () => trellis.#contextDigest(),
      unknownApiError: (kind, name) => trellis.#unknownApiError(kind, name),
      template: (subject, data, allowWildcards) =>
        trellis.template(subject, data, allowWildcards),
      createHandlerTrellis: () => trellis.#createHandlerTrellis(),
      createRequestProof: (subject, payload, reply, permission, role) =>
        trellis.createRequestProof(subject, payload, reply, permission, role),
      rememberVerifiedRequest: (msg, caller, permission) =>
        trellis.rememberVerifiedRequest(msg, caller, permission),
      respondWithPayload: (msg, payload, options, context) =>
        trellis.respondWithPayload(msg, payload, options, context),
      respondWithError: (msg, error, context) =>
        respondWithError(trellis.#ctx, msg, error, context),
      acquireRequestTransport: (args) =>
        acquireRequestTransport(trellis.#ctx, args),
      recordLiveIntake: (ingress, intake) => recordLiveIntake(ingress, intake),
      retireProviderIngress: (id) => trellis.retireProviderIngress(id),
      disposeProviderIngress: (id) => trellis.disposeProviderIngress(id),
    };
    this.#durableEvents = new DurableEventConsumers<TA>(
      {
        get timeout() {
          return trellis.timeout;
        },
        get tasks() {
          return trellis.#tasks;
        },
        get log() {
          return trellis.#log;
        },
        get name() {
          return trellis.name;
        },
        get adaptiveTransport() {
          return trellis.#adaptiveTransport;
        },
        transport: () => trellis.#transport,
        nats: () => trellis.#nats,
        js: () => trellis.#js,
        requestBuiltRpc: (method, input, ctx, opts) =>
          requestBuiltRpc(trellis.#ctx, method, input, ctx, opts),
        invokeEventHandler: (args) => invokeEventHandler(trellis.#ctx, args),
        parseEventMessage: (event, ctx, msg) =>
          parseEventMessage(trellis.#ctx, event, ctx, msg),
        validateEventProof: (event, descriptor, msg, original) =>
          validateEventProof(trellis.#ctx, event, descriptor, msg, original),
      },
      internalOpts?.[internalEventConsumers] ?? {},
    );
    this.state = createStateFacade(
      this.#ctx,
      opts?.state as TState | undefined,
      this.#resourceGeneration,
      this.#resourceAvailability,
      this.#stateMigrations,
    );
    this.rpc = this.#createRpcFacade();
    this.handle = { rpc: this.#createRpcHandleFacade() };
    this.event = this.#createEventFacade();
    this.live = this.#createLiveFacade();
  }

  get #nats(): NatsConnection {
    return this.#transport.currentNats();
  }

  get #js(): JetStreamClient {
    return jetstream(this.#nats);
  }

  protected get nats(): NatsConnection {
    return this.#nats;
  }

  protected get js(): JetStreamClient {
    return this.#js;
  }

  protected get auth(): TrellisAuth {
    return this.#auth;
  }

  #createRpcFacade(): ActiveRpcFacade<TA> {
    const surface: SurfaceGroups<RuntimeRpcLeaf> = {};
    for (const method of Object.keys(this.api.rpc ?? {})) {
      const leaf: RuntimeRpcLeaf = (input, opts) =>
        this.request(
          method as RequestMethodOf<TRequests>,
          input as RequestInputOf<TRequests, RequestMethodOf<TRequests>>,
          opts,
        );
      addSurfaceLeaf(surface, method, leaf);
    }
    return surface as ActiveRpcFacade<TA>;
  }

  #createRpcHandleFacade(): ActiveRpcHandleFacade<TA, TRequests> {
    const surface: SurfaceGroups<
      (
        handler: HandlerFn<
          TA,
          MethodsOf<TA>,
          TA,
          HandlerTrellis<TA, TRequests>
        >,
      ) => Promise<void>
    > = {};
    for (const method of Object.keys(this.api.rpc ?? {})) {
      addSurfaceLeaf(surface, method, (handler) =>
        this.mount(
          method,
          handler as Parameters<
            Trellis<TA, TMode, TState, TRequests>["mount"]
          >[1],
        ),
      );
    }
    return surface as ActiveRpcHandleFacade<TA, TRequests>;
  }

  #createEventFacade(): ActiveEventFacade<TA> {
    const surface: SurfaceGroups<RuntimeEventLeaf> = {};
    for (const event of Object.keys(this.api.events ?? {})) {
      addSurfaceLeaf(surface, event, {
        prepare: (payload) => this.prepare(event, payload),
        publish: (payload) => this.publish(event, payload),
        listen: (handler, subjectData = {}, opts = {}) =>
          this.listenEvent(event, subjectData, handler, opts),
      });
    }
    return surface as ActiveEventFacade<TA>;
  }

  #createEventPublishFacade(): ActiveEventPublishFacade<TA> {
    const surface: SurfaceGroups<RuntimeEventPublishLeaf> = {};
    for (const event of Object.keys(this.api.events ?? {})) {
      addSurfaceLeaf(surface, event, {
        prepare: (payload) => this.prepare(event, payload),
        publish: (payload) => this.publish(event, payload),
      });
    }
    return surface as ActiveEventPublishFacade<TA>;
  }

  #createLiveFacade(): ActiveLiveFacade<TA> {
    const surface: SurfaceGroups<RuntimeLiveLeaf> = {};
    for (const live of Object.keys(this.api.lives ?? {})) {
      const leaf: RuntimeLiveLeaf = (input, opts) =>
        this.liveHandle(live as LivesOf<TA>)
          .input(input as LiveInputOf<TA, LivesOf<TA>>)
          .subscribe(opts) as AsyncResult<LiveSubscription<unknown>, BaseError>;
      addSurfaceLeaf(surface, live, leaf);
    }
    return surface as ActiveLiveFacade<TA>;
  }

  #createHandlerTrellis(): HandlerTrellis<TA, TRequests> {
    return {
      rpc: this.rpc,
      event: this.#createEventPublishFacade(),
      live: this.live,
      operation: this.operation,
      request: this.request.bind(this),
      prepare: (event, data) => this.prepare(event, data),
      publish: (event, data) => this.publish(event, data),
      publishPrepared: (event) => this.publishPrepared(event),
      stopEventListeners: () => this.stopEventListeners(),
    };
  }

  /** Operation methods initialized after derived runtime construction. */
  get operation(): ActiveOperationFacade<TA> {
    return (this.#operationFacade ??= this.#createOperationFacade());
  }

  #createOperationFacade(): ActiveOperationFacade<TA> {
    const surface: SurfaceGroups<RuntimeOperationLeaf> = {};
    for (const operation of Object.keys(this.api.operations ?? {})) {
      addSurfaceLeaf(
        surface,
        operation,
        this.operationHandle(
          operation,
        ) as OperationInvoker<RuntimeOperationDesc>,
      );
    }
    return surface as ActiveOperationFacade<TA>;
  }

  #unknownApiError(
    kind: "RPC method" | "operation" | "event" | "live",
    name: string,
  ): Error {
    const base = `Unknown ${kind} '${name}'.`;
    if (this.#hasExplicitApi) {
      return new Error(`${base} Did you forget to include its API module?`);
    }
    return new Error(
      `${base} No API surface was provided to the private transport session.`,
    );
  }

  async operationStoreHandle(): Promise<TypedKV<DurableOperationRecord>> {
    return await openOperationStoreHandle(
      this.#operationStoreState,
      this.#transport,
      this.timeout,
    );
  }

  protected setOperationDeploymentId(id: string): void {
    this.#operationStoreState.deploymentId = id;
  }

  async loadOperationRecord(
    operationId: string,
  ): Promise<DurableOperationRecord | null> {
    return await loadOperationRecord(
      () => this.operationStoreHandle(),
      operationId,
    );
  }

  /** Persists a fenced operation; fresh admission must never replace an invocation. */
  async saveOperationRecord(
    runtime: RuntimeOperationRecord,
    createOnly = false,
  ): Promise<void> {
    await saveOperationRecord(
      () => this.operationStoreHandle(),
      runtime,
      createOnly,
    );
  }

  /**
   * Makes an authenticated request to a Trellis RPC method.
   *
   * @template M The specific RPC method being called.
   * @param method The name of the RPC method to call.
   * @param input The input data for the method, conforming to its schema.
   * @param opts Optional request-specific options.
   * @returns An `AsyncResult` containing either the method's output or an error.
   * @returns A `Result` object after awaiting:
   *              ok: A validated response for method M
   *              err: declared RPC errors | RemoteError | ValidationError | UnexpectedError
   */
  request<const M extends RequestMethodOf<TRequests>>(
    method: M,
    input: RequestInputOf<TRequests, M>,
    opts?: RequestOpts,
  ): AsyncResult<RequestOutputOf<TRequests, M>, BaseError>;
  request(
    method: string,
    input: unknown,
    opts?: RequestOpts,
  ): AsyncResult<unknown, BaseError> {
    return requestRpc(this.#ctx, method, input, opts);
  }

  liveHandle<F extends LivesOf<TA>>(
    live: F,
  ): LiveInputBuilder<LiveInputOf<TA, F>, LiveEventOf<TA, F>> &
    LiveRegistration<LiveInputOf<TA, F>, LiveEventOf<TA, F>> {
    const descriptor = this.api.lives?.[live] as
      LiveDescriptorOf<TA, F> | undefined;
    if (!descriptor) {
      throw this.#unknownApiError("live", live.toString());
    }

    return {
      input: (input: LiveInputOf<TA, F>) => ({
        subscribe: (opts?: LiveSubscribeOpts) =>
          subscribeLive(
            this.#ctx,
            live.toString(),
            descriptor,
            input,
            opts,
          ) as AsyncResult<LiveSubscription<LiveEventOf<TA, F>>, BaseError>,
      }),
      handle: (
        handler: (
          context: LiveHandlerContext<LiveInputOf<TA, F>, LiveEventOf<TA, F>>,
        ) => unknown | Promise<unknown>,
      ) => handleLive(this.#ctx, live.toString(), descriptor, handler),
    };
  }

  operationHandle<O extends OperationsOf<TA>>(
    operation: O,
    unavailable?: () => TransportError | undefined,
  ): OperationSurface<TA, TMode, O> {
    return createOperationHandle(this.#ctx, operation, unavailable);
  }

  /**
   * Creates a helper for a short-lived Trellis transfer grant.
   */
  transfer(grant: SendTransferGrant): SendTransferHandle;
  transfer(grant: ReceiveTransferGrant): ReceiveTransferHandle;
  transfer(grant: TransferGrant): ReturnType<typeof createTransferHandle> {
    return createTransferHandle(
      this.#transport,
      this.#auth,
      this.timeout,
      grant,
      this.connection.live,
    );
  }

  /*
   * Mount a handler to process requests made to a specific Trellis API.
   * On a service's admitted generations, resolves once the broker has
   * confirmed the subscriptions and rejects when it cannot.
   */
  async mount(
    method: string,
    fn: (args: {
      input: unknown;
      context: RpcHandlerContext;
      client: HandlerTrellis<TA, TRequests>;
    }) => MaybePromise<Result<unknown, BaseError>>,
  ) {
    await mountRpc(this.#ctx, method, fn);
  }

  /** Whether this connection owns physical generations through a provider. */
  protected get adaptiveTransport(): boolean {
    return this.#adaptiveTransport;
  }

  /**
   * Register an internal framework surface that installs its own generic
   * intake per admitted generation.
   *
   * Used by the operation runtime so start/reconcile/control intake is created
   * on every generation with stable queue groups rather than on one fixed
   * connection. The returned `drain`/`done` participate in the ingress lease
   * lifetime. @internal
   */
  protected async declareGenerationIntake(
    id: string,
    install: GenerationIntakeInstall,
  ): Promise<void> {
    await declareGenerationIntake(this.#ctx, id, install);
  }

  /**
   * Register framework-owned per-generation intake on this logical connection.
   *
   * Installs on every already-admitted generation and on every future candidate
   * before it becomes the default. `retractFrameworkIntake` stops and disposes
   * the installed intake so a later candidate can never resurrect a stopped
   * framework host. @internal
   */
  async declareFrameworkIntake(
    id: string,
    install: GenerationIntakeInstall,
  ): Promise<void> {
    await this.declareGenerationIntake(id, install);
  }

  /**
   * Retract one framework intake registration and stop its installed intake on
   * every admitted generation. Accepted work is drained before each entry's
   * `done` resolves; `dispose` releases per-generation resources. @internal
   */
  async retractFrameworkIntake(id: string): Promise<void> {
    await retractFrameworkIntake(this.#ctx, id);
  }

  /**
   * Install (or reinstall) provider ingress for one admitted generation.
   *
   * Registers the queue-grouped subscriptions for every handler in the logical
   * provider core. Called before the generation becomes the default so routing
   * exists before new work can select it. Reinstalling a drained survivor
   * restores only this generic intake scope; session/control owners registered
   * outside it are left intact. @internal
   */
  async installProviderIngress(target: {
    id: number;
    nc: NatsConnection;
    /** Exact admitted context this generation's providers are built from. */
    contextDigest: string;
    retainAuthority?: () => VerifiedAuthority;
    /**
     * Lease the exact admitted generation the candidate ingress routes on. It is
     * called once for the ingress-lifetime pin and again per accepted callback;
     * it throws when the generation is no longer admitted, which fails the
     * candidate rather than executing unpinned.
     */
    lease?: () => TransportLease;
    /**
     * Push this ingress's concrete cleanup scope into the owning manager
     * synchronously, before the first install await, so cleanup ownership is
     * never a fallible late lookup. @internal
     */
    registerDisposal?: (handle: ProviderGenerationAttachment) => boolean;
  }): Promise<ProviderGenerationAttachment> {
    return await installProviderIngress(this.#ctx, target);
  }

  /**
   * Stop new provider intake on one generation.
   *
   * `drain()` stops new broker deliveries and protocol-flushes; it does **not**
   * wait for messages already buffered in the client iterator. The
   * ingress-lifetime lease is therefore released only once every intake *loop*
   * has finished, so a buffered accepted delivery stays protected through its
   * per-callback lease. Already-accepted callbacks keep running independently.
   * @internal
   */
  retireProviderIngress(id: number): void {
    retireProviderIngress(this.#ctx, id);
  }

  /**
   * Release one generation's provider resources.
   *
   * Called after intake has stopped and accepted leases have drained, so owned
   * sessions and retained authority are torn down coherently. Idempotent; a
   * concurrent call shares the one run. @internal
   */
  async disposeProviderIngress(id: number): Promise<void> {
    await disposeProviderIngress(this.#ctx, id);
  }

  /** Retain the exact verified opening for certified replies from RPC and Operation handlers. @internal */
  protected async rememberVerifiedRequest(
    msg: Msg,
    caller: VerifiedCaller,
    permission: DescriptorPermissionAtom,
  ): Promise<void> {
    await rememberVerifiedRequest(this.#replyRequests, msg, caller, permission);
  }

  /** Sign a response against its retained verified opening before publishing it. @internal */
  protected async respondWithPayload(
    msg: Msg,
    payload: string,
    options: { headers?: MsgHdrs } | undefined,
    context: {
      method?: string;
      responseKind: "success" | "error";
    },
  ): Promise<Result<void, UnexpectedError>> {
    return await respondWithPayload(
      this.#ctx,
      this.#replyRequests,
      msg,
      payload,
      options,
      context,
    );
  }

  /** Publish a signed error for a previously verified request. */
  async respondWithError(msg: Msg, error: Error | BaseError): Promise<void> {
    await respondWithError(this.#ctx, msg, error);
  }

  /**
   * Builds a stable event subject, encoded payload, and publish headers.
   *
   * The prepared event intentionally carries no contract id or digest so callers
   * can persist it in a service-owned outbox without coupling storage to the
   * publisher's current deployment metadata.
   */
  prepare(
    event: string,
    data: Record<string, unknown>,
  ): Result<PreparedTrellisEvent, ValidationError | UnexpectedError> {
    return prepareEvent(this.#ctx, event, data);
  }

  /**
   * Publishes a previously prepared event without regenerating its id, time,
   * subject, payload, or headers. An event JetStream refuses for lack of
   * room is a {@link ResourceExhaustedError} naming its subject.
   */
  publishPrepared(
    event: PreparedTrellisEvent,
  ): AsyncResult<
    void,
    TransportError | ResourceExhaustedError | UnexpectedError
  > {
    return publishPreparedEvent(this.#ctx, event);
  }

  publish(
    event: string,
    data: Record<string, unknown>,
  ): AsyncResult<
    void,
    ValidationError | TransportError | ResourceExhaustedError | UnexpectedError
  > {
    return publishEvent(this.#ctx, event, data);
  }

  listenEvent<E extends EventsOf<TA>>(
    event: E,
    subjectData: Record<string, unknown>,
    fn: EventCallback<EventOf<TA, E>>,
    opts?: EventOpts,
  ): AsyncResult<
    void,
    AuthError | ValidationError | TransportError | UnexpectedError
  > {
    return listenEvent(this.#ctx, event, subjectData, fn, opts);
  }

  /**
   * Answers a webhook endpoint's decide calls on its runtime subject. Only
   * Trellis publishes there, and every instance of the service shares one
   * queue, so each call reaches one instance. A handler that throws sends no
   * reply, and Trellis treats the call as failed.
   *
   * @internal Used by the service webhook facade.
   */
  serveWebhookDecide(
    subject: string,
    decide: (request: unknown) => Promise<unknown>,
    signal?: AbortSignal,
  ): AsyncResult<void, UnexpectedError> {
    return serveWebhookDecide(this.#ctx, subject, decide, signal);
  }

  /** @internal Read authoritative history for a verified deployment-owned job. */
  async requestJobHistory(
    input: JobsHistoryRequest,
  ): Promise<JobsHistoryResponse> {
    return await requestJobHistory(this.#ctx, input);
  }

  /**
   * Submit this service's own build, or read the state of its submission,
   * through the Auth capability every service instance holds.
   */
  async requestServiceUpdate(
    method: "ServiceUpdates.Submit" | "ServiceUpdates.Status",
    input:
      | { participantId: string; packageEvidence: unknown }
      | { updateId: string },
  ): Promise<AuthServiceUpdateResponse> {
    return await requestServiceUpdate(this.#ctx, method, input);
  }

  /**
   * Read this service's or device's own configuration from Auth, secrets
   * included. `atConnect` records the revisions its restart-only values come from.
   * @internal
   */
  async requestOwnConfig(atConnect: boolean): Promise<AuthOwnConfigResponse> {
    return await requestOwnConfig(this.#ctx, atConnect);
  }

  /**
   * Tell Auth whether this service or device applied the settings it read
   * or its checks rejected them.
   * @internal
   */
  async reportOwnConfig(outcome: ConfigOutcome): Promise<void> {
    await reportOwnConfig(this.#ctx, outcome);
  }

  /**
   * Retire this enrolled service instance, whose in-memory key ends with its
   * process. Auth closes the connection shortly after replying.
   * @internal
   */
  async requestRetireOwn(): Promise<void> {
    await requestRetireOwn(this.#ctx);
  }

  /**
   * Read the signed-in app's own settings from Auth.
   * @internal
   */
  async requestAppConfig(): Promise<AuthAppConfigResponse> {
    return await requestAppConfig(this.#ctx);
  }

  wait(): AsyncResult<void, BaseError> {
    return this.#tasks.wait();
  }

  /** Stops durable event listener loops without closing the underlying transport. */
  stopEventListeners(): void {
    this.#durableEvents.stop();
  }

  /**
   * Stops taking durable event deliveries and resolves once every delivery
   * being handled has been acknowledged. @internal
   */
  drainEventListeners(): Promise<void> {
    return this.#durableEvents.drain();
  }

  /** Hands every durable delivery still being handled back at once. @internal */
  abandonEventDeliveries(): void {
    this.#durableEvents.abandon();
  }

  /**
   * Takes no durable event delivery until `serveEventDeliveries()`; consumers
   * still attach meanwhile. @internal
   */
  holdEventDeliveries(): void {
    this.#durableEvents.hold();
  }

  /** Takes durable event deliveries from here on. @internal */
  serveEventDeliveries(): void {
    this.#durableEvents.serve();
  }

  /**
   * Resolves once the broker has the consumer of every durable event group
   * this connection consumes, so each takes deliveries. @internal
   */
  eventListenersAttached(): Promise<void> {
    return this.#durableEvents.attached();
  }

  /**
   * Ends every Live session this provider owns as `local_shutdown`, so its
   * callers can open the stream again on another instance. @internal
   */
  async endLiveSessions(): Promise<void> {
    await endLiveSessions(this.#ctx);
  }

  // FIXME: If are validating things twice in most cases...
  template(
    subject: string,
    data: unknown,
    allowWildcards = false,
  ): Result<string, ValidationError> {
    return templateSubject(subject, data, allowWildcards);
  }

  #currentIat(): number {
    return this.#auth.currentIat?.() ?? Math.floor(Date.now() / 1000);
  }

  #contextDigest(): string {
    const digest =
      typeof this.#auth.contextDigest === "function"
        ? this.#auth.contextDigest()
        : this.#auth.contextDigest;
    if (digest === undefined) {
      throw new Error(
        "contextDigest is required to sign v1 request and event proofs",
      );
    }
    return digest;
  }

  /** Creates a context-bound request proof for an exact subject, payload, and reply. */
  protected async createRequestProof(
    subject: string,
    payload: string,
    reply: string,
    permission: DescriptorPermissionAtom,
    role: "consumer" | "provider" = "consumer",
  ): Promise<RequestProofResult> {
    return await createRequestProof(
      this.#ctx,
      subject,
      payload,
      reply,
      permission,
      role,
    );
  }
}
