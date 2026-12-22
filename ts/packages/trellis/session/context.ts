import type { JetStreamClient } from "@nats-io/jetstream";
import type { Msg, MsgHdrs, NatsConnection } from "@nats-io/nats-core";
import type { BaseError, Result } from "@oatscenter/result";
import type { VerifiedAuthority } from "../auth/authority.ts";
import type { SessionRequest } from "../auth/protocol_wasm.ts";
import type { TrellisConnection } from "../connection.ts";
import type {
  TransportError,
  UnexpectedError,
  ValidationError,
} from "../errors/index.ts";
import type { LoggerLike } from "../globals.ts";
import type { PromotedOwnAuthorityView } from "../own_authority.ts";
import type {
  PermissionAtom as DescriptorPermissionAtom,
  RuntimeApi,
} from "../participant_runtime/api.ts";
import type { TrellisTasks } from "../tasks.ts";
import type {
  TransportLease,
  TrellisTransportProvider,
} from "../transport/generations.ts";
import type { MethodsOf, RpcDescriptorOf } from "./contract_types.ts";
import type { DurableEventConsumers } from "./durable_events.ts";
import type { HandlerFn, HandlerTrellis, MaybePromise } from "./facades.ts";
import type {
  RuntimeRpcErrorDesc,
  VerifiedCaller,
} from "./local_authorization.ts";
import type {
  GenerationIntakeInstall,
  ProviderIngress,
  TrellisAuth,
} from "./types.ts";

/** What an RPC learned before it failed, for the failure's log line. */
export type RpcObservation = {
  spanId?: string;
  caller?: { principal: string; session: string };
  traceId?: string;
};

/** Runtime descriptor shape used when issuing a built-in or contract RPC. */
export type BuiltRpcContext = {
  subject: string;
  permission: DescriptorPermissionAtom;
  input: unknown;
  output: unknown;
  callerCapabilities: readonly string[];
  errors?: readonly string[];
  declaredErrorTypes?: readonly string[];
  runtimeErrors?: readonly RuntimeRpcErrorDesc[];
};

/** Registered RPC handler metadata retained across transport generations. */
export type RpcRegistration<TA extends RuntimeApi, TRequests> = {
  method: MethodsOf<TA>;
  ctx: RpcDescriptorOf<TA, MethodsOf<TA>>;
  subject: string;
  fn: HandlerFn<TA, MethodsOf<TA>, TA, HandlerTrellis<TA, TRequests>>;
  handlerTrellis: HandlerTrellis<TA, TRequests>;
};

/** Per-generation live provider installer retained across transport generations. */
export type LiveRegistrationEntry = {
  install: (target: {
    id: number;
    nc: NatsConnection;
    contextDigest: string;
    retainAuthority?: () => VerifiedAuthority;
    lease?: () => TransportLease;
    /**
     * Records the open intake and the provider's disposal once it subscribes,
     * before its flush.
     */
    registerIntake: (intake: {
      drain: () => Promise<void>;
      done: Promise<void>;
      dispose: () => Promise<void>;
    }) => void;
  }) => Promise<{
    drain: () => Promise<void>;
    done: Promise<void>;
    /**
     * Reinstall this generation's generic live-open intake on the same provider
     * (its control subscription, retained authority, and accepted sessions stay
     * intact). Used when a drained survivor is reactivated.
     */
    reopen: () =>
      | { drain: () => Promise<void>; done: Promise<void> }
      | Promise<{ drain: () => Promise<void>; done: Promise<void> }>;
    /**
     * Retire this generation's provider: stop session-serving control, fence and
     * terminate owned sessions, and release its retained authority. Run only
     * when the generation physically closes or a failed install is rolled back,
     * never at a planned generic-intake cutover.
     */
    dispose: () => Promise<void>;
  }>;
};

/** Signed request proof payload returned by `createRequestProof`. */
export type RequestProofResult = {
  /** Exact UTF-8 bytes covered by the proof and reused for publication. */
  payloadBytes: Uint8Array;
  proof: string;
  iat: number;
  requestId: string;
  contextDigest: string;
  request: SessionRequest;
  requestProofDigest: string;
};

/** Arguments for acquiring a physical transport lease for one request. */
export type AcquireRequestTransportArgs = {
  method?: string;
  subject: string;
  deadlineMs: number;
  signal?: AbortSignal;
  callerCapabilities?: readonly string[];
};

/**
 * Typed internal host interface exposing `Trellis` shared state and helpers to
 * internal session modules without altering public or protected APIs.
 */
export interface SessionContext<
  TA extends RuntimeApi = RuntimeApi,
  TRequests = unknown,
> {
  readonly name: string;
  readonly timeout: number;
  readonly stream: string;
  readonly contractId?: string;
  readonly contractDigest?: string;
  readonly api: TA;
  readonly connection: TrellisConnection;
  readonly ownAuthority: PromotedOwnAuthorityView | undefined;
  readonly auth: TrellisAuth;
  readonly inboxPrefix: string;
  readonly log: LoggerLike;
  readonly transport: TrellisTransportProvider;
  readonly adaptiveTransport: boolean;
  readonly tasks: TrellisTasks;
  readonly durableEvents: DurableEventConsumers<TA>;
  readonly ephemeralEventNeeds?: ReadonlySet<string>;
  readonly liveClosers: Set<(terminal: void | Error) => void>;
  readonly rpcRegistrations: Map<string, RpcRegistration<TA, TRequests>>;
  readonly liveRegistrations: Map<string, LiveRegistrationEntry>;
  readonly generationIntakes: Map<string, GenerationIntakeInstall>;
  readonly providerIngress: Map<number, ProviderIngress>;
  readonly onSessionNotFound?: () => MaybePromise<void>;
  nats(): NatsConnection;
  js(): JetStreamClient;
  nextRpcTaskSeq(): number;
  nextLiveTaskSeq(): number;
  currentIat(): number;
  contextDigest(): string;
  unknownApiError(
    kind: "RPC method" | "operation" | "event" | "live",
    name: string,
  ): Error;
  template(
    subject: string,
    data: unknown,
    allowWildcards?: boolean,
  ): Result<string, ValidationError>;
  createHandlerTrellis(): HandlerTrellis<TA, TRequests>;
  createRequestProof(
    subject: string,
    payload: string,
    reply: string,
    permission: DescriptorPermissionAtom,
    role?: "consumer" | "provider",
  ): Promise<RequestProofResult>;
  rememberVerifiedRequest(
    msg: Msg,
    caller: VerifiedCaller,
    permission: DescriptorPermissionAtom,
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
  respondWithError(
    msg: Msg,
    error: Error | BaseError,
    context?: { method?: string; responseBytes?: number } & RpcObservation,
  ): Promise<void>;
  acquireRequestTransport(
    args: AcquireRequestTransportArgs,
  ): Promise<Result<TransportLease, TransportError>>;
  recordLiveIntake(
    ingress: ProviderIngress,
    intake: {
      drain: () => Promise<void>;
      done: Promise<void>;
      dispose: () => Promise<void>;
    },
  ): ProviderIngress["retireFns"][number];
  retireProviderIngress(id: number): void;
  disposeProviderIngress(id: number): Promise<void>;
}
