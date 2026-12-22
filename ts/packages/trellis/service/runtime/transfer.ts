import {
  AsyncResult,
  isErr,
  Result,
  type Result as ResultType,
} from "@oatscenter/result";
import type { Msg } from "@nats-io/nats-core";
import type { LoggerLike } from "../../globals.ts";
import { base64urlEncode } from "../../auth/utils.ts";
import { frames, transferLimits } from "../../transfer/frames.ts";
import type { TrellisTransportProvider } from "../../transport/generations.ts";
import type { PermissionAtom } from "../../participant_runtime/api.ts";
import {
  type OperationTransferHandle,
  type RuntimeOperationTransferProgress,
  toCatalogAction,
  type TrellisAuth,
  verifyLocalAuthorization,
} from "../../session.ts";
import type { StoreError } from "../../errors/StoreError.ts";
import { TransferError } from "../../errors/TransferError.ts";
import { TypedStore, TypedStoreEntry } from "../../store.ts";
import {
  transferFrameDigest,
  transferDataPrefix,
  TRANSFER_PREFIX_HEADER,
} from "../../auth/message_digests.ts";
import type {
  FileInfo,
  ReceiveTransferGrant,
  SendTransferGrant,
  TransferGrant,
  TransferNatsStreamTransport,
} from "../../transfer.ts";
import {
  protocolBindings,
  transferConstants,
  transferGenerateId,
  transferParseComplete,
  transferParseControl,
  transferParseCounter,
  transferParseGrant,
  type TransferSignalWire as TransferSignal,
  transferSubject,
} from "../../auth/protocol_wasm.ts";
import {
  recordTransferMessage,
  TransferCredit,
  TransferSession,
  transferWait,
} from "../../transfer/session.ts";
import { createSha256, type IncrementalSha256 } from "../../sha256.ts";
import { processReceiveBudget } from "../../data_plane/budget.ts";
import { SenderWindow } from "../../data_plane/flow.ts";
import type { LiveSessionManager } from "../../live/manager.ts";
import { LiveAuthorityGuard } from "../../live/authority.ts";
import {
  recordCatalogCounter,
  recordCatalogDuration,
} from "../../telemetry/mod.ts";
import {
  recordCatalogUpDown,
  transferLabels,
} from "../../telemetry/metrics.ts";
import {
  AsyncValueBroadcaster,
  deferred,
  TransferIngress,
} from "./transfer/queue.ts";
import { fileInfoFromStoreInfo } from "./transfer/protocol.ts";

/** Resolved runtime store boundary; physical storage remains behind TypedStore. */
/** How long a finished download waits for its source's cancel to settle. */
const SOURCE_CANCEL_GRACE_MS = 1_000;

export type TransferStoreHandle = {
  open(): AsyncResult<TypedStore, StoreError>;
};
/** Authoritative caller and Operation lifecycle supplied by the owning runtime. */
export type InitiateUploadArgs = {
  sessionKey: string;
  connectionId: string;
  contextDigest: string;
  permission: PermissionAtom;
  requiredCapabilities: readonly string[];
  operationId: string;
  expiresInMs: number;
  maxBytes?: number;
  /**
   * Deliver bytes to the running handler instead of staging them. The
   * handler's stream ends only after verification and `commit`.
   */
  stream?: boolean;
  onProgress?: (
    progress: RuntimeOperationTransferProgress,
  ) => Promise<void> | void;
  /** Durable Operation final-progress/fence/state barrier, before client success. */
  commit?: (
    stored: { info: FileInfo; storageKey: string },
    progress: RuntimeOperationTransferProgress,
  ) => Promise<void>;
  onComplete?: (info: FileInfo) => Promise<void> | void;
  /** Reconcile durable ownership before cleanup; unknown state retains bytes. */
  reconcileCommit?: (
    storageKey: string,
    transferId: string,
  ) => Promise<boolean | undefined>;
  onError?: (error: TransferError) => Promise<void> | void;
  onStored?: (stored: StoredTransfer) => Promise<void> | void;
  /** A `stream` upload was verified, consumed and committed. */
  onStreamed?: (info: FileInfo) => Promise<void> | void;
};
/** Runtime-issued grant plus the provider's durable staged-upload handle. */
export type OperationUploadTransfer = {
  /** Ends a `stream` upload whose handler finished before it completed. */
  release?: () => void;
  grant: SendTransferGrant;
  /** Actual private staging identity allocated for this attempt. */
  storageKey: string;
  transfer: OperationTransferHandle;
};
/** Admitted caller and logical source selected by a download RPC. */
export type InitiateDownloadArgs = {
  sessionKey: string;
  connectionId: string;
  contextDigest: string;
  permission: PermissionAtom;
  requiredCapabilities?: readonly string[];
  inboxPrefix: string;
  expiresInMs: number;
} & DownloadSource;
/**
 * Where download bytes come from: a key in a service-owned store, or any
 * byte stream whose size and SHA-256 digest are declared up front. Declared
 * metadata binds the grant; a stream that ends with different bytes fails
 * the transfer's integrity check instead of completing.
 */
export type DownloadSource =
  | { store: string; key: string; stream?: never; info?: never }
  | {
      stream: ReadableStream<Uint8Array> | AsyncIterable<Uint8Array>;
      info: FileInfo & { digest: string };
      store?: never;
      key?: never;
    };
type ServiceTransferOpts = {
  live: LiveSessionManager;
  log?: LoggerLike;
  name: string;
  connectionId: string;
  transport: TrellisTransportProvider;
  auth: TrellisAuth;
  stores: Record<string, TransferStoreHandle>;
  operationStagingBucket?: string;
};
/** Backend-neutral staged object available only after the required commit. */
export type StoredTransfer = {
  transferId: string;
  sessionKey: string;
  store: TypedStore;
  entry: TypedStoreEntry;
  /** Private attempt-specific locator; never an authored/public FileInfo key. */
  storageKey: string;
  info: FileInfo;
};

type WasmControlTracker = InstanceType<
  ReturnType<typeof protocolBindings>["TransferControlTrackerHandle"]
>;

const controlTrackerFinalizer = new FinalizationRegistry<WasmControlTracker>(
  (handle) => {
    try {
      handle.free();
    } catch {
      // Already freed on session teardown.
    }
  },
);

type ProviderSession = {
  wire: TransferSession;
  startedAt: number;
  permission: PermissionAtom | undefined;
  requiredCapabilities: readonly string[];
  callerGuard: LiveAuthorityGuard;
  signalLane: Promise<void>;
  terminalSent: boolean;
  controlTracker: WasmControlTracker;
  lastControl: string;
  active: boolean;
  maxFrameBytes: number;
  windowFrames: number;
  windowBytes: number;
  received: bigint;
  consumed: bigint;
  consumedBytes: number;
  bytes: number;
  hash: IncrementalSha256;
  window?: SenderWindow;
  credit?: TransferCredit;
  ingress?: TransferIngress;
  backend?: Promise<void>;
  download?: Promise<void>;
  reader?: ReadableStreamDefaultReader<Uint8Array>;
  barrier?: Promise<void>;
  upload?: InitiateUploadArgs;
  /** Staging or download store; absent for a stream upload. */
  store?: TypedStore;
  /** Handler-facing stream of a `stream` upload, ended after commit. */
  live?: ReadableStream<Uint8Array>;
  /** Provided download bytes, instead of a store entry. */
  source?: ReadableStream<Uint8Array> | AsyncIterable<Uint8Array>;
  /** Resolves when every received frame was consumed by the handler. */
  drained?: ReturnType<typeof deferred<void>>;
  /** The ingress a `stream` upload's handler reads, available at activation. */
  ingressReady?: PromiseWithResolvers<TransferIngress>;
  storageKey: string;
  logicalKey: string;
  committed: boolean;
  cancelling: boolean;
  completing: boolean;
  progress: RuntimeOperationTransferProgress;
  progressTask?: Promise<void>;
  progressPending: boolean;
  settlement: Promise<void>;
  settled: ReturnType<typeof deferred<void>>;
};

type SignalBody<S = TransferSignal> = S extends TransferSignal
  ? Omit<S, "format" | "transferId" | "signalSeq">
  : never;

function requireNatsStreamTransport(
  grant: TransferGrant,
): TransferNatsStreamTransport {
  if (grant.transport.kind !== "nats-stream") {
    throw new Error("unsupported transfer transport");
  }
  return grant.transport;
}

/** Storage-neutral, authenticated one-way transfer provider. */
export class ServiceTransfer {
  readonly #sessions = new Map<string, ProviderSession>();
  readonly #owned = new Set<ProviderSession>();
  readonly opts: ServiceTransferOpts;

  constructor(opts: ServiceTransferOpts) {
    this.opts = opts;
  }

  async #staging(): Promise<TypedStore> {
    if (!this.opts.operationStagingBucket) {
      throw new Error("operation staging unavailable");
    }
    const store = (
      await TypedStore.open(
        this.opts.transport,
        this.opts.operationStagingBucket,
        { bindOnly: true },
      )
    ).take();
    if (isErr(store)) throw store.error;
    return store;
  }

  async #prepare(
    grant: TransferGrant,
    args: {
      permission: PermissionAtom;
      requiredCapabilities: readonly string[];
      contextDigest: string;
    },
    store: TypedStore | undefined,
    storageKey: string,
    logicalKey: string,
  ): Promise<ProviderSession> {
    transferParseGrant(new TextEncoder().encode(JSON.stringify(grant)));
    const cache = this.opts.auth.authorityOwner;
    if (!cache) throw new Error("transfer authorization cache unavailable");
    const callerGuard = await LiveAuthorityGuard.retain(
      cache,
      args.contextDigest,
      {
        kind: "observer",
        apiId: grant.origin.apiId,
        action: grant.origin.action,
      },
    );
    if (
      callerGuard.identity.runtimeId !== grant.consumer.connectionId ||
      callerGuard.identity.sessionPublicKey !== grant.consumer.sessionKey
    ) {
      callerGuard.release();
      throw new Error("transfer caller identity mismatch");
    }
    let wire: TransferSession | undefined;
    try {
      const transport = requireNatsStreamTransport(grant);
      const lease = await this.opts.transport.acquireFor(
        {
          subscribe:
            grant.direction === "send"
              ? [transport.controlSubject, transport.dataSubject]
              : [transport.controlSubject],
          publish:
            grant.direction === "send"
              ? [transport.signalSubject]
              : [transport.signalSubject, transport.dataSubject],
        },
        { deadlineMs: Date.parse(grant.expiresAt) },
      );
      wire = new TransferSession(grant, lease, this.opts.auth, true);
      if (grant.direction === "send") {
        // Admit the granted receive window before any frame can arrive; the
        // session's end releases it on every path.
        const release = processReceiveBudget().reserve(transport.windowBytes);
        if (!release) throw new Error("transfer receive capacity exhausted");
        wire.abort.signal.addEventListener("abort", release, { once: true });
      }
      await wire.retainLocal();
      wire.peerGuard = callerGuard;
      wire.guards.push(callerGuard);
      wire.refreshDeadline();
      const settled = deferred<void>();
      const session: ProviderSession = {
        wire,
        startedAt: performance.now(),
        permission: args.permission,
        requiredCapabilities: args.requiredCapabilities,
        callerGuard,
        signalLane: Promise.resolve(),
        terminalSent: false,
        controlTracker: (() => {
          const tracker =
            new (protocolBindings().TransferControlTrackerHandle)();
          controlTrackerFinalizer.register(wire, tracker, wire);
          return tracker;
        })(),
        lastControl: "",
        active: false,
        maxFrameBytes: transport.maxFrameBytes,
        windowFrames: transport.windowFrames,
        windowBytes: transport.windowBytes,
        received: 0n,
        consumed: 0n,
        consumedBytes: 0,
        bytes: 0,
        hash: createSha256(),
        store,
        storageKey,
        logicalKey,
        committed: false,
        cancelling: false,
        completing: false,
        progress: { chunkIndex: 0, chunkBytes: 0, transferredBytes: 0 },
        progressPending: false,
        settlement: settled.promise,
        settled,
      };
      wire.abort.signal.addEventListener(
        "abort",
        () => {
          session.credit?.close();
          session.ingressReady?.reject(wire!.abort.signal.reason);
          session.ingress?.fail(wire!.abort.signal.reason);
          session.window?.wakeCredit();
          void session.reader
            ?.cancel(wire!.abort.signal.reason)
            .catch(() => {});
          wire!.run(this.#settle(session));
        },
        { once: true },
      );
      let controlLane = Promise.resolve();
      let pendingControls = 0;
      wire.subscriptions.push(
        lease.nc.subscribe(transport.controlSubject, {
          callback: (error, msg) => {
            if (error) {
              wire!.fail(error);
              return;
            }
            if (
              ++pendingControls > transport.windowFrames ||
              msg.data.length > transferConstants().maxControlBytes
            ) {
              wire!.fail(new Error("transfer control flood"));
              return;
            }
            controlLane = controlLane
              .then(() => this.#control(session, msg))
              .finally(() => pendingControls--);
            wire!.run(controlLane);
          },
        }),
      );
      if (grant.direction === "send") {
        let dataLane = Promise.resolve();
        let pendingFrames = 0;
        let pendingBytes = 0;
        wire.subscriptions.push(
          lease.nc.subscribe(transport.dataSubject, {
            callback: (error, msg) => {
              if (error) {
                wire!.fail(error);
                return;
              }
              if (
                ++pendingFrames + (session.ingress?.bufferedFrames ?? 0) >
                  transport.windowFrames +
                    (msg.headers?.get("trellis-transfer-control") === "complete"
                      ? 1
                      : 0) ||
                (pendingBytes += msg.data.length) +
                  (session.ingress?.bufferedBytes ?? 0) >
                  transport.windowBytes +
                    (msg.headers?.get("trellis-transfer-control") === "complete"
                      ? transferConstants().headerReserve
                      : 0)
              ) {
                wire!.fail(
                  new Error("transfer upload verification window exceeded"),
                );
                return;
              }
              let verificationRetained = true;
              const handoff = () => {
                if (!verificationRetained) return;
                verificationRetained = false;
                recordCatalogUpDown(
                  "trellis.transfer.buffered.bytes",
                  -msg.data.length,
                  transferLabels.upload.provider,
                );
              };
              dataLane = dataLane
                .then(() => this.#uploadData(session, msg, handoff))
                .finally(() => {
                  pendingFrames--;
                  pendingBytes -= msg.data.length;
                  handoff();
                });
              recordCatalogUpDown(
                "trellis.transfer.buffered.bytes",
                msg.data.length,
                transferLabels.upload.provider,
              );
              wire!.run(dataLane);
            },
          }),
        );
      }
      this.#sessions.set(grant.transferId, session);
      this.#owned.add(session);
      await lease.nc.flush();
      wire.throwIfAborted();
      return session;
    } catch (cause) {
      if (wire) wire.finish();
      else callerGuard.release();
      throw cause;
    }
  }

  #grant(
    direction: "send" | "receive",
    args: {
      sessionKey: string;
      connectionId: string;
      expiresInMs: number;
      permission: PermissionAtom;
    },
  ): Omit<SendTransferGrant, "direction"> & { direction: "send" | "receive" } {
    const C = transferConstants();
    const transferId = transferGenerateId();
    const subjects = {
      dataSubject: transferSubject(
        direction === "send" ? "upload-data" : "download-data",
        this.opts.connectionId,
        args.connectionId,
        transferId,
      ),
      controlSubject: transferSubject(
        "control",
        this.opts.connectionId,
        args.connectionId,
        transferId,
      ),
      signalSubject: transferSubject(
        "signal",
        this.opts.connectionId,
        args.connectionId,
        transferId,
      ),
    };
    const { maxFrameBytes, windowBytes } = transferLimits(
      this.opts.live,
      Math.min(
        C.maxFrameBytes,
        (this.opts.transport.currentNats().info?.max_payload ?? 0) -
          C.headerReserve,
      ),
      C.windowBytes,
    );
    if (maxFrameBytes <= 0) {
      throw new Error("NATS payload limit cannot carry transfer frames");
    }
    // A provider receives uploads: offer what this process can admit. As a
    // download sender it offers the default ceiling; the consumer declares
    // its own receive window at activation.
    const window =
      direction === "send"
        ? processReceiveBudget().offer(maxFrameBytes)
        : ([C.windowFrames, C.windowBytes] satisfies [number, number]);
    if (!window) throw new Error("transfer receive capacity exhausted");
    return {
      format: "trellis.transfer.v1",
      type: "TransferGrant",
      direction,
      service: this.opts.name,
      origin: {
        apiId: `${args.permission.apiId}@${args.permission.apiVersion}`,
        action: toCatalogAction(args.permission),
      },
      transferId,
      provider: {
        connectionId: this.opts.connectionId,
        sessionKey: this.opts.auth.sessionKey,
      },
      consumer: {
        connectionId: args.connectionId,
        sessionKey: args.sessionKey,
      },
      transport: {
        kind: "nats-stream",
        ...subjects,
        maxFrameBytes,
        windowFrames: window[0],
        windowBytes: Math.min(window[1], windowBytes),
      },
      expiresAt: new Date(Date.now() + args.expiresInMs).toISOString(),
    };
  }

  /** Prepare exact provider subscriptions before returning an upload grant. */
  async initiateUpload(args: InitiateUploadArgs): Promise<
    ResultType<
      {
        grant: SendTransferGrant;
        storageKey: string;
        live?: ReadableStream<Uint8Array>;
        release?: () => void;
      },
      TransferError
    >
  > {
    try {
      const store = args.stream ? undefined : await this.#staging();
      const status = store ? (await store.status()).take() : undefined;
      if (status && isErr(status)) throw status.error;
      const maxObjectBytes = status?.maxObjectBytes;
      const maxBytes =
        args.maxBytes === undefined
          ? maxObjectBytes
          : maxObjectBytes === undefined
            ? args.maxBytes
            : Math.min(args.maxBytes, maxObjectBytes);
      const grant: SendTransferGrant = {
        ...this.#grant("send", args),
        direction: "send",
        ...(maxBytes === undefined ? {} : { maxBytes }),
      };
      const session = await this.#prepare(
        grant,
        args,
        store,
        args.stream ? "" : `_trellis-transfer-v1-${grant.transferId}`,
        args.operationId,
      );
      session.upload = args;
      if (args.stream) this.#openLive(session);
      return Result.ok({
        grant,
        storageKey: session.storageKey,
        ...(session.live ? { live: session.live } : {}),
        release: () => {
          if (!session.committed) {
            session.wire.fail(
              new TransferError({
                operation: args.stream ? "stream" : "staged",
                cause: new Error(
                  args.stream
                    ? "stream Operation handler finished before its upload completed"
                    : "staged Operation upload was abandoned",
                ),
              }),
            );
          }
        },
      });
    } catch (cause) {
      return Result.err(
        new TransferError({ operation: "initiateUpload", cause }),
      );
    }
  }

  /**
   * Expose a stream upload to its handler before activation; frames flow once
   * the caller activates. The stream reads one frame per pull, so handler
   * reads, not network arrival, earn credit. Cancelling it fails the transfer.
   */
  #openLive(session: ProviderSession): void {
    const ready = Promise.withResolvers<TransferIngress>();
    // A failure before activation must not surface as an unhandled rejection.
    ready.promise.catch(() => {});
    session.ingressReady = ready;
    session.drained = deferred<void>();
    let iterator: AsyncIterator<Uint8Array> | undefined;
    session.live = new ReadableStream<Uint8Array>(
      {
        async pull(controller) {
          iterator ??= (await ready.promise)[Symbol.asyncIterator]();
          const next = await iterator.next();
          if (next.done) controller.close();
          else controller.enqueue(next.value);
        },
        cancel(reason) {
          session.wire.fail(
            new TransferError({
              operation: "stream",
              cause:
                reason ?? new Error("upload stream cancelled by its handler"),
            }),
          );
        },
      },
      { highWaterMark: 0 },
    );
  }

  /** Create the provider's staged-upload helper while keeping public authoring stable. */
  createOperationUpload(
    args: InitiateUploadArgs,
  ): AsyncResult<OperationUploadTransfer, TransferError> {
    return AsyncResult.from(
      (async (): Promise<
        ResultType<OperationUploadTransfer, TransferError>
      > => {
        const updates =
          new AsyncValueBroadcaster<RuntimeOperationTransferProgress>();
        const completed = deferred<ResultType<FileInfo, TransferError>>();
        const stored = deferred<ResultType<StoredTransfer, TransferError>>();
        const prepared = (
          await this.initiateUpload({
            ...args,
            onProgress: (progress) => {
              updates.push(progress);
              return args.onProgress?.(progress);
            },
            onComplete: async (info) => {
              await args.onComplete?.(info);
            },
            onStored: async (value) => {
              await args.onStored?.(value);
              stored.resolve(Result.ok(value));
              completed.resolve(Result.ok(value.info));
              updates.close();
            },
            onStreamed: async (info) => {
              await args.onStreamed?.(info);
              completed.resolve(Result.ok(info));
              updates.close();
            },
            onError: async (error) => {
              stored.resolve(Result.err(error));
              completed.resolve(Result.err(error));
              updates.close();
              await args.onError?.(error);
            },
          })
        ).take();
        if (isErr(prepared)) return Result.err(prepared.error);
        const { grant, storageKey, live, release } = prepared;
        if (live) {
          // A stream upload has no staged object: its handler reads the
          // caller's bytes as they arrive, exactly once.
          let taken = false;
          const take = (): ResultType<
            ReadableStream<Uint8Array>,
            TransferError
          > => {
            if (taken) {
              return Result.err(
                new TransferError({
                  operation: "stream",
                  cause: new Error("stream upload was already read"),
                }),
              );
            }
            taken = true;
            return Result.ok(live);
          };
          return Result.ok({
            grant,
            storageKey,
            ...(release ? { release } : {}),
            transfer: {
              updates: () => updates.subscribe(),
              completed: () => AsyncResult.from(completed.promise),
              stream: () => AsyncResult.from(Promise.resolve(take())),
              bytes: () =>
                AsyncResult.from(
                  (async () => {
                    const source = take().take();
                    if (isErr(source)) return Result.err(source.error);
                    const chunks: Uint8Array[] = [];
                    let size = 0;
                    try {
                      for await (const chunk of source) {
                        chunks.push(chunk);
                        size += chunk.length;
                      }
                    } catch (cause) {
                      return Result.err(
                        new TransferError({ operation: "bytes", cause }),
                      );
                    }
                    const bytes = new Uint8Array(size);
                    let offset = 0;
                    for (const chunk of chunks) {
                      bytes.set(chunk, offset);
                      offset += chunk.length;
                    }
                    return Result.ok(bytes);
                  })(),
                ),
            },
          });
        }
        return Result.ok({
          grant,
          storageKey,
          ...(release ? { release } : {}),
          transfer: {
            updates: () => updates.subscribe(),
            completed: () => AsyncResult.from(completed.promise),
            stream: () =>
              AsyncResult.from(
                (async () => {
                  const value = (await stored.promise).take();
                  if (isErr(value)) return Result.err(value.error);
                  const stream = (await value.entry.stream()).take();
                  return isErr(stream)
                    ? Result.err(
                        new TransferError({
                          operation: "stream",
                          cause: stream.error,
                        }),
                      )
                    : Result.ok(stream);
                })(),
              ),
            bytes: () =>
              AsyncResult.from(
                (async () => {
                  const value = (await stored.promise).take();
                  if (isErr(value)) return Result.err(value.error);
                  const bytes = (await value.entry.bytes()).take();
                  return isErr(bytes)
                    ? Result.err(
                        new TransferError({
                          operation: "bytes",
                          cause: bytes.error,
                        }),
                      )
                    : Result.ok(bytes);
                })(),
              ),
          },
        });
      })(),
    );
  }

  /** Recover a previously committed staged upload; interrupted uploads restart at zero. */
  openStagedOperation(
    storageKey: string,
    committed: FileInfo,
  ): AsyncResult<OperationTransferHandle, TransferError> {
    return AsyncResult.from(
      (async (): Promise<
        ResultType<OperationTransferHandle, TransferError>
      > => {
        try {
          const store = await this.#staging();
          const info = structuredClone(committed);
          const expectedDigest = info.digest?.replace(/=+$/, "");
          if (!expectedDigest) {
            throw new Error("committed upload digest is missing");
          }
          const openStream = (): AsyncResult<
            ReadableStream<Uint8Array>,
            TransferError
          > =>
            AsyncResult.from(
              (async () => {
                try {
                  const entry = (await store.get(storageKey)).take();
                  if (isErr(entry)) throw entry.error;
                  const actual = fileInfoFromStoreInfo(entry.info);
                  const metadata = info.metadata ?? {};
                  const actualMetadata = actual.metadata ?? {};
                  if (
                    actual.key !== storageKey ||
                    actual.size !== info.size ||
                    actual.digest?.replace(/=+$/, "") !== expectedDigest ||
                    actual.contentType !== info.contentType ||
                    Object.keys(actualMetadata).length !==
                      Object.keys(metadata).length ||
                    Object.entries(metadata).some(
                      ([key, value]) => actualMetadata[key] !== value,
                    )
                  ) {
                    throw new Error(
                      "staged upload metadata does not match its durable commit",
                    );
                  }
                  const source = (await entry.stream()).take();
                  if (isErr(source)) throw source.error;
                  const hash = createSha256();
                  let size = 0;
                  return Result.ok(
                    source.pipeThrough(
                      new TransformStream<Uint8Array, Uint8Array>({
                        transform(chunk, controller) {
                          size += chunk.length;
                          if (size > info.size) {
                            throw new TransferError({
                              operation: "stream",
                              cause: new Error(
                                "staged upload size exceeded its durable commit",
                              ),
                            });
                          }
                          hash.update(chunk);
                          controller.enqueue(chunk);
                        },
                        flush() {
                          if (
                            size !== info.size ||
                            `SHA-256=${base64urlEncode(hash.digest())}` !==
                              expectedDigest
                          ) {
                            throw new TransferError({
                              operation: "stream",
                              cause: new Error(
                                "staged upload bytes do not match its durable commit",
                              ),
                            });
                          }
                        },
                      }),
                    ),
                  );
                } catch (cause) {
                  return Result.err(
                    new TransferError({ operation: "stream", cause }),
                  );
                }
              })(),
            );
          // Recovery must reject corrupted persisted bytes before making the
          // handler runnable. Drain without collecting, then verify every later
          // read too because the backend can be overwritten after this check.
          const verified = (await openStream()).take();
          if (isErr(verified)) throw verified.error;
          const reader = verified.getReader();
          try {
            while (!(await reader.read()).done) {
              /* verification only */
            }
          } finally {
            await reader.cancel().catch(() => {});
            reader.releaseLock();
          }
          return Result.ok({
            updates: () => (async function* () {})(),
            completed: () => AsyncResult.ok(structuredClone(info)),
            stream: openStream,
            bytes: () =>
              AsyncResult.from(
                (async () => {
                  const source = (await openStream()).take();
                  if (isErr(source)) return Result.err(source.error);
                  const reader = source.getReader();
                  let retainedBytes = 0;
                  try {
                    const bytes = new Uint8Array(info.size);
                    retainedBytes = bytes.length;
                    recordCatalogUpDown(
                      "trellis.transfer.buffered.bytes",
                      retainedBytes,
                      transferLabels.upload.provider,
                    );
                    let offset = 0;
                    while (true) {
                      const next = await reader.read();
                      if (next.done) break;
                      bytes.set(next.value, offset);
                      offset += next.value.length;
                    }
                    return Result.ok(bytes);
                  } catch (cause) {
                    return Result.err(
                      new TransferError({ operation: "bytes", cause }),
                    );
                  } finally {
                    recordCatalogUpDown(
                      "trellis.transfer.buffered.bytes",
                      -retainedBytes,
                      transferLabels.upload.provider,
                    );
                    await reader.cancel().catch(() => {});
                    reader.releaseLock();
                  }
                })(),
              ),
          });
        } catch (cause) {
          return Result.err(
            new TransferError({ operation: "openStagedOperation", cause }),
          );
        }
      })(),
    );
  }

  /** Prepare a logical download without opening its backend byte stream before activation. */
  async initiateDownload(
    args: InitiateDownloadArgs,
  ): Promise<ResultType<ReceiveTransferGrant, TransferError>> {
    try {
      if (args.stream) {
        if (
          !Number.isSafeInteger(args.info.size) ||
          args.info.size < 0 ||
          !/^SHA-256=[A-Za-z0-9_-]{43}$/.test(args.info.digest)
        )
          throw new Error("declared download metadata is invalid");
        const grant: ReceiveTransferGrant = {
          ...this.#grant("receive", args),
          direction: "receive",
          info: structuredClone(args.info),
        };
        const session = await this.#prepare(
          grant,
          { ...args, requiredCapabilities: args.requiredCapabilities ?? [] },
          undefined,
          args.info.key,
          args.info.key,
        );
        session.source = args.stream;
        return Result.ok(grant);
      }
      const handle = this.opts.stores[args.store];
      if (!handle) throw new Error("unknown transfer store");
      const store = (await handle.open()).take();
      if (isErr(store)) throw store.error;
      const entry = (await store.get(args.key)).take();
      if (isErr(entry)) throw entry.error;
      const info = fileInfoFromStoreInfo(entry.info);
      if (!info.digest) throw new Error("download metadata missing digest");
      const grant: ReceiveTransferGrant = {
        ...this.#grant("receive", args),
        direction: "receive",
        info: { ...info, digest: info.digest },
      };
      await this.#prepare(
        grant,
        { ...args, requiredCapabilities: args.requiredCapabilities ?? [] },
        store,
        args.key,
        args.key,
      );
      return Result.ok(grant);
    } catch (cause) {
      return Result.err(
        new TransferError({ operation: "initiateDownload", cause }),
      );
    }
  }

  async #verify(
    session: ProviderSession,
    msg: Msg,
    proofPayload?: Uint8Array,
  ): Promise<void> {
    const wire = session.wire;
    const transport = requireNatsStreamTransport(wire.grant);
    wire.throwIfAborted();
    if (msg.reply !== transport.signalSubject) {
      throw new Error("transfer signal reply mismatch");
    }
    for (const name of [
      "authorization-context",
      "session-key",
      "proof",
      "iat",
      "request-id",
    ]) {
      const values = msg.headers?.values(name);
      if (values?.length !== 1 || !values[0]) {
        throw new Error("ambiguous transfer request proof header");
      }
    }
    const caller = (
      await transferWait(
        verifyLocalAuthorization({
          kind: "transfer",
          cache: this.opts.auth.authorityOwner,
          message: msg,
          permission: session.permission,
          requiredCapabilities: session.requiredCapabilities,
          transferId: wire.grant.transferId,
          providerConnectionId: wire.grant.provider.connectionId,
          consumerConnectionId: wire.grant.consumer.connectionId,
          ...(proofPayload === undefined ? {} : { proofPayload }),
        }),
        wire.abort.signal,
      )
    ).take();
    if (
      isErr(caller) ||
      caller.sessionPublicKey !== wire.grant.consumer.sessionKey ||
      caller.runtimeId !== wire.grant.consumer.connectionId
    )
      throw new Error("invalid transfer caller proof");
    if (caller.authorityDigest !== session.callerGuard.contextDigest) {
      const replacement = await transferWait(
        session.callerGuard
          .prepareReplacement(caller.authorityDigest)
          .then((replacement) => {
            if (wire.abort.signal.aborted) {
              replacement.release();
              wire.throwIfAborted();
            }
            return replacement;
          }),
        wire.abort.signal,
      );
      const lost = session.callerGuard.commitReplacement(replacement);
      replacement.release();
      if (lost) {
        throw new Error("transfer caller authority changed");
      }
    }
    if (session.callerGuard.checkNow()) {
      throw new Error("transfer caller authority lost");
    }
    recordTransferMessage(
      wire.grant.direction,
      "provider",
      msg.headers?.get(transferConstants().controlHeader) ?? "",
      msg.headers,
      msg.data.length,
    );
    wire.refreshDeadline();
    wire.throwIfAborted();
  }

  #signal(session: ProviderSession, value: SignalBody): Promise<void> {
    if (value.type === "error") {
      session.signalLane = session.signalLane.catch(() => {});
    }
    session.signalLane = session.signalLane.then(async () => {
      const signal = {
        ...value,
        format: "trellis.transfer.v1",
        transferId: session.wire.grant.transferId,
      };
      const payload = new TextEncoder().encode(JSON.stringify(signal));
      const subject = requireNatsStreamTransport(
        session.wire.grant,
      ).signalSubject;
      const headers = await session.wire.serverHeaders(
        subject,
        payload,
        "0",
        "signal",
        undefined,
        value.type === "error",
      );
      if (value.type !== "error") session.wire.throwIfAborted();
      this.opts.log?.debug(
        {
          operationId: session.upload?.operationId,
          transferId: session.wire.grant.transferId,
          signalType: value.type,
          bodyBytes: payload.length,
          maxBodyBytes: transferConstants().maxControlBytes,
          headerCount: headers.keys().length,
          headerValueBytes: [...headers].reduce(
            (bytes, [, values]) =>
              bytes +
              values.reduce(
                (n, value) => n + new TextEncoder().encode(value).length,
                0,
              ),
            0,
          ),
        },
        "Transfer publishing signed signal",
      );
      session.wire.lease.nc.publish(subject, payload, { headers });
      recordTransferMessage(
        session.wire.grant.direction,
        "provider",
        "signal",
        headers,
        payload.length,
      );
      if (
        value.type === "error" ||
        value.type === "cancelled" ||
        value.type === "committed"
      )
        session.terminalSent = true;
    });
    return session.signalLane;
  }

  async #control(session: ProviderSession, msg: Msg): Promise<void> {
    const control = transferParseControl(msg.data);
    const C = transferConstants();
    const sequence = msg.headers?.values(C.sequenceHeader);
    const kind = msg.headers?.values(C.controlHeader);
    if (
      sequence?.length !== 1 ||
      sequence[0] !== control.controlSeq ||
      kind?.length !== 1 ||
      kind[0] !== "control" ||
      msg.headers?.values(TRANSFER_PREFIX_HEADER)?.length ||
      msg.headers?.values(C.terminalHeader)?.length
    )
      throw new Error("transfer control descriptor mismatch");
    if (control.transferId !== session.wire.grant.transferId) {
      throw new Error("transfer control session mismatch");
    }
    await this.#verify(
      session,
      msg,
      await transferFrameDigest(
        {
          transferId: session.wire.grant.transferId,
          direction: session.wire.grant.direction,
          sequence: control.controlSeq,
          kind: "control",
        },
        msg.data,
      ),
    );
    const seq = BigInt(control.controlSeq);
    const body = JSON.stringify(control);
    const decision = session.controlTracker.observe(
      seq,
      control.action === "activate",
      body === session.lastControl,
    );
    if (decision === 2) return;
    if (decision === 1) {
      await this.#signal(session, {
        type: "activated",
        controlSeq: control.controlSeq,
        requestId: msg.headers?.get("request-id") ?? "",
        maxFrameBytes: session.maxFrameBytes,
        windowFrames: session.windowFrames,
        windowBytes: session.windowBytes,
      });
      return;
    }
    if (decision !== 0) {
      throw new Error("transfer control sequence gap");
    }
    session.lastControl = body;
    const received = BigInt(control.receivedSeq);
    const consumed = BigInt(control.consumedSeq);
    if (control.action === "activate") {
      if (
        session.active ||
        received !== 0n ||
        consumed !== 0n ||
        control.receiveMaxFrameBytes === undefined
      )
        throw new Error("invalid transfer activation");
      session.maxFrameBytes = Math.min(
        session.maxFrameBytes,
        control.receiveMaxFrameBytes,
        (session.wire.lease.nc.info?.max_payload ?? 0) -
          transferConstants().headerReserve,
      );
      if (session.maxFrameBytes < 1) {
        throw new Error("invalid transfer frame negotiation");
      }
      // An upload's grant is the provider's receive window; a download
      // sends within the smaller of the grant and the consumer's declared one.
      const grant = session.wire.grant;
      const grantTransport = requireNatsStreamTransport(grant);
      const declared =
        control.receiveWindowFrames !== undefined &&
        control.receiveWindowBytes !== undefined
          ? [control.receiveWindowFrames, control.receiveWindowBytes]
          : undefined;
      if ((grant.direction === "send") !== (declared === undefined)) {
        throw new Error(
          grant.direction === "send"
            ? "upload activation must not declare a receive window"
            : "download activation must declare its receive window",
        );
      }
      const windowFrames = Math.min(
        grantTransport.windowFrames,
        declared?.[0] ?? grantTransport.windowFrames,
      );
      const windowBytes = Math.min(
        grantTransport.windowBytes,
        declared?.[1] ?? grantTransport.windowBytes,
      );
      session.maxFrameBytes = Math.min(session.maxFrameBytes, windowBytes);
      session.windowFrames = windowFrames;
      session.windowBytes = windowBytes;
      session.active = true;
      if (grant.direction === "send") this.#startUpload(session);
      else {
        session.window = new SenderWindow({
          maxFrameBytes: session.maxFrameBytes,
          windowFrames,
          windowBytes,
        });
      }
      await this.#signal(session, {
        type: "activated",
        controlSeq: control.controlSeq,
        requestId: msg.headers?.get("request-id") ?? "",
        maxFrameBytes: session.maxFrameBytes,
        windowFrames,
        windowBytes,
      });
      if (session.wire.grant.direction === "receive") {
        session.download = this.#download(session);
        session.wire.run(session.download);
      }
    } else if (control.action === "cancel") {
      if (session.committed) return;
      // Entering the durable barrier is the point after which wire cancellation
      // cannot promise an uncommitted outcome. Let its actual result win.
      if (session.barrier) {
        await session.barrier.catch(() => {});
        return;
      }
      session.cancelling = true;
      await this.#signal(session, { type: "cancelled" });
      session.wire.fail(new Error("transfer cancelled"));
    } else if (control.action === "credit" || control.action === "end-ack") {
      const consumedBytes = transferParseCounter(control.consumedBytes);
      if (
        !session.active ||
        !session.window ||
        session.window.applyCredit(received, consumed, consumedBytes)
      )
        throw new Error("invalid transfer cumulative credit");
      session.consumedBytes = Number(consumedBytes);
      recordCatalogCounter(
        "trellis.transfer.credit.controls",
        1,
        transferLabels.download.provider,
      );
      if (control.action === "end-ack") {
        if (
          !session.completing ||
          session.window.validateComplete(session.window.highestSent)
        )
          throw new Error("incomplete transfer end acknowledgement");
        await this.#settle(session);
      }
    }
  }

  #startUpload(session: ProviderSession): void {
    const args = session.upload;
    if (!args) throw new Error("upload session not installed");
    session.credit = new TransferCredit(
      session.wire,
      session.windowFrames,
      session.windowBytes,
      (received, consumed) =>
        this.#signal(session, {
          type: "credit",
          receivedSeq: received.toString(),
          consumedSeq: consumed.toString(),
          consumedBytes: String(session.consumedBytes),
        }),
    );
    const submitProgress = () => {
      if (
        session.progressTask ||
        !session.progressPending ||
        session.wire.abort.signal.aborted
      )
        return;
      session.progressTask = (async () => {
        while (session.progressPending && !session.wire.abort.signal.aborted) {
          session.progressPending = false;
          const progress = session.progress;
          this.opts.log?.debug(
            {
              operationId: args.operationId,
              transferId: session.wire.grant.transferId,
              consumedSeq: session.consumed.toString(),
              consumedBytes: session.consumedBytes,
              submittedBytes: progress.transferredBytes,
              hasProgressCallback: args.onProgress !== undefined,
            },
            "Transfer submitting backend-consumed progress",
          );
          await transferWait(
            Promise.resolve(args.onProgress?.(progress)),
            session.wire.abort.signal,
          );
          this.opts.log?.debug(
            {
              operationId: args.operationId,
              transferId: session.wire.grant.transferId,
              submittedBytes: progress.transferredBytes,
            },
            "Transfer progress callback returned",
          );
        }
      })().finally(() => {
        session.progressTask = undefined;
        submitProgress();
      });
      session.wire.run(session.progressTask);
    };
    const grantTransport = requireNatsStreamTransport(session.wire.grant);
    session.ingress = new TransferIngress(
      session.maxFrameBytes,
      grantTransport.windowFrames,
      grantTransport.windowBytes,
      (seq, bytes) => {
        const previousBytes = session.consumedBytes;
        session.consumed = seq;
        session.consumedBytes += bytes;
        if (
          Math.floor(previousBytes / (1024 * 1024)) !==
          Math.floor(session.consumedBytes / (1024 * 1024))
        ) {
          this.opts.log?.debug(
            {
              operationId: args.operationId,
              transferId: session.wire.grant.transferId,
              consumedSeq: seq.toString(),
              consumedBytes: session.consumedBytes,
              progressPending: session.progressPending,
              progressTaskActive: session.progressTask !== undefined,
            },
            "Transfer backend consumed upload frames",
          );
        }
        session.progress = {
          chunkIndex: Number(seq - 1n),
          chunkBytes: bytes,
          transferredBytes: session.consumedBytes,
        };
        session.credit!.note(session.received, seq, session.consumedBytes);
        if (session.completing && session.consumed === session.received) {
          session.drained?.resolve();
        }
        // Observation submission never blocks storage consumption or network credit.
        session.progressPending = true;
        submitProgress();
      },
    );
    if (args.stream) {
      session.ingressReady?.resolve(session.ingress);
      return;
    }
    const store = session.store;
    if (!store) throw new Error("staged upload store missing");
    session.backend = (async () => {
      const result = (
        await store.put(session.storageKey, session.ingress!)
      ).take();
      if (isErr(result)) {
        this.opts.log?.debug(
          {
            operationId: args.operationId,
            transferId: session.wire.grant.transferId,
            consumedBytes: session.consumedBytes,
            err: result.error,
          },
          "Transfer backend upload failed",
        );
        throw result.error;
      }
    })();
    session.wire.run(session.backend);
  }

  async #uploadData(
    session: ProviderSession,
    msg: Msg,
    handoff: () => void,
  ): Promise<void> {
    if (!session.active || !session.ingress || session.completing) {
      throw new Error("upload DATA outside active session");
    }
    const C = transferConstants();
    const rawSeq = msg.headers?.values(C.sequenceHeader);
    const rawControl = msg.headers?.values(C.controlHeader);
    if (
      !rawSeq ||
      rawSeq.length !== 1 ||
      !rawControl ||
      rawControl.length !== 1 ||
      msg.headers?.values(C.terminalHeader)?.length
    )
      throw new Error("invalid transfer frame headers");
    const seq = BigInt(transferParseCounter(rawSeq[0]));
    const control = rawControl?.[0] ?? "";
    if (control !== "data" && control !== "complete") {
      throw new Error("invalid upload frame kind");
    }
    const prefixes = msg.headers?.values(TRANSFER_PREFIX_HEADER);
    let proofBody: Uint8Array = msg.data;
    const candidate = control === "data" ? session.hash.copy() : undefined;
    if (candidate) {
      candidate.update(msg.data);
      proofBody = transferDataPrefix(
        session.bytes,
        msg.data.length,
        candidate.snapshot(),
      );
      if (prefixes?.length !== 1 || prefixes[0] !== base64urlEncode(proofBody))
        throw new Error("upload DATA prefix mismatch");
    } else if (prefixes?.length) throw new Error("unexpected transfer prefix");
    await this.#verify(
      session,
      msg,
      await transferFrameDigest(
        {
          transferId: session.wire.grant.transferId,
          direction: "send",
          sequence: seq.toString(),
          kind: control,
        },
        proofBody,
      ),
    );
    if (control === "complete") {
      const complete = transferParseComplete(msg.data);
      const digest = `SHA-256=${base64urlEncode(session.hash.digest())}`;
      if (
        complete.transferId !== session.wire.grant.transferId ||
        BigInt(complete.finalSeq) !== session.received ||
        seq !== session.received ||
        complete.size !== session.bytes ||
        complete.digest !== digest
      )
        throw new Error("upload completion mismatch");
      session.completing = true;
      if (session.upload?.stream) {
        // Wait until the handler consumed every frame, record the delivery,
        // and only then end the handler's stream and confirm the caller.
        if (session.consumed !== session.received) {
          await transferWait(
            session.drained!.promise,
            session.wire.abort.signal,
          );
        }
        session.wire.throwIfAborted();
        await session.credit!.flush();
        const grant = session.wire.grant;
        const info: FileInfo & { digest: string } = {
          key: session.logicalKey,
          size: session.bytes,
          updatedAt: new Date().toISOString(),
          digest,
          ...(grant.direction === "send" && grant.contentType
            ? { contentType: grant.contentType }
            : {}),
          metadata:
            (grant.direction === "send" ? grant.metadata : undefined) ?? {},
        };
        if (session.cancelling) {
          throw new Error("transfer cancelled before commit");
        }
        session.barrier = (async () => {
          await session.upload?.commit?.(
            { info, storageKey: session.storageKey },
            session.progress,
          );
          await session.upload?.onComplete?.(info);
          session.committed = true;
          await session.upload?.onStreamed?.(info);
        })();
        await session.barrier;
        session.ingress.close(session.received);
        await this.#signal(session, {
          type: "committed",
          finalSeq: session.received.toString(),
          info,
        });
        await this.#settle(session);
        return;
      }
      const store = session.store;
      if (!store) throw new Error("staged upload store missing");
      session.ingress.close(session.received);
      await transferWait(session.backend!, session.wire.abort.signal);
      session.wire.throwIfAborted();
      const entry = (await store.get(session.storageKey)).take();
      if (isErr(entry)) throw entry.error;
      const info = fileInfoFromStoreInfo(entry.info);
      if (
        info.key !== session.storageKey ||
        info.size !== session.bytes ||
        info.digest?.replace(/=+$/, "") !== digest.replace(/=+$/, "")
      )
        throw new Error("upload stored metadata mismatch");
      await session.credit!.flush();
      const stored: StoredTransfer = {
        transferId: session.wire.grant.transferId,
        sessionKey: session.wire.grant.consumer.sessionKey,
        store,
        entry,
        storageKey: session.storageKey,
        info: { ...info, key: session.logicalKey, digest },
      };
      session.wire.throwIfAborted();
      if (session.cancelling) {
        throw new Error("transfer cancelled before commit");
      }
      session.barrier = (async () => {
        await session.upload?.commit?.(stored, session.progress);
        await session.upload?.onComplete?.(stored.info);
        // Once the required durable transition succeeds, cancellation cannot
        // delete its staged object, even if the carrier dies before signalling.
        session.committed = true;
        await session.upload?.onStored?.(stored);
      })();
      await session.barrier;
      await this.#signal(session, {
        type: "committed",
        finalSeq: session.received.toString(),
        info: { ...info, key: session.logicalKey, digest },
      });
      await this.#settle(session);
      return;
    }
    if (!candidate || seq !== session.received + 1n) {
      throw new Error("upload DATA sequence gap");
    }
    session.bytes += msg.data.length;
    const grant = session.wire.grant;
    if (
      !Number.isSafeInteger(session.bytes) ||
      (grant.direction === "send" &&
        grant.maxBytes !== undefined &&
        session.bytes > grant.maxBytes)
    )
      throw new Error("upload maximum bytes exceeded");
    session.received = seq;
    session.hash = candidate;
    handoff();
    session.ingress.push(seq, msg.data);
  }

  async #download(session: ProviderSession): Promise<void> {
    const grant = session.wire.grant;
    if (grant.direction !== "receive" || !session.window) {
      throw new Error("invalid download session");
    }
    const window = session.window;
    let stream: ReadableStream<Uint8Array>;
    if (session.source) {
      const provided = session.source;
      if (provided instanceof ReadableStream) {
        stream = provided;
      } else {
        const iterator = provided[Symbol.asyncIterator]();
        stream = new ReadableStream<Uint8Array>(
          {
            async pull(controller) {
              const next = await iterator.next();
              if (next.done) controller.close();
              else controller.enqueue(next.value);
            },
            async cancel(reason) {
              await iterator.return?.(reason);
            },
          },
          { highWaterMark: 0 },
        );
      }
    } else {
      const store = session.store;
      if (!store) throw new Error("download store missing");
      const entry = (await store.get(session.storageKey)).take();
      if (isErr(entry)) throw entry.error;
      const info = fileInfoFromStoreInfo(entry.info);
      if (
        info.size !== grant.info.size ||
        info.digest !== grant.info.digest ||
        info.key !== grant.info.key
      )
        throw new Error("download source metadata changed");
      const opened = (await entry.stream()).take();
      if (isErr(opened)) throw opened.error;
      stream = opened;
    }
    const reader = stream.getReader();
    session.reader = reader;
    try {
      // The session owns store-reader teardown; the framer only borrows its bytes.
      const source = (async function* () {
        while (true) {
          const next = await reader.read();
          if (next.done) return;
          yield next.value;
        }
      })();
      for await (const frame of frames(
        source,
        session.maxFrameBytes,
        session.wire.abort.signal,
        session.source ? "download" : "store",
      )) {
        // Keep the negotiated window intact if Live starts mid-download.
        // Pace new sends using only authenticated consumption.
        while (
          window.validateFrameSlot(frame.length) === "window_full" ||
          (session.bytes - session.consumedBytes >=
            transferConstants().creditByteStep &&
            (this.opts.live.consumerCount() || this.opts.live.providerCount()))
        ) {
          const started = performance.now();
          try {
            await transferWait(window.waitCredit(), session.wire.abort.signal);
          } finally {
            recordCatalogDuration(
              "trellis.transfer.wait.duration",
              performance.now() - started,
              {
                "trellis.direction": "download",
                "trellis.phase": "credit",
                "trellis.side": "provider",
              },
            );
          }
        }
        const seq = window.nextFrameSeq();
        if (seq === undefined || window.validateFrameSlot(frame.length)) {
          throw new Error("download frame accounting failed");
        }
        session.hash.update(frame);
        const headers = await session.wire.serverHeaders(
          requireNatsStreamTransport(grant).dataSubject,
          transferDataPrefix(
            session.bytes,
            frame.length,
            session.hash.snapshot(),
          ),
          seq.toString(),
          "data",
        );
        session.wire.throwIfAborted();
        session.wire.lease.nc.publish(
          requireNatsStreamTransport(grant).dataSubject,
          frame,
          {
            headers,
          },
        );
        recordTransferMessage(
          "receive",
          "provider",
          "data",
          headers,
          frame.length,
        );
        if (window.commitFrame(seq, frame.length)) {
          throw new Error("download frame handoff failed");
        }
        session.bytes += frame.length;
        if (session.bytes > grant.info.size) {
          throw new Error("download source size exceeded");
        }
      }
      const digest = `SHA-256=${base64urlEncode(session.hash.digest())}`;
      if (
        session.bytes !== grant.info.size ||
        digest.replace(/=+$/, "") !== grant.info.digest.replace(/=+$/, "")
      )
        throw new Error("download source digest mismatch");
      const payload = new Uint8Array();
      const dataSubject = requireNatsStreamTransport(grant).dataSubject;
      const headers = await session.wire.serverHeaders(
        dataSubject,
        payload,
        window.highestSent.toString(),
        "eof",
        {
          finalSeq: window.highestSent.toString(),
          size: session.bytes,
          digest,
        },
      );
      session.completing = true;
      session.wire.throwIfAborted();
      session.wire.lease.nc.publish(dataSubject, payload, { headers });
      recordTransferMessage("receive", "provider", "eof", headers, 0);
    } finally {
      // The source's cancel is application code. Give it a moment to finish
      // cooperatively, but never let one that does not settle hold the
      // session's settlement, and with it provider shutdown.
      let timer: ReturnType<typeof setTimeout> | undefined;
      await Promise.race([
        reader.cancel().catch(() => {}),
        new Promise<void>((resolve) => {
          timer = setTimeout(resolve, SOURCE_CANCEL_GRACE_MS);
        }),
      ]);
      clearTimeout(timer);
      reader.releaseLock();
      session.reader = undefined;
    }
  }

  async #settle(session: ProviderSession): Promise<void> {
    if (!this.#sessions.delete(session.wire.grant.transferId)) return;
    const log = this.opts.log?.child({
      operationId: session.upload?.operationId,
      transferId: session.wire.grant.transferId,
      providerConnectionId: this.opts.connectionId,
      physicalClientId: session.wire.lease.nc.info?.client_id,
    });
    log?.debug(
      {
        committed: session.committed,
        completing: session.completing,
        consumedBytes: session.consumedBytes,
      },
      "Transfer settlement started",
    );
    try {
      session.credit?.close();
      await session.barrier?.catch(() => {});
      log?.debug("Transfer commit barrier joined");
      await session.download?.catch(() => {});
      if (session.wire.abort.signal.aborted && !session.terminalSent) {
        await this.#signal(session, { type: "error", code: "closed" }).catch(
          () => {},
        );
      }
      if (!session.committed && session.wire.grant.direction === "send") {
        const error =
          session.wire.abort.signal.reason instanceof TransferError
            ? session.wire.abort.signal.reason
            : new TransferError({
                operation: "transfer",
                cause: session.wire.abort.signal.reason,
              });
        session.ingress?.fail(error);
        await session.backend?.catch(() => {});
        log?.debug("Transfer upload backend joined");
        // A lost CAS response is not evidence that the durable write failed.
        // Unknown authoritative state retains this attempt for reconciliation.
        const committed =
          session.upload?.reconcileCommit && !session.upload.stream
            ? await session.upload
                .reconcileCommit(
                  session.storageKey,
                  session.wire.grant.transferId,
                )
                .catch(() => undefined)
            : false;
        if (committed === true) session.committed = true;
        if (committed === false && session.completing && session.store) {
          await session.store.delete(session.storageKey);
        }
        await session.upload?.onError?.(error);
        log?.debug("Transfer upload error callback returned");
      }
    } finally {
      recordCatalogDuration(
        "trellis.transfer.duration",
        performance.now() - session.startedAt,
        {
          "trellis.direction":
            session.wire.grant.direction === "send" ? "upload" : "download",
          "trellis.side": "provider",
          "trellis.outcome":
            session.committed ||
            (session.wire.grant.direction === "receive" &&
              session.completing &&
              !session.wire.abort.signal.aborted)
              ? "ok"
              : "error",
        },
      );
      session.wire.finish();
      log?.debug("Transfer guards and pinned generation released");
      session.settled.resolve();
      void session.wire.join().then(() => {
        this.#owned.delete(session);
        log?.debug("Transfer owned tasks joined");
      });
    }
  }

  /** Stop intake, abort backend streams and join every owned session task. */
  async stop(): Promise<void> {
    const sessions = [...this.#owned];
    for (const session of sessions) {
      session.wire.fail(new Error("transfer provider stopped"));
    }
    await Promise.all(
      sessions.map(async (session) => {
        await session.settlement;
        await session.wire.join();
      }),
    );
  }
}
