import type { LiveSessionManager } from "./live/manager.ts";
import {
  AsyncResult,
  isErr,
  Result,
  type Result as ResultType,
} from "@oatscenter/result";
import Type, { type Static } from "typebox";
import { Value } from "typebox/value";
import { type Msg, NoRespondersError } from "@nats-io/nats-core";
import { transferDataPrefix } from "./auth/message_digests.ts";
import { base64urlEncode } from "./auth/utils.ts";
import type { TrellisAuth } from "./session.ts";
import { TransferError } from "./errors/TransferError.ts";
import { TransportError } from "./errors/TransportError.ts";
import type { TrellisTransportProvider } from "./transport/generations.ts";
import { processReceiveBudget } from "./data_plane/budget.ts";
import { SenderWindow } from "./data_plane/flow.ts";
import {
  recordTransferMessage,
  TransferCredit,
  TransferSession,
  transferWait,
} from "./transfer/session.ts";
import { createSha256 } from "./sha256.ts";
import { TransferIngress } from "./service/runtime/transfer/queue.ts";
import {
  transferConstants,
  type TransferControlWire as TransferControl,
  transferParseCounter,
  transferParseGrant,
  transferParseSignal,
  transferParseTerminal,
} from "./auth/protocol_wasm.ts";
import {
  recordCatalogCounter,
  recordCatalogDuration,
} from "./telemetry/mod.ts";
import { recordCatalogUpDown, transferLabels } from "./telemetry/metrics.ts";
import {
  frames,
  transferLimits,
  type TransferBody,
} from "./transfer/frames.ts";

/** Failures a transfer handle operation can report. */
export type TransferOperationError = TransferError | TransportError;

/** Logical file metadata; no physical storage identifiers are exposed. */
export const FileInfoSchema = Type.Object({
  key: Type.String({ minLength: 1 }),
  size: Type.Integer({ minimum: 0 }),
  updatedAt: Type.String({ minLength: 1 }),
  digest: Type.Optional(Type.String({ minLength: 1 })),
  contentType: Type.Optional(Type.String({ minLength: 1 })),
  metadata: Type.Record(Type.String({ minLength: 1 }), Type.String()),
});
/** Logical metadata returned after storage completion. */
export type FileInfo = Static<typeof FileInfoSchema>;
/** Prepared caller-to-provider stream. */
export type SendTransferGrant =
  import("./auth/protocol_wasm.ts").TransferSendGrantWire;
/** Prepared provider-to-caller stream. */
export type ReceiveTransferGrant =
  import("./auth/protocol_wasm.ts").TransferReceiveGrantWire;
/** Runtime-owned prepared transfer session. */
export type TransferGrant = import("./auth/protocol_wasm.ts").TransferGrantWire;
/** NATS framed-stream transport coordinates carried inside a transfer grant. */
export type TransferNatsStreamTransport =
  import("./auth/protocol_wasm.ts").TransferNatsStreamTransportWire;
/** Tagged transport mechanism carrying bytes and session coordination for a transfer grant. */
export type TransferTransport =
  import("./auth/protocol_wasm.ts").TransferTransportWire;

function requireNatsStreamTransport(
  grant: TransferGrant,
): TransferNatsStreamTransport {
  if (grant.transport.kind !== "nats-stream") {
    throw new Error("unsupported transfer transport");
  }
  return grant.transport;
}

/**
 * Decode an untrusted transfer grant with the shared Rust/WASM wire validator.
 * This validates its shape and bounds; the transfer handle still authenticates
 * the provider and checks session authority before acquiring transport.
 */
export function decodeTransferGrant(
  value: unknown,
): ResultType<TransferGrant, TransferError> {
  try {
    return Result.ok(
      transferParseGrant(new TextEncoder().encode(JSON.stringify(value))),
    );
  } catch (cause) {
    return Result.err(new TransferError({ operation: "decodeGrant", cause }));
  }
}

export type { TransferBody } from "./transfer/frames.ts";

class ClientSession {
  readonly activated = Promise.withResolvers<number>();
  readonly committed = Promise.withResolvers<FileInfo>();
  readonly terminal = Promise.withResolvers<void>();
  window: SenderWindow | undefined;
  consumedBytes = 0;
  readonly live: LiveSessionManager;
  ingress: TransferIngress | undefined;
  #controlSeq = 0n;
  #controlLane = Promise.resolve();
  #lane = Promise.resolve();
  #pending = 0;
  #active = false;
  #cancelled = false;
  #activationRequestId: string | undefined;
  #offeredMaxFrameBytes = 0;
  /** Largest window activation may confirm: the grant, or what we admitted. */
  #limitFrames = 0;
  #limitBytes = 0;
  /** Effective outstanding frames and bytes confirmed by activation. */
  windowFrames = 0;
  windowBytes = 0;
  #receiveWindow: [number, number] | undefined;

  readonly limits: ReturnType<typeof transferLimits>;
  readonly session: TransferSession;
  readonly activationDeadlineMs: number;
  readonly timeoutMs: number;

  constructor(
    session: TransferSession,
    live: LiveSessionManager,
    activationDeadlineMs: number,
    timeoutMs: number,
  ) {
    this.session = session;
    this.live = live;
    this.activationDeadlineMs = activationDeadlineMs;
    this.timeoutMs = timeoutMs;
    const transport = requireNatsStreamTransport(session.grant);
    this.limits = transferLimits(
      live,
      transport.maxFrameBytes,
      transport.windowBytes,
    );
    // Reject only through owned cancellation races; no unobserved rejected gates.
    session.subscriptions.push(
      session.lease.nc.subscribe(transport.signalSubject, {
        callback: (error, msg) => {
          if (error) {
            session.fail(error);
            return;
          }
          if (
            ++this.#pending > transport.windowFrames ||
            msg.data.length > transferConstants().maxControlBytes
          ) {
            session.fail(new Error("transfer signal flood"));
            return;
          }
          this.#lane = this.#lane
            .then(() => this.#signal(msg))
            .finally(() => this.#pending--);
          session.run(this.#lane);
        },
      }),
    );
  }

  async #signal(msg: Msg): Promise<void> {
    const transport = requireNatsStreamTransport(this.session.grant);
    // Match nats-core's noMux request classifier: only an empty 503 is
    // broker unavailability, never an unsigned Transfer business message.
    if (msg.data.length === 0 && msg.headers?.code === 503) {
      throw new TransportError({
        code: "trellis.request.unavailable",
        message: "Trellis could not reach the transfer provider.",
        hint: "Check that the transfer provider is reachable, then try again.",
        cause: new NoRespondersError(transport.controlSubject),
      });
    }
    let signal: ReturnType<typeof transferParseSignal>;
    try {
      signal = transferParseSignal(msg.data);
    } catch (error) {
      console.warn("Transfer rejected signal body", {
        transferId: this.session.grant.transferId,
        bodyBytes: msg.data.length,
        maxBodyBytes: transferConstants().maxControlBytes,
        statusCode: msg.headers?.code ?? 0,
        headerCount: msg.headers?.keys().length ?? 0,
        headerValueBytes: msg.headers
          ? [...msg.headers].reduce(
              (bytes, [, values]) =>
                bytes +
                values.reduce(
                  (n, value) => n + new TextEncoder().encode(value).length,
                  0,
                ),
              0,
            )
          : 0,
      });
      throw error;
    }
    if (signal.transferId !== this.session.grant.transferId) {
      throw new Error("transfer signal session mismatch");
    }
    await this.session.verifyProvider(msg, "0", "signal");
    switch (signal.type) {
      case "activated": {
        if (this.#active) throw new Error("duplicate transfer activation");
        if (
          signal.controlSeq !== "1" ||
          signal.requestId !== this.#activationRequestId ||
          signal.maxFrameBytes > transport.maxFrameBytes ||
          signal.maxFrameBytes > this.#offeredMaxFrameBytes ||
          signal.windowFrames > this.#limitFrames ||
          signal.windowBytes > this.#limitBytes
        ) {
          throw new Error("invalid negotiated frame size");
        }
        this.windowFrames = signal.windowFrames;
        this.windowBytes = signal.windowBytes;
        this.#active = true;
        this.activated.resolve(signal.maxFrameBytes);
        break;
      }
      case "credit": {
        if (!this.#active || !this.window) {
          throw new Error("unexpected transfer credit");
        }
        const consumedBytes = transferParseCounter(signal.consumedBytes);
        if (
          this.window.applyCredit(
            BigInt(signal.receivedSeq),
            BigInt(signal.consumedSeq),
            consumedBytes,
          )
        )
          throw new Error("invalid transfer credit");
        this.consumedBytes = Number(consumedBytes);
        recordCatalogCounter(
          "trellis.transfer.credit.controls",
          1,
          transferLabels.upload.client,
        );
        break;
      }
      case "committed":
        if (
          !this.#active ||
          !this.window ||
          !Value.Check(FileInfoSchema, signal.info)
        )
          throw new Error("invalid transfer commit");
        if (this.window.validateComplete(BigInt(signal.finalSeq))) {
          throw new Error("incomplete transfer commit");
        }
        this.committed.resolve(signal.info);
        break;
      case "cancelled":
        this.#cancelled = true;
        this.terminal.resolve();
        this.session.fail(new Error("transfer cancelled"));
        break;
      case "error":
        throw new Error(`transfer failed: ${signal.code}`);
    }
  }

  control(
    action: TransferControl["action"],
    receivedSeq = 0n,
    consumedSeq = 0n,
    receiveMaxFrameBytes?: number,
    consumedBytes = 0,
    receiveWindow?: [number, number],
  ): Promise<void> {
    this.#controlLane = this.#controlLane.then(async () => {
      const session = this.session;
      const transport = requireNatsStreamTransport(session.grant);
      const payload = new TextEncoder().encode(
        JSON.stringify({
          format: "trellis.transfer.v1",
          type: "control",
          action,
          transferId: session.grant.transferId,
          controlSeq: (++this.#controlSeq).toString(),
          receivedSeq: receivedSeq.toString(),
          consumedSeq: consumedSeq.toString(),
          ...(action === "activate"
            ? {
                receiveMaxFrameBytes,
                ...(receiveWindow
                  ? {
                      receiveWindowFrames: receiveWindow[0],
                      receiveWindowBytes: receiveWindow[1],
                    }
                  : {}),
              }
            : { consumedBytes: String(consumedBytes) }),
          ...(action === "end-ack" ? { finalSeq: consumedSeq.toString() } : {}),
        }),
      );
      const headers = await session.requestHeaders(
        transport.controlSubject,
        payload,
        this.#controlSeq,
        "control",
      );
      if (action === "activate") {
        this.#activationRequestId = headers.get("request-id");
      }
      session.throwIfAborted();
      session.lease.nc.publish(transport.controlSubject, payload, {
        headers,
        reply: transport.signalSubject,
      });
      recordTransferMessage(
        session.grant.direction,
        "client",
        "control",
        headers,
        payload.length,
      );
      if (action === "end-ack") {
        try {
          await transferWait(session.lease.nc.flush(), session.abort.signal);
        } catch (cause) {
          throw new TransportError({
            code: "trellis.request.unavailable",
            message:
              "Trellis could not deliver the transfer completion acknowledgement.",
            hint: "Check that the transfer provider is reachable, then try again.",
            cause,
          });
        }
      }
    });
    return this.#controlLane;
  }

  /** Largest raw DATA frame both this connection and the grant can carry. */
  #maxFrameBytes(): number {
    const maxFrameBytes = Math.min(
      this.limits.maxFrameBytes,
      (this.session.lease.nc.info?.max_payload ?? 0) -
        transferConstants().headerReserve,
    );
    if (maxFrameBytes < 1) {
      throw new Error("NATS payload limit cannot carry transfer frames");
    }
    return maxFrameBytes;
  }

  /**
   * Admit and fix a receiving consumer's window `[frames, bytes]` before its
   * data subscription exists; activation declares it to the provider, which
   * sends within the smaller of it and the grant. Released when the session
   * ends, on every path.
   */
  admitReceiveWindow(): [number, number] {
    if (this.#receiveWindow) return this.#receiveWindow;
    const session = this.session;
    const transport = requireNatsStreamTransport(session.grant);
    const budget = processReceiveBudget();
    const offered = budget.offer(this.#maxFrameBytes());
    if (!offered) throw new Error("transfer receive capacity exhausted");
    const window: [number, number] = [
      Math.min(offered[0], transport.windowFrames),
      Math.min(offered[1], this.limits.windowBytes),
    ];
    const release = budget.reserve(window[1]);
    if (!release) throw new Error("transfer receive capacity exhausted");
    session.abort.signal.addEventListener("abort", release, { once: true });
    this.#receiveWindow = window;
    return window;
  }

  async activate(): Promise<number> {
    const session = this.session;
    const transport = requireNatsStreamTransport(session.grant);
    const timer = setTimeout(
      () =>
        session.fail(
          new TransportError({
            code: "trellis.request.unavailable",
            message: "Transfer activation timed out.",
            hint: "Check that the transfer provider is responding, then try again.",
          }),
        ),
      Math.max(0, this.activationDeadlineMs - Date.now()),
    );
    try {
      await session.retainLocal();
      const maxFrameBytes = this.#maxFrameBytes();
      this.#offeredMaxFrameBytes = maxFrameBytes;
      const receiveWindow =
        session.grant.direction === "receive"
          ? this.admitReceiveWindow()
          : undefined;
      [this.#limitFrames, this.#limitBytes] = receiveWindow ?? [
        transport.windowFrames,
        transport.windowBytes,
      ];
      await transferWait(session.lease.nc.flush(), session.abort.signal);
      await transferWait(
        this.control("activate", 0n, 0n, maxFrameBytes, 0, receiveWindow),
        session.abort.signal,
      );
      return await transferWait(this.activated.promise, session.abort.signal);
    } finally {
      clearTimeout(timer);
    }
  }

  async cancel(): Promise<void> {
    const timer = setTimeout(
      () =>
        this.session.fail(
          new TransportError({
            code: "trellis.request.unavailable",
            message:
              "Transfer cancellation timed out; remote cleanup is unconfirmed.",
            hint: "Local ownership has been released. Reconcile the upload Operation before retrying.",
          }),
        ),
      this.timeoutMs,
    );
    try {
      if (!this.session.abort.signal.aborted) {
        await transferWait(this.control("cancel"), this.session.abort.signal);
        await transferWait(this.terminal.promise, this.session.abort.signal);
      }
    } catch (cause) {
      if (!this.#cancelled) throw cause;
    } finally {
      clearTimeout(timer);
    }
  }
}

abstract class BaseTransferHandle {
  readonly #live: LiveSessionManager;
  readonly transport: TrellisTransportProvider;
  readonly auth: TrellisAuth;
  readonly timeoutMs: number;

  protected constructor(
    transport: TrellisTransportProvider,
    auth: TrellisAuth,
    timeoutMs: number,
    live: LiveSessionManager,
  ) {
    this.#live = live;
    this.transport = transport;
    this.auth = auth;
    this.timeoutMs = timeoutMs;
  }
  protected async open(grant: TransferGrant): Promise<ClientSession> {
    transferParseGrant(new TextEncoder().encode(JSON.stringify(grant)));
    if (
      grant.consumer.sessionKey !== this.auth.sessionKey ||
      Date.now() >= Date.parse(grant.expiresAt)
    )
      throw new Error("invalid or expired transfer grant");
    const activationDeadlineMs = Math.min(
      Date.now() + this.timeoutMs,
      Date.parse(grant.expiresAt),
    );
    const transport = requireNatsStreamTransport(grant);
    const lease = await this.transport.acquireFor(
      {
        publish:
          grant.direction === "send"
            ? [transport.controlSubject, transport.dataSubject]
            : [transport.controlSubject],
        subscribe:
          grant.direction === "send"
            ? [transport.signalSubject]
            : [transport.signalSubject, transport.dataSubject],
      },
      {
        deadlineMs: activationDeadlineMs,
      },
    );
    return new ClientSession(
      new TransferSession(grant, lease, this.auth, false),
      this.#live,
      activationDeadlineMs,
      this.timeoutMs,
    );
  }
}

/** Caller-owned upload helper. Success means backend and required Operation commit. */
export class SendTransferHandle extends BaseTransferHandle {
  readonly grant: SendTransferGrant;

  constructor(
    transport: TrellisTransportProvider,
    auth: TrellisAuth,
    timeoutMs: number,
    grant: SendTransferGrant,
    live: LiveSessionManager,
  ) {
    super(transport, auth, timeoutMs, live);
    this.grant = grant;
  }

  /** Send a bounded one-way byte stream and wait for verified durable commitment. */
  send(body: TransferBody): AsyncResult<FileInfo, TransferOperationError> {
    return AsyncResult.from(
      (async (): Promise<ResultType<FileInfo, TransferOperationError>> => {
        const started = performance.now();
        let client: ClientSession | undefined;
        try {
          client = await this.open(this.grant);
          const session = client.session;
          const transport = requireNatsStreamTransport(this.grant);
          const maxFrameBytes = await client.activate();
          const window = (client.window = new SenderWindow({
            maxFrameBytes,
            windowFrames: client.windowFrames,
            windowBytes: Math.min(
              client.windowBytes,
              client.limits.windowBytes,
            ),
          }));
          const hasher = createSha256();
          let size = 0;
          for await (const frame of frames(
            body,
            maxFrameBytes,
            session.abort.signal,
            "upload",
          )) {
            size += frame.length;
            if (
              !Number.isSafeInteger(size) ||
              (this.grant.maxBytes !== undefined && size > this.grant.maxBytes)
            )
              throw new Error("transfer maximum size exceeded");
            // A Live observation can start after activation. Let bulk traffic
            // drain to one credit step before handing off the next frame.
            while (
              window.validateFrameSlot(frame.length) === "window_full" ||
              (size - frame.length - client.consumedBytes >=
                transferConstants().creditByteStep &&
                (client.live.consumerCount() || client.live.providerCount()))
            ) {
              const started = performance.now();
              try {
                await transferWait(window.waitCredit(), session.abort.signal);
              } finally {
                recordCatalogDuration(
                  "trellis.transfer.wait.duration",
                  performance.now() - started,
                  {
                    "trellis.direction": "upload",
                    "trellis.phase": "credit",
                    "trellis.side": "client",
                  },
                );
              }
            }
            if (window.validateFrameSlot(frame.length)) {
              throw new Error("transfer frame exceeds limits");
            }
            const seq = window.nextFrameSeq();
            if (seq === undefined) {
              throw new Error("transfer sequence exhausted");
            }
            hasher.update(frame);
            const headers = await session.requestHeaders(
              transport.dataSubject,
              transferDataPrefix(
                size - frame.length,
                frame.length,
                hasher.snapshot(),
              ),
              seq,
            );
            session.throwIfAborted();
            session.lease.nc.publish(transport.dataSubject, frame, {
              headers,
              reply: transport.signalSubject,
            });
            if (window.commitFrame(seq, frame.length)) {
              throw new Error("transfer frame accounting failed");
            }
            recordTransferMessage(
              "send",
              "client",
              "data",
              headers,
              frame.length,
            );
          }
          const digest = `SHA-256=${base64urlEncode(hasher.digest())}`;
          const completion = new TextEncoder().encode(
            JSON.stringify({
              format: "trellis.transfer.v1",
              type: "complete",
              transferId: this.grant.transferId,
              finalSeq: window.highestSent.toString(),
              size,
              digest,
            }),
          );
          const completionHeaders = await session.requestHeaders(
            transport.dataSubject,
            completion,
            window.highestSent,
            "complete",
          );
          session.throwIfAborted();
          session.lease.nc.publish(transport.dataSubject, completion, {
            headers: completionHeaders,
            reply: transport.signalSubject,
          });
          recordTransferMessage(
            "send",
            "client",
            "complete",
            completionHeaders,
            completion.length,
          );
          const info = await transferWait(
            client.committed.promise,
            session.abort.signal,
          );
          if (
            info.size !== size ||
            info.digest?.replace(/=+$/, "") !== digest.replace(/=+$/, "")
          )
            throw new Error("transfer committed metadata mismatch");
          observe("upload", started, "ok");
          return Result.ok(info);
        } catch (cause) {
          // Cancellation has its own exchange budget and never substitutes for success.
          if (client && !client.session.abort.signal.aborted) {
            await client.cancel().catch(() => {});
          }
          observe("upload", started, "error");
          return Result.err(
            cause instanceof TransportError || cause instanceof TransferError
              ? cause
              : new TransferError({ operation: "send", cause }),
          );
        } finally {
          client?.session.finish();
          await client?.session.join();
        }
      })(),
    );
  }
}

/** Caller-owned download helper; consumption/backpressure drives cumulative credit. */
export class ReceiveTransferHandle extends BaseTransferHandle {
  readonly grant: ReceiveTransferGrant;

  constructor(
    transport: TrellisTransportProvider,
    auth: TrellisAuth,
    timeoutMs: number,
    grant: ReceiveTransferGrant,
    live: LiveSessionManager,
  ) {
    super(transport, auth, timeoutMs, live);
    this.grant = grant;
  }

  /** Open an authenticated push stream pinned to one physical generation. */
  stream(): AsyncResult<ReadableStream<Uint8Array>, TransferOperationError> {
    return AsyncResult.from(
      (async (): Promise<
        ResultType<ReadableStream<Uint8Array>, TransferOperationError>
      > => {
        const started = performance.now();
        // One duration per stream, recorded at its first terminal outcome.
        let observed = false;
        const settle = (outcome: "ok" | "error" | "cancelled") => {
          if (observed) return;
          observed = true;
          observe("download", started, outcome);
        };
        let client: ClientSession | undefined;
        try {
          client = await this.open(this.grant);
          const session = client.session;
          const transport = requireNatsStreamTransport(this.grant);
          const C = transferConstants();
          let received = 0n;
          let consumed = 0n;
          let size = 0;
          let lane = Promise.resolve();
          let pendingFrames = 0;
          let pendingBytes = 0;
          let consumedBytes = 0;
          // The provider sends within the window this consumer admits.
          const [receiveFrames, receiveBytes] = client.admitReceiveWindow();
          const scheduler = new TransferCredit(
            session,
            receiveFrames,
            receiveBytes,
            (received, consumed) =>
              client!.control(
                "credit",
                received,
                consumed,
                undefined,
                consumedBytes,
              ),
          );
          const ingress = new TransferIngress(
            transport.maxFrameBytes,
            receiveFrames,
            receiveBytes,
            (seq, bytes) => {
              consumed = seq;
              consumedBytes += bytes;
              scheduler.note(received, consumed, consumedBytes);
            },
            "download",
          );
          client.ingress = ingress;
          let hash = createSha256();
          let streamController:
            ReadableStreamDefaultController<Uint8Array> | undefined;
          let streamTerminated = false;
          const abortStream = () => {
            scheduler.close();
            ingress.fail(session.abort.signal.reason);
            if (streamController && !streamTerminated) {
              streamTerminated = true;
              settle("error");
              streamController.error(session.abort.signal.reason);
            }
          };
          session.abort.signal.addEventListener("abort", abortStream, {
            once: true,
          });
          session.subscriptions.push(
            session.lease.nc.subscribe(transport.dataSubject, {
              callback: (error, msg) => {
                if (error) {
                  session.fail(error);
                  return;
                }
                if (
                  ++pendingFrames + ingress.bufferedFrames >
                    receiveFrames +
                      (msg.headers?.get("trellis-transfer-control") === "eof"
                        ? 1
                        : 0) ||
                  (pendingBytes += msg.data.length) + ingress.bufferedBytes >
                    receiveBytes
                ) {
                  session.fail(
                    new Error("transfer receive verification window exceeded"),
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
                    transferLabels.download.client,
                  );
                };
                lane = lane
                  .then(async () => {
                    const negotiated = await transferWait(
                      client!.activated.promise,
                      session.abort.signal,
                    );
                    if (msg.data.length > negotiated) {
                      throw new Error(
                        "transfer negotiated frame size exceeded",
                      );
                    }
                    const raw = msg.headers?.get(C.sequenceHeader);
                    const seq = BigInt(transferParseCounter(raw ?? ""));
                    const control = msg.headers?.get(C.controlHeader) ?? "";
                    if (control !== "data" && control !== "eof") {
                      throw new Error("invalid transfer download frame kind");
                    }
                    const terminal =
                      control === "eof"
                        ? transferParseTerminal(
                            new TextEncoder().encode(
                              msg.headers?.get(C.terminalHeader) ?? "",
                            ),
                          )
                        : undefined;
                    const candidate =
                      control === "data" ? hash.copy() : undefined;
                    candidate?.update(msg.data);
                    await session.verifyProvider(
                      msg,
                      seq.toString(),
                      control,
                      terminal,
                      candidate
                        ? transferDataPrefix(
                            size,
                            msg.data.length,
                            candidate.snapshot(),
                          )
                        : undefined,
                    );
                    if (control === "eof") {
                      if (
                        msg.data.length !== 0 ||
                        seq !== received ||
                        terminal?.finalSeq !== seq.toString() ||
                        terminal.size !== size ||
                        terminal.digest !== this.grant.info.digest ||
                        size !== this.grant.info.size ||
                        `SHA-256=${base64urlEncode(hash.digest())}`.replace(
                          /=+$/,
                          "",
                        ) !== this.grant.info.digest.replace(/=+$/, "")
                      ) {
                        throw new Error("transfer EOF metadata mismatch");
                      }
                      ingress.close(seq);
                    } else {
                      if (!candidate || seq !== received + 1n) {
                        throw new Error("transfer DATA sequence gap");
                      }
                      received = seq;
                      size += msg.data.length;
                      if (size > this.grant.info.size) {
                        throw new Error("transfer download size exceeded");
                      }
                      hash = candidate;
                      handoff();
                      ingress.push(seq, msg.data);
                    }
                  })
                  .finally(() => {
                    pendingFrames--;
                    pendingBytes -= msg.data.length;
                    handoff();
                  });
                recordCatalogUpDown(
                  "trellis.transfer.buffered.bytes",
                  msg.data.length,
                  transferLabels.download.client,
                );
                session.run(lane);
              },
            }),
          );
          await client.activate();
          const iterator = ingress[Symbol.asyncIterator]();
          const ownedClient = client;
          return Result.ok(
            new ReadableStream<Uint8Array>(
              {
                start(controller) {
                  streamController = controller;
                  if (session.abort.signal.aborted) abortStream();
                },
                async pull(controller) {
                  if (streamTerminated) return;
                  try {
                    const next = await transferWait(
                      iterator.next(),
                      session.abort.signal,
                    );
                    if (next.done) {
                      await scheduler.flush();
                      await ownedClient.control(
                        "end-ack",
                        received,
                        consumed,
                        undefined,
                        consumedBytes,
                      );
                      scheduler.close();
                      if (streamTerminated) return;
                      streamTerminated = true;
                      session.abort.signal.removeEventListener(
                        "abort",
                        abortStream,
                      );
                      controller.close();
                      settle("ok");
                      session.finish();
                      await session.join();
                    } else if (!streamTerminated)
                      controller.enqueue(next.value);
                  } catch (cause) {
                    scheduler.close();
                    settle("error");
                    session.fail(cause);
                    session.finish();
                    await session.join();
                    if (!streamTerminated) {
                      streamTerminated = true;
                      session.abort.signal.removeEventListener(
                        "abort",
                        abortStream,
                      );
                      controller.error(cause);
                    }
                  }
                },
                async cancel() {
                  streamTerminated = true;
                  settle("cancelled");
                  session.abort.signal.removeEventListener(
                    "abort",
                    abortStream,
                  );
                  try {
                    await ownedClient.cancel();
                  } finally {
                    scheduler.close();
                    session.finish();
                    await session.join();
                  }
                },
              },
              { highWaterMark: 0 },
            ),
          );
        } catch (cause) {
          settle("error");
          client?.session.finish();
          await client?.session.join();
          return Result.err(
            cause instanceof TransferError || cause instanceof TransportError
              ? cause
              : new TransferError({ operation: "stream", cause }),
          );
        }
      })(),
    );
  }

  /** Collect a verified stream into one final contiguous buffer. */
  bytes(): AsyncResult<Uint8Array, TransferOperationError> {
    return AsyncResult.from(
      (async (): Promise<ResultType<Uint8Array, TransferOperationError>> => {
        const stream = (await this.stream()).take();
        if (isErr(stream)) return Result.err(stream.error);
        const reader = stream.getReader();
        let retainedBytes = 0;
        try {
          const bytes = new Uint8Array(this.grant.info.size);
          retainedBytes = bytes.length;
          recordCatalogUpDown(
            "trellis.transfer.buffered.bytes",
            retainedBytes,
            transferLabels.download.client,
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
          await reader.cancel().catch(() => {});
          return Result.err(
            cause instanceof TransferError || cause instanceof TransportError
              ? cause
              : new TransferError({ operation: "bytes", cause }),
          );
        } finally {
          recordCatalogUpDown(
            "trellis.transfer.buffered.bytes",
            -retainedBytes,
            transferLabels.download.client,
          );
          reader.releaseLock();
        }
      })(),
    );
  }
}

/** A direction-specific high-level transfer helper. */
export type TransferHandle = SendTransferHandle | ReceiveTransferHandle;
/** Create a helper for a runtime-issued upload grant. */
export function createTransferHandle(
  transport: TrellisTransportProvider,
  auth: TrellisAuth,
  timeoutMs: number,
  grant: SendTransferGrant,
  live: LiveSessionManager,
): SendTransferHandle;
/** Create a helper for a runtime-issued download grant. */
export function createTransferHandle(
  transport: TrellisTransportProvider,
  auth: TrellisAuth,
  timeoutMs: number,
  grant: ReceiveTransferGrant,
  live: LiveSessionManager,
): ReceiveTransferHandle;
/** Create the direction-specific helper without moving an in-flight generation. */
export function createTransferHandle(
  transport: TrellisTransportProvider,
  auth: TrellisAuth,
  timeoutMs: number,
  grant: TransferGrant,
  live: LiveSessionManager,
): TransferHandle;
export function createTransferHandle(
  transport: TrellisTransportProvider,
  auth: TrellisAuth,
  timeoutMs: number,
  grant: TransferGrant,
  live: LiveSessionManager,
): TransferHandle {
  return grant.direction === "send"
    ? new SendTransferHandle(transport, auth, timeoutMs, grant, live)
    : new ReceiveTransferHandle(transport, auth, timeoutMs, grant, live);
}

function observe(
  direction: "upload" | "download",
  started: number,
  outcome: "ok" | "error" | "cancelled",
): void {
  recordCatalogDuration(
    "trellis.transfer.duration",
    performance.now() - started,
    {
      "trellis.direction": direction,
      "trellis.side": "client",
      "trellis.outcome": outcome,
    },
  );
}
