import { protocolBindings } from "../auth/protocol_wasm.ts";

/** Internal negotiated frame size and outstanding capacity. */
export type FlowLimits = {
  maxFrameBytes: number;
  windowFrames: number;
  windowBytes: number;
};

/** Accounting failures mapped by the owning protocol, not wire error codes. */
export type FlowError =
  "payload_too_large" | "window_full" | "invalid_cursor" | "sequence_exhausted";

const MAX_SEQUENCE = (1n << 64n) - 1n;
const U64_MASK = (1n << 64n) - 1n;

function decodeFlowError(code: number): FlowError | undefined {
  switch (code) {
    case 0:
      return undefined;
    case 1:
      return "payload_too_large";
    case 2:
      return "window_full";
    case 3:
      return "invalid_cursor";
    case 4:
      return "sequence_exhausted";
    default:
      return "invalid_cursor";
  }
}

type WasmSenderWindow = InstanceType<
  ReturnType<typeof protocolBindings>["SenderWindowHandle"]
>;

const senderWindowFinalizer = new FinalizationRegistry<WasmSenderWindow>(
  (handle) => {
    try {
      handle.free();
    } catch {
      // Already freed explicitly via dispose().
    }
  },
);

/** Bounded sender ledger; the owner serializes validate/handoff/commit. */
export class SenderWindow {
  readonly #maxFrameBytes: number;
  #handle: WasmSenderWindow | undefined;
  #waiter: (() => void) | undefined;
  // The ledger owns validation. Mirror its cursors after each accepted
  // mutation, so reading one does not cross into WASM.
  #sent = 0n;
  #received = 0n;
  #consumed = 0n;

  /** Create an empty window with protocol-owned limits. */
  constructor(limits: FlowLimits) {
    this.#maxFrameBytes = limits.maxFrameBytes;
    const bindings = protocolBindings();
    const handle = new bindings.SenderWindowHandle(
      limits.maxFrameBytes,
      limits.windowFrames,
      limits.windowBytes,
    );
    this.#handle = handle;
    senderWindowFinalizer.register(this, handle, this);
  }

  #requireHandle(): WasmSenderWindow {
    if (!this.#handle) {
      throw new Error("SenderWindow has been disposed");
    }
    return this.#handle;
  }

  /** Last successfully handed-off sequence. */
  get highestSent(): bigint {
    return this.#sent;
  }

  /** Last authenticated received cursor. */
  get highestReceived(): bigint {
    return this.#received;
  }

  /** Last authenticated consumed cursor. */
  get highestConsumed(): bigint {
    return this.#consumed;
  }

  /** Next sequence without advancing the watermark; undefined on u64 exhaustion. */
  nextFrameSeq(): bigint | undefined {
    return this.#sent < MAX_SEQUENCE ? this.#sent + 1n : undefined;
  }

  /** Validate capacity without consuming it. Hold the output lane through commit. */
  validateFrameSlot(
    bytes: number,
    maxFrameBytes = this.#maxFrameBytes,
  ): FlowError | undefined {
    if (!Number.isSafeInteger(bytes) || bytes < 0) return "payload_too_large";
    return decodeFlowError(
      this.#requireHandle().validate_frame_slot(bytes, maxFrameBytes),
    );
  }

  /** Record successful handoff; never call this after a failed publication. */
  commitFrame(seq: bigint, bytes: number): FlowError | undefined {
    if (!Number.isSafeInteger(bytes) || bytes < 0) return "payload_too_large";
    if (seq < 0n || seq > MAX_SEQUENCE) return "invalid_cursor";
    const error = decodeFlowError(
      this.#requireHandle().commit_frame(seq, bytes),
    );
    if (!error) this.#sent = seq;
    return error;
  }

  /** Record one publication of `count` consecutive sequences under one charge. */
  commitGroup(
    first: bigint,
    count: number,
    bytes: number,
  ): FlowError | undefined {
    const error = decodeFlowError(
      this.#requireHandle().commit_group(first, count, bytes),
    );
    if (!error) this.#sent = first + BigInt(count - 1);
    return error;
  }

  /** Unconsumed publication bytes currently charged to the window. */
  get outstandingBytes(): number {
    return Number(this.#requireHandle().outstanding_bytes());
  }

  /**
   * Reject impossible/regressing cursors and, when supplied, an inexact
   * cumulative consumed byte total before mutation. Live omits the byte total.
   */
  validateCredit(
    received: bigint,
    consumed: bigint,
    consumedBytes?: bigint,
  ): FlowError | undefined {
    if (
      received < 0n ||
      received > MAX_SEQUENCE ||
      consumed < 0n ||
      consumed > MAX_SEQUENCE ||
      (consumedBytes !== undefined && consumedBytes < 0n)
    ) {
      return "invalid_cursor";
    }
    const hasBytes = consumedBytes !== undefined;
    const lo = hasBytes ? consumedBytes & U64_MASK : 0n;
    const hi = hasBytes ? (consumedBytes >> 64n) & U64_MASK : 0n;
    return decodeFlowError(
      this.#requireHandle().validate_credit(
        received,
        consumed,
        hasBytes,
        lo,
        hi,
      ),
    );
  }

  /** Apply consumed credit and wake the blocked sender; received alone frees nothing. */
  applyCredit(
    received: bigint,
    consumed: bigint,
    consumedBytes?: bigint,
  ): FlowError | undefined {
    if (
      received < 0n ||
      received > MAX_SEQUENCE ||
      consumed < 0n ||
      consumed > MAX_SEQUENCE ||
      (consumedBytes !== undefined && consumedBytes < 0n)
    ) {
      return "invalid_cursor";
    }
    const hasBytes = consumedBytes !== undefined;
    const lo = hasBytes ? consumedBytes & U64_MASK : 0n;
    const hi = hasBytes ? (consumedBytes >> 64n) & U64_MASK : 0n;
    const code = this.#requireHandle().apply_credit(
      received,
      consumed,
      hasBytes,
      lo,
      hi,
    );
    if (code >= 2) {
      return decodeFlowError(code - 1);
    }
    this.#received = received;
    this.#consumed = consumed;
    this.wakeCredit();
    return undefined;
  }

  /** Whether every handed-off frame has been consumed. */
  outstandingEmpty(): boolean {
    return this.#requireHandle().outstanding_empty();
  }

  /** Reject incomplete consumed delivery or a missing declared sequence. */
  validateComplete(finalSeq: bigint): FlowError | undefined {
    if (finalSeq < 0n || finalSeq > MAX_SEQUENCE) return "invalid_cursor";
    return decodeFlowError(this.#requireHandle().validate_complete(finalSeq));
  }

  /** Register one capacity waiter; the session owns cancellation via wakeCredit. */
  waitCredit(): Promise<void> {
    return new Promise((resolve) => {
      this.#waiter = resolve;
    });
  }

  /** Wake on released capacity or lifecycle cancellation. */
  wakeCredit(): void {
    const waiter = this.#waiter;
    this.#waiter = undefined;
    waiter?.();
  }

  /** Deterministically release the underlying WASM state handle. */
  dispose(): void {
    this.wakeCredit();
    const handle = this.#handle;
    if (!handle) return;
    this.#handle = undefined;
    senderWindowFinalizer.unregister(this);
    handle.free();
  }
}
