import type { LiveSessionManager } from "../live/manager.ts";
import { recordCatalogUpDown, transferLabels } from "../telemetry/metrics.ts";
import { transferWait } from "./session.ts";

/**
 * Supported streaming upload sources. Iterator inputs may reuse a scratch
 * buffer between chunks: prefetch snapshots bounded blocks before advancing.
 * Uint8Array/ArrayBuffer bodies remain caller-owned and must stay unchanged
 * until the upload settles. Queued prefetch is capped at one formed frame
 * plus one frame-sized block, each within the negotiated limit, excluding
 * producer-provided backing buffers.
 */
export type TransferBody =
  | Uint8Array
  | ArrayBuffer
  | ReadableStream<Uint8Array>
  | AsyncIterable<Uint8Array>;

/** Bound queued bulk bytes when Live shares the logical connection. */
export function transferLimits(
  live: LiveSessionManager,
  maxFrameBytes: number,
  windowBytes: number,
) {
  if (live.providerCount() || live.consumerCount()) {
    // Leave half a MiB for pipelining beyond the one MiB credit step.
    return {
      maxFrameBytes: Math.min(maxFrameBytes, 256 * 1024),
      windowBytes: Math.min(windowBytes, 1536 * 1024),
    };
  }
  return { maxFrameBytes, windowBytes };
}

/** Combine ready chunks without waiting to fill a frame or buffering the object. */
export async function* frames(
  body: TransferBody,
  maxBytes: number,
  signal: AbortSignal,
  sourceKind: "upload" | "download" | "store",
): AsyncGenerator<Uint8Array> {
  const labels =
    sourceKind === "upload"
      ? transferLabels.upload.client
      : transferLabels.download.provider;
  // Fill frames up to the negotiated limit while input is available.
  const reader = body instanceof ReadableStream ? body.getReader() : undefined;
  const owned = !(body instanceof ArrayBuffer || body instanceof Uint8Array);
  const source: AsyncIterable<Uint8Array> =
    body instanceof ArrayBuffer || body instanceof Uint8Array
      ? (async function* () {
          yield body instanceof Uint8Array ? body : new Uint8Array(body);
        })()
      : body;
  const iterator: AsyncIterator<Uint8Array> = reader
    ? {
        next: async () => {
          const result = await reader.read();
          return result.done
            ? { done: true, value: undefined }
            : { done: false, value: result.value };
        },
      }
    : source[Symbol.asyncIterator]();
  let stopped = false;
  let bufferedBytes = 0;
  let sourceChunk: Uint8Array | undefined;
  let sourceOffset = 0;
  // Snapshot borrowed chunks into consecutive, never-reused slices. Ready
  // slices can then move to NATS as one view without a second frame copy.
  const snapshot = owned && sourceKind !== "store";
  let block = new Uint8Array(0);
  let used = 0;
  let controller: ReadableStreamDefaultController<Uint8Array> | undefined;
  // The platform serializes pulls and bounds queued bytes (plus one bounded
  // block). It can refill while the previous frame is signed or backpressured.
  const buffered = new ReadableStream<Uint8Array>(
    {
      start(value) {
        controller = value;
      },
      async pull(controller) {
        if (stopped) return;
        while (!sourceChunk?.length) {
          const next = await iterator.next();
          if (stopped) return;
          if (next.done) {
            controller.close();
            return;
          }
          sourceChunk = next.value;
          sourceOffset = 0;
        }
        if (snapshot && used === block.length) {
          // Keep the first allocation small for short and slow sources.
          const capacity = block.length
            ? maxBytes
            : Math.min(maxBytes, Math.max(65536, sourceChunk.length));
          block = new Uint8Array(capacity);
          used = 0;
        }
        const available = snapshot ? block.length - used : maxBytes;
        const view =
          sourceOffset === 0 && sourceChunk.length <= available
            ? sourceChunk
            : sourceChunk.subarray(sourceOffset, sourceOffset + available);
        let chunk = view;
        if (snapshot) {
          block.set(view, used);
          chunk = block.subarray(used, used + view.length);
          used += view.length;
        }
        sourceOffset += view.length;
        if (sourceOffset === sourceChunk.length) sourceChunk = undefined;
        if (owned) {
          bufferedBytes += chunk.length;
          recordCatalogUpDown(
            "trellis.transfer.buffered.bytes",
            chunk.length,
            labels,
          );
        }
        controller.enqueue(chunk);
      },
    },
    new ByteLengthQueuingStrategy({ highWaterMark: maxBytes }),
  ).getReader();
  const stop = () => {
    if (stopped) return;
    stopped = true;
    void buffered.cancel(signal.reason).catch(() => {});
    if (reader) void reader.cancel(signal.reason).catch(() => {});
    else
      void Promise.resolve()
        .then(() => iterator.return?.())
        .catch(() => {});
  };
  signal.addEventListener("abort", stop, { once: true });
  if (signal.aborted) stop();
  let completed = false;
  let pending: Uint8Array | undefined;
  let sentSinceYield = 0;
  try {
    while (!completed) {
      // Ready producers can otherwise fill a whole credit window in one
      // microtask chain, delaying socket reads, RPCs and cancellation.
      if (sentSinceYield >= 1024 * 1024 && typeof setImmediate === "function") {
        await new Promise<void>((resolve) => setImmediate(resolve));
        signal.throwIfAborted();
        sentSinceYield = 0;
      }
      let chunk = pending;
      pending = undefined;
      if (!chunk) {
        const next = await transferWait(buffered.read(), signal);
        if (next.done) {
          completed = true;
          break;
        }
        chunk = next.value;
      }
      if (!chunk.length) continue;
      // Pull already bounds each slice. Only discontiguous store reads
      // need a pieces array and a second copy.
      const first = chunk;
      let pieces: Uint8Array[] | undefined;
      let length = first.length;
      // desiredSize proves a read is already queued; never await a producer
      // after obtaining the first available bytes of this frame.
      while (
        !pending &&
        length < maxBytes &&
        (!snapshot || first.byteOffset + length < first.buffer.byteLength) &&
        (controller?.desiredSize ?? maxBytes) < maxBytes
      ) {
        const next = await buffered.read();
        if (next.done) {
          completed = true;
          break;
        }
        const count = Math.min(next.value.length, maxBytes - length);
        if (!snapshot)
          (pieces ??= [first]).push(
            count === next.value.length
              ? next.value
              : next.value.subarray(0, count),
          );
        length += count;
        if (next.value.length > count) pending = next.value.subarray(count);
      }
      let frame =
        snapshot && length !== first.length
          ? new Uint8Array(first.buffer, first.byteOffset, length)
          : first;
      if (pieces) {
        frame = new Uint8Array(length);
        let offset = 0;
        for (const piece of pieces) {
          frame.set(piece, offset);
          offset += piece.length;
        }
      }
      try {
        yield frame;
        sentSinceYield += frame.length;
      } finally {
        if (owned) {
          bufferedBytes -= frame.length;
          recordCatalogUpDown(
            "trellis.transfer.buffered.bytes",
            -frame.length,
            labels,
          );
        }
      }
    }
  } finally {
    signal.removeEventListener("abort", stop);
    if (!completed) stop();
    sourceChunk = undefined;
    buffered.releaseLock();
    reader?.releaseLock();
    if (bufferedBytes)
      recordCatalogUpDown(
        "trellis.transfer.buffered.bytes",
        -bufferedBytes,
        labels,
      );
  }
}
