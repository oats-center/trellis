/**
 * Keep the newest pending value for each application-selected key.
 *
 * Apply before emitting into ordered Live or before expensive reader work.
 * A replacement keeps its original turn. At capacity a new key waits for
 * space without evicting another key. Allow for maxKeys values plus one
 * waiting input, separately from Live wire limits. Reading a subscription
 * into this adapter releases Live credit before downstream processing.
 *
 * Pending values drain before completion or a source error. Early exit
 * closes the input iterator. Use the handler's cancellation signal in a
 * source that can block waiting for input.
 *
 * @throws RangeError if maxKeys is not a positive safe integer.
 */
export function latestBy<T, K>(
  source: AsyncIterable<T> | Iterable<T>,
  maxKeys: number,
  keyOf: (value: T) => K,
): AsyncIterableIterator<T> {
  if (!Number.isSafeInteger(maxKeys) || maxKeys < 1) {
    throw new RangeError("maxKeys must be a positive safe integer");
  }
  const iterator =
    Symbol.asyncIterator in source
      ? source[Symbol.asyncIterator]()
      : source[Symbol.iterator]();
  const pending = new Map<K, T>();
  let ready = Promise.withResolvers<void>();
  let space: PromiseWithResolvers<void> | undefined;
  let stopped = false;
  let done = false;
  let failure: { cause: unknown } | undefined;
  async function pump() {
    let steps = 0;
    try {
      while (!stopped) {
        const next = await iterator.next();
        if (next.done || stopped) break;
        const value = next.value;
        const key = keyOf(value);
        if (pending.size >= maxKeys && !pending.has(key)) {
          space = Promise.withResolvers<void>();
          await space.promise;
          space = undefined;
          if (stopped) break;
        }
        pending.set(key, value);
        ready.resolve();
        // A synchronous hot key must yield to transport I/O and cancellation.
        if (++steps === 256) {
          steps = 0;
          await new Promise<void>((resolve) => {
            if (typeof setImmediate === "function") setImmediate(resolve);
            else setTimeout(resolve, 0);
          });
        }
      }
    } catch (cause) {
      failure = { cause };
    } finally {
      done = true;
      ready.resolve();
    }
  }
  let running: Promise<void> | undefined;
  let closing: Promise<IteratorResult<T>> | undefined;

  // Call return directly on the source. An async generator's own return
  // would otherwise queue behind a pending next on a quiet Live session.
  async function close(): Promise<IteratorResult<T>> {
    stopped = true;
    pending.clear();
    space?.resolve();
    ready.resolve();
    if (!done || failure) await iterator.return?.();
    await running;
    return { done: true, value: undefined };
  }
  return {
    [Symbol.asyncIterator]() {
      return this;
    },
    async next(): Promise<IteratorResult<T>> {
      if (stopped) return { done: true, value: undefined };
      running ??= pump();
      while (!stopped) {
        const entry = pending.entries().next();
        if (!entry.done) {
          const [key, value] = entry.value;
          pending.delete(key);
          if (!pending.size) ready = Promise.withResolvers<void>();
          space?.resolve();
          return { done: false, value };
        }
        if (done) {
          if (failure) {
            const { cause } = failure;
            await (closing ??= close());
            throw cause;
          }
          break;
        }
        await ready.promise;
      }
      return { done: true, value: undefined };
    },
    return() {
      return (closing ??= close());
    },
  };
}
