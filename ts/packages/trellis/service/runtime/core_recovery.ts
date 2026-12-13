import type { NatsConnection } from "@nats-io/nats-core";
import {
  AsyncResult,
  type BaseError,
  err,
  isErr,
  ok,
  type Result,
} from "@oatscenter/result";
import { Backoff } from "../../backoff.ts";
import { UnexpectedError } from "../../errors/index.ts";
import { TypedKV } from "../../kv.ts";
import {
  type DurableOperationRecord,
  isTerminalRuntimeOperationSnapshot,
  type RuntimeOperationRecord,
  type RuntimeOperationSignal,
} from "../../session.ts";
import { recordCatalogCounter } from "../../telemetry/metrics.ts";
import {
  fixedTransportProvider,
  TransportGenerationManager,
} from "../../transport/generations.ts";
import type { CoreOperationContext } from "./core_context.ts";
import { isOperationRevisionConflict } from "./core_support.ts";

export async function* signals(
  rt: CoreOperationContext,
  operationId: string,
): AsyncIterable<RuntimeOperationSignal> {
  let cursor = 0;
  while (true) {
    const next = await nextSignalAfter(rt, operationId, cursor).take();
    if (isErr(next)) {
      throw next.error;
    }
    cursor = next.sequence;
    yield next;
  }
}

export function nextSignal(
  rt: CoreOperationContext,
  operationId: string,
  name?: string,
): AsyncResult<RuntimeOperationSignal, BaseError> {
  return AsyncResult.from(
    (async () => {
      let cursor = 0;
      while (true) {
        const next = await nextSignalAfter(rt, operationId, cursor).take();
        if (isErr(next)) return next;
        cursor = next.sequence;
        if (!name || next.signal === name) return ok(next);
      }
    })(),
  );
}

export function subscribeOperationRecord(
  rt: CoreOperationContext,
  operationId: string,
  listener: (record: DurableOperationRecord | undefined) => void,
): () => void {
  let waiters = rt.operationRecordWaiters.get(operationId);
  if (!waiters) {
    waiters = new Set();
    rt.operationRecordWaiters.set(operationId, waiters);
  }
  waiters.add(listener);
  return () => {
    waiters.delete(listener);
    if (
      waiters.size === 0 &&
      rt.operationRecordWaiters.get(operationId) === waiters
    ) {
      rt.operationRecordWaiters.delete(operationId);
    }
  };
}

export function notifyOperationRecordChange(
  rt: CoreOperationContext,
  operationId: string,
  record: DurableOperationRecord | undefined,
): void {
  const waiters = rt.operationRecordWaiters.get(operationId);
  if (!waiters) return;
  for (const waiter of [...waiters]) {
    waiter(record);
  }
}

export function notifyOperationWatchLost(rt: CoreOperationContext): void {
  for (const waiter of [...rt.operationWatchLostWaiters]) {
    waiter();
  }
}

export function watchOperationTransportClose(
  rt: CoreOperationContext,
  nc: NatsConnection,
  listener: () => void,
): () => void {
  if (nc.isClosed()) {
    queueMicrotask(listener);
    return () => {};
  }
  let waiters = rt.operationTransportCloseWaiters.get(nc);
  if (!waiters) {
    waiters = new Set();
    rt.operationTransportCloseWaiters.set(nc, waiters);
    void nc.closed().then(() => {
      const active = rt.operationTransportCloseWaiters.get(nc);
      rt.operationTransportCloseWaiters.delete(nc);
      if (!active) return;
      for (const notify of [...active]) {
        notify();
      }
      active.clear();
    });
  }
  waiters.add(listener);
  return () => {
    waiters.delete(listener);
  };
}

export function nextSignalAfter(
  rt: CoreOperationContext,
  operationId: string,
  afterSequence: number,
): AsyncResult<RuntimeOperationSignal, BaseError> {
  return AsyncResult.from(
    (async () => {
      let needsLoad = true;
      let latestRecord: DurableOperationRecord | undefined;
      let terminalError: BaseError | undefined;
      let readySignal: RuntimeOperationSignal | undefined;
      let wake: (() => void) | undefined;
      let attachedRuntime: RuntimeOperationRecord | undefined;
      let runtimeWaiter:
        | ((result: Result<RuntimeOperationSignal, BaseError>) => void)
        | undefined;

      const trigger = () => {
        const notify = wake;
        wake = undefined;
        notify?.();
      };

      const attachRuntime = () => {
        const current = rt.operations.get(operationId);
        if (current === attachedRuntime) return;
        if (attachedRuntime && runtimeWaiter) {
          attachedRuntime.signalWaiters.delete(runtimeWaiter);
        }
        attachedRuntime = current;
        if (!current) {
          runtimeWaiter = undefined;
          return;
        }
        runtimeWaiter = (result) => {
          const value = result.take();
          if (isErr(value)) {
            terminalError ??= value.error;
          } else if (!value.acknowledged && value.sequence > afterSequence) {
            readySignal ??= value;
          } else {
            return;
          }
          trigger();
        };
        current.signalWaiters.add(runtimeWaiter);
      };

      const unsubscribeRecord = subscribeOperationRecord(
        rt,
        operationId,
        (record) => {
          if (!record) {
            needsLoad = true;
            latestRecord = undefined;
          } else if (
            !latestRecord ||
            record.revision >= latestRecord.revision
          ) {
            latestRecord = record;
          }
          trigger();
        },
      );
      const onWatchLost = () => {
        needsLoad = true;
        trigger();
      };
      rt.operationWatchLostWaiters.add(onWatchLost);
      const onAbort = () => {
        trigger();
      };
      rt.operationRecoveryAbort.signal.addEventListener("abort", onAbort, {
        once: true,
      });
      let fallbackBackoff: Backoff | undefined;

      try {
        while (true) {
          if (rt.operationRecoveryAbort.signal.aborted) {
            return err(
              new UnexpectedError({
                cause: new Error("operation runtime stopped"),
              }),
            );
          }
          if (readySignal) return ok(readySignal);
          if (terminalError) return err(terminalError);

          attachRuntime();
          if (needsLoad) {
            needsLoad = false;
            const loaded = await rt.host.loadOperationRecord(operationId);
            if (!loaded || loaded.deploymentId !== rt.operationDeploymentId) {
              return err(rt.operationNotFoundError(operationId));
            }
            if (!latestRecord || loaded.revision >= latestRecord.revision) {
              latestRecord = loaded;
            }
            attachRuntime();
          }

          if (latestRecord) {
            if (latestRecord.deploymentId !== rt.operationDeploymentId) {
              return err(rt.operationNotFoundError(operationId));
            }
            const queued = latestRecord.signals.find(
              (signal) =>
                !signal.acknowledged && signal.sequence > afterSequence,
            );
            if (queued) {
              return ok(queued);
            }
            if (isTerminalRuntimeOperationSnapshot(latestRecord.snapshot)) {
              return err(rt.operationAlreadyTerminalError(latestRecord));
            }
          }

          if (readySignal || terminalError || needsLoad) continue;

          await new Promise<void>((resolve) => {
            let fallbackTimer: ReturnType<typeof setTimeout> | undefined;
            wake = () => {
              if (fallbackTimer !== undefined) {
                clearTimeout(fallbackTimer);
              }
              resolve();
            };
            // Only fall back to bounded polling when no shared bucket watch is active.
            if (rt.operationRecoveryIndexes.size === 0) {
              fallbackBackoff ??= new Backoff(50, 1_000);
              fallbackTimer = setTimeout(() => {
                needsLoad = true;
                wake = undefined;
                resolve();
              }, fallbackBackoff.failed());
            }
          });
        }
      } finally {
        wake = undefined;
        if (attachedRuntime && runtimeWaiter) {
          attachedRuntime.signalWaiters.delete(runtimeWaiter);
        }
        unsubscribeRecord();
        rt.operationWatchLostWaiters.delete(onWatchLost);
        rt.operationRecoveryAbort.signal.removeEventListener("abort", onAbort);
      }
    })(),
  );
}

/**
 * Load authoritative state, retiring the owning execution before a failed read
 * reaches its handler. Infrastructure loss is not a business failure, and a
 * late read failure must not retire a replacement execution's fence.
 */
export async function loadOperationRecordWithFence(
  rt: CoreOperationContext,
  operationId: string,
): Promise<DurableOperationRecord | null> {
  const runtime = rt.operations.get(operationId);
  const fence = rt.activeOperationFences.get(operationId);
  try {
    if (
      fence &&
      !runtime?.cancelRequestedAt &&
      rt.operationTransport.get(operationId)?.nc.isClosed()
    ) {
      throw new Error("operation execution transport unavailable");
    }
    return await rt.host.superLoadOperationRecord(operationId);
  } catch (cause) {
    if (
      runtime &&
      fence &&
      rt.operations.get(operationId) === runtime &&
      rt.activeOperationFences.get(operationId) === fence
    ) {
      runtime.cancellation.abort("operation state unavailable");
      if (!runtime.cancelRequestedAt) {
        rt.releaseOperationFence(operationId, fence);
      }
    }
    throw cause;
  }
}

export async function resolveOperation(
  rt: CoreOperationContext,
  operationId: string,
): Promise<RuntimeOperationRecord | null> {
  const existing = rt.operations.get(operationId);
  const durable = await rt.host.loadOperationRecord(operationId);
  if (!durable) return null;
  if (durable.deploymentId !== rt.operationDeploymentId)
    throw new Error("operation record belongs to a different deployment");

  if (
    existing?.ownerInstanceId === rt.operationOwnerId &&
    durable.ownerInstanceId === rt.operationOwnerId &&
    durable.ownerEpoch === existing.ownerEpoch
  ) {
    if (durable.revision > existing.revision) {
      existing.revision = durable.revision;
      existing.leaseExpiresAt = durable.leaseExpiresAt;
      existing.cancelRequestedAt = durable.cancelRequestedAt;
      existing.snapshot = durable.snapshot;
      existing.sequence = durable.sequence;
      existing.signalSequence = durable.signalSequence;
      existing.signals = durable.signals;
      existing.transferGrant = durable.transferGrant;
      existing.uploadState = durable.uploadState;
      existing.terminal =
        durable.snapshot.state === "completed" ||
        durable.snapshot.state === "failed" ||
        durable.snapshot.state === "cancelled";
    }
    if (existing.cancelRequestedAt || existing.terminal) {
      existing.cancellation.abort("operation cancelled");
    }
    if (existing.terminal) {
      rt.operations.delete(operationId);
    }
    return existing;
  }
  if (existing) {
    if (existing.ownerInstanceId === rt.operationOwnerId) {
      existing.cancellation.abort("operation superseded by another owner");
    }
    rt.operations.delete(operationId);
  }

  const cancellation = new AbortController();
  const runtime: RuntimeOperationRecord = {
    id: durable.invocationId,
    deploymentId: durable.deploymentId,
    service: durable.snapshot.service,
    operation: durable.snapshot.operation,
    callerSessionKey: durable.callerSessionKey,
    invocationDigest: durable.invocationDigest,
    caller: durable.caller,
    creatorPrincipalId: durable.creatorPrincipalId,
    creatorBinding: durable.creatorBinding,
    apiId: durable.apiId,
    input: durable.input,
    ...(durable.telemetry ? { telemetry: durable.telemetry } : {}),
    revision: durable.revision,
    ownerInstanceId: durable.ownerInstanceId,
    ownerConnectionId: durable.ownerConnectionId,
    ownerEpoch: durable.ownerEpoch,
    leaseExpiresAt: durable.leaseExpiresAt,
    ...(durable.cancelRequestedAt
      ? { cancelRequestedAt: durable.cancelRequestedAt }
      : {}),
    ...(durable.transferGrant ? { transferGrant: durable.transferGrant } : {}),
    ...(durable.uploadState ? { uploadState: durable.uploadState } : {}),
    snapshot: durable.snapshot,
    sequence: durable.sequence,
    terminal:
      durable.snapshot.state === "completed" ||
      durable.snapshot.state === "failed" ||
      durable.snapshot.state === "cancelled",
    signalSequence: durable.signalSequence,
    signals: durable.signals,
    watchers: new Map(),
    frameQueue: Promise.resolve(),
    signalWaiters: new Set(),
    cancellation,
  };
  if (runtime.cancelRequestedAt || runtime.terminal) {
    cancellation.abort("operation cancelled");
  }
  if (!runtime.terminal) {
    rt.operations.set(operationId, runtime);
  }
  return runtime;
}

export async function recoverExpiredOperations(
  rt: CoreOperationContext,
): Promise<void> {
  const signal = rt.operationRecoveryAbort.signal;
  if (signal.aborted) return;
  // currentNats() permits an unpublished fallback on the managed provider.
  // Recovery claims require its actual published generation instead.
  const publishedNats = () =>
    rt.transport instanceof TransportGenerationManager
      ? rt.transport.currentGeneration()?.nc
      : (rt.transport?.currentNats() ?? rt.nats);
  const nc = publishedNats();
  if (!nc) return;
  const index = [...rt.operationRecoveryIndexes].find(
    (entry) => entry.nc === nc,
  );
  if (!index) return;
  for (const record of [...index.records.values()]) {
    if (signal.aborted || publishedNats() !== nc) break;
    if (Date.parse(record.leaseExpiresAt) > Date.now()) continue;
    for (const recover of rt.operationRecoverers.values()) {
      if (signal.aborted || publishedNats() !== nc) break;
      // Recovery still rereads the authoritative record and claims via CAS;
      // the watch is only an index of candidates, never an ownership fence.
      await recover(record);
    }
  }
}

export async function ensureOperationRecovery(
  rt: CoreOperationContext,
): Promise<void> {
  rt.operationRecoveryInstall ??= (async () => {
    const logicalStore = await rt.host.operationStoreHandle();
    const install = async (target: { nc: NatsConnection }) => {
      const controller = new AbortController();
      const index = {
        nc: target.nc,
        records: new Map<string, DurableOperationRecord>(),
      };
      let done: Promise<void> | undefined;
      const stop = async () => {
        controller.abort();
        rt.operationRecoveryIndexes.delete(index);
        index.records.clear();
        await done;
      };
      const abort = () => {
        controller.abort();
      };
      rt.operationRecoveryAbort.signal.addEventListener("abort", abort, {
        once: true,
      });
      try {
        rt.operationRecoveryAbort.signal.throwIfAborted();
        const store = await TypedKV.open(
          fixedTransportProvider(target.nc),
          logicalStore.name,
          logicalStore.representation,
          {
            // Bind the producer-owned store without SDK creation defaults.
            bindOnly: true,
          },
        ).orThrow();
        controller.signal.throwIfAborted();
        let watcher = await store
          .watch(undefined, {
            signal: controller.signal,
          })
          .orThrow();
        // Readiness is consumer establishment, not completion of retained replay.
        rt.operationRecoveryIndexes.add(index);
        done = (async () => {
          try {
            while (!controller.signal.aborted) {
              try {
                for await (const item of watcher) {
                  if (controller.signal.aborted) break;
                  const entry = item.orThrow();
                  const record = entry.value;
                  if (
                    record &&
                    !isTerminalRuntimeOperationSnapshot(record.snapshot)
                  )
                    index.records.set(entry.key, record);
                  else index.records.delete(entry.key);
                  notifyOperationRecordChange(
                    rt,
                    entry.key,
                    record ?? undefined,
                  );
                }
              } catch (error) {
                if (!controller.signal.aborted) {
                  rt.log.warn({ error }, "Operation recovery watch failed");
                }
              }
              index.records.clear();
              if (controller.signal.aborted) break;
              notifyOperationWatchLost(rt);
              // Re-establish an unexpectedly ended index without enumerating
              // keys. Retirement interrupts the backoff and joins this task.
              await new Promise<void>((resolve) => {
                const finish = () => {
                  clearTimeout(timer);
                  controller.signal.removeEventListener("abort", finish);
                  resolve();
                };
                const timer = setTimeout(finish, 1_000);
                controller.signal.addEventListener("abort", finish, {
                  once: true,
                });
                if (controller.signal.aborted) finish();
              });
              if (controller.signal.aborted) break;
              try {
                watcher = await store
                  .watch(undefined, {
                    signal: controller.signal,
                  })
                  .orThrow();
              } catch (error) {
                if (!controller.signal.aborted) {
                  rt.log.warn(
                    { error },
                    "Operation recovery watch restart failed",
                  );
                }
              }
            }
          } finally {
            controller.abort();
            rt.operationRecoveryIndexes.delete(index);
            index.records.clear();
            rt.operationRecoveryAbort.signal.removeEventListener(
              "abort",
              abort,
            );
          }
        })();
        if (controller.signal.aborted) {
          await stop();
          controller.signal.throwIfAborted();
        }
        return { drain: stop, done, dispose: stop };
      } catch (error) {
        await stop();
        rt.operationRecoveryAbort.signal.removeEventListener("abort", abort);
        throw error;
      }
    };
    if (rt.host.adaptiveTransport) {
      await rt.host.declareGenerationIntake("operation-recovery", install);
    } else {
      const installed = await install({ nc: rt.nats });
      rt.operationIntakeClosers.add(() => {
        void installed.drain();
      });
      rt.operationIntakeDrains.add(installed.drain);
    }
  })();
  await rt.operationRecoveryInstall;
  if (rt.operationRecoveryAbort.signal.aborted) return;
  const scan = () => {
    if (
      !rt.operationRecoveryTask &&
      !rt.operationRecoveryAbort.signal.aborted
    ) {
      rt.operationRecoveryTask = recoverExpiredOperations(rt)
        .catch((error) => {
          if (!rt.operationRecoveryAbort.signal.aborted) {
            rt.log.warn({ error }, "Operation recovery scan failed");
          }
        })
        .finally(() => {
          rt.operationRecoveryTask = undefined;
        });
    }
    return rt.operationRecoveryTask;
  };
  rt.operationRecoveryScan ??= setInterval(() => {
    void scan();
  }, 1_000);
  rt.operationRecoveryScan.unref?.();
  await scan();
}

export async function acquireOperation(
  rt: CoreOperationContext,
  durable: DurableOperationRecord,
): Promise<RuntimeOperationRecord | null> {
  if (
    durable.snapshot.state === "completed" ||
    durable.snapshot.state === "failed" ||
    durable.snapshot.state === "cancelled" ||
    Date.parse(durable.leaseExpiresAt) > Date.now()
  )
    return null;

  // An interrupted staged upload needs new bytes and a freshly verified
  // caller. Leave the invalid attempt available for Start or cancellation.
  const upload = !durable.cancelRequestedAt && durable.uploadState;
  if (upload && upload.state === "invalid") return null;
  const restart =
    upload && (upload.state === "pending" || upload.state === "uploading");

  const existing = await resolveOperation(rt, durable.invocationId);
  if (!existing || existing.revision !== durable.revision) return null;
  // Supersede any prior local execution before taking a new epoch so an
  // earlier execution's continuations cannot receive this execution's
  // cancellation or borrow its owner fence.
  if (existing.ownerInstanceId === rt.operationOwnerId) {
    existing.cancellation.abort("operation superseded by new acquisition");
    rt.operations.delete(existing.id);
  }
  const acquired = await resolveOperation(rt, durable.invocationId);
  if (!acquired || acquired.revision !== durable.revision) return null;
  const runtime = acquired;
  runtime.ownerInstanceId = rt.operationOwnerId;
  runtime.ownerConnectionId = rt.operationConnectionId;
  runtime.ownerEpoch = durable.ownerEpoch + 1;
  if (restart) {
    const now = new Date().toISOString();
    runtime.uploadState = { stagingKey: upload.stagingKey, state: "invalid" };
    runtime.leaseExpiresAt = now;
    runtime.snapshot = { ...runtime.snapshot, updatedAt: now };
    delete runtime.snapshot.transfer;
  } else {
    runtime.leaseExpiresAt = new Date(Date.now() + 30_000).toISOString();
  }
  try {
    await rt.host.saveOperationRecord(runtime);
  } catch (cause) {
    recordCatalogCounter("trellis.operation.ownership.events", 1, {
      "trellis.action": "recover",
      "trellis.outcome": isOperationRevisionConflict(cause)
        ? "conflict"
        : "error",
    });
    if (rt.operations.get(runtime.id) === runtime) {
      rt.operations.delete(runtime.id);
    }
    return null;
  }
  if (restart) {
    const previous = rt.activeOperationFences.get(runtime.id);
    if (previous && previous.ownerEpoch < runtime.ownerEpoch)
      rt.releaseOperationFence(runtime.id, previous);
    return null;
  }
  runtime.reclaimed = true;
  rt.activeOperationFences.set(runtime.id, rt.operationFence(runtime));
  recordCatalogCounter("trellis.operation.ownership.events", 1, {
    "trellis.action": "recover",
    "trellis.outcome": "ok",
  });
  return runtime;
}

/**
 * Pin the current admitted generation for a recovered execution that has no
 * accepting-generation pin, so its support traffic cannot outlive the
 * generation that carries it. A no-op when already pinned or fixed.
 */
export async function pinRecoveredOperation(
  rt: CoreOperationContext,
  operationId: string,
): Promise<void> {
  if (rt.operationTransport.has(operationId)) return;
  if (!rt.host.adaptiveTransport || !rt.transport) return;
  const lease = await rt.transport.acquireCurrent({
    deadlineMs: Date.now() + 30_000,
  });
  if (rt.operationTransport.has(operationId)) {
    lease.release();
    return;
  }
  rt.operationTransport.set(operationId, { nc: lease.nc, lease });
  rt.log.debug(
    {
      operationId,
      ...rt.activeOperationFences.get(operationId),
      physicalClientId: lease.nc.info?.client_id,
    },
    "Recovered operation execution transport pin captured",
  );
}
