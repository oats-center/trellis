import {
  context as otelContext,
  ROOT_CONTEXT,
  SpanKind,
  trace,
} from "@opentelemetry/api";
import { Value } from "typebox/value";
import {
  AsyncResult,
  type BaseError,
  err,
  isErr,
  ok,
} from "@oatscenter/result";
import { UnexpectedError } from "../../errors/index.ts";
import {
  annotateHandlerBoundaryError,
  type DurableOperationRecord,
  isOperationDeferred,
  isResultLike,
  isTerminalRuntimeOperationSnapshot,
  type OperationHandlerContext,
  type OperationTransferHandle,
  type RuntimeOperationRecord,
  type VerifiedCaller,
} from "../../session.ts";
import {
  createMapCarrier,
  extractTraceContext,
} from "../../telemetry/carrier.ts";
import {
  recordCatalogCounter,
  recordCatalogDuration,
  recordCatalogUpDown,
} from "../../telemetry/metrics.ts";
import { getTrellisTracer } from "../../telemetry/trace.ts";
import { FileInfoSchema } from "../../transfer.ts";
import { type CoreOperationContext, operationRef } from "./core_context.ts";
import {
  nextSignal,
  signals,
  subscribeOperationRecord,
  watchOperationTransportClose,
} from "./core_recovery.ts";
import {
  isOperationRevisionConflict,
  recordOperationServiceError,
  type RegisteredRuntimeOperationDesc,
  type RuntimeOperationFence,
  type RuntimeOperationTransferSession,
} from "./core_support.ts";
import {
  acknowledgeSignal,
  applyControlledOperationUpdate,
  decodeOperationValue,
  emitOperationUpdate,
  finalizeOperationCancellation,
  requestOwnedOperationCancellation,
} from "./core_updates.ts";

export type MountedOperationHandler = (
  context: OperationHandlerContext<
    unknown,
    unknown,
    unknown,
    OperationTransferHandle | undefined,
    BaseError
  >,
) => unknown | Promise<unknown>;

export type OperationExecutionHelpers = {
  scheduleHandler: (
    runtime: RuntimeOperationRecord,
    fence: RuntimeOperationFence,
    caller: VerifiedCaller,
    transferSession?: RuntimeOperationTransferSession,
    operationContext?: { requestId?: string; traceId?: string },
    resuming?: boolean,
  ) => Promise<void>;
  startLeaseHeartbeat: (
    runtime: RuntimeOperationRecord,
    fence: RuntimeOperationFence,
  ) => void;
  watchCancellation: (
    runtime: RuntimeOperationRecord,
    fence: RuntimeOperationFence,
  ) => void;
};

export function createOperationExecutionHelpers(
  rt: CoreOperationContext,
  args: {
    operation: string;
    route: string;
    ctx: RegisteredRuntimeOperationDesc;
    handler: MountedOperationHandler;
  },
): OperationExecutionHelpers {
  const { operation, route, ctx, handler } = args;
  const now = () => new Date().toISOString();

  const makeOperation = (
    runtime: RuntimeOperationRecord,
    fence: RuntimeOperationFence,
    context: { requestId?: string; traceId?: string },
  ) => {
    return {
      id: runtime.id,
      ref: operationRef(runtime),
      started: () =>
        applyControlledOperationUpdate(rt, runtime, fence, ctx, "running", {
          event: { type: "started" },
        }),
      progress: (value: unknown) =>
        applyControlledOperationUpdate(rt, runtime, fence, ctx, "running", {
          patch: { progress: value },
          event: { type: "progress", progress: value },
        }),
      emitUpdate: (value: unknown) =>
        AsyncResult.from(emitOperationUpdate(rt, runtime, fence, ctx, value)),
      complete: (value: unknown) =>
        applyControlledOperationUpdate(rt, runtime, fence, ctx, "completed", {
          patch: { output: value, completedAt: now() },
          event: { type: "completed" },
        }),
      fail: (error: BaseError) =>
        AsyncResult.from(
          (async () => {
            const annotatedError = annotateHandlerBoundaryError(error, {
              operation: String(operation),
              requestId: context.requestId,
              service: rt.host.name,
              contractId: rt.host.contractId,
              contractDigest: rt.host.contractDigest,
              traceId: context.traceId,
            });
            return await applyControlledOperationUpdate(
              rt,
              runtime,
              fence,
              ctx,
              "failed",
              {
                patch: {
                  error: rt.operationFailureData(
                    runtime.id,
                    annotatedError,
                    runtime,
                  ),
                  completedAt: now(),
                },
                event: { type: "failed" },
              },
            );
          })(),
        ),
      cancel: () => requestOwnedOperationCancellation(rt, runtime, fence),
      attach: (job: { wait: () => AsyncResult<unknown, BaseError> }) =>
        AsyncResult.from(
          (async () => {
            const waited = await job.wait();
            const waitedValue = waited.take();
            if (isErr(waitedValue)) {
              return err(new UnexpectedError({ cause: waitedValue.error }));
            }

            const finalRuntime = await rt.host.loadOperationRecord(runtime.id);
            if (
              !finalRuntime ||
              !rt.ownsOperation(finalRuntime, fence) ||
              !isTerminalRuntimeOperationSnapshot(finalRuntime.snapshot)
            ) {
              return err(
                new UnexpectedError({
                  cause: new Error(
                    "attached job completed without terminal operation state",
                  ),
                }),
              );
            }

            return ok(finalRuntime.snapshot);
          })(),
        ),
      signals: () => signals(rt, runtime.id),
      nextSignal: (name?: string) => nextSignal(rt, runtime.id, name),
      acknowledgeSignal: (sequence: number) =>
        acknowledgeSignal(rt, runtime, fence, sequence),
      defer: () => ({ kind: "deferred" as const }),
    };
  };

  const executeHandler = async (
    runtime: RuntimeOperationRecord,
    fence: RuntimeOperationFence,
    caller: VerifiedCaller,
    transferSession?: RuntimeOperationTransferSession,
    operationContext: { requestId?: string; traceId?: string } = {},
    resuming = false,
  ) => {
    // A `stream` handler runs while the bytes arrive; staged uploads
    // start only after their durable commit.
    const streamUpload = ctx.transfer?.stream === true;
    if (
      transferSession &&
      !streamUpload &&
      !runtime.cancellation.signal.aborted
    ) {
      let interrupted: (() => void) | undefined;
      const cancelled = new Promise<undefined>((resolve) => {
        interrupted = () => resolve(undefined);
        runtime.cancellation.signal.addEventListener("abort", interrupted, {
          once: true,
        });
        if (runtime.cancellation.signal.aborted) interrupted();
      });
      try {
        await Promise.race([
          transferSession.transfer.completed().take(),
          cancelled,
        ]);
      } finally {
        if (interrupted) {
          runtime.cancellation.signal.removeEventListener("abort", interrupted);
        }
      }
    }
    if (
      transferSession &&
      !streamUpload &&
      runtime.cancellation.signal.aborted &&
      !runtime.cancelRequestedAt
    )
      return;
    const admitted = await rt.host.loadOperationRecord(runtime.id);
    if (
      !admitted ||
      !rt.ownsOperation(admitted, fence) ||
      admitted.snapshot.state === "completed" ||
      admitted.snapshot.state === "failed" ||
      admitted.snapshot.state === "cancelled" ||
      (transferSession &&
        !admitted.cancelRequestedAt &&
        (streamUpload
          ? admitted.uploadState?.state !== "streaming"
          : !admitted.transferGrant ||
            !Value.Check(
              FileInfoSchema,
              Reflect.get(admitted.transferGrant, "committed"),
            ))) ||
      !rt.matchesOperationRoute(admitted, String(operation), ctx, caller)
    ) {
      runtime.cancellation.abort("operation ownership lost");
      rt.releaseOperationFence(runtime.id, fence);
      return;
    }
    if (admitted.cancelRequestedAt) {
      runtime.cancelRequestedAt = admitted.cancelRequestedAt;
      runtime.cancellation.abort("operation cancelled");
    }
    runtime.revision = admitted.revision;
    runtime.leaseExpiresAt = admitted.leaseExpiresAt;
    runtime.snapshot = admitted.snapshot;
    const carrier = createMapCarrier();
    if (admitted.telemetry) {
      carrier.set("traceparent", admitted.telemetry.traceparent);
      if (admitted.telemetry.tracestate) {
        carrier.set("tracestate", admitted.telemetry.tracestate);
      }
    }
    const producer = trace.getSpanContext(extractTraceContext(carrier));
    const links = producer ? [{ context: producer }] : [];
    const startedAt = performance.now();
    const existingObservation = rt.executionObservations.get(runtime);
    const startSpan = existingObservation
      ? undefined
      : getTrellisTracer().startSpan(
          "trellis.operation.execute.start",
          {
            kind: SpanKind.CONSUMER,
            attributes: { "trellis.route": route },
            links,
          },
          ROOT_CONTEXT,
        );
    const observation = existingObservation ?? {
      fence,
      attemptContext: trace.setSpanContext(
        ROOT_CONTEXT,
        startSpan!.spanContext(),
      ),
      finish: (
        outcome:
          | "completed"
          | "failed"
          | "cancelled"
          | "lease_lost"
          | "interrupted"
          | "error",
      ) => {
        if (rt.executionObservations.get(runtime) !== observation) {
          return;
        }
        rt.executionObservations.delete(runtime);
        runtime.cancellation.signal.removeEventListener("abort", onAbort);
        recordCatalogDuration(
          "trellis.operation.execution.duration",
          performance.now() - startedAt,
          { "trellis.route": route, "trellis.outcome": outcome },
        );
        recordCatalogUpDown("trellis.operation.active", -1, {
          "trellis.route": route,
        });
        otelContext.with(observation.attemptContext, () => {
          getTrellisTracer()
            .startSpan(
              "trellis.operation.execute.finish",
              {
                kind: SpanKind.CONSUMER,
                attributes: {
                  "trellis.route": route,
                  "trellis.outcome": outcome,
                },
                links,
              },
              observation.attemptContext,
            )
            .end();
        });
      },
    };
    const onAbort = () => {
      if (!runtime.cancelRequestedAt) observation.finish("lease_lost");
    };
    if (!existingObservation) {
      rt.executionObservations.set(runtime, observation);
      recordCatalogUpDown("trellis.operation.active", 1, {
        "trellis.route": route,
      });
      runtime.cancellation.signal.addEventListener("abort", onAbort, {
        once: true,
      });
      if (runtime.cancellation.signal.aborted) onAbort();
    }
    const op = makeOperation(runtime, fence, operationContext);
    let deferred = false;
    let cleanupSucceeded = false;
    let unfinishedOutcome: "interrupted" | "error" = "interrupted";
    rt.runningOperationHandlers.add(runtime.id);
    try {
      const execution = otelContext.with(
        observation.attemptContext,
        async () => {
          const progress =
            runtime.snapshot.progress === undefined
              ? undefined
              : decodeOperationValue(
                  ctx,
                  "progress",
                  runtime.snapshot.progress,
                ).orThrow();
          const handlerResult: unknown = await handler(
            transferSession
              ? {
                  input: runtime.input,
                  op,
                  caller,
                  signal: runtime.cancellation.signal,
                  resuming,
                  ...(progress !== undefined ? { progress } : {}),
                  transfer: transferSession.transfer,
                }
              : {
                  input: runtime.input,
                  op,
                  caller,
                  signal: runtime.cancellation.signal,
                  resuming,
                  ...(progress !== undefined ? { progress } : {}),
                },
          );
          const handlerOutcome = isResultLike(handlerResult)
            ? handlerResult.take()
            : handlerResult;
          if (isErr(handlerOutcome)) {
            unfinishedOutcome = "error";
            const error = annotateHandlerBoundaryError(handlerOutcome.error, {
              operation: String(operation),
              requestId: operationContext.requestId,
              service: rt.host.name,
              contractId: rt.host.contractId,
              contractDigest: rt.host.contractDigest,
              traceId: operationContext.traceId,
            });
            recordOperationServiceError(error, {
              operation: String(operation),
              phase: "handler_result",
            });
            await op.fail(error);
            return;
          }
          if (isOperationDeferred(handlerOutcome)) {
            deferred = true;
            return;
          }
          cleanupSucceeded = true;
          if (isTerminalRuntimeOperationSnapshot(handlerOutcome)) {
            return;
          }
          if (!runtime.terminal && !runtime.cancellation.signal.aborted) {
            await op.complete(handlerOutcome);
          }
        },
      );
      startSpan?.end();
      await execution;
    } catch (cause) {
      unfinishedOutcome = "error";
      if (runtime.cancellation.signal.aborted) return;
      const error = annotateHandlerBoundaryError(cause, {
        operation: String(operation),
        requestId: operationContext.requestId,
        service: rt.host.name,
        contractId: rt.host.contractId,
        contractDigest: rt.host.contractDigest,
        traceId: operationContext.traceId,
      });
      recordOperationServiceError(error, {
        operation: String(operation),
        phase: "handler_throw",
      });
      try {
        await op.fail(error).take();
      } catch (failure) {
        recordOperationServiceError(failure, {
          operation: String(operation),
          phase: "failure_persist",
        });
      }
    } finally {
      startSpan?.end();
      rt.runningOperationHandlers.delete(runtime.id);
      // An unread stream must not hold the caller until grant expiry.
      transferSession?.release?.();
      if (cleanupSucceeded && !deferred) {
        try {
          await finalizeOperationCancellation(rt, runtime, fence);
        } catch (cause) {
          recordOperationServiceError(cause, {
            operation: String(operation),
            phase: "cancellation_persist",
          });
        }
      }
      if (!runtime.terminal && !deferred) {
        observation.finish(
          runtime.cancellation.signal.aborted && !runtime.cancelRequestedAt
            ? "lease_lost"
            : unfinishedOutcome,
        );
      }
    }
  };

  const scheduleHandler = (
    ...handlerArgs: Parameters<typeof executeHandler>
  ): Promise<void> => {
    const id = handlerArgs[0].id;
    const previous = rt.operationExecutions.get(id) ?? Promise.resolve();
    const next = previous
      .catch(() => {})
      .then(() => executeHandler(...handlerArgs));
    rt.operationExecutions.set(id, next);
    void next.then(
      () => {
        if (rt.operationExecutions.get(id) === next) {
          rt.operationExecutions.delete(id);
        }
      },
      (cause) => {
        if (rt.operationExecutions.get(id) === next) {
          rt.operationExecutions.delete(id);
        }
        recordOperationServiceError(cause, {
          operation: String(operation),
          phase: "handler_execution",
        });
      },
    );
    return next;
  };

  const startLeaseHeartbeat = (
    runtime: RuntimeOperationRecord,
    fence: RuntimeOperationFence,
  ) => {
    // A recovery still in flight when the service stopped must not
    // renew, or keep the process alive to try.
    if (rt.operationRecoveryAbort.signal.aborted) return;
    const stopHeartbeat = () => {
      clearInterval(leaseHeartbeat);
      rt.operationLeaseHeartbeats.delete(leaseHeartbeat);
    };
    const leaseHeartbeat = setInterval(() => {
      // Cancellation aborts the handler signal so cleanup can observe it,
      // but cleanup must keep renewing the lease until it finalizes. Only
      // a terminal operation, lost ownership (handled below) or stopping
      // the service ends renewal, matching the owner-continues-renewing
      // contract.
      if (runtime.terminal) {
        stopHeartbeat();
        return;
      }
      void rt
        .queueOperationFrame(runtime, async () => {
          let outcome = "error";
          try {
            for (let retry = 0; ; retry++) {
              const durable = await rt.host.loadOperationRecord(runtime.id);
              if (
                !durable ||
                durable.snapshot.state === "cancelled" ||
                rt.activeOperationFences.get(runtime.id) !== fence ||
                !rt.ownsOperation(durable, fence)
              ) {
                outcome = "lost";
                throw new Error("operation ownership lost");
              }
              runtime.revision = durable.revision;
              runtime.snapshot = durable.snapshot;
              runtime.cancelRequestedAt = durable.cancelRequestedAt;
              runtime.sequence = durable.sequence;
              runtime.signalSequence = durable.signalSequence;
              runtime.signals = durable.signals;
              runtime.leaseExpiresAt = new Date(
                Date.now() + 30_000,
              ).toISOString();
              try {
                await rt.host.saveOperationRecord(runtime);
                outcome = "ok";
                return;
              } catch (cause) {
                if (retry >= 3 || !isOperationRevisionConflict(cause)) {
                  outcome = isOperationRevisionConflict(cause)
                    ? "conflict"
                    : "error";
                  throw cause;
                }
              }
            }
          } finally {
            recordCatalogCounter("trellis.operation.ownership.events", 1, {
              "trellis.action": "renew",
              "trellis.outcome": outcome,
            });
          }
        })
        .catch(() => {
          runtime.cancellation.abort("operation ownership lost");
          if (rt.operations.get(runtime.id) === runtime) {
            rt.operations.delete(runtime.id);
          }
          rt.releaseOperationFence(runtime.id, fence);
          stopHeartbeat();
        });
    }, 10_000);
    rt.operationLeaseHeartbeats.add(leaseHeartbeat);
  };

  const watchCancellation = (
    runtime: RuntimeOperationRecord,
    fence: RuntimeOperationFence,
  ) => {
    if (
      rt.operationRecoveryAbort.signal.aborted ||
      runtime.terminal ||
      runtime.cancelRequestedAt
    ) {
      return;
    }
    const watchKey = `${runtime.id}:${fence.ownerInstanceId}:${fence.ownerConnectionId}:${fence.ownerEpoch}`;
    let reading = false;
    let stopped = false;
    let cleanupScheduled = false;
    let fallbackTimer: ReturnType<typeof setTimeout> | undefined;
    let unsubscribeRecord = () => {};
    let unsubscribeTransportClose = () => {};
    const stopWatch = () => {
      if (stopped) return;
      stopped = true;
      if (fallbackTimer !== undefined) {
        clearTimeout(fallbackTimer);
        fallbackTimer = undefined;
      }
      unsubscribeRecord();
      unsubscribeTransportClose();
      unsubscribeTransportClose = () => {};
      rt.operationWatchLostWaiters.delete(verifyAuthoritative);
      rt.operationRecoveryAbort.signal.removeEventListener("abort", stopWatch);
      runtime.cancellation.signal.removeEventListener("abort", onRuntimeAbort);
      if (rt.operationCancellationWatches.get(watchKey) === stopWatch) {
        rt.operationCancellationWatches.delete(watchKey);
      }
    };
    const handleRecord = (durable: DurableOperationRecord | null) => {
      if (
        stopped ||
        runtime.terminal ||
        cleanupScheduled ||
        rt.operationRecoveryAbort.signal.aborted
      ) {
        stopWatch();
        return;
      }
      if (!durable || !rt.ownsOperation(durable, fence)) {
        runtime.cancellation.abort("operation cancelled or ownership lost");
        stopWatch();
      } else if (durable.cancelRequestedAt) {
        runtime.cancelRequestedAt = durable.cancelRequestedAt;
        runtime.cancellation.abort("operation cancelled");
        cleanupScheduled = true;
        stopWatch();
        if (!rt.operationExecutions.has(runtime.id)) {
          void scheduleHandler(
            runtime,
            fence,
            runtime.caller,
            rt.operationTransferSessions.get(runtime.id),
            {},
            true,
          );
        }
      }
    };
    const verifyAuthoritative = () => {
      if (
        stopped ||
        reading ||
        runtime.terminal ||
        cleanupScheduled ||
        rt.operationRecoveryAbort.signal.aborted
      ) {
        return;
      }
      reading = true;
      void rt.host
        .loadOperationRecord(runtime.id)
        .then((durable) => handleRecord(durable))
        .catch(() => {
          runtime.cancellation.abort("operation state unavailable");
          if (!runtime.cancelRequestedAt) {
            rt.releaseOperationFence(runtime.id, fence);
          }
          stopWatch();
        })
        .finally(() => {
          reading = false;
        });
    };
    const onRuntimeAbort = () => {
      if (!runtime.cancelRequestedAt || runtime.terminal) {
        stopWatch();
      }
    };

    rt.operationCancellationWatches.set(watchKey, stopWatch);
    rt.operationRecoveryAbort.signal.addEventListener("abort", stopWatch, {
      once: true,
    });
    runtime.cancellation.signal.addEventListener("abort", onRuntimeAbort, {
      once: true,
    });
    unsubscribeRecord = subscribeOperationRecord(rt, runtime.id, (durable) => {
      if (!durable) {
        verifyAuthoritative();
        return;
      }
      if (durable.revision < runtime.revision && !durable.cancelRequestedAt) {
        return;
      }
      handleRecord(durable);
    });
    rt.operationWatchLostWaiters.add(verifyAuthoritative);
    const transportNc =
      rt.operationTransport.get(runtime.id)?.nc ?? rt.operationNats(runtime.id);
    unsubscribeTransportClose = watchOperationTransportClose(
      rt,
      transportNc,
      () => {
        if (!stopped && !runtime.terminal && !runtime.cancelRequestedAt) {
          verifyAuthoritative();
        }
      },
    );
    for (const index of rt.operationRecoveryIndexes) {
      const known = index.records.get(runtime.id);
      if (
        known &&
        (known.cancelRequestedAt || known.revision >= runtime.revision)
      ) {
        handleRecord(known);
        break;
      }
    }
    if (!stopped && rt.operationRecoveryIndexes.size === 0) {
      const scheduleFallback = () => {
        if (stopped || runtime.terminal || cleanupScheduled) return;
        fallbackTimer = setTimeout(() => {
          verifyAuthoritative();
          scheduleFallback();
        }, 250);
      };
      scheduleFallback();
    }
  };

  return { scheduleHandler, startLeaseHeartbeat, watchCancellation };
}
