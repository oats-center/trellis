import { createInbox, headers } from "@nats-io/nats-core";
import { Value } from "typebox/value";
import {
  AsyncResult,
  type BaseError,
  err,
  isErr,
  ok,
  type Result,
} from "@oatscenter/result";
import { encodeSchema, type JsonValue, parseSchema } from "../../codec.ts";
import {
  AuthError,
  OperationAlreadyTerminalError,
  OperationNotFoundError,
  type TransferError,
  UnexpectedError,
  ValidationError,
} from "../../errors/index.ts";
import { controlSubject as operationControlSubject } from "../../operations.ts";
import {
  buildRuntimeOperationSnapshot,
  isTerminalRuntimeOperationSnapshot,
  type OperationRuntimeHandle,
  type RuntimeOperationRecord,
  type RuntimeOperationSnapshot,
  type RuntimeOperationState,
} from "../../session.ts";
import {
  recordCatalogCounter,
  recordCatalogDuration,
  routeToken,
} from "../../telemetry/metrics.ts";
import { type FileInfo, FileInfoSchema } from "../../transfer.ts";
import { type CoreOperationContext, operationRef } from "./core_context.ts";
import {
  nextSignal,
  notifyOperationRecordChange,
  resolveOperation,
  signals,
} from "./core_recovery.ts";
import {
  isOperationRevisionConflict,
  operationOwnerFenceHolds,
  type RegisteredRuntimeOperationDesc,
  type RuntimeOperationFence,
} from "./core_support.ts";

export function applyOperationUpdate(
  rt: CoreOperationContext,
  runtime: RuntimeOperationRecord,
  fence: RuntimeOperationFence,
  state: RuntimeOperationState,
  opts: {
    patch?: Partial<RuntimeOperationSnapshot>;
    event: Record<string, unknown> & { type: string };
    uploadCommit?: { info: FileInfo; storageKey: string };
  },
): AsyncResult<RuntimeOperationSnapshot, BaseError> {
  return AsyncResult.from(
    (async () => {
      return await rt.queueOperationFrame(runtime, async () => {
        for (let retry = 0; ; retry++) {
          const durable = await rt.host.loadOperationRecord(runtime.id);
          if (!durable || !rt.ownsOperation(durable, fence)) {
            recordCatalogCounter("trellis.operation.ownership.events", 1, {
              "trellis.action": "control",
              "trellis.outcome": "lost",
            });
            runtime.cancellation.abort("operation ownership lost");
            return err(rt.operationAlreadyTerminalError(runtime));
          }
          if (
            durable.snapshot.state === "completed" ||
            durable.snapshot.state === "failed" ||
            durable.snapshot.state === "cancelled" ||
            durable.cancelRequestedAt ||
            runtime.cancellation.signal.aborted
          ) {
            recordCatalogCounter("trellis.operation.ownership.events", 1, {
              "trellis.action": "control",
              "trellis.outcome": "rejected",
            });
            return err(rt.operationAlreadyTerminalError(runtime));
          }
          runtime.revision = durable.revision;
          runtime.snapshot = durable.snapshot;
          runtime.sequence = durable.sequence + 1;
          runtime.signalSequence = durable.signalSequence;
          runtime.signals = durable.signals;
          runtime.uploadState = durable.uploadState;
          if (opts.uploadCommit && durable.uploadState?.state === "streaming") {
            // A verified stream records its delivery; nothing is staged, so
            // the grant carries no committed object for recovery to open.
            runtime.uploadState = {
              stagingKey: "",
              state: "streamed",
              fileInfo: opts.uploadCommit.info,
              size: opts.uploadCommit.info.size,
              digest: opts.uploadCommit.info.digest,
              updatedAt: opts.uploadCommit.info.updatedAt,
              contentType: opts.uploadCommit.info.contentType,
            };
          } else if (opts.uploadCommit) {
            if (!durable.transferGrant) {
              throw new Error("operation upload grant is missing");
            }
            runtime.transferGrant = { ...durable.transferGrant };
            Reflect.set(
              runtime.transferGrant,
              "committed",
              opts.uploadCommit.info,
            );
            runtime.uploadState = {
              stagingKey: opts.uploadCommit.storageKey,
              state: "committed",
              fileInfo: opts.uploadCommit.info,
              size: opts.uploadCommit.info.size,
              digest: opts.uploadCommit.info.digest,
              updatedAt: opts.uploadCommit.info.updatedAt,
              contentType: opts.uploadCommit.info.contentType,
            };
          }
          runtime.leaseExpiresAt = new Date(Date.now() + 30_000).toISOString();
          runtime.snapshot = buildRuntimeOperationSnapshot(
            runtime,
            state,
            opts.patch,
          );
          runtime.terminal =
            state === "completed" ||
            state === "failed" ||
            state === "cancelled";
          try {
            await rt.host.saveOperationRecord(runtime);
            recordCatalogCounter("trellis.operation.ownership.events", 1, {
              "trellis.action": "control",
              "trellis.outcome": "ok",
            });
            break;
          } catch (cause) {
            if (retry >= 3 || !isOperationRevisionConflict(cause)) {
              recordCatalogCounter("trellis.operation.ownership.events", 1, {
                "trellis.action": "control",
                "trellis.outcome": isOperationRevisionConflict(cause)
                  ? "conflict"
                  : "error",
              });
              runtime.cancellation.abort("operation ownership lost");
              throw cause;
            }
          }
        }

        if (runtime.terminal) {
          const observation = rt.executionObservations.get(runtime);
          if (
            observation &&
            observation.fence.ownerInstanceId === fence.ownerInstanceId &&
            observation.fence.ownerConnectionId === fence.ownerConnectionId &&
            observation.fence.ownerEpoch === fence.ownerEpoch &&
            (state === "completed" ||
              state === "failed" ||
              state === "cancelled")
          )
            observation.finish(state);
          rt.releaseOperationFence(runtime.id, fence);
          rt.rejectSignalWaiters(runtime);
          if (rt.operations.get(runtime.id) === runtime) {
            rt.operations.delete(runtime.id);
          }
        }

        return ok(runtime.snapshot);
      });
    })(),
  );
}

export function operationUploadPersistence(
  rt: CoreOperationContext,
  getRuntime: () => RuntimeOperationRecord,
  getFence: () => RuntimeOperationFence,
  stream = false,
) {
  type Progress = NonNullable<RuntimeOperationSnapshot["transfer"]>;
  let latest: Progress | undefined;
  let persistedBytes = 0;
  // Keep the first checkpoint prompt, then coalesce direct stream progress.
  let checkpointStep = 1024 * 1024;
  let pendingSince: number | undefined;
  let timer: ReturnType<typeof setTimeout> | undefined;
  let worker: Promise<void> | undefined;
  let failure: unknown;
  let stopped = false;
  const drain = () => {
    if (worker || stopped || failure) return;
    if (timer !== undefined) clearTimeout(timer);
    timer = undefined;
    worker = (async () => {
      while (!stopped && latest && latest.transferredBytes > persistedBytes) {
        const remaining =
          250 - (performance.now() - (pendingSince ?? performance.now()));
        if (
          latest.transferredBytes - persistedBytes < checkpointStep &&
          remaining > 0
        ) {
          timer = setTimeout(drain, remaining);
          return;
        }
        const progress = latest;
        pendingSince = undefined;
        const result = await applyOperationUpdate(
          rt,
          getRuntime(),
          getFence(),
          "pending",
          {
            patch: { transfer: progress },
            event: { type: "transfer", transfer: progress },
          },
        ).take();
        if (isErr(result)) throw result.error;
        persistedBytes = progress.transferredBytes;
        if (stream) checkpointStep = 16 * 1024 * 1024;
        rt.log.debug(
          {
            operationId: getRuntime().id,
            transferredBytes: persistedBytes,
            revision: result.revision,
          },
          "Operation upload progress checkpoint written",
        );
        if (latest.transferredBytes <= persistedBytes) {
          pendingSince = undefined;
        }
      }
    })()
      .catch((cause) => {
        failure = cause;
        rt.log.error(
          { cause, operationId: getRuntime().id },
          "Operation upload progress persistence failed",
        );
        getRuntime().cancellation.abort(
          "operation upload progress persistence failed",
        );
      })
      .finally(() => {
        worker = undefined;
        if (
          !stopped &&
          latest &&
          latest.transferredBytes > persistedBytes &&
          (timer === undefined ||
            latest.transferredBytes - persistedBytes >= checkpointStep)
        )
          drain();
      });
  };
  const stop = () => {
    stopped = true;
    if (timer !== undefined) clearTimeout(timer);
    timer = undefined;
  };
  let listening = false;
  return {
    onProgress: (progress: Progress) => {
      rt.log.debug(
        {
          operationId: getRuntime().id,
          transferredBytes: progress.transferredBytes,
          chunkIndex: progress.chunkIndex,
        },
        "Operation upload consumed progress submitted",
      );
      if (
        stopped ||
        (latest && progress.transferredBytes <= latest.transferredBytes)
      )
        return;
      if (!listening) {
        getRuntime().cancellation.signal.addEventListener("abort", stop, {
          once: true,
        });
        listening = true;
      }
      latest = progress;
      pendingSince ??= performance.now();
      drain();
    },
    commit: async (
      stored: { info: FileInfo; storageKey: string },
      progress: NonNullable<RuntimeOperationSnapshot["transfer"]>,
    ) => {
      stop();
      await worker;
      getRuntime().cancellation.signal.removeEventListener("abort", stop);
      if (failure) throw failure;
      if (progress.transferredBytes !== stored.info.size) {
        throw new Error(
          "final operation upload progress does not match stored size",
        );
      }
      // One fenced CAS flushes exact progress, the commit metadata, and the
      // handler-runnable snapshot before the transfer sends committed.
      const result = await applyOperationUpdate(
        rt,
        getRuntime(),
        getFence(),
        "running",
        {
          patch: { transfer: progress },
          event: { type: "transfer", transfer: progress },
          uploadCommit: { info: stored.info, storageKey: stored.storageKey },
        },
      ).take();
      if (isErr(result)) throw result.error;
    },
    onError: async (_error: TransferError) => {
      stop();
      await worker;
      const runtime = getRuntime();
      runtime.cancellation.signal.removeEventListener("abort", stop);
      // A stream's handler is already running and sees the failure as a
      // stream error; it, not lease expiry, decides the outcome.
      if (stream) return;
      await rt.queueOperationFrame(runtime, async () => {
        const durable = await rt.host.loadOperationRecord(runtime.id);
        if (
          !durable ||
          !rt.ownsOperation(durable, getFence()) ||
          isTerminalRuntimeOperationSnapshot(durable.snapshot) ||
          durable.cancelRequestedAt
        )
          return;
        // Even a committed upload needs a new execution after its failed CAS
        // response aborted this attempt. Preserve its durable staging locator,
        // expire ownership, and let ordinary recovery reopen it. Business
        // cancellation above retains ownership for handler cleanup.
        runtime.revision = durable.revision;
        runtime.snapshot = durable.snapshot;
        runtime.transferGrant = durable.transferGrant;
        runtime.uploadState = durable.uploadState;
        runtime.sequence = durable.sequence;
        runtime.signalSequence = durable.signalSequence;
        runtime.signals = durable.signals;
        runtime.leaseExpiresAt = new Date().toISOString();
        await rt.host.saveOperationRecord(runtime);
        runtime.cancellation.abort("operation upload interrupted");
        rt.releaseOperationFence(runtime.id, getFence());
      });
    },
    reconcileCommit: async (storageKey: string, transferId: string) => {
      const runtime = getRuntime();
      const durable = await rt.host.loadOperationRecord(runtime.id);
      if (!durable) return undefined;
      const committed =
        durable.transferGrant &&
        Reflect.get(durable.transferGrant, "committed");
      if (
        durable.uploadState?.stagingKey === storageKey &&
        durable.transferGrant?.transferId === transferId &&
        Value.Check(FileInfoSchema, committed)
      )
        return true;
      // An unchanged read cannot rule out an in-flight CAS. Only a newer
      // uncommitted revision fences that write; unknown/corrupt commit state
      // retains bytes rather than deleting a potentially committed object.
      return committed === undefined && durable.revision > runtime.revision
        ? false
        : undefined;
    },
  };
}

export function applyOwnedOperationUpdate(
  rt: CoreOperationContext,
  operationId: string,
  state: RuntimeOperationState,
  opts: {
    patch?: Partial<RuntimeOperationSnapshot>;
    /** The failure to record, logged under its caller's reference. */
    failure?: BaseError;
    event: Record<string, unknown> & { type: string };
  },
): AsyncResult<RuntimeOperationSnapshot, BaseError> {
  return AsyncResult.from(
    (async () => {
      const runtime = await resolveOperation(rt, operationId);
      if (!runtime) return err(rt.operationNotFoundError(operationId));
      const fence = rt.activeOperationFences.get(operationId);
      if (!fence) return err(rt.operationNotFoundError(operationId));
      const { failure, ...update } = opts;
      return await applyOperationUpdate(
        rt,
        runtime,
        fence,
        state,
        failure === undefined
          ? update
          : {
              ...update,
              patch: {
                ...update.patch,
                error: rt.operationFailureData(operationId, failure, runtime),
              },
            },
      );
    })(),
  );
}

export async function requestOperationCancellation(
  rt: CoreOperationContext,
  runtime: RuntimeOperationRecord,
  admission = false,
  fence?: RuntimeOperationFence,
): Promise<RuntimeOperationSnapshot> {
  // Join the same per-operation frame queue as progress/complete/fail so a
  // cancellation request and a handler completion cannot interleave on the
  // shared mutable record and persist a logically inconsistent combination.
  await rt.queueOperationFrame(runtime, async () => {
    for (let retry = 0; ; retry++) {
      const durable = await rt.host.loadOperationRecord(runtime.id);
      if (!durable) throw rt.operationNotFoundError(runtime.id);
      if (
        fence &&
        (rt.activeOperationFences.get(runtime.id) !== fence ||
          !rt.ownsOperation(durable, fence))
      ) {
        throw rt.operationNotFoundError(runtime.id);
      }
      runtime.revision = durable.revision;
      runtime.snapshot = durable.snapshot;
      runtime.terminal = isTerminalRuntimeOperationSnapshot(durable.snapshot);
      if (runtime.terminal) {
        if (!admission && !durable.cancelRequestedAt) {
          throw rt.operationAlreadyTerminalError(runtime);
        }
        runtime.cancelRequestedAt = durable.cancelRequestedAt;
        break;
      }
      if (durable.cancelRequestedAt) {
        runtime.cancelRequestedAt = durable.cancelRequestedAt;
        break;
      }
      runtime.sequence = durable.sequence + 1;
      runtime.signalSequence = durable.signalSequence;
      runtime.signals = durable.signals;
      runtime.ownerInstanceId = durable.ownerInstanceId;
      runtime.ownerConnectionId = durable.ownerConnectionId;
      runtime.ownerEpoch = durable.ownerEpoch;
      runtime.transferGrant = durable.transferGrant;
      runtime.uploadState = durable.uploadState;
      runtime.leaseExpiresAt = durable.leaseExpiresAt;
      runtime.cancelRequestedAt = new Date().toISOString();
      runtime.snapshot = buildRuntimeOperationSnapshot(
        runtime,
        runtime.snapshot.state,
        { updatedAt: runtime.cancelRequestedAt },
      );
      try {
        await rt.host.saveOperationRecord(runtime);
        recordCatalogCounter("trellis.operation.ownership.events", 1, {
          "trellis.action": "control",
          "trellis.outcome": "ok",
        });
        notifyOperationRecordChange(rt, runtime.id, {
          invocationId: runtime.id,
          deploymentId: runtime.deploymentId,
          callerSessionKey: runtime.callerSessionKey,
          invocationDigest: runtime.invocationDigest,
          caller: runtime.caller,
          creatorPrincipalId: runtime.creatorPrincipalId,
          creatorBinding: runtime.creatorBinding,
          apiId: runtime.apiId,
          operation: runtime.operation,
          input: runtime.input,
          ...(runtime.telemetry ? { telemetry: runtime.telemetry } : {}),
          revision: runtime.revision,
          ownerInstanceId: runtime.ownerInstanceId,
          ownerConnectionId: runtime.ownerConnectionId,
          ownerEpoch: runtime.ownerEpoch,
          leaseExpiresAt: runtime.leaseExpiresAt,
          ...(runtime.cancelRequestedAt
            ? { cancelRequestedAt: runtime.cancelRequestedAt }
            : {}),
          ...(runtime.transferGrant
            ? { transferGrant: runtime.transferGrant }
            : {}),
          ...(runtime.uploadState ? { uploadState: runtime.uploadState } : {}),
          sequence: runtime.sequence,
          signalSequence: runtime.signalSequence,
          signals: runtime.signals,
          snapshot: runtime.snapshot,
        });
        break;
      } catch (cause) {
        if (retry >= 3 || !isOperationRevisionConflict(cause)) throw cause;
      }
    }
  });
  runtime.cancellation.abort("operation cancelled");
  const durable = await rt.host.loadOperationRecord(runtime.id);
  if (!durable) throw rt.operationNotFoundError(runtime.id);
  return durable.snapshot;
}

export function requestOwnedOperationCancellation(
  rt: CoreOperationContext,
  runtime: RuntimeOperationRecord,
  fence: RuntimeOperationFence,
): AsyncResult<RuntimeOperationSnapshot, BaseError> {
  return AsyncResult.from(
    (async () => {
      const durable = await rt.host.loadOperationRecord(runtime.id);
      if (
        !durable ||
        rt.activeOperationFences.get(runtime.id) !== fence ||
        !rt.ownsOperation(durable, fence)
      )
        return err(rt.operationNotFoundError(runtime.id));
      try {
        return ok(
          await requestOperationCancellation(rt, runtime, false, fence),
        );
      } catch (cause) {
        if (
          cause instanceof OperationAlreadyTerminalError ||
          cause instanceof OperationNotFoundError
        )
          return err(cause);
        return err(new UnexpectedError({ cause }));
      }
    })(),
  );
}

export async function finalizeOperationCancellation(
  rt: CoreOperationContext,
  runtime: RuntimeOperationRecord,
  fence: RuntimeOperationFence,
): Promise<void> {
  await rt.queueOperationFrame(runtime, async () => {
    if (rt.runningOperationHandlers.has(runtime.id)) return;
    for (let retry = 0; ; retry++) {
      const durable = await rt.host.loadOperationRecord(runtime.id);
      if (
        !durable ||
        !rt.ownsOperation(durable, fence) ||
        !durable.cancelRequestedAt ||
        isTerminalRuntimeOperationSnapshot(durable.snapshot)
      )
        return;
      runtime.revision = durable.revision;
      runtime.cancelRequestedAt = durable.cancelRequestedAt;
      runtime.sequence = durable.sequence + 1;
      runtime.leaseExpiresAt = new Date(Date.now() + 30_000).toISOString();
      runtime.snapshot = buildRuntimeOperationSnapshot(runtime, "cancelled", {
        completedAt: new Date().toISOString(),
      });
      runtime.terminal = true;
      try {
        await rt.host.saveOperationRecord(runtime);
        rt.log.debug(
          {
            operationId: runtime.id,
            ...fence,
            revision: runtime.snapshot.revision,
          },
          "Operation cancellation durably finalized",
        );
        recordCatalogDuration(
          "trellis.operation.cancellation.cleanup.duration",
          Math.max(0, Date.now() - Date.parse(durable.cancelRequestedAt)),
          { "trellis.route": routeToken("operation", runtime.operation) },
        );
        rt.releaseOperationFence(runtime.id, fence);
        rt.rejectSignalWaiters(runtime);
        rt.executionObservations.get(runtime)?.finish("cancelled");
        if (rt.operations.get(runtime.id) === runtime) {
          rt.operations.delete(runtime.id);
        }
        return;
      } catch (cause) {
        if (retry >= 3 || !isOperationRevisionConflict(cause)) throw cause;
      }
    }
  });
}

export function emitOperationUpdate(
  rt: CoreOperationContext,
  runtime: RuntimeOperationRecord,
  fence: RuntimeOperationFence,
  ctx: RegisteredRuntimeOperationDesc,
  update: unknown,
): Promise<Result<void, BaseError>> {
  return rt.queueOperationFrame(runtime, async () => {
    const durable = await rt.host.loadOperationRecord(runtime.id);
    if (
      runtime.terminal ||
      runtime.cancellation.signal.aborted ||
      !durable ||
      durable.cancelRequestedAt ||
      durable.snapshot.state === "cancelled" ||
      !rt.ownsOperation(durable, fence)
    ) {
      runtime.cancellation.abort("operation cancelled or ownership lost");
      return err(rt.operationAlreadyTerminalError(runtime));
    }
    if (ctx.update === undefined) {
      return err(
        new ValidationError({
          errors: [
            {
              path: "/",
              message: `Operation '${runtime.operation}' does not declare updates`,
            },
          ],
          context: { operation: runtime.operation },
        }),
      );
    }
    const parsed = encodeOperationValue(ctx, "update", update).take();
    if (isErr(parsed)) return parsed;

    const key = `${runtime.id}:${fence.ownerEpoch}`;
    const sequence = (rt.operationUpdateSequences.get(key) ?? 0) + 1;
    rt.operationUpdateSequences.set(key, sequence);
    const metadata = headers();
    const occurredAt = new Date().toISOString();
    const boundSubject = operationControlSubject(
      ctx,
      rt.operationDeploymentId ?? "",
    ).slice(0, -".control".length);
    const subject = `${boundSubject}.updates.${runtime.id}`;
    const payload = JSON.stringify({
      operationId: runtime.id,
      apiId: runtime.apiId,
      operation: runtime.operation,
      deploymentId: rt.operationDeploymentId,
      ownerExecutorId: fence.ownerInstanceId,
      ownerConnectionId: runtime.ownerConnectionId,
      ownerEpoch: String(fence.ownerEpoch),
      sequence: String(sequence),
      occurredAt,
      update: parsed,
    });
    const contextDigest =
      typeof rt.host.auth.contextDigest === "function"
        ? rt.host.auth.contextDigest()
        : rt.host.auth.contextDigest;
    const cache = rt.host.auth.authorityOwner;
    if (!contextDigest || !cache) {
      return err(new AuthError({ reason: "authorization_unavailable" }));
    }
    const own = cache.own();
    let reply: string;
    try {
      reply = createInbox(own.authority.inboxPrefix);
    } finally {
      own.release();
    }
    const authorization = await rt.host.createRequestProof(
      subject,
      payload,
      reply,
      ctx.permissions.observe,
      "provider",
    );
    metadata.set("proof", authorization.proof);
    metadata.set(
      "Trellis-Session-Request",
      JSON.stringify(authorization.request),
    );
    metadata.set("iat", String(authorization.iat));
    metadata.set("request-id", authorization.requestId);
    metadata.set("authorization-context", authorization.contextDigest);
    metadata.set("session-key", rt.host.auth.sessionKey);
    metadata.set("Trellis-Api-Generation", authorization.request.apiGeneration);
    metadata.set(
      "Trellis-Accepted-Revision",
      authorization.request.acceptedRevision,
    );
    // Publish on the receiving generation so an observation opened on that
    // generation keeps seeing transient updates after a newer generation
    // takes over new intake.
    const transportNats = rt.operationNats(runtime.id);
    await transportNats.publish(subject, payload, {
      headers: metadata,
      reply,
    });
    await transportNats.flush();
    rt.log.debug(
      {
        operationId: runtime.id,
        operation: runtime.operation,
        ownerExecutorId: fence.ownerInstanceId,
        ownerConnectionId: runtime.ownerConnectionId,
        ownerEpoch: fence.ownerEpoch,
        sequence,
        subject,
        reply,
      },
      "Published transient operation update",
    );
    return ok(undefined);
  });
}

export function encodeOperationValue(
  ctx: RegisteredRuntimeOperationDesc,
  kind: "progress" | "update" | "output",
  value: unknown,
): Result<unknown, BaseError> {
  const schema =
    kind === "progress"
      ? ctx.progress
      : kind === "update"
        ? ctx.update
        : ctx.output;
  if (schema === undefined) return ok(value);
  try {
    if (
      schema &&
      typeof schema === "object" &&
      typeof Reflect.get(schema, "encode") === "function"
    ) {
      return ok(Reflect.get(schema, "encode").call(schema, value));
    }
    const encoded = encodeSchema(
      schema as Parameters<typeof encodeSchema>[0],
      value,
    ).take();
    return isErr(encoded) ? encoded : ok(JSON.parse(encoded));
  } catch (cause) {
    return err(new UnexpectedError({ cause }));
  }
}

export function decodeOperationValue(
  ctx: RegisteredRuntimeOperationDesc,
  kind: "progress" | "update" | "output",
  value: unknown,
): Result<unknown, BaseError> {
  const schema =
    kind === "progress"
      ? ctx.progress
      : kind === "update"
        ? ctx.update
        : ctx.output;
  if (schema === undefined) return ok(value);
  try {
    if (
      schema &&
      typeof schema === "object" &&
      typeof Reflect.get(schema, "decode") === "function"
    ) {
      return ok(Reflect.get(schema, "decode").call(schema, value));
    }
    return parseSchema(
      schema as Parameters<typeof parseSchema>[0],
      value as JsonValue,
    );
  } catch (cause) {
    return err(new UnexpectedError({ cause }));
  }
}

export function applyControlledOperationUpdate(
  rt: CoreOperationContext,
  runtime: RuntimeOperationRecord,
  fence: RuntimeOperationFence,
  ctx: RegisteredRuntimeOperationDesc,
  state: RuntimeOperationState,
  opts: {
    patch?: Partial<RuntimeOperationSnapshot>;
    event: Record<string, unknown> & { type: string };
  },
): AsyncResult<RuntimeOperationSnapshot, BaseError> {
  return AsyncResult.from(
    (async () => {
      if (!operationOwnerFenceHolds(runtime, fence)) {
        recordCatalogCounter("trellis.operation.ownership.events", 1, {
          "trellis.action": "control",
          "trellis.outcome": "lost",
        });
        return err(
          new UnexpectedError({
            cause: new Error("operation update rejected by owner fence"),
          }),
        );
      }
      runtime.leaseExpiresAt = new Date(Date.now() + 30_000).toISOString();
      if (opts.patch?.progress !== undefined) {
        const parsed = encodeOperationValue(
          ctx,
          "progress",
          opts.patch.progress,
        ).take();
        if (isErr(parsed)) return parsed;
        opts.patch.progress = parsed;
        if ("progress" in opts.event) opts.event.progress = parsed;
      }
      if (opts.patch?.output !== undefined) {
        const parsed = encodeOperationValue(
          ctx,
          "output",
          opts.patch.output,
        ).take();
        if (isErr(parsed)) return parsed;
        opts.patch.output = parsed;
      }
      return await applyOperationUpdate(rt, runtime, fence, state, opts);
    })(),
  );
}

export function acknowledgeSignal(
  rt: CoreOperationContext,
  runtime: RuntimeOperationRecord,
  fence: RuntimeOperationFence,
  sequence: number,
): AsyncResult<void, BaseError> {
  return AsyncResult.from(
    (async () => {
      return await rt.queueOperationFrame(runtime, async () => {
        for (let retry = 0; ; retry++) {
          const durable = await rt.host.loadOperationRecord(runtime.id);
          if (
            !durable ||
            !rt.ownsOperation(durable, fence) ||
            durable.snapshot.state === "completed" ||
            durable.snapshot.state === "failed" ||
            durable.snapshot.state === "cancelled" ||
            durable.cancelRequestedAt
          ) {
            runtime.cancellation.abort("operation ownership lost");
            return err(rt.operationAlreadyTerminalError(runtime));
          }
          runtime.revision = durable.revision;
          runtime.snapshot = durable.snapshot;
          runtime.sequence = durable.sequence;
          runtime.signalSequence = durable.signalSequence;
          runtime.signals = durable.signals;
          const signal = runtime.signals.find(
            (item) => item.sequence === sequence,
          );
          if (!signal) {
            return err(
              new ValidationError({
                errors: [
                  {
                    path: "/sequence",
                    message: `Operation signal ${sequence} was not found`,
                  },
                ],
              }),
            );
          }
          if (signal.acknowledged) return ok(undefined);
          signal.acknowledged = true;
          try {
            await rt.host.saveOperationRecord(runtime);
            recordCatalogCounter("trellis.operation.ownership.events", 1, {
              "trellis.action": "control",
              "trellis.outcome": "ok",
            });
            return ok(undefined);
          } catch (cause) {
            if (retry >= 3 || !isOperationRevisionConflict(cause)) {
              recordCatalogCounter("trellis.operation.ownership.events", 1, {
                "trellis.action": "control",
                "trellis.outcome": isOperationRevisionConflict(cause)
                  ? "conflict"
                  : "error",
              });
              runtime.cancellation.abort("operation ownership lost");
              throw cause;
            }
          }
        }
      });
    })(),
  );
}

export function controlOperation(
  rt: CoreOperationContext,
  operation: string,
  ctx: RegisteredRuntimeOperationDesc,
  operationId: string,
): AsyncResult<OperationRuntimeHandle<unknown, unknown, BaseError>, BaseError> {
  return AsyncResult.from(
    (async () => {
      const runtime = await resolveOperation(rt, operationId);
      if (!runtime) {
        return err(rt.operationNotFoundError(operationId));
      }
      if (!rt.matchesOperationRoute(runtime, operation, ctx)) {
        return err(rt.operationNotFoundError(operationId));
      }
      const fence = rt.activeOperationFences.get(operationId);
      if (!fence) return err(rt.operationNotFoundError(operationId));
      return ok(makeControlledOperation(rt, runtime, fence, ctx));
    })(),
  );
}

export function makeControlledOperation(
  rt: CoreOperationContext,
  runtime: RuntimeOperationRecord,
  fence: RuntimeOperationFence,
  ctx: RegisteredRuntimeOperationDesc,
): OperationRuntimeHandle<unknown, unknown, BaseError> {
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
        patch: { output: value },
        event: { type: "completed" },
      }),
    fail: (error: BaseError) =>
      applyControlledOperationUpdate(rt, runtime, fence, ctx, "failed", {
        patch: {
          error: rt.operationFailureData(runtime.id, error, runtime),
        },
        event: { type: "failed" },
      }),
    cancel: () => requestOwnedOperationCancellation(rt, runtime, fence),
    attach: (job: { wait(): AsyncResult<unknown, BaseError> }) =>
      AsyncResult.from(
        (async () => {
          const waited = await job.wait();
          const waitedValue = waited.take();
          if (isErr(waitedValue)) {
            return err(new UnexpectedError({ cause: waitedValue.error }));
          }

          const finalRuntime = await resolveOperation(rt, runtime.id);
          if (!finalRuntime || !finalRuntime.terminal) {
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
}
