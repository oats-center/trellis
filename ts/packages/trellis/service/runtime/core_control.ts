import type { Msg, NatsConnection } from "@nats-io/nats-core";
import { BaseError, err, isErr, ok, type Result } from "@oatscenter/result";
import type { VerifiedAuthority } from "../../auth/authority.ts";
import { type JsonValue, parseSchema } from "../../codec.ts";
import {
  AuthError,
  TransportError,
  UnexpectedError,
  ValidationError,
} from "../../errors/index.ts";
import {
  parseOperationWatchOpen,
  runDelayedOperationSource,
} from "../../live/operation_source.ts";
import { controlSubject as operationControlSubject } from "../../operations.ts";
import {
  type PermissionAtom,
  routeQueueGroup,
} from "../../participant_runtime/api.ts";
import { canonicalizeJson } from "../../participant_runtime/json.ts";
import {
  type RuntimeOperationControlRequest,
  type RuntimeOperationRecord,
  type RuntimeOperationSignal,
  type RuntimeOperationSnapshot,
  safeJson,
  type VerifiedCaller,
  verifyLocalAuthorization,
} from "../../session.ts";
import { recordCatalogCounter } from "../../telemetry/metrics.ts";
import type { TransportLease } from "../../transport/generations.ts";
import { newId, parseId } from "../../values.ts";
import type { CoreOperationContext } from "./core_context.ts";
import { resolveOperation } from "./core_recovery.ts";
import {
  createOperationIntakeQueue,
  isOperationRevisionConflict,
  type OperationLiveObservation,
  recordOperationServiceError,
  type RegisteredRuntimeOperationDesc,
} from "./core_support.ts";
import { requestOperationCancellation } from "./core_updates.ts";
import {
  createOperationLiveProvider,
  runOperationWatchSource,
} from "./core_watch.ts";

export async function acceptSignal(
  rt: CoreOperationContext,
  runtime: RuntimeOperationRecord,
  ctx: RegisteredRuntimeOperationDesc,
  control: Extract<RuntimeOperationControlRequest, { action: "signal" }>,
  requestId: string,
  retry = 0,
): Promise<
  Result<
    {
      kind: "signal-accepted";
      operationId: string;
      signal: string;
      signalSequence: number;
      acceptedAt: string;
      snapshot: RuntimeOperationSnapshot;
    },
    BaseError
  >
> {
  const durable = await rt.host.loadOperationRecord(runtime.id);
  if (!durable || durable.deploymentId !== rt.operationDeploymentId) {
    return err(rt.operationNotFoundError(runtime.id));
  }
  if (
    durable.snapshot.state === "completed" ||
    durable.snapshot.state === "failed" ||
    durable.snapshot.state === "cancelled"
  ) {
    return err(rt.operationAlreadyTerminalError(runtime));
  }
  const replay = durable.signals.find(
    (signal) => signal.requestId === requestId,
  );
  if (replay) {
    if (
      replay.signal !== control.signal ||
      canonicalizeJson((replay.input ?? null) as JsonValue) !==
        canonicalizeJson((control.input ?? null) as JsonValue)
    ) {
      return err(
        new ValidationError({
          errors: [
            {
              path: "/requestId",
              message:
                "Signal request id was already accepted with different input",
            },
          ],
        }),
      );
    }
    return ok({
      kind: "signal-accepted",
      operationId: runtime.id,
      signal: replay.signal,
      signalSequence: replay.sequence,
      acceptedAt: replay.acceptedAt,
      snapshot: durable.snapshot,
    });
  }
  if (durable.signals.length >= 100) {
    return err(
      new ValidationError({
        errors: [
          {
            path: "/signal",
            message: "Operation signal limit exceeded",
          },
        ],
      }),
    );
  }

  const descriptor = ctx.signals?.[control.signal];
  if (!descriptor) {
    return err(
      new ValidationError({
        errors: [
          {
            path: "/signal",
            message: `Unknown operation signal '${control.signal}'`,
          },
        ],
        context: { operation: runtime.operation, signal: control.signal },
      }),
    );
  }

  const input = control.input as JsonValue;
  const parsed = parseSchema(
    descriptor.input as Parameters<typeof parseSchema>[0],
    input,
  ).take();
  if (isErr(parsed)) {
    return err(parsed.error as ValidationError | UnexpectedError);
  }

  const encodedInput = new TextEncoder().encode(
    JSON.stringify(control.input ?? null),
  ).byteLength;
  if (encodedInput > 64 * 1024) {
    return err(
      new ValidationError({
        errors: [
          {
            path: "/input",
            message: "Operation signal payload exceeds 64 KiB",
          },
        ],
      }),
    );
  }

  const acceptedAt = new Date().toISOString();
  const signal: RuntimeOperationSignal = {
    operationId: runtime.id,
    sequence: durable.signalSequence + 1,
    requestId,
    signal: control.signal,
    ...(control.input !== undefined ? { input: control.input } : {}),
    acceptedAt,
    acknowledged: false,
  };
  const { invocationId, ...persisted } = durable;
  const staged: RuntimeOperationRecord = {
    ...runtime,
    ...persisted,
    id: invocationId,
    signalSequence: signal.sequence,
    signals: [...durable.signals, signal],
  };
  try {
    await rt.host.saveOperationRecord(staged);
  } catch (cause) {
    if (retry < 3 && isOperationRevisionConflict(cause)) {
      return await acceptSignal(
        rt,
        runtime,
        ctx,
        control,
        requestId,
        retry + 1,
      );
    }
    recordCatalogCounter("trellis.operation.ownership.events", 1, {
      "trellis.action": "control",
      "trellis.outcome": isOperationRevisionConflict(cause)
        ? "conflict"
        : "error",
    });
    throw cause;
  }
  runtime.revision = staged.revision;
  runtime.cancelRequestedAt = staged.cancelRequestedAt;
  runtime.signalSequence = staged.signalSequence;
  runtime.signals = staged.signals;
  recordCatalogCounter("trellis.operation.ownership.events", 1, {
    "trellis.action": "control",
    "trellis.outcome": "ok",
  });
  const result = ok(signal);
  for (const waiter of runtime.signalWaiters) {
    waiter(result);
  }

  return ok({
    kind: "signal-accepted",
    operationId: runtime.id,
    signal: signal.signal,
    signalSequence: signal.sequence,
    acceptedAt,
    snapshot: staged.snapshot,
  });
}

export async function authenticateOperationMessage(
  rt: CoreOperationContext,
  msg: Msg,
  ctx: RegisteredRuntimeOperationDesc,
  parseInput: boolean,
  permission: PermissionAtom = ctx.permissions.invoke,
  requiredCapabilities: readonly string[] = ctx.callerCapabilities ?? [],
): Promise<
  Result<
    {
      input: unknown;
      invocationId?: string;
      cancellationRequested?: boolean;
      caller: VerifiedCaller;
      sessionKey: string;
    },
    UnexpectedError | AuthError | ValidationError
  >
> {
  const auth = await verifyLocalAuthorization({
    kind: "request",
    cache: rt.host.auth.authorityOwner,
    message: msg,
    permission,
    requiredCapabilities,
  });
  const authValue = auth.take();
  if (isErr(authValue)) return err(authValue.error);
  await rt.host.rememberVerifiedRequest(msg, authValue, permission);
  const jsonData = safeJson(msg).take();
  if (isErr(jsonData)) return jsonData;

  let parsedInput: unknown;
  let invocationId: string | undefined;
  let cancellationRequested = false;
  if (parseInput) {
    if (
      !jsonData ||
      typeof jsonData !== "object" ||
      Array.isArray(jsonData) ||
      typeof (jsonData as Record<string, unknown>).invocationId !== "string" ||
      // An operation ID, with the operation prefix, as the Rust router and
      // the clients accept.
      isErr(
        parseId((jsonData as Record<string, string>).invocationId, "operation"),
      ) ||
      !("input" in jsonData)
    ) {
      return err(
        new ValidationError({
          errors: [
            {
              path: "",
              message:
                "Operation start requires an operation invocationId and input",
            },
          ],
        }),
      );
    }
    invocationId = (jsonData as Record<string, string>).invocationId;
    const cancellation = Reflect.get(jsonData, "cancellationRequested");
    if (cancellation !== undefined && typeof cancellation !== "boolean") {
      return err(
        new ValidationError({
          errors: [
            {
              path: "/cancellationRequested",
              message: "Cancellation intent must be a boolean",
            },
          ],
        }),
      );
    }
    cancellationRequested = cancellation === true;
    const parsedInputResult = parseSchema(
      ctx.input as Parameters<typeof parseSchema>[0],
      (jsonData as Record<string, JsonValue>).input,
    ).take();
    if (isErr(parsedInputResult)) {
      return err(parsedInputResult.error as ValidationError | UnexpectedError);
    }
    parsedInput = parsedInputResult;
  } else {
    parsedInput = jsonData;
  }

  if (cancellationRequested) {
    const cancellationAuth = await verifyLocalAuthorization({
      kind: "request",
      cache: rt.host.auth.authorityOwner,
      message: msg,
      permission: ctx.permissions?.cancel,
      requiredCapabilities: ctx.cancelCapabilities ?? [],
    });
    const cancellationValue = cancellationAuth.take();
    if (isErr(cancellationValue)) return err(cancellationValue.error);
  }

  return ok({
    input: parsedInput,
    ...(invocationId ? { invocationId } : {}),
    cancellationRequested,
    caller: authValue,
    sessionKey: authValue.sessionPublicKey,
  });
}

export async function ensureOperationControlLoop(
  rt: CoreOperationContext,
  operation: string,
  ctx: RegisteredRuntimeOperationDesc,
): Promise<void> {
  if (!rt.operationDeploymentId)
    throw new Error(
      "operation controls require their authenticated deployment",
    );
  const controlSubject = operationControlSubject(ctx, rt.operationDeploymentId);
  if (rt.mountedOperationControls.has(controlSubject)) {
    return;
  }
  const pending = rt.operationControlInstalls.get(controlSubject);
  if (pending) {
    await pending;
    return;
  }
  // Coalesce every concurrent install synchronously, before the first await,
  // so a second caller cannot build a duplicate intake queue, subscription, or
  // observation provider. A failed attempt clears the slot so a later caller
  // can retry.
  const done = Promise.withResolvers<void>();
  rt.operationControlInstalls.set(controlSubject, done.promise);
  try {
    const respondControlError = (msg: Msg, error: Error | BaseError) => {
      const trellisError =
        error instanceof BaseError
          ? error
          : new UnexpectedError({ cause: error });
      recordOperationServiceError(trellisError, {
        operation,
        phase: "control",
      });
      void rt.host.respondWithPayload(
        msg,
        JSON.stringify({
          kind: "error",
          error: rt.operationFailureData(msg.subject, trellisError),
        }),
        undefined,
        { responseKind: "success" },
      );
    };

    // Per-generation control intake: the control subscription is installed on
    // every admitted generation with a stable queue group, and its live
    // observation provider is built on that same receiving connection from the
    // generation's exact admitted context. Each control delivery holds that
    // generation's lease through handling; observation sessions take their own
    // pin through the provider host and keep the wildcard control subscription
    // alive until the generation physically retires.
    const controlIntake = createOperationIntakeQueue<{
      msg: Msg;
      providerPromise: Promise<OperationLiveObservation | undefined>;
      lease?: TransportLease;
    }>((delivery) => delivery.lease?.release());
    rt.operationIntakeClosers.add(() => controlIntake.close());
    const installControl = async (target: {
      id: number;
      nc: NatsConnection;
      contextDigest: string;
      retainAuthority?: () => VerifiedAuthority;
      lease?: () => TransportLease;
    }): Promise<{
      drain: () => Promise<void>;
      done: Promise<void>;
      dispose: () => Promise<void>;
    }> => {
      const controlSub = target.nc.subscribe(controlSubject, {
        queue: routeQueueGroup(controlSubject),
      });
      // Await full readiness before returning so the candidate cannot activate
      // with a half-installed control intake (the barrier flushes after this).
      let liveObservation: OperationLiveObservation | undefined;
      try {
        liveObservation = await createOperationLiveProvider(
          rt,
          ctx,
          {
            nc: target.nc,
            lease: target.lease,
            retainAuthority: target.retainAuthority,
          },
          async (controlMsg) => {
            const validated = await authenticateOperationMessage(
              rt,
              controlMsg,
              ctx,
              false,
              ctx.permissions?.observe,
              ctx.observeCapabilities ?? [],
            );
            const authenticated = validated.take();
            if (isErr(authenticated)) return undefined;
            return authenticated.caller;
          },
        );
      } catch (error) {
        // A generation-owned candidate must not activate with a half-built
        // observation provider. Retire the already-created control subscription
        // (and any wildcard controls the provider created before failing) and
        // rethrow so the candidate fails; a fixed connection keeps the
        // historical tolerant behavior.
        if (rt.host.adaptiveTransport) {
          await controlSub.drain().catch(() => undefined);
          throw error;
        }
        rt.log.warn(
          { error, operation: String(operation) },
          "Operation live observation unavailable",
        );
      }
      const providerPromise = Promise.resolve(liveObservation);
      const pump = (async () => {
        for await (const msg of controlSub) {
          let lease: TransportLease | undefined;
          if (target.lease) {
            try {
              lease = target.lease();
            } catch {
              respondControlError(
                msg,
                new UnexpectedError({
                  cause: new Error("operation control generation unavailable"),
                }),
              );
              continue;
            }
          }
          controlIntake.push({
            msg,
            providerPromise,
            ...(lease ? { lease } : {}),
          });
        }
      })();
      return {
        drain: () => controlSub.drain().catch(() => undefined),
        done: pump.then(() => undefined),
        dispose: async () => {
          await liveObservation?.close();
        },
      };
    };
    const controlLoop = (async () => {
      for await (const delivery of controlIntake) {
        const { msg, providerPromise } = delivery;
        const liveObservation = await providerPromise;
        const liveProvider = liveObservation?.provider;
        const request = safeJson(msg).take();
        if (isErr(request)) {
          respondControlError(msg, request.error);
          continue;
        }

        if (
          !request ||
          typeof request !== "object" ||
          !["get", "watch", "signal", "cancel"].includes(
            String((request as RuntimeOperationControlRequest).action),
          ) ||
          typeof (request as RuntimeOperationControlRequest).operationId !==
            "string" ||
          ((request as RuntimeOperationControlRequest).action === "signal" &&
            typeof (request as { signal?: unknown }).signal !== "string")
        ) {
          respondControlError(
            msg,
            new UnexpectedError({
              cause: new Error("Invalid operation control request"),
            }),
          );
          continue;
        }

        const control = request as RuntimeOperationControlRequest;
        if (control.action === "signal" && !ctx.signals?.[control.signal]) {
          respondControlError(
            msg,
            new ValidationError({
              errors: [
                {
                  path: "/signal",
                  message: `Unknown operation signal '${control.signal}'`,
                },
              ],
            }),
          );
          continue;
        }
        let permission = ctx.permissions?.observe;
        let capabilities = ctx.observeCapabilities ?? [];
        if (control.action === "cancel") {
          permission = ctx.permissions?.cancel;
          capabilities = ctx.cancelCapabilities ?? [];
        } else if (control.action === "signal") {
          permission = ctx.permissions?.control[control.signal];
          capabilities = ctx.controlCapabilities ?? [];
        }
        const validated = await authenticateOperationMessage(
          rt,
          msg,
          ctx,
          false,
          permission,
          capabilities,
        );
        const value = validated.take();
        if (isErr(value)) {
          respondControlError(msg, value.error);
          continue;
        }

        // Reads must not expose (or mutate) the execution's speculative
        // snapshot while a fenced persistence attempt is still in flight.
        if (control.action === "get" || control.action === "watch") {
          try {
            const durable = await rt.host.loadOperationRecord(
              control.operationId,
            );
            if (
              !durable ||
              durable.deploymentId !== rt.operationDeploymentId ||
              !rt.matchesOperationRoute(durable, operation, ctx, value.caller)
            ) {
              respondControlError(
                msg,
                rt.operationNotFoundError(control.operationId),
              );
              continue;
            }
            if (control.action === "get") {
              void rt.host.respondWithPayload(
                msg,
                JSON.stringify({
                  kind: "snapshot",
                  snapshot: durable.snapshot,
                }),
                undefined,
                { responseKind: "success" },
              );
              continue;
            }
            const opening = parseOperationWatchOpen(request);
            if (!opening) {
              respondControlError(
                msg,
                new TransportError({
                  code: "trellis.live.invalid_request",
                  message:
                    "Operation watch requires a live observation envelope.",
                  hint: "Use the live Operation watch client.",
                }),
              );
              continue;
            }
            if (!liveProvider) {
              respondControlError(
                msg,
                new AuthError({ reason: "authorization_unavailable" }),
              );
              continue;
            }
            await liveProvider.offer(
              msg,
              controlSubject.slice(0, -".control".length),
              opening.observation,
              {
                connectionId: value.caller.runtimeId,
                sessionKey: value.caller.sessionPublicKey,
                principalId: value.caller.principalId,
                binding: value.caller.binding,
                contextDigest: value.caller.authorityDigest,
              },
              async (session) => {
                await runDelayedOperationSource(
                  session,
                  async ({ callerAuthority, emit, signal }) => {
                    await runOperationWatchSource(rt, {
                      operation,
                      ctx,
                      operationId: opening.operationId,
                      includeUpdates: opening.includeUpdates,
                      caller: value.caller,
                      callerAuthority,
                      emit,
                      signal,
                    });
                  },
                );
              },
              "operation",
            );
          } catch (cause) {
            respondControlError(
              msg,
              cause instanceof Error ? cause : new Error(String(cause)),
            );
          }
          continue;
        }

        let runtime: RuntimeOperationRecord | null;
        try {
          runtime = await resolveOperation(rt, control.operationId);
        } catch (cause) {
          respondControlError(
            msg,
            cause instanceof Error ? cause : new Error(String(cause)),
          );
          continue;
        }
        if (!runtime) {
          respondControlError(
            msg,
            rt.operationNotFoundError(control.operationId),
          );
          continue;
        }

        if (!rt.matchesOperationRoute(runtime, operation, ctx, value.caller)) {
          respondControlError(
            msg,
            rt.operationNotFoundError(control.operationId),
          );
          continue;
        }
        if (control.action === "cancel") {
          if (runtime.terminal) {
            if (runtime.cancelRequestedAt) {
              void rt.host.respondWithPayload(
                msg,
                JSON.stringify({
                  kind: "snapshot",
                  snapshot: runtime.snapshot,
                }),
                undefined,
                { responseKind: "success" },
              );
              continue;
            }
            respondControlError(msg, rt.operationAlreadyTerminalError(runtime));
            continue;
          }
          // Cancellation continues after shared intake advances, so transfer
          // this delivery's receiving-generation lease through its final reply.
          const lease = delivery.lease;
          delivery.lease = undefined;
          const cancelTask = (async () => {
            try {
              const snapshot = await requestOperationCancellation(rt, runtime);
              void rt.host.respondWithPayload(
                msg,
                JSON.stringify({
                  kind: "snapshot",
                  snapshot,
                }),
                undefined,
                { responseKind: "success" },
              );
            } catch (cause) {
              respondControlError(msg, new UnexpectedError({ cause }));
            } finally {
              lease?.release();
            }
          })();
          rt.operationControlTasks.add(cancelTask);
          const forgetCancelTask = () =>
            rt.operationControlTasks.delete(cancelTask);
          void cancelTask.then(forgetCancelTask, forgetCancelTask);
          continue;
        }

        if (control.action === "signal") {
          if (!runtime) {
            respondControlError(
              msg,
              new UnexpectedError({
                cause: new Error("operation is not running in this process"),
              }),
            );
            continue;
          }

          try {
            const current = runtime;
            const accepted = await rt.queueOperationFrame(current, () =>
              acceptSignal(
                rt,
                current,
                ctx,
                control,
                msg.headers?.get("request-id") ?? newId("request"),
              ),
            );
            const acceptedValue = accepted.take();
            if (isErr(acceptedValue)) {
              respondControlError(msg, acceptedValue.error);
              continue;
            }
            void rt.host.respondWithPayload(
              msg,
              JSON.stringify(acceptedValue),
              undefined,
              { responseKind: "success" },
            );
          } catch (cause) {
            respondControlError(
              msg,
              cause instanceof Error ? cause : new Error(String(cause)),
            );
            continue;
          }
          continue;
        }

        respondControlError(
          msg,
          new UnexpectedError({
            cause: new Error(
              `Unknown operation control action '${control.action}' for '${operation}'`,
            ),
          }),
        );
      }
    })();
    rt.mountedOperationControls.set(controlSubject, {
      // Per-generation control subscriptions are retired by the generation
      // manager; shutdown ends the shared control consumer so `stop()` can
      // await it.
      unsubscribe: () => controlIntake.close(),
      loop: controlLoop,
    });
    // The control intake must be fully installed and ready before the caller
    // can rely on it, so this is awaited by the registration path (and by the
    // activation barrier for a new generation).
    if (rt.host.adaptiveTransport) {
      await rt.host.declareGenerationIntake(
        `operation:${operation}:control`,
        installControl,
      );
    } else {
      const installed = await installControl({
        id: 0,
        nc: rt.nats,
        contextDigest: rt.operationContextDigest(),
      });
      rt.operationIntakeDrains.add(installed.drain);
      // Fixed connections have no per-generation retirement, so dispose the
      // control intake and its observation provider (guards included) on stop
      // rather than leaking them.
      rt.operationIntakeDrains.add(installed.dispose);
    }
  } finally {
    rt.operationControlInstalls.delete(controlSubject);
    done.resolve();
  }
}
