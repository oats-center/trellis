import type { Msg, NatsConnection } from "@nats-io/nats-core";
import { Value } from "typebox/value";
import {
  AsyncResult,
  type BaseError,
  err,
  isErr,
  ok,
} from "@oatscenter/result";
import { transferConstants } from "../../auth/protocol_wasm.ts";
import { base64urlEncode, utf8 } from "../../auth/utils.ts";
import type { JsonValue } from "../../codec.ts";
import {
  OperationNotFoundError,
  UnexpectedError,
  ValidationError,
} from "../../errors/index.ts";
import {
  controlSubject as operationControlSubject,
  operationStartSubject,
} from "../../operations.ts";
import { routeQueueGroup } from "../../participant_runtime/api.ts";
import { digestJson } from "../../participant_runtime/json.ts";
import {
  type DurableOperationRecord,
  type OperationRegistration,
  type RuntimeOperationAcceptedEnvelope,
  type RuntimeOperationRecord,
} from "../../session.ts";
import {
  validateTraceparent,
  validateTracestate,
} from "../../telemetry/carrier.ts";
import { recordCatalogCounter, routeToken } from "../../telemetry/metrics.ts";
import { FileInfoSchema } from "../../transfer.ts";
import type { TransportLease } from "../../transport/generations.ts";
import type { CoreOperationContext } from "./core_context.ts";
import {
  authenticateOperationMessage,
  ensureOperationControlLoop,
} from "./core_control.ts";
import {
  createOperationExecutionHelpers,
  type MountedOperationHandler,
} from "./core_execute.ts";
import {
  acquireOperation,
  ensureOperationRecovery,
  pinRecoveredOperation,
  resolveOperation,
} from "./core_recovery.ts";
import {
  createOperationIntakeQueue,
  isOperationRevisionConflict,
  type OperationIntakeDelivery,
  recordOperationServiceError,
  type RegisteredRuntimeOperationDesc,
  type RuntimeOperationTransferSession,
  traceIdFromTraceparent,
} from "./core_support.ts";
import {
  applyOperationUpdate,
  controlOperation,
  operationUploadPersistence,
  requestOperationCancellation,
} from "./core_updates.ts";

export function createOperationHandle(
  rt: CoreOperationContext,
  operationName: string,
): OperationRegistration<unknown, unknown, unknown, undefined, BaseError> {
  const ctx = rt.host.api["operations"]?.[
    operationName as keyof typeof rt.host.api.operations
  ] as RegisteredRuntimeOperationDesc | undefined;
  if (!ctx) {
    throw new Error(
      `Unknown operation '${operationName}'. Did you forget to include its API module?`,
    );
  }
  const permission = ctx.permissions.invoke;
  const operation = `${permission.apiId}@${permission.apiVersion}:operation:${permission.surfaceName}`;
  const route = routeToken("operation", operation);
  const own = rt.host.auth.authorityOwner?.own();
  const binding = own?.authority.binding;
  own?.release();
  if (
    binding?.kind !== "service" ||
    binding.deploymentId !== rt.operationDeploymentId
  ) {
    throw new Error(
      "operation providers require their authenticated service deployment",
    );
  }
  const deploymentId = binding.deploymentId;

  return {
    control: (operationId) =>
      AsyncResult.from(
        (async () => {
          await ensureOperationControlLoop(rt, String(operation), ctx);
          return await controlOperation(
            rt,
            String(operation),
            ctx,
            operationId,
          );
        })(),
      ),
    reconcile: (operationId) =>
      AsyncResult.from(
        (async () => {
          const reconcile = rt.operationReconciliation.get(ctx.subject);
          if (!reconcile) {
            return err(
              new UnexpectedError({
                cause: new Error("operation handler is not registered"),
              }),
            );
          }
          try {
            return ok(await reconcile(operationId));
          } catch (cause) {
            if (cause instanceof OperationNotFoundError) return err(cause);
            return err(new UnexpectedError({ cause }));
          }
        })(),
      ),
    handle: async (handler: MountedOperationHandler) => {
      const startSubject = ctx.subject;
      const now = () => new Date().toISOString();
      const { scheduleHandler, startLeaseHeartbeat, watchCancellation } =
        createOperationExecutionHelpers(rt, {
          operation,
          route,
          ctx,
          handler,
        });

      const authenticate = (msg: Msg, parseInput = true) =>
        authenticateOperationMessage(rt, msg, ctx, parseInput);

      rt.log.info(
        { operation: String(operation) },
        `Mounting ${String(operation)} operation handler`,
      );

      await ensureOperationControlLoop(rt, String(operation), ctx);
      const recover = async (durable: DurableOperationRecord) => {
        if (!rt.matchesOperationRoute(durable, String(operation), ctx)) {
          return;
        }
        const runtime = await acquireOperation(rt, durable);
        if (!runtime?.reclaimed) return;
        // Handler controls retain the exact fence installed by acquisition.
        const fence = rt.activeOperationFences.get(runtime.id);
        if (!fence || !rt.ownsOperation(runtime, fence)) return;
        if (rt.operationRecoveryAbort.signal.aborted) return;
        runtime.reclaimed = false;
        // Recovered execution pins the current generation so its support
        // traffic does not resurrect the seed socket or outlive its carrier.
        await pinRecoveredOperation(rt, runtime.id);
        if (
          runtime.transferGrant &&
          !runtime.cancelRequestedAt &&
          ctx.transfer?.stream
        ) {
          // A stream's bytes went to the lost execution and nothing was
          // staged, so it cannot resume; the caller starts a new Operation.
          await applyOperationUpdate(rt, runtime, fence, "failed", {
            patch: {
              error: {
                type: "OperationStreamInterrupted",
                message:
                  "the stream upload was interrupted; start a new Operation to resend it",
              },
              completedAt: now(),
            },
            event: { type: "failed" },
          });
          rt.releaseOperationFence(runtime.id, fence);
          return;
        }
        if (runtime.transferGrant && !runtime.cancelRequestedAt) {
          const committed = Reflect.get(runtime.transferGrant, "committed");
          if (Value.Check(FileInfoSchema, committed)) {
            if (!rt.transferSupport) return;
            if (!runtime.uploadState) return;
            const staged = await rt.transferSupport
              .openStagedOperation(runtime.uploadState.stagingKey, committed)
              .take();
            if (isErr(staged)) return;
            if (rt.operationRecoveryAbort.signal.aborted) return;
            const transferSession = {
              grant: runtime.transferGrant,
              storageKey: runtime.uploadState.stagingKey,
              transfer: staged,
            };
            rt.operationTransferSessions.set(runtime.id, transferSession);
            startLeaseHeartbeat(runtime, fence);
            watchCancellation(runtime, fence);
            void scheduleHandler(
              runtime,
              fence,
              runtime.caller,
              transferSession,
              {},
              true,
            );
            return;
          }
          if (!ctx.transfer || !rt.transferSupport) return;
          const reopened = await rt.transferSupport
            .openOperationTransfer({
              sessionKey: runtime.callerSessionKey,
              connectionId: runtime.caller.runtimeId,
              contextDigest: runtime.caller.authorityDigest,
              permission: ctx.permissions.invoke,
              requiredCapabilities: ctx.callerCapabilities ?? [],
              operationId: runtime.id,
              // Both SDKs share one Operation upload policy.
              expiresInMs:
                transferConstants().operationUploadLifetimeSeconds * 1000,
              maxBytes: transferConstants().operationUploadMaxBytes,
              ...operationUploadPersistence(
                rt,
                () => runtime,
                () => fence,
              ),
            })
            .take();
          if (isErr(reopened)) return;
          let transferredOwnership = false;
          try {
            runtime.transferGrant = reopened.grant;
            runtime.uploadState = {
              stagingKey: reopened.storageKey,
              state: "pending",
            };
            const current = await rt.host.loadOperationRecord(runtime.id);
            if (!current || !rt.ownsOperation(current, fence)) {
              runtime.cancellation.abort("operation ownership lost");
              return;
            }
            runtime.revision = current.revision;
            runtime.snapshot = { ...current.snapshot };
            delete runtime.snapshot.transfer;
            runtime.snapshot.revision++;
            runtime.snapshot.updatedAt = now();
            await rt.host.saveOperationRecord(runtime);
            if (rt.operationRecoveryAbort.signal.aborted) {
              return;
            }
            rt.operationTransferSessions.set(runtime.id, reopened);
            transferredOwnership = true;
          } finally {
            if (!transferredOwnership) {
              reopened.release?.();
            }
          }
          startLeaseHeartbeat(runtime, fence);
          watchCancellation(runtime, fence);
          void scheduleHandler(
            runtime,
            fence,
            runtime.caller,
            reopened,
            {},
            true,
          );
          return;
        }
        if (rt.operationRecoveryAbort.signal.aborted) return;
        startLeaseHeartbeat(runtime, fence);
        watchCancellation(runtime, fence);
        void scheduleHandler(
          runtime,
          fence,
          runtime.caller,
          undefined,
          {},
          true,
        );
      };
      rt.operationReconciliation.set(
        ctx.subject,
        async (operationId, expectedEpoch) => {
          for (let attempt = 0; attempt < 3; attempt++) {
            let runtime = await resolveOperation(rt, operationId);
            if (
              !runtime ||
              !rt.matchesOperationRoute(runtime, String(operation), ctx)
            )
              throw rt.operationNotFoundError(operationId);
            if (runtime.terminal) return runtime.snapshot;
            if (
              expectedEpoch !== undefined &&
              runtime.ownerEpoch !== expectedEpoch
            ) {
              throw new Error("operation owner changed before reconciliation");
            }
            let recovered = false;
            if (Date.parse(runtime.leaseExpiresAt) <= Date.now()) {
              const durable = await rt.host.loadOperationRecord(operationId);
              if (!durable) throw rt.operationNotFoundError(operationId);
              await recover(durable);
              recovered = true;
              runtime = await resolveOperation(rt, operationId);
              if (!runtime) throw rt.operationNotFoundError(operationId);
            }
            const fence = rt.activeOperationFences.get(operationId);
            if (
              runtime.ownerInstanceId === rt.operationOwnerId &&
              fence &&
              rt.ownsOperation(runtime, fence)
            ) {
              if (recovered) {
                await rt.operationExecutions.get(operationId);
              } else {
                const transfer = rt.operationTransferSessions.get(operationId);
                if (
                  runtime.transferGrant &&
                  !transfer &&
                  !runtime.cancelRequestedAt
                ) {
                  throw new Error(
                    "operation transfer is not ready for reconciliation",
                  );
                }
                await scheduleHandler(
                  runtime,
                  fence,
                  runtime.caller,
                  transfer,
                  {},
                  true,
                );
              }
              const latest = await rt.host.loadOperationRecord(operationId);
              if (
                !latest ||
                !rt.matchesOperationRoute(latest, String(operation), ctx)
              )
                throw rt.operationNotFoundError(operationId);
              return latest.snapshot;
            }
            if (expectedEpoch !== undefined) {
              throw new Error("reconciliation reached a non-owner executor");
            }
            const subject = `${operationControlSubject(ctx, rt.operationDeploymentId ?? "").slice(0, -".control".length)}.reconcile.${base64urlEncode(
              utf8(runtime.ownerConnectionId),
            )}`;
            // Hold one generation lease through the whole reconcile exchange:
            // an adaptive failure to acquire fails the exchange rather than
            // falling back to a seed socket, and the reply cannot outlive the
            // generation that carried it.
            const reconcileDeadlineMs = Date.now() + 30_000;
            const reconcileLease =
              rt.host.adaptiveTransport && rt.transport
                ? await rt.transport.acquireCurrent({
                    deadlineMs: reconcileDeadlineMs,
                  })
                : { nc: rt.nats, release: () => {} };
            try {
              const reply = await reconcileLease.nc.request(
                subject,
                JSON.stringify({
                  operationId,
                  ownerEpoch: runtime.ownerEpoch,
                }),
                {
                  timeout: Math.max(0, reconcileDeadlineMs - Date.now()),
                },
              );
              const frame: unknown = JSON.parse(
                new TextDecoder().decode(reply.data),
              );
              if (
                frame &&
                typeof frame === "object" &&
                typeof Reflect.get(frame, "error") === "string"
              )
                throw new Error(Reflect.get(frame, "error"));
              if (
                !frame ||
                typeof frame !== "object" ||
                Reflect.get(frame, "kind") !== "reconciled"
              )
                throw new Error("invalid operation reconciliation response");
              const latest = await rt.host.loadOperationRecord(operationId);
              if (
                !latest ||
                !rt.matchesOperationRoute(latest, String(operation), ctx)
              )
                throw rt.operationNotFoundError(operationId);
              if (
                latest.ownerEpoch !== runtime.ownerEpoch ||
                latest.ownerConnectionId !== runtime.ownerConnectionId
              )
                continue;
              return latest.snapshot;
            } catch (cause) {
              const latest = await rt.host.loadOperationRecord(operationId);
              if (
                latest?.ownerEpoch === runtime.ownerEpoch &&
                latest.ownerConnectionId === runtime.ownerConnectionId
              )
                throw cause;
            } finally {
              reconcileLease.release();
            }
          }
          throw new Error("operation owner changed during reconciliation");
        },
      );
      // Per-generation generic intake: the start and reconcile subscriptions
      // are installed on every admitted generation with stable queue groups
      // and pumped into a single shared consumer, so the operation protocol
      // logic is registered once and each request is delivered exactly once.
      const startIntake = createOperationIntakeQueue<
        OperationIntakeDelivery & { msg: Msg }
      >((delivery) => delivery.lease?.release());
      const reconcileIntake = createOperationIntakeQueue<
        OperationIntakeDelivery & { msg: Msg }
      >((delivery) => delivery.lease?.release());
      rt.operationIntakeClosers.add(() => {
        startIntake.close();
        reconcileIntake.close();
      });
      const installIntake = (target: {
        id: number;
        nc: NatsConnection;
        contextDigest: string;
        lease?: () => TransportLease;
      }): Promise<{
        drain: () => Promise<void>;
        done: Promise<void>;
        dispose: () => Promise<void>;
      }> => {
        const reconcileSubject = `${operationControlSubject(ctx, rt.operationDeploymentId ?? "").slice(0, -".control".length)}.reconcile.${base64urlEncode(
          utf8(rt.operationConnectionId),
        )}`;
        const startSubs = [
          startSubject,
          operationStartSubject(ctx, rt.operationDeploymentId ?? ""),
        ].map((subject) =>
          target.nc.subscribe(subject, {
            queue: routeQueueGroup(subject),
          }),
        );
        const reconcileSub = target.nc.subscribe(reconcileSubject, {
          queue: routeQueueGroup(reconcileSubject),
        });
        const acquireDeliveryLease = (msg: Msg): TransportLease | undefined => {
          if (!target.lease) return undefined;
          try {
            return target.lease();
          } catch {
            // The receiving generation can no longer be pinned: never hand the
            // delivery to a consumer that would execute it unpinned.
            void rt.host.respondWithPayload(
              msg,
              JSON.stringify({
                error: "operation intake generation unavailable",
              }),
              undefined,
              { responseKind: "success" },
            );
            return undefined;
          }
        };
        const startPumps = startSubs.map(async (startSub) => {
          for await (const msg of startSub) {
            const lease = acquireDeliveryLease(msg);
            if (!lease && target.lease) continue;
            startIntake.push({
              msg,
              nc: target.nc,
              ...(lease ? { lease } : {}),
            });
          }
        });
        const reconcilePump = (async () => {
          for await (const msg of reconcileSub) {
            const lease = acquireDeliveryLease(msg);
            if (!lease && target.lease) continue;
            reconcileIntake.push({
              msg,
              nc: target.nc,
              ...(lease ? { lease } : {}),
            });
          }
        })();
        return Promise.resolve({
          drain: async () => {
            await Promise.all(
              [...startSubs, reconcileSub].map((sub) =>
                sub.drain().catch(() => undefined),
              ),
            );
          },
          done: Promise.all([...startPumps, reconcilePump]).then(
            () => undefined,
          ),
          dispose: async () => {
            await Promise.all(
              [...startSubs, reconcileSub].map((sub) =>
                sub.drain().catch(() => undefined),
              ),
            );
          },
        });
      };
      void (async () => {
        for await (const delivery of reconcileIntake) {
          const message = delivery.msg;
          try {
            const value: unknown = JSON.parse(
              new TextDecoder().decode(message.data),
            );
            if (
              !value ||
              typeof value !== "object" ||
              typeof Reflect.get(value, "operationId") !== "string" ||
              !Number.isSafeInteger(Reflect.get(value, "ownerEpoch"))
            )
              throw new Error("invalid reconciliation request");
            const reconcile = rt.operationReconciliation.get(ctx.subject);
            if (!reconcile) {
              throw new Error("operation handler is not registered");
            }
            await reconcile(
              Reflect.get(value, "operationId"),
              Reflect.get(value, "ownerEpoch"),
            );
            message.respond(JSON.stringify({ kind: "reconciled" }));
          } catch (cause) {
            message.respond(
              JSON.stringify({
                error: cause instanceof Error ? cause.message : String(cause),
              }),
            );
          } finally {
            // Release the receiving generation's pin once the reconcile
            // request has been fully answered.
            delivery.lease?.release();
          }
        }
      })();
      rt.operationRecoverers.set(ctx.subject, recover);
      await ensureOperationRecovery(rt);
      void (async () => {
        for await (const delivery of startIntake) {
          const { msg, nc } = delivery;
          const validated = await authenticate(msg, true);
          const value = validated.take();
          if (isErr(value)) {
            recordOperationServiceError(value.error, {
              operation: String(operation),
              phase: "start",
            });
            rt.host.respondWithError(msg, value.error);
            continue;
          }

          let transferSession: RuntimeOperationTransferSession | undefined;
          const operationId = value.invocationId!;
          const apiId = `${ctx.permissions?.invoke.apiId ?? ""}@${
            ctx.permissions?.invoke.apiVersion ?? ""
          }`;
          const invocationDigest = (
            await digestJson({
              apiId,
              operation: String(operation),
              creatorPrincipalId: value.caller.principalId,
              creatorBinding: value.caller.binding,
              input: value.input as JsonValue,
            })
          ).digest;
          let reclaimed: RuntimeOperationRecord | undefined;
          const existing = await resolveOperation(rt, operationId);
          if (existing) {
            if (
              !rt.matchesOperationRoute(
                existing,
                String(operation),
                ctx,
                value.caller,
              )
            ) {
              rt.host.respondWithError(
                msg,
                rt.operationNotFoundError(operationId),
              );
              continue;
            }
            if (existing.invocationDigest !== invocationDigest) {
              rt.host.respondWithError(
                msg,
                new ValidationError({
                  errors: [
                    {
                      path: "/invocationId",
                      message:
                        "Invocation id was already accepted with different input",
                    },
                  ],
                }),
              );
              continue;
            }
            if (value.cancellationRequested) {
              try {
                await requestOperationCancellation(rt, existing, true);
              } catch (cause) {
                rt.host.respondWithError(msg, new UnexpectedError({ cause }));
                continue;
              }
            }
            if (existing.reclaimed && !ctx.transfer) {
              reclaimed = existing;
            } else {
              void rt.host.respondWithPayload(
                msg,
                JSON.stringify({
                  kind: "accepted",
                  ref: {
                    id: existing.id,
                    deploymentId: existing.deploymentId,
                    service: existing.service,
                    operation: existing.operation,
                  },
                  snapshot: existing.snapshot,
                  // A delivered stream cannot be sent again.
                  ...(existing.transferGrant &&
                  existing.uploadState?.state !== "streamed"
                    ? { transfer: existing.transferGrant }
                    : {}),
                } satisfies RuntimeOperationAcceptedEnvelope),
                undefined,
                { responseKind: "success" },
              );
              continue;
            }
          }
          if (ctx.transfer && !value.cancellationRequested) {
            if (!rt.transferSupport) {
              const error = new UnexpectedError({
                cause: new Error(
                  `Operation '${String(
                    operation,
                  )}' declared transfer support but no runtime transfer support is configured`,
                ),
              });
              recordOperationServiceError(error, {
                operation: String(operation),
                phase: "start",
              });
              rt.host.respondWithError(msg, error);
              continue;
            }

            const openedTransferValue = await rt.transferSupport
              .openOperationTransfer({
                sessionKey: value.sessionKey,
                connectionId: value.caller.runtimeId,
                contextDigest: value.caller.authorityDigest,
                permission: ctx.permissions.invoke,
                requiredCapabilities: ctx.callerCapabilities ?? [],
                operationId,
                // Direct stream Operations are not staged in JetStream and
                // omit the 512 MiB staging cap.
                expiresInMs:
                  (ctx.transfer.stream
                    ? transferConstants().operationStreamLifetimeSeconds
                    : transferConstants().operationUploadLifetimeSeconds) *
                  1000,
                ...(ctx.transfer.stream
                  ? {}
                  : {
                      maxBytes: transferConstants().operationUploadMaxBytes,
                    }),
                ...(ctx.transfer.stream ? { stream: true } : {}),
                ...operationUploadPersistence(
                  rt,
                  () => runtime,
                  () => transferFence,
                  ctx.transfer.stream === true,
                ),
              })
              .take();
            if (isErr(openedTransferValue)) {
              recordOperationServiceError(openedTransferValue.error, {
                operation: String(operation),
                phase: "start",
              });
              rt.host.respondWithError(msg, openedTransferValue.error);
              continue;
            }
            transferSession = openedTransferValue;
          }

          const createdAt = now();
          const traceparents = msg.headers?.values("traceparent") ?? [];
          const tracestates = msg.headers?.values("tracestate") ?? [];
          const traceparent =
            traceparents.length === 1 ? traceparents[0] : undefined;
          const telemetry = validateTraceparent(traceparent)
            ? {
                traceparent,
                ...(tracestates.length === 1 &&
                validateTracestate(tracestates[0])
                  ? { tracestate: tracestates[0] }
                  : {}),
              }
            : undefined;
          const runtime: RuntimeOperationRecord = reclaimed ?? {
            id: operationId,
            deploymentId,
            service: rt.host.name,
            operation: String(operation),
            callerSessionKey: value.sessionKey,
            invocationDigest,
            caller: value.caller,
            creatorPrincipalId: value.caller.principalId,
            creatorBinding: value.caller.binding,
            apiId,
            input: value.input,
            ...(value.cancellationRequested
              ? { cancelRequestedAt: createdAt }
              : {}),
            ...(telemetry ? { telemetry } : {}),
            revision: 1,
            ownerInstanceId: rt.operationOwnerId,
            ownerConnectionId: rt.operationConnectionId,
            ownerEpoch: 1,
            leaseExpiresAt: new Date(Date.now() + 30_000).toISOString(),
            ...(transferSession
              ? {
                  transferGrant: transferSession.grant,
                  uploadState: {
                    stagingKey: transferSession.storageKey,
                    state: ctx.transfer?.stream ? "streaming" : "pending",
                  },
                }
              : {}),
            snapshot: {
              id: operationId,
              service: rt.host.name,
              operation: String(operation),
              revision: 1,
              state: "pending",
              createdAt,
              updatedAt: createdAt,
            },
            sequence: 0,
            signalSequence: 0,
            signals: [],
            terminal: false,
            watchers: new Map(),
            frameQueue: Promise.resolve(),
            signalWaiters: new Set(),
            cancellation: new AbortController(),
          };
          const transferFence = rt.operationFence(runtime);
          if (!reclaimed) {
            rt.operations.set(operationId, runtime);
            try {
              await rt.host.saveOperationRecord(runtime, true);
              recordCatalogCounter("trellis.operation.ownership.events", 1, {
                "trellis.action": "claim",
                "trellis.outcome": "ok",
              });
            } catch (cause) {
              recordCatalogCounter("trellis.operation.ownership.events", 1, {
                "trellis.action": "claim",
                "trellis.outcome": isOperationRevisionConflict(cause)
                  ? "conflict"
                  : "error",
              });
              if (rt.operations.get(operationId) === runtime) {
                rt.operations.delete(operationId);
              }
              transferSession?.release?.();
              const accepted = await resolveOperation(rt, operationId);
              if (!accepted) {
                rt.host.respondWithError(
                  msg,
                  cause instanceof Error
                    ? new ValidationError({
                        errors: [{ path: "/", message: cause.message }],
                      })
                    : new UnexpectedError({ cause }),
                );
                continue;
              }
              if (
                !rt.matchesOperationRoute(
                  accepted,
                  String(operation),
                  ctx,
                  value.caller,
                ) ||
                accepted.invocationDigest !== invocationDigest
              ) {
                rt.host.respondWithError(
                  msg,
                  new ValidationError({
                    errors: [
                      {
                        path: "/invocationId",
                        message:
                          "Invocation id was already accepted with different input",
                      },
                    ],
                  }),
                );
                continue;
              }
              if (value.cancellationRequested) {
                try {
                  await requestOperationCancellation(rt, accepted, true);
                } catch (cause) {
                  rt.host.respondWithError(msg, new UnexpectedError({ cause }));
                  continue;
                }
              }
              void rt.host.respondWithPayload(
                msg,
                JSON.stringify({
                  kind: "accepted",
                  ref: {
                    id: accepted.id,
                    deploymentId: accepted.deploymentId,
                    service: accepted.service,
                    operation: accepted.operation,
                  },
                  snapshot: accepted.snapshot,
                  ...(accepted.transferGrant
                    ? { transfer: accepted.transferGrant }
                    : {}),
                } satisfies RuntimeOperationAcceptedEnvelope),
                undefined,
                { responseKind: "success" },
              );
              continue;
            }
          }

          rt.activeOperationFences.set(runtime.id, transferFence);

          const accepted: RuntimeOperationAcceptedEnvelope = {
            kind: "accepted",
            ref: {
              id: operationId,
              deploymentId: runtime.deploymentId,
              service: runtime.service,
              operation: runtime.operation,
            },
            snapshot: runtime.snapshot,
            ...(transferSession ? { transfer: transferSession.grant } : {}),
          };
          void rt.host.respondWithPayload(
            msg,
            JSON.stringify(accepted),
            undefined,
            { responseKind: "success" },
          );

          if (transferSession) {
            rt.operationTransferSessions.set(runtime.id, transferSession);
          }
          // Pin the receiving generation for the whole operation lifetime so
          // its execution support/control/observation keep working even after
          // newer generations take over new intake.
          // Ownership of the delivery's generation lease transfers to the
          // accepted execution; the loop releases only rejected deliveries.
          rt.pinOperationTransport(runtime.id, nc, delivery);
          startLeaseHeartbeat(runtime, transferFence);
          watchCancellation(runtime, transferFence);
          void scheduleHandler(
            runtime,
            transferFence!,
            value.caller,
            transferSession,
            {
              requestId: msg.headers?.get("request-id"),
              traceId: traceIdFromTraceparent(msg.headers?.get("traceparent")),
            },
          );
        }
      })();

      // Install the generic intake on every admitted generation (or directly
      // on the fixed connection when this runtime has no generation owner).
      if (rt.host.adaptiveTransport) {
        await rt.host.declareGenerationIntake(
          `operation:${String(operation)}:intake`,
          installIntake,
        );
      } else {
        const installed = await installIntake({
          id: 0,
          nc: rt.nats,
          contextDigest: rt.operationContextDigest(),
        });
        rt.operationIntakeDrains.add(installed.drain);
        rt.operationIntakeDrains.add(installed.dispose);
      }
      return Promise.resolve();
    },
  };
}
