import type { NatsConnection } from "@nats-io/nats-core";
import { AsyncResult, type BaseError, err, ok } from "@oatscenter/result";
import type { RuntimeApi } from "../../participant_runtime/api.ts";
import {
  type DurableOperationRecord,
  type OperationRegistration,
  type RuntimeOperationController,
  Trellis,
  type TrellisAuth,
  type TrellisMode,
} from "../../session.ts";
import { newId } from "../../values.ts";
import { CoreOperationContext } from "./core_context.ts";
import { createOperationHandle } from "./core_mount.ts";
import {
  loadOperationRecordWithFence,
  nextSignal,
  resolveOperation,
  signals,
} from "./core_recovery.ts";
import type {
  TrellisServiceRuntimeFor,
  TrellisServiceRuntimeOpts,
} from "./core_support.ts";
import {
  applyOwnedOperationUpdate,
  requestOwnedOperationCancellation,
} from "./core_updates.ts";
import { serviceRuntimeLogger } from "./logger.ts";

export * from "./core_support.ts";

export class TrellisServiceRuntime extends Trellis<RuntimeApi, TrellisMode> {
  #ctx: CoreOperationContext;
  #stopPromise?: Promise<void>;
  readonly operations: RuntimeOperationController;

  private constructor(
    name: string,
    nats: NatsConnection,
    auth: TrellisAuth,
    opts?: TrellisServiceRuntimeOpts<RuntimeApi>,
  ) {
    super(
      name,
      nats,
      auth,
      {
        ...opts,
        log: opts?.log ?? serviceRuntimeLogger,
      },
      opts?.inboxPrefix,
    );
    if (opts?.operationDeploymentId) {
      this.setOperationDeploymentId(opts.operationDeploymentId);
    }

    const log = (opts?.log ?? serviceRuntimeLogger).child({
      lib: "trellis-service-runtime",
    });
    const runtime = this;
    const superLoadOperationRecord = (operationId: string) =>
      super.loadOperationRecord(operationId);

    this.#ctx = new CoreOperationContext({
      host: {
        name: this.name,
        contractId: this.contractId,
        contractDigest: this.contractDigest,
        api: this.api,
        auth: this.auth,
        connection: this.connection,
        get adaptiveTransport() {
          return runtime.adaptiveTransport;
        },
        loadOperationRecord: (operationId) =>
          this.loadOperationRecord(operationId),
        superLoadOperationRecord,
        saveOperationRecord: (record, createOnly) =>
          this.saveOperationRecord(record, createOnly),
        operationStoreHandle: () => this.operationStoreHandle(),
        declareGenerationIntake: (id, install) =>
          this.declareGenerationIntake(id, install),
        retractFrameworkIntake: (id) => this.retractFrameworkIntake(id),
        rememberVerifiedRequest: (msg, caller, permission) =>
          this.rememberVerifiedRequest(msg, caller, permission),
        respondWithPayload: (msg, payload, options, context) =>
          this.respondWithPayload(msg, payload, options, context),
        respondWithError: (msg, error) => this.respondWithError(msg, error),
        createRequestProof: (subject, payload, reply, permission, role) =>
          this.createRequestProof(subject, payload, reply, permission, role),
      },
      nats,
      log,
      transport: opts?.transport,
      transferSupport: opts?.transferSupport,
      operationOwnerId: newId("owner"),
      operationConnectionId: opts?.operationConnectionId ?? "",
      operationDeploymentId: opts?.operationDeploymentId,
    });

    this.operations = {
      get: (operationId) =>
        AsyncResult.from(
          (async () => {
            const durable = await this.loadOperationRecord(operationId);
            if (
              !durable ||
              durable.deploymentId !== this.#ctx.operationDeploymentId
            ) {
              return err(this.#ctx.operationNotFoundError(operationId));
            }
            return ok(durable.snapshot);
          })(),
        ),
      started: (operationId) =>
        applyOwnedOperationUpdate(this.#ctx, operationId, "running", {
          event: { type: "started" },
        }),
      progress: (operationId, progress) =>
        applyOwnedOperationUpdate(this.#ctx, operationId, "running", {
          patch: { progress },
          event: { type: "progress", progress },
        }),
      complete: (operationId, output) =>
        applyOwnedOperationUpdate(this.#ctx, operationId, "completed", {
          patch: { output },
          event: { type: "completed" },
        }),
      fail: (operationId, error) =>
        applyOwnedOperationUpdate(this.#ctx, operationId, "failed", {
          failure: error,
          event: { type: "failed" },
        }),
      cancel: (operationId) =>
        AsyncResult.from(
          (async () => {
            const record = await resolveOperation(this.#ctx, operationId);
            const fence = this.#ctx.activeOperationFences.get(operationId);
            if (!record || !fence) {
              return err(this.#ctx.operationNotFoundError(operationId));
            }
            return await requestOwnedOperationCancellation(
              this.#ctx,
              record,
              fence,
            );
          })(),
        ),
      signals: (operationId) => signals(this.#ctx, operationId),
      nextSignal: (operationId, name) =>
        nextSignal(this.#ctx, operationId, name),
    };
  }

  /**
   * Load authoritative state, retiring the owning execution before a failed read
   * reaches its handler. Infrastructure loss is not a business failure, and a
   * late read failure must not retire a replacement execution's fence.
   */
  override async loadOperationRecord(
    operationId: string,
  ): Promise<DurableOperationRecord | null> {
    return await loadOperationRecordWithFence(this.#ctx, operationId);
  }

  mountRuntime(
    method: string,
    fn: Parameters<Trellis<RuntimeApi, TrellisMode>["mount"]>[1],
  ): Promise<void> {
    return super.mount(method, fn);
  }

  static create<TA extends RuntimeApi>(
    name: string,
    nats: NatsConnection,
    auth: TrellisAuth,
    opts: TrellisServiceRuntimeOpts<TA>,
  ): TrellisServiceRuntimeFor<TA> {
    const runtime = new TrellisServiceRuntime(
      name,
      nats,
      auth,
      opts as TrellisServiceRuntimeOpts<RuntimeApi>,
    );
    return runtime as TrellisServiceRuntime & TrellisServiceRuntimeFor<TA>;
  }

  override operationHandle(
    operationName: string,
  ): OperationRegistration<unknown, unknown, unknown, undefined, BaseError> {
    return createOperationHandle(this.#ctx, operationName);
  }

  async stop(): Promise<void> {
    this.#stopPromise ??= (async () => {
      const ctx = this.#ctx;
      for (const observation of ctx.executionObservations.values()) {
        observation.finish("interrupted");
      }
      // Logical cleanup is unconditional: a transport that is already closed
      // must not skip terminating intake, releasing queued generation pins, or
      // clearing logical recovery scans.
      ctx.operationRecoveryAbort.abort();
      await this.retractFrameworkIntake("operation-recovery");
      if (ctx.operationRecoveryScan) {
        clearInterval(ctx.operationRecoveryScan);
        ctx.operationRecoveryScan = undefined;
      }
      ctx.operationRecoverers.clear();
      ctx.operationRecoveryIndexes.clear();
      // A stopped process renews nothing; its leases expire for recovery.
      for (const heartbeat of ctx.operationLeaseHeartbeats) {
        clearInterval(heartbeat);
      }
      ctx.operationLeaseHeartbeats.clear();
      for (const stopWatch of [...ctx.operationCancellationWatches.values()]) {
        stopWatch();
      }
      ctx.operationCancellationWatches.clear();
      for (const close of ctx.operationIntakeClosers) close();
      for (const drain of ctx.operationIntakeDrains) {
        void drain().catch(() => undefined);
      }
      ctx.operationIntakeDrains.clear();
      for (const control of ctx.mountedOperationControls.values()) {
        control.unsubscribe();
      }

      if (ctx.transportClosed()) {
        return;
      }

      // Watch the logical lifecycle before reading any state or awaiting, so a
      // loss cannot slip between the usability check and this watch. A terminal
      // loss or close releases the waits below: NATS never rejects a pending
      // flush on close and reconnects are unbounded, so the transport status is
      // the only signal that can settle them.
      const statuses = (ctx.transport?.status() ?? ctx.nats.status())[
        Symbol.asyncIterator
      ]();
      const released = Promise.withResolvers<void>();
      void (async () => {
        try {
          for (;;) {
            const next = await statuses.next();
            if (next.done) break;
            const type = (next.value as { type?: string } | undefined)?.type;
            if (
              type === "disconnect" ||
              type === "reconnecting" ||
              type === "forceReconnect" ||
              type === "close"
            ) {
              break;
            }
          }
        } catch {
          // A status-stream failure is itself a terminal shutdown signal.
        } finally {
          released.resolve();
        }
      })();
      const untilReleased = (work: Promise<unknown>): Promise<boolean> =>
        Promise.race([
          work.then(() => false),
          released.promise.then(() => true),
        ]);

      try {
        if (
          await untilReleased(
            Promise.all([
              ctx.operationRecoveryTask,
              ctx.operationRecoveryInstall,
            ]),
          )
        )
          return;

        // Intake is already terminated above; settle admitted control work
        // before draining, so a stopping replica never answers a control
        // request from a draining connection. Each wait is released if the
        // transport is lost or closes.
        const controls = [...ctx.mountedOperationControls.values()];
        for (const control of controls) {
          control.unsubscribe();
        }
        if (
          await untilReleased(
            Promise.allSettled(controls.map((control) => control.loop)),
          )
        ) {
          return;
        }
        while (ctx.operationControlTasks.size > 0) {
          if (
            await untilReleased(
              Promise.allSettled([...ctx.operationControlTasks]),
            )
          ) {
            return;
          }
        }

        // A loss or terminal close releases the drain instead of waiting on a
        // flush that never settles. An adaptive transport is closed through the
        // logical provider in `finally`, never drained on a raw generation.
        if (!this.adaptiveTransport) {
          await untilReleased(
            ctx.nats.drain().catch((cause) => {
              if (
                !(cause instanceof Error) ||
                cause.name !== "DrainingConnectionError"
              ) {
                throw cause;
              }
            }),
          );
        }
      } finally {
        void statuses.return?.().catch(() => undefined);
        if (this.adaptiveTransport) {
          // The logical owner closes every generation; never a raw seed socket.
          await ctx.transport?.close().catch(() => undefined);
        } else {
          await ctx.nats.close();
        }
      }
    })();

    await this.#stopPromise;
  }
}
