import { headers as natsHeaders, type MsgHdrs } from "@nats-io/nats-core";
import { newId } from "../../../values.ts";
import {
  context,
  ROOT_CONTEXT,
  SpanKind,
  SpanStatusCode,
  trace,
} from "@opentelemetry/api";

import {
  getActiveJobSnapshot,
  JobNotEnqueuedError,
  type JobSnapshot,
  runWithActiveJobContext,
} from "../../../jobs.ts";
import {
  createMapCarrier,
  extractTraceContext,
  injectTraceContext,
} from "../../../telemetry/carrier.ts";
import { recordTrellisError } from "../../../telemetry/mod.ts";
import {
  recordCatalogDuration,
  routeToken,
} from "../../../telemetry/metrics.ts";
import { getTrellisTracer } from "../../../telemetry/trace.ts";
import {
  ActiveJob,
  ActiveJobRuntimeError,
  type ActiveJobRuntimeMetadata as ActiveJobMetadata,
  JobCancellationToken,
} from "./active-job.ts";
import type { JobsBinding, JobsQueueBinding } from "./bindings.ts";
import type {
  ActiveSlotLease,
  JobAdmissionOutcome,
  JobKeyCoordinator,
  JobKeyState,
  NormalizedJobKeyPolicy,
  ReplacedQueuedJob,
} from "./key-coordinator.ts";
import { normalizeJobKeyPolicy } from "./key-coordinator.ts";
import type {
  Job,
  JobContext,
  JobEvent,
  JobLineage,
  JobLogEntry,
  JobProgress,
  JobTrigger,
  JobWaitEdge,
  JobWaitTarget,
  PreparedJobSubmission,
} from "./types.ts";

type Publisher = {
  publish(
    subject: string,
    payload: Uint8Array,
    opts?: { headers?: MsgHdrs },
  ): unknown | Promise<unknown>;
};

type JobMetaSource = {
  nextJobId(): string;
  nowIso(): string;
};

type JobManagerContext = {
  nc: Publisher;
  jobs?: JobsBinding;
  keyCoordinator?: JobKeyCoordinator;
  meta?: JobMetaSource;
};

type ActiveJobRuntimeMetadata = Partial<ActiveJobMetadata> & {
  instanceId?: string;
  progressAckIntervalMs?: number;
  latestState?: Job["state"];
  workEventType?: JobEvent["eventType"];
  /** Reads whether the job has finished, once this delivery holds a key slot. */
  isSettled?: () => Promise<boolean>;
};

type JobProcessValidation<TPayload, TResult> = {
  validateResult?: (
    result: TResult,
    job: Job<TPayload, TResult>,
  ) => Promise<void> | void;
};

export class JobProcessError extends Error {
  readonly kind: "retryable" | "failed";

  constructor(kind: "retryable" | "failed", message: string) {
    super(message);
    this.name = "JobProcessError";
    this.kind = kind;
  }

  static retryable(message: string): JobProcessError {
    return new JobProcessError("retryable", message);
  }

  static failed(message: string): JobProcessError {
    return new JobProcessError("failed", message);
  }
}

export type JobProcessOutcome<TResult> =
  | { outcome: "completed"; tries: number; result: TResult }
  | { outcome: "retry"; tries: number; error: string }
  | { outcome: "dead"; tries: number; error: string }
  | { outcome: "failed"; tries: number; error: string }
  | { outcome: "cancelled"; tries: number }
  | { outcome: "expired"; tries: number }
  | { outcome: "deferred"; tries: number; reason: string }
  | { outcome: "stale_completion_ignored"; tries: number }
  | { outcome: "stale"; tries: number }
  | { outcome: "interrupted"; tries: number };

export type JobManagerSubmitOutcome<TPayload, TResult> =
  | { kind: "accepted"; job: Job<TPayload, TResult>; key?: string }
  | {
      kind: "rejected";
      key: string;
      reason: "active-limit" | "queue-depth" | "stale-blocked";
      active: number;
      queued: number;
      limit: number;
    }
  | {
      kind: "coalesced";
      key: string;
      existing: { service: string; jobType: string; id: string };
      reason: string;
    }
  | {
      kind: "replaced";
      key: string;
      replaced: { service: string; jobType: string; id: string };
      job: Job<TPayload, TResult>;
    };

export class JobManager<TPayload = unknown, TResult = unknown> {
  readonly #context: JobManagerContext;

  constructor(context: JobManagerContext) {
    this.#context = { ...context };
  }

  /** @internal Binds a new manager to one transport without redirecting existing attempts. */
  withTransport(
    publisher: Publisher,
    keyCoordinator: JobKeyCoordinator | undefined,
  ): JobManager<TPayload, TResult> {
    return new JobManager({ ...this.#context, nc: publisher, keyCoordinator });
  }

  #meta(): Required<JobMetaSource> {
    return {
      nextJobId: this.#context.meta?.nextJobId ?? (() => newId("job")),
      nowIso: this.#context.meta?.nowIso ?? (() => new Date().toISOString()),
    };
  }

  #getQueueBinding(type: string): JobsQueueBinding {
    const binding = this.#context.jobs?.queues[type];
    if (!binding || !this.#context.jobs) {
      throw new Error(`Missing jobs binding for queue '${type}'`);
    }
    return binding;
  }

  async #publishJobEvent(
    type: string,
    jobId: string,
    event: JobEvent<TPayload, TResult>,
    stableMessageId?: string,
    keyState?: JobKeyState,
  ): Promise<void> {
    const binding = this.#getQueueBinding(type);
    const headers = headersFromJobContext(event.context, stableMessageId);
    const slot = keyState?.active.find((entry) => entry.jobId === jobId);
    try {
      await this.#context.nc.publish(
        `${binding.publishPrefix}.${jobId}.${event.eventType}`,
        new TextEncoder().encode(
          JSON.stringify({
            ...event,
            ...(keyState
              ? {
                  concurrency: {
                    key: keyState.key,
                    keyHash: keyState.keyHash,
                    staleTakeoverCount: keyState.staleTakeoverCount,
                    instanceId: slot?.instanceId,
                    slotToken: slot?.slotToken,
                    heartbeatAt: slot?.heartbeatAt,
                    leaseExpiresAt: slot?.leaseExpiresAt,
                  },
                }
              : {}),
          }),
        ),
        { headers },
      );
    } catch (error) {
      recordTrellisError(error, {
        surface: "job",
        direction: "worker",
        operation: type,
        phase: "publish",
        messagingSystem: "nats",
      });
      throw error;
    }
  }

  async create(
    type: string,
    payload: TPayload,
  ): Promise<Job<TPayload, TResult>> {
    const outcome = await this.#submit(type, payload, true);
    if (outcome.kind === "accepted") {
      return outcome.job;
    }
    if (outcome.kind === "coalesced") {
      throw new JobNotEnqueuedError({
        reason: "coalesced",
        key: outcome.key,
        active: 0,
        queued: 1,
        limit: 0,
        existingJobId: outcome.existing.id,
      });
    }
    if (outcome.kind === "replaced") {
      throw new JobNotEnqueuedError({
        reason: "queue-depth",
        key: outcome.key,
        active: 0,
        queued: 1,
        limit: 0,
        existingJobId: outcome.replaced.id,
      });
    }
    throw new JobNotEnqueuedError({
      reason: outcome.reason,
      key: outcome.key,
      active: outcome.active,
      queued: outcome.queued,
      limit: outcome.limit,
    });
  }

  async submit(
    type: string,
    payload: TPayload,
  ): Promise<JobManagerSubmitOutcome<TPayload, TResult>> {
    return await this.#submit(type, payload, false);
  }

  async createPrepared(
    submission: PreparedJobSubmission<TPayload>,
  ): Promise<Job<TPayload, TResult>> {
    const outcome = await this.#submitPrepared(submission, true, true);
    if (outcome.kind === "accepted") {
      return outcome.job;
    }
    await this.#publishSkipped(
      submission.queue,
      { id: submission.jobId, context: submission.context },
      submission.createdAt,
      `trellis-job-skipped:${submission.submissionId}:${submission.jobId}`,
      `job submission not enqueued: ${
        outcome.kind === "coalesced"
          ? "coalesced"
          : outcome.kind === "replaced"
            ? "queue-depth"
            : outcome.reason
      }`,
    );
    if (outcome.kind === "coalesced") {
      throw new JobNotEnqueuedError({
        reason: "coalesced",
        key: outcome.key,
        active: 0,
        queued: 1,
        limit: 0,
        existingJobId: outcome.existing.id,
      });
    }
    if (outcome.kind === "replaced") {
      throw new JobNotEnqueuedError({
        reason: "queue-depth",
        key: outcome.key,
        active: 0,
        queued: 1,
        limit: 0,
        existingJobId: outcome.replaced.id,
      });
    }
    throw new JobNotEnqueuedError({
      reason: outcome.reason,
      key: outcome.key,
      active: outcome.active,
      queued: outcome.queued,
      limit: outcome.limit,
    });
  }

  async submitPrepared(
    submission: PreparedJobSubmission<TPayload>,
  ): Promise<JobManagerSubmitOutcome<TPayload, TResult>> {
    const outcome = await this.#submitPrepared(submission, false, true);
    if (outcome.kind === "rejected" || outcome.kind === "coalesced") {
      await this.#publishSkipped(
        submission.queue,
        { id: submission.jobId, context: submission.context },
        submission.createdAt,
        `trellis-job-skipped:${submission.submissionId}:${submission.jobId}`,
        `job submission not enqueued: ${
          outcome.kind === "coalesced" ? "coalesced" : outcome.reason
        }`,
      );
    }
    return outcome;
  }

  async #submit(
    type: string,
    payload: TPayload,
    strictCreate: boolean,
  ): Promise<JobManagerSubmitOutcome<TPayload, TResult>> {
    const meta = this.#meta();
    const now = meta.nowIso();
    const id = meta.nextJobId();
    const parent = getActiveJobSnapshot();
    const serviceName = this.#context.jobs!.serviceName;

    const submission = prepareJobSubmission({
      submissionId: id,
      mode: strictCreate ? "create" : "submit",
      service: serviceName,
      queue: type,
      jobId: id,
      payload,
      createdAt: now,
      parent,
    });

    return await this.#submitPrepared(submission, strictCreate);
  }

  async #submitPrepared(
    submission: PreparedJobSubmission<TPayload>,
    strictCreate: boolean,
    stableMessageIds?: boolean,
  ): Promise<JobManagerSubmitOutcome<TPayload, TResult>> {
    const startedAt = performance.now();
    let outcome = "error";
    try {
      const {
        queue: type,
        jobId: id,
        createdAt: now,
        context,
        service,
        payload,
        trigger = { kind: "serviceCode" },
        lineage,
      } = submission;
      const binding = this.#getQueueBinding(type);
      const deadline = computeDeadline(now, binding.defaultDeadlineMs);
      const job: Job<TPayload, TResult> = {
        id,
        service,
        type,
        state: "pending",
        context,
        payload,
        createdAt: now,
        updatedAt: now,
        tries: 0,
        maxTries: binding.maxDeliver,
        ...(deadline ? { deadline } : {}),
        trigger,
        ...(lineage ? { lineage } : {}),
      };
      const event: JobEvent<TPayload, TResult> = {
        jobId: id,
        service,
        jobType: type,
        eventType: "created",
        state: "pending",
        context,
        tries: 0,
        maxTries: binding.maxDeliver,
        payload,
        ...(deadline ? { deadline } : {}),
        trigger,
        ...(lineage ? { lineage } : {}),
        timestamp: now,
      };

      const keyedPolicy = getKeyPolicy(binding);
      if (keyedPolicy) {
        const stableSubmissionId = stableMessageIds
          ? submission.submissionId
          : undefined;
        const admission = await this.#admitKeyedCreate({
          type,
          job,
          event,
          policy: keyedPolicy,
          strictCreate,
          ...(stableSubmissionId ? { submissionId: stableSubmissionId } : {}),
        });
        if (admission.kind !== "accepted" && admission.kind !== "replaced") {
          outcome = admission.kind;
          return admission;
        }
        if (strictCreate && admission.kind === "replaced") {
          await this.#restoreReplacedKeyedReservation(
            job,
            admission.replaced,
            keyedPolicy,
            stableSubmissionId,
          );
          outcome = "rejected";
          return {
            kind: "rejected",
            key: admission.key,
            reason: "queue-depth",
            active: admission.state.active.length,
            queued: admission.state.queued.length,
            limit: keyedPolicy.queue.maxQueuedPerKey,
          };
        }
        if (admission.kind === "replaced") {
          try {
            const skippedMsgId = stableSubmissionId
              ? `trellis-job-skipped:${stableSubmissionId}:${admission.replaced.id}`
              : undefined;
            await this.#publishSkipped(
              type,
              admission.replaced,
              now,
              skippedMsgId,
            );
          } catch (error) {
            await this.#restoreReplacedKeyedReservation(
              job,
              admission.replaced,
              keyedPolicy,
              stableSubmissionId,
            );
            throw error;
          }
        }
        try {
          const createdMsgId = stableSubmissionId
            ? `trellis-job-created:${stableSubmissionId}`
            : undefined;
          await this.#publishJobEvent(
            type,
            id,
            event,
            createdMsgId,
            admission.state,
          );
        } catch (error) {
          await this.#removeQueuedKeyedReservation(
            job,
            keyedPolicy,
            stableSubmissionId,
          );
          throw error;
        }
        if (admission.kind === "replaced") {
          outcome = "replaced";
          return {
            kind: "replaced",
            key: admission.key,
            replaced: {
              service: admission.replaced.service,
              jobType: admission.replaced.jobType,
              id: admission.replaced.id,
            },
            job,
          };
        }
        outcome = "accepted";
        return { kind: "accepted", job, key: admission.key };
      }

      const createdMsgId = stableMessageIds
        ? `trellis-job-created:${submission.submissionId}`
        : undefined;
      await this.#publishJobEvent(type, id, event, createdMsgId);

      outcome = "accepted";
      return { kind: "accepted", job };
    } finally {
      recordCatalogDuration(
        "trellis.job.submission.duration",
        performance.now() - startedAt,
        {
          "trellis.route": routeToken("job", submission.queue),
          "trellis.outcome": outcome,
        },
      );
    }
  }

  async #admitKeyedCreate(args: {
    type: string;
    job: Job<TPayload, TResult>;
    event: JobEvent<TPayload, TResult>;
    policy: NormalizedJobKeyPolicy;
    strictCreate: boolean;
    submissionId?: string;
  }): Promise<JobAdmissionOutcome> {
    const coordinator = this.#context.keyCoordinator;
    if (!coordinator) {
      throw new Error(
        `Keyed jobs queue '${args.type}' requires the JOBS_KEYS coordinator`,
      );
    }
    return await coordinator.admitCreate({
      service: this.#coordinationService(),
      jobType: args.type,
      jobId: args.job.id,
      payload: args.job.payload,
      context: args.event.context,
      createdAt: args.event.timestamp,
      policy: args.policy,
      strictCreate: args.strictCreate,
      ...(args.submissionId ? { submissionId: args.submissionId } : {}),
    });
  }

  async cleanupQueuedKeyedJob(job: Job<TPayload, TResult>): Promise<void> {
    const queue = this.#getQueueBinding(job.type);
    const keyedPolicy = getKeyPolicy(queue);
    if (!keyedPolicy) return;
    try {
      await this.#removeQueuedKeyedReservation(
        job,
        keyedPolicy,
        undefined,
        true,
      );
    } catch (cause) {
      const coordinator = this.#context.keyCoordinator;
      if (!coordinator?.removeQueuedJobById) throw cause;
      await coordinator.removeQueuedJobById({
        service: this.#coordinationService(),
        jobType: job.type,
        jobId: job.id,
        now: this.#meta().nowIso(),
        terminal: true,
      });
    }
  }

  async #removeQueuedKeyedReservation(
    job: Job<TPayload, TResult>,
    policy: NormalizedJobKeyPolicy,
    submissionId?: string,
    terminal = false,
  ): Promise<void> {
    const coordinator = this.#context.keyCoordinator;
    if (!coordinator) return;
    await coordinator.removeQueuedJob({
      service: this.#coordinationService(),
      jobType: job.type,
      jobId: job.id,
      payload: job.payload,
      now: this.#meta().nowIso(),
      policy,
      terminal,
      ...(submissionId ? { submissionId } : {}),
    });
  }

  async #restoreReplacedKeyedReservation(
    job: Job<TPayload, TResult>,
    replaced: ReplacedQueuedJob,
    policy: NormalizedJobKeyPolicy,
    submissionId?: string,
  ): Promise<void> {
    const coordinator = this.#context.keyCoordinator;
    if (!coordinator) return;
    await coordinator.restoreReplacedQueuedJob({
      service: this.#coordinationService(),
      jobType: job.type,
      replacementJobId: job.id,
      replaced,
      payload: job.payload,
      now: this.#meta().nowIso(),
      policy,
      ...(submissionId ? { submissionId } : {}),
    });
  }

  async #publishSkipped(
    type: string,
    replaced: { id: string; context: JobContext },
    timestamp: string,
    stableMessageId?: string,
    error = "replaced by newer keyed job",
  ): Promise<void> {
    await this.#publishJobEvent(
      type,
      replaced.id,
      {
        jobId: replaced.id,
        service: this.#context.jobs!.serviceName,
        jobType: type,
        eventType: "skipped",
        state: "skipped",
        previousState: "pending",
        context: replaced.context,
        tries: 0,
        error,
        timestamp,
      },
      stableMessageId,
    );
  }

  async processWithHeartbeat(
    job: Job<TPayload, TResult>,
    cancellation: JobCancellationToken,
    heartbeat: () => Promise<void>,
    handler: (job: ActiveJob<TPayload, TResult>) => Promise<TResult>,
    metadata: ActiveJobRuntimeMetadata = {},
    validation: JobProcessValidation<TPayload, TResult> = {},
  ): Promise<JobProcessOutcome<TResult>> {
    const startedAt = performance.now();
    const route = routeToken("job", job.type);
    const producer = trace.getSpanContext(jobProducerContext(job.context));
    const span = getTrellisTracer().startSpan(
      "trellis.job.attempt",
      {
        kind: SpanKind.CONSUMER,
        attributes: {
          "trellis.route": job.type,
          "trellis.job.id": job.id,
          "trellis.request.id": job.context.requestId,
          "trellis.job.producer.trace_id": job.context.traceId,
        },
        links: producer ? [{ context: producer }] : [],
      },
      ROOT_CONTEXT,
    );
    const attemptContext = trace.setSpan(ROOT_CONTEXT, span);
    let outcome = "error";
    try {
      const pending = context.with(attemptContext, () =>
        this.#processWithHeartbeat(
          job,
          cancellation,
          heartbeat,
          handler,
          metadata,
          validation,
        ),
      );
      const result = await pending;
      outcome =
        result.outcome === "stale_completion_ignored"
          ? "lease_lost"
          : result.outcome === "interrupted" && cancellation.isLeaseLost()
            ? "lease_lost"
            : result.outcome;
      return result;
    } finally {
      span.setAttribute("trellis.outcome", outcome);
      if (["error", "failed", "dead", "retry"].includes(outcome))
        span.setStatus({ code: SpanStatusCode.ERROR });
      span.end();
      recordCatalogDuration(
        "trellis.job.attempt.duration",
        performance.now() - startedAt,
        { "trellis.route": route, "trellis.outcome": outcome },
      );
    }
  }

  async #processWithHeartbeat(
    job: Job<TPayload, TResult>,
    cancellation: JobCancellationToken,
    heartbeat: () => Promise<void>,
    handler: (job: ActiveJob<TPayload, TResult>) => Promise<TResult>,
    metadata: ActiveJobRuntimeMetadata,
    validation: JobProcessValidation<TPayload, TResult>,
  ): Promise<JobProcessOutcome<TResult>> {
    const maxTries = Math.max(1, job.maxTries);
    const tries = job.tries + 1;
    const queue = this.#getQueueBinding(job.type);
    const keyedPolicy = getKeyPolicy(queue);
    const initialDeadline =
      job.deadline === undefined
        ? undefined
        : Date.parse(job.deadline) - Date.parse(this.#meta().nowIso());
    if (initialDeadline !== undefined && !Number.isFinite(initialDeadline)) {
      throw new Error(`Invalid deadline for job '${job.id}'`);
    }
    let lease: ActiveSlotLease | undefined;
    let keyState: JobKeyState | undefined;
    if (keyedPolicy) {
      const coordinator = this.#context.keyCoordinator;
      if (!coordinator) {
        throw new Error(
          `Keyed jobs queue '${job.type}' requires the JOBS_KEYS coordinator`,
        );
      }
      const acquired = await coordinator.acquireActiveSlot({
        service: this.#coordinationService(),
        jobType: job.type,
        jobId: job.id,
        payload: job.payload,
        context: job.context,
        lifecycleState: metadata.latestState ?? job.state,
        tries,
        instanceId: metadata.instanceId ?? "unknown",
        now: this.#meta().nowIso(),
        policy: keyedPolicy,
        ...(metadata.workEventType
          ? { workEventType: metadata.workEventType }
          : {}),
      });
      if (acquired.kind === "blocked") {
        return { outcome: "deferred", tries, reason: acquired.reason };
      }
      lease = {
        key: acquired.key,
        keyHash: acquired.keyHash,
        slotToken: acquired.slotToken,
        policy: keyedPolicy,
      };
      keyState = acquired.state;
      // The lifecycle read that admitted this delivery may predate another
      // delivery finishing the job and freeing this slot.
      if (await metadata.isSettled?.()) {
        await this.#releaseKeyedSlot(job, lease);
        return { outcome: "deferred", tries, reason: "settled" };
      }
      if (acquired.state.cleanupPending.includes(job.id)) {
        cancellation.cancelForStaleAttempt();
      }
    }

    // Zero Started events do not prove that a crashed worker never acquired
    // a key. Keep its recovered reservation until publication succeeds so a
    // failed Started or terminal publication cannot strand admitted work.
    if (
      job.tries === 0 &&
      ((initialDeadline !== undefined &&
        initialDeadline <= 0 &&
        !cancellation.isCancelled()) ||
        cancellation.reason() === "stale-attempt")
    ) {
      const stale = cancellation.reason() === "stale-attempt";
      if (lease) await this.#keyedHeartbeat(job, lease)();
      await this.#publishJobEvent(job.type, job.id, {
        jobId: job.id,
        service: job.service,
        jobType: job.type,
        eventType: stale ? "stale" : "expired",
        state: stale ? "stale" : "expired",
        previousState: job.state,
        context: job.context,
        tries: 0,
        error: stale
          ? "key reservation displaced before execution"
          : "job deadline exceeded before execution",
        timestamp: this.#meta().nowIso(),
      });
      await this.#releaseKeyedSlot(job, lease);
      if (stale) await this.cleanupQueuedKeyedJob(job);
      return { outcome: stale ? "stale" : "expired", tries: 0 };
    }
    const deadlineExpired =
      initialDeadline !== undefined && initialDeadline <= 0;
    if (
      job.tries >= maxTries &&
      cancellation.reason() !== "stale-attempt" &&
      !deadlineExpired
    ) {
      if (cancellation.isHostShutdown() || cancellation.isLeaseLost()) {
        await this.#releaseKeyedSlot(job, lease);
        return { outcome: "interrupted", tries: job.tries };
      }
      if (cancellation.isJobCancelled()) {
        await this.#releaseKeyedSlot(job, lease);
        return { outcome: "cancelled", tries: job.tries };
      }
      const detail = job.lastError ?? "ordinary job attempts exhausted";
      return await this.#settleHoldingSlot(
        job,
        lease,
        job.tries,
        {
          jobId: job.id,
          service: job.service,
          jobType: job.type,
          eventType: "dead",
          state: "dead",
          previousState: job.state,
          context: job.context,
          tries: job.tries,
          error: detail,
          timestamp: this.#meta().nowIso(),
        },
        { outcome: "dead", tries: job.tries, error: detail },
      );
    }
    await this.#publishJobEvent(
      job.type,
      job.id,
      {
        jobId: job.id,
        service: job.service,
        jobType: job.type,
        eventType: "started",
        state: "active",
        previousState: job.state,
        context: job.context,
        tries,
        timestamp: this.#meta().nowIso(),
      },
      undefined,
      keyState,
    );

    let deadlineTimer: ReturnType<typeof setTimeout> | undefined;
    const deadlineDelay =
      job.deadline === undefined
        ? undefined
        : Date.parse(job.deadline) - Date.parse(this.#meta().nowIso());
    if (deadlineDelay !== undefined) {
      const deadlineAt = performance.now() + Math.max(0, deadlineDelay);
      const enforceDeadline = () => {
        const remaining = deadlineAt - performance.now();
        if (remaining <= 0) {
          cancellation.cancelForDeadline();
        } else {
          deadlineTimer = setTimeout(
            enforceDeadline,
            Math.min(remaining, 2_147_483_647),
          );
        }
      };
      enforceDeadline();
    }
    try {
      const result = await this.withActiveJobAndHeartbeat(
        { ...job, state: "active", tries },
        cancellation,
        heartbeat,
        handler,
        metadata,
        lease,
      );

      if (cancellation.isHostShutdown() || cancellation.isLeaseLost()) {
        await this.#releaseKeyedSlot(job, lease);
        return { outcome: "interrupted", tries };
      }
      const stopReason = cancellation.reason();
      if (
        stopReason === "deadline-exceeded" ||
        stopReason === "retry-exhausted" ||
        stopReason === "stale-attempt"
      ) {
        return await this.#settleReconciled(
          job,
          lease,
          cancellation,
          tries,
          stopReason,
        );
      }
      if (cancellation.isCancelled()) {
        await this.#releaseKeyedSlot(job, lease);
        return { outcome: "cancelled", tries };
      }
      try {
        await validation.validateResult?.(result, {
          ...job,
          state: "active",
          tries,
        });
      } catch (error) {
        throw JobProcessError.failed(
          error instanceof Error ? error.message : String(error),
        );
      }

      return await this.#settleHoldingSlot(
        job,
        lease,
        tries,
        {
          jobId: job.id,
          service: job.service,
          jobType: job.type,
          eventType: "completed",
          state: "completed",
          previousState: "active",
          context: job.context,
          tries,
          result,
          timestamp: this.#meta().nowIso(),
        },
        { outcome: "completed", tries, result },
      );
    } catch (error) {
      if (cancellation.isHostShutdown() || cancellation.isLeaseLost()) {
        await this.#releaseKeyedSlot(job, lease);
        return { outcome: "interrupted", tries };
      }
      const stopReason = cancellation.reason();
      if (
        stopReason === "deadline-exceeded" ||
        stopReason === "retry-exhausted" ||
        stopReason === "stale-attempt"
      ) {
        recordTrellisError(error, {
          surface: "job",
          direction: "worker",
          operation: job.type,
          phase: "reconciliation",
        });
        // Only a retryable error asks for another cleanup attempt. A failed
        // one is the handler's last word, so the job settles with it.
        if (error instanceof JobProcessError && error.kind === "failed") {
          return await this.#settleReconciled(
            job,
            lease,
            cancellation,
            tries,
            stopReason,
            error.message,
          );
        }
        await this.#releaseKeyedSlot(job, lease);
        return { outcome: "interrupted", tries };
      }
      if (cancellation.isCancelled()) {
        await this.#releaseKeyedSlot(job, lease);
        return { outcome: "cancelled", tries };
      }

      if (error instanceof JobProcessError) {
        const detail = error.message;
        if (error.kind === "retryable") {
          recordTrellisError(error, {
            surface: "job",
            direction: "worker",
            operation: job.type,
            phase: "handler_result",
          });
          if (tries >= maxTries) {
            return await this.#settleHoldingSlot(
              job,
              lease,
              tries,
              {
                jobId: job.id,
                service: job.service,
                jobType: job.type,
                eventType: "dead",
                state: "dead",
                previousState: "active",
                context: job.context,
                tries,
                error: detail,
                timestamp: this.#meta().nowIso(),
              },
              { outcome: "dead", tries, error: detail },
            );
          }
          const release = await this.#releaseKeyedSlot(job, lease);
          if (release === "staleCompletion") {
            await this.#publishStaleCompletionIgnored(job, tries);
            return { outcome: "stale_completion_ignored", tries };
          }
          await this.#publishJobEvent(job.type, job.id, {
            jobId: job.id,
            service: job.service,
            jobType: job.type,
            eventType: "retry",
            state: "retry",
            previousState: "active",
            context: job.context,
            tries,
            error: detail,
            timestamp: this.#meta().nowIso(),
          });
          return { outcome: "retry", tries, error: detail };
        }

        recordTrellisError(error, {
          surface: "job",
          direction: "worker",
          operation: job.type,
          phase: "handler_result",
        });
        return await this.#settleHoldingSlot(
          job,
          lease,
          tries,
          {
            jobId: job.id,
            service: job.service,
            jobType: job.type,
            eventType: "failed",
            state: "failed",
            previousState: "active",
            context: job.context,
            tries,
            error: detail,
            timestamp: this.#meta().nowIso(),
          },
          { outcome: "failed", tries, error: detail },
        );
      }

      recordTrellisError(error, {
        surface: "job",
        direction: "worker",
        operation: job.type,
        phase: "runtime",
      });
      throw error;
    } finally {
      if (deadlineTimer !== undefined) clearTimeout(deadlineTimer);
    }
  }

  async emitProgress(
    job: Job<TPayload, TResult>,
    progress: JobProgress,
  ): Promise<void> {
    this.#getQueueBinding(job.type);
    if (job.state !== "active") {
      throw new Error(
        `Cannot emit progress for job '${job.id}' in state '${job.state}'`,
      );
    }

    await this.#publishJobEvent(job.type, job.id, {
      jobId: job.id,
      service: job.service,
      jobType: job.type,
      eventType: "progress",
      state: "active",
      previousState: "active",
      context: job.context,
      tries: job.tries,
      progress,
      timestamp: this.#meta().nowIso(),
    });
  }

  async emitLog(job: Job<TPayload, TResult>, log: JobLogEntry): Promise<void> {
    this.#getQueueBinding(job.type);
    if (job.state !== "active") {
      throw new Error(
        `Cannot emit log for job '${job.id}' in state '${job.state}'`,
      );
    }

    await this.#publishJobEvent(job.type, job.id, {
      jobId: job.id,
      service: job.service,
      jobType: job.type,
      eventType: "logged",
      state: "active",
      previousState: "active",
      context: job.context,
      tries: job.tries,
      logs: [log],
      timestamp: this.#meta().nowIso(),
    });
  }

  async waitFor<T>(
    job: Job<TPayload, TResult>,
    target: JobWaitTarget,
    fn: () => Promise<T>,
  ): Promise<T> {
    const edge: JobWaitEdge = {
      id: newId("jobWait"),
      target,
      startedAt: this.#meta().nowIso(),
      ...(target.label ? { label: target.label } : {}),
    };

    await this.#publishJobEvent(job.type, job.id, {
      jobId: job.id,
      service: job.service,
      jobType: job.type,
      eventType: "waiting",
      state: "active",
      previousState: "active",
      context: job.context,
      tries: job.tries,
      waitEdge: edge,
      timestamp: edge.startedAt,
    });

    try {
      return await fn();
    } finally {
      try {
        await this.#publishJobEvent(job.type, job.id, {
          jobId: job.id,
          service: job.service,
          jobType: job.type,
          eventType: "resumed",
          state: "active",
          previousState: "active",
          context: job.context,
          tries: job.tries,
          waitEdge: edge,
          timestamp: this.#meta().nowIso(),
        });
      } catch (error) {
        recordTrellisError(error, {
          surface: "job",
          direction: "worker",
          operation: job.type,
          phase: "publish",
        });
      }
    }
  }

  #keyedHeartbeat(
    job: Job<TPayload, TResult>,
    lease: ActiveSlotLease,
  ): () => Promise<void> {
    return async () => {
      const renewed = await this.#context.keyCoordinator!.renewHeartbeat({
        service: this.#coordinationService(),
        jobType: job.type,
        jobId: job.id,
        lease,
        now: this.#meta().nowIso(),
      });
      if (renewed.kind === "lost") {
        throw new ActiveJobRuntimeError("keyed job slot lease was lost");
      }
    };
  }

  async #releaseKeyedSlot(
    job: Job<TPayload, TResult>,
    lease: ActiveSlotLease | undefined,
  ): Promise<"released" | "staleCompletion" | undefined> {
    if (!lease) return undefined;
    const released = await this.#context.keyCoordinator!.releaseActiveSlot({
      service: this.#coordinationService(),
      jobType: job.type,
      jobId: job.id,
      lease,
      now: this.#meta().nowIso(),
    });
    return released.kind === "released" ? "released" : "staleCompletion";
  }

  /**
   * Ends a job whose attempts, deadline or key lease ran out, once its handler
   * has run cleanup. `cleanupError` is the handler's final failure, if any.
   */
  async #settleReconciled(
    job: Job<TPayload, TResult>,
    lease: ActiveSlotLease | undefined,
    cancellation: JobCancellationToken,
    tries: number,
    stopReason: "deadline-exceeded" | "retry-exhausted" | "stale-attempt",
    cleanupError?: string,
  ): Promise<JobProcessOutcome<TResult>> {
    const settlement =
      cleanupError === undefined
        ? "execution owner reconciled"
        : `cleanup failed: ${cleanupError}`;
    if (lease) {
      try {
        await this.#keyedHeartbeat(job, lease)();
      } catch {
        cancellation.cancelForLeaseLoss();
        await this.#releaseKeyedSlot(job, lease);
        return { outcome: "interrupted", tries };
      }
    }
    if (cancellation.isHostShutdown() || cancellation.isLeaseLost()) {
      await this.#releaseKeyedSlot(job, lease);
      return { outcome: "interrupted", tries };
    }
    const expired = stopReason === "deadline-exceeded";
    const stale = stopReason === "stale-attempt";
    if (cancellation.isJobCancelled()) {
      await this.#releaseKeyedSlot(job, lease);
      return { outcome: "cancelled", tries };
    }
    await this.#publishJobEvent(job.type, job.id, {
      jobId: job.id,
      service: job.service,
      jobType: job.type,
      eventType: stale ? "stale" : expired ? "expired" : "dead",
      state: stale ? "stale" : expired ? "expired" : "dead",
      previousState: "active",
      context: job.context,
      tries,
      error: stale
        ? `key lease displaced; ${settlement}`
        : expired
          ? `job deadline exceeded; ${settlement}`
          : `ordinary job attempts exhausted; ${settlement}`,
      timestamp: this.#meta().nowIso(),
    });
    await this.#releaseKeyedSlot(job, lease);
    if (stale) {
      await this.cleanupQueuedKeyedJob(job);
      return { outcome: "stale", tries };
    }
    return expired
      ? { outcome: "expired", tries }
      : {
          outcome: "dead",
          tries,
          error: "ordinary job attempts exhausted",
        };
  }

  /**
   * Publishes a terminal event while still holding the key slot, then frees it.
   * A free slot therefore proves a finished job's event is readable, so a
   * redelivered copy that takes the slot can tell the job is done.
   */
  async #settleHoldingSlot(
    job: Job<TPayload, TResult>,
    lease: ActiveSlotLease | undefined,
    tries: number,
    event: JobEvent<TPayload, TResult>,
    settled: JobProcessOutcome<TResult>,
  ): Promise<JobProcessOutcome<TResult>> {
    if (lease) {
      const renewed = await this.#context.keyCoordinator!.renewHeartbeat({
        service: this.#coordinationService(),
        jobType: job.type,
        jobId: job.id,
        lease,
        now: this.#meta().nowIso(),
      });
      if (renewed.kind === "lost") {
        await this.#publishStaleCompletionIgnored(job, tries);
        return { outcome: "stale_completion_ignored", tries };
      }
    }
    await this.#publishJobEvent(job.type, job.id, event);
    try {
      await this.#releaseKeyedSlot(job, lease);
    } catch (error) {
      // The job is finished. Redelivery sees that and clears the slot.
      recordTrellisError(error, {
        surface: "job",
        direction: "worker",
        operation: job.type,
        phase: "slot_release",
      });
      return { outcome: "interrupted", tries };
    }
    return settled;
  }

  async #publishStaleCompletionIgnored(
    job: Job<TPayload, TResult>,
    tries: number,
  ): Promise<void> {
    await this.#publishJobEvent(job.type, job.id, {
      jobId: job.id,
      service: job.service,
      jobType: job.type,
      eventType: "staleCompletionIgnored",
      state: "active",
      previousState: "active",
      context: job.context,
      tries,
      error: "keyed job slot lease was lost before completion",
      timestamp: this.#meta().nowIso(),
    });
  }

  async withActiveJobAndHeartbeat<T>(
    job: Job<TPayload, TResult>,
    cancellation: JobCancellationToken,
    heartbeat: () => Promise<void>,
    f: (job: ActiveJob<TPayload, TResult>) => Promise<T>,
    metadata: ActiveJobRuntimeMetadata = {},
    lease?: ActiveSlotLease,
  ): Promise<T> {
    const stopProgressAcks = metadata.progressAckManaged
      ? () => {}
      : startAutoHeartbeat(
          heartbeat,
          metadata.progressAckIntervalMs ?? 1_000,
          () => cancellation.cancelForLeaseLoss(),
        );
    const stopKeyHeartbeat = lease
      ? startAutoHeartbeat(
          this.#keyedHeartbeat(job, lease),
          lease.policy.heartbeatIntervalMs,
          () => cancellation.cancelForLeaseLoss(),
        )
      : () => {};
    const activeJob = new ActiveJob(
      job,
      cancellation,
      {
        updateProgress: (progress) => this.emitProgress(job, progress),
        log: (entry) => this.emitLog(job, entry),
        waitFor: (target, fn) => this.waitFor(job, target, fn),
        heartbeat: async () => {
          try {
            await heartbeat();
          } catch (error) {
            if (error instanceof ActiveJobRuntimeError) {
              throw error;
            }
            throw new ActiveJobRuntimeError(
              error instanceof Error ? error.message : String(error),
            );
          }
        },
      },
      {
        redeliveryCount: metadata.redeliveryCount ?? 0,
      },
    );

    try {
      // A stopping service hands the job back without waiting for a handler
      // that ignores its cancellation; whatever that handler returns later is
      // discarded, so it never settles the job.
      const handedBack = Symbol("handed back");
      const outcome = await Promise.race([
        runWithActiveJobContext(
          {
            job,
            waitFor: (target, fn) => this.waitFor(job, target, fn),
          },
          () => f(activeJob),
        ),
        cancellation.shutdown.then((): typeof handedBack => handedBack),
      ]);
      if (outcome === handedBack) {
        throw new ActiveJobRuntimeError("job handed back at shutdown");
      }
      return outcome;
    } finally {
      stopProgressAcks();
      stopKeyHeartbeat();
    }
  }

  #coordinationService(): string {
    return this.#context.jobs!.namespace;
  }
}

/** Builds a durable job submission that can be dispatched after a transaction commits. */
export function prepareJobSubmission<TPayload>(args: {
  submissionId: string;
  mode: "create" | "submit";
  service: string;
  queue: string;
  jobId: string;
  payload: TPayload;
  createdAt: string;
  context?: JobContext;
  parent?: JobSnapshot<unknown, unknown>;
}): PreparedJobSubmission<TPayload> {
  const parent = args.parent ?? getActiveJobSnapshot();
  return {
    submissionId: args.submissionId,
    mode: args.mode,
    service: args.service,
    queue: args.queue,
    jobId: args.jobId,
    payload: args.payload,
    createdAt: args.createdAt,
    context: args.context ?? createJobContext(args.queue, args.jobId),
    trigger: parent ? parentJobTrigger(parent) : { kind: "serviceCode" },
    ...(parent ? { lineage: childJobLineage(parent) } : {}),
  };
}

function parentJobTrigger(parent: JobSnapshot<unknown, unknown>): JobTrigger {
  return {
    kind: "parentJob",
    parentJobId: parent.id,
    traceId: parent.context.traceId,
    requestId: parent.context.requestId,
    ...(parent.lineage?.operationId
      ? { operationId: parent.lineage.operationId }
      : {}),
  };
}

function childJobLineage(parent: JobSnapshot<unknown, unknown>): JobLineage {
  return {
    parentJobId: parent.id,
    rootJobId: parent.lineage?.rootJobId ?? parent.id,
    ...(parent.lineage?.operationId
      ? { operationId: parent.lineage.operationId }
      : {}),
  };
}

function getKeyPolicy(
  binding: JobsQueueBinding,
): NormalizedJobKeyPolicy | undefined {
  if (!binding.keyConcurrency) {
    return undefined;
  }
  return normalizeJobKeyPolicy({
    keyConcurrency: binding.keyConcurrency,
    queue: binding.queue,
  });
}

/** @internal Starts automatic maintenance; a failed heartbeat cancels its owner. */
export function startAutoHeartbeat(
  heartbeat: () => Promise<void>,
  intervalMs: number,
  onFailure: () => void,
): () => void {
  const timer = setInterval(() => {
    void heartbeat().catch((error) => {
      recordTrellisError(error, {
        surface: "job",
        direction: "worker",
        phase: "heartbeat",
      });
      clearInterval(timer);
      onFailure();
    });
  }, intervalMs);
  return () => clearInterval(timer);
}

function computeDeadline(now: string, deadlineMs?: number): string | undefined {
  if (deadlineMs === undefined) {
    return undefined;
  }

  const timestamp = new Date(now);
  timestamp.setTime(timestamp.getTime() + deadlineMs);
  return timestamp.toISOString();
}

/** Restore the validated producer context for worker reads and attempt links. */
export function jobProducerContext(job: JobContext) {
  const carrier = createMapCarrier();
  carrier.set("traceparent", job.traceparent);
  if (job.tracestate) carrier.set("tracestate", job.tracestate);
  return extractTraceContext(carrier);
}

function createJobContext(queue: string, jobId: string): JobContext {
  const parent = getActiveJobSnapshot();
  if (parent) {
    return parent.context;
  }

  const requestId = newId("request");
  const producer = getTrellisTracer().startSpan("trellis.job.create", {
    kind: SpanKind.PRODUCER,
    attributes: {
      "trellis.route": queue,
      "trellis.job.id": jobId,
      "trellis.request.id": requestId,
    },
  });
  const carrier = createMapCarrier();
  try {
    injectTraceContext(carrier, producer);
  } finally {
    producer.end();
  }
  const inheritedTraceparent = carrier.get("traceparent");
  const traceparent = isValidTraceparent(inheritedTraceparent)
    ? inheritedTraceparent
    : synthesizeTraceparent();
  const tracestate = carrier.get("tracestate");

  return {
    requestId,
    traceId: traceparent.slice(3, 35),
    traceparent,
    ...(tracestate ? { tracestate } : {}),
  };
}

function headersFromJobContext(
  context: JobContext,
  stableMessageId?: string,
): MsgHdrs {
  const headers = natsHeaders();
  headers.set("request-id", context.requestId);
  headers.set("traceparent", context.traceparent);
  if (context.tracestate) {
    headers.set("tracestate", context.tracestate);
  }
  if (stableMessageId) {
    headers.set("Nats-Msg-Id", stableMessageId);
  }
  return headers;
}

function isValidTraceparent(value: string | undefined): value is string {
  if (
    value === undefined ||
    !/^[0-9a-f]{2}-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}$/.test(value)
  ) {
    return false;
  }
  return (
    !isAllZeroHex(value.slice(3, 35)) && !isAllZeroHex(value.slice(36, 52))
  );
}

function synthesizeTraceparent(): string {
  return `00-${randomNonZeroHex(16)}-${randomNonZeroHex(8)}-01`;
}

function randomNonZeroHex(byteLength: number): string {
  let value = "";
  do {
    const bytes = new Uint8Array(byteLength);
    crypto.getRandomValues(bytes);
    value = Array.from(bytes, (byte) =>
      byte.toString(16).padStart(2, "0"),
    ).join("");
  } while (isAllZeroHex(value));
  return value;
}

function isAllZeroHex(value: string): boolean {
  return /^0+$/.test(value);
}

export type { JobsBinding, JobsQueueBinding };
export { ActiveJob, ActiveJobRuntimeError, JobCancellationToken };
