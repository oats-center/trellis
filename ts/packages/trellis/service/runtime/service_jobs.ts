import type {
  ResourceBindingJobs,
  ResourceBindingJobsQueue,
  ManagedJobsFacade,
  ManagedJobWorkers,
} from "./service_types.ts";
import { MANAGED_JOB_WORKERS } from "./service_types.ts";
import type { RegisteredJobHandler } from "./service.ts";
// Every service serves requests: select the provider protocol build before
// anything uses the protocol.
import "../../auth/protocol_wasm_provider.ts";
import { context, trace, isSpanContextValid } from "@opentelemetry/api";
import { jetstream } from "@nats-io/jetstream";
import {
  headers as natsHeaders,
  type MsgHdrs,
  type NatsConnection,
  type Subscription,
} from "@nats-io/nats-core";
import { type TrellisServiceRuntimeFor } from "./core.ts";
import {
  TransportGenerationManager,
  type TransportLease,
  type TrellisTransportProvider,
} from "../../transport/generations.ts";
import { newId } from "../../values.ts";
import type { RuntimeApi } from "../../participant_runtime/api.ts";
import type { ParticipantJobsMetadata } from "../../participant_runtime/metadata.ts";
import { AsyncResult, BaseError, isErr, Result } from "@oatscenter/result";
import { Value } from "typebox/value";
import { annotateHandlerBoundaryError, logFailure } from "../../session.ts";
import { type LoggerLike } from "../../globals.ts";
import { TransportError, ValidationError } from "../../errors/index.ts";
import { resourceExhausted } from "../../errors/ResourceExhaustedError.ts";
import {
  ActiveJob as PublicActiveJob,
  decodeJobUpdateEnvelope,
  type JobLogEntry,
  JobNotEnqueuedError,
  type JobProgress,
  JobRef,
  type JobSnapshot,
  type JobUpdatesOptions,
  type JobUpdateSubscription,
  JobWorkerHostAdapter,
  RetryJobError,
  type TerminalJob,
} from "../../jobs.ts";
import { parseSchema } from "../../codec.ts";
import type { Codec } from "../../generated.ts";
import { isJsonValue } from "../../participant_runtime/json.ts";
import {
  jobProducerContext,
  JobManager as InternalJobManager,
  JobProcessError as InternalJobProcessError,
} from "./internal_jobs/job-manager.ts";
import {
  getLatestLifecycleEvent,
  type JobReceivingSession,
  startNatsWorkerHostFromBinding,
  type StartNatsWorkerHostOptions,
} from "./internal_jobs/runtime-worker.ts";
import { startManagedJobWorkerHost } from "./internal_jobs/managed-worker.ts";
import { ActiveJobCancellationRegistry } from "./internal_jobs/cancellation-registry.ts";
import { createNatsJobKeyCoordinator } from "./internal_jobs/key-coordinator.ts";
import type {
  JobsBinding,
  JobsQueueBinding,
} from "./internal_jobs/bindings.ts";
import type { ActiveJob as InternalActiveJob } from "./internal_jobs/active-job.ts";
import {
  type JobContext as InternalJobContext,
  type JobEvent as InternalJobEvent,
  JobEventSchema,
} from "./internal_jobs/types.ts";

import type { ServiceJobQueue } from "./service_types.ts";
import { normalizeResourceJobsBinding } from "./service_types.ts";
import { toUnexpectedError } from "./service_outbox.ts";

export function serializeJobHandlerError(error: BaseError): string {
  try {
    return JSON.stringify(error.toSerializable());
  } catch {
    return error.message;
  }
}

export function okVoid(): Result<void, never> {
  return Result.ok(undefined);
}

export function wrapVoidTask(
  task: () => Promise<void>,
): AsyncResult<void, BaseError> {
  return AsyncResult.from(
    (async () => {
      try {
        await task();
        return okVoid();
      } catch (cause) {
        return Result.err(toUnexpectedError(cause));
      }
    })(),
  );
}

export function isTerminalJobState(
  state: string,
): state is TerminalJob<unknown, unknown>["state"] {
  return (
    state === "completed" ||
    state === "failed" ||
    state === "cancelled" ||
    state === "expired" ||
    state === "skipped" ||
    state === "stale" ||
    state === "dead" ||
    state === "dismissed"
  );
}

export function isTerminalJobSnapshot<TPayload, TResult>(
  snapshot: JobSnapshot<TPayload, TResult>,
): snapshot is TerminalJob<TPayload, TResult> {
  return isTerminalJobState(snapshot.state);
}

export function operationOutputsEqual(left: unknown, right: unknown): boolean {
  if (Object.is(left, right)) return true;
  if (typeof left !== typeof right || left === null || right === null) {
    return false;
  }
  if (Array.isArray(left) || Array.isArray(right)) {
    return (
      Array.isArray(left) &&
      Array.isArray(right) &&
      left.length === right.length &&
      left.every((value, index) => operationOutputsEqual(value, right[index]))
    );
  }
  if (typeof left === "object") {
    if (Object.getPrototypeOf(left) !== Object.prototype) return false;
    if (Object.getPrototypeOf(right) !== Object.prototype) return false;
    const leftRecord = left as Record<string, unknown>;
    const rightRecord = right as Record<string, unknown>;
    const leftKeys = Object.keys(leftRecord);
    const rightKeys = Object.keys(rightRecord);
    return (
      leftKeys.length === rightKeys.length &&
      leftKeys.every(
        (key) =>
          Object.hasOwn(rightRecord, key) &&
          operationOutputsEqual(leftRecord[key], rightRecord[key]),
      )
    );
  }
  return false;
}

export function parseJobLifecycleEvent<TPayload, TResult>(
  data: Uint8Array,
): InternalJobEvent<TPayload, TResult> | undefined {
  try {
    const decoded = JSON.parse(new TextDecoder().decode(data));
    if (!Value.Check(JobEventSchema, decoded)) {
      return undefined;
    }
    return decoded as InternalJobEvent<TPayload, TResult>;
  } catch {
    return undefined;
  }
}

export function jobLifecycleKey(
  service: string,
  jobType: string,
  jobId: string,
): string {
  return `${service}.${jobType}.${jobId}`;
}

export function subjectMatchesLifecycleEvent(
  subject: string,
  queueBinding: Pick<ResourceBindingJobsQueue, "publishPrefix">,
  event: InternalJobEvent,
): boolean {
  const prefix = `${queueBinding.publishPrefix}.`;
  if (!subject.startsWith(prefix)) return false;

  const suffix = subject.slice(prefix.length).split(".");
  return (
    suffix.length === 2 &&
    suffix[0] === event.jobId &&
    suffix[1] === event.eventType
  );
}

export function snapshotFromLifecycleEvent<TPayload, TResult>(
  current: JobSnapshot<TPayload, TResult>,
  event: InternalJobEvent<TPayload, TResult>,
): JobSnapshot<TPayload, TResult> {
  if (
    event.service !== current.service ||
    event.jobType !== current.type ||
    event.jobId !== current.id
  ) {
    return current;
  }
  if (isTerminalJobState(current.state)) {
    return current;
  }

  const base: JobSnapshot<TPayload, TResult> = {
    ...current,
    state: event.state,
    updatedAt: event.timestamp,
    tries: event.tries,
    ...(event.maxTries !== undefined ? { maxTries: event.maxTries } : {}),
    ...(event.deadline !== undefined ? { deadline: event.deadline } : {}),
    ...(event.trigger !== undefined ? { trigger: event.trigger } : {}),
    ...(event.lineage !== undefined ? { lineage: event.lineage } : {}),
  };

  switch (event.eventType) {
    case "created":
    case "retried":
      return event.payload === undefined
        ? base
        : {
            ...base,
            payload: event.payload,
          };
    case "started":
      return { ...base, startedAt: event.timestamp };
    case "progress":
      return event.progress === undefined
        ? base
        : {
            ...base,
            progress: event.progress,
          };
    case "logged":
      return event.logs === undefined
        ? base
        : {
            ...base,
            logs: [...(current.logs ?? []), ...event.logs],
          };
    case "waiting": {
      if (event.waitEdge === undefined) return base;
      const waitingOn = (current.waitingOn ?? []).filter(
        (edge) => edge.id !== event.waitEdge?.id,
      );
      return { ...base, waitingOn: [...waitingOn, event.waitEdge] };
    }
    case "resumed":
      return event.waitEdge === undefined
        ? base
        : {
            ...base,
            waitingOn: (current.waitingOn ?? []).filter(
              (edge) => edge.id !== event.waitEdge?.id,
            ),
          };
    case "completed":
      return {
        ...base,
        completedAt: event.timestamp,
        ...(event.result !== undefined ? { result: event.result } : {}),
      };
    case "failed":
    case "cancelled":
    case "expired":
    case "skipped":
    case "stale":
    case "staleCompletionIgnored":
    case "dead":
    case "dismissed":
      return event.error === undefined
        ? base
        : {
            ...base,
            lastError: event.error,
          };
  }

  return base;
}

export function headersFromJobContext(context: InternalJobContext): MsgHdrs {
  const headers = natsHeaders();
  headers.set("request-id", context.requestId);
  headers.set("traceparent", context.traceparent);
  if (context.tracestate) {
    headers.set("tracestate", context.tracestate);
  }
  return headers;
}

type JobLifecycleWaiter<TPayload, TResult> = {
  resolve(snapshot: TerminalJob<TPayload, TResult>): void;
  reject(cause: BaseError): void;
};

type JobLifecycleTracker = {
  watch(
    queueBinding: ResourceBindingJobsQueue | JobsQueueBinding,
    jobId?: string,
  ): void;
  seed<TPayload, TResult>(snapshot: JobSnapshot<TPayload, TResult>): void;
  get<TPayload, TResult>(args: {
    service: string;
    jobType: string;
    id: string;
  }): JobSnapshot<TPayload, TResult> | undefined;
  attempt(args: {
    service: string;
    jobType: string;
    id: string;
  }): number | undefined;
  apply<TPayload, TResult>(
    event: InternalJobEvent<TPayload, TResult>,
  ): JobSnapshot<TPayload, TResult> | undefined;
  wait<TPayload, TResult>(
    snapshot: JobSnapshot<TPayload, TResult>,
  ): Promise<TerminalJob<TPayload, TResult>>;
  stop(): void;
};

const MAX_TERMINAL_JOB_SNAPSHOTS = 1024;
const MAX_TRACKED_JOB_ATTEMPTS = 4096;

export function createJobLifecycleTracker(
  nc: NatsConnection,
): JobLifecycleTracker {
  const snapshots = new Map<string, JobSnapshot<unknown, unknown>>();
  const terminalKeys = new Set<string>();
  const attempts = new Map<string, number>();
  const waiters = new Map<string, JobLifecycleWaiter<unknown, unknown>[]>();
  const subscriptions = new Map<string, Subscription>();
  let stopped = false;

  const recordAttempt = (key: string, tries: number) => {
    const next = Math.max(attempts.get(key) ?? 0, tries);
    attempts.delete(key);
    attempts.set(key, next);
    while (attempts.size > MAX_TRACKED_JOB_ATTEMPTS) {
      const oldest = attempts.keys().next().value;
      if (oldest === undefined) break;
      attempts.delete(oldest);
    }
  };

  const trackSnapshot = (
    key: string,
    snapshot: JobSnapshot<unknown, unknown>,
  ) => {
    snapshots.set(key, snapshot);
    if (isTerminalJobSnapshot(snapshot)) {
      terminalKeys.delete(key);
      terminalKeys.add(key);
      while (terminalKeys.size > MAX_TERMINAL_JOB_SNAPSHOTS) {
        const oldest = terminalKeys.values().next().value;
        if (oldest === undefined) break;
        terminalKeys.delete(oldest);
        snapshots.delete(oldest);
      }
    } else {
      terminalKeys.delete(key);
    }
  };

  const notify = (key: string, snapshot: JobSnapshot<unknown, unknown>) => {
    if (!isTerminalJobSnapshot(snapshot)) return;
    const pending = waiters.get(key) ?? [];
    waiters.delete(key);
    for (const waiter of pending) waiter.resolve(snapshot);
  };

  const apply = <TPayload, TResult>(
    event: InternalJobEvent<TPayload, TResult>,
  ): JobSnapshot<TPayload, TResult> | undefined => {
    const key = jobLifecycleKey(event.service, event.jobType, event.jobId);
    recordAttempt(key, event.tries);
    const current = snapshots.get(key) as
      JobSnapshot<TPayload, TResult> | undefined;
    if (!current) return undefined;

    const next = snapshotFromLifecycleEvent(current, event);
    trackSnapshot(key, next as JobSnapshot<unknown, unknown>);
    notify(key, next as JobSnapshot<unknown, unknown>);
    return next;
  };

  return {
    watch(queueBinding, jobId) {
      if (subscriptions.has(queueBinding.publishPrefix)) return;

      const subscription = nc.subscribe(
        `${queueBinding.publishPrefix}.${jobId ?? "*"}.*`,
      );
      subscriptions.set(queueBinding.publishPrefix, subscription);
      void (async () => {
        try {
          for await (const msg of subscription) {
            const event = parseJobLifecycleEvent(msg.data);
            if (
              !event ||
              !subjectMatchesLifecycleEvent(msg.subject, queueBinding, event)
            ) {
              continue;
            }
            apply(event);
          }
        } finally {
          // A per-call observer cannot remain pending after its socket closes.
          if (jobId !== undefined) this.stop();
        }
      })().catch(() => {
        if (jobId !== undefined) this.stop();
      });
    },
    seed<TPayload, TResult>(snapshot: JobSnapshot<TPayload, TResult>) {
      const key = jobLifecycleKey(snapshot.service, snapshot.type, snapshot.id);
      recordAttempt(key, snapshot.tries);
      const current = snapshots.get(key) as
        JobSnapshot<TPayload, TResult> | undefined;
      if (current && isTerminalJobState(current.state)) return;
      trackSnapshot(key, snapshot as JobSnapshot<unknown, unknown>);
      notify(key, snapshot as JobSnapshot<unknown, unknown>);
    },
    get<TPayload, TResult>(args: {
      service: string;
      jobType: string;
      id: string;
    }) {
      const current = snapshots.get(
        jobLifecycleKey(args.service, args.jobType, args.id),
      );
      return current as JobSnapshot<TPayload, TResult> | undefined;
    },
    attempt(args) {
      return attempts.get(jobLifecycleKey(args.service, args.jobType, args.id));
    },
    apply,
    wait<TPayload, TResult>(snapshot: JobSnapshot<TPayload, TResult>) {
      this.seed(snapshot);
      const key = jobLifecycleKey(snapshot.service, snapshot.type, snapshot.id);
      const current = snapshots.get(key) as
        JobSnapshot<TPayload, TResult> | undefined;
      if (current && isTerminalJobSnapshot(current)) {
        return Promise.resolve(current);
      }
      if (stopped) {
        return Promise.reject(
          toUnexpectedError(new Error("job lifecycle tracker stopped")),
        );
      }

      return new Promise((resolve, reject) => {
        const pending = waiters.get(key) ?? [];
        pending.push({
          resolve: resolve as (snapshot: TerminalJob<unknown, unknown>) => void,
          reject,
        });
        waiters.set(key, pending);
      });
    },
    stop() {
      stopped = true;
      for (const subscription of subscriptions.values()) {
        subscription.unsubscribe();
      }
      subscriptions.clear();
      const error = toUnexpectedError(
        new Error("job lifecycle tracker stopped"),
      );
      for (const pending of waiters.values()) {
        for (const waiter of pending) waiter.reject(error);
      }
      waiters.clear();
      snapshots.clear();
      terminalKeys.clear();
      attempts.clear();
    },
  };
}

export function createJobRef<TPayload, TResult, TUpdate = unknown>(args: {
  readHistory: (
    queue: string,
    jobId: string,
  ) => Promise<Array<{ seq: number; data: Uint8Array }>>;
  nc: NatsConnection;
  queueType: string;
  jobsBinding: JobsBinding;
  queueBinding: JobsQueueBinding;
  seed: JobSnapshot<TPayload, TResult>;
  lifecycle: JobLifecycleTracker;
  acquireTransport?: () => Promise<TransportLease | undefined>;
  updates?: (
    options?: JobUpdatesOptions,
  ) => AsyncResult<JobUpdateSubscription<TUpdate>, BaseError>;
}): JobRef<TPayload, TResult, TUpdate> {
  args.lifecycle.seed(args.seed);

  const exchange = <T>(
    observe: boolean,
    run: (
      nc: NatsConnection,
      lifecycle: JobLifecycleTracker,
      current: JobSnapshot<TPayload, TResult>,
    ) => Promise<T>,
  ): AsyncResult<T, BaseError> =>
    AsyncResult.from(
      (async () => {
        let lease: TransportLease | undefined;
        let observer: JobLifecycleTracker | undefined;
        try {
          lease = await args.acquireTransport?.();
          const nc = lease?.nc ?? args.nc;
          let current = args.seed;
          if (lease) {
            if (observe) {
              observer = createJobLifecycleTracker(nc);
              observer.seed(args.seed);
              observer.watch(args.queueBinding, args.seed.id);
              await nc.flush();
            }
            const event = await getLatestLifecycleEvent(
              undefined,
              "JOBS",
              args.queueBinding.publishPrefix,
              args.seed,
              () =>
                trace.getActiveSpan()
                  ? args.readHistory(args.queueType, args.seed.id)
                  : context.with(jobProducerContext(args.seed.context), () =>
                      args.readHistory(args.queueType, args.seed.id),
                    ),
            );
            if (event) {
              current = snapshotFromLifecycleEvent(
                args.seed,
                event as InternalJobEvent<TPayload, TResult>,
              );
            }
          } else {
            current =
              args.lifecycle.get<TPayload, TResult>({
                service: args.seed.service,
                jobType: args.queueType,
                id: args.seed.id,
              }) ?? args.seed;
          }
          return Result.ok(await run(nc, observer ?? args.lifecycle, current));
        } catch (cause) {
          return Result.err(
            cause instanceof BaseError ? cause : toUnexpectedError(cause),
          );
        } finally {
          observer?.stop();
          lease?.release();
        }
      })(),
    );

  return new JobRef<TPayload, TResult, TUpdate>(
    {
      id: args.seed.id,
      service: args.seed.service,
      jobType: args.queueType,
    },
    {
      get: () =>
        exchange(false, (_nc, _lifecycle, current) => Promise.resolve(current)),
      wait: () =>
        exchange(true, (_nc, lifecycle, current) => lifecycle.wait(current)),
      cancel: () =>
        exchange(false, async (nc, lifecycle, current) => {
          if (isTerminalJobState(current.state)) {
            return current;
          }

          const event: InternalJobEvent<TPayload, TResult> = {
            jobId: args.seed.id,
            service: current.service,
            jobType: args.queueType,
            eventType: "cancelled",
            state: "cancelled",
            previousState: current.state,
            context: current.context,
            tries: current.tries,
            error: "cancelled",
            timestamp: new Date().toISOString(),
          };

          nc.publish(
            `${args.queueBinding.publishPrefix}.${args.seed.id}.cancelled`,
            new TextEncoder().encode(JSON.stringify(event)),
            { headers: headersFromJobContext(event.context) },
          );
          if (args.acquireTransport) await nc.flush();
          return args.acquireTransport
            ? snapshotFromLifecycleEvent(current, event)
            : (lifecycle.apply(event) ?? current);
        }),
      updates: args.updates,
    },
  );
}

export function subscribeToJobUpdates(args: {
  nc: NatsConnection;
  active: Set<Subscription>;
  lifecycle: JobLifecycleTracker;
  service: string;
  queue: ResourceBindingJobsQueue;
  updateSchema: NonNullable<ParticipantJobsMetadata[string]["updateSchema"]>;
  jobId: string;
  options?: JobUpdatesOptions;
}): AsyncResult<JobUpdateSubscription<unknown>, BaseError> {
  return AsyncResult.from(
    Promise.resolve().then(() => {
      if (!args.queue.update || !args.queue.updatesPrefix) {
        return Result.err(
          toUnexpectedError(
            new Error("Job updates are not configured for this queue"),
          ),
        );
      }
      if (!/^[^.>*\s]+$/u.test(args.jobId)) {
        return Result.err(
          new ValidationError({
            errors: [
              {
                path: "/jobId",
                message: "Job id must be one NATS token",
              },
            ],
          }),
        );
      }

      const subscription = args.nc.subscribe(
        `${args.queue.updatesPrefix}.${args.jobId}`,
      );
      args.active.add(subscription);
      const close = () => {
        subscription.unsubscribe();
        args.active.delete(subscription);
      };
      const abort = () => close();
      args.options?.signal?.addEventListener("abort", abort, { once: true });
      if (args.options?.signal?.aborted) close();

      const updates: JobUpdateSubscription<unknown> = {
        unsubscribe: close,
        async *[Symbol.asyncIterator]() {
          let attempt = 0;
          let sequence = 0;
          try {
            for await (const message of subscription) {
              const envelope = decodeJobUpdateEnvelope(message.data);
              if (!envelope || envelope.jobId !== args.jobId) continue;
              if (!isJsonValue(envelope.update)) continue;
              let parsed: unknown;
              if (
                typeof Reflect.get(args.updateSchema, "decode") === "function"
              ) {
                try {
                  parsed = (args.updateSchema as Codec<unknown>).decode(
                    envelope.update,
                  );
                } catch {
                  continue;
                }
              } else {
                parsed = parseSchema(args.updateSchema, envelope.update).take();
              }
              if (isErr(parsed)) continue;
              const lifecycleAttempt =
                args.lifecycle.attempt({
                  service: args.service,
                  jobType: args.queue.queueType,
                  id: args.jobId,
                }) ?? 0;
              if (lifecycleAttempt > attempt) {
                attempt = lifecycleAttempt;
                sequence = 0;
              }
              if (envelope.attempt < attempt) continue;
              if (envelope.attempt > attempt) {
                attempt = envelope.attempt;
                sequence = 0;
              }
              if (envelope.sequence <= sequence) continue;
              sequence = envelope.sequence;
              yield parsed;
            }
          } finally {
            close();
            args.options?.signal?.removeEventListener("abort", abort);
          }
        },
      };
      return Result.ok(updates);
    }),
  );
}

export function createNoopJobWorkerHost(): JobWorkerHostAdapter {
  return new JobWorkerHostAdapter({
    stop: () => AsyncResult.ok(undefined),
    join: () => AsyncResult.ok(undefined),
  });
}

export function createJobsFacade<
  TJobs extends ParticipantJobsMetadata,
  TClient,
>(args: {
  serviceName: string;
  contractId?: string;
  contractDigest?: string;
  log: LoggerLike;
  nc: NatsConnection;
  contractJobs: TJobs;
  readHistory: (
    queue: string,
    jobId: string,
  ) => Promise<Array<{ seq: number; data: Uint8Array }>>;
  transport: TrellisTransportProvider;
  acquireTimeoutMs: number;
  intakeOwner: Pick<
    TrellisServiceRuntimeFor<RuntimeApi>,
    "declareFrameworkIntake" | "retractFrameworkIntake"
  >;
  client: TClient;
  jobsBinding?: ResourceBindingJobs;
  workStream?: string;
}): ManagedJobsFacade<TJobs, TClient> {
  const handlers = new Map<
    string,
    {
      handler: RegisteredJobHandler<unknown, unknown>;
      concurrency: number;
    }
  >();
  const jobsFacade: Record<string, unknown> = {};
  const lifecycle = createJobLifecycleTracker(args.nc);
  const updateSubscriptions = new Set<Subscription>();
  const keyCoordinator = createNatsJobKeyCoordinator(args.nc);
  const jobsBinding = args.jobsBinding
    ? normalizeResourceJobsBinding(args.jobsBinding)
    : undefined;
  const manager = new InternalJobManager<unknown, unknown>({
    nc: jetstream(args.nc),
    jobs: jobsBinding,
    keyCoordinator,
  });
  const acquireSubmissionTransport = async () => {
    if (!(args.transport instanceof TransportGenerationManager)) {
      return undefined;
    }
    return await args.transport.acquireCurrent({
      deadlineMs: Date.now() + args.acquireTimeoutMs,
    });
  };
  let activeHost: JobWorkerHostAdapter | undefined;
  // Started hosts that can stop taking jobs without cancelling running ones.
  const drainable: Array<{ drain(): Promise<void> }> = [];
  let startupPromise:
    Promise<Result<JobWorkerHostAdapter, BaseError>> | undefined;
  let stopPromise: Promise<Result<void, BaseError>> | undefined;
  const startupCancellation = new AbortController();
  const startingHosts = new Set<{ stop(reason?: unknown): Promise<void> }>();
  const cancellationRegistry = new ActiveJobCancellationRegistry();

  for (const queueType of Object.keys(args.contractJobs ?? {})) {
    const queueBinding = jobsBinding?.queues[queueType];
    const updateSchema = args.contractJobs[queueType]?.updateSchema;
    if (queueBinding) lifecycle.watch(queueBinding);

    const updates = (jobId: string, options?: JobUpdatesOptions) => {
      if (!queueBinding || !updateSchema) {
        return AsyncResult.err(
          toUnexpectedError(
            new Error(`Job updates are unavailable for queue '${queueType}'`),
          ),
        );
      }
      return subscribeToJobUpdates({
        nc: args.nc,
        active: updateSubscriptions,
        lifecycle,
        service: args.serviceName,
        queue: queueBinding,
        updateSchema,
        jobId,
        options,
      });
    };

    jobsFacade[queueType] = {
      updates,
      create: (payload) =>
        AsyncResult.from(
          (async () => {
            let lease: TransportLease | undefined;
            try {
              if (!jobsBinding) {
                return Result.err(
                  toUnexpectedError(new Error("Jobs bindings are unavailable")),
                );
              }
              const queueBinding = jobsBinding.queues[queueType];
              if (!queueBinding) {
                return Result.err(
                  toUnexpectedError(
                    new Error(
                      `Jobs binding for queue '${queueType}' is unavailable`,
                    ),
                  ),
                );
              }

              lease = await acquireSubmissionTransport();
              const submissionManager = lease
                ? manager.withTransport(
                    jetstream(lease.nc),
                    createNatsJobKeyCoordinator(lease.nc),
                  )
                : manager;
              const created = await submissionManager.create(
                queueType,
                payload === undefined ? {} : payload,
              );
              return Result.ok(
                createJobRef({
                  readHistory: args.readHistory,
                  nc: args.nc,
                  acquireTransport:
                    args.transport instanceof TransportGenerationManager
                      ? acquireSubmissionTransport
                      : undefined,
                  queueType,
                  jobsBinding,
                  queueBinding,
                  seed: created as JobSnapshot<unknown, unknown>,
                  lifecycle,
                  updates: (options) => updates(created.id, options),
                }),
              );
            } catch (cause) {
              if (
                cause instanceof JobNotEnqueuedError ||
                cause instanceof TransportError
              ) {
                return Result.err(cause);
              }
              return Result.err(
                resourceExhausted("jobs", queueType, cause) ??
                  toUnexpectedError(cause),
              );
            } finally {
              lease?.release();
            }
          })(),
        ),
      submit: (payload) =>
        AsyncResult.from(
          (async () => {
            let lease: TransportLease | undefined;
            try {
              if (!jobsBinding) {
                return Result.err(
                  toUnexpectedError(new Error("Jobs bindings are unavailable")),
                );
              }
              const queueBinding = jobsBinding.queues[queueType];
              if (!queueBinding) {
                return Result.err(
                  toUnexpectedError(
                    new Error(
                      `Jobs binding for queue '${queueType}' is unavailable`,
                    ),
                  ),
                );
              }

              lease = await acquireSubmissionTransport();
              const submissionManager = lease
                ? manager.withTransport(
                    jetstream(lease.nc),
                    createNatsJobKeyCoordinator(lease.nc),
                  )
                : manager;
              const outcome = await submissionManager.submit(
                queueType,
                payload === undefined ? {} : payload,
              );
              if (outcome.kind === "accepted") {
                return Result.ok({
                  kind: "accepted",
                  key: outcome.key,
                  ref: createJobRef({
                    readHistory: args.readHistory,
                    nc: args.nc,
                    acquireTransport:
                      args.transport instanceof TransportGenerationManager
                        ? acquireSubmissionTransport
                        : undefined,
                    queueType,
                    jobsBinding,
                    queueBinding,
                    seed: outcome.job as JobSnapshot<unknown, unknown>,
                    lifecycle,
                    updates: (options) => updates(outcome.job.id, options),
                  }),
                });
              }
              if (outcome.kind === "replaced") {
                return Result.ok({
                  kind: "replaced",
                  key: outcome.key,
                  replaced: outcome.replaced,
                  ref: createJobRef({
                    readHistory: args.readHistory,
                    nc: args.nc,
                    acquireTransport:
                      args.transport instanceof TransportGenerationManager
                        ? acquireSubmissionTransport
                        : undefined,
                    queueType,
                    jobsBinding,
                    queueBinding,
                    seed: outcome.job as JobSnapshot<unknown, unknown>,
                    lifecycle,
                    updates: (options) => updates(outcome.job.id, options),
                  }),
                });
              }
              return Result.ok(outcome);
            } catch (cause) {
              if (cause instanceof TransportError) return Result.err(cause);
              return Result.err(
                resourceExhausted("jobs", queueType, cause) ??
                  toUnexpectedError(cause),
              );
            } finally {
              lease?.release();
            }
          })(),
        ),
      handle: (handler, options) => {
        if (handlers.has(queueType)) {
          throw new Error(
            `Job handler for queue '${queueType}' is already registered`,
          );
        }
        if (activeHost || startupPromise) {
          throw new Error(
            `Job handler for queue '${queueType}' cannot be registered after worker startup has begun`,
          );
        }
        const concurrency = options?.concurrency ?? 1;
        if (!Number.isInteger(concurrency) || concurrency < 1) {
          throw new Error(
            `Job handler for queue '${queueType}' has invalid concurrency ${concurrency}; expected a positive integer`,
          );
        }
        handlers.set(queueType, {
          concurrency,
          handler: async (job) =>
            await handler({
              job,
              client: args.client,
            }),
        });
      },
    } satisfies ServiceJobQueue<unknown, unknown, unknown, TClient>;
  }

  const managedWorkers: ManagedJobWorkers = {
    drain: async () => {
      // Workers still starting have taken no job: cancel their startup.
      if (startupPromise) {
        await managedWorkers.stop();
        return;
      }
      await Promise.allSettled(drainable.map((host) => host.drain()));
    },
    start: () => {
      if (activeHost) {
        return AsyncResult.ok(activeHost);
      }
      if (startupPromise) {
        return AsyncResult.from(startupPromise);
      }

      startupPromise = (async () => {
        startupCancellation.signal.throwIfAborted();
        const selectedQueues = [...handlers.keys()];
        if (selectedQueues.length === 0) {
          const host = createNoopJobWorkerHost();
          activeHost = host;
          return Result.ok(host);
        }

        if (!jobsBinding || !args.workStream) {
          return Result.err(
            toUnexpectedError(
              new Error(
                "Jobs infrastructure bindings are unavailable for this service",
              ),
            ),
          );
        }

        const workStream = args.workStream;

        const hosts = [] as Array<{ stop(): Promise<void> }>;
        try {
          for (const queueType of selectedQueues) {
            const queueBinding = jobsBinding.queues[queueType];
            if (!queueBinding) {
              throw new Error(`Unknown jobs queue '${queueType}'`);
            }
            const updateSchema = args.contractJobs[queueType]?.updateSchema;
            const workerUpdates = (
              jobId: string,
              nc: NatsConnection,
              lifecycle: JobLifecycleTracker,
              options?: JobUpdatesOptions,
            ) => {
              if (!updateSchema) {
                return AsyncResult.err(
                  toUnexpectedError(
                    new Error(
                      `Job updates are unavailable for queue '${queueType}'`,
                    ),
                  ),
                );
              }
              return subscribeToJobUpdates({
                nc,
                active: updateSubscriptions,
                lifecycle,
                service: args.serviceName,
                queue: queueBinding,
                updateSchema,
                jobId,
                options,
              });
            };
            const registration = handlers.get(queueType);
            if (!registration) {
              throw new Error(
                `No job handler registered for queue '${queueType}'`,
              );
            }

            const workerOptions: StartNatsWorkerHostOptions<unknown> = {
              getLatestLifecycleEvent: async (job) =>
                getLatestLifecycleEvent(
                  undefined,
                  "JOBS",
                  queueBinding.publishPrefix,
                  job,
                  () =>
                    context.with(jobProducerContext(job.context), () =>
                      args.readHistory(queueType, job.id),
                    ),
                ),
              nats: args.nc,
              instanceId: newId("owner"),
              queueTypes: [queueType],
              queueConcurrency: {
                [queueType]: registration.concurrency,
              },
              manager,
              heartbeatPublisher: args.nc,
              getProjectedJob: (job) =>
                Promise.resolve(
                  lifecycle.get({
                    service: job.service,
                    jobType: job.type,
                    id: job.id,
                  }),
                ),
              handler: async (
                job: InternalActiveJob<unknown, unknown>,
                session: JobReceivingSession<unknown>,
              ) => {
                const receivingNc = session.nc ?? args.nc;
                const receivingLifecycle =
                  args.transport instanceof TransportGenerationManager
                    ? createJobLifecycleTracker(receivingNc)
                    : lifecycle;
                if (receivingLifecycle !== lifecycle) {
                  receivingLifecycle.watch(queueBinding);
                }
                let updateSequence = 0;
                let attemptActive = true;
                const hasPayloadCodec =
                  args.contractJobs[queueType]?.payload !== undefined;
                const publicJob = new PublicActiveJob(
                  createJobRef({
                    readHistory: args.readHistory,
                    nc: receivingNc,
                    queueType,
                    jobsBinding,
                    queueBinding,
                    seed: job.job() as JobSnapshot<unknown, unknown>,
                    lifecycle: receivingLifecycle,
                    updates: (options) =>
                      workerUpdates(
                        job.job().id,
                        receivingNc,
                        receivingLifecycle,
                        options,
                      ),
                  }),
                  hasPayloadCodec ? job.job().payload : undefined,
                  job.context(),
                  () => job.isCancelled(),
                  {
                    heartbeat: () => wrapVoidTask(() => job.heartbeat()),
                    trigger: job.job().trigger,
                    progress: (value: JobProgress) =>
                      wrapVoidTask(() => job.updateProgress(value)),
                    log: (entry: JobLogEntry) =>
                      wrapVoidTask(() => job.log(entry.level, entry.message)),
                    emitUpdate: (value: unknown) =>
                      AsyncResult.from(
                        Promise.resolve().then(() => {
                          if (!attemptActive) {
                            return Result.err(
                              toUnexpectedError(
                                new Error("Job attempt is no longer active"),
                              ),
                            );
                          }
                          if (
                            !queueBinding.update ||
                            !queueBinding.updatesPrefix ||
                            !updateSchema
                          ) {
                            return Result.err(
                              toUnexpectedError(
                                new Error(
                                  `Job updates are unavailable for queue '${queueType}'`,
                                ),
                              ),
                            );
                          }
                          let encoded = value;
                          if (
                            typeof Reflect.get(updateSchema, "encode") ===
                            "function"
                          ) {
                            try {
                              encoded = (updateSchema as Codec<unknown>).encode(
                                value,
                              );
                            } catch (cause) {
                              return Result.err(toUnexpectedError(cause));
                            }
                          }
                          if (!isJsonValue(encoded)) {
                            return Result.err(
                              new ValidationError({
                                errors: [
                                  {
                                    path: "/",
                                    message:
                                      "Job update must be JSON-serializable",
                                  },
                                ],
                              }),
                            );
                          }
                          const parsed =
                            typeof Reflect.get(updateSchema, "encode") ===
                            "function"
                              ? encoded
                              : parseSchema(updateSchema, encoded).take();
                          if (isErr(parsed)) return parsed;
                          updateSequence += 1;
                          try {
                            receivingNc.publish(
                              `${queueBinding.updatesPrefix}.${job.job().id}`,
                              new TextEncoder().encode(
                                JSON.stringify({
                                  jobId: job.job().id,
                                  attempt: job.job().tries + 1,
                                  sequence: updateSequence,
                                  timestamp: new Date().toISOString(),
                                  update: parsed,
                                }),
                              ),
                            );
                            return Result.ok(undefined);
                          } catch (cause) {
                            return Result.err(toUnexpectedError(cause));
                          }
                        }),
                      ),
                    waitFor: (target, fn) => job.waitFor(target, fn),
                    redeliveryCount: job.redeliveryCount(),
                    signal: job.signal,
                    cancellationReason: () => job.cancellationToken().reason(),
                  },
                );

                const active = trace.getActiveSpan()?.spanContext();
                const attempt =
                  active && isSpanContextValid(active) ? active : undefined;
                const jobErrorContext = {
                  jobType: queueType,
                  requestId: job.context().requestId,
                  service: args.serviceName,
                  contractId: args.contractId,
                  contractDigest: args.contractDigest,
                  traceId: attempt?.traceId ?? job.context().traceId,
                };
                // The job ID is the reference Console and the CLI show.
                const logJobFailure = (error: BaseError) =>
                  logFailure(args.log, error, {
                    route: queueType,
                    requestId: jobErrorContext.requestId,
                    traceId: jobErrorContext.traceId,
                    ...(attempt ? { spanId: attempt.spanId } : {}),
                    service: args.serviceName,
                    extra: {
                      job_id: job.job().id,
                      producer_trace_id: job.context().traceId,
                      tries: job.job().tries,
                      retry: error instanceof RetryJobError,
                    },
                  });

                let handled: unknown | Result<never, BaseError>;
                try {
                  handled = (await registration.handler(publicJob)).take();
                } catch (cause) {
                  const annotatedError = annotateHandlerBoundaryError(
                    cause,
                    jobErrorContext,
                  );
                  logJobFailure(annotatedError);
                  const signal =
                    annotatedError instanceof RetryJobError
                      ? InternalJobProcessError.retryable
                      : InternalJobProcessError.failed;
                  throw signal(serializeJobHandlerError(annotatedError));
                } finally {
                  attemptActive = false;
                  if (receivingLifecycle !== lifecycle) {
                    receivingLifecycle.stop();
                  }
                }
                if (isErr(handled)) {
                  const annotatedError = annotateHandlerBoundaryError(
                    handled.error,
                    jobErrorContext,
                  );
                  logJobFailure(annotatedError);
                  const signal =
                    annotatedError instanceof RetryJobError
                      ? InternalJobProcessError.retryable
                      : InternalJobProcessError.failed;
                  throw signal(serializeJobHandlerError(annotatedError));
                }
                return handled;
              },
            };
            startupCancellation.signal.throwIfAborted();
            if (args.transport instanceof TransportGenerationManager) {
              const host = startManagedJobWorkerHost(
                {
                  jobs: jobsBinding,
                  workStream,
                },
                {
                  ...workerOptions,
                  transport: args.transport,
                  intakeOwner: args.intakeOwner,
                  queueType,
                  cancellationRegistry,
                },
              );
              hosts.push(host);
              drainable.push(host);
              startingHosts.add(host);
              await host.ready;
            } else {
              const host = await startNatsWorkerHostFromBinding(
                {
                  jobs: jobsBinding,
                  workStream,
                },
                workerOptions,
              );
              hosts.push(host);
              startingHosts.add(host);
            }
          }
        } catch (cause) {
          const stopResults = await Promise.allSettled(
            hosts.map((host) => host.stop()),
          );
          const stopErrors = stopResults
            .filter(
              (result): result is PromiseRejectedResult =>
                result.status === "rejected",
            )
            .map((result) => result.reason);
          if (stopErrors.length > 0) {
            return Result.err(
              toUnexpectedError(new AggregateError([cause, ...stopErrors])),
            );
          }
          if (
            startupCancellation.signal.aborted &&
            cause === startupCancellation.signal.reason
          ) {
            return Result.ok(createNoopJobWorkerHost());
          }
          return Result.err(toUnexpectedError(cause));
        }

        activeHost = new JobWorkerHostAdapter({
          stop: () =>
            wrapVoidTask(async () => {
              for (const host of hosts) {
                await host.stop();
              }
            }),
          join: () => AsyncResult.ok(undefined),
        });
        return Result.ok(activeHost);
      })().finally(() => {
        startupPromise = undefined;
        startingHosts.clear();
      });

      return AsyncResult.from(startupPromise);
    },
    stop: () => {
      if (stopPromise) {
        return AsyncResult.from(stopPromise);
      }
      stopPromise = (async () => {
        startupCancellation.abort();
        const stoppingStartupHosts = Promise.allSettled(
          [...startingHosts].map((host) =>
            host.stop(startupCancellation.signal.reason),
          ),
        );
        const startup = startupPromise;
        if (startup) {
          const started = await startup;
          await stoppingStartupHosts;
          if (isErr(started)) {
            return Result.ok(undefined);
          }
        }
        if (!activeHost) {
          for (const subscription of updateSubscriptions) {
            subscription.unsubscribe();
          }
          updateSubscriptions.clear();
          lifecycle.stop();
          return Result.ok(undefined);
        }

        const host = activeHost;
        try {
          return await host.stop();
        } finally {
          for (const subscription of updateSubscriptions) {
            subscription.unsubscribe();
          }
          updateSubscriptions.clear();
          lifecycle.stop();
          if (activeHost === host) {
            activeHost = undefined;
          }
          stopPromise = undefined;
        }
      })();

      return AsyncResult.from(stopPromise);
    },
  };

  Object.defineProperty(jobsFacade, MANAGED_JOB_WORKERS, {
    value: managedWorkers,
    enumerable: false,
  });

  return jobsFacade as ManagedJobsFacade<TJobs, TClient>;
}
