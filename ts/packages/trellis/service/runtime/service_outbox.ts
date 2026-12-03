import type { ServiceEventLeaf } from "./service_types.ts";
// Every service serves requests: select the provider protocol build before
// anything uses the protocol.
import "../../auth/protocol_wasm_provider.ts";
import { newId } from "../../values.ts";
import type { RuntimeApi } from "../../participant_runtime/api.ts";
import type { ParticipantJobsMetadata } from "../../participant_runtime/metadata.ts";
import { AsyncResult, isErr, Result } from "@oatscenter/result";
import type { ActiveEventFacade } from "../../session.ts";
import { UnexpectedError, ValidationError } from "../../errors/index.ts";
import { prepareJobSubmission } from "./internal_jobs/job-manager.ts";
import type {
  JobKeyConcurrencyBinding,
  JobQueuePolicyBinding,
} from "./internal_jobs/key-coordinator.ts";
import {
  defaultSqlOutboxTables,
  type OutboxMessage,
  type PreparedOutboxRecord,
  preparedTrellisEventToOutboxRecord,
  type SqlExecutor,
  SqlOutboxRepository,
  type SqlOutboxTables,
} from "../outbox_inbox.ts";

type ResourceBindingJobsQueue = {
  queueType: string;
  publishPrefix: string;
  workSubject: string;
  consumerName: string;
  payload: { schema: string };
  update?: { schema: string };
  updatesPrefix?: string;
  result?: { schema: string };
  maxDeliver: number;
  backoffMs: number[];
  ackWaitMs: number;
  defaultDeadlineMs?: number;
  keyConcurrency?: JobKeyConcurrencyBinding;
  queue?: JobQueuePolicyBinding;
};

type ResourceBindingJobs = {
  serviceName: string;
  namespace: string;
  workStream?: string;
  queues: Record<string, ResourceBindingJobsQueue>;
};

import type {
  SqlOutboxEventEnqueueFacade,
  SqlOutboxJobEnqueueFacade,
  SqlOutboxTransactionRunner,
  TrellisServiceSqlOutboxOptions,
} from "./service_types.ts";

export function toUnexpectedError(cause: unknown): UnexpectedError {
  return cause instanceof UnexpectedError
    ? cause
    : new UnexpectedError({ cause });
}

export function resolveSqlOutboxTables(
  tables: Partial<SqlOutboxTables> | undefined,
): SqlOutboxTables {
  return {
    outbox: tables?.outbox ?? defaultSqlOutboxTables.outbox,
    inbox: tables?.inbox ?? defaultSqlOutboxTables.inbox,
  };
}

export function createSqlOutboxBaseExecutor<TTx>(
  options: TrellisServiceSqlOutboxOptions<TTx>,
): SqlExecutor {
  return options.executor;
}

export function createSqlOutboxTransactionRunner<TTx>(
  options: TrellisServiceSqlOutboxOptions<TTx>,
): SqlOutboxTransactionRunner<TTx> {
  return options.transaction;
}

type SqlOutboxEventEnqueueLeaf = {
  enqueue(
    event: Record<string, unknown>,
  ): AsyncResult<OutboxMessage, ValidationError | UnexpectedError>;
};

export function createSqlOutboxEventEnqueueFacade<
  TEventApi extends RuntimeApi,
>(args: {
  event: ActiveEventFacade<TEventApi>;
  repository: SqlOutboxRepository;
  onEnqueued(): void;
}): SqlOutboxEventEnqueueFacade<TEventApi> {
  const facade: Record<string, Record<string, SqlOutboxEventEnqueueLeaf>> = {};
  const source = args.event as Record<string, Record<string, ServiceEventLeaf>>;

  for (const [groupName, leaves] of Object.entries(source)) {
    const group: Record<string, SqlOutboxEventEnqueueLeaf> = {};
    for (const [leafName, leaf] of Object.entries(leaves)) {
      group[leafName] = {
        enqueue: (payload) =>
          AsyncResult.from(
            (async () => {
              const prepared = leaf.prepare(payload).take();
              if (isErr(prepared)) return Result.err(prepared.error);
              const record = preparedTrellisEventToOutboxRecord(prepared);
              try {
                const message = await args.repository.enqueue(record);
                args.onEnqueued();
                return Result.ok(message);
              } catch (cause) {
                return Result.err(toUnexpectedError(cause));
              }
            })(),
          ),
      };
    }
    Object.defineProperty(facade, groupName, {
      value: group,
      enumerable: true,
      configurable: true,
    });
  }

  return facade as SqlOutboxEventEnqueueFacade<TEventApi>;
}

export function createSqlOutboxJobEnqueueFacade<
  TJobs extends ParticipantJobsMetadata,
>(args: {
  contractJobs: TJobs;
  jobsBinding?: ResourceBindingJobs;
  repository: SqlOutboxRepository;
  onEnqueued(): void;
}): SqlOutboxJobEnqueueFacade<TJobs> {
  const facade: Record<string, Record<string, unknown>> = {};

  for (const queueType of Object.keys(
    args.contractJobs as Record<string, unknown>,
  )) {
    const jobsBinding = args.jobsBinding;
    const queueBinding = jobsBinding?.queues[queueType];
    const queue = queueType;
    facade[queue] = {
      create: (payload: unknown) => {
        if (!queueBinding) {
          return AsyncResult.err(
            new ValidationError({
              errors: [
                {
                  path: "/",
                  message: `Jobs binding unavailable for queue '${queue}'`,
                },
              ],
            }),
          );
        }
        const submissionId = newId("jobSubmission");
        const jobId = newId("job");
        const submission = prepareJobSubmission({
          submissionId,
          mode: "create",
          service: jobsBinding.serviceName,
          queue,
          jobId,
          payload,
          createdAt: new Date().toISOString(),
        });

        const record: PreparedOutboxRecord = {
          id: submissionId,
          kind: "job.create",
          name: queue,
          subject: `${queueBinding.publishPrefix}.${jobId}.created`,
          payload: JSON.stringify(submission),
          headers: {
            "request-id": submission.context.requestId,
            traceparent: submission.context.traceparent,
            ...(submission.context.tracestate
              ? { tracestate: submission.context.tracestate }
              : {}),
          },
        };

        return AsyncResult.from(
          (async () => {
            try {
              await args.repository.enqueue(record);
              args.onEnqueued();
              return Result.ok({
                submissionId,
                jobId,
                queue,
                mode: "create",
              });
            } catch (cause) {
              return Result.err(toUnexpectedError(cause));
            }
          })(),
        );
      },
      submit: (payload: unknown) => {
        if (!queueBinding) {
          return AsyncResult.err(
            new ValidationError({
              errors: [
                {
                  path: "/",
                  message: `Jobs binding unavailable for queue '${queue}'`,
                },
              ],
            }),
          );
        }
        const submissionId = newId("jobSubmission");
        const jobId = newId("job");
        const submission = prepareJobSubmission({
          submissionId,
          mode: "submit",
          service: jobsBinding.serviceName,
          queue,
          jobId,
          payload,
          createdAt: new Date().toISOString(),
        });

        const record: PreparedOutboxRecord = {
          id: submissionId,
          kind: "job.submit",
          name: queue,
          subject: `${queueBinding.publishPrefix}.${jobId}.created`,
          payload: JSON.stringify(submission),
          headers: {
            "request-id": submission.context.requestId,
            traceparent: submission.context.traceparent,
            ...(submission.context.tracestate
              ? { tracestate: submission.context.tracestate }
              : {}),
          },
        };

        return AsyncResult.from(
          (async () => {
            try {
              await args.repository.enqueue(record);
              args.onEnqueued();
              return Result.ok({
                submissionId,
                jobId,
                queue,
                mode: "submit",
              });
            } catch (cause) {
              return Result.err(toUnexpectedError(cause));
            }
          })(),
        );
      },
    };
  }

  return facade as SqlOutboxJobEnqueueFacade<TJobs>;
}
