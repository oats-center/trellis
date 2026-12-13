import {
  JobLogEntrySchema,
  JobProgressSchema,
  JobContextSchema,
  JobTriggerSchema,
  JobLineageSchema,
  JobWaitEdgeSchema,
} from "../../../job_schemas.ts";
import { type StaticDecode, Type } from "typebox";

export * from "../../../job_schemas.ts";

export const PreparedJobSubmissionSchema = Type.Object({
  submissionId: Type.String({ minLength: 1 }),
  mode: Type.Union([Type.Literal("create"), Type.Literal("submit")]),
  service: Type.String({ minLength: 1 }),
  queue: Type.String({ minLength: 1 }),
  jobId: Type.String({ minLength: 1 }),
  payload: Type.Unknown(),
  createdAt: Type.String({ format: "date-time" }),
  context: JobContextSchema,
  trigger: Type.Optional(JobTriggerSchema),
  lineage: Type.Optional(JobLineageSchema),
});

export type PreparedJobSubmission<TPayload = unknown> = Omit<
  StaticDecode<typeof PreparedJobSubmissionSchema>,
  "payload"
> & { payload: TPayload };

export const JobStateSchema = Type.Union([
  Type.Literal("pending"),
  Type.Literal("active"),
  Type.Literal("retry"),
  Type.Literal("completed"),
  Type.Literal("failed"),
  Type.Literal("cancelled"),
  Type.Literal("expired"),
  Type.Literal("skipped"),
  Type.Literal("stale"),
  Type.Literal("dead"),
  Type.Literal("dismissed"),
]);

export type JobState = StaticDecode<typeof JobStateSchema>;

export const JobSchema = Type.Object({
  id: Type.String({ minLength: 1 }),
  service: Type.String({ minLength: 1 }),
  type: Type.String({ minLength: 1 }),
  state: JobStateSchema,
  context: JobContextSchema,
  payload: Type.Unknown(),
  result: Type.Optional(Type.Unknown()),
  createdAt: Type.String({ format: "date-time" }),
  updatedAt: Type.String({ format: "date-time" }),
  startedAt: Type.Optional(Type.String({ format: "date-time" })),
  completedAt: Type.Optional(Type.String({ format: "date-time" })),
  tries: Type.Integer({ minimum: 0 }),
  maxTries: Type.Integer({ minimum: 1 }),
  lastError: Type.Optional(Type.String()),
  deadline: Type.Optional(Type.String({ format: "date-time" })),
  progress: Type.Optional(JobProgressSchema),
  logs: Type.Optional(Type.Array(JobLogEntrySchema)),
  trigger: Type.Optional(JobTriggerSchema),
  lineage: Type.Optional(JobLineageSchema),
  waitingOn: Type.Optional(Type.Array(JobWaitEdgeSchema)),
});

export type Job<TPayload = unknown, TResult = unknown> = Omit<
  StaticDecode<typeof JobSchema>,
  "payload" | "result"
> & {
  payload: TPayload;
  result?: TResult;
};

export const JobEventSchema = Type.Object({
  jobId: Type.String({ minLength: 1 }),
  service: Type.String({ minLength: 1 }),
  jobType: Type.String({ minLength: 1 }),
  eventType: Type.Union([
    Type.Literal("created"),
    Type.Literal("started"),
    Type.Literal("retry"),
    Type.Literal("progress"),
    Type.Literal("logged"),
    Type.Literal("completed"),
    Type.Literal("failed"),
    Type.Literal("cancelled"),
    Type.Literal("expired"),
    Type.Literal("skipped"),
    Type.Literal("stale"),
    Type.Literal("heartbeat"),
    Type.Literal("staleCompletionIgnored"),
    Type.Literal("retried"),
    Type.Literal("dead"),
    Type.Literal("dismissed"),
    Type.Literal("waiting"),
    Type.Literal("resumed"),
  ]),
  state: JobStateSchema,
  previousState: Type.Optional(JobStateSchema),
  context: JobContextSchema,
  tries: Type.Integer({ minimum: 0 }),
  maxTries: Type.Optional(Type.Integer({ minimum: 1 })),
  error: Type.Optional(Type.String()),
  progress: Type.Optional(JobProgressSchema),
  logs: Type.Optional(Type.Array(JobLogEntrySchema)),
  payload: Type.Optional(Type.Unknown()),
  result: Type.Optional(Type.Unknown()),
  deadline: Type.Optional(Type.String({ format: "date-time" })),
  trigger: Type.Optional(JobTriggerSchema),
  lineage: Type.Optional(JobLineageSchema),
  waitEdge: Type.Optional(JobWaitEdgeSchema),
  timestamp: Type.String({ format: "date-time" }),
});

export type JobEvent<TPayload = unknown, TResult = unknown> = Omit<
  StaticDecode<typeof JobEventSchema>,
  "payload" | "result"
> & {
  payload?: TPayload;
  result?: TResult;
};

export const WorkerHeartbeatSchema = Type.Object({
  service: Type.String({ minLength: 1 }),
  jobType: Type.String({ minLength: 1 }),
  instanceId: Type.String({ minLength: 1 }),
  concurrency: Type.Optional(Type.Integer({ minimum: 1 })),
  version: Type.Optional(Type.String({ minLength: 1 })),
  timestamp: Type.String({ format: "date-time" }),
});

export type WorkerHeartbeat = StaticDecode<typeof WorkerHeartbeatSchema>;
