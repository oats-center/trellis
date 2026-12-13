import { type StaticDecode, Type } from "typebox";

export const JobLogEntrySchema = Type.Object({
  timestamp: Type.String({ format: "date-time" }),
  level: Type.Union([
    Type.Literal("info"),
    Type.Literal("warn"),
    Type.Literal("error"),
  ]),
  message: Type.String(),
});

export const JobProgressSchema = Type.Object({
  step: Type.Optional(Type.String()),
  message: Type.Optional(Type.String()),
  current: Type.Optional(Type.Integer({ minimum: 0 })),
  total: Type.Optional(Type.Integer({ minimum: 0 })),
});

export type JobProgress = StaticDecode<typeof JobProgressSchema>;
export type JobLogEntry = StaticDecode<typeof JobLogEntrySchema>;

export const JobContextSchema = Type.Object({
  requestId: Type.String({ minLength: 1 }),
  traceId: Type.String({ pattern: "^[0-9a-f]{32}$" }),
  traceparent: Type.String({
    pattern: "^[0-9a-f]{2}-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}$",
  }),
  tracestate: Type.Optional(Type.String({ minLength: 1 })),
});

export type JobContext = StaticDecode<typeof JobContextSchema>;

export const JobTriggerSchema = Type.Object({
  kind: Type.Union([
    Type.Literal("schedule"),
    Type.Literal("operation"),
    Type.Literal("rpc"),
    Type.Literal("event"),
    Type.Literal("manualReplay"),
    Type.Literal("serviceCode"),
    Type.Literal("parentJob"),
  ]),
  id: Type.Optional(Type.String({ minLength: 1 })),
  subject: Type.Optional(Type.String({ minLength: 1 })),
  operationId: Type.Optional(Type.String({ minLength: 1 })),
  parentJobId: Type.Optional(Type.String({ minLength: 1 })),
  traceId: Type.Optional(Type.String({ pattern: "^[0-9a-f]{32}$" })),
  requestId: Type.Optional(Type.String({ minLength: 1 })),
  scheduledAt: Type.Optional(Type.String({ minLength: 1 })),
});

export const JobLineageSchema = Type.Object({
  parentJobId: Type.Optional(Type.String({ minLength: 1 })),
  rootJobId: Type.Optional(Type.String({ minLength: 1 })),
  operationId: Type.Optional(Type.String({ minLength: 1 })),
  relatedKeys: Type.Optional(Type.Array(Type.String({ minLength: 1 }))),
});

export const JobWaitTargetSchema = Type.Object({
  kind: Type.Union([
    Type.Literal("job"),
    Type.Literal("operation"),
    Type.Literal("external"),
  ]),
  id: Type.Optional(Type.String({ minLength: 1 })),
  operationId: Type.Optional(Type.String({ minLength: 1 })),
  service: Type.Optional(Type.String({ minLength: 1 })),
  system: Type.Optional(Type.String({ minLength: 1 })),
  type: Type.Optional(Type.String({ minLength: 1 })),
  operation: Type.Optional(Type.String({ minLength: 1 })),
  key: Type.Optional(Type.String({ minLength: 1 })),
  label: Type.Optional(Type.String({ minLength: 1 })),
});

export const JobWaitEdgeSchema = Type.Object({
  id: Type.String({ minLength: 1 }),
  target: JobWaitTargetSchema,
  startedAt: Type.String({ format: "date-time" }),
  label: Type.Optional(Type.String({ minLength: 1 })),
});

export type JobTrigger = StaticDecode<typeof JobTriggerSchema>;
export type JobLineage = StaticDecode<typeof JobLineageSchema>;
export type JobWaitTarget = StaticDecode<typeof JobWaitTargetSchema>;
export type JobWaitEdge = StaticDecode<typeof JobWaitEdgeSchema>;
