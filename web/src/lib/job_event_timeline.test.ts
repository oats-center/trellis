import { deepEqual, equal } from "node:assert/strict";
import { test } from "node:test";

import {
  buildJobTimeline,
  initialJobQueueWaitMs,
  type JobTimelineEvent,
  jobTimelineEventsForAttempt,
} from "./job_event_timeline.ts";

const start = new Date("2026-07-10T20:00:40.000Z");

function event(
  sequence: number,
  type: string,
  state: string,
  milliseconds: number,
  values: Partial<JobTimelineEvent> = {},
): JobTimelineEvent {
  return {
    sequence,
    type,
    state,
    timestamp: new Date(start.getTime() + milliseconds).toISOString(),
    tries: 1,
    ...values,
  };
}

test("buildJobTimeline creates an execution story and nests dependency waits", () => {
  const waitEdge = {
    id: "wait-ai",
    startedAt: new Date(start.getTime() + 35).toISOString(),
    target: {
      kind: "external" as const,
      system: "ai",
      operation: "chat-completions",
      key: "glm-ocr:latest",
      label: "AI API",
    },
  };
  const timeline = buildJobTimeline([
    event(1, "created", "pending", -580_000),
    event(2, "started", "active", 0, { previousState: "pending" }),
    event(3, "progress", "active", 17, {
      progress: { step: "reading-input", message: "Reading OCR input." },
    }),
    event(4, "progress", "active", 31, {
      progress: {
        step: "ocr-page",
        message: "Extracting page 1.",
        current: 1,
        total: 1,
      },
    }),
    event(5, "waiting", "active", 41, { waitEdge }),
    event(6, "resumed", "active", 2_225, { waitEdge }),
    event(7, "progress", "active", 2_231, {
      progress: {
        step: "completed",
        message: "OCR completed.",
        current: 1,
        total: 1,
      },
    }),
    event(8, "completed", "completed", 2_243, { previousState: "active" }),
  ]);

  deepEqual(
    timeline.map((phase) => phase.kind),
    ["queue", "execution", "outcome"],
  );

  const queue = timeline[0];
  equal(queue.kind, "queue");
  if (queue.kind !== "queue") return;
  equal(queue.duration, "9m 40.000s");
  equal(queue.transition, "pending → active");

  const execution = timeline[1];
  equal(execution.kind, "execution");
  if (execution.kind !== "execution") return;
  equal(execution.duration, "2.243s");
  equal(execution.steps.length, 3);
  equal(execution.steps[1].detail, "ocr-page · Reported count: 1 of 1");
  deepEqual(
    execution.steps.map((step) => step.interval),
    ["17ms", "14ms", "2.200s"],
  );
  equal(execution.steps[1].waits.length, 1);
  equal(execution.steps[1].waits[0].label, "AI API");
  equal(execution.steps[1].waits[0].duration, "2.190s");
  equal(execution.steps[1].waits[0].type, "waiting → resumed");

  const outcome = timeline[2];
  equal(outcome.kind, "outcome");
  if (outcome.kind !== "outcome") return;
  equal(outcome.label, "Completed");
  equal(outcome.duration, "2.243s");
});

test("work reports retain historical counts, omit zero totals, and restart intervals per attempt", () => {
  const phases = buildJobTimeline([
    event(1, "started", "active", 0),
    event(2, "progress", "active", 100, {
      progress: { message: "Identifying", current: 0n, total: 0n },
    }),
    event(3, "progress", "active", 1500, {
      progress: { message: "Transcribing", current: 0n, total: 10n },
    }),
    event(4, "progress", "active", 3000, {
      progress: { message: "Committed", current: 10n, total: 10n },
    }),
    event(5, "failed", "failed", 3100),
    event(6, "retried", "retry", 3500, { tries: 2 }),
    event(7, "started", "active", 4000, { tries: 2 }),
    event(8, "progress", "active", 4200, {
      tries: 2,
      progress: { message: "Restarted" },
    }),
  ]);
  const executions = phases.filter((phase) => phase.kind === "execution");
  deepEqual(
    executions[0].steps.map((step) => step.detail),
    [undefined, "Reported count: 0 of 10", "Reported count: 10 of 10"],
  );
  deepEqual(
    executions[0].steps.map((step) => step.interval),
    ["100ms", "1.400s", "1.500s"],
  );
  equal(executions[1].steps[0].interval, "200ms");
});

test("buildJobTimeline keeps dependency waits without a preceding step at execution level", () => {
  const waitEdge = {
    id: "wait-job",
    startedAt: start.toISOString(),
    target: { kind: "job" as const, id: "job-2" },
  };
  const timeline = buildJobTimeline([
    event(1, "started", "active", 0),
    event(2, "waiting", "active", 5, { waitEdge }),
    event(3, "resumed", "active", 25, { waitEdge }),
  ]);

  const execution = timeline[0];
  equal(execution.kind, "execution");
  if (execution.kind !== "execution") return;
  equal(execution.waits.length, 1);
  equal(execution.waits[0].duration, "25ms");
});

test("buildJobTimeline retains unmatched and uncommon runtime events", () => {
  const resumed = event(1, "resumed", "active", 0, {
    waitEdge: {
      id: "missing-wait",
      startedAt: start.toISOString(),
      target: { kind: "job", id: "job-2" },
    },
  });
  const heartbeat = event(2, "heartbeat", "active", 1);
  const timeline = buildJobTimeline([heartbeat, resumed]);

  equal(timeline.length, 1);
  const execution = timeline[0];
  equal(execution.kind, "execution");
  if (execution.kind !== "execution") return;
  deepEqual(
    execution.events.map((item) => item.label),
    ["Resumed", "Still working"],
  );
});

test("buildJobTimeline preserves terminal error evidence", () => {
  const timeline = buildJobTimeline([
    event(1, "started", "active", 0),
    event(2, "error", "failed", 243, {
      error: JSON.stringify({ message: "Model request timed out" }),
      previousState: "active",
    }),
  ]);

  const outcome = timeline[1];
  equal(outcome.kind, "outcome");
  if (outcome.kind !== "outcome") return;
  equal(outcome.label, "Failed");
  equal(outcome.detail, "Model request timed out");
  equal(outcome.duration, "243ms");
});

test("buildJobTimeline represents retries as a new queue and execution cycle", () => {
  const timeline = buildJobTimeline([
    event(1, "created", "pending", 0),
    event(2, "started", "active", 100),
    event(3, "retry", "retry", 250, { previousState: "active" }),
    event(4, "started", "active", 500, { previousState: "retry", tries: 2 }),
    event(5, "completed", "completed", 800, {
      previousState: "active",
      tries: 2,
    }),
  ]);

  deepEqual(
    timeline.map((phase) => phase.kind),
    ["queue", "execution", "outcome", "queue", "execution", "outcome"],
  );
  const retryQueue = timeline[3];
  equal(retryQueue.kind, "queue");
  if (retryQueue.kind !== "queue") return;
  equal(retryQueue.label, "Waiting to retry");
  equal(retryQueue.duration, "250ms");
});

test("buildJobTimeline labels queued terminal duration separately from runtime", () => {
  const timeline = buildJobTimeline([
    event(1, "created", "pending", 0, { tries: 0 }),
    event(2, "cancelled", "cancelled", 243, {
      previousState: "pending",
      tries: 0,
    }),
  ]);

  const outcome = timeline[1];
  equal(outcome.kind, "outcome");
  if (outcome.kind !== "outcome") return;
  equal(outcome.duration, "243ms");
  equal(outcome.durationKind, "queue");
});

test("jobTimelineEventsForAttempt includes the preceding queue boundary", () => {
  const created = event(1, "created", "pending", 0, { tries: 0 });
  const started = event(2, "started", "active", 100, {
    previousState: "pending",
    tries: 1,
  });
  const completed = event(3, "completed", "completed", 200, {
    previousState: "active",
    tries: 1,
  });

  deepEqual(
    jobTimelineEventsForAttempt([created, started, completed], 1).map(
      (item) => item.sequence,
    ),
    [1, 2, 3],
  );

  const retry = event(4, "retry", "retry", 300, {
    previousState: "active",
    tries: 1,
  });
  const restarted = event(5, "started", "active", 500, {
    previousState: "retry",
    tries: 2,
  });
  const selectedRetry = jobTimelineEventsForAttempt(
    [created, started, completed, retry, restarted],
    2,
  );
  deepEqual(
    selectedRetry.map((item) => item.sequence),
    [4, 5],
  );
  deepEqual(
    buildJobTimeline(selectedRetry).map((phase) => phase.kind),
    ["queue", "execution"],
  );

  const priorAttempt = jobTimelineEventsForAttempt(
    [created, started, retry, restarted],
    1,
  );
  deepEqual(
    priorAttempt.map((item) => item.sequence),
    [1, 2, 4],
  );
  deepEqual(
    buildJobTimeline(priorAttempt).map((phase) => phase.kind),
    ["queue", "execution", "outcome"],
  );
});

test("buildJobTimeline preserves recorded log entries", () => {
  const timeline = buildJobTimeline([
    event(1, "started", "active", 0),
    event(2, "logged", "active", 10, {
      logs: [
        {
          timestamp: new Date(start.getTime() + 9).toISOString(),
          level: "warn",
          message: "OCR response omitted page confidence",
        },
      ],
    }),
  ]);

  const execution = timeline[0];
  equal(execution.kind, "execution");
  if (execution.kind !== "execution") return;
  equal(execution.events[0].logs?.[0].level, "warn");
  equal(
    execution.events[0].logs?.[0].message,
    "OCR response omitted page confidence",
  );
});

test("initialJobQueueWaitMs uses Try 1 pickup rather than the latest retry pickup", () => {
  const createdAt = start.toISOString();
  const try1StartedAt = new Date(start.getTime() + 86).toISOString();
  const try5StartedAt = new Date(
    start.getTime() + 11 * 3_600_000 + 37 * 60_000,
  ).toISOString();

  const timeline: JobTimelineEvent[] = [
    event(1, "created", "pending", 0, { tries: 0 }),
    event(2, "started", "active", 86, { previousState: "pending", tries: 1 }),
    event(3, "retry", "retry", 1_200, { previousState: "active", tries: 1 }),
    event(4, "started", "active", 11_200, { previousState: "retry", tries: 2 }),
    event(5, "retry", "retry", 12_000, { previousState: "active", tries: 2 }),
    event(6, "started", "active", 11 * 3_600_000 + 37 * 60_000, {
      previousState: "retry",
      tries: 5,
    }),
  ];

  equal(
    initialJobQueueWaitMs({
      job: {
        createdAt,
        startedAt: try5StartedAt,
        tries: 5n,
      },
      timeline,
    }),
    86,
  );

  // A pending job that has not started yet reports null.
  equal(
    initialJobQueueWaitMs({
      job: {
        createdAt,
        tries: 0n,
      },
      timeline: [event(1, "created", "pending", 0, { tries: 0 })],
    }),
    null,
  );

  // After an operator replays a dead job, queue wait measures from the replay
  // enqueue to Try 1 of the replayed run, ignoring later retries in that run.
  const replayTimeline: JobTimelineEvent[] = [
    ...timeline,
    event(7, "dead", "dead", 11 * 3_600_000 + 37 * 60_000 + 500, {
      previousState: "active",
      tries: 5,
    }),
    event(8, "retried", "pending", 12 * 3_600_000, {
      previousState: "dead",
      tries: 0,
    }),
    event(9, "started", "active", 12 * 3_600_000 + 125, {
      previousState: "pending",
      tries: 1,
    }),
    event(10, "retry", "retry", 12 * 3_600_000 + 400, {
      previousState: "active",
      tries: 1,
    }),
    event(11, "started", "active", 12 * 3_600_000 + 10_400, {
      previousState: "retry",
      tries: 2,
    }),
  ];

  equal(
    initialJobQueueWaitMs({
      job: {
        createdAt,
        startedAt: new Date(
          start.getTime() + 12 * 3_600_000 + 10_400,
        ).toISOString(),
        tries: 2n,
      },
      timeline: replayTimeline,
    }),
    125,
  );

  // When timeline is absent, Try 1 in attempts still wins over job.startedAt.
  equal(
    initialJobQueueWaitMs({
      job: {
        createdAt,
        startedAt: try5StartedAt,
        tries: 5n,
      },
      attempts: [
        { try: 5n, startedAt: try5StartedAt },
        { try: 1n, startedAt: try1StartedAt },
      ],
    }),
    86,
  );

  // When a replayed job's timeline is truncated at the first page, server-provided
  // currentRunEnqueuedAt/currentRunStartedAt establish the replayed run's queue wait
  // instead of falling back to the original run's 86ms pickup.
  const truncatedOriginalOnly = [
    event(1, "created", "pending", 0, { tries: 0 }),
    event(2, "started", "active", 86, { previousState: "pending", tries: 1 }),
  ];
  const replayedEnqueuedAt = new Date(
    start.getTime() + 12 * 3_600_000,
  ).toISOString();
  const replayedStartedAt = new Date(
    start.getTime() + 12 * 3_600_000 + 5_000,
  ).toISOString();
  equal(
    initialJobQueueWaitMs({
      job: {
        createdAt,
        startedAt: replayedStartedAt,
        tries: 1n,
      },
      timeline: truncatedOriginalOnly,
      currentRunEnqueuedAt: replayedEnqueuedAt,
      currentRunStartedAt: replayedStartedAt,
    }),
    5_000,
  );

  // When a replayed run has been enqueued but not yet started, report null instead
  // of the previous run's pickup wait.
  equal(
    initialJobQueueWaitMs({
      job: {
        createdAt,
        startedAt: try1StartedAt,
        tries: 0n,
      },
      timeline: truncatedOriginalOnly,
      currentRunEnqueuedAt: replayedEnqueuedAt,
    }),
    null,
  );
});
