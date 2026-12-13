//! Active-active recurring job scheduler loop and manual schedule trigger.
//!
//! Multiple replicas may run [`run_scheduler_loop`] concurrently against the
//! same PostgreSQL database: [`JobsStore::claim_due_schedules`] locks due rows
//! with `FOR UPDATE SKIP LOCKED`, advances `next_run_at_ms`, and inserts a
//! durable outbox row in `trellis_jobs.pending_schedule_publishes` inside the
//! same transaction. Outbox rows are drained and deleted only after JetStream
//! acknowledges the deterministic `Nats-Msg-Id` publish, so crashes or
//! failovers between commit and publish never lose a claimed slot.

use std::sync::Arc;
use std::time::Duration;

use time::format_description::well_known::Rfc3339;
use time::OffsetDateTime;
use trellis_rs::jobs::events::{self, EventMeta};
use trellis_rs::jobs::publisher::JobEventHeaders;
use trellis_rs::jobs::types::{JobContext, JobTrigger, JobTriggerKind};
use trellis_rs::jobs::JobsRuntime;

use crate::bindings::JobResourceResolver;
use crate::storage::{JobScheduleRecord, JobsStore};

const SYNC_INTERVAL: Duration = Duration::from_secs(2);
const TICK_INTERVAL: Duration = Duration::from_millis(250);
const INITIAL_RETRY_BACKOFF: Duration = Duration::from_secs(1);
const MAX_RETRY_BACKOFF: Duration = Duration::from_secs(60);
const CLAIM_BATCH_LIMIT: i64 = 64;

fn retry_backoff_ms(attempts: u64) -> i64 {
    let shift = u32::try_from(attempts).unwrap_or(u32::MAX).min(16);
    let initial_ms = i64::try_from(INITIAL_RETRY_BACKOFF.as_millis()).unwrap_or(1_000);
    let max_ms = i64::try_from(MAX_RETRY_BACKOFF.as_millis()).unwrap_or(60_000);
    initial_ms.checked_shl(shift).unwrap_or(max_ms).min(max_ms)
}

/// Formats epoch milliseconds as RFC 3339 UTC.
pub(crate) fn format_epoch_ms(epoch_ms: i64) -> String {
    let nanos = i128::from(epoch_ms) * 1_000_000;
    OffsetDateTime::from_unix_timestamp_nanos(nanos)
        .ok()
        .and_then(|dt| dt.format(&Rfc3339).ok())
        .unwrap_or_else(|| "1970-01-01T00:00:00Z".to_owned())
}

/// Returns current wall-clock time in epoch milliseconds.
pub(crate) fn now_epoch_ms() -> i64 {
    let nanos = OffsetDateTime::now_utc().unix_timestamp_nanos();
    i64::try_from(nanos / 1_000_000).unwrap_or(0)
}

/// Runs the active-active recurring job scheduler loop until cancelled.
pub async fn run_scheduler_loop(
    jobs_runtime: JobsRuntime,
    store: Arc<JobsStore>,
    resolver: Arc<dyn JobResourceResolver>,
) {
    let mut sync_ticks = tokio::time::interval(SYNC_INTERVAL);
    let mut fire_ticks = tokio::time::interval(TICK_INTERVAL);
    sync_ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    fire_ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    loop {
        tokio::select! {
            _ = sync_ticks.tick() => {
                if let Err(error) = sync_active_schedules(&store, &resolver).await {
                    tracing::warn!(%error, "retrying Jobs schedule sync");
                }
            }
            _ = fire_ticks.tick() => {
                if let Err(error) = process_due_schedules(&jobs_runtime, &store).await {
                    tracing::warn!(%error, "retrying Jobs schedule tick");
                }
            }
        }
    }
}

/// Refreshes active scheduled job bindings from Auth into PostgreSQL.
pub async fn sync_active_schedules(
    store: &Arc<JobsStore>,
    resolver: &Arc<dyn JobResourceResolver>,
) -> Result<(), String> {
    let bindings = resolver.list_scheduled_bindings().await?;
    let now_ms = now_epoch_ms();
    store
        .sync_schedules(&bindings, now_ms)
        .await
        .map_err(|error| error.to_string())
}

/// Atomically claims due schedules into `trellis_jobs.pending_schedule_publishes`
/// and drains due outbox rows with deterministic `Nats-Msg-Id` deduplication keys.
pub async fn process_due_schedules(
    jobs_runtime: &JobsRuntime,
    store: &Arc<JobsStore>,
) -> Result<(), String> {
    let now_ms = now_epoch_ms();
    store
        .claim_due_schedules(now_ms, CLAIM_BATCH_LIMIT)
        .await
        .map_err(|error| error.to_string())?;
    let _ = drain_pending_schedule_publishes(jobs_runtime, store, now_ms).await?;
    Ok(())
}

/// Drains due rows from `trellis_jobs.pending_schedule_publishes`, deleting
/// each row only after JetStream acknowledges the publish or persisting bounded
/// retry backoff when JetStream rejects or times out.
pub async fn drain_pending_schedule_publishes(
    jobs_runtime: &JobsRuntime,
    store: &Arc<JobsStore>,
    now_ms: i64,
) -> Result<usize, String> {
    let pending = store
        .claim_due_pending_schedule_publishes(now_ms, CLAIM_BATCH_LIMIT)
        .await
        .map_err(|error| error.to_string())?;

    let mut published = 0usize;
    for item in pending {
        match enqueue_scheduled_job(
            jobs_runtime,
            &item.schedule,
            item.fired_slot_ms,
            Some(item.msg_id.clone()),
        )
        .await
        {
            Ok(_job_id) => {
                store
                    .complete_pending_schedule_publish(&item.msg_id)
                    .await
                    .map_err(|error| error.to_string())?;
                published += 1;
            }
            Err(error) => {
                let backoff_ms = retry_backoff_ms(item.attempts);
                let next_attempt_ms = now_epoch_ms().saturating_add(backoff_ms);
                tracing::warn!(
                    deployment_id = %item.schedule.deployment_id,
                    job_type = %item.schedule.job_type,
                    msg_id = %item.msg_id,
                    attempts = item.attempts.saturating_add(1),
                    retry_in_ms = backoff_ms,
                    %error,
                    "claimed scheduled job publish failed; deferring durable retry"
                );
                store
                    .defer_pending_schedule_publish(&item.msg_id, next_attempt_ms, &error)
                    .await
                    .map_err(|store_error| store_error.to_string())?;
            }
        }
    }

    Ok(published)
}

/// Publishes one scheduled `Created` `JobEvent` into the deployment's `JOBS` prefix.
///
/// `JOBS_WORK` sources `trellis.jobs.*.*.*.created` automatically so workers
/// receive the job without any additional publish.
pub async fn enqueue_scheduled_job(
    jobs_runtime: &JobsRuntime,
    schedule: &JobScheduleRecord,
    scheduled_at_ms: i64,
    deterministic_msg_id: Option<String>,
) -> Result<String, String> {
    let job_id = if let Some(ref msg_id) = deterministic_msg_id {
        crate::storage::deterministic_schedule_job_id(scheduled_at_ms, msg_id)
    } else {
        format!("J{}", ulid::Ulid::generate())
    };
    let request_id = format!("RQ{}", ulid::Ulid::generate());
    let trace_id = format!("{:032x}", ulid::Ulid::generate().0);
    let span_id = &trace_id[..16];
    let context = JobContext {
        request_id: request_id.clone(),
        trace_id: trace_id.clone(),
        traceparent: format!("00-{trace_id}-{span_id}-01"),
        tracestate: None,
    };

    let payload: serde_json::Value =
        serde_json::from_str(&schedule.payload_json).unwrap_or_else(|_| serde_json::json!({}));
    let now_ms = now_epoch_ms();
    let now_rfc = format_epoch_ms(now_ms);
    let scheduled_at = format_epoch_ms(scheduled_at_ms);
    let max_tries = u64::try_from(schedule.max_deliver.max(1)).unwrap_or(5);
    let deadline = schedule.default_deadline_ms.and_then(|ms| {
        if ms <= 0 {
            None
        } else {
            Some(format_epoch_ms(now_ms.saturating_add(ms)))
        }
    });

    let mut event = events::created(
        EventMeta {
            job_id: &job_id,
            context: &context,
            service: &schedule.service,
            job_type: &schedule.job_type,
            timestamp: &now_rfc,
        },
        payload,
        max_tries,
        deadline.as_deref(),
    );
    event.trigger = Some(JobTrigger {
        kind: JobTriggerKind::Schedule,
        id: Some(format!("{}:{}", schedule.deployment_id, schedule.job_type)),
        subject: None,
        operation_id: None,
        parent_job_id: None,
        trace_id: Some(trace_id),
        request_id: Some(request_id),
        scheduled_at: Some(scheduled_at),
    });

    let headers = JobEventHeaders::from(&event.context);
    let body = serde_json::to_vec(&event).map_err(|error| error.to_string())?;
    let subject = format!("{}.{}.created", schedule.publish_prefix, job_id);
    jobs_runtime
        .publish_event_payload_with_msg_id(subject, headers, deterministic_msg_id.as_deref(), body)
        .await
        .map_err(|error| error.to_string())?;

    Ok(job_id)
}
