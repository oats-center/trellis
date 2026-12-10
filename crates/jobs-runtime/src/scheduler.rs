//! Active-active recurring job scheduler loop and manual schedule trigger.
//!
//! Multiple replicas may run [`run_scheduler_loop`] concurrently against the
//! same PostgreSQL database: [`JobsStore::claim_due_schedules`] locks due rows
//! with `FOR UPDATE SKIP LOCKED` and advances `next_run_at_ms` atomically so
//! concurrent replicas never produce duplicate enqueues.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use time::format_description::well_known::Rfc3339;
use time::OffsetDateTime;
use trellis_rs::jobs::events::{self, EventMeta};
use trellis_rs::jobs::publisher::JobEventHeaders;
use trellis_rs::jobs::types::{JobContext, JobTrigger, JobTriggerKind};
use trellis_rs::jobs::JobsRuntime;

use crate::bindings::JobResourceResolver;
use crate::storage::{ClaimedDueSchedule, JobScheduleRecord, JobsStore};

const SYNC_INTERVAL: Duration = Duration::from_secs(2);
const TICK_INTERVAL: Duration = Duration::from_millis(250);
const INITIAL_RETRY_BACKOFF: Duration = Duration::from_secs(1);
const MAX_RETRY_BACKOFF: Duration = Duration::from_secs(60);
const CLAIM_BATCH_LIMIT: i64 = 64;

#[derive(Debug, Clone)]
struct PendingPublish {
    claimed: ClaimedDueSchedule,
    next_attempt: Instant,
    backoff: Duration,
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
    let mut pending_publishes: HashMap<String, PendingPublish> = HashMap::new();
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
                if let Err(error) = process_due_schedules_with_backoff(
                    &jobs_runtime,
                    &store,
                    &mut pending_publishes,
                )
                .await
                {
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

/// Atomically claims all due schedules via `FOR UPDATE SKIP LOCKED` and enqueues
/// their jobs with deterministic `Nats-Msg-Id` deduplication keys.
pub async fn process_due_schedules(
    jobs_runtime: &JobsRuntime,
    store: &Arc<JobsStore>,
) -> Result<(), String> {
    let mut pending_publishes = HashMap::new();
    process_due_schedules_with_backoff(jobs_runtime, store, &mut pending_publishes).await
}

async fn process_due_schedules_with_backoff(
    jobs_runtime: &JobsRuntime,
    store: &Arc<JobsStore>,
    pending_publishes: &mut HashMap<String, PendingPublish>,
) -> Result<(), String> {
    let now_instant = Instant::now();

    // Retry any previously claimed schedules whose NATS publish transiently failed.
    let retry_keys: Vec<String> = pending_publishes
        .iter()
        .filter(|(_, entry)| now_instant >= entry.next_attempt)
        .map(|(key, _)| key.clone())
        .collect();
    for key in retry_keys {
        let Some(mut entry) = pending_publishes.remove(&key) else {
            continue;
        };
        if let Err(error) = enqueue_scheduled_job(
            jobs_runtime,
            &entry.claimed.schedule,
            entry.claimed.fired_slot_ms,
            Some(entry.claimed.msg_id.clone()),
        )
        .await
        {
            entry.backoff = (entry.backoff * 2).min(MAX_RETRY_BACKOFF);
            entry.next_attempt = now_instant + entry.backoff;
            tracing::warn!(
                deployment_id = %entry.claimed.schedule.deployment_id,
                job_type = %entry.claimed.schedule.job_type,
                retry_in_ms = entry.backoff.as_millis() as u64,
                %error,
                "retrying claimed scheduled job publish failed"
            );
            pending_publishes.insert(key, entry);
        }
    }

    let now_ms = now_epoch_ms();
    let claimed = store
        .claim_due_schedules(now_ms, CLAIM_BATCH_LIMIT)
        .await
        .map_err(|error| error.to_string())?;

    for item in claimed {
        if let Err(error) = enqueue_scheduled_job(
            jobs_runtime,
            &item.schedule,
            item.fired_slot_ms,
            Some(item.msg_id.clone()),
        )
        .await
        {
            tracing::warn!(
                deployment_id = %item.schedule.deployment_id,
                job_type = %item.schedule.job_type,
                retry_in_ms = INITIAL_RETRY_BACKOFF.as_millis() as u64,
                %error,
                "claimed scheduled job publish failed; queuing idempotent retry"
            );
            pending_publishes.insert(
                item.msg_id.clone(),
                PendingPublish {
                    claimed: item,
                    next_attempt: now_instant + INITIAL_RETRY_BACKOFF,
                    backoff: INITIAL_RETRY_BACKOFF,
                },
            );
        }
    }

    Ok(())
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
