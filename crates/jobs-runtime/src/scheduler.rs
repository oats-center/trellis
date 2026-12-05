//! Leader-elected recurring job scheduler loop and manual schedule trigger.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use sha2::{Digest as _, Sha256};
use time::format_description::well_known::Rfc3339;
use time::OffsetDateTime;
use trellis_rs::jobs::events::{self, EventMeta};
use trellis_rs::jobs::publisher::JobEventHeaders;
use trellis_rs::jobs::types::{JobContext, JobTrigger, JobTriggerKind};
use trellis_rs::jobs::JobsRuntime;
use trellis_runtime_support::schedule::resolve_due_and_next_ms;

use crate::bindings::JobResourceResolver;
use crate::storage::{JobScheduleRecord, SqliteJobsStore};

const SYNC_INTERVAL: Duration = Duration::from_secs(2);
const TICK_INTERVAL: Duration = Duration::from_millis(250);
const INITIAL_RETRY_BACKOFF: Duration = Duration::from_secs(1);
const MAX_RETRY_BACKOFF: Duration = Duration::from_secs(60);

#[derive(Debug, Clone, Copy)]
struct ScheduleRetryState {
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

/// Runs the leader-elected recurring job scheduler loop until cancelled.
pub async fn run_scheduler_loop(
    jobs_runtime: JobsRuntime,
    store: Arc<SqliteJobsStore>,
    resolver: Arc<dyn JobResourceResolver>,
) {
    let mut sync_ticks = tokio::time::interval(SYNC_INTERVAL);
    let mut fire_ticks = tokio::time::interval(TICK_INTERVAL);
    let mut retries: HashMap<(String, String), ScheduleRetryState> = HashMap::new();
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
                if let Err(error) =
                    process_due_schedules_with_backoff(&jobs_runtime, &store, &mut retries).await
                {
                    tracing::warn!(%error, "retrying Jobs schedule tick");
                }
            }
        }
    }
}

/// Refreshes active scheduled job bindings from Auth into SQLite.
pub async fn sync_active_schedules(
    store: &Arc<SqliteJobsStore>,
    resolver: &Arc<dyn JobResourceResolver>,
) -> Result<(), String> {
    let bindings = resolver.list_scheduled_bindings().await?;
    let now_ms = now_epoch_ms();
    let store = Arc::clone(store);
    tokio::task::spawn_blocking(move || store.sync_schedules(&bindings, now_ms))
        .await
        .map_err(|error| format!("schedule sync join error: {error}"))?
        .map_err(|error| error.to_string())
}

/// Evaluates all due schedules and enqueues their jobs with deterministic
/// `Nats-Msg-Id` deduplication keys.
pub async fn process_due_schedules(
    jobs_runtime: &JobsRuntime,
    store: &Arc<SqliteJobsStore>,
) -> Result<(), String> {
    let mut retries = HashMap::new();
    process_due_schedules_with_backoff(jobs_runtime, store, &mut retries).await
}

async fn process_due_schedules_with_backoff(
    jobs_runtime: &JobsRuntime,
    store: &Arc<SqliteJobsStore>,
    retries: &mut HashMap<(String, String), ScheduleRetryState>,
) -> Result<(), String> {
    let now_ms = now_epoch_ms();
    let now_instant = Instant::now();
    let due = {
        let store = Arc::clone(store);
        tokio::task::spawn_blocking(move || store.list_due_schedules(now_ms))
            .await
            .map_err(|error| format!("list due schedules join error: {error}"))?
            .map_err(|error| error.to_string())?
    };

    for schedule in due {
        let key = (schedule.deployment_id.clone(), schedule.job_type.clone());
        if let Some(state) = retries.get(&key) {
            if now_instant < state.next_attempt {
                continue;
            }
        }
        let Some(due_slot_ms) = schedule.next_run_at_ms else {
            continue;
        };
        let (cron, every_ms, tz) = schedule.effective_cadence();
        let (latest_due_ms, next_future_ms) =
            match resolve_due_and_next_ms(cron, every_ms, tz, due_slot_ms, now_ms) {
                Ok(pair) => pair,
                Err(error) => {
                    tracing::warn!(
                        deployment_id = %schedule.deployment_id,
                        job_type = %schedule.job_type,
                        %error,
                        "invalid schedule cadence; skipping tick"
                    );
                    continue;
                }
            };

        let missed = latest_due_ms > due_slot_ms;
        if missed && schedule.misfire == "skip" {
            let store = Arc::clone(store);
            let deployment_id = schedule.deployment_id.clone();
            let job_type = schedule.job_type.clone();
            tokio::task::spawn_blocking(move || {
                store.record_schedule_skip(&deployment_id, &job_type, next_future_ms, 0, 1, now_ms)
            })
            .await
            .map_err(|error| error.to_string())?
            .map_err(|error| error.to_string())?;
            continue;
        }

        let skipped_misfire_delta = u64::from(missed);

        if schedule.overlap == "skip" {
            let has_active = {
                let store = Arc::clone(store);
                let service = schedule.service.clone();
                let job_type = schedule.job_type.clone();
                tokio::task::spawn_blocking(move || {
                    store.has_active_scheduled_job(&service, &job_type)
                })
                .await
                .map_err(|error| error.to_string())?
                .map_err(|error| error.to_string())?
            };
            if has_active {
                let store = Arc::clone(store);
                let deployment_id = schedule.deployment_id.clone();
                let job_type = schedule.job_type.clone();
                tokio::task::spawn_blocking(move || {
                    store.record_schedule_skip(
                        &deployment_id,
                        &job_type,
                        next_future_ms,
                        1,
                        skipped_misfire_delta,
                        now_ms,
                    )
                })
                .await
                .map_err(|error| error.to_string())?
                .map_err(|error| error.to_string())?;
                continue;
            }
        }

        let msg_id = format!(
            "sched:{}:{}:{}",
            schedule.deployment_id, schedule.job_type, latest_due_ms
        );
        let job_id =
            match enqueue_scheduled_job(jobs_runtime, &schedule, latest_due_ms, Some(msg_id)).await
            {
                Ok(job_id) => job_id,
                Err(error) => {
                    let next_backoff = retries
                        .get(&key)
                        .map(|state| (state.backoff * 2).min(MAX_RETRY_BACKOFF))
                        .unwrap_or(INITIAL_RETRY_BACKOFF);
                    retries.insert(
                        key,
                        ScheduleRetryState {
                            next_attempt: now_instant + next_backoff,
                            backoff: next_backoff,
                        },
                    );
                    tracing::warn!(
                        deployment_id = %schedule.deployment_id,
                        job_type = %schedule.job_type,
                        retry_in_ms = next_backoff.as_millis() as u64,
                        %error,
                        "scheduled job publish failed; backing off without blocking other schedules"
                    );
                    continue;
                }
            };

        let store = Arc::clone(store);
        let deployment_id = schedule.deployment_id.clone();
        let job_type = schedule.job_type.clone();
        if let Err(error) = tokio::task::spawn_blocking(move || {
            store.record_schedule_fire(
                &deployment_id,
                &job_type,
                latest_due_ms,
                next_future_ms,
                &job_id,
                skipped_misfire_delta,
                now_ms,
            )
        })
        .await
        .map_err(|error| error.to_string())
        .and_then(|result| result.map_err(|error| error.to_string()))
        {
            tracing::warn!(
                deployment_id = %schedule.deployment_id,
                job_type = %schedule.job_type,
                %error,
                "failed to checkpoint scheduled job fire; continuing with other schedules"
            );
            continue;
        }
        retries.remove(&key);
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
    let ulid = if let Some(ref msg_id) = deterministic_msg_id {
        let digest = Sha256::digest(msg_id.as_bytes());
        let ts = u64::try_from(scheduled_at_ms.max(0)).unwrap_or(0) & 0x0000_FFFF_FFFF_FFFF;
        let mut rand_bytes = [0u8; 16];
        rand_bytes[6..16].copy_from_slice(&digest[..10]);
        let rand_u128 = u128::from_be_bytes(rand_bytes);
        ulid::Ulid::from((u128::from(ts) << 80) | rand_u128)
    } else {
        ulid::Ulid::generate()
    };
    let job_id = format!("J{ulid}");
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
