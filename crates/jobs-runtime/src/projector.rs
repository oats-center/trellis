//! JetStream lifecycle projector that folds `trellis.jobs.>` events into PostgreSQL.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

use futures_util::{FutureExt, StreamExt};
use serde_json::Value;
use sqlx::{Acquire as _, PgConnection};
use trellis_rs::jobs::reduce_job_event;
use trellis_rs::jobs::types::{Job, JobEvent, JobEventType};
use trellis_rs::jobs::{JobsRuntime, JobsRuntimeMessage};
use trellis_rs::service::ServerError;
use trellis_runtime_support::postgres::sqlstate;

use crate::bindings::{JobResourceBinding, JobResourceResolver};
use crate::storage::{
    get_job_from_tx, get_job_run_timestamps_from_tx, project_timeline_event_on_tx,
    project_wait_edge_on_tx, upsert_error_projection_on_tx, upsert_job_on_tx,
    JobConcurrencyMetadata, JobProjectionMetadataPatch, JobQueuePolicyMetadata, JobRunTimestamps,
    JobsStore, JobsStoreError,
};

const JOBS_EVENTS_SUBJECT_WILDCARD: &str = "trellis.jobs.>";
const PROJECTOR_CONSUMER_NAME: &str = "jobs-projector";
const PROJECTOR_BATCH_SIZE: usize = 100;

/// Callback invoked after a batch commits so cross-replica `Jobs.Watch` listeners
/// can be notified on `trellis.internal.jobs.projected.<tenant_id>`.
pub type ProjectionWakeupHook = Arc<dyn Fn(String, u64) + Send + Sync>;

/// Returns the internal NATS wakeup subject for projected Jobs updates in `tenant_id`.
#[must_use]
pub fn jobs_projected_wakeup_subject(tenant_id: &str) -> String {
    format!("trellis.internal.jobs.projected.{tenant_id}")
}

#[derive(Clone)]
struct ProjectorEvent {
    event: JobEvent,
    raw_event: Value,
    subject: String,
    stream_sequence: u64,
}

/// Handle to a running background Jobs projector task.
pub struct JobsProjectorHandle {
    task: Option<tokio::task::JoinHandle<Result<(), ServerError>>>,
}

impl JobsProjectorHandle {
    /// Aborts the background projector loop and waits for it to exit.
    pub async fn stop(self) {
        let Some(task) = self.task else {
            return;
        };
        task.abort();
        let _ = task.await;
    }

    /// Waits for the background projector loop to exit and returns its result.
    pub async fn wait(&mut self) -> Result<(), ServerError> {
        let Some(task) = self.task.as_mut() else {
            return Ok(());
        };
        // Joined once: a later stop must not poll the finished task again.
        let joined = task.await;
        self.task = None;
        match joined {
            Ok(result) => result,
            Err(error) if error.is_cancelled() => Ok(()),
            Err(error) => Err(ServerError::Internal(format!(
                "projector loop task failed: {error}"
            ))),
        }
    }
}

/// Starts the background Jobs lifecycle projector for `store`'s tenant.
pub async fn start_jobs_projector(
    jobs_runtime: JobsRuntime,
    store: JobsStore,
    jobs_stream: String,
    resolver: Arc<dyn JobResourceResolver>,
) -> Result<JobsProjectorHandle, ServerError> {
    start_jobs_projector_with_wakeup(jobs_runtime, store, jobs_stream, resolver, None).await
}

/// Starts the background Jobs lifecycle projector with an optional cross-replica
/// projection wakeup callback invoked on `trellis.internal.jobs.projected.<tenant_id>`.
pub async fn start_jobs_projector_with_wakeup(
    jobs_runtime: JobsRuntime,
    store: JobsStore,
    jobs_stream: String,
    resolver: Arc<dyn JobResourceResolver>,
    on_projected: Option<ProjectionWakeupHook>,
) -> Result<JobsProjectorHandle, ServerError> {
    let projection_id = store.projection_id().await.map_err(|error| {
        ServerError::Internal(format!(
            "failed to resolve Jobs projection identity: {error}"
        ))
    })?;
    let consumer_name = projector_consumer_name(&projection_id);
    let mut messages = jobs_runtime
        .filtered_messages(&jobs_stream, &consumer_name, JOBS_EVENTS_SUBJECT_WILDCARD)
        .await
        .map_err(|error| {
            ServerError::Internal(format!(
                "failed to start jobs projector consumer '{consumer_name}' message stream: {error}"
            ))
        })?;
    tracing::info!(
        stream = %jobs_stream,
        consumer = %consumer_name,
        tenant_id = %store.tenant_id(),
        filter = JOBS_EVENTS_SUBJECT_WILDCARD,
        batch_size = PROJECTOR_BATCH_SIZE,
        "started jobs projector consumer"
    );

    let wakeup_subject = jobs_projected_wakeup_subject(store.tenant_id());
    let task = tokio::spawn(async move {
        tracing::debug!(
            stream = %jobs_stream,
            consumer = %consumer_name,
            "jobs projector loop running"
        );
        let mut owners: HashMap<String, JobResourceBinding> = HashMap::new();
        while let Some(message) = messages.next().await {
            let mut batch = Vec::new();
            // Every message in the batch counts toward the processed horizon,
            // including ones that are never projected: key lookups wait for
            // the horizon to reach the stream's last sequence.
            let mut horizon = 0;
            collect_projector_message(
                message,
                &consumer_name,
                &jobs_stream,
                &mut batch,
                &mut horizon,
            )
            .await?;
            while batch.len() < PROJECTOR_BATCH_SIZE {
                let Some(message) = messages.next().now_or_never() else {
                    break;
                };
                let Some(message) = message else {
                    break;
                };
                collect_projector_message(
                    message,
                    &consumer_name,
                    &jobs_stream,
                    &mut batch,
                    &mut horizon,
                )
                .await?;
            }
            // Project only what each event's authorized subject owns. An Auth
            // lookup failure fails the batch unacknowledged, preserving order.
            let mut authorized = Vec::with_capacity(batch.len());
            let mut rejected = Vec::new();
            for (message, event) in batch {
                let owner = match subject_coordinates(&event.subject) {
                    Some((prefix, _)) => match owners.get(prefix) {
                        Some(owner) => Some(owner.clone()),
                        None => {
                            let owner =
                                resolver.by_publish_prefix(prefix).await.map_err(|error| {
                                    ServerError::Internal(format!(
                                        "jobs projector could not resolve queue \
                                        '{prefix}': {error}"
                                    ))
                                })?;
                            if let Some(owner) = &owner {
                                owners.insert(prefix.to_owned(), owner.clone());
                            }
                            owner
                        }
                    },
                    None => None,
                };
                if owner.is_some_and(|owner| owns(&owner, &event)) {
                    authorized.push((message, event));
                } else {
                    tracing::warn!(
                        subject = %event.subject,
                        stream_sequence = event.stream_sequence,
                        service = %event.event.service,
                        job_type = %event.event.job_type,
                        job_id = %event.event.job_id,
                        "rejected jobs event outside its publisher's queue"
                    );
                    rejected.push(message);
                }
            }
            let batch = authorized;

            let started = Instant::now();
            let events = batch
                .iter()
                .map(|(_, event)| event.clone())
                .collect::<Vec<_>>();
            // Transient PostgreSQL failures retry the batch; redelivering an
            // already-committed event is a no-op via `source_sequence`.
            let mut backoff = trellis_runtime_support::Backoff::default();
            let projected = loop {
                let result = async {
                    let projected = project_job_events_with_payloads(&store, &events).await?;
                    store.advance_projected_sequence(horizon).await?;
                    Ok::<_, JobsStoreError>(projected)
                }
                .await;
                match result {
                    Ok(projected) => break projected,
                    Err(error) if error.database_unusable() => {
                        return Err(ServerError::Internal(format!(
                            "the Jobs database is unusable: {error}"
                        )));
                    }
                    Err(error) => {
                        let delay = backoff.failed();
                        if error.transient() {
                            tracing::warn!(
                                %error,
                                retry_in_ms = delay.as_millis(),
                                "jobs projector could not store a batch; it will try again"
                            );
                        } else {
                            tracing::error!(
                                %error,
                                retry_in_ms = delay.as_millis(),
                                "jobs projector could not store a batch; it will try again"
                            );
                        }
                        tokio::time::sleep(delay).await;
                    }
                }
            };
            let projected_count = projected.iter().filter(|job| job.is_some()).count();
            if projected_count > 0 {
                if let Some(ref hook) = on_projected {
                    hook(wakeup_subject.clone(), horizon);
                }
            }
            tracing::debug!(
                stream = %jobs_stream,
                consumer = %consumer_name,
                events = batch.len(),
                projected = projected_count,
                elapsed_ms = started.elapsed().as_millis(),
                "projected jobs event batch"
            );

            let ack_count = batch.len() + rejected.len();
            for (message, _) in batch {
                let _ = message.ack().await;
            }
            for message in rejected {
                let _ = message.ack().await;
            }
            tracing::debug!(
                stream = %jobs_stream,
                consumer = %consumer_name,
                events = ack_count,
                "acked jobs projector batch"
            );
        }
        tracing::info!(
            stream = %jobs_stream,
            consumer = %consumer_name,
            "jobs projector loop ended"
        );
        Ok(())
    });

    Ok(JobsProjectorHandle { task: Some(task) })
}

async fn collect_projector_message(
    message: Result<JobsRuntimeMessage, String>,
    consumer_name: &str,
    jobs_stream: &str,
    batch: &mut Vec<(JobsRuntimeMessage, ProjectorEvent)>,
    horizon: &mut u64,
) -> Result<(), ServerError> {
    let message = message.map_err(|error| {
        ServerError::Internal(format!(
            "jobs projector failed to pull from consumer '{consumer_name}' on \
            stream '{jobs_stream}': {error}"
        ))
    })?;
    if let Ok(sequence) = message.stream_sequence() {
        *horizon = (*horizon).max(sequence);
    }
    let Some(event) = parse_projector_message(&message) else {
        tracing::debug!(
            subject = %message.subject(),
            consumer = consumer_name,
            "acking non-projectable jobs message"
        );
        let _ = message.ack().await;
        return Ok(());
    };
    batch.push((message, event));
    Ok(())
}

fn parse_projector_message(message: &JobsRuntimeMessage) -> Option<ProjectorEvent> {
    let stream_sequence = message.stream_sequence().ok()?;
    let mut raw_event = serde_json::from_slice::<Value>(message.payload()).ok()?;
    if let Value::Object(fields) = &mut raw_event {
        fields.insert(
            "_trellisSubject".to_string(),
            Value::String(message.subject().to_string()),
        );
    }
    let event = serde_json::from_value::<JobEvent>(raw_event.clone()).ok()?;
    Some(ProjectorEvent {
        event,
        raw_event,
        subject: message.subject().to_owned(),
        stream_sequence,
    })
}

/// The queue publish prefix and job ID of a `<prefix>.<job id>.<event>` subject.
fn subject_coordinates(subject: &str) -> Option<(&str, &str)> {
    let (job, _event) = subject.rsplit_once('.')?;
    job.rsplit_once('.')
}

/// Whether the queue that owns an event's subject is the job the payload names.
fn owns(owner: &JobResourceBinding, event: &ProjectorEvent) -> bool {
    subject_coordinates(&event.subject).is_some_and(|(_, job_id)| job_id == event.event.job_id)
        && owner.service == event.event.service
        && owner.job_type == event.event.job_type
}

/// Exact durable consumer name for one Jobs projection identity.
///
/// The runtime telemetry sampler uses this instead of enumerating every
/// historical `jobs-projector-*` consumer.
#[must_use]
pub fn projector_consumer_name(projection_id: &str) -> String {
    format!("{PROJECTOR_CONSUMER_NAME}-{projection_id}")
}

#[cfg(test)]
async fn project_job_event(
    store: &JobsStore,
    event: &JobEvent,
) -> Result<Option<Job>, JobsStoreError> {
    let raw_event = serde_json::to_value(event).map_err(|error| JobsStoreError::EncodeJson {
        model: "job event",
        details: error.to_string(),
    })?;
    project_job_event_with_payload(store, event, &raw_event).await
}

#[cfg(test)]
async fn project_job_event_with_payload(
    store: &JobsStore,
    event: &JobEvent,
    raw_event: &Value,
) -> Result<Option<Job>, JobsStoreError> {
    let mut tx = store.begin_tx().await?;
    let job =
        project_job_event_with_payload_on_tx(&mut tx, store.tenant_id(), event, raw_event, None)
            .await?;
    tx.commit().await?;
    Ok(job)
}

async fn project_job_events_with_payloads(
    store: &JobsStore,
    events: &[ProjectorEvent],
) -> Result<Vec<Option<Job>>, JobsStoreError> {
    let mut tx = store.begin_tx().await?;
    let tenant_id = store.tenant_id();
    let mut projected = Vec::with_capacity(events.len());
    for event in events {
        let sequence =
            i64::try_from(event.stream_sequence).map_err(|_| JobsStoreError::Validation {
                field: "stream sequence",
                details: event.stream_sequence.to_string(),
            })?;
        // A redelivery after a commit whose acknowledgement was lost changes nothing.
        let seen: bool = sqlx::query_scalar!(
            r#"
            SELECT EXISTS(
                SELECT 1
                FROM trellis_jobs.jobs_events_projection
                WHERE tenant_id = $1 AND source_sequence = $2
            ) AS "exists!"
            "#,
            tenant_id,
            sequence,
        )
        .fetch_one(&mut *tx)
        .await?;
        if seen {
            projected.push(None);
            continue;
        }
        // A permanently unprojectable event is rejected alone via a SAVEPOINT;
        // it must not stop the projector or redeliver forever.
        let mut sp = tx.begin().await?;
        match project_job_event_with_payload_on_tx(
            &mut sp,
            tenant_id,
            &event.event,
            &event.raw_event,
            Some(sequence),
        )
        .await
        {
            Ok(job) => {
                sp.commit().await?;
                projected.push(job);
            }
            Err(error) if is_permanent(&error) => {
                sp.rollback().await?;
                tracing::warn!(
                    subject = %event.subject,
                    stream_sequence = event.stream_sequence,
                    job_id = %event.event.job_id,
                    error = %error,
                    "rejected unprojectable jobs event"
                );
                projected.push(None);
            }
            Err(error) => return Err(error),
        }
    }
    tx.commit().await?;
    Ok(projected)
}

/// Whether projecting an event can never succeed, however often it is retried.
fn is_permanent(error: &JobsStoreError) -> bool {
    match error {
        JobsStoreError::Sqlx(sqlx_err) => sqlstate(sqlx_err)
            .as_deref()
            .is_some_and(|code| code.starts_with("22") || code.starts_with("23")),
        JobsStoreError::EncodeJson { .. }
        | JobsStoreError::DecodeJson { .. }
        | JobsStoreError::Validation { .. } => true,
    }
}

async fn project_job_event_with_payload_on_tx(
    conn: &mut PgConnection,
    tenant_id: &str,
    event: &JobEvent,
    raw_event: &Value,
    source_sequence: Option<i64>,
) -> Result<Option<Job>, JobsStoreError> {
    let current = get_job_from_tx(
        conn,
        tenant_id,
        &event.service,
        &event.job_type,
        &event.job_id,
    )
    .await?;
    let existing_run_ts = get_job_run_timestamps_from_tx(
        conn,
        tenant_id,
        &event.service,
        &event.job_type,
        &event.job_id,
    )
    .await?
    .unwrap_or_default();

    let next = reduce_job_event(current.as_ref(), event).or_else(|| job_from_terminal_event(event));
    let projected = next
        .as_ref()
        .zip(current.as_ref())
        .map(|(next, current)| next != current);
    let reason = if projected == Some(false) {
        if current
            .as_ref()
            .is_some_and(|job| trellis_rs::jobs::is_terminal(job.state))
        {
            Some("terminal-precedence")
        } else {
            Some("illegal-transition")
        }
    } else if next.is_none() {
        Some("illegal-transition")
    } else {
        None
    };

    project_timeline_event_on_tx(
        conn,
        tenant_id,
        event,
        raw_event,
        projected.or(Some(next.is_some())),
        reason,
        source_sequence,
    )
    .await?;
    project_wait_edge_on_tx(conn, tenant_id, event).await?;

    let fallback_detail = event.error.as_deref().map(|message| {
        trellis_rs::jobs::types::JobErrorDetail::from_message(
            &event.service,
            &event.job_type,
            message,
        )
    });
    if let Some(detail) = event.error_detail.as_ref().or(fallback_detail.as_ref()) {
        upsert_error_projection_on_tx(
            conn,
            tenant_id,
            &event.service,
            &event.job_type,
            event.state,
            &event.timestamp,
            detail,
        )
        .await?;
    }

    let Some(next) = next else {
        return Ok(None);
    };

    let run_timestamps = next_run_timestamps(existing_run_ts, &next, event);
    let metadata = metadata_patch_from_event_payload(raw_event);
    upsert_job_on_tx(
        conn,
        tenant_id,
        &next,
        Some(&run_timestamps),
        Some(&metadata),
    )
    .await?;
    Ok(Some(next))
}

fn next_run_timestamps(
    existing: JobRunTimestamps,
    next: &Job,
    event: &JobEvent,
) -> JobRunTimestamps {
    match event.event_type {
        JobEventType::Created | JobEventType::Retried => JobRunTimestamps {
            current_run_enqueued_at: Some(event.timestamp.clone()),
            current_run_started_at: None,
        },
        JobEventType::Started => JobRunTimestamps {
            current_run_enqueued_at: existing
                .current_run_enqueued_at
                .or_else(|| Some(next.created_at.clone())),
            current_run_started_at: existing
                .current_run_started_at
                .or_else(|| Some(event.timestamp.clone())),
        },
        _ => JobRunTimestamps {
            current_run_enqueued_at: existing
                .current_run_enqueued_at
                .or_else(|| Some(next.created_at.clone())),
            current_run_started_at: existing
                .current_run_started_at
                .or_else(|| next.started_at.clone()),
        },
    }
}

fn metadata_patch_from_event_payload(raw_event: &Value) -> JobProjectionMetadataPatch {
    JobProjectionMetadataPatch {
        concurrency: raw_event
            .get("concurrency")
            .and_then(concurrency_metadata_from_value),
        queue_policy: raw_event
            .get("queuePolicy")
            .and_then(queue_policy_metadata_from_value),
    }
}

fn job_from_terminal_event(event: &JobEvent) -> Option<Job> {
    if !trellis_rs::jobs::is_terminal(event.state) {
        return None;
    }

    let mut job = Job {
        id: event.job_id.clone(),
        context: event.context.clone(),
        service: event.service.clone(),
        job_type: event.job_type.clone(),
        state: event.state,
        payload: event.payload.clone().unwrap_or(Value::Null),
        result: None,
        created_at: event.timestamp.clone(),
        updated_at: event.timestamp.clone(),
        started_at: None,
        completed_at: Some(event.timestamp.clone()),
        tries: event.tries,
        max_tries: event.max_tries.unwrap_or(event.tries.max(1)),
        last_error: event.error.clone(),
        error_detail: event.error_detail.clone().or_else(|| {
            event.error.as_deref().map(|message| {
                trellis_rs::jobs::types::JobErrorDetail::from_message(
                    &event.service,
                    &event.job_type,
                    message,
                )
            })
        }),
        deadline: event.deadline.clone(),
        progress: event.progress.clone(),
        logs: event.logs.clone(),
        concurrency: event.concurrency.clone(),
        queue_policy: event.queue_policy.clone(),
        trigger: event.trigger.clone(),
        lineage: event.lineage.clone(),
        waiting_on: None,
    };

    if event.event_type == JobEventType::Completed {
        job.result = event.result.clone();
        job.last_error = None;
        job.error_detail = None;
    }

    Some(job)
}

fn concurrency_metadata_from_value(value: &Value) -> Option<JobConcurrencyMetadata> {
    let key = value.get("key")?.as_str()?.to_string();
    let key_hash = value.get("keyHash")?.as_str()?.to_string();
    Some(JobConcurrencyMetadata {
        key,
        key_hash,
        instance_id: optional_string(value, "instanceId"),
        heartbeat_at: optional_string(value, "heartbeatAt"),
        lease_expires_at: optional_string(value, "leaseExpiresAt"),
        stale_takeover_count: value.get("staleTakeoverCount").and_then(Value::as_u64),
    })
}

fn queue_policy_metadata_from_value(value: &Value) -> Option<JobQueuePolicyMetadata> {
    let outcome = value.get("outcome")?.as_str()?.to_string();
    Some(JobQueuePolicyMetadata {
        outcome,
        reason: optional_string(value, "reason"),
        existing_job_id: optional_string(value, "existingJobId"),
        replaced_job_id: optional_string(value, "replacedJobId"),
    })
}

fn optional_string(value: &Value, field: &str) -> Option<String> {
    value.get(field)?.as_str().map(str::to_string)
}

#[cfg(test)]
mod tests {
    use serde_json::json;
    use trellis_rs::jobs::events::{
        cancelled_by_admin, created, dead, failed, resumed, retried_by_admin, started,
        started_with_concurrency, waiting, EventMeta,
    };
    use trellis_rs::jobs::types::{
        JobConcurrency, JobContext, JobLineage, JobState, JobTrigger, JobTriggerKind, JobWaitEdge,
        JobWaitTarget, JobWaitTargetKind,
    };

    use crate::storage::tests::test_store;

    use super::*;

    fn meta<'a>(context: &'a JobContext, job_id: &'a str, timestamp: &'a str) -> EventMeta<'a> {
        EventMeta {
            service: "documents",
            job_type: "document-process",
            job_id,
            context,
            timestamp,
        }
    }

    #[test]
    fn projector_consumer_name_includes_projection_identity() {
        assert_eq!(
            projector_consumer_name("0123456789abcdef"),
            "jobs-projector-0123456789abcdef"
        );
    }

    #[tokio::test]
    async fn project_job_event_upserts_sql_projection() {
        let (_pg, store) = test_store().await;
        let event = created(
            meta(&context(), "job-1", "2026-03-28T12:00:00.000Z"),
            json!({ "documentId": "doc-1" }),
            3,
            None,
        );

        let projected = project_job_event(&store, &event)
            .await
            .expect("projection should succeed")
            .expect("event should reduce");

        assert_eq!(projected.state, JobState::Pending);
        let stored = store
            .get_job("documents", "document-process", "job-1")
            .await
            .expect("get should succeed")
            .expect("job should be stored");
        assert_eq!(stored.id, "job-1");
        assert_eq!(stored.payload, json!({ "documentId": "doc-1" }));
    }

    #[tokio::test]
    async fn project_terminal_event_without_created_keeps_evidence_visible() {
        let (_pg, store) = test_store().await;
        let event = failed(
            meta(&context(), "old-job", "2026-03-28T12:05:00.000Z"),
            1,
            JobState::Active,
            "boom",
        );

        let projected = project_job_event(&store, &event)
            .await
            .expect("projection should succeed")
            .expect("terminal evidence should reduce");

        assert_eq!(projected.id, "old-job");
        assert_eq!(projected.state, JobState::Failed);
        assert_eq!(projected.payload, Value::Null);
        assert_eq!(projected.last_error.as_deref(), Some("boom"));
        let stored = store
            .get_job_by_global_id("old-job")
            .await
            .expect("lookup should succeed")
            .expect("synthetic terminal job should be stored");
        assert_eq!(stored.state, JobState::Failed);
    }

    #[tokio::test]
    async fn project_job_event_projects_keyed_concurrency_metadata() {
        let (_pg, store) = test_store().await;
        let event = created(
            meta(&context(), "job-1", "2026-03-28T12:00:00.000Z"),
            json!({ "documentId": "doc-1" }),
            3,
            None,
        );
        let mut raw_event = serde_json::to_value(&event).expect("event should encode");
        raw_event["concurrency"] = json!({
            "key": "tenant-1:document:doc-1",
            "keyHash": "hash-1",
            "instanceId": "worker-1",
            "heartbeatAt": "2026-03-28T12:00:30.000Z",
            "leaseExpiresAt": "2026-03-28T12:02:30.000Z",
            "staleTakeoverCount": 2
        });

        project_job_event_with_payload(&store, &event, &raw_event)
            .await
            .expect("projection should succeed");

        let metadata = store
            .get_job_metadata("documents", "document-process", "job-1")
            .await
            .expect("metadata get should succeed")
            .expect("metadata should exist");
        let concurrency = metadata.concurrency.expect("concurrency should project");
        assert_eq!(concurrency.key, "tenant-1:document:doc-1");
        assert_eq!(concurrency.key_hash, "hash-1");
        assert_eq!(concurrency.instance_id.as_deref(), Some("worker-1"));
        assert_eq!(concurrency.stale_takeover_count, Some(2));
    }

    #[tokio::test]
    async fn project_job_event_projects_trigger_and_lineage() {
        let (_pg, store) = test_store().await;
        let mut event = created(
            meta(&context(), "child-job", "2026-03-28T12:00:00.000Z"),
            json!({ "documentId": "doc-1" }),
            3,
            None,
        );
        event.trigger = Some(JobTrigger {
            kind: JobTriggerKind::ParentJob,
            id: None,
            subject: None,
            operation_id: None,
            parent_job_id: Some("parent-job".to_string()),
            trace_id: Some("0123456789abcdef0123456789abcdef".to_string()),
            request_id: Some("request-job-1".to_string()),
            scheduled_at: None,
        });
        event.lineage = Some(JobLineage {
            parent_job_id: Some("parent-job".to_string()),
            root_job_id: Some("root-job".to_string()),
            operation_id: None,
            related_keys: None,
        });

        project_job_event(&store, &event)
            .await
            .expect("projection should succeed");

        let projected = store
            .get_job_lineage_by_global_id("child-job")
            .await
            .expect("lineage should read");
        assert_eq!(
            projected.trigger.map(|trigger| trigger.kind),
            Some(JobTriggerKind::ParentJob)
        );
        assert_eq!(
            projected.lineage.and_then(|lineage| lineage.parent_job_id),
            Some("parent-job".to_string())
        );
    }

    #[tokio::test]
    async fn project_started_event_projects_active_key_instance_id() {
        let (_pg, store) = test_store().await;
        let created = created(
            meta(&context(), "job-1", "2026-03-28T12:00:00.000Z"),
            json!({ "documentId": "doc-1" }),
            3,
            None,
        );
        project_job_event(&store, &created)
            .await
            .expect("created projection should succeed");
        let started = started_with_concurrency(
            meta(&context(), "job-1", "2026-03-28T12:01:00.000Z"),
            1,
            JobState::Pending,
            JobConcurrency {
                key: "tenant-1:document:doc-1".to_string(),
                key_hash: "hash-1".to_string(),
                instance_id: Some("worker-1".to_string()),
                slot_token: Some("slot-1".to_string()),
                heartbeat_at: Some("2026-03-28T12:01:00.000Z".to_string()),
                lease_expires_at: Some("2026-03-28T12:03:00.000Z".to_string()),
                stale_takeover_count: Some(0),
            },
        );

        project_job_event(&store, &started)
            .await
            .expect("started projection should succeed");

        let key = store
            .get_projected_key("documents", "document-process", "tenant-1:document:doc-1")
            .await
            .expect("key query should succeed")
            .expect("key should exist");
        assert_eq!(key.active.len(), 1);
        assert_eq!(key.active[0].job_id, "job-1");
        assert_eq!(key.active[0].instance_id.as_deref(), Some("worker-1"));
    }

    #[tokio::test]
    async fn project_job_event_records_timeline_in_sequence_order() {
        let (_pg, store) = test_store().await;
        let created = created(
            meta(&context(), "job-1", "2026-03-28T12:00:00.000Z"),
            json!({ "documentId": "doc-1" }),
            3,
            None,
        );
        let started = started_with_concurrency(
            meta(&context(), "job-1", "2026-03-28T12:00:00.000Z"),
            1,
            JobState::Pending,
            JobConcurrency {
                key: "tenant-1:document:doc-1".to_string(),
                key_hash: "hash-1".to_string(),
                instance_id: Some("worker-1".to_string()),
                slot_token: Some("slot-1".to_string()),
                heartbeat_at: None,
                lease_expires_at: None,
                stale_takeover_count: None,
            },
        );

        project_job_event(&store, &created)
            .await
            .expect("created projection should succeed");
        project_job_event(&store, &started)
            .await
            .expect("started projection should succeed");

        let timeline = store
            .list_timeline_events("job-1", 10)
            .await
            .expect("timeline should list");
        assert_eq!(timeline.len(), 2);
        assert_eq!(timeline[0].sequence, 1);
        assert_eq!(timeline[0].event_type, "created");
        assert_eq!(timeline[1].sequence, 2);
        assert_eq!(timeline[1].event_type, "started");
        assert_eq!(timeline[1].worker_instance_id.as_deref(), Some("worker-1"));
    }

    #[tokio::test]
    async fn project_job_event_projects_and_clears_current_waits() {
        let (_pg, store) = test_store().await;
        let created = created(
            meta(&context(), "job-1", "2026-03-28T12:00:00.000Z"),
            json!({ "documentId": "doc-1" }),
            3,
            None,
        );
        let started = started_with_concurrency(
            meta(&context(), "job-1", "2026-03-28T12:01:00.000Z"),
            1,
            JobState::Pending,
            JobConcurrency {
                key: "tenant-1:document:doc-1".to_string(),
                key_hash: "hash-1".to_string(),
                instance_id: Some("worker-1".to_string()),
                slot_token: Some("slot-1".to_string()),
                heartbeat_at: None,
                lease_expires_at: None,
                stale_takeover_count: None,
            },
        );
        let wait_edge = JobWaitEdge {
            id: "wait-1".to_string(),
            target: JobWaitTarget {
                kind: JobWaitTargetKind::Job,
                id: Some("child-job".to_string()),
                operation_id: None,
                label: None,
                service: Some("documents".to_string()),
                target_type: Some("document-process".to_string()),
                system: None,
                operation: None,
                key: None,
            },
            started_at: "2026-03-28T12:02:00.000Z".to_string(),
            label: None,
        };

        project_job_event(&store, &created)
            .await
            .expect("created projection should succeed");
        project_job_event(&store, &started)
            .await
            .expect("started projection should succeed");
        project_job_event(
            &store,
            &waiting(
                meta(&context(), "job-1", "2026-03-28T12:02:00.000Z"),
                1,
                wait_edge.clone(),
            ),
        )
        .await
        .expect("waiting projection should succeed");

        let waits = store
            .list_current_waits("job-1")
            .await
            .expect("waits should list");
        assert_eq!(waits.len(), 1);
        assert_eq!(waits[0].wait_edge.id, "wait-1");
        let timeline = store
            .list_timeline_events("job-1", 10)
            .await
            .expect("timeline should list");
        assert_eq!(timeline[2].event_type, "waiting");
        assert!(timeline[2].raw_event_json.contains("waitEdge"));

        project_job_event(
            &store,
            &resumed(
                meta(&context(), "job-1", "2026-03-28T12:03:00.000Z"),
                1,
                wait_edge,
            ),
        )
        .await
        .expect("resumed projection should succeed");
        assert!(store
            .list_current_waits("job-1")
            .await
            .expect("waits should list")
            .is_empty());
    }

    #[tokio::test]
    async fn project_job_events_with_payloads_replays_many_events() {
        let (_pg, store) = test_store().await;
        let events = (0..500)
            .map(|index| {
                let job_id = format!("job-{index}");
                let event = created(
                    meta(&context(), &job_id, "2026-03-28T12:00:00.000Z"),
                    json!({ "documentId": format!("doc-{index}") }),
                    3,
                    None,
                );
                delivered(event, index as u64 + 1)
            })
            .collect::<Vec<_>>();

        let projected = project_job_events_with_payloads(&store, &events)
            .await
            .expect("batch projection should succeed");

        assert_eq!(projected.len(), 500);
        assert!(projected.iter().all(Option::is_some));
        let stored = store
            .get_job("documents", "document-process", "job-499")
            .await
            .expect("get should succeed")
            .expect("last job should be stored");
        assert_eq!(stored.payload, json!({ "documentId": "doc-499" }));
    }

    #[tokio::test]
    async fn project_admin_reason_into_timeline_message() {
        let (_pg, store) = test_store().await;
        let created = created(
            meta(&context(), "job-1", "2026-03-28T12:00:00.000Z"),
            json!({ "documentId": "doc-1" }),
            3,
            None,
        );
        project_job_event(&store, &created)
            .await
            .expect("created projection should succeed");
        let cancelled = cancelled_by_admin(
            meta(&context(), "job-1", "2026-03-28T12:01:00.000Z"),
            0,
            JobState::Pending,
            Some("operator requested maintenance"),
        );

        project_job_event(&store, &cancelled)
            .await
            .expect("cancelled projection should succeed");

        let timeline = store
            .list_timeline_events("job-1", 10)
            .await
            .expect("timeline should list");
        let admin_event = timeline
            .iter()
            .find(|event| event.event_type == "cancelled")
            .expect("admin action should appear in timeline");
        assert_eq!(admin_event.state, "cancelled");
        assert_eq!(
            admin_event.message.as_deref(),
            Some("operator requested maintenance")
        );
    }

    #[tokio::test]
    async fn project_job_event_projects_queue_policy_reason_metadata() {
        let (_pg, store) = test_store().await;
        let event = created(
            meta(&context(), "job-2", "2026-03-28T12:00:00.000Z"),
            json!({ "documentId": "doc-2" }),
            3,
            None,
        );
        let mut raw_event = serde_json::to_value(&event).expect("event should encode");
        raw_event["queuePolicy"] = json!({
            "outcome": "coalesced",
            "reason": "queue-full",
            "existingJobId": "job-1"
        });

        project_job_event_with_payload(&store, &event, &raw_event)
            .await
            .expect("projection should succeed");

        let metadata = store
            .get_job_metadata("documents", "document-process", "job-2")
            .await
            .expect("metadata get should succeed")
            .expect("metadata should exist");
        let queue_policy = metadata.queue_policy.expect("queue policy should project");
        assert_eq!(queue_policy.outcome, "coalesced");
        assert_eq!(queue_policy.reason.as_deref(), Some("queue-full"));
        assert_eq!(queue_policy.existing_job_id.as_deref(), Some("job-1"));
    }

    #[tokio::test]
    async fn project_job_event_projects_failed_error_detail_and_aggregate() {
        let (_pg, store) = test_store().await;
        let created = created(
            meta(&context(), "job-1", "2026-03-28T12:00:00.000Z"),
            json!({ "documentId": "doc-1" }),
            3,
            None,
        );
        project_job_event(&store, &created)
            .await
            .expect("created projection should succeed");
        let started = started_with_concurrency(
            meta(&context(), "job-1", "2026-03-28T12:01:00.000Z"),
            1,
            JobState::Pending,
            JobConcurrency {
                key: "tenant-1:document:doc-1".to_string(),
                key_hash: "hash-1".to_string(),
                instance_id: Some("worker-1".to_string()),
                slot_token: Some("slot-1".to_string()),
                heartbeat_at: None,
                lease_expires_at: None,
                stale_takeover_count: None,
            },
        );
        project_job_event(&store, &started)
            .await
            .expect("started projection should succeed");
        let failed = failed(
            meta(&context(), "job-1", "2026-03-28T12:02:00.000Z"),
            1,
            JobState::Active,
            "boom\njob id 123",
        );

        let projected = project_job_event(&store, &failed)
            .await
            .expect("failed projection should succeed")
            .expect("failed event should reduce");

        let detail = projected.error_detail.expect("error detail should project");
        assert_eq!(detail.message, "boom\njob id 123");
        let aggregate = store
            .get_error_projection(&detail.fingerprint)
            .await
            .expect("error projection should read")
            .expect("error projection should exist");
        assert_eq!(aggregate.message, "boom\njob id 123");
        assert_eq!(aggregate.occurrence_count, 1);
    }

    #[tokio::test]
    async fn current_run_timestamps_reset_on_replay_and_track_first_start() {
        let (_pg, store) = test_store().await;
        let ev_created = created(
            meta(&context(), "job-replay", "2026-03-28T12:00:00.000Z"),
            json!({ "documentId": "doc-1" }),
            3,
            None,
        );
        project_job_event(&store, &ev_created).await.unwrap();
        let ts = store
            .get_job_run_timestamps_by_global_id("job-replay")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            ts.current_run_enqueued_at.as_deref(),
            Some("2026-03-28T12:00:00.000Z")
        );
        assert_eq!(ts.current_run_started_at, None);

        let ev_started_1 = started(
            meta(&context(), "job-replay", "2026-03-28T12:01:00.000Z"),
            1,
            JobState::Pending,
        );
        project_job_event(&store, &ev_started_1).await.unwrap();
        let ts = store
            .get_job_run_timestamps_by_global_id("job-replay")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            ts.current_run_started_at.as_deref(),
            Some("2026-03-28T12:01:00.000Z")
        );

        let ev_dead = dead(
            meta(&context(), "job-replay", "2026-03-28T12:02:00.000Z"),
            1,
            JobState::Active,
            "exhausted",
        );
        project_job_event(&store, &ev_dead).await.unwrap();

        // Replay from DLQ updates current_run_enqueued_at and clears current_run_started_at.
        let ev_replayed = retried_by_admin(
            meta(&context(), "job-replay", "2026-03-28T13:00:00.000Z"),
            JobState::Dead,
            Some(json!({ "documentId": "doc-1" })),
            Some(3),
            None,
            Some("operator replay"),
        );
        project_job_event(&store, &ev_replayed).await.unwrap();
        let ts = store
            .get_job_run_timestamps_by_global_id("job-replay")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            ts.current_run_enqueued_at.as_deref(),
            Some("2026-03-28T13:00:00.000Z")
        );
        assert_eq!(ts.current_run_started_at, None);

        // First start after replay records the new current_run_started_at.
        let ev_started_2 = started(
            meta(&context(), "job-replay", "2026-03-28T13:05:00.000Z"),
            1,
            JobState::Pending,
        );
        project_job_event(&store, &ev_started_2).await.unwrap();
        let ts = store
            .get_job_run_timestamps_by_global_id("job-replay")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            ts.current_run_enqueued_at.as_deref(),
            Some("2026-03-28T13:00:00.000Z")
        );
        assert_eq!(
            ts.current_run_started_at.as_deref(),
            Some("2026-03-28T13:05:00.000Z")
        );
    }

    /// One event as the projector receives it on its queue's lifecycle subject.
    fn delivered(event: JobEvent, stream_sequence: u64) -> ProjectorEvent {
        ProjectorEvent {
            subject: format!(
                "trellis.jobs.ns.{}.{}.{}",
                event.job_type,
                event.job_id,
                event.event_type.as_token()
            ),
            raw_event: serde_json::to_value(&event).expect("event should encode"),
            event,
            stream_sequence,
        }
    }

    #[test]
    fn only_the_queue_that_owns_a_subject_projects_its_job() {
        let owner = JobResourceBinding {
            service: "documents".into(),
            job_type: "document-process".into(),
            stream: "JOBS_WORK".into(),
            consumer: "work".into(),
        };
        let event = |service: &'static str, job_id: &str| {
            created(
                EventMeta {
                    service,
                    job_type: "document-process",
                    job_id,
                    context: &context(),
                    timestamp: "2026-03-28T12:00:00.000Z",
                },
                json!({}),
                3,
                None,
            )
        };
        let genuine = delivered(event("documents", "job-1"), 1);
        assert!(owns(&owner, &genuine));
        // Another deployment's payload, published on this queue's subject.
        assert!(!owns(&owner, &delivered(event("billing", "job-1"), 2)));
        // A payload naming a different job than its subject.
        let mut retargeted = genuine.clone();
        retargeted.subject = "trellis.jobs.ns.document-process.job-2.created".into();
        assert!(!owns(&owner, &retargeted));
    }

    #[tokio::test]
    async fn redelivering_a_projected_batch_changes_nothing() {
        let (_pg, store) = test_store().await;
        let batch = vec![
            delivered(
                created(
                    meta(&context(), "job-1", "2026-03-28T12:00:00.000Z"),
                    json!({}),
                    3,
                    None,
                ),
                1,
            ),
            delivered(
                started(
                    meta(&context(), "job-1", "2026-03-28T12:01:00.000Z"),
                    1,
                    JobState::Pending,
                ),
                2,
            ),
        ];
        project_job_events_with_payloads(&store, &batch)
            .await
            .expect("first delivery projects");
        let once = store
            .list_timeline_events("job-1", 50)
            .await
            .expect("timeline");
        let again = project_job_events_with_payloads(&store, &batch)
            .await
            .expect("redelivery");
        assert!(again.iter().all(Option::is_none));
        assert_eq!(
            store
                .list_timeline_events("job-1", 50)
                .await
                .expect("timeline"),
            once
        );
        assert_eq!(once.len(), 2);
    }

    #[tokio::test]
    async fn a_conflicting_job_id_is_rejected_without_stopping_the_batch() {
        let (_pg, store) = test_store().await;
        let original = created(
            meta(&context(), "job-1", "2026-03-28T12:00:00.000Z"),
            json!({ "documentId": "doc-1" }),
            3,
            None,
        );
        project_job_events_with_payloads(&store, &[delivered(original, 1)])
            .await
            .expect("original projects");
        // Another queue reuses the globally unique job ID.
        let conflicting = created(
            EventMeta {
                service: "documents",
                job_type: "document-archive",
                job_id: "job-1",
                context: &context(),
                timestamp: "2026-03-28T12:02:00.000Z",
            },
            json!({ "documentId": "stolen" }),
            3,
            None,
        );
        let following = created(
            meta(&context(), "job-2", "2026-03-28T12:03:00.000Z"),
            json!({ "documentId": "doc-2" }),
            3,
            None,
        );
        let projected = project_job_events_with_payloads(
            &store,
            &[delivered(conflicting, 2), delivered(following, 3)],
        )
        .await
        .expect("a poison event does not fail the batch");
        assert!(projected[0].is_none());
        assert!(projected[1].is_some());
        let kept = store
            .get_job("documents", "document-process", "job-1")
            .await
            .expect("get")
            .expect("original job is kept");
        assert_eq!(kept.payload, json!({ "documentId": "doc-1" }));
        assert!(store
            .get_job("documents", "document-archive", "job-1")
            .await
            .expect("get")
            .is_none());
        assert_eq!(
            store
                .list_timeline_events("job-1", 50)
                .await
                .expect("timeline")
                .len(),
            1
        );
    }

    fn context() -> JobContext {
        JobContext {
            request_id: "request-job-1".to_string(),
            trace_id: "0123456789abcdef0123456789abcdef".to_string(),
            traceparent: "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01".to_string(),
            tracestate: None,
        }
    }
}
