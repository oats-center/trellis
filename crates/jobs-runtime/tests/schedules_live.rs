//! Live NATS + PostgreSQL integration tests for recurring job schedules:
//! firing, deterministic Nats-Msg-Id deduplication, overlap (`skip`/`queue`),
//! misfire (`skip`/`coalesce`), operator pause/resume/override/reset,
//! contract upgrade override preservation, and service bundle export/import.

use std::sync::Arc;
use std::time::Duration;

use async_nats::jetstream::{self, stream};
use trellis_jobs_runtime::scheduler::{enqueue_scheduled_job, process_due_schedules};
use trellis_jobs_runtime::{
    migrate, JobKeySnapshot, JobResourceBinding, JobResourceResolver, JobsQuery, JobsStore,
    ListSchedulesFilter, ScheduledJobBinding, DEFAULT_TENANT_ID,
};
use trellis_local_postgres::test_harness::TestPostgres;
use trellis_rs::__internal::FromProviderNats as _;
use trellis_rs::jobs::events::{self, EventMeta};
use trellis_rs::jobs::types::{JobContext, JobTrigger, JobTriggerKind};
use trellis_rs::jobs::JobsRuntime;

mod common;
use common::start_nats;
use trellis_runtime_apis::types::{
    JobsListSchedulesRequest, JobsOverrideScheduleRequest, JobsScheduleKeyRequest,
    JobsTriggerScheduleRequest,
};

struct StaticResolver {
    bindings: std::sync::Mutex<Vec<ScheduledJobBinding>>,
}

impl StaticResolver {
    fn new(bindings: Vec<ScheduledJobBinding>) -> Self {
        Self {
            bindings: std::sync::Mutex::new(bindings),
        }
    }

    fn set(&self, bindings: Vec<ScheduledJobBinding>) {
        *self.bindings.lock().unwrap() = bindings;
    }
}

impl JobResourceResolver for StaticResolver {
    fn by_consumer<'a>(
        &'a self,
        _stream: &'a str,
        _consumer: &'a str,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<Output = Result<Option<JobResourceBinding>, String>>
                + Send
                + 'a,
        >,
    > {
        Box::pin(async { Ok(None) })
    }

    fn by_publish_prefix<'a>(
        &'a self,
        _publish_prefix: &'a str,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<Output = Result<Option<JobResourceBinding>, String>>
                + Send
                + 'a,
        >,
    > {
        Box::pin(async { Ok(None) })
    }

    fn key_snapshot<'a>(
        &'a self,
        _service: &'a str,
        _job_type: &'a str,
        _key: &'a str,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Option<JobKeySnapshot>, String>> + Send + 'a>,
    > {
        Box::pin(async { Ok(None) })
    }

    fn list_scheduled_bindings<'a>(
        &'a self,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Vec<ScheduledJobBinding>, String>> + Send + 'a>,
    > {
        let bindings = self.bindings.lock().unwrap().clone();
        Box::pin(async move { Ok(bindings) })
    }
}

fn sample_binding(
    deployment_id: &str,
    job_type: &str,
    every_ms: u64,
    overlap: &str,
    misfire: &str,
) -> ScheduledJobBinding {
    ScheduledJobBinding {
        deployment_id: deployment_id.to_owned(),
        resource_id: format!("res_{job_type}"),
        service: "acme/maintenance.Worker".to_owned(),
        job_type: job_type.to_owned(),
        publish_prefix: format!("trellis.jobs.ns1.{job_type}"),
        max_deliver: 5,
        default_deadline_ms: Some(30_000),
        cron: None,
        timezone: None,
        every_ms: Some(every_ms),
        overlap: overlap.to_owned(),
        misfire: misfire.to_owned(),
        payload: serde_json::json!({ "batch": 42 }),
    }
}

#[tokio::test]
async fn scheduler_fires_deduplicates_handles_overlap_misfire_and_overrides_over_live_nats() {
    let (_nats_server, _dir, nats) = start_nats().await;
    let js = jetstream::new(nats.clone());
    js.create_stream(stream::Config {
        name: "JOBS".to_owned(),
        subjects: vec!["trellis.jobs.>".to_owned()],
        duplicate_window: Duration::from_secs(120),
        ..Default::default()
    })
    .await
    .expect("JOBS stream created");

    let pg = TestPostgres::new().await;
    migrate(pg.pool()).await.expect("migrate trellis_jobs");
    let store = Arc::new(JobsStore::new(pg.pool().clone(), DEFAULT_TENANT_ID));
    let jobs_runtime = JobsRuntime::from_nats(nats.clone());

    let binding_skip = sample_binding("dep_1", "cleanup", 5_000, "skip", "skip");
    let binding_coalesce = sample_binding("dep_1", "sync", 5_000, "queue", "coalesce");
    let resolver = Arc::new(StaticResolver::new(vec![
        binding_skip.clone(),
        binding_coalesce.clone(),
    ]));
    let query = JobsQuery::with_store(
        jobs_runtime.clone(),
        (*store).clone(),
        Arc::clone(&resolver) as Arc<dyn JobResourceResolver>,
    );

    // 1. Sync & list schedules via RPC handler.
    let listed = query
        .list_schedules(&JobsListSchedulesRequest {
            tenant_id: None,
            service: None,
            job_type: None,
            paused: None,
            extra: Default::default(),
        })
        .await
        .expect("list_schedules");
    assert_eq!(listed.schedules.len(), 2);

    // 2. Force both schedules to have missed 3 ticks (15s ago) and run a scheduler tick.
    let now_ms = time::OffsetDateTime::now_utc().unix_timestamp() * 1_000;
    let past_slot_ms = now_ms - 15_000;
    store
        .record_schedule_skip("dep_1", "cleanup", past_slot_ms, 0, 0, now_ms)
        .await
        .unwrap();
    store
        .record_schedule_skip("dep_1", "sync", past_slot_ms, 0, 0, now_ms)
        .await
        .unwrap();

    process_due_schedules(&jobs_runtime, &store)
        .await
        .expect("process_due_schedules");

    // `cleanup` has misfire=skip -> 0 runs, 1 misfire skip.
    let cleanup = store
        .get_schedule("acme/maintenance.Worker", "cleanup", Some("dep_1"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(cleanup.total_runs, 0);
    assert_eq!(cleanup.total_skipped_misfire, 1);

    // `sync` has misfire=coalesce -> 1 catch-up run, 1 misfire skip.
    let sync_row = store
        .get_schedule("acme/maintenance.Worker", "sync", Some("dep_1"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(sync_row.total_runs, 1);
    assert!(sync_row.last_job_id.is_some());
    assert_eq!(sync_row.total_skipped_misfire, 1);

    // 3. Deterministic Nats-Msg-Id deduplication: re-enqueueing the same slot produces
    //    no second message.
    let mut stream = js.get_stream("JOBS").await.unwrap();
    let count_before = stream.info().await.unwrap().state.messages;
    let dup_msg_id = format!("sched:dep_1:sync:{}", sync_row.last_run_at_ms.unwrap());
    enqueue_scheduled_job(
        &jobs_runtime,
        &sync_row,
        sync_row.last_run_at_ms.unwrap(),
        Some(dup_msg_id),
    )
    .await
    .expect("dedup publish acks");
    let count_after = stream.info().await.unwrap().state.messages;
    assert_eq!(
        count_before, count_after,
        "duplicate Nats-Msg-Id must not create a second stream message"
    );

    // 4. Overlap=skip: insert an active projected scheduled job for `cleanup` and force a due tick.
    let active_event = {
        let ctx = JobContext {
            request_id: "RQ1".into(),
            trace_id: "0123456789abcdef0123456789abcdef".into(),
            traceparent: "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01".into(),
            tracestate: None,
        };
        let mut ev = events::created(
            EventMeta {
                job_id: "J_ACTIVE_1",
                context: &ctx,
                service: "acme/maintenance.Worker",
                job_type: "cleanup",
                timestamp: "2026-12-04T00:00:00Z",
            },
            serde_json::json!({ "batch": 42 }),
            5,
            None,
        );
        ev.trigger = Some(JobTrigger {
            kind: JobTriggerKind::Schedule,
            id: Some("dep_1:cleanup".into()),
            subject: None,
            operation_id: None,
            parent_job_id: None,
            trace_id: None,
            request_id: None,
            scheduled_at: Some("2026-12-04T00:00:00Z".into()),
        });
        ev
    };
    let reduced = trellis_rs::jobs::reduce_job_event(None, &active_event).unwrap();
    store.upsert_job(&reduced).await.unwrap();
    store
        .record_schedule_skip("dep_1", "cleanup", now_ms - 100, 0, 0, now_ms)
        .await
        .unwrap();
    process_due_schedules(&jobs_runtime, &store)
        .await
        .expect("process_due_schedules overlap");
    let cleanup_after = store
        .get_schedule("acme/maintenance.Worker", "cleanup", Some("dep_1"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(cleanup_after.total_runs, 0);
    assert_eq!(cleanup_after.total_skipped_overlap, 1);

    // 5. Pause, TriggerSchedule while paused, OverrideSchedule, contract upgrade preservation,
    //    ResetSchedule, and ResumeSchedule.
    let paused = query
        .pause_schedule(&JobsScheduleKeyRequest {
            service: "acme/maintenance.Worker".into(),
            job_type: "cleanup".into(),
            deployment_id: Some("dep_1".into()),
            extra: Default::default(),
        })
        .await
        .expect("pause_schedule");
    assert!(paused.schedule.paused);

    let triggered = query
        .trigger_schedule(&JobsTriggerScheduleRequest {
            service: "acme/maintenance.Worker".into(),
            job_type: "cleanup".into(),
            deployment_id: Some("dep_1".into()),
            reason: Some("manual run".into()),
            extra: Default::default(),
        })
        .await
        .expect("trigger_schedule");
    assert!(triggered.job_id.starts_with('J'));
    assert_eq!(triggered.schedule.total_runs.0, 1);

    let overridden = query
        .override_schedule(&JobsOverrideScheduleRequest {
            service: "acme/maintenance.Worker".into(),
            job_type: "cleanup".into(),
            deployment_id: Some("dep_1".into()),
            cron: Some("*/5 * * * *".into()),
            timezone: Some("America/New_York".into()),
            every_ms: None,
            extra: Default::default(),
        })
        .await
        .expect("override_schedule");
    assert!(overridden.schedule.overridden);
    assert_eq!(overridden.schedule.cron.as_deref(), Some("*/5 * * * *"));
    assert_eq!(
        overridden.schedule.timezone.as_deref(),
        Some("America/New_York")
    );

    // Contract upgrade changes default cadence: override must survive!
    let upgraded_cleanup = sample_binding("dep_1", "cleanup", 60_000, "skip", "skip");
    resolver.set(vec![upgraded_cleanup, binding_coalesce]);
    let after_upgrade = query
        .inspect_schedule(&JobsScheduleKeyRequest {
            service: "acme/maintenance.Worker".into(),
            job_type: "cleanup".into(),
            deployment_id: Some("dep_1".into()),
            extra: Default::default(),
        })
        .await
        .expect("inspect after upgrade");
    assert!(after_upgrade.schedule.overridden);
    assert_eq!(after_upgrade.schedule.cron.as_deref(), Some("*/5 * * * *"));
    assert_eq!(
        after_upgrade.schedule.default_every_ms.map(|v| v.0),
        Some(60_000)
    );

    // Export & import schedule state into a fresh tenant/store.
    let exported = store.export_deployment_schedules("dep_1").await.unwrap();
    let fresh_store = store.for_tenant("imported-tenant");
    fresh_store
        .import_deployment_schedules("dep_2", "acme/maintenance.Worker", &exported, now_ms)
        .await
        .unwrap();
    let imported = fresh_store
        .list_schedules(&ListSchedulesFilter {
            include_inactive: true,
            ..Default::default()
        })
        .await
        .unwrap();
    let imported_cleanup = imported.iter().find(|r| r.job_type == "cleanup").unwrap();
    assert!(imported_cleanup.paused);
    assert_eq!(
        imported_cleanup.override_cron.as_deref(),
        Some("*/5 * * * *")
    );
    assert_eq!(
        imported_cleanup.override_timezone.as_deref(),
        Some("America/New_York")
    );

    // Reset & resume restore contract default.
    let reset = query
        .reset_schedule(&JobsScheduleKeyRequest {
            service: "acme/maintenance.Worker".into(),
            job_type: "cleanup".into(),
            deployment_id: Some("dep_1".into()),
            extra: Default::default(),
        })
        .await
        .expect("reset_schedule");
    assert!(!reset.schedule.overridden);
    assert_eq!(reset.schedule.every_ms.map(|v| v.0), Some(60_000));

    let resumed = query
        .resume_schedule(&JobsScheduleKeyRequest {
            service: "acme/maintenance.Worker".into(),
            job_type: "cleanup".into(),
            deployment_id: Some("dep_1".into()),
            extra: Default::default(),
        })
        .await
        .expect("resume_schedule");
    assert!(!resumed.schedule.paused);
}

#[tokio::test]
async fn scheduler_recovers_claimed_outbox_after_restart_without_losing_job() {
    let (_nats_server, _dir, nats) = start_nats().await;
    let js = jetstream::new(nats.clone());
    let mut stream = js
        .create_stream(stream::Config {
            name: "JOBS".to_owned(),
            subjects: vec!["trellis.jobs.>".to_owned()],
            duplicate_window: Duration::from_secs(120),
            ..Default::default()
        })
        .await
        .expect("JOBS stream created");

    let pg = TestPostgres::new().await;
    migrate(pg.pool()).await.expect("migrate trellis_jobs");
    let jobs_runtime = JobsRuntime::from_nats(nats.clone());

    let binding = sample_binding("dep_crash", "billing", 5_000, "queue", "coalesce");
    let now_ms = time::OffsetDateTime::now_utc().unix_timestamp() * 1_000;

    // 1. Replica A syncs, forces a due slot, claims it in PostgreSQL, and
    //    crashes before publishing to JetStream.
    let store_a = JobsStore::new(pg.pool().clone(), DEFAULT_TENANT_ID);
    store_a
        .sync_schedules(&[binding], now_ms - 10_000)
        .await
        .expect("sync schedule");
    store_a
        .record_schedule_skip("dep_crash", "billing", now_ms - 1_000, 0, 0, now_ms - 1_000)
        .await
        .expect("set due slot");
    let claimed = store_a
        .claim_due_schedules(now_ms, 64)
        .await
        .expect("claim due schedule");
    assert_eq!(claimed.len(), 1);
    let expected_job_id = claimed[0].job_id.clone();
    drop(store_a);
    assert_eq!(
        stream.info().await.unwrap().state.messages,
        0,
        "no message published before simulated crash"
    );

    // 2. Replica B starts with a fresh store handle and ticks; it must drain
    //    the durable outbox row and publish the exact deterministic job_id.
    let store_b = Arc::new(JobsStore::new(pg.pool().clone(), DEFAULT_TENANT_ID));
    process_due_schedules(&jobs_runtime, &store_b)
        .await
        .expect("recover and publish pending outbox");

    assert_eq!(stream.info().await.unwrap().state.messages, 1);
    let raw_msg = stream.get_raw_message(1).await.expect("get raw message");
    assert!(
        raw_msg
            .subject
            .ends_with(&format!(".{expected_job_id}.created")),
        "expected subject to end with .{expected_job_id}.created, got {}",
        raw_msg.subject
    );
    assert!(
        store_b
            .claim_due_pending_schedule_publishes(now_ms + 60_000, 64)
            .await
            .expect("check outbox drained")
            .is_empty(),
        "outbox row must be deleted after JetStream ack"
    );
}
