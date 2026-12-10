use std::collections::BTreeSet;
use std::sync::Arc;

use serde_json::json;
use trellis_local_postgres::test_harness::TestPostgres;
use trellis_rs::jobs::types::{
    JobContext, JobEvent, JobEventType, JobLineage, JobLogEntry, JobLogLevel, JobWaitEdge,
    JobWaitTarget, JobWaitTargetKind,
};

use super::projector::MAX_FTS_SEARCH_CHARS;
use super::*;
use crate::bindings::ScheduledJobBinding;
use crate::worker_presence::WorkerPresenceRecord;

static SHARED_TEST_DB_URL: tokio::sync::OnceCell<String> = tokio::sync::OnceCell::const_new();

pub(crate) async fn shared_test_db_url() -> &'static str {
    SHARED_TEST_DB_URL
        .get_or_init(|| async {
            let pg = TestPostgres::new().await;
            migrate(pg.pool()).await.expect("migrate trellis_jobs");
            let url = pg.url().to_owned();
            pg.pool().close().await;
            url
        })
        .await
        .as_str()
}

pub(crate) async fn test_store() -> (PgPool, JobsStore) {
    let url = shared_test_db_url().await;
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(2)
        .acquire_timeout(Duration::from_secs(10))
        .connect(url)
        .await
        .expect("connect test pool");
    let tenant_id = format!("t-{}", ulid::Ulid::generate());
    let store = JobsStore::new(pool.clone(), tenant_id);
    (pool, store)
}

fn job(id: &str, service: &str, job_type: &str, updated_at: &str, state: JobState) -> Job {
    Job {
        id: id.to_string(),
        context: context(id),
        service: service.to_string(),
        job_type: job_type.to_string(),
        state,
        payload: json!({ "id": id }),
        result: None,
        created_at: "2026-01-01T00:00:00Z".to_string(),
        updated_at: updated_at.to_string(),
        started_at: None,
        completed_at: None,
        tries: 0,
        max_tries: 3,
        last_error: None,
        error_detail: None,
        deadline: None,
        progress: None,
        logs: None,
        concurrency: None,
        queue_policy: None,
        trigger: None,
        lineage: None,
        waiting_on: None,
    }
}

fn context(id: &str) -> JobContext {
    JobContext {
        request_id: format!("request-{id}"),
        trace_id: "0123456789abcdef0123456789abcdef".to_string(),
        traceparent: "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01".to_string(),
        tracestate: None,
    }
}

fn set_trace(job: &mut Job, trace_id: &str) {
    job.context.trace_id = trace_id.to_string();
    job.context.traceparent = format!("00-{trace_id}-0123456789abcdef-01");
}

fn event(job: &Job, event_type: JobEventType, state: JobState, timestamp: &str) -> JobEvent {
    JobEvent {
        job_id: job.id.clone(),
        context: job.context.clone(),
        service: job.service.clone(),
        job_type: job.job_type.clone(),
        event_type,
        state,
        previous_state: None,
        tries: job.tries,
        max_tries: Some(job.max_tries),
        error: job.last_error.clone(),
        error_detail: job.error_detail.clone(),
        progress: None,
        logs: None,
        payload: None,
        result: None,
        deadline: None,
        concurrency: None,
        queue_policy: None,
        trigger: None,
        lineage: None,
        wait_edge: None,
        admin_action: None,
        timestamp: timestamp.to_string(),
    }
}

fn wait_edge(id: &str, target_job_id: &str) -> JobWaitEdge {
    JobWaitEdge {
        id: id.to_string(),
        target: JobWaitTarget {
            kind: JobWaitTargetKind::Job,
            id: Some(target_job_id.to_string()),
            operation_id: None,
            label: None,
            service: Some("svc".to_string()),
            target_type: Some("sync".to_string()),
            system: None,
            operation: None,
            key: None,
        },
        started_at: "2026-01-01T00:01:00Z".to_string(),
        label: Some("child job".to_string()),
    }
}

fn worker(
    service: &str,
    job_type: &str,
    instance_id: &str,
    heartbeat_at: &str,
) -> WorkerPresenceRecord {
    WorkerPresenceRecord {
        service: service.to_string(),
        job_type: job_type.to_string(),
        instance_id: instance_id.to_string(),
        concurrency: Some(2),
        version: Some("1.0.0".to_string()),
        heartbeat_at: heartbeat_at.to_string(),
    }
}

async fn insert_raw_projected_job_json(
    store: &JobsStore,
    service: &str,
    job_type: &str,
    id: &str,
    state: JobState,
    updated_at: &str,
    job_json: serde_json::Value,
) -> Result<(), JobsStoreError> {
    let updated_at_nanos = timestamp_str_nanos(updated_at);
    let empty = json!({});
    sqlx::query!(
        r#"
        INSERT INTO trellis_jobs.jobs_projection
            (tenant_id, service, job_type, id, state, created_at, updated_at, updated_at_nanos,
             deadline, deadline_nanos, payload_json, job_json)
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, NULL, NULL, $9, $10)
        "#,
        store.tenant_id(),
        service,
        job_type,
        id,
        job_state_token(state),
        "2026-01-01T00:00:00Z",
        updated_at,
        updated_at_nanos,
        &empty,
        &job_json,
    )
    .execute(store.pool())
    .await?;
    Ok(())
}

#[tokio::test]
async fn schema_migration_is_idempotent() {
    let (pool, _store) = test_store().await;
    migrate(&pool)
        .await
        .expect("re-running migration should be idempotent");
    let tables: i64 = sqlx::query_scalar!(
        r#"
        SELECT COUNT(*) AS "count!"
        FROM information_schema.tables
        WHERE table_schema = 'trellis_jobs'
          AND table_name IN (
              'jobs_projection_checkpoint',
              'jobs_projection',
              'worker_presence_projection',
              'jobs_events_projection',
              'jobs_wait_projection',
              'jobs_error_projection',
              'jobs_schedules'
          )
        "#,
    )
    .fetch_one(&pool)
    .await
    .expect("query schema tables");
    assert_eq!(tables, 7);
}

#[tokio::test]
async fn projection_id_is_stable_across_reopens_and_isolated_by_tenant() {
    let (pool, first) = test_store().await;
    let first_id = first
        .projection_id()
        .await
        .expect("projection id should exist");

    let second = JobsStore::new(pool, first.tenant_id());
    let second_id = second
        .projection_id()
        .await
        .expect("projection id should persist");

    assert_eq!(first_id, second_id);
    assert_eq!(first_id.len(), 32);
    assert!(first_id.chars().all(|value| value.is_ascii_hexdigit()));

    let other_tenant = first.for_tenant(format!("{}-other", first.tenant_id()));
    let other_id = other_tenant
        .projection_id()
        .await
        .expect("other tenant projection id");
    assert_ne!(first_id, other_id);
}

#[tokio::test]
async fn upsert_and_get_job() {
    let (_pg, store) = test_store().await;
    let mut projected = job(
        "job-1",
        "svc",
        "import",
        "2026-01-01T00:00:00Z",
        JobState::Pending,
    );
    store
        .upsert_job(&projected)
        .await
        .expect("insert should succeed");
    projected.state = JobState::Active;
    projected.updated_at = "2026-01-01T00:01:00Z".to_string();
    store
        .upsert_job(&projected)
        .await
        .expect("update should succeed");

    let fetched = store
        .get_job("svc", "import", "job-1")
        .await
        .expect("get should succeed")
        .expect("job should exist");
    assert_eq!(fetched.state, JobState::Active);
    assert_eq!(fetched.updated_at, "2026-01-01T00:01:00Z");
}

#[tokio::test]
async fn list_jobs_applies_filters() {
    let (_pg, store) = test_store().await;
    for projected in [
        job(
            "a",
            "svc",
            "import",
            "2026-01-01T00:01:00Z",
            JobState::Pending,
        ),
        job("b", "svc", "export", "2026-01-01T00:02:00Z", JobState::Dead),
        job(
            "c",
            "other",
            "import",
            "2026-01-01T00:03:00Z",
            JobState::Pending,
        ),
    ] {
        store
            .upsert_job(&projected)
            .await
            .expect("insert should succeed");
    }

    let page = store
        .list_jobs(&ListJobsFilter {
            service: Some("svc".to_string()),
            states: Some(vec![JobState::Pending]),
            since: Some(parse_timestamp("2026-01-01T00:00:30Z")),
            ..Default::default()
        })
        .await
        .expect("list should succeed");
    assert_eq!(
        page.jobs
            .iter()
            .map(|job| job.id.as_str())
            .collect::<Vec<_>>(),
        vec!["a"]
    );
}

#[tokio::test]
async fn list_jobs_filters_in_sql_before_decoding_job_json() {
    let (_pg, store) = test_store().await;
    store
        .upsert_job(&job(
            "valid",
            "svc",
            "import",
            "2026-01-01T00:01:00Z",
            JobState::Pending,
        ))
        .await
        .expect("valid job should insert");
    insert_raw_projected_job_json(
        &store,
        "other",
        "import",
        "invalid-json",
        JobState::Pending,
        "2026-01-01T00:02:00Z",
        json!({ "not": "a valid Job shape" }),
    )
    .await
    .expect("raw invalid row should insert");

    let filtered = store
        .list_jobs(&ListJobsFilter {
            service: Some("svc".to_string()),
            ..Default::default()
        })
        .await
        .expect("filtered list should not decode unrelated rows");

    assert_eq!(
        filtered
            .jobs
            .iter()
            .map(|job| job.id.as_str())
            .collect::<Vec<_>>(),
        vec!["valid"]
    );
    assert_eq!(filtered.count, 1);
    assert!(matches!(
        store.list_jobs(&ListJobsFilter::default()).await,
        Err(JobsStoreError::DecodeJson { .. })
    ));
}

#[tokio::test]
async fn list_jobs_since_compares_equivalent_offset_timestamps() {
    let (_pg, store) = test_store().await;
    for projected in [
        job(
            "before",
            "svc",
            "import",
            "2026-01-01T00:00:29Z",
            JobState::Pending,
        ),
        job(
            "at-z",
            "svc",
            "import",
            "2026-01-01T00:00:30Z",
            JobState::Pending,
        ),
        job(
            "at-millis",
            "svc",
            "import",
            "2026-01-01T00:00:30.000Z",
            JobState::Pending,
        ),
        job(
            "at-offset",
            "svc",
            "import",
            "2025-12-31T19:00:30-05:00",
            JobState::Pending,
        ),
    ] {
        store
            .upsert_job(&projected)
            .await
            .expect("insert should succeed");
    }

    let page = store
        .list_jobs(&ListJobsFilter {
            since: Some(parse_timestamp("2025-12-31T19:00:30-05:00")),
            ..Default::default()
        })
        .await
        .expect("list should succeed");

    assert_eq!(
        page.jobs
            .iter()
            .map(|job| job.id.as_str())
            .collect::<Vec<_>>(),
        vec!["at-millis", "at-offset", "at-z"]
    );
}

#[tokio::test]
async fn list_jobs_order_by_compares_equivalent_timestamp_variants() {
    let (_pg, store) = test_store().await;
    for projected in [
        job(
            "same-z",
            "svc",
            "import",
            "2026-01-01T00:00:30Z",
            JobState::Pending,
        ),
        job(
            "same-millis",
            "svc",
            "import",
            "2026-01-01T00:00:30.000Z",
            JobState::Pending,
        ),
        job(
            "same-offset",
            "svc",
            "import",
            "2025-12-31T19:00:30-05:00",
            JobState::Pending,
        ),
        job(
            "latest",
            "svc",
            "import",
            "2026-01-01T00:00:31Z",
            JobState::Pending,
        ),
    ] {
        store
            .upsert_job(&projected)
            .await
            .expect("insert should succeed");
    }

    let page = store
        .list_jobs(&ListJobsFilter::default())
        .await
        .expect("list should succeed");

    assert_eq!(
        page.jobs
            .iter()
            .map(|job| job.id.as_str())
            .collect::<Vec<_>>(),
        vec!["latest", "same-millis", "same-offset", "same-z"]
    );
}

#[tokio::test]
async fn list_jobs_uses_mutation_safe_keyset_pagination() {
    let (_pg, store) = test_store().await;
    for projected in [
        job(
            "a",
            "svc",
            "import",
            "2026-01-03T00:00:00Z",
            JobState::Pending,
        ),
        job(
            "b",
            "svc",
            "import",
            "2026-01-02T00:00:00Z",
            JobState::Pending,
        ),
        job(
            "c",
            "svc",
            "import",
            "2026-01-01T00:00:00Z",
            JobState::Pending,
        ),
    ] {
        store
            .upsert_job(&projected)
            .await
            .expect("insert should succeed");
    }

    let first = store
        .list_jobs(&ListJobsFilter {
            limit: 2,
            ..Default::default()
        })
        .await
        .expect("first page should succeed");
    assert_eq!(
        first
            .jobs
            .iter()
            .map(|job| job.id.as_str())
            .collect::<Vec<_>>(),
        vec!["a", "b"]
    );
    assert_eq!(first.count, 3);
    assert_eq!(first.limit, 2);
    assert!(first.next_after.is_some());
    store
        .upsert_job(&job(
            "aa",
            "svc",
            "import",
            "2026-01-03T00:00:00Z",
            JobState::Pending,
        ))
        .await
        .expect("concurrent insert should succeed");
    let second = store
        .list_jobs(&ListJobsFilter {
            after: first.next_after,
            limit: 2,
            ..Default::default()
        })
        .await
        .expect("second page should succeed");
    assert_eq!(
        second
            .jobs
            .iter()
            .map(|job| job.id.as_str())
            .collect::<Vec<_>>(),
        vec!["c"]
    );
    assert_eq!(second.count, 4);
    assert_eq!(second.limit, 2);
    assert_eq!(second.next_after, None);
}

#[tokio::test]
async fn workbench_keyset_uses_equal_sort_tie_breakers_across_mutation() {
    let (_pg, store) = test_store().await;
    for id in ["b", "c", "d"] {
        store
            .upsert_job(&job(
                id,
                "svc",
                "type",
                "2026-01-01T00:00:00Z",
                JobState::Pending,
            ))
            .await
            .unwrap();
    }
    let mut filter = JobsWorkbenchFilter {
        service: None,
        job_type: None,
        states: None,
        since: None,
        search: None,
        queue_key: None,
        runtime_band: None,
        trigger: None,
        sort: JobsWorkbenchSort::default(),
        group_by: None,
        after: None,
        limit: 2,
    };
    let first = store.query_jobs(&filter).await.unwrap();
    assert_eq!(
        first
            .entries
            .iter()
            .map(|entry| entry.job.id.as_str())
            .collect::<Vec<_>>(),
        ["b", "c"]
    );
    store
        .upsert_job(&job(
            "a",
            "svc",
            "type",
            "2026-01-01T00:00:00Z",
            JobState::Pending,
        ))
        .await
        .unwrap();
    filter.after = first.next_after;
    let second = store.query_jobs(&filter).await.unwrap();
    assert_eq!(
        second
            .entries
            .iter()
            .map(|entry| entry.job.id.as_str())
            .collect::<Vec<_>>(),
        ["d"]
    );
}

#[tokio::test]
async fn query_jobs_sanitizes_fts_search() {
    let (_pg, store) = test_store().await;
    let mut projected = job(
        "job-1",
        "svc",
        "import",
        "2026-01-01T00:00:00Z",
        JobState::Failed,
    );
    projected.last_error = Some("syntax near weird token".to_string());
    projected.logs = Some(vec![JobLogEntry {
        timestamp: projected.updated_at.clone(),
        level: JobLogLevel::Error,
        message: "operator-visible log text".to_string(),
    }]);
    store
        .upsert_job(&projected)
        .await
        .expect("insert should succeed");

    let page = store
        .query_jobs(&JobsWorkbenchFilter {
            search: Some("weird\"".to_string()),
            sort: JobsWorkbenchSort::default(),
            after: None,
            limit: 10,
            service: None,
            job_type: None,
            states: None,
            since: None,
            queue_key: None,
            runtime_band: None,
            trigger: None,
            group_by: None,
        })
        .await
        .expect("sanitized search should not leak syntax errors");

    assert_eq!(page.count, 1);
    assert_eq!(page.entries[0].job.id, "job-1");
    store
        .query_jobs(&JobsWorkbenchFilter {
            search: Some("\"".to_string()),
            sort: JobsWorkbenchSort::default(),
            after: None,
            limit: 10,
            service: None,
            job_type: None,
            states: None,
            since: None,
            queue_key: None,
            runtime_band: None,
            trigger: None,
            group_by: None,
        })
        .await
        .expect("quote-only search should behave as absent");
    assert!(matches!(
        store
            .query_jobs(&JobsWorkbenchFilter {
                search: Some("x".repeat(MAX_FTS_SEARCH_CHARS + 1)),
                sort: JobsWorkbenchSort::default(),
                after: None,
                limit: 10,
                service: None,
                job_type: None,
                states: None,
                since: None,
                queue_key: None,
                runtime_band: None,
                trigger: None,
                group_by: None,
            })
            .await,
        Err(JobsStoreError::Validation {
            field: "search",
            ..
        })
    ));
}

#[tokio::test]
async fn wait_projection_tracks_current_wait_by_job_and_wait_id() {
    let (_pg, store) = test_store().await;
    let current = job(
        "current",
        "svc",
        "sync",
        "2026-01-01T00:02:00Z",
        JobState::Active,
    );
    let mut waiting = event(
        &current,
        JobEventType::Waiting,
        JobState::Active,
        "2026-01-01T00:01:00Z",
    );
    waiting.wait_edge = Some(wait_edge("wait-1", "child"));

    store
        .project_wait_edge(&waiting)
        .await
        .expect("wait should project");

    let waits = store
        .list_current_waits("current")
        .await
        .expect("waits should list");
    assert_eq!(waits.len(), 1);
    assert_eq!(waits[0].job_id, "current");
    assert_eq!(waits[0].wait_edge.id, "wait-1");
    assert_eq!(
        store
            .get_current_wait("current", "wait-1")
            .await
            .expect("wait should read")
            .expect("wait should exist")
            .wait_edge
            .target
            .id
            .as_deref(),
        Some("child")
    );

    let terminal = event(
        &current,
        JobEventType::Completed,
        JobState::Completed,
        "2026-01-01T00:02:00Z",
    );
    store
        .project_wait_edge(&terminal)
        .await
        .expect("terminal should clear waits");
    assert!(store
        .list_current_waits("current")
        .await
        .expect("waits should list")
        .is_empty());
}

#[tokio::test]
async fn query_jobs_groups_and_sorts() {
    let (_pg, store) = test_store().await;
    let mut active = job(
        "active",
        "svc",
        "import",
        "2026-01-01T00:03:00Z",
        JobState::Active,
    );
    active.started_at = Some("2026-01-01T00:00:00Z".to_string());
    let mut failed = job(
        "failed",
        "svc",
        "export",
        "2026-01-01T00:02:00Z",
        JobState::Failed,
    );
    failed.last_error = Some("boom".to_string());
    let pending = job(
        "pending",
        "svc",
        "export",
        "2026-01-01T00:01:00Z",
        JobState::Pending,
    );
    for projected in [active, failed, pending] {
        store
            .upsert_job(&projected)
            .await
            .expect("insert should succeed");
    }

    let filter = JobsWorkbenchFilter {
        sort: JobsWorkbenchSort {
            field: JobsWorkbenchSortField::Runtime,
            descending: true,
        },
        group_by: Some(JobsWorkbenchGroupBy::State),
        after: None,
        limit: 10,
        service: None,
        job_type: None,
        states: None,
        since: None,
        search: None,
        queue_key: None,
        runtime_band: None,
        trigger: None,
    };
    let page = store
        .query_jobs(&filter)
        .await
        .expect("query should succeed");
    let groups = store
        .query_job_groups(&filter)
        .await
        .expect("group query should succeed");

    assert_eq!(page.entries[0].job.id, "active");
    assert_eq!(page.entries[0].runtime_band.as_deref(), Some("slow"));
    assert_eq!(page.stats.by_state.get("failed"), Some(&1));
    assert_eq!(
        groups
            .iter()
            .map(|group| group.key.as_str())
            .collect::<Vec<_>>(),
        vec!["active", "failed", "pending"]
    );
}

#[tokio::test]
async fn query_metrics_groups_by_job_type_and_buckets_events() {
    let (_pg, store) = test_store().await;
    let mut completed = job(
        "completed-import",
        "svc",
        "import",
        "2026-01-01T00:03:00Z",
        JobState::Completed,
    );
    completed.started_at = Some("2026-01-01T00:01:00Z".to_string());
    completed.completed_at = Some("2026-01-01T00:03:00Z".to_string());
    let mut failed = job(
        "failed-import",
        "svc",
        "import",
        "2026-01-01T00:04:00Z",
        JobState::Failed,
    );
    failed.started_at = Some("2026-01-01T00:02:00Z".to_string());
    failed.last_error = Some("boom".to_string());
    let queued = job(
        "queued-export",
        "svc",
        "export",
        "2026-01-01T00:05:00Z",
        JobState::Pending,
    );

    for job in [&completed, &failed, &queued] {
        store.upsert_job(job).await.expect("job should project");
    }
    store
        .project_timeline_event(
            &event(
                &completed,
                JobEventType::Created,
                JobState::Pending,
                "2026-01-01T00:00:10Z",
            ),
            &json!({}),
            None,
            None,
        )
        .await
        .expect("created event should project");
    store
        .project_timeline_event(
            &event(
                &completed,
                JobEventType::Started,
                JobState::Active,
                "2026-01-01T00:01:00Z",
            ),
            &json!({}),
            None,
            None,
        )
        .await
        .expect("started event should project");
    store
        .project_timeline_event(
            &event(
                &failed,
                JobEventType::Failed,
                JobState::Failed,
                "2026-01-01T00:04:00Z",
            ),
            &json!({}),
            None,
            None,
        )
        .await
        .expect("failed event should project");

    let metrics = store
        .query_metrics(&JobsMetricsFilter {
            service: None,
            job_type: None,
            states: None,
            since: OffsetDateTime::parse("2026-01-01T00:00:00Z", &Rfc3339).unwrap(),
            until: OffsetDateTime::parse("2026-01-01T00:10:00Z", &Rfc3339).unwrap(),
            step_nanos: 5 * 60 * 1_000_000_000,
            queue_key: None,
            trigger: None,
            group_by: JobsWorkbenchGroupBy::Type,
        })
        .await
        .expect("metrics should query");

    let import = metrics
        .summary
        .iter()
        .find(|group| group.key == "import")
        .expect("import summary group");
    assert_eq!(import.total, 2);
    assert_eq!(import.failed, Some(1));
    assert_eq!(import.runtime.count, 2);
    assert_eq!(import.queue_wait.count, 2);

    let first_bucket_import = metrics.buckets[0]
        .groups
        .iter()
        .find(|group| group.key == "import")
        .expect("import bucket group");
    assert_eq!(first_bucket_import.submitted, 1);
    assert_eq!(first_bucket_import.started, 1);
    assert_eq!(first_bucket_import.failed, 1);
}

#[tokio::test]
async fn duplicate_global_id_is_rejected_within_tenant_but_allowed_across_tenants() {
    let (_pg, store) = test_store().await;
    store
        .upsert_job(&job(
            "job-1",
            "svc-a",
            "import",
            "2026-01-01T00:00:00Z",
            JobState::Pending,
        ))
        .await
        .expect("insert should succeed");
    let error = store
        .upsert_job(&job(
            "job-1",
            "svc-b",
            "import",
            "2026-01-01T00:00:00Z",
            JobState::Pending,
        ))
        .await
        .expect_err("duplicate global id in same tenant should fail");
    assert!(matches!(error, JobsStoreError::Sqlx(_)));

    // Another tenant on the same database may reuse the same ID independently.
    let tenant_b = store.for_tenant(format!("{}-b", store.tenant_id()));
    tenant_b
        .upsert_job(&job(
            "job-1",
            "svc-b",
            "import",
            "2026-01-01T00:00:00Z",
            JobState::Pending,
        ))
        .await
        .expect("different tenant should isolate job IDs");
    assert_eq!(
        store
            .get_job_by_global_id("job-1")
            .await
            .unwrap()
            .unwrap()
            .service,
        "svc-a"
    );
    assert_eq!(
        tenant_b
            .get_job_by_global_id("job-1")
            .await
            .unwrap()
            .unwrap()
            .service,
        "svc-b"
    );
}

#[tokio::test]
async fn deadline_scan_returns_expirable_jobs_only() {
    let (_pg, store) = test_store().await;
    let mut expired = job(
        "expired",
        "svc",
        "import",
        "2026-01-01T00:00:00Z",
        JobState::Pending,
    );
    expired.deadline = Some("2026-01-01T00:01:00Z".to_string());
    let mut future = job(
        "future",
        "svc",
        "import",
        "2026-01-01T00:00:00Z",
        JobState::Pending,
    );
    future.deadline = Some("2026-01-01T00:03:00Z".to_string());
    let mut terminal = job(
        "done",
        "svc",
        "import",
        "2026-01-01T00:00:00Z",
        JobState::Completed,
    );
    terminal.deadline = Some("2026-01-01T00:01:00Z".to_string());
    for projected in [expired, future, terminal] {
        store
            .upsert_job(&projected)
            .await
            .expect("insert should succeed");
    }

    let jobs = store
        .scan_expired_jobs("2026-01-01T00:02:00Z")
        .await
        .expect("scan should succeed");
    assert_eq!(
        jobs.iter().map(|job| job.id.as_str()).collect::<Vec<_>>(),
        vec!["expired"]
    );
}

#[tokio::test]
async fn deadline_scan_compares_equivalent_timestamp_variants() {
    let (_pg, store) = test_store().await;
    let mut at_millis = job(
        "at-millis",
        "svc",
        "import",
        "2026-01-01T00:00:00Z",
        JobState::Pending,
    );
    at_millis.deadline = Some("2026-01-01T00:01:00.000Z".to_string());
    let mut at_offset = job(
        "at-offset",
        "svc",
        "import",
        "2026-01-01T00:00:00Z",
        JobState::Pending,
    );
    at_offset.deadline = Some("2025-12-31T19:01:00-05:00".to_string());
    let mut future_offset = job(
        "future-offset",
        "svc",
        "import",
        "2026-01-01T00:00:00Z",
        JobState::Pending,
    );
    future_offset.deadline = Some("2025-12-31T19:01:01-05:00".to_string());
    for projected in [at_millis, at_offset, future_offset] {
        store
            .upsert_job(&projected)
            .await
            .expect("insert should succeed");
    }

    let jobs = store
        .scan_expired_jobs("2026-01-01T00:01:00Z")
        .await
        .expect("scan should succeed");
    assert_eq!(
        jobs.iter().map(|job| job.id.as_str()).collect::<Vec<_>>(),
        vec!["at-millis", "at-offset"]
    );
}

#[tokio::test]
async fn projected_key_uses_job_states_and_metadata() {
    let (_pg, store) = test_store().await;
    let mut active = job(
        "active",
        "svc",
        "sync",
        "2026-01-01T00:02:00Z",
        JobState::Active,
    );
    active.started_at = Some("2026-01-01T00:01:00Z".to_string());
    let queued = job(
        "queued",
        "svc",
        "sync",
        "2026-01-01T00:01:00Z",
        JobState::Pending,
    );
    store
        .upsert_job(&active)
        .await
        .expect("active job should insert");
    store
        .upsert_job(&queued)
        .await
        .expect("queued job should insert");
    store
        .apply_job_metadata_patch(
            "svc",
            "sync",
            "active",
            "2026-01-01T00:02:00Z",
            &JobProjectionMetadataPatch {
                concurrency: Some(JobConcurrencyMetadata {
                    key: "tenant-1".to_string(),
                    key_hash: "hash-1".to_string(),
                    instance_id: Some("worker-1".to_string()),
                    heartbeat_at: Some("2026-01-01T00:02:00Z".to_string()),
                    lease_expires_at: Some("2026-01-01T00:04:00Z".to_string()),
                    stale_takeover_count: Some(3),
                }),
                queue_policy: None,
            },
        )
        .await
        .expect("active metadata should insert");
    store
        .apply_job_metadata_patch(
            "svc",
            "sync",
            "queued",
            "2026-01-01T00:03:00Z",
            &JobProjectionMetadataPatch {
                concurrency: Some(JobConcurrencyMetadata {
                    key: "tenant-1".to_string(),
                    key_hash: "hash-1".to_string(),
                    ..Default::default()
                }),
                queue_policy: Some(JobQueuePolicyMetadata {
                    outcome: "rejected".to_string(),
                    reason: Some("queue-depth".to_string()),
                    existing_job_id: None,
                    replaced_job_id: None,
                }),
            },
        )
        .await
        .expect("queued metadata should insert");

    let key = store
        .get_projected_key("svc", "sync", "tenant-1")
        .await
        .expect("key query should succeed")
        .expect("key should exist");

    assert_eq!(key.key_hash, "hash-1");
    assert_eq!(key.stale_takeover_count, 3);
    assert_eq!(key.latest_policy_reason.as_deref(), Some("queue-depth"));
    assert_eq!(key.active.len(), 1);
    assert_eq!(key.active[0].job_id, "active");
    assert_eq!(key.active[0].instance_id.as_deref(), Some("worker-1"));
    assert_eq!(key.queued.len(), 1);
    assert_eq!(key.queued[0].job_id, "queued");
}

#[tokio::test]
async fn list_related_jobs_ignores_same_service_and_type_without_relation() {
    let (_pg, store) = test_store().await;
    let mut current = job(
        "current",
        "svc",
        "sync",
        "2026-01-01T00:03:00Z",
        JobState::Pending,
    );
    let mut peer_one = job(
        "peer-one",
        "svc",
        "sync",
        "2026-01-01T00:02:00Z",
        JobState::Pending,
    );
    let mut peer_two = job(
        "peer-two",
        "svc",
        "sync",
        "2026-01-01T00:01:00Z",
        JobState::Pending,
    );
    set_trace(&mut current, "00000000000000000000000000000001");
    set_trace(&mut peer_one, "00000000000000000000000000000002");
    set_trace(&mut peer_two, "00000000000000000000000000000003");
    store
        .upsert_job(&current)
        .await
        .expect("current job should insert");
    store
        .upsert_job(&peer_one)
        .await
        .expect("peer one should insert");
    store
        .upsert_job(&peer_two)
        .await
        .expect("peer two should insert");

    let related = store
        .list_related_jobs(&current, 10)
        .await
        .expect("related query should succeed");

    assert!(related.is_empty());
}

#[tokio::test]
async fn list_related_jobs_marks_trace_match() {
    let (_pg, store) = test_store().await;
    let mut current = job(
        "current",
        "svc",
        "sync",
        "2026-01-01T00:02:00Z",
        JobState::Pending,
    );
    let mut peer = job(
        "peer",
        "svc",
        "sync",
        "2026-01-01T00:01:00Z",
        JobState::Pending,
    );
    set_trace(&mut current, "0000000000000000000000000000000a");
    set_trace(&mut peer, "0000000000000000000000000000000a");
    store
        .upsert_job(&current)
        .await
        .expect("current job should insert");
    store
        .upsert_job(&peer)
        .await
        .expect("peer job should insert");

    let related = store
        .list_related_jobs(&current, 10)
        .await
        .expect("related query should succeed");

    assert_eq!(related.len(), 1);
    assert_eq!(related[0].job.id, "peer");
    assert_eq!(related[0].matched_by.as_deref(), Some("trace"));
}

#[tokio::test]
async fn list_related_jobs_prefers_trace_over_parent_match() {
    let (_pg, store) = test_store().await;
    let mut current = job(
        "current",
        "svc",
        "sync",
        "2026-01-01T00:02:00Z",
        JobState::Pending,
    );
    let mut peer = job(
        "peer",
        "svc",
        "sync",
        "2026-01-01T00:01:00Z",
        JobState::Pending,
    );
    set_trace(&mut current, "0000000000000000000000000000000b");
    set_trace(&mut peer, "0000000000000000000000000000000b");
    current.lineage = Some(JobLineage {
        parent_job_id: Some("parent".to_string()),
        root_job_id: None,
        operation_id: None,
        related_keys: None,
    });
    peer.lineage = Some(JobLineage {
        parent_job_id: Some("parent".to_string()),
        root_job_id: None,
        operation_id: None,
        related_keys: None,
    });
    store
        .upsert_job(&current)
        .await
        .expect("current job should insert");
    store
        .upsert_job(&peer)
        .await
        .expect("peer job should insert");
    store
        .upsert_job_lineage(&current)
        .await
        .expect("current lineage should insert");
    store
        .upsert_job_lineage(&peer)
        .await
        .expect("peer lineage should insert");

    let related = store
        .list_related_jobs(&current, 10)
        .await
        .expect("related query should succeed");

    assert_eq!(related.len(), 1);
    assert_eq!(related[0].job.id, "peer");
    assert_eq!(related[0].matched_by.as_deref(), Some("trace"));
}

#[tokio::test]
async fn list_related_jobs_marks_concurrency_match() {
    let (_pg, store) = test_store().await;
    let mut current = job(
        "current",
        "svc",
        "sync",
        "2026-01-01T00:02:00Z",
        JobState::Pending,
    );
    let mut peer = job(
        "peer",
        "svc",
        "sync",
        "2026-01-01T00:01:00Z",
        JobState::Pending,
    );
    set_trace(&mut current, "0000000000000000000000000000000c");
    set_trace(&mut peer, "0000000000000000000000000000000d");
    store
        .upsert_job(&current)
        .await
        .expect("current job should insert");
    store
        .upsert_job(&peer)
        .await
        .expect("peer job should insert");
    for job_id in ["current", "peer"] {
        store
            .apply_job_metadata_patch(
                "svc",
                "sync",
                job_id,
                "2026-01-01T00:02:00Z",
                &JobProjectionMetadataPatch {
                    concurrency: Some(JobConcurrencyMetadata {
                        key: "tenant-1".to_string(),
                        key_hash: "hash-1".to_string(),
                        ..Default::default()
                    }),
                    queue_policy: None,
                },
            )
            .await
            .expect("metadata should insert");
    }

    let related = store
        .list_related_jobs(&current, 10)
        .await
        .expect("related query should succeed");

    assert_eq!(related.len(), 1);
    assert_eq!(related[0].job.id, "peer");
    assert_eq!(related[0].matched_by.as_deref(), Some("concurrency"));
}

#[tokio::test]
async fn list_related_jobs_marks_wait_matches() {
    let (_pg, store) = test_store().await;
    let mut current = job(
        "current",
        "svc",
        "sync",
        "2026-01-01T00:02:00Z",
        JobState::Active,
    );
    let mut child = job(
        "child",
        "svc",
        "sync",
        "2026-01-01T00:01:00Z",
        JobState::Active,
    );
    set_trace(&mut current, "0000000000000000000000000000000e");
    set_trace(&mut child, "0000000000000000000000000000000f");
    store
        .upsert_job(&current)
        .await
        .expect("current job should insert");
    store
        .upsert_job(&child)
        .await
        .expect("child job should insert");
    let mut waiting = event(
        &current,
        JobEventType::Waiting,
        JobState::Active,
        "2026-01-01T00:01:00Z",
    );
    waiting.wait_edge = Some(wait_edge("wait-1", "child"));
    store
        .project_wait_edge(&waiting)
        .await
        .expect("wait should project");

    let related = store
        .list_related_jobs(&current, 10)
        .await
        .expect("related query should succeed");

    assert_eq!(related.len(), 1);
    assert_eq!(related[0].job.id, "child");
    assert_eq!(related[0].matched_by.as_deref(), Some("wait"));
}

#[tokio::test]
async fn fresh_worker_listing_excludes_stale_records() {
    let (_pg, store) = test_store().await;
    store
        .upsert_worker_presence(&worker("svc", "import", "fresh", "2026-01-01T00:00:30Z"))
        .await
        .expect("insert should succeed");
    store
        .upsert_worker_presence(&worker("svc", "import", "stale", "2025-12-31T23:58:00Z"))
        .await
        .expect("insert should succeed");

    let now = OffsetDateTime::parse("2026-01-01T00:01:00Z", &Rfc3339).expect("valid timestamp");
    let workers = store
        .list_fresh_workers(now, Duration::from_secs(90))
        .await
        .expect("fresh listing should succeed");
    assert_eq!(
        workers
            .iter()
            .map(|worker| worker.instance_id.as_str())
            .collect::<Vec<_>>(),
        vec!["fresh"]
    );
}

async fn search(store: &JobsStore, text: &str) -> Vec<String> {
    store
        .query_jobs(&JobsWorkbenchFilter {
            search: Some(text.to_string()),
            sort: JobsWorkbenchSort::default(),
            after: None,
            limit: 10,
            service: None,
            job_type: None,
            states: None,
            since: None,
            queue_key: None,
            runtime_band: None,
            trigger: None,
            group_by: None,
        })
        .await
        .expect("search jobs")
        .entries
        .into_iter()
        .map(|entry| entry.job.id)
        .collect()
}

#[tokio::test]
async fn pruning_removes_settled_jobs_in_batches_and_keeps_replayable_ones() {
    let (_pg, store) = test_store().await;
    let old = "2026-01-01T00:00:00Z";
    let cutoff = OffsetDateTime::parse("2026-02-01T00:00:00Z", &Rfc3339).unwrap();
    for (id, state) in [
        ("dead", JobState::Dead),
        ("failed", JobState::Failed),
        ("active", JobState::Active),
        ("cancelled", JobState::Cancelled),
    ] {
        store
            .upsert_job(&job(id, "svc", "import", old, state))
            .await
            .expect("insert job");
    }
    store
        .upsert_job(&job(
            "fresh",
            "svc",
            "import",
            "2026-03-01T00:00:00Z",
            JobState::Completed,
        ))
        .await
        .expect("insert fresh job");
    let mut completed = job("completed", "svc", "import", old, JobState::Completed);
    completed.logs = Some(vec![JobLogEntry {
        timestamp: old.to_string(),
        level: JobLogLevel::Info,
        message: "obsoletetoken".to_string(),
    }]);
    store
        .upsert_job(&completed)
        .await
        .expect("insert completed job");
    let timeline = event(
        &completed,
        JobEventType::Completed,
        JobState::Completed,
        old,
    );
    store
        .project_timeline_event(&timeline, &json!({}), Some(true), None)
        .await
        .expect("project timeline");
    store
        .upsert_worker_presence(&worker("svc", "import", "gone", old))
        .await
        .expect("old worker");
    store
        .upsert_worker_presence(&worker("svc", "import", "live", "2026-03-01T00:00:00Z"))
        .await
        .expect("live worker");
    assert_eq!(search(&store, "obsoletetoken").await, vec!["completed"]);

    assert_eq!(
        store
            .prune_settled_jobs(cutoff, 1)
            .await
            .expect("first batch"),
        1
    );
    assert_eq!(
        store
            .prune_settled_jobs(cutoff, 1)
            .await
            .expect("second batch"),
        1
    );
    assert_eq!(
        store
            .prune_settled_jobs(cutoff, 1)
            .await
            .expect("nothing older"),
        0
    );

    let remaining = store
        .list_jobs(&ListJobsFilter::default())
        .await
        .expect("list jobs")
        .jobs
        .into_iter()
        .map(|job| job.id)
        .collect::<BTreeSet<_>>();
    assert_eq!(
        remaining,
        ["active", "dead", "failed", "fresh"]
            .map(str::to_string)
            .into_iter()
            .collect()
    );
    assert!(store
        .list_timeline_events("completed", 10)
        .await
        .expect("timeline")
        .is_empty());
    store
        .upsert_job(&job(
            "next",
            "svc",
            "import",
            "2026-03-02T00:00:00Z",
            JobState::Pending,
        ))
        .await
        .expect("insert next job");
    assert!(search(&store, "obsoletetoken").await.is_empty());
    assert!(store
        .get_worker_presence("svc", "import", "gone")
        .await
        .expect("read old worker")
        .is_none());
    assert!(store
        .get_worker_presence("svc", "import", "live")
        .await
        .expect("read live worker")
        .is_some());
}

#[tokio::test]
async fn concurrent_two_pool_claim_due_schedules_produces_zero_duplicates() {
    let pg = TestPostgres::new().await;
    migrate(pg.pool()).await.expect("migrate trellis_jobs");
    let race = pg.two_pool_race().await;
    let store_a = JobsStore::new(race.pool_a.clone(), DEFAULT_TENANT_ID);
    let store_b = JobsStore::new(race.pool_b.clone(), DEFAULT_TENANT_ID);

    let base_ms: i64 = 1_800_000_000_000;
    let schedule_count = 20usize;
    let bindings: Vec<ScheduledJobBinding> = (0..schedule_count)
        .map(|i| ScheduledJobBinding {
            deployment_id: format!("dep_{i}"),
            resource_id: format!("res_{i}"),
            service: "acme/maintenance.Worker".to_owned(),
            job_type: format!("tick-{i}"),
            publish_prefix: format!("trellis.jobs.ns1.tick-{i}"),
            max_deliver: 5,
            default_deadline_ms: Some(30_000),
            cron: None,
            timezone: None,
            every_ms: Some(60_000),
            overlap: "queue".to_owned(),
            misfire: "coalesce".to_owned(),
            payload: json!({ "idx": i }),
        })
        .collect();
    store_a
        .sync_schedules(&bindings, base_ms)
        .await
        .expect("sync schedules");

    // Advance clock past the first due slot so all 20 schedules are due simultaneously.
    let fire_ms = base_ms + 65_000;
    let barrier_a = Arc::clone(&race.barrier);
    let barrier_b = Arc::clone(&race.barrier);

    let (res_a, res_b) = tokio::join!(
        async move {
            barrier_a.wait().await;
            store_a
                .claim_due_schedules(fire_ms, 64)
                .await
                .expect("pool A claim")
        },
        async move {
            barrier_b.wait().await;
            store_b
                .claim_due_schedules(fire_ms, 64)
                .await
                .expect("pool B claim")
        }
    );

    let mut all_job_ids = BTreeSet::new();
    let mut all_keys = BTreeSet::new();
    for item in res_a.iter().chain(res_b.iter()) {
        assert!(
            all_job_ids.insert(item.job_id.clone()),
            "duplicate job_id claimed across active-active pools: {}",
            item.job_id
        );
        assert!(
            all_keys.insert((
                item.schedule.deployment_id.clone(),
                item.schedule.job_type.clone()
            )),
            "duplicate schedule claimed across active-active pools: {}:{}",
            item.schedule.deployment_id,
            item.schedule.job_type
        );
    }
    assert_eq!(
        all_keys.len(),
        schedule_count,
        "every due schedule must be claimed exactly once across both pools"
    );

    // A subsequent claim at the same timestamp must return nothing.
    let store_check = JobsStore::new(pg.pool().clone(), DEFAULT_TENANT_ID);
    assert!(store_check
        .claim_due_schedules(fire_ms, 64)
        .await
        .expect("follow-up claim")
        .is_empty());
}
