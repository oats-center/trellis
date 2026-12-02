use super::host::*;
use super::loop_exec::*;

use std::time::Duration;

use serde_json::Value;

use super::JobCancellationToken;

use super::WorkerAckAction;
use crate::jobs::bindings::JobsQueueBinding;
use crate::jobs::events::{created, EventMeta};
use crate::jobs::manager::JobProcessOutcome;
use crate::jobs::types::{Job, JobContext, JobState};

#[tokio::test]
async fn a_second_delivery_that_outlasts_the_first_does_not_run_a_finished_job_again() {
    use crate::jobs::bindings::{JobKeyConcurrencyBinding, JobKeyStalePolicy, JobsBinding};
    use crate::jobs::keys::NatsKeyCoordinator;
    use crate::jobs::{TrellisJobEventPublisher, TrellisJobMetaSource};
    use async_nats::jetstream::{consumer, stream};
    use futures_util::StreamExt;
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    };

    let source = tempfile::tempdir().unwrap();
    trellis_bootstrap::generate_nats_bootstrap(&trellis_bootstrap::NatsBootstrapOptions::new(
        source.path(),
    ))
    .unwrap();
    let state = tempfile::tempdir().unwrap();
    let mut nats = trellis_local_nats::LocalNats::builder()
        .binary(trellis_local_nats::NatsBinarySource::DownloadPinned)
        .cache_dir(
            std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../../target/trellis-test-cache"),
        )
        .source(source.path())
        .temporary_state()
        .ephemeral_ports()
        .output(trellis_local_nats::NatsOutput::Log {
            path: state.path().join("nats.log"),
            mirror: false,
        })
        .start()
        .unwrap();
    let client = async_nats::ConnectOptions::new()
        .credentials_file(source.path().join("creds/trellis-auth.creds"))
        .await
        .unwrap()
        .connect(nats.nats_url())
        .await
        .unwrap();
    let js = async_nats::jetstream::new(client.clone());
    js.create_stream(stream::Config {
        name: "JOBS".into(),
        subjects: vec!["jobs.>".into()],
        allow_direct: true,
        ..Default::default()
    })
    .await
    .unwrap();
    let lifecycle = js.get_stream_no_info("JOBS").await.unwrap();
    js.create_key_value(async_nats::jetstream::kv::Config {
        bucket: "JOBS_KEYS_documents".into(),
        ..Default::default()
    })
    .await
    .unwrap();
    let coordinator = Arc::new(
        NatsKeyCoordinator::open_for_service(client.clone(), "documents")
            .await
            .unwrap(),
    );
    let queue = JobsQueueBinding {
        queue_type: "work".into(),
        publish_prefix: "jobs.work".into(),
        updates_prefix: None,
        work_subject: "jobs.work.*.created".into(),
        consumer_name: "first".into(),
        max_deliver: 2,
        backoff_ms: vec![100],
        ack_wait_ms: 30_000,
        default_deadline_ms: None,
        update: None,
        key_concurrency: Some(JobKeyConcurrencyBinding {
            key: vec!["/key".into()],
            max_active: 1,
            heartbeat_interval_ms: 30_000,
            heartbeat_ttl_ms: 30_000,
            stale_policy: JobKeyStalePolicy::FailStale,
        }),
        queue: Some(crate::jobs::bindings::JobQueueDepthBinding {
            max_queued_per_key: 1,
            when_full: crate::jobs::bindings::JobQueueWhenFull::Reject,
        }),
    };
    let manager = crate::jobs::manager::JobManager::new_with_key_coordinator(
        TrellisJobEventPublisher::new(client.clone()),
        JobsBinding {
            service_name: "documents".into(),
            namespace: "documents".into(),
            queues: [("work".into(), queue.clone())].into(),
        },
        TrellisJobMetaSource,
        coordinator.clone(),
    );
    let job = manager
        .create("work", serde_json::json!({"key":"shared"}))
        .await
        .unwrap();
    let runs = Arc::new(AtomicUsize::new(0));
    let entered = Arc::new(tokio::sync::Notify::new());
    let finish = Arc::new(tokio::sync::Notify::new());
    let cancellation = JobCancellationToken::new();
    let mut consumers = Vec::new();
    let mut tasks = Vec::new();
    let mut progress = client.subscribe("$JS.ACK.JOBS.second.>").await.unwrap();
    client.flush().await.unwrap();
    // Two durable subscriptions deliver one job twice, as a redelivery does.
    for name in ["first", "second"] {
        let mut binding = queue.clone();
        binding.consumer_name = name.into();
        let consumer = lifecycle
            .create_consumer(consumer::pull::Config {
                durable_name: Some(name.into()),
                filter_subject: binding.work_subject.clone(),
                ack_policy: consumer::AckPolicy::Explicit,
                ack_wait: Duration::from_secs(30),
                ..Default::default()
            })
            .await
            .unwrap();
        consumers.push(consumer.clone());
        let handler_state = (runs.clone(), entered.clone(), finish.clone());
        tasks.push(tokio::spawn(run_prepared_queue_worker_loop(
            WorkerLoopResources {
                history_client: None,
                consumer,
                lifecycle_stream: js.get_stream_no_info("JOBS").await.unwrap(),
                queue: binding,
                manager: manager.clone(),
                cancellation: cancellation.clone(),
                cancellation_registry: Default::default(),
                key_coordinator: Some(coordinator.as_ref().clone()),
                _lease: None,
                retire: None,
                stopping: None,
                single_receive: false,
            },
            move |_active| {
                let (runs, entered, finish) = handler_state.clone();
                async move {
                    runs.fetch_add(1, Ordering::SeqCst);
                    entered.notify_one();
                    finish.notified().await;
                    Ok::<_, crate::jobs::manager::JobProcessError<String>>(
                        serde_json::json!({"key":"shared"}),
                    )
                }
            },
        )));
        if name == "first" {
            tokio::time::timeout(Duration::from_secs(10), entered.notified())
                .await
                .unwrap();
        }
    }
    // The second copy reports progress while it waits behind the first.
    for _ in 0..2 {
        tokio::time::timeout(Duration::from_secs(10), progress.next())
            .await
            .unwrap()
            .unwrap();
    }
    finish.notify_one();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let mut second = consumers[1].clone();
            let info = second.info().await.unwrap();
            if info.delivered.stream_sequence > 0 && info.num_ack_pending == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(runs.load(Ordering::SeqCst), 1);
    let finished = latest_lifecycle_message(&lifecycle, &format!("jobs.work.{}.>", job.id))
        .await
        .unwrap();
    assert!(finished.is_some());
    cancellation.cancel_for_shutdown();
    for task in tasks {
        task.abort();
    }
    nats.stop().unwrap();
}

// One runtime thread, so a blocking handler stalls the whole host, as a
// descheduled or paused process does: no progress ACK leaves it.
#[tokio::test(flavor = "current_thread")]
async fn a_redelivery_of_a_job_its_host_still_runs_is_left_to_the_running_attempt() {
    use crate::jobs::bindings::{JobsBinding, JobsRuntimeBinding};
    use crate::jobs::types::{JobEvent, JobEventType};
    use crate::jobs::{TrellisJobEventPublisher, TrellisJobMetaSource};
    use async_nats::jetstream::{consumer, stream};
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    };

    let source = tempfile::tempdir().unwrap();
    trellis_bootstrap::generate_nats_bootstrap(&trellis_bootstrap::NatsBootstrapOptions::new(
        source.path(),
    ))
    .unwrap();
    let state = tempfile::tempdir().unwrap();
    let mut nats = trellis_local_nats::LocalNats::builder()
        .binary(trellis_local_nats::NatsBinarySource::DownloadPinned)
        .cache_dir(
            std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../../target/trellis-test-cache"),
        )
        .source(source.path())
        .temporary_state()
        .ephemeral_ports()
        .output(trellis_local_nats::NatsOutput::Log {
            path: state.path().join("nats.log"),
            mirror: false,
        })
        .start()
        .unwrap();
    let client = async_nats::ConnectOptions::new()
        .credentials_file(source.path().join("creds/trellis-auth.creds"))
        .await
        .unwrap()
        .connect(nats.nats_url())
        .await
        .unwrap();
    let js = async_nats::jetstream::new(client.clone());
    let lifecycle = js
        .create_stream(stream::Config {
            name: "JOBS".into(),
            subjects: vec!["jobs.>".into()],
            allow_direct: true,
            ..Default::default()
        })
        .await
        .unwrap();
    let ack_wait = Duration::from_millis(200);
    let queue = JobsQueueBinding {
        queue_type: "work".into(),
        publish_prefix: "jobs.work".into(),
        updates_prefix: None,
        work_subject: "jobs.work.*.created".into(),
        consumer_name: "work".into(),
        max_deliver: 2,
        backoff_ms: Vec::new(),
        ack_wait_ms: 200,
        default_deadline_ms: None,
        update: None,
        key_concurrency: None,
        queue: None,
    };
    // Exhausted deliveries also leave the broker's pending list, so only an
    // unlimited budget makes settlement prove the running attempt's ACK.
    let mut work = lifecycle
        .create_consumer(consumer::pull::Config {
            durable_name: Some("work".into()),
            filter_subject: queue.work_subject.clone(),
            ack_policy: consumer::AckPolicy::Explicit,
            ack_wait,
            max_deliver: -1,
            ..Default::default()
        })
        .await
        .unwrap();
    let jobs = JobsBinding {
        service_name: "documents".into(),
        namespace: "documents".into(),
        queues: [("work".into(), queue)].into(),
    };
    let manager = crate::jobs::manager::JobManager::new(
        TrellisJobEventPublisher::new(client.clone()),
        jobs.clone(),
        TrellisJobMetaSource,
    );
    let job = manager.create("work", serde_json::json!({})).await.unwrap();
    let runs = Arc::new(AtomicUsize::new(0));
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let host = {
        let publisher_client = client.clone();
        let (runs, entered, release) = (runs.clone(), entered.clone(), release.clone());
        super::start_worker_host_from_binding(
            client.clone(),
            JobsRuntimeBinding {
                jobs,
                work_stream: "JOBS".into(),
            },
            "host".into(),
            move || TrellisJobEventPublisher::new(publisher_client.clone()),
            |_, _| TrellisJobMetaSource,
            move |_active| {
                let (runs, entered, release) = (runs.clone(), entered.clone(), release.clone());
                async move {
                    if runs.fetch_add(1, Ordering::SeqCst) == 0 {
                        entered.notify_one();
                        // Stall the host past several ack waits. The broker
                        // redelivers the running job into the spare slot's
                        // waiting pull.
                        std::thread::sleep(4 * ack_wait);
                    }
                    release.notified().await;
                    Ok::<_, crate::jobs::manager::JobProcessError<String>>(
                        serde_json::json!({"once": true}),
                    )
                }
            },
            super::WorkerHostOptions {
                queue_concurrency: [("work".to_owned(), 2)].into(),
                ..Default::default()
            },
        )
        .await
        .unwrap()
    };
    tokio::time::timeout(Duration::from_secs(10), entered.notified())
        .await
        .unwrap();
    // A spare slot that leaves the redelivery alone pulls again; one that
    // runs the job does not.
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let info = work.info().await.unwrap();
            if runs.load(Ordering::SeqCst) > 1
                || (info.delivered.consumer_sequence >= 2 && info.num_waiting == 1)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        runs.load(Ordering::SeqCst),
        1,
        "the redelivery must not run the job again"
    );
    release.notify_waiters();
    // The running attempt's ACK settles the redelivered message too.
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let info = work.info().await.unwrap();
            if info.num_ack_pending == 0 && info.num_pending == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let finished = latest_lifecycle_message(
        &js.get_stream_no_info("JOBS").await.unwrap(),
        &format!("jobs.work.{}.>", job.id),
    )
    .await
    .unwrap()
    .unwrap();
    let finished = serde_json::from_slice::<JobEvent>(&finished.payload).unwrap();
    assert_eq!(finished.event_type, JobEventType::Completed);
    assert_eq!(finished.result, Some(serde_json::json!({"once": true})));
    assert_eq!(runs.load(Ordering::SeqCst), 1);
    host.stop().await.unwrap();
    nats.stop().unwrap();
}

#[tokio::test]
async fn stale_completion_redelivers_and_retries_cleanup_through_the_durable_consumer() {
    use crate::jobs::bindings::{JobKeyConcurrencyBinding, JobKeyStalePolicy, JobsBinding};
    use crate::jobs::keys::NatsKeyCoordinator;
    use crate::jobs::{
        JobEventHeaders, JobEventPublisher, TrellisJobEventPublisher, TrellisJobMetaSource,
    };
    use async_nats::jetstream::{consumer, stream};
    use futures_util::StreamExt;
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    };

    let source = tempfile::tempdir().unwrap();
    trellis_bootstrap::generate_nats_bootstrap(&trellis_bootstrap::NatsBootstrapOptions::new(
        source.path(),
    ))
    .unwrap();
    let state = tempfile::tempdir().unwrap();
    let mut nats = trellis_local_nats::LocalNats::builder()
        .binary(trellis_local_nats::NatsBinarySource::DownloadPinned)
        .cache_dir(
            std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../../target/trellis-test-cache"),
        )
        .source(source.path())
        .temporary_state()
        .ephemeral_ports()
        .output(trellis_local_nats::NatsOutput::Log {
            path: state.path().join("nats.log"),
            mirror: false,
        })
        .start()
        .unwrap();
    let client = async_nats::ConnectOptions::new()
        .credentials_file(source.path().join("creds/trellis-auth.creds"))
        .await
        .unwrap()
        .connect(nats.nats_url())
        .await
        .unwrap();
    let js = async_nats::jetstream::new(client.clone());
    js.create_stream(stream::Config {
        name: "JOBS".into(),
        subjects: vec!["jobs.>".into()],
        allow_direct: true,
        ..Default::default()
    })
    .await
    .unwrap();
    let lifecycle = js.get_stream_no_info("JOBS").await.unwrap();
    let kv = js
        .create_key_value(async_nats::jetstream::kv::Config {
            bucket: "JOBS_KEYS_documents".into(),
            ..Default::default()
        })
        .await
        .unwrap();
    let coordinator = Arc::new(
        NatsKeyCoordinator::open_for_service(client.clone(), "documents")
            .await
            .unwrap(),
    );
    let queue = JobsQueueBinding {
        queue_type: "work".into(),
        publish_prefix: "jobs.work".into(),
        updates_prefix: None,
        work_subject: "jobs.work.*.created".into(),
        consumer_name: "a".into(),
        max_deliver: 2,
        backoff_ms: vec![100],
        ack_wait_ms: 1_000,
        default_deadline_ms: None,
        update: None,
        key_concurrency: Some(JobKeyConcurrencyBinding {
            key: vec!["/key".into()],
            max_active: 1,
            heartbeat_interval_ms: 30_000,
            heartbeat_ttl_ms: 5_000,
            stale_policy: JobKeyStalePolicy::FailStale,
        }),
        queue: Some(crate::jobs::bindings::JobQueueDepthBinding {
            max_queued_per_key: 1,
            when_full: crate::jobs::bindings::JobQueueWhenFull::Reject,
        }),
    };
    let publisher = TrellisJobEventPublisher::new(client.clone());
    let manager = crate::jobs::manager::JobManager::new_with_key_coordinator(
        publisher.clone(),
        JobsBinding {
            service_name: "documents".into(),
            namespace: "documents".into(),
            queues: [("work".into(), queue.clone())].into(),
        },
        TrellisJobMetaSource,
        coordinator.clone(),
    );
    let a = manager
        .create("work", serde_json::json!({"key":"shared"}))
        .await
        .unwrap();
    let headers = JobEventHeaders::from(&a.context);
    // Lifecycle publication must report missing durable storage; live updates
    // must still reach subscribers without a stream covering their subject.
    assert!(publisher
        .publish("unpersisted.lifecycle".into(), headers.clone(), Vec::new())
        .await
        .is_err());
    let mut updates = client.subscribe("typed_updates.work").await.unwrap();
    publisher
        .publish_update("typed_updates.work".into(), headers, b"live".to_vec())
        .await
        .unwrap();
    let update = tokio::time::timeout(Duration::from_secs(5), updates.next())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(update.payload.as_ref(), b"live");
    updates.unsubscribe().await.unwrap();
    let a_started = Arc::new(tokio::sync::Notify::new());
    let b_started = Arc::new(tokio::sync::Notify::new());
    let finish_a = Arc::new(tokio::sync::Notify::new());
    let finish_b = Arc::new(tokio::sync::Notify::new());
    let cleanups = Arc::new(AtomicUsize::new(0));
    let mut consumers = Vec::new();
    let mut tasks = Vec::new();
    let cancellation = JobCancellationToken::new();
    let key_hash = crate::jobs::keys::derive_job_key(&a.payload, &["/key".into()])
        .unwrap()
        .key_hash;
    let key = crate::jobs::keys::coordination_key("documents", "work", &key_hash);
    // Separate real durable subscriptions make the takeover order explicit;
    // both run the unchanged production worker and key-coordination adapter.
    for is_a in [true, false] {
        if !is_a {
            tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    let entry = kv.entry(key.clone()).await.unwrap().unwrap();
                    let key_state: crate::jobs::keys::JobKeyState =
                        serde_json::from_slice(&entry.value).unwrap();
                    let expiry = time::OffsetDateTime::parse(
                        &key_state.active[0].lease_expires_at,
                        &time::format_description::well_known::Rfc3339,
                    )
                    .unwrap();
                    if time::OffsetDateTime::now_utc() >= expiry {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .unwrap();
        }
        let job = if is_a {
            a.clone()
        } else {
            manager
                .create("work", serde_json::json!({"key":"shared"}))
                .await
                .unwrap()
        };
        let mut binding = queue.clone();
        binding.consumer_name = if is_a { "a" } else { "b" }.into();
        binding.work_subject = format!("jobs.work.{}.created", job.id);
        let consumer = lifecycle
            .create_consumer(consumer::pull::Config {
                durable_name: Some(binding.consumer_name.clone()),
                filter_subject: binding.work_subject.clone(),
                ack_policy: consumer::AckPolicy::Explicit,
                max_deliver: -1,
                ack_wait: Duration::from_secs(1),
                ..Default::default()
            })
            .await
            .unwrap();
        consumers.push(consumer.clone());
        let entered = if is_a {
            a_started.clone()
        } else {
            b_started.clone()
        };
        let finished = if is_a {
            finish_a.clone()
        } else {
            finish_b.clone()
        };
        let cleanup = cleanups.clone();
        tasks.push(tokio::spawn(run_prepared_queue_worker_loop(
            WorkerLoopResources {
                history_client: None,
                consumer,
                lifecycle_stream: js.get_stream_no_info("JOBS").await.unwrap(),
                queue: binding,
                manager: manager.clone(),
                cancellation: cancellation.clone(),
                cancellation_registry: Default::default(),
                key_coordinator: Some(coordinator.as_ref().clone()),
                _lease: None,
                retire: None,
                stopping: None,
                single_receive: false,
            },
            move |active| {
                let entered = entered.clone();
                let finished = finished.clone();
                let cleanup = cleanup.clone();
                async move {
                    if active.cancellation_token().reason()
                        == Some(super::JobCancellationReason::StaleAttempt)
                    {
                        if cleanup.fetch_add(1, Ordering::SeqCst) == 0 {
                            return Err(
                                crate::jobs::manager::JobProcessError::<String>::retryable(
                                    "cleanup interrupted".into(),
                                ),
                            );
                        }
                    } else {
                        entered.notify_one();
                        finished.notified().await;
                    }
                    Ok(serde_json::json!({"key":"shared"}))
                }
            },
        )));
        tokio::time::timeout(
            Duration::from_secs(5),
            if is_a {
                a_started.notified()
            } else {
                b_started.notified()
            },
        )
        .await
        .unwrap();
    }
    let taken: crate::jobs::keys::JobKeyState =
        serde_json::from_slice(&kv.entry(key.clone()).await.unwrap().unwrap().value).unwrap();
    let b_token = taken.active[0].slot_token.clone();
    finish_a.notify_one();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let event = latest_lifecycle_message(&lifecycle, &format!("jobs.work.{}.>", a.id))
                .await
                .unwrap()
                .unwrap();
            let event: crate::jobs::JobEvent = serde_json::from_slice(&event.payload).unwrap();
            if event.event_type == crate::jobs::JobEventType::StaleCompletionIgnored {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let unchanged: crate::jobs::keys::JobKeyState =
        serde_json::from_slice(&kv.entry(key).await.unwrap().unwrap().value).unwrap();
    assert_eq!(unchanged.active[0].slot_token, b_token);
    finish_b.notify_one();
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let event = latest_lifecycle_message(&lifecycle, &format!("jobs.work.{}.>", a.id))
                .await
                .unwrap()
                .unwrap();
            let event: crate::jobs::JobEvent = serde_json::from_slice(&event.payload).unwrap();
            if event.event_type == crate::jobs::JobEventType::Stale
                && consumers[0].info().await.unwrap().num_ack_pending == 0
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(cleanups.load(Ordering::SeqCst), 2);
    cancellation.cancel_for_shutdown();
    for task in tasks {
        task.await.unwrap().unwrap();
    }
    nats.stop().unwrap();
}

#[tokio::test]
async fn duplicate_created_after_deduplication_keeps_native_completion_authoritative() {
    use crate::jobs::bindings::JobsBinding;
    use crate::jobs::{JobEventType, TrellisJobEventPublisher, TrellisJobMetaSource};
    use async_nats::jetstream::{consumer, stream};
    use futures_util::StreamExt;
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Mutex,
    };

    let source = tempfile::tempdir().unwrap();
    trellis_bootstrap::generate_nats_bootstrap(&trellis_bootstrap::NatsBootstrapOptions::new(
        source.path(),
    ))
    .unwrap();
    let state = tempfile::tempdir().unwrap();
    let mut nats = trellis_local_nats::LocalNats::builder()
        .binary(trellis_local_nats::NatsBinarySource::DownloadPinned)
        .cache_dir(
            std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../../target/trellis-test-cache"),
        )
        .source(source.path())
        .temporary_state()
        .ephemeral_ports()
        .output(trellis_local_nats::NatsOutput::Log {
            path: state.path().join("nats.log"),
            mirror: false,
        })
        .start()
        .unwrap();
    let client = async_nats::ConnectOptions::new()
        .credentials_file(source.path().join("creds/trellis-auth.creds"))
        .await
        .unwrap()
        .connect(nats.nats_url())
        .await
        .unwrap();
    let js = async_nats::jetstream::new(client.clone());
    let lifecycle = js
        .create_stream(stream::Config {
            name: "JOBS".into(),
            subjects: vec!["jobs.>".into()],
            allow_direct: true,
            duplicate_window: Duration::from_millis(100),
            ..Default::default()
        })
        .await
        .unwrap();
    let mut consumer = lifecycle
        .create_consumer(consumer::pull::Config {
            durable_name: Some("prepared".into()),
            filter_subject: "jobs.work.*.created".into(),
            ack_policy: consumer::AckPolicy::Explicit,
            max_deliver: -1,
            ..Default::default()
        })
        .await
        .unwrap();
    let queue = JobsQueueBinding {
        queue_type: "document-process".into(),
        publish_prefix: "jobs.work".into(),
        updates_prefix: None,
        work_subject: "jobs.work.*.created".into(),
        consumer_name: "prepared".into(),
        max_deliver: 3,
        backoff_ms: vec![],
        ack_wait_ms: 30_000,
        default_deadline_ms: None,
        update: None,
        key_concurrency: None,
        queue: None,
    };
    let manager = crate::jobs::manager::JobManager::new(
        TrellisJobEventPublisher::new(client.clone()),
        JobsBinding {
            service_name: "documents".into(),
            namespace: "documents".into(),
            queues: [(queue.queue_type.clone(), queue.clone())].into(),
        },
        TrellisJobMetaSource,
    );
    let cancellation = JobCancellationToken::new();
    let executions = Arc::new(AtomicUsize::new(0));
    let count = executions.clone();
    let worker = tokio::spawn(run_prepared_queue_worker_loop(
        WorkerLoopResources {
            history_client: None,
            consumer: consumer.clone(),
            lifecycle_stream: js.get_stream_no_info("JOBS").await.unwrap(),
            queue,
            manager,
            cancellation: cancellation.clone(),
            cancellation_registry: Default::default(),
            key_coordinator: None,
            _lease: None,
            retire: None,
            stopping: None,
            single_receive: false,
        },
        move |_| {
            let count = count.clone();
            async move {
                let execution = count.fetch_add(1, Ordering::SeqCst) + 1;
                Ok::<_, crate::jobs::manager::JobProcessError<String>>(
                    serde_json::json!({"execution": execution}),
                )
            }
        },
    ));
    let job = sample_job(JobState::Pending, 0);
    let event = created(
        EventMeta {
            service: &job.service,
            job_type: &job.job_type,
            job_id: &job.id,
            context: &job.context,
            timestamp: &job.created_at,
        },
        job.payload,
        job.max_tries,
        None,
    );
    let body = serde_json::to_vec(&event).unwrap();
    let subject = format!("jobs.work.{}.created", job.id);
    let mut headers = async_nats::HeaderMap::new();
    headers.insert("Nats-Msg-Id", "prepared-submission");
    js.publish_with_headers(subject.clone(), headers.clone(), body.clone().into())
        .await
        .unwrap()
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while consumer.info().await.unwrap().ack_floor.consumer_sequence < 1 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let completed = lifecycle
        .direct_get_last_for_subject(format!("jobs.work.{}.completed", job.id))
        .await
        .unwrap();
    let mut observation: crate::jobs::JobEvent =
        serde_json::from_slice(&completed.payload).unwrap();
    observation.state = JobState::Active;
    observation.previous_state = Some(JobState::Active);
    for index in 0..50_000 {
        observation.event_type = if index % 2 == 0 {
            JobEventType::Progress
        } else {
            JobEventType::Logged
        };
        client
            .publish(
                format!("jobs.work.{}.{}", job.id, observation.event_type.as_token()),
                serde_json::to_vec(&observation).unwrap().into(),
            )
            .await
            .unwrap();
    }
    client.flush().await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while js
            .get_stream("JOBS")
            .await
            .unwrap()
            .cached_info()
            .state
            .messages
            < 50_003
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let shortcuts = client.subscribe("$JS.API.DIRECT.GET.JOBS.>").await.unwrap();
    let scans = client.subscribe("$JS.API.DIRECT.GET.JOBS").await.unwrap();
    let mut reads = futures_util::stream::select(shortcuts, scans);
    client.flush().await.unwrap();
    let recovery_reads = Arc::new(AtomicUsize::new(0));
    let read_count = recovery_reads.clone();
    let scan_subjects = Arc::new(Mutex::new(std::collections::BTreeSet::new()));
    let observed_subjects = scan_subjects.clone();
    let observer = tokio::spawn(async move {
        while let Some(message) = reads.next().await {
            read_count.fetch_add(1, Ordering::SeqCst);
            if message.subject.as_str() == "$JS.API.DIRECT.GET.JOBS" {
                let query: serde_json::Value = serde_json::from_slice(&message.payload).unwrap();
                if let Some(subject) = query
                    .get("next_by_subj")
                    .and_then(serde_json::Value::as_str)
                {
                    observed_subjects.lock().unwrap().insert(subject.to_owned());
                }
            }
        }
    });
    // Exercise the broker's finite deduplication window, not an injected duplicate.
    tokio::time::sleep(Duration::from_millis(150)).await;
    let duplicate = js
        .publish_with_headers(subject, headers, body.into())
        .await
        .unwrap()
        .await
        .unwrap();
    assert!(!duplicate.duplicate);
    tokio::time::timeout(Duration::from_secs(5), async {
        while consumer.info().await.unwrap().ack_floor.consumer_sequence < 2 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(executions.load(Ordering::SeqCst), 1);
    {
        let subjects = scan_subjects.lock().unwrap();
        assert!(
            !subjects.is_empty(),
            "the probe must observe historical scan requests"
        );
        assert!(
            subjects
                .iter()
                .all(|subject| !subject.contains('*') && !subject.contains('>')),
            "recovery must not scan observation wildcards: {subjects:?}"
        );
    }
    let reads = recovery_reads.load(Ordering::SeqCst);
    assert!(
        reads > 0 && reads < 64,
        "terminal recovery must exclude 50,000 observations, got {reads} direct reads"
    );
    observer.abort();
    let retained = lifecycle
        .direct_get_last_for_subject(format!("jobs.work.{}.completed", job.id))
        .await
        .unwrap();
    assert_eq!(retained.sequence, completed.sequence);
    assert_eq!(retained.payload, completed.payload);
    cancellation.cancel_for_shutdown();
    tokio::time::timeout(Duration::from_secs(5), worker)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    nats.stop().unwrap();
}

#[tokio::test]
async fn retired_pending_pull_finishes_one_delivery_without_buffering_backlog() {
    use std::sync::Arc;

    use crate::jobs::bindings::JobsBinding;
    use crate::jobs::{TrellisJobEventPublisher, TrellisJobMetaSource};
    use async_nats::jetstream::{consumer, stream};

    let source = tempfile::tempdir().unwrap();
    trellis_bootstrap::generate_nats_bootstrap(&trellis_bootstrap::NatsBootstrapOptions::new(
        source.path(),
    ))
    .unwrap();
    let state = tempfile::tempdir().unwrap();
    let mut nats = trellis_local_nats::LocalNats::builder()
        .binary(trellis_local_nats::NatsBinarySource::DownloadPinned)
        .cache_dir(
            std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../../target/trellis-test-cache"),
        )
        .source(source.path())
        .temporary_state()
        .ephemeral_ports()
        .output(trellis_local_nats::NatsOutput::Log {
            path: state.path().join("nats.log"),
            mirror: false,
        })
        .start()
        .unwrap();
    let client = async_nats::ConnectOptions::new()
        .credentials_file(source.path().join("creds/trellis-auth.creds"))
        .await
        .unwrap()
        .connect(nats.nats_url())
        .await
        .unwrap();
    let jetstream = async_nats::jetstream::new(client.clone());
    let lifecycle_stream = jetstream
        .create_stream(stream::Config {
            name: "JOBS".into(),
            subjects: vec!["jobs.>".into()],
            allow_direct: true,
            ..Default::default()
        })
        .await
        .unwrap();
    let mut consumer = lifecycle_stream
        .create_consumer(consumer::pull::Config {
            durable_name: Some("work".into()),
            filter_subject: "jobs.work.run".into(),
            ack_policy: consumer::AckPolicy::Explicit,
            ..Default::default()
        })
        .await
        .unwrap();
    let queue = JobsQueueBinding {
        queue_type: "document-process".into(),
        publish_prefix: "jobs.work".into(),
        updates_prefix: None,
        work_subject: "jobs.work.run".into(),
        consumer_name: "work".into(),
        max_deliver: 3,
        backoff_ms: vec![],
        ack_wait_ms: 30_000,
        default_deadline_ms: None,
        update: None,
        key_concurrency: None,
        queue: None,
    };
    let manager = crate::jobs::manager::JobManager::new(
        TrellisJobEventPublisher::new(client),
        JobsBinding {
            service_name: "documents".into(),
            namespace: "documents".into(),
            queues: [(queue.queue_type.clone(), queue.clone())].into(),
        },
        TrellisJobMetaSource,
    );
    let (retire, retire_rx) = tokio::sync::watch::channel(false);
    let started = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let worker = tokio::spawn(run_prepared_queue_worker_loop(
        WorkerLoopResources {
            history_client: None,
            consumer: consumer.clone(),
            lifecycle_stream: jetstream.get_stream_no_info("JOBS").await.unwrap(),
            queue: queue.clone(),
            manager: manager.clone(),
            cancellation: JobCancellationToken::new(),
            cancellation_registry: Default::default(),
            key_coordinator: None,
            _lease: None,
            retire: Some(retire_rx),
            stopping: None,
            single_receive: false,
        },
        {
            let started = Arc::clone(&started);
            let release = Arc::clone(&release);
            move |_job| {
                let started = Arc::clone(&started);
                let release = Arc::clone(&release);
                async move {
                    started.notify_one();
                    release.notified().await;
                    Ok::<_, crate::jobs::manager::JobProcessError<String>>(
                        serde_json::json!({"ok": true}),
                    )
                }
            }
        },
    ));
    tokio::time::timeout(Duration::from_secs(5), async {
        while consumer.info().await.unwrap().num_waiting != 1 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    retire.send(true).unwrap();
    for id in ["received", "queued-1", "queued-2"] {
        let mut job = sample_job(JobState::Pending, 0);
        job.id = id.into();
        let event = created(
            EventMeta {
                service: &job.service,
                job_type: &job.job_type,
                job_id: &job.id,
                context: &job.context,
                timestamp: &job.created_at,
            },
            job.payload,
            job.max_tries,
            None,
        );
        jetstream
            .publish("jobs.work.run", serde_json::to_vec(&event).unwrap().into())
            .await
            .unwrap()
            .await
            .unwrap();
    }
    tokio::time::timeout(Duration::from_secs(5), started.notified())
        .await
        .expect("a pre-retirement pull must still process its delivery");
    let info = consumer.info().await.unwrap();
    assert_eq!(
        info.num_ack_pending, 1,
        "only the held delivery is in flight"
    );
    assert_eq!(info.num_pending, 2, "backlog must remain on the broker");
    release.notify_one();
    tokio::time::timeout(Duration::from_secs(5), worker)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while consumer.info().await.unwrap().num_ack_pending != 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(consumer.info().await.unwrap().num_pending, 2);
    // A persistent slot must return to source selection after each final
    // disposition, even when its source has not retired. Exercise backlog
    // and then idle expiry without starting another worker population.
    for pending in [1, 0, 0] {
        tokio::time::timeout(
            Duration::from_secs(5),
            run_prepared_queue_worker_loop(
                WorkerLoopResources {
                    history_client: None,
                    consumer: consumer.clone(),
                    lifecycle_stream: jetstream.get_stream_no_info("JOBS").await.unwrap(),
                    queue: queue.clone(),
                    manager: manager.clone(),
                    cancellation: JobCancellationToken::new(),
                    cancellation_registry: Default::default(),
                    key_coordinator: None,
                    _lease: None,
                    retire: None,
                    stopping: None,
                    single_receive: true,
                },
                |_job| async {
                    Ok::<_, crate::jobs::manager::JobProcessError<String>>(
                        serde_json::json!({"ok": true}),
                    )
                },
            ),
        )
        .await
        .expect("one reservation must finish after delivery or bounded idle expiry")
        .unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let info = consumer.info().await.unwrap();
                if info.num_ack_pending == 0 && info.num_pending == pending {
                    assert_eq!(info.num_waiting, 0, "a completed slot cannot leave a pull");
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
    }
    nats.stop().unwrap();
}

#[test]
fn progress_ack_interval_uses_shortest_retry_window() {
    let queue = JobsQueueBinding {
        queue_type: "work".to_owned(),
        publish_prefix: "jobs.work".to_owned(),
        updates_prefix: None,
        work_subject: "jobs.work.run".to_owned(),
        consumer_name: "work".to_owned(),
        max_deliver: 3,
        backoff_ms: vec![30_000, 3_000, 10_000],
        ack_wait_ms: 60_000,
        default_deadline_ms: None,
        update: None,
        key_concurrency: None,
        queue: None,
    };
    assert_eq!(progress_ack_interval(&queue), Duration::from_millis(1_000));

    let mut queue = queue;
    queue.backoff_ms = vec![1];
    assert_eq!(progress_ack_interval(&queue), Duration::from_millis(1));
    queue.backoff_ms = vec![2];
    assert_eq!(progress_ack_interval(&queue), Duration::from_millis(1));
    queue.backoff_ms = vec![5];
    assert_eq!(progress_ack_interval(&queue), Duration::from_millis(1));
}

fn sample_context() -> JobContext {
    JobContext {
        request_id: "request-1".to_string(),
        trace_id: "0123456789abcdef0123456789abcdef".to_string(),
        traceparent: "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01".to_string(),
        tracestate: None,
    }
}

fn sample_job(state: JobState, tries: u64) -> Job {
    Job {
        id: "job-1".to_string(),
        context: sample_context(),
        service: "documents".to_string(),
        job_type: "document-process".to_string(),
        state,
        payload: serde_json::json!({ "documentId": "doc-1" }),
        result: None,
        created_at: "2026-03-28T11:59:00.000Z".to_string(),
        updated_at: "2026-03-28T11:59:00.000Z".to_string(),
        started_at: None,
        completed_at: None,
        tries,
        max_tries: 2,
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

#[test]
fn interrupted_outcomes_use_nak_instead_of_ack() {
    assert_eq!(
        ack_action_for_outcome(
            Some(&JobProcessOutcome::<Value>::Interrupted { tries: 1 }),
            &[5_000],
        ),
        WorkerAckAction::Nak(Duration::from_secs(5))
    );
}

#[test]
fn final_retry_is_redelivered_for_execution_owned_reconciliation() {
    assert_eq!(
        ack_action_for_outcome(
            Some(&JobProcessOutcome::<Value>::Retry {
                tries: 2,
                error: "retry requested".to_string(),
            }),
            &[5_000],
        ),
        WorkerAckAction::Nak(Duration::from_secs(5))
    );
}

#[test]
fn retry_uses_the_declared_delivery_interval() {
    assert_eq!(
        ack_action_for_outcome(
            Some(&JobProcessOutcome::<Value>::Retry {
                tries: 1,
                error: "retry requested".to_string(),
            }),
            &[17, 29],
        ),
        WorkerAckAction::Nak(Duration::from_millis(17))
    );
}

#[tokio::test]
async fn job_cancellation_token_cancelled_returns_after_prior_cancel() {
    let token = JobCancellationToken::new();
    token.cancel();

    let result = tokio::time::timeout(Duration::from_millis(50), token.cancelled()).await;

    assert!(
        result.is_ok(),
        "cancelled should complete after prior cancel"
    );
}

#[tokio::test]
async fn job_cancellation_wakes_waiters_and_preserves_reason_precedence() {
    use super::JobCancellationReason;

    let token = JobCancellationToken::new();
    let clone = token.clone();
    let mut waiting = Box::pin(clone.cancelled());
    assert!(matches!(
        futures_util::poll!(&mut waiting),
        std::task::Poll::Pending
    ));
    token.cancel_for_deadline();
    tokio::time::timeout(Duration::from_secs(1), waiting)
        .await
        .unwrap();
    assert_eq!(
        clone.reason(),
        Some(JobCancellationReason::DeadlineExceeded)
    );
    token.cancel();
    assert_eq!(clone.reason(), Some(JobCancellationReason::Requested));
    token.cancel_for_shutdown();
    assert_eq!(clone.reason(), Some(JobCancellationReason::HostShutdown));
    token.cancel_for_lease_loss();
    token.cancel_for_shutdown();
    token.cancel_for_retry_exhaustion();
    token.cancel_for_stale_attempt();
    token.cancel();
    assert_eq!(clone.reason(), Some(JobCancellationReason::LeaseLost));
    tokio::time::timeout(Duration::from_secs(1), clone.cancelled())
        .await
        .unwrap();
}

#[test]
fn job_cancellation_token_shutdown_wins_if_shutdown_happens_first() {
    let token = JobCancellationToken::new();

    token.cancel_for_shutdown();
    token.cancel();

    assert!(token.is_host_shutdown());
    assert!(!token.is_job_cancelled());
}

#[test]
fn job_cancellation_token_shutdown_wins_if_job_cancel_happens_first() {
    let token = JobCancellationToken::new();

    token.cancel();
    token.cancel_for_shutdown();

    assert!(token.is_host_shutdown());
    assert!(!token.is_job_cancelled());
}

#[tokio::test]
async fn worker_terminates_poison_work_and_lifecycle_messages_without_stopping() {
    use crate::jobs::bindings::JobsBinding;
    use crate::jobs::{TrellisJobEventPublisher, TrellisJobMetaSource};
    use async_nats::jetstream::{consumer, stream};
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    };

    let source = tempfile::tempdir().unwrap();
    trellis_bootstrap::generate_nats_bootstrap(&trellis_bootstrap::NatsBootstrapOptions::new(
        source.path(),
    ))
    .unwrap();
    let state = tempfile::tempdir().unwrap();
    let mut nats = trellis_local_nats::LocalNats::builder()
        .binary(trellis_local_nats::NatsBinarySource::DownloadPinned)
        .cache_dir(
            std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../../target/trellis-test-cache"),
        )
        .source(source.path())
        .temporary_state()
        .ephemeral_ports()
        .output(trellis_local_nats::NatsOutput::Log {
            path: state.path().join("nats.log"),
            mirror: false,
        })
        .start()
        .unwrap();
    let client = async_nats::ConnectOptions::new()
        .credentials_file(source.path().join("creds/trellis-auth.creds"))
        .await
        .unwrap()
        .connect(nats.nats_url())
        .await
        .unwrap();
    let js = async_nats::jetstream::new(client.clone());
    js.create_stream(stream::Config {
        name: "JOBS".into(),
        subjects: vec!["jobs.>".into()],
        allow_direct: true,
        ..Default::default()
    })
    .await
    .unwrap();
    let lifecycle = js.get_stream_no_info("JOBS").await.unwrap();
    let queue = JobsQueueBinding {
        queue_type: "work".into(),
        publish_prefix: "jobs.work".into(),
        updates_prefix: None,
        work_subject: "jobs.work.*.created".into(),
        consumer_name: "poison-isolation".into(),
        max_deliver: 5,
        backoff_ms: vec![100],
        ack_wait_ms: 1_000,
        default_deadline_ms: None,
        update: None,
        key_concurrency: None,
        queue: None,
    };
    let manager = crate::jobs::manager::JobManager::new(
        TrellisJobEventPublisher::new(client.clone()),
        JobsBinding {
            service_name: "documents".into(),
            namespace: "documents".into(),
            queues: [("work".into(), queue.clone())].into(),
        },
        TrellisJobMetaSource,
    );
    // 1) Poison work payload directly on the work consumer subject.
    js.publish("jobs.work.poison1.created", b"{not json".to_vec().into())
        .await
        .unwrap()
        .await
        .unwrap();
    // 2) Valid Created work payload paired with corrupt JSON in its lifecycle history.
    let poison2_job = manager
        .create("work", serde_json::json!({"key":"bad"}))
        .await
        .unwrap();
    js.publish(
        format!("jobs.work.{}.started", poison2_job.id),
        b"{corrupt lifecycle".to_vec().into(),
    )
    .await
    .unwrap()
    .await
    .unwrap();
    // 3) Ordinary valid job queued right behind both poison messages.
    let valid_job = manager
        .create("work", serde_json::json!({"key":"ok"}))
        .await
        .unwrap();

    let mut consumer = lifecycle
        .create_consumer(consumer::pull::Config {
            durable_name: Some("poison-isolation".into()),
            filter_subject: queue.work_subject.clone(),
            ack_policy: consumer::AckPolicy::Explicit,
            ack_wait: Duration::from_secs(1),
            max_deliver: 5,
            ..Default::default()
        })
        .await
        .unwrap();
    let runs = Arc::new(AtomicUsize::new(0));
    let cancellation = JobCancellationToken::new();
    let worker_task = tokio::spawn(run_prepared_queue_worker_loop(
        WorkerLoopResources {
            history_client: None,
            consumer: consumer.clone(),
            lifecycle_stream: js.get_stream_no_info("JOBS").await.unwrap(),
            queue,
            manager,
            cancellation: cancellation.clone(),
            cancellation_registry: Default::default(),
            key_coordinator: None,
            _lease: None,
            retire: None,
            stopping: None,
            single_receive: false,
        },
        {
            let runs = Arc::clone(&runs);
            move |_active| {
                let runs = Arc::clone(&runs);
                async move {
                    runs.fetch_add(1, Ordering::SeqCst);
                    Ok::<_, crate::jobs::manager::JobProcessError<String>>(
                        serde_json::json!({"ok":true}),
                    )
                }
            }
        },
    ));

    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let info = consumer.info().await.unwrap();
            let completed = latest_lifecycle_message(
                &lifecycle,
                &format!("jobs.work.{}.completed", valid_job.id),
            )
            .await
            .unwrap();
            if info.delivered.consumer_sequence >= 3
                && info.num_ack_pending == 0
                && completed.is_some()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("worker terminates poison items and completes valid job");

    assert!(
        !worker_task.is_finished(),
        "worker loop must remain alive after isolating poison messages"
    );
    assert_eq!(runs.load(Ordering::SeqCst), 1);
    let final_info = consumer.info().await.unwrap();
    assert_eq!(final_info.num_ack_pending, 0);
    assert_eq!(final_info.num_redelivered, 0);

    cancellation.cancel_for_shutdown();
    let _ = worker_task.await;
    nats.stop().unwrap();
}

#[tokio::test]
async fn idle_keyed_worker_emits_zero_stream_info_polls() {
    use crate::jobs::bindings::{JobKeyConcurrencyBinding, JobKeyStalePolicy};
    use crate::jobs::{JobsBinding, TrellisJobEventPublisher, TrellisJobMetaSource};
    use async_nats::jetstream::{consumer, stream};
    use futures_util::StreamExt;

    let source = tempfile::tempdir().unwrap();
    trellis_bootstrap::generate_nats_bootstrap(&trellis_bootstrap::NatsBootstrapOptions::new(
        source.path(),
    ))
    .unwrap();
    let state = tempfile::tempdir().unwrap();
    let mut nats = trellis_local_nats::LocalNats::builder()
        .binary(trellis_local_nats::NatsBinarySource::DownloadPinned)
        .cache_dir(
            std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../../target/trellis-test-cache"),
        )
        .source(source.path())
        .temporary_state()
        .ephemeral_ports()
        .output(trellis_local_nats::NatsOutput::Log {
            path: state.path().join("nats.log"),
            mirror: false,
        })
        .start()
        .unwrap();
    let client = async_nats::ConnectOptions::new()
        .credentials_file(source.path().join("creds/trellis-auth.creds"))
        .await
        .unwrap()
        .connect(nats.nats_url())
        .await
        .unwrap();
    let js = async_nats::jetstream::new(client.clone());
    js.create_stream(stream::Config {
        name: "JOBS".into(),
        subjects: vec!["jobs.>".into()],
        ..Default::default()
    })
    .await
    .unwrap();
    let _ = js
        .create_key_value(async_nats::jetstream::kv::Config {
            bucket: "JOBS_KEYS_documents".into(),
            ..Default::default()
        })
        .await
        .unwrap();

    let lifecycle = js.get_stream_no_info("JOBS").await.unwrap();
    let queue = JobsQueueBinding {
        queue_type: "keyed_idle".into(),
        publish_prefix: "jobs.keyed_idle".into(),
        updates_prefix: None,
        work_subject: "jobs.keyed_idle.*.created".into(),
        consumer_name: "keyed-idle-worker".into(),
        max_deliver: 5,
        backoff_ms: vec![100],
        ack_wait_ms: 1_000,
        default_deadline_ms: None,
        update: None,
        key_concurrency: Some(JobKeyConcurrencyBinding {
            key: vec!["/key".into()],
            max_active: 1,
            heartbeat_interval_ms: 30_000,
            heartbeat_ttl_ms: 30_000,
            stale_policy: JobKeyStalePolicy::FailStale,
        }),
        queue: None,
    };
    let key_coordinator = key_coordinator_for_queue(client.clone(), "documents", &queue)
        .await
        .unwrap();
    assert!(
        key_coordinator.is_some(),
        "keyed queue must resolve a cached key coordinator"
    );
    let manager = crate::jobs::manager::JobManager::new(
        TrellisJobEventPublisher::new(client.clone()),
        JobsBinding {
            service_name: "documents".into(),
            namespace: "documents".into(),
            queues: [("keyed_idle".into(), queue.clone())].into(),
        },
        TrellisJobMetaSource,
    );
    let consumer = lifecycle
        .create_consumer(consumer::pull::Config {
            durable_name: Some("keyed-idle-worker".into()),
            filter_subject: queue.work_subject.clone(),
            ack_policy: consumer::AckPolicy::Explicit,
            ack_wait: Duration::from_secs(1),
            max_deliver: 5,
            ..Default::default()
        })
        .await
        .unwrap();

    let cancellation = JobCancellationToken::new();
    let worker_task = tokio::spawn(run_prepared_queue_worker_loop(
        WorkerLoopResources {
            history_client: None,
            consumer,
            lifecycle_stream: js.get_stream_no_info("JOBS").await.unwrap(),
            queue,
            manager,
            cancellation: cancellation.clone(),
            cancellation_registry: Default::default(),
            key_coordinator,
            _lease: None,
            retire: None,
            stopping: None,
            single_receive: false,
        },
        |_active| async {
            Ok::<_, crate::jobs::manager::JobProcessError<String>>(serde_json::json!({"ok":true}))
        },
    ));

    // Let the worker settle into its steady-state idle fetch loop, then observe
    // `$JS.API.STREAM.INFO.>` for >2s (multiple 1s pull-fetch cycles).
    tokio::time::sleep(Duration::from_millis(250)).await;
    let observer = async_nats::ConnectOptions::new()
        .credentials_file(source.path().join("creds/trellis-auth.creds"))
        .await
        .unwrap()
        .connect(nats.nats_url())
        .await
        .unwrap();
    let mut sub = observer.subscribe("$JS.API.STREAM.INFO.>").await.unwrap();
    observer.flush().await.unwrap();

    let mut stream_info_polls = 0usize;
    let deadline = tokio::time::Instant::now() + Duration::from_millis(2_200);
    while let Ok(Some(_msg)) = tokio::time::timeout_at(deadline, sub.next()).await {
        stream_info_polls += 1;
    }
    assert_eq!(
        stream_info_polls, 0,
        "idle keyed worker must not poll $JS.API.STREAM.INFO"
    );

    cancellation.cancel_for_shutdown();
    let _ = worker_task.await;
    nats.stop().unwrap();
}
