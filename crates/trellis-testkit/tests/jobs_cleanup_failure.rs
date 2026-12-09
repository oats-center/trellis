//! Job attempt bounds and deadline-reconciliation cleanup settlement.
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use runtime_trellis::participants::runtime_trellis_provider::{Participant, Provider};
use runtime_trellis::types::Value;
use trellis_rs::jobs::{JobProcessError, JobState};
use trellis_testkit::TrellisTestRuntime;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_cleanup_ends_a_job_instead_of_redelivering_it_forever() {
    let mut runtime = TrellisTestRuntime::builder().start().await.unwrap();
    let identity = runtime
        .register_service::<Participant>("cleanup failure")
        .await
        .unwrap();
    let mut service = Participant::connect(identity.connect_options())
        .await
        .unwrap();
    let entries = Arc::new(AtomicUsize::new(0));
    let mut provider = Provider::new(&mut service);
    provider
        .register_work({
            let entries = Arc::clone(&entries);
            move |job| {
                let entries = Arc::clone(&entries);
                async move {
                    entries.fetch_add(1, Ordering::SeqCst);
                    job.cancellation_token().cancelled().await;
                    Err(JobProcessError::failed("cannot undo the partial run"))
                }
            }
        })
        .await
        .unwrap();
    let jobs = provider.jobs_client();
    let lifecycle = service.lifecycle();
    let run = tokio::spawn(service.run());
    assert!(lifecycle.ready().await, "the service must start serving");

    let job = jobs
        .create_work(Value {
            value: "fails".into(),
            extra: Default::default(),
        })
        .await
        .unwrap();
    let ended = tokio::time::timeout(Duration::from_secs(30), job.wait())
        .await
        .unwrap()
        .unwrap();

    assert_eq!(ended.state, JobState::Expired);
    assert!(
        ended
            .last_error
            .as_deref()
            .is_some_and(|error| error.contains("cannot undo the partial run")),
        "{:?}",
        ended.last_error
    );
    assert_eq!(entries.load(Ordering::SeqCst), 1);
    lifecycle.stop();
    run.await.unwrap().unwrap();
    runtime.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn retryable_handler_errors_stop_at_configured_attempts_and_enter_dead_letter_queue() {
    let mut runtime = TrellisTestRuntime::builder().start().await.unwrap();
    let identity = runtime
        .register_service::<Participant>("retry exhaustion")
        .await
        .unwrap();
    let mut service = Participant::connect(identity.connect_options())
        .await
        .unwrap();
    let entries = Arc::new(AtomicUsize::new(0));
    let mut provider = Provider::new(&mut service);
    provider
        .register_work({
            let entries = Arc::clone(&entries);
            move |_job| {
                let entries = Arc::clone(&entries);
                async move {
                    let try_no = entries.fetch_add(1, Ordering::SeqCst) + 1;
                    Err(JobProcessError::retryable(format!(
                        "storage is busy on try {try_no}"
                    )))
                }
            }
        })
        .await
        .unwrap();
    let jobs = provider.jobs_client();
    let lifecycle = service.lifecycle();
    let run = tokio::spawn(service.run());
    assert!(lifecycle.ready().await, "the service must start serving");

    let job = jobs
        .create_work(Value {
            value: "exhaust".into(),
            extra: Default::default(),
        })
        .await
        .unwrap();
    let ended = tokio::time::timeout(Duration::from_secs(30), job.wait())
        .await
        .unwrap()
        .unwrap();

    assert_eq!(ended.state, JobState::Dead);
    assert_eq!(ended.tries, 2);
    assert_eq!(
        ended.last_error.as_deref(),
        Some("storage is busy on try 2")
    );
    assert_eq!(entries.load(Ordering::SeqCst), 2);
    lifecycle.stop();
    run.await.unwrap().unwrap();
    runtime.shutdown().await.unwrap();
}
