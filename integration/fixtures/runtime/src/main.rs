use futures_util::StreamExt;
use runtime_trellis::participants::runtime_trellis_operation_provider::types::KeyedValue;
use runtime_trellis::participants::runtime_trellis_operation_provider::{Participant, Provider};
use runtime_trellis::types::{Update, UpdateDetail, Value};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};
use std::time::Duration;
use tokio::sync::Notify;
use tracing_subscriber::prelude::*;
use trellis_rs::jobs::JobProcessError;
use trellis_rs::telemetry::{init_from_env, TelemetryIdentity, TelemetryRole};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    if std::env::args().nth(1).as_deref() == Some("builtin-evidence") {
        use trellis_rs::generated::ParticipantDescriptor;
        use trellis_runtime_apis::participants;
        let (participant_id, package_evidence) = match std::env::args().nth(2).as_deref() {
            Some("health") => (
                participants::trellis_health_runtime::Participant::ID,
                participants::trellis_health_runtime::Participant::package_evidence(),
            ),
            Some("jobs") => (
                participants::trellis_jobs_runtime::Participant::ID,
                participants::trellis_jobs_runtime::Participant::package_evidence(),
            ),
            Some("events") => (
                participants::trellis_events_runtime::Participant::ID,
                participants::trellis_events_runtime::Participant::package_evidence(),
            ),
            _ => return Err("unknown built-in role".into()),
        };
        println!(
            "{}",
            serde_json::to_string(&serde_json::json!({
                "participantId":participant_id,
                "packageEvidence":package_evidence
            }))?
        );
        return Ok(());
    }
    let telemetry = init_from_env(TelemetryIdentity::new(
        "runtime-rust-provider",
        TelemetryRole::Service,
        env!("CARGO_PKG_VERSION"),
    ));
    tracing_subscriber::registry()
        .with(
            telemetry
                .tracer()
                .map(|tracer| tracing_opentelemetry::layer().with_tracer(tracer)),
        )
        .with(
            tracing_subscriber::fmt::layer()
                .with_filter(tracing_subscriber::EnvFilter::from_default_env()),
        )
        .init();
    let url = std::env::var("TRELLIS_URL")?;
    let identity = std::env::var("TRELLIS_IDENTITY_SEED")?;
    let mut service =
        Participant::connect(trellis_runtime_acceptance::service_options(&url, &identity).await?)
            .await?;
    let mut provider = Provider::new(&mut service);
    let echo_jobs = provider.jobs_client();
    provider
        .runtime_trellis_runtime_v1()
        .register_echo(move |_, input| {
            let jobs = echo_jobs.clone();
            async move {
                if input.value == "fail" {
                    return Err(trellis_rs::service::ServerError::Internal(
                        "echo failed: the fixture's store is unreachable".to_owned(),
                    ));
                }
                if input.value == "panic" {
                    panic!("fixture echo panic");
                }
                // A keyed job its worker fails, or panics in; the caller gets
                // the job's ID.
                if input.value == "job" || input.value == "panic-job" {
                    let (key, value) = if input.value == "job" {
                        ("failing", "fail")
                    } else {
                        ("panicking", "panic")
                    };
                    let job = jobs
                        .create_keyed_work(KeyedValue {
                            key: key.to_owned(),
                            value: value.to_owned(),
                            extra: Default::default(),
                        })
                        .await
                        .map_err(|error| {
                            trellis_rs::service::ServerError::Internal(error.to_string())
                        })?;
                    return Ok(Value {
                        value: job.identity().id.clone(),
                        extra: Default::default(),
                    });
                }
                Ok(Value {
                    value: format!("Rust received {}", input.value),
                    extra: Default::default(),
                })
            }
        });
    let release_first = Arc::new(Notify::new());
    let first_runs = Arc::new(AtomicUsize::new(0));
    let second_runs = Arc::new(AtomicUsize::new(0));
    let retry_runs = Arc::new(AtomicUsize::new(0));
    provider
        .register_keyed_work_with_concurrency(2, {
            let release_first = Arc::clone(&release_first);
            let first_runs = Arc::clone(&first_runs);
            let second_runs = Arc::clone(&second_runs);
            let retry_runs = Arc::clone(&retry_runs);
            move |job| {
                let release_first = Arc::clone(&release_first);
                let first_runs = Arc::clone(&first_runs);
                let second_runs = Arc::clone(&second_runs);
                let retry_runs = Arc::clone(&retry_runs);
                async move {
                    match job.payload().value.as_str() {
                        "first" => {
                            first_runs.fetch_add(1, Ordering::SeqCst);
                            release_first.notified().await;
                        }
                        "second" => {
                            second_runs.fetch_add(1, Ordering::SeqCst);
                        }
                        "retry" if retry_runs.fetch_add(1, Ordering::SeqCst) == 0 => {
                            return Err(JobProcessError::retryable("expected retry".to_owned()));
                        }
                        "retry" => {}
                        "panic" => panic!("fixture job panic"),
                        value => {
                            return Err(JobProcessError::failed(format!("unexpected {value}")))
                        }
                    }
                    Ok(job.payload().clone())
                }
            }
        })
        .await?;
    let samples = |_, _| {
        futures_util::stream::iter((0..256).map(|i| {
            Ok(Value {
                value: i.to_string(),
                extra: Default::default(),
            })
        }))
        .chain(futures_util::stream::poll_fn(|_| {
            println!("survey samples exhausted");
            std::task::Poll::Ready(None)
        }))
    };
    provider
        .runtime_trellis_runtime_v1()
        .register_fleet(move |input, ctx| {
            let positions = samples(input, ctx).enumerate().map(|(i, event)| {
                event.map(|item| runtime_trellis::types::Position {
                    vehicle: if i == 40 {
                        "parked"
                    } else if i % 2 == 0 {
                        "west"
                    } else {
                        "east"
                    }
                    .to_owned(),
                    value: item.value,
                    extra: Default::default(),
                })
            });
            trellis_rs::latest_by(positions, std::num::NonZeroUsize::new(3).unwrap(), |p| {
                p.vehicle.clone()
            })
        });
    provider
        .runtime_trellis_runtime_v1()
        .register_latest(samples);
    provider
        .runtime_trellis_runtime_v1()
        .register_preview(samples);
    if std::env::var_os("TRELLIS_FEED_EMPTY").is_some() {
        provider
            .runtime_trellis_runtime_v1()
            .register_watch(|_, _| futures_util::stream::empty());
    } else {
        provider
            .runtime_trellis_runtime_v1()
            .register_watch(|_, _| {
                futures_util::stream::unfold(0_u64, |frame| async move {
                    tokio::time::sleep(std::time::Duration::from_millis(25)).await;
                    Some((
                        Ok(Value {
                            value: format!("rust-feed-{frame}"),
                            extra: Default::default(),
                        }),
                        frame + 1,
                    ))
                })
            });
    }
    provider
        .runtime_trellis_runtime_v1()
        .register_work(|context, input, op| async move {
            if input.value == "failure" {
                return Err(trellis_rs::service::ServerError::Internal(
                    "domain failure".to_owned(),
                ));
            }
            if input.value == "panic" {
                panic!("fixture work panic");
            }
            if !context.resuming {
                op.progress(Update {
                    value: "persisted".to_owned(),
                    nested: UpdateDetail {
                        count: runtime_trellis::Int64(9_007_199_254_740_993),
                        payload: vec![1, 2, 3].into(),
                        extra: Default::default(),
                    },
                    extra: Default::default(),
                })
                .await?;
            } else if context
                .operation_progress
                .as_ref()
                .and_then(|value| value.get("value"))
                .and_then(|value| value.as_str())
                != Some("persisted")
            {
                return Err(trellis_rs::service::ServerError::Internal(
                    "missing resumed progress".to_owned(),
                ));
            }
            if context.resuming {
                op.complete(Value {
                    value: "resumed".to_owned(),
                    extra: Default::default(),
                })
                .await?;
                return Ok(());
            }
            let mut signals = op.signals().await?;
            // Cancellation closes the signal stream. Return successfully so
            // the executor can finish the durable cancellation.
            let Some(signal) = signals.next().await.transpose()? else {
                return Ok(());
            };
            if input.value == "reconnect-live" {
                op.emit_update(Update {
                    value: "transient".to_owned(),
                    nested: UpdateDetail {
                        count: runtime_trellis::Int64(9_007_199_254_740_993),
                        payload: vec![4, 5, 6].into(),
                        extra: Default::default(),
                    },
                    extra: Default::default(),
                })
                .await?;
                op.acknowledge_signal(signal.signal_sequence).await?;
                let _ = signals.next().await.transpose()?;
                return Ok(());
            }
            op.acknowledge_signal(signal.signal_sequence).await?;
            op.complete(Value {
                value: if context.resuming {
                    "resumed"
                } else {
                    "completed"
                }
                .to_owned(),
                extra: Default::default(),
            })
            .await?;
            Ok(())
        });
    provider
        .runtime_trellis_runtime_v1()
        .register_upload(|context, input, op| async move {
            if !context.resuming {
                let mut signals = op.signals().await?;
                let signal = signals.next().await.transpose()?.ok_or_else(|| {
                    trellis_rs::service::ServerError::Internal("signal stream ended".to_owned())
                })?;
                op.acknowledge_signal(signal.signal_sequence).await?;
            }
            let upload = op.upload().await?.ok_or_else(|| {
                trellis_rs::service::ServerError::Internal("committed upload missing".to_owned())
            })?;
            let mut reader = op.open_staged_upload().await?.ok_or_else(|| {
                trellis_rs::service::ServerError::Internal("staged upload missing".to_owned())
            })?;
            let mut chunk = [0u8; 8192];
            let mut received = 0;
            loop {
                let count = tokio::io::AsyncReadExt::read(&mut reader, &mut chunk)
                    .await
                    .map_err(|error| {
                        trellis_rs::service::ServerError::Internal(error.to_string())
                    })?;
                if count == 0 {
                    break;
                }
                if chunk[..count]
                    .iter()
                    .enumerate()
                    .any(|(index, byte)| *byte != ((received + index) % 251) as u8)
                {
                    return Err(trellis_rs::service::ServerError::Internal(
                        "staged upload bytes do not match caller input".to_owned(),
                    ));
                }
                received += count;
            }
            if received as u64 != upload.size {
                return Err(trellis_rs::service::ServerError::Internal(
                    "staged upload bytes do not match caller input".to_owned(),
                ));
            }
            op.complete(Value {
                value: format!("{}:{}:{}", input.value, upload.size, context.resuming),
                extra: Default::default(),
            })
            .await?;
            Ok(())
        });
    // With TRELLIS_KEYED_JOB_CHECKS set, the provider checks its keyed jobs
    // once it serves, since workers take no job before then. It prints
    // `keyed job checks complete` and stops when they pass, and exits with an
    // error when one fails.
    let jobs = provider.jobs_client();
    let lifecycle = service.lifecycle();
    let keyed_checks = std::env::var_os("TRELLIS_KEYED_JOB_CHECKS").map(|_| {
        tokio::spawn(async move {
            if !lifecycle.ready().await {
                return Err("the service stopped before it served".into());
            }
            let first = jobs
                .create_keyed_work(KeyedValue {
                    key: "shared".to_owned(),
                    value: "first".to_owned(),
                    extra: Default::default(),
                })
                .await?;
            loop {
                if first.get().await?.state == trellis_rs::jobs::JobState::Active {
                    break;
                }
                tokio::task::yield_now().await;
            }
            let second = jobs
                .create_keyed_work(KeyedValue {
                    key: "shared".to_owned(),
                    value: "second".to_owned(),
                    extra: Default::default(),
                })
                .await?;
            assert!(tokio::time::timeout(Duration::from_secs(26), second.wait())
                .await
                .is_err());
            let blocked = second.get().await?;
            assert_eq!(blocked.state, trellis_rs::jobs::JobState::Pending);
            assert_eq!(blocked.tries, 0);
            assert_eq!(second_runs.load(Ordering::SeqCst), 0);
            release_first.notify_one();
            first.wait().await?;
            second.wait().await?;
            assert_eq!(first_runs.load(Ordering::SeqCst), 1);
            assert_eq!(second_runs.load(Ordering::SeqCst), 1);

            let retry = jobs
                .create_keyed_work(KeyedValue {
                    key: "retry".to_owned(),
                    value: "retry".to_owned(),
                    extra: Default::default(),
                })
                .await?;
            retry.wait().await?;
            assert_eq!(retry_runs.load(Ordering::SeqCst), 2);
            println!("keyed job checks complete");
            lifecycle.stop();
            Ok::<_, Box<dyn std::error::Error + Send + Sync>>(())
        })
    });
    if let Some(keyed_checks) = keyed_checks {
        tokio::spawn(async move {
            match keyed_checks.await {
                Ok(Ok(())) => {}
                Ok(Err(error)) => {
                    eprintln!("keyed job checks failed: {error}");
                    std::process::exit(1);
                }
                Err(error) => {
                    eprintln!("keyed job checks failed: {error}");
                    std::process::exit(1);
                }
            }
        });
    }
    service.run().await?;
    telemetry.shutdown().await;
    Ok(())
}
