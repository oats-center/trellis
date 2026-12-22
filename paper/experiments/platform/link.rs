//! Rust Live path for run-link.sh. All peers share a monotonic clock.
//! The parent owns the isolated traffic queues and reads the byte counters.
use anyhow::{ensure, Context, Result};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use futures_util::{stream, StreamExt};
use runtime_trellis::apis::runtime_trellis_runtime_v1::rpc::GenerateOutput;
use runtime_trellis::{
    apis::runtime_trellis_runtime_v1::lives::WatchInput,
    apps::runtime_trellis_transfer_caller::{Client, Request},
    participants::runtime_trellis_provider::{Participant, Provider},
    types::Value,
};
use sha2::{Digest as _, Sha256};
use std::{
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::{
    io::AsyncBufReadExt,
    time::{sleep_until, timeout},
};
use trellis_rs::service::{generate_transfer_id, FileTransferInfo, ServerError};
use trellis_testkit::TrellisTestRuntime;

#[tokio::main(worker_threads = 5)]
async fn main() -> Result<()> {
    let mut runtime = TrellisTestRuntime::builder().start().await?;
    let result = async {
        println!(
            "PORT {} {}",
            runtime
                .nats_url()
                .rsplit_once(':')
                .context("broker port")?
                .1,
            runtime.workdir().display()
        );
        let mut input = tokio::io::BufReader::new(tokio::io::stdin()).lines();
        let endpoint = input.next_line().await?.context("missing endpoint")?;
        let reconnect = endpoint != "ready";
        if reconnect {
            // Advertise the cuttable proxy only to SDKs. The server's own
            // broker connection stays up throughout the experiment.
            let path = runtime.workdir().join("config/config.toml");
            let config = std::fs::read_to_string(&path)?;
            let native = format!(r#"nats_servers = ["{}"]"#, runtime.nats_url());
            ensure!(config.contains(&native));
            std::fs::write(
                path,
                config.replace(&native, &format!(r#"nats_servers = ["{endpoint}"]"#)),
            )?;
            runtime.restart().await?;
        }
        let identity = runtime.register_service::<Participant>("sensor").await?;
        let mut service = Participant::connect(identity.connect_options()).await?;
        let mut provider = Provider::new(&mut service);
        let sent = Arc::new(Mutex::new(Vec::with_capacity(120)));
        let stamps = sent.clone();
        let epoch = Instant::now();
        let generation = std::sync::atomic::AtomicU32::new(1);
        let download = std::env::args().nth(1).as_deref() == Some("rust-download");
        let payload = if download {
            (0..4 * 1024 * 1024)
                .map(|i| (i % 251) as u8)
                .collect::<Vec<_>>()
        } else {
            Vec::new()
        };
        if download {
            let source = payload.clone();
            let expected = format!(
                "SHA-256={}",
                URL_SAFE_NO_PAD.encode(Sha256::digest(&source))
            );
            provider
                .runtime_trellis_runtime_v1()
                .register_generate(move |context, input| {
                    let digest = expected.clone();
                    let bytes = source.clone();
                    async move {
                        let size = bytes.len();
                        let now = time::OffsetDateTime::now_utc();
                        let format = &time::format_description::well_known::Rfc3339;
                        let plan = context.plan_stream_download_transfer(
                            &generate_transfer_id()
                                .map_err(|error| ServerError::Internal(error.to_string()))?,
                            &(now + time::Duration::minutes(2))
                                .format(format)
                                .expect("timestamp"),
                            FileTransferInfo {
                                key: "generated".into(),
                                size: size as u64,
                                updated_at: now.format(format).expect("timestamp"),
                                digest,
                                content_type: Some("application/octet-stream".into()),
                                metadata: Default::default(),
                            },
                        )?;
                        let grant = plan.grant.clone();
                        context
                            .handle()
                            .spawn_stream_download_endpoint(plan, std::io::Cursor::new(bytes))
                            .await?;
                        Ok(GenerateOutput {
                            response: input,
                            transfer: Some(grant.into()),
                        })
                    }
                });
        } else {
            provider
                .runtime_trellis_runtime_v1()
                .register_watch(move |_, _| {
                    let start = Instant::now();
                    let sequence = if reconnect {
                        generation.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
                    } else {
                        0
                    };
                    let times = stamps.clone();
                    stream::iter(0..if reconnect { 1u32 } else { 120 }).then(move |i| {
                        let times = times.clone();
                        async move {
                            if i > 0 {
                                sleep_until((start + Duration::from_millis(50) * i).into()).await;
                            }
                            let value = format!("{:x<128}", i + sequence);
                            times
                                .lock()
                                .unwrap()
                                .push(epoch.elapsed().as_secs_f64() * 1000.);
                            Ok(Value {
                                value,
                                extra: Default::default(),
                            })
                        }
                    })
                });
        }
        let lifecycle = service.lifecycle();
        let task = tokio::spawn(async move { service.run().await });
        ensure!(timeout(Duration::from_secs(30), lifecycle.ready()).await?);
        if std::env::args().nth(1).as_deref() == Some("rust-fleet") {
            let count = std::env::args()
                .nth(2)
                .context("viewer count")?
                .parse::<u32>()?;
            ensure!(reconnect && (1..=64).contains(&count));
            let mut viewers = Vec::new();
            for i in 0..count {
                // All sign-ins come from one address. Pace enrollment across
                // OAuth budget windows before the warm Watch and timed cut.
                if i > 0 && i % 12 == 0 {
                    tokio::time::sleep(Duration::from_secs(60)).await;
                }
                let observer = runtime
                    .register_client::<Request>(&format!("viewer-{i}"))
                    .await?;
                let base =
                    trellis_rs::generated::Client::connect_user(observer.connect_options()).await?;
                viewers.push(Client::from_generated(base));
            }
            for phase in 0..=1 {
                if phase == 1 {
                    println!("CUT");
                    ensure!(input.next_line().await?.as_deref() == Some("restore"));
                }
                // The provider numbers openings in arrival order. Verify the
                // whole set, since any viewer can be first after the cut.
                let mut values = futures_util::future::try_join_all(
                    viewers.iter().enumerate().map(|(id, viewer)| async move {
                        let mut watch = viewer
                            .runtime_trellis_runtime_v1()
                            .watch(&WatchInput {
                                extra: Default::default(),
                            })
                            .await?;
                        let item = watch.next().await.context("early end")??;
                        if phase == 1 {
                            println!("FRESH {id}");
                        }
                        ensure!(watch.next().await.is_none(), "unexpected second reading");
                        Ok::<_, anyhow::Error>(item.value)
                    }),
                )
                .await?;
                let mut expected: Vec<_> = (1..=count)
                    .map(|i| format!("{:x<128}", phase * count + i))
                    .collect();
                values.sort_unstable();
                expected.sort_unstable();
                ensure!(values == expected, "missing, duplicate or stale reading");
            }
            lifecycle.stop();
            timeout(Duration::from_secs(30), task).await???;
            return Ok(());
        }
        let observer = runtime.register_client::<Request>("viewer").await?;
        let base = trellis_rs::generated::Client::connect_user(observer.connect_options()).await?;
        let client = Client::from_generated(base.clone());
        let api = client.runtime_trellis_runtime_v1();
        for phase in 0..=u32::from(reconnect) {
            if phase == 1 {
                println!("CUT");
                ensure!(input.next_line().await?.as_deref() == Some("restore"));
            }
            if download {
                let start = Instant::now();
                let response = api
                    .generate(&Value {
                        value: phase.to_string(),
                        extra: Default::default(),
                    })
                    .await?;
                let grant = trellis_rs::client::download_transfer_grant_from_value(
                    serde_json::to_value(response.transfer.context("missing grant")?)?,
                )?;
                let grant_ms = start.elapsed().as_secs_f64() * 1000.;
                let received = base.download_transfer(&grant).await?;
                ensure!(received == payload);
                let total = start.elapsed().as_secs_f64() * 1000.;
                println!(
                    "DOWNLOAD {} {grant_ms} {} {total}",
                    received.len(),
                    total - grant_ms
                );
                continue;
            }
            let mut watch = api
                .watch(&WatchInput {
                    extra: Default::default(),
                })
                .await?;
            for i in 0..if reconnect { 1 } else { 120 } {
                let item = watch.next().await.context("early end")??;
                let received = epoch.elapsed().as_secs_f64() * 1000.;
                if reconnect {
                    ensure!(item.value == format!("{:x<128}", phase + 1));
                    if phase == 1 {
                        println!("FRESH");
                    }
                    continue;
                }
                ensure!(item.value == format!("{i:x<128}"));
                let start = sent.lock().unwrap()[i];
                println!("SAMPLE {i} {start} {received}");
            }
            ensure!(watch.next().await.is_none());
        }
        lifecycle.stop();
        timeout(Duration::from_secs(30), task).await???;
        Ok::<_, anyhow::Error>(())
    }
    .await;
    let shutdown = runtime.shutdown().await;
    result?;
    shutdown?;
    Ok(())
}
