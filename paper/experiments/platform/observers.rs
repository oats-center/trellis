//! Ordered Live, signed Event and Core NATS publishers for the observer experiment.
use anyhow::{ensure, Context, Result};
use ed25519_dalek::{Signature, Signer, SigningKey, VerifyingKey};
use futures_util::{stream, StreamExt};
use nix::{
    sys::resource::{getrusage, UsageWho},
    sys::time::TimeValLike,
};
use runtime_trellis::{
    apis::runtime_trellis_events_v1::Client as Events,
    apis::runtime_trellis_positions_v1::Client as Positions,
    participants::runtime_trellis_echo_provider::{Participant, Provider},
    participants::runtime_trellis_event_client::Participant as Publisher,
    participants::runtime_trellis_position_display::Participant as Reader,
    participants::runtime_trellis_position_source::Participant as Broadcaster,
    types::{Sample, Value},
};
use rustix::time::{clock_gettime, ClockId};
use std::{
    alloc::{GlobalAlloc, Layout, System},
    sync::atomic::{AtomicU64, Ordering},
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    sync::broadcast,
    time::{sleep_until, timeout, Instant},
};
use trellis_rs::{auth::discover_service_oauth, service::ServiceConnectOptions};

struct Meter;
static REQUESTED: AtomicU64 = AtomicU64::new(0);
#[global_allocator]
static ALLOCATOR: Meter = Meter;
// SAFETY: forward the original pointers and layouts unchanged to System.
// Counting requested bytes does not allocate.
unsafe impl GlobalAlloc for Meter {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        REQUESTED.fetch_add(layout.size() as u64, Ordering::Relaxed);
        unsafe { System.alloc(layout) }
    }
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        REQUESTED.fetch_add(layout.size() as u64, Ordering::Relaxed);
        unsafe { System.alloc_zeroed(layout) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        REQUESTED.fetch_add(size as u64, Ordering::Relaxed);
        unsafe { System.realloc(ptr, layout, size) }
    }
}

// Match the Node observer's handoff boundary and monotonic publisher clock.
// Each process owns one connection and subscription, including in the control.
async fn measure_reader(
    commands: &mut tokio::io::Lines<BufReader<tokio::io::Stdin>>,
    mut readings: impl futures_util::Stream<Item = Result<Sample>> + Unpin,
) -> Result<()> {
    println!("ready");
    while let Some(line) = commands.next_line().await? {
        let (op, count): (String, Option<usize>) = serde_json::from_str(&line)?;
        if op == "stats" {
            let usage = getrusage(UsageWho::RUSAGE_SELF)?;
            println!(
                "[{},{}]",
                usage.user_time().num_microseconds() + usage.system_time().num_microseconds(),
                REQUESTED.load(Ordering::Relaxed)
            );
            continue;
        }
        ensure!(op == "read");
        let count = count.context("expected publication count")?;
        let mut ages = Vec::with_capacity(count);
        println!("reading");
        timeout(Duration::from_secs(30), async {
            for i in 0..count {
                let sample = readings.next().await.context("reader closed")??;
                let now = Duration::try_from(clock_gettime(ClockId::Monotonic))?.as_nanos();
                let due = sample.value[..20].parse::<u128>()?;
                ensure!(
                    sample.site == "a" && sample.value[20..] == format!("{i:06}{}", "x".repeat(91))
                );
                ages.push(now.checked_sub(due).context("early handoff")? as f64 / 1e6);
            }
            Ok::<_, anyhow::Error>(())
        })
        .await
        .with_context(|| format!("received {} of {count} publications", ages.len()))??;
        println!("{}", serde_json::to_string(&ages)?);
    }
    Ok(())
}

#[tokio::main(worker_threads = 5)]
async fn main() -> Result<()> {
    let mut commands = BufReader::new(tokio::io::stdin()).lines();
    let seed = commands.next_line().await?.context("seed")?;
    let mode = std::env::args().nth(1).unwrap_or_default();
    let (source, _) = broadcast::channel::<Value>(256);
    let mut sequence = 0u64;
    let mut control = None;
    let mut event_client = None;
    let mut broadcaster = None;
    let mut runtime = None;
    if mode == "core" || mode == "core-reader" {
        let (url, creds, subject, key): (String, String, String, [u8; 32]) =
            serde_json::from_str(&seed)?;
        let nc = async_nats::ConnectOptions::with_credentials(&creds)?
            .add_root_certificates(std::env::var("NODE_EXTRA_CA_CERTS")?.into())
            .connect(url)
            .await?;
        if mode == "core-reader" {
            let verifier = VerifyingKey::from_bytes(&key)?;
            let messages = nc.subscribe(subject.clone()).await?;
            nc.flush().await?;
            let mut last = None;
            let readings = messages.map(move |msg| {
                let frame = &msg.payload;
                ensure!(msg.subject.as_str() == subject && frame.len() == 212);
                let (data, proof) = frame.split_at(frame.len() - 64);
                verifier.verify_strict(
                    &[subject.as_bytes(), data].concat(),
                    &Signature::from_slice(proof)?,
                )?;
                let seq = u64::from_be_bytes(data[..8].try_into()?);
                if let Some(previous) = last {
                    ensure!(seq == previous + 1);
                }
                last = Some(seq);
                Ok(serde_json::from_slice(&data[8..])?)
            });
            return measure_reader(&mut commands, readings).await;
        }
        control = Some((nc, subject, SigningKey::from_bytes(&key)));
    } else {
        let origin = std::env::var("ORIGIN")?;
        let server = discover_service_oauth(
            &origin,
            &[std::env::var("NODE_EXTRA_CA_CERTS")?.into()],
            &seed,
        )
        .await?;
        let options = ServiceConnectOptions::new(server.nats_servers, server.trust, &seed);
        if mode == "reader" || mode == "broadcast-reader" {
            let service = Reader::connect(options).await?;
            let client = Positions::from_generated(service.generated_client());
            let lifecycle = service.lifecycle();
            let task = tokio::spawn(service.run());
            ensure!(timeout(Duration::from_secs(30), lifecycle.ready()).await?);
            let mut stream = client.subscribe_position().await?;
            if mode == "broadcast-reader" {
                measure_reader(
                    &mut commands,
                    stream.map(|result| result.map_err(Into::into)),
                )
                .await?;
            } else {
                println!("ready");
                loop {
                    tokio::select! {
                        _ = commands.next_line() => break,
                        reading = stream.next() => {
                            let reading = reading.context("subscription ended")??;
                            ensure!(reading.site == "a");
                            println!("{}", reading.value);
                        }
                    }
                }
            }
            lifecycle.stop();
            timeout(Duration::from_secs(30), task).await???;
            return Ok(());
        }
        let (publisher, lifecycle, task) = if mode == "broadcast" {
            let service = Broadcaster::connect(options).await?;
            broadcaster = Some(Positions::from_generated(service.generated_client()));
            let lifecycle = service.lifecycle();
            (
                None,
                lifecycle,
                tokio::spawn(async move { service.run().await }),
            )
        } else if mode == "events" {
            let service = Publisher::connect(options).await?;
            let publisher = Events::from_generated(service.generated_client());
            let lifecycle = service.lifecycle();
            (
                Some(publisher),
                lifecycle,
                tokio::spawn(async move { service.run().await }),
            )
        } else {
            let mut service = Participant::connect(options).await?;
            let events = source.clone();
            Provider::new(&mut service)
                .runtime_trellis_runtime_v1()
                .register_watch(move |_, _| {
                    let reader = events.subscribe();
                    stream::unfold((reader, true), |(mut reader, first)| async move {
                        let value = if first {
                            Value {
                                value: "ready".into(),
                                extra: Default::default(),
                            }
                        } else {
                            match reader.recv().await {
                                Ok(value) => value,
                                Err(broadcast::error::RecvError::Closed) => return None,
                                Err(err) => panic!("source overflow: {err}"),
                            }
                        };
                        Some((Ok(value), (reader, false)))
                    })
                });
            let lifecycle = service.lifecycle();
            (
                None,
                lifecycle,
                tokio::spawn(async move { service.run().await }),
            )
        };
        ensure!(timeout(Duration::from_secs(30), lifecycle.ready()).await?);

        event_client = publisher;
        runtime = Some((lifecycle, task));
    }
    println!("ready");
    while let Some(line) = commands.next_line().await? {
        let [count, period]: [u32; 2] = serde_json::from_str(&line)?;
        if count == 0 {
            let usage = getrusage(UsageWho::RUSAGE_SELF)?;
            println!(
                "[{},{},{}]",
                usage.user_time().num_microseconds() + usage.system_time().num_microseconds(),
                REQUESTED.load(Ordering::Relaxed),
                source.receiver_count()
            );
            continue;
        }
        let start = Instant::now();
        let origin = Duration::try_from(clock_gettime(ClockId::Monotonic))?.as_nanos();
        for i in 0..count {
            let offset = Duration::from_millis(u64::from(i * period));
            if !offset.is_zero() {
                sleep_until(start + offset).await;
            }
            let value = format!(
                "{:020}{i:06}{}",
                origin + offset.as_nanos(),
                "x".repeat(if mode == "live" || mode.is_empty() {
                    102
                } else {
                    91
                })
            );
            if let Some((nc, subject, key)) = &control {
                // Transport control only. The harness pins a fresh key and subject per run.
                sequence += 1;
                let mut input = subject.as_bytes().to_vec();
                input.extend_from_slice(&sequence.to_be_bytes());
                serde_json::to_writer(
                    &mut input,
                    &Sample {
                        site: "a".into(),
                        value,
                        extra: Default::default(),
                    },
                )?;
                let signature = key.sign(&input);
                input.extend_from_slice(&signature.to_bytes());
                nc.publish(subject.clone(), input.split_off(subject.len()).into())
                    .await?;
            } else if let Some(publisher) = &broadcaster {
                publisher
                    .publish_position(&Sample {
                        site: "a".into(),
                        value,
                        extra: Default::default(),
                    })
                    .await?;
            } else if let Some(publisher) = &event_client {
                publisher
                    .publish_alpha(&Sample {
                        site: "a".into(),
                        value,
                        extra: Default::default(),
                    })
                    .await?;
            } else {
                source.send(Value {
                    value,
                    extra: Default::default(),
                })?;
            }
        }
    }
    drop(source);
    if let Some((lifecycle, task)) = runtime {
        lifecycle.stop();
        timeout(Duration::from_secs(30), task).await???;
    }
    Ok(())
}
