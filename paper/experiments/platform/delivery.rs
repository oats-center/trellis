//! Compare provider delivery policies with a common schedule and reader.
use anyhow::{ensure, Context, Result};
use futures_util::{stream, StreamExt, TryStreamExt};
use runtime_trellis::{
    apis::runtime_trellis_runtime_v1::lives::WatchInput,
    apps::runtime_trellis_transfer_caller::{Client, Request},
    participants::runtime_trellis_provider::{Participant, Provider},
    types::{Position, Value},
};
use std::{
    fmt::Write,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::time::{sleep_until, timeout};
use trellis_testkit::{TestNatsUser, TrellisTestRuntime};

#[tokio::main(worker_threads = 5)]
async fn main() -> Result<()> {
    let run: usize = std::env::args().nth(1).context("run")?.parse()?;
    let profile = std::env::args().nth(3).unwrap_or_default();
    let scale = !profile.is_empty();
    let coalesce = profile != "ordered-scale";
    let capacity = std::num::NonZeroUsize::new(if scale { 5000 } else { 8 }).unwrap();
    let (digits, width) = if scale { (5, 4) } else { (4, 2) };
    let mut runtime = TrellisTestRuntime::builder().start().await?;
    let result = async {
        let identity = runtime.register_service::<Participant>("sensor").await?;
        let mut service = Participant::connect(identity.connect_options()).await?;
        let mut provider = Provider::new(&mut service);
        let mut api = provider.runtime_trellis_runtime_v1();
        let plan = Arc::new(Mutex::new(None::<(Vec<String>, Duration)>));
        let times = Arc::new(Mutex::new(Vec::new()));
        let source = {
            let plan = plan.clone();
            let times = times.clone();
            move |_, _| {
                let (values, period) = plan.lock().unwrap().take().unwrap();
                let stamps = times.clone();
                let start = Instant::now();
                stream::iter(values.into_iter().enumerate()).then(move |(i, value)| {
                    let stamps = stamps.clone();
                    async move {
                        let due = start + period * i as u32;
                        if due > Instant::now() {
                            sleep_until(due.into()).await;
                        }
                        stamps.lock().unwrap().push((due, Instant::now()));
                        Ok(Value {
                            value,
                            extra: Default::default(),
                        })
                    }
                })
            }
        };
        api.register_watch(source.clone());
        api.register_latest(source.clone());
        api.register_preview(source.clone());
        api.register_fleet(move |input, ctx| {
            let positions = source(input, ctx).map_ok(move |sample| Position {
                vehicle: sample.value[digits..digits + width].to_owned(),
                value: sample.value,
                extra: Default::default(),
            });
            if coalesce {
                trellis_rs::latest_by(positions, capacity, |p| p.vehicle.clone()).left_stream()
            } else {
                positions.right_stream()
            }
        });
        let lifecycle = service.lifecycle();
        let task = tokio::spawn(async move { service.run().await });
        ensure!(timeout(Duration::from_secs(30), lifecycle.ready()).await?);
        let observer = runtime.register_client::<Request>("viewer").await?;
        let client = Client::from_generated(
            trellis_rs::generated::Client::connect_user(observer.connect_options()).await?,
        );
        let creds = runtime.nats_creds(TestNatsUser::Trellis).await?;
        let monitor = async_nats::ConnectOptions::with_credentials(&creds)?
            .add_root_certificates(runtime.trust_roots()[0].clone())
            .connect(runtime.nats_url())
            .await?;
        ensure!(std::process::Command::new("bash")
            .args(["paper/experiments/platform/run-window.sh", "start"])
            .status()?
            .success());
        let mut csv = String::new();
        let paths: &[&str] = if scale {
            if coalesce { &["keyed"] } else { &["ordered"] }
        } else {
            &["ordered", "latest", "best_effort", "keyed"]
        };
        // Name, vehicles, readings, aggregate Hz (zero for bursts), reader delay in ms.
        let mut cases: Vec<(&str, usize, usize, u32, u64)> = if scale {
            serde_json::from_str(include_str!("fleet-scale.json"))?
        } else {
            vec![
                ("warm", 8, 128, 0, 0),
                ("burst", 8, 1024, 0, 0),
                ("slow", 8, 200, 200, 12),
                ("paced", 8, 60, 20, 0),
            ]
        };
        if scale {
            let n = cases.len() - 1;
            cases[1..].rotate_left(((run - 1) * 3) % n);
        }
        for (case, fleet, count, hz, read) in cases {
            let period = if hz == 0 {
                Duration::ZERO
            } else {
                Duration::from_secs_f64(1.0 / hz as f64)
            };
            let vehicle = |i: usize| match case {
                // The same five fixes per key in two different orders.
                "rounds" => i % fleet,
                "grouped" => i / (count / fleet),
                // Park key zero after its first fix in the scaled paced cases.
                _ if scale && i > 0 => 1 + (i - 1) % (fleet - 1),
                _ if !scale && i > 40 => 1 + i % 7,
                _ => i % fleet,
            };
            for offset in 0..paths.len() {
                let mode = paths[(run - 1 + offset) % paths.len()];
                let keyed = mode == "keyed";
                // Keep the encoded size constant, including the vehicle field.
                let field = if keyed || scale { 13 + width } else { 0 };
                let padding = "x".repeat(128 - field - digits - width);
                let values: Vec<_> = (0..count)
                    .map(|i| format!("{i:0digits$}{:0width$}{padding}", vehicle(i)))
                    .collect();
                *plan.lock().unwrap() = Some((values.clone(), period));
                let api = client.runtime_trellis_runtime_v1();
                let input = WatchInput {
                    extra: Default::default(),
                };
                let mut traffic = monitor.subscribe("live.v1.>").await?;
                monitor.flush().await?;
                let watch = if keyed || scale {
                    let stream = api.fleet(&input).await?;
                    let positions = if coalesce {
                        trellis_rs::latest_by(stream, capacity, |p| p.vehicle.clone()).left_stream()
                    } else {
                        stream.right_stream()
                    };
                    positions.map_ok(|p| (p.value, Some(p.vehicle))).left_stream()
                } else {
                    match mode {
                        "ordered" => api.watch(&input).await?,
                        "latest" => api.latest(&input).await?,
                        _ => api.preview(&input).await?,
                    }
                    .map_ok(|v| (v.value, None))
                    .right_stream()
                };
                tokio::pin!(watch);
                let mut seen = vec![None; count];
                let mut last = vec![None; fleet];
                while let Some(item) = watch.next().await {
                    let now = Instant::now();
                    let (value, key) = item?;
                    let i: usize = value.get(..digits).context("ordinal")?.parse()?;
                    ensure!(values.get(i) == Some(&value));
                    if keyed || scale {
                        ensure!(key.as_deref() == Some(&value[digits..digits + width]));
                    }
                    let cursor = &mut last[if keyed { vehicle(i) } else { 0 }];
                    ensure!(cursor.is_none_or(|prev| i > prev));
                    seen[i] = Some(now);
                    *cursor = Some(i);
                    if read > 0 {
                        sleep_until((now + Duration::from_millis(read)).into()).await;
                    }
                }
                let end = Instant::now();
                traffic.drain().await?;
                let (mut data, mut credits) = (0, 0);
                while let Some(msg) = traffic.next().await {
                    match msg.payload.first() {
                        Some(b'D') => data += 1,
                        Some(b'G') => data += usize::from(msg.payload[9]),
                        Some(b'C') => credits += 1,
                        _ => {}
                    }
                }
                ensure!(
                    data >= seen.iter().flatten().count()
                        && (keyed || mode == "latest" || data == seen.iter().flatten().count())
                );
                let sent = std::mem::take(&mut *times.lock().unwrap());
                ensure!(sent.len() == count && (keyed || mode == "latest" || seen[0].is_some()));
                ensure!(mode == "best_effort" || seen[count - 1].is_some());
                if keyed {
                    let mut expected = vec![None; fleet];
                    for i in 0..count {
                        expected[vehicle(i)] = Some(i);
                    }
                    ensure!(last == expected, "missing final vehicle position in {case}");
                }
                ensure!(mode != "ordered" || seen.iter().all(Option::is_some));
                let ms = |t: Instant| (t - sent[0].0).as_secs_f64() * 1000.;
                if case != "warm" {
                    for (i, (due, emitted)) in sent.iter().enumerate() {
                        let received = seen[i].map(|t| format!("{:.6}", ms(t))).unwrap_or_default();
                        writeln!(
                            csv,
                            "{run},{case},{mode},{i},{:.6},{:.6},{received},{:.6},{data},{credits},{:0width$}",
                            ms(*due),
                            ms(*emitted),
                            ms(end),
                            vehicle(i)
                        )?;
                    }
                }
            }
        }
        lifecycle.stop();
        timeout(Duration::from_secs(30), task).await???;
        std::fs::write(std::env::args().nth(2).context("output")?, csv)?;
        Ok::<_, anyhow::Error>(())
    }
    .await;
    let shutdown = runtime.shutdown().await;
    result?;
    shutdown?;
    Ok(())
}
