//! Rust peer for telemetry.mjs. The parent owns Mosquitto and both sidecars.
use anyhow::{ensure, Context, Result};
use axum::{
    http::StatusCode,
    routing::{get, post},
    Json, Router,
};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD as B64, Engine as _};
use ed25519_dalek::{Signature, Signer as _, SigningKey};
use futures_util::{future::try_join_all, stream, StreamExt};
use rumqttc::{
    v5::{
        mqttbytes::{
            v5::{PubAckReason, SubscribeReasonCode},
            QoS,
        },
        AsyncClient, Event, Incoming, MqttOptions,
    },
    Transport,
};
use runtime_trellis::{
    apis::runtime_trellis_runtime_v1::lives::WatchInput,
    apps::runtime_trellis_transfer_caller::{Client, Request},
    participants::runtime_trellis_provider::{Participant, Provider},
    types::Value,
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{
    fmt::Write as _,
    fs,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::{
    io::AsyncBufReadExt,
    net::TcpListener,
    sync::mpsc,
    time::{sleep_until, timeout},
};
use trellis_testkit::{TestNatsUser, TrellisTestRuntime};

#[derive(Deserialize, Serialize)]
struct Reading {
    value: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    signature: Option<String>,
}
#[derive(Deserialize)]
struct CloudEvent {
    topic: String,
    data: Reading,
}

#[tokio::main(worker_threads = 5)]
async fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    let dir = PathBuf::from(args.next().context("TLS directory")?);
    let broker: u16 = args.next().context("broker port")?.parse()?;
    let port: u16 = args.next().context("subscriber port")?.parse()?;
    let run: usize = args.next().context("run")?.parse()?;
    let window = args.next().as_deref() == Some("window");
    let mut seed = [0; 32];
    getrandom::fill(&mut seed)?;
    let key = SigningKey::from_bytes(&seed);
    let peer = key.verifying_key();
    let (tx, mut rx) = mpsc::unbounded_channel();
    let accept = move |reading: Reading| -> Result<()> {
        if let Some(proof) = &reading.signature {
            peer.verify_strict(
                reading.value.as_bytes(),
                &Signature::from_slice(&B64.decode(proof)?)?,
            )?;
        }
        tx.send((reading, Instant::now()))?;
        Ok(())
    };
    let nats_accept = accept.clone();
    let http_accept = accept.clone();
    let app = Router::new()
        .route(
            "/dapr/subscribe",
            get(|| async {
                Json(json!([{"pubsubname":"survey","topic":"sidecar","route":"/read"}]))
            }),
        )
        .route(
            "/read",
            post(move |Json(event): Json<CloudEvent>| {
                let deliver = http_accept.clone();
                async move {
                    if event.topic == "sidecar" && deliver(event.data).is_ok() {
                        StatusCode::NO_CONTENT
                    } else {
                        StatusCode::BAD_REQUEST
                    }
                }
            }),
        );
    let listener = TcpListener::bind(("127.0.0.1", port)).await?;
    let server = tokio::spawn(async move { axum::serve(listener, app).await });
    // Health checks and subscription discovery are outside the measured window.
    let publish = tokio::io::BufReader::new(tokio::io::stdin())
        .lines()
        .next_line()
        .await?
        .context("publisher URL")?;
    let mqtt = |id: &str| -> Result<_> {
        let mut options = MqttOptions::new(id, "127.0.0.1", broker);
        options.set_clean_start(true).set_transport(Transport::tls(
            fs::read(dir.join("ca.pem"))?,
            Some((
                fs::read(dir.join("client.pem"))?,
                fs::read(dir.join("client.key"))?,
            )),
            None,
        ));
        Ok(AsyncClient::new(options, 32))
    };
    let (reader, mut reader_loop) = mqtt("observer")?;
    let (writer, mut writer_loop) = mqtt("sensor")?;
    let qos = QoS::AtLeastOnce;
    reader.subscribe("direct", qos).await?;
    loop {
        if let Event::Incoming(Incoming::SubAck(ack)) = reader_loop.poll().await? {
            ensure!(ack.return_codes == [SubscribeReasonCode::Success(qos)]);
            break;
        }
    }
    let subscriber: tokio::task::JoinHandle<Result<()>> = tokio::spawn(async move {
        loop {
            if let Event::Incoming(Incoming::Publish(packet)) = reader_loop.poll().await? {
                ensure!(packet.qos == qos && packet.topic.as_ref() == b"direct");
                accept(serde_json::from_slice(&packet.payload)?)?;
            }
        }
    });
    let http = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(5))
        .build()?;
    let mut runtime = TrellisTestRuntime::builder().start().await?;
    let result = async {
        let identity = runtime.register_service::<Participant>("sensor").await?;
        let mut service = Participant::connect(identity.connect_options()).await?;
        let mut provider = Provider::new(&mut service);
        let mut api = provider.runtime_trellis_runtime_v1();
        let readings = Arc::new(Mutex::new(None::<(Vec<String>, Duration)>));
        let source = readings.clone();
        let times = Arc::new(Mutex::new(Vec::new()));
        let stamps = times.clone();
        api.register_watch(move |_, _| {
            let (values, period) = source.lock().unwrap().take().expect("unexpected Watch");
            let sent = stamps.clone();
            let start = Instant::now();
            stream::iter(values.into_iter().enumerate()).then(move |(i, value)| {
                let sent = sent.clone();
                async move {
                    if i > 0 && !period.is_zero() {
                        sleep_until((start + period * i as u32).into()).await;
                    }
                    sent.lock().unwrap().push(Instant::now());
                    Ok(Value {
                        value,
                        extra: Default::default(),
                    })
                }
            })
        });
        let lifecycle = service.lifecycle();
        let task = tokio::spawn(async move { service.run().await });
        ensure!(timeout(Duration::from_secs(30), lifecycle.ready()).await?);
        let observer = runtime.register_client::<Request>("viewer").await?;
        let client = Client::from_generated(
            trellis_rs::generated::Client::connect_user(observer.connect_options()).await?,
        );
        // Separate native TLS connections through the same broker as Live.
        let creds = runtime.nats_creds(TestNatsUser::Trellis).await?;
        let connect = || {
            async_nats::ConnectOptions::with_credentials(&creds).map(|opts| {
                opts.add_root_certificates(runtime.trust_roots()[0].clone())
                    .connect(runtime.nats_url())
            })
        };
        let publisher = connect()?.await?;
        let receiver = connect()?.await?;
        let subject = receiver.new_inbox();
        let mut messages = receiver.subscribe(subject.clone()).await?;
        receiver.flush().await?;
        if window {
            ensure!(std::process::Command::new("bash")
                .args(["paper/experiments/platform/run-window.sh", "start"])
                .status()?
                .success(), "failed to configure the isolated link");
        }
        let mut listener = tokio::task::JoinSet::<Result<()>>::new();
        listener.spawn(async move {
            while let Some(message) = messages.next().await {
                nats_accept(serde_json::from_slice(&message.payload)?)?;
            }
            anyhow::bail!("NATS subscription ended")
        });
        let mut csv = String::new();
        let mut paths = if window {
            vec!["live", "nats-signed"]
        } else {
            vec!["mqtt", "dapr", "live", "mqtt-signed", "dapr-signed", "nats-signed"]
        };
        let offset = (run - 1) % paths.len();
        paths.rotate_left(offset);
        for path in paths {
            let signed = path.ends_with("-signed");
            let modes = if window {
                vec![
                    ("warm", 256, 0), ("w63", 63, 0), ("w64", 64, 0),
                    ("w65", 65, 0), ("w128", 128, 0), ("w256", 256, 0),
                    ("w512", 512, 0), ("w1024", 1024, 0),
                ]
            } else {
                vec![("warm", 32, 0), ("paced", 100, 50), ("burst", 256, 0), ("parallel", 256, 0)]
            };
            for (mode, count, step) in modes {
                if mode == "parallel" && matches!(path, "live" | "nats-signed") {
                    continue;
                }
                let period = Duration::from_millis(step);
                let mut nonce = [0; 12];
                getrandom::fill(&mut nonce)?;
                let values: Vec<_> = (0..count)
                    .map(|i| format!("{}-{i:04}{}", hex::encode(nonce), "x".repeat(99)))
                    .collect();
                let mut sent = Vec::new();
                let mut seen = Vec::new();
                if path == "live" {
                    *readings.lock().unwrap() = Some((values.clone(), period));
                    let api = client.runtime_trellis_runtime_v1();
                    let mut watch = api
                        .watch(&WatchInput {
                            extra: Default::default(),
                        })
                        .await?;
                    while let Some(item) = watch.next().await {
                        seen.push((item?.value, Instant::now()));
                    }
                    sent = std::mem::take(&mut *times.lock().unwrap());
                } else {
                    let start = Instant::now();
                    let width = if mode == "parallel" { 16 } else { 1 };
                    for group in values.chunks(width) {
                        if !sent.is_empty() && step > 0 {
                            sleep_until((start + period * sent.len() as u32).into()).await;
                        }
                        let mut requests = Vec::new();
                        for value in group {
                            sent.push(Instant::now());
                            let body = Reading {
                                value: value.clone(),
                                signature: signed
                                    .then(|| B64.encode(key.sign(value.as_bytes()).to_bytes())),
                            };
                            if path.starts_with("mqtt") {
                                writer
                                    .publish("direct", qos, false, serde_json::to_vec(&body)?)
                                    .await?;
                            } else if path == "nats-signed" {
                                publisher
                                    .publish(subject.clone(), serde_json::to_vec(&body)?.into())
                                    .await?;
                            } else {
                                requests.push(http.post(&publish).json(&body).send());
                            }
                        }
                        if path.starts_with("mqtt") {
                            let mut remaining = group.len();
                            while remaining > 0 {
                                if let Event::Incoming(Incoming::PubAck(ack)) =
                                    writer_loop.poll().await?
                                {
                                    ensure!(ack.reason == PubAckReason::Success);
                                    remaining -= 1;
                                }
                            }
                        } else if !requests.is_empty() {
                            for response in try_join_all(requests).await? {
                                ensure!(response.status() == StatusCode::NO_CONTENT);
                            }
                        }
                    }
                    for _ in 0..count {
                        let (item, when) = tokio::select! {
                            result = timeout(Duration::from_secs(5), rx.recv()) => {
                                result?.context("receiver stopped")?
                            }
                            result = listener.join_next() => {
                                result.context("NATS listener missing")???;
                                anyhow::bail!("NATS listener stopped");
                            }
                        };
                        ensure!(signed == item.signature.is_some());
                        seen.push((item.value, when));
                    }
                }
                ensure!(sent.len() == count && seen.len() == count);
                let mut unique = std::collections::HashSet::new();
                for (arrival, (value, when)) in seen.into_iter().enumerate() {
                    let i: usize = value.get(25..29).context("sequence")?.parse()?;
                    ensure!(values.get(i) == Some(&value) && unique.insert(i) && when >= sent[i]);
                    if mode != "warm" {
                        writeln!(
                            csv,
                            "{run},{path},{mode},{i},{:.6},{:.6},{arrival}",
                            (sent[i] - sent[0]).as_secs_f64() * 1000.,
                            (when - sent[0]).as_secs_f64() * 1000.
                        )?;
                    }
                }
                eprintln!("{run} {path} {mode} {count}");
            }
        }
        listener.shutdown().await;
        lifecycle.stop();
        timeout(Duration::from_secs(30), task).await???;
        ensure!(rx.is_empty() && !subscriber.is_finished() && !server.is_finished());
        fs::write(dir.join("rust.csv"), csv)?;
        Ok::<_, anyhow::Error>(())
    }
    .await;
    subscriber.abort();
    server.abort();
    let shutdown = runtime.shutdown().await;
    result?;
    shutdown?;
    Ok(())
}
