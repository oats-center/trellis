//! Closed-loop, split-process Watch measurements on Linux.
use super::{
    payloads, start_grpc, start_live, Caller, Client, Data, GrpcEndpoint, Participant, Producer,
    Query, Request, LONG_WATCH,
};
use anyhow::{bail, ensure, Context, Result};
use ed25519_dalek::{SigningKey, VerifyingKey};
use futures_util::StreamExt;
use nix::{sys::time::TimeValLike, time::ClockId, unistd::Pid};
use prost::Message as _;
use std::{
    fmt::Write as _,
    fs,
    path::PathBuf,
    process::Stdio,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncBufReadExt as _, AsyncWriteExt as _, BufReader},
    process::Command,
    task::JoinSet,
    time::timeout,
};
use trellis_rs::{auth::discover_service_oauth, service::ServiceConnectOptions};
use trellis_testkit::TrellisTestRuntime;

// async-nats drains its reader until Pending, then handles queued commands
// and polls the writer. Count these turns, including ones with no writes.
// Only inspect the static message, never payloads, subjects or credentials.
static NATS_TURNS: AtomicU64 = AtomicU64::new(0);
pub(super) struct NatsTurns;

impl tracing::field::Visit for NatsTurns {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        if field.name() == "message" && format!("{value:?}") == "read operation pending" {
            NATS_TURNS.fetch_add(1, Ordering::Relaxed);
        }
    }
}

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for NatsTurns {
    fn enabled(
        &self,
        meta: &tracing::Metadata<'_>,
        _: tracing_subscriber::layer::Context<'_, S>,
    ) -> bool {
        meta.target() == "async_nats::connection" && meta.fields().len() == 1
    }

    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        event.record(&mut NatsTurns);
    }
}

unsafe extern "C" {
    fn select_port(port: u16);
    fn write_counts(out: *mut u64);
}

fn counters(port: u16) -> [u64; 5] {
    let mut data = [0; 5];
    // SAFETY: the C counters accept any port (zero disables sampling)
    // and write three u64 values into the supplied five-element array.
    unsafe {
        select_port(port);
        write_counts(data.as_mut_ptr());
    }
    let metrics = tokio::runtime::Handle::current().metrics();
    data[3] = (0..metrics.num_workers())
        .map(|i| metrics.worker_park_count(i))
        .sum();
    data[4] = NATS_TURNS.load(Ordering::Relaxed);
    data
}

pub(super) async fn provide() -> Result<()> {
    // Waiting for shutdown must also let a current-thread provider run.
    let mut lines = BufReader::new(tokio::io::stdin()).lines();
    let (origin, roots, seed, caller, edge_dir, url, creds): (
        String,
        Vec<PathBuf>,
        String,
        [u8; 32],
        Option<PathBuf>,
        String,
        String,
    ) = serde_json::from_str(
        &lines
            .next_line()
            .await?
            .context("missing provider configuration")?,
    )?;
    let server = discover_service_oauth(&origin, &roots, &seed).await?;
    let options = ServiceConnectOptions::new(server.nats_servers, server.trust, &seed)
        .with_name("comparison");
    let (lifecycle, service) = start_live(options, payloads()).await?;
    let mut bytes = [0; 32];
    getrandom::fill(&mut bytes)?;
    let key = SigningKey::from_bytes(&bytes);
    let public = key.verifying_key().to_bytes();
    let producer = Arc::new(Producer {
        caller: VerifyingKey::from_bytes(&caller)?,
        key,
        seen: Default::default(),
        values: payloads(),
    });
    let (endpoint, grpc) = start_grpc(producer.clone(), edge_dir.as_deref()).await?;
    let core = async_nats::ConnectOptions::with_credentials(&creds)?
        .add_root_certificates(roots[0].clone())
        .connect(url)
        .await?;
    let mut requests = core.subscribe("bench.request").await?;
    core.flush().await?;
    let publisher = tokio::spawn(async move {
        let mut tasks = tokio::task::JoinSet::new();
        while let Some(msg) = requests.next().await {
            while let Some(result) = tasks.try_join_next() {
                result??;
            }
            let producer = producer.clone();
            let core = core.clone();
            tasks.spawn(async move {
                let q = Query::decode(msg.payload)?;
                let reply = msg.reply.context("missing Core reply subject")?;
                ensure!(
                    reply.as_str() == format!("bench.watch.{}", q.nonce) && q.proofs,
                    "invalid Core query"
                );
                // Use the gRPC provider's authenticated, signed Protobuf stream.
                let mut stream = producer.watch(tonic::Request::new(q)).await?.into_inner();
                while let Some(group) = stream.next().await {
                    core.publish(reply.clone(), group?.encode_to_vec().into())
                        .await?;
                }
                core.publish(reply, Default::default()).await?;
                Ok::<_, anyhow::Error>(())
            });
        }
        Ok::<_, anyhow::Error>(())
    });
    println!("{}", serde_json::to_string(&(endpoint, public))?);
    // EOF also stops the provider if the benchmark driver exits early.
    while let Some(port) = lines.next_line().await? {
        println!("{}", serde_json::to_string(&counters(port.parse()?))?);
    }
    publisher.abort();
    if let Ok(result) = publisher.await {
        result?;
    }
    grpc.abort();
    match grpc.await {
        Err(err) if err.is_cancelled() => {}
        Err(err) => return Err(err.into()),
        Ok(result) => {
            result?;
            bail!("gRPC provider stopped early")
        }
    }
    ensure!(!service.is_finished(), "Live provider stopped early");
    lifecycle.stop();
    service.await??;
    Ok(())
}

// Linux exposes process CPU clocks for our own children, including testkit's
// broker and server. Measure each once per window to avoid double-counting
// overlapping calls.
struct Clocks {
    caller: ClockId,
    provider: ClockId,
    nats: ClockId,
    server: ClockId,
    proxy: Option<ClockId>,
}

impl Clocks {
    fn new(provider: u32, proxy: Option<&tokio::process::Child>) -> Result<Self> {
        let mut children = Vec::new();
        for thread in fs::read_dir("/proc/self/task")? {
            let file = thread?.path().join("children");
            if let Ok(ids) = fs::read_to_string(file) {
                for id in ids.split_whitespace() {
                    if let Ok(exe) = fs::read_link(format!("/proc/{id}/exe")) {
                        children.push((Pid::from_raw(id.parse()?), exe));
                    }
                }
            }
        }
        let find = |var: &str| -> Result<ClockId> {
            let binary =
                fs::canonicalize(std::env::var_os(var).context("set both testkit binaries")?)?;
            let (pid, _) = children
                .iter()
                .find(|(_, exe)| *exe == binary)
                .with_context(|| format!("cannot find running {var} child"))?;
            Ok(ClockId::pid_cpu_clock_id(*pid)?)
        };
        Ok(Self {
            caller: ClockId::CLOCK_PROCESS_CPUTIME_ID,
            provider: ClockId::pid_cpu_clock_id(Pid::from_raw(provider.try_into()?))?,
            nats: find("TRELLIS_TEST_NATS_BIN")?,
            server: find("TRELLIS_TEST_SERVER_BIN")?,
            proxy: if let Some(child) = proxy {
                Some(ClockId::pid_cpu_clock_id(Pid::from_raw(
                    child.id().context("proxy exited")?.try_into()?,
                ))?)
            } else {
                None
            },
        })
    }

    fn read(&self) -> Result<[i64; 5]> {
        Ok([
            self.caller.now()?.num_nanoseconds(),
            self.provider.now()?.num_nanoseconds(),
            self.nats.now()?.num_nanoseconds(),
            self.server.now()?.num_nanoseconds(),
            match self.proxy {
                Some(clock) => clock.now()?.num_nanoseconds(),
                None => 0,
            },
        ])
    }
}

struct Sample {
    start_ms: f64,
    first_ms: f64,
    last_ms: f64,
    end_ms: f64,
}

struct Window {
    start_ns: i64,
    samples: Vec<Sample>,
    elapsed: Duration,
    cpu_ms: [f64; 5],
}

async fn measure(
    caller: &Caller,
    clocks: &Clocks,
    path: &'static str,
    concurrency: usize,
    duration: Duration,
) -> Result<Window> {
    let mut lanes = JoinSet::new();
    let (start_tx, start_rx) = tokio::sync::watch::channel(None::<Instant>);
    for _ in 0..concurrency {
        let mut caller = caller.clone();
        let mut rx = start_rx.clone();
        lanes.spawn(async move {
            let mut samples = Vec::new();
            rx.changed().await?;
            let start = rx.borrow().context("no start time")?;
            loop {
                let offset = start.elapsed();
                if (*LONG_WATCH && !samples.is_empty()) || (!*LONG_WATCH && offset >= duration) {
                    break;
                }
                let [first_ms, last_ms, end_ms, _] = timeout(
                    Duration::from_secs(if *LONG_WATCH { 120 } else { 10 }),
                    caller.measure("Watch", path, 0, || {}),
                )
                .await??;
                samples.push(Sample {
                    start_ms: offset.as_secs_f64() * 1000.0,
                    first_ms,
                    last_ms,
                    end_ms,
                });
            }
            ensure!(!samples.is_empty(), "a lane never started");
            Ok::<_, anyhow::Error>(samples)
        });
    }
    let start_ns = ClockId::CLOCK_MONOTONIC.now()?.num_nanoseconds();
    let before = clocks.read()?;
    let start = Instant::now();
    start_tx.send(Some(start))?;
    let mut samples = Vec::new();
    while let Some(result) = lanes.join_next().await {
        samples.extend(result??);
    }
    let elapsed = start.elapsed();
    let after = clocks.read()?;
    let cpu_ms = std::array::from_fn(|i| (after[i] - before[i]) as f64 / 1e6);
    Ok(Window {
        start_ns,
        samples,
        elapsed,
        cpu_ms,
    })
}

async fn installation(
    runtime: &mut TrellisTestRuntime,
    run: usize,
    duration: Option<Duration>,
    windows: &mut String,
    streams: &mut String,
    gaps: &mut String,
    traces: &mut String,
    writes: &mut String,
) -> Result<()> {
    let identity = runtime
        .register_service::<Participant>("comparison")
        .await?;
    let mut bytes = [0; 32];
    getrandom::fill(&mut bytes)?;
    let key = SigningKey::from_bytes(&bytes);
    let mut child = Command::new(std::env::current_exe()?)
        .arg("load-provider")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .context("start the provider from the running benchmark executable")?;
    let mut pipe = child.stdin.take().context("provider stdin")?;
    let edge_bin = std::env::var_os("CONTROL_GRPC_EDGE").filter(|_| duration.is_some());
    let dir = runtime.workdir().join("grpc-edge");
    let creds = runtime
        .nats_creds(trellis_testkit::TestNatsUser::Trellis)
        .await?;
    let config = (
        identity.trellis_url(),
        runtime.trust_roots(),
        identity.seed(),
        key.verifying_key().to_bytes(),
        edge_bin.as_ref().map(|_| &dir),
        runtime.nats_url(),
        &creds,
    );
    pipe.write_all(&serde_json::to_vec(&config)?).await?;
    pipe.write_all(b"\n").await?;
    let mut lines = BufReader::new(child.stdout.take().context("provider stdout")?).lines();
    let ready = timeout(Duration::from_secs(45), lines.next_line())
        .await??
        .context("provider exited before readiness")?;
    let (endpoint, public): (GrpcEndpoint, [u8; 32]) = serde_json::from_str(&ready)?;
    let grpc_port = endpoint.addr.port();
    let observer = runtime.register_client::<Request>("observer").await?;
    let client = Client::from_generated(
        trellis_rs::generated::Client::connect_user(observer.connect_options()).await?,
    );
    let mut caller = Caller {
        key,
        provider: VerifyingKey::from_bytes(&public)?,
        client,
        core: async_nats::ConnectOptions::with_credentials(&creds)?
            .add_root_certificates(runtime.trust_roots()[0].clone())
            .connect(runtime.nats_url())
            .await?,
        grpc: endpoint.connect().await?,
        edge: None,
        values: Arc::new(payloads()),
    };
    if let Some(duration) = duration {
        let proxy = if let Some(bin) = edge_bin {
            let (channel, proxy) = endpoint.connect_edge(&bin, &dir).await?;
            caller.edge = Some(channel);
            Some(proxy)
        } else {
            None
        };
        let clocks = Clocks::new(child.id().context("provider exited")?, proxy.as_ref())?;
        let port: u16 = runtime
            .nats_url()
            .rsplit_once(':')
            .context("broker port")?
            .1
            .parse()?;
        let monitor = std::env::var_os("CONTROL_WRITES").is_some();
        ensure!(
            !monitor || proxy.is_none(),
            "direct socket counters require a direct gRPC connection"
        );
        // Separate diagnostic only. A broker observer on our isolated testkit
        // installation counts final control replies without retaining identities.
        let observer = if std::env::var_os("CONTROL_END").is_some() {
            let creds = runtime
                .nats_creds(trellis_testkit::TestNatsUser::Trellis)
                .await?;
            Some(
                async_nats::ConnectOptions::with_credentials(&creds)?
                    .add_root_certificates(runtime.trust_roots()[0].clone())
                    .connect(runtime.nats_url())
                    .await?,
            )
        } else {
            None
        };
        let n = caller.values.len();
        let mut levels = if *LONG_WATCH {
            vec![1, 16]
        } else {
            vec![1, 4, 8, 16]
        };
        let rotation = (run - 1) % levels.len();
        levels.rotate_left(rotation);
        let first_level = levels[0];
        let mut paths = vec!["grpc", "live", "core"];
        if proxy.is_some() {
            paths.splice(1..1, ["grpc-edge", "grpc-single-edge", "grpc-plain-edge"]);
        }
        let shift = (run - 1) % paths.len();
        paths.rotate_left(shift);
        for concurrency in levels {
            for &path in &paths {
                let timing = async {
                    if !*LONG_WATCH || concurrency == first_level {
                        let warm = if *LONG_WATCH { 1 } else { concurrency };
                        measure(&caller, &clocks, path, warm, Duration::from_secs(1)).await?;
                    }
                    let mut sample = async |port: u16| {
                        let request = format!("{port}\n");
                        pipe.write_all(request.as_bytes()).await?;
                        let response = timeout(Duration::from_secs(5), lines.next_line())
                            .await??
                            .context("provider counters")?;
                        let peer: [u64; 5] = serde_json::from_str(&response)?;
                        Ok::<_, anyhow::Error>([counters(port), peer])
                    };
                    let capture =
                        if let Some(observer) = observer.as_ref().filter(|_| path == "live") {
                            let routes = observer.subscribe("live.v1.route.>").await?;
                            let replies = observer.subscribe("_INBOX.trellis.*.>").await?;
                            observer.flush().await?;
                            Some((routes, replies))
                        } else {
                            None
                        };
                    let before = if monitor {
                        Some(sample(if path == "live" { port } else { grpc_port }).await?)
                    } else {
                        None
                    };
                    let result = measure(&caller, &clocks, path, concurrency, duration).await?;
                    if let Some(before) = before {
                        let after = sample(0).await?;
                        for (i, side) in ["caller", "provider"].iter().enumerate() {
                            let [calls, bytes, small, parks, turns] =
                                std::array::from_fn(|j| after[i][j] - before[i][j]);
                            ensure!(
                                calls > 0 && bytes >= calls && small <= calls,
                                "missing socket writes: {side} {path}"
                            );
                            let values = result.samples.len() * n;
                            writeln!(
                                writes,
                                "{run},{path},{concurrency},{side},{values},{calls},{bytes},{small},{parks},{turns}"
                            )?;
                        }
                    }
                    if let Some((mut routes, mut replies)) = capture {
                        timeout(Duration::from_secs(5), async {
                            routes.drain().await?;
                            replies.drain().await?;
                            let mut pending = std::collections::HashSet::new();
                            while let Some(msg) = routes.next().await {
                                if msg.payload.first() == Some(&b'{')
                                    && matches!(
                                        trellis_protocol::parse_live_control(&msg.payload),
                                        Ok(trellis_protocol::LiveControl::EndAck(_))
                                    )
                                {
                                    pending.insert(
                                        msg.reply
                                            .context("missing end-ack reply inbox")?
                                            .to_string(),
                                    );
                                }
                            }
                            let count = pending.len();
                            ensure!(
                                count == result.samples.len(),
                                "incomplete end-ack capture {count}/{}",
                                result.samples.len()
                            );
                            let mut errors = 0;
                            while let Some(msg) = replies.next().await {
                                if pending.remove(msg.subject.as_str()) {
                                    let body: serde_json::Value =
                                        serde_json::from_slice(&msg.payload)?;
                                    match body["type"].as_str() {
                                        Some("control-error") => errors += 1,
                                        Some("control-ack") => (),
                                        _ => bail!("unexpected end-ack response"),
                                    }
                                }
                            }
                            let slow = result
                                .samples
                                .iter()
                                .filter(|s| {
                                    s.end_ms - s.last_ms
                                        >= trellis_protocol::CONTROL_TIMEOUT_MS as f64
                                })
                                .count();
                            eprintln!(
                                "end,{run},{concurrency},{count},{errors},{},{slow}",
                                pending.len()
                            );
                            Ok::<_, anyhow::Error>(())
                        })
                        .await??;
                    }
                    Ok::<_, anyhow::Error>(result)
                };
                let window = tokio::select! {
                    result = timing => {
                        result.with_context(|| format!("{run} {path} {concurrency}"))?
                    }
                    status = child.wait() => bail!("provider stopped with {:?}", status?),
                };
                let count = window.samples.len();
                let elapsed = window.elapsed.as_secs_f64();
                // Align process-scoped perf samples with the measured interval,
                // excluding fixture startup, counter exchange and warmup.
                if std::env::var_os("CONTROL_PROFILE").is_some() {
                    eprintln!(
                        "profile,{run},{path},{concurrency},{},{},{},{}",
                        std::process::id(),
                        child.id().context("provider exited")?,
                        window.start_ns,
                        window.elapsed.as_nanos()
                    );
                }
                let [client, provider, nats, server, proxy_ms] = window.cpu_ms;
                writeln!(
                    windows,
                    "{run},{path},{concurrency},{count},{n},{elapsed},\
                     {client},{provider},{nats},{server},{proxy_ms}"
                )?;
                for Sample {
                    start_ms,
                    first_ms,
                    last_ms,
                    end_ms,
                } in window.samples
                {
                    writeln!(
                        streams,
                        "{run},{path},{concurrency},{start_ms},{first_ms},{last_ms},{end_ms}"
                    )?;
                }
                eprintln!(
                    "{run} {path} x{concurrency}: {count} streams, {:.0} items/s",
                    (count * n) as f64 / elapsed
                );
            }
        }
        if let Some(mut proxy) = proxy {
            proxy.kill().await?;
        }
    } else {
        // Keep inter-item timestamp collection out of throughput runs.
        for path in ["grpc", "live"] {
            for stream in 1..=12 {
                let mut times = Vec::with_capacity(caller.values.len());
                timeout(
                    Duration::from_secs(10),
                    caller.measure("Watch", path, 0, || {
                        times.push(Instant::now());
                    }),
                )
                .await??;
                for (i, pair) in times.windows(2).enumerate() {
                    let ms = (pair[1] - pair[0]).as_secs_f64() * 1000.0;
                    writeln!(gaps, "{run},{path},{stream},{},{ms:.6}", i + 1)?;
                }
            }
        }

        // Observe one separate Watch, after all timed calls. Only record
        // replies to requests on this installation's Live subjects.
        let creds = runtime
            .nats_creds(trellis_testkit::TestNatsUser::Trellis)
            .await?;
        let monitor = async_nats::ConnectOptions::with_credentials(&creds)?
            .add_root_certificates(runtime.trust_roots()[0].clone())
            .connect(runtime.nats_url())
            .await?;
        let mut routes = monitor.subscribe("live.v1.>").await?;
        let mut replies = monitor.subscribe("_INBOX.trellis.*.>").await?;
        monitor.flush().await?;
        timeout(Duration::from_secs(10), async {
            caller.measure("Watch", "live", 0, || {}).await?;
            let mut pending = std::collections::HashSet::new();
            let mut finished = false;
            let mut data = 0;
            while !finished || !pending.is_empty() {
                let msg = if finished {
                    let response = replies.next().await.context("reply observer ended")?;
                    if !pending.remove(response.subject.as_str()) {
                        continue;
                    }
                    response
                } else {
                    let request = routes.next().await.context("route observer ended")?;
                    if let Some(subject) = &request.reply {
                        pending.insert(subject.to_string());
                    }
                    request
                };
                if let Some(tag @ (b'D' | b'G' | b'C')) = msg.payload.first().copied() {
                    let len = msg.payload.len();
                    let (kind, action, valid) = match tag {
                        b'D' => ("data", "", len > 105),
                        b'G' => ("data", "", len > 105 && (2..=16).contains(&msg.payload[9])),
                        _ => ("credit", "", len == 113 && msg.reply.is_none()),
                    };
                    ensure!(msg.headers.is_none() && valid, "invalid compact message");
                    data += if tag == b'G' {
                        usize::from(msg.payload[9])
                    } else {
                        usize::from(tag == b'D')
                    };
                    let subject = msg.subject.len();
                    let envelope = format!("PUB  {len}\r\n\r\n").len()
                        + msg.reply.as_ref().map_or(0, |reply| reply.len() + 1);
                    writeln!(traces, "{run},{kind},{action},{len},0,{subject},{envelope}")?;
                    continue;
                }
                let headers = msg.headers.context("unsigned Live publication")?;
                ensure!(
                    headers.get("proof").is_some() || headers.get("trellis-live-proof").is_some(),
                    "missing Live proof"
                );
                let body: serde_json::Value = serde_json::from_slice(&msg.payload)?;
                let kind = body["type"].as_str().context("missing message type")?;
                let action = body["action"]
                    .as_str()
                    .or_else(|| body["code"].as_str())
                    .unwrap_or_default();
                data += usize::from(kind == "data");
                finished |= kind == "control" && action == "end-ack";
                // Reconstruct async-nats HPUB sizes from the observed message.
                // Record lengths only, including the NATS header framing.
                let mut header_bytes = b"NATS/1.0\r\n\r\n".len();
                for (key, values) in headers.iter() {
                    let name: &str = key.as_ref();
                    for value in values {
                        header_bytes += name.len() + 2 + value.as_str().len() + 2;
                    }
                }
                let subject_bytes = msg.subject.len();
                let body_bytes = msg.payload.len();
                let total = body_bytes + header_bytes;
                let envelope = format!("HPUB  {header_bytes} {total}\r\n\r\n").len()
                    + msg.reply.as_ref().map_or(0, |reply| reply.len() + 1);
                writeln!(
                    traces,
                    "{run},{kind},{action},{body_bytes},{header_bytes},{subject_bytes},{envelope}"
                )?;
            }
            ensure!(data == caller.values.len(), "incomplete DATA trace");
            Ok::<_, anyhow::Error>(())
        })
        .await??;
    }
    drop(pipe);
    ensure!(
        timeout(Duration::from_secs(30), child.wait())
            .await??
            .success(),
        "provider failed"
    );
    Ok(())
}

pub(super) async fn run() -> Result<()> {
    let mut args = std::env::args().skip(2);
    let out = PathBuf::from(
        args.next()
            .context("load OUTPUT_DIR [SECONDS|gaps] [RUNS]")?,
    );
    let duration = match args.next().as_deref() {
        Some("gaps") => None,
        Some(s) => Some(Duration::from_secs(
            s.parse::<std::num::NonZeroU64>()?.get(),
        )),
        None => Some(Duration::from_secs(6)),
    };
    let runs = args.next().map(|s| s.parse()).transpose()?.unwrap_or(4);
    ensure!(
        runs > 0 && args.next().is_none(),
        "load OUTPUT_DIR [SECONDS|gaps] [RUNS]"
    );
    fs::create_dir_all(&out)?;
    let mut windows = String::from(
        "run,path,concurrency,streams,items_per_stream,elapsed_s,\
         caller_ms,provider_ms,nats_ms,server_ms,proxy_ms\n",
    );
    let mut streams = String::from("run,path,concurrency,start_ms,first_ms,last_ms,end_ms\n");
    let mut gaps = String::from("run,path,stream,after_item,gap_ms\n");
    let mut writes = String::from(
        "run,path,concurrency,side,values,calls,bytes,under_1k,worker_parks,nats_turns\n",
    );
    let mut traces = String::from(
        "run,type,action_or_code,body_bytes,header_bytes,subject_bytes,other_hpub_bytes\n",
    );
    for run in 1..=runs {
        let mut runtime = TrellisTestRuntime::builder().start().await?;
        let result = installation(
            &mut runtime,
            run,
            duration,
            &mut windows,
            &mut streams,
            &mut gaps,
            &mut traces,
            &mut writes,
        )
        .await;
        let shutdown = runtime.shutdown().await;
        result?;
        shutdown?;
        if duration.is_some() {
            if std::env::var_os("CONTROL_WRITES").is_some() {
                fs::write(out.join("writes.csv"), &writes)?;
            }
            fs::write(out.join("windows.csv"), &windows)?;
            fs::write(out.join("streams.csv"), &streams)?;
        } else {
            fs::write(out.join("gaps.csv"), &gaps)?;
            fs::write(out.join("traces.csv"), &traces)?;
        }
    }
    Ok(())
}
