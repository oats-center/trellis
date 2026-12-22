//! Signed gRPC and Trellis Watch with separate caller and provider processes.
mod load;

use anyhow::{bail, ensure, Context, Result};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD as B64, Engine as _};
use ed25519_dalek::{Signature, Signer as _, SigningKey, VerifyingKey};
use futures_util::{stream, StreamExt};
use prost::Message as _;
use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair};
use runtime_trellis::{
    apis::runtime_trellis_runtime_v1::lives::WatchInput,
    apps::runtime_trellis_transfer_caller::{Client, Request},
    participants::runtime_trellis_provider::{Participant, Provider},
    types::Value,
};
use rustix::time::{clock_gettime, ClockId};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::{
    collections::HashSet,
    pin::Pin,
    sync::{Arc, Mutex},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::time::timeout;
use tonic::{
    transport::{
        server::TcpIncoming, Certificate, ClientTlsConfig, Endpoint, Identity, Server,
        ServerTlsConfig,
    },
    Response, Status,
};
use trellis_rs::service::{ServiceConnectOptions, ServiceLifecycle, ServiceRuntimeError};
mod pb {
    include!(concat!(env!("OUT_DIR"), "/control.rs"));
}
use pb::{
    data_client::DataClient,
    data_server::{Data, DataServer},
    Item, Query, Readings,
};

const GROUP_SIZE: usize = 16;
static LONG_WATCH: std::sync::LazyLock<bool> =
    std::sync::LazyLock::new(|| std::env::var("CONTROL_LONG_WATCH").as_deref() == Ok("1"));

fn digest(fields: serde_json::Value) -> [u8; 32] {
    Sha256::digest(fields.to_string()).into()
}
// The request digest and first logical index bind the group to this Watch.
// The JSON array commits to the count, order and boundaries of all members.
fn watch_hash(request: &str, first: usize, values: &[String]) -> [u8; 32] {
    digest(json!(["watch", request, first, values]))
}

fn query_hash(method: &str, q: &Query) -> [u8; 32] {
    digest(json!([
        "query",
        method,
        q.value,
        q.nonce,
        q.timestamp,
        q.proofs
    ]))
}
fn signature(key: &SigningKey, hash: &[u8]) -> String {
    B64.encode(key.sign(hash).to_bytes())
}
fn verify(key: &VerifyingKey, hash: &[u8], proof: &str) -> Result<()> {
    key.verify_strict(hash, &Signature::from_slice(&B64.decode(proof)?)?)?;
    Ok(())
}

struct Producer {
    caller: VerifyingKey,
    key: SigningKey,
    seen: Mutex<HashSet<String>>,
    values: Vec<String>,
}

impl Producer {
    fn authenticate(&self, method: &str, q: &Query) -> Result<String> {
        let hash = query_hash(method, q);
        verify(&self.caller, &hash, &q.signature)?;
        let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis();
        ensure!(now.abs_diff(q.timestamp.parse()?) < 60_000, "bad query");
        ensure!(
            self.seen
                .lock()
                .map_err(|_| anyhow::anyhow!("replay cache poisoned"))?
                .insert(q.nonce.clone()),
            "duplicate nonce"
        );
        Ok(hex::encode(hash))
    }

    fn item(&self, hash: &str, index: usize, value: &str) -> Item {
        Item {
            value: value.to_owned(),
            signature: signature(&self.key, &digest(json!(["item", hash, index, value]))),
        }
    }
}

#[tonic::async_trait]
impl Data for Arc<Producer> {
    async fn echo(&self, request: tonic::Request<Query>) -> Result<Response<Item>, Status> {
        let q = request.into_inner();
        let hash = self
            .authenticate("Echo", &q)
            .map_err(|_| Status::unauthenticated("bad echo"))?;
        Ok(Response::new(self.item(&hash, 0, &q.value)))
    }
    type WatchStream = Pin<Box<dyn tokio_stream::Stream<Item = Result<Readings, Status>> + Send>>;
    async fn watch(
        &self,
        request: tonic::Request<Query>,
    ) -> Result<Response<Self::WatchStream>, Status> {
        let hash = self
            .authenticate("Watch", request.get_ref())
            .map_err(|_| Status::unauthenticated("bad watch"))?;
        let producer = self.clone();
        let proofs = request.get_ref().proofs;
        // "single" is ordinary streaming: one reading in each message.
        let size = if request.get_ref().value == "single" {
            1
        } else {
            GROUP_SIZE
        };
        let items = std::iter::once(0)
            .chain((1..producer.values.len()).step_by(size))
            .map(move |first| {
                let end = if first == 0 {
                    1
                } else {
                    (first + size).min(producer.values.len())
                };
                let values = &producer.values[first..end];
                Ok(Readings {
                    values: values.to_vec(),
                    signature: if proofs {
                        signature(&producer.key, &watch_hash(&hash, first, values))
                    } else {
                        String::new()
                    },
                })
            });
        Ok(Response::new(Box::pin(stream::iter(items))))
    }
}

#[derive(Clone)]
struct Caller {
    key: SigningKey,
    provider: VerifyingKey,
    client: Client,
    core: async_nats::Client,
    grpc: DataClient<tonic::transport::Channel>,
    edge: Option<DataClient<tonic::transport::Channel>>,
    values: Arc<Vec<String>>,
}

impl Caller {
    async fn measure(
        &mut self,
        method: &str,
        path: &str,
        round: i32,
        mut checked: impl FnMut(),
    ) -> Result<[f64; 4]> {
        let watch = method == "Watch";
        let expected = if watch { self.values.len() } else { 1 };
        let value = if watch {
            String::new()
        } else {
            format!("echo{round}")
        };
        let mut count = 0;
        let mut first = Duration::ZERO;
        let mut last = Duration::ZERO;
        let cpu_start = clock_gettime(ClockId::ProcessCPUTime);
        let start = Instant::now();
        let mut check = |text: &str| {
            let wanted = if watch {
                self.values.get(count).context("excess item")?
            } else {
                &value
            };
            ensure!(text == wanted, "unexpected value at {count}");
            count += 1;
            checked();
            if count == 1 {
                first = start.elapsed();
            }
            if count == expected {
                last = start.elapsed();
            }
            Ok::<_, anyhow::Error>(())
        };
        if path == "live" {
            let api = self.client.runtime_trellis_runtime_v1();
            if watch {
                let mut stream = api
                    .watch(&WatchInput {
                        extra: Default::default(),
                    })
                    .await?;
                let mut seq = 0_u64;
                while let Some(item) = stream.next().await {
                    check(&item?.value)?;
                    seq += 1;
                    tracing::trace!(target: "trellis::live::flow", seq, "handoff");
                }
            } else {
                check(
                    &api.echo(&Value {
                        value: value.clone(),
                        extra: Default::default(),
                    })
                    .await?
                    .value,
                )?;
            }
        } else {
            let plain = path == "grpc-plain-edge";
            let single = plain || path == "grpc-single-edge";
            let size = if single { 1 } else { GROUP_SIZE };
            let mut q = Query {
                value: if watch && single {
                    "single".to_owned()
                } else {
                    value.clone()
                },
                nonce: hex::encode({
                    let mut nonce = [0; 16];
                    getrandom::fill(&mut nonce)?;
                    nonce
                }),
                timestamp: SystemTime::now()
                    .duration_since(UNIX_EPOCH)?
                    .as_millis()
                    .to_string(),
                proofs: !plain,
                signature: String::new(),
            };
            let h = query_hash(method, &q);
            let hash = hex::encode(h);
            q.signature = signature(&self.key, &h);
            if path.starts_with("grpc") || path == "core" {
                let channel = if path.ends_with("-edge") {
                    self.edge.as_mut().context("edge not started")?
                } else {
                    &mut self.grpc
                };
                if watch && plain {
                    let mut stream = channel.watch(q).await?.into_inner();
                    while let Some(item) = stream.message().await? {
                        for value in item.values {
                            check(&value)?;
                        }
                    }
                } else if watch {
                    let provider = self.provider;
                    // Run the same ordered verification pipeline for both transports.
                    let replies: <Arc<Producer> as Data>::WatchStream = if path == "core" {
                        let reply = format!("bench.watch.{}", q.nonce);
                        let sub = self.core.subscribe(reply.clone()).await?;
                        self.core
                            .publish_with_reply("bench.request", reply, q.encode_to_vec().into())
                            .await?;
                        Box::pin(
                            sub.take_while(|m| std::future::ready(!m.payload.is_empty()))
                                .map(|m| {
                                    Readings::decode(m.payload)
                                        .map_err(|_| Status::data_loss("invalid group"))
                                }),
                        )
                    } else {
                        Box::pin(channel.watch(q).await?.into_inner())
                    };
                    let mut stream = replies
                        .enumerate()
                        .map(|(group, response)| {
                            // Like Live, verify up to four publications concurrently and
                            // deliver only the verified contiguous prefix.
                            let hash = hash.clone();
                            tokio::spawn(async move {
                                let item = response?;
                                let first = if group == 0 {
                                    0
                                } else {
                                    1 + (group - 1) * size
                                };
                                ensure!(first < expected, "excess group");
                                let size = if first == 0 {
                                    1
                                } else {
                                    size.min(expected - first)
                                };
                                ensure!(item.values.len() == size, "invalid Watch group size");
                                verify(
                                    &provider,
                                    &watch_hash(&hash, first, &item.values),
                                    &item.signature,
                                )?;
                                Ok::<_, anyhow::Error>(item.values)
                            })
                        })
                        .buffered(4);
                    while let Some(group) = stream.next().await {
                        for value in group?? {
                            check(&value)?;
                        }
                    }
                } else {
                    let item = channel.echo(q).await?.into_inner();
                    verify(
                        &self.provider,
                        &digest(json!(["item", hash, 0, item.value])),
                        &item.signature,
                    )?;
                    check(&item.value)?;
                }
            } else {
                bail!("unknown path {path}");
            }
        }
        let elapsed = start.elapsed();
        let cpu = Duration::try_from(clock_gettime(ClockId::ProcessCPUTime) - cpu_start)?;
        ensure!(
            count == expected,
            "expected {expected} values, received {count}"
        );
        Ok([first, last, elapsed, cpu].map(|d| d.as_secs_f64() * 1000.0))
    }
}

fn payloads() -> Vec<String> {
    let (count, width) = if *LONG_WATCH { (16_384, 5) } else { (256, 4) };
    let padding = "x".repeat(128 - width);
    (0..count)
        .map(|i| format!("{i:0width$}{padding}"))
        .collect()
}

async fn start_live(
    options: ServiceConnectOptions<'_>,
    values: Vec<String>,
) -> Result<(
    ServiceLifecycle,
    tokio::task::JoinHandle<Result<(), ServiceRuntimeError>>,
)> {
    let mut service = Participant::connect(options).await?;
    let events = Arc::new(values);
    let mut provider = Provider::new(&mut service);
    let mut api = provider.runtime_trellis_runtime_v1();
    api.register_echo(|_, input| async move { Ok(input) });
    api.register_watch(move |_, _| {
        let events = events.clone();
        stream::iter((0..events.len()).map(move |i| {
            Ok(Value {
                value: events[i].clone(),
                extra: Default::default(),
            })
        }))
    });
    let lifecycle = service.lifecycle();
    let service_task = tokio::spawn(async move { service.run().await });
    ensure!(
        timeout(Duration::from_secs(30), lifecycle.ready()).await?,
        "provider stopped before ready"
    );
    Ok((lifecycle, service_task))
}

// Only exchanged over a private pipe between the benchmark processes.
#[derive(serde::Serialize, serde::Deserialize)]
struct GrpcEndpoint {
    addr: std::net::SocketAddr,
    ca: String,
    cert: String,
    key: String,
}

async fn start_grpc(
    producer: Arc<Producer>,
    edge_dir: Option<&std::path::Path>,
) -> Result<(
    GrpcEndpoint,
    tokio::task::JoinHandle<Result<(), tonic::transport::Error>>,
)> {
    let mut params = CertificateParams::default();
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let root = KeyPair::generate()?;
    let ca = params.self_signed(&root)?.pem();
    let issuer = Issuer::new(params, root);
    let issue = |host: &str| -> Result<(String, String)> {
        let key = KeyPair::generate()?;
        let mut params = CertificateParams::new(vec![host.to_owned()])?;
        params
            .distinguished_name
            .push(rcgen::DnType::CommonName, host);
        let cert = params.signed_by(&key, &issuer)?;
        Ok((cert.pem(), key.serialize_pem()))
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let (cert, key) = issue("localhost")?;
    let (client_cert, client_key) = issue("client")?;
    if let Some(dir) = edge_dir {
        std::fs::create_dir(dir)?;
        for (name, data) in [
            ("ca.pem", &ca),
            ("server.pem", &cert),
            ("server.key", &key),
            ("client.pem", &client_cert),
            ("client.key", &client_key),
        ] {
            std::fs::write(dir.join(name), data)?;
        }
    }
    let server = Server::builder()
        .tls_config(
            ServerTlsConfig::new()
                .identity(Identity::from_pem(cert, key))
                .client_ca_root(Certificate::from_pem(&ca)),
        )?
        .add_service(DataServer::new(producer));
    // serve_with_incoming bypasses tonic's normal TCP_NODELAY setting.
    // Allow the earlier control's socket behavior for paired measurements.
    let nodelay = match std::env::var("CONTROL_GRPC_NODELAY").as_deref() {
        Ok("0") => false,
        Ok("1") | Err(std::env::VarError::NotPresent) => true,
        _ => bail!("CONTROL_GRPC_NODELAY must be 0 or 1"),
    };
    let incoming = TcpIncoming::from(listener).with_nodelay(Some(nodelay));
    let grpc_server = tokio::spawn(server.serve_with_incoming(incoming));

    Ok((
        GrpcEndpoint {
            addr,
            ca,
            cert: client_cert,
            key: client_key,
        },
        grpc_server,
    ))
}

impl GrpcEndpoint {
    async fn connect_edge(
        mut self,
        bin: &std::ffi::OsStr,
        dir: &std::path::Path,
    ) -> Result<(DataClient<tonic::transport::Channel>, tokio::process::Child)> {
        use tokio::io::{AsyncBufReadExt, BufReader};
        let mut child = tokio::process::Command::new(bin)
            .arg(dir)
            .arg(format!("https://{}", self.addr))
            .arg("grpc")
            .stdout(std::process::Stdio::piped())
            .kill_on_drop(true)
            .spawn()?;
        let mut lines = BufReader::new(child.stdout.take().context("proxy stdout")?).lines();
        let port = timeout(Duration::from_secs(10), lines.next_line())
            .await??
            .context("proxy exited")?
            .parse()?;
        self.addr.set_port(port);
        Ok((self.connect().await?, child))
    }

    async fn connect(&self) -> Result<DataClient<tonic::transport::Channel>> {
        let channel = Endpoint::from_shared(format!("https://{}", self.addr))?
            .tls_config(
                ClientTlsConfig::new()
                    .domain_name("localhost")
                    .ca_certificate(Certificate::from_pem(&self.ca))
                    .identity(Identity::from_pem(&self.cert, &self.key)),
            )?
            .connect()
            .await?;
        Ok(DataClient::new(channel))
    }
}

fn main() -> Result<()> {
    let mode = std::env::args().nth(1).context("choose load")?;
    if std::env::var_os("CONTROL_WRITES").is_some() {
        use tracing_subscriber::prelude::*;
        ensure!(
            std::env::var_os("CONTROL_TRACE").is_none(),
            "measure writes separately from tracing"
        );
        tracing_subscriber::registry()
            .with(load::NatsTurns)
            .try_init()?;
    } else if std::env::var_os("CONTROL_END").is_some() {
        use tracing_subscriber::{filter::Targets, fmt, prelude::*};
        tracing_subscriber::registry()
            .with(
                fmt::layer()
                    .without_time()
                    .with_ansi(false)
                    .with_writer(std::io::stderr)
                    .with_filter(
                        Targets::new().with_target("trellis::live::close", tracing::Level::TRACE),
                    ),
            )
            .try_init()?;
    } else if std::env::var_os("CONTROL_TRACE").is_some() {
        // Linux CLOCK_MONOTONIC is shared by the caller and its provider child.
        use tracing_subscriber::{filter::Targets, fmt, prelude::*};
        let timer: fn(&mut fmt::format::Writer<'_>) -> std::fmt::Result = |writer| {
            let ts = clock_gettime(ClockId::Monotonic);
            write!(writer, "{}{:09}", ts.tv_sec, ts.tv_nsec)
        };
        tracing_subscriber::registry()
            .with(
                fmt::layer()
                    .with_timer(timer)
                    .with_writer(std::io::stderr)
                    .with_filter(
                        Targets::new().with_target("trellis::live::flow", tracing::Level::TRACE),
                    ),
            )
            .try_init()?;
    }
    let mut builder = match mode.as_str() {
        "load" | "load-provider" => {
            // The provider inherits the same scheduling policy as the caller.
            let mut builder = match std::env::var("CONTROL_TOKIO").as_deref() {
                Ok("current") => tokio::runtime::Builder::new_current_thread(),
                workers => {
                    let count = match workers {
                        Err(std::env::VarError::NotPresent) => 4,
                        Ok(n) => n.parse::<std::num::NonZeroUsize>()?.get(),
                        Err(err) => bail!("{err}"),
                    };
                    let mut b = tokio::runtime::Builder::new_multi_thread();
                    b.worker_threads(count);
                    b
                }
            };
            if let Some(interval) = std::env::var_os("CONTROL_EVENT_INTERVAL") {
                let ticks = interval
                    .to_str()
                    .context("invalid event interval")?
                    .parse::<std::num::NonZeroU32>()?;
                builder.event_interval(ticks.get());
            }
            builder
        }
        _ => bail!("choose load"),
    };
    let runtime = builder.enable_all().build()?;
    match mode.as_str() {
        "load" => runtime.block_on(load::run()),
        "load-provider" => runtime.block_on(load::provide()),
        _ => unreachable!(),
    }
}
