//! Live acceptance tests for the external Rust testkit.
//!
//! These tests are explicitly selected by the fixture's `live` target and run
//! against production runtime and NATS processes. They never start
//! infrastructure during compilation or documentation generation.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use futures_util::StreamExt;
use trellis_rs::client::EventSubscribeOptions;
use trellis_rs::service::ServerError;
use trellis_test_fixture::apps::trellis_test_fixture_caller::{
    Client as CallerClient, Request as CallerRequest,
};
use trellis_test_fixture::apps::trellis_test_fixture_restricted_caller::Request as RestrictedCallerRequest;
use trellis_test_fixture::participants::trellis_test_fixture_provider::{
    Participant as ProviderParticipant, Provider,
};
use trellis_test_fixture::participants::trellis_test_fixture_unsupported_device::Participant as UnsupportedDeviceParticipant;
use trellis_test_fixture::types::Value;
use trellis_testkit::{TrellisTestErrorKind, TrellisTestRuntime};

/// An ordinary downstream builder serves its bundled apps and permits real administration.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bare_builder_serves_embedded_apps_and_installs_a_participant() {
    let mut runtime = TrellisTestRuntime::builder()
        .start()
        .await
        .expect("bare builder");
    let http = runtime
        .https_client_builder()
        .no_proxy()
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap();
    for (origin, route) in [(runtime.console_url(), "/console")] {
        let response = http
            .get(format!("{origin}{route}"))
            .send()
            .await
            .expect("embedded app request");
        assert!(
            response.status().is_success(),
            "embedded app {route}: {}",
            response.status()
        );
        assert!(response
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .unwrap()
            .to_str()
            .unwrap()
            .starts_with("text/html"));
        assert!(
            !response.bytes().await.unwrap().is_empty(),
            "embedded app must have a response body"
        );
    }
    runtime
        .register_service::<ProviderParticipant>("installed-provider")
        .await
        .expect("real generated administration RPC");
    runtime.shutdown().await.expect("orderly shutdown");
}

/// A running provider service plus the count of executed Echo handlers.
struct ProviderFixture {
    task: tokio::task::JoinHandle<Result<(), trellis_rs::service::ServiceRuntimeError>>,
    calls: Arc<AtomicUsize>,
}

/// Consumer-first registration installs the API before any provider exists.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn consumer_first_registration_accepts_consumed_apis_and_calls_later_provider() {
    use trellis_test_fixture::participants::trellis_test_fixture_consumer::Participant as Consumer;
    let mut runtime = TrellisTestRuntime::builder().start().await.unwrap();
    let identity = runtime
        .register_service::<Consumer>("consumer first")
        .await
        .unwrap();
    let consumer = Consumer::connect(identity.connect_options()).await.unwrap();
    let api = trellis_test_fixture::apis::trellis_test_fixture_echo_v1::Client::from_generated(
        consumer.generated_client(),
    );
    let task = tokio::spawn(async move { consumer.run().await });
    let provider = start_provider(&mut runtime, "later provider").await;
    let input = value("consumer registered first");
    // The provider subscribes after `run` starts; until then the call has no
    // responder and executes no handler.
    let reply = tokio::time::timeout(Duration::from_secs(20), async {
        let mut readiness = tokio::time::interval(Duration::from_millis(100));
        loop {
            readiness.tick().await;
            match api.echo(&input).await {
                Ok(reply) => break reply,
                Err(trellis_rs::client::CallError::ServiceUnavailable(_)) => {}
                Err(error) => panic!("consumer call failed: {error:?}"),
            }
        }
    })
    .await
    .expect("the later provider serves the consumer");
    assert_eq!(reply.value, input.value);
    assert_eq!(provider.calls.load(Ordering::SeqCst), 1);
    drop(api);
    task.abort();
    let _ = task.await;
    provider.task.abort();
    let _ = provider.task.await;
    runtime.shutdown().await.unwrap();
}

/// Registers and runs a Provider whose Echo handler publishes `Observed`.
async fn start_provider(runtime: &mut TrellisTestRuntime, name: &str) -> ProviderFixture {
    let identity = runtime
        .register_service::<ProviderParticipant>(name)
        .await
        .expect("register provider");
    let mut service = ProviderParticipant::connect(identity.connect_options())
        .await
        .expect("connect provider");
    let calls = Arc::new(AtomicUsize::new(0));
    {
        let publisher =
            trellis_test_fixture::apis::trellis_test_fixture_echo_v1::Client::from_generated(
                service.generated_client(),
            );
        let handler_calls = Arc::clone(&calls);
        let mut provider = Provider::new(&mut service);
        provider
            .trellis_test_fixture_echo_v1()
            .register_echo(move |_context, input| {
                let publisher = publisher.clone();
                let handler_calls = Arc::clone(&handler_calls);
                async move {
                    handler_calls.fetch_add(1, Ordering::SeqCst);
                    publisher
                        .publish_observed(&input)
                        .await
                        .map_err(|error| ServerError::Internal(error.to_string()))?;
                    Ok(input)
                }
            });
    }
    let task = tokio::spawn(async move { service.run().await });
    ProviderFixture { task, calls }
}

fn value(text: &str) -> Value {
    Value {
        value: text.to_owned(),
        extra: Default::default(),
    }
}

/// Parses the loopback port out of an endpoint URL such as `nats://127.0.0.1:4222`.
fn endpoint_port(url: &str) -> u16 {
    url.rsplit(':')
        .next()
        .and_then(|port| port.parse().ok())
        .unwrap_or_else(|| panic!("endpoint URL has no port: {url}"))
}

/// Polls until nothing accepts a loopback TCP connection on `port`.
async fn wait_until_no_listener(port: u16, timeout: Duration) -> bool {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .is_err()
        {
            return true;
        }
        if tokio::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Runs a child test process with an explicit populated profile, without
/// mutating this process's environment.
async fn run_profile_child(child_name: &str, label: &str) -> std::path::PathBuf {
    let exe = std::env::current_exe().expect("current test executable");
    let unique = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock after epoch")
        .as_nanos();
    let profile = std::env::temp_dir().join(format!(
        "trellis-test-profile-{label}-{}-{unique}",
        std::process::id()
    ));
    std::fs::create_dir_all(profile.join("trellis")).expect("create profile");
    std::fs::write(
        profile.join("trellis").join("admin-session.json"),
        b"sentinel-admin-session",
    )
    .expect("write profile sentinel");
    let status = tokio::process::Command::new(exe)
        .args(["--exact", child_name, "--ignored", "--nocapture"])
        .env("TRELLIS_TEST_PROFILE_HOME", &profile)
        .status()
        .await
        .expect("run child test process");
    assert!(status.success(), "the profile child process must succeed");
    profile
}

/// A request that violates the contract's declared bounds is rejected before the
/// Rust provider's handler runs; the generated input type alone cannot tell.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_request_violating_declared_bounds_never_reaches_the_handler() {
    use trellis_test_fixture::{NonEmpty, Strict};
    let mut runtime = TrellisTestRuntime::builder()
        .start()
        .await
        .expect("start runtime");
    let identity = runtime
        .register_service::<ProviderParticipant>("strict provider")
        .await
        .expect("register provider");
    let mut service = ProviderParticipant::connect(identity.connect_options())
        .await
        .expect("connect provider");
    let calls = Arc::new(AtomicUsize::new(0));
    {
        let handler_calls = Arc::clone(&calls);
        Provider::new(&mut service)
            .trellis_test_fixture_echo_v1()
            .register_strict(move |_context, input| {
                handler_calls.fetch_add(1, Ordering::SeqCst);
                async move { Ok(input) }
            });
    }
    let task = tokio::spawn(async move { service.run().await });
    let caller_identity = runtime
        .register_client::<CallerRequest>("caller")
        .await
        .expect("register caller");
    let caller = CallerClient::from_generated(
        trellis_rs::generated::Client::connect_user(caller_identity.connect_options())
            .await
            .expect("connect caller"),
    );
    let api = caller.trellis_test_fixture_echo_v1();
    let strict = |text: &str| Strict {
        value: NonEmpty(text.to_owned()),
        extra: Default::default(),
    };
    // `Strict.value` declares min_length=1.
    let error = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            match api.strict(&strict("")).await {
                Err(trellis_rs::client::CallError::ServiceUnavailable(_)) => {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                other => break other.expect_err("an empty value is rejected"),
            }
        }
    })
    .await
    .expect("the provider answers");
    match &error {
        trellis_rs::client::CallError::Remote(payload) => {
            assert_eq!(payload.error_type(), Some("ValidationError"), "{error}");
        }
        other => panic!("expected a validation error, got {other:?}"),
    }
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(api.strict(&strict("ok")).await.unwrap().value.0, "ok");
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    task.abort();
    let _ = task.await;
    runtime.shutdown().await.unwrap();
}

/// T04: a real runtime bootstraps, authenticates, registers a Provider and
/// Caller, performs the typed RPC, and receives the real typed event.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn t04_real_rpc_and_event_between_provider_and_caller() {
    let mut runtime = TrellisTestRuntime::builder()
        .start()
        .await
        .expect("start runtime");
    let provider = start_provider(&mut runtime, "provider").await;
    let caller_identity = runtime
        .register_client::<CallerRequest>("caller")
        .await
        .expect("register caller");

    let caller = CallerClient::from_generated(
        trellis_rs::generated::Client::connect_user(caller_identity.connect_options())
            .await
            .expect("connect caller"),
    );
    let api = caller.trellis_test_fixture_echo_v1();
    let mut events = api
        .subscribe_observed(EventSubscribeOptions::ephemeral())
        .await
        .expect("subscribe to Observed");

    let output = api.echo(&value("hello")).await.expect("call Echo");
    assert_eq!(output.value, "hello");

    let observed = tokio::time::timeout(Duration::from_secs(10), events.next())
        .await
        .expect("event arrives before the timeout")
        .expect("event stream yields an item")
        .expect("event decodes");
    assert_eq!(observed.value, "hello");
    assert_eq!(provider.calls.load(Ordering::SeqCst), 1);

    drop(events);
    drop(api);
    drop(caller);
    provider.task.abort();
    let _ = provider.task.await;
    runtime.shutdown().await.expect("shutdown runtime");
}

/// Broker publish access is not authority to emit a generated typed Event.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ephemeral_events_authenticate_before_yielding_typed_payloads() {
    use trellis_rs::client::{ServiceConnectWithContractOptions, TrellisClient};
    use trellis_test_fixture::apis::trellis_test_fixture_echo_v1::events::Observed;

    let mut runtime = TrellisTestRuntime::builder().start().await.unwrap();
    let identity = runtime
        .register_service::<ProviderParticipant>("event-auth-provider")
        .await
        .unwrap();
    let server =
        trellis_rs::auth::discover_native_oauth(runtime.trellis_url(), &runtime.trust_roots())
            .await
            .unwrap();
    let provider =
        TrellisClient::connect_service_with_contract(ServiceConnectWithContractOptions {
            nats_servers: server.nats_servers,
            trust: server.trust,
            participant_id: identity.participant_id(),
            provisioned_identity_seed_base64url: identity.seed(),
            name: Some(identity.name()),
            timeout_ms: 10_000,
        })
        .await
        .unwrap();
    let identity = runtime
        .register_client::<CallerRequest>("event-auth-caller")
        .await
        .unwrap();
    let caller = CallerClient::from_generated(
        trellis_rs::generated::Client::connect_user(identity.connect_options())
            .await
            .unwrap(),
    );
    let api = caller.trellis_test_fixture_echo_v1();
    let broker = async_nats::ConnectOptions::with_credentials(
        &runtime
            .nats_creds(trellis_testkit::TestNatsUser::Trellis)
            .await
            .unwrap(),
    )
    .unwrap()
    .add_root_certificates(runtime.trust_roots()[0].clone())
    .connect(runtime.nats_url())
    .await
    .unwrap();
    let mut captured = broker.subscribe(Observed::SUBJECT).await.unwrap();
    broker.flush().await.unwrap();
    let mut events = api
        .subscribe_observed(EventSubscribeOptions::ephemeral())
        .await
        .unwrap();
    provider
        .publish::<Observed>(&value("genuine-before"))
        .await
        .unwrap();
    let original = tokio::time::timeout(Duration::from_secs(10), captured.next())
        .await
        .unwrap()
        .unwrap();
    let headers = original.headers.unwrap();
    let event: trellis_protocol::SessionEvent =
        serde_json::from_str(headers.get("Trellis-Session-Event").unwrap().as_str()).unwrap();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(10), events.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .value,
        "genuine-before"
    );

    broker
        .publish(
            Observed::SUBJECT,
            serde_json::to_vec(&value("unsigned")).unwrap().into(),
        )
        .await
        .unwrap();
    broker
        .publish_with_headers(
            Observed::SUBJECT,
            headers.clone(),
            serde_json::to_vec(&value("tampered")).unwrap().into(),
        )
        .await
        .unwrap();

    let rogue_identity = runtime
        .register_client::<CallerRequest>("event-auth-nonpublisher")
        .await
        .unwrap();
    let rogue = TrellisClient::connect_user(rogue_identity.connect_options())
        .await
        .unwrap();
    let rogue_context = rogue.authorization_context().unwrap().unwrap().context;
    let rogue_api = rogue_context
        .unsigned
        .apis
        .iter()
        .find(|api| api.api_id == Observed::API_ID)
        .unwrap();
    let mut unauthorized = event.clone();
    unauthorized.authority_digest = rogue_context.digest().unwrap();
    unauthorized.api_generation = rogue_api.generation;
    unauthorized.accepted_revision = rogue_api.accepted_revision;
    let mut wrong_generation = event.clone();
    wrong_generation.api_generation = trellis_protocol::U64s::new(event.api_generation.get() + 1);

    let mut foreign_runtime = TrellisTestRuntime::builder().start().await.unwrap();
    let foreign_identity = foreign_runtime
        .register_service::<ProviderParticipant>("foreign-event-provider")
        .await
        .unwrap();
    let foreign_server = trellis_rs::auth::discover_native_oauth(
        foreign_runtime.trellis_url(),
        &foreign_runtime.trust_roots(),
    )
    .await
    .unwrap();
    let foreign_provider =
        TrellisClient::connect_service_with_contract(ServiceConnectWithContractOptions {
            nats_servers: foreign_server.nats_servers,
            trust: foreign_server.trust,
            participant_id: foreign_identity.participant_id(),
            provisioned_identity_seed_base64url: foreign_identity.seed(),
            name: Some(foreign_identity.name()),
            timeout_ms: 10_000,
        })
        .await
        .unwrap();
    let foreign_context = foreign_provider
        .authorization_context()
        .unwrap()
        .unwrap()
        .context;
    let foreign_api = foreign_context
        .unsigned
        .apis
        .iter()
        .find(|api| api.api_id == Observed::API_ID)
        .unwrap();
    let mut wrong_installation = event.clone();
    wrong_installation.authority_digest = foreign_context.digest().unwrap();
    wrong_installation.api_generation = foreign_api.generation;
    wrong_installation.accepted_revision = foreign_api.accepted_revision;

    // These proofs are authentic: only publish eligibility, generation, or selected
    // installation is wrong. All injections share one subject and broker carrier.
    for (mut publication, signer, text) in [
        (unauthorized, rogue.auth(), "unauthorized"),
        (wrong_generation, provider.auth(), "wrong-generation"),
        (
            wrong_installation,
            foreign_provider.auth(),
            "wrong-installation",
        ),
    ] {
        let prepared = trellis_rs::client::prepare_event::<Observed>(&value(text)).unwrap();
        publication.event_id = prepared.event_id().to_owned();
        publication.event_time = prepared.event_time().to_owned();
        let mut injected = headers.clone();
        injected.insert(
            "authorization-context",
            publication.authority_digest.as_str(),
        );
        injected.insert("session-key", signer.session_key.as_str());
        injected.insert("Nats-Msg-Id", publication.event_id.as_str());
        injected.insert("Trellis-Event-Time", publication.event_time.as_str());
        injected.insert(
            "Trellis-Session-Event",
            serde_json::to_string(&publication).unwrap(),
        );
        injected.insert(
            "proof",
            signer
                .create_event_proof(&publication, prepared.payload())
                .unwrap()
                .as_str(),
        );
        broker
            .publish_with_headers(Observed::SUBJECT, injected, prepared.payload_bytes())
            .await
            .unwrap();
    }
    broker.flush().await.unwrap();
    provider
        .publish::<Observed>(&value("genuine-after"))
        .await
        .unwrap();
    let received = tokio::time::timeout(Duration::from_secs(10), events.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .value;

    drop(events);
    drop(captured);
    broker.drain().await.unwrap();
    drop(caller);
    drop(rogue);
    drop(provider);
    drop(foreign_provider);
    foreign_runtime.shutdown().await.unwrap();
    runtime.shutdown().await.unwrap();
    assert_eq!(received, "genuine-after");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ephemeral_service_listener_drops_poison_payload_and_keeps_serving() {
    use runtime_trellis::apis::runtime_trellis_events_v1::events::Alpha;
    use runtime_trellis::participants::runtime_trellis_event_client::Participant as EventClient;
    use runtime_trellis::participants::runtime_trellis_event_subscriber_service::Participant as EventSubscriber;
    use runtime_trellis::types::Sample;
    use trellis_rs::client::{ServiceConnectWithContractOptions, TrellisClient};
    use trellis_rs::service::{ServiceEventListenOptions, ServiceEventListenerMode, ServicePhase};

    let mut runtime = TrellisTestRuntime::builder().start().await.unwrap();
    let sub_identity = runtime
        .register_service::<EventSubscriber>("ephemeral-poison-subscriber")
        .await
        .unwrap();
    let pub_identity = runtime
        .register_service::<EventClient>("ephemeral-poison-publisher")
        .await
        .unwrap();
    let server =
        trellis_rs::auth::discover_native_oauth(runtime.trellis_url(), &runtime.trust_roots())
            .await
            .unwrap();
    let subscriber = EventSubscriber::connect(sub_identity.connect_options())
        .await
        .unwrap();
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let _listener = subscriber
        .listen_event::<Alpha, _, _>(
            move |event, _| {
                let tx = tx.clone();
                async move {
                    let _ = tx.send(event.value);
                    Ok(())
                }
            },
            ServiceEventListenOptions {
                mode: ServiceEventListenerMode::Ephemeral,
                group: None,
            },
        )
        .await
        .unwrap();
    let lifecycle = subscriber.lifecycle();
    let run = tokio::spawn(subscriber.run());
    assert!(lifecycle.ready().await);

    let publisher =
        TrellisClient::connect_service_with_contract(ServiceConnectWithContractOptions {
            nats_servers: server.nats_servers,
            trust: server.trust,
            participant_id: pub_identity.participant_id(),
            provisioned_identity_seed_base64url: pub_identity.seed(),
            name: Some(pub_identity.name()),
            timeout_ms: 10_000,
        })
        .await
        .unwrap();
    let broker = async_nats::ConnectOptions::with_credentials(
        &runtime
            .nats_creds(trellis_testkit::TestNatsUser::Trellis)
            .await
            .unwrap(),
    )
    .unwrap()
    .add_root_certificates(runtime.trust_roots()[0].clone())
    .connect(runtime.nats_url())
    .await
    .unwrap();
    let mut captured = broker.subscribe(Alpha::SUBJECT).await.unwrap();
    broker.flush().await.unwrap();

    publisher
        .publish::<Alpha>(&Sample {
            site: "ephem".into(),
            value: "before".into(),
            extra: Default::default(),
        })
        .await
        .unwrap();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(10), rx.recv())
            .await
            .unwrap()
            .as_deref(),
        Some("before")
    );
    let captured_msg = tokio::time::timeout(Duration::from_secs(10), captured.next())
        .await
        .unwrap()
        .unwrap();
    let mut headers = captured_msg.headers.unwrap();
    let mut publication: trellis_protocol::SessionEvent =
        serde_json::from_str(headers.get("Trellis-Session-Event").unwrap().as_str()).unwrap();

    let poison = b"{not json";
    let template = trellis_rs::client::prepare_event::<Alpha>(&Sample {
        site: "ephem".into(),
        value: "template".into(),
        extra: Default::default(),
    })
    .unwrap();
    publication.event_id = template.event_id().to_owned();
    publication.event_time = template.event_time().to_owned();
    headers.insert("Nats-Msg-Id", publication.event_id.as_str());
    headers.insert("Trellis-Event-Time", publication.event_time.as_str());
    headers.insert(
        "Trellis-Session-Event",
        serde_json::to_string(&publication).unwrap(),
    );
    headers.insert(
        "proof",
        publisher
            .auth()
            .create_event_proof(&publication, poison)
            .unwrap()
            .as_str(),
    );
    broker
        .publish_with_headers(Alpha::SUBJECT, headers, poison.to_vec().into())
        .await
        .unwrap();
    broker.flush().await.unwrap();

    publisher
        .publish::<Alpha>(&Sample {
            site: "ephem".into(),
            value: "after".into(),
            extra: Default::default(),
        })
        .await
        .unwrap();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(10), rx.recv())
            .await
            .unwrap()
            .as_deref(),
        Some("after")
    );
    assert!(!run.is_finished());
    assert_eq!(lifecycle.phase(), ServicePhase::Serving);

    lifecycle.stop();
    run.await.unwrap().unwrap();
    assert_eq!(lifecycle.phase(), ServicePhase::Stopped);
    drop(_listener);
    drop(captured);
    broker.drain().await.unwrap();
    drop(publisher);
    runtime.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn durable_replay_listener_terms_malformed_envelope_and_keeps_serving() {
    use runtime_trellis::apis::runtime_trellis_events_v1::events::Alpha;
    use runtime_trellis::participants::runtime_trellis_event_client::Participant as EventClient;
    use runtime_trellis::participants::runtime_trellis_event_service::Participant as EventService;
    use runtime_trellis::types::Sample;
    use trellis_rs::client::{ServiceConnectWithContractOptions, TrellisClient};
    use trellis_rs::service::{ServiceEventListenOptions, ServicePhase};

    let mut runtime = TrellisTestRuntime::builder().start().await.unwrap();
    let sub_identity = runtime
        .register_service::<EventService>("durable-replay-poison")
        .await
        .unwrap();
    let pub_identity = runtime
        .register_service::<EventClient>("durable-replay-publisher")
        .await
        .unwrap();
    let server =
        trellis_rs::auth::discover_native_oauth(runtime.trellis_url(), &runtime.trust_roots())
            .await
            .unwrap();
    let subscriber = EventService::connect(sub_identity.connect_options())
        .await
        .unwrap();
    let consumer_binding = subscriber
        .resources()
        .event_consumers
        .get("events")
        .expect("events consumer binding")
        .clone();
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let _listener = subscriber
        .listen_event::<Alpha, _, _>(
            move |event, _| {
                let tx = tx.clone();
                async move {
                    let _ = tx.send(event.value);
                    Ok(())
                }
            },
            ServiceEventListenOptions::default(),
        )
        .await
        .unwrap();
    let lifecycle = subscriber.lifecycle();
    let run = tokio::spawn(subscriber.run());
    assert!(lifecycle.ready().await);

    let broker = async_nats::ConnectOptions::with_credentials(
        &runtime
            .nats_creds(trellis_testkit::TestNatsUser::Trellis)
            .await
            .unwrap(),
    )
    .unwrap()
    .add_root_certificates(runtime.trust_roots()[0].clone())
    .connect(runtime.nats_url())
    .await
    .unwrap();
    let js = async_nats::jetstream::new(broker.clone());
    let replay_stream = js
        .get_stream(&consumer_binding.replay_binding.stream)
        .await
        .unwrap();
    let mut replay_consumer: async_nats::jetstream::consumer::PullConsumer = replay_stream
        .get_consumer(&consumer_binding.replay_binding.consumer_name)
        .await
        .unwrap();
    let filter_subject = replay_consumer
        .info()
        .await
        .unwrap()
        .config
        .filter_subjects
        .first()
        .expect("replay consumer filter subject")
        .clone();
    let poison_subject = format!(
        "{}.{}.1",
        filter_subject.trim_end_matches(".>"),
        ulid::Ulid::generate()
    );
    let published = js
        .publish(
            poison_subject,
            b"{malformed replay envelope".to_vec().into(),
        )
        .await
        .unwrap()
        .await
        .unwrap();

    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let info = replay_consumer.info().await.unwrap();
            if info.delivered.stream_sequence >= published.sequence && info.num_ack_pending == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("malformed replay envelope was terminated");

    assert!(!run.is_finished());
    assert_eq!(lifecycle.phase(), ServicePhase::Serving);

    let publisher =
        TrellisClient::connect_service_with_contract(ServiceConnectWithContractOptions {
            nats_servers: server.nats_servers,
            trust: server.trust,
            participant_id: pub_identity.participant_id(),
            provisioned_identity_seed_base64url: pub_identity.seed(),
            name: Some(pub_identity.name()),
            timeout_ms: 10_000,
        })
        .await
        .unwrap();
    publisher
        .publish::<Alpha>(&Sample {
            site: "durable".into(),
            value: "after-poison-replay".into(),
            extra: Default::default(),
        })
        .await
        .unwrap();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(10), rx.recv())
            .await
            .unwrap()
            .as_deref(),
        Some("after-poison-replay")
    );
    assert!(!run.is_finished());
    assert_eq!(lifecycle.phase(), ServicePhase::Serving);

    lifecycle.stop();
    run.await.unwrap().unwrap();
    assert_eq!(lifecycle.phase(), ServicePhase::Stopped);
    drop(_listener);
    drop(publisher);
    broker.drain().await.unwrap();
    runtime.shutdown().await.unwrap();
}

/// T06: two providers registered under different names keep distinct
/// deployment and instance identities.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn t06_two_providers_have_distinct_deployments() {
    let mut runtime = TrellisTestRuntime::builder()
        .start()
        .await
        .expect("start runtime");
    let first = runtime
        .register_service::<ProviderParticipant>("provider-a")
        .await
        .expect("register first provider");
    // A second deployment of the same API has to be acknowledged.
    let second = runtime
        .register_service_sharing_apis::<ProviderParticipant>("provider-b")
        .await
        .expect("register second provider");

    assert_ne!(first.deployment_id(), second.deployment_id());
    assert_ne!(first.instance_id(), second.instance_id());
    assert_eq!(first.participant_id(), second.participant_id());

    runtime.shutdown().await.expect("shutdown runtime");
}

/// T08: a caller without Echo permission is denied by the real server and the
/// provider handler never runs.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn t08_restricted_caller_is_denied() {
    let mut runtime = TrellisTestRuntime::builder()
        .start()
        .await
        .expect("start runtime");
    let provider = start_provider(&mut runtime, "provider").await;
    let restricted = runtime
        .register_client::<RestrictedCallerRequest>("restricted")
        .await
        .expect("register restricted caller");

    let client = trellis_rs::generated::Client::connect_user(restricted.connect_options())
        .await
        .expect("connect restricted caller");
    let api =
        trellis_test_fixture::apis::trellis_test_fixture_echo_v1::Client::from_generated(client);
    let result = api.echo(&value("denied")).await;
    assert!(result.is_err(), "restricted caller must be denied");
    assert_eq!(
        provider.calls.load(Ordering::SeqCst),
        0,
        "the provider handler must not run for a denied call"
    );

    provider.task.abort();
    let _ = provider.task.await;
    runtime.shutdown().await.expect("shutdown runtime");
}

/// T10: unsupported participant kinds fail before provisioning.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn t10_unsupported_participant_kind_is_rejected() {
    let mut runtime = TrellisTestRuntime::builder()
        .start()
        .await
        .expect("start runtime");
    let error = runtime
        .register_service::<UnsupportedDeviceParticipant>("device")
        .await
        .expect_err("device must be rejected as a service");
    assert_eq!(
        error.kind(),
        TrellisTestErrorKind::UnsupportedParticipantKind
    );
    runtime.shutdown().await.expect("shutdown runtime");
}

/// T09: duplicate registration names fail deterministically.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn t09_duplicate_names_are_rejected() {
    let mut runtime = TrellisTestRuntime::builder()
        .start()
        .await
        .expect("start runtime");
    runtime
        .register_service::<ProviderParticipant>("provider")
        .await
        .expect("register provider");
    let error = runtime
        .register_service::<ProviderParticipant>("provider")
        .await
        .expect_err("duplicate name must be rejected");
    assert_eq!(error.kind(), TrellisTestErrorKind::DuplicateName);
    runtime.shutdown().await.expect("shutdown runtime");
}

/// T14: shutdown releases the real HTTP and managed-NATS listeners, is
/// idempotent, and refuses further registration with `RuntimeStopped`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn t14_shutdown_is_idempotent() {
    let mut runtime = TrellisTestRuntime::builder()
        .start()
        .await
        .expect("start runtime");
    let endpoints = [
        runtime.trellis_url().to_owned(),
        runtime.nats_url().to_owned(),
        runtime.websocket_url().to_owned(),
        runtime.monitor_url().to_owned(),
    ];
    runtime.shutdown().await.expect("first shutdown");
    runtime.shutdown().await.expect("second shutdown");
    for url in &endpoints {
        let port = endpoint_port(url);
        assert!(
            wait_until_no_listener(port, Duration::from_secs(15)).await,
            "endpoint {url} must stop listening after shutdown"
        );
    }
    let error = runtime
        .register_service::<ProviderParticipant>("after-shutdown")
        .await
        .expect_err("installing after shutdown must fail");
    assert_eq!(
        error.kind(),
        TrellisTestErrorKind::RuntimeStopped,
        "a stopped runtime must report RuntimeStopped, not a cached success"
    );
}

/// T07: eight independent runtimes run concurrently in one Rust test process,
/// remain live together behind a barrier, and never cross nonce-bearing typed
/// calls or events. No caller-specified ports.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn t07_eight_concurrent_runtimes_are_isolated() {
    use tokio::sync::Barrier;

    let barrier = Arc::new(Barrier::new(8));
    let mut handles = tokio::task::JoinSet::new();
    for index in 0..8u32 {
        let barrier = Arc::clone(&barrier);
        handles.spawn(async move {
            let mut runtime = TrellisTestRuntime::builder()
                .start()
                .await
                .expect("start runtime");
            let provider = start_provider(&mut runtime, "provider").await;
            let caller_identity = runtime
                .register_client::<CallerRequest>("caller")
                .await
                .expect("register caller");
            let caller = CallerClient::from_generated(
                trellis_rs::generated::Client::connect_user(caller_identity.connect_options())
                    .await
                    .expect("connect caller"),
            );
            let api = caller.trellis_test_fixture_echo_v1();
            let mut events = api
                .subscribe_observed(EventSubscribeOptions::ephemeral())
                .await
                .expect("subscribe to Observed");

            // Every runtime is fully live and idle until all eight arrive here.
            barrier.wait().await;

            let nonce = format!("runtime-nonce-{index}");
            let output = api.echo(&value(&nonce)).await.expect("call Echo");
            assert_eq!(output.value, nonce, "RPC must return this runtime's nonce");
            let observed = tokio::time::timeout(Duration::from_secs(15), events.next())
                .await
                .expect("event arrives before the timeout")
                .expect("event stream yields an item")
                .expect("event decodes");
            assert_eq!(
                observed.value, nonce,
                "event must carry this runtime's nonce"
            );
            assert_eq!(provider.calls.load(Ordering::SeqCst), 1);

            // Stay live until every runtime has completed its own traffic.
            barrier.wait().await;

            drop(events);
            drop(api);
            drop(caller);
            provider.task.abort();
            let _ = provider.task.await;
            let endpoints = (
                runtime.trellis_url().to_owned(),
                runtime.nats_url().to_owned(),
                runtime.websocket_url().to_owned(),
                runtime.monitor_url().to_owned(),
                runtime.workdir().to_path_buf(),
            );
            runtime.shutdown().await.expect("shutdown runtime");
            endpoints
        });
    }

    let mut http = std::collections::HashSet::new();
    let mut nats = std::collections::HashSet::new();
    let mut websocket = std::collections::HashSet::new();
    let mut monitor = std::collections::HashSet::new();
    let mut workdirs = std::collections::HashSet::new();
    while let Some(result) = tokio::time::timeout(Duration::from_secs(300), handles.join_next())
        .await
        .expect("runtime task timed out")
    {
        let (h, n, w, m, dir) = result.expect("join runtime task");
        http.insert(h);
        nats.insert(n);
        websocket.insert(w);
        monitor.insert(m);
        workdirs.insert(dir);
    }
    assert_eq!(http.len(), 8, "HTTP endpoints must be distinct");
    assert_eq!(nats.len(), 8, "NATS endpoints must be distinct");
    assert_eq!(websocket.len(), 8, "WebSocket endpoints must be distinct");
    assert_eq!(monitor.len(), 8, "NATS monitor endpoints must be distinct");
    assert_eq!(workdirs.len(), 8, "sandboxes must be distinct");
}

/// T21: `complete_session` binds a non-administrator session without writing a
/// populated default profile. The work runs in a child process with explicit
/// environment, so this test never mutates the supervising process.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn t21_complete_session_does_not_write_the_default_store() {
    let profile = run_profile_child("profile_child_registers_caller", "t21").await;
    let sentinel = profile.join("trellis").join("admin-session.json");
    assert_eq!(
        std::fs::read(&sentinel).expect("read profile sentinel"),
        b"sentinel-admin-session",
        "complete_session must not write or truncate the default admin session store"
    );
    let _ = std::fs::remove_dir_all(&profile);
}

/// T20: a pre-populated parent profile sentinel is byte-for-byte unchanged after
/// concurrent startup, login, and shutdown.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn t20_parent_profile_is_untouched() {
    let profile = run_profile_child("profile_child_registers_caller", "t20").await;
    let sentinel = profile.join("trellis").join("admin-session.json");
    assert_eq!(
        std::fs::read(&sentinel).expect("read profile sentinel"),
        b"sentinel-admin-session",
        "the populated profile sentinel must be unchanged"
    );
    let _ = std::fs::remove_dir_all(&profile);
}

/// Started only by the T20/T21 profile tests as a child process.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "invoked as a child process by the profile tests"]
async fn profile_child_registers_caller() {
    let profile = std::env::var_os("TRELLIS_TEST_PROFILE_HOME").expect("profile home");
    std::env::set_var("HOME", &profile);
    std::env::set_var("XDG_CONFIG_HOME", &profile);
    let mut runtime = TrellisTestRuntime::builder()
        .start()
        .await
        .expect("start runtime in the profile child");
    let provider = start_provider(&mut runtime, "profile-provider").await;
    let identity = runtime
        .register_client::<CallerRequest>("caller")
        .await
        .expect("register caller in the profile child");
    let caller = CallerClient::from_generated(
        trellis_rs::generated::Client::connect_user(identity.connect_options())
            .await
            .expect("connect profile caller"),
    );
    let result = caller
        .trellis_test_fixture_echo_v1()
        .echo(&value("profile remains isolated"))
        .await
        .expect("profile caller RPC");
    assert_eq!(result.value, "profile remains isolated");
    drop(caller);
    provider.task.abort();
    let _ = provider.task.await;
    runtime
        .shutdown()
        .await
        .expect("shutdown runtime in the profile child");
}

/// T05: an AgentCaller completes its own participant-bound session and calls the
/// provider.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn t05_agent_caller_calls_the_provider() {
    use trellis_test_fixture::apps::trellis_test_fixture_agent_caller::Client as AgentClient;

    let mut runtime = TrellisTestRuntime::builder()
        .start()
        .await
        .expect("start runtime");
    let provider = start_provider(&mut runtime, "provider").await;
    let agent_identity = runtime
        .register_client::<trellis_test_fixture::apps::trellis_test_fixture_agent_caller::Request>(
            "agent",
        )
        .await
        .expect("register agent caller");

    let agent = AgentClient::from_generated(
        trellis_rs::generated::Client::connect_user(agent_identity.connect_options())
            .await
            .expect("connect agent caller"),
    );
    let output = agent
        .trellis_test_fixture_echo_v1()
        .echo(&value("from-agent"))
        .await
        .expect("call Echo");
    assert_eq!(output.value, "from-agent");
    assert_eq!(provider.calls.load(Ordering::SeqCst), 1);

    provider.task.abort();
    let _ = provider.task.await;
    runtime.shutdown().await.expect("shutdown runtime");
}

/// T23: a sandbox parent path containing spaces works end to end.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn t23_sandbox_path_with_spaces_works() {
    let parent = std::env::temp_dir().join(format!("trellis test {}", std::process::id()));
    std::fs::create_dir_all(&parent).expect("create spaced parent");
    let mut runtime = TrellisTestRuntime::builder()
        .workdir_parent(&parent)
        .start()
        .await
        .expect("start runtime under a spaced path");
    assert!(runtime.workdir().to_string_lossy().contains(' '));
    runtime.shutdown().await.expect("shutdown runtime");
}

/// T15: dropping a started runtime without explicit shutdown stops the real
/// server and its managed NATS descendant, releasing every exposed listener,
/// while an unrelated live listener survives.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn t15_dropping_a_runtime_cleans_up() {
    // Hold an unrelated loopback listener open for the whole test.
    let unrelated =
        std::net::TcpListener::bind(("127.0.0.1", 0)).expect("bind an unrelated listener");
    let unrelated_port = unrelated
        .local_addr()
        .expect("unrelated listener address")
        .port();

    let endpoints = {
        let runtime = TrellisTestRuntime::builder()
            .start()
            .await
            .expect("start runtime");
        [
            runtime.trellis_url().to_owned(),
            runtime.nats_url().to_owned(),
            runtime.websocket_url().to_owned(),
            runtime.monitor_url().to_owned(),
        ]
    };

    for url in &endpoints {
        let port = endpoint_port(url);
        assert_ne!(port, unrelated_port);
        assert!(
            wait_until_no_listener(port, Duration::from_secs(30)).await,
            "dropped runtime endpoint {url} must stop listening"
        );
    }
    // The unrelated listener must remain bound and accept a fresh connection.
    assert!(
        std::net::TcpStream::connect(("127.0.0.1", unrelated_port)).is_ok(),
        "an unrelated live listener must survive runtime cleanup"
    );
    drop(unrelated);
}

/// T11: a missing real NATS executable fails startup cleanly instead of hiding
/// a skip.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn t11_missing_nats_fails_cleanly() {
    use trellis_testkit::{NatsSource, TestTimeouts};

    let result = TrellisTestRuntime::builder()
        .nats(NatsSource::Path("/nonexistent/nats-server".into()))
        .timeouts(TestTimeouts {
            startup: Duration::from_secs(45),
            ..TestTimeouts::default()
        })
        .start()
        .await;
    let error = match result {
        Ok(_) => panic!("a missing NATS executable must fail"),
        Err(error) => error,
    };
    assert_eq!(
        error.kind(),
        TrellisTestErrorKind::MissingBinary,
        "an explicitly invalid NATS path must fail without falling back"
    );
}

/// T16: cancellation after a real broker listener opens releases all selected endpoints.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn t16_cancelling_start_does_not_orphan_infrastructure() {
    let parent = std::env::temp_dir().join(format!("trellis-cancel-{}", std::process::id()));
    std::fs::create_dir_all(&parent).expect("create the cancel parent");
    let parent_for_task = parent.clone();
    let handle = tokio::spawn(async move {
        TrellisTestRuntime::builder()
            .workdir_parent(parent_for_task)
            .retention(trellis_testkit::WorkdirRetention::Always)
            .start()
            .await
    });
    let ports = tokio::time::timeout(Duration::from_secs(120), async {
        loop {
            assert!(
                !handle.is_finished(),
                "startup completed before cancellation observation"
            );
            for entry in std::fs::read_dir(&parent)
                .expect("read owned parent")
                .flatten()
            {
                let root = entry.path();
                let Ok(text) = std::fs::read_to_string(root.join("config/config.toml")) else {
                    continue;
                };
                let Ok(config) = toml::from_str::<toml::Table>(&text) else {
                    continue;
                };
                let Some(http) = config
                    .get("http")
                    .and_then(|http| http.get("port"))
                    .and_then(toml::Value::as_integer)
                else {
                    continue;
                };
                let Ok(nats) = std::fs::read_to_string(root.join("config/nats/nats-1.conf")) else {
                    continue;
                };
                // Read the generated listener addresses, not a process command line.
                let mut ports = vec![u16::try_from(http).expect("HTTP port")];
                for line in nats.lines() {
                    let line = line.trim();
                    if line.starts_with("listen:") || line.starts_with("http:") {
                        ports.push(
                            line.rsplit(':')
                                .next()
                                .unwrap()
                                .trim()
                                .parse::<u16>()
                                .expect("NATS listener port"),
                        );
                    }
                }
                if ports.len() == 4
                    && tokio::net::TcpStream::connect(("127.0.0.1", ports[1]))
                        .await
                        .is_ok()
                {
                    assert!(
                        !handle.is_finished(),
                        "cancellation must occur during startup"
                    );
                    return ports;
                }
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("real broker listener before cancellation");
    handle.abort();
    let _ = handle.await;
    for port in ports {
        assert!(
            wait_until_no_listener(port, Duration::from_secs(30)).await,
            "listener {port} survived cancellation"
        );
    }

    // A later runtime must start cleanly on fresh ports under the same parent.
    let mut runtime = TrellisTestRuntime::builder()
        .workdir_parent(&parent)
        .start()
        .await
        .expect("start after cancelling another start");
    runtime.shutdown().await.expect("shutdown runtime");
}

/// T12: automatic port assignment works across independent processes. Two child
/// test processes each start a runtime while this process also starts one, with
/// no caller-specified ports.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn t12_automatic_ports_across_processes() {
    let exe = std::env::current_exe().expect("current test executable");
    let mut children = Vec::new();
    for _ in 0..2 {
        let child = std::process::Command::new(&exe)
            .args(["--exact", "t12_child_runtime", "--ignored", "--nocapture"])
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
            .expect("spawn child test process");
        children.push(child);
    }

    let mut runtime = TrellisTestRuntime::builder()
        .start()
        .await
        .expect("start runtime in the parent process");
    runtime.shutdown().await.expect("shutdown runtime");

    for mut child in children {
        let status = child.wait().expect("wait for the child test process");
        assert!(status.success(), "a concurrent runtime process failed");
    }
}

/// Started only by `t12_automatic_ports_across_processes` as a child process.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "invoked as a child process by t12"]
async fn t12_child_runtime() {
    let mut runtime = TrellisTestRuntime::builder()
        .start()
        .await
        .expect("start runtime in a child process");
    runtime.shutdown().await.expect("shutdown runtime");
}

/// T17: panic/unwind cleanup works even when the Tokio runtime is dropped. A
/// worker thread panics with a live runtime; the supervising thread observes the
/// real listeners released afterwards.
#[test]
fn t17_panic_unwind_cleanup() {
    use std::sync::mpsc;

    let (tx, rx) = mpsc::channel();
    let handle = std::thread::spawn(move || {
        let tokio_rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("build the panicking runtime");
        tokio_rt.block_on(async move {
            let runtime = TrellisTestRuntime::builder()
                .start()
                .await
                .expect("start runtime");
            tx.send([
                runtime.trellis_url().to_owned(),
                runtime.nats_url().to_owned(),
                runtime.websocket_url().to_owned(),
                runtime.monitor_url().to_owned(),
            ])
            .expect("send endpoints before unwinding");
            panic!("intentional unwind with a live runtime");
        });
    });
    let endpoints = rx
        .recv_timeout(Duration::from_secs(180))
        .expect("endpoints before the panic");
    assert!(handle.join().is_err(), "the worker thread must unwind");

    let observer = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("build the observer runtime");
    observer.block_on(async {
        for url in &endpoints {
            let port = endpoint_port(url);
            assert!(
                wait_until_no_listener(port, Duration::from_secs(30)).await,
                "endpoint {url} must be released after a panic unwind"
            );
        }
    });
}

/// T19: all three retention policies and a surviving preexisting sibling.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn t19_retention_policies_and_sibling_survival() {
    use trellis_testkit::WorkdirRetention;

    let parent = std::env::temp_dir().join(format!("trellis-retention-{}", std::process::id()));
    std::fs::create_dir_all(&parent).expect("create the retention parent");
    let sibling = parent.join("preexisting-sibling");
    std::fs::create_dir_all(&sibling).expect("create the preexisting sibling");
    std::fs::write(sibling.join("keep.txt"), b"keep").expect("write the sibling file");

    let kept = {
        let mut runtime = TrellisTestRuntime::builder()
            .workdir_parent(&parent)
            .retention(WorkdirRetention::Always)
            .start()
            .await
            .expect("start the Always runtime");
        let dir = runtime.workdir().to_path_buf();
        runtime
            .shutdown()
            .await
            .expect("shutdown the Always runtime");
        dir
    };
    assert!(
        kept.is_dir(),
        "Always must retain the sandbox after shutdown"
    );

    let removed = {
        let mut runtime = TrellisTestRuntime::builder()
            .workdir_parent(&parent)
            .retention(WorkdirRetention::OnFailure)
            .start()
            .await
            .expect("start the OnFailure runtime");
        let dir = runtime.workdir().to_path_buf();
        runtime
            .shutdown()
            .await
            .expect("shutdown the OnFailure runtime");
        dir
    };
    assert!(!removed.exists(), "OnFailure must remove a clean sandbox");

    assert!(
        sibling.join("keep.txt").is_file(),
        "a preexisting sibling must survive every cleanup"
    );
    let _ = std::fs::remove_dir_all(&parent);
}

/// Started only by the TypeScript mixed-runtime test as a child process.
///
/// Starts a Rust runtime, publishes its endpoint URLs, waits for a release
/// file, then shuts down so the TypeScript side can prove overlap.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "invoked as a child process by the TypeScript mixed-runtime test"]
async fn runtime_endpoints_child() {
    let endpoints_file =
        std::env::var("TRELLIS_TEST_CHILD_ENDPOINTS_FILE").expect("endpoints file");
    let release_file = std::env::var("TRELLIS_TEST_CHILD_RELEASE_FILE").expect("release file");
    let mut runtime = TrellisTestRuntime::builder()
        .start()
        .await
        .expect("start child runtime");
    std::fs::write(
        &endpoints_file,
        format!(
            "{}\n{}\n{}\n{}\n",
            runtime.trellis_url(),
            runtime.nats_url(),
            runtime.websocket_url(),
            runtime.monitor_url(),
        ),
    )
    .expect("write endpoints");
    while !std::path::Path::new(&release_file).exists() {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    runtime.shutdown().await.expect("shutdown child runtime");
}

/// A caller-selected invocation id replays one execution and opens the same
/// durable operation through generated control; unavailable optional calls deny.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn operation_chosen_invocation_id_replays_and_preserves_availability() {
    use trellis_rs::client::CallError;
    use trellis_rs::generated::OptionalAction;

    const OPTIONAL_ACTIONS: &[OptionalAction] = &[OptionalAction::operation(
        trellis_test_fixture::apis::trellis_test_fixture_echo_v1::API_ID,
        "Silent",
    )];

    let mut runtime = TrellisTestRuntime::builder()
        .start()
        .await
        .expect("start runtime");
    let identity = runtime
        .register_service::<ProviderParticipant>("provider")
        .await
        .expect("register provider");
    let mut service = ProviderParticipant::connect(identity.connect_options())
        .await
        .expect("connect provider");
    let calls = Arc::new(AtomicUsize::new(0));
    let handler_calls = Arc::clone(&calls);
    Provider::new(&mut service)
        .trellis_test_fixture_echo_v1()
        .register_silent(move |_context, input, operation| {
            let calls = Arc::clone(&handler_calls);
            async move {
                calls.fetch_add(1, Ordering::SeqCst);
                operation.complete(input).await?;
                Ok(())
            }
        });
    let task = tokio::spawn(async move { service.run().await });
    let identity = runtime
        .register_client::<CallerRequest>("caller")
        .await
        .expect("register caller");
    let caller = CallerClient::from_generated(
        trellis_rs::generated::Client::connect_user(identity.connect_options())
            .await
            .expect("connect caller"),
    );
    let api = caller.trellis_test_fixture_echo_v1();
    let invocation_id = "O01ARZ3NDEKTSV4RRFFQ69G5FAV";
    let input = value("chosen invocation");
    let operation = api
        .silent()
        .start_with_invocation_id(invocation_id, &input)
        .await
        .expect("start Silent with chosen id");
    assert_eq!(operation.id(), invocation_id);
    let completed = tokio::time::timeout(Duration::from_secs(20), operation.wait())
        .await
        .expect("Silent completes before timeout")
        .expect("wait for Silent");
    assert_eq!(completed.output.expect("Silent output").value, input.value);
    let replay = api
        .silent()
        .start_with_invocation_id(invocation_id, &input)
        .await
        .expect("replay Silent");
    assert_eq!(replay.id(), invocation_id);
    assert_eq!(
        replay
            .get()
            .await
            .expect("read replay")
            .output
            .expect("replayed output")
            .value,
        input.value
    );
    assert_eq!(
        api.silent()
            .control(
                serde_json::from_slice(
                    &serde_json::to_vec(operation.reference())
                        .expect("serialize operation reference")
                )
                .expect("restore operation reference")
            )
            .expect("open chosen id")
            .get()
            .await
            .expect("read recovered operation")
            .output
            .expect("recovered output")
            .value,
        input.value
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    let identity = runtime
        .register_client::<RestrictedCallerRequest>("restricted")
        .await
        .expect("register restricted caller");
    let restricted = trellis_rs::generated::Client::connect_user(identity.connect_options())
        .await
        .expect("connect restricted caller")
        .with_optional_actions(OPTIONAL_ACTIONS);
    let restricted =
        trellis_test_fixture::apis::trellis_test_fixture_echo_v1::Client::from_generated(
            restricted,
        );
    assert!(matches!(
        restricted.silent().start(&input).await,
        Err(CallError::AuthorizationUnavailable(_))
    ));
    assert!(matches!(
        restricted
            .silent()
            .start_with_invocation_id(invocation_id, &input)
            .await,
        Err(CallError::AuthorizationUnavailable(_))
    ));
    assert!(matches!(
        restricted
            .silent()
            .start_cancelled_with_invocation_id(invocation_id, &input)
            .await,
        Err(CallError::AuthorizationUnavailable(_))
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    task.abort();
    let _ = task.await;
    runtime.shutdown().await.expect("shutdown runtime");
}

/// Cancellation-first admission freezes input/creator and cannot be undone by
/// normal replay, concurrent admission, or a recovered cleanup execution.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancelled_admission_is_atomic_and_replayable() {
    use trellis_rs::client::OperationState;
    use trellis_rs::generated::Client as GeneratedClient;
    use trellis_rs::service::OperationCancellationReason;
    use trellis_test_fixture::apis::trellis_test_fixture_echo_v1::Client as EchoClient;
    use trellis_test_fixture::apps::trellis_test_fixture_agent_caller::{
        Client as AgentClient, Request as AgentRequest,
    };

    let mut runtime = TrellisTestRuntime::builder()
        .start()
        .await
        .expect("start runtime");
    let identity = runtime
        .register_service::<ProviderParticipant>("provider")
        .await
        .expect("register provider");
    let mut service = ProviderParticipant::connect(identity.connect_options())
        .await
        .expect("connect provider");
    let business = Arc::new(AtomicUsize::new(0));
    let executions = Arc::new(AtomicUsize::new(0));
    let retry_failures = Arc::new(AtomicUsize::new(0));
    let cleanup = Arc::new(tokio::sync::Semaphore::new(0));
    let (entered, mut entries) = tokio::sync::mpsc::unbounded_channel();
    {
        let mut provider = Provider::new(&mut service);
        provider
            .trellis_test_fixture_echo_v1()
            .register_echo(|context, _input| async move {
                let caller = context
                    .request()
                    .caller
                    .as_ref()
                    .expect("authenticated caller");
                Ok(value(&format!(
                    "{}|{}",
                    caller.principal_id,
                    serde_json::to_string(&caller.binding)
                        .expect("serialize authenticated binding")
                )))
            });
        provider.trellis_test_fixture_echo_v1().register_silent({
            let business = Arc::clone(&business);
            let executions = Arc::clone(&executions);
            let retry_failures = Arc::clone(&retry_failures);
            let cleanup = Arc::clone(&cleanup);
            move |context, input, operation| {
                let business = Arc::clone(&business);
                let executions = Arc::clone(&executions);
                let retry_failures = Arc::clone(&retry_failures);
                let cleanup = Arc::clone(&cleanup);
                let entered = entered.clone();
                async move {
                    executions.fetch_add(1, Ordering::SeqCst);
                    let cancellation = operation.cancellation();
                    let initial_reason = cancellation.reason();
                    if initial_reason.is_none() {
                        if operation.started().await.is_ok() {
                            business.fetch_add(1, Ordering::SeqCst);
                        } else {
                            // Cancellation can win between admission and the
                            // fenced started write. Join cleanup, not new work.
                            assert_eq!(
                                cancellation.cancelled().await,
                                OperationCancellationReason::Requested
                            );
                        }
                    }
                    entered
                        .send((input.value.clone(), initial_reason, context.resuming))
                        .unwrap();
                    if input.value == "complete" {
                        operation.complete(input).await?;
                        return Ok(());
                    }
                    assert_eq!(
                        cancellation.cancelled().await,
                        OperationCancellationReason::Requested
                    );
                    if input.value == "retry" && retry_failures.fetch_add(1, Ordering::SeqCst) == 0
                    {
                        return Err(ServerError::Internal("cleanup needs recovery".to_owned()));
                    }
                    cleanup.acquire().await.unwrap().forget();
                    Ok(())
                }
            }
        });
    }
    let task = tokio::spawn(async move { service.run().await });
    let identity = runtime
        .register_client::<CallerRequest>("caller")
        .await
        .expect("register caller");
    let caller = CallerClient::from_generated(
        trellis_rs::generated::Client::connect_user(identity.connect_options())
            .await
            .expect("connect caller"),
    );
    let same_creator = caller.clone();
    let identity = runtime
        .register_client::<AgentRequest>("agent")
        .await
        .expect("register different participant");
    let agent = AgentClient::from_generated(
        trellis_rs::generated::Client::connect_user(identity.connect_options())
            .await
            .expect("connect agent"),
    );
    let api = caller.trellis_test_fixture_echo_v1();
    let who = api
        .echo(&value("identity"))
        .await
        .expect("read caller identity")
        .value;
    let same_who = same_creator
        .trellis_test_fixture_echo_v1()
        .echo(&value("identity"))
        .await
        .expect("read same caller identity")
        .value;
    let agent_who = agent
        .trellis_test_fixture_echo_v1()
        .echo(&value("identity"))
        .await
        .expect("read agent identity")
        .value;
    assert_eq!(
        who, same_who,
        "the creator's cloned facade retains its authenticated binding"
    );
    assert_eq!(
        who.split_once('|').unwrap().0,
        agent_who.split_once('|').unwrap().0
    );
    assert_ne!(
        who, agent_who,
        "another native credential has a different creator binding"
    );

    let id = "O01J00000000000000000000010";
    let input = value("cancel-first");
    let operation = api
        .silent()
        .start_cancelled_with_invocation_id(id, &input)
        .await
        .expect("cancel unknown reserved id");
    let entry = tokio::time::timeout(Duration::from_secs(20), entries.recv())
        .await
        .expect("cleanup entered")
        .unwrap();
    assert_eq!(
        entry,
        (
            input.value.clone(),
            Some(OperationCancellationReason::Requested),
            false
        )
    );
    assert_eq!(operation.id(), id);
    assert_eq!(business.load(Ordering::SeqCst), 0);
    let same_api = same_creator.trellis_test_fixture_echo_v1();
    let replay = same_api
        .silent()
        .start_with_invocation_id(id, &input)
        .await
        .expect("late normal start replays");
    assert_eq!(replay.id(), id);
    let pending = operation.get().await.expect("pending cleanup");
    assert_eq!(pending.state, OperationState::Pending);
    let cancelled_retry = api
        .silent()
        .start_cancelled_with_invocation_id(id, &input)
        .await
        .expect("nonterminal cancelled admission replay");
    assert_eq!(cancelled_retry.id(), id);
    assert_eq!(
        cancelled_retry.get().await.unwrap().revision,
        pending.revision
    );
    assert!(api
        .silent()
        .start_cancelled_with_invocation_id(id, &value("changed"))
        .await
        .is_err());
    assert!(agent
        .trellis_test_fixture_echo_v1()
        .silent()
        .start_cancelled_with_invocation_id(id, &input)
        .await
        .is_err());
    assert_eq!(
        operation.get().await.expect("unchanged record").revision,
        pending.revision
    );
    cleanup.add_permits(1);
    let terminal = tokio::time::timeout(Duration::from_secs(20), operation.wait())
        .await
        .expect("cleanup finishes")
        .expect("Cancelled result");
    assert_eq!(terminal.state, OperationState::Cancelled);
    let retry = api
        .silent()
        .start_cancelled_with_invocation_id(id, &input)
        .await
        .expect("durable cancelled replay");
    assert_eq!(retry.get().await.unwrap().revision, terminal.revision);
    let normal = api
        .silent()
        .start_with_invocation_id(id, &input)
        .await
        .expect("terminal normal replay");
    assert_eq!(normal.get().await.unwrap().state, OperationState::Cancelled);
    assert_eq!(executions.load(Ordering::SeqCst), 1);
    assert_eq!(business.load(Ordering::SeqCst), 0);

    // Invoke/Cancel authority is absent for this actual installed participant.
    let identity = runtime
        .register_client::<RestrictedCallerRequest>("restricted")
        .await
        .expect("register restricted");
    let restricted = GeneratedClient::connect_user(identity.connect_options())
        .await
        .expect("connect restricted");
    let restricted_api = EchoClient::from_generated(restricted);
    let denied_id = "O01J00000000000000000000011";
    assert!(restricted_api
        .silent()
        .start_cancelled_with_invocation_id(denied_id, &value("denied"))
        .await
        .is_err());
    assert_eq!(executions.load(Ordering::SeqCst), 1);

    // Reusing the denied ID as an authorized, different participant proves that
    // denial did not reserve it (a persisted restricted creator would conflict).
    let after_denial = api
        .silent()
        .start_cancelled_with_invocation_id(denied_id, &value("denied"))
        .await
        .expect("denial left invocation absent");
    let entry = tokio::time::timeout(Duration::from_secs(20), entries.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        entry,
        (
            "denied".to_owned(),
            Some(OperationCancellationReason::Requested),
            false
        )
    );
    cleanup.add_permits(1);
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(20), after_denial.wait())
            .await
            .unwrap()
            .unwrap()
            .state,
        OperationState::Cancelled
    );
    assert_eq!(executions.load(Ordering::SeqCst), 2);

    // Normal admission wins deterministically, then cancelled admission joins it.
    let id = "O01J00000000000000000000012";
    let input = value("normal-first");
    let normal = api
        .silent()
        .start_with_invocation_id(id, &input)
        .await
        .expect("normal admission");
    let entry = tokio::time::timeout(Duration::from_secs(20), entries.recv())
        .await
        .expect("business entered")
        .unwrap();
    assert_eq!(entry, (input.value.clone(), None, false));
    let cancelled = api
        .silent()
        .start_cancelled_with_invocation_id(id, &input)
        .await
        .expect("cancel admitted operation");
    assert_eq!(normal.id(), cancelled.id());
    cleanup.add_permits(1);
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(20), cancelled.wait())
            .await
            .unwrap()
            .unwrap()
            .state,
        OperationState::Cancelled
    );
    assert_eq!(business.load(Ordering::SeqCst), 1);

    // Concurrent creates must converge to one cleanup and one durable identity.
    let id = "O01J00000000000000000000013";
    let input = value("race");
    let silent = api.silent();
    let (normal, cancelled) = tokio::join!(
        silent.start_with_invocation_id(id, &input),
        silent.start_cancelled_with_invocation_id(id, &input)
    );
    let normal = normal.expect("racing normal admission");
    let cancelled = cancelled.expect("racing cancelled admission");
    assert_eq!(normal.id(), cancelled.id());
    let entry = tokio::time::timeout(Duration::from_secs(20), entries.recv())
        .await
        .expect("one racing handler")
        .unwrap();
    assert_eq!(entry.0, "race");
    assert!(!entry.2);
    cleanup.add_permits(1);
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(20), cancelled.wait())
            .await
            .unwrap()
            .unwrap()
            .state,
        OperationState::Cancelled
    );
    assert_eq!(executions.load(Ordering::SeqCst), 4);
    assert!(business.load(Ordering::SeqCst) <= 2);

    // Completed terminals replay unchanged, and ordinary uncancelled work works.
    let id = "O01J00000000000000000000014";
    let input = value("complete");
    let completed = api
        .silent()
        .start_with_invocation_id(id, &input)
        .await
        .expect("ordinary start");
    let terminal = tokio::time::timeout(Duration::from_secs(20), completed.wait())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(terminal.state, OperationState::Completed);
    let replay = api
        .silent()
        .start_cancelled_with_invocation_id(id, &input)
        .await
        .expect("completed replay");
    assert_eq!(replay.get().await.unwrap().revision, terminal.revision);
    assert_eq!(
        replay.get().await.unwrap().output.unwrap().value,
        input.value
    );
    entries.recv().await.expect("completed handler entry");

    // Failed cancellation-first cleanup recovers with Requested still seeded.
    let id = "O01J00000000000000000000015";
    let input = value("retry");
    let retry = api
        .silent()
        .start_cancelled_with_invocation_id(id, &input)
        .await
        .expect("cancel-first with failed cleanup");
    let entry = tokio::time::timeout(Duration::from_secs(20), entries.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        entry,
        (
            input.value.clone(),
            Some(OperationCancellationReason::Requested),
            false
        )
    );
    let before = business.load(Ordering::SeqCst);
    let entry = tokio::time::timeout(Duration::from_secs(55), entries.recv())
        .await
        .expect("ordinary owner recovery")
        .unwrap();
    assert_eq!(
        entry,
        (
            input.value.clone(),
            Some(OperationCancellationReason::Requested),
            true
        )
    );
    assert_eq!(retry.get().await.unwrap().state, OperationState::Pending);
    assert_eq!(business.load(Ordering::SeqCst), before);
    cleanup.add_permits(1);
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(20), retry.wait())
            .await
            .unwrap()
            .unwrap()
            .state,
        OperationState::Cancelled
    );
    assert_eq!(executions.load(Ordering::SeqCst), 7);
    task.abort();
    let _ = task.await;
    runtime.shutdown().await.expect("shutdown runtime");
}

/// Failed cancellation cleanup remains nonterminal; recovery enters cleanup
/// already cancelled and retries without repeating business work.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancellation_cleanup_failure_recovers_through_generated_client() {
    use trellis_rs::client::OperationState;
    use trellis_rs::service::OperationCancellationReason;

    let mut runtime = TrellisTestRuntime::builder()
        .start()
        .await
        .expect("start runtime");
    let identity = runtime
        .register_service::<ProviderParticipant>("provider")
        .await
        .expect("register provider");
    let mut service = ProviderParticipant::connect(identity.connect_options())
        .await
        .expect("connect provider");
    let attempts = Arc::new(AtomicUsize::new(0));
    let business_calls = Arc::new(AtomicUsize::new(0));
    let release_cleanup = Arc::new(tokio::sync::Notify::new());
    let (entered, mut entries) = tokio::sync::mpsc::unbounded_channel();
    let (failed, mut failures) = tokio::sync::mpsc::unbounded_channel();
    Provider::new(&mut service)
        .trellis_test_fixture_echo_v1()
        .register_silent({
            let attempts = Arc::clone(&attempts);
            let business_calls = Arc::clone(&business_calls);
            let release_cleanup = Arc::clone(&release_cleanup);
            move |context, _input, operation| {
                let attempts = Arc::clone(&attempts);
                let business_calls = Arc::clone(&business_calls);
                let release_cleanup = Arc::clone(&release_cleanup);
                let entered = entered.clone();
                let failed = failed.clone();
                async move {
                    let attempt = attempts.fetch_add(1, Ordering::SeqCst);
                    let cancellation = operation.cancellation();
                    let initial_reason = cancellation.reason();
                    if initial_reason.is_none() {
                        business_calls.fetch_add(1, Ordering::SeqCst);
                        operation.started().await?;
                    }
                    entered
                        .send((attempt, context.resuming, initial_reason))
                        .unwrap();
                    assert_eq!(
                        cancellation.cancelled().await,
                        OperationCancellationReason::Requested
                    );
                    if attempt < 2 {
                        failed.send(attempt).unwrap();
                        return Err(ServerError::Internal(
                            "owned child cleanup failed".to_owned(),
                        ));
                    }
                    release_cleanup.notified().await;
                    Ok(())
                }
            }
        });
    let task = tokio::spawn(async move { service.run().await });
    let identity = runtime
        .register_client::<CallerRequest>("caller")
        .await
        .expect("register caller");
    let caller = CallerClient::from_generated(
        trellis_rs::generated::Client::connect_user(identity.connect_options())
            .await
            .expect("connect caller"),
    );
    let api = caller.trellis_test_fixture_echo_v1();
    let operation = api
        .silent()
        .start(&value("cleanup"))
        .await
        .expect("start Silent");
    let entry = tokio::time::timeout(Duration::from_secs(20), entries.recv())
        .await
        .expect("initial handler enters")
        .expect("initial entry");
    assert_eq!(entry, (0, false, None));
    let cancel = operation.cancel();
    tokio::pin!(cancel);
    tokio::select! {
        failure = failures.recv() => assert_eq!(failure, Some(0)),
        result = &mut cancel => panic!("cancel completed before cleanup failed: {result:?}"),
        _ = tokio::time::sleep(Duration::from_secs(20)) => panic!("handler did not observe Requested"),
    }
    // Each failed execution must remain recoverable through ordinary lease expiry.
    // A bounded entry wait, not a sleep, synchronizes with each recovered handler.
    for attempt in 1..=2 {
        let entry = tokio::select! {
            entry = entries.recv() => entry.expect("recovered entry"),
            result = &mut cancel => panic!("cancel completed after failed cleanup: {result:?}"),
            _ = tokio::time::sleep(Duration::from_secs(55)) => panic!("cleanup was not recovered"),
        };
        assert_eq!(
            entry,
            (attempt, true, Some(OperationCancellationReason::Requested))
        );
        let snapshot = operation.get().await.expect("read pending cleanup");
        assert_eq!(snapshot.state, OperationState::Running);
        assert!(snapshot.output.is_none());
    }
    assert_eq!(failures.recv().await, Some(1));
    assert_eq!(business_calls.load(Ordering::SeqCst), 1);
    release_cleanup.notify_one();
    let terminal = tokio::time::timeout(Duration::from_secs(20), &mut cancel)
        .await
        .expect("successful cleanup finalizes")
        .expect("cancel succeeds");
    assert_eq!(terminal.state, OperationState::Cancelled);
    assert_eq!(attempts.load(Ordering::SeqCst), 3);
    let durable = operation.get().await.expect("read durable cancellation");
    assert_eq!(durable.state, OperationState::Cancelled);
    assert_eq!(durable.revision, terminal.revision);
    task.abort();
    let _ = task.await;
    runtime.shutdown().await.expect("shutdown runtime");
}

/// Cancellation-first uploads recover cleanup without requiring staged bytes
/// after the original provider runtime has stopped.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancelled_upload_recovers_after_provider_replacement() {
    use trellis_rs::client::{CallError, OperationState, TrellisClientError};
    use trellis_rs::service::{OperationCancellationReason, ServiceConnectOptions};

    let mut runtime = TrellisTestRuntime::builder()
        .start()
        .await
        .expect("start runtime");
    let identity = runtime
        .register_service::<ProviderParticipant>("provider")
        .await
        .expect("register provider once");
    let business_calls = Arc::new(AtomicUsize::new(0));
    let upload_calls = Arc::new(AtomicUsize::new(0));
    let cleanup_attempts = Arc::new(AtomicUsize::new(0));
    let (entered, mut entries) = tokio::sync::mpsc::unbounded_channel();
    let (stop, stopped) = tokio::sync::oneshot::channel();

    // Dropping this provider's own runtime stops its spawned recovery and
    // execution tasks too, rather than leaving a survivor in the caller runtime.
    let first_provider = {
        let server =
            trellis_rs::auth::discover_native_oauth(runtime.trellis_url(), &runtime.trust_roots())
                .await
                .expect("selected installation trust");
        let seed = identity.seed().to_owned();
        let name = identity.name().to_owned();
        let entered = entered.clone();
        let business_calls = Arc::clone(&business_calls);
        let upload_calls = Arc::clone(&upload_calls);
        let cleanup_attempts = Arc::clone(&cleanup_attempts);
        std::thread::spawn(move || {
            let provider_runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .expect("create first provider runtime");
            provider_runtime.block_on(async move {
                let mut service = ProviderParticipant::connect(
                    ServiceConnectOptions::new(server.nats_servers, server.trust, &seed)
                        .with_name(&name),
                )
                .await
                .expect("connect first provider");
                Provider::new(&mut service)
                    .trellis_test_fixture_echo_v1()
                    .register_echo(|_context, input| async move { Ok(input) });
                Provider::new(&mut service)
                    .trellis_test_fixture_echo_v1()
                    .register_upload(move |context, input, operation| {
                        let entered = entered.clone();
                        let business_calls = Arc::clone(&business_calls);
                        let upload_calls = Arc::clone(&upload_calls);
                        let cleanup_attempts = Arc::clone(&cleanup_attempts);
                        async move {
                            let reason = operation.cancellation().reason();
                            if reason.is_none() {
                                business_calls.fetch_add(1, Ordering::SeqCst);
                                operation.started().await?;
                            }
                            let upload = operation.upload().await?;
                            if upload.is_some() {
                                upload_calls.fetch_add(1, Ordering::SeqCst);
                            }
                            cleanup_attempts.fetch_add(1, Ordering::SeqCst);
                            entered
                                .send((context.resuming, reason, input.value, upload.is_none()))
                                .unwrap();
                            Err(ServerError::Internal("upload cleanup failed".to_owned()))
                        }
                    });
                let mut task = tokio::spawn(async move { service.run().await });
                tokio::select! {
                    result = &mut task => panic!("first provider stopped unexpectedly: {result:?}"),
                    _ = stopped => {}
                }
                task.abort();
                assert!(task.await.unwrap_err().is_cancelled());
            });
        })
    };

    let caller_identity = runtime
        .register_client::<CallerRequest>("caller")
        .await
        .expect("register caller");
    let caller = CallerClient::from_generated(
        trellis_rs::generated::Client::connect_user(caller_identity.connect_options())
            .await
            .expect("connect caller"),
    );
    let api = caller.trellis_test_fixture_echo_v1();
    tokio::time::timeout(Duration::from_secs(20), async {
        let mut readiness = tokio::time::interval(Duration::from_millis(100));
        loop {
            readiness.tick().await;
            match api.echo(&value("provider-ready")).await {
                Ok(reply) => {
                    assert_eq!(reply.value, "provider-ready");
                    break;
                }
                Err(CallError::ServiceUnavailable(_)) => {}
                Err(error) => panic!("provider readiness RPC failed: {error:?}"),
            }
        }
    })
    .await
    .expect("first provider serves its generated RPC");
    let input = value("cancelled-upload");
    let operation = api
        .upload()
        .start_cancelled_with_invocation_id("O01J00000000000000000000016", &input)
        .await
        .expect("admit cancellation-first upload");
    let first = tokio::time::timeout(Duration::from_secs(20), entries.recv())
        .await
        .expect("first cleanup enters")
        .unwrap();
    assert_eq!(
        first,
        (
            false,
            Some(OperationCancellationReason::Requested),
            input.value.clone(),
            true,
        )
    );
    assert!(matches!(
        operation.upload(b"must not upload").await,
        Err(TrellisClientError::OperationProtocol(message))
            if message == "operation does not have an accepted transfer session"
    ));
    stop.send(()).expect("stop first provider");
    tokio::task::spawn_blocking(move || first_provider.join().unwrap())
        .await
        .expect("join stopped first provider runtime");
    assert_eq!(cleanup_attempts.load(Ordering::SeqCst), 1);

    // Reconnect the same registration, not a fresh deployment or resource set.
    let mut service = ProviderParticipant::connect(identity.connect_options())
        .await
        .expect("connect replacement provider using original identity");
    Provider::new(&mut service)
        .trellis_test_fixture_echo_v1()
        .register_echo(|_context, input| async move { Ok(input) });
    let release_cleanup = Arc::new(tokio::sync::Semaphore::new(0));
    Provider::new(&mut service)
        .trellis_test_fixture_echo_v1()
        .register_upload({
            let business_calls = Arc::clone(&business_calls);
            let upload_calls = Arc::clone(&upload_calls);
            let cleanup_attempts = Arc::clone(&cleanup_attempts);
            let release_cleanup = Arc::clone(&release_cleanup);
            move |context, input, operation| {
                let entered = entered.clone();
                let business_calls = Arc::clone(&business_calls);
                let upload_calls = Arc::clone(&upload_calls);
                let cleanup_attempts = Arc::clone(&cleanup_attempts);
                let release_cleanup = Arc::clone(&release_cleanup);
                async move {
                    let reason = operation.cancellation().reason();
                    if reason.is_none() {
                        business_calls.fetch_add(1, Ordering::SeqCst);
                        operation.started().await?;
                    }
                    let upload = operation.upload().await?;
                    if upload.is_some() {
                        upload_calls.fetch_add(1, Ordering::SeqCst);
                    }
                    cleanup_attempts.fetch_add(1, Ordering::SeqCst);
                    entered
                        .send((context.resuming, reason, input.value, upload.is_none()))
                        .unwrap();
                    release_cleanup.acquire().await.unwrap().forget();
                    Ok(())
                }
            }
        });
    let task = tokio::spawn(async move { service.run().await });
    tokio::time::timeout(Duration::from_secs(20), async {
        let mut readiness = tokio::time::interval(Duration::from_millis(100));
        loop {
            readiness.tick().await;
            match api.echo(&value("replacement-ready")).await {
                Ok(reply) => {
                    assert_eq!(reply.value, "replacement-ready");
                    break;
                }
                Err(CallError::ServiceUnavailable(_)) => {}
                Err(error) => panic!("replacement provider readiness RPC failed: {error:?}"),
            }
        }
    })
    .await
    .expect("replacement provider serves its generated RPC");
    let recovered = tokio::time::timeout(Duration::from_secs(55), entries.recv())
        .await
        .expect("replacement automatically recovers cleanup after ordinary lease expiry")
        .unwrap();
    assert_eq!(
        recovered,
        (
            true,
            Some(OperationCancellationReason::Requested),
            input.value,
            true,
        )
    );
    assert_eq!(
        operation.get().await.unwrap().state,
        OperationState::Pending
    );
    release_cleanup.add_permits(1);
    let terminal = tokio::time::timeout(Duration::from_secs(20), operation.wait())
        .await
        .expect("replacement cleanup finishes")
        .expect("original caller observes terminal cancellation");
    assert_eq!(terminal.state, OperationState::Cancelled);
    assert_eq!(cleanup_attempts.load(Ordering::SeqCst), 2);
    assert_eq!(business_calls.load(Ordering::SeqCst), 0);
    assert_eq!(upload_calls.load(Ordering::SeqCst), 0);
    task.abort();
    let _ = task.await;
    runtime.shutdown().await.expect("shutdown runtime");
}

/// A service's staging task spawns the whole upload: start plus `upload` or
/// `upload_from` must stay `Send`, and the provider sees the committed bytes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn spawned_tasks_start_and_upload_operations() {
    use trellis_rs::client::{CallError, OperationState};

    let mut runtime = TrellisTestRuntime::builder()
        .start()
        .await
        .expect("start runtime");
    let identity = runtime
        .register_service::<ProviderParticipant>("provider")
        .await
        .expect("register provider");
    let mut service = ProviderParticipant::connect(identity.connect_options())
        .await
        .expect("connect provider");
    Provider::new(&mut service)
        .trellis_test_fixture_echo_v1()
        .register_echo(|_context, input| async move { Ok(input) });
    Provider::new(&mut service)
        .trellis_test_fixture_echo_v1()
        .register_upload(|_context, input, operation| async move {
            let upload = operation
                .upload()
                .await?
                .ok_or_else(|| ServerError::Internal("upload missing".to_owned()))?;
            operation
                .complete(value(&format!("{}:{}", input.value, upload.size)))
                .await?;
            Ok(())
        });
    let task = tokio::spawn(async move { service.run().await });

    let caller_identity = runtime
        .register_client::<CallerRequest>("caller")
        .await
        .expect("register caller");
    let api = CallerClient::from_generated(
        trellis_rs::generated::Client::connect_user(caller_identity.connect_options())
            .await
            .expect("connect caller"),
    )
    .trellis_test_fixture_echo_v1();
    tokio::time::timeout(Duration::from_secs(20), async {
        let mut readiness = tokio::time::interval(Duration::from_millis(100));
        loop {
            readiness.tick().await;
            match api.echo(&value("provider-ready")).await {
                Ok(_) => break,
                Err(CallError::ServiceUnavailable(_)) => {}
                Err(error) => panic!("provider readiness RPC failed: {error:?}"),
            }
        }
    })
    .await
    .expect("provider serves its generated RPC");

    let bytes: Vec<u8> = (0..70_001).map(|index| (index % 251) as u8).collect();
    let owned = tokio::spawn({
        let api = api.clone();
        let bytes = bytes.clone();
        async move {
            let operation = api
                .upload()
                .start(&value("owned"))
                .await
                .map_err(|error| format!("start: {error:?}"))?;
            operation
                .upload(&bytes)
                .await
                .map_err(|error| format!("upload: {error:?}"))?;
            operation
                .wait()
                .await
                .map_err(|error| format!("wait: {error:?}"))
        }
    });
    let streamed = tokio::spawn({
        let api = api.clone();
        let bytes = bytes.clone();
        async move {
            let operation = api
                .upload()
                .start(&value("streamed"))
                .await
                .map_err(|error| format!("start: {error:?}"))?;
            operation
                .upload_from(&mut bytes.as_slice())
                .await
                .map_err(|error| format!("upload: {error:?}"))?;
            operation
                .wait()
                .await
                .map_err(|error| format!("wait: {error:?}"))
        }
    });
    for (task, expected) in [(owned, "owned:70001"), (streamed, "streamed:70001")] {
        let snapshot = tokio::time::timeout(Duration::from_secs(30), task)
            .await
            .expect("spawned upload finishes")
            .expect("spawned upload task")
            .expect("upload operation completes");
        assert_eq!(snapshot.state, OperationState::Completed);
        assert_eq!(
            snapshot.output.map(|output| output.value).as_deref(),
            Some(expected)
        );
    }
    task.abort();
    let _ = task.await;
    runtime.shutdown().await.expect("shutdown runtime");
}

/// T11: generated distinct `progress`/`update` schemas deliver a live preview
/// while the durable snapshot keeps only the declared progress status.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn t20_operation_live_update_uses_declared_update_schema() {
    use trellis_rs::client::OperationEvent;
    use trellis_test_fixture::apis::trellis_test_fixture_echo_v1::operations::{
        UpdateOnlyContinueSignal, WorkContinueSignal,
    };
    use trellis_test_fixture::types::{Preview, Status};

    let mut runtime = TrellisTestRuntime::builder()
        .start()
        .await
        .expect("start runtime");
    let identity = runtime
        .register_service::<ProviderParticipant>("provider")
        .await
        .expect("register provider");
    let mut service = ProviderParticipant::connect(identity.connect_options())
        .await
        .expect("connect provider");
    {
        let mut provider = Provider::new(&mut service);
        provider.trellis_test_fixture_echo_v1().register_work(
            |_context, input, operation| async move {
                operation
                    .progress(Status {
                        stage: "transcribing".to_owned(),
                        extra: Default::default(),
                    })
                    .await?;
                let mut signals = operation.signals().await?;
                let release_preview = signals
                    .next()
                    .await
                    .transpose()?
                    .ok_or_else(|| ServerError::Internal("signal stream ended".to_owned()))?;
                operation
                    .emit_update(Preview {
                        text: "partial preview".to_owned(),
                        extra: Default::default(),
                    })
                    .await?;
                operation
                    .acknowledge_signal(release_preview.signal_sequence)
                    .await?;
                // Stay nonterminal until the observer has read the preview.
                let release_completion = signals
                    .next()
                    .await
                    .transpose()?
                    .ok_or_else(|| ServerError::Internal("signal stream ended".to_owned()))?;
                operation
                    .acknowledge_signal(release_completion.signal_sequence)
                    .await?;
                operation.complete(input).await?;
                Ok(())
            },
        );
        provider
            .trellis_test_fixture_echo_v1()
            .register_update_only(|_context, input, operation| async move {
                let mut signals = operation.signals().await?;
                let release_preview = signals
                    .next()
                    .await
                    .transpose()?
                    .ok_or_else(|| ServerError::Internal("signal stream ended".to_owned()))?;
                operation
                    .emit_update(Preview {
                        text: "update-only preview".to_owned(),
                        extra: Default::default(),
                    })
                    .await?;
                operation
                    .acknowledge_signal(release_preview.signal_sequence)
                    .await?;
                let release_completion = signals
                    .next()
                    .await
                    .transpose()?
                    .ok_or_else(|| ServerError::Internal("signal stream ended".to_owned()))?;
                operation
                    .acknowledge_signal(release_completion.signal_sequence)
                    .await?;
                operation.complete(input).await?;
                Ok(())
            });
        provider.trellis_test_fixture_echo_v1().register_silent(
            |_context, input, operation| async move {
                operation.complete(input).await?;
                Ok(())
            },
        );
    }
    let task = tokio::spawn(async move { service.run().await });

    let caller_identity = runtime
        .register_client::<CallerRequest>("caller")
        .await
        .expect("register caller");
    let caller = CallerClient::from_generated(
        trellis_rs::generated::Client::connect_user(caller_identity.connect_options())
            .await
            .expect("connect caller"),
    );
    let api = caller.trellis_test_fixture_echo_v1();

    // Work: the preview is live-only; durable progress keeps the status schema.
    let operation = api.work().start(&value("go")).await.expect("start Work");
    let mut events = operation
        .live_with_updates()
        .await
        .expect("watch Work updates");
    // Consume the initial durable snapshot before releasing the preview.
    let _ = tokio::time::timeout(Duration::from_secs(20), events.next())
        .await
        .expect("Work initial snapshot before timeout")
        .expect("Work stream yields an item")
        .expect("Work initial snapshot decodes");
    operation
        .signal::<WorkContinueSignal>(&value("preview"))
        .await
        .expect("release Work preview");
    let mut previews = Vec::new();
    let terminal = loop {
        let event = tokio::time::timeout(Duration::from_secs(20), events.next())
            .await
            .expect("Work event before timeout")
            .expect("Work stream yields an item")
            .expect("Work event decodes");
        match event {
            OperationEvent::Update { update } => {
                previews.push(update.update.text);
                operation
                    .signal::<WorkContinueSignal>(&value("complete"))
                    .await
                    .expect("release Work completion");
            }
            terminal @ (OperationEvent::Completed { .. }
            | OperationEvent::Failed { .. }
            | OperationEvent::Cancelled { .. }) => break terminal,
            _ => {}
        }
    };
    assert_eq!(previews, vec!["partial preview".to_owned()]);
    let OperationEvent::Completed { snapshot } = terminal else {
        panic!("Work must complete: {terminal:?}");
    };
    assert_eq!(
        snapshot.output.as_ref().map(|output| output.value.as_str()),
        Some("go")
    );
    assert_eq!(
        snapshot
            .progress
            .as_ref()
            .map(|progress| progress.stage.as_str()),
        Some("transcribing")
    );
    let durable = operation.get().await.expect("durable Work snapshot");
    assert_eq!(
        durable
            .progress
            .as_ref()
            .map(|progress| progress.stage.as_str()),
        Some("transcribing"),
        "the durable snapshot never carries the transient preview"
    );

    // UpdateOnly: an explicit update schema with no durable progress schema.
    let only = api
        .update_only()
        .start(&value("only"))
        .await
        .expect("start UpdateOnly");
    let mut events = only
        .live_with_updates()
        .await
        .expect("watch UpdateOnly updates");
    let _ = tokio::time::timeout(Duration::from_secs(20), events.next())
        .await
        .expect("UpdateOnly initial snapshot before timeout")
        .expect("UpdateOnly stream yields an item")
        .expect("UpdateOnly initial snapshot decodes");
    only.signal::<UpdateOnlyContinueSignal>(&value("preview"))
        .await
        .expect("release UpdateOnly preview");
    let mut only_previews = Vec::new();
    let only_snapshot = loop {
        let event = tokio::time::timeout(Duration::from_secs(20), events.next())
            .await
            .expect("UpdateOnly event before timeout")
            .expect("UpdateOnly stream yields an item")
            .expect("UpdateOnly event decodes");
        match event {
            OperationEvent::Update { update } => {
                only_previews.push(update.update.text);
                only.signal::<UpdateOnlyContinueSignal>(&value("complete"))
                    .await
                    .expect("release UpdateOnly completion");
            }
            OperationEvent::Completed { snapshot } => break snapshot,
            OperationEvent::Failed { snapshot } | OperationEvent::Cancelled { snapshot } => {
                panic!("UpdateOnly terminated: {snapshot:?}")
            }
            _ => {}
        }
    };
    assert_eq!(only_previews, vec!["update-only preview".to_owned()]);
    assert!(only_snapshot.progress.is_none());
    assert_eq!(
        only_snapshot
            .output
            .as_ref()
            .map(|output| output.value.as_str()),
        Some("only")
    );

    // Silent: neither schema, durable terminal result only.
    let silent = api
        .silent()
        .start(&value("silent"))
        .await
        .expect("start Silent");
    let silent_snapshot = silent.wait().await.expect("wait Silent");
    assert!(silent_snapshot.progress.is_none());
    assert_eq!(
        silent_snapshot
            .output
            .as_ref()
            .map(|output| output.value.as_str()),
        Some("silent")
    );

    drop(api);
    drop(caller);
    task.abort();
    let _ = task.await;
    runtime.shutdown().await.expect("shutdown runtime");
}
