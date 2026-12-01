//! Isolation of malformed (poison) event payloads and envelopes so consumers
//! and replay listeners drop or terminate them without crashing.

use std::time::Duration;

use futures_util::StreamExt as _;
use trellis_testkit::TrellisTestRuntime;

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
