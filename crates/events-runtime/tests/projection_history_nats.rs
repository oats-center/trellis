//! Live NATS integration tests for Events projection history.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_nats::jetstream::{self, stream};
use serde_json::Value;
use trellis_events_runtime::{
    migrate, start_events_projector, ConsumerBinding, ConsumerBindingResolver, EventVerifier,
    EventsQuery, EventsRuntime, EventsStore, DEFAULT_TENANT_ID,
};
use trellis_local_postgres::test_harness::TestPostgres;
use trellis_rs::__internal::FromProviderNats as _;
use trellis_rs::service::EventVerificationFailure;

mod common;
use common::start_nats;

const HELD: &str = "held-event";

struct NoBindings;

impl ConsumerBindingResolver for NoBindings {
    fn by_resource<'a>(
        &'a self,
        _resource_id: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<Option<ConsumerBinding>, String>> + Send + 'a>> {
        Box::pin(async { Ok(None) })
    }

    fn by_consumer<'a>(
        &'a self,
        _stream: &'a str,
        _consumer_name: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<Option<ConsumerBinding>, String>> + Send + 'a>> {
        Box::pin(async { Ok(None) })
    }

    fn all(
        &self,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<ConsumerBinding>, String>> + Send + '_>> {
        Box::pin(async { Ok(Vec::new()) })
    }
}

/// Verification of the held event stays temporarily unavailable until
/// released; every other event gets a final verdict at once.
struct Verification {
    released: Arc<AtomicBool>,
    held_attempts: Arc<AtomicUsize>,
}

fn verifier() -> (EventVerifier, Verification) {
    let released = Arc::new(AtomicBool::new(false));
    let held_attempts = Arc::new(AtomicUsize::new(0));
    let state = Verification {
        released: Arc::clone(&released),
        held_attempts: Arc::clone(&held_attempts),
    };
    let verifier: EventVerifier = Arc::new(move |input| {
        let released = Arc::clone(&released);
        let held_attempts = Arc::clone(&held_attempts);
        Box::pin(async move {
            let id = input
                .headers
                .as_ref()
                .and_then(|headers| headers.get("Nats-Msg-Id"))
                .map(|value| value.as_str().to_owned())
                .unwrap_or_default();
            if id == HELD {
                held_attempts.fetch_add(1, Ordering::SeqCst);
                if !released.load(Ordering::SeqCst) {
                    return Err(EventVerificationFailure::Retryable(
                        "authorization is unavailable".into(),
                    ));
                }
            }
            Err(EventVerificationFailure::Rejected(
                "signature mismatch".into(),
            ))
        })
    });
    (verifier, state)
}

async fn create_event_stream(
    context: &jetstream::Context,
    max_messages: i64,
) -> jetstream::stream::Stream {
    context
        .create_stream(stream::Config {
            name: "trellis".to_owned(),
            subjects: vec!["events.>".to_owned()],
            storage: stream::StorageType::Memory,
            max_messages,
            ..Default::default()
        })
        .await
        .expect("create event stream")
}

async fn publish(context: &jetstream::Context, id: &str) {
    let mut headers = async_nats::HeaderMap::new();
    let now = time::OffsetDateTime::now_utc()
        .format(&time::format_description::well_known::Rfc3339)
        .unwrap();
    for (name, value) in [
        ("Nats-Msg-Id", id),
        ("Trellis-Event-Time", now.as_str()),
        ("Trellis-Event-Descriptor", "descriptor"),
        ("session-key", "session-key"),
        ("authorization-context", "context-digest"),
        ("proof", "proof"),
    ] {
        headers.insert(name, value);
    }
    context
        .publish_with_headers("events.v1.test.Changed", headers, "{}".into())
        .await
        .expect("publish event")
        .await
        .expect("broker stores event");
}

async fn projected(runtime: &EventsRuntime, store: &EventsStore, id: &str) -> Option<Value> {
    store
        .inspect_event(runtime, Some(id), None)
        .await
        .expect("inspect event")
        .map(|inspected| inspected["event"]["row"].clone())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn redelivered_event_fills_its_place_in_history() {
    let (_server, _nats_directory, client) = start_nats().await;
    let context = jetstream::new(client.clone());
    create_event_stream(&context, -1).await;
    let pg = TestPostgres::new().await;
    migrate(pg.pool()).await.expect("migrate trellis_events");
    let store = EventsStore::open(pg.pool().clone(), DEFAULT_TENANT_ID)
        .await
        .expect("open projection");
    let runtime = EventsRuntime::from_nats(client);
    let query = EventsQuery::new(store.clone(), runtime.clone(), Arc::new(NoBindings));
    let (verifier, verification) = verifier();
    let projector = start_events_projector(runtime.clone(), store.clone(), verifier)
        .await
        .expect("start projector");

    publish(&context, HELD).await;
    publish(&context, "later-1").await;
    publish(&context, "later-2").await;
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if verification.held_attempts.load(Ordering::SeqCst) > 0
                && projected(&runtime, &store, "later-2").await.is_some()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("timed out waiting for later events to project past the held one");
    assert!(projected(&runtime, &store, HELD).await.is_none());
    let waiting = query.diagnostics().await.expect("diagnostics");
    assert_eq!(waiting["gapDetected"], false);
    assert_eq!(waiting["catchingUp"], true);

    verification.released.store(true, Ordering::SeqCst);
    tokio::time::timeout(Duration::from_secs(20), async {
        while projected(&runtime, &store, HELD).await.is_none() {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("timed out waiting for the held event to be redelivered");
    // The redelivered event's sequence settles a moment after its row lands.
    let settled = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let diagnostics = query.diagnostics().await.expect("diagnostics");
            if diagnostics["catchingUp"] == false {
                break diagnostics;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("projection catches up after redelivery");
    assert_eq!(settled["gapDetected"], false);
    assert_eq!(settled["completeSince"], Value::Null);
    projector.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn event_discarded_before_projection_is_reported_missing() {
    let (_server, _nats_directory, client) = start_nats().await;
    let context = jetstream::new(client.clone());
    // The broker keeps two events; a third discards the oldest.
    let mut stream = create_event_stream(&context, 2).await;
    let pg = TestPostgres::new().await;
    migrate(pg.pool()).await.expect("migrate trellis_events");
    let store = EventsStore::open(pg.pool().clone(), DEFAULT_TENANT_ID)
        .await
        .expect("open projection");
    let runtime = EventsRuntime::from_nats(client);
    let query = EventsQuery::new(store.clone(), runtime.clone(), Arc::new(NoBindings));
    let (verifier, verification) = verifier();
    let projector = start_events_projector(runtime.clone(), store.clone(), verifier)
        .await
        .expect("start projector");

    publish(&context, HELD).await;
    publish(&context, "kept").await;
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if verification.held_attempts.load(Ordering::SeqCst) > 0
                && projected(&runtime, &store, "kept").await.is_some()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("timed out waiting for the kept event to project past the held one");
    let waiting = query.diagnostics().await.expect("diagnostics");
    assert_eq!(waiting["gapDetected"], false);
    assert_eq!(waiting["catchingUp"], true);

    publish(&context, "latest").await;
    assert_eq!(
        stream
            .info()
            .await
            .expect("stream info")
            .state
            .first_sequence,
        2,
        "the broker discarded the held event"
    );
    let reported = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let diagnostics = query.diagnostics().await.expect("diagnostics");
            if diagnostics["gapDetected"] == true && diagnostics["catchingUp"] == false {
                break diagnostics;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("the projector records the discarded event as missing");
    let kept = projected(&runtime, &store, "kept")
        .await
        .expect("kept event");
    assert_eq!(reported["completeSince"], kept["eventTime"]);
    projector.stop().await;
    drop(store);

    let reopened = EventsStore::open(pg.second_pool().await, DEFAULT_TENANT_ID)
        .await
        .expect("reopen projection");
    assert_eq!(
        reopened.diagnostics().await.expect("diagnostics")["gapDetected"],
        true
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cross_replica_watch_fanout_delivers_projected_events_per_tenant() {
    use futures_util::StreamExt;
    use trellis_events_runtime::{watch_projected_events, ProjectedEvent};
    use trellis_runtime_apis::apis::trellis_events_v1::lives;

    let (_server, _nats_directory, nats_replica_a) = start_nats().await;
    let nats_replica_b = nats_replica_a.clone();
    let pg = TestPostgres::new().await;
    migrate(pg.pool()).await.expect("migrate trellis_events");
    let store_a = EventsStore::open(pg.pool().clone(), "tenant-alpha")
        .await
        .expect("open tenant-alpha")
        .with_fanout(nats_replica_a);
    let store_other = store_a.for_tenant("tenant-beta");
    store_other
        .initialize_tenant()
        .await
        .expect("init tenant-beta");

    let input: lives::WatchInput = serde_json::from_value(serde_json::json!({
        "subject": "events.v1.orders.Created"
    }))
    .expect("watch input");
    let mut watch = std::pin::pin!(watch_projected_events(
        input,
        nats_replica_b,
        "tenant-alpha".to_owned(),
    ));

    // Initial ready frame confirms subscription admission.
    let ready = watch
        .next()
        .await
        .expect("ready frame")
        .expect("ready frame ok");
    assert!(ready.events.is_empty());

    let make_event = |seq: u64, subject: &str| ProjectedEvent {
        stream_sequence: seq,
        event_id: Some(format!("evt-{seq}")),
        event_time: "2026-01-01T00:00:00Z".to_owned(),
        subject: subject.to_owned(),
        owner_contract_id: Some("orders@v1".to_owned()),
        owner_event_name: Some("Created".to_owned()),
        resolution: "resolved".to_owned(),
        verification_status: "verified".to_owned(),
        publisher_kind: None,
        publisher_deployment_id: None,
        publisher_instance_id: None,
        publisher_participant_id: None,
        publisher_principal_id: None,
        publisher_connection_id: None,
        publisher_login_session_id: None,
        authorization_context_digest: None,
        trace_id: None,
        traceparent: None,
        payload_bytes: b"{}".to_vec(),
        headers_json: "{}".to_owned(),
        projected_at: "2026-01-01T00:00:00Z".to_owned(),
    };

    // Unrelated tenant and non-matching subject must not appear on tenant-alpha's watch.
    store_other
        .insert_event(&make_event(1, "events.v1.orders.Created"))
        .await
        .expect("insert tenant-beta");
    store_a
        .insert_event(&make_event(2, "events.v1.orders.Deleted"))
        .await
        .expect("insert non-matching subject");
    store_a
        .insert_event(&make_event(3, "events.v1.orders.Created"))
        .await
        .expect("insert matching event");

    let frame = tokio::time::timeout(Duration::from_secs(5), watch.next())
        .await
        .expect("watch frame received")
        .expect("watch stream open")
        .expect("watch frame ok");
    assert_eq!(frame.last_stream_sequence.0, 3);
    assert_eq!(frame.events.len(), 1);
    assert_eq!(frame.events[0].row.subject, "events.v1.orders.Created");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inspection_binds_arbitrary_payloads_and_headers_to_the_original_publication() {
    use base64::{engine::general_purpose::STANDARD, Engine as _};
    use trellis_events_runtime::EventsStoreError;

    let (_server, _nats_directory, client) = start_nats().await;
    let context = jetstream::new(client.clone());
    create_event_stream(&context, -1).await;
    let pg = TestPostgres::new().await;
    migrate(pg.pool()).await.unwrap();
    let store = EventsStore::open(pg.pool().clone(), DEFAULT_TENANT_ID)
        .await
        .unwrap();
    let runtime = EventsRuntime::from_nats(client);
    let (verify, _) = verifier();
    let projector = start_events_projector(runtime.clone(), store.clone(), verify)
        .await
        .unwrap();

    let mut headers = async_nats::HeaderMap::new();
    headers.insert("Nats-Msg-Id", "binary");
    headers.append("X-Example", "first");
    headers.append("X-Example", "second");
    let subject = "events.v1.test.Changed";
    let body = b"\xff\0hello\\u0000";
    let original = context
        .publish_with_headers(subject, headers.clone(), body.as_slice().into())
        .await
        .unwrap()
        .await
        .unwrap();
    let detail = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Some(detail) = store
                .inspect_event(&runtime, Some("binary"), None)
                .await
                .unwrap()
            {
                break detail;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("inspect projected message");
    assert_eq!(detail["event"]["payload"], STANDARD.encode(body));
    assert_eq!(detail["event"]["headers"]["X-Example"], "first,second");
    projector.stop().await;

    // Restore a different publication at exactly the same stream position.
    // Neither the sequence nor the message ID alone proves its identity.
    for change in ["header", "payload", "subject"] {
        context.delete_stream("trellis").await.unwrap();
        create_event_stream(&context, -1).await;
        let mut modified = headers.clone();
        let mut bytes = *body;
        let mut target = subject;
        match change {
            "header" => {
                modified.insert("X-Example", "first");
                modified.append("X-Example", "third");
            }
            "payload" => bytes[0] ^= 1,
            _ => target = "events.v1.test.Other",
        }
        let ack = context
            .publish_with_headers(target, modified, bytes.to_vec().into())
            .await
            .unwrap()
            .await
            .unwrap();
        assert_eq!(ack.sequence, original.sequence);
        let result = store
            .inspect_event(&runtime, None, Some(ack.sequence))
            .await;
        assert!(
            matches!(
                result,
                Err(EventsStoreError::MessageMismatch(seq)) if seq == original.sequence
            ),
            "{change}"
        );
    }

    // Losing the stream itself must not be reported as ordinary message expiry.
    context.delete_stream("trellis").await.unwrap();
    assert!(matches!(
        store.inspect_event(&runtime, Some("binary"), None).await,
        Err(EventsStoreError::Broker(_))
    ));
}
