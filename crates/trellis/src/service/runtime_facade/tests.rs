use super::durable_events::*;
use super::*;
use crate::service::{
    BootstrapBinding, EventConsumerReplay, EventConsumerReplayBinding,
    EventConsumerResourceBinding, KvResourceBinding, StoreResourceBinding,
};
use std::collections::BTreeMap;

#[test]
fn explicit_ephemeral_requires_a_declared_event_subscribe_need() {
    // A declared durable consumer alone grants no raw-subscribe authority.
    assert!(!ephemeral_event_authorized(&[], "Alpha"));
    assert!(!ephemeral_event_authorized(&["event:Beta"], "Alpha"));
    assert!(ephemeral_event_authorized(&["event:Alpha"], "Alpha"));
    assert!(ephemeral_event_authorized(
        &["event:Beta", "event:Alpha"],
        "Alpha"
    ));
}

fn binding() -> CoreBootstrapBinding {
    CoreBootstrapBinding::new(
        BootstrapBinding {
            contract_id: "example.service@v1".to_string(),
            digest: "sha256:test".to_string(),
        },
        ServiceResourceBindings {
            state: BTreeMap::new(),
            event_consumers: BTreeMap::from([(
                "projection".to_string(),
                EventConsumerResourceBinding {
                    resource_id: "consumer/projection".to_string(),
                    stream: "trellis".to_string(),
                    consumer_name: "svc-projection".to_string(),
                    filter_subjects: vec!["events.v1.Billing.Paid".to_string()],
                    replay: EventConsumerReplay::New,
                    concurrency: 1,
                    ack_wait_ms: 30_000,
                    max_deliver: 5,
                    backoff_ms: vec![1_000, 5_000],
                    replay_binding: EventConsumerReplayBinding {
                        stream: "trellis-replay".to_string(),
                        consumer_name: "svc-projection-replay".to_string(),
                    },
                },
            )]),
            jobs: None,
            kv: BTreeMap::from([(
                "drafts".to_string(),
                KvResourceBinding {
                    bucket: "svc_drafts".to_string(),
                    history: 3,
                    max_value_bytes: Some(4096),
                    ttl_ms: 60_000,
                },
            )]),
            store: BTreeMap::from([(
                "evidence".to_string(),
                StoreResourceBinding {
                    name: "svc_evidence".to_string(),
                    max_object_bytes: Some(8192),
                    max_total_bytes: None,
                    ttl_ms: 0,
                },
            )]),
        },
    )
}

fn event_consumer_binding(subjects: &[&str]) -> EventConsumerResourceBinding {
    EventConsumerResourceBinding {
        resource_id: "consumer/test".to_string(),
        stream: "trellis".to_string(),
        consumer_name: "consumer".to_string(),
        filter_subjects: subjects
            .iter()
            .map(|subject| (*subject).to_string())
            .collect(),
        replay: EventConsumerReplay::New,
        concurrency: 1,
        ack_wait_ms: 30_000,
        max_deliver: 5,
        backoff_ms: vec![1_000, 5_000],
        replay_binding: EventConsumerReplayBinding {
            stream: "trellis-replay".to_string(),
            consumer_name: "consumer-replay".to_string(),
        },
    }
}

#[test]
fn resolve_event_consumer_binding_infers_unique_group() {
    let bindings = BTreeMap::from([(
        "projection".to_string(),
        event_consumer_binding(&["events.v1.Billing.Paid"]),
    )]);

    let (group, binding) =
        resolve_event_consumer_binding(&bindings, "events.v1.Billing.Paid", None)
            .expect("binding resolves");

    assert_eq!(group, "projection");
    assert_eq!(binding.consumer_name, "consumer");
}

#[test]
fn core_bootstrap_maps_event_consumer_concurrency() {
    let mut resources = binding().resource_bindings();
    resources
        .event_consumers
        .get_mut("projection")
        .expect("projection event consumer binding")
        .concurrency = 4;

    assert_eq!(resources.event_consumers["projection"].concurrency, 4);
}

#[test]
fn durable_event_listener_concurrency_enforces_group_agreement() {
    assert!(validate_event_listener_concurrency("projection", 4, Some(4)).is_ok());
    assert!(matches!(
        validate_event_listener_concurrency("projection", 2, Some(4)),
        Err(ServiceRuntimeError::EventListenerConcurrencyMismatch {
            group,
            existing: 4,
            requested: 2
        }) if group == "projection"
    ));
    assert!(matches!(
        validate_event_listener_concurrency("projection", 0, None),
        Err(ServiceRuntimeError::InvalidEventListenerConcurrency {
            group,
            concurrency: 0
        }) if group == "projection"
    ));
}

#[test]
fn resolve_event_consumer_binding_rejects_invalid_group_selection() {
    let bindings = BTreeMap::from([(
        "projection".to_string(),
        event_consumer_binding(&["events.v1.Billing.Paid"]),
    )]);

    assert!(matches!(
        resolve_event_consumer_binding(&bindings, "events.v1.Missing", None),
        Err(ServiceRuntimeError::MissingEventConsumerGroup { subject })
            if subject == "events.v1.Missing"
    ));
    assert!(matches!(
        resolve_event_consumer_binding(
            &bindings,
            "events.v1.Billing.Paid",
            Some("missing"),
        ),
        Err(ServiceRuntimeError::EventConsumerGroupNotFound { group })
            if group == "missing"
    ));
    assert!(matches!(
        resolve_event_consumer_binding(
            &bindings,
            "events.v1.Other",
            Some("projection"),
        ),
        Err(ServiceRuntimeError::EventConsumerGroupSubjectMismatch { group, subject })
            if group == "projection" && subject == "events.v1.Other"
    ));
}

#[test]
fn resolve_event_consumer_binding_requires_group_for_ambiguous_match() {
    let bindings = BTreeMap::from([
        (
            "first".to_string(),
            event_consumer_binding(&["events.v1.Billing.Paid"]),
        ),
        (
            "second".to_string(),
            event_consumer_binding(&["events.v1.Billing.Paid"]),
        ),
    ]);

    assert!(matches!(
        resolve_event_consumer_binding(
            &bindings,
            "events.v1.Billing.Paid",
            None,
        ),
        Err(ServiceRuntimeError::AmbiguousEventConsumerGroup { subject, groups })
            if subject == "events.v1.Billing.Paid"
                && groups == vec!["first".to_string(), "second".to_string()]
    ));
}

#[test]
fn is_missing_durable_event_consumer_error_matches_only_missing_consumer_requests() {
    assert!(is_missing_durable_event_consumer_error(
        &TrellisClientError::NatsRequest("consumer not found".to_string())
    ));
    assert!(is_missing_durable_event_consumer_error(
        &TrellisClientError::NatsRequest("Consumer does not exist".to_string())
    ));
    assert!(is_missing_durable_event_consumer_error(
        &TrellisClientError::NatsRequest("no consumer available".to_string())
    ));
    assert!(!is_missing_durable_event_consumer_error(
        &TrellisClientError::NatsRequest("permissions violation".to_string())
    ));
    assert!(!is_missing_durable_event_consumer_error(
        &TrellisClientError::Timeout
    ));
}

#[tokio::test]
async fn a_loop_whose_consumer_lookup_failed_never_counts_as_attached() {
    let drain = EventDrain::default();
    let found = drain.attaching();
    let removed = drain.attaching();
    let failed = drain.attaching();
    drop(found);
    drop(removed);
    failed.failed();
    // The service would serve once this resolves: it must not, as one
    // loop's consumers were never found.
    let serving = tokio::time::timeout(Duration::from_millis(100), drain.attached()).await;
    assert!(serving.is_err());

    let drain = EventDrain::default();
    let found = drain.attaching();
    let removed = drain.attaching();
    drop(found);
    drop(removed);
    tokio::time::timeout(Duration::from_secs(1), drain.attached())
        .await
        .expect("every loop attached or was removed");
}

#[test]
fn deleting_an_opened_original_consumer_is_fatal() {
    let deleted = TrellisClientError::NatsRequest("consumer not found".to_string());

    assert!(missing_durable_event_consumer_is_retryable(
        &deleted, false, false
    ));
    assert!(!missing_durable_event_consumer_is_retryable(
        &deleted, false, true
    ));
    assert!(missing_durable_event_consumer_is_retryable(
        &deleted, true, true
    ));
}

#[test]
fn durable_event_progress_interval_has_one_millisecond_minimum() {
    assert_eq!(
        durable_event_progress_interval(Duration::from_millis(1)),
        Duration::from_millis(1)
    );
    assert_eq!(
        durable_event_progress_interval(Duration::from_millis(2)),
        Duration::from_millis(1)
    );
    assert_eq!(
        durable_event_progress_interval(Duration::from_millis(6)),
        Duration::from_millis(2)
    );
}
