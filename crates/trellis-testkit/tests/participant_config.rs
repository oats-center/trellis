//! A Rust service reads its settings as the generated `Config` struct and
//! follows live changes, while restart-only fields keep their connect value.
use std::time::Duration;

use runtime_trellis::participants::runtime_trellis_configured_service::{Participant, Provider};
use serde_json::json;
use trellis_testkit::TrellisTestRuntime;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rust_service_reads_typed_settings_and_follows_live_changes() {
    let mut runtime = TrellisTestRuntime::builder().start().await.unwrap();
    let identity = runtime
        .register_service::<Participant>("configured")
        .await
        .unwrap();
    runtime
        .set_config(
            &identity,
            json!({ "endpoint": "https://one.example" }),
            json!({ "apiKey": "k1" }),
        )
        .await
        .unwrap();
    let mut service = Participant::connect(identity.connect_options())
        .await
        .unwrap();
    let mut config = Provider::new(&mut service).config();
    let current = config.current().unwrap();
    assert_eq!(current.endpoint, "https://one.example");
    assert_eq!(current.api_key, "k1");
    assert_eq!(
        current.signing_key,
        trellis_rs::generated::Nullable::Null,
        "an optional secret reads null"
    );
    assert_eq!(current.port, 8080);
    assert_eq!(serde_json::to_value(&current.level).unwrap(), json!("info"));
    assert_eq!(config.revision().deployment, Some(1));

    runtime
        .set_config(
            &identity,
            json!({ "level": "debug", "port": 9090 }),
            json!({}),
        )
        .await
        .unwrap();
    let changed = tokio::time::timeout(Duration::from_secs(10), config.changed())
        .await
        .expect("a live change arrives")
        .unwrap();
    assert_eq!(
        serde_json::to_value(&changed.level).unwrap(),
        json!("debug")
    );
    assert_eq!(
        changed.port, 8080,
        "a restart-only field waits for reconnect"
    );
    assert_eq!(config.revision().deployment, Some(2));
    runtime.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rust_native_app_reads_typed_settings_and_availability() {
    use runtime_trellis::apps::runtime_trellis_configured_rich_agent::{Client, Request};

    let mut runtime = TrellisTestRuntime::builder().start().await.unwrap();
    let app = runtime
        .register_native_application::<Request>("configured-rich-agent")
        .await
        .unwrap();
    let user = runtime.create_user("rich-user").await.unwrap();
    let client_identity = runtime
        .login_native_application_as(&app, &user)
        .await
        .unwrap();
    let client = Client::connect(client_identity.connect_options())
        .await
        .unwrap();

    // Optional capability starts unavailable when not granted.
    assert!(
        !client
            .availability()
            .runtime_trellis_transport_growth_v1_growth_extend
    );

    // Typed config reads declared defaults including composite list<string>.
    let mut config = client.config();
    let current = config.current().unwrap();
    assert_eq!(current.greeting, "hello");
    assert_eq!(current.tags, vec!["alpha".to_owned(), "beta".to_owned()]);
    assert_eq!(config.revision().app, None);

    // Live admin update propagates through Config.Changed + Config.App.Get.
    runtime
        .set_app_config(
            app.client_id(),
            json!({ "greeting": "updated", "tags": ["gamma"] }),
        )
        .await
        .unwrap();
    let changed = tokio::time::timeout(Duration::from_secs(10), config.changed())
        .await
        .expect("live app config change arrives")
        .unwrap();
    assert_eq!(changed.greeting, "updated");
    assert_eq!(changed.tags, vec!["gamma".to_owned()]);
    assert_eq!(config.revision().app, Some(1));

    runtime.shutdown().await.unwrap();
}
