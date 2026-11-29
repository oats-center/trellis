//! The IDs Trellis makes name their kind with a short prefix before the
//! ULID: a user's starts with `U`, a service deployment's with `S`, its
//! instance's with `SI` and a job's with `J`. An ID chosen from outside, as
//! an installation move or an administrator recreating a person gives one,
//! is kept exactly as it is given when it has its kind's prefix. A bare
//! ULID, one with another kind's prefix, in lowercase, or with characters
//! that would change a NATS subject is refused, and so is a bare ID that a
//! request names to look something up.
use runtime_trellis::participants::runtime_trellis_moving_service::{
    types::Value as Payload, Participant as Moving, Provider as MovingProvider,
};
use serde_json::json;
use trellis_protocol::model::{parse_id, IdKind};
use trellis_rs::auth::{discover_native_oauth, NativeCredentialScope, NativeOAuthClient};
use trellis_rs::client::{CallError, UserConnectOptions};
use trellis_runtime_apis::apis::trellis_auth_v1::rpc::{
    DeploymentsGet, DeploymentsGetError, UsersCreate, UsersCreateError,
};
use trellis_runtime_apis::apis::trellis_auth_v1::Client as AuthClient;
use trellis_testkit::TrellisTestRuntime;

fn wire<T: serde::de::DeserializeOwned>(value: serde_json::Value) -> T {
    serde_json::from_value(value).unwrap()
}

/// The runtime's administrator, signed in through the CLI's device flow to
/// create users and read deployments.
async fn administrator(runtime: &mut TrellisTestRuntime) -> AuthClient {
    let server = discover_native_oauth(runtime.trellis_url(), &runtime.trust_roots())
        .await
        .unwrap();
    let native = NativeOAuthClient::open(
        runtime.workdir().join("typed-ids-admin"),
        NativeCredentialScope {
            issuer: server.issuer.clone(),
            instance_id: server.trust.instance_id.clone(),
            account: server.trust.account.clone(),
            client_id: "trellis.cli".into(),
            credential_handle: ulid::Ulid::generate(),
        },
        server.trust.clone(),
    )
    .await
    .unwrap();
    let login = native
        .start_device(&json!([{
            "type": "trellis_capabilities",
            "required": [
                UsersCreate::CALLER_CAPABILITIES[0],
                DeploymentsGet::CALLER_CAPABILITIES[0]
            ],
            "optional": []
        }]))
        .await
        .unwrap();
    runtime
        .approve_device_login("trellis.cli", login.user_code())
        .await
        .unwrap();
    AuthClient::from_generated(
        trellis_rs::generated::Client::connect_user(UserConnectOptions::new(
            server.nats_servers,
            10_000,
            login.complete().await.unwrap(),
        ))
        .await
        .unwrap(),
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn new_ids_name_their_kind_and_only_prefixed_ones_are_taken() {
    let mut runtime = TrellisTestRuntime::builder().start().await.unwrap();
    let made = |id: &str, kind: IdKind| {
        assert!(
            id.starts_with(kind.prefix()) && parse_id(id, &[kind]).is_ok(),
            "{id} is not a new {kind:?} ID"
        );
    };

    let person = runtime.create_user("Pat").await.unwrap();
    made(person.principal_id(), IdKind::User);
    let service = runtime.register_service::<Moving>("typed").await.unwrap();
    made(service.deployment_id(), IdKind::ServiceDeployment);
    made(service.instance_id(), IdKind::ServiceInstance);
    // The service waits to connect until its required settings are set.
    runtime
        .set_config(
            &service,
            json!({ "label": "typed label" }),
            json!({ "apiKey": "typed-key-0123456789" }),
        )
        .await
        .unwrap();
    let mut running = Moving::connect(service.connect_options()).await.unwrap();
    let job = MovingProvider::new(&mut running)
        .jobs_client()
        .create_work(Payload {
            value: "typed work".into(),
            extra: Default::default(),
        })
        .await
        .unwrap();
    made(&job.identity().id, IdKind::Job);
    drop((job, running));

    let prefixed = IdKind::User.generate();
    let kept = runtime
        .create_user_as("prefixed-user", "prefixed-user", Some(&prefixed))
        .await
        .unwrap();
    assert_eq!(kept.principal_id(), prefixed);
    for (username, refused) in [
        ("another-kind", format!("S{}", ulid::Ulid::generate())),
        (
            "lowercase",
            format!("u{}", ulid::Ulid::generate()).to_lowercase(),
        ),
        ("wildcard", format!("U{}.*", ulid::Ulid::generate())),
    ] {
        assert!(
            runtime
                .create_user_as(username, username, Some(&refused))
                .await
                .is_err(),
            "user ID {refused} was accepted"
        );
    }

    // A bare ULID is refused as invalid input by Users.Create, and by a
    // deployment lookup, where a prefixed ID nothing has is simply not found.
    let auth = administrator(&mut runtime).await;
    let bare = ulid::Ulid::generate().to_string();
    let created = auth
        .users_create(&wire(json!({
            "userId": bare,
            "username": "bare-user",
            "displayName": "Bare user",
            "idempotencyKey": ulid::Ulid::generate().to_string(),
        })))
        .await;
    let Err(CallError::Declared(error)) = created else {
        panic!("a bare user ID was not refused: {created:?}");
    };
    assert!(
        matches!(error.as_ref(), UsersCreateError::ValidationError(_)),
        "{error:?}"
    );
    let lookup = |id: String| {
        let auth = &auth;
        async move {
            match auth
                .deployments_get(&wire(json!({ "deploymentId": id })))
                .await
            {
                Err(CallError::Declared(error)) => error,
                other => panic!("deployment {id} was found: {other:?}"),
            }
        }
    };
    let refused = lookup(ulid::Ulid::generate().to_string()).await;
    assert!(
        matches!(refused.as_ref(), DeploymentsGetError::ValidationError(_)),
        "{refused:?}"
    );
    let missing = lookup(IdKind::ServiceDeployment.generate()).await;
    let DeploymentsGetError::AuthError(missing) = missing.as_ref() else {
        panic!("{missing:?}");
    };
    assert_eq!(missing.payload().unwrap().code.as_ref(), "not_found");
    let found = auth
        .deployments_get(&wire(json!({ "deploymentId": service.deployment_id() })))
        .await
        .unwrap();
    assert_eq!(
        found.deployment.deployment_id.to_string(),
        service.deployment_id()
    );
    drop(auth);
    runtime.shutdown().await.unwrap();
}
