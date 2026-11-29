//! The IDs Trellis makes name their kind with a short prefix before the
//! ULID: a user's starts with `U`, a service deployment's with `S`, its
//! instance's with `SI`, a job's with `J`, a request's with `RQ`, an error
//! reference with `ER` and an event's with `EV`. An ID chosen from outside,
//! as an installation move or an administrator recreating a person gives
//! one, is kept exactly as it is given when it has its kind's prefix. A bare
//! ULID, one with another kind's prefix, in lowercase, or with characters
//! that would change a NATS subject is refused, and so is a bare ID that a
//! request names to look something up, and an idempotency key without `IK`.
use std::time::Duration;

use futures_util::StreamExt as _;
use runtime_trellis::participants::runtime_trellis_moving_service::{
    types::Value as Payload, Participant as Moving, Provider as MovingProvider,
};
use serde_json::{json, Value};
use trellis_protocol::model::{parse_id, IdKind};
use trellis_rs::auth::{discover_native_oauth, NativeCredentialScope, NativeOAuthClient};
use trellis_rs::client::{TrellisClient, TrellisClientError, UserConnectOptions};
use trellis_runtime_apis::apis::trellis_auth_v1::events::ConfigChanged;
use trellis_runtime_apis::apis::trellis_auth_v1::rpc::{DeploymentsGet, UsersCreate};
use trellis_testkit::{TestNatsUser, TrellisTestRuntime};

/// The runtime's administrator, signed in through the CLI's device flow to
/// create users and read deployments.
async fn administrator(runtime: &mut TrellisTestRuntime) -> TrellisClient {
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
    TrellisClient::connect_user(UserConnectOptions::new(
        server.nats_servers,
        10_000,
        login.complete().await.unwrap(),
    ))
    .await
    .unwrap()
}

/// Call an Auth RPC with `body` sent as it is, so the provider, not the
/// caller's codec, judges its IDs. A declared failure comes back as its
/// payload.
async fn call(
    admin: &TrellisClient,
    name: &str,
    subject: &str,
    body: Value,
) -> Result<Value, Value> {
    let action = trellis_protocol::CatalogActionIdentity {
        kind: trellis_protocol::ApiSurfaceKind::Rpc,
        name: name.into(),
        direction: trellis_protocol::PermissionAction::Call,
    };
    match admin
        .request_json_value(UsersCreate::API_ID, action, subject, &body)
        .await
    {
        Ok(reply) => Ok(reply),
        Err(TrellisClientError::RpcError(payload)) => Err(payload.value().unwrap().clone()),
        Err(other) => panic!("{name} failed outside its contract: {other:?}"),
    }
}

/// Whether `failure` is the RPC's declared validation failure.
fn invalid(failure: &Value) -> bool {
    failure["type"]
        .as_str()
        .is_some_and(|kind| kind.ends_with("ValidationError"))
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

    // Auth announces the settings change below as an event: its ID, in the
    // header and the payload, is an event ID.
    let broker = async_nats::ConnectOptions::with_credentials(
        &runtime.nats_creds(TestNatsUser::Trellis).await.unwrap(),
    )
    .unwrap()
    .add_root_certificates(runtime.trust_roots()[0].clone())
    .connect(runtime.nats_url())
    .await
    .unwrap();
    let mut changes = broker
        .subscribe(ConfigChanged::SUBSCRIBE_SUBJECT)
        .await
        .unwrap();
    broker.flush().await.unwrap();
    // The service waits to connect until its required settings are set.
    runtime
        .set_config(
            &service,
            json!({ "label": "typed label" }),
            json!({ "apiKey": "typed-key-0123456789" }),
        )
        .await
        .unwrap();
    let change = tokio::time::timeout(Duration::from_secs(10), changes.next())
        .await
        .expect("the settings change is announced")
        .unwrap();
    let header = change
        .headers
        .as_ref()
        .and_then(|headers| headers.get("Nats-Msg-Id"))
        .map(|id| id.as_str().to_owned())
        .unwrap();
    made(&header, IdKind::Event);
    let payload: Value = serde_json::from_slice(&change.payload).unwrap();
    assert_eq!(payload["eventId"], header.as_str(), "{payload}");
    drop((changes, broker));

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
        ("another-kind", IdKind::ServiceDeployment.generate()),
        ("lowercase", IdKind::User.generate().to_lowercase()),
        ("wildcard", format!("{}.*", IdKind::User.generate())),
    ] {
        assert!(
            runtime
                .create_user_as(username, username, Some(&refused))
                .await
                .is_err(),
            "user ID {refused} was accepted"
        );
    }

    // A bare user ID, and an idempotency key that is bare or another kind's,
    // are refused as invalid input; the same request with an `IK` key makes
    // the user.
    let admin = administrator(&mut runtime).await;
    let create = |user: &str, key: String| {
        json!({
            "userId": user,
            "username": format!("keyed-{}", user.to_lowercase()),
            "displayName": "Keyed user",
            "idempotencyKey": key,
        })
    };
    let user = IdKind::User.generate();
    for body in [
        create(
            &ulid::Ulid::generate().to_string(),
            IdKind::IdempotencyKey.generate(),
        ),
        create(&user, ulid::Ulid::generate().to_string()),
        create(&user, IdKind::Request.generate()),
    ] {
        let refused = call(&admin, "Users.Create", UsersCreate::SUBJECT, body.clone())
            .await
            .expect_err("a request with a bare or wrong-kind ID was accepted");
        assert!(invalid(&refused), "{body} was refused as {refused}");
    }
    let created = call(
        &admin,
        "Users.Create",
        UsersCreate::SUBJECT,
        create(&user, IdKind::IdempotencyKey.generate()),
    )
    .await
    .unwrap();
    assert_eq!(created["user"]["principalId"], user.as_str(), "{created}");

    // A deployment lookup refuses a bare ID; a prefixed one nothing has is
    // not found, and that failure's reference is an error reference, filed
    // under the caller's request ID.
    let lookup = |id: String| {
        call(
            &admin,
            "Deployments.Get",
            DeploymentsGet::SUBJECT,
            json!({ "deploymentId": id }),
        )
    };
    let refused = lookup(ulid::Ulid::generate().to_string())
        .await
        .unwrap_err();
    assert!(invalid(&refused), "{refused}");
    let missing = lookup(IdKind::ServiceDeployment.generate())
        .await
        .unwrap_err();
    assert!(missing.to_string().contains("not_found"), "{missing}");
    made(missing["id"].as_str().unwrap(), IdKind::ErrorReference);
    made(
        missing["context"]["requestId"].as_str().unwrap(),
        IdKind::Request,
    );
    let found = lookup(service.deployment_id().to_owned()).await.unwrap();
    assert_eq!(found["deployment"]["deploymentId"], service.deployment_id());
    drop(admin);
    runtime.shutdown().await.unwrap();
}
