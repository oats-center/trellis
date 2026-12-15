use super::control::*;
use super::*;
use trellis_protocol::{PrincipalKind, SessionBinding};

struct TestUploadOp<const STREAM: bool>;

impl<const STREAM: bool> OperationDescriptor for TestUploadOp<STREAM> {
    type Input = Value;
    type Progress = Value;
    type Output = Value;
    type Update = Value;
    type UpdateEvidence = crate::client::NoOperationUpdates;
    type Error = OperationFailure;

    const API_ID: &'static str = "example.test.v1";
    const KEY: &'static str = "example.test@v1:operation:Ingest";
    const SUBJECT: &'static str = "example.test.v1.operation.ingest";
    const CANCELABLE: bool = true;
    const UPLOAD: bool = true;
    const STREAM: bool = STREAM;
    const INPUT_SCHEMA_JSON: &'static str = "{}";
    const PROGRESS_SCHEMA_JSON: Option<&'static str> = None;
    const OUTPUT_SCHEMA_JSON: &'static str = "{}";
    const UPDATE_SCHEMA_JSON: Option<&'static str> = None;
    const SIGNAL_INPUT_SCHEMAS_JSON: &'static str = "{}";
}

fn test_caller() -> crate::client::AuthenticatedCaller {
    crate::client::AuthenticatedCaller {
        authority_digest: "digest".to_owned(),
        principal_id: "U01J00000000000000000000001".to_owned(),
        principal_kind: PrincipalKind::User,
        binding: SessionBinding::Browser {
            client_id: "trellis.cli".to_owned(),
            origin: "https://localhost".to_owned(),
        },
        authorization_session_id: "SE01J00000000000000000000002".to_owned(),
        runtime_id: "runtime-1".to_owned(),
        session_public_key: "key-1".to_owned(),
        inbox_prefix: "inbox.1".to_owned(),
        login_session_id: None,
        oauth_grant_id: None,
        http: None,
        capabilities: Vec::new(),
        apis: Vec::new(),
        user: None,
    }
}

#[test]
fn operation_upload_grant_omits_staging_cap_for_stream_operations() {
    let caller = test_caller();
    let before = OffsetDateTime::now_utc();
    let stream_grant = operation_upload_grant::<TestUploadOp<true>>(
        "service", "svc-key", "conn-1", &caller, 1_048_576, None,
    )
    .expect("stream operation upload grant");
    let staged_grant = operation_upload_grant::<TestUploadOp<false>>(
        "service", "svc-key", "conn-1", &caller, 1_048_576, None,
    )
    .expect("staged operation upload grant");

    assert_eq!(stream_grant.max_bytes, None);
    assert_eq!(
        staged_grant.max_bytes,
        Some(trellis_protocol::transfer::TRANSFER_OPERATION_UPLOAD_MAX_BYTES)
    );

    let stream_expiry = OffsetDateTime::parse(&stream_grant.expires_at, &Rfc3339).unwrap();
    let staged_expiry = OffsetDateTime::parse(&staged_grant.expires_at, &Rfc3339).unwrap();
    assert!((stream_expiry - before).whole_seconds() >= 3_590);
    assert!((staged_expiry - before).whole_seconds() <= 905);
}
