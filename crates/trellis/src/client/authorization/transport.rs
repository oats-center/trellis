//! Broker admission reads and resource action markers for transport generations.

use std::time::Duration;

use async_nats::Client;

use super::super::TrellisClientError;

/// Broker subject that returns the caller's own authenticated connection info.
const OWN_USER_INFO_SUBJECT: &str = "$SYS.REQ.USER.INFO";

/// Confirm this socket received the marker for the signed CONNECT challenge.
///
/// Missing or malformed replies fail closed with a classified transport error.
pub(super) async fn confirm_own_admission(
    nats: &Client,
    expected: &str,
    timeout: Duration,
) -> Result<(), TrellisClientError> {
    let reply = tokio::time::timeout(
        timeout,
        nats.request(OWN_USER_INFO_SUBJECT, bytes::Bytes::new()),
    )
    .await
    .map_err(|_| {
        TrellisClientError::AuthorizationUnavailable("broker attachment read timed out".into())
    })?
    .map_err(|error| {
        TrellisClientError::AuthorizationUnavailable(format!(
            "broker attachment request failed: {}",
            error.kind()
        ))
    })?;
    let info = serde_json::from_slice::<serde_json::Value>(&reply.payload).map_err(|_| {
        TrellisClientError::AuthorizationUnavailable("broker attachment reply is not JSON".into())
    })?;
    let user = info
        .get("data")
        .and_then(|data| data.get("user"))
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| {
            TrellisClientError::AuthorizationUnavailable(
                "broker attachment reply has no user identity".into(),
            )
        })?;
    if user.strip_prefix("trellis.auth.v1:") != Some(expected) {
        return Err(TrellisClientError::AuthorizationUnavailable(
            "broker attachment identity mismatch".into(),
        ));
    }
    Ok(())
}

/// Resource family a client gates one operation on.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ResourceTransportKind {
    Kv,
    Store,
}

/// Resource operation a client distinguishes for transport admission.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ResourceTransportAction {
    /// An operation that only reads from the resource.
    Read,
    /// An operation that writes to the resource.
    Write,
}

/// The single subject the runtime grants to distinguish one resource action.
///
/// These are the minimal distinguishing markers from the runtime compiler's
/// `compile_resource`; a shared fixture pins them so they cannot drift from the
/// server silently. The response allowance is never part of the question.
pub fn resource_action_marker(
    kind: ResourceTransportKind,
    bucket: &str,
    action: ResourceTransportAction,
) -> String {
    match (kind, action) {
        (ResourceTransportKind::Kv, ResourceTransportAction::Read) => {
            format!("$JS.API.DIRECT.GET.KV_{bucket}")
        }
        (ResourceTransportKind::Kv, ResourceTransportAction::Write) => {
            format!("$KV.{bucket}.>")
        }
        (ResourceTransportKind::Store, ResourceTransportAction::Read) => {
            format!("$JS.API.STREAM.INFO.OBJ_{bucket}")
        }
        (ResourceTransportKind::Store, ResourceTransportAction::Write) => {
            format!("$O.{bucket}.C.>")
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resource_action_markers_match_the_shared_fixture() {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../integration/fixtures/protocol/resource-grants/vectors.json");
        let fixture: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(path).expect("resource-grant fixture"))
                .expect("resource-grant fixture json");
        for (kind, marker_kind) in [
            (ResourceTransportKind::Kv, "kv"),
            (ResourceTransportKind::Store, "store"),
        ] {
            let bucket = fixture[marker_kind]["bucket"].as_str().expect("bucket");
            for (action, field) in [
                (ResourceTransportAction::Read, "readMarker"),
                (ResourceTransportAction::Write, "writeMarker"),
            ] {
                let expected = fixture[marker_kind][field]
                    .as_str()
                    .expect("fixture marker");
                assert_eq!(
                    resource_action_marker(kind, bucket, action),
                    expected,
                    "{marker_kind} {field} must match the runtime compiler's grant"
                );
            }
        }
    }
}
