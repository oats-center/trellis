use std::collections::BTreeMap;

use base64::Engine as _;
use serde::Serialize;
use sha2::{Digest as _, Sha256};

use crate::{identifiers::validate_logical_name, ProtocolError};

/// Exact generated event identity carried by a signed publication.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EventDescriptorIdentity {
    api_id: String,
    event_name: String,
    parameter_count: usize,
}

impl EventDescriptorIdentity {
    /// Return the qualified API identity.
    #[must_use]
    pub fn api_id(&self) -> &str {
        &self.api_id
    }

    /// Return the exact API-local event name.
    #[must_use]
    pub fn event_name(&self) -> &str {
        &self.event_name
    }

    /// Return the exact number of subject parameters declared by the descriptor.
    #[must_use]
    pub const fn parameter_count(&self) -> usize {
        self.parameter_count
    }
}

/// Subjects derived for a set of communication surfaces.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DerivedApiSubjects {
    /// RPC subjects keyed by logical name.
    pub rpc: BTreeMap<String, String>,
    /// Operation subjects keyed by logical name.
    pub operations: BTreeMap<String, String>,
    /// Event base and wildcard subjects keyed by logical name.
    pub events: BTreeMap<String, DerivedEventSubjects>,
    /// Live subjects keyed by logical name.
    pub lives: BTreeMap<String, String>,
}

/// Base, publish template, and wildcard subscription subjects for one event.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DerivedEventSubjects {
    /// Event subject before parameter tokens are appended.
    pub base: String,
    /// Publish subject template with JSON-pointer placeholders for parameters.
    pub template: String,
    /// Subscription subject with one wildcard per event parameter.
    pub wildcard: String,
}

fn subject_token(value: &str) -> String {
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(value.as_bytes())
}

/// Encode one UTF-8 logical identity as its canonical unpadded base64url subject token.
#[must_use]
pub fn encode_subject_token(value: &str) -> String {
    subject_token(value)
}

/// Encode one event descriptor identity into its canonical opaque wire form.
///
/// # Errors
///
/// Returns [`ProtocolError::InvalidIdentifier`] for an invalid API ID, event
/// name, or parameter count that cannot be represented on the wire.
pub fn encode_event_descriptor_identity(
    api_id: &str,
    event_name: &str,
    parameter_count: usize,
) -> Result<String, ProtocolError> {
    crate::validate_api_id(api_id)?;
    validate_logical_name(event_name)?;
    let parameter_count =
        u32::try_from(parameter_count).map_err(|_| ProtocolError::InvalidIdentifier {
            field: "event parameter count",
            reason: "must fit an unsigned 32-bit integer",
        })?;
    Ok(format!(
        "v1.{}.{}.{parameter_count}",
        subject_token(api_id),
        subject_token(event_name)
    ))
}

/// Parse and validate a canonical opaque event descriptor identity.
///
/// # Errors
///
/// Returns [`ProtocolError::InvalidIdentifier`] when the value is malformed or
/// non-canonical.
pub fn decode_event_descriptor_identity(
    value: &str,
) -> Result<EventDescriptorIdentity, ProtocolError> {
    let invalid = || ProtocolError::InvalidIdentifier {
        field: "event descriptor identity",
        reason: "must be canonical v1 descriptor identity",
    };
    let mut parts = value.split('.');
    if parts.next() != Some("v1") {
        return Err(invalid());
    }
    let api_token = parts.next().ok_or_else(invalid)?;
    let event_token = parts.next().ok_or_else(invalid)?;
    let parameter_token = parts.next().ok_or_else(invalid)?;
    if parts.next().is_some() || parameter_token.is_empty() {
        return Err(invalid());
    }
    let decode = |token: &str| {
        let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .decode(token)
            .map_err(|_| invalid())?;
        String::from_utf8(bytes).map_err(|_| invalid())
    };
    let api_id = decode(api_token)?;
    let event_name = decode(event_token)?;
    let parameter_count = parameter_token.parse::<u32>().map_err(|_| invalid())? as usize;
    if parameter_count.to_string() != parameter_token
        || encode_event_descriptor_identity(&api_id, &event_name, parameter_count)? != value
    {
        return Err(invalid());
    }
    Ok(EventDescriptorIdentity {
        api_id,
        event_name,
        parameter_count,
    })
}

/// Validate that a concrete event subject has exactly the descriptor's shape.
///
/// # Errors
///
/// Returns [`ProtocolError::InvalidIdentifier`] when the subject is not the
/// descriptor-derived base followed by exactly its declared parameter tokens.
pub fn validate_event_descriptor_subject(
    identity: &EventDescriptorIdentity,
    subject: &str,
) -> Result<(), ProtocolError> {
    let base = derive_event_subject(identity.api_id(), identity.event_name())?;
    let suffix = subject
        .strip_prefix(&base)
        .ok_or(ProtocolError::InvalidIdentifier {
            field: "event subject",
            reason: "must match the signed event descriptor identity",
        })?;
    let parameters = if suffix.is_empty() {
        0
    } else {
        let suffix = suffix
            .strip_prefix('.')
            .ok_or(ProtocolError::InvalidIdentifier {
                field: "event subject",
                reason: "must match the signed event descriptor identity",
            })?;
        let tokens = suffix.split('.').collect::<Vec<_>>();
        if tokens.iter().any(|token| token.is_empty()) {
            return Err(ProtocolError::InvalidIdentifier {
                field: "event subject",
                reason: "contains an empty parameter token",
            });
        }
        tokens.len()
    };
    if parameters != identity.parameter_count() {
        return Err(ProtocolError::InvalidIdentifier {
            field: "event subject",
            reason: "parameter suffix does not match the signed descriptor shape",
        });
    }
    Ok(())
}

fn derive_bound_subject(
    family: &str,
    api_id: &str,
    provider_deployment_id: &str,
    action: &str,
) -> Result<String, ProtocolError> {
    crate::validate_api_id(api_id)?;
    validate_logical_name(action)?;
    if provider_deployment_id.is_empty() {
        return Err(ProtocolError::InvalidIdentifier {
            field: "provider deployment id",
            reason: "must not be empty",
        });
    }
    Ok(format!(
        "{family}.v1.{}.{}.{}",
        subject_token(api_id),
        subject_token(provider_deployment_id),
        action
    ))
}

/// Derive a deployment-bound RPC subject.
pub fn derive_bound_rpc_subject(
    api_id: &str,
    provider_deployment_id: &str,
    action: &str,
) -> Result<String, ProtocolError> {
    derive_bound_subject("rpc", api_id, provider_deployment_id, action)
}

/// Derive a deployment-bound Operation start subject.
pub fn derive_bound_operation_subject(
    api_id: &str,
    provider_deployment_id: &str,
    action: &str,
) -> Result<String, ProtocolError> {
    derive_bound_subject("operation", api_id, provider_deployment_id, action)
}

/// Derive a deployment-bound standalone live open subject.
///
/// The standalone family is `live.v1.route.<token>.<token>.<action>`; the
/// Operation family remains `operation.v1.<token>.<token>.<action>`.
pub fn derive_bound_live_subject(
    api_id: &str,
    provider_deployment_id: &str,
    action: &str,
) -> Result<String, ProtocolError> {
    crate::validate_api_id(api_id)?;
    validate_logical_name(action)?;
    if provider_deployment_id.is_empty() {
        return Err(ProtocolError::InvalidIdentifier {
            field: "provider deployment id",
            reason: "must not be empty",
        });
    }
    Ok(format!(
        "live.v1.route.{}.{}.{}",
        subject_token(api_id),
        subject_token(provider_deployment_id),
        action
    ))
}

/// Subject on which Auth announces an issuer key rotation or revocation.
///
/// Every session may subscribe to it. On the notice a session renews its
/// authority, so it holds authority the current key signed, and re-reads the
/// signed state of each rotated-out key still inside its live overlap, so a
/// revoked key stops authorizing live use at once. The message carries
/// nothing; only Auth publishes it, and clients act only on signed material.
pub const ISSUER_NOTICE_SUBJECT: &str = "trellis.auth.issuers";

/// Prefix of the subjects on which Auth announces new providers of an API.
pub const PROVIDERS_NOTICE_SUBJECT_PREFIX: &str = "trellis.auth.providers.";

/// Derive the subject on which Auth announces that a deployment became a
/// reachable provider of `api_id`.
///
/// A caller's transport policy names each provider deployment it may reach, so
/// a session admitted before that provider renews its authority on this
/// notice instead of waiting for its scheduled renewal. The message carries
/// nothing; only Auth publishes it, and a renewal grants only what Auth signs.
///
/// # Errors
///
/// Returns [`ProtocolError::InvalidIdentifier`] for an invalid API ID.
pub fn derive_providers_notice_subject(api_id: &str) -> Result<String, ProtocolError> {
    crate::validate_api_id(api_id)?;
    Ok(format!(
        "{PROVIDERS_NOTICE_SUBJECT_PREFIX}{}",
        subject_token(api_id)
    ))
}

/// Derive the one queue shared by replicas subscribed to an exact route.
#[must_use]
pub fn route_queue_group(subscription_subject: &str) -> String {
    let digest = Sha256::digest(subscription_subject.as_bytes());
    format!(
        "trellis.{}",
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(digest)
    )
}

/// Derive the canonical RPC subject of one action of a qualified API:
/// `rpc.v1.<api-token>.<action>`.
///
/// The API identity token keeps two APIs that share a name in different
/// packages or workspaces apart on the wire.
///
/// # Errors
///
/// Returns [`ProtocolError::InvalidIdentifier`] for an invalid qualified API ID
/// or action name.
pub fn derive_rpc_subject(api_id: &str, action: &str) -> Result<String, ProtocolError> {
    derive_api_subject("rpc", api_id, action)
}

/// Derive the canonical start subject of one Operation of a qualified API:
/// `operations.v1.<api-token>.<action>`.
///
/// Only the start subject is canonical; a started Operation's status and
/// control requests go to its owner route
/// ([`derive_bound_operation_subject`]).
///
/// # Errors
///
/// Returns [`ProtocolError::InvalidIdentifier`] for an invalid qualified API ID
/// or action name.
pub fn derive_operation_subject(api_id: &str, action: &str) -> Result<String, ProtocolError> {
    derive_api_subject("operations", api_id, action)
}

/// Return the shared base for a contract Broadcast. A publisher appends its runtime ID.
///
/// # Errors
/// Rejects malformed API or action identifiers.
pub fn derive_broadcast_subject(api_id: &str, action: &str) -> Result<String, ProtocolError> {
    derive_api_subject("broadcast", api_id, action)
}

/// Derive an API-qualified event base subject.
///
/// # Errors
///
/// Returns [`ProtocolError::InvalidIdentifier`] for an invalid qualified API ID
/// or event action path.
pub fn derive_event_subject(api_id: &str, action: &str) -> Result<String, ProtocolError> {
    crate::validate_api_id(api_id)?;
    validate_logical_name(action)?;
    // These platform notifications share the signed message envelope, but
    // must never enter the application Event stream.
    let namespace = match api_id {
        "trellis.health@v1" => "health",
        "trellis.auth@v1" => "auth",
        _ => "events",
    };
    Ok(format!(
        "{namespace}.v1.{}.{}",
        subject_token(api_id),
        action
    ))
}

/// Derive an event subscription subject with one wildcard per parameter.
///
/// Parameter order is defined by the semantic API; this function appends one
/// wildcard token for each parameter without reordering it.
///
/// # Errors
///
/// Returns [`ProtocolError::InvalidIdentifier`] for an invalid qualified API ID
/// or event action path.
pub fn derive_event_wildcard_subject(
    api_id: &str,
    action: &str,
    parameter_count: usize,
) -> Result<String, ProtocolError> {
    let mut subject = derive_event_subject(api_id, action)?;
    for _ in 0..parameter_count {
        subject.push_str(".*");
    }
    Ok(subject)
}

/// Derive the canonical Live v1 opening subject for a qualified application API.
///
/// # Errors
///
/// Returns [`ProtocolError::InvalidIdentifier`] for an invalid `lineage@vN` API
/// identity or action name. The application major never selects the Live protocol.
pub fn derive_live_subject(api_id: &str, action: &str) -> Result<String, ProtocolError> {
    crate::validate_api_id(api_id)?;
    validate_logical_name(action)?;
    Ok(format!("live.v1.route.{}.{action}", subject_token(api_id)))
}

/// Return whether two tokenized event subject patterns can match the same subject.
///
/// `*` matches one token. Patterns with different token counts cannot overlap.
#[must_use]
pub fn event_patterns_overlap(left: &str, right: &str) -> bool {
    let left = left.split('.').collect::<Vec<_>>();
    let right = right.split('.').collect::<Vec<_>>();
    left.len() == right.len()
        && left
            .iter()
            .zip(right)
            .all(|(left, right)| left == &"*" || right == "*" || left == &right)
}

fn derive_api_subject(family: &str, api_id: &str, action: &str) -> Result<String, ProtocolError> {
    crate::validate_api_id(api_id)?;
    validate_logical_name(action)?;
    Ok(format!("{family}.v1.{}.{action}", subject_token(api_id)))
}

#[cfg(test)]
mod tests {
    use super::{
        derive_bound_operation_subject, derive_event_subject, derive_event_wildcard_subject,
        derive_rpc_subject, event_patterns_overlap, route_queue_group,
    };

    #[test]
    fn event_subjects_are_qualified_by_api_identity() {
        assert_eq!(
            derive_event_subject("acme-orders.runtime@v1", "Changed").unwrap(),
            "events.v1.YWNtZS1vcmRlcnMucnVudGltZUB2MQ.Changed"
        );
        assert_eq!(
            derive_event_wildcard_subject("other.runtime@v1", "Changed", 2).unwrap(),
            "events.v1.b3RoZXIucnVudGltZUB2MQ.Changed.*.*"
        );
    }

    #[test]
    fn rpc_subjects_keep_same_named_apis_of_two_workspaces_apart() {
        let ours =
            derive_rpc_subject("ghcr.io/krishi-diagnostics/krishi.samples@v1", "Get").unwrap();
        let theirs = derive_rpc_subject("ghcr.io/qlever-llc/krishi.samples@v1", "Get").unwrap();
        assert_ne!(ours, theirs);
        assert_ne!(route_queue_group(&ours), route_queue_group(&theirs));
        assert!(derive_rpc_subject("samples", "Get").is_err());
    }

    #[test]
    fn event_patterns_overlap_by_token() {
        assert!(event_patterns_overlap(
            "events.v1.Sites.Changed.*",
            "events.v1.Sites.Changed.eu"
        ));
        assert!(!event_patterns_overlap(
            "events.v1.Sites.Changed.*",
            "events.v1.Sites.Changed.eu.extra"
        ));
        assert!(!event_patterns_overlap(
            "events.v1.Sites.Changed.us",
            "events.v1.Sites.Changed.eu"
        ));
    }

    #[test]
    fn deployment_bound_subject_and_queue_are_stable() {
        let subject = derive_bound_operation_subject(
            "acme-orders.orders@v1",
            "deployment-01",
            "Refund.Start",
        )
        .unwrap();
        assert_eq!(
            subject,
            "operation.v1.YWNtZS1vcmRlcnMub3JkZXJzQHYx.ZGVwbG95bWVudC0wMQ.Refund.Start"
        );
        assert_eq!(
            route_queue_group(&subject),
            "trellis.XzNEqEQ-aqJzGNmO3z42LIzwJkDJnEgfRQIylDrYUUQ"
        );
    }
}
