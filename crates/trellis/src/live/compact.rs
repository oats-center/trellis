//! Binary Live DATA and credit framing.
use super::{CONTEXT_HEADER, SESSION_HEADER};
use async_nats::HeaderMap;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD as B64, Engine};
use bytes::Bytes;
use ed25519_dalek::{Signature, Signer as _, SigningKey, VerifyingKey};
use trellis_protocol::SessionRequest;

pub(super) struct Data {
    pub first: u64,
    pub values: Vec<serde_json::Value>,
    /// Exact body length, charged once for all values.
    pub charge: u64,
}

/// Parse an authenticated body within the negotiated limit.
pub(super) fn decode_data(signed: &[u8], limit: u64) -> Option<Data> {
    use super::{DATA_PREFIX_BYTES, DATA_TRAILER_BYTES, MAX_GROUP};
    let charge = (signed.len() + DATA_TRAILER_BYTES) as u64;
    if charge > limit {
        return None;
    }
    let first = u64::from_be_bytes(signed.get(1..DATA_PREFIX_BYTES)?.try_into().ok()?);
    let payload = &signed[DATA_PREFIX_BYTES..];
    let values = match signed[0] {
        b'D' if first != 0 => vec![serde_json::from_slice(payload).ok()?],
        b'G' if first > 1 && charge <= super::MAX_GROUP_BYTES => {
            let (&count, json) = payload.split_first()?;
            let values: Vec<serde_json::Value> = serde_json::from_slice(json).ok()?;
            if values.len() != usize::from(count) || !(2..=MAX_GROUP).contains(&values.len()) {
                return None;
            }
            first.checked_add(values.len() as u64 - 1)?;
            values
        }
        _ => return None,
    };
    Some(Data {
        first,
        values,
        charge,
    })
}

/// One consumer credit: tag, received and consumed cursors, authority digest
/// and signature.
pub(super) const CREDIT_BYTES: usize = 1 + 8 + 8 + 32 + 64;
const CREDIT_SIGNED_BYTES: usize = CREDIT_BYTES - 64;

pub(super) fn seal_credit(
    key: &SigningKey,
    subject: &str,
    context: &str,
    received: u64,
    consumed: u64,
) -> Option<Bytes> {
    let mut bytes = Vec::with_capacity(CREDIT_BYTES);
    bytes.push(b'C');
    bytes.extend(received.to_be_bytes());
    bytes.extend(consumed.to_be_bytes());
    bytes.extend(B64.decode(context).ok()?);
    let digest = trellis_protocol::live::live_credit_proof_digest(subject, &bytes).ok()?;
    bytes.extend(key.sign(&digest).to_bytes());
    (bytes.len() == CREDIT_BYTES).then(|| bytes.into())
}

pub(super) struct Credit {
    pub received: u64,
    pub consumed: u64,
    /// Authority digest that the consumer signed under.
    pub context: String,
}

/// Authenticate one credit with the session's pinned consumer key.
pub(super) fn open_credit(key: &VerifyingKey, subject: &str, bytes: &[u8]) -> Option<Credit> {
    if bytes.len() != CREDIT_BYTES || bytes[0] != b'C' {
        return None;
    }
    let (signed, signature) = bytes.split_at(CREDIT_SIGNED_BYTES);
    let digest = trellis_protocol::live::live_credit_proof_digest(subject, signed).ok()?;
    key.verify_strict(&digest, &Signature::from_slice(signature).ok()?)
        .ok()?;
    Some(Credit {
        received: u64::from_be_bytes(signed[1..9].try_into().ok()?),
        consumed: u64::from_be_bytes(signed[9..17].try_into().ok()?),
        context: B64.encode(&signed[17..]),
    })
}

/// Request metadata for the JSON controls.
pub(super) fn request_headers(
    request: &SessionRequest,
    session_key: &str,
    proof: &str,
) -> Result<HeaderMap, serde_json::Error> {
    let mut headers = HeaderMap::new();
    headers.insert(
        "Trellis-Session-Request",
        serde_json::to_string(request)?.as_str(),
    );
    headers.insert(CONTEXT_HEADER, request.authority_digest.as_str());
    headers.insert(SESSION_HEADER, session_key);
    headers.insert("proof", proof);
    headers.insert("iat", request.issued_at.to_string().as_str());
    headers.insert("request-id", request.request_id.as_str());
    headers.insert(
        "Trellis-Api-Generation",
        request.api_generation.get().to_string().as_str(),
    );
    headers.insert(
        "Trellis-Accepted-Revision",
        request.accepted_revision.get().to_string().as_str(),
    );
    Ok(headers)
}

#[cfg(test)]
mod tests {
    use super::{decode_data, open_credit, seal_credit};

    #[test]
    fn credit_authenticates_every_field_and_its_session() {
        let key = ed25519_dalek::SigningKey::from_bytes(&[7; 32]);
        let context = "A".repeat(43);
        let sealed = seal_credit(&key, "live.observe.a", &context, 9, 5).unwrap();
        let credit = open_credit(&key.verifying_key(), "live.observe.a", &sealed).unwrap();
        assert_eq!((credit.received, credit.consumed), (9, 5));
        assert_eq!(credit.context, context);
        assert!(open_credit(&key.verifying_key(), "live.observe.b", &sealed).is_none());
        let other = ed25519_dalek::SigningKey::from_bytes(&[8; 32]);
        assert!(open_credit(&other.verifying_key(), "live.observe.a", &sealed).is_none());
        for index in 0..sealed.len() {
            let mut changed = sealed.to_vec();
            changed[index] ^= 1;
            assert!(open_credit(&key.verifying_key(), "live.observe.a", &changed).is_none());
        }
        assert!(open_credit(&key.verifying_key(), "live.observe.a", &sealed[1..]).is_none());
    }

    #[test]
    fn grouped_data_requires_a_complete_bounded_sequence() {
        let mut signed = b"G".to_vec();
        signed.extend(2u64.to_be_bytes());
        signed.extend(b"\x02[1,23]");
        let data = decode_data(&signed, 112).unwrap();
        assert_eq!((data.first, data.charge), (2, 112));
        assert_eq!(data.values, [1, 23]);
        assert!(decode_data(&signed, 111).is_none());
        for end in 0..signed.len() {
            assert!(decode_data(&signed[..end], 1024).is_none());
        }
        let mut full = signed.clone();
        full.resize(
            super::super::MAX_GROUP_BYTES as usize - super::super::DATA_TRAILER_BYTES,
            b' ',
        );
        assert!(decode_data(&full, 1 << 20).is_some());
        full.push(b' ');
        assert!(decode_data(&full, 1 << 20).is_none());
        let mut invalid = signed.clone();
        invalid.push(0);
        assert!(decode_data(&invalid, 1024).is_none());
        for first in [0, 1, u64::MAX] {
            let mut invalid = signed.clone();
            invalid[1..9].copy_from_slice(&first.to_be_bytes());
            assert!(decode_data(&invalid, 1024).is_none());
        }
        // Too few, too many or a different number of members than announced.
        for (count, json) in [(1, "[1]"), (2, "[1]"), (2, "[1,2,3]"), (2, "{}")] {
            let mut invalid = signed[..9].to_vec();
            invalid.push(count);
            invalid.extend(json.as_bytes());
            assert!(decode_data(&invalid, 1024).is_none());
        }
        let mut oversized = signed[..9].to_vec();
        oversized.push(17);
        oversized.extend(serde_json::to_vec(&[0; 17]).unwrap());
        assert!(decode_data(&oversized, 1024).is_none());
    }
}
