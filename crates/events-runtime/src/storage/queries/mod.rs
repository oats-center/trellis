//! Per-domain PostgreSQL 17+ queries for the `trellis_events` schema.

pub(crate) mod dead_letters;
pub(crate) mod events;
pub(crate) mod metadata;

use time::format_description::well_known::Rfc3339;
use time::OffsetDateTime;

use crate::storage::EventsStoreError;

pub(crate) fn sql_sequence(value: u64) -> Result<i64, EventsStoreError> {
    i64::try_from(value).map_err(|_| EventsStoreError::SequenceOutOfRange(value))
}

pub(crate) fn u64_from_i64(value: i64) -> u64 {
    u64::try_from(value).unwrap_or_default()
}

pub(crate) fn timestamp_nanos(value: &str) -> Result<i64, EventsStoreError> {
    let nanos = OffsetDateTime::parse(value, &Rfc3339)
        .map_err(|_| EventsStoreError::InvalidTimestamp(value.to_owned()))?
        .unix_timestamp_nanos();
    i64::try_from(nanos).map_err(|_| EventsStoreError::InvalidTimestamp(value.to_owned()))
}

/// Replaces NUL bytes (`\0`) that PostgreSQL `TEXT` rejects (SQLSTATE `22021`).
pub(crate) fn sanitize_pg_text(value: &str) -> std::borrow::Cow<'_, str> {
    if value.contains('\0') {
        std::borrow::Cow::Owned(value.replace('\0', "\u{FFFD}"))
    } else {
        std::borrow::Cow::Borrowed(value)
    }
}

/// Replaces NUL characters (`\u0000`) inside JSON strings and object keys that
/// PostgreSQL `JSONB` rejects (SQLSTATE `22P05`).
pub(crate) fn sanitize_pg_json(value: &mut serde_json::Value) {
    match value {
        serde_json::Value::String(s) => {
            if s.contains('\0') {
                *s = s.replace('\0', "\u{FFFD}");
            }
        }
        serde_json::Value::Array(items) => {
            for item in items {
                sanitize_pg_json(item);
            }
        }
        serde_json::Value::Object(map) => {
            let has_nul_key = map.keys().any(|key| key.contains('\0'));
            if has_nul_key {
                let old = std::mem::take(map);
                for (mut key, mut val) in old {
                    if key.contains('\0') {
                        key = key.replace('\0', "\u{FFFD}");
                    }
                    sanitize_pg_json(&mut val);
                    map.insert(key, val);
                }
            } else {
                for val in map.values_mut() {
                    sanitize_pg_json(val);
                }
            }
        }
        serde_json::Value::Null | serde_json::Value::Bool(_) | serde_json::Value::Number(_) => {}
    }
}
