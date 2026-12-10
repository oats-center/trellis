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
