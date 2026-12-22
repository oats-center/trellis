//! Live observation sessions shared by Live and Operation observation.
//!
//! This module owns the per-connection session runtime: retained authority
//! guards, prepared provider and consumer sessions, the serialized control and
//! publication paths, and the public owned subscription handle. It is
//! crate-private assembly; the public surface is re-exported from the crate
//! root.
#![allow(
    dead_code,
    reason = "liveness, stall, and Operation observation still consume remaining engine items"
)]

pub(crate) mod authority;
pub(crate) mod client_open;
mod compact;
pub(crate) mod deadlines;
pub(crate) mod manager;

pub use manager::LiveSessionManager;
pub(crate) mod provider;
pub(crate) mod provider_engine;
pub(crate) mod subscription;
pub(crate) mod telemetry;
pub(crate) mod types;
pub(crate) mod watch;

pub use types::{
    CloseCleanupState, CloseRemoteState, LiveCancellation, LiveCloseReceipt, LiveEnd,
    LiveEndReason, LiveErrorCode, LiveStreamError,
};
pub use watch::{watch_live, LiveWatchConfig, LiveWatchEvent, LiveWatchOutcome};

// Local caps within the negotiated frame and byte window. Both endpoints
// derive the same credit cadence from the selected action.
fn sample_window(delivery: trellis_protocol::live::LiveDelivery) -> Option<u64> {
    use trellis_protocol::live::LiveDelivery;
    match delivery {
        LiveDelivery::Ordered => None,
        LiveDelivery::Latest => Some(16),
        LiveDelivery::BestEffort => Some(6),
    }
}

// Both DATA forms sign the tag, first sequence and entire payload. Credit
// charges each publication once, at its exact body length.
const MAX_GROUP: usize = 16;
/// Largest grouped DATA body; a larger reading always travels alone.
const MAX_GROUP_BYTES: u64 = 65_536;
const DATA_PREFIX_BYTES: usize = 1 + 8;
const DATA_TRAILER_BYTES: usize = 32 + 64;

// Only JSON control messages carry NATS proof headers.
const CONTEXT_HEADER: async_nats::HeaderName =
    async_nats::HeaderName::from_static("authorization-context");
const SESSION_HEADER: async_nats::HeaderName = async_nats::HeaderName::from_static("session-key");
const PROOF_HEADER: async_nats::HeaderName =
    async_nats::HeaderName::from_static("trellis-live-proof");
