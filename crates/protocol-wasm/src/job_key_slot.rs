//! Scalar WASM helpers for [`trellis_protocol::job_key_slot`].

use trellis_protocol::job_key_slot::{
    evaluate_key_slot_admission, is_key_slot_heartbeat_stale, KeyQueueOverflowPolicy,
    KeySlotDecision,
};
use wasm_bindgen::prelude::*;

/// Slot decision code: acquire immediately (`0`).
pub const KEY_SLOT_DECISION_ACQUIRE: u8 = 0;
/// Slot decision code: wait in queue (`1`).
pub const KEY_SLOT_DECISION_WAIT: u8 = 1;
/// Slot decision code: reject because queue is full (`2`).
pub const KEY_SLOT_DECISION_REJECT_FULL: u8 = 2;
/// Slot decision code: replace oldest queued job (`3`).
pub const KEY_SLOT_DECISION_REPLACE_QUEUED: u8 = 3;

/// Return `true` when a keyed-job heartbeat is stale at `now_ms`.
#[wasm_bindgen]
pub fn key_slot_heartbeat_stale(
    last_heartbeat_ms: f64,
    now_ms: f64,
    heartbeat_ttl_ms: f64,
) -> bool {
    is_key_slot_heartbeat_stale(
        last_heartbeat_ms as i64,
        now_ms as i64,
        heartbeat_ttl_ms.max(0.0) as u64,
    )
}

/// Evaluate keyed-job slot admission and return a decision code (`0..=3`).
#[wasm_bindgen]
pub fn key_slot_admission_decision(
    fresh_active_count: u32,
    max_active: u32,
    queued_count: u32,
    max_queued: u32,
    has_queue_limit: bool,
    replace_on_full: bool,
) -> u8 {
    let policy = if replace_on_full {
        KeyQueueOverflowPolicy::Replace
    } else {
        KeyQueueOverflowPolicy::Reject
    };
    match evaluate_key_slot_admission(
        fresh_active_count,
        max_active,
        queued_count,
        max_queued,
        has_queue_limit,
        policy,
    ) {
        KeySlotDecision::Acquire => KEY_SLOT_DECISION_ACQUIRE,
        KeySlotDecision::Wait => KEY_SLOT_DECISION_WAIT,
        KeySlotDecision::RejectFull => KEY_SLOT_DECISION_REJECT_FULL,
        KeySlotDecision::ReplaceQueued => KEY_SLOT_DECISION_REPLACE_QUEUED,
    }
}
