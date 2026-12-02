//! Pure scalar keyed-job slot admission and heartbeat-staleness transitions.
//!
//! Shared between Rust and TypeScript (via `protocol-wasm`) so both runtimes
//! agree on active-slot capacity, heartbeat staleness, and queue-depth
//! admission decisions without passing JSON payloads across WASM.

/// Outcome of evaluating a keyed-job slot admission or queue-depth check.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KeySlotDecision {
    /// A slot is available and the job may acquire it immediately.
    Acquire,
    /// All active slots are fresh and occupied; the job should wait in queue.
    Wait,
    /// Queue depth limit reached and policy is reject.
    RejectFull,
    /// Queue depth limit reached and policy is drop-oldest / supersede.
    ReplaceQueued,
}

/// Queue overflow policy code matching `JobQueueWhenFull`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KeyQueueOverflowPolicy {
    /// Reject new jobs when `queued_count >= max_queued`.
    Reject = 0,
    /// Replace/drop oldest queued job when `queued_count >= max_queued`.
    Replace = 1,
}

/// Return `true` when a heartbeat recorded at `last_heartbeat_ms` is stale at
/// `now_ms` given `heartbeat_ttl_ms`.
#[must_use]
pub const fn is_key_slot_heartbeat_stale(
    last_heartbeat_ms: i64,
    now_ms: i64,
    heartbeat_ttl_ms: u64,
) -> bool {
    let ttl = if heartbeat_ttl_ms > i64::MAX as u64 {
        i64::MAX
    } else {
        heartbeat_ttl_ms as i64
    };
    now_ms.saturating_sub(last_heartbeat_ms) > ttl
}

/// Evaluate whether a keyed job can acquire an active slot, must wait, or
/// exceeds queue-depth limits.
#[must_use]
pub const fn evaluate_key_slot_admission(
    fresh_active_count: u32,
    max_active: u32,
    queued_count: u32,
    max_queued: u32,
    has_queue_limit: bool,
    overflow_policy: KeyQueueOverflowPolicy,
) -> KeySlotDecision {
    if fresh_active_count < max_active {
        return KeySlotDecision::Acquire;
    }
    if has_queue_limit && queued_count >= max_queued {
        return match overflow_policy {
            KeyQueueOverflowPolicy::Reject => KeySlotDecision::RejectFull,
            KeyQueueOverflowPolicy::Replace => KeySlotDecision::ReplaceQueued,
        };
    }
    KeySlotDecision::Wait
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn heartbeat_staleness_boundary() {
        assert!(!is_key_slot_heartbeat_stale(1_000, 31_000, 30_000));
        assert!(is_key_slot_heartbeat_stale(1_000, 31_001, 30_000));
    }

    #[test]
    fn slot_admission_respects_active_and_queue_bounds() {
        assert_eq!(
            evaluate_key_slot_admission(0, 1, 0, 1, true, KeyQueueOverflowPolicy::Reject),
            KeySlotDecision::Acquire
        );
        assert_eq!(
            evaluate_key_slot_admission(1, 1, 0, 1, true, KeyQueueOverflowPolicy::Reject),
            KeySlotDecision::Wait
        );
        assert_eq!(
            evaluate_key_slot_admission(1, 1, 1, 1, true, KeyQueueOverflowPolicy::Reject),
            KeySlotDecision::RejectFull
        );
        assert_eq!(
            evaluate_key_slot_admission(1, 1, 1, 1, true, KeyQueueOverflowPolicy::Replace),
            KeySlotDecision::ReplaceQueued
        );
        assert_eq!(
            evaluate_key_slot_admission(1, 1, 10, 1, false, KeyQueueOverflowPolicy::Reject),
            KeySlotDecision::Wait
        );
    }
}
