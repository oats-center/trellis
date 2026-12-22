//! Pure I/O-free data-plane flow control and credit scheduling state machines.
//!
//! Shared between the Rust SDK and `trellis-protocol-wasm` (TypeScript SDK) so
//! both runtimes enforce identical sequence, window, and credit-coalescing rules.

use std::collections::VecDeque;

/// Credit scheduling policy; `None` disables the byte threshold (Live).
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct CreditPolicy {
    /// Minimum cumulative unreported frames that force an immediate credit grant.
    pub frame_step: u64,
    /// Optional minimum cumulative unreported bytes that force an immediate credit grant.
    pub byte_step: Option<u64>,
    /// Maximum delay in milliseconds before flushing pending credit.
    pub max_delay_ms: f64,
}

/// One pending credit deadline in milliseconds, never a queue of acknowledgements.
#[derive(Clone, Debug, PartialEq)]
pub struct CreditScheduler {
    policy: CreditPolicy,
    deadline_ms: Option<f64>,
}

impl CreditScheduler {
    /// Create a scheduler using the owning protocol's unchanged policy.
    #[must_use]
    pub const fn new(policy: CreditPolicy) -> Self {
        Self {
            policy,
            deadline_ms: None,
        }
    }

    /// Schedule from cumulative *unreported* frame/byte counts, not per-call deltas.
    /// Repeated updates never postpone the first pending consumption deadline.
    pub fn note_pending(&mut self, now_ms: f64, frames: u64, bytes: u64) {
        if frames >= self.policy.frame_step
            || self.policy.byte_step.is_some_and(|step| bytes >= step)
        {
            self.force(now_ms);
        } else if self.deadline_ms.is_none() {
            self.deadline_ms = Some(now_ms + self.policy.max_delay_ms);
        }
    }

    /// Force a final or context-renewal credit using the endpoint's latest cursor.
    pub fn force(&mut self, now_ms: f64) {
        self.deadline_ms = Some(self.deadline_ms.map_or(now_ms, |old| old.min(now_ms)));
    }

    /// Earliest credit deadline in milliseconds for the owning task's timer.
    #[must_use]
    pub const fn next_due_ms(&self) -> Option<f64> {
        self.deadline_ms
    }

    /// Whether cumulative credit should be handed off now.
    #[must_use]
    pub fn is_due(&self, now_ms: f64) -> bool {
        self.deadline_ms.is_some_and(|deadline| now_ms >= deadline)
    }

    /// Clear after handoff or lifecycle teardown.
    pub fn clear(&mut self) {
        self.deadline_ms = None;
    }
}

/// Negotiated frame size and outstanding capacity.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FlowLimits {
    /// Maximum payload bytes permitted in a single frame.
    pub max_frame_bytes: u64,
    /// Maximum unconsumed frames permitted in flight.
    pub window_frames: u64,
    /// Maximum unconsumed payload bytes permitted in flight.
    pub window_bytes: u64,
}

/// Accounting failures; each protocol maps these onto its own error surface.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FlowError {
    /// Frame payload exceeds the negotiated `max_frame_bytes`.
    PayloadTooLarge,
    /// Outstanding frames or bytes would exceed the negotiated window.
    WindowFull,
    /// Peer credit cursor regressed, exceeded `highest_sent`, or had `consumed > received`.
    InvalidCursor,
    /// Sequence counter reached `u64::MAX`.
    SequenceExhausted,
}

impl FlowError {
    /// Stable numeric code for scalar WASM FFI (`0` is reserved for `Ok`).
    #[must_use]
    pub const fn code(self) -> u8 {
        match self {
            Self::PayloadTooLarge => 1,
            Self::WindowFull => 2,
            Self::InvalidCursor => 3,
            Self::SequenceExhausted => 4,
        }
    }
}

/// Pure sender accounting ledger. Only consumed credit releases capacity.
///
/// One publication carries one or more consecutive sequences and one byte
/// charge. Credit frees a slot per sequence, and the charge once the last
/// sequence of its publication is consumed.
#[derive(Clone, Debug)]
pub struct SenderWindowState {
    limits: FlowLimits,
    /// Last sequence and byte charge of each outstanding publication.
    outstanding: VecDeque<(u64, u64)>,
    outstanding_bytes: u64,
    highest_sent: u64,
    highest_received: u64,
    highest_consumed: u64,
    consumed_bytes: u128,
}

impl SenderWindowState {
    /// Create an empty sender window with protocol-owned limits.
    #[must_use]
    pub fn new(limits: FlowLimits) -> Self {
        Self {
            limits,
            outstanding: VecDeque::new(),
            outstanding_bytes: 0,
            highest_sent: 0,
            highest_received: 0,
            highest_consumed: 0,
            consumed_bytes: 0,
        }
    }

    /// Last successfully handed-off sequence.
    #[must_use]
    pub const fn highest_sent(&self) -> u64 {
        self.highest_sent
    }

    /// Last authenticated received cursor.
    #[must_use]
    pub const fn highest_received(&self) -> u64 {
        self.highest_received
    }

    /// Last authenticated consumed cursor.
    #[must_use]
    pub const fn highest_consumed(&self) -> u64 {
        self.highest_consumed
    }

    /// Current unconsumed frame count in flight.
    #[must_use]
    pub fn outstanding_frames(&self) -> u64 {
        self.highest_sent - self.highest_consumed
    }

    /// Whether every handed-off frame has been consumed.
    #[must_use]
    pub fn outstanding_empty(&self) -> bool {
        self.outstanding.is_empty()
    }

    /// Current unconsumed byte count in flight.
    #[must_use]
    pub const fn outstanding_bytes(&self) -> u64 {
        self.outstanding_bytes
    }

    /// Cumulative consumed payload bytes across all acknowledged frames.
    #[must_use]
    pub const fn consumed_bytes(&self) -> u128 {
        self.consumed_bytes
    }

    /// Next sequence without advancing the sent watermark.
    pub const fn next_frame_seq(&self) -> Result<u64, FlowError> {
        match self.highest_sent.checked_add(1) {
            Some(next) => Ok(next),
            None => Err(FlowError::SequenceExhausted),
        }
    }

    /// Validate capacity without consuming it.
    pub fn validate_frame_slot(&self, len: u64, max_frame_bytes: u64) -> Result<(), FlowError> {
        if len > self.limits.max_frame_bytes.min(max_frame_bytes) {
            return Err(FlowError::PayloadTooLarge);
        }
        if self.outstanding_frames() >= self.limits.window_frames
            || len
                > self
                    .limits
                    .window_bytes
                    .saturating_sub(self.outstanding_bytes)
        {
            return Err(FlowError::WindowFull);
        }
        Ok(())
    }

    /// Commit a handed-off frame after transport handoff succeeds.
    pub fn commit_frame(&mut self, seq: u64, len: u64) -> Result<(), FlowError> {
        self.commit_group(seq, 1, len)
    }

    /// Commit one publication carrying `count` sequences from `first`.
    pub fn commit_group(&mut self, first: u64, count: u64, len: u64) -> Result<(), FlowError> {
        self.validate_frame_slot(len, self.limits.max_frame_bytes)?;
        if count == 0 || first != self.next_frame_seq()? {
            return Err(FlowError::InvalidCursor);
        }
        let last = first
            .checked_add(count - 1)
            .ok_or(FlowError::SequenceExhausted)?;
        if last - self.highest_consumed > self.limits.window_frames {
            return Err(FlowError::WindowFull);
        }
        self.highest_sent = last;
        self.outstanding.push_back((last, len));
        self.outstanding_bytes = self.outstanding_bytes.saturating_add(len);
        Ok(())
    }

    /// Validate authenticated peer credit without mutating state.
    pub fn validate_credit(
        &self,
        received_through: u64,
        consumed_through: u64,
        expected_consumed_bytes: Option<u128>,
    ) -> Result<(), FlowError> {
        if consumed_through > received_through
            || received_through > self.highest_sent
            || consumed_through < self.highest_consumed
            || received_through < self.highest_received
        {
            return Err(FlowError::InvalidCursor);
        }
        if let Some(expected) = expected_consumed_bytes {
            let mut total = self.consumed_bytes;
            for &(seq, len) in &self.outstanding {
                if seq > consumed_through {
                    break;
                }
                total += u128::from(len);
            }
            if total != expected {
                return Err(FlowError::InvalidCursor);
            }
        }
        Ok(())
    }

    /// Apply authenticated peer credit. Returns `true` if any outstanding capacity was released.
    pub fn apply_credit(
        &mut self,
        received_through: u64,
        consumed_through: u64,
        expected_consumed_bytes: Option<u128>,
    ) -> Result<bool, FlowError> {
        self.validate_credit(received_through, consumed_through, expected_consumed_bytes)?;
        let released_any = consumed_through > self.highest_consumed;
        while let Some(&(last, len)) = self.outstanding.front() {
            if last > consumed_through {
                break;
            }
            self.outstanding.pop_front();
            self.outstanding_bytes = self.outstanding_bytes.saturating_sub(len);
            self.consumed_bytes += u128::from(len);
        }
        self.highest_received = received_through;
        self.highest_consumed = consumed_through;
        Ok(released_any)
    }

    /// Reject incomplete consumed delivery or a missing declared sequence.
    pub fn validate_complete(&self, final_seq: u64) -> Result<(), FlowError> {
        if final_seq == self.highest_sent
            && final_seq == self.highest_consumed
            && self.outstanding.is_empty()
        {
            Ok(())
        } else {
            Err(FlowError::InvalidCursor)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn credit_scheduler_coalesces_and_forces_on_threshold() {
        let mut scheduler = CreditScheduler::new(CreditPolicy {
            frame_step: 8,
            byte_step: Some(100),
            max_delay_ms: 25.0,
        });
        scheduler.note_pending(1000.5, 1, 10);
        scheduler.note_pending(1020.5, 2, 20);
        assert_eq!(scheduler.next_due_ms(), Some(1025.5));
        assert!(!scheduler.is_due(1025.0));
        assert!(scheduler.is_due(1025.5));
        scheduler.clear();
        scheduler.note_pending(2000.0, 8, 80);
        assert!(scheduler.is_due(2000.0));
        scheduler.clear();
        scheduler.note_pending(3000.0, 1, 100);
        assert!(scheduler.is_due(3000.0));
    }

    #[test]
    fn sender_window_enforces_limits_and_releases_on_consumed_credit() {
        let mut window = SenderWindowState::new(FlowLimits {
            max_frame_bytes: 1024,
            window_frames: 2,
            window_bytes: 1500,
        });
        assert_eq!(window.next_frame_seq(), Ok(1));
        assert_eq!(
            window.validate_frame_slot(1025, 1024),
            Err(FlowError::PayloadTooLarge)
        );
        window.commit_frame(1, 1000).unwrap();
        assert_eq!(
            window.validate_frame_slot(600, 1024),
            Err(FlowError::WindowFull)
        );
        window.commit_frame(2, 500).unwrap();
        assert_eq!(window.apply_credit(2, 1, Some(1000)), Ok(true));
        assert_eq!(window.outstanding_frames(), 1);
        assert_eq!(window.outstanding_bytes(), 500);
        assert_eq!(window.validate_complete(2), Err(FlowError::InvalidCursor));
        assert_eq!(window.apply_credit(2, 2, Some(1500)), Ok(true));
        assert!(window.outstanding_empty());
        assert_eq!(window.consumed_bytes(), 1500);
        assert_eq!(window.validate_complete(2), Ok(()));
    }

    #[test]
    fn a_group_frees_slots_as_read_and_its_bytes_after_the_last_member() {
        let mut window = SenderWindowState::new(FlowLimits {
            max_frame_bytes: 100,
            window_frames: 5,
            window_bytes: 120,
        });
        window.commit_group(1, 4, 100).unwrap();
        assert_eq!(window.commit_group(5, 2, 10), Err(FlowError::WindowFull));
        assert_eq!(window.apply_credit(4, 3, None), Ok(true));
        assert_eq!(window.apply_credit(4, 3, None), Ok(false));
        assert_eq!(window.outstanding_frames(), 1);
        assert_eq!(
            window.validate_frame_slot(21, 100),
            Err(FlowError::WindowFull)
        );
        window.apply_credit(4, 4, None).unwrap();
        window.commit_group(5, 5, 100).unwrap();
        assert_eq!(window.highest_sent(), 9);
    }
}
