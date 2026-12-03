//! Pure I/O-free Transfer receiver and control-sequence state machines.
//!
//! Shared between the Rust SDK and `trellis-protocol-wasm` so both runtimes
//! enforce identical contiguous data-sequence, window, EOF, and control-order
//! rules (including idempotent repeated `activate` at `control_seq == 1`).

/// Classification of an incoming Transfer control sequence.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ControlSequenceDecision {
    /// Fresh contiguous control sequence; process normally.
    Accept = 0,
    /// Idempotent repeated `activate` at `seq == 1`; replay activation acknowledgement.
    ReplayActivate = 1,
    /// Idempotent duplicate of the latest non-activate control; ignore safely.
    Duplicate = 2,
    /// Out-of-order, gap, or conflicting duplicate control sequence; protocol error.
    Invalid = 3,
}

impl ControlSequenceDecision {
    /// Stable numeric code for scalar WASM FFI.
    #[must_use]
    pub const fn code(self) -> u8 {
        self as u8
    }
}

/// Tracks contiguous Transfer control sequences and idempotent `activate` retries.
#[derive(Clone, Debug, Default)]
pub struct TransferControlTracker {
    highest_control_seq: u64,
    activated: bool,
}

impl TransferControlTracker {
    /// Create a fresh tracker before activation.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            highest_control_seq: 0,
            activated: false,
        }
    }

    /// Highest accepted control sequence so far.
    #[must_use]
    pub const fn highest_control_seq(&self) -> u64 {
        self.highest_control_seq
    }

    /// Whether activation (`seq == 1`) has been accepted.
    #[must_use]
    pub const fn activated(&self) -> bool {
        self.activated
    }

    /// Classify and advance on an incoming control message.
    ///
    /// Enforces strict contiguous `control_seq == highest_control_seq + 1` for
    /// new controls, replays `activate` on an identical `seq == 1` retry, ignores
    /// an identical retry of the latest non-activate control, and rejects gaps or
    /// conflicting bodies at the same sequence.
    pub fn observe(
        &mut self,
        control_seq: u64,
        is_activate: bool,
        same_body_as_last: bool,
    ) -> ControlSequenceDecision {
        if control_seq == 0 {
            return ControlSequenceDecision::Invalid;
        }
        if control_seq == self.highest_control_seq {
            if !same_body_as_last {
                return ControlSequenceDecision::Invalid;
            }
            if is_activate && control_seq == 1 && self.activated {
                return ControlSequenceDecision::ReplayActivate;
            }
            return ControlSequenceDecision::Duplicate;
        }
        if self.highest_control_seq.checked_add(1) != Some(control_seq) {
            return ControlSequenceDecision::Invalid;
        }
        if is_activate {
            if control_seq != 1 || self.activated {
                return ControlSequenceDecision::Invalid;
            }
            self.activated = true;
            self.highest_control_seq = 1;
            return ControlSequenceDecision::Accept;
        }
        if !self.activated {
            return ControlSequenceDecision::Invalid;
        }
        self.highest_control_seq = control_seq;
        ControlSequenceDecision::Accept
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn repeated_activate_at_seq_1_replays_and_gaps_or_conflicts_are_invalid() {
        let mut tracker = TransferControlTracker::new();
        assert_eq!(
            tracker.observe(1, false, false),
            ControlSequenceDecision::Invalid
        );
        assert_eq!(
            tracker.observe(1, true, false),
            ControlSequenceDecision::Accept
        );
        assert!(tracker.activated());
        assert_eq!(
            tracker.observe(1, true, true),
            ControlSequenceDecision::ReplayActivate
        );
        assert_eq!(
            tracker.observe(1, true, false),
            ControlSequenceDecision::Invalid
        );
        assert_eq!(
            tracker.observe(3, false, false),
            ControlSequenceDecision::Invalid
        );
        assert_eq!(
            tracker.observe(2, false, false),
            ControlSequenceDecision::Accept
        );
        assert_eq!(
            tracker.observe(2, false, true),
            ControlSequenceDecision::Duplicate
        );
        assert_eq!(
            tracker.observe(2, false, false),
            ControlSequenceDecision::Invalid
        );
    }
}
