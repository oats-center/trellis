//! Scalar WASM handle for Transfer control-sequence tracking.

use trellis_protocol::transfer_state::TransferControlTracker;
use wasm_bindgen::prelude::*;

/// Scalar WASM handle for Transfer control-sequence tracking.
#[wasm_bindgen]
pub struct TransferControlTrackerHandle {
    inner: TransferControlTracker,
}

#[wasm_bindgen]
impl TransferControlTrackerHandle {
    /// Create a fresh tracker before activation.
    #[wasm_bindgen(constructor)]
    pub fn new() -> Self {
        Self {
            inner: TransferControlTracker::new(),
        }
    }

    /// Highest accepted control sequence so far.
    pub fn highest_control_seq(&self) -> u64 {
        self.inner.highest_control_seq()
    }

    /// Whether activation (`seq == 1`) has been accepted.
    pub fn activated(&self) -> bool {
        self.inner.activated()
    }

    /// Classify and advance on an incoming control message
    /// (`0` = accept, `1` = replay_activate, `2` = duplicate, `3` = invalid).
    pub fn observe(&mut self, control_seq: u64, is_activate: bool, same_body_as_last: bool) -> u8 {
        self.inner
            .observe(control_seq, is_activate, same_body_as_last)
            .code()
    }
}

impl Default for TransferControlTrackerHandle {
    fn default() -> Self {
        Self::new()
    }
}
