//! Scalar WASM handles for data-plane credit scheduling and sender flow control.

use wasm_bindgen::prelude::*;

/// Scalar WASM handle for coalesced data-plane credit scheduling.
#[wasm_bindgen]
pub struct CreditSchedulerHandle {
    inner: trellis_protocol::data_plane::CreditScheduler,
}

#[wasm_bindgen]
impl CreditSchedulerHandle {
    /// Construct a new scheduler. Pass a negative `byte_step` to disable the byte threshold.
    #[wasm_bindgen(constructor)]
    pub fn new(frame_step: f64, byte_step: f64, max_delay_ms: f64) -> Self {
        let policy = trellis_protocol::data_plane::CreditPolicy {
            frame_step: frame_step.max(0.0) as u64,
            byte_step: (byte_step >= 0.0).then_some(byte_step as u64),
            max_delay_ms: max_delay_ms.max(0.0),
        };
        Self {
            inner: trellis_protocol::data_plane::CreditScheduler::new(policy),
        }
    }

    /// Record cumulative unreported frames and bytes at `now_ms`.
    pub fn note_pending(&mut self, now_ms: f64, frames: f64, bytes: f64) {
        self.inner
            .note_pending(now_ms, frames.max(0.0) as u64, bytes.max(0.0) as u64);
    }

    /// Force credit delivery at `now_ms` without postponing an earlier deadline.
    pub fn force(&mut self, now_ms: f64) {
        self.inner.force(now_ms);
    }

    /// Return the earliest deadline in ms, or `NaN` when no credit is pending.
    pub fn next_due_ms(&self) -> f64 {
        self.inner.next_due_ms().unwrap_or(f64::NAN)
    }

    /// Return whether pending credit is due at `now_ms`.
    pub fn is_due(&self, now_ms: f64) -> bool {
        self.inner.is_due(now_ms)
    }

    /// Clear any pending credit deadline.
    pub fn clear(&mut self) {
        self.inner.clear();
    }
}

/// Scalar WASM handle for bounded data-plane sender window accounting.
#[wasm_bindgen]
pub struct SenderWindowHandle {
    inner: trellis_protocol::data_plane::SenderWindowState,
}

#[wasm_bindgen]
impl SenderWindowHandle {
    /// Construct a new sender window with protocol-owned limits.
    #[wasm_bindgen(constructor)]
    pub fn new(max_frame_bytes: f64, window_frames: f64, window_bytes: f64) -> Self {
        let limits = trellis_protocol::data_plane::FlowLimits {
            max_frame_bytes: max_frame_bytes.max(0.0) as u64,
            window_frames: window_frames.max(0.0) as u64,
            window_bytes: window_bytes.max(0.0) as u64,
        };
        Self {
            inner: trellis_protocol::data_plane::SenderWindowState::new(limits),
        }
    }

    /// Last committed sequence number.
    pub fn highest_sent(&self) -> u64 {
        self.inner.highest_sent()
    }

    /// Last authenticated received cursor.
    pub fn highest_received(&self) -> u64 {
        self.inner.highest_received()
    }

    /// Last authenticated consumed cursor.
    pub fn highest_consumed(&self) -> u64 {
        self.inner.highest_consumed()
    }

    /// Current unconsumed frame count.
    pub fn outstanding_frames(&self) -> u64 {
        self.inner.outstanding_frames()
    }

    /// Whether every handed-off frame has been consumed.
    pub fn outstanding_empty(&self) -> bool {
        self.inner.outstanding_empty()
    }

    /// Current unconsumed byte count.
    pub fn outstanding_bytes(&self) -> u64 {
        self.inner.outstanding_bytes()
    }

    /// Validate capacity without consuming it (`0` = ok, `1..=4` = `FlowError::code`).
    pub fn validate_frame_slot(&self, len: f64, max_frame_bytes: f64) -> u8 {
        if !len.is_finite()
            || len < 0.0
            || len.fract() != 0.0
            || !max_frame_bytes.is_finite()
            || max_frame_bytes < 0.0
        {
            return trellis_protocol::data_plane::FlowError::PayloadTooLarge.code();
        }
        match self
            .inner
            .validate_frame_slot(len as u64, max_frame_bytes as u64)
        {
            Ok(()) => 0,
            Err(error) => error.code(),
        }
    }

    /// Commit a handed-off frame (`0` = ok, `1..=4` = `FlowError::code`).
    pub fn commit_frame(&mut self, seq: u64, len: f64) -> u8 {
        if !len.is_finite() || len < 0.0 || len.fract() != 0.0 {
            return trellis_protocol::data_plane::FlowError::PayloadTooLarge.code();
        }
        match self.inner.commit_frame(seq, len as u64) {
            Ok(()) => 0,
            Err(error) => error.code(),
        }
    }

    /// Commit one publication of `count` sequences (`0` = ok, `1..=4` = `FlowError::code`).
    pub fn commit_group(&mut self, first: u64, count: u32, len: f64) -> u8 {
        if !len.is_finite() || len < 0.0 || len.fract() != 0.0 {
            return trellis_protocol::data_plane::FlowError::PayloadTooLarge.code();
        }
        match self.inner.commit_group(first, count.into(), len as u64) {
            Ok(()) => 0,
            Err(error) => error.code(),
        }
    }

    /// Validate authenticated peer credit without mutating state
    /// (`0` = ok, `1..=4` = `FlowError::code`).
    pub fn validate_credit(
        &self,
        received_through: u64,
        consumed_through: u64,
        has_consumed_bytes: bool,
        consumed_bytes_lo: u64,
        consumed_bytes_hi: u64,
    ) -> u8 {
        let expected = has_consumed_bytes
            .then_some(u128::from(consumed_bytes_lo) | (u128::from(consumed_bytes_hi) << 64));
        match self
            .inner
            .validate_credit(received_through, consumed_through, expected)
        {
            Ok(()) => 0,
            Err(error) => error.code(),
        }
    }

    /// Apply authenticated peer credit. Returns: `0` = ok (no capacity freed),
    /// `1` = ok (capacity freed), `2..=5` = `1 + FlowError::code`.
    pub fn apply_credit(
        &mut self,
        received_through: u64,
        consumed_through: u64,
        has_consumed_bytes: bool,
        consumed_bytes_lo: u64,
        consumed_bytes_hi: u64,
    ) -> u8 {
        let expected = has_consumed_bytes
            .then_some(u128::from(consumed_bytes_lo) | (u128::from(consumed_bytes_hi) << 64));
        match self
            .inner
            .apply_credit(received_through, consumed_through, expected)
        {
            Ok(false) => 0,
            Ok(true) => 1,
            Err(error) => 1 + error.code(),
        }
    }

    /// Validate terminal completion (`0` = ok, `1..=4` = `FlowError::code`).
    pub fn validate_complete(&self, final_seq: u64) -> u8 {
        match self.inner.validate_complete(final_seq) {
            Ok(()) => 0,
            Err(error) => error.code(),
        }
    }
}
