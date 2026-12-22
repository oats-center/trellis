//! Sender accounting. The owner serializes validate/handoff/commit on its output lane.
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;
use trellis_protocol::data_plane::{
    FlowError as ProtocolFlowError, FlowLimits as ProtocolFlowLimits, SenderWindowState,
};

/// Negotiated frame size and outstanding capacity.
#[derive(Clone, Copy, Debug)]
pub(crate) struct FlowLimits {
    pub max_frame_bytes: u64,
    pub window_frames: u64,
    pub window_bytes: u64,
}

/// Accounting failures; each protocol maps these onto its own error surface.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum FlowError {
    PayloadTooLarge,
    WindowFull,
    InvalidCursor,
    SequenceExhausted,
    Unavailable,
}

impl From<ProtocolFlowError> for FlowError {
    fn from(error: ProtocolFlowError) -> Self {
        match error {
            ProtocolFlowError::PayloadTooLarge => Self::PayloadTooLarge,
            ProtocolFlowError::WindowFull => Self::WindowFull,
            ProtocolFlowError::InvalidCursor => Self::InvalidCursor,
            ProtocolFlowError::SequenceExhausted => Self::SequenceExhausted,
        }
    }
}

/// One bounded sender ledger. Only consumed credit releases capacity.
#[derive(Debug)]
pub(crate) struct SenderWindow {
    pub highest_sent: AtomicU64,
    pub highest_received: AtomicU64,
    pub highest_consumed: AtomicU64,
    state: Mutex<SenderWindowState>,
    /// Register/enable the notification before rechecking capacity, then select
    /// against session cancellation. `notify_waiters` does not retain a permit.
    pub credit: tokio::sync::Notify,
}

impl SenderWindow {
    /// Create an empty window with protocol-owned limits.
    pub(crate) fn new(limits: FlowLimits) -> Self {
        Self {
            highest_sent: AtomicU64::new(0),
            highest_received: AtomicU64::new(0),
            highest_consumed: AtomicU64::new(0),
            state: Mutex::new(SenderWindowState::new(ProtocolFlowLimits {
                max_frame_bytes: limits.max_frame_bytes,
                window_frames: limits.window_frames,
                window_bytes: limits.window_bytes,
            })),
            credit: tokio::sync::Notify::new(),
        }
    }

    /// Next sequence without advancing the sent watermark. Hold the output lane.
    pub(crate) fn next_frame_seq(&self) -> Result<u64, FlowError> {
        self.highest_sent
            .load(Ordering::Acquire)
            .checked_add(1)
            .ok_or(FlowError::SequenceExhausted)
    }

    /// Validate capacity without consuming it. Hold the lane through handoff/commit.
    /// `max_frame_bytes` may further narrow the negotiated limit for this handoff.
    pub(crate) fn validate_frame_slot(
        &self,
        len: u64,
        max_frame_bytes: u64,
    ) -> Result<(), FlowError> {
        let state = self.state.lock().map_err(|_| FlowError::Unavailable)?;
        Ok(state.validate_frame_slot(len, max_frame_bytes)?)
    }

    /// Record successful transport handoff; failed handoffs must not call this.
    pub(crate) fn commit_frame(&self, seq: u64, len: u64) -> Result<(), FlowError> {
        self.commit_group(seq, 1, len)
    }

    /// Record one publication of `count` consecutive sequences under one charge.
    pub(crate) fn commit_group(&self, first: u64, count: u64, len: u64) -> Result<(), FlowError> {
        let mut state = self.state.lock().map_err(|_| FlowError::Unavailable)?;
        state.commit_group(first, count, len)?;
        self.highest_sent
            .store(state.highest_sent(), Ordering::Release);
        Ok(())
    }

    /// Reject impossible or regressing authenticated cumulative cursors.
    /// When provided, the byte total must equal the exact consumed prefix.
    /// Live omits it because its wire carries sequence cursors only.
    pub(crate) fn validate_credit(
        &self,
        received: u64,
        consumed: u64,
        consumed_bytes: Option<u64>,
    ) -> Result<(), FlowError> {
        let state = self.state.lock().map_err(|_| FlowError::Unavailable)?;
        Ok(state.validate_credit(received, consumed, consumed_bytes.map(u128::from))?)
    }

    /// Apply cumulative credit atomically with ledger release and wake the sender.
    pub(crate) fn apply_credit(
        &self,
        received: u64,
        consumed: u64,
        consumed_bytes: Option<u64>,
    ) -> Result<(), FlowError> {
        let mut state = self.state.lock().map_err(|_| FlowError::Unavailable)?;
        state.apply_credit(received, consumed, consumed_bytes.map(u128::from))?;
        self.highest_received
            .store(state.highest_received(), Ordering::Release);
        self.highest_consumed
            .store(state.highest_consumed(), Ordering::Release);
        drop(state);
        self.wake_credit();
        Ok(())
    }

    /// Whether all handed-off frames have been consumed.
    pub(crate) fn outstanding_empty(&self) -> bool {
        self.state
            .lock()
            .is_ok_and(|state| state.outstanding_empty())
    }

    /// Wake blocked capacity waits, including on lifecycle cancellation.
    pub(crate) fn wake_credit(&self) {
        self.credit.notify_waiters();
    }

    /// Require complete consumed delivery of the declared final sequence.
    pub(crate) fn validate_complete(&self, final_seq: u64) -> Result<(), FlowError> {
        let state = self.state.lock().map_err(|_| FlowError::Unavailable)?;
        Ok(state.validate_complete(final_seq)?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn consumed_credit_releases_capacity_and_wakes_sender() {
        let window = SenderWindow::new(FlowLimits {
            max_frame_bytes: 6,
            window_frames: 2,
            window_bytes: 8,
        });
        window.commit_frame(1, 3).unwrap();
        window.commit_frame(2, 5).unwrap();
        assert_eq!(window.validate_frame_slot(1, 6), Err(FlowError::WindowFull));
        window.apply_credit(2, 0, None).unwrap();
        assert_eq!(window.validate_frame_slot(1, 6), Err(FlowError::WindowFull));
        let notified = window.credit.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        // Capacity remains full after registration. Credit arrives in the
        // precise recheck-to-await gap, before the waiter is first polled.
        assert_eq!(window.validate_frame_slot(1, 6), Err(FlowError::WindowFull));
        window.apply_credit(2, 1, None).unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(1), notified)
            .await
            .unwrap();
        window.commit_frame(3, 3).unwrap();
        assert_eq!(window.validate_frame_slot(1, 6), Err(FlowError::WindowFull));
        assert_eq!(
            window.apply_credit(1, 1, None),
            Err(FlowError::InvalidCursor)
        );
        assert_eq!(
            window.apply_credit(3, 0, None),
            Err(FlowError::InvalidCursor)
        );
        assert_eq!(
            window.apply_credit(4, 3, None),
            Err(FlowError::InvalidCursor)
        );
        assert_eq!(
            window.apply_credit(2, 3, None),
            Err(FlowError::InvalidCursor)
        );
        assert_eq!(window.validate_complete(3), Err(FlowError::InvalidCursor));
        window.apply_credit(3, 3, None).unwrap();
        window.apply_credit(3, 3, None).unwrap();
        window.validate_complete(3).unwrap();
        assert_eq!(window.validate_complete(4), Err(FlowError::InvalidCursor));
        assert_eq!(window.commit_frame(5, 1), Err(FlowError::InvalidCursor));
        assert_eq!(
            window.validate_frame_slot(7, 6),
            Err(FlowError::PayloadTooLarge)
        );
        window.commit_frame(4, 6).unwrap();
        assert_eq!(window.validate_frame_slot(3, 6), Err(FlowError::WindowFull));
    }

    #[test]
    fn byte_credit_must_match_consumed_prefix_before_capacity_release() {
        let window = SenderWindow::new(FlowLimits {
            max_frame_bytes: 5,
            window_frames: 2,
            window_bytes: 8,
        });
        window.commit_frame(1, 3).unwrap();
        window.commit_frame(2, 5).unwrap();
        for bytes in [0, 2, 4, 8] {
            assert_eq!(
                window.validate_credit(2, 1, Some(bytes)),
                Err(FlowError::InvalidCursor)
            );
            assert_eq!(
                window.apply_credit(2, 1, Some(bytes)),
                Err(FlowError::InvalidCursor)
            );
            assert_eq!(window.validate_frame_slot(1, 5), Err(FlowError::WindowFull));
        }
        window.apply_credit(2, 1, Some(3)).unwrap();
        window.commit_frame(3, 3).unwrap();
        assert_eq!(
            window.apply_credit(3, 2, Some(5)),
            Err(FlowError::InvalidCursor)
        );
        assert_eq!(window.validate_frame_slot(1, 5), Err(FlowError::WindowFull));
        window.apply_credit(3, 2, Some(8)).unwrap();
        window.apply_credit(3, 2, Some(8)).unwrap();
        assert_eq!(
            window.apply_credit(3, 2, Some(9)),
            Err(FlowError::InvalidCursor)
        );
        window.apply_credit(3, 3, Some(11)).unwrap();
        window.validate_complete(3).unwrap();
    }
}
