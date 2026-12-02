//! Pure I/O-free Live session deadline reducer shared across Rust and TypeScript SDKs.
//!
//! Uses monotonic `f64` milliseconds so both `performance.now()` (fractional ms)
//! and Rust monotonic clocks evaluate identical phase transitions and deadlines.

use crate::data_plane::{CreditPolicy, CreditScheduler};
use crate::live::{
    ACK_FRAME_THRESHOLD, ACK_MAX_DELAY_MS, CHALLENGE_RETRY_MS, CLEANUP_GRACE_MS, CLOSE_EXCHANGE_MS,
    CONSUMER_STALL_MS, HEARTBEAT_INTERVAL_MS, OPEN_RESERVATION_MS, PEER_INACTIVITY_MS,
    TOMBSTONE_MS,
};

/// Live-session phase tracked by the deadline owner.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LiveDeadlinePhase {
    /// Provider reservation offered, awaiting consumer activation.
    Offered = 0,
    /// Consumer prepared, awaiting activation round trip.
    Prepared = 1,
    /// Activation challenge in flight.
    Activating = 2,
    /// Active streaming session.
    Active = 3,
    /// Normal end received; draining queued items.
    Draining = 4,
    /// Close exchange and cleanup grace in progress.
    Closing = 5,
    /// Closed with bounded receipt/tombstone retention.
    Closed = 6,
}

impl LiveDeadlinePhase {
    /// Stable numeric code for scalar WASM FFI.
    #[must_use]
    pub const fn code(self) -> u8 {
        self as u8
    }
}

/// Action returned by [`LiveDeadlinesState::evaluate`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DeadlineAction {
    /// Pre-activation reservation expired.
    ReservationExpired = 1,
    /// Periodic liveness challenge is due.
    ChallengeDue = 2,
    /// Outstanding liveness challenge retry is due.
    ChallengeRetry = 3,
    /// Peer inactivity deadline elapsed.
    PeerInactive = 4,
    /// Consumer failed to make consumption progress before stall deadline.
    ConsumerStalled = 5,
    /// Coalesced consumer credit handoff is due.
    CreditDue = 6,
    /// Close exchange window elapsed.
    CloseExchangeElapsed = 7,
    /// Cleanup grace period elapsed.
    CleanupGraceElapsed = 8,
}

impl DeadlineAction {
    /// Stable numeric code for scalar WASM FFI (`0` is reserved for `None`).
    #[must_use]
    pub const fn code(self) -> u8 {
        self as u8
    }
}

/// Pure monotonic live-session deadline reducer.
#[derive(Clone, Debug)]
pub struct LiveDeadlinesState {
    phase: LiveDeadlinePhase,
    reservation_until: Option<f64>,
    last_fresh_round_trip_at: Option<f64>,
    next_challenge_at: Option<f64>,
    challenge_retry_at: Option<f64>,
    outstanding_challenge: Option<String>,
    unconsumed_since: Option<f64>,
    last_consumption_at: Option<f64>,
    credit: CreditScheduler,
    close_until: Option<f64>,
    cleanup_until: Option<f64>,
    tombstone_until: Option<f64>,
    generation: u32,
}

impl LiveDeadlinesState {
    fn new(now_ms: f64, phase: LiveDeadlinePhase) -> Self {
        Self {
            phase,
            reservation_until: Some(now_ms + OPEN_RESERVATION_MS as f64),
            last_fresh_round_trip_at: None,
            next_challenge_at: None,
            challenge_retry_at: None,
            outstanding_challenge: None,
            unconsumed_since: None,
            last_consumption_at: None,
            credit: CreditScheduler::new(CreditPolicy {
                frame_step: ACK_FRAME_THRESHOLD,
                byte_step: None,
                max_delay_ms: ACK_MAX_DELAY_MS as f64,
            }),
            close_until: None,
            cleanup_until: None,
            tombstone_until: None,
            generation: 0,
        }
    }

    /// Create one offered provider reservation with an absolute deadline.
    #[must_use]
    pub fn reserved(now_ms: f64) -> Self {
        Self::new(now_ms, LiveDeadlinePhase::Offered)
    }

    /// Create one prepared consumer handle with an absolute deadline.
    #[must_use]
    pub fn prepared(now_ms: f64) -> Self {
        Self::new(now_ms, LiveDeadlinePhase::Prepared)
    }

    /// Create one prepared consumer handle from an already-started reservation deadline.
    #[must_use]
    pub fn prepared_until(deadline_ms: f64) -> Self {
        let mut state = Self::new(deadline_ms, LiveDeadlinePhase::Prepared);
        state.reservation_until = Some(deadline_ms);
        state
    }

    /// Current live-session phase.
    #[must_use]
    pub const fn phase(&self) -> LiveDeadlinePhase {
        self.phase
    }

    /// Monotonic generation incremented on close.
    #[must_use]
    pub const fn generation(&self) -> u32 {
        self.generation
    }

    /// Currently outstanding challenge nonce, if any.
    #[must_use]
    pub fn outstanding_challenge(&self) -> Option<&str> {
        self.outstanding_challenge.as_deref()
    }

    /// Enter `Activating` and issue one challenge to retry until answered.
    pub fn begin_activating(&mut self, now_ms: f64, challenge_id: String) {
        self.phase = LiveDeadlinePhase::Activating;
        self.outstanding_challenge = Some(challenge_id);
        self.challenge_retry_at = Some(now_ms + CHALLENGE_RETRY_MS as f64);
    }

    /// Commit `Active` on the first valid fresh round trip.
    pub fn commit_active(&mut self, now_ms: f64, provider: bool) {
        self.phase = LiveDeadlinePhase::Active;
        self.reservation_until = None;
        self.last_fresh_round_trip_at = Some(now_ms);
        self.outstanding_challenge = None;
        self.challenge_retry_at = None;
        self.next_challenge_at = provider.then_some(now_ms + HEARTBEAT_INTERVAL_MS as f64);
    }

    /// Record one fresh challenge answer / matching acknowledgement.
    pub fn fresh_round_trip(&mut self, now_ms: f64, provider: bool) {
        self.last_fresh_round_trip_at = Some(now_ms);
        self.outstanding_challenge = None;
        self.challenge_retry_at = None;
        if provider {
            self.next_challenge_at = Some(now_ms + HEARTBEAT_INTERVAL_MS as f64);
        }
    }

    /// Install one new challenge nonce and arm its retry.
    pub fn begin_challenge(&mut self, now_ms: f64, challenge_id: String) {
        self.outstanding_challenge = Some(challenge_id);
        self.challenge_retry_at = Some(now_ms + CHALLENGE_RETRY_MS as f64);
        self.next_challenge_at = None;
    }

    /// Re-arm the retry for the same outstanding challenge.
    pub fn rearm_challenge_retry(&mut self, now_ms: f64) {
        if self.outstanding_challenge.is_some() {
            self.challenge_retry_at = Some(now_ms + CHALLENGE_RETRY_MS as f64);
        }
    }

    /// Record that application data became outstanding after an empty period.
    pub fn data_admitted(&mut self, now_ms: f64) {
        if self.unconsumed_since.is_none() {
            self.unconsumed_since = Some(now_ms);
        }
    }

    /// Record real consumption progress and arm the credit schedule.
    pub fn note_consumption(&mut self, now_ms: f64, newly_consumed: u64) {
        self.last_consumption_at = Some(now_ms);
        self.credit.note_pending(now_ms, newly_consumed, 0);
    }

    /// Reset the consumption-stall clock without scheduling consumer credit.
    pub fn note_stall_reset(&mut self, now_ms: f64) {
        self.last_consumption_at = Some(now_ms);
    }

    /// Disable the consumption deadline once nothing is outstanding.
    pub fn outstanding_cleared(&mut self) {
        self.unconsumed_since = None;
    }

    /// Record that accumulated credit was handed off.
    pub fn credit_sent(&mut self) {
        self.credit.clear();
    }

    /// Wake the existing cumulative control after a local context replacement.
    pub fn prompt_credit(&mut self, now_ms: f64) {
        if self.phase == LiveDeadlinePhase::Active {
            self.credit.force(now_ms);
        }
    }

    /// Wake the existing challenge (or its retry) after provider renewal.
    pub fn prompt_challenge(&mut self, now_ms: f64) {
        if self.phase != LiveDeadlinePhase::Active {
            return;
        }
        if self.outstanding_challenge.is_none() {
            self.next_challenge_at = Some(now_ms);
        } else {
            self.challenge_retry_at = Some(now_ms);
        }
    }

    /// Consume the cleanup-grace deadline once it fired.
    pub fn mark_cleanup_grace_elapsed(&mut self) {
        self.cleanup_until = None;
    }

    /// Enter `Draining` after a verified normal end with queued items.
    pub fn begin_draining(&mut self) {
        self.phase = LiveDeadlinePhase::Draining;
        self.reservation_until = None;
        self.next_challenge_at = None;
        self.challenge_retry_at = None;
        self.outstanding_challenge = None;
    }

    /// Enter `Closing` with one absolute close exchange and one cleanup grace.
    pub fn begin_closing(&mut self, now_ms: f64) {
        self.phase = LiveDeadlinePhase::Closing;
        self.credit.clear();
        self.next_challenge_at = None;
        self.challenge_retry_at = None;
        self.close_until = Some(now_ms + CLOSE_EXCHANGE_MS as f64);
        self.cleanup_until = Some(now_ms + CLEANUP_GRACE_MS as f64);
    }

    /// Enter `Closed`, bump the generation and retain only the receipt window.
    pub fn closed(&mut self, now_ms: f64) {
        self.phase = LiveDeadlinePhase::Closed;
        self.reservation_until = None;
        self.last_fresh_round_trip_at = None;
        self.next_challenge_at = None;
        self.challenge_retry_at = None;
        self.outstanding_challenge = None;
        self.unconsumed_since = None;
        self.credit.clear();
        self.close_until = None;
        self.cleanup_until = None;
        self.tombstone_until = Some(now_ms + TOMBSTONE_MS as f64);
        self.generation = self.generation.wrapping_add(1);
    }

    /// Return whether the bounded receipt has expired.
    #[must_use]
    pub fn tombstone_expired(&self, now_ms: f64) -> bool {
        self.tombstone_until
            .is_some_and(|deadline| now_ms >= deadline)
    }

    /// Return the earliest pending deadline in milliseconds, if any.
    #[must_use]
    pub fn next_due(&self) -> Option<f64> {
        let mut due: Option<f64> = None;
        let mut consider = |candidate: Option<f64>| {
            if let Some(c) = candidate {
                due = Some(due.map_or(c, |existing| existing.min(c)));
            }
        };
        match self.phase {
            LiveDeadlinePhase::Offered
            | LiveDeadlinePhase::Prepared
            | LiveDeadlinePhase::Activating => {
                consider(self.reservation_until);
                consider(self.challenge_retry_at);
            }
            LiveDeadlinePhase::Active => {
                consider(self.challenge_retry_at);
                consider(self.next_challenge_at);
                consider(self.peer_deadline());
                consider(self.consumption_deadline());
                consider(self.credit.next_due_ms());
            }
            LiveDeadlinePhase::Draining => {
                consider(self.consumption_deadline());
            }
            LiveDeadlinePhase::Closing => {
                consider(self.close_until);
                consider(self.cleanup_until);
            }
            LiveDeadlinePhase::Closed => {}
        }
        due
    }

    /// Evaluate the next due action at `now_ms`.
    #[must_use]
    pub fn evaluate(&self, now_ms: f64) -> Option<DeadlineAction> {
        let is_due = |deadline: Option<f64>| deadline.is_some_and(|d| now_ms >= d);
        match self.phase {
            LiveDeadlinePhase::Offered
            | LiveDeadlinePhase::Prepared
            | LiveDeadlinePhase::Activating => {
                if is_due(self.reservation_until) {
                    return Some(DeadlineAction::ReservationExpired);
                }
                if is_due(self.challenge_retry_at) {
                    return Some(DeadlineAction::ChallengeRetry);
                }
            }
            LiveDeadlinePhase::Active => {
                if is_due(self.peer_deadline()) {
                    return Some(DeadlineAction::PeerInactive);
                }
                if is_due(self.consumption_deadline()) {
                    return Some(DeadlineAction::ConsumerStalled);
                }
                if is_due(self.challenge_retry_at) {
                    return Some(DeadlineAction::ChallengeRetry);
                }
                if is_due(self.next_challenge_at) {
                    return Some(DeadlineAction::ChallengeDue);
                }
                if self.credit.is_due(now_ms) {
                    return Some(DeadlineAction::CreditDue);
                }
            }
            LiveDeadlinePhase::Draining => {
                if is_due(self.consumption_deadline()) {
                    return Some(DeadlineAction::ConsumerStalled);
                }
            }
            LiveDeadlinePhase::Closing => {
                if is_due(self.close_until) {
                    return Some(DeadlineAction::CloseExchangeElapsed);
                }
                if is_due(self.cleanup_until) {
                    return Some(DeadlineAction::CleanupGraceElapsed);
                }
            }
            LiveDeadlinePhase::Closed => {}
        }
        None
    }

    fn peer_deadline(&self) -> Option<f64> {
        self.last_fresh_round_trip_at
            .map(|at| at + PEER_INACTIVITY_MS as f64)
    }

    fn consumption_deadline(&self) -> Option<f64> {
        let since = self.unconsumed_since?;
        let last = self.last_consumption_at.unwrap_or(since);
        Some(since.max(last) + CONSUMER_STALL_MS as f64)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn live_deadlines_evaluate_reservation_active_and_close() {
        let mut d = LiveDeadlinesState::reserved(1000.0);
        assert_eq!(d.phase(), LiveDeadlinePhase::Offered);
        assert_eq!(d.evaluate(15_999.0), None);
        assert_eq!(
            d.evaluate(16_000.0),
            Some(DeadlineAction::ReservationExpired)
        );
        d.commit_active(2000.0, true);
        assert_eq!(d.phase(), LiveDeadlinePhase::Active);
        assert_eq!(d.evaluate(12_000.0), Some(DeadlineAction::ChallengeDue));
        d.begin_closing(20_000.0);
        assert_eq!(
            d.evaluate(22_000.0),
            Some(DeadlineAction::CleanupGraceElapsed)
        );
        d.closed(25_000.0);
        assert_eq!(d.generation(), 1);
        assert!(d.tombstone_expired(85_000.0));
    }
}
