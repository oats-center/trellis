//! Scalar WASM handle for the shared Live session deadline reducer.

use trellis_protocol::live_state::LiveDeadlinesState;
use wasm_bindgen::prelude::*;

/// Scalar WASM handle for monotonic Live session deadlines.
#[wasm_bindgen]
pub struct LiveDeadlinesHandle {
    inner: LiveDeadlinesState,
}

#[wasm_bindgen]
impl LiveDeadlinesHandle {
    /// Create one offered provider reservation with an absolute deadline.
    pub fn reserved(now_ms: f64) -> Self {
        Self {
            inner: LiveDeadlinesState::reserved(now_ms),
        }
    }

    /// Create one prepared consumer handle with an absolute deadline.
    pub fn prepared(now_ms: f64) -> Self {
        Self {
            inner: LiveDeadlinesState::prepared(now_ms),
        }
    }

    /// Create one prepared consumer handle from an already-started reservation deadline.
    pub fn prepared_until(deadline_ms: f64) -> Self {
        Self {
            inner: LiveDeadlinesState::prepared_until(deadline_ms),
        }
    }

    /// Current live-session phase code (`0..=6`).
    pub fn phase(&self) -> u8 {
        self.inner.phase().code()
    }

    /// Monotonic generation incremented on close.
    pub fn generation(&self) -> u32 {
        self.inner.generation()
    }

    /// Currently outstanding challenge nonce, if any.
    pub fn outstanding_challenge(&self) -> Option<String> {
        self.inner.outstanding_challenge().map(str::to_owned)
    }

    /// Enter `Activating` and issue one challenge to retry until answered.
    pub fn begin_activating(&mut self, now_ms: f64, challenge_id: String) {
        self.inner.begin_activating(now_ms, challenge_id);
    }

    /// Commit `Active` on the first valid fresh round trip.
    pub fn commit_active(&mut self, now_ms: f64, provider: bool) {
        self.inner.commit_active(now_ms, provider);
    }

    /// Record one fresh challenge answer / matching acknowledgement.
    pub fn fresh_round_trip(&mut self, now_ms: f64, provider: bool) {
        self.inner.fresh_round_trip(now_ms, provider);
    }

    /// Install one new challenge nonce and arm its retry.
    pub fn begin_challenge(&mut self, now_ms: f64, challenge_id: String) {
        self.inner.begin_challenge(now_ms, challenge_id);
    }

    /// Re-arm the retry for the same outstanding challenge.
    pub fn rearm_challenge_retry(&mut self, now_ms: f64) {
        self.inner.rearm_challenge_retry(now_ms);
    }

    /// Record that application data became outstanding after an empty period.
    pub fn data_admitted(&mut self, now_ms: f64) {
        self.inner.data_admitted(now_ms);
    }

    /// Record real consumption progress and arm the credit schedule.
    pub fn note_consumption(&mut self, now_ms: f64, newly_consumed: f64) {
        self.inner
            .note_consumption(now_ms, newly_consumed.max(0.0) as u64);
    }

    /// Reset the consumption-stall clock without scheduling consumer credit.
    pub fn note_stall_reset(&mut self, now_ms: f64) {
        self.inner.note_stall_reset(now_ms);
    }

    /// Disable the consumption deadline once nothing is outstanding.
    pub fn outstanding_cleared(&mut self) {
        self.inner.outstanding_cleared();
    }

    /// Record that accumulated credit was handed off.
    pub fn credit_sent(&mut self) {
        self.inner.credit_sent();
    }

    /// Wake the existing cumulative control after a local context replacement.
    pub fn prompt_credit(&mut self, now_ms: f64) {
        self.inner.prompt_credit(now_ms);
    }

    /// Wake the existing challenge (or its retry) after provider renewal.
    pub fn prompt_challenge(&mut self, now_ms: f64) {
        self.inner.prompt_challenge(now_ms);
    }

    /// Consume the cleanup-grace deadline once it fired.
    pub fn mark_cleanup_grace_elapsed(&mut self) {
        self.inner.mark_cleanup_grace_elapsed();
    }

    /// Enter `Draining` after a verified normal end with queued items.
    pub fn begin_draining(&mut self) {
        self.inner.begin_draining();
    }

    /// Enter `Closing` with one absolute close exchange and one cleanup grace.
    pub fn begin_closing(&mut self, now_ms: f64) {
        self.inner.begin_closing(now_ms);
    }

    /// Enter `Closed`, bump the generation and retain only the receipt window.
    pub fn closed(&mut self, now_ms: f64) {
        self.inner.closed(now_ms);
    }

    /// Return whether the bounded receipt has expired.
    pub fn tombstone_expired(&self, now_ms: f64) -> bool {
        self.inner.tombstone_expired(now_ms)
    }

    /// Return the earliest pending deadline in milliseconds, or `NaN` if none.
    pub fn next_due(&self) -> f64 {
        self.inner.next_due().unwrap_or(f64::NAN)
    }

    /// Evaluate the next due action at `now_ms` (`0` = none, `1..=8` = `DeadlineAction::code`).
    pub fn evaluate(&self, now_ms: f64) -> u8 {
        self.inner
            .evaluate(now_ms)
            .map_or(0, |action| action.code())
    }
}
