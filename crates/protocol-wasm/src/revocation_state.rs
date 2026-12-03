//! Scalar WASM handle for [`trellis_protocol::revocation_state::RevocationWindowState`].

use trellis_protocol::revocation_state::{RevocationAdmission, RevocationWindowState};
use wasm_bindgen::prelude::*;

/// Admission code: allowed (`0`).
pub const REVOCATION_ADMISSION_ALLOW: u8 = 0;
/// Admission code: fail-closed overflow fence active (`1`).
pub const REVOCATION_ADMISSION_OVERFLOW: u8 = 1;
/// Admission code: session is revoked (`2`).
pub const REVOCATION_ADMISSION_REVOKED: u8 = 2;

/// Scalar WASM wrapper around [`RevocationWindowState`].
#[wasm_bindgen]
pub struct RevocationWindowHandle {
    inner: RevocationWindowState,
}

#[wasm_bindgen]
impl RevocationWindowHandle {
    /// Construct a new bounded revocation window tracker.
    #[wasm_bindgen(constructor)]
    pub fn new(max_entries: u32) -> Self {
        Self {
            inner: RevocationWindowState::new(max_entries),
        }
    }

    /// Return the configured maximum entry capacity.
    #[wasm_bindgen(getter)]
    pub fn max_entries(&self) -> u32 {
        self.inner.max_entries()
    }

    /// Return the current tracked entry count.
    #[wasm_bindgen(getter)]
    pub fn entry_count(&self) -> u32 {
        self.inner.entry_count()
    }

    /// Return the active fail-closed overflow deadline in Unix seconds.
    #[wasm_bindgen(getter)]
    pub fn overflow_until_unix_s(&self) -> f64 {
        self.inner.overflow_until_unix_s() as f64
    }

    /// Synchronize the tracked entry count after an external prune.
    pub fn set_entry_count(&mut self, entry_count: u32) {
        self.inner.set_entry_count(entry_count);
    }

    /// Record an incoming revocation entry.
    pub fn admit_entry(
        &mut self,
        already_present: bool,
        now_unix_s: f64,
        overflow_window_s: f64,
    ) -> bool {
        self.inner
            .admit_entry(already_present, now_unix_s as i64, overflow_window_s as i64)
    }

    /// Evaluate whether a session is admitted at `now_unix_s`.
    pub fn evaluate(&self, is_revoked: bool, now_unix_s: f64) -> u8 {
        match self.inner.evaluate(is_revoked, now_unix_s as i64) {
            RevocationAdmission::Allow => REVOCATION_ADMISSION_ALLOW,
            RevocationAdmission::OverflowFailClosed => REVOCATION_ADMISSION_OVERFLOW,
            RevocationAdmission::Revoked => REVOCATION_ADMISSION_REVOKED,
        }
    }
}
