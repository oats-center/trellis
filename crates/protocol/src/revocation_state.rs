//! Pure scalar revocation-window and overflow-fencing state machine.
//!
//! Shared between Rust and TypeScript (via `protocol-wasm`) so both runtimes
//! enforce identical capacity bounds, fail-closed overflow windows, and expiry
//! checks without crossing the WASM boundary with heap strings.

/// Decision returned when checking whether a session admission is blocked by
/// the revocation mirror's overflow fence or a recorded revocation timestamp.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RevocationAdmission {
    /// No overflow fence is active and no revocation blocks the session.
    Allow,
    /// Revocation cache overflowed; fail closed until `overflow_until_unix_s`.
    OverflowFailClosed,
    /// Session is explicitly revoked.
    Revoked,
}

/// Scalar capacity and overflow-window state for a bounded revocation cache.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RevocationWindowState {
    max_entries: u32,
    entry_count: u32,
    overflow_until_unix_s: i64,
}

impl RevocationWindowState {
    /// Create a new bounded revocation window tracker.
    #[must_use]
    pub const fn new(max_entries: u32) -> Self {
        Self {
            max_entries,
            entry_count: 0,
            overflow_until_unix_s: 0,
        }
    }

    /// Return the configured maximum entry capacity.
    #[must_use]
    pub const fn max_entries(&self) -> u32 {
        self.max_entries
    }

    /// Return the current tracked entry count.
    #[must_use]
    pub const fn entry_count(&self) -> u32 {
        self.entry_count
    }

    /// Return the active fail-closed overflow deadline (Unix seconds), or `0`.
    #[must_use]
    pub const fn overflow_until_unix_s(&self) -> i64 {
        self.overflow_until_unix_s
    }

    /// Synchronize the tracked entry count after an external prune or eviction.
    pub fn set_entry_count(&mut self, entry_count: u32) {
        self.entry_count = entry_count;
    }

    /// Record an incoming revocation entry.
    ///
    /// Returns `true` if the entry fits within capacity (or updates an existing
    /// entry), or `false` if capacity was exceeded and the overflow fence was
    /// extended to `now_unix_s + overflow_window_s`.
    pub fn admit_entry(
        &mut self,
        already_present: bool,
        now_unix_s: i64,
        overflow_window_s: i64,
    ) -> bool {
        if already_present {
            return true;
        }
        if self.entry_count >= self.max_entries {
            let until = now_unix_s.saturating_add(overflow_window_s.max(0));
            if until > self.overflow_until_unix_s {
                self.overflow_until_unix_s = until;
            }
            return false;
        }
        self.entry_count = self.entry_count.saturating_add(1);
        true
    }

    /// Evaluate whether a session is admitted at `now_unix_s`.
    #[must_use]
    pub const fn evaluate(&self, is_revoked: bool, now_unix_s: i64) -> RevocationAdmission {
        if self.overflow_until_unix_s > now_unix_s {
            RevocationAdmission::OverflowFailClosed
        } else if is_revoked {
            RevocationAdmission::Revoked
        } else {
            RevocationAdmission::Allow
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn overflow_fence_fails_closed_until_window_expires() {
        let mut state = RevocationWindowState::new(2);
        assert!(state.admit_entry(false, 100, 300));
        assert!(state.admit_entry(false, 100, 300));
        // Updating an existing entry never triggers overflow.
        assert!(state.admit_entry(true, 100, 300));
        assert_eq!(state.evaluate(false, 100), RevocationAdmission::Allow);
        assert_eq!(state.evaluate(true, 100), RevocationAdmission::Revoked);

        // Third distinct entry trips overflow fence.
        assert!(!state.admit_entry(false, 100, 300));
        assert_eq!(state.overflow_until_unix_s(), 400);
        assert_eq!(
            state.evaluate(false, 399),
            RevocationAdmission::OverflowFailClosed
        );
        assert_eq!(state.evaluate(false, 400), RevocationAdmission::Allow);
    }
}
