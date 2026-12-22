//! Provider-side live session: prepared source, serialized publication, credit,
//! challenge liveness and owned cleanup.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use crate::data_plane::flow::{FlowError, FlowLimits, SenderWindow};

use trellis_protocol::{
    LiveControl, LiveControlAck, LiveControlAckAction, LiveControlError, LiveEndFrame,
    LiveEndReason, LiveErrorCode, LiveOfferKind, LiveSessionKind, LiveSessionState, U64s,
    WireTerminal, CLEANUP_GRACE_MS, WINDOW_BYTES, WINDOW_FRAMES,
};

use super::authority::{LiveAuthorityLost, PinnedPeerIdentity};
use super::manager::ClosedReceipt;
use super::types::{
    CloseCleanupState, CloseRemoteState, LiveCloseReceipt, LiveEnd, LiveStreamError,
};

/// Provider session phase.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ProviderPhase {
    Activating,
    Active,
    Closing,
    Closed,
}

fn flow_error(error: FlowError) -> LiveErrorCode {
    match error {
        FlowError::PayloadTooLarge => LiveErrorCode::PayloadTooLarge,
        FlowError::InvalidCursor => LiveErrorCode::InvalidCursor,
        FlowError::WindowFull | FlowError::SequenceExhausted | FlowError::Unavailable => {
            LiveErrorCode::ResourceExhausted
        }
    }
}

/// Provider-side session state, owned by one manager.
pub(crate) struct ProviderSession {
    pub session_id: String,
    pub open_id: String,
    pub kind: LiveSessionKind,
    pub base_subject: String,
    pub data_subject: async_nats::Subject,
    pub control_subject: String,
    pub consumer: PinnedPeerIdentity,
    pub phase: Mutex<ProviderPhase>,
    /// The single outstanding challenge's nonce and exact `lastSentSeq`.
    ///
    /// Timing (retry/heartbeat/peer deadlines) lives in [`super::deadlines`];
    /// this holds only the values needed to re-publish the same challenge.
    pub challenge: Mutex<Option<ChallengeState>>,
    pub flow: SenderWindow,
    // Protected by the same output lane as publication and cursor application.
    pub cleanup_complete: AtomicBool,
}

/// Identity fields of one offered provider reservation.
pub(crate) struct ProviderReservationIdentity {
    pub session_id: String,
    pub open_id: String,
    pub kind: LiveSessionKind,
}

/// Exact subjects derived for one provider session.
pub(crate) struct ProviderSessionSubjects {
    pub base_subject: String,
    pub data_subject: String,
    pub control_subject: String,
}

/// One outstanding delivery-path challenge.
///
/// Timing is owned by [`super::deadlines`]; only the identifying nonce and the
/// exact `lastSentSeq` captured when the challenge was generated live here, so a
/// retry re-publishes byte-identical liveness evidence.
#[derive(Clone, Debug)]
pub(crate) struct ChallengeState {
    pub challenge_id: String,
    pub last_sent_seq: u64,
}

impl ProviderSession {
    /// Create one offered reservation with an absolute monotonic deadline.
    #[must_use]
    pub(crate) fn new(
        reservation: ProviderReservationIdentity,
        subjects: ProviderSessionSubjects,
        consumer: PinnedPeerIdentity,
        _now_ms: u64,
    ) -> Self {
        let ProviderReservationIdentity {
            session_id,
            open_id,
            kind,
        } = reservation;
        let ProviderSessionSubjects {
            base_subject,
            data_subject,
            control_subject,
        } = subjects;
        Self {
            session_id,
            open_id,
            kind,
            base_subject,
            data_subject: data_subject.into(),
            control_subject,
            consumer,
            phase: Mutex::new(ProviderPhase::Activating),
            challenge: Mutex::new(None),
            flow: SenderWindow::new(FlowLimits {
                max_frame_bytes: WINDOW_BYTES,
                window_frames: WINDOW_FRAMES,
                window_bytes: WINDOW_BYTES,
            }),
            cleanup_complete: AtomicBool::new(true),
        }
    }

    pub(crate) fn phase(&self) -> ProviderPhase {
        self.phase
            .lock()
            .map_or(ProviderPhase::Closed, |phase| *phase)
    }

    pub(crate) fn set_phase(&self, phase: ProviderPhase) {
        if let Ok(mut current) = self.phase.lock() {
            *current = phase;
        }
    }

    /// Return whether the credit window has no outstanding frames.
    #[must_use]
    pub(crate) fn outstanding_empty(&self) -> bool {
        self.flow.outstanding_empty()
    }

    pub(crate) fn wake_credit(&self) {
        self.flow.wake_credit();
    }

    /// Return the next uncommitted DATA sequence.
    ///
    /// The sole source driver holds the output lane for construction and
    /// handoff, releasing it only while waiting for credit. The
    /// watermark only advances in [`Self::commit_group`] after a successful
    /// handoff, so a challenge cannot advertise an unsent frame.
    pub(crate) fn next_frame_seq(&self) -> Result<u64, LiveErrorCode> {
        self.flow.next_frame_seq().map_err(flow_error)
    }

    /// Validate a publication's slot count and total byte charge without
    /// consuming a sequence or publishing anything.
    ///
    /// # Errors
    ///
    /// An oversize frame or unavailable ledger fails immediately. Only a
    /// full window can be resolved by waiting for more credit.
    pub(crate) fn has_frame_slots(
        &self,
        count: u64,
        len: u64,
        max_data_body_bytes: u64,
    ) -> Result<bool, LiveErrorCode> {
        match self.flow.validate_frame_slot(len, max_data_body_bytes) {
            Ok(()) => {
                let outstanding = self.flow.highest_sent.load(Ordering::Acquire)
                    - self.flow.highest_consumed.load(Ordering::Acquire);
                Ok(count <= WINDOW_FRAMES - outstanding)
            }
            Err(FlowError::WindowFull) => Ok(false),
            Err(error) => Err(flow_error(error)),
        }
    }

    /// Commit one successfully handed-off publication of `count` readings.
    ///
    /// The watermark advances only here, after the handoff succeeded; a
    /// challenge or END can therefore never advertise an unsent frame.
    ///
    /// # Errors
    ///
    /// Returns [`LiveErrorCode::ResourceExhausted`] when the ledger is
    /// unavailable. Bounds were validated by [`Self::has_frame_slots`].
    pub(crate) fn commit_group(
        &self,
        first: u64,
        count: u64,
        len: u64,
    ) -> Result<(), LiveErrorCode> {
        self.flow
            .commit_group(first, count, len)
            .map_err(flow_error)
    }

    /// Validate one reported cursor pair before any state mutation.
    ///
    /// # Errors
    ///
    /// Returns [`LiveErrorCode::InvalidCursor`] for impossible or regressing
    /// cursors reported by the authenticated owner.
    pub(crate) fn validate_credit(
        &self,
        received: u64,
        consumed: u64,
    ) -> Result<(), LiveErrorCode> {
        self.flow
            .validate_credit(received, consumed, None)
            .map_err(flow_error)
    }

    /// Apply one accepted credit cursor from the authenticated owner.
    ///
    /// # Errors
    ///
    /// Returns [`LiveErrorCode::InvalidCursor`] for impossible or regressing
    /// cursors reported by the authenticated owner.
    pub(crate) fn apply_credit(&self, received: u64, consumed: u64) -> Result<(), LiveErrorCode> {
        self.flow
            .apply_credit(received, consumed, None)
            .map_err(flow_error)
    }
}

/// Map one provider session into a closed receipt.
#[must_use]
pub(crate) fn receipt_for(
    session: &ProviderSession,
    end: &LiveEnd,
    cleanup: CloseCleanupState,
    now_ms: u64,
    end_published: bool,
) -> ClosedReceipt {
    ClosedReceipt {
        session_id: session.session_id.clone(),
        owner_token: session.consumer.connection_id.clone(),
        base_subject: session.base_subject.clone(),
        reason: end.reason(),
        error_code: end.error().map(|error| error.code()),
        cleanup,
        final_seq: session.flow.highest_sent.load(Ordering::Acquire),
        end_published,
        expires_at_ms: super::manager::receipt_expiry(now_ms),
    }
}

/// Build one signed-offer body for an accepted reservation.
#[must_use]
pub(crate) fn offer_ack_kind() -> LiveOfferKind {
    LiveOfferKind::Offer
}

/// Build a control acknowledgement for one processed control.
#[must_use]
pub(crate) fn control_ack(
    session: &ProviderSession,
    control: &LiveControl,
    request_id: &str,
    state: LiveSessionState,
    terminal: Option<WireTerminal>,
    cleanup: Option<trellis_protocol::CleanupStatus>,
) -> LiveControlAck {
    LiveControlAck {
        format: trellis_protocol::LIVE_VERSION.to_owned(),
        kind: LiveOfferKind::ControlAck,
        session_id: session.session_id.clone(),
        control_seq: control.control_seq(),
        request_id: request_id.to_owned(),
        action: match control {
            LiveControl::Pulse(_) => LiveControlAckAction::Pulse,
            LiveControl::Close(_) => LiveControlAckAction::Close,
            LiveControl::EndAck(_) => LiveControlAckAction::EndAck,
        },
        state,
        accepted_received_seq: U64s::new(session.flow.highest_received.load(Ordering::Acquire)),
        accepted_consumed_seq: U64s::new(session.flow.highest_consumed.load(Ordering::Acquire)),
        terminal,
        cleanup,
    }
}

/// Build one bounded control error for an authenticated owner violation.
#[must_use]
pub(crate) fn control_error(
    session: &ProviderSession,
    control: &LiveControl,
    request_id: &str,
    code: LiveErrorCode,
) -> LiveControlError {
    LiveControlError {
        format: trellis_protocol::LIVE_VERSION.to_owned(),
        kind: LiveOfferKind::ControlError,
        session_id: session.session_id.clone(),
        control_seq: control.control_seq(),
        request_id: request_id.to_owned(),
        code,
    }
}

/// Build one challenge frame body.
#[must_use]
pub(crate) fn challenge_frame(
    session_id: &str,
    challenge_id: &str,
    last_sent_seq: u64,
) -> trellis_protocol::LiveChallengeFrame {
    trellis_protocol::LiveChallengeFrame {
        format: trellis_protocol::LIVE_VERSION.to_owned(),
        kind: LiveOfferKind::Challenge,
        session_id: session_id.to_owned(),
        challenge_id: challenge_id.to_owned(),
        last_sent_seq: U64s::new(last_sent_seq),
    }
}

/// Build one terminal frame body.
#[must_use]
pub(crate) fn end_frame(session_id: &str, final_seq: u64, terminal: WireTerminal) -> LiveEndFrame {
    LiveEndFrame {
        format: trellis_protocol::LIVE_VERSION.to_owned(),
        kind: LiveOfferKind::End,
        session_id: session_id.to_owned(),
        final_seq: U64s::new(final_seq),
        terminal,
    }
}

/// Build one source-failure terminal record.
#[must_use]
pub(crate) fn source_terminal(message: impl Into<String>) -> WireTerminal {
    WireTerminal {
        reason: LiveEndReason::SourceError,
        error: Some(trellis_protocol::WireTerminalError {
            code: LiveErrorCode::SourceFailed,
            message: bounded_message(message),
            trace_id: None,
        }),
    }
}

/// Build one authority-loss terminal record.
#[must_use]
pub(crate) fn authority_terminal(lost: &LiveAuthorityLost) -> WireTerminal {
    let end = super::manager::authority_end(lost);
    terminal_from_end(&end)
}

/// Convert one committed local outcome into a bounded wire terminal.
#[must_use]
pub(crate) fn terminal_from_end(end: &LiveEnd) -> WireTerminal {
    match end.error() {
        None => WireTerminal {
            reason: end.reason(),
            error: None,
        },
        Some(error) => WireTerminal {
            reason: end.reason(),
            error: Some(trellis_protocol::WireTerminalError {
                code: error.code(),
                message: bounded_message(error.message()),
                trace_id: error.trace_id().map(str::to_owned),
            }),
        },
    }
}

/// Build one close receipt from a provider session after owned cleanup.
#[must_use]
pub(crate) fn close_receipt_for(end: &LiveEnd, cleanup: CloseCleanupState) -> LiveCloseReceipt {
    let remote = if cleanup == CloseCleanupState::Unknown {
        CloseRemoteState::Unconfirmed
    } else {
        CloseRemoteState::Confirmed
    };
    LiveCloseReceipt::new(end.clone(), remote, cleanup)
}

/// Return the shared cleanup grace as a duration.
#[must_use]
pub(crate) fn cleanup_grace() -> std::time::Duration {
    std::time::Duration::from_millis(CLEANUP_GRACE_MS)
}

/// Truncate one diagnostic to the wire message bounds.
#[must_use]
pub(crate) fn bounded_message(message: impl Into<String>) -> String {
    let message = message.into();
    let scalars = message.chars().count();
    if scalars <= 512 && message.len() <= 2_048 {
        return message;
    }
    message.chars().take(512).collect()
}

/// Build one sanitized provider stream error.
#[must_use]
pub(crate) fn provider_failure(code: LiveErrorCode, message: impl Into<String>) -> LiveEnd {
    LiveEnd::new(
        super::types::end_reason_for_code(code),
        Some(Arc::new(LiveStreamError::new(code, message))),
    )
}
