//! Consumer-side live subscription: prepared handle, activation, control pump,
//! bounded ingress, credit and close.

use std::collections::VecDeque;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use futures_util::{Stream, StreamExt};

use trellis_protocol::live::{LiveDelivery, ACK_BYTE_THRESHOLD};
use trellis_protocol::{
    LiveControl, LiveControlAck, LiveControlAckAction, LiveControlClose, LiveControlEndAck,
    LiveControlError, LiveControlPulse, LiveEndReason, LiveErrorCode, LiveFrame, LiveOffer, U64s,
    ACK_FRAME_THRESHOLD, ACK_MAX_DELAY_MS, CHALLENGE_RETRY_MS, CLOSE_EXCHANGE_MS, CLOSE_RETRY_MS,
    CONSUMER_STALL_MS, HEARTBEAT_INTERVAL_MS, PEER_INACTIVITY_MS, WINDOW_BYTES, WINDOW_FRAMES,
};

use super::authority::{LiveAuthorityGuard, LiveAuthorityLost};
use super::types::{
    end_reason_for_code, CloseCleanupState, CloseRemoteState, LiveCancellation, LiveCloseReceipt,
    LiveEnd, LiveStreamError,
};
use crate::client::TrellisClientError;

/// One verified and admitted application item.
pub(crate) struct AdmittedItem<T> {
    pub value: T,
    pub encoded_len: u64,
}

/// One ordered receive slot.
///
/// Received DATA occupies a slot in sequence order until it is handed to the
/// application or deliberately filtered. A filtered slot behind an unread
/// value cannot advance the consumed prefix past that value.
pub(crate) enum Slot<T> {
    Value(AdmittedItem<T>),
    Filtered(u64),
}

/// Consumer-visible session phase.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ConsumerPhase {
    Prepared,
    Activating,
    Active,
    Draining,
    Closing,
    Closed,
}

/// Slot, byte and credit accounting change under the same lock as handoff.
struct DeliveryQueue<T> {
    slots: VecDeque<Slot<T>>,
    bytes: u64,
    /// No longer buffered, but still debited until the snapshot is read.
    superseded_bytes: u64,
    credited: u64,
    /// Cumulative byte charge of completely consumed publications, and the
    /// part of it already reported.
    released_bytes: u64,
    credited_bytes: u64,
    /// Normal completion becomes visible when the last slot leaves this queue.
    pending_end: Option<LiveEnd>,
}

/// The consumer session core shared by the handle and its pump.
pub(crate) struct ConsumerCore<T> {
    pub(crate) session_id: String,
    pub(crate) phase: Mutex<ConsumerPhase>,
    pub(crate) sample_window: Option<u64>,
    pub(crate) allow_groups: bool,
    pub(crate) coalesce: bool,
    /// Bounded ordered slot queue; count and encoded bytes stay within window.
    queue: Mutex<DeliveryQueue<T>>,
    pub(crate) received_seq: AtomicU64,
    pub(crate) consumed_seq: AtomicU64,
    pub(crate) cancelled: AtomicBool,
    /// Set once when the delivery path is confirmed active.
    pub(crate) ever_active: AtomicBool,
    pub(crate) end: Mutex<Option<LiveEnd>>,
    /// The pump owns the signed END exchange, even if the reader has finished.
    pub(crate) end_receipt: std::sync::OnceLock<LiveCloseReceipt>,
    pub(crate) end_notify: tokio::sync::Notify,
    /// One pending item already admitted to the application.
    pub(crate) pending: Mutex<Option<AdmittedItem<T>>>,
    /// Waker registered by the application's last pending poll.
    pub(crate) waker: Mutex<Option<std::task::Waker>>,
    /// Whether the committed failure was already yielded once.
    pub(crate) error_reported: AtomicBool,
    pub(crate) start: tokio::sync::Notify,
    /// Wakes the control pump to start the delay or send threshold credit.
    pub(crate) credit_notify: tokio::sync::Notify,
    /// One telemetry owner for this endpoint's whole local lifetime.
    pub(crate) telemetry: Mutex<super::telemetry::LiveTelemetryOwner>,
}

impl<T> ConsumerCore<T> {
    pub(crate) fn new(
        session_id: String,
        kind: trellis_protocol::LiveSessionKind,
        delivery: LiveDelivery,
    ) -> Self {
        Self {
            session_id,
            sample_window: super::sample_window(delivery),
            allow_groups: kind == trellis_protocol::LiveSessionKind::Standalone
                && delivery == LiveDelivery::Ordered,
            coalesce: delivery == LiveDelivery::Latest,
            telemetry: Mutex::new(super::telemetry::LiveTelemetryOwner::new(
                kind,
                super::telemetry::LiveSide::Consumer,
            )),
            phase: Mutex::new(ConsumerPhase::Prepared),
            queue: Mutex::new(DeliveryQueue {
                slots: VecDeque::new(),
                bytes: 0,
                superseded_bytes: 0,
                credited: 0,
                released_bytes: 0,
                credited_bytes: 0,
                pending_end: None,
            }),
            received_seq: AtomicU64::new(0),
            consumed_seq: AtomicU64::new(0),
            cancelled: AtomicBool::new(false),
            ever_active: AtomicBool::new(false),
            end: Mutex::new(None),
            end_receipt: std::sync::OnceLock::new(),
            end_notify: tokio::sync::Notify::new(),
            pending: Mutex::new(None),
            waker: Mutex::new(None),
            error_reported: AtomicBool::new(false),
            start: tokio::sync::Notify::new(),
            credit_notify: tokio::sync::Notify::new(),
        }
    }

    /// Record one verified remote normal end for draining.
    pub(crate) fn set_pending_end(&self, end: LiveEnd) {
        if let Ok(mut queue) = self.queue.lock() {
            queue.pending_end.get_or_insert(end);
        }
        self.wake();
    }

    /// Take the pending normal end once the queue is empty.
    ///
    /// Returns the committed end when draining completed, or `None` while
    /// items still wait to be handed to the application.
    pub(crate) fn drain_complete(&self) -> Option<LiveEnd> {
        let pending = {
            let mut queue = self.queue.lock().ok()?;
            if !queue.slots.is_empty() {
                return None;
            }
            queue.pending_end.take()?
        };
        self.commit_end(pending.clone());
        Some(pending)
    }

    /// Return the consumed cursor.
    pub(crate) fn consumed_seq(&self) -> u64 {
        self.consumed_seq.load(Ordering::Acquire)
    }

    /// Return the received cursor.
    pub(crate) fn received_seq(&self) -> u64 {
        self.received_seq.load(Ordering::Acquire)
    }

    /// Whether completely read publications released half the byte window.
    pub(crate) fn byte_credit_due(&self) -> bool {
        self.queue
            .lock()
            .is_ok_and(|queue| queue.released_bytes - queue.credited_bytes >= ACK_BYTE_THRESHOLD)
    }

    /// Return handoffs that raced this control. A handoff after
    /// this snapshot observes the new credit base and signals the pump.
    pub(crate) fn mark_credit_sent(&self, through: u64) -> u64 {
        let Ok(mut queue) = self.queue.lock() else {
            return 0;
        };
        queue.credited = through;
        queue.credited_bytes = queue.released_bytes;
        self.consumed_seq() - through
    }

    /// Record credit for a verified frame that is deliberately filtered.
    ///
    /// The frame still occupies its ordered slot, so the consumed prefix cannot
    /// advance past an earlier unread value. Returns `false` when the bounded
    /// slot window cannot admit the marker.
    pub(crate) fn release_filtered(&self) -> bool {
        self.admit_group(std::iter::once(None), 0)
    }

    /// Return whether a committed failure was already yielded.
    pub(crate) fn reported_error(&self) -> bool {
        self.error_reported.load(Ordering::Acquire)
    }

    /// Mark the committed failure as yielded.
    pub(crate) fn mark_error_reported(&self) {
        self.error_reported.store(true, Ordering::Release);
    }

    /// Wake the application's pending poll, if any.
    pub(crate) fn wake(&self) {
        let waker = self.waker.lock().ok().and_then(|mut slot| slot.take());
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    pub(crate) fn phase(&self) -> ConsumerPhase {
        self.phase
            .lock()
            .map_or(ConsumerPhase::Closed, |phase| *phase)
    }

    pub(crate) fn set_phase(&self, phase: ConsumerPhase) {
        if let Ok(mut current) = self.phase.lock() {
            if *current == phase {
                return;
            }
            *current = phase;
            drop(current);
            if matches!(phase, ConsumerPhase::Active) {
                self.ever_active.store(true, Ordering::Release);
            }
            // A phase change can make queued items deliverable (Activating to
            // Active) or settle the session, so a pending poll re-evaluates.
            self.wake();
            if let Ok(mut telemetry) = self.telemetry.lock() {
                match phase {
                    ConsumerPhase::Prepared => telemetry.prepared(),
                    ConsumerPhase::Activating => telemetry.activating(),
                    ConsumerPhase::Active => telemetry.active(),
                    ConsumerPhase::Draining => telemetry.draining(),
                    ConsumerPhase::Closing => telemetry.closing(),
                    ConsumerPhase::Closed => {}
                }
            }
        }
    }

    /// Commit one terminal outcome once; later calls are ignored.
    pub(crate) fn commit_end(&self, end: LiveEnd) {
        let Ok(mut slot) = self.end.lock() else {
            return;
        };
        if slot.is_none() {
            *slot = Some(end.clone());
            drop(slot);
            self.set_phase(ConsumerPhase::Closed);
            if let Ok(mut telemetry) = self.telemetry.lock() {
                telemetry.end(&end);
            }
            self.end_notify.notify_waiters();
            self.wake();
        }
    }

    /// Return the committed terminal outcome, if any.
    pub(crate) fn committed_end(&self) -> Option<LiveEnd> {
        self.end.lock().ok().and_then(|slot| slot.clone())
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.committed_end().is_some()
    }

    /// Admit one verified application item within the wire window.
    ///
    /// Returns `false` when the bounded queue would exceed the window; the
    /// caller closes the session with `consumer_slow`.
    pub(crate) fn admit(&self, item: AdmittedItem<T>) -> bool {
        self.admit_group(std::iter::once(Some(item.value)), item.encoded_len)
    }

    /// Admit the readings of one verified publication under its single byte
    /// charge. `None` marks a deliberately filtered reading. The last member
    /// carries the charge, so it is released once the whole publication is read.
    pub(crate) fn admit_group(
        &self,
        values: impl ExactSizeIterator<Item = Option<T>>,
        encoded_len: u64,
    ) -> bool {
        let Ok(mut queue) = self.queue.lock() else {
            return false;
        };
        let count = values.len();
        if (queue.slots.len() + count) as u64 > WINDOW_FRAMES
            || encoded_len > WINDOW_BYTES - queue.bytes - queue.superseded_bytes
        {
            return false;
        }
        // Only verified, contiguous snapshots reach this point. Drop the
        // superseded payload but keep its slot charged until the next read.
        let mut delta = 0;
        let mut values = values.enumerate().peekable();
        let supersedes = matches!(values.peek(), Some((_, Some(_))));
        let replaced = if self.coalesce && supersedes {
            queue.slots.back_mut().and_then(|slot| {
                let Slot::Value(old) = slot else {
                    return None;
                };
                let marker = Slot::Filtered(old.encoded_len);
                Some(std::mem::replace(slot, marker))
            })
        } else {
            None
        };
        if let Some(Slot::Value(old)) = &replaced {
            queue.bytes -= old.encoded_len;
            queue.superseded_bytes += old.encoded_len;
            delta -= old.encoded_len as i64;
        }
        let was_empty = queue.slots.is_empty();
        for (index, value) in values {
            let charge = if index + 1 == count { encoded_len } else { 0 };
            let slot = match value {
                Some(value) => {
                    queue.bytes += charge;
                    delta += charge as i64;
                    Slot::Value(AdmittedItem {
                        value,
                        encoded_len: charge,
                    })
                }
                None => {
                    queue.superseded_bytes += charge;
                    Slot::Filtered(charge)
                }
            };
            queue.slots.push_back(slot);
        }
        self.received_seq.fetch_add(count as u64, Ordering::Release);
        drop(queue);
        drop(replaced);
        if delta != 0 {
            if let Ok(telemetry) = self.telemetry.lock() {
                telemetry.buffered(delta);
            }
        }
        if was_empty {
            self.wake();
        }
        true
    }

    pub(crate) fn has_queued(&self) -> bool {
        self.queue.lock().is_ok_and(|queue| !queue.slots.is_empty())
    }

    /// Take the next application item, advancing the contiguous consumed
    /// prefix across any filtered slots in front of it.
    pub(crate) fn consume(&self) -> Option<AdmittedItem<T>> {
        let mut queue = self.queue.lock().ok()?;
        let mut item = None;
        let before = queue.slots.len();
        let unreported = queue.released_bytes - queue.credited_bytes;
        // Release leading markers, at most one value and every filtered
        // marker following it, without skipping another unread value.
        while let Some(slot) = queue.slots.front() {
            if item.is_some() && matches!(slot, Slot::Value(_)) {
                break;
            }
            match queue.slots.pop_front()? {
                Slot::Value(value) => {
                    queue.bytes -= value.encoded_len;
                    queue.released_bytes += value.encoded_len;
                    item = Some(value);
                }
                Slot::Filtered(bytes) => {
                    queue.superseded_bytes -= bytes;
                    queue.released_bytes += bytes;
                }
            }
        }
        let advanced = (before - queue.slots.len()) as u64;
        if advanced == 0 {
            return None;
        }
        let draining = queue.pending_end.is_some();
        let threshold = if let Some(window) = self.sample_window {
            window.div_ceil(2)
        } else {
            ACK_FRAME_THRESHOLD
        };
        let bytes_due = unreported < ACK_BYTE_THRESHOLD
            && queue.released_bytes - queue.credited_bytes >= ACK_BYTE_THRESHOLD;
        let previous = self.consumed_seq.fetch_add(advanced, Ordering::AcqRel) - queue.credited;
        drop(queue);
        if let Some(value) = item.as_ref().filter(|value| value.encoded_len != 0) {
            if let Ok(telemetry) = self.telemetry.lock() {
                telemetry.buffered(-(value.encoded_len as i64));
            }
        }
        // During the local drain every handoff advances the stall deadline.
        // While active, intermediate handoffs cannot postpone pending credit.
        // Filtered slots can carry the cursor across the threshold in one step.
        if draining
            || bytes_due
            || previous == 0
            || (previous < threshold && previous + advanced >= threshold)
        {
            self.credit_notify.notify_one();
        }
        item
    }

    /// Discard every queued item without advancing the consumed cursor.
    ///
    /// Abandoned items are not handoff to the application, so they neither
    /// grant credit nor count as consumed.
    pub(crate) fn discard_queue(&self) {
        let Ok(mut queue) = self.queue.lock() else {
            return;
        };
        queue.slots.clear();
        queue.superseded_bytes = 0;
        let released = std::mem::take(&mut queue.bytes);
        drop(queue);
        if released > 0 {
            if let Ok(telemetry) = self.telemetry.lock() {
                telemetry.buffered(-(released as i64));
            }
        }
    }

    /// Poll for the next application item or the terminal outcome.
    ///
    /// The waker is registered before any state is read, so an item, pending
    /// end or terminal outcome recorded concurrently is either seen by the
    /// reads below or wakes the registered waker; it can never land between a
    /// read and the registration unseen.
    pub(crate) fn poll_item(
        &self,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<T, TrellisClientError>>> {
        let registered = self
            .waker
            .lock()
            .ok()
            .and_then(|slot| slot.as_ref().map(|waker| waker.will_wake(cx.waker())))
            .unwrap_or(false);
        if !registered {
            // Clone outside the slot lock: cloning runs the executor's code.
            let waker = cx.waker().clone();
            if let Ok(mut slot) = self.waker.lock() {
                *slot = Some(waker);
            }
        }
        if let Some(end) = self.committed_end() {
            if !end.is_complete() {
                self.discard_queue();
                if let Some(error) = end.error() {
                    if !self.reported_error() {
                        self.mark_error_reported();
                        return Poll::Ready(Some(Err(TrellisClientError::Live(error.clone()))));
                    }
                }
                return Poll::Ready(None);
            }
            if self.drain_complete().is_some() || !self.has_queued() {
                return Poll::Ready(None);
            }
        }
        if matches!(
            self.phase(),
            ConsumerPhase::Active | ConsumerPhase::Draining
        ) {
            if let Some(item) = self.consume() {
                // Handing out the last queued value commits a pending normal end
                // immediately; the application need not poll once more.
                let _ = self.drain_complete();
                return Poll::Ready(Some(Ok(item.value)));
            }
        }
        if self.drain_complete().is_some() {
            return Poll::Ready(None);
        }
        Poll::Pending
    }

    /// Actual local cleanup completed; remove the session and release pending.
    pub(crate) fn cleanup_finished(&self) {
        if let Ok(mut telemetry) = self.telemetry.lock() {
            telemetry.cleanup_finished();
        }
    }

    /// Retained local cleanup exceeded the shared grace.
    pub(crate) fn cleanup_exceeded_grace(&self) {
        if let Ok(mut telemetry) = self.telemetry.lock() {
            telemetry.cleanup_exceeded_grace();
        }
    }
}

/// Shared slot for the consumer's retained provider-context guard.
///
/// The slot is cleared when the session reaches its terminal outcome, so a
/// retained closed handle stops pinning provider-context evidence while an
/// active session keeps the guard. Never force-cleared while the session runs,
/// so revocation checks and identity-preserving replacement still apply.
pub(crate) type ProviderGuardSlot =
    Arc<std::sync::Mutex<Option<Arc<super::authority::LiveAuthorityGuard>>>>;

/// The public Rust owned live subscription handle.
pub struct LiveSubscription<T> {
    pub(crate) core: Arc<ConsumerCore<T>>,
    pub(crate) _drain: tokio::task::JoinHandle<()>,
    pub(crate) control: Arc<ConsumerControl>,
    pub(crate) cancellation: LiveCancellation,
    /// Set once the first poll installed the activation path.
    pub(crate) activated: bool,
    /// Retained provider authority; a loss fences queued yields. Cleared once the
    /// session terminal settles, so a retained closed handle does not pin the
    /// provider context.
    pub(crate) guard: ProviderGuardSlot,
    /// One shared close result for repeated close calls.
    pub(crate) close_result: std::sync::Mutex<Option<LiveCloseReceipt>>,
    /// Close-work lease slot. An explicit close or drop atomically takes it
    /// into the exchange that owns it; the pump clears only a leftover slot on
    /// natural terminal, so cleanup cannot steal an in-flight exchange's lease.
    pub(crate) lease: Arc<std::sync::Mutex<Option<crate::client::TransportLease>>>,
}

impl<T> LiveSubscription<T> {
    /// Construct one owned handle from its prepared core and running pump.
    ///
    /// The core's bounded queue is the single ingress; the handle's receiver is
    /// fed by the core's consumption path, so `next()` both hands an item to the
    /// application and releases its credit.
    pub(crate) fn new(
        core: Arc<ConsumerCore<T>>,
        drain: tokio::task::JoinHandle<()>,
        control: Arc<ConsumerControl>,
        cancellation: LiveCancellation,
        guard: ProviderGuardSlot,
        lease: Arc<std::sync::Mutex<Option<crate::client::TransportLease>>>,
    ) -> Self {
        Self {
            core,
            _drain: drain,
            control,
            cancellation,
            activated: false,
            guard,
            close_result: std::sync::Mutex::new(None),
            lease,
        }
    }

    /// Wait for the terminal outcome. Normal completion requires a verified
    /// END and an empty queue. Use `close` to also await remote cleanup confirmation.
    pub async fn closed(&self) -> LiveEnd {
        loop {
            let notified = self.core.end_notify.notified();
            if let Some(end) = self.core.committed_end() {
                return end;
            }
            notified.await;
        }
    }

    /// Return whether the delivery path has ever reached confirmed activation.
    #[must_use]
    pub fn is_active(&self) -> bool {
        self.core.ever_active.load(Ordering::Acquire)
    }

    /// Return whether the subscription has completed.
    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.core.is_closed()
    }

    /// Return the session identifier (redacted from metrics by policy).
    #[must_use]
    pub(crate) fn session_id(&self) -> &str {
        &self.core.session_id
    }

    /// Explicitly close the observation and await the bounded close exchange.
    ///
    /// Repeated close calls share one exchange and receipt. The close keeps the
    /// session's actual cursors, not hard-coded zeros.
    pub async fn close(&mut self) -> Result<LiveCloseReceipt, TrellisClientError> {
        if let Some(end) = self.core.committed_end().filter(LiveEnd::is_complete) {
            // An explicit close can still ask for remote confirmation. Reuse
            // the bounded exchange that owns the transport and admission.
            if !self._drain.is_finished() {
                let _ = (&mut self._drain).await;
            }
            return Ok(self.core.end_receipt.get().cloned().unwrap_or_else(|| {
                LiveCloseReceipt::new(
                    end,
                    CloseRemoteState::Unconfirmed,
                    CloseCleanupState::Unknown,
                )
            }));
        }
        // A close that discards a pending drain must never turn it into
        // successful delivery when the receipt arrives.
        self.core
            .commit_end(LiveEnd::new(LiveEndReason::Cancelled, None));
        self.core.discard_queue();
        self.core.wake();
        if let Some(receipt) = self.close_result.lock().ok().and_then(|slot| slot.clone()) {
            if let Ok(mut slot) = self.lease.lock() {
                slot.take();
            }
            self.cancellation.cancel();
            self.release_provider_guard();
            return Ok(receipt);
        }
        // Atomically take the close-work lease so the exchange owns it until it
        // settles; the pump still holds its own independent lease, and its
        // terminal cleanup only clears a leftover slot, never this local.
        let lease = self.lease.lock().ok().and_then(|mut slot| slot.take());
        let receipt = self
            .control
            .begin_close(self.core.received_seq(), self.core.consumed_seq())
            .await;
        drop(lease);
        if let Ok(mut slot) = self.close_result.lock() {
            *slot = Some(receipt.clone());
        }
        self.cancellation.cancel();
        self.release_provider_guard();
        Ok(receipt)
    }

    /// Drop the retained provider-context guard once the session is terminal, so
    /// a retained closed handle cannot pin provider-context evidence. Active
    /// sessions keep it for fencing and identity-preserving replacement.
    fn release_provider_guard(&self) {
        if let Ok(mut slot) = self.guard.lock() {
            slot.take();
        }
    }

    /// Map or filter application items while retaining the owning handle.
    pub(crate) fn map_items<U, F>(self, map: F) -> LiveMappedSubscription<T, U, F>
    where
        F: FnMut(T) -> LiveMapDecision<U>,
    {
        LiveMappedSubscription {
            inner: self,
            map,
            _item: std::marker::PhantomData,
        }
    }
}

impl<T> Drop for LiveSubscription<T> {
    fn drop(&mut self) {
        if self
            .core
            .committed_end()
            .is_some_and(|end| end.is_complete())
        {
            // Detach the bounded END acknowledgement. Aborting it would
            // discard the receipt and send a second, conflicting cancellation.
            return;
        }
        // Synchronous local fence: no new yields, no new scheduling, and every
        // blocked waiter wakes before any asynchronous work is enqueued.
        self.core.cancelled.store(true, Ordering::Release);
        self.cancellation.cancel();
        self.core.discard_queue();
        self.core.wake();
        // Take the close-work lease so the drop-triggered signed exchange owns
        // it until it settles; the pump's independent lease is released when its
        // aborted task ends, and its terminal cleanup only clears a leftover
        // slot (already empty here).
        let lease = self.lease.lock().ok().and_then(|mut slot| slot.take());
        // Remote cleanup is the ordinary signed bounded close exchange,
        // enqueued only when a runtime is already available. Dropping the pump
        // future immediately releases its admission and ingress.
        self.control.schedule_local_drop_cleanup(
            self.core.received_seq(),
            self.core.consumed_seq(),
            lease,
        );
        self._drain.abort();
        // The handle is gone: drop the retained provider-context guard so the
        // provider evidence is not pinned by a dropped observation.
        self.release_provider_guard();
    }
}

/// Outcome of one mapped live item.
pub(crate) enum LiveMapDecision<U> {
    /// Expose this item to the application.
    Emit(U),
    /// Drop the item after its credit was released.
    Skip,
    /// Stop iteration and cancel the underlying observation.
    Complete,
}

/// Internal mapping adapter that forwards close, Drop, and cancellation.
pub(crate) struct LiveMappedSubscription<T, U, F> {
    inner: LiveSubscription<T>,
    map: F,
    _item: std::marker::PhantomData<fn(T) -> U>,
}

impl<T, U, F> LiveMappedSubscription<T, U, F> {
    /// Explicitly close the underlying observation.
    pub async fn close(&mut self) -> Result<LiveCloseReceipt, TrellisClientError> {
        self.inner.close().await
    }

    /// Return the committed terminal outcome of the underlying observation.
    pub async fn closed(&self) -> LiveEnd {
        self.inner.closed().await
    }
}

impl<T, U, F> Stream for LiveMappedSubscription<T, U, F>
where
    F: FnMut(T) -> LiveMapDecision<U> + Unpin,
{
    type Item = Result<U, TrellisClientError>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        loop {
            match Pin::new(&mut this.inner).poll_next(cx) {
                Poll::Ready(Some(Ok(item))) => match (this.map)(item) {
                    LiveMapDecision::Emit(item) => return Poll::Ready(Some(Ok(item))),
                    LiveMapDecision::Skip => continue,
                    LiveMapDecision::Complete => {
                        this.inner.cancellation.cancel();
                        return Poll::Ready(None);
                    }
                },
                Poll::Ready(Some(Err(error))) => return Poll::Ready(Some(Err(error))),
                Poll::Ready(None) => return Poll::Ready(None),
                Poll::Pending => return Poll::Pending,
            }
        }
    }
}

impl<T> Stream for LiveSubscription<T> {
    type Item = Result<T, TrellisClientError>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        let ended = this.core.is_closed();
        if ended && this._drain.is_finished() {
            // The session settled: a retained closed handle must not keep
            // provider-context evidence leased.
            if let Ok(mut slot) = this.guard.lock() {
                slot.take();
            }
        }
        if !this.activated {
            this.activated = true;
            this.core.start.notify_one();
        }
        if this.core.cancelled.load(Ordering::Acquire) {
            this.core.discard_queue();
            return Poll::Ready(None);
        }
        if !ended
            && matches!(
                this.core.phase(),
                ConsumerPhase::Active | ConsumerPhase::Draining
            )
        {
            let guard = this.guard.lock().ok().and_then(|slot| slot.clone());
            if let Some(guard) = guard {
                if let Err(lost) = guard.check_now() {
                    this.core.discard_queue();
                    this.core.commit_end(authority_failure(&lost));
                }
            }
        }
        this.core.poll_item(cx)
    }
}

/// Control owner for one consumer session.
///
/// Owns the NATS control path: fresh request proofs per attempt, logical
/// idempotence, close exchange and local shutdown notifications. It holds the
/// cloneable transport and signing material directly, so it never keeps the
/// whole connection client alive through a reference cycle.
pub(crate) struct ConsumerControl {
    pub(crate) nats: async_nats::Client,
    pub(crate) auth: Arc<crate::client::SessionAuth>,
    pub(crate) owner: crate::client::AuthorizationOwner,
    pub(crate) action: super::authority::LiveAction,
    pub(crate) inbox_prefix: String,
    pub(crate) session_id: String,
    pub(crate) control_subject: String,
    /// Parsed key from the authority that authenticated the pinned identity.
    pub(crate) provider_key: ed25519_dalek::VerifyingKey,
    /// Provider identity tuple pinned at offer acceptance.
    pub(crate) pinned_identity: super::authority::PinnedPeerIdentity,
    /// Retained provider authority for responses and identity-preserving
    /// refresh replacement. Shared with the subscription so the terminal outcome
    /// releases it exactly once for a retained closed handle.
    pub(crate) provider_guard: ProviderGuardSlot,
    pub(crate) close_started: AtomicBool,
    pub(crate) last_control_seq: AtomicU64,
}

impl ConsumerControl {
    /// Reserve the next logical control sequence for this session.
    pub(crate) fn next_control_seq(&self) -> u64 {
        self.last_control_seq.fetch_add(1, Ordering::AcqRel) + 1
    }
}

impl ConsumerControl {
    fn signed_request(
        &self,
        reply: &str,
        body: &[u8],
    ) -> Result<
        (
            trellis_protocol::SessionRequest,
            trellis_protocol::SessionRequestProof,
        ),
        TrellisClientError,
    > {
        let authority = self.owner.own_authority()?;
        let context_digest = authority.digest();
        let api = authority
            .authority()
            .apis
            .iter()
            .find(|api| api.api_id == self.action.api_id)
            .ok_or_else(|| {
                TrellisClientError::AuthorizationUnavailable("live action API unavailable".into())
            })?;
        let iat = crate::client::now_iat_seconds() as i64;
        let request_id = crate::client::new_request_id();
        let request = trellis_protocol::SessionRequest {
            authority_digest: context_digest.to_owned(),
            api_id: self.action.api_id.clone(),
            api_generation: api.generation,
            accepted_revision: api.accepted_revision,
            action: self.action.identity.name.clone(),
            subject: self.control_subject.clone(),
            reply_subject: Some(reply.to_owned()),
            request_id,
            issued_at: iat,
        };
        let (proof, _) = self.auth.create_request_proof(&request, body)?;
        Ok((request, proof))
    }
}

impl ConsumerControl {
    /// Enqueue the ordinary signed bounded close exchange after a Drop fence.
    ///
    /// Drop never creates a runtime and never blocks. When a runtime is already
    /// available the exact same signed close path used by `close()` runs on it.
    pub(crate) fn schedule_local_drop_cleanup(
        &self,
        received: u64,
        consumed: u64,
        lease: Option<crate::client::TransportLease>,
    ) {
        if self.close_started.swap(true, Ordering::AcqRel) {
            return;
        }
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let control = ConsumerControl {
            nats: self.nats.clone(),
            auth: self.auth.clone(),
            owner: self.owner.clone(),
            action: self.action.clone(),
            inbox_prefix: self.inbox_prefix.clone(),
            session_id: self.session_id.clone(),
            control_subject: self.control_subject.clone(),
            provider_key: self.provider_key,
            pinned_identity: self.pinned_identity.clone(),
            provider_guard: self.provider_guard.clone(),
            close_started: AtomicBool::new(true),
            last_control_seq: AtomicU64::new(self.last_control_seq.load(Ordering::Acquire)),
        };
        handle.spawn(async move {
            // Hold the observation's close lease for the whole bounded exchange.
            let _lease = lease;
            let _ = control.begin_close(received, consumed).await;
        });
    }

    /// Send one logical control and await its signed acknowledgement.
    ///
    /// Each attempt uses a fresh request proof and reply inbox; the logical
    /// body and sequence stay identical across retries. One attempt has the
    /// protocol control-timeout budget and cannot exceed the caller's deadline.
    pub(crate) async fn send_control(
        &self,
        control: &LiveControl,
        control_seq: u64,
    ) -> Result<LiveControlAck, TrellisClientError> {
        let action = control.action();
        let body = control_body_bytes(control)?;
        // Every attempt has a new private inbox, so even a retry of the same
        // sequence signs a different reply subject.
        let reply = format!(
            "{}.{}",
            self.inbox_prefix,
            super::client_open::LIVE_INBOX_COUNTER.fetch_add(1, Ordering::Relaxed)
        );
        let mut replies = self
            .nats
            .subscribe(reply.clone())
            .await
            .map_err(|error| TrellisClientError::NatsRequest(error.to_string()))?;
        let (request, proof) = self.signed_request(&reply, &body)?;
        let headers =
            super::compact::request_headers(&request, &self.auth.session_key, proof.as_str())?;
        self.nats
            .publish_with_reply_and_headers(self.control_subject.clone(), reply, headers, body)
            .await
            .map_err(|error| TrellisClientError::NatsRequest(error.to_string()))?;
        let response = tokio::time::timeout(
            std::time::Duration::from_millis(trellis_protocol::CONTROL_TIMEOUT_MS),
            replies.next(),
        )
        .await
        .map_err(|_| TrellisClientError::Timeout)?
        .ok_or(TrellisClientError::Timeout)?;
        parse_control_response(self, &response, &request.request_id, control_seq, action).await
    }

    /// Publish cumulative credit. The provider never acknowledges it.
    pub(crate) async fn send_credit(
        &self,
        received: u64,
        consumed: u64,
    ) -> Result<(), TrellisClientError> {
        let authority = self.owner.own_authority()?;
        let payload = super::compact::seal_credit(
            self.auth.live_signing_key(),
            &self.control_subject,
            authority.digest(),
            received,
            consumed,
        )
        .ok_or_else(|| TrellisClientError::LiveProtocol("invalid credit".into()))?;
        self.nats
            .publish(self.control_subject.clone(), payload)
            .await
            .map_err(|error| TrellisClientError::NatsRequest(error.to_string()))
    }

    /// Adopt a covered provider refresh only after authenticating the reply
    /// and correlating it with this exact control attempt.
    async fn reconcile_provider_context(&self, digest: &str) -> Result<(), TrellisClientError> {
        let guard = self
            .provider_guard
            .lock()
            .ok()
            .and_then(|slot| slot.clone());
        // A settled session has no control exchange to reconcile.
        let Some(guard) = guard else {
            return Ok(());
        };
        if digest == guard.context_digest() {
            return Ok(());
        }
        let candidate = guard.prepare_replacement(digest).await.map_err(|lost| {
            TrellisClientError::AuthorizationUnavailable(format!("control reply context: {lost:?}"))
        })?;
        guard.commit_replacement(candidate).map_err(|lost| {
            TrellisClientError::AuthorizationUnavailable(format!("control reply context: {lost:?}"))
        })?;
        Ok(())
    }

    /// Send a bounded close exchange and report remote confirmation.
    ///
    /// The exchange keeps the session's actual cursors and shares one absolute
    /// five-second budget across every attempt and retry.
    pub(crate) async fn begin_close(&self, received: u64, consumed: u64) -> LiveCloseReceipt {
        let end = LiveEnd::new(LiveEndReason::Cancelled, None);
        let _ = self.close_started.swap(true, Ordering::AcqRel);
        let cleanup = self
            .retry_until_confirmed(received, consumed)
            .await
            .unwrap_or(CloseCleanupState::Unknown);
        let remote = if cleanup == CloseCleanupState::Unknown {
            CloseRemoteState::Unconfirmed
        } else {
            CloseRemoteState::Confirmed
        };
        LiveCloseReceipt::new(end, remote, cleanup)
    }

    /// Retry the same logical close within one total exchange budget.
    async fn retry_until_confirmed(
        &self,
        received: u64,
        consumed: u64,
    ) -> Option<CloseCleanupState> {
        let deadline = tokio::time::Instant::now() + close_exchange();
        let control_seq = self.next_control_seq();
        let control = close_control(
            &self.session_id,
            control_seq,
            trellis_protocol::ConsumerCloseReason::Cancelled,
            received,
            consumed,
        );
        loop {
            let attempt_deadline =
                deadline.min(tokio::time::Instant::now() + std::time::Duration::from_millis(1_000));
            let attempt = tokio::time::timeout_at(
                attempt_deadline,
                self.send_control(&control, control.control_seq().get()),
            )
            .await;
            match attempt {
                Ok(Ok(ack)) => {
                    return Some(match ack.cleanup {
                        Some(trellis_protocol::CleanupStatus::Complete) => {
                            CloseCleanupState::Complete
                        }
                        Some(trellis_protocol::CleanupStatus::Incomplete) => {
                            CloseCleanupState::Incomplete
                        }
                        None => CloseCleanupState::Unknown,
                    });
                }
                Ok(Err(_)) | Err(_) if tokio::time::Instant::now() < deadline => {
                    tokio::time::sleep(std::time::Duration::from_millis(1_000)).await;
                }
                _ => return None,
            }
        }
    }
}

/// Serialize one control body for the wire.
pub(crate) fn control_body_bytes(
    control: &LiveControl,
) -> Result<bytes::Bytes, TrellisClientError> {
    let value = match control {
        LiveControl::Pulse(body) => serde_json::to_value(body)?,
        LiveControl::Close(body) => serde_json::to_value(body)?,
        LiveControl::EndAck(body) => serde_json::to_value(body)?,
    };
    Ok(bytes::Bytes::from(serde_json::to_vec(&value)?))
}

/// Verified offer data retained by a prepared consumer handle.
pub(crate) struct PreparedOffer {
    pub offer: LiveOffer,
    pub authority: LiveAuthorityGuard,
}

/// Build one sanitized terminal outcome for a consumer-side failure.
#[must_use]
pub(crate) fn consumer_failure(code: LiveErrorCode, message: impl Into<String>) -> LiveEnd {
    LiveEnd::new(
        end_reason_for_code(code),
        Some(Arc::new(LiveStreamError::new(code, message))),
    )
}

/// Build one authority-loss terminal outcome.
#[must_use]
pub(crate) fn authority_failure(lost: &LiveAuthorityLost) -> LiveEnd {
    super::manager::authority_end(lost)
}

/// Return the peer-inactivity deadline as a duration.
#[must_use]
pub(crate) fn peer_inactivity() -> std::time::Duration {
    std::time::Duration::from_millis(PEER_INACTIVITY_MS)
}

/// Return the consumer-stall deadline as a duration.
#[must_use]
pub(crate) fn consumer_stall() -> std::time::Duration {
    std::time::Duration::from_millis(CONSUMER_STALL_MS)
}

/// Return the heartbeat interval as a duration.
#[must_use]
pub(crate) fn heartbeat_interval() -> std::time::Duration {
    std::time::Duration::from_millis(HEARTBEAT_INTERVAL_MS)
}

/// Return the challenge retry interval as a duration.
#[must_use]
pub(crate) fn challenge_retry() -> std::time::Duration {
    std::time::Duration::from_millis(CHALLENGE_RETRY_MS)
}

/// Return the total close exchange budget as a duration.
#[must_use]
pub(crate) fn close_exchange() -> std::time::Duration {
    std::time::Duration::from_millis(CLOSE_EXCHANGE_MS)
}

/// Return the close retry interval as a duration.
#[must_use]
pub(crate) fn close_retry() -> std::time::Duration {
    std::time::Duration::from_millis(CLOSE_RETRY_MS)
}

/// Return the credit ack delay as a duration.
#[must_use]
pub(crate) fn ack_max_delay() -> std::time::Duration {
    std::time::Duration::from_millis(ACK_MAX_DELAY_MS)
}

/// Return the credit frame threshold.
#[must_use]
pub(crate) const fn ack_frame_threshold() -> u64 {
    ACK_FRAME_THRESHOLD
}

/// Build one pulse control body.
#[must_use]
pub(crate) fn pulse_control(
    session_id: &str,
    control_seq: u64,
    challenge_id: &str,
    received: u64,
    consumed: u64,
) -> LiveControl {
    LiveControl::Pulse(LiveControlPulse {
        action: trellis_protocol::PulseAction::Pulse,
        challenge_id: challenge_id.to_owned(),
        received_seq: U64s::new(received),
        consumed_seq: U64s::new(consumed),
        format: trellis_protocol::LIVE_VERSION.to_owned(),
        kind: trellis_protocol::LiveControlKind::Control,
        session_id: session_id.to_owned(),
        control_seq: U64s::new(control_seq),
    })
}

/// Build one close control body.
#[must_use]
pub(crate) fn close_control(
    session_id: &str,
    control_seq: u64,
    reason: trellis_protocol::ConsumerCloseReason,
    received: u64,
    consumed: u64,
) -> LiveControl {
    LiveControl::Close(LiveControlClose {
        action: trellis_protocol::CloseAction::Close,
        reason,
        received_seq: U64s::new(received),
        consumed_seq: U64s::new(consumed),
        format: trellis_protocol::LIVE_VERSION.to_owned(),
        kind: trellis_protocol::LiveControlKind::Control,
        session_id: session_id.to_owned(),
        control_seq: U64s::new(control_seq),
    })
}

/// Build one end-ack control body.
#[must_use]
pub(crate) fn end_ack_control(
    session_id: &str,
    control_seq: u64,
    final_seq: u64,
    received: u64,
    consumed: u64,
) -> LiveControl {
    LiveControl::EndAck(LiveControlEndAck {
        action: trellis_protocol::EndAckAction::EndAck,
        final_seq: U64s::new(final_seq),
        received_seq: U64s::new(received),
        consumed_seq: U64s::new(consumed),
        format: trellis_protocol::LIVE_VERSION.to_owned(),
        kind: trellis_protocol::LiveControlKind::Control,
        session_id: session_id.to_owned(),
        control_seq: U64s::new(control_seq),
    })
}

/// Validate one provider frame against session sequence state.
///
/// # Errors
///
/// Returns the matching wire code for a gap, replay, or invalid terminal.
pub(crate) fn validate_frame_sequence(
    frame: &LiveFrame,
    expected_next: u64,
    received: u64,
) -> Result<Option<u64>, LiveErrorCode> {
    match frame {
        LiveFrame::Data(data) => {
            let seq = data.seq.get();
            if seq > expected_next {
                return Err(LiveErrorCode::DeliveryGap);
            }
            if seq < expected_next {
                // Duplicate already-received sequence: discard without credit.
                return Ok(None);
            }
            Ok(Some(seq))
        }
        LiveFrame::Challenge(challenge) => {
            if challenge.last_sent_seq.get() > received {
                return Err(LiveErrorCode::DeliveryGap);
            }
            Ok(None)
        }
        LiveFrame::End(end) => {
            if end.final_seq.get() != received {
                return Err(LiveErrorCode::DeliveryGap);
            }
            Ok(None)
        }
    }
}

/// Parse one signed provider control response.
///
/// # Errors
///
/// Returns a protocol error for an unknown response shape; a `control-error`
/// surfaces its wire code.
async fn parse_control_response(
    control: &ConsumerControl,
    message: &async_nats::Message,
    expected_request_id: &str,
    expected_control_seq: u64,
    expected_action: &str,
) -> Result<LiveControlAck, TrellisClientError> {
    let headers = message
        .headers
        .as_ref()
        .ok_or_else(|| TrellisClientError::LiveProtocol("control reply omitted headers".into()))?;
    let context_digest = headers
        .get(super::CONTEXT_HEADER)
        .ok_or_else(|| TrellisClientError::LiveProtocol("control reply omitted context".into()))?
        .to_string();
    let session_key = headers
        .get(super::SESSION_HEADER)
        .ok_or_else(|| TrellisClientError::LiveProtocol("control reply omitted signer".into()))?
        .to_string();
    let proof = headers
        .get(super::PROOF_HEADER)
        .ok_or_else(|| TrellisClientError::LiveProtocol("control reply omitted proof".into()))?
        .to_string();
    if session_key != control.pinned_identity.session_key {
        return Err(TrellisClientError::LiveProtocol(
            "control reply signer does not match the pinned provider".into(),
        ));
    }
    trellis_protocol::verify_live_server_proof(
        &trellis_protocol::LiveServerProof::parse(proof)
            .map_err(|error| TrellisClientError::LiveProtocol(error.to_string()))?,
        &context_digest,
        message.subject.as_str(),
        &message.payload,
        &control.provider_key,
    )
    .map_err(|error| TrellisClientError::LiveProtocol(error.to_string()))?;
    let value: serde_json::Value = serde_json::from_slice(&message.payload)
        .map_err(|error| TrellisClientError::LiveProtocol(error.to_string()))?;
    match value.get("type").and_then(|kind| kind.as_str()) {
        Some("control-ack") => {
            let ack: LiveControlAck = serde_json::from_value(value)
                .map_err(|error| TrellisClientError::LiveProtocol(error.to_string()))?;
            if ack.session_id != control.session_id
                || ack.control_seq.get() != expected_control_seq
                || ack.request_id != expected_request_id
                || !ack_action_matches(ack.action, expected_action)
            {
                return Err(TrellisClientError::LiveProtocol(
                    "control reply does not answer this attempt".into(),
                ));
            }
            control.reconcile_provider_context(&context_digest).await?;
            Ok(ack)
        }
        Some("control-error") => {
            let error: LiveControlError = serde_json::from_value(value)
                .map_err(|parse| TrellisClientError::LiveProtocol(parse.to_string()))?;
            if error.session_id != control.session_id
                || error.control_seq.get() != expected_control_seq
                || error.request_id != expected_request_id
            {
                return Err(TrellisClientError::LiveProtocol(
                    "control error does not answer this attempt".into(),
                ));
            }
            control.reconcile_provider_context(&context_digest).await?;
            Err(TrellisClientError::LiveProtocol(format!(
                "live control rejected with '{:?}'",
                error.code
            )))
        }
        _ => Err(TrellisClientError::LiveProtocol(
            "unexpected live control response".into(),
        )),
    }
}

/// Return whether one acknowledgement action answers the sent logical action.
#[must_use]
fn ack_action_matches(action: LiveControlAckAction, expected: &str) -> bool {
    matches!(
        (action, expected),
        (LiveControlAckAction::Pulse, "pulse")
            | (LiveControlAckAction::Close, "close")
            | (LiveControlAckAction::EndAck, "end-ack")
    )
}

/// Return the serialized byte length of one encoded application value.
#[must_use]
pub(crate) fn encoded_len(value: &serde_json::Value) -> u64 {
    serde_json::to_vec(value).map_or(0, |bytes| bytes.len() as u64)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A waker that counts wakes and can commit a session end while it is
    /// being cloned for registration, the last moment before the store.
    struct ProbeWaker {
        core: Arc<ConsumerCore<u8>>,
        end_on_clone: AtomicBool,
        wakes: std::sync::atomic::AtomicUsize,
    }

    impl ProbeWaker {
        fn new(core: &Arc<ConsumerCore<u8>>, end_on_clone: bool) -> Arc<Self> {
            Arc::new(Self {
                core: Arc::clone(core),
                end_on_clone: AtomicBool::new(end_on_clone),
                wakes: std::sync::atomic::AtomicUsize::new(0),
            })
        }

        fn wakes(&self) -> usize {
            self.wakes.load(Ordering::SeqCst)
        }

        fn waker(probe: &Arc<Self>) -> std::task::Waker {
            let data = Arc::into_raw(Arc::clone(probe)).cast::<()>();
            // SAFETY: `data` is an owned `Arc<ProbeWaker>` reference and every
            // vtable entry below upholds the `RawWaker` contract for it.
            unsafe { std::task::Waker::from_raw(std::task::RawWaker::new(data, &PROBE_VTABLE)) }
        }
    }

    static PROBE_VTABLE: std::task::RawWakerVTable =
        std::task::RawWakerVTable::new(probe_clone, probe_wake, probe_wake_by_ref, probe_drop);

    unsafe fn probe_clone(data: *const ()) -> std::task::RawWaker {
        // SAFETY: `data` came from `Arc::into_raw` and is still owned.
        let probe = unsafe { &*data.cast::<ProbeWaker>() };
        if probe.end_on_clone.swap(false, Ordering::SeqCst) {
            probe.core.commit_end(consumer_failure(
                LiveErrorCode::AuthorizationRevoked,
                "revoked",
            ));
        }
        // SAFETY: as above; the new reference is released by `probe_drop`.
        unsafe { Arc::increment_strong_count(data.cast::<ProbeWaker>()) };
        std::task::RawWaker::new(data, &PROBE_VTABLE)
    }

    unsafe fn probe_wake(data: *const ()) {
        // SAFETY: `wake` consumes the owned reference.
        let probe = unsafe { Arc::from_raw(data.cast::<ProbeWaker>()) };
        probe.wakes.fetch_add(1, Ordering::SeqCst);
    }

    unsafe fn probe_wake_by_ref(data: *const ()) {
        // SAFETY: `data` came from `Arc::into_raw` and is still owned.
        let probe = unsafe { &*data.cast::<ProbeWaker>() };
        probe.wakes.fetch_add(1, Ordering::SeqCst);
    }

    unsafe fn probe_drop(data: *const ()) {
        // SAFETY: `drop` releases the owned reference.
        drop(unsafe { Arc::from_raw(data.cast::<ProbeWaker>()) });
    }

    #[test]
    fn end_committed_during_waker_registration_is_not_lost() {
        // The session fails after the poll began but before its waker is
        // stored: the commit's wake finds no waker, so the poll itself must
        // observe the end instead of parking forever.
        let core = Arc::new(ConsumerCore::<u8>::new(
            "session".into(),
            trellis_protocol::LiveSessionKind::Standalone,
            LiveDelivery::Ordered,
        ));
        core.set_phase(ConsumerPhase::Active);
        let probe = ProbeWaker::new(&core, true);
        let waker = ProbeWaker::waker(&probe);
        let mut cx = Context::from_waker(&waker);
        let polled = core.poll_item(&mut cx);
        core.waker.lock().expect("waker slot").take();
        match polled {
            Poll::Ready(Some(Err(TrellisClientError::Live(error)))) => {
                assert_eq!(error.code(), LiveErrorCode::AuthorizationRevoked);
            }
            Poll::Pending => panic!("parked with {} wakes after the end", probe.wakes()),
            _ => panic!("expected the committed failure"),
        }
    }

    #[test]
    fn activation_wakes_a_poll_holding_queued_items() {
        // Data admitted while activating is not yet deliverable; committing
        // activation must wake the parked poll so it hands the item out.
        let core = Arc::new(ConsumerCore::<u8>::new(
            "session".into(),
            trellis_protocol::LiveSessionKind::Standalone,
            LiveDelivery::Ordered,
        ));
        core.set_phase(ConsumerPhase::Activating);
        assert!(core.admit(AdmittedItem {
            value: 5,
            encoded_len: 1,
        }));
        let probe = ProbeWaker::new(&core, false);
        let waker = ProbeWaker::waker(&probe);
        let mut cx = Context::from_waker(&waker);
        assert!(core.poll_item(&mut cx).is_pending());
        core.set_phase(ConsumerPhase::Active);
        assert_eq!(probe.wakes(), 1);
        let polled = core.poll_item(&mut cx);
        core.waker.lock().expect("waker slot").take();
        assert!(matches!(polled, Poll::Ready(Some(Ok(5)))));
    }

    #[test]
    fn waker_recheck_does_not_consume_credit() {
        let core = ConsumerCore::new(
            "session".into(),
            trellis_protocol::LiveSessionKind::Standalone,
            LiveDelivery::Ordered,
        );
        assert!(!core.has_queued());
        assert_eq!(core.consumed_seq(), 0);
        assert!(core.admit(AdmittedItem {
            value: 7_u8,
            encoded_len: 1,
        }));
        assert!(core.has_queued());
        assert_eq!(core.consumed_seq(), 0);
        let item = core.consume().expect("queued item");
        assert_eq!(item.value, 7);
        assert_eq!(core.consumed_seq(), 1);
        assert!(!core.has_queued());
    }

    #[test]
    fn filtered_slot_holds_the_consumed_prefix() {
        // G09: a filtered frame behind an unread value cannot advance the
        // consumed prefix past that value.
        let core = ConsumerCore::new(
            "session".into(),
            trellis_protocol::LiveSessionKind::Standalone,
            LiveDelivery::Ordered,
        );
        assert!(core.admit(AdmittedItem {
            value: 1_u8,
            encoded_len: 10,
        }));
        assert!(core.release_filtered());
        assert_eq!(core.consumed_seq(), 0);
        let item = core.consume().expect("first value");
        assert_eq!(item.value, 1);
        assert_eq!(core.consumed_seq(), 2);
        assert!(core.consume().is_none());
    }

    #[test]
    fn credit_survives_handoffs_during_an_ack_and_a_filtered_threshold_crossing() {
        use futures_util::FutureExt as _;

        let core = ConsumerCore::new(
            "session".into(),
            trellis_protocol::LiveSessionKind::Standalone,
            LiveDelivery::Ordered,
        );
        for value in 1..=ACK_FRAME_THRESHOLD {
            assert!(core.admit(AdmittedItem {
                value,
                encoded_len: 1
            }));
        }
        // One frame was credited on the delay. More values are consumed
        // before the acknowledgment gets back.
        assert_eq!(core.consume().unwrap().value, 1);
        assert!(core.credit_notify.notified().now_or_never().is_some());
        let sent = core.consumed_seq();
        for value in 2..ACK_FRAME_THRESHOLD {
            assert_eq!(core.consume().unwrap().value, value);
        }
        assert_eq!(core.mark_credit_sent(sent), ACK_FRAME_THRESHOLD - 2);

        // Releasing the last value also releases the two markers behind it.
        // The new prefix skips straight past the credit threshold.
        assert!(core.release_filtered());
        assert!(core.release_filtered());
        assert_eq!(core.consume().unwrap().value, ACK_FRAME_THRESHOLD);
        assert!(core.credit_notify.notified().now_or_never().is_some());
        assert_eq!(core.consumed_seq(), core.received_seq());
        assert_eq!(core.mark_credit_sent(core.consumed_seq()), 0);

        // The next isolated value must wake the pump to start a fresh delay.
        assert!(core.admit(AdmittedItem {
            value: 99,
            encoded_len: 1
        }));
        assert_eq!(core.consume().unwrap().value, 99);
        assert!(core.credit_notify.notified().now_or_never().is_some());
    }

    #[test]
    fn latest_drains_the_newest_verified_value_without_crediting_a_stalled_reader() {
        let core = ConsumerCore::new(
            "map".into(),
            trellis_protocol::LiveSessionKind::Standalone,
            LiveDelivery::Latest,
        );
        core.set_phase(ConsumerPhase::Active);
        for value in 1..=3 {
            assert!(core.admit(AdmittedItem {
                value,
                encoded_len: WINDOW_BYTES / 3
            }));
        }
        assert_eq!(core.consumed_seq(), 0);
        assert!(!core.admit(AdmittedItem {
            value: 4,
            encoded_len: 64
        }));
        core.set_pending_end(LiveEnd::complete());
        core.set_phase(ConsumerPhase::Draining);
        let mut cx = Context::from_waker(std::task::Waker::noop());
        assert!(matches!(core.poll_item(&mut cx), Poll::Ready(Some(Ok(3)))));
        assert_eq!(core.consumed_seq(), 3);
        assert!(core.committed_end().is_some_and(|end| end.is_complete()));
    }

    #[test]
    fn draining_reports_progress_until_the_last_handoff_commits_the_end() {
        use futures_util::FutureExt as _;

        let core = ConsumerCore::new(
            "session".into(),
            trellis_protocol::LiveSessionKind::Standalone,
            LiveDelivery::Ordered,
        );
        core.set_phase(ConsumerPhase::Active);
        for value in 1..=3 {
            assert!(core.admit(AdmittedItem {
                value,
                encoded_len: 4
            }));
        }
        core.set_pending_end(LiveEnd::complete());
        core.set_phase(ConsumerPhase::Draining);
        let mut cx = Context::from_waker(std::task::Waker::noop());
        for expected in 1..=2 {
            // Even the second handoff, below the active credit threshold,
            // must wake the pump so it can extend the stall deadline.
            let progress = core.credit_notify.notified();
            assert!(matches!(core.poll_item(&mut cx), Poll::Ready(Some(Ok(n))) if n == expected));
            assert!(progress.now_or_never().is_some());
            assert!(core.committed_end().is_none());
        }
        assert!(matches!(core.poll_item(&mut cx), Poll::Ready(Some(Ok(3)))));
        // No extra poll is required to observe completion.
        assert!(core.committed_end().is_some_and(|end| end.is_complete()));
    }

    #[test]
    fn seventy_thousand_transitions_cross_the_old_count_boundary() {
        // T01: actual production sequence/credit transitions cross 65,535
        // without wrap or reuse. No broker/crypto/serialization overhead.
        let core = ConsumerCore::new(
            "session".into(),
            trellis_protocol::LiveSessionKind::Standalone,
            LiveDelivery::Ordered,
        );
        for index in 1..=70_001_u64 {
            assert!(core.admit(AdmittedItem {
                value: index,
                encoded_len: 8,
            }));
            if index % 4 == 0 {
                assert!(core.release_filtered());
            }
            let item = core.consume().expect("queued item");
            assert_eq!(item.value, index);
        }
        let extra = core.consume();
        assert!(extra.is_none());
        // Every value plus every filtered marker is accounted exactly once.
        assert_eq!(core.consumed_seq(), 70_001 + 17_500);
    }

    #[test]
    fn abnormal_end_discards_queued_items() {
        let core = ConsumerCore::new(
            "session".into(),
            trellis_protocol::LiveSessionKind::Standalone,
            LiveDelivery::Ordered,
        );
        assert!(core.admit(AdmittedItem {
            value: 1_u8,
            encoded_len: 1,
        }));
        core.commit_end(consumer_failure(
            LiveErrorCode::AuthorizationRevoked,
            "revoked",
        ));
        core.discard_queue();
        assert!(!core.has_queued());
        assert!(core.committed_end().is_some());
        assert_eq!(core.consumed_seq(), 0);
    }
}
