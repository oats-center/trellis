//! Reconnecting live observation helper for Rust consumers.
//!
//! A raw [`LiveSubscription`] is single-shot and ends on transient failures
//! such as [`LiveErrorCode::PeerLost`], [`LiveErrorCode::Disconnected`],
//! [`LiveErrorCode::SetupTimeout`], or [`LiveErrorCode::BindingChanged`].
//! [`watch_live`] wraps an open closure with bounded exponential backoff using
//! the shared [`Backoff`] strategy, automatically recovering from transient
//! failures while stopping immediately on permanent errors or normal
//! completion.

use std::future::Future;
use std::time::Duration;

use futures_util::{Stream, StreamExt};
use tokio_util::sync::CancellationToken;
use trellis_protocol::{LiveEndReason, LiveErrorCode};

use crate::client::TrellisClientError;
use crate::retry::Backoff;

use super::subscription::LiveSubscription;
use super::types::{LiveEnd, LiveStreamError};

/// Configuration for [`watch_live`].
#[derive(Clone, Debug)]
pub struct LiveWatchConfig {
    initial_backoff: Duration,
    max_backoff: Duration,
    cancellation: CancellationToken,
}

impl Default for LiveWatchConfig {
    fn default() -> Self {
        Self {
            initial_backoff: Duration::from_millis(500),
            max_backoff: Duration::from_secs(30),
            cancellation: CancellationToken::new(),
        }
    }
}

impl LiveWatchConfig {
    /// Create a default configuration (500ms initial backoff, 30s max backoff).
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Set the initial reconnect delay after a recoverable failure.
    #[must_use]
    pub const fn with_initial_backoff(mut self, delay: Duration) -> Self {
        self.initial_backoff = delay;
        self
    }

    /// Set the maximum reconnect delay after repeated recoverable failures.
    #[must_use]
    pub const fn with_max_backoff(mut self, delay: Duration) -> Self {
        self.max_backoff = delay;
        self
    }

    /// Attach a [`CancellationToken`] that stops the watch cleanly when cancelled.
    #[must_use]
    pub fn with_cancellation_token(mut self, cancellation: CancellationToken) -> Self {
        self.cancellation = cancellation;
        self
    }
}

/// Lifecycle and data events delivered by [`watch_live`].
#[derive(Debug)]
pub enum LiveWatchEvent<T> {
    /// A live subscription opened (initial connect or after a recoverable drop).
    Opened {
        /// `true` when this open recovered from an earlier drop.
        reconnect: bool,
    },
    /// One application item delivered in stream order.
    Item(T),
    /// A recoverable error occurred and a fresh subscription will open after `retry_in`.
    Reconnecting {
        /// 1-based consecutive reconnect attempt count.
        attempt: u32,
        /// Scheduled backoff delay before the next open attempt.
        retry_in: Duration,
        /// Recoverable error that triggered the reconnect.
        cause: TrellisClientError,
    },
}

/// Terminal outcome of [`watch_live`] when it stops without a permanent error.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LiveWatchOutcome {
    /// The provider ended the stream normally (`complete`).
    Complete,
    /// The watch was stopped via its [`CancellationToken`].
    Cancelled,
}

/// Maintain a resilient [`LiveSubscription`] that automatically reconnects on
/// transient failures (`PeerLost`, `Disconnected`, `SetupTimeout`,
/// `BindingChanged`, `ServiceUnavailable`, `Timeout`, etc.) with bounded
/// exponential backoff.
///
/// Normal provider completion returns `Ok(LiveWatchOutcome::Complete)`.
/// Cancellation via `config.with_cancellation_token(...)` closes any active
/// subscription and returns `Ok(LiveWatchOutcome::Cancelled)`.
/// Non-recoverable errors (such as `PermissionDenied`, `AuthorizationRevoked`,
/// or `InvalidRequest`) stop immediately and return `Err(error)`.
pub async fn watch_live<T, Open, OpenFut, OnEvent, OnEventFut>(
    config: LiveWatchConfig,
    open: Open,
    on_event: OnEvent,
) -> Result<LiveWatchOutcome, TrellisClientError>
where
    Open: FnMut() -> OpenFut,
    OpenFut: Future<Output = Result<LiveSubscription<T>, TrellisClientError>>,
    OnEvent: FnMut(LiveWatchEvent<T>) -> OnEventFut,
    OnEventFut: Future<Output = ()>,
{
    watch_live_stream(
        config,
        open,
        |mut sub| async move {
            let _ = sub.close().await;
        },
        |sub| async move { sub.closed().await },
        LiveSubscription::is_active,
        on_event,
    )
    .await
}

#[expect(
    clippy::too_many_lines,
    reason = "single linear state machine for open, stream, EOF classification, and backoff"
)]
async fn watch_live_stream<
    S,
    T,
    Open,
    OpenFut,
    Close,
    CloseFut,
    Closed,
    ClosedFut,
    IsActive,
    OnEvent,
    OnEventFut,
>(
    config: LiveWatchConfig,
    mut open: Open,
    mut close: Close,
    mut closed: Closed,
    mut is_active: IsActive,
    mut on_event: OnEvent,
) -> Result<LiveWatchOutcome, TrellisClientError>
where
    S: Stream<Item = Result<T, TrellisClientError>> + Unpin,
    Open: FnMut() -> OpenFut,
    OpenFut: Future<Output = Result<S, TrellisClientError>>,
    Close: FnMut(S) -> CloseFut,
    CloseFut: Future<Output = ()>,
    Closed: FnMut(S) -> ClosedFut,
    ClosedFut: Future<Output = LiveEnd>,
    IsActive: FnMut(&S) -> bool,
    OnEvent: FnMut(LiveWatchEvent<T>) -> OnEventFut,
    OnEventFut: Future<Output = ()>,
{
    let mut backoff = Backoff::new(config.initial_backoff, config.max_backoff);
    let mut has_attempted = false;
    let mut reconnect_attempt: u32 = 0;

    loop {
        if config.cancellation.is_cancelled() {
            return Ok(LiveWatchOutcome::Cancelled);
        }

        let open_result = tokio::select! {
            biased;
            () = config.cancellation.cancelled() => {
                return Ok(LiveWatchOutcome::Cancelled);
            }
            result = open() => result,
        };

        let mut stream = match open_result {
            Ok(stream) => stream,
            Err(cause) => {
                if config.cancellation.is_cancelled() {
                    return Ok(LiveWatchOutcome::Cancelled);
                }
                if !cause.is_recoverable_live() {
                    return Err(cause);
                }
                has_attempted = true;
                reconnect_attempt = reconnect_attempt.saturating_add(1);
                let retry_in = backoff.failed();
                on_event(LiveWatchEvent::Reconnecting {
                    attempt: reconnect_attempt,
                    retry_in,
                    cause,
                })
                .await;
                tokio::select! {
                    biased;
                    () = config.cancellation.cancelled() => {
                        return Ok(LiveWatchOutcome::Cancelled);
                    }
                    () = tokio::time::sleep(retry_in) => {}
                }
                continue;
            }
        };

        let reconnect = has_attempted;
        has_attempted = true;
        let mut backoff_reset = false;
        on_event(LiveWatchEvent::Opened { reconnect }).await;

        let reconnect_cause = loop {
            let next_item = tokio::select! {
                biased;
                () = config.cancellation.cancelled() => {
                    close(stream).await;
                    return Ok(LiveWatchOutcome::Cancelled);
                }
                item = stream.next() => item,
            };

            match next_item {
                Some(Ok(item)) => {
                    if !backoff_reset {
                        backoff_reset = true;
                        reconnect_attempt = 0;
                        backoff.succeeded();
                    }
                    on_event(LiveWatchEvent::Item(item)).await;
                }
                Some(Err(cause)) => {
                    let was_active = is_active(&stream);
                    close(stream).await;
                    if config.cancellation.is_cancelled() {
                        return Ok(LiveWatchOutcome::Cancelled);
                    }
                    if !cause.is_recoverable_live() {
                        return Err(cause);
                    }
                    if !backoff_reset && was_active {
                        reconnect_attempt = 0;
                        backoff.succeeded();
                    }
                    break cause;
                }
                None => {
                    let was_active = is_active(&stream);
                    let end = closed(stream).await;
                    if config.cancellation.is_cancelled() {
                        return Ok(LiveWatchOutcome::Cancelled);
                    }
                    match end.reason() {
                        LiveEndReason::Complete => return Ok(LiveWatchOutcome::Complete),
                        LiveEndReason::Cancelled => return Ok(LiveWatchOutcome::Cancelled),
                        LiveEndReason::LocalShutdown => {
                            if !backoff_reset && was_active {
                                reconnect_attempt = 0;
                                backoff.succeeded();
                            }
                            let cause = end.error().cloned().unwrap_or_else(|| {
                                LiveStreamError::new(
                                    LiveErrorCode::LocalShutdown,
                                    "live provider shut down",
                                )
                            });
                            break TrellisClientError::Live(cause);
                        }
                        _ if end.is_recoverable() => {
                            if !backoff_reset && was_active {
                                reconnect_attempt = 0;
                                backoff.succeeded();
                            }
                            let cause = end.error().cloned().unwrap_or_else(|| {
                                LiveStreamError::new(
                                    LiveErrorCode::Disconnected,
                                    format!("live stream ended: {}", end.reason().as_str()),
                                )
                            });
                            break TrellisClientError::Live(cause);
                        }
                        _ => {
                            let cause = end.error().cloned().unwrap_or_else(|| {
                                LiveStreamError::new(
                                    LiveErrorCode::ProtocolError,
                                    format!("live stream ended: {}", end.reason().as_str()),
                                )
                            });
                            return Err(TrellisClientError::Live(cause));
                        }
                    }
                }
            }
        };

        reconnect_attempt = reconnect_attempt.saturating_add(1);
        let retry_in = backoff.failed();
        on_event(LiveWatchEvent::Reconnecting {
            attempt: reconnect_attempt,
            retry_in,
            cause: reconnect_cause,
        })
        .await;
        tokio::select! {
            biased;
            () = config.cancellation.cancelled() => {
                return Ok(LiveWatchOutcome::Cancelled);
            }
            () = tokio::time::sleep(retry_in) => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    };

    use futures_util::stream;
    use trellis_protocol::{LiveEndReason, LiveErrorCode};

    use crate::client::ServiceUnavailableError;
    use crate::live::types::{LiveEnd, LiveStreamError};

    use super::*;

    #[test]
    fn live_error_and_end_classification_separates_transient_from_permanent() {
        for code in [
            LiveErrorCode::PeerLost,
            LiveErrorCode::Disconnected,
            LiveErrorCode::SetupTimeout,
            LiveErrorCode::BindingChanged,
            LiveErrorCode::SessionNotFound,
            LiveErrorCode::Closed,
            LiveErrorCode::DeliveryGap,
            LiveErrorCode::ConsumerSlow,
            LiveErrorCode::ResourceExhausted,
            LiveErrorCode::AuthorizationUnavailable,
            LiveErrorCode::AuthorizationExpired,
        ] {
            assert!(code.is_recoverable(), "{code:?} should be recoverable");
            assert!(
                LiveStreamError::new(code, "transient").is_recoverable(),
                "LiveStreamError({code:?}) should be recoverable"
            );
            assert!(
                TrellisClientError::Live(LiveStreamError::new(code, "transient"))
                    .is_recoverable_live(),
                "TrellisClientError::Live({code:?}) should be recoverable"
            );
        }

        for code in [
            LiveErrorCode::PermissionDenied,
            LiveErrorCode::AuthorizationRevoked,
            LiveErrorCode::InvalidRequest,
            LiveErrorCode::UnsupportedProtocol,
            LiveErrorCode::PayloadTooLarge,
            LiveErrorCode::ProtocolError,
        ] {
            assert!(!code.is_recoverable(), "{code:?} should not be recoverable");
            assert!(
                !TrellisClientError::Live(LiveStreamError::new(code, "permanent"))
                    .is_recoverable_live()
            );
        }

        assert!(LiveEnd::new(LiveEndReason::PeerLost, None).is_recoverable());
        assert!(!LiveEnd::complete().is_recoverable());
        assert!(!LiveEnd::new(
            LiveEndReason::AuthorizationLost,
            Some(Arc::new(LiveStreamError::new(
                LiveErrorCode::PermissionDenied,
                "forbidden",
            ))),
        )
        .is_recoverable());
        assert!(TrellisClientError::Timeout.is_recoverable_live());
        assert!(
            TrellisClientError::ServiceUnavailable(ServiceUnavailableError).is_recoverable_live()
        );
    }

    #[tokio::test]
    async fn watch_live_recovers_from_peer_lost_and_completes_cleanly() {
        let open_count = Arc::new(AtomicUsize::new(0));
        let mut items = Vec::new();
        let mut opens = Vec::new();
        let mut reconnects = 0_u32;

        let config = LiveWatchConfig::new()
            .with_initial_backoff(Duration::from_millis(2))
            .with_max_backoff(Duration::from_millis(10));

        let open_count_ref = Arc::clone(&open_count);
        let outcome = watch_live_stream(
            config,
            move || {
                let attempt = open_count_ref.fetch_add(1, Ordering::SeqCst) + 1;
                async move {
                    if attempt == 1 {
                        Ok(stream::iter(vec![
                            Ok("first".to_owned()),
                            Err(TrellisClientError::Live(LiveStreamError::new(
                                LiveErrorCode::PeerLost,
                                "live provider silent past the inactivity bound",
                            ))),
                        ]))
                    } else {
                        Ok(stream::iter(vec![Ok("recovered".to_owned())]))
                    }
                }
            },
            |_stream| async {},
            |_stream| async { LiveEnd::complete() },
            |_stream| true,
            |event| {
                match event {
                    LiveWatchEvent::Opened { reconnect } => opens.push(reconnect),
                    LiveWatchEvent::Item(item) => items.push(item),
                    LiveWatchEvent::Reconnecting { attempt, .. } => reconnects = attempt,
                }
                async {}
            },
        )
        .await
        .expect("recoverable peer_lost should not fail watch_live");

        assert_eq!(outcome, LiveWatchOutcome::Complete);
        assert_eq!(items, vec!["first".to_owned(), "recovered".to_owned()]);
        assert_eq!(opens, vec![false, true]);
        assert_eq!(reconnects, 1);
    }

    #[tokio::test]
    async fn watch_live_stops_immediately_on_permission_denied() {
        let open_count = Arc::new(AtomicUsize::new(0));
        let open_count_ref = Arc::clone(&open_count);

        let err = watch_live_stream(
            LiveWatchConfig::new().with_initial_backoff(Duration::from_millis(2)),
            move || {
                open_count_ref.fetch_add(1, Ordering::SeqCst);
                async {
                    Err::<stream::Empty<Result<String, TrellisClientError>>, _>(
                        TrellisClientError::Live(LiveStreamError::new(
                            LiveErrorCode::PermissionDenied,
                            "forbidden",
                        )),
                    )
                }
            },
            |_stream| async {},
            |_stream| async { LiveEnd::complete() },
            |_stream| false,
            |_event| async {},
        )
        .await
        .expect_err("permission_denied must stop watch_live");

        assert_eq!(open_count.load(Ordering::SeqCst), 1);
        assert!(!err.is_recoverable_live());
    }

    #[tokio::test]
    async fn watch_live_cancellation_closes_active_stream_and_returns_cancelled() {
        let cancel = CancellationToken::new();
        let closed = Arc::new(AtomicUsize::new(0));
        let closed_ref = Arc::clone(&closed);
        let cancel_on_open = cancel.clone();

        let outcome = watch_live_stream(
            LiveWatchConfig::new()
                .with_initial_backoff(Duration::from_secs(60))
                .with_cancellation_token(cancel),
            || async { Ok(stream::pending::<Result<String, TrellisClientError>>()) },
            move |_stream| {
                closed_ref.fetch_add(1, Ordering::SeqCst);
                async {}
            },
            |_stream| async { LiveEnd::new(LiveEndReason::Cancelled, None) },
            |_stream| true,
            move |event| {
                if matches!(event, LiveWatchEvent::Opened { .. }) {
                    cancel_on_open.cancel();
                }
                async {}
            },
        )
        .await
        .expect("cancellation must return Ok(Cancelled)");

        assert_eq!(outcome, LiveWatchOutcome::Cancelled);
        assert_eq!(closed.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn watch_live_reconnects_after_graceful_provider_local_shutdown_eof() {
        let open_count = Arc::new(AtomicUsize::new(0));
        let closed_count = Arc::new(AtomicUsize::new(0));
        let mut items = Vec::new();
        let mut opens = Vec::new();

        let open_ref = Arc::clone(&open_count);
        let closed_ref = Arc::clone(&closed_count);
        let outcome = watch_live_stream(
            LiveWatchConfig::new()
                .with_initial_backoff(Duration::from_millis(2))
                .with_max_backoff(Duration::from_millis(10)),
            move || {
                let attempt = open_ref.fetch_add(1, Ordering::SeqCst) + 1;
                async move {
                    if attempt == 1 {
                        Ok(stream::iter(vec![Ok("before-restart".to_owned())]))
                    } else {
                        Ok(stream::iter(vec![Ok("after-restart".to_owned())]))
                    }
                }
            },
            |_stream| async {},
            move |_stream| {
                let attempt = closed_ref.fetch_add(1, Ordering::SeqCst) + 1;
                async move {
                    if attempt == 1 {
                        LiveEnd::new(LiveEndReason::LocalShutdown, None)
                    } else {
                        LiveEnd::complete()
                    }
                }
            },
            |_stream| true,
            |event| {
                match event {
                    LiveWatchEvent::Opened { reconnect } => opens.push(reconnect),
                    LiveWatchEvent::Item(item) => items.push(item),
                    LiveWatchEvent::Reconnecting { .. } => {}
                }
                async {}
            },
        )
        .await
        .expect("graceful provider local_shutdown should reconnect");

        assert_eq!(outcome, LiveWatchOutcome::Complete);
        assert_eq!(
            items,
            vec!["before-restart".to_owned(), "after-restart".to_owned()]
        );
        assert_eq!(opens, vec![false, true]);
    }

    #[tokio::test]
    async fn watch_live_retries_resource_exhausted_and_backs_off_across_immediate_failures() {
        let open_count = Arc::new(AtomicUsize::new(0));
        let mut opens = Vec::new();
        let mut delays = Vec::new();

        let open_ref = Arc::clone(&open_count);
        let outcome = watch_live_stream(
            LiveWatchConfig::new()
                .with_initial_backoff(Duration::from_millis(5))
                .with_max_backoff(Duration::from_millis(40)),
            move || {
                let attempt = open_ref.fetch_add(1, Ordering::SeqCst) + 1;
                async move {
                    match attempt {
                        1 => Err(TrellisClientError::Live(LiveStreamError::new(
                            LiveErrorCode::ResourceExhausted,
                            "local live admission rejected: resource_exhausted",
                        ))),
                        2 | 3 => Ok(stream::iter(vec![Err(TrellisClientError::Live(
                            LiveStreamError::new(
                                LiveErrorCode::SetupTimeout,
                                "activation timed out",
                            ),
                        ))])),
                        _ => Ok(stream::iter(vec![Ok("ok".to_owned())])),
                    }
                }
            },
            |_stream| async {},
            |_stream| async { LiveEnd::complete() },
            |_stream| false,
            |event| {
                match event {
                    LiveWatchEvent::Opened { reconnect } => opens.push(reconnect),
                    LiveWatchEvent::Reconnecting { retry_in, .. } => {
                        delays.push(retry_in.as_millis());
                    }
                    LiveWatchEvent::Item(_) => {}
                }
                async {}
            },
        )
        .await
        .expect("resource_exhausted and setup_timeout should recover");

        assert_eq!(outcome, LiveWatchOutcome::Complete);
        assert_eq!(opens, vec![true, true, true]);
        assert_eq!(delays, vec![5, 10, 20]);
    }
}
