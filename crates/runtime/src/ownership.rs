//! Runtime-wide singleton ownership lifecycle.
//!
//! Each selected owner group acquires a NATS KV lease before its subsystem starts.
//! After initial verification, one task owns each lease for its complete lifetime:
//! renewal, failure reporting, and release. A renewal that fails without losing
//! the lease, such as a KV update timing out on a loaded host, is tried again.
//! Retries are bounded by the last renewal the broker confirmed, dated from the
//! earliest attempt that could have written it rather than from when the task
//! woke: ownership is given up one renewal interval before that renewal's lease
//! would expire, so owned work stops before another runtime can take it.
//!
//! The supervisor runs each selected group on its own. A group that cannot own
//! its lease stands by: it tries again each renewal interval until the lease is
//! free, whether another runtime holds it or the broker cannot answer. A group
//! that loses its lease stops its work and returns here, while the other groups
//! carry on, so the process never exits over ownership.

use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::time::Duration;

use async_nats::jetstream;
#[cfg(test)]
use futures_util::stream::FuturesUnordered;
#[cfg(test)]
use futures_util::StreamExt;
use tokio::time::Instant;

#[cfg(test)]
use crate::leases::Renewal;
use crate::leases::{ExpiryCheck, LeaseError, LeaseFence, LeaseGuard, LeaseKey, LeaseManager};
use crate::shutdown::StopHandle;
use crate::supervisor::RuntimeError;
use crate::{ResolvedLeasesConfig, RuntimeMode, SubsystemName};

/// Pause between renewal attempts within one round after a backend failure.
const RENEWAL_RETRY_DELAY: Duration = Duration::from_millis(250);
/// Minimum interval between repeated error logs when NATS stops expiring leases.
const STALL_LOG_INTERVAL: Duration = Duration::from_secs(60);
#[cfg(test)]
const OWNERSHIP_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(5);

/// Stable runtime singleton owner group.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) enum OwnerGroup {
    Platform,
    Jobs,
    Health,
    Events,
}

impl OwnerGroup {
    pub(crate) fn for_mode(mode: RuntimeMode) -> &'static [Self] {
        match mode {
            RuntimeMode::All => &[Self::Platform, Self::Jobs, Self::Health, Self::Events],
            RuntimeMode::Platform => &[Self::Platform],
            RuntimeMode::Jobs => &[Self::Jobs],
            RuntimeMode::Health => &[Self::Health],
            RuntimeMode::Events => &[Self::Events],
        }
    }

    #[cfg(test)]
    pub(crate) const fn key(self) -> &'static str {
        match self {
            Self::Platform => "platform.owner",
            Self::Jobs => "jobs.owner",
            Self::Health => "health.owner",
            Self::Events => "events.owner",
        }
    }

    pub(crate) const fn subsystem(self) -> SubsystemName {
        match self {
            Self::Platform => SubsystemName::Platform,
            Self::Jobs => SubsystemName::Jobs,
            Self::Health => SubsystemName::Health,
            Self::Events => SubsystemName::Events,
        }
    }
}

/// Fixed ownership information passed to a selected subsystem.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct OwnerContext {
    pub(crate) group: OwnerGroup,
    pub(crate) key: LeaseKey,
    pub(crate) fence: LeaseFence,
}

#[cfg(test)]
#[derive(Debug)]
struct HeldLease {
    group: OwnerGroup,
    guard: LeaseGuard,
}

/// Owns runtime lease bucket opening and singleton lease acquisition helpers.
#[derive(Debug)]
pub(crate) struct RuntimeOwnership;

impl RuntimeOwnership {
    /// Opens the runtime lease bucket for this process's owner identity.
    pub(crate) async fn open(
        client: async_nats::Client,
        config: &ResolvedLeasesConfig,
        owner_id: String,
    ) -> Result<LeaseManager, RuntimeError> {
        LeaseManager::open(jetstream::new(client), config, owner_id.clone())
            .await
            .map_err(|source| RuntimeError::LeaseBucketOpen {
                owner_id,
                source: Box::new(source),
            })
    }

    /// Acquires every lease in `groups`, standing by until each is free.
    ///
    /// Another runtime holding a lease and a broker that cannot answer are both
    /// waited out, one attempt per renewal interval; `standing_by` runs after
    /// each failed attempt with the reason, in an operator's words. Returns
    /// `None` once `stop` fires.
    ///
    /// A failed attempt also checks whether NATS still expires the lease
    /// bucket. When it has stopped, as after a storage write error, a lease
    /// record that outlived its lifetime is never freed, and no runtime can
    /// start this work until NATS restarts; that is logged at error, at most
    /// once a minute while it lasts, and becomes the standby reason. It stops
    /// being the reason, and recovery is logged, only once an inspection shows NATS
    /// expiring the records again; one that fails, times out or can't date
    /// the records keeps the last reason. Without a stall found, a held lease
    /// reads as held by another runtime.
    #[cfg(test)]
    pub(crate) async fn acquire_when_free(
        manager: &LeaseManager,
        groups: &[OwnerGroup],
        stop: &StopHandle,
        standing_by: impl Fn(String),
    ) -> Option<Self> {
        let mut last_failure = None;
        // The reason of the stall found last, until NATS is seen expiring
        // the records again.
        let mut stalled: Option<String> = None;
        let mut stalled_log = trellis_runtime_support::LogLimit::default();
        loop {
            if stop.is_stopped() {
                return None;
            }
            // An attempt runs to completion so a stop never strands a lease it
            // took; each broker request inside it is bounded.
            match Self::acquire(manager, groups).await {
                Ok(ownership) => {
                    if last_failure.is_some() {
                        tracing::info!("runtime owns its work again; starting it");
                    }
                    return Some(ownership);
                }
                Err(error) => {
                    // An inspection that fails or can't date the records says
                    // nothing either way: a stall found earlier stays the
                    // reason until one shows NATS expires the records again.
                    let expiry = match manager.check_expiry().await {
                        Ok(expiry) => expiry,
                        Err(inspect) => {
                            tracing::debug!(error = %inspect, "lease bucket could not be inspected");
                            ExpiryCheck::Unknown
                        }
                    };
                    if expiry == ExpiryCheck::Expiring {
                        stalled = None;
                        if stalled_log.recovered() {
                            tracing::info!("NATS expires the runtime lease records again");
                        }
                    }
                    let reason = match expiry {
                        ExpiryCheck::Stalled(found) => {
                            let reason = found.to_string();
                            if let Some(held_back) = stalled_log.admit() {
                                tracing::error!(
                                    stream = %found.stream,
                                    oldest = %found.oldest,
                                    ttl_secs = found.ttl.as_secs(),
                                    held_back,
                                    error = %error,
                                    "{reason}"
                                );
                            }
                            stalled = Some(reason.clone());
                            reason
                        }
                        ExpiryCheck::Expiring | ExpiryCheck::Unknown => match &stalled {
                            Some(reason) => reason.clone(),
                            None => {
                                let failure = error.to_string();
                                if last_failure.as_ref() != Some(&failure) {
                                    tracing::warn!(
                                        error = %error,
                                        "runtime is standing by until it can own its work"
                                    );
                                }
                                match &error {
                                    RuntimeError::OwnerHeld { key, .. } => format!(
                                        "another Trellis runtime holds the lease {} in {}; this \
                                        one takes the work over when that lease is released or \
                                        expires",
                                        key.as_str(),
                                        manager.bucket
                                    ),
                                    _ => failure,
                                }
                            }
                        },
                    };
                    last_failure = Some(error.to_string());
                    standing_by(reason);
                }
            }
            let retry =
                manager.renew + renewal_jitter(&manager.owner_id, manager.renew, manager.ttl);
            tokio::select! {
                () = stop.stopped() => return None,
                () = tokio::time::sleep(retry) => {}
            }
        }
    }

    #[cfg(test)]
    async fn acquire(manager: &LeaseManager, groups: &[OwnerGroup]) -> Result<Self, RuntimeError> {
        let owner_id = manager.owner_id.clone();
        let mut held = Vec::new();

        for &group in groups {
            let key = LeaseKey::new(group.key());
            match manager.acquire(key.clone()).await {
                Ok(guard) => {
                    record_runtime_lease_event(group, "acquire", "ok");
                    held.push(HeldLease { group, guard });
                }
                Err(source) => {
                    record_runtime_lease_event(group, "acquire", "error");
                    let primary = map_acquisition_error(group, key, &owner_id, source);
                    if let Err(cleanup) = release_held(manager, &owner_id, &mut held).await {
                        tracing::error!(error = %cleanup, "failed to clean up partially acquired runtime ownership");
                    }
                    return Err(primary);
                }
            }
        }

        let verification_started = Instant::now();
        if let Err(primary) = verify_held(manager, &owner_id, &mut held).await {
            if let Err(cleanup) = release_held(manager, &owner_id, &mut held).await {
                tracing::error!(error = %cleanup, "failed to clean up ownership after acquisition verification");
            }
            return Err(primary);
        }

        let stop = StopHandle::new();
        for lease in held {
            tokio::spawn(run_owned_lease(
                manager.clone(),
                owner_id.clone(),
                lease,
                stop.clone(),
                verification_started,
            ));
        }

        Ok(Self)
    }
}

/// Releases a held lease guard, logging a warning if JetStream lacks room.
async fn release_guard(manager: &LeaseManager, key: &str, guard: LeaseGuard) {
    if let Err(error) = manager.release(guard).await {
        if let Some(exhaustion) = crate::capacity::exhaustion_in(&error.to_string()) {
            tracing::warn!(
                key = %key,
                reason = exhaustion.describe(),
                ttl_secs = manager.ttl.as_secs(),
                "could not release a runtime owner lease for lack of room; it lapses at the \
                end of its term"
            );
        }
    }
}

/// Checks whether NATS has stopped expiring lease records while a lease is held,
/// logging a rate-limited error while stalled and recovery once expiry resumes.
async fn observe_lease_expiry(
    manager: &LeaseManager,
    key: &str,
    stalled: &mut Option<(String, Option<Instant>)>,
) {
    match manager.check_expiry().await {
        Ok(ExpiryCheck::Stalled(expiry)) => {
            let reason = expiry.to_string();
            let now = Instant::now();
            let should_log = match stalled {
                Some((_, Some(last))) => now.duration_since(*last) >= STALL_LOG_INTERVAL,
                _ => true,
            };
            if should_log {
                tracing::error!(key = %key, "{reason}");
                *stalled = Some((reason, Some(now)));
            } else if let Some((existing, _)) = stalled {
                *existing = reason;
            }
        }
        Ok(ExpiryCheck::Expiring) => {
            if stalled.take().is_some() {
                tracing::info!(key = %key, "NATS expires the runtime lease records again");
            }
        }
        Ok(ExpiryCheck::Unknown) | Err(_) => {
            if let Some((reason, last)) = stalled {
                let now = Instant::now();
                if last.is_none_or(|at| now.duration_since(at) >= STALL_LOG_INTERVAL) {
                    tracing::error!(key = %key, "{reason}");
                    *last = Some(now);
                }
            }
        }
    }
}

/// Date ownership from the request, since the broker can commit before we hear back.
async fn wait_for_lease(manager: &LeaseManager, key: &str) -> (LeaseGuard, Instant) {
    let lease_key = LeaseKey::new(key.to_owned());
    let mut stalled = None;
    let mut log = trellis_runtime_support::LogLimit::default();
    loop {
        let started = Instant::now();
        match manager.acquire(lease_key.clone()).await {
            Ok(guard) => {
                if stalled.is_some() {
                    tracing::info!(key, "NATS expires the runtime lease records again");
                }
                return (guard, started);
            }
            Err(LeaseError::Held { .. }) => observe_lease_expiry(manager, key, &mut stalled).await,
            Err(error) => {
                if let Some(suppressed) = log.admit() {
                    tracing::warn!(%error, key, suppressed, "runtime lease acquisition failed; standing by");
                }
            }
        }
        tokio::time::sleep(
            manager.renew + renewal_jitter(&manager.owner_id, manager.renew, manager.ttl),
        )
        .await;
    }
}

/// Keep renewal scoped to the work. Never wait for a broker response beyond
/// the last confirmed term, even if the JetStream request timeout is longer.
async fn maintain_lease(
    manager: &LeaseManager,
    guard: &mut LeaseGuard,
    mut confirmed: Instant,
    retry: bool,
) -> RuntimeError {
    let interval = manager.renew + renewal_jitter(&manager.owner_id, manager.renew, manager.ttl);
    loop {
        let deadline = confirmed + manager.ttl.saturating_sub(manager.renew);
        tokio::time::sleep_until(confirmed + interval).await;
        let started = Instant::now();
        loop {
            if Instant::now() >= deadline {
                return RuntimeError::Platform(format!(
                    "lease {:?} renewal deadline elapsed",
                    guard.key()
                ));
            }
            match tokio::time::timeout_at(deadline, manager.renew(guard)).await {
                Ok(Ok(_)) => {
                    // An adopted revision may come from the first, unacknowledged write.
                    confirmed = started;
                    break;
                }
                Ok(Err(LeaseError::Backend { .. })) if retry => {
                    tokio::time::sleep_until((Instant::now() + RENEWAL_RETRY_DELAY).min(deadline))
                        .await;
                }
                Ok(Err(error)) => {
                    return RuntimeError::Platform(format!(
                        "lease {:?} renewal failed: {error}",
                        guard.key()
                    ))
                }
                Err(_) => {
                    return RuntimeError::Platform(format!(
                        "lease {:?} renewal timed out",
                        guard.key()
                    ))
                }
            }
        }
    }
}

/// Stop reconciling on shutdown or loss of ownership. The revision-checked
/// release also fences completion between the last renewal and the work finishing.
pub(crate) async fn with_bootstrap_lease<T, F, Fut>(
    manager: &LeaseManager,
    key: &str,
    stop: &StopHandle,
    work: F,
) -> Result<Option<T>, RuntimeError>
where
    F: FnOnce() -> Fut,
    Fut: std::future::Future<Output = Result<T, RuntimeError>>,
{
    let (mut guard, acquired) = tokio::select! {
        biased;
        () = stop.stopped() => return Ok(None),
        acquired = wait_for_lease(manager, key) => acquired,
    };
    let outcome = tokio::select! {
        biased;
        () = stop.stopped() => Ok(None),
        error = maintain_lease(manager, &mut guard, acquired, false) => return Err(error),
        result = async { work().await } => result.map(Some),
    };
    let release = manager.release(guard).await;
    if let Ok(Some(_)) = &outcome {
        release.map_err(|error| {
            RuntimeError::Platform(format!(
                "cannot confirm bootstrap lease {key} at completion: {error}"
            ))
        })?;
    }
    outcome
}

/// Runs a single-writer background loop (such as a per-`(tenant, stream)` JetStream projector)
/// under a NATS KV lease. If another replica holds the lease, this task stands by and takes
/// over automatically when the lease is released (`SIGTERM`) or expires (`SIGKILL`).
pub(crate) async fn run_leased_singleton<F, Fut>(
    manager: LeaseManager,
    key: String,
    stop: StopHandle,
    mut run_work: F,
) where
    F: FnMut(StopHandle) -> Fut,
    Fut: std::future::Future<Output = Result<(), RuntimeError>>,
{
    loop {
        let (mut guard, acquired) = tokio::select! {
            biased;
            () = stop.stopped() => return,
            acquired = wait_for_lease(&manager, &key) => acquired,
        };
        tracing::debug!(key, owner = %manager.owner_id, "acquired singleton projector lease");
        let work_stop = StopHandle::new();
        let work_fut = run_work(work_stop.clone());
        tokio::pin!(work_fut);
        let owned = tokio::select! {
            biased;
            () = stop.stopped() => {
                work_stop.stop();
                let _ = work_fut.await;
                true
            }
            error = maintain_lease(&manager, &mut guard, acquired, true) => {
                tracing::warn!(%error, key, "lost singleton projector lease; returning to standby");
                work_stop.stop();
                let _ = work_fut.await;
                false
            }
            result = &mut work_fut => {
                work_stop.stop();
                if let Err(error) = result {
                    tracing::warn!(%error, key, "leased singleton work exited with error; releasing lease");
                }
                true
            }
        };
        if owned {
            release_guard(&manager, &key, guard).await;
        }

        if stop.is_stopped() {
            return;
        }
        tokio::select! {
            () = stop.stopped() => return,
            () = tokio::time::sleep(RENEWAL_RETRY_DELAY) => {}
        }
    }
}

#[cfg(test)]
async fn verify_held(
    manager: &LeaseManager,
    owner_id: &str,
    held: &mut [HeldLease],
) -> Result<(), RuntimeError> {
    let mut renewals = FuturesUnordered::new();
    for lease in held {
        let group = lease.group;
        let key = lease.guard.key().clone();
        let guard = &mut lease.guard;
        renewals.push(async move {
            manager
                .renew(guard)
                .await
                .map_err(|source| map_renewal_error(group, key, owner_id, source))
        });
    }

    let verify = async {
        while let Some(result) = renewals.next().await {
            result?;
        }
        Ok(())
    };
    match tokio::time::timeout(
        renewal_timeout(owner_id, manager.renew, manager.ttl),
        verify,
    )
    .await
    {
        Ok(result) => result,
        Err(_) => Err(RuntimeError::OwnerRenewalRoundTimeout {
            owner_id: owner_id.to_owned(),
        }),
    }
}

/// Renews one lease until stopped or until ownership can no longer be proven.
///
/// `confirmed` is when the last renewal the broker accepted was sent, so the
/// broker's lease lasts at least `ttl` from it. Every deadline is taken from that
/// instant rather than from when this task runs, because a task that wakes late
/// on a loaded host has not extended the lease. A renewal adopted after an
/// unknown outcome may have been written by any attempt of the round, so it
/// counts from the round's first attempt.
#[cfg(test)]
async fn run_owned_lease(
    manager: LeaseManager,
    owner_id: String,
    mut lease: HeldLease,
    stop: StopHandle,
    mut confirmed: Instant,
) -> Result<(), RuntimeError> {
    let jitter = renewal_jitter(&owner_id, manager.renew, manager.ttl);
    // Retries run every quarter second, so the first failure is logged and
    // the rest of the round only counted; giving up logs the last one.
    let mut failure_log = trellis_runtime_support::LogLimit::default();
    let renewal_result = 'rounds: loop {
        let next_renewal = confirmed + manager.renew + jitter;
        tokio::select! {
            () = stop.stopped() => break Ok(()),
            () = tokio::time::sleep_until(next_renewal) => {}
        }

        // A backend failure, such as a KV update that timed out on a loaded
        // host, leaves the lease ours until it expires, so the renewal is tried
        // again. Ownership is given up on proof that the lease is gone or
        // another owner's, or one renewal interval before the confirmed lease
        // would expire, which leaves the supervisor that long to stop the work.
        let give_up = confirmed + manager.ttl.saturating_sub(manager.renew);
        let first_attempt = Instant::now();
        loop {
            let attempt = Instant::now();
            let renew = tokio::time::timeout_at(give_up, manager.renew(&mut lease.guard));
            let outcome = tokio::select! {
                biased;
                () = stop.stopped() => break 'rounds Ok(()),
                outcome = renew => outcome,
            };
            let failure = match outcome {
                Ok(Ok(renewal)) => {
                    confirmed = match renewal {
                        Renewal::Written => attempt,
                        Renewal::Adopted => first_attempt,
                    };
                    if failure_log.recovered() {
                        tracing::info!(
                            subsystem = %lease.group.subsystem(),
                            "runtime owner lease renewed again"
                        );
                    }
                    break;
                }
                Ok(Err(source @ LeaseError::Backend { .. })) => source,
                Ok(Err(source)) => {
                    break 'rounds Err(map_renewal_error(
                        lease.group,
                        lease.guard.key().clone(),
                        &owner_id,
                        source,
                    ));
                }
                Err(_) => {
                    break 'rounds Err(RuntimeError::OwnerRenewalRoundTimeout {
                        owner_id: owner_id.clone(),
                    });
                }
            };
            let retry = Instant::now() + RENEWAL_RETRY_DELAY;
            if retry >= give_up {
                break 'rounds Err(map_renewal_error(
                    lease.group,
                    lease.guard.key().clone(),
                    &owner_id,
                    failure,
                ));
            }
            if let Some(held_back) = failure_log.admit() {
                tracing::warn!(
                    subsystem = %lease.group.subsystem(),
                    error = %failure,
                    held_back,
                    "runtime owner lease renewal failed; retrying before the lease expires"
                );
            }
            tokio::select! {
                () = stop.stopped() => break 'rounds Ok(()),
                () = tokio::time::sleep_until(retry) => {}
            }
        }
    };

    match renewal_result {
        // Report the loss at once. The release is fenced by the lease revision,
        // so finishing it in the background cannot remove a later owner's lease.
        Err(primary) => {
            tokio::spawn(async move {
                if let Err(release) = release_one(&manager, &owner_id, lease).await {
                    tracing::error!(error = %release, "runtime ownership release also failed");
                }
            });
            Err(primary)
        }
        Ok(()) => release_one(&manager, &owner_id, lease).await,
    }
}

#[cfg(test)]
async fn release_one(
    manager: &LeaseManager,
    owner_id: &str,
    lease: HeldLease,
) -> Result<(), RuntimeError> {
    let group = lease.group;
    let key = lease.guard.key().clone();
    let release = tokio::time::timeout(
        OWNERSHIP_SHUTDOWN_TIMEOUT.saturating_sub(Duration::from_millis(500)),
        manager.release(lease.guard),
    )
    .await
    .unwrap_or_else(|_| {
        Err(LeaseError::Backend {
            key: Some(key.clone()),
            operation: "release",
            message: crate::leases::LEASE_BUCKET_SILENT.to_owned(),
        })
    });
    record_runtime_lease_event(
        group,
        "release",
        if release.is_ok() { "ok" } else { "error" },
    );
    // Releasing writes to the lease bucket, which JetStream refuses when it
    // has no room. The lease then lapses at the end of its term instead, so
    // the next owner waits at most that long; nothing else is lost.
    if let Err(error) = &release {
        if let Some(exhaustion) = crate::capacity::exhaustion_in(&error.to_string()) {
            tracing::warn!(
                subsystem = %group.subsystem(),
                key = ?key,
                reason = exhaustion.describe(),
                ttl_secs = manager.ttl.as_secs(),
                "could not release a runtime owner lease for lack of room; it lapses at the \
                end of its term"
            );
            return Ok(());
        }
    }
    release.map_err(|source| RuntimeError::OwnerRelease {
        subsystem: group.subsystem(),
        key,
        owner_id: owner_id.to_owned(),
        source: Box::new(source),
    })
}

/// Records one completed singleton lease action with its bounded outcome.
#[cfg(test)]
fn record_runtime_lease_event(group: OwnerGroup, action: &'static str, outcome: &'static str) {
    let component = match group {
        OwnerGroup::Platform => "platform",
        OwnerGroup::Jobs => "jobs",
        OwnerGroup::Health => "health",
        OwnerGroup::Events => "events",
    };
    trellis_rs::telemetry::instruments::add_counter(
        trellis_rs::telemetry::instruments::CounterFamily::RuntimeLeaseEvents,
        1,
        &[
            trellis_rs::telemetry::KeyValue::new("trellis.component", component),
            trellis_rs::telemetry::KeyValue::new("trellis.action", action),
            trellis_rs::telemetry::KeyValue::new("trellis.outcome", outcome),
        ],
    );
}

#[cfg(test)]
async fn release_held(
    manager: &LeaseManager,
    owner_id: &str,
    held: &mut Vec<HeldLease>,
) -> Result<(), RuntimeError> {
    let mut first_error = None;
    while let Some(lease) = held.pop() {
        if let Err(error) = release_one(manager, owner_id, lease).await {
            record_error(&mut first_error, error);
        }
    }
    first_error.map_or(Ok(()), Err)
}

#[cfg(test)]
fn record_error(first_error: &mut Option<RuntimeError>, error: RuntimeError) {
    if first_error.is_some() {
        tracing::error!(error = %error, "additional runtime ownership failure");
    } else {
        *first_error = Some(error);
    }
}

#[cfg(test)]
fn map_acquisition_error(
    group: OwnerGroup,
    key: LeaseKey,
    owner_id: &str,
    source: LeaseError,
) -> RuntimeError {
    if matches!(source, LeaseError::Held { .. }) {
        RuntimeError::OwnerHeld {
            subsystem: group.subsystem(),
            key,
            owner_id: owner_id.to_owned(),
            source: Box::new(source),
        }
    } else {
        RuntimeError::OwnerAcquire {
            subsystem: group.subsystem(),
            key,
            owner_id: owner_id.to_owned(),
            source: Box::new(source),
        }
    }
}

#[cfg(test)]
fn map_renewal_error(
    group: OwnerGroup,
    key: LeaseKey,
    owner_id: &str,
    source: LeaseError,
) -> RuntimeError {
    RuntimeError::OwnerRenewal {
        subsystem: group.subsystem(),
        key,
        owner_id: owner_id.to_owned(),
        source: Box::new(source),
    }
}

#[cfg(test)]
fn renewal_timeout(owner_id: &str, renew: Duration, ttl: Duration) -> Duration {
    ttl.saturating_sub(renew + renewal_jitter(owner_id, renew, ttl))
}

fn renewal_jitter(owner_id: &str, renew: Duration, ttl: Duration) -> Duration {
    let margin = ttl
        .saturating_sub(renew)
        .saturating_sub(Duration::from_millis(1));
    let bound = (renew / 5).min(margin).as_millis() as u64;
    if bound == 0 {
        return Duration::ZERO;
    }
    let mut hasher = DefaultHasher::new();
    owner_id.hash(&mut hasher);
    Duration::from_millis(hasher.finish() % (bound + 1))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Relays NATS traffic and can hold the broker's replies back, so a
    /// request reaches the broker while its answer does not reach the client.
    async fn relay(broker: u16) -> (u16, tokio::sync::watch::Sender<bool>) {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let (held, _) = tokio::sync::watch::channel(false);
        let holding = held.clone();
        tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                let server = tokio::net::TcpStream::connect(("127.0.0.1", broker))
                    .await
                    .unwrap();
                let (mut client_read, mut client_write) = client.into_split();
                let (mut server_read, mut server_write) = server.into_split();
                tokio::spawn(async move {
                    let _ = tokio::io::copy(&mut client_read, &mut server_write).await;
                });
                let mut held = holding.subscribe();
                tokio::spawn(async move {
                    let mut buffer = vec![0; 64 * 1024];
                    loop {
                        let read = match server_read.read(&mut buffer).await {
                            Ok(0) | Err(_) => return,
                            Ok(read) => read,
                        };
                        // Bytes that arrive while replies are held wait here.
                        if held.wait_for(|held| !*held).await.is_err()
                            || client_write.write_all(&buffer[..read]).await.is_err()
                        {
                            return;
                        }
                    }
                });
            }
        });
        (port, held)
    }

    /// Starts a real JetStream broker and a lease manager whose KV requests
    /// give up quickly, as they do on a loaded host. The manager reaches the
    /// broker through [`relay`]; the returned client connects directly.
    async fn broker_and_manager(
        directory: &std::path::Path,
    ) -> (
        tokio::process::Child,
        LeaseManager,
        ResolvedLeasesConfig,
        tokio::sync::watch::Sender<bool>,
        async_nats::Client,
    ) {
        broker_storing_at_most(directory, None).await
    }

    /// [`broker_and_manager`] with JetStream's file storage limited to
    /// `max_file_store` bytes when given.
    async fn broker_storing_at_most(
        directory: &std::path::Path,
        max_file_store: Option<u64>,
    ) -> (
        tokio::process::Child,
        LeaseManager,
        ResolvedLeasesConfig,
        tokio::sync::watch::Sender<bool>,
        async_nats::Client,
    ) {
        use tokio::io::AsyncBufReadExt as _;
        let reservation = trellis_local_nats::ReservedPort::reserve().unwrap();
        let port = reservation.port();
        let store = directory.join("store");
        let config = directory.join("nats.conf");
        std::fs::write(
            &config,
            format!(
                "jetstream {{\n  store_dir: {:?}\n{}}}\n",
                store.display().to_string(),
                max_file_store
                    .map(|bytes| format!("  max_file_store: {bytes}\n"))
                    .unwrap_or_default()
            ),
        )
        .unwrap();
        let mut server = tokio::process::Command::new(
            std::env::var_os("TRELLIS_NATS_SERVER_BIN").unwrap_or_else(|| "nats-server".into()),
        )
        .args(["-a", "127.0.0.1", "-p", &port.to_string(), "-c"])
        .arg(&config)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
        let mut logs = tokio::io::BufReader::new(server.stderr.take().unwrap()).lines();
        tokio::time::timeout(Duration::from_secs(5), async {
            while let Some(line) = logs.next_line().await.unwrap() {
                if line.contains("Server is ready") {
                    return;
                }
            }
            panic!("NATS exited before readiness");
        })
        .await
        .unwrap();
        // NATS exits on a write to a closed stderr, so its later log lines,
        // such as a refused write, are read and dropped.
        tokio::spawn(async move { while let Ok(Some(_)) = logs.next_line().await {} });
        drop(reservation);
        let (relayed, replies) = relay(port).await;
        let nats = async_nats::connect(format!("nats://127.0.0.1:{relayed}"))
            .await
            .unwrap();
        let direct = async_nats::connect(format!("nats://127.0.0.1:{port}"))
            .await
            .unwrap();
        let mut jetstream = jetstream::new(nats);
        jetstream.set_timeout(Duration::from_millis(300));
        let config = ResolvedLeasesConfig {
            bucket: "trellis_leases".into(),
            replicas: 1,
            ttl_ms: 6_000,
            renew_ms: 1_000,
        };
        let manager = LeaseManager::open(jetstream, &config, "owner-a")
            .await
            .unwrap();
        (server, manager, config, replies, direct)
    }

    #[tokio::test]
    async fn singleton_reacquires_after_replacement_and_processes_more_input() {
        let directory = tempfile::tempdir().unwrap();
        let (_server, manager, config, _replies, direct) =
            broker_and_manager(directory.path()).await;
        let kv = jetstream::new(direct.clone())
            .get_key_value(&config.bucket)
            .await
            .unwrap();
        let key = "projector.jobs.default";
        let stop = StopHandle::new();
        let (events, mut observed) = tokio::sync::mpsc::unbounded_channel();
        let client = direct.clone();
        let task = tokio::spawn(run_leased_singleton(
            manager,
            key.into(),
            stop.clone(),
            move |lease| {
                let client = client.clone();
                let events = events.clone();
                async move {
                    let mut messages = client.subscribe("updates").await.unwrap();
                    client.flush().await.unwrap();
                    events.send("ready".to_owned()).unwrap();
                    loop {
                        tokio::select! {
                            () = lease.stopped() => break,
                            Some(message) = messages.next() => {
                                let data = String::from_utf8(message.payload.to_vec()).unwrap();
                                events.send(data).unwrap();
                            }
                        }
                    }
                    events.send("stopped".to_owned()).unwrap();
                    Ok(())
                }
            },
        ));
        tokio::time::timeout(Duration::from_secs(10), async {
            assert_eq!(observed.recv().await.unwrap(), "ready");
            kv.put(key, "replacement".into()).await.unwrap();
            assert_eq!(observed.recv().await.unwrap(), "stopped");
            kv.delete(key).await.unwrap();
            assert_eq!(observed.recv().await.unwrap(), "ready");
            direct.publish("updates", "next".into()).await.unwrap();
            assert_eq!(observed.recv().await.unwrap(), "next");
            stop.stop();
            task.await.unwrap();
        })
        .await
        .expect("standby did not resume");
    }

    #[tokio::test]
    async fn bootstrap_cancels_on_loss_and_checks_ownership_at_completion() {
        let directory = tempfile::tempdir().unwrap();
        let (_server, manager, config, _replies, direct) =
            broker_and_manager(directory.path()).await;
        let kv = jetstream::new(direct)
            .get_key_value(&config.bucket)
            .await
            .unwrap();
        let key = "bootstrap.broker_reconcile";
        let stop = StopHandle::new();
        for blocked in [true, false] {
            let work = with_bootstrap_lease(&manager, key, &stop, || async {
                kv.put(key, "replacement".into()).await.unwrap();
                if blocked {
                    std::future::pending::<()>().await;
                }
                Ok(())
            });
            tokio::time::timeout(Duration::from_secs(4), work)
                .await
                .expect("work continued after losing its lease")
                .expect_err("old owner reported success");
            assert_eq!(kv.get(key).await.unwrap().unwrap().as_ref(), b"replacement");
            kv.delete(key).await.unwrap();
        }
    }

    fn signal_broker(server: &tokio::process::Child, signal: &str) {
        let pid = server.id().unwrap().to_string();
        assert!(std::process::Command::new("kill")
            .args([signal, &pid])
            .status()
            .unwrap()
            .success());
        #[cfg(target_os = "linux")]
        if signal == "-STOP" {
            let stat_path = format!("/proc/{pid}/stat");
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
            loop {
                if let Ok(stat) = std::fs::read_to_string(&stat_path) {
                    if let Some(pos) = stat.rfind(')') {
                        if matches!(
                            stat[pos + 1..].trim_start().as_bytes().first(),
                            Some(b'T' | b't')
                        ) {
                            break;
                        }
                    }
                }
                assert!(
                    std::time::Instant::now() < deadline,
                    "timed out waiting for broker process {pid} to enter stopped state"
                );
                std::thread::sleep(std::time::Duration::from_millis(5));
            }
        }
    }

    /// A broker that stalls longer than one KV request timeout, but less than
    /// the lease's lifetime, must not cost the runtime its ownership.
    #[tokio::test]
    async fn a_renewal_that_times_out_is_retried_before_the_lease_expires() {
        let directory = tempfile::tempdir().unwrap();
        let (server, manager, _, _replies, _direct) = broker_and_manager(directory.path()).await;
        let confirmed = Instant::now();
        let guard = manager
            .acquire(LeaseKey::new("health.owner"))
            .await
            .unwrap();
        let stop = StopHandle::new();
        let mut task = tokio::spawn(run_owned_lease(
            manager.clone(),
            "owner-a".into(),
            HeldLease {
                group: OwnerGroup::Health,
                guard,
            },
            stop.clone(),
            confirmed,
        ));

        // Freeze the broker across the first renewal.
        tokio::time::sleep(Duration::from_millis(300)).await;
        signal_broker(&server, "-STOP");
        tokio::time::sleep(Duration::from_secs(2)).await;
        signal_broker(&server, "-CONT");

        // Ownership survives the stall and keeps renewing afterwards.
        let outcome = tokio::time::timeout(Duration::from_secs(4), &mut task).await;
        assert!(
            outcome.is_err(),
            "ownership ended during a short broker stall: {outcome:?}"
        );
        stop.stop();
        task.await.unwrap().unwrap();
    }

    /// A renewal task that wakes late has not extended the lease. If the broker
    /// then cannot answer, ownership must still end before the lease the broker
    /// last confirmed expires, or another runtime could take the work while
    /// this one still runs it.
    #[tokio::test]
    async fn a_late_renewal_wake_still_gives_ownership_up_before_the_lease_expires() {
        let directory = tempfile::tempdir().unwrap();
        let (server, manager, config, _replies, _direct) =
            broker_and_manager(directory.path()).await;
        let ttl = Duration::from_millis(config.ttl_ms);
        let confirmed = Instant::now();
        let guard = manager
            .acquire(LeaseKey::new("health.owner"))
            .await
            .unwrap();
        let mut task = tokio::spawn(run_owned_lease(
            manager.clone(),
            "owner-a".into(),
            HeldLease {
                group: OwnerGroup::Health,
                guard,
            },
            StopHandle::new(),
            confirmed,
        ));
        signal_broker(&server, "-STOP");
        // Hold this test's only executor thread past the first renewal, so the
        // renewal task wakes about two seconds late.
        std::thread::sleep(Duration::from_secs(3));

        let outcome = tokio::time::timeout(ttl, &mut task).await;
        let given_up = confirmed.elapsed();
        signal_broker(&server, "-CONT");
        let result = outcome
            .expect("ownership outlived the confirmed lease")
            .unwrap();
        assert!(
            result.is_err(),
            "renewal succeeded against a stopped broker"
        );
        assert!(
            given_up < ttl,
            "ownership ended {given_up:?} after the last confirmed renewal, past the {ttl:?} lease"
        );
    }

    /// A renewal whose write reached the broker but whose answer was lost is
    /// later adopted from the lease entry. The lease runs from that earlier
    /// write, not from the adopting attempt, so if the broker then stops
    /// answering, ownership must end before the lease the broker actually holds
    /// expires.
    #[tokio::test]
    async fn an_adopted_renewal_counts_from_the_write_that_made_it() {
        use futures_util::StreamExt as _;
        let directory = tempfile::tempdir().unwrap();
        let (server, manager, config, replies, direct) = broker_and_manager(directory.path()).await;
        let ttl = Duration::from_millis(config.ttl_ms);
        // Every write the broker accepts, with the broker's own timestamp.
        let mut watch = jetstream::new(direct)
            .get_key_value(config.bucket.clone())
            .await
            .unwrap()
            .watch("health.owner")
            .await
            .unwrap();
        let writes = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let recording = writes.clone();
        let watcher = tokio::spawn(async move {
            while let Some(entry) = watch.next().await {
                let entry = entry.unwrap();
                if entry.operation == jetstream::kv::Operation::Put {
                    recording.lock().unwrap().push(entry.created);
                }
            }
        });
        let started = Instant::now();
        let wall_started = time::OffsetDateTime::now_utc();
        let guard = manager
            .acquire(LeaseKey::new("health.owner"))
            .await
            .unwrap();
        let task = tokio::spawn(run_owned_lease(
            manager.clone(),
            "owner-a".into(),
            HeldLease {
                group: OwnerGroup::Health,
                guard,
            },
            StopHandle::new(),
            started,
        ));

        // The first renewal is written, but its answer, and every answer to
        // the retries after it, is held back.
        tokio::time::sleep(Duration::from_millis(300)).await;
        replies.send_replace(true);
        tokio::time::sleep_until(started + Duration::from_millis(3_500)).await;
        // Answers flow again, so a retry finds and adopts the earlier write;
        // then the broker stops answering at all.
        replies.send_replace(false);
        tokio::time::sleep(Duration::from_millis(700)).await;
        signal_broker(&server, "-STOP");

        let result = tokio::time::timeout(ttl * 2, task)
            .await
            .expect("ownership outlived its lease")
            .unwrap();
        let given_up = time::OffsetDateTime::now_utc();
        signal_broker(&server, "-CONT");
        assert!(
            result.is_err(),
            "renewal succeeded against a stopped broker"
        );
        // The watch has delivered every write the broker made.
        tokio::time::sleep(Duration::from_millis(500)).await;
        watcher.abort();
        let writes = writes.lock().unwrap().clone();
        let held =
            wall_started + Duration::from_millis(300)..wall_started + Duration::from_millis(3_500);
        assert!(
            writes.iter().any(|written| held.contains(written)),
            "no renewal was written while its answer was held back: {writes:?}"
        );
        // A renewal queued in the stopped broker is written when it resumes,
        // after ownership ended; only earlier writes held the lease.
        let expires = *writes
            .iter()
            .filter(|written| **written < given_up)
            .max()
            .unwrap()
            + ttl;
        assert!(
            given_up < expires,
            "ownership ended at {given_up}, after the broker's lease expired at {expires}"
        );
    }

    /// A renewal JetStream refuses for lack of storage, and one it does not
    /// answer at all, as a stream with a critical write error after a full
    /// disk does not, each tell the operator what NATS did: before, both
    /// read only "ambiguous update (timed out)" or a bare API error.
    #[tokio::test]
    async fn a_failed_renewal_says_whether_nats_refused_or_stopped_answering() {
        let directory = tempfile::tempdir().unwrap();
        let (server, manager, _, _replies, direct) =
            broker_storing_at_most(directory.path(), Some(4 << 20)).await;
        let mut guard = manager
            .acquire(LeaseKey::new("health.owner"))
            .await
            .unwrap();

        // Another stream takes the rest of the server's storage.
        let jetstream = jetstream::new(direct);
        jetstream
            .create_stream(jetstream::stream::Config {
                name: "FILLER".into(),
                subjects: vec!["filler".into()],
                ..Default::default()
            })
            .await
            .unwrap();
        let block = bytes::Bytes::from(vec![0; 512 << 10]);
        let mut refused = false;
        for _ in 0..16 {
            match jetstream
                .publish("filler", block.clone())
                .await
                .unwrap()
                .await
            {
                Ok(_) => {}
                Err(_) => {
                    refused = true;
                    break;
                }
            }
        }
        assert!(refused, "JetStream stored past its file store limit");

        let refusal = manager.renew(&mut guard).await.unwrap_err();
        let LeaseError::Backend { message, .. } = &refusal else {
            panic!("{refusal:?}");
        };
        assert!(
            message.starts_with("NATS refused to store the lease: insufficient resources")
                && message.contains("error code 10023"),
            "{message}"
        );

        // A broker that answers nothing.
        signal_broker(&server, "-STOP");
        let silence = manager.renew(&mut guard).await.unwrap_err();
        signal_broker(&server, "-CONT");
        let LeaseError::Backend { message, .. } = &silence else {
            panic!("{silence:?}");
        };
        assert!(
            message.starts_with(crate::leases::LEASE_BUCKET_SILENT),
            "{message}"
        );
    }

    /// A runtime standing by while NATS has stopped expiring the lease record
    /// that holds its work. Before the record has outlived its lifetime, the
    /// lease reads as held by another runtime. Once it has, the stall is the
    /// reason. While the broker then answers nothing, each inspection times
    /// out, which says nothing about expiry: the stall stays the reason and no
    /// recovery is logged. Only once the broker answers and shows the records
    /// expiring is recovery logged and the reason the ordinary one again.
    /// Before, a timed-out inspection counted as no stall, logging a recovery
    /// nobody saw and dropping the reason that told the operator what to do.
    #[tokio::test]
    async fn a_stall_stays_the_reason_until_nats_is_seen_expiring_again() {
        const STALLED: &str = "NATS has stopped expiring the runtime lease records";
        const HELD: &str = "another Trellis runtime holds the lease platform.owner";
        const RECOVERED: &str = "NATS expires the runtime lease records again";

        #[derive(Clone, Default)]
        struct Logged(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);
        impl std::io::Write for Logged {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(bytes);
                Ok(bytes.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let logged = Logged::default();
        let writer = logged.clone();
        let _logging = tracing::subscriber::set_default(
            tracing_subscriber::fmt()
                .with_ansi(false)
                .with_writer(move || writer.clone())
                .finish(),
        );
        let recoveries = || {
            String::from_utf8_lossy(&logged.0.lock().unwrap())
                .matches(RECOVERED)
                .count()
        };

        let directory = tempfile::tempdir().unwrap();
        let (server, manager, config, _replies, direct) =
            broker_and_manager(directory.path()).await;
        // A record that never expires stands in for one NATS stopped
        // expiring, as it does after a storage write error.
        let jetstream = jetstream::new(direct);
        let stream = format!("KV_{}", config.bucket);
        let mut settings = jetstream
            .get_stream(&stream)
            .await
            .unwrap()
            .info()
            .await
            .unwrap()
            .config
            .clone();
        settings.allow_message_ttl = true;
        jetstream.update_stream(settings).await.unwrap();
        let mut headers = async_nats::HeaderMap::new();
        headers.insert("Nats-TTL", "never");
        jetstream
            .publish_with_headers(
                format!("$KV.{}.platform.owner", config.bucket),
                headers,
                "a stopped runtime".into(),
            )
            .await
            .unwrap()
            .await
            .unwrap();

        let (reasons, mut told) = tokio::sync::mpsc::unbounded_channel();
        let stop = StopHandle::new();
        let standing_by = RuntimeOwnership::acquire_when_free(
            &manager,
            &[OwnerGroup::Platform],
            &stop,
            move |reason| {
                let _ = reasons.send(reason);
            },
        );
        async fn next(told: &mut tokio::sync::mpsc::UnboundedReceiver<String>) -> String {
            tokio::time::timeout(Duration::from_secs(10), told.recv())
                .await
                .expect("the runtime gave a standby reason")
                .unwrap()
        }
        let observe = async {
            let first = next(&mut told).await;
            assert!(first.starts_with(HELD), "{first}");
            loop {
                let reason = next(&mut told).await;
                if reason.contains(STALLED) {
                    break;
                }
                assert!(reason.starts_with(HELD), "{reason}");
            }

            // Every inspection while the broker is stopped times out.
            signal_broker(&server, "-STOP");
            for _ in 0..3 {
                let reason = next(&mut told).await;
                assert!(reason.contains(STALLED), "{reason}");
            }
            assert_eq!(recoveries(), 0);
            signal_broker(&server, "-CONT");

            // The record goes, as when NATS restarts, and another runtime
            // holds the lease with a record that expires.
            let leases = jetstream.get_key_value(&config.bucket).await.unwrap();
            leases.purge("platform.owner").await.unwrap();
            leases
                .create("platform.owner", "owner-b".into())
                .await
                .unwrap();
            loop {
                let reason = next(&mut told).await;
                if reason.starts_with(HELD) {
                    break;
                }
                assert!(reason.contains(STALLED), "{reason}");
            }
            assert_eq!(recoveries(), 1);
            stop.stop();
        };
        let (ownership, ()) = tokio::join!(standing_by, observe);
        assert!(ownership.is_none());
    }

    #[test]
    fn owner_held_and_lease_loss_map_to_typed_errors() {
        let key = LeaseKey::new("jobs.owner");
        let held = map_acquisition_error(
            OwnerGroup::Jobs,
            key.clone(),
            "owner-1",
            LeaseError::Held { key: key.clone() },
        );
        assert!(matches!(held, RuntimeError::OwnerHeld { .. }));

        let lost = map_renewal_error(
            OwnerGroup::Jobs,
            key.clone(),
            "owner-1",
            LeaseError::Stale { key },
        );
        assert!(matches!(lost, RuntimeError::OwnerRenewal { .. }));
    }

    #[test]
    fn renewal_schedule_stays_inside_lease_ttl() {
        let renew = Duration::from_secs(5);
        let ttl = Duration::from_secs(15);
        let jitter = renewal_jitter("owner-1", renew, ttl);
        assert!(renew + jitter < ttl);
        assert_eq!(renew + jitter + renewal_timeout("owner-1", renew, ttl), ttl);
    }
}
