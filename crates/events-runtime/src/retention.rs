//! Policy retention for recorded events and settled dead letters.

use std::time::Duration;

use time::OffsetDateTime;
use trellis_rs::service::ServerError;

use crate::dead_letters::DeadLetterJournal;
use crate::storage::EventsStore;

/// Rows removed per PostgreSQL transaction, so a large backlog never holds a
/// long-running delete transaction.
pub const RETENTION_BATCH: u64 = 1_000;

/// What one retention pass removed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RetentionPass {
    /// Recorded events removed.
    pub events: u64,
    /// Resolved or dismissed dead letters removed with their journal records.
    pub dead_letters: u64,
}

/// Remove recorded events older than `history` and resolved or dismissed
/// dead letters unchanged for `dead_letters`, in bounded batches.
///
/// Each event batch is one transaction. Each dead letter's journal records are
/// purged before its projection rows are dropped, so an interrupted pass
/// leaves the entry for the next one, and an entry a replay request reopened
/// meanwhile is kept without the original and earlier records the purge
/// removed, as a projection rebuilt from the journal would hold it.
///
/// # Errors
///
/// Returns the first PostgreSQL or JetStream failure; work already committed stays.
pub async fn apply_retention(
    store: &EventsStore,
    journal: &DeadLetterJournal,
    history: Duration,
    dead_letters: Duration,
) -> Result<RetentionPass, ServerError> {
    let now = OffsetDateTime::now_utc();
    let mut pass = RetentionPass::default();
    let history_cutoff = now - history;
    loop {
        let removed = store
            .prune_history(history_cutoff, RETENTION_BATCH)
            .await
            .map_err(ServerError::from)?;
        pass.events += removed;
        if removed < RETENTION_BATCH {
            break;
        }
    }
    // Drain any legacy health heartbeat rows projected into trellis_events.events
    // before heartbeats were excluded from the Events projection.
    for _ in 0..20 {
        let removed = store
            .prune_subject_events(crate::projector::HEALTH_HEARTBEAT_SUBJECT, RETENTION_BATCH)
            .await
            .map_err(ServerError::from)?;
        pass.events += removed;
        if removed < RETENTION_BATCH {
            break;
        }
    }
    let dead_letter_cutoff = now - dead_letters;
    loop {
        let settled = store
            .settled_dead_letters_before(dead_letter_cutoff, RETENTION_BATCH)
            .await
            .map_err(ServerError::from)?;
        let mut removed = 0;
        for (id, journal_sequence) in &settled {
            if !journal
                .purge_through(id, *journal_sequence)
                .await
                .map_err(|error| ServerError::Internal(error.to_string()))?
            {
                // A replay accepted since the selection survives the purge
                // without its original; the dispatcher settles it back to
                // dead as unreplayable. The row drops what the purge removed.
                store
                    .forget_purged_dead_letter_records(id, *journal_sequence)
                    .await
                    .map_err(ServerError::from)?;
                continue;
            }
            if store
                .remove_settled_dead_letter(id, *journal_sequence)
                .await
                .map_err(ServerError::from)?
            {
                removed += 1;
            }
        }
        pass.dead_letters += removed;
        if (settled.len() as u64) < RETENTION_BATCH || removed == 0 {
            break;
        }
    }
    Ok(pass)
}
