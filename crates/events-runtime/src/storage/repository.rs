//! Backend-neutral async repository seam for the events projection store.
//!
//! SQLite ([`EventsStore`]) is the sole implementation in this release;
//! future PostgreSQL backends implement this trait without changing callers.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use serde_json::Value;

use crate::telemetry::DlqTelemetrySnapshot;

use super::{EventsFilter, EventsStore, EventsStoreError, ProjectedEvent};

/// Boxed future alias for async repository methods.
pub type RepoFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T, EventsStoreError>> + Send + 'a>>;

/// Async persistence contract for projected events, dead letters, diagnostics, and retention.
pub trait EventsRepository: Send + Sync {
    /// Return the stable projection identity for this store.
    fn projection_id(&self) -> RepoFuture<'_, String>;

    /// Insert one projected event.
    fn insert_event<'a>(&'a self, event: &'a ProjectedEvent) -> RepoFuture<'a, ()>;

    /// Query projected events matching `filter`.
    fn query_events<'a>(&'a self, filter: &'a EventsFilter) -> RepoFuture<'a, (Vec<Value>, u64)>;

    /// Inspect one projected event by ID or stream sequence.
    fn inspect_event<'a>(
        &'a self,
        event_id: Option<&'a str>,
        stream_sequence: Option<u64>,
    ) -> RepoFuture<'a, Option<Value>>;

    /// Compute event metrics for an optional `(since_ns, until_ns, bucket_ns)` window.
    fn metrics<'a>(
        &'a self,
        window: Option<(i64, i64, i64)>,
        resource_id: Option<&'a str>,
    ) -> RepoFuture<'a, Value>;

    /// Return current dead-letter counts keyed by resource ID.
    fn dead_letters_by_resource(&self) -> RepoFuture<'_, HashMap<String, u64>>;

    /// Query projected dead letters.
    fn query_dead_letters<'a>(
        &'a self,
        resource_id: Option<&'a str>,
        states: &'a [String],
        cursor: Option<&'a str>,
        limit: u64,
    ) -> RepoFuture<'a, Value>;

    /// Inspect one dead-letter record by ID.
    fn inspect_dead_letter<'a>(&'a self, id: &'a str) -> RepoFuture<'a, Option<Value>>;

    /// Return current storage diagnostics.
    fn diagnostics(&self) -> RepoFuture<'_, Value>;

    /// Capture a point-in-time telemetry snapshot.
    fn telemetry_snapshot(&self) -> RepoFuture<'_, DlqTelemetrySnapshot>;
}

impl EventsRepository for EventsStore {
    fn projection_id(&self) -> RepoFuture<'_, String> {
        let store = self.clone();
        Box::pin(async move {
            tokio::task::spawn_blocking(move || EventsStore::projection_id(&store))
                .await
                .map_err(|_| EventsStoreError::Poisoned)?
        })
    }

    fn insert_event<'a>(&'a self, event: &'a ProjectedEvent) -> RepoFuture<'a, ()> {
        let store = self.clone();
        let event = event.clone();
        Box::pin(async move {
            tokio::task::spawn_blocking(move || EventsStore::insert_event(&store, &event))
                .await
                .map_err(|_| EventsStoreError::Poisoned)?
        })
    }

    fn query_events<'a>(&'a self, filter: &'a EventsFilter) -> RepoFuture<'a, (Vec<Value>, u64)> {
        let store = self.clone();
        let filter = filter.clone();
        Box::pin(async move {
            tokio::task::spawn_blocking(move || EventsStore::query_events(&store, &filter))
                .await
                .map_err(|_| EventsStoreError::Poisoned)?
        })
    }

    fn inspect_event<'a>(
        &'a self,
        event_id: Option<&'a str>,
        stream_sequence: Option<u64>,
    ) -> RepoFuture<'a, Option<Value>> {
        let store = self.clone();
        let event_id = event_id.map(str::to_owned);
        Box::pin(async move {
            tokio::task::spawn_blocking(move || {
                EventsStore::inspect_event(&store, event_id.as_deref(), stream_sequence)
            })
            .await
            .map_err(|_| EventsStoreError::Poisoned)?
        })
    }

    fn metrics<'a>(
        &'a self,
        window: Option<(i64, i64, i64)>,
        resource_id: Option<&'a str>,
    ) -> RepoFuture<'a, Value> {
        let store = self.clone();
        let resource_id = resource_id.map(str::to_owned);
        Box::pin(async move {
            tokio::task::spawn_blocking(move || {
                EventsStore::metrics(&store, window, resource_id.as_deref())
            })
            .await
            .map_err(|_| EventsStoreError::Poisoned)?
        })
    }

    fn dead_letters_by_resource(&self) -> RepoFuture<'_, HashMap<String, u64>> {
        let store = self.clone();
        Box::pin(async move {
            tokio::task::spawn_blocking(move || EventsStore::dead_letters_by_resource(&store))
                .await
                .map_err(|_| EventsStoreError::Poisoned)?
        })
    }

    fn query_dead_letters<'a>(
        &'a self,
        resource_id: Option<&'a str>,
        states: &'a [String],
        cursor: Option<&'a str>,
        limit: u64,
    ) -> RepoFuture<'a, Value> {
        let store = self.clone();
        let resource_id = resource_id.map(str::to_owned);
        let states = states.to_vec();
        let cursor = cursor.map(str::to_owned);
        Box::pin(async move {
            tokio::task::spawn_blocking(move || {
                EventsStore::query_dead_letters(
                    &store,
                    resource_id.as_deref(),
                    &states,
                    cursor.as_deref(),
                    limit,
                )
            })
            .await
            .map_err(|_| EventsStoreError::Poisoned)?
        })
    }

    fn inspect_dead_letter<'a>(&'a self, id: &'a str) -> RepoFuture<'a, Option<Value>> {
        let store = self.clone();
        let id = id.to_owned();
        Box::pin(async move {
            tokio::task::spawn_blocking(move || EventsStore::inspect_dead_letter(&store, &id))
                .await
                .map_err(|_| EventsStoreError::Poisoned)?
        })
    }

    fn diagnostics(&self) -> RepoFuture<'_, Value> {
        let store = self.clone();
        Box::pin(async move {
            tokio::task::spawn_blocking(move || EventsStore::diagnostics(&store))
                .await
                .map_err(|_| EventsStoreError::Poisoned)?
        })
    }

    fn telemetry_snapshot(&self) -> RepoFuture<'_, DlqTelemetrySnapshot> {
        let store = self.clone();
        Box::pin(async move {
            tokio::task::spawn_blocking(move || EventsStore::telemetry_snapshot(&store))
                .await
                .map_err(|_| EventsStoreError::Poisoned)?
        })
    }
}

impl EventsRepository for Arc<EventsStore> {
    fn projection_id(&self) -> RepoFuture<'_, String> {
        EventsRepository::projection_id(self.as_ref())
    }

    fn insert_event<'a>(&'a self, event: &'a ProjectedEvent) -> RepoFuture<'a, ()> {
        EventsRepository::insert_event(self.as_ref(), event)
    }

    fn query_events<'a>(&'a self, filter: &'a EventsFilter) -> RepoFuture<'a, (Vec<Value>, u64)> {
        EventsRepository::query_events(self.as_ref(), filter)
    }

    fn inspect_event<'a>(
        &'a self,
        event_id: Option<&'a str>,
        stream_sequence: Option<u64>,
    ) -> RepoFuture<'a, Option<Value>> {
        EventsRepository::inspect_event(self.as_ref(), event_id, stream_sequence)
    }

    fn metrics<'a>(
        &'a self,
        window: Option<(i64, i64, i64)>,
        resource_id: Option<&'a str>,
    ) -> RepoFuture<'a, Value> {
        EventsRepository::metrics(self.as_ref(), window, resource_id)
    }

    fn dead_letters_by_resource(&self) -> RepoFuture<'_, HashMap<String, u64>> {
        EventsRepository::dead_letters_by_resource(self.as_ref())
    }

    fn query_dead_letters<'a>(
        &'a self,
        resource_id: Option<&'a str>,
        states: &'a [String],
        cursor: Option<&'a str>,
        limit: u64,
    ) -> RepoFuture<'a, Value> {
        EventsRepository::query_dead_letters(self.as_ref(), resource_id, states, cursor, limit)
    }

    fn inspect_dead_letter<'a>(&'a self, id: &'a str) -> RepoFuture<'a, Option<Value>> {
        EventsRepository::inspect_dead_letter(self.as_ref(), id)
    }

    fn diagnostics(&self) -> RepoFuture<'_, Value> {
        EventsRepository::diagnostics(self.as_ref())
    }

    fn telemetry_snapshot(&self) -> RepoFuture<'_, DlqTelemetrySnapshot> {
        EventsRepository::telemetry_snapshot(self.as_ref())
    }
}
