//! Backend-neutral async repository seam for the jobs projection store.
//!
//! SQLite ([`SqliteJobsStore`]) is the sole implementation in this release;
//! future PostgreSQL backends implement this trait without changing callers.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use time::OffsetDateTime;
use trellis_rs::jobs::types::Job;

use crate::telemetry::JobsTelemetrySnapshot;
use crate::worker_presence::WorkerPresenceRecord;

use super::{
    JobsMetricsFilter, JobsMetricsPage, JobsPage, JobsWorkbenchFilter, JobsWorkbenchGroup,
    JobsWorkbenchPage, ListJobsFilter, SqliteJobsStore, SqliteJobsStoreError,
};

/// Boxed future alias for async repository methods.
pub type RepoFuture<'a, T> =
    Pin<Box<dyn Future<Output = Result<T, SqliteJobsStoreError>> + Send + 'a>>;

/// Async persistence contract for projected jobs, metrics, worker presence, and pruning.
pub trait JobsRepository: Send + Sync {
    /// Fetch a single projected job by `(service, job_type, id)`.
    fn get_job<'a>(
        &'a self,
        service: &'a str,
        job_type: &'a str,
        id: &'a str,
    ) -> RepoFuture<'a, Option<Job>>;

    /// Fetch a single projected job by its globally unique job ID.
    fn get_job_by_global_id<'a>(&'a self, id: &'a str) -> RepoFuture<'a, Option<Job>>;

    /// List jobs matching `filter`.
    fn list_jobs<'a>(&'a self, filter: &'a ListJobsFilter) -> RepoFuture<'a, JobsPage>;

    /// Query workbench jobs matching `filter`.
    fn query_jobs<'a>(
        &'a self,
        filter: &'a JobsWorkbenchFilter,
    ) -> RepoFuture<'a, JobsWorkbenchPage>;

    /// Query grouped jobs matching `filter`.
    fn query_job_groups<'a>(
        &'a self,
        filter: &'a JobsWorkbenchFilter,
    ) -> RepoFuture<'a, Vec<JobsWorkbenchGroup>>;

    /// Compute aggregated job metrics for `filter`.
    fn query_metrics<'a>(
        &'a self,
        filter: &'a JobsMetricsFilter,
    ) -> RepoFuture<'a, JobsMetricsPage>;

    /// Upsert a worker presence heartbeat record.
    fn upsert_worker_presence<'a>(&'a self, record: &'a WorkerPresenceRecord)
        -> RepoFuture<'a, ()>;

    /// Prune settled jobs older than `cutoff` up to `batch` rows.
    fn prune_settled_jobs(&self, cutoff: OffsetDateTime, batch: u64) -> RepoFuture<'_, u64>;

    /// Capture a point-in-time telemetry snapshot.
    fn telemetry_snapshot(
        &self,
        now_nanos: i64,
        now: OffsetDateTime,
    ) -> RepoFuture<'_, JobsTelemetrySnapshot>;
}

impl JobsRepository for Arc<SqliteJobsStore> {
    fn get_job<'a>(
        &'a self,
        service: &'a str,
        job_type: &'a str,
        id: &'a str,
    ) -> RepoFuture<'a, Option<Job>> {
        let store = Arc::clone(self);
        let service = service.to_owned();
        let job_type = job_type.to_owned();
        let id = id.to_owned();
        Box::pin(async move {
            tokio::task::spawn_blocking(move || store.as_ref().get_job(&service, &job_type, &id))
                .await
                .map_err(|_| SqliteJobsStoreError::Poisoned)?
        })
    }

    fn get_job_by_global_id<'a>(&'a self, id: &'a str) -> RepoFuture<'a, Option<Job>> {
        let store = Arc::clone(self);
        let id = id.to_owned();
        Box::pin(async move {
            tokio::task::spawn_blocking(move || store.as_ref().get_job_by_global_id(&id))
                .await
                .map_err(|_| SqliteJobsStoreError::Poisoned)?
        })
    }

    fn list_jobs<'a>(&'a self, filter: &'a ListJobsFilter) -> RepoFuture<'a, JobsPage> {
        let store = Arc::clone(self);
        let filter = filter.clone();
        Box::pin(async move {
            tokio::task::spawn_blocking(move || store.as_ref().list_jobs(&filter))
                .await
                .map_err(|_| SqliteJobsStoreError::Poisoned)?
        })
    }

    fn query_jobs<'a>(
        &'a self,
        filter: &'a JobsWorkbenchFilter,
    ) -> RepoFuture<'a, JobsWorkbenchPage> {
        let store = Arc::clone(self);
        let filter = filter.clone();
        Box::pin(async move {
            tokio::task::spawn_blocking(move || store.as_ref().query_jobs(&filter))
                .await
                .map_err(|_| SqliteJobsStoreError::Poisoned)?
        })
    }

    fn query_job_groups<'a>(
        &'a self,
        filter: &'a JobsWorkbenchFilter,
    ) -> RepoFuture<'a, Vec<JobsWorkbenchGroup>> {
        let store = Arc::clone(self);
        let filter = filter.clone();
        Box::pin(async move {
            tokio::task::spawn_blocking(move || store.as_ref().query_job_groups(&filter))
                .await
                .map_err(|_| SqliteJobsStoreError::Poisoned)?
        })
    }

    fn query_metrics<'a>(
        &'a self,
        filter: &'a JobsMetricsFilter,
    ) -> RepoFuture<'a, JobsMetricsPage> {
        let store = Arc::clone(self);
        let filter = filter.clone();
        Box::pin(async move {
            tokio::task::spawn_blocking(move || store.as_ref().query_metrics(&filter))
                .await
                .map_err(|_| SqliteJobsStoreError::Poisoned)?
        })
    }

    fn upsert_worker_presence<'a>(
        &'a self,
        record: &'a WorkerPresenceRecord,
    ) -> RepoFuture<'a, ()> {
        let store = Arc::clone(self);
        let record = record.clone();
        Box::pin(async move {
            tokio::task::spawn_blocking(move || store.as_ref().upsert_worker_presence(&record))
                .await
                .map_err(|_| SqliteJobsStoreError::Poisoned)?
        })
    }

    fn prune_settled_jobs(&self, cutoff: OffsetDateTime, batch: u64) -> RepoFuture<'_, u64> {
        let store = Arc::clone(self);
        Box::pin(async move {
            tokio::task::spawn_blocking(move || store.as_ref().prune_settled_jobs(cutoff, batch))
                .await
                .map_err(|_| SqliteJobsStoreError::Poisoned)?
        })
    }

    fn telemetry_snapshot(
        &self,
        now_nanos: i64,
        now: OffsetDateTime,
    ) -> RepoFuture<'_, JobsTelemetrySnapshot> {
        let store = Arc::clone(self);
        Box::pin(async move {
            tokio::task::spawn_blocking(move || store.as_ref().telemetry_snapshot(now_nanos, now))
                .await
                .map_err(|_| SqliteJobsStoreError::Poisoned)?
        })
    }
}
