//! Async repository seam for the Jobs projection store.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use time::OffsetDateTime;
use trellis_rs::jobs::types::Job;

use crate::telemetry::JobsTelemetrySnapshot;
use crate::worker_presence::WorkerPresenceRecord;

use super::{
    JobsMetricsFilter, JobsMetricsPage, JobsPage, JobsStore, JobsStoreError, JobsWorkbenchFilter,
    JobsWorkbenchGroup, JobsWorkbenchPage, ListJobsFilter,
};

/// Boxed future alias for async repository methods.
pub type RepoFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T, JobsStoreError>> + Send + 'a>>;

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

impl JobsRepository for JobsStore {
    fn get_job<'a>(
        &'a self,
        service: &'a str,
        job_type: &'a str,
        id: &'a str,
    ) -> RepoFuture<'a, Option<Job>> {
        Box::pin(async move { JobsStore::get_job(self, service, job_type, id).await })
    }

    fn get_job_by_global_id<'a>(&'a self, id: &'a str) -> RepoFuture<'a, Option<Job>> {
        Box::pin(async move { JobsStore::get_job_by_global_id(self, id).await })
    }

    fn list_jobs<'a>(&'a self, filter: &'a ListJobsFilter) -> RepoFuture<'a, JobsPage> {
        Box::pin(async move { JobsStore::list_jobs(self, filter).await })
    }

    fn query_jobs<'a>(
        &'a self,
        filter: &'a JobsWorkbenchFilter,
    ) -> RepoFuture<'a, JobsWorkbenchPage> {
        Box::pin(async move { JobsStore::query_jobs(self, filter).await })
    }

    fn query_job_groups<'a>(
        &'a self,
        filter: &'a JobsWorkbenchFilter,
    ) -> RepoFuture<'a, Vec<JobsWorkbenchGroup>> {
        Box::pin(async move { JobsStore::query_job_groups(self, filter).await })
    }

    fn query_metrics<'a>(
        &'a self,
        filter: &'a JobsMetricsFilter,
    ) -> RepoFuture<'a, JobsMetricsPage> {
        Box::pin(async move { JobsStore::query_metrics(self, filter).await })
    }

    fn upsert_worker_presence<'a>(
        &'a self,
        record: &'a WorkerPresenceRecord,
    ) -> RepoFuture<'a, ()> {
        Box::pin(async move { JobsStore::upsert_worker_presence(self, record).await })
    }

    fn prune_settled_jobs(&self, cutoff: OffsetDateTime, batch: u64) -> RepoFuture<'_, u64> {
        Box::pin(async move { JobsStore::prune_settled_jobs(self, cutoff, batch).await })
    }

    fn telemetry_snapshot(
        &self,
        now_nanos: i64,
        now: OffsetDateTime,
    ) -> RepoFuture<'_, JobsTelemetrySnapshot> {
        Box::pin(async move { JobsStore::telemetry_snapshot(self, now_nanos, now).await })
    }
}

impl JobsRepository for Arc<JobsStore> {
    fn get_job<'a>(
        &'a self,
        service: &'a str,
        job_type: &'a str,
        id: &'a str,
    ) -> RepoFuture<'a, Option<Job>> {
        <JobsStore as JobsRepository>::get_job(self.as_ref(), service, job_type, id)
    }

    fn get_job_by_global_id<'a>(&'a self, id: &'a str) -> RepoFuture<'a, Option<Job>> {
        <JobsStore as JobsRepository>::get_job_by_global_id(self.as_ref(), id)
    }

    fn list_jobs<'a>(&'a self, filter: &'a ListJobsFilter) -> RepoFuture<'a, JobsPage> {
        <JobsStore as JobsRepository>::list_jobs(self.as_ref(), filter)
    }

    fn query_jobs<'a>(
        &'a self,
        filter: &'a JobsWorkbenchFilter,
    ) -> RepoFuture<'a, JobsWorkbenchPage> {
        <JobsStore as JobsRepository>::query_jobs(self.as_ref(), filter)
    }

    fn query_job_groups<'a>(
        &'a self,
        filter: &'a JobsWorkbenchFilter,
    ) -> RepoFuture<'a, Vec<JobsWorkbenchGroup>> {
        <JobsStore as JobsRepository>::query_job_groups(self.as_ref(), filter)
    }

    fn query_metrics<'a>(
        &'a self,
        filter: &'a JobsMetricsFilter,
    ) -> RepoFuture<'a, JobsMetricsPage> {
        <JobsStore as JobsRepository>::query_metrics(self.as_ref(), filter)
    }

    fn upsert_worker_presence<'a>(
        &'a self,
        record: &'a WorkerPresenceRecord,
    ) -> RepoFuture<'a, ()> {
        <JobsStore as JobsRepository>::upsert_worker_presence(self.as_ref(), record)
    }

    fn prune_settled_jobs(&self, cutoff: OffsetDateTime, batch: u64) -> RepoFuture<'_, u64> {
        <JobsStore as JobsRepository>::prune_settled_jobs(self.as_ref(), cutoff, batch)
    }

    fn telemetry_snapshot(
        &self,
        now_nanos: i64,
        now: OffsetDateTime,
    ) -> RepoFuture<'_, JobsTelemetrySnapshot> {
        <JobsStore as JobsRepository>::telemetry_snapshot(self.as_ref(), now_nanos, now)
    }
}
