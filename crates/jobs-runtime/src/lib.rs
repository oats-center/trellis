//! Internal Jobs admin runtime for Trellis.
//!
//! This crate implements the admin-side loops and RPC hosting for the standard
//! `trellis.jobs@v1` Trellis API: PostgreSQL-backed queries, stream projection,
//! and active-active recurring schedule claiming.
//! Execution owners alone settle deadline and retry-exhaustion reconciliation;
//! the retention pass expires only jobs no worker claimed within retention.
//! Service-local job execution lives in
//! `trellis_rs::jobs` in the public `trellis` facade.
#![allow(missing_docs)]

mod bindings;
mod projector;
mod query;
mod query_schedules;
mod router;
pub mod scheduler;
pub mod storage;
pub mod telemetry;
mod watch;
pub mod worker_presence;

pub use bindings::{JobKeySnapshot, JobResourceBinding, JobResourceResolver, ScheduledJobBinding};
pub use projector::{
    jobs_projected_wakeup_subject, projector_consumer_name, start_jobs_projector,
    start_jobs_projector_with_wakeup, JobsProjectorHandle, ProjectionWakeupHook,
};
pub use query::{
    jobs_admin_resources, JobsAdminResources, JobsQuery, JobsQueryError, JobsRetentionPass,
};
pub use router::build_router_with_query;
pub use scheduler::run_scheduler_loop;
pub use storage::{
    migrate, ClaimedDueSchedule, ExportedScheduleState, JobRunTimestamps, JobScheduleRecord,
    JobsStore, JobsStoreError, ListJobsFilter, ListSchedulesFilter, PendingSchedulePublish,
    DEFAULT_TENANT_ID, MIGRATOR,
};
pub use watch::register_jobs_watch_live;
pub use worker_presence::{start_worker_presence_projector, WorkerPresenceProjectorHandle};
