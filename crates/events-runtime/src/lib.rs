//! Internal built-in Events runtime for Trellis.
//!
//! This crate hosts the `trellis.events@v1` API and maintains the PostgreSQL
//! projection used by the Trellis runtime.
#![allow(missing_docs)]

mod consumers;
pub mod dead_letters;
mod management;
mod projector;
mod query;
pub mod retention;
mod router;
pub mod storage;
pub mod telemetry;
mod watch;
mod wire;

pub use dead_letters::{
    start_dead_letter_projector, start_exhaustion_advisory_loop, start_replay_dispatcher,
    ConsumerBinding, ConsumerBindingResolver, DeadLetterJournal, DeliveryReportError,
    DeliveryReporter, DLQ_STREAM, DLQ_SUBJECTS, REPLAY_STREAM, REPLAY_SUBJECTS,
};
pub use management::{
    secure_consumer_routes, EventsManagement, ManagementAction, ManagementAuthorizer,
};
pub use projector::{
    projector_consumer_name, start_events_projector, EventAuthorizationInput, EventVerifier,
    EventsProjectorHandle, EventsRuntime, VerifiedEventPublisher, AUTH_UNAVAILABLE,
};
pub use query::{EventsQuery, EventsQueryError};
pub use retention::{apply_retention, RetentionPass};
pub use router::build_router_with_query;
pub use storage::{
    migrate, EventsStore, EventsStoreError, ProjectedEvent, DEFAULT_TENANT_ID, MIGRATOR,
};
pub use watch::{
    projected_events_fanout_subject, register_events_watch_live, register_events_watch_live_fanout,
    watch_projected_events,
};
