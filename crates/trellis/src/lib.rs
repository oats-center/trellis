//! Curated public Rust facade for Trellis clients, services, contracts, auth, and jobs.
//!
//! This crate is the normal Rust authoring entrypoint. It re-exports stable,
//! commonly used runtime types without exposing low-level service loops,
//! bootstrap hosts, or generated descriptor internals.
//!
//! Generated SDK crates and participant facades include a package-local
//! `TRELLIS.md` for AI-agent use. Participant facades are the connection
//! boundary and expose generated caller methods through `.client()`, service
//! resources through `.service()`, and provider registration through
//! `.handle()`.
//!
//! Prepared event and outbox/inbox support lives under [`client`]:
//! `PreparedTrellisEvent`, `prepare_event::<Descriptor>(...)`,
//! `publish_prepared`, `dispatch_outbox_once`, `OutboxStore`, `InboxStore`,
//! `SqliteOutboxStore`, `SqliteInboxStore`, `PostgresOutboxStore`, and
//! `PostgresInboxStore`. SQL adapters and their database-specific errors require
//! the opt-in `event-store-sqlite` or `event-store-postgres` feature. Default
//! builds retain prepared events, memory stores, and common store interfaces
//! without compiling either database driver.
//!
//! # Authoring model
//!
//! Generated participant facades are the normal connection boundary. Their
//! generated `.client()` methods call typed RPCs, invoke operations and signals,
//! publish or subscribe to events, and access contract state without exposing
//! subjects. Service facades connect with [`service::ServiceConnectOptions`],
//! register generated RPC and operation handlers, publish typed events, process
//! private Jobs queues, and access resolved KV and object-store handles.
//!
//! Connection and request failures retain typed authentication, transport,
//! generated declared-RPC, protocol, and bootstrap errors. Callers should retry only
//! errors documented as transient. Native bootstrap resolves the server-owned
//! assignment and current grants from a provisioned seed.
//!
//! ```no_run
//! use trellis_rs::client::RuntimeAuthorizationTrust;
//! use trellis_rs::service::ServiceConnectOptions;
//!
//! fn service_options<'a>(
//!     nats_servers: Vec<String>,
//!     provisioning_trust: RuntimeAuthorizationTrust,
//!     local_identity_seed: &'a str,
//! ) -> ServiceConnectOptions<'a> {
//!     ServiceConnectOptions::new(nats_servers, provisioning_trust, local_identity_seed)
//!         .with_name("documents-worker")
//!         .with_timeout_ms(10_000)
//! }
//! ```

#[doc(hidden)]
pub mod client;

pub(crate) mod data_plane;
mod latest_by;
pub use latest_by::latest_by;
pub(crate) mod live;
pub(crate) mod retry;

pub use live::subscription::LiveSubscription;
pub use live::LiveSessionManager;
pub use live::{
    watch_live, CloseCleanupState, CloseRemoteState, LiveCancellation, LiveCloseReceipt, LiveEnd,
    LiveEndReason, LiveErrorCode, LiveStreamError, LiveWatchConfig, LiveWatchEvent,
    LiveWatchOutcome,
};

#[doc(hidden)]
pub mod generated;

/// High-level service runtime and service-authoring support types.
pub mod service;

#[doc(hidden)]
pub mod auth;

#[doc(hidden)]
pub mod jobs;

/// Reusable OpenTelemetry ownership and instrumentation.
pub mod telemetry;

/// Models of the built-in `trellis` contract package, from the exact
/// `trellis-models` crate this runtime links.
///
/// Generated SDKs reach built-in models through this path rather than naming
/// `trellis-models` themselves, so their types are these types wherever Cargo
/// resolved the crate from.
pub use trellis_models as models;

/// Transport-independent Trellis wire types, from the exact
/// `trellis-protocol` crate this runtime links.
///
/// Generated SDKs name protocol types such as `Bytes`, `Int64`, and
/// `Timestamp` through this path rather than depending on `trellis-protocol`
/// themselves, so they are the types this runtime uses wherever Cargo resolved
/// the crate from.
pub use trellis_protocol as protocol;

#[doc(hidden)]
#[path = "internal.rs"]
pub mod __internal;

extern crate self as trellis_rs;
include!("../generated/modules.rs");
