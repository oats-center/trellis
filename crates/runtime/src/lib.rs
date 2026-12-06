#![deny(missing_docs)]

//! Rust runtime entrypoint support for Trellis.
//!
//! Runtime modes select platform, Jobs, Health, or Event Log ownership groups;
//! `all` runs every group. With NATS leases and SQLite enabled, [`run`] runs
//! each selected group on its own: the group acquires its singleton lease
//! before starting its subsystem. A group that cannot own its lease, at startup
//! or after losing it, stops its work and stands by until the lease is free,
//! then starts that work again, while the other groups and the listener carry
//! on; ownership never ends the process. Shutdown is bounded across subsystem
//! stop, HTTP drain, lease release, and NATS flush.

/// Runtime configuration loading, defaults, and validation.
pub mod config;
pub mod failures;
pub mod installation;
mod listener;
/// Runtime mode parsing and subsystem selection.
pub mod mode;
pub mod nats_websocket;
/// Minimal HTTP readiness and version server.
pub mod server;
/// Cooperative runtime shutdown primitives.
pub mod shutdown;
/// Installation TLS certificate inspection.
pub mod tls;

#[cfg(all(feature = "sqlite-storage", feature = "nats-leases"))]
pub mod backup;
#[cfg(all(feature = "sqlite-storage", feature = "nats-leases"))]
pub use platform::auth::{rotate_oauth_storage_key, ResealReport};
mod blocking;
pub use blocking::store_work_pending;
#[cfg(all(feature = "sqlite-storage", feature = "nats-leases"))]
mod capacity;
mod clock;
#[cfg(all(feature = "sqlite-storage", feature = "nats-leases"))]
/// Built-in Events subsystem.
pub mod events;
#[cfg(all(feature = "sqlite-storage", feature = "nats-leases"))]
/// Health subsystem scaffold.
pub mod health;
mod http_failure;
#[cfg(all(feature = "sqlite-storage", feature = "nats-leases"))]
/// Jobs subsystem scaffold.
pub mod jobs;
#[cfg(feature = "nats-leases")]
/// NATS-backed lease primitives.
pub mod leases;
#[cfg(all(feature = "sqlite-storage", feature = "nats-leases"))]
mod ownership;
#[cfg(all(feature = "sqlite-storage", feature = "nats-leases"))]
/// Platform subsystem scaffold and bootstrap services.
pub mod platform;
#[cfg(all(feature = "sqlite-storage", feature = "nats-leases"))]
mod resource_evidence;
#[cfg(all(feature = "sqlite-storage", feature = "nats-leases"))]
mod resources;
#[cfg(feature = "sqlite-storage")]
/// SQLite storage for built-in runtime subsystems.
pub mod storage;
#[cfg(all(feature = "sqlite-storage", feature = "nats-leases"))]
/// Runtime supervisor startup and subsystem lifecycle orchestration.
pub mod supervisor;
mod telemetry;
#[cfg(all(feature = "sqlite-storage", feature = "nats-leases"))]
pub(crate) mod tenant_cells;

pub use config::{
    AdministrationConfig, AuthCalloutSecrets, AuthConfig, AuthorizationConfig, AvatarConfig,
    ClientConfig, ConfigError, ConsoleConfig, HttpConfig, LeasesConfig, ListenerTransport,
    LiveProviderSeeds, NatsConfig, NatsSecrets, NatsUser, NatsUsers, ResolvedLeasesConfig,
    ResolvedNatsAuthCalloutConfig, ResolvedRuntimeNatsConfig, RuntimeConfig, RuntimePathDefaults,
    RuntimePathsConfig, Secrets, SqliteStorageConfig, StorageBackend, StorageConfig,
    SubsystemConfig, TlsConfig, SECRETS_FILE,
};
pub use mode::{RuntimeMode, RuntimeModeParseError, SubsystemName};
pub use server::{
    bind_http_listener, build_version_info, run_http_server, serve_http_listener, Readiness,
    ServerError, VersionInfo,
};

#[cfg(all(feature = "sqlite-storage", feature = "nats-leases"))]
pub use supervisor::{run, run_with_stop, RuntimeError, RuntimeOptions};

#[cfg(all(feature = "sqlite-storage", feature = "nats-leases"))]
pub use supervisor::{check, NatsEndpointOverride, RuntimeCheckReport};
