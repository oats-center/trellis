#![deny(missing_docs)]

//! Rust runtime entrypoint support for Trellis.
//!
//! Runtime modes select platform, Jobs, Health, or Event Log subsystems;
//! `all` runs every subsystem. Every replica connects to the shared PostgreSQL
//! 18+ database and runs active-active, serving HTTP, OAuth, Portal,
//! Auth-Callout, webhook intake, and built-in RPCs across all active tenant
//! NATS accounts. Ordered JetStream projectors coordinate one leader per
//! `(tenant, stream)` via NATS KV leases with standby takeover.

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

#[cfg(feature = "nats-leases")]
pub mod backup;
#[cfg(feature = "nats-leases")]
pub use platform::auth::{rotate_oauth_storage_key, ResealReport};
#[cfg(feature = "nats-leases")]
mod capacity;
mod clock;
#[cfg(feature = "nats-leases")]
/// Built-in Events subsystem.
pub mod events;
#[cfg(feature = "nats-leases")]
/// Health subsystem.
pub mod health;
mod http_failure;
#[cfg(feature = "nats-leases")]
/// Jobs subsystem.
pub mod jobs;
#[cfg(feature = "nats-leases")]
/// NATS-backed lease primitives.
pub mod leases;
#[cfg(feature = "nats-leases")]
mod ownership;
#[cfg(feature = "nats-leases")]
/// Platform subsystem and bootstrap services.
pub mod platform;
#[cfg(feature = "nats-leases")]
mod resource_evidence;
#[cfg(feature = "nats-leases")]
mod resources;
/// PostgreSQL 18+ storage pool and per-schema migrators.
pub mod storage;
#[cfg(feature = "nats-leases")]
/// Runtime supervisor startup and subsystem lifecycle orchestration.
pub mod supervisor;
mod telemetry;
#[cfg(feature = "nats-leases")]
pub(crate) mod tenant_cells;

pub use config::{
    AdministrationConfig, AuthCalloutSecrets, AuthConfig, AuthorizationConfig, AvatarConfig,
    ClientConfig, ConfigError, ConsoleConfig, HttpConfig, LeasesConfig, ListenerTransport,
    LiveProviderSeeds, NatsConfig, NatsSecrets, NatsUser, NatsUsers, PostgresPoolConfig,
    PostgresSecrets, PostgresTlsMode, ResolvedLeasesConfig, ResolvedNatsAuthCalloutConfig,
    ResolvedRuntimeNatsConfig, RuntimeConfig, RuntimePathDefaults, RuntimePathsConfig, Secrets,
    StorageConfig, StorageTlsMode, SubsystemConfig, TlsConfig, SECRETS_FILE,
};
pub use mode::{RuntimeMode, RuntimeModeParseError, SubsystemName};
pub use server::{
    bind_http_listener, build_version_info, run_http_server, serve_http_listener, Readiness,
    ServerError, VersionInfo,
};

/// Returns `false` under async PostgreSQL (all pool connections drain on close).
#[must_use]
pub fn store_work_pending() -> bool {
    false
}

#[cfg(feature = "nats-leases")]
pub use supervisor::{run, run_with_stop, RuntimeError, RuntimeOptions};

#[cfg(feature = "nats-leases")]
pub use supervisor::{check, NatsEndpointOverride, RuntimeCheckReport};
