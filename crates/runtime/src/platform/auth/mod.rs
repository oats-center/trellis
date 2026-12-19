//! Authoritative capability policy, catalog acceptance, and logical sessions.
//!
//! All signing and policy mutations share the PostgreSQL `trellis_platform`
//! schema at `SERIALIZABLE` isolation. Broker effects are durable outbox work;
//! no distributed policy ancestry is required to verify the resulting authority.

mod access_records;
pub(crate) mod administration;
pub(crate) use administration::Administration;
pub(crate) mod audit;
mod authorization_sessions;
mod broker;
mod catalog;
mod config;
mod deployments;
mod diagnostics;
pub(crate) use diagnostics::{register_rpc as register_diagnostics_rpc, Diagnostics};
mod installation_export;
mod instances;
pub(crate) use instances::STARTUP_QUIET_SECONDS;
pub(crate) mod framework_storage;
mod initialization;
pub(crate) use initialization::{console_registration, CONSOLE_CLIENT_ID};
mod lifecycle;
mod native_projection;
pub(crate) mod oauth;
pub use oauth::storage::{rotate_oauth_storage_key, ResealReport};
mod own_context;
mod packages;
pub(crate) use own_context::OwnContextService;
mod avatars;
mod policy;
mod portal_themes;
mod profiles;
mod registries;
mod release_check;
mod remote_http;
mod resource_inspector;
mod resources;
mod state;
pub(crate) mod tenants;
pub(crate) use state::StateDeclaration;
mod http_bridge;
pub(super) mod http_dispatch;
mod http_keys;
pub(crate) mod outgoing;
mod revocation;
mod role_upgrade;
mod rpc;
mod rpc_credentials;
mod rpc_deployments;
mod rpc_policy;
mod rpc_policy_aggregates;
mod rpc_resource_bindings;
mod rpc_resources;
mod rpc_users;
mod service_bundles;
mod service_updates;
mod sign_in;
pub(crate) mod webhooks;
pub(crate) use resources::materialize_native_kv;
pub(crate) use rpc::register_rpc;
pub(crate) mod postgres;
pub(crate) mod queries;
mod telemetry;
pub(crate) use telemetry::AuthorizationTelemetrySnapshot;
mod transport;

pub(crate) use authorization_sessions::{AdmissionIdentity, Credential};
pub(crate) use broker::{MATERIAL_BUCKET, REVOCATION_BUCKET};
#[cfg(test)]
use catalog::ApiAcceptance;
pub(crate) use deployments::{DeploymentProvisioning, ProvisionedDeployment};
pub(crate) use installation_export::{
    export as export_installation, import as import_installation,
};
pub(crate) use lifecycle::{ClientRegistration, GrantApproval, VerifiedLogin};
pub(crate) use oauth::{OAuthEngine, OAuthStorage};
pub(crate) use policy::{CapabilitySelection, PolicyMutation};
#[cfg(test)]
pub(crate) use postgres::AuthSettings;
pub(crate) use postgres::{issuer_signing_key, oauth_storage_key};
pub(crate) use postgres::{AuthError, Mutation, PostgresAuthorizationStore};
pub(crate) use revocation::EnforcementScope;

use crate::config::warn_oauth_cookie_isolation;

#[cfg(test)]
pub(crate) mod tests;
