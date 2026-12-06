//! Built-in platform admission through the ordinary native service boundary.

use std::sync::Arc;

use trellis_rs::{
    generated::ParticipantDescriptor,
    service::{ConnectedServiceRuntime, ServiceConnectOptions},
};
use trellis_runtime_apis::{apis::trellis_auth_v1, participants::trellis_platform::Participant};

use super::auth::{
    materialize_native_kv, register_rpc, ProvisionedDeployment, SqliteAuthorizationStore,
};
use crate::supervisor::RuntimeError;

/// Commit built-in identity and actual resources before opening admission.
pub(crate) async fn prepare_builtin_provider<C: ParticipantDescriptor>(
    store: &Arc<SqliteAuthorizationStore>,
    operational: &async_nats::Client,
    identity_seed: &str,
) -> Result<ProvisionedDeployment, super::auth::AuthError> {
    let now = crate::clock::unix_now();
    let (provisioner, seed) = (store.clone(), identity_seed.to_owned());
    let deployment =
        super::auth::blocking(move || provisioner.initialize_builtin_provider::<C>(&seed, now))
            .await?;
    materialize_native_kv(store, operational, &deployment.deployment_id, now).await?;
    Ok(deployment)
}

/// Connect the prepared built-in through ordinary Callout and signed own-context.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn connect_platform_provider(
    store: Arc<SqliteAuthorizationStore>,
    oauth: Arc<super::auth::OAuthEngine>,
    operational: async_nats::Client,
    nats_servers: Vec<String>,
    root_certificates: Vec<std::path::PathBuf>,
    nats_server_name: Option<String>,
    identity_seed: &str,
    webhooks: super::webhooks::Webhooks,
    diagnostics: super::auth::Diagnostics,
) -> Result<ConnectedServiceRuntime<Participant>, RuntimeError> {
    let reader = store.clone();
    let mut trust = super::auth::blocking(move || reader.runtime_authorization_trust()).await?;
    trust.root_certificates = root_certificates;
    trust.nats_server_name = nats_server_name;
    // The server owns its signals and readiness; its built-in service does not.
    let mut provider = ConnectedServiceRuntime::<Participant>::connect(
        ServiceConnectOptions::new(nats_servers, trust, identity_seed).embedded_in_host(),
    )
    .await
    .map_err(|error| RuntimeError::Platform(error.to_string()))?;
    // Enforcement work whose pages keep failing is retried, so nothing else
    // shows it; Auth reports degraded, naming it, until a page succeeds.
    let enforcement = store.clone();
    provider.health().add("enforcement", move || {
        let store = enforcement.clone();
        async move {
            use trellis_rs::client::ServiceHealthCheck;
            match super::auth::blocking(move || store.stuck_enforcement(5)).await {
                Ok(stuck) if stuck.is_empty() => ServiceHealthCheck::ok(),
                Ok(stuck) => ServiceHealthCheck::degraded(
                    stuck
                        .iter()
                        .map(|(work, since, error)| {
                            format!(
                                "enforcement work {work} has failed since {}: {error}",
                                time::OffsetDateTime::from_unix_timestamp(*since)
                                    .ok()
                                    .and_then(|at| at
                                        .format(&time::format_description::well_known::Rfc3339)
                                        .ok())
                                    .unwrap_or_else(|| since.to_string())
                            )
                        })
                        .collect::<Vec<_>>()
                        .join("; "),
                ),
                Err(error) => ServiceHealthCheck::failed(format!(
                    "cannot read Auth enforcement work: {error}"
                )),
            }
        }
    });
    Box::pin(super::state::StateRuntime::start(
        operational.clone(),
        store.clone(),
    ))
    .await?
    .register(&mut provider);
    super::webhooks::register_api(
        &mut trellis_runtime_apis::apis::trellis_webhooks_v1::Provider::new(&mut provider),
        webhooks,
        oauth.clone(),
    );
    super::auth::register_diagnostics_rpc(
        &mut trellis_auth_v1::Provider::new(&mut provider),
        oauth.clone(),
        diagnostics,
    );
    register_rpc(
        &mut trellis_auth_v1::Provider::new(&mut provider),
        store,
        oauth,
        operational,
    );
    Ok(provider)
}

/// Runtime state for service and device bootstrap flows.
///
/// Bootstrap checks presented contracts against deployment authority and waits
/// for materialized authority before returning scoped credentials and resolved
/// runtime bindings.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Bootstrap;
