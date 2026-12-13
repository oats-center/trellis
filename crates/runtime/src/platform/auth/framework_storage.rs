//! Operational-owner storage for the existing deployment-scoped Operation runtime.

use std::sync::Arc;

use serde::{Deserialize, Serialize};
use trellis_protocol::ApiSurfaceKind;

use super::{
    deployments::DeploymentBinding,
    postgres::{digest, AuthError, PostgresAuthorizationStore},
};

/// Lease duration in seconds for the cross-replica `preparing_operations` fence.
const PREPARING_LEASE_SECONDS: i64 = 120;

/// Committed framework storage; these are not participant-declared resources.
#[derive(Deserialize, Serialize)]
pub(super) struct OperationStorage {
    pub(super) repository: String,
    pub(super) staging: String,
}

impl OperationStorage {
    /// The buckets Trellis makes for `deployment`'s Operations.
    fn of(deployment: &str) -> Self {
        Self {
            repository: format!("trellis_operations_{deployment}"),
            staging: format!("trellis_operation_staging_{deployment}"),
        }
    }
}

/// The description that marks a bucket as the one Trellis made.
fn marker(deployment: &str, object_store: bool) -> String {
    format!(
        "trellis.framework.operation.v1:{deployment}:{}",
        if object_store {
            "staging"
        } else {
            "repository"
        }
    )
}

/// Delete the Operation storage Trellis made for a removed deployment: its
/// Operation records and staged uploads. A bucket already gone counts as
/// deleted; one Trellis did not make is left in place. While the deployment's
/// storage is still being prepared on any replica this fails, to be retried,
/// so a bucket created after the removal is not left behind.
pub(super) async fn delete_operations(
    store: &PostgresAuthorizationStore,
    operational: &async_nats::Client,
    deployment: &str,
) -> Result<(), AuthError> {
    use async_nats::jetstream::context::GetStreamErrorKind;
    let now = crate::clock::unix_now();
    let preparing_until: Option<Option<i64>> = sqlx::query_scalar(
        "SELECT preparing_operations_until \
         FROM trellis_platform.deployments \
         WHERE deployment_id = $1",
    )
    .bind(deployment)
    .fetch_optional(store.pool())
    .await?;
    if preparing_until.flatten().is_some_and(|until| until > now) {
        return Err(AuthError::Unavailable);
    }
    let mut jetstream = async_nats::jetstream::new(operational.clone());
    jetstream.set_timeout(std::time::Duration::from_secs(15));
    let buckets = OperationStorage::of(deployment);
    for (bucket, object_store) in [(&buckets.repository, false), (&buckets.staging, true)] {
        let stream_name = format!("{}_{bucket}", if object_store { "OBJ" } else { "KV" });
        let mut stream = match jetstream.get_stream(&stream_name).await {
            Ok(stream) => stream,
            Err(error)
                if matches!(
                    error.kind(),
                    GetStreamErrorKind::JetStream(error)
                        if error.error_code() == async_nats::jetstream::ErrorCode::STREAM_NOT_FOUND
                ) =>
            {
                continue;
            }
            Err(error) => return Err(AuthError::Broker(error.to_string())),
        };
        let info = stream
            .info()
            .await
            .map_err(|error| AuthError::Broker(error.to_string()))?;
        if info.config.description.as_deref() != Some(marker(deployment, object_store).as_str()) {
            return Err(AuthError::Invalid(format!(
                "stream {stream_name} is not the one Trellis made for deployment {deployment}, so \
                Trellis leaves it in place"
            )));
        }
        jetstream
            .delete_stream(&stream_name)
            .await
            .map_err(|error| AuthError::Broker(error.to_string()))?;
    }
    Ok(())
}

/// Provision existing Operation storage before admitting an implemented provider.
pub(crate) async fn materialize_operations(
    store: &Arc<PostgresAuthorizationStore>,
    operational: &async_nats::Client,
    deployment: &str,
    now: i64,
) -> Result<(), AuthError> {
    let token = ulid::Ulid::generate().to_string();
    let lease_until = now.saturating_add(PREPARING_LEASE_SECONDS);
    let result =
        materialize_operations_fenced(store, operational, deployment, &token, lease_until, now)
            .await;
    // Always release the cross-replica preparation fence when this replica finishes.
    let _ = sqlx::query(
        "UPDATE trellis_platform.deployments \
         SET preparing_operations_token = NULL, \
             preparing_operations_until = NULL \
         WHERE deployment_id = $1 \
           AND preparing_operations_token = $2",
    )
    .bind(deployment)
    .bind(&token)
    .execute(store.pool())
    .await;
    result
}

async fn materialize_operations_fenced(
    store: &Arc<PostgresAuthorizationStore>,
    operational: &async_nats::Client,
    deployment: &str,
    token: &str,
    lease_until: i64,
    now: i64,
) -> Result<(), AuthError> {
    let plan = store
        .transaction("materialize_operations_plan", |tx| {
            let deployment = deployment.to_owned();
            let token = token.to_owned();
            Box::pin(async move {
                type DeploymentPlanRow = (
                    String,
                    String,
                    Option<i64>,
                    Option<i64>,
                    Option<serde_json::Value>,
                );
                let row: Option<DeploymentPlanRow> = sqlx::query_as(
                    "SELECT d.tenant_id, d.participant_id, d.binding_installed_revision, \
                            d.binding_revision, d.binding_json \
                     FROM trellis_platform.deployments d \
                     WHERE d.deployment_id = $1 \
                       AND d.state = 'active' \
                       AND EXISTS( \
                           SELECT 1 \
                           FROM trellis_platform.instances i \
                           JOIN trellis_platform.principals p ON p.principal_id = i.principal_id \
                           WHERE i.deployment_id = d.deployment_id \
                             AND i.state = 'active' \
                             AND p.state = 'active' \
                       )",
                )
                .bind(&deployment)
                .fetch_optional(tx.conn())
                .await?;
                let (
                    participant_tenant,
                    participant,
                    installed_revision,
                    binding_revision,
                    binding_json,
                ) = row.ok_or_else(|| {
                    AuthError::NotFound(format!("no active deployment {deployment}"))
                })?;
                // The platform deployment is shared. Its durable operation buckets
                // live in each serving account, so evidence belongs to that account.
                let tenant_id = if participant_tenant == "system"
                    && !matches!(store.tenant_id(), "default" | "system")
                {
                    store.tenant_id().to_owned()
                } else {
                    participant_tenant.clone()
                };
                let installed_revision = installed_revision.ok_or(AuthError::Denied)?;
                let binding_revision = binding_revision.ok_or(AuthError::Denied)?;
                let binding: DeploymentBinding =
                    serde_json::from_value(binding_json.ok_or(AuthError::Denied)?)?;
                if !binding.provided_apis.iter().any(|implementation| {
                    implementation
                        .implemented_actions
                        .iter()
                        .any(|action| action.kind == ApiSurfaceKind::Operation)
                }) {
                    return Ok(None);
                }
                // Record the cross-replica preparing fence before creating any buckets.
                sqlx::query(
                    "UPDATE trellis_platform.deployments \
                     SET preparing_operations_token = $2, \
                         preparing_operations_until = $3 \
                     WHERE deployment_id = $1",
                )
                .bind(&deployment)
                .bind(&token)
                .bind(lease_until)
                .execute(tx.conn())
                .await?;
                // An admission must not use an earlier preparation while this startup
                // owner is checking durable, externally persisted storage ownership.
                let materialized: bool = sqlx::query_scalar(
                    "SELECT EXISTS( \
                         SELECT 1 \
                         FROM trellis_platform.resource_binding_evidence \
                         WHERE tenant_id = $1 \
                           AND owner_kind = 'deployment' \
                           AND owner_id = $2 \
                           AND resource_kind = 'framework_operation' \
                     )",
                )
                .bind(&tenant_id)
                .bind(&deployment)
                .fetch_one(tx.conn())
                .await?;
                sqlx::query(
                    "UPDATE trellis_platform.resource_binding_evidence \
                     SET state = 'unavailable' \
                     WHERE tenant_id = $1 \
                       AND owner_kind = 'deployment' \
                       AND owner_id = $2 \
                       AND participant_id = $3 \
                       AND resource_kind = 'framework_operation'",
                )
                .bind(&tenant_id)
                .bind(&deployment)
                .bind(&participant)
                .execute(tx.conn())
                .await?;
                Ok(Some((
                    tenant_id,
                    participant_tenant,
                    participant,
                    installed_revision,
                    binding_revision,
                    materialized,
                )))
            })
        })
        .await?;
    let Some((
        tenant_id,
        participant_tenant,
        participant,
        installed_revision,
        binding_revision,
        materialized,
    )) = plan
    else {
        return Ok(());
    };
    let bindings = OperationStorage::of(deployment);
    let mut jetstream = async_nats::jetstream::new(operational.clone());
    jetstream.set_timeout(std::time::Duration::from_secs(15));
    let replicas = store.settings.jetstream_replicas;
    for (bucket, object_store) in [(&bindings.repository, false), (&bindings.staging, true)] {
        let marker = marker(deployment, object_store);
        let stream_name = format!("{}_{bucket}", if object_store { "OBJ" } else { "KV" });
        match jetstream.get_stream(&stream_name).await {
            Ok(_) => (),
            Err(error)
                if matches!(
                    error.kind(),
                    async_nats::jetstream::context::GetStreamErrorKind::JetStream(error)
                        if error.error_code() == async_nats::jetstream::ErrorCode::STREAM_NOT_FOUND
                ) =>
            {
                if materialized {
                    return Err(AuthError::Broker(format!(
                        "previously materialized Operation storage '{bucket}' is missing"
                    )));
                }
                if object_store {
                    jetstream
                        .create_object_store(async_nats::jetstream::object_store::Config {
                            bucket: bucket.clone(),
                            description: Some(marker.clone()),
                            storage: async_nats::jetstream::stream::StorageType::File,
                            num_replicas: replicas,
                            ..Default::default()
                        })
                        .await
                        .map_err(|error| AuthError::Broker(error.to_string()))?;
                } else {
                    jetstream
                        .create_key_value(async_nats::jetstream::kv::Config {
                            bucket: bucket.clone(),
                            description: marker.clone(),
                            history: 1,
                            storage: async_nats::jetstream::stream::StorageType::File,
                            num_replicas: replicas,
                            ..Default::default()
                        })
                        .await
                        .map_err(|error| AuthError::Broker(error.to_string()))?;
                }
            }
            Err(error) => return Err(AuthError::Broker(error.to_string())),
        }
        let mut stream = jetstream
            .get_stream(&stream_name)
            .await
            .map_err(|error| AuthError::Broker(error.to_string()))?;
        let config = &stream
            .info()
            .await
            .map_err(|error| AuthError::Broker(error.to_string()))?
            .config;
        // Adopting another owner's store leaks durable workflows; memory storage
        // violates their ordinary restart durability. Never repair either by
        // overwriting or silently recreating an existing stream.
        let subjects = if object_store {
            vec![format!("$O.{bucket}.C.>"), format!("$O.{bucket}.M.>")]
        } else {
            vec![format!("$KV.{bucket}.>")]
        };
        if config.description.as_deref() != Some(marker.as_str())
            || config.storage != async_nats::jetstream::stream::StorageType::File
            || config
                .subjects
                .iter()
                .collect::<std::collections::BTreeSet<_>>()
                != subjects.iter().collect()
        {
            return Err(AuthError::Invalid(format!(
                "stream {} is not the one Trellis made for this deployment, so Trellis leaves it \
                in place",
                config.name
            )));
        }
        if config.num_replicas != replicas {
            let mut updated = config.clone();
            updated.num_replicas = replicas;
            jetstream
                .update_stream(updated)
                .await
                .map_err(|error| AuthError::Broker(error.to_string()))?;
        }
    }
    let binding_id = digest(&("framework_operation", deployment))?;
    let actual_json = serde_json::to_value(&bindings)?;
    store
        .transaction("materialize_operations_commit", |tx| {
            let deployment = deployment.to_owned();
            let tenant_id = tenant_id.clone();
            let participant_tenant = participant_tenant.clone();
            let participant = participant.clone();
            let binding_id = binding_id.clone();
            let actual_json = actual_json.clone();
            Box::pin(async move {
                let current: Option<(Option<i64>, Option<i64>)> = sqlx::query_as(
                    "SELECT binding_installed_revision, binding_revision \
                     FROM trellis_platform.deployments \
                     WHERE deployment_id = $1 \
                       AND state = 'active'",
                )
                .bind(&deployment)
                .fetch_optional(tx.conn())
                .await?;
                if current != Some((Some(installed_revision), Some(binding_revision))) {
                    return Err(AuthError::Conflict(format!(
                        "deployment {deployment} changed while Trellis was preparing its storage; try \
                        again"
                    )));
                }
                sqlx::query(
                    "INSERT INTO trellis_platform.resource_binding_evidence ( \
                         tenant_id, owner_kind, owner_id, participant_tenant_id, participant_id, \
                         installed_revision, resource_kind, local_name, binding_id, \
                         provider_identity, actual_json, state, materialized_at \
                     ) \
                     VALUES ( \
                         $1, 'deployment', $2, $8, $3, $4, 'framework_operation', 'operations', \
                         $5, $2, $6, 'available', $7 \
                     ) \
                     ON CONFLICT ( \
                         tenant_id, owner_kind, owner_id, participant_id, installed_revision, \
                         resource_kind, local_name \
                     ) \
                     DO UPDATE SET actual_json = EXCLUDED.actual_json, \
                                   state = 'available', \
                                   materialized_at = EXCLUDED.materialized_at",
                )
                .bind(&tenant_id)
                .bind(&deployment)
                .bind(&participant)
                .bind(installed_revision)
                .bind(&binding_id)
                .bind(&actual_json)
                .bind(now)
                .bind(&participant_tenant)
                .execute(tx.conn())
                .await?;
                Ok(())
            })
        })
        .await
}
