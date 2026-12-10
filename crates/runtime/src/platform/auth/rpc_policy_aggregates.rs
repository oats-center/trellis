//! Native aggregate policy mutations and projections.

use std::sync::Arc;

use trellis_protocol::model::IdKind;
use trellis_rs::generated::ParticipantDescriptor;
use trellis_runtime_apis::{__types::trellis::*, apis::trellis_auth_v1::Provider};

use super::postgres::{AuthError, Mutation, PostgresAuthorizationStore};
use super::rpc::{mutation, requested_id, rpc_error};
use super::rpc_users::read_mapping;
use super::{policy::apply_policy_in_transaction, Administration, PolicyMutation};

/// Register multi-role OIDC mapping writes.
pub(crate) fn register_policy_aggregate_rpc<P: ParticipantDescriptor>(
    provider: &mut Provider<'_, P>,
    store: Arc<PostgresAuthorizationStore>,
) {
    let store = Arc::clone(&store);
    provider.register_oidc_role_mappings_put(move |context, input| {
        let store = Arc::clone(&store);
        async move {
            let identity = mutation(
                &context,
                &input.idempotency_key,
                Some(Administration::ManageRoles),
                &input,
            )
            .map_err(rpc_error)?;
            put_mapping(&store, &identity, &input, crate::clock::unix_now())
                .await
                .map_err(rpc_error)
        }
    });
}

pub(super) async fn put_mapping(
    store: &PostgresAuthorizationStore,
    identity: &Mutation,
    input: &AuthOIDCRoleMappingPutRequest,
    now: i64,
) -> Result<AuthOIDCRoleMappingPutResponse, AuthError> {
    store
        .mutate("rpc.oidcRoleMappings.put", identity, input, now, |tx| {
            let identity = identity.clone();
            let input = input.clone();
            Box::pin(async move {
                let mapping_id = input
                    .mapping_id
                    .as_ref()
                    .map(ToString::to_string)
                    .unwrap_or_else(|| IdKind::OidcRoleMapping.generate());
                let provider_id = requested_id(&input.provider_id, &[IdKind::OidcProvider])?;
                let config: Option<serde_json::Value> = sqlx::query_scalar(
                    "SELECT config_json FROM trellis_platform.oidc_providers \
                     WHERE provider_id = $1 AND state = 'active'",
                )
                .bind(&provider_id)
                .fetch_optional(tx.conn())
                .await?;
                let config = config.ok_or_else(|| {
                    AuthError::NotFound(format!("no active OIDC provider {}", input.provider_id))
                })?;
                let claim_name = config
                    .get("roleClaim")
                    .and_then(serde_json::Value::as_str)
                    .ok_or_else(|| AuthError::Invalid("provider has no role claim".into()))?;
                let role_ids = input
                    .role_ids
                    .iter()
                    .map(|id| requested_id(id, &[IdKind::Role]))
                    .collect::<Result<Vec<_>, _>>()?;
                apply_policy_in_transaction(
                    tx,
                    &identity,
                    &PolicyMutation::OidcMappingPut {
                        mapping_id: mapping_id.clone(),
                        provider_id,
                        claim_name: claim_name.into(),
                        claim_value: input.external_role.to_string(),
                        role_ids,
                        expected_revision: input.expected_revision.0,
                    },
                    now,
                )
                .await?;
                tx.mark_oidc_changed();
                Ok(AuthOIDCRoleMappingPutResponse {
                    mapping: read_mapping(tx.conn(), &mapping_id).await?,
                    enforcement: None,
                    extra: Default::default(),
                })
            })
        })
        .await
}
