//! Revision-pinned native authority over current deployment materialization.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex, Weak};

use serde_json::Value;
use sqlx::PgConnection;
use trellis_idl::{
    ActionKind, ActionSelection, InteractionDirection, PackageGraph, ResourceDefinition,
};

use super::authorization_sessions::ProviderImplementation;
use super::catalog::{action_identity, resolve_api};
use super::deployments::DeploymentBinding;
use super::postgres::{decode, AuthError, SYSTEM_TENANT_ID};

#[derive(Debug)]
pub(super) struct NativeInstanceProjection {
    pub tenant_id: String,
    pub deployment_id: String,
    pub participant_id: String,
    pub participant_digest: String,
    pub principal_id: String,
    /// Compiled only when a pinned revision was compared with its replacement.
    pub graph: Option<Arc<PackageGraph>>,
    pub revision: i64,
    pub evidence_digest: String,
    pub resources: Value,
    pub required: Vec<String>,
    pub optional: Vec<String>,
    pub provided: Vec<ProviderImplementation>,
}

impl NativeInstanceProjection {
    /// Reuse only immutable IDL content. The transaction still selects the
    /// installed revision and evaluates live bindings, policy and grants.
    pub(super) async fn graph(
        &self,
        conn: &mut PgConnection,
    ) -> Result<Arc<PackageGraph>, AuthError> {
        if let Some(graph) = &self.graph {
            return Ok(Arc::clone(graph));
        }
        // Index the IDL compiler's bounded cache by the digest of the entire
        // canonical evidence, without extending the lifetime of any graph.
        static GRAPHS: Mutex<VecDeque<(String, Weak<PackageGraph>)>> = Mutex::new(VecDeque::new());
        if let Some(graph) = GRAPHS
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .find(|(digest, _)| digest == &self.evidence_digest)
            .and_then(|(_, graph)| graph.upgrade())
        {
            return Ok(graph);
        }
        let evidence: String = sqlx::query_scalar(
            "SELECT projection_json FROM trellis_platform.installed_participants \
             WHERE tenant_id = $1 AND participant_id = $2 AND revision = $3 AND evidence_digest = $4"
        )
        .bind(&self.tenant_id)
        .bind(&self.participant_id)
        .bind(self.revision)
        .bind(&self.evidence_digest)
        .fetch_optional(conn)
        .await?
        .ok_or(AuthError::Denied)?;
        if super::postgres::text_digest(&evidence) != self.evidence_digest {
            return Err(AuthError::Unavailable);
        }
        let graph = trellis_idl::compile_evidence(decode(&evidence)?)
            .map_err(|error| AuthError::Invalid(error.to_string()))?;
        let mut graphs = GRAPHS
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        graphs.retain(|(digest, _)| digest != &self.evidence_digest);
        if graphs.len() >= 16 {
            graphs.pop_front();
        }
        graphs.push_back((self.evidence_digest.clone(), Arc::downgrade(&graph)));
        Ok(graph)
    }
}

/// Project the immutable instance vocabulary without granting a newer binary's
/// actions or resources. Current policy and physical materialization still fence it.
pub(super) async fn project_instance(
    conn: &mut PgConnection,
    instance: &str,
    now: i64,
) -> Result<NativeInstanceProjection, AuthError> {
    type ProjectionRow = (
        String,
        String,
        String,
        String,
        String,
        String,
        String,
        i64,
        String,
        Option<Value>,
        bool,
    );
    // Only a revision mismatch needs both package closures for comparison.
    let row: Option<ProjectionRow> = sqlx::query_as(
        "SELECT i.tenant_id, i.deployment_id, d.participant_id, i.principal_id, \
                p.participant_digest, \
                CASE WHEN p.revision <> c.revision THEN p.projection_json ELSE '' END, \
                CASE WHEN p.revision <> c.revision THEN c.projection_json ELSE '' END, \
                p.revision, p.evidence_digest, d.binding_json, i.installed_revision = d.binding_installed_revision \
         FROM trellis_platform.instances i \
         JOIN trellis_platform.principals u ON u.principal_id = i.principal_id \
         JOIN trellis_platform.deployments d ON d.deployment_id = i.deployment_id \
         JOIN trellis_platform.installed_participants p \
           ON p.tenant_id = d.tenant_id \
          AND p.participant_id = d.participant_id \
          AND p.revision = i.installed_revision \
         JOIN trellis_platform.installed_participants c \
           ON c.tenant_id = d.tenant_id \
          AND c.participant_id = d.participant_id \
          AND c.revision = d.binding_installed_revision \
         WHERE i.instance_id = $1 \
           AND i.state = 'active' \
           AND u.state = 'active' \
           AND d.state = 'active' \
           AND d.binding_installed_revision IS NOT NULL \
           AND (d.expires_at IS NULL OR d.expires_at > $2)",
    )
    .bind(instance)
    .bind(now)
    .fetch_optional(&mut *conn)
    .await?;
    let (
        tenant_id,
        deployment_id,
        participant_id,
        principal_id,
        participant_digest,
        pinned,
        current,
        revision,
        evidence_digest,
        binding_json,
        is_current,
    ) = row.ok_or(AuthError::Denied)?;
    let binding: DeploymentBinding =
        serde_json::from_value(binding_json.ok_or(AuthError::Denied)?)?;
    // The current revision already has transactionally compiled commitments.
    // Recompile only when comparing a pinned revision against its replacement.
    if is_current {
        return Ok(NativeInstanceProjection {
            tenant_id,
            deployment_id,
            participant_id,
            principal_id,
            participant_digest,
            graph: None,
            revision,
            evidence_digest,
            resources: binding.resource_commitments,
            required: binding.required_capabilities,
            optional: binding.optional_capabilities,
            provided: binding.provided_apis,
        });
    }
    let graph = trellis_idl::compile_evidence(decode(&pinned)?)
        .map_err(|error| AuthError::Invalid(error.to_string()))?;
    let current = trellis_idl::compile_evidence(decode(&current)?)
        .map_err(|error| AuthError::Invalid(error.to_string()))?;
    let installed = graph
        .packages()
        .values()
        .flat_map(|p| p.participants().values())
        .find(|p| p.identity().as_str() == participant_id)
        .ok_or(AuthError::Denied)?;
    let latest = current
        .packages()
        .values()
        .flat_map(|p| p.participants().values())
        .find(|p| p.identity().as_str() == participant_id)
        .ok_or(AuthError::Denied)?;
    let needs = graph
        .participant_needs(installed.identity())
        .ok_or(AuthError::Denied)?;
    let current_needs = current
        .participant_needs(latest.identity())
        .ok_or(AuthError::Denied)?;
    let allowed: std::collections::BTreeSet<_> = current_needs
        .required_capabilities()
        .iter()
        .chain(current_needs.optional_capabilities())
        .collect();
    if needs
        .required_capabilities()
        .iter()
        .any(|capability| !allowed.contains(capability))
    {
        return Err(AuthError::Denied);
    }
    let required = needs
        .required_capabilities()
        .iter()
        .map(ToString::to_string)
        .collect();
    let optional = needs
        .optional_capabilities()
        .iter()
        .filter(|capability| allowed.contains(capability))
        .map(ToString::to_string)
        .collect();
    let mut provided = Vec::new();
    for api in installed.implements() {
        if !latest.implements().contains(api) {
            return Err(AuthError::Denied);
        }
        let (generation, evidence): (i64, String) = sqlx::query_as(
            "SELECT generation, definition_json \
             FROM trellis_platform.accepted_apis \
             WHERE api_id = $1 \
               AND tenant_id IN ($2, $3) \
             ORDER BY (tenant_id = $2) DESC \
             LIMIT 1",
        )
        .bind(api.as_str())
        .bind(&tenant_id)
        .bind(SYSTEM_TENANT_ID)
        .fetch_optional(&mut *conn)
        .await?
        .ok_or(AuthError::Denied)?;
        let generation = u64::try_from(generation).map_err(|_| AuthError::Unavailable)?;
        let accepted = trellis_idl::compile_evidence(decode(&evidence)?)
            .map_err(|error| AuthError::Invalid(error.to_string()))?;
        let implementation = graph.api(api).ok_or(AuthError::Denied)?;
        if !trellis_idl::compare_implementation(
            implementation,
            resolve_api(&accepted, api.as_str())?,
        )
        .compatible
        {
            return Err(AuthError::Denied);
        }
        let implemented_actions = implementation
            .definition()
            .actions()
            .keys()
            .flat_map(|identity| {
                action_identity(&ActionSelection {
                    action: identity.clone(),
                    direction: match identity.kind {
                        ActionKind::Rpc => InteractionDirection::Call,
                        ActionKind::Operation => InteractionDirection::Invoke,
                        ActionKind::Event | ActionKind::Broadcast => InteractionDirection::Publish,
                        ActionKind::Live => InteractionDirection::Subscribe,
                    },
                })
            })
            .collect();
        provided.push(ProviderImplementation {
            api_id: api.to_string(),
            generation,
            implementation_digest: trellis_idl::api_digest(&graph, api)
                .map_err(|error| AuthError::Invalid(error.to_string()))?,
            implemented_actions,
        });
    }
    let mut resources = binding.resource_commitments;
    for (group, kind) in [("state", 0), ("kv", 1), ("store", 2), ("eventConsumers", 4)] {
        if let Some(entries) = resources.get_mut(group).and_then(Value::as_object_mut) {
            entries.retain(|name, _| {
                installed.resources().iter().any(|(local, definition)| {
                    local.as_str() == name
                        && match definition {
                            ResourceDefinition::State { .. } => kind == 0,
                            ResourceDefinition::Kv { .. } => kind == 1,
                            ResourceDefinition::Store { .. } => kind == 2,
                            ResourceDefinition::Consumer { .. }
                            | ResourceDefinition::Webhook { .. } => kind == 4,
                            _ => false,
                        }
                })
            });
        }
    }
    if let Some(jobs) = resources.get_mut("jobs") {
        if let Some(queues) = jobs.get_mut("queues").and_then(Value::as_object_mut) {
            queues.retain(|name, _| {
                installed.resources().iter().any(|(local, definition)| {
                    local.as_str() == name && matches!(definition, ResourceDefinition::Job { .. })
                })
            });
            if queues.is_empty() {
                resources
                    .as_object_mut()
                    .ok_or(AuthError::Unavailable)?
                    .remove("jobs");
            }
        }
    }
    for (name, definition) in installed.resources() {
        let group = match definition {
            ResourceDefinition::State { .. } => "state",
            ResourceDefinition::Kv { .. } => "kv",
            ResourceDefinition::Store { .. } => "store",
            ResourceDefinition::Job { .. } => "jobs",
            ResourceDefinition::Consumer { .. } | ResourceDefinition::Webhook { .. } => {
                "eventConsumers"
            }
        };
        let mut entries = resources.get_mut(group);
        if group == "jobs" {
            entries = entries.and_then(|jobs| jobs.get_mut("queues"));
        }
        let entries = entries.and_then(Value::as_object_mut);
        let compatible = latest.resources().get(name).is_some_and(|replacement| {
            let Some(installed_res) = graph.resource(installed.identity(), name) else {
                return false;
            };
            let Some(current_res) = current.resource(latest.identity(), name) else {
                return false;
            };
            trellis_idl::compare_resource_evolution(installed_res, current_res).compatible
                && match (definition, replacement) {
                    (
                        ResourceDefinition::Job {
                            payload,
                            result,
                            update,
                            key_concurrency,
                            ..
                        },
                        ResourceDefinition::Job {
                            payload: new_payload,
                            result: new_result,
                            update: new_update,
                            key_concurrency: new_key,
                            ..
                        },
                    ) => {
                        payload
                            .as_ref()
                            .map(|ty| trellis_idl::json_schema(&graph, ty).ok())
                            == new_payload
                                .as_ref()
                                .map(|ty| trellis_idl::json_schema(&current, ty).ok())
                            && result
                                .as_ref()
                                .map(|ty| trellis_idl::json_schema(&graph, ty).ok())
                                == new_result
                                    .as_ref()
                                    .map(|ty| trellis_idl::json_schema(&current, ty).ok())
                            && update
                                .as_ref()
                                .map(|ty| trellis_idl::json_schema(&graph, ty).ok())
                                == new_update
                                    .as_ref()
                                    .map(|ty| trellis_idl::json_schema(&current, ty).ok())
                            && key_concurrency == new_key
                    }
                    (
                        ResourceDefinition::Consumer { events, .. },
                        ResourceDefinition::Consumer {
                            events: new_events, ..
                        },
                    ) => events == new_events,
                    // A pinned build keeps receiving only while the endpoint is unchanged.
                    (
                        ResourceDefinition::Webhook { endpoint, .. },
                        ResourceDefinition::Webhook {
                            endpoint: new_endpoint,
                            ..
                        },
                    ) => endpoint == new_endpoint,
                    _ => true,
                }
        });
        let present = entries
            .as_ref()
            .is_some_and(|entries| entries.contains_key(name.as_str()));
        if !compatible || !present {
            if !definition.optional() {
                return Err(AuthError::RequiredMissing);
            }
            if let Some(entries) = entries {
                entries.remove(name.as_str());
            }
        }
    }
    // Empty optional State is omitted by the existing runtime binding format.
    if resources
        .get("state")
        .and_then(Value::as_object)
        .is_some_and(|state| state.is_empty())
    {
        resources
            .as_object_mut()
            .ok_or(AuthError::Unavailable)?
            .remove("state");
    }
    Ok(NativeInstanceProjection {
        tenant_id,
        deployment_id,
        participant_id,
        participant_digest,
        principal_id,
        graph: Some(graph),
        revision,
        evidence_digest,
        resources,
        required,
        optional,
        provided,
    })
}
