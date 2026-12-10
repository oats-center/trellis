//! The single broker ACL projection of accepted application authority.

use std::collections::BTreeSet;
use trellis_protocol::transfer;

use sqlx::PgConnection;
use trellis_idl::ActionDefinition;
use trellis_protocol::{
    ApiSurfaceKind, PermissionAction, SessionBinding, TransportAuthorizationV1,
    TransportResponseAuthorizationV1, UnsignedSessionAuthority, TRANSPORT_AUTHORIZATION_FORMAT_V1,
};

use super::{
    authorization_sessions::AdmissionPlan,
    postgres::{json, AuthError, PostgresAuthorizationStore},
};

impl PostgresAuthorizationStore {
    pub(super) async fn compile_transport(
        &self,
        conn: &mut PgConnection,
        plan: &AdmissionPlan,
        authority: &UnsignedSessionAuthority,
    ) -> Result<TransportAuthorizationV1, AuthError> {
        let native = plan.native.as_deref();
        let mut publish = BTreeSet::from([trellis_protocol::admission_get_subject(
            &authority.session_public_key,
        )?]);
        publish.insert("$SYS.REQ.USER.INFO".into());
        publish.insert(trellis_protocol::ISSUER_METADATA_SUBJECT.into());
        // Every session hears Auth's issuer rotation and revocation notice.
        let mut subscribe = BTreeSet::from([
            format!("{}.>", authority.inbox_prefix),
            trellis_protocol::ISSUER_NOTICE_SUBJECT.to_owned(),
        ]);
        // Verification material and session cutoffs are public, read-only data.
        for bucket in [
            super::broker::MATERIAL_BUCKET,
            super::broker::REVOCATION_BUCKET,
        ] {
            stream_access(&mut publish, &format!("KV_{bucket}"), false)?;
            subscribe.insert(format!("$KV.{bucket}.>"));
        }
        // Live data routes carry the authenticated logical runtime ID. The
        // authorization-session ID is for cutoffs, not a transport subject.
        let own_runtime = &authority.runtime_id;
        let own_token = trellis_protocol::encode_subject_token(own_runtime);
        let mut responds = false;
        let mut operation_providers = BTreeSet::new();
        for reference in &authority.apis {
            let (generation, revision, actions_json): (i64, i64, serde_json::Value) =
                sqlx::query_as(
                    "SELECT generation, accepted_revision, actions_json \
                     FROM trellis_platform.accepted_apis \
                     WHERE api_id = $1 AND tenant_id IN ($2, 'system') \
                     ORDER BY CASE WHEN tenant_id = $2 THEN 0 ELSE 1 END \
                     LIMIT 1",
                )
                .bind(&reference.api_id)
                .bind(self.tenant_id())
                .fetch_one(&mut *conn)
                .await?;
            let generation_u64 = u64::try_from(generation).map_err(|_| AuthError::Denied)?;
            let revision_u64 = u64::try_from(revision).map_err(|_| AuthError::Denied)?;
            if generation_u64 != reference.generation.get()
                || revision_u64 != reference.accepted_revision.get()
            {
                return Err(AuthError::Denied);
            }
            let stored_actions: std::collections::BTreeMap<
                String,
                super::catalog::StoredApiAction,
            > = serde_json::from_value(actions_json)?;
            let routes: std::collections::BTreeMap<String, ActionRoute> = stored_actions
                .into_iter()
                .map(|(k, v)| (k, v.route))
                .collect();
            let catalog = self.catalog_in_transaction(conn, &reference.api_id).await?;
            if catalog.digest()? != reference.catalog_snapshot_digest {
                return Err(AuthError::Denied);
            }
            let mut caller = Vec::new();
            for selected in &authority.capabilities {
                if let Some(capability) = catalog.capabilities.iter().find(|capability| {
                    capability.capability_id == selected.capability_id
                        && capability.identity_generation == selected.identity_generation
                        && capability.consent_revision == selected.consent_revision
                }) {
                    caller.extend(
                        capability
                            .memberships
                            .iter()
                            .filter(|membership| {
                                membership.member_since_revision.get()
                                    <= reference.accepted_revision.get()
                            })
                            .map(|membership| &membership.action),
                    );
                }
            }
            if !caller.is_empty() {
                // Routes below name the providers that exist now; a caller
                // renews on this notice when another one becomes reachable.
                subscribe.insert(
                    trellis_protocol::derive_providers_notice_subject(&reference.api_id)
                        .map_err(|_| AuthError::Denied)?,
                );
            }
            let mut providers = Vec::new();
            for binding in authority
                .provider_bindings
                .iter()
                .filter(|binding| binding.api_id == reference.api_id)
            {
                let projection = native.ok_or(AuthError::Denied)?;
                if projection.deployment_id != binding.deployment_id {
                    return Err(AuthError::Denied);
                }
                let implementations = &projection.provided;
                let implementation = implementations
                    .iter()
                    .find(|implementation| {
                        implementation.api_id == binding.api_id
                            && implementation.generation == binding.generation.get()
                            && implementation.implementation_digest == binding.implementation_digest
                    })
                    .ok_or(AuthError::Denied)?;
                providers.extend(implementation.implemented_actions.iter().cloned());
            }
            for action in &catalog.actions {
                let identity = &action.identity;
                let can_call = caller.contains(&identity);
                let can_provide = providers.contains(identity);
                if !can_call && !can_provide {
                    continue;
                }
                let route = routes.get(&json(identity)?).ok_or(AuthError::Denied)?;
                let subject = &route.subject;
                match (identity.kind, identity.direction) {
                    (ApiSurfaceKind::Rpc, PermissionAction::Call) => {
                        responds |= project_request(
                            subject,
                            can_call,
                            can_provide,
                            &mut publish,
                            &mut subscribe,
                        );
                    }
                    (ApiSurfaceKind::Operation, direction) => {
                        if can_provide {
                            operation_providers.extend(
                                authority
                                    .provider_bindings
                                    .iter()
                                    .filter(|binding| binding.api_id == reference.api_id)
                                    .map(|binding| binding.deployment_id.clone()),
                            );
                        }
                        if direction == PermissionAction::Invoke {
                            responds |= project_request(
                                subject,
                                can_call,
                                can_provide,
                                &mut publish,
                                &mut subscribe,
                            );
                        }
                        // Established work retains its deployment owner. The set
                        // contains all eligible owners, never a sticky selection.
                        let deployments: Vec<String> = sqlx::query_scalar(
                            "SELECT DISTINCT d.deployment_id \
                             FROM trellis_platform.deployments d \
                             JOIN trellis_platform.instances i \
                               ON i.deployment_id = d.deployment_id \
                             WHERE d.tenant_id IN ($5, 'system') \
                               AND i.state = 'active' \
                               AND d.state = 'active' \
                               AND d.binding_json IS NOT NULL \
                               AND EXISTS ( \
                                   SELECT 1 \
                                   FROM jsonb_array_elements(COALESCE(d.binding_json->'providedApis', '[]'::jsonb)) provided \
                                   WHERE provided->>'api_id' = $1 \
                                     AND (provided->>'generation')::BIGINT = $2 \
                                     AND (NOT $3 OR EXISTS ( \
                                         SELECT 1 \
                                         FROM jsonb_array_elements(COALESCE(provided->'implemented_actions', '[]'::jsonb)) action \
                                         WHERE action->>'kind' = 'operation' \
                                           AND action->>'direction' = 'invoke' \
                                           AND action->>'name' = $4 \
                                     )) \
                               )",
                        )
                        .bind(&reference.api_id)
                        .bind(generation)
                        .bind(direction == PermissionAction::Invoke)
                        .bind(&identity.name)
                        .bind(self.tenant_id())
                        .fetch_all(&mut *conn)
                        .await?;
                        for deployment in deployments {
                            let base = trellis_protocol::derive_bound_operation_subject(
                                &reference.api_id,
                                &deployment,
                                &identity.name,
                            )?;
                            if can_call {
                                if matches!(
                                    direction,
                                    PermissionAction::Observe
                                        | PermissionAction::Cancel
                                        | PermissionAction::Control
                                ) {
                                    publish.insert(format!("{base}.control"));
                                }
                                if direction == PermissionAction::Observe {
                                    subscribe.insert(format!("{base}.updates.*"));
                                }
                                if direction == PermissionAction::Invoke {
                                    publish.insert(base.clone());
                                    publish.insert(format!("{base}.observe.*.*"));
                                }
                            }
                            if can_provide
                                && authority.provider_bindings.iter().any(|provider| {
                                    provider.api_id == reference.api_id
                                        && provider.deployment_id == deployment
                                })
                            {
                                if direction == PermissionAction::Invoke {
                                    subscribe.insert(base.clone());
                                }
                                subscribe.insert(format!("{base}.control"));
                                // The implementation owns this deployment's
                                // route; observers carry their own session ID,
                                // not the provider's. Each request still passes
                                // native caller authorization at dispatch.
                                subscribe.insert(format!("{base}.observe.*.*"));
                                publish.insert(format!("{base}.updates.*"));
                                // Forward this deployment's updates to its live
                                // observers without requiring caller entitlement.
                                subscribe.insert(format!("{base}.updates.*"));
                                // Private owner reconciliation is restricted to
                                // this accepted deployment implementation.
                                publish.insert(format!("{base}.reconcile.*"));
                                subscribe.insert(format!("{base}.reconcile.{own_token}"));
                                responds = true;
                            }
                        }
                    }
                    (ApiSurfaceKind::Live, PermissionAction::Subscribe) => {
                        if can_call {
                            publish.insert(format!("{subject}.observe.*.*"));
                        }
                        responds |= project_request(
                            subject,
                            can_call,
                            can_provide,
                            &mut publish,
                            &mut subscribe,
                        );
                        if can_provide {
                            subscribe.insert(
                                trellis_protocol::derive_live_observe_wildcard_subject(
                                    subject,
                                    own_runtime,
                                )?,
                            );
                        }
                    }
                    (
                        ApiSurfaceKind::Event,
                        PermissionAction::Publish | PermissionAction::Subscribe,
                    ) => {
                        if identity.direction == PermissionAction::Publish {
                            publish.insert(subject.clone());
                        } else if can_call {
                            subscribe.insert(subject.clone());
                        }
                    }
                    _ => return Err(AuthError::Denied),
                }
                // Transfer-capable actions retain endpoint-scoped permissions.
                if route.transfer {
                    if can_call {
                        publish.insert(
                            transfer::derive_transfer_consumer_upload_data_wildcard_subject(
                                own_runtime,
                            )?,
                        );
                        publish.insert(
                            transfer::derive_transfer_consumer_control_wildcard_subject(
                                own_runtime,
                            )?,
                        );
                        subscribe.insert(
                            transfer::derive_transfer_consumer_download_data_wildcard_subject(
                                own_runtime,
                            )?,
                        );
                        subscribe.insert(
                            transfer::derive_transfer_consumer_signal_wildcard_subject(
                                own_runtime,
                            )?,
                        );
                    }
                    if can_provide {
                        subscribe.insert(
                            transfer::derive_transfer_provider_upload_data_wildcard_subject(
                                own_runtime,
                            )?,
                        );
                        subscribe.insert(
                            transfer::derive_transfer_provider_control_wildcard_subject(
                                own_runtime,
                            )?,
                        );
                        publish.insert(
                            transfer::derive_transfer_provider_download_data_wildcard_subject(
                                own_runtime,
                            )?,
                        );
                        publish.insert(transfer::derive_transfer_provider_signal_wildcard_subject(
                            own_runtime,
                        )?);
                    }
                }
            }
        }
        if !authority.capabilities.is_empty() {
            subscribe.insert(format!("live.v1.data.*.{own_token}.*"));
        }
        if responds {
            publish.insert(format!("live.v1.data.{own_token}.*.*"));
        }
        if matches!(
            &authority.binding,
            SessionBinding::Service { .. } | SessionBinding::Device { .. }
        ) {
            let bootstrap = self
                .native_bootstrap(conn, authority, native.ok_or(AuthError::Denied)?)
                .await?
                .ok_or(AuthError::Denied)?;
            let resources: trellis_rs::service::ServiceResourceBindings =
                serde_json::from_value(bootstrap["resourceRuntime"].clone())?;
            for deployment in &operation_providers {
                let (owner, instance, participant) = match &authority.binding {
                    SessionBinding::Service {
                        deployment_id,
                        instance_id,
                        participant_id,
                    }
                    | SessionBinding::Device {
                        deployment_id,
                        instance_id,
                        participant_id,
                    } => (deployment_id, instance_id, participant_id),
                    _ => return Err(AuthError::Denied),
                };
                if owner != deployment {
                    return Err(AuthError::Denied);
                }
                // Framework storage is deployment-owned, not software-revision-owned.
                // The pinned provider actions above already establish eligibility.
                let evidence: Option<Option<serde_json::Value>> = sqlx::query_scalar(
                    "SELECT e.actual_json \
                     FROM trellis_platform.resource_binding_evidence e \
                     JOIN trellis_platform.instances i ON i.deployment_id = e.owner_id \
                     WHERE e.tenant_id = i.tenant_id \
                       AND e.owner_kind = 'deployment' \
                       AND e.owner_id = $1 \
                       AND e.participant_id = $2 \
                       AND e.resource_kind = 'framework_operation' \
                       AND e.local_name = 'operations' \
                       AND e.state = 'available' \
                       AND i.instance_id = $3 \
                       AND i.state = 'active'",
                )
                .bind(deployment)
                .bind(participant)
                .bind(instance)
                .fetch_optional(&mut *conn)
                .await?;
                let storage: super::framework_storage::OperationStorage =
                    serde_json::from_value(evidence.flatten().ok_or(AuthError::Unavailable)?)?;
                for (bucket, stream_prefix, subject_prefix) in [
                    (&storage.repository, "KV", "$KV"),
                    (&storage.staging, "OBJ", "$O"),
                ] {
                    stream_access(&mut publish, &format!("{stream_prefix}_{bucket}"), true)?;
                    if stream_prefix == "OBJ" {
                        // Object deletion/replacement cleans up chunks, not the allocation.
                        publish.insert(format!("$JS.API.STREAM.PURGE.OBJ_{bucket}"));
                    }
                    publish.insert(format!("{subject_prefix}.{bucket}.>"));
                    subscribe.insert(format!("{subject_prefix}.{bucket}.>"));
                }
            }
            for resource in resources.kv.values() {
                stream_access(&mut publish, &format!("KV_{}", resource.bucket), true)?;
                publish.insert(format!("$KV.{}.>", resource.bucket));
                subscribe.insert(format!("$KV.{}.>", resource.bucket));
            }
            for resource in resources.store.values() {
                stream_access(&mut publish, &format!("OBJ_{}", resource.name), true)?;
                publish.insert(format!("$JS.API.STREAM.PURGE.OBJ_{}", resource.name));
                publish.insert(format!("$O.{}.>", resource.name));
                subscribe.insert(format!("$O.{}.>", resource.name));
            }
            if let Some(jobs) = resources.jobs {
                if !jobs.queues.is_empty()
                    && matches!(&authority.binding, SessionBinding::Service { .. })
                {
                    publish.insert(
                        <trellis_runtime_apis::apis::trellis_jobs_v1::rpc::History as
                            trellis_rs::generated::RpcDescriptor>::SUBJECT
                            .into(),
                    );
                }
                publish.insert("$JS.API.STREAM.INFO.JOBS".into());
                let work_stream = jobs.work_stream.as_deref().ok_or(AuthError::Unavailable)?;
                if jobs
                    .queues
                    .values()
                    .any(|queue| queue.key_concurrency.is_some())
                {
                    let bucket = format!("JOBS_KEYS_{}", jobs.namespace);
                    stream_access(&mut publish, &format!("KV_{bucket}"), true)?;
                    publish.insert(format!("$KV.{bucket}.>"));
                    subscribe.insert(format!("$KV.{bucket}.>"));
                }
                for (job_type, queue) in &jobs.queues {
                    publish.insert(format!(
                        "trellis.jobs.workers.{}.{job_type}.*.heartbeat",
                        jobs.namespace
                    ));
                    for family in ["CONSUMER.INFO", "CONSUMER.MSG.NEXT"] {
                        publish.insert(format!(
                            "$JS.API.{family}.{work_stream}.{}",
                            queue.consumer_name
                        ));
                    }
                    publish.insert(format!("$JS.ACK.{work_stream}.{}.>", queue.consumer_name));
                    publish.insert(format!(
                        "$JS.API.DIRECT.GET.JOBS.{}.>",
                        queue.publish_prefix
                    ));
                    publish.insert(queue.work_subject.clone());
                    subscribe.insert(queue.work_subject.clone());
                    publish.insert(format!("{}.>", queue.publish_prefix));
                    subscribe.insert(format!("{}.>", queue.publish_prefix));
                    if let Some(prefix) = &queue.updates_prefix {
                        publish.insert(format!("{prefix}.>"));
                        subscribe.insert(format!("{prefix}.>"));
                    }
                }
            }
            for consumer in resources.event_consumers.values() {
                for (stream, durable) in [
                    (&consumer.stream, &consumer.consumer_name),
                    (
                        &consumer.replay_binding.stream,
                        &consumer.replay_binding.consumer_name,
                    ),
                ] {
                    publish.insert(format!("$JS.API.STREAM.INFO.{stream}"));
                    for family in ["CONSUMER.INFO", "CONSUMER.MSG.NEXT"] {
                        publish.insert(format!("$JS.API.{family}.{stream}.{durable}"));
                    }
                    publish.insert(format!("$JS.ACK.{stream}.{durable}.>"));
                }
            }
            // An instance whose build declares a webhook endpoint answers
            // that endpoint's decide calls, which only Trellis publishes, and
            // asks Trellis for that endpoint's health check.
            if let SessionBinding::Service { deployment_id, .. } = &authority.binding {
                let received =
                    trellis_protocol::derive_event_subject("trellis.webhooks@v1", "Received")?;
                for (name, consumer) in &resources.event_consumers {
                    if consumer
                        .filter_subjects
                        .iter()
                        .any(|subject| subject.starts_with(&format!("{received}.")))
                    {
                        subscribe.insert(crate::platform::webhooks::decide_subject(
                            deployment_id,
                            name,
                        ));
                        // The endpoint's health check, which Trellis answers.
                        publish.insert(crate::platform::webhooks::health_subject(
                            deployment_id,
                            name,
                        ));
                        responds = true;
                    }
                }
            }
        }
        let policy = TransportAuthorizationV1 {
            format: TRANSPORT_AUTHORIZATION_FORMAT_V1.into(),
            account: self.settings.account.clone(),
            publish_allow: publish.into_iter().collect(),
            subscribe_allow: subscribe.into_iter().collect(),
            response: responds.then_some(TransportResponseAuthorizationV1 {
                max_messages: 65_535,
                ttl_ms: 120_000,
            }),
            hard_expires_at: (plan.not_after != i64::MAX).then_some(plan.not_after),
        };
        policy.validate()?;
        Ok(policy)
    }
}

// Used for each owned stream and the read-only verification streams. Stream
// management is not implied by owning data: no CREATE/UPDATE/DELETE stream ACL.
/// The broker route of one accepted action, derived when its API is accepted
/// so that admission never compiles IDL.
#[derive(Debug, serde::Deserialize, serde::Serialize)]
pub(super) struct ActionRoute {
    /// The action's subject; an event's is its wildcard subscription subject.
    pub(super) subject: String,
    /// The action moves bytes over the Transfer endpoints.
    pub(super) transfer: bool,
}

impl ActionRoute {
    pub(super) fn derive(
        api: &trellis_idl::ApiDefinition,
        identity: &trellis_protocol::CatalogActionIdentity,
    ) -> Result<Self, AuthError> {
        let subjects = api.subjects();
        let name = &identity.name;
        let subject = match identity.kind {
            ApiSurfaceKind::Rpc => subjects.rpc.get(name).cloned(),
            ApiSurfaceKind::Operation => subjects.operations.get(name).cloned(),
            ApiSurfaceKind::Live => subjects.lives.get(name).cloned(),
            ApiSurfaceKind::Event => subjects
                .events
                .get(name)
                .map(|event| event.wildcard.clone()),
            ApiSurfaceKind::State => None,
        }
        .ok_or_else(|| AuthError::Invalid(format!("action '{name}' has no subject")))?;
        let transfer = api.actions().iter().any(|(key, definition)| {
            key.name == *name
                && matches!(
                    (key.kind, identity.kind, definition),
                    (
                        trellis_idl::ActionKind::Rpc,
                        ApiSurfaceKind::Rpc,
                        ActionDefinition::Rpc { download: true, .. }
                    ) | (
                        trellis_idl::ActionKind::Operation,
                        ApiSurfaceKind::Operation,
                        ActionDefinition::Operation { upload: true, .. }
                    )
                )
        });
        Ok(Self { subject, transfer })
    }
}

fn stream_access(
    publish: &mut BTreeSet<String>,
    stream: &str,
    write: bool,
) -> Result<(), AuthError> {
    if stream.is_empty()
        || stream.contains(['.', '*', '>'])
        || stream.chars().any(char::is_whitespace)
    {
        return Err(AuthError::Denied);
    }
    // Native NATS Object Store clients check JetStream availability before
    // opening their already-provisioned bucket.
    publish.insert("$JS.API.INFO".into());
    for family in ["STREAM.INFO", "STREAM.MSG.GET", "DIRECT.GET"] {
        publish.insert(format!("$JS.API.{family}.{stream}"));
    }
    publish.insert(format!("$JS.API.CONSUMER.CREATE.{stream}"));
    publish.insert(format!("$JS.API.DIRECT.GET.{stream}.>"));
    for family in [
        "CONSUMER.CREATE",
        "CONSUMER.INFO",
        "CONSUMER.DELETE",
        "CONSUMER.MSG.NEXT",
    ] {
        publish.insert(format!("$JS.API.{family}.{stream}.>"));
    }
    publish.insert(format!("$JS.ACK.{stream}.>"));
    if write {
        publish.insert(format!("$JS.API.STREAM.MSG.DELETE.{stream}"));
    }
    Ok(())
}

// The same initiation direction applies to RPC, Operation, and Live actions.
// Owning an implementation never creates a caller permission (or vice versa).
fn project_request(
    subject: &str,
    caller: bool,
    provider: bool,
    publish: &mut BTreeSet<String>,
    subscribe: &mut BTreeSet<String>,
) -> bool {
    if caller {
        publish.insert(subject.into());
    }
    if provider {
        subscribe.insert(subject.into());
    }
    provider
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn caller_provider_and_reduction_project_distinct_acls() {
        let subject = "rpc.v1.documents.Get";
        let project = |caller, provider| {
            let mut publish = BTreeSet::new();
            let mut subscribe = BTreeSet::new();
            let responds = project_request(subject, caller, provider, &mut publish, &mut subscribe);
            (publish, subscribe, responds)
        };
        let caller = project(true, false);
        assert!(caller.0.contains(subject));
        assert!(caller.1.is_empty());
        assert!(!caller.2);
        let provider = project(false, true);
        assert!(provider.0.is_empty());
        assert!(provider.1.contains(subject));
        assert!(provider.2);
        let combined = project(true, true);
        assert!(combined.0.contains(subject));
        assert!(combined.1.contains(subject));
        assert!(combined.2);
        let removed = project(false, false);
        assert!(removed.0.is_empty());
        assert!(removed.1.is_empty());
        assert!(!removed.2);
    }
}
