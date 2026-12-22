//! The single broker ACL projection of accepted application authority.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::{Arc, Mutex};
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

// Only the signed catalog and its definition's routes are immutable.
// Never cache a caller's effective permissions or transport policy.
pub(super) struct TransportCatalog {
    digest: String,
    snapshot: trellis_protocol::SignedCatalogSnapshot,
    routes: BTreeMap<String, ActionRoute>,
    pub(super) bytes: bytes::Bytes,
}

#[derive(Default)]
pub(super) struct TransportCatalogs(Mutex<VecDeque<Arc<TransportCatalog>>>);

impl TransportCatalogs {
    pub(super) fn get(&self, digest: &str) -> Option<Arc<TransportCatalog>> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .find(|entry| entry.digest == digest)
            .cloned()
    }
}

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
        // Issuance has projected any shared catalogs into this tenant in
        // this same transaction. Fetch all routes and signed snapshots in
        // one round trip. Select the accepted tenant row before the joins:
        // a missing snapshot must never fall back to another tenant.
        let api_ids: Vec<_> = authority
            .apis
            .iter()
            .map(|api| api.api_id.as_str())
            .collect();
        // Pin hits across the SQL await so eviction cannot turn a hit into
        // a miss. Always select the current tenant, revision and issuer.
        let cached: BTreeMap<_, _> = authority
            .apis
            .iter()
            .filter_map(|api| {
                let digest = api.catalog_snapshot_digest.as_str();
                self.transport_catalogs
                    .get(digest)
                    .map(|entry| (digest, entry))
            })
            .collect();
        type RouteRow = (
            String,
            i64,
            i64,
            String,
            String,
            Option<serde_json::Value>,
            Option<Vec<u8>>,
        );
        let rows = sqlx::query_as::<_, RouteRow>(
            "WITH accepted AS ( \
               SELECT DISTINCT ON (api_id) tenant_id, api_id, generation, accepted_revision, definition_digest, actions_json \
               FROM trellis_platform.accepted_apis \
               WHERE api_id = ANY($1) AND tenant_id IN ($2, 'system') \
               ORDER BY api_id, (tenant_id = $2) DESC \
             ) \
             SELECT a.api_id, a.generation, a.accepted_revision, a.definition_digest, \
                    COALESCE(w.snapshot_digest, s.snapshot_digest), \
                    CASE WHEN COALESCE(w.snapshot_digest, s.snapshot_digest) = ANY($4) THEN NULL ELSE a.actions_json END, \
                    CASE WHEN COALESCE(w.snapshot_digest, s.snapshot_digest) = ANY($4) THEN NULL ELSE COALESCE(w.signed_bytes, s.signed_bytes) END \
             FROM accepted a JOIN trellis_platform.api_verification_snapshots s \
               ON s.tenant_id = a.tenant_id AND s.api_id = a.api_id AND s.source_digest IS NULL \
              AND s.generation = a.generation AND s.accepted_revision = a.accepted_revision \
              AND s.issuer_key_id = $3 \
             LEFT JOIN trellis_platform.api_verification_snapshots w \
               ON w.tenant_id = $2 AND w.source_digest = s.snapshot_digest",
        )
        .bind(&api_ids)
        .bind(self.tenant_id())
        .bind(&plan.issuer.key_id)
        .bind(cached.keys().copied().collect::<Vec<_>>())
        .fetch_all(&mut *conn)
        .await?;
        let mut catalogs: BTreeMap<_, _> = rows
            .into_iter()
            .map(
                |(api, generation, revision, definition, digest, actions, bytes)| {
                    (
                        api,
                        (generation, revision, definition, digest, actions, bytes),
                    )
                },
            )
            .collect();
        for reference in &authority.apis {
            let (generation, revision, definition, digest, actions, bytes) = catalogs
                .remove(&reference.api_id)
                .ok_or(AuthError::Denied)?;
            if u64::try_from(generation).ok() != Some(reference.generation.get())
                || u64::try_from(revision).ok() != Some(reference.accepted_revision.get())
                || digest != reference.catalog_snapshot_digest
            {
                return Err(AuthError::Denied);
            }
            let hit = cached.get(digest.as_str());
            let entry = if let Some(entry) = hit {
                Arc::clone(entry)
            } else {
                let bytes = bytes.ok_or(AuthError::Denied)?;
                let snapshot: trellis_protocol::SignedCatalogSnapshot =
                    serde_json::from_slice(&bytes)?;
                if snapshot.digest()? != digest {
                    return Err(AuthError::Denied);
                }
                let mut stored: BTreeMap<String, super::catalog::StoredApiAction> =
                    serde_json::from_value(actions.ok_or(AuthError::Denied)?)?;
                // Older accepted APIs persisted the physical route alongside
                // the action. Rebuild only these unparameterized platform
                // routes on cache fill, leaving signed grants and revisions intact.
                if matches!(
                    reference.api_id.as_str(),
                    "trellis.auth@v1" | "trellis.health@v1"
                ) {
                    for action in stored.values_mut() {
                        if action.identity.kind == ApiSurfaceKind::Event
                            && action.route.subject.starts_with("events.v1.")
                        {
                            action.route.subject = trellis_protocol::derive_event_subject(
                                &reference.api_id,
                                &action.identity.name,
                            )?;
                        }
                    }
                }
                Arc::new(TransportCatalog {
                    digest,
                    snapshot,
                    routes: stored.into_iter().map(|(k, v)| (k, v.route)).collect(),
                    bytes: bytes.into(),
                })
            };
            let catalog = &entry.snapshot;
            let routes = &entry.routes;
            if catalog.trellis_instance_id != self.settings.instance_id
                || catalog.transport_audience != self.settings.account
                || catalog.issuer_key_id != plan.issuer.key_id
                || catalog.api_id != reference.api_id
                || catalog.generation != reference.generation
                || catalog.accepted_revision != reference.accepted_revision
                || catalog.definition_digest != definition
            {
                return Err(AuthError::Denied);
            }
            if hit.is_none() {
                let mut cache = self
                    .transport_catalogs
                    .0
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if !cache.iter().any(|old| old.digest == entry.digest) {
                    if cache.len() >= 64 {
                        cache.pop_front();
                    }
                    cache.push_back(Arc::clone(&entry));
                }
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
            let mut operation_owners = None;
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
                        // All operation directions share the same eligible
                        // deployments. Only Invoke also requires the named
                        // operation in that deployment's implementation.
                        if operation_owners.is_none() {
                            let owners: Vec<(String, Vec<String>)> = sqlx::query_as(
                                "SELECT d.deployment_id, ARRAY( \
                                    SELECT action->>'name' \
                                    FROM jsonb_array_elements(provided->'implemented_actions') action \
                                    WHERE action->>'kind' = 'operation' AND action->>'direction' = 'invoke' \
                                      AND action->>'name' IS NOT NULL \
                                 ) FROM trellis_platform.deployments d \
                                 CROSS JOIN LATERAL jsonb_array_elements(d.binding_json->'providedApis') provided \
                                 WHERE d.tenant_id IN ($3, 'system') AND d.state = 'active' \
                                   AND provided->>'api_id' = $1 AND (provided->>'generation')::BIGINT = $2 \
                                   AND EXISTS (SELECT 1 FROM trellis_platform.instances i \
                                               WHERE i.deployment_id = d.deployment_id AND i.state = 'active')",
                            )
                            .bind(&reference.api_id)
                            .bind(generation)
                            .bind(self.tenant_id())
                            .fetch_all(&mut *conn)
                            .await?;
                            operation_owners = Some(owners);
                        }
                        for (deployment, invoked) in operation_owners.iter().flatten() {
                            if direction == PermissionAction::Invoke
                                && !invoked.contains(&identity.name)
                            {
                                continue;
                            }
                            let base = trellis_protocol::derive_bound_operation_subject(
                                &reference.api_id,
                                deployment,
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
                                        && &provider.deployment_id == deployment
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
                            // Bind the final token to the admitted runtime so no other
                            // publisher can retransmit a signed reading on that route.
                            if subject.starts_with("broadcast.v1.") {
                                let base = subject.strip_suffix(".*").ok_or(AuthError::Denied)?;
                                publish.insert(format!("{base}.{own_runtime}"));
                            } else {
                                publish.insert(subject.clone());
                            }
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
            subscribe.insert(format!("live.v1.data.*.{own_token}.*.*"));
        }
        if responds {
            publish.insert(format!("live.v1.data.{own_token}.*.*.*"));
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
