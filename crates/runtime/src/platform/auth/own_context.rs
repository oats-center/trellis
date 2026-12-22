//! Authenticated first-context retrieval for an already admitted runtime.

use crate::platform::webhooks::limits::BoundedLru;
use futures_util::StreamExt as _;
use serde_json::{json, Value};
use sqlx::PgConnection;
use std::{
    future::Future,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use trellis_protocol::{
    sign_admission_context, verify_admission_get, AdmissionContext, SignedAdmissionContext,
    SignedAdmissionGet, ADMISSION_GET_DOMAIN_V1,
};

use super::{
    authorization_sessions::{session_credential, AdmissionIdentity, AdmissionPlan},
    native_projection::NativeInstanceProjection,
    postgres::{AuthError, AuthSettings, PostgresAuthorizationStore},
};

/// Operational-account responder; ordinary clients receive only their exact
/// ephemeral-key-derived publish subject from Callout's complete ACL.
pub(crate) struct OwnContextService {
    subscriber: async_nats::Subscriber,
    metadata: async_nats::Subscriber,
    client: async_nats::Client,
    material: async_nats::jetstream::kv::Store,
    store: Arc<PostgresAuthorizationStore>,
}

/// Read only the last revision of each previously acknowledged catalog.
/// Any absent or unconfirmed key takes the normal acknowledged write path.
/// A short inactivity limit cleans up even when admission is cancelled.
async fn retained_catalogs(
    material: &async_nats::jetstream::kv::Store,
    known: std::collections::HashMap<String, u64>,
) -> std::collections::HashSet<String> {
    use async_nats::jetstream::consumer::{self, AckPolicy, DeliverPolicy};
    let mut confirmed = std::collections::HashSet::new();
    if known.is_empty() {
        return confirmed;
    }
    let prefix = format!("{}api.", material.prefix);
    let probe = async {
        let Ok(reader) = material
            .stream
            .create_consumer(consumer::pull::Config {
                filter_subjects: known.keys().cloned().collect(),
                deliver_policy: DeliverPolicy::LastPerSubject,
                ack_policy: AckPolicy::None,
                headers_only: true,
                inactive_threshold: Duration::from_secs(5),
                ..Default::default()
            })
            .await
        else {
            return;
        };
        if let Ok(mut batch) = reader.fetch().max_messages(known.len()).messages().await {
            while let Some(Ok(message)) = batch.next().await {
                let Ok(info) = message.info() else { break };
                let subject = message.subject.as_str();
                if known.get(subject) == Some(&info.stream_sequence) {
                    if let Some(key) = subject.strip_prefix(&prefix) {
                        confirmed.insert(key.to_owned());
                    }
                }
            }
        }
        let _ = material
            .stream
            .delete_consumer(&reader.cached_info().name)
            .await;
    };
    let _ = tokio::time::timeout(Duration::from_millis(250), probe).await;
    confirmed
}

impl OwnContextService {
    pub(crate) async fn start(
        client: async_nats::Client,
        material: async_nats::jetstream::kv::Store,
        store: Arc<PostgresAuthorizationStore>,
    ) -> Result<Self, AuthError> {
        let subscriber = client
            .queue_subscribe(
                "trellis.auth.admission.*.get",
                "trellis.auth.admission".into(),
            )
            .await
            .map_err(|_| AuthError::Unavailable)?;
        let metadata = client
            .queue_subscribe(
                trellis_protocol::ISSUER_METADATA_SUBJECT,
                "trellis.auth.metadata".into(),
            )
            .await
            .map_err(|_| AuthError::Unavailable)?;
        client.flush().await.map_err(|_| AuthError::Unavailable)?;
        Ok(Self {
            subscriber,
            metadata,
            client,
            material,
            store,
        })
    }

    pub(crate) async fn run(
        mut self,
        shutdown: impl Future<Output = ()> + Send,
    ) -> Result<(), AuthError> {
        tokio::pin!(shutdown);
        let mut requests = tokio::task::JoinSet::new();
        // Scoped to this responder and its broker account. Eviction can
        // cause an extra put but never releases a waiting admission.
        let catalogs = Arc::new(Mutex::new(BoundedLru::<
            String,
            Arc<tokio::sync::Mutex<Option<(Instant, u64)>>>,
        >::new(64)));
        loop {
            tokio::select! {
                _=&mut shutdown=>break,
                completed=requests.join_next(), if !requests.is_empty()=> {
                    match completed {
                        Some(Err(_)) => return Err(AuthError::Unavailable),
                        Some(Ok(Err(_))) => {
                            tracing::warn!("own-context response publication unavailable")
                        }
                        _ => {}
                    }
                }
                message=self.subscriber.next()=> {
                    let Some(message) = message else {
                        return Err(AuthError::Unavailable);
                    };
                    let Some(reply) = message.reply else {
                        continue;
                    };
                    // Never use Auth's operational publish rights as a deputy for
                    // an arbitrary reply destination, including error/overload paths.
                    if message.payload.len() > 4096 {
                        continue;
                    }
                    let Ok(request) =
                        serde_json::from_slice::<SignedAdmissionGet>(&message.payload)
                    else {
                        continue;
                    };
                    let Ok(inbox) = trellis_protocol::admission_inbox_prefix(
                        &request.request.session_public_key,
                    ) else {
                        continue;
                    };
                    if trellis_protocol::admission_get_subject(&request.request.session_public_key)
                        .ok()
                        .as_deref()
                        != Some(message.subject.as_str())
                        || !reply.starts_with(&format!("{inbox}."))
                        || reply.len() > 512
                        || reply.split('.').any(|part| {
                            part.is_empty()
                                || part.contains(['*', '>'])
                                || part.chars().any(char::is_whitespace)
                        })
                    {
                        continue;
                    }
                    if requests.len() >= 32 {
                        continue;
                    }
                    let store = self.store.clone();
                    let client = self.client.clone();
                    let material = self.material.clone();
                    let catalogs = Arc::clone(&catalogs);
                    let received = Instant::now();
                    requests.spawn(async move {
                        let result = store
                            .own_context_with_digest(
                                &message.payload,
                                message.subject.as_str(),
                                reply.as_str(),
                                crate::clock::unix_now(),
                            )
                            .await
                            .and_then(|(response, digest)| {
                                let authority = trellis_protocol::parse_session_authority(
                                    response.response.session_authority.as_bytes(),
                                    trellis_protocol::MAX_SESSION_AUTHORITY_BYTES,
                                )?;
                                let dependencies = authority
                                    .unsigned
                                    .apis
                                    .iter()
                                    .map(|api| ("catalog", api.catalog_snapshot_digest.clone()))
                                    .chain(authority.unsigned.provider_bindings.iter().map(
                                        |binding| {
                                            (
                                                "provider",
                                                binding.provider_certificate_digest.clone(),
                                            )
                                        },
                                    ))
                                    .collect::<Vec<_>>();
                                Ok((serde_json::to_vec(&response)?, digest, dependencies))
                            });
                        // The bootstrap envelope has no signed negative variant.
                        // Failed verification and overload remain transport failures,
                        // never unsigned credential-revocation instructions.
                        let Ok((bytes, digest, dependencies)) = result else {
                            return Ok(());
                        };
                        // Await the exact dependency closure before releasing the
                        // reply. The durable outbox independently repairs crashes.
                        store.publish_issuer_chain(&material).await?;
                        // A remembered put alone is insufficient after a purge.
                        // Compare its stream revision with the latest record for
                        // each exact key, without downloading the catalog bodies.
                        let known = {
                            let mut cache = catalogs
                                .lock()
                                .unwrap_or_else(std::sync::PoisonError::into_inner);
                            dependencies
                                .iter()
                                .filter(|(kind, _)| *kind == "catalog")
                                .filter_map(|(_, key)| {
                                    let (_, rev) = (*cache.get_mut(key)?.try_lock().ok()?)?;
                                    Some((format!("{}api.{key}", material.prefix), rev))
                                })
                                .collect()
                        };
                        let confirmed = retained_catalogs(&material, known).await;
                        for group in dependencies.chunks(4) {
                            let mut pending = futures_util::stream::FuturesUnordered::new();
                            for (kind, key) in group {
                                if *kind == "catalog" && confirmed.contains(key.as_str()) {
                                    continue;
                                }
                                let catalog = (*kind == "catalog").then(|| {
                                    catalogs
                                        .lock()
                                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                                        .get_or_insert_with(key.clone(), Default::default)
                                        .clone()
                                });
                                let (store, material) = (&store, &material);
                                pending.push(async move {
                                    let Some(catalog) = catalog else {
                                        return store
                                            .publish_verification_material(material, kind, key)
                                            .await
                                            .map(|_| ());
                                    };
                                    // A concurrent put may already cover this request.
                                    // Record the start, never the end: an older put
                                    // may already have been evicted before this request.
                                    let mut published = catalog.lock().await;
                                    if published.is_some_and(|(start, _)| start > received) {
                                        return Ok(());
                                    }
                                    let start = Instant::now();
                                    let revision = store
                                        .publish_verification_material(material, kind, key)
                                        .await?;
                                    *published = revision.map(|revision| (start, revision));
                                    Ok(())
                                });
                            }
                            while let Some(result) = pending.next().await {
                                result?;
                            }
                        }
                        store
                            .publish_verification_material(&material, "authority", &digest)
                            .await?;
                        client
                            .publish(reply, bytes.into())
                            .await
                            .map_err(|_| AuthError::Unavailable)
                    });
                }
                message=self.metadata.next()=> {
                    let Some(message) = message else {
                        return Err(AuthError::Unavailable);
                    };
                    let Some(reply) = message.reply else { continue };
                    // NATS admission ACLs restrict this subject to admitted users;
                    // never reflect their unsigned lookup into API/control subjects.
                    if message.payload.is_empty()
                        || message.payload.len() > 4096
                        || reply.len() > 512
                        || !reply.starts_with("_INBOX.")
                        || reply.split('.').count() < 3
                        || reply.split('.').any(|part| {
                            part.is_empty()
                                || part.contains(['*', '>'])
                                || part.chars().any(char::is_whitespace)
                        })
                        || requests.len() >= 32
                    {
                        continue;
                    }
                    let store = self.store.clone();
                    let client = self.client.clone();
                    let material = self.material.clone();
                    requests.spawn(async move {
                        let result = store
                            .issuer_metadata(
                                &message.payload,
                                message.subject.as_str(),
                                reply.as_str(),
                                crate::clock::unix_now(),
                            )
                            .await;
                        let Ok(bytes) = result else { return Ok(()) };
                        // The reply is signed by the current issuer key.
                        store.publish_issuer_chain(&material).await?;
                        client
                            .publish(reply, bytes.into())
                            .await
                            .map_err(|_| AuthError::Unavailable)
                    });
                }
            }
        }
        if let Err(error) = self.subscriber.unsubscribe().await {
            tracing::warn!(%error, "own-context unsubscribe failed during shutdown");
        }
        if let Err(error) = self.metadata.unsubscribe().await {
            tracing::warn!(%error, "own-context metadata unsubscribe failed during shutdown");
        }
        let drained = tokio::time::timeout(Duration::from_secs(2), async {
            while let Some(result) = requests.join_next().await {
                match result {
                    Ok(Ok(_)) => {}
                    Ok(Err(_)) => {
                        tracing::warn!("own-context response publication unavailable");
                    }
                    Err(_) => return Err(AuthError::Unavailable),
                }
            }
            Ok::<(), AuthError>(())
        })
        .await;
        match drained {
            Ok(result) => result,
            Err(_) => {
                requests.abort_all();
                tracing::warn!("own-context shutdown drain timed out; aborting remaining requests");
                Ok(())
            }
        }
    }
}

impl PostgresAuthorizationStore {
    /// Resolve only protocol-selected public verification material, from the
    /// same snapshot as its fresh issuer signature. No caller policy is granted.
    pub(super) async fn issuer_metadata(
        &self,
        bytes: &[u8],
        subject: &str,
        reply: &str,
        now: i64,
    ) -> Result<Vec<u8>, AuthError> {
        use trellis_protocol::{
            sign_issuer_metadata, IssuerMetadata, IssuerMetadataQuery, IssuerMetadataRequest,
            IssuerMetadataResult,
        };
        if bytes.is_empty()
            || bytes.len() > 4096
            || subject != trellis_protocol::ISSUER_METADATA_SUBJECT
            || reply.len() > 512
            || !reply.starts_with("_INBOX.")
            || reply.split('.').count() < 3
            || reply.split('.').any(|part| {
                part.is_empty()
                    || part.contains(['*', '>'])
                    || part.chars().any(char::is_whitespace)
            })
        {
            return Err(AuthError::Denied);
        }
        let request: IssuerMetadataRequest = serde_json::from_slice(bytes)?;
        if request.trellis_instance_id != self.settings.instance_id
            || request.transport_audience != self.settings.account
        {
            return Err(AuthError::Denied);
        }
        self.transaction("issuer_metadata", |tx| {
            let request = request.clone();
            Box::pin(async move {
                let signer = self.current_signer(tx.conn()).await?;
                let issuer = self.current_issuer(tx.conn()).await?;
                let mut response = IssuerMetadata {
                    format: trellis_protocol::ISSUER_METADATA_DOMAIN_V1.into(),
                    issuer_key_id: issuer.key_id,
                    request,
                    request_subject: subject.into(),
                    reply_subject: reply.into(),
                    result: IssuerMetadataResult::Unavailable,
                    issued_at: now,
                    expires_at: now.saturating_add(30),
                };
                // Validate canonical nonce, selectors, scope and routing before SQL.
                response.digest()?;
                let result = match &response.request.query {
                    IssuerMetadataQuery::IssuerKey { key_id } => {
                        match Self::resolve_issuer_in(tx.conn(), key_id).await {
                            Ok(key) => {
                                if key.state == trellis_protocol::AuthorityIssuerState::Active {
                                    Err(AuthError::Denied)
                                } else {
                                    // A rotated-out key keeps its signed overlap for a
                                    // participant that joins after the rotation.
                                    let live_until: Option<i64> = sqlx::query_scalar(
                                        "SELECT retired_at \
                                         FROM trellis_platform.authorization_issuers \
                                         WHERE key_id = $1 AND state = 'retired' AND retired_at > $2",
                                    )
                                    .bind(key_id)
                                    .bind(now)
                                    .fetch_optional(tx.conn())
                                    .await?
                                    .flatten();
                                    Ok(serde_json::to_string(
                                        &trellis_protocol::HistoricalIssuerKey { key, live_until },
                                    )?)
                                }
                            }
                            Err(error) => Err(error),
                        }
                    }
                    IssuerMetadataQuery::CatalogResolve { catalog_digest } => {
                        // The default account uses shared system signatures. Other
                        // workspaces have their own account-bound copies.
                        sqlx::query_scalar::<_, Vec<u8>>(
                            "SELECT signed_bytes FROM trellis_platform.api_verification_snapshots \
                             WHERE snapshot_digest = $1 AND (tenant_id = $2 \
                                OR ($2 = 'default' AND tenant_id = 'system'))",
                        )
                        .bind(catalog_digest)
                        .bind(self.tenant_id())
                        .fetch_optional(tx.conn())
                        .await
                        .map_err(AuthError::from)
                        .and_then(|bytes| bytes.ok_or_else(|| AuthError::NotFound("catalog".into())))
                        .and_then(super::authorization_sessions::signed_text)
                    }
                    IssuerMetadataQuery::AuthorityResolve { context_digest } => {
                        super::rpc_credentials::read_authority(tx.conn(), context_digest)
                            .await
                            .and_then(|value| Ok(serde_json::to_string(&value)?))
                    }
                    IssuerMetadataQuery::AuthorityStatus {
                        authorization_session_id,
                    } => Self::authorization_session_status_in(tx.conn(), authorization_session_id)
                        .await
                        .and_then(|value| Ok(serde_json::to_string(&value)?)),
                    IssuerMetadataQuery::IssuerChain {
                        pinned_key_id,
                        target_key_id,
                    } => super::rpc_credentials::read_chain(tx.conn(), pinned_key_id, target_key_id)
                        .await
                        .and_then(|value| Ok(serde_json::to_string(&value)?)),
                };
                response.result = match result {
                    Ok(payload) => IssuerMetadataResult::Value { payload },
                    Err(AuthError::NotFound(_)) => IssuerMetadataResult::Missing,
                    Err(_) => IssuerMetadataResult::Unavailable,
                };
                match sign_issuer_metadata(response.clone(), &signer) {
                    Ok(signed) => Ok(serde_json::to_vec(&signed)?),
                    Err(_) => {
                        response.result = IssuerMetadataResult::Unavailable;
                        Ok(serde_json::to_vec(&sign_issuer_metadata(
                            response,
                            &signer,
                        )?)?)
                    }
                }
            })
        })
        .await
    }

    pub(super) async fn attachment_registry(
        &self,
        conn: &mut PgConnection,
        plan: &AdmissionPlan,
        authority: &trellis_protocol::UnsignedSessionAuthority,
        desired: &trellis_protocol::TransportAuthorizationV1,
        admitted: &trellis_protocol::TransportAuthorizationV1,
        attachment: &str,
    ) -> Result<Value, AuthError> {
        let mut registry = plan.registry.clone();
        registry["transportAuthorization"] = serde_json::to_value(desired)?;
        registry["admittedTransportAuthorization"] = serde_json::to_value(admitted)?;
        registry["attachmentId"] = Value::String(attachment.into());
        if let Some(native) = plan.native.as_deref() {
            if let Some(bootstrap) = self.native_bootstrap(conn, authority, native).await? {
                registry["authorization"] = bootstrap;
            }
        }
        Ok(registry)
    }

    /// Project the installed participant revision and its committed resources;
    /// never substitute a generated caller descriptor or an empty binding for
    /// a resource that the installed native participant requires.
    pub(super) async fn native_bootstrap(
        &self,
        conn: &mut PgConnection,
        authority: &trellis_protocol::UnsignedSessionAuthority,
        projection: &NativeInstanceProjection,
    ) -> Result<Option<Value>, AuthError> {
        let (deployment, instance, participant) = match &authority.binding {
            trellis_protocol::SessionBinding::Service {
                deployment_id,
                instance_id,
                participant_id,
            }
            | trellis_protocol::SessionBinding::Device {
                deployment_id,
                instance_id,
                participant_id,
            } => (deployment_id, instance_id, participant_id),
            _ => return Ok(None),
        };
        if projection.deployment_id != *deployment
            || projection.participant_id != *participant
            || projection.principal_id != authority.principal_id
        {
            return Err(AuthError::Denied);
        }
        let digest = &projection.participant_digest;
        let resources = &projection.resources;
        if Some(super::postgres::digest(resources)?) != authority.resource_bindings_digest {
            return Err(AuthError::Denied);
        }
        if digest.is_empty() {
            // A waiting service claim, or a deployment whose build no longer
            // answers for an API an administrator replaced: the service sees a
            // digest no build has and submits itself.
            return Ok(Some(json!({
                "participantId":participant,
                "participantDigest":"",
                "resourceRuntime":resources,
                "companion":null
            })));
        }
        let graph = projection.graph(conn).await?;
        let installed = graph
            .packages()
            .values()
            .flat_map(|package| package.participants().values())
            .find(|value| value.identity().as_str() == participant)
            .ok_or(AuthError::Denied)?;
        let runtime: trellis_rs::service::ServiceResourceBindings =
            serde_json::from_value(resources.clone()).map_err(|error| {
                AuthError::Invalid(format!(
                    "invalid committed native resource bindings: {error}"
                ))
            })?;
        for (name, definition) in installed.resources() {
            let name = name.as_str();
            let present = match definition {
                trellis_idl::ResourceDefinition::State { .. } => runtime.state.contains_key(name),
                trellis_idl::ResourceDefinition::Kv { .. } => runtime.kv.contains_key(name),
                trellis_idl::ResourceDefinition::Store { .. } => runtime.store.contains_key(name),
                trellis_idl::ResourceDefinition::Job { .. } => runtime
                    .jobs
                    .as_ref()
                    .is_some_and(|jobs| jobs.queues.contains_key(name)),
                trellis_idl::ResourceDefinition::Consumer { .. }
                | trellis_idl::ResourceDefinition::Webhook { .. } => {
                    runtime.event_consumers.contains_key(name)
                }
            };
            if !present && !definition.optional() {
                return Err(AuthError::Unavailable);
            }
        }
        let companion = if let Some(definition) = installed.companion() {
            let client = format!("trellis.device.{deployment}.companion");
            let grant: Option<String> = sqlx::query_scalar(
                "SELECT i.companion_oauth_grant_id \
                 FROM trellis_platform.instances i \
                 JOIN trellis_platform.oauth_grants g \
                   ON g.oauth_grant_id = i.companion_oauth_grant_id \
                 JOIN trellis_platform.login_sessions l \
                   ON l.login_session_id = g.login_session_id \
                 JOIN trellis_platform.principals p \
                   ON p.principal_id = g.principal_id \
                 WHERE i.instance_id = $1 \
                   AND i.companion_active = TRUE \
                   AND i.companion_json->>'companionRequestId' = $2 \
                   AND g.client_id = $3 \
                   AND g.binding_kind = 'native' \
                   AND g.revoked_at IS NULL \
                   AND g.expires_at > $4 \
                   AND l.revoked_at IS NULL \
                   AND l.expires_at > $4 \
                   AND p.state = 'active' \
                   AND EXISTS ( \
                       SELECT 1 \
                       FROM trellis_platform.oauth_families f \
                       WHERE f.oauth_grant_id = g.oauth_grant_id \
                         AND f.revoked_at IS NULL \
                         AND f.expires_at > $4 \
                   )",
            )
            .bind(instance)
            .bind(definition.request.as_str())
            .bind(&client)
            .bind(authority.issued_at)
            .fetch_optional(&mut *conn)
            .await?
            .flatten();
            grant.map(|grant| {
                json!({
                    "requestId":definition.request.as_str(),
                    "oauthGrantId":grant,
                    "clientId":client,
                    "required":!definition.optional
                })
            })
        } else {
            None
        };
        Ok(Some(json!({
            "participantId":participant,
            "participantDigest":digest,
            "resourceRuntime":runtime,
            "companion":companion
        })))
    }

    /// Verify possession and actual NATS routing before reading any context.
    /// Recheck live policy inside the same snapshot used to sign the reply.
    #[cfg(test)]
    pub(crate) async fn own_context(
        &self,
        bytes: &[u8],
        subject: &str,
        reply: &str,
        now: i64,
    ) -> Result<SignedAdmissionContext, AuthError> {
        self.own_context_with_digest(bytes, subject, reply, now)
            .await
            .map(|(response, _)| response)
    }

    async fn own_context_with_digest(
        &self,
        bytes: &[u8],
        subject: &str,
        reply: &str,
        now: i64,
    ) -> Result<(SignedAdmissionContext, String), AuthError> {
        if bytes.is_empty() || bytes.len() > 4096 {
            return Err(AuthError::Denied);
        }
        let request: SignedAdmissionGet = serde_json::from_slice(bytes)?;
        verify_admission_get(&request, subject, reply, &self.settings.instance_id, now)?;
        self.transaction("own_context", |tx| {
            let request = request.clone();
            Box::pin(async move {
                // Require the exact live attachment and reject a key shared
                // by different active sessions, even across tenant boundaries.
                let record = sqlx::query_as::<_, (String, String, Value, Option<String>, String)>(
                    "SELECT s.authorization_session_id, a.attachment_id, a.transport_policy_json, \
                            s.original_refresh_family_id, a.context_digest \
                     FROM trellis_platform.authorization_sessions s \
                     JOIN trellis_platform.attachments a \
                       ON a.authorization_session_id = s.authorization_session_id \
                     WHERE s.runtime_id = $1 \
                       AND s.session_public_key = $2 \
                       AND a.attachment_id = $3 AND s.tenant_id = $4 \
                       AND s.state = 'active' \
                       AND a.state IN ('pending', 'admitted') \
                       AND NOT EXISTS ( \
                          SELECT 1 FROM trellis_platform.authorization_sessions other \
                          JOIN trellis_platform.attachments b USING (authorization_session_id) \
                          WHERE other.runtime_id = $1 AND other.session_public_key = $2 \
                            AND other.state = 'active' AND b.state IN ('pending', 'admitted') \
                            AND other.authorization_session_id <> s.authorization_session_id \
                       )",
                )
                .bind(&request.request.runtime_id)
                .bind(&request.request.session_public_key)
                .bind(&request.request.attachment_id)
                .bind(self.tenant_id())
                .fetch_optional(tx.conn())
                .await?;
                let (session, attachment, admitted, refresh_family_id, attached_digest) =
                    record.ok_or(AuthError::Denied)?;
                let credential = session_credential(tx.conn(), &session).await?;
                let identity = AdmissionIdentity {
                    credential,
                    refresh_family_id,
                    runtime_id: request.request.runtime_id.clone(),
                    session_public_key: request.request.session_public_key.clone(),
                    inbox_prefix: trellis_protocol::admission_inbox_prefix(
                        &request.request.session_public_key,
                    )?,
                };
                if !reply.starts_with(&format!("{}.", identity.inbox_prefix)) {
                    return Err(AuthError::Denied);
                }
                let (issued, plan) = match self
                    .issue_admission_in_transaction(
                        tx,
                        &identity,
                        Some(&session),
                        Some(&attached_digest),
                        now,
                    )
                    .await?
                {
                    Ok(issued) => issued,
                    Err(error) => return Ok(Err(error)),
                };
                let desired = self
                    .compile_transport(tx.conn(), &plan, &issued.authority.unsigned)
                    .await?;
                let admitted: trellis_protocol::TransportAuthorizationV1 =
                    serde_json::from_value(admitted)?;
                admitted.validate()?;
                let registry = self
                    .attachment_registry(
                        tx.conn(),
                        &plan,
                        &issued.authority.unsigned,
                        &desired,
                        &admitted,
                        &attachment,
                    )
                    .await?;
                let response = sign_admission_context(
                    AdmissionContext {
                        format: ADMISSION_GET_DOMAIN_V1.into(),
                        issuer_key_id: plan.issuer.key_id.clone(),
                        trellis_instance_id: self.settings.instance_id.clone(),
                        transport_audience: self.settings.account.clone(),
                        runtime_id: request.request.runtime_id,
                        request_nonce: request.request.request_nonce,
                        request_subject: subject.into(),
                        reply_subject: reply.into(),
                        session_authority: plan.authority_json,
                        registry,
                        issued_at: now,
                        expires_at: issued
                            .authority
                            .unsigned
                            .expires_at
                            .min(now.saturating_add(30)),
                    },
                    &plan.signer,
                )?;
                Ok(Ok((response, issued.digest)))
            })
        })
        .await?
    }
}

/// The signed bootstrap identifies bounded immutable-material resolution;
/// it never grows with the catalog or the installation's issuer history.
pub(super) async fn admission_registry(
    conn: &mut PgConnection,
    tenant_id: &str,
    issuer: &trellis_protocol::AuthorityIssuerKey,
) -> Result<Value, AuthError> {
    // The sequence of the link that introduced the current signer, not of an
    // announced successor that does not sign yet.
    let sequence: i64 = sqlx::query_scalar(
        "SELECT COALESCE( \
             (SELECT sequence FROM trellis_platform.issuer_rotations \
              WHERE tenant_id = $1 AND next_key_id = $2), \
             0 \
         )",
    )
    .bind(tenant_id)
    .bind(&issuer.key_id)
    .fetch_one(&mut *conn)
    .await?;
    Ok(json!({
        "materialBucket": super::broker::MATERIAL_BUCKET,
        "revocationBucket": super::broker::REVOCATION_BUCKET,
        "issuer": issuer,
        "rotationSequence": sequence.max(0).to_string(),
    }))
}

/// Reject, before anything commits, an authority whose first ContextGet reply
/// could not be delivered. The request's nonce and reply suffix are unknown
/// until then, so reserve the longest reply subject a request may use.
pub(super) fn ensure_first_reply_fits(
    settings: &AuthSettings,
    issuer_key_id: &str,
    authority: &trellis_protocol::UnsignedSessionAuthority,
    authority_json: &str,
    registry: Value,
) -> Result<(), AuthError> {
    const MAXIMUM_REPLY_SUBJECT_BYTES: usize = 512;
    let prefix = &authority.inbox_prefix;
    trellis_protocol::check_admission_context(&AdmissionContext {
        format: ADMISSION_GET_DOMAIN_V1.into(),
        issuer_key_id: issuer_key_id.into(),
        trellis_instance_id: settings.instance_id.clone(),
        transport_audience: settings.account.clone(),
        runtime_id: authority.runtime_id.clone(),
        request_nonce: base64::Engine::encode(
            &base64::engine::general_purpose::URL_SAFE_NO_PAD,
            [0u8; 16],
        ),
        request_subject: trellis_protocol::admission_get_subject(&authority.session_public_key)?,
        reply_subject: format!(
            "{prefix}.{}",
            "x".repeat(MAXIMUM_REPLY_SUBJECT_BYTES.saturating_sub(prefix.len() + 1))
        ),
        session_authority: authority_json.into(),
        registry,
        issued_at: authority.issued_at,
        expires_at: authority
            .expires_at
            .min(authority.issued_at.saturating_add(30)),
    })?;
    Ok(())
}
