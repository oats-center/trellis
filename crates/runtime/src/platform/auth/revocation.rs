use super::Administration;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::{AssertSqlSafe, PgConnection};
use trellis_protocol::{SignedSessionRevocation, SESSION_REVOCATION_FORMAT_V1};
use trellis_runtime_apis::{apis::trellis_auth_v1::events, types::AuthSecurityEvent};
use trellis_runtime_support::Failure;

use super::authorization_sessions::{loses_authority, session_credential};
use super::policy::evaluate;
use super::postgres::{
    digest, json, timestamp, AuthError, Mutation, PgTx, PostgresAuthorizationStore,
};

async fn enqueue_attachment_event<D>(
    tx: &mut PgTx<'_>,
    attachment: &str,
    now: i64,
) -> Result<(), AuthError>
where
    D: trellis_rs::client::EventDescriptor<Event = AuthSecurityEvent>,
{
    let (principal, session, tenant_id): (String, String, String) = sqlx::query_as(
        "SELECT s.principal_id, a.authorization_session_id, a.tenant_id \
         FROM trellis_platform.attachments a \
         JOIN trellis_platform.authorization_sessions s \
           ON s.authorization_session_id = a.authorization_session_id \
         WHERE a.attachment_id = $1",
    )
    .bind(attachment)
    .fetch_one(tx.conn())
    .await?;
    let event = AuthSecurityEvent {
        event_id: trellis_protocol::model::IdKind::Event
            .generate()
            .parse()
            .map_err(|_| AuthError::Unavailable)?,
        occurred_at: timestamp(now)?,
        principal_id: Some(principal.parse().map_err(|_| AuthError::Unavailable)?),
        authorization_session_id: Some(session.parse().map_err(|_| AuthError::Unavailable)?),
        attachment_id: Some(attachment.parse().map_err(|_| AuthError::Unavailable)?),
        issuer_key_id: None,
        enforcement: None,
        extra: Default::default(),
    };
    enqueue_effect(
        tx,
        &tenant_id,
        "event",
        &serde_json::json!({
            "subject": D::SUBJECT,
            "descriptor": D::descriptor_identity().map_err(|_| AuthError::Unavailable)?,
            "event": event,
        }),
        None,
        now,
    )
    .await?;
    Ok(())
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) enum EnforcementScope {
    Principal(String),
    Role(String),
    Capability(String),
    Api(String),
    Client(String),
    OidcProvider(String),
    Login(String),
    Grant(String),
    Identity(String),
    Deployment(String),
    Issuer(String),
    Session(String),
    All,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Attachment {
    pub(crate) attachment_id: String,
    pub(crate) server_id: String,
    pub(crate) broker_client_id: u64,
    pub(crate) authorization_session_id: String,
    pub(crate) context_digest: String,
    pub(crate) ephemeral_nkey: String,
    pub(crate) broker_user_nkey: String,
    pub(crate) transport_policy_digest: String,
}

#[derive(Clone, Debug)]
pub(crate) struct PendingEffect {
    pub(crate) tenant_id: String,
    pub(crate) action_id: String,
    pub(crate) kind: String,
    pub(crate) payload: Value,
    pub(crate) claim_token: String,
    pub(crate) attempts: u64,
}

pub(super) async fn enqueue_scope(
    tx: &mut PgTx<'_>,
    tenant_id: &str,
    scope: &EnforcementScope,
    now: i64,
) -> Result<String, AuthError> {
    let work = trellis_protocol::model::IdKind::EnforcementWork.generate();
    let encoded = serde_json::to_value(scope)?;
    // Work naming one credential or identity takes the targeted lane, so a
    // revocation never waits behind a scan of every session.
    let (kind, lane): (&str, i32) = match scope {
        EnforcementScope::Principal(_) => ("principal", 0),
        EnforcementScope::Login(_) => ("login", 0),
        EnforcementScope::Grant(_) => ("grant", 0),
        EnforcementScope::Identity(_) => ("identity", 0),
        EnforcementScope::Deployment(_) => ("deployment", 0),
        EnforcementScope::Session(_) => ("session", 0),
        EnforcementScope::Role(_) => ("role", 1),
        EnforcementScope::Capability(_) => ("capability", 1),
        EnforcementScope::Api(_) => ("api", 1),
        EnforcementScope::Client(_) => ("client", 1),
        EnforcementScope::OidcProvider(_) => ("oidcProvider", 1),
        EnforcementScope::Issuer(_) => ("issuer", 1),
        EnforcementScope::All => ("all", 1),
    };
    sqlx::query(
        "INSERT INTO trellis_platform.enforcement_work ( \
            work_id, tenant_id, scope_kind, scope_key, scope_json, \
            lane, state, next_attempt_at, created_at \
         ) VALUES ($1, $2, $3, $4, $5, $6, 'queued', $7, $7)",
    )
    .bind(&work)
    .bind(tenant_id)
    .bind(kind)
    .bind(digest(scope)?)
    .bind(encoded)
    .bind(lane)
    .bind(now)
    .execute(tx.conn())
    .await?;
    tx.mark_work_queued();
    Ok(work)
}

/// How long a caller that revoked its own session waits for the signed
/// revocation and the kick that follows it, so it can receive and verify the
/// reply. Auth refuses the session from the cutoff; other providers learn it
/// when the revocation publishes.
const SELF_REVOCATION_GRACE_SECONDS: i64 = 5;

/// How often an enforcement page that keeps failing the same way is logged.
const STUCK_LOG_INTERVAL_SECONDS: i64 = 3_600;

/// How long an effect set aside by [`PostgresAuthorizationStore::set_aside_effect`]
/// is kept for inspection: 30 days.
pub(crate) const SET_ASIDE_RETENTION_SECONDS: i64 = 30 * 86_400;

/// A caller whose own request retires its session gets the reply before its
/// revocation reaches it: verifying that reply reads material over the same
/// connection and rejects a reply to a session it already knows is revoked.
/// Only the caller's session waits, and only when the scope covers it.
pub(super) async fn defer_caller_enforcement(
    conn: &mut PgConnection,
    session: &str,
    scope: &EnforcementScope,
    now: i64,
) -> Result<(), AuthError> {
    let (clause, key) = session_scope(scope);
    let sql = format!(
        "UPDATE trellis_platform.authorization_sessions AS s \
         SET enforce_not_before = $2 \
         WHERE s.authorization_session_id = $3 AND ({clause})"
    );
    sqlx::query(AssertSqlSafe(sql))
        .bind(key)
        .bind(now + SELF_REVOCATION_GRACE_SECONDS)
        .bind(session)
        .execute(&mut *conn)
        .await?;
    Ok(())
}

pub(super) async fn enqueue_effect(
    tx: &mut PgTx<'_>,
    tenant_id: &str,
    kind: &str,
    payload: &Value,
    predecessor: Option<&str>,
    now: i64,
) -> Result<String, AuthError> {
    // The predecessor is part of the identity: an identical payload queued
    // behind a different predecessor is a separate action, never a dropped edge.
    let action = digest(&(kind, payload, predecessor))?;
    // Only a repeated action is skipped; any other rejected row is an error.
    sqlx::query(
        "INSERT INTO trellis_platform.post_commit_actions ( \
            action_id, tenant_id, kind, payload_json, created_at, \
            next_attempt_at, predecessor_action_id \
         ) VALUES ($1, $2, $3, $4, $5, $5, $6) \
         ON CONFLICT (action_id) DO NOTHING",
    )
    .bind(&action)
    .bind(tenant_id)
    .bind(kind)
    .bind(payload)
    .bind(now)
    .bind(predecessor)
    .execute(tx.conn())
    .await?;
    tx.mark_work_queued();
    Ok(action)
}

pub(super) async fn retire_session(
    store: &PostgresAuthorizationStore,
    tx: &mut PgTx<'_>,
    session: &str,
    reason: &str,
    hard: bool,
    work: Option<&str>,
    now: i64,
) -> Result<bool, AuthError> {
    // A root administrator or the installation-wide enforcement worker may
    // retire a workspace session. Sign for the session's account in either case.
    let row = sqlx::query_as::<_, (String, i64, Option<i64>, String, String, String)>(
        "SELECT s.state, s.latest_context_expiry, s.enforce_not_before, s.tenant_id, \
                COALESCE(t.instance_id, $2), COALESCE(t.nats_account_public_key, $3) \
         FROM trellis_platform.authorization_sessions s \
         JOIN trellis_platform.tenants t ON t.tenant_id = s.tenant_id \
         WHERE s.authorization_session_id = $1",
    )
    .bind(session)
    .bind(&store.settings.instance_id)
    .bind(&store.settings.account)
    .fetch_optional(tx.conn())
    .await?;
    let Some((
        state,
        latest,
        enforce_not_before,
        session_tenant_id,
        trellis_instance_id,
        transport_audience,
    )) = row
    else {
        return Err(AuthError::NotFound(format!("no session {session}")));
    };
    if state != "active" {
        return Ok(false);
    }
    let signer = store.current_signer(tx.conn()).await?;
    let issuer = store.current_issuer(tx.conn()).await?;
    let maximum = latest.saturating_add(i64::from(store.settings.clock_skew_seconds));
    // The cutoff is the authoritative commit time. Mirror retention includes
    // the accepted skew, but clock skew never postpones an explicit deny.
    let statement = SignedSessionRevocation {
        format: SESSION_REVOCATION_FORMAT_V1.into(),
        issuer_key_id: issuer.key_id.clone(),
        trellis_instance_id,
        transport_audience,
        authorization_session_id: session.into(),
        effective_cutoff: now,
        reason: reason.into(),
        issued_at: now,
        latest_context_expiry: maximum.max(now),
        extensions: Default::default(),
        critical: vec![],
        signature: String::new(),
    }
    .sign(&signer)?;
    let signed_bytes = json(&statement)?.into_bytes();
    sqlx::query(
        "UPDATE trellis_platform.authorization_sessions \
         SET state = $1, \
             retired_at = $2, \
             revocation_cutoff = $2, \
             revocation_reason = $3, \
             revocation_mode = $4, \
             revocation_issuer_key_id = $5, \
             revocation_signed_bytes = $6, \
             revocation_latest_context_expiry = $7, \
             revocation_created_at = $2, \
             revision = revision + 1 \
         WHERE authorization_session_id = $8 AND state = 'active'",
    )
    .bind(if hard { "revoked" } else { "superseded" })
    .bind(now)
    .bind(reason)
    .bind(if hard { "hard" } else { "reduction" })
    .bind(&issuer.key_id)
    .bind(&signed_bytes)
    .bind(statement.latest_context_expiry)
    .bind(session)
    .execute(tx.conn())
    .await?;
    let publication = enqueue_effect(
        tx,
        &session_tenant_id,
        "session_revoke",
        &serde_json::json!({
            "authorizationSessionId": session,
            "retentionDeadline": statement.latest_context_expiry
        }),
        None,
        now,
    )
    .await?;
    // Kicks follow the publication, so deferring it defers them too.
    sqlx::query(
        "UPDATE trellis_platform.post_commit_actions \
         SET next_attempt_at = GREATEST(next_attempt_at, $2) \
         WHERE action_id = $1",
    )
    .bind(&publication)
    .bind(enforce_not_before.unwrap_or(now))
    .execute(tx.conn())
    .await?;
    let attachments: Vec<(String, String, i64)> = sqlx::query_as(
        "SELECT attachment_id, server_id, broker_client_id \
         FROM trellis_platform.attachments \
         WHERE authorization_session_id = $1 \
           AND state IN ('pending', 'admitted') \
         ORDER BY attachment_id",
    )
    .bind(session)
    .fetch_all(tx.conn())
    .await?;
    for (attachment, server, client) in attachments {
        let client_u64 = u64::try_from(client).map_err(|_| AuthError::Unavailable)?;
        let action = enqueue_effect(
            tx,
            &session_tenant_id,
            "kick",
            &serde_json::json!({
                "attachmentId": attachment,
                "serverId": server,
                "brokerClientId": client_u64,
                "authorizationSessionId": session
            }),
            Some(&publication),
            now,
        )
        .await?;
        sqlx::query(
            "UPDATE trellis_platform.post_commit_actions \
             SET enforcement_work_id = $1 \
             WHERE action_id = $2",
        )
        .bind(work)
        .bind(&action)
        .execute(tx.conn())
        .await?;
        if let Some(work) = work {
            sqlx::query(
                "UPDATE trellis_platform.enforcement_work \
                 SET pending_kicks = pending_kicks + 1 \
                 WHERE work_id = $1",
            )
            .bind(work)
            .execute(tx.conn())
            .await?;
        }
    }
    Ok(true)
}

fn session_scope(scope: &EnforcementScope) -> (&'static str, Option<&str>) {
    // Every cursor scans an indexed, stable session ID. Capability and API
    // scopes use GIN-indexed TEXT[] columns; no trigger tables needed.
    match scope {
        EnforcementScope::Principal(key) => ("s.principal_id = $1", Some(key)),
        EnforcementScope::Login(key) => (
            "s.oauth_grant_id IN ( \
                SELECT oauth_grant_id FROM trellis_platform.oauth_grants \
                WHERE login_session_id = $1 \
             )",
            Some(key),
        ),
        EnforcementScope::Grant(key) => ("s.oauth_grant_id = $1", Some(key)),
        EnforcementScope::Identity(key) => ("s.identity_key_id = $1", Some(key)),
        EnforcementScope::Client(key) => (
            "s.oauth_grant_id IN ( \
                SELECT oauth_grant_id FROM trellis_platform.oauth_grants \
                WHERE client_id = $1 \
             )",
            Some(key),
        ),
        EnforcementScope::OidcProvider(key) => (
            "s.oauth_grant_id IN ( \
                SELECT g.oauth_grant_id \
                FROM trellis_platform.oauth_grants g \
                JOIN trellis_platform.login_sessions l ON l.login_session_id = g.login_session_id \
                WHERE l.provider_id = $1 \
             )",
            Some(key),
        ),
        EnforcementScope::Role(key) => (
            "(s.principal_id IN ( \
                SELECT principal_id FROM trellis_platform.role_assignments \
                WHERE role_id = $1 \
             ) OR s.oauth_grant_id IN ( \
                SELECT g.oauth_grant_id \
                FROM trellis_platform.oauth_grants g \
                JOIN trellis_platform.login_sessions l ON l.login_session_id = g.login_session_id \
                JOIN trellis_platform.oidc_providers o ON o.provider_id = l.provider_id \
                WHERE EXISTS ( \
                    SELECT 1 FROM jsonb_array_elements(o.role_mappings_json) m \
                    WHERE (m->'roles') @> to_jsonb(ARRAY[$1]::text[]) \
                       OR m->>'roleId' = $1 \
                ) \
             ))",
            Some(key),
        ),
        EnforcementScope::Capability(key) => {
            ("s.approved_capability_ids @> ARRAY[$1]::text[]", Some(key))
        }
        EnforcementScope::Api(key) => (
            "EXISTS ( \
                SELECT 1 FROM trellis_platform.session_authorities a \
                WHERE a.authorization_session_id = s.authorization_session_id \
                  AND a.api_ids @> ARRAY[$1]::text[] \
             )",
            Some(key),
        ),
        EnforcementScope::Deployment(key) => (
            "s.identity_key_id IN ( \
                SELECT identity_key_id FROM trellis_platform.instances \
                WHERE deployment_id = $1 AND identity_key_id IS NOT NULL \
             )",
            Some(key),
        ),
        // A user session may have been admitted with an admission the key
        // signed, so any authority from it retires the session. A service or
        // device admits with its own key, which the issuer key cannot forge, so
        // only current authority from the key does. Two issuers can sign in
        // the same second. The rotation sequence orders them, with the
        // original signer preceding every recorded successor.
        EnforcementScope::Issuer(key) => (
            "EXISTS ( \
                SELECT 1 FROM trellis_platform.session_authorities a \
                WHERE a.authorization_session_id = s.authorization_session_id \
                  AND a.issuer_key_id = $1 \
             ) AND ( \
                s.credential_kind = 'oauthGrant' \
                OR ( \
                    SELECT a.issuer_key_id FROM trellis_platform.session_authorities a \
                    LEFT JOIN trellis_platform.issuer_rotations r \
                      ON r.tenant_id = a.tenant_id AND r.next_key_id = a.issuer_key_id \
                    WHERE a.authorization_session_id = s.authorization_session_id \
                    ORDER BY r.sequence DESC NULLS LAST LIMIT 1 \
                ) = $1 \
             )",
            Some(key),
        ),
        EnforcementScope::Session(key) => ("s.authorization_session_id = $1", Some(key)),
        EnforcementScope::All => ("$1::text IS NULL", None),
    }
}

impl PostgresAuthorizationStore {
    /// Verify the CONNECT credential and commit the exact admitted ACL with its
    /// logical authority before returning anything that can admit the socket.
    pub(crate) async fn admit_connection(
        &self,
        credential: &[u8],
        ephemeral_nkey: &str,
        broker_user_nkey: &str,
        (server_id, broker_client_id, nonce): (&str, u64, &str),
        now: i64,
    ) -> Result<(Attachment, trellis_protocol::TransportAuthorizationV1), AuthError> {
        if nonce.is_empty()
            || credential.is_empty()
            || credential.len() > 64 * 1024
            || broker_client_id == 0
        {
            return Err(AuthError::Denied);
        }
        let (kind, key) = nkeys::from_public_key(ephemeral_nkey).map_err(|_| AuthError::Denied)?;
        if nkeys::KeyPairType::from(kind) != nkeys::KeyPairType::User {
            return Err(AuthError::Denied);
        }
        use base64::Engine as _;
        let public = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(key);
        let inbox = trellis_protocol::admission_inbox_prefix(&public)?;
        let selector: Value = serde_json::from_slice(credential)?;
        let broker_client_id_i64 =
            i64::try_from(broker_client_id).map_err(|_| AuthError::Denied)?;
        self.transaction("admit_connection", |tx| {
            let selector = selector.clone();
            let inbox = inbox.clone();
            Box::pin(async move {
                let identity = match selector
                    .pointer("/credential/format")
                    .and_then(Value::as_str)
                {
                    Some(trellis_protocol::OAUTH_ADMISSION_FORMAT_V1) => {
                        self.oauth_admission_identity_in(
                            tx.conn(),
                            credential,
                            ephemeral_nkey,
                            &inbox,
                            now,
                        )
                        .await?
                    }
                    Some(trellis_protocol::PROVISIONED_ADMISSION_FORMAT_V1) => {
                        self.provisioned_admission_identity_in(
                            tx.conn(),
                            credential,
                            ephemeral_nkey,
                            &inbox,
                            now,
                        )
                        .await?
                    }
                    _ => return Err(AuthError::Denied),
                };
                let (issued, plan) = match self
                    .issue_admission_in_transaction(tx, &identity, None, None, now)
                    .await?
                {
                    Ok(issued) => issued,
                    Err(error) => return Ok(Err(error)),
                };
                let policy = self
                    .compile_transport(tx.conn(), &plan, &issued.authority.unsigned)
                    .await?;
                let attachment = Attachment {
                    attachment_id: trellis_protocol::admission_attachment_id(
                        ephemeral_nkey,
                        nonce.as_bytes(),
                    ),
                    server_id: server_id.into(),
                    broker_client_id,
                    authorization_session_id: issued
                        .authority
                        .unsigned
                        .authorization_session_id
                        .clone(),
                    context_digest: issued.digest,
                    ephemeral_nkey: ephemeral_nkey.into(),
                    broker_user_nkey: broker_user_nkey.into(),
                    transport_policy_digest: policy.digest()?,
                };
                // Check the complete signed bootstrap response before admitting a
                // socket. An oversized resource/catalog projection rolls back both
                // authority issuance and attachment creation, not just ContextGet.
                let registry = self
                    .attachment_registry(
                        tx.conn(),
                        &plan,
                        &issued.authority.unsigned,
                        &policy,
                        &policy,
                        &attachment.attachment_id,
                    )
                    .await?;
                super::own_context::ensure_first_reply_fits(
                    &self.settings,
                    &plan.issuer.key_id,
                    &issued.authority.unsigned,
                    &plan.authority_json,
                    registry,
                )?;
                sqlx::query(
                    "INSERT INTO trellis_platform.attachments ( \
                        attachment_id, tenant_id, server_id, broker_client_id, \
                        authorization_session_id, context_digest, ephemeral_nkey, \
                        broker_user_nkey, transport_policy_digest, transport_policy_json, \
                        state, created_at, admitted_at \
                     ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, 'admitted', $11, $11)",
                )
                .bind(&attachment.attachment_id)
                .bind(self.tenant_id())
                .bind(&attachment.server_id)
                .bind(broker_client_id_i64)
                .bind(&attachment.authorization_session_id)
                .bind(&attachment.context_digest)
                .bind(&attachment.ephemeral_nkey)
                .bind(broker_user_nkey)
                .bind(&attachment.transport_policy_digest)
                .bind(serde_json::to_value(&policy)?)
                .bind(now)
                .execute(tx.conn())
                .await?;
                enqueue_attachment_event::<events::ConnectionsOpened>(
                    tx,
                    &attachment.attachment_id,
                    now,
                )
                .await?;
                super::instances::seen(tx.conn(), &attachment.authorization_session_id, now)
                    .await?;
                Ok(Ok((attachment, policy)))
            })
        })
        .await?
    }

    /// A disconnect closes only the exact server/CID/key association. A reused
    /// broker CID belonging to another ephemeral key is never affected.
    pub(crate) async fn disconnect_attachment(
        &self,
        server: &str,
        cid: u64,
        nkey: &str,
        now: i64,
    ) -> Result<(), AuthError> {
        let cid_i64 = i64::try_from(cid).map_err(|_| AuthError::Denied)?;
        self.transaction("disconnect_attachment", |tx| {
            Box::pin(async move {
                let closed: Option<(String, String)> = sqlx::query_as(
                    "UPDATE trellis_platform.attachments \
                 SET state = 'closed', closed_at = $1 \
                 WHERE server_id = $2 AND broker_client_id = $3 \
                   AND (broker_user_nkey = $4 OR $4 = 'trellis.auth.v1:' || attachment_id) \
                   AND state IN ('pending', 'admitted') \
                 RETURNING attachment_id, authorization_session_id",
                )
                .bind(now)
                .bind(server)
                .bind(cid_i64)
                .bind(nkey)
                .fetch_optional(tx.conn())
                .await?;
                if let Some((attachment, session)) = closed {
                    enqueue_attachment_event::<events::ConnectionsClosed>(tx, &attachment, now)
                        .await?;
                    super::instances::seen(tx.conn(), &session, now).await?;
                }
                Ok(())
            })
        })
        .await
    }

    /// One bounded page commits retirements, effects and its cursor atomically.
    /// A crashed transaction replays its page; a committed page resumes by ID.
    pub(crate) async fn enforce_next_page(&self, now: i64) -> Result<Option<String>, AuthError> {
        let mut selected = None;
        match self.enforce_page(now, &mut selected).await {
            Err(error) if error.storage_failure() == Failure::Permanent => {
                // A page that fails the same way every time must not hold back
                // the enforcement work queued after it. It is tried again in a
                // minute, since its sessions still need enforcing, and marked
                // stuck until a page succeeds, for the Auth health check. The
                // error is logged when the work first fails, then hourly.
                let Some(work) = selected else {
                    tracing::error!(%error, "Auth enforcement page failed");
                    return Ok(None);
                };
                match self.mark_stuck(&work, &error.to_string(), now).await? {
                    Some((since, true)) => tracing::error!(
                        work_id = %work,
                        stuck_since = since,
                        %error,
                        "Auth enforcement page failed; its work runs again every minute \
                        and this is logged hourly while it fails"
                    ),
                    Some((_, false)) => tracing::debug!(
                        work_id = %work,
                        %error,
                        "Auth enforcement page failed again"
                    ),
                    None => tracing::debug!(
                        work_id = %work,
                        %error,
                        "Auth enforcement page failed, and its work has finished since"
                    ),
                }
                Ok(Some(work))
            }
            result => result,
        }
    }

    /// Marks the work whose page failed stuck, while it is still queued or
    /// running, and puts its next attempt a minute out. Returns since when it
    /// is stuck and whether to log the error now.
    ///
    /// The failed page rolled back, so `work` is the row it selected; the
    /// queue can change before this runs, so this never selects again.
    pub(super) async fn mark_stuck(
        &self,
        work: &str,
        reason: &str,
        now: i64,
    ) -> Result<Option<(i64, bool)>, AuthError> {
        self.transaction("mark_stuck_enforcement", |tx| {
            Box::pin(async move {
                let row: Option<(i64, bool)> = sqlx::query_as(
                    "UPDATE trellis_platform.enforcement_work \
                 SET next_attempt_at = $1 + 60, \
                     stuck_since = COALESCE(stuck_since, $1), \
                     stuck_error = $2, \
                     stuck_logged_at = CASE \
                         WHEN stuck_logged_at IS NULL OR stuck_logged_at <= $1 - $3 \
                         THEN $1 ELSE stuck_logged_at END \
                 WHERE work_id = $4 AND state IN ('queued', 'running') \
                 RETURNING stuck_since, stuck_logged_at = $1",
                )
                .bind(now)
                .bind(reason)
                .bind(STUCK_LOG_INTERVAL_SECONDS)
                .bind(work)
                .fetch_optional(tx.conn())
                .await?;
                Ok(row)
            })
        })
        .await
    }

    /// Enforcement work whose pages fail in a way trying again cannot fix,
    /// longest stuck first, at most `limit`: its ID, since when, and the latest
    /// error.
    pub(crate) async fn stuck_enforcement(
        &self,
        limit: usize,
    ) -> Result<Vec<(String, i64, String)>, AuthError> {
        let rows: Vec<(String, i64, String)> = sqlx::query_as(
            "SELECT work_id, stuck_since, COALESCE(stuck_error, '') \
             FROM trellis_platform.enforcement_work \
             WHERE stuck_since IS NOT NULL AND state IN ('queued', 'running') \
             ORDER BY stuck_since, work_id \
             LIMIT $1",
        )
        .bind(i64::try_from(limit).unwrap_or(i64::MAX))
        .fetch_all(self.pool())
        .await?;
        Ok(rows)
    }

    /// Effects and event publications set aside because trying again cannot
    /// make them succeed, newest first, at most `limit`: their kind, when, and
    /// the error.
    pub(crate) async fn set_aside_effects(
        &self,
        limit: usize,
    ) -> Result<Vec<(String, i64, String)>, AuthError> {
        let rows: Vec<(String, i64, String)> = sqlx::query_as(
            "SELECT kind, failed_at, COALESCE(last_error, '') \
             FROM trellis_platform.post_commit_actions \
             WHERE failed_at IS NOT NULL \
             ORDER BY failed_at DESC, action_id \
             LIMIT $1",
        )
        .bind(i64::try_from(limit).unwrap_or(i64::MAX))
        .fetch_all(self.pool())
        .await?;
        Ok(rows)
    }

    /// Enforces the next eligible page. `selected` names the work it picked,
    /// even when the page then fails and rolls back.
    pub(super) async fn enforce_page(
        &self,
        now: i64,
        selected: &mut Option<String>,
    ) -> Result<Option<String>, AuthError> {
        let picked = std::sync::Arc::new(std::sync::Mutex::new(None::<String>));
        let picked_for_tx = std::sync::Arc::clone(&picked);
        let result = self
            .transaction("enforce_page", |tx| {
                let picked = std::sync::Arc::clone(&picked_for_tx);
                Box::pin(async move {
                    let next: Option<(String, Value, Option<String>, Option<i64>)> =
                        sqlx::query_as(
                            "SELECT work_id, scope_json, cursor, stuck_since \
                             FROM trellis_platform.enforcement_work \
                             WHERE state IN ('queued', 'running') \
                               AND next_attempt_at <= $1 \
                             ORDER BY lane, created_at, work_id \
                             LIMIT 1 \
                             FOR UPDATE SKIP LOCKED",
                        )
                        .bind(now)
                        .fetch_optional(tx.conn())
                        .await?;
                    let Some((work, encoded, cursor, stuck_since)) = next else {
                        return Ok(None);
                    };
                    if let Ok(mut guard) = picked.lock() {
                        *guard = Some(work.clone());
                    }
                    let scope: EnforcementScope = serde_json::from_value(encoded)?;
                    let (predicate, key) = session_scope(&scope);
                    let sql = format!(
                        "SELECT s.authorization_session_id \
                         FROM trellis_platform.authorization_sessions s \
                         WHERE s.state = 'active' \
                           AND ({predicate}) \
                           AND s.authorization_session_id > $2 \
                         ORDER BY s.authorization_session_id \
                         LIMIT $3"
                    );
                    let sessions: Vec<String> = sqlx::query_scalar(AssertSqlSafe(sql))
                        .bind(key)
                        .bind(cursor.as_deref().unwrap_or(""))
                        .bind(i64::try_from(self.settings.enforcement_page_size).unwrap_or(128))
                        .fetch_all(tx.conn())
                        .await?;
                    let scope_hard = matches!(
                        scope,
                        EnforcementScope::Session(_) | EnforcementScope::Issuer(_)
                    );
                    let mut retired: i64 = 0;
                    for session in &sessions {
                        // An explicit session or issuer cutoff is unconditional.
                        // Reading policy here can abort the transaction and mask
                        // a retryable conflict behind the next SQL statement.
                        let hard = if scope_hard {
                            true
                        } else {
                            let cred = session_credential(tx.conn(), session).await?;
                            match evaluate(tx.conn(), &cred, now).await {
                                Ok(current) => {
                                    if current.required_missing.is_empty()
                                        && !loses_authority(tx.conn(), session, &current, now)
                                            .await?
                                    {
                                        continue;
                                    }
                                    false
                                }
                                Err(AuthError::Denied | AuthError::NotFound(_)) => true,
                                Err(AuthError::RequiredMissing) => false,
                                Err(error) => return Err(error),
                            }
                        };
                        if retire_session(
                            self,
                            tx,
                            session,
                            if hard {
                                "hard_revocation"
                            } else {
                                "policy_reduction"
                            },
                            hard,
                            Some(&work),
                            now,
                        )
                        .await?
                        {
                            retired += 1;
                        }
                    }
                    let completed = sessions.len() < self.settings.enforcement_page_size;
                    let next_state = if completed { "completed" } else { "running" };
                    sqlx::query(
                        "UPDATE trellis_platform.enforcement_work \
                         SET state = $1, \
                             cursor = COALESCE($2, cursor), \
                             scanned_sessions = scanned_sessions + $3, \
                             retired_sessions = retired_sessions + $4, \
                             completed_at = CASE WHEN $1 = 'completed' THEN $5 END, \
                             stuck_since = NULL, \
                             stuck_error = NULL, \
                             stuck_logged_at = NULL \
                         WHERE work_id = $6",
                    )
                    .bind(next_state)
                    .bind(sessions.last().map(String::as_str))
                    .bind(i64::try_from(sessions.len()).unwrap_or(0))
                    .bind(retired)
                    .bind(now)
                    .bind(&work)
                    .execute(tx.conn())
                    .await?;
                    Ok(Some((work, stuck_since)))
                })
            })
            .await;
        if let Ok(guard) = picked.lock() {
            *selected = guard.clone();
        }
        let page = result?;
        if let Some((work, Some(since))) = &page {
            tracing::info!(
                work_id = %work,
                stuck_since = since,
                "Auth enforcement page succeeded; its work is no longer stuck"
            );
        }
        Ok(page.map(|(work, _)| work))
    }

    /// Claim leases prevent duplicate workers from acknowledging each other's
    /// work. A successor action is claimable only after its predecessor commits.
    pub(crate) async fn claim_effects(
        &self,
        limit: usize,
        now: i64,
        lease_seconds: u32,
        events: bool,
    ) -> Result<Vec<PendingEffect>, AuthError> {
        if !(1..=256).contains(&limit) || lease_seconds == 0 {
            return Err(AuthError::Invalid("invalid effect claim bounds".into()));
        }
        self.transaction("claim_effects", |tx| {
            Box::pin(async move {
                // Lease the locked rows in one statement. A claim is fenced by
                // (action_id, claim_token), so a batch can share one fresh token.
                // UPDATE RETURNING does not preserve the queue's priority order.
                let claim_token = trellis_protocol::model::IdKind::Owner.generate();
                let rows: Vec<(String, String, String, Value, i64)> = sqlx::query_as(
                    "WITH ready AS ( \
                 SELECT action_id \
                 FROM trellis_platform.post_commit_actions a \
                 WHERE next_attempt_at <= $1 \
                   AND failed_at IS NULL \
                   AND ((kind = 'event') = $3) \
                   AND (claimed_until IS NULL OR claimed_until <= $1) \
                   AND (predecessor_action_id IS NULL \
                        OR NOT EXISTS ( \
                            SELECT 1 FROM trellis_platform.post_commit_actions p \
                            WHERE p.action_id = a.predecessor_action_id \
                              AND p.failed_at IS NULL \
                        )) \
                 ORDER BY created_at, action_id \
                 LIMIT $2 \
                 FOR UPDATE SKIP LOCKED \
                 ), leased AS ( \
                   UPDATE trellis_platform.post_commit_actions AS a \
                   SET claimed_until = $4, claim_token = $5 \
                   FROM ready WHERE a.action_id = ready.action_id \
                   RETURNING a.action_id, a.tenant_id, a.kind, a.payload_json, a.attempts, a.created_at \
                 ) \
                 SELECT action_id, tenant_id, kind, payload_json, attempts FROM leased \
                 ORDER BY created_at, action_id",
                )
                .bind(now)
                .bind(i64::try_from(limit).unwrap_or(256))
                .bind(events)
                .bind(now.saturating_add(i64::from(lease_seconds)))
                .bind(&claim_token)
                .fetch_all(tx.conn())
                .await?;
                let mut effects = Vec::with_capacity(rows.len());
                for (action_id, tenant_id, kind, payload, attempts) in rows {
                    effects.push(PendingEffect {
                        tenant_id,
                        action_id,
                        kind,
                        payload,
                        claim_token: claim_token.clone(),
                        attempts: u64::try_from(attempts).unwrap_or(0),
                    });
                }
                Ok(effects)
            })
        })
        .await
    }

    /// False leaves expired or superseded work untouched for its next owner.
    pub(crate) async fn complete_effect(
        &self,
        effect: &PendingEffect,
        now: i64,
    ) -> Result<bool, AuthError> {
        self.transaction("complete_effect", |tx| {
            Box::pin(async move {
                let work: Option<(Option<String>,)> = sqlx::query_as(
                    "SELECT enforcement_work_id \
                 FROM trellis_platform.post_commit_actions \
                 WHERE action_id = $1 AND claim_token = $2 AND claimed_until > $3",
                )
                .bind(&effect.action_id)
                .bind(&effect.claim_token)
                .bind(now)
                .fetch_optional(tx.conn())
                .await?;
                let Some((work,)) = work else {
                    return Ok(false);
                };
                if effect.kind == "kick" {
                    if let Some(attachment) = effect.payload["attachmentId"].as_str() {
                        if sqlx::query(
                            "UPDATE trellis_platform.attachments \
                         SET state = 'closed', closed_at = $1 \
                         WHERE attachment_id = $2 AND state != 'closed'",
                        )
                        .bind(now)
                        .bind(attachment)
                        .execute(tx.conn())
                        .await?
                        .rows_affected()
                            != 0
                        {
                            enqueue_attachment_event::<events::ConnectionsClosed>(
                                tx, attachment, now,
                            )
                            .await?;
                            if let Some(session) = effect.payload["authorizationSessionId"].as_str()
                            {
                                super::instances::seen(tx.conn(), session, now).await?;
                            }
                        }
                        if sqlx::query(
                            "UPDATE trellis_platform.attachments \
                         SET kicked_at = $1 \
                         WHERE attachment_id = $2 AND kicked_at IS NULL",
                        )
                        .bind(now)
                        .bind(attachment)
                        .execute(tx.conn())
                        .await?
                        .rows_affected()
                            != 0
                        {
                            enqueue_attachment_event::<events::ConnectionsKicked>(
                                tx, attachment, now,
                            )
                            .await?;
                        }
                    }
                    if let Some(work) = work {
                        sqlx::query(
                            "UPDATE trellis_platform.enforcement_work \
                         SET pending_kicks = GREATEST(0, pending_kicks - 1) \
                         WHERE work_id = $1",
                        )
                        .bind(&work)
                        .execute(tx.conn())
                        .await?;
                    }
                }
                sqlx::query(
                    "DELETE FROM trellis_platform.post_commit_actions \
                 WHERE action_id = $1 AND claim_token = $2",
                )
                .bind(&effect.action_id)
                .bind(&effect.claim_token)
                .execute(tx.conn())
                .await?;
                Ok(true)
            })
        })
        .await
    }

    /// Sets aside a claimed effect that failed in a way trying again cannot
    /// fix: it stays, with `error`, for inspection, is never claimed again, and
    /// no longer holds back the effects that follow it. A kick set aside counts
    /// as a failed kick of its enforcement work. False leaves an expired or
    /// superseded claim untouched.
    pub(crate) async fn set_aside_effect(
        &self,
        effect: &PendingEffect,
        error: &str,
        now: i64,
    ) -> Result<bool, AuthError> {
        self.transaction("set_aside_effect", |tx| {
            Box::pin(async move {
                let work: Option<(Option<String>,)> = sqlx::query_as(
                    "UPDATE trellis_platform.post_commit_actions \
                 SET failed_at = $1, last_error = $2, claimed_until = NULL, claim_token = NULL \
                 WHERE action_id = $3 AND claim_token = $4 AND claimed_until > $1 \
                 RETURNING enforcement_work_id",
                )
                .bind(now)
                .bind(error)
                .bind(&effect.action_id)
                .bind(&effect.claim_token)
                .fetch_optional(tx.conn())
                .await?;
                let Some((work,)) = work else {
                    return Ok(false);
                };
                if let (Some(work), "kick") = (work, effect.kind.as_str()) {
                    sqlx::query(
                        "UPDATE trellis_platform.enforcement_work \
                     SET pending_kicks = GREATEST(0, pending_kicks - 1), \
                         failed_kicks = failed_kicks + $2 \
                     WHERE work_id = $1",
                    )
                    .bind(&work)
                    .bind(i64::from(effect.attempts == 0))
                    .execute(tx.conn())
                    .await?;
                }
                Ok(true)
            })
        })
        .await
    }

    /// Deletes up to 1,000 effects and event publications set aside more than
    /// [`SET_ASIDE_RETENTION_SECONDS`] before `now`, oldest first, and returns
    /// how many it deleted.
    pub(crate) async fn prune_set_aside_effects(&self, now: i64) -> Result<usize, AuthError> {
        self.transaction("prune_set_aside_effects", |tx| {
            Box::pin(async move {
                let deleted = sqlx::query(
                    "DELETE FROM trellis_platform.post_commit_actions \
                 WHERE action_id IN ( \
                     SELECT action_id FROM trellis_platform.post_commit_actions \
                     WHERE failed_at <= $1 \
                     ORDER BY failed_at, action_id \
                     LIMIT 1000 \
                 )",
                )
                .bind(now.saturating_sub(SET_ASIDE_RETENTION_SECONDS))
                .execute(tx.conn())
                .await?
                .rows_affected();
                Ok(usize::try_from(deleted).unwrap_or(usize::MAX))
            })
        })
        .await
    }

    /// False never reschedules an expired or superseded claim's work.
    pub(crate) async fn retry_effect(
        &self,
        effect: &PendingEffect,
        now: i64,
    ) -> Result<bool, AuthError> {
        // Persist a static diagnostic, not a provider error string or secret.
        // Equal jitter keeps workers that failed together from retrying together.
        let base = 1_i64
            .checked_shl(effect.attempts.min(8) as u32)
            .unwrap_or(256);
        let mut random = [0_u8; 8];
        getrandom::fill(&mut random).map_err(|_| AuthError::Unavailable)?;
        let delay = base - (u64::from_le_bytes(random) % (base as u64 / 2 + 1)) as i64;
        self.transaction("retry_effect", |tx| {
            Box::pin(async move {
                if sqlx::query(
                    "UPDATE trellis_platform.post_commit_actions \
                 SET attempts = attempts + 1, \
                     next_attempt_at = $1, \
                     claimed_until = NULL, \
                     claim_token = NULL, \
                     last_error = 'delivery_unavailable' \
                 WHERE action_id = $2 AND claim_token = $3 AND claimed_until > $4",
                )
                .bind(now.saturating_add(delay))
                .bind(&effect.action_id)
                .bind(&effect.claim_token)
                .bind(now)
                .execute(tx.conn())
                .await?
                .rows_affected()
                    != 1
                {
                    return Ok(false);
                }
                // Count each failed kick once, not once per retry.
                if effect.attempts == 0 {
                    sqlx::query(
                        "UPDATE trellis_platform.enforcement_work \
                     SET failed_kicks = failed_kicks + 1 \
                     WHERE work_id = ( \
                         SELECT enforcement_work_id \
                         FROM trellis_platform.post_commit_actions \
                         WHERE action_id = $1 AND kind = 'kick' \
                     )",
                    )
                    .bind(&effect.action_id)
                    .execute(tx.conn())
                    .await?;
                }
                Ok(true)
            })
        })
        .await
    }

    pub(crate) async fn resolve_revocation(
        &self,
        session: &str,
    ) -> Result<Option<SignedSessionRevocation>, AuthError> {
        let bytes: Option<Vec<u8>> = sqlx::query_scalar(
            "SELECT revocation_signed_bytes \
             FROM trellis_platform.authorization_sessions \
             WHERE authorization_session_id = $1 \
               AND revocation_signed_bytes IS NOT NULL",
        )
        .bind(session)
        .fetch_optional(self.pool())
        .await?
        .flatten();
        bytes
            .map(|bytes| Ok(serde_json::from_slice(&bytes)?))
            .transpose()
    }

    /// Hard roots and the scan intent commit before the first broker effect.
    /// Reuse root revocation inside a typed RPC result/replay transaction.
    pub(super) async fn revoke_root_in_transaction(
        &self,
        tx: &mut PgTx<'_>,
        identity: &Mutation,
        scope: &EnforcementScope,
        now: i64,
    ) -> Result<String, AuthError> {
        self.mutate_in_transaction(tx, identity, "root.revoke", scope, now, |tx| {
            Box::pin(async move {
                if let Some(session) = &identity.session {
                    defer_caller_enforcement(tx.conn(), session, scope, now).await?;
                }
                let owned = match scope {
                    EnforcementScope::Login(login) => {
                        sqlx::query_scalar::<_, bool>(
                            "SELECT EXISTS( \
                            SELECT 1 FROM trellis_platform.login_sessions \
                            WHERE login_session_id = $1 AND principal_id = $2 \
                         )",
                        )
                        .bind(login)
                        .bind(&identity.actor)
                        .fetch_one(tx.conn())
                        .await?
                    }
                    EnforcementScope::Grant(grant) => {
                        sqlx::query_scalar::<_, bool>(
                            "SELECT EXISTS( \
                            SELECT 1 FROM trellis_platform.oauth_grants \
                            WHERE oauth_grant_id = $1 AND principal_id = $2 \
                         )",
                        )
                        .bind(grant)
                        .bind(&identity.actor)
                        .fetch_one(tx.conn())
                        .await?
                    }
                    _ => false,
                };
                // Account managers end the sign-ins of any account but the
                // default administrator's, as a password reset does.
                let reachable = match scope {
                    EnforcementScope::Login(login) if !owned => {
                        let user: Option<String> = sqlx::query_scalar(
                            "SELECT l.principal_id \
                             FROM trellis_platform.login_sessions l \
                             JOIN trellis_platform.principals p ON p.principal_id = l.principal_id \
                             WHERE l.login_session_id = $1 AND p.kind = 'user'",
                        )
                        .bind(login)
                        .fetch_optional(tx.conn())
                        .await?;
                        if let Some(user) = user {
                            match Self::require_account_access(tx.conn(), &identity.actor, &user)
                                .await
                            {
                                Ok(()) => true,
                                Err(AuthError::Denied) => false,
                                Err(error) => return Err(error),
                            }
                        } else {
                            false
                        }
                    }
                    _ => false,
                };
                if !owned && !reachable {
                    Self::require_administration(
                        tx.conn(),
                        &identity.actor,
                        if matches!(scope, EnforcementScope::Issuer(_)) {
                            Administration::ManagePlatform
                        } else {
                            Administration::ManagePrincipals
                        },
                    )
                    .await?;
                }
                let changed: u64 = match scope {
                    EnforcementScope::Grant(grant) => {
                        sqlx::query(
                            "UPDATE trellis_platform.oauth_families \
                             SET revoked_at = COALESCE(revoked_at, $1), revision = revision + 1 \
                             WHERE oauth_grant_id = $2 AND revoked_at IS NULL",
                        )
                        .bind(now)
                        .bind(grant)
                        .execute(tx.conn())
                        .await?;
                        sqlx::query(
                            "UPDATE trellis_platform.oauth_grants \
                             SET revoked_at = $1, revision = revision + 1 \
                             WHERE oauth_grant_id = $2 AND revoked_at IS NULL",
                        )
                        .bind(now)
                        .bind(grant)
                        .execute(tx.conn())
                        .await?
                        .rows_affected()
                    }
                    EnforcementScope::Login(login) => {
                        sqlx::query(
                            "UPDATE trellis_platform.oauth_families \
                             SET revoked_at = COALESCE(revoked_at, $1), revision = revision + 1 \
                             WHERE oauth_grant_id IN ( \
                                 SELECT oauth_grant_id FROM trellis_platform.oauth_grants \
                                 WHERE login_session_id = $2 \
                             ) AND revoked_at IS NULL",
                        )
                        .bind(now)
                        .bind(login)
                        .execute(tx.conn())
                        .await?;
                        sqlx::query(
                            "UPDATE trellis_platform.oauth_grants \
                             SET revoked_at = $1, revision = revision + 1 \
                             WHERE login_session_id = $2 AND revoked_at IS NULL",
                        )
                        .bind(now)
                        .bind(login)
                        .execute(tx.conn())
                        .await?;
                        sqlx::query(
                            "UPDATE trellis_platform.login_sessions \
                             SET revoked_at = $1, revision = revision + 1 \
                             WHERE login_session_id = $2 AND revoked_at IS NULL",
                        )
                        .bind(now)
                        .bind(login)
                        .execute(tx.conn())
                        .await?
                        .rows_affected()
                    }
                    EnforcementScope::Identity(identity) => sqlx::query(
                        "UPDATE trellis_platform.instances \
                         SET identity_state = 'revoked', identity_revoked_at = $1 \
                         WHERE identity_key_id = $2 AND identity_state = 'active'",
                    )
                    .bind(now)
                    .bind(identity)
                    .execute(tx.conn())
                    .await?
                    .rows_affected(),
                    EnforcementScope::Session(session) => {
                        if retire_session(self, tx, session, "session_revoked", true, None, now)
                            .await?
                        {
                            1
                        } else {
                            0
                        }
                    }
                    EnforcementScope::Issuer(issuer) => {
                        let key: Option<(bool, Option<i64>)> = sqlx::query_as(
                            "SELECT is_current, revoked_at \
                             FROM trellis_platform.authorization_issuers \
                             WHERE key_id = $1",
                        )
                        .bind(issuer)
                        .fetch_optional(tx.conn())
                        .await?;
                        match key {
                            None => {
                                return Err(AuthError::NotFound(format!("no issuer key {issuer}")));
                            }
                            // Trellis must always have a key to sign with.
                            // Rotation moves signing to a new key and leaves
                            // this one retired, and so revocable.
                            Some((true, _)) => {
                                let pending =
                                    super::authorization_sessions::pending_successor(tx.conn())
                                        .await?;
                                return Err(AuthError::Invalid(match pending {
                                    Some((next, activates_at)) => format!(
                                        "issuer key {issuer} is still the current signing key: \
                                        Trellis switches to issuer key {next} at {}; revoke \
                                        {issuer} after then",
                                        super::authorization_sessions::rfc3339(activates_at)
                                    ),
                                    None => format!(
                                        "issuer key {issuer} is the current signing key and \
                                        cannot be revoked; rotate to a new key first with \
                                        `trellis issuers rotate {issuer}`, then revoke it"
                                    ),
                                }));
                            }
                            Some((false, Some(_))) => {
                                return Err(AuthError::Invalid(format!(
                                    "issuer key {issuer} is already revoked"
                                )));
                            }
                            Some((false, None)) => {
                                if let Some((pending, activates_at)) =
                                    super::authorization_sessions::pending_successor(tx.conn())
                                        .await?
                                {
                                    if &pending == issuer {
                                        return Err(AuthError::Invalid(format!(
                                            "issuer key {issuer} is announced and becomes the \
                                            signing key at {}; it can be revoked once Trellis \
                                            has rotated off it",
                                            super::authorization_sessions::rfc3339(activates_at)
                                        )));
                                    }
                                }
                            }
                        }
                        let changed = sqlx::query(
                            "UPDATE trellis_platform.authorization_issuers \
                             SET state = 'compromised', revoked_at = $1 \
                             WHERE key_id = $2 AND revoked_at IS NULL",
                        )
                        .bind(now)
                        .bind(issuer)
                        .execute(tx.conn())
                        .await?
                        .rows_affected();
                        tx.mark_issuer_changed();
                        // Clients still accept a rotated-out key until its
                        // signed deadline. The notice makes them re-read its
                        // state and refuse it now.
                        enqueue_effect(
                            tx,
                            self.tenant_id(),
                            "issuer_notice",
                            &serde_json::json!({"revoked": issuer}),
                            None,
                            now,
                        )
                        .await?;
                        changed
                    }
                    _ => return Err(AuthError::Invalid("unsupported hard root".into())),
                };
                if changed == 0 {
                    // Name what the caller asked to end and why nothing changed.
                    let (table, column, kind, ended, target) = match scope {
                        EnforcementScope::Grant(target) => (
                            "trellis_platform.oauth_grants",
                            "oauth_grant_id",
                            "app grant",
                            "is already revoked",
                            target,
                        ),
                        EnforcementScope::Login(target) => (
                            "trellis_platform.login_sessions",
                            "login_session_id",
                            "sign-in",
                            "has already ended",
                            target,
                        ),
                        EnforcementScope::Identity(target) => (
                            "trellis_platform.instances",
                            "identity_key_id",
                            "identity key",
                            "is already revoked",
                            target,
                        ),
                        EnforcementScope::Session(target) => (
                            "trellis_platform.authorization_sessions",
                            "authorization_session_id",
                            "session",
                            "has already ended",
                            target,
                        ),
                        _ => {
                            return Err(AuthError::Conflict(
                                "the revocation changed nothing; reload and try again".into(),
                            ))
                        }
                    };
                    let exists: bool = sqlx::query_scalar(AssertSqlSafe(format!(
                        "SELECT EXISTS(SELECT 1 FROM {table} WHERE {column} = $1)"
                    )))
                    .bind(target)
                    .fetch_one(tx.conn())
                    .await?;
                    return Err(if exists {
                        AuthError::Invalid(format!("{kind} {target} {ended}"))
                    } else {
                        AuthError::NotFound(format!("no {kind} {target}"))
                    });
                }
                enqueue_scope(tx, self.tenant_id(), scope, now).await
            })
        })
        .await
    }

    /// Prune expired API reviews, retaining immutable authorization history.
    /// OAuth artifacts belong to OAuthStorage's family-aware cleanup: generic
    /// expiry deletion could erase refresh-reuse evidence for a live family.
    pub(crate) async fn prune_expired_artifacts(&self, now: i64) -> Result<usize, AuthError> {
        self.transaction("prune_expired_artifacts", |tx| {
            Box::pin(async move {
                let deleted =
                    sqlx::query("DELETE FROM trellis_platform.api_reviews WHERE expires_at <= $1")
                        .bind(now)
                        .execute(tx.conn())
                        .await?
                        .rows_affected();
                Ok(usize::try_from(deleted).unwrap_or(usize::MAX))
            })
        })
        .await
    }

    /// Prune expired login/portal/idempotency rows, expired provider
    /// certificates, closed attachments, retired session authorities, and
    /// stale/orphaned authorization sessions in bounded batches.
    pub(crate) async fn prune_bounded_retention(
        &self,
        now: i64,
        retention_seconds: i64,
    ) -> Result<usize, AuthError> {
        const MAX_BATCHES: usize = 20;
        const BATCH_LIMIT: i64 = 500;
        const EPHEMERAL_GRACE_SECONDS: i64 = 86_400;
        const MAX_EPHEMERAL_RETENTION_SECONDS: i64 = 7 * 86_400;

        let authority_cutoff = now.saturating_sub(
            retention_seconds.clamp(EPHEMERAL_GRACE_SECONDS, MAX_EPHEMERAL_RETENTION_SECONDS),
        );
        let cert_cutoff = now.saturating_sub(EPHEMERAL_GRACE_SECONDS);
        let stale_service_cutoff = now.saturating_sub(EPHEMERAL_GRACE_SECONDS);

        let mut total = 0;
        // Bound each root deletion separately so an empty table is visited
        // only once, even when a different table has a backlog.
        for statement in [
            "UPDATE trellis_platform.http_keys SET verifier=NULL,previous_verifier=NULL,overlap_until=NULL
             WHERE (tenant_id,key_id) IN (SELECT tenant_id,key_id FROM trellis_platform.http_keys
             WHERE verifier IS NOT NULL AND expires_at<=$1 ORDER BY expires_at LIMIT $2 FOR UPDATE SKIP LOCKED)",
            "UPDATE trellis_platform.http_keys SET previous_verifier=NULL,overlap_until=NULL
             WHERE (tenant_id,key_id) IN (SELECT tenant_id,key_id FROM trellis_platform.http_keys
             WHERE previous_verifier IS NOT NULL AND overlap_until<=$1 ORDER BY overlap_until LIMIT $2 FOR UPDATE SKIP LOCKED)",
            "UPDATE trellis_platform.hook_destinations SET sealed_previous=NULL,overlap_until=NULL
             WHERE (tenant_id,subscription_id) IN (SELECT tenant_id,subscription_id FROM trellis_platform.hook_destinations
             WHERE sealed_previous IS NOT NULL AND overlap_until<=$1 ORDER BY overlap_until LIMIT $2 FOR UPDATE SKIP LOCKED)",
            "DELETE FROM trellis_platform.hook_transitions WHERE (tenant_id,subscription_id,version) IN (
                SELECT tenant_id,subscription_id,version FROM trellis_platform.hook_transitions
                WHERE changed_at <= $1::bigint - 604800 ORDER BY changed_at LIMIT $2 FOR UPDATE SKIP LOCKED)",
            "DELETE FROM trellis_platform.hook_deliveries WHERE (tenant_id,delivery_id) IN (
                SELECT tenant_id,delivery_id FROM trellis_platform.hook_deliveries WHERE state!='pending'
                AND created_at <= $1::bigint - 604800 ORDER BY created_at LIMIT $2 FOR UPDATE SKIP LOCKED)",
            "DELETE FROM trellis_platform.hook_intake WHERE (tenant_id,source_id,event_id) IN (
                SELECT tenant_id,source_id,event_id FROM trellis_platform.hook_intake i
                WHERE complete AND received_at <= $1::bigint - 604800
                AND NOT EXISTS (SELECT FROM trellis_platform.hook_deliveries d
                    WHERE (d.tenant_id,d.source_id,d.event_id)=(i.tenant_id,i.source_id,i.event_id))
                ORDER BY received_at LIMIT $2 FOR UPDATE SKIP LOCKED)",
            "DELETE FROM trellis_platform.http_contexts WHERE context_digest IN (
                SELECT context_digest FROM trellis_platform.http_contexts WHERE maximum_acceptance_deadline <= $1
                ORDER BY maximum_acceptance_deadline LIMIT $2 FOR UPDATE SKIP LOCKED)",
            "DELETE FROM trellis_platform.portal_sessions WHERE portal_session_id IN (
                SELECT portal_session_id FROM trellis_platform.portal_sessions
                WHERE expires_at <= $1 ORDER BY expires_at LIMIT $2 FOR UPDATE SKIP LOCKED)",
            "DELETE FROM trellis_platform.oauth_barriers WHERE (kind, scope) IN (
                SELECT kind, scope FROM trellis_platform.oauth_barriers
                WHERE expires_at <= $1 ORDER BY expires_at LIMIT $2 FOR UPDATE SKIP LOCKED)",
            "DELETE FROM trellis_platform.idempotency_results WHERE scope_key IN (
                SELECT scope_key FROM trellis_platform.idempotency_results
                WHERE purpose != 'administrator.initialize' AND expires_at <= $1
                ORDER BY expires_at LIMIT $2 FOR UPDATE SKIP LOCKED)",
        ] {
            for _ in 0..MAX_BATCHES {
                let rows = self
                    .transaction("prune_ephemeral_roots", |tx| {
                        Box::pin(async move {
                            Ok(sqlx::query(statement)
                                .bind(now)
                                .bind(BATCH_LIMIT)
                                .execute(tx.conn())
                                .await?
                                .rows_affected())
                        })
                    })
                    .await?;
                total += rows as usize;
                if rows < BATCH_LIMIT as u64 {
                    break;
                }
            }
        }

        // Drain expired attachments, authorities, provider certificates, and
        // stale/orphaned authorization sessions in small per-batch transactions
        // so backlogs clear quickly without holding long write locks.
        for _ in 0..MAX_BATCHES {
            let batch = self
                .transaction("prune_ephemeral_batch", |tx| Box::pin(async move {
                    let mut removed = 0u64;
                    removed += sqlx::query(
                        "DELETE FROM trellis_platform.attachments \
                         WHERE attachment_id IN ( \
                             SELECT a.attachment_id \
                             FROM trellis_platform.attachments a \
                             JOIN trellis_platform.session_authorities s \
                               ON s.context_digest = a.context_digest \
                             WHERE a.state = 'closed' \
                               AND s.maximum_acceptance_deadline <= $1 \
                             LIMIT $2 \
                         )",
                    )
                    .bind(authority_cutoff)
                    .bind(BATCH_LIMIT)
                    .execute(tx.conn())
                    .await?
                    .rows_affected();
                    removed += sqlx::query(
                        "DELETE FROM trellis_platform.session_authorities \
                         WHERE context_digest IN ( \
                             SELECT context_digest \
                             FROM trellis_platform.session_authorities \
                             WHERE maximum_acceptance_deadline <= $1 \
                               AND NOT EXISTS ( \
                                   SELECT 1 FROM trellis_platform.attachments a \
                                   WHERE a.context_digest = trellis_platform.session_authorities.context_digest \
                               ) \
                             LIMIT $2 \
                         )",
                    )
                    .bind(authority_cutoff)
                    .bind(BATCH_LIMIT)
                    .execute(tx.conn())
                    .await?
                    .rows_affected();
                    removed += sqlx::query(
                        "DELETE FROM trellis_platform.provider_certificates \
                         WHERE certificate_digest IN ( \
                             SELECT certificate_digest \
                             FROM trellis_platform.provider_certificates \
                             WHERE expires_at <= $1 \
                             LIMIT $2 \
                         )",
                    )
                    .bind(cert_cutoff)
                    .bind(BATCH_LIMIT)
                    .execute(tx.conn())
                    .await?
                    .rows_affected();
                    // Retire provisioned service/device sessions whose latest
                    // authority expired over 24h ago and that have no open
                    // attachments (e.g. left behind after restarts).
                    removed += sqlx::query(
                        "UPDATE trellis_platform.authorization_sessions \
                         SET state = 'superseded', \
                             retired_at = COALESCE(retired_at, $1), \
                             revision = revision + 1 \
                         WHERE authorization_session_id IN ( \
                             SELECT s.authorization_session_id \
                             FROM trellis_platform.authorization_sessions s \
                             WHERE s.state = 'active' \
                               AND s.credential_kind = 'provisionedIdentity' \
                               AND s.latest_context_expiry <= $2 \
                               AND NOT EXISTS ( \
                                   SELECT 1 FROM trellis_platform.attachments a \
                                   WHERE a.authorization_session_id = s.authorization_session_id \
                                     AND a.state != 'closed' \
                               ) \
                             LIMIT $3 \
                         )",
                    )
                    .bind(now)
                    .bind(stale_service_cutoff)
                    .bind(BATCH_LIMIT)
                    .execute(tx.conn())
                    .await?
                    .rows_affected();
                    // Prune retired/revoked sessions once their authorities,
                    // attachments, and inline revocations have aged out.
                    removed += sqlx::query(
                        "DELETE FROM trellis_platform.authorization_sessions \
                         WHERE authorization_session_id IN ( \
                             SELECT s.authorization_session_id \
                             FROM trellis_platform.authorization_sessions s \
                             WHERE s.state != 'active' \
                               AND COALESCE(s.retired_at, s.latest_context_expiry) <= $1 \
                               AND (s.revocation_latest_context_expiry IS NULL \
                                    OR s.revocation_latest_context_expiry <= $1) \
                               AND NOT EXISTS ( \
                                   SELECT 1 FROM trellis_platform.session_authorities a \
                                   WHERE a.authorization_session_id = s.authorization_session_id \
                               ) \
                               AND NOT EXISTS ( \
                                   SELECT 1 FROM trellis_platform.attachments a \
                                   WHERE a.authorization_session_id = s.authorization_session_id \
                               ) \
                             LIMIT $2 \
                         )",
                    )
                    .bind(authority_cutoff)
                    .bind(BATCH_LIMIT)
                    .execute(tx.conn())
                    .await?
                    .rows_affected();
                    Ok(usize::try_from(removed).unwrap_or(usize::MAX))
                }))
                .await?;
            total += batch;
            if batch == 0 {
                break;
            }
        }

        Ok(total)
    }
}
