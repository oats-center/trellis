//! Cache the proof material, never the result of a policy decision.
use super::super::{
    postgres::{digest, issuer_key, json, text_digest, PgTx},
    revocation::enqueue_effect,
    AuthError,
};
use super::{Mount, Workspace};
use serde_json::json;
use sqlx::Row;
use std::sync::Arc;
use trellis_protocol::{
    model::IdKind, sign_session_authority, AuthorityApi, CapabilityAuthority,
    CatalogActionIdentity, HttpRequestScope, PrincipalKind, SessionBinding, U64s,
    UnsignedSessionAuthority, SESSION_AUTHORITY_FORMAT_V1,
};
use trellis_rs::client::{AuthorizationOwner, RuntimeAuthorizationTrust};

pub(super) struct Admission {
    pub(super) mount: Mount,
    pub(super) decision: bool,
    pub(super) api: String,
    pub(super) action: CatalogActionIdentity,
    pub(super) deployment: Option<String>,
    pub(super) verifier: Option<String>,
    pub(super) anonymous: bool,
}

pub(super) struct Context {
    pub(super) fingerprint: String,
    pub(super) digest: String,
    pub(super) api: AuthorityApi,
    pub(super) principal: String,
    pub(super) scope: HttpRequestScope,
    pub(super) expires: i64,
    pub(super) owner: Arc<AuthorizationOwner>,
}

impl Admission {
    pub(super) async fn check(
        &self,
        tx: &mut PgTx<'_>,
        workspace: &Workspace,
    ) -> Result<(Arc<Context>, bool), AuthError> {
        let now = crate::clock::unix_now();
        let store = &workspace.store;
        let bridge = &store.dispatcher;
        let m = &self.mount;
        let tid = store.tenant_id();
        let authority_tenant = super::super::catalog::api_tenant_id(tid, &self.api);
        // The preliminary path lookup selected a validator and CORS policy.
        // Revalidate its exact identity inside the credential snapshot.
        let (generation, revision, issuer_id, public_id): (i64, i64, String, Option<String>) =
            if self.decision {
                sqlx::query_as(
                    "SELECT a.generation,a.accepted_revision,i.key_id,NULL::text
                                FROM trellis_platform.accepted_apis a CROSS
                                  JOIN trellis_platform.authorization_issuers i
                                WHERE a.tenant_id=$1 AND a.api_id=$2 AND i.is_current",
                )
                .bind(authority_tenant)
                .bind(&self.api)
                .fetch_one(tx.conn())
                .await?
            } else {
                sqlx::query_as("SELECT a.generation,a.accepted_revision,i.key_id,m.anonymous_principals ->> $5
                                FROM trellis_platform.http_mounts m JOIN trellis_platform.tenants t USING(tenant_id)
                                JOIN trellis_platform.accepted_apis a ON a.tenant_id=$6 AND a.api_id=$4
                                CROSS JOIN trellis_platform.authorization_issuers i
                                WHERE m.tenant_id=$1 AND m.mount_id=$2 AND m.version=$3 AND m.enabled
                                  AND t.state='active' AND i.is_current")
                    .bind(tid)
                    .bind(&m.id)
                    .bind(m.version)
                    .bind(&self.api)
                    .bind(format!("{}:{}", self.api, self.action.name))
                    .bind(authority_tenant)
                    .fetch_optional(tx.conn())
                    .await?
                    .ok_or_else(|| AuthError::NotFound("mount".into()))?
            };
        let mut expires = i64::MAX;
        let mut caps = Vec::new();
        let api_generation = U64s::new(m.generation as u64);
        let (principal, kind, key_id, binding) = if self.decision {
            (
                bridge.principal.clone(),
                PrincipalKind::Service,
                None,
                SessionBinding::Http {
                    tenant_id: tid.into(),
                    api_id: m.api.clone(),
                    generation: api_generation,
                },
            )
        } else if let Some(verifier) = self.verifier.as_ref() {
            // Read the key and its currently eligible grants together. A key
            // with no approved grants can still use a public capability.
            let rows = sqlx::query(
                "SELECT k.key_id,k.owner_id,p.kind,
                    LEAST(k.expires_at,CASE WHEN k.previous_verifier=$2 THEN k.overlap_until END) AS key_until,
                    EXISTS(SELECT FROM trellis_platform.http_key_apis a WHERE a.tenant_id=k.tenant_id
                        AND a.key_id=k.key_id AND a.api_id=$4 AND a.generation=$5) AS selected,
                    g.capability_id,g.identity_generation,g.consent_revision,g.grant_until
                 FROM trellis_platform.http_keys k JOIN trellis_platform.principals p ON p.principal_id=k.owner_id
                 LEFT JOIN LATERAL (
                    SELECT c.capability_id,c.identity_generation,c.consent_revision,
                        CASE WHEN bool_or(e.expires_at IS NULL) THEN NULL ELSE max(e.expires_at) END AS grant_until
                    FROM trellis_platform.http_approvals c JOIN trellis_platform.http_eligible e
                    USING(tenant_id,capability_tenant_id,capability_id,identity_generation,consent_revision)
                    WHERE c.tenant_id=k.tenant_id AND c.key_id=k.key_id AND e.principal_id=k.owner_id AND e.api_id=$6
                      AND (e.expires_at IS NULL OR e.expires_at>$3)
                    GROUP BY c.capability_id,c.identity_generation,c.consent_revision
                 ) g ON true
                 WHERE k.tenant_id=$1 AND (k.verifier=$2 OR (k.previous_verifier=$2 AND k.overlap_until>$3))
                   AND NOT k.pending_import AND (k.expires_at IS NULL OR k.expires_at>$3) AND p.state='active'
                   AND (p.kind='user' OR (p.kind='service_account' AND p.tenant_id=k.tenant_id))
                 ORDER BY g.capability_id COLLATE \"C\"",
            )
            .bind(tid)
            .bind(verifier)
            .bind(now)
            .bind(&m.api)
            .bind(m.generation)
            .bind(&self.api)
            .fetch_all(tx.conn())
            .await?;
            let first = rows.first().ok_or(AuthError::Retired)?;
            if !first.try_get::<bool, _>("selected")? {
                return Err(AuthError::Denied);
            }
            let key: String = first.try_get("key_id")?;
            let owner: String = first.try_get("owner_id")?;
            let kind: String = first.try_get("kind")?;
            expires = first
                .try_get::<Option<i64>, _>("key_until")?
                .unwrap_or(i64::MAX);
            for row in rows {
                if row.try_get::<&str, _>("key_id")? != key {
                    return Err(AuthError::Denied);
                }
                let Some(capability_id) = row.try_get::<Option<String>, _>("capability_id")? else {
                    continue;
                };
                expires = expires.min(
                    row.try_get::<Option<i64>, _>("grant_until")?
                        .unwrap_or(i64::MAX),
                );
                caps.push(CapabilityAuthority {
                    capability_id,
                    identity_generation: U64s::new(
                        row.try_get::<i64, _>("identity_generation")? as u64
                    ),
                    consent_revision: U64s::new(row.try_get::<i64, _>("consent_revision")? as u64),
                });
            }
            (
                owner,
                if kind == "user" {
                    PrincipalKind::User
                } else {
                    PrincipalKind::ServiceAccount
                },
                Some(key),
                SessionBinding::Http {
                    tenant_id: tid.into(),
                    api_id: m.api.clone(),
                    generation: api_generation,
                },
            )
        } else {
            if !self.anonymous {
                return Err(AuthError::Retired);
            }
            (
                public_id.ok_or(AuthError::Denied)?,
                PrincipalKind::Anonymous,
                None,
                SessionBinding::Anonymous {
                    tenant_id: tid.into(),
                    api_id: m.api.clone(),
                    generation: api_generation,
                    mount_id: m.id.clone(),
                    action: self.action.name.clone(),
                },
            )
        };
        let scope = HttpRequestScope {
            key_id,
            action: self.action.clone(),
            deployment_id: self.deployment.clone(),
        };
        let fingerprint = digest(&(
            &principal, &binding, &scope, &caps, &self.api, generation, revision, &issuer_id,
            expires,
        ))?;
        let cached = bridge
            .contexts
            .lock()
            .map_err(|_| AuthError::Unavailable)?
            .get_mut(&fingerprint)
            .cloned();
        let (context, created) = if let Some(cached) = cached.filter(|c| c.expires > now) {
            (cached, false)
        } else {
            let catalog = store.catalog_in_transaction(tx.conn(), &self.api).await?;
            for cap in &catalog.capabilities {
                if cap.capability_id.ends_with(":public")
                    && cap
                        .memberships
                        .iter()
                        .any(|member| member.action == self.action)
                    && !caps.iter().any(|c| c.capability_id == cap.capability_id)
                {
                    caps.push(CapabilityAuthority {
                        capability_id: cap.capability_id.clone(),
                        identity_generation: cap.identity_generation,
                        consent_revision: cap.consent_revision,
                    });
                    caps.sort_by(|a, b| a.capability_id.cmp(&b.capability_id));
                }
            }
            if caps.is_empty() && !self.decision {
                return Err(AuthError::Denied);
            }
            let signer = store.current_signer(tx.conn()).await?;
            let issuer = issuer_key(&signer);
            let api = AuthorityApi {
                api_id: self.api.clone(),
                generation: catalog.generation,
                accepted_revision: catalog.accepted_revision,
                catalog_snapshot_digest: catalog.digest()?,
            };
            let settings = &store.settings;
            let expires =
                expires.min(now + i64::from(settings.authority_lifetime_seconds).min(300));
            let deadline = expires + i64::from(settings.clock_skew_seconds);
            let inbox = workspace.nats.new_inbox();
            let authority = sign_session_authority(
                UnsignedSessionAuthority {
                    format: SESSION_AUTHORITY_FORMAT_V1.into(),
                    issuer_key_id: issuer.key_id.clone(),
                    trellis_instance_id: settings.instance_id.clone(),
                    transport_audience: settings.account.clone(),
                    principal_kind: kind,
                    principal_id: principal.clone(),
                    binding,
                    authorization_session_id: IdKind::Session.generate(),
                    runtime_id: bridge.runtime_id.clone(),
                    session_public_key: bridge.auth.session_key.clone(),
                    inbox_prefix: inbox
                        .rsplit_once('.')
                        .ok_or(AuthError::Unavailable)?
                        .0
                        .into(),
                    login_session_id: None,
                    oauth_grant_id: None,
                    http: Some(Box::new(scope.clone())),
                    capabilities: caps,
                    apis: vec![api.clone()],
                    provider_bindings: vec![],
                    resource_bindings_digest: None,
                    issued_at: now,
                    not_before: now,
                    expires_at: expires,
                    extensions: Default::default(),
                    critical: vec![],
                },
                &signer,
            )?;
            if !catalog.authorizes(&authority, &self.action) {
                return Err(AuthError::Denied);
            }
            let raw = json(&authority)?;
            let digest = text_digest(&raw);
            let sequence: i64 = sqlx::query_scalar("SELECT COALESCE((SELECT sequence FROM trellis_platform.issuer_rotations WHERE tenant_id=$1 AND next_key_id=$2),0)")
                .bind(tid)
                .bind(&issuer.key_id)
                .fetch_one(tx.conn())
                .await?;
            let owner = Arc::new(
                AuthorizationOwner::new(
                    RuntimeAuthorizationTrust {
                        instance_id: settings.instance_id.clone(),
                        account: settings.account.clone(),
                        issuer,
                        rotation_sequence: sequence as u64,
                        root_certificates: vec![],
                        nats_server_name: None,
                        nats_sentinel: None,
                    },
                    bridge.runtime_id.clone(),
                    bridge.auth.session_key.clone(),
                )
                .map_err(|_| AuthError::Unavailable)?,
            );
            sqlx::query("INSERT INTO trellis_platform.http_contexts(context_digest,tenant_id,signed_bytes,maximum_acceptance_deadline)
                           VALUES ($1,$2,$3,$4)")
                .bind(&digest)
                .bind(tid)
                .bind(raw.as_bytes())
                .bind(deadline)
                .execute(tx.conn())
                .await?;
            sqlx::query("UPDATE trellis_platform.authorization_issuers SET maximum_acceptance_deadline=$1 WHERE key_id=$2
                           AND maximum_acceptance_deadline<$1")
                .bind(deadline)
                .bind(issuer_id)
                .execute(tx.conn())
                .await?;
            enqueue_effect(
                tx,
                tid,
                "authority_publish",
                &json!({"kind":"http","digest":digest}),
                None,
                now,
            )
            .await?;
            (
                Arc::new(Context {
                    fingerprint,
                    digest,
                    api,
                    principal,
                    scope,
                    expires,
                    owner,
                }),
                true,
            )
        };
        if let Some(deployment) = &self.deployment {
            let status: Option<String> = sqlx::query_scalar("SELECT state FROM trellis_platform.deployments WHERE tenant_id=$1 AND deployment_id=$2")
                .bind(tid)
                .bind(deployment)
                .fetch_optional(tx.conn())
                .await?;
            match status.as_deref() {
                Some("active") => {}
                Some("revoked") => return Err(AuthError::NotFound("deployment".into())),
                _ => return Err(AuthError::Unavailable),
            }
        }
        Ok((context, created))
    }
}
