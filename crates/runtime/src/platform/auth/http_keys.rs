//! HTTP credentials can only be managed through an interactive native session.
//! The idempotency journal receives metadata. Bearers exist only in the initial
//! response and the database receives their one-way verification digests.
use super::{
    postgres::{text_digest, timestamp, DEFAULT_TENANT_ID},
    rpc::{caller, mutation, requested_id, rpc_error},
    Administration, AuthError, PostgresAuthorizationStore as Store,
};
use sqlx::{PgConnection, Row};
use std::sync::Arc;
use trellis_protocol::model::{IdKind, TokenKind, Ulid};
use trellis_rs::generated::ParticipantDescriptor;
use trellis_runtime_apis::{__types::trellis::*, apis::trellis_auth_v1::Provider};

pub(super) mod consent;

const ADMIN: Administration = Administration::ManageRoles;
const PERSONAL: &str = "trellis.auth.v1:httpKeys.personal";

#[derive(Clone)]
struct Manager {
    actor: String,
    tenant: String,
    machine: bool,
}

impl Manager {
    async fn authorize(
        &self,
        conn: &mut PgConnection,
        account: Option<Ulid>,
    ) -> Result<String, AuthError> {
        let valid: bool = sqlx::query_scalar("SELECT EXISTS(SELECT FROM trellis_platform.principals p, trellis_platform.tenants t
                                              WHERE p.principal_id=$1 AND p.kind='user' AND p.state='active'
                                                AND t.tenant_id=$2 AND t.kind='workspace' AND t.state='active')")
            .bind(&self.actor)
            .bind(&self.tenant)
            .fetch_one(&mut *conn)
            .await?;
        if !valid {
            return Err(AuthError::Denied);
        }
        if self.machine {
            Store::require_tenant_capability(
                conn,
                &self.actor,
                &self.tenant,
                ADMIN.capability_id(),
            )
            .await?;
        }
        if let Some(id) = account {
            let owner = requested_id(&id, &[IdKind::ServiceAccount])?;
            let valid: bool = sqlx::query_scalar("SELECT EXISTS(SELECT FROM trellis_platform.principals WHERE tenant_id=$1 AND principal_id=$2
                                                    AND kind='service_account')")
                .bind(&self.tenant)
                .bind(&owner)
                .fetch_one(conn)
                .await?;
            if !self.machine || !valid {
                return Err(AuthError::Denied);
            }
            return Ok(owner);
        }
        Ok(self.actor.clone())
    }
}

pub(super) fn register<P: ParticipantDescriptor>(
    provider: &mut Provider<'_, P>,
    store: Arc<Store>,
) {
    macro_rules! register {
        ($rpc:ident, $context:ident, $input:ident, $store:ident,
         $manager:ident, $machine:expr, $body:block) => {{
            let store=store.clone();
            provider.$rpc(move |$context,$input|{
                let $store=store.clone();
                async move {
                    let machine=$machine;
                    let actor=caller(&$context,machine.then_some(ADMIN)).map_err(rpc_error)?;
                    let request = $context.request().verified_request()
                        .ok_or_else(|| rpc_error(AuthError::Denied))?;
                    if request.caller().login_session_id.is_none()
                        || (!machine && !request.caller().holds(PERSONAL)) {
                        return Err(rpc_error(AuthError::Denied));
                    }
                    let $manager = Manager {
                        actor, machine,
                        tenant: $input.tenant_id.as_ref()
                            .map_or(DEFAULT_TENANT_ID, |t| t.as_str()).to_owned()
                    };
                    let result:Result<_,AuthError>=async $body.await;
                    result.map_err(rpc_error)
                }
            });
        }}
    }
    macro_rules! account {
        ($rpc:ident, $i:ident, $command:expr) => {
            register!($rpc, context, $i, store, manager, true, {
                let identity = mutation(&context, &$i.idempotency_key, Some(ADMIN), &$i)?;
                let now = crate::clock::unix_now();
                store
                    .mutate(stringify!($rpc), &identity, &$i, now, |tx| {
                        let (m, $i) = (manager.clone(), $i.clone());
                        Box::pin(async move {
                            m.authorize(tx.conn(), None).await?;
                            $command.apply(tx.conn(), &m.tenant, now).await
                        })
                    })
                    .await
            });
        };
    }
    register!(register_http_keys_preview, context, i, store, m, true, {
        let mut conn = store.pool().acquire().await?;
        m.preview(&mut conn, &i, &[]).await
    });
    register!(register_http_keys_stage, context, i, store, m, true, {
        let identity = mutation(&context, &i.idempotency_key, Some(ADMIN), &i)?;
        let now = crate::clock::unix_now();
        store
            .mutate("http.stage", &identity, &i, now, |tx| {
                let (m, i) = (m.clone(), i.clone());
                Box::pin(async move { m.preview(tx.conn(), &i.review, &i.selections).await })
            })
            .await
    });
    account!(register_service_accounts_create, i, Account::Create(i));
    account!(register_service_accounts_set_enabled, i, Account::State(i));
    register!(
        register_service_accounts_list,
        context,
        i,
        store,
        m,
        true,
        {
            let mut conn = store.pool().acquire().await?;
            m.authorize(&mut conn, None).await?;
            let rows: Vec<(String, String, bool, i64)> = sqlx::query_as("SELECT principal_id,service_account_name,state='active',version FROM trellis_platform.principals
                 WHERE tenant_id=$1 AND kind='service_account' AND principal_id>$2 ORDER BY principal_id LIMIT 51")
                .bind(&m.tenant)
                .bind(i.after.map(|id| id.to_string()).unwrap_or_default())
                .fetch_all(&mut *conn)
                .await?;
            let mut accounts = rows
                .into_iter()
                .map(account_record)
                .collect::<Result<Vec<_>, _>>()?;
            let next = if accounts.len() > 50 {
                accounts.pop();
                accounts.last().map(|a| a.account_id)
            } else {
                None
            };
            Ok(AuthServiceAccounts {
                accounts,
                next,
                extra: Default::default(),
            })
        }
    );
    register!(
        register_http_keys_scope,
        context,
        i,
        store,
        m,
        i.service_account_id.is_some(),
        {
            let mut conn = store.pool().acquire().await?;
            let owner = m.authorize(&mut conn, i.service_account_id).await?;
            let mut capabilities = eligible(
                &mut conn,
                &m.tenant,
                &owner,
                crate::clock::unix_now(),
                i.after.as_ref().map_or("", |v| v.as_str()),
            )
            .await?;
            let next = if capabilities.len() > 50 {
                capabilities.pop();
                capabilities.last().map(|a| a.capability_id.clone())
            } else {
                None
            };
            Ok(AuthHttpScope {
                capabilities,
                next,
                extra: Default::default(),
            })
        }
    );
    register!(
        register_http_keys_list,
        context,
        i,
        store,
        m,
        i.service_account_id.is_some(),
        {
            let mut conn = store.pool().acquire().await?;
            let owner = m.authorize(&mut conn, i.service_account_id).await?;
            list(&mut conn, &m.tenant, &owner, i.after).await
        }
    );
    macro_rules! key {
        ($rpc:ident, $i:ident, $command:expr) => {
            register!(
                $rpc,
                context,
                $i,
                store,
                m,
                $i.service_account_id.is_some(),
                {
                    let identity = mutation(&context, &$i.idempotency_key, None, &$i)?;
                    let now = crate::clock::unix_now();
                    let command = $command;
                    let secret = matches!(command, Key::Issue(_) | Key::Rotate(_))
                        .then(|| {
                            TokenKind::HttpBearer
                                .generate()
                                .map_err(|_| AuthError::Unavailable)
                        })
                        .transpose()?;
                    let verifier = secret.as_deref().map(text_digest);
                    let invocation = IdKind::Audit.generate();
                    let (key_id, revision, issued): (Ulid, u64, String) = store
                        .mutate(stringify!($rpc), &identity, &$i, now, |tx| {
                            let (manager, command, verifier, nonce) = (
                                m.clone(),
                                command.clone(),
                                verifier.clone(),
                                invocation.clone(),
                            );
                            let account = $i.service_account_id;
                            Box::pin(async move {
                                let owner = manager.authorize(tx.conn(), account).await?;
                                let (key_id, revision) = command
                                    .apply(tx.conn(), &manager, &owner, verifier, now)
                                    .await?;
                                Ok((key_id, revision, nonce))
                            })
                        })
                        .await?;
                    Ok(AuthHttpKeyResult {
                        key_id,
                        revision: AuthRevision(revision.into()),
                        secret: secret.filter(|_| issued == invocation),
                        extra: Default::default(),
                    })
                }
            );
        };
    }
    key!(register_http_keys_issue, i, Key::Issue(i.clone()));
    key!(register_http_keys_rotate, i, Key::Rotate(i.clone()));
    key!(register_http_keys_reapprove, i, Key::Reapprove(i.clone()));
    key!(register_http_keys_revoke, i, Key::Revoke(i.clone()));
}

enum Account {
    Create(AuthServiceAccountCreateRequest),
    State(AuthServiceAccountStateRequest),
}

fn account_record(
    (id, name, enabled, revision): (String, String, bool, i64),
) -> Result<AuthServiceAccount, AuthError> {
    Ok(AuthServiceAccount {
        account_id: id.parse().map_err(|_| AuthError::Unavailable)?,
        name: name.into(),
        enabled,
        revision: AuthRevision((revision as u64).into()),
        extra: Default::default(),
    })
}

impl Account {
    async fn apply(
        self,
        conn: &mut PgConnection,
        tid: &str,
        now: i64,
    ) -> Result<AuthServiceAccount, AuthError> {
        let row: (String,String,bool,i64) = match self {
            Self::Create(i) => {
                sqlx::query_as("INSERT INTO trellis_platform.principals(principal_id,tenant_id,kind,state,service_account_name,version,created_at,
                                  updated_at)
                                VALUES($1,$2,'service_account','active',$3,1,$4,$4)
                                RETURNING principal_id, service_account_name, state='active', version")
                    .bind(IdKind::ServiceAccount.generate())
                    .bind(tid)
                    .bind(i.name.as_str())
                    .bind(now)
                    .fetch_one(&mut *conn)
                    .await?
            }
            Self::State(i) => sqlx::query_as("UPDATE trellis_platform.principals SET version=version+1,updated_at=$4,
                                              state=CASE WHEN $5 THEN 'active' ELSE 'disabled' END,disabled_at=CASE
                                                WHEN $5 THEN NULL ELSE $4::bigint END
                                              WHERE tenant_id=$1 AND principal_id=$2 AND kind='service_account'
                                                AND version=$3
                                              RETURNING principal_id, service_account_name, state='active', version")
                .bind(tid)
                .bind(requested_id(&i.account_id, &[IdKind::ServiceAccount])?)
                .bind(i.expected_revision.0 .0 as i64)
                .bind(now)
                .bind(i.enabled)
                .fetch_optional(&mut *conn)
                .await?
                .ok_or_else(|| AuthError::Conflict("stale service account".into()))?,
        };
        if !row.2 {
            super::outgoing::suspend_invalid(
                conn,
                tid,
                &super::EnforcementScope::Principal(row.0.clone()),
                now,
            )
            .await?;
        }
        account_record(row)
    }
}

async fn eligible(
    conn: &mut PgConnection,
    tid: &str,
    owner: &str,
    now: i64,
    after: &str,
) -> Result<Vec<AuthHttpApproval>, AuthError> {
    let rows = sqlx::query(
        "SELECT DISTINCT replace(e.capability_id,':.role.',':') AS selection_id,
         e.identity_generation, e.consent_revision, e.grants, c.title, c.description
         FROM trellis_platform.http_eligible e
         JOIN trellis_platform.capability_identities c
           ON c.tenant_id=e.capability_tenant_id AND c.capability_id=e.capability_id
           AND c.identity_generation=e.identity_generation
         WHERE e.tenant_id=$1 AND e.principal_id=$2 AND (e.expires_at IS NULL OR e.expires_at>$3)
         AND replace(e.capability_id,':.role.',':')>$4 ORDER BY selection_id LIMIT 51",
    )
    .bind(tid)
    .bind(owner)
    .bind(now)
    .bind(after)
    .fetch_all(conn)
    .await?;
    rows.into_iter()
        .map(|row| {
            Ok(AuthHttpApproval {
                capability_id: row.try_get::<String, _>("selection_id")?.into(),
                identity_generation: AuthRevision(
                    (row.try_get::<i64, _>("identity_generation")? as u64).into(),
                ),
                consent_revision: AuthRevision(
                    (row.try_get::<i64, _>("consent_revision")? as u64).into(),
                ),
                title: Some(row.try_get("title")?),
                description: Some(row.try_get("description")?),
                grants: row.try_get("grants")?,
                extra: Default::default(),
            })
        })
        .collect()
}

async fn list(
    conn: &mut PgConnection,
    tid: &str,
    owner: &str,
    after: Option<Ulid>,
) -> Result<AuthHttpKeys, AuthError> {
    let rows = sqlx::query("SELECT k.key_id,k.name,k.version,k.expires_at,k.last_used_at,k.verifier IS NULL AS revoked,k.pending_import,
                            ARRAY(SELECT subscription_id FROM trellis_platform.hook_destinations s
                            WHERE s.tenant_id=k.tenant_id AND customer->>'key'=k.key_id AND disabled_at IS NULL
                              ORDER BY subscription_id) AS subscriptions,
                            (SELECT jsonb_agg(jsonb_build_object('apiId',a.api_id,'generation',a.generation::text)
                              ORDER BY api_id)
                            FROM trellis_platform.http_key_apis a WHERE a.tenant_id=k.tenant_id
                              AND a.key_id=k.key_id) AS apis,
                            (SELECT jsonb_agg(jsonb_build_object('capabilityId',
                              replace(c.capability_id,':.role.',':'),'identityGeneration',c.identity_generation::text,
                            'consentRevision',c.consent_revision::text,'grants',c.grants) ORDER BY capability_id)
                            FROM trellis_platform.http_approvals c WHERE c.tenant_id=k.tenant_id
                              AND c.key_id=k.key_id) AS approvals
                            FROM trellis_platform.http_keys k WHERE k.tenant_id=$1 AND k.owner_id=$2
                              AND k.key_id>$3 ORDER BY k.key_id LIMIT 51")
        .bind(tid)
        .bind(owner)
        .bind(after.map(|id| id.to_string()).unwrap_or_default())
        .fetch_all(conn)
        .await?;
    let mut keys = Vec::new();
    for row in rows {
        keys.push(AuthHttpKey {
            key_id: row
                .try_get::<String, _>("key_id")?
                .parse()
                .map_err(|_| AuthError::Unavailable)?,
            owner_id: owner.parse().map_err(|_| AuthError::Unavailable)?,
            name: row.try_get::<String, _>("name")?.into(),
            revision: AuthRevision((row.try_get::<i64, _>("version")? as u64).into()),
            expires_at: row
                .try_get::<Option<i64>, _>("expires_at")?
                .map(timestamp)
                .transpose()?,
            last_used_at: row
                .try_get::<Option<i64>, _>("last_used_at")?
                .map(timestamp)
                .transpose()?,
            revoked: row.try_get("revoked")?,
            pending_import: row.try_get("pending_import")?,
            subscriptions: row
                .try_get::<Vec<String>, _>("subscriptions")?
                .into_iter()
                .map(|v| v.parse().map_err(|_| AuthError::Unavailable))
                .collect::<Result<_, _>>()?,
            apis: row.try_get::<sqlx::types::Json<Vec<_>>, _>("apis")?.0,
            approvals: row
                .try_get::<Option<sqlx::types::Json<Vec<_>>>, _>("approvals")?
                .map(|v| v.0)
                .unwrap_or_default(),
            extra: Default::default(),
        });
    }
    let next = if keys.len() > 50 {
        keys.pop();
        keys.last().map(|v| v.key_id)
    } else {
        None
    };
    Ok(AuthHttpKeys {
        keys,
        next,
        extra: Default::default(),
    })
}

#[derive(Clone)]
enum Key {
    Issue(AuthHttpIssueRequest),
    Rotate(AuthHttpRotateRequest),
    Reapprove(AuthHttpReapproveRequest),
    Revoke(AuthHttpKeyChangeRequest),
}

impl Key {
    async fn apply(
        self,
        conn: &mut PgConnection,
        m: &Manager,
        owner: &str,
        verifier: Option<String>,
        now: i64,
    ) -> Result<(Ulid, u64), AuthError> {
        let tid = &m.tenant;
        let stale = || AuthError::Conflict("key changed, expired or revoked".into());
        let (key, revision, apis, approvals) = match self {
            Self::Issue(i) => {
                let expiry = i
                    .expires_at
                    .map(|v| {
                        time::OffsetDateTime::parse(
                            v.as_str(),
                            &time::format_description::well_known::Rfc3339,
                        )
                        .map(|t| t.unix_timestamp())
                        .map_err(|_| AuthError::Invalid("invalid expiry".into()))
                    })
                    .transpose()?;
                if expiry.is_some_and(|d| d <= now) {
                    return Err(AuthError::Invalid("key expiry is in the past".into()));
                }
                let key = Ulid::generate_for(IdKind::HttpKey);
                sqlx::query("INSERT INTO trellis_platform.http_keys(tenant_id,key_id,owner_id,name,verifier,expires_at,approved_by,approved_at)
                             VALUES($1,$2,$3,$4,$5,$6,$7,$8)")
                    .bind(tid)
                    .bind(key.to_string())
                    .bind(owner)
                    .bind(i.name.as_str())
                    .bind(verifier)
                    .bind(expiry)
                    .bind(&m.actor)
                    .bind(now)
                    .execute(&mut *conn)
                    .await?;
                (key, 1, i.apis, i.approvals)
            }
            Self::Reapprove(i) => {
                let id = requested_id(&i.key_id, &[IdKind::HttpKey])?;
                let revision: i64 = sqlx::query_scalar("UPDATE trellis_platform.http_keys SET version=version+1,pending_import=false,approved_by=$5,approved_at=$6
                     WHERE tenant_id=$1 AND key_id=$2 AND owner_id=$3 AND version=$4 AND verifier IS NOT NULL
                       AND (expires_at IS NULL OR expires_at>$6) RETURNING version")
                    .bind(tid)
                    .bind(&id)
                    .bind(owner)
                    .bind(i.expected_revision.0 .0 as i64)
                    .bind(&m.actor)
                    .bind(now)
                    .fetch_optional(&mut *conn)
                    .await?
                    .ok_or_else(stale)?;
                sqlx::query(
                    "DELETE FROM trellis_platform.http_key_apis WHERE tenant_id=$1 AND key_id=$2",
                )
                .bind(tid)
                .bind(&id)
                .execute(&mut *conn)
                .await?;
                sqlx::query(
                    "DELETE FROM trellis_platform.http_approvals WHERE tenant_id=$1 AND key_id=$2",
                )
                .bind(tid)
                .bind(&id)
                .execute(&mut *conn)
                .await?;
                (i.key_id, revision as u64, i.apis, i.approvals)
            }
            Self::Rotate(i) => {
                let overlap = (i.overlap_seconds > 0).then_some(now + i64::from(i.overlap_seconds));
                let revision: i64 = sqlx::query_scalar("UPDATE trellis_platform.http_keys SET version=version+1,verifier=$5,
                     previous_verifier=CASE WHEN $6::bigint IS NULL THEN NULL ELSE verifier END,overlap_until=$6
                     WHERE tenant_id=$1 AND key_id=$2 AND owner_id=$3 AND version=$4 AND verifier IS NOT NULL
                       AND (expires_at IS NULL OR expires_at>$7) RETURNING version")
                    .bind(tid)
                    .bind(requested_id(&i.key_id, &[IdKind::HttpKey])?)
                    .bind(owner)
                    .bind(i.expected_revision.0 .0 as i64)
                    .bind(verifier)
                    .bind(overlap)
                    .bind(now)
                    .fetch_optional(conn)
                    .await?
                    .ok_or_else(stale)?;
                return Ok((i.key_id, revision as u64));
            }
            Self::Revoke(i) => {
                let revision: i64 = sqlx::query_scalar("UPDATE trellis_platform.http_keys SET version=version+1,verifier=NULL,previous_verifier=NULL,overlap_until=NULL
                     WHERE tenant_id=$1 AND key_id=$2 AND owner_id=$3 AND version=$4 AND verifier IS NOT NULL
                       RETURNING version")
                    .bind(tid)
                    .bind(requested_id(&i.key_id, &[IdKind::HttpKey])?)
                    .bind(owner)
                    .bind(i.expected_revision.0 .0 as i64)
                    .fetch_optional(conn)
                    .await?
                    .ok_or_else(stale)?;
                return Ok((i.key_id, revision as u64));
            }
        };
        if apis.is_empty() || apis.len() > 100 || approvals.len() > 200 {
            return Err(AuthError::Invalid(
                "select 1–100 HTTP APIs and up to 200 capabilities".into(),
            ));
        }
        let count = sqlx::query("INSERT INTO trellis_platform.http_key_apis(tenant_id,key_id,api_id,generation)
                                 SELECT $1,$2,a.api_id,a.generation FROM jsonb_to_recordset($3)
                                   AS s(\"apiId\" text,generation bigint)
                                 JOIN trellis_platform.http_apis a ON a.tenant_id=$1 AND a.api_id=s.\"apiId\"
                                   AND a.generation=s.generation AND NOT a.retired
                                 ON CONFLICT DO NOTHING")
            .bind(tid)
            .bind(key.to_string())
            .bind(serde_json::to_value(&apis)?)
            .execute(&mut *conn)
            .await?
            .rows_affected();
        if count != apis.len() as u64 {
            return Err(AuthError::Conflict("invalid or stale API selection".into()));
        }
        // Bind the approval to the catalog that owns the grant. Built-in
        // capabilities live in system even for a workspace-local principal.
        let approved = sqlx::query(
            r#"INSERT INTO trellis_platform.http_approvals
                 (tenant_id,key_id,capability_tenant_id,capability_id,identity_generation,consent_revision,grants)
               SELECT DISTINCT $1,$2,c.capability_tenant_id,c.capability_id,c.identity_generation,
                      c.consent_revision,c.grants
               FROM jsonb_to_recordset($3) a("capabilityId" text,"identityGeneration" bigint,
                                              "consentRevision" bigint,grants text)
               JOIN trellis_platform.http_eligible c ON c.tenant_id=$1 AND c.principal_id=$4
                 AND replace(c.capability_id,':.role.',':')=a."capabilityId" AND c.identity_generation=a."identityGeneration"
                 AND c.consent_revision=a."consentRevision" AND c.grants=a.grants
               WHERE c.expires_at IS NULL OR c.expires_at>$5"#,
        )
        .bind(tid)
        .bind(key.to_string())
        .bind(serde_json::to_value(&approvals)?)
        .bind(owner)
        .bind(now)
        .execute(conn)
        .await?;
        if approved.rows_affected() != approvals.len() as u64 {
            return Err(AuthError::Denied);
        }
        Ok((key, revision))
    }
}
