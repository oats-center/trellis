//! Stage approval for one locked package, record version and current consent.
//! A submission never changes effective authority before catalog acceptance.
use super::*;
use crate::platform::auth::{catalog, postgres::digest};
use serde_json::json;
use sqlx::Row;
use std::collections::BTreeSet;

// Startup rehearses built-in upgrades against the previous installation,
// before applying migrations. That installation cannot have HTTP approvals
// to invalidate or renew until it has the consent view.
pub(in crate::platform::auth) async fn available(
    conn: &mut PgConnection,
) -> Result<bool, AuthError> {
    Ok(
        sqlx::query_scalar("SELECT to_regclass('trellis_platform.http_consents') IS NOT NULL")
            .fetch_one(conn)
            .await?,
    )
}

impl Manager {
    pub(super) async fn preview(
        &self,
        conn: &mut PgConnection,
        input: &AuthHttpPreviewRequest,
        selections: &[AuthDigest],
    ) -> Result<AuthHttpPreview, AuthError> {
        self.authorize(conn, None).await?;
        let tid = &self.tenant;
        if input.tenant_id.as_ref().is_some_and(|t| t.as_str() != tid) {
            return Err(AuthError::Denied);
        }
        let package: trellis_idl::PackageEvidence =
            serde_json::from_value(serde_json::to_value(&input.package_evidence)?)?;
        let package_digest = digest(&package)?;
        let graph = trellis_idl::compile_evidence(package)
            .map_err(|e| AuthError::Invalid(e.to_string()))?;
        let api = input.api_id.as_str();
        let proposed = catalog::resolve_api(&graph, api)?;
        let mut requested = selections
            .iter()
            .map(|s| s.as_str())
            .collect::<BTreeSet<_>>();
        let meanings = proposed
            .definition()
            .capabilities()
            .iter()
            .map(|(id, c)| (id.to_string(), json!({"grants":c.grants,"hooks":c.hooks})))
            .collect::<serde_json::Map<_, _>>();
        let rows=sqlx::query(
            "SELECT a.record_id,a.owner_id,a.capability_id,a.version,a.identity_generation,a.consent_revision,
                    c.grants, $4::jsonb->a.capability_id->>'grants' AS proposed
             FROM trellis_platform.http_consents a
             JOIN trellis_platform.principals p ON p.principal_id=a.owner_id AND p.tenant_id=a.tenant_id
             JOIN trellis_platform.capability_identities c ON c.tenant_id=$2 AND c.capability_id=a.capability_id
                AND c.identity_generation=a.identity_generation AND c.consent_revision=a.consent_revision
             WHERE a.tenant_id=$1 AND c.api_id=$3 AND c.state='active' AND p.state='active' AND p.kind='service_account'
                AND (a.expires_at IS NULL OR a.expires_at>$5) AND a.record_id>$6
                AND ($4::jsonb ? a.capability_id)
                AND (c.grants<>$4->a.capability_id->>'grants' OR to_jsonb(c.managed_hooks)<>$4->a.capability_id->'hooks')
             ORDER BY a.record_id FETCH FIRST 51 ROWS WITH TIES")
            .bind(tid)
            .bind(catalog::api_tenant_id(tid, api))
            .bind(api)
            .bind(serde_json::Value::Object(meanings))
            .bind(crate::clock::unix_now())
            .bind(input.after.map(|id| id.to_string()).unwrap_or_default())
            .fetch_all(&mut *conn).await?;
        let mut records = Vec::new();
        let mut next = None;
        let mut previous = String::new();
        for r in rows {
            let id: &str = r.try_get("record_id")?;
            if records.len() >= 50 && previous != id {
                next = Some(previous.parse().map_err(|_| AuthError::Unavailable)?);
                break;
            }
            let owner: &str = r.try_get("owner_id")?;
            let cap: &str = r.try_get("capability_id")?;
            let version: i64 = r.try_get("version")?;
            let generation: i64 = r.try_get("identity_generation")?;
            let consent: i64 = r.try_get("consent_revision")?;
            let selection = digest(&(
                tid,
                &package_digest,
                id,
                owner,
                cap,
                version,
                generation,
                consent,
            ))?;
            if requested.remove(selection.as_str()) {
                sqlx::query(
                    "INSERT INTO trellis_platform.http_staged_approvals
                        (tenant_id,record_id,capability_id,package_digest,version,identity_generation,consent_revision,reviewer)
                     VALUES ($1,$2,$3,$4,$5,$6,$7,$8)
                     ON CONFLICT (tenant_id,record_id,capability_id) DO UPDATE SET
                        package_digest=excluded.package_digest,version=excluded.version,
                        identity_generation=excluded.identity_generation,consent_revision=excluded.consent_revision,
                        reviewer=excluded.reviewer")
                    .bind(tid).bind(id).bind(cap).bind(&package_digest).bind(version)
                    .bind(generation).bind(consent).bind(&self.actor).execute(&mut *conn).await?;
            }
            records.push(serde_json::from_value(json!({
                "ownerId":owner,"recordId":id,"capabilityId":trellis_idl::role_selection_id(cap),"selection":selection,
                "approved":r.try_get::<String,_>("grants")?,"proposed":r.try_get::<String,_>("proposed")?
            }))?);
            id.clone_into(&mut previous);
        }
        if !requested.is_empty() {
            return Err(AuthError::Conflict(
                "Access changed. Review the proposed package again.".into(),
            ));
        }
        Ok(AuthHttpPreview {
            records,
            next,
            extra: Default::default(),
        })
    }
}

pub(in crate::platform::auth) async fn activate(
    conn: &mut PgConnection,
    tid: &str,
    review: &catalog::ApiReview,
    now: i64,
) -> Result<(), AuthError> {
    let staged = sqlx::query(
        "DELETE FROM trellis_platform.http_staged_approvals
         WHERE (tenant_id=$1 OR $1='system') AND capability_id=ANY($2)
         RETURNING *",
    )
    .bind(tid)
    .bind(&review.consent_changes)
    .fetch_all(&mut *conn)
    .await?;
    if staged.is_empty() {
        return Ok(());
    }
    let package = digest(&review.proposed)?;
    for record in staged {
        if record.try_get::<&str, _>("package_digest")? != package {
            continue;
        }
        let reviewer: &str = record.try_get("reviewer")?;
        let workspace: &str = record.try_get("tenant_id")?;
        match Store::require_tenant_capability(conn, reviewer, workspace, ADMIN.capability_id())
            .await
        {
            Ok(_) => {}
            Err(AuthError::Denied) => continue,
            Err(e) => return Err(e),
        }
        let id: &str = record.try_get("record_id")?;
        let sql = if id.starts_with("AK") {
            "UPDATE trellis_platform.http_approvals a SET grants=c.grants,consent_revision=c.consent_revision
             FROM trellis_platform.http_keys k,trellis_platform.http_eligible c
             WHERE k.tenant_id=$1 AND k.key_id=$2 AND k.version=$3 AND NOT k.pending_import
               AND k.verifier IS NOT NULL AND (k.expires_at IS NULL OR k.expires_at>$7)
               AND a.tenant_id=$1 AND a.key_id=$2 AND a.capability_id=$4
               AND a.identity_generation=$5 AND a.consent_revision=$6
               AND c.tenant_id=$1 AND c.principal_id=k.owner_id AND c.capability_id=$4
               AND c.identity_generation=$5 AND c.consent_revision=$6+1 AND (c.expires_at IS NULL OR c.expires_at>$7)"
        } else {
            "UPDATE trellis_platform.hook_destinations d
             SET customer=jsonb_set(d.customer,'{approval,consent}',to_jsonb($6::bigint+1))
             FROM trellis_platform.http_eligible c
             WHERE d.tenant_id=$1 AND d.subscription_id=$2 AND d.version=$3 AND NOT d.suspended AND d.disabled_at IS NULL
               AND d.customer->'approval'->>'capability'=$4 AND (d.customer->'approval'->>'identity')::bigint=$5
               AND (d.customer->'approval'->>'consent')::bigint=$6
               AND c.tenant_id=$1 AND c.principal_id=d.subscriber AND c.capability_id=$4
               AND c.identity_generation=$5 AND c.consent_revision=$6+1 AND (c.expires_at IS NULL OR c.expires_at>$7)"
        };
        sqlx::query(sql)
            .bind(workspace)
            .bind(id)
            .bind(record.try_get::<i64, _>("version")?)
            .bind(record.try_get::<&str, _>("capability_id")?)
            .bind(record.try_get::<i64, _>("identity_generation")?)
            .bind(record.try_get::<i64, _>("consent_revision")?)
            .bind(now)
            .execute(&mut *conn)
            .await?;
    }
    Ok(())
}
