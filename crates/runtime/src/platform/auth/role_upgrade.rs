//! Data conversion performed inside acceptance of each built-in API's first role catalog.
use std::collections::{BTreeMap, BTreeSet};

use sqlx::{types::Json, PgConnection};
use trellis_protocol::model::IdKind;

use super::policy::RoleCapabilityRef;
use super::postgres::{AuthError, SYSTEM_TENANT_ID};
use super::queries::audit::insert_audit_entry;
use super::CONSOLE_CLIENT_ID;

pub(super) async fn migrate(conn: &mut PgConnection, api: &str, now: i64) -> Result<(), AuthError> {
    let identities: Vec<(String, i64, String, Vec<String>)> = sqlx::query_as(
        "SELECT capability_id, identity_generation, kind, member_capability_ids
         FROM trellis_platform.capability_identities
         WHERE tenant_id=$1 AND api_id=$2 AND state='active' ORDER BY capability_id",
    )
    .bind(SYSTEM_TENANT_ID)
    .bind(api)
    .fetch_all(&mut *conn)
    .await?;
    let mut permissions = BTreeMap::new();
    let mut groups = Vec::new();
    for (id, generation, kind, members) in identities {
        let generation = u64::try_from(generation).map_err(|_| AuthError::Unavailable)?;
        if kind == "group" {
            groups.push((id, generation, members));
        } else {
            permissions.insert(id, generation);
        }
    }
    // Prefer a single complete job role to several overlapping narrower roles.
    groups.sort_by_key(|(_, _, members)| std::cmp::Reverse(members.len()));
    let ids: Vec<_> = permissions.keys().cloned().collect();
    let roles: Vec<(String, String, Json<Vec<RoleCapabilityRef>>)> = sqlx::query_as(
        "SELECT role_id, tenant_id, capabilities_json FROM trellis_platform.roles
         WHERE state='active' AND capability_ids && $1 FOR UPDATE",
    )
    .bind(&ids)
    .fetch_all(&mut *conn)
    .await?;
    for (role, tenant, Json(mut refs)) in roles {
        let mut covered = BTreeSet::new();
        let mut removed = BTreeSet::new();
        let mut remaining = BTreeSet::new();
        refs.retain(|item| {
            if item.tenant_id != SYSTEM_TENANT_ID {
                return true;
            }
            if let Some(generation) = permissions.get(&item.capability_id) {
                removed.insert(item.capability_id.clone());
                if *generation == item.capability_generation {
                    remaining.insert(item.capability_id.clone());
                }
                return false;
            }
            if let Some((_, _, members)) = groups.iter().find(|(id, generation, _)| {
                id == &item.capability_id && *generation == item.capability_generation
            }) {
                covered.extend(members.iter().cloned());
            }
            true
        });
        if removed.is_empty() {
            continue;
        }
        remaining.retain(|id| !covered.contains(id));
        covered.extend(remaining.iter().cloned());
        let mut added = Vec::new();
        for (id, generation, members) in &groups {
            if members.iter().all(|m| covered.contains(m))
                && members.iter().any(|m| remaining.contains(m))
            {
                refs.push(RoleCapabilityRef {
                    tenant_id: SYSTEM_TENANT_ID.into(),
                    capability_id: id.clone(),
                    capability_generation: *generation,
                });
                added.push(id);
                for member in members {
                    remaining.remove(member);
                }
            }
        }
        refs.sort_by(|a, b| a.capability_id.cmp(&b.capability_id));
        let names: Vec<_> = refs.iter().map(|item| &item.capability_id).collect();
        sqlx::query(
            "UPDATE trellis_platform.roles SET capabilities_json=$2, capability_ids=$3,
             revision=revision+1, updated_at=$4 WHERE role_id=$1 AND state='active'",
        )
        .bind(&role)
        .bind(Json(&refs))
        .bind(names)
        .bind(now)
        .execute(&mut *conn)
        .await?;
        insert_audit_entry(
            conn,
            &IdKind::Audit.generate(),
            Some(&tenant),
            None,
            "role.migrate",
            &role,
            &serde_json::json!({
                "apiId": api, "removed": removed, "added": added, "unmapped": remaining
            }),
            now,
        )
        .await?;
    }

    // Deployment grants are reconciled with the service or device IDL. Individual
    // grants to people and service accounts must never turn into role assignments.
    let retired: Vec<(String, String, String)> = sqlx::query_as(
        "DELETE FROM trellis_platform.direct_capabilities d USING trellis_platform.principals p
         WHERE d.principal_id=p.principal_id AND p.kind IN ('user','service_account')
           AND d.capability_tenant_id=$1 AND d.capability_id=ANY($2)
         RETURNING d.tenant_id, d.principal_id, d.capability_id",
    )
    .bind(SYSTEM_TENANT_ID)
    .bind(&ids)
    .fetch_all(&mut *conn)
    .await?;
    for (tenant, principal, permission) in retired {
        insert_audit_entry(
            conn,
            &IdKind::Audit.generate(),
            Some(&tenant),
            None,
            "grant.retire",
            &principal,
            &serde_json::json!({"apiId": api, "removed": [permission]}),
            now,
        )
        .await?;
    }

    retire_preapprovals(conn, SYSTEM_TENANT_ID, api, &ids, now).await
}

/// Client preapprovals are stored by name without an identity generation.
/// Never let the next occupant of a retired name inherit a consent bypass.
pub(super) async fn retire_preapprovals(
    conn: &mut PgConnection,
    owner: &str,
    api: &str,
    ids: &[String],
    now: i64,
) -> Result<(), AuthError> {
    // The bundled Console has a system-managed allowlist. External applications
    // need an explicit decision before a new role can bypass consent.
    let clients: Vec<(String, String, Json<Vec<String>>)> = sqlx::query_as(
        "SELECT tenant_id, client_id, implied_capabilities_json FROM trellis_platform.oauth_clients
         WHERE client_id<>$1 AND implied_capabilities_json ?| $2
           AND ($3='system' OR tenant_id=$3) FOR UPDATE",
    )
    .bind(CONSOLE_CLIENT_ID)
    .bind(ids)
    .bind(owner)
    .fetch_all(&mut *conn)
    .await?;
    for (tenant, client, Json(mut implied)) in clients {
        let mut removed = Vec::new();
        implied.retain(|id| {
            if ids.contains(id) {
                removed.push(id.clone());
                return false;
            }
            true
        });
        sqlx::query(
            "UPDATE trellis_platform.oauth_clients SET implied_capabilities_json=$2,
             revision=revision+1, updated_at=$3 WHERE client_id=$1",
        )
        .bind(&client)
        .bind(Json(implied))
        .bind(now)
        .execute(&mut *conn)
        .await?;
        insert_audit_entry(
            conn,
            &IdKind::Audit.generate(),
            Some(&tenant),
            None,
            "client.migrate",
            &client,
            &serde_json::json!({"apiId": api, "removed": removed}),
            now,
        )
        .await?;
    }
    Ok(())
}
