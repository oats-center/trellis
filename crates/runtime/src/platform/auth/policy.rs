use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use sqlx::PgConnection;
use trellis_protocol::model::IdKind;
use trellis_protocol::{
    AuthorityApi, AuthorityProvider, CapabilityAuthority, SessionBinding, U64s,
};

use super::authorization_sessions::Credential;
use super::postgres::{
    changed_since, expect_revision, AuthError, Mutation, PgTx, PostgresAuthorizationStore,
    DEFAULT_TENANT_ID,
};
use super::revocation::EnforcementScope;
use super::Administration;

/// Stored capability reference inside `trellis_platform.roles.capabilities_json`.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct RoleCapabilityRef {
    pub(super) tenant_id: String,
    pub(super) capability_id: String,
    pub(super) capability_generation: u64,
}

/// Stored OIDC role mapping entry inside `trellis_platform.oidc_providers.role_mappings_json`.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct StoredOidcRoleMapping {
    pub(super) mapping_id: String,
    pub(super) claim_name: String,
    pub(super) claim_value: String,
    pub(super) roles: Vec<StoredOidcMappingRole>,
    pub(super) revision: u64,
}

/// Stored role reference inside [`StoredOidcRoleMapping`].
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct StoredOidcMappingRole {
    pub(super) role_id: String,
    pub(super) role_generation: u64,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub(crate) struct CapabilitySelection {
    pub(crate) required: Vec<String>,
    pub(crate) optional: Vec<String>,
}

#[derive(Clone, Debug)]
pub(crate) struct Evaluation {
    pub(crate) principal_id: String,
    pub(crate) principal_kind: trellis_protocol::PrincipalKind,
    pub(crate) binding: SessionBinding,
    pub(crate) login_session_id: Option<String>,
    pub(crate) selection: CapabilitySelection,
    pub(crate) capabilities: Vec<CapabilityAuthority>,
    pub(crate) required_missing: Vec<String>,
    pub(crate) apis: Vec<AuthorityApi>,
    pub(crate) providers: Vec<AuthorityProvider>,
    pub(crate) resource_bindings_digest: Option<String>,
    pub(crate) capability_deadlines: BTreeMap<String, i64>,
    pub(crate) root_not_after: i64,
    /// Issuance limit for the complete current set, not a shared root limit.
    pub(crate) not_after: i64,
    pub(crate) explanations: BTreeMap<String, Vec<String>>,
    /// The installed instance a native credential is bound to.
    pub(super) native: Option<std::sync::Arc<super::native_projection::NativeInstanceProjection>>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) enum PolicyMutation {
    RolePut {
        role_id: String,
        expected_revision: u64,
        title: String,
        description: String,
        capabilities: Vec<String>,
    },
    RoleDelete {
        role_id: String,
        expected_revision: u64,
    },
    RoleAssign {
        principal_id: String,
        role_id: String,
        expected_revision: u64,
        expires_at: Option<i64>,
    },
    RoleRevoke {
        principal_id: String,
        role_id: String,
        expected_revision: u64,
    },
    CapabilityGrant {
        principal_id: String,
        capability_id: String,
        expected_revision: u64,
        expires_at: Option<i64>,
    },
    CapabilityRevoke {
        principal_id: String,
        capability_id: String,
        expected_revision: u64,
    },
    ClientState {
        client_id: String,
        expected_revision: u64,
        state: String,
    },
    PrincipalState {
        principal_id: String,
        expected_revision: u64,
        state: String,
    },
    ConsentRevoke {
        principal_id: String,
        client_id: String,
        binding_kind: String,
        binding_value: String,
        capability_id: Option<String>,
    },
    OidcMappingPut {
        mapping_id: String,
        provider_id: String,
        claim_name: String,
        claim_value: String,
        role_ids: Vec<String>,
        expected_revision: u64,
    },
    OidcMappingDelete {
        mapping_id: String,
        expected_revision: u64,
    },
}

fn to_u64(value: i64) -> Result<u64, AuthError> {
    u64::try_from(value).map_err(|_| AuthError::Unavailable)
}

fn to_i64(value: u64) -> Result<i64, AuthError> {
    i64::try_from(value).map_err(|_| AuthError::Invalid("numeric value out of range".into()))
}

pub(super) async fn capability_with_tenant(
    conn: &mut PgConnection,
    workspace: Option<&str>,
    capability_id: &str,
) -> Result<(String, CapabilityAuthority), AuthError> {
    if trellis_idl::role_member_name(capability_id).is_some() {
        return Err(AuthError::Invalid("select a whole API role".into()));
    }
    active_capabilities(conn, workspace, &[capability_id])
        .await?
        .remove(capability_id)
        .ok_or_else(|| AuthError::NotFound(format!("no capability {capability_id}")))
}

async fn active_capabilities(
    conn: &mut PgConnection,
    workspace: Option<&str>,
    ids: &[&str],
) -> Result<BTreeMap<String, (String, CapabilityAuthority)>, AuthError> {
    let rows: Vec<(String, String, i64, i64)> = sqlx::query_as(
        "SELECT DISTINCT ON (capability_id) capability_id, tenant_id, identity_generation, consent_revision \
         FROM trellis_platform.capability_identities \
         WHERE capability_id = ANY($1) AND state = 'active' \
           AND ($2::text IS NULL OR tenant_id IN ($2, 'system')) \
         ORDER BY capability_id, (tenant_id = 'system') DESC, tenant_id",
    )
    .bind(ids)
    .bind(workspace)
    .fetch_all(conn)
    .await?;
    let mut result = BTreeMap::new();
    for (id, tenant, generation, revision) in rows {
        result.insert(
            id.clone(),
            (
                tenant,
                CapabilityAuthority {
                    capability_id: id,
                    identity_generation: U64s::new(to_u64(generation)?),
                    consent_revision: U64s::new(to_u64(revision)?),
                },
            ),
        );
    }
    Ok(result)
}

pub(super) async fn capability(
    conn: &mut PgConnection,
    capability_id: &str,
) -> Result<CapabilityAuthority, AuthError> {
    Ok(capability_with_tenant(conn, None, capability_id).await?.1)
}

pub(super) async fn role_with_tenant(
    conn: &mut PgConnection,
    role_id: &str,
) -> Result<(String, u64, u64), AuthError> {
    let row: Option<(String, i64, i64)> = sqlx::query_as(
        "SELECT tenant_id, identity_generation, revision \
         FROM trellis_platform.roles \
         WHERE role_id = $1 AND state = 'active'",
    )
    .bind(role_id)
    .fetch_optional(conn)
    .await?;
    let (tenant_id, generation, revision) =
        row.ok_or_else(|| AuthError::NotFound(format!("no role {role_id}")))?;
    Ok((tenant_id, to_u64(generation)?, to_u64(revision)?))
}

pub(super) async fn role(conn: &mut PgConnection, role_id: &str) -> Result<(u64, u64), AuthError> {
    let (_, generation, revision) = role_with_tenant(conn, role_id).await?;
    Ok((generation, revision))
}

#[derive(Debug)]
pub(super) struct Entitlement {
    pub(super) deadline: Option<i64>,
    pub(super) sources: Vec<String>,
}

/// The current members of an active group, or `None` for a capability.
pub(super) async fn current_members(
    conn: &mut PgConnection,
    id: &str,
) -> Result<Option<Vec<String>>, AuthError> {
    Ok(active_groups(conn, &[id], None).await?.remove(id))
}

// Resolve all selected groups in this snapshot. An empty group must still
// appear, and membership is scoped to the tenant that owns the group.
async fn active_groups(
    conn: &mut PgConnection,
    ids: &[&str],
    workspace: Option<&str>,
) -> Result<BTreeMap<String, Vec<String>>, AuthError> {
    let rows: Vec<(String, Vec<String>)> = sqlx::query_as(
        "SELECT g.capability_id, ARRAY( \
            SELECT m.capability_id FROM trellis_platform.capability_identities m \
            WHERE m.tenant_id = g.tenant_id AND m.state = 'active' \
              AND m.capability_id = ANY(g.member_capability_ids) ORDER BY m.capability_id \
         ) FROM ( \
            SELECT DISTINCT ON (capability_id) capability_id, tenant_id, member_capability_ids \
            FROM trellis_platform.capability_identities \
            WHERE capability_id = ANY($1) AND state = 'active' AND kind = 'group' \
              AND ($2::text IS NULL OR tenant_id IN ($2, 'system')) \
            ORDER BY capability_id, (tenant_id = 'system') DESC, tenant_id \
         ) g",
    )
    .bind(ids)
    .bind(workspace)
    .fetch_all(conn)
    .await?;
    Ok(rows.into_iter().collect())
}

/// An app's "allowed without asking" list with each listed group's current
/// members, so a listed group allows what it contains.
pub(super) async fn with_members(
    conn: &mut PgConnection,
    listed: Vec<String>,
) -> Result<Vec<String>, AuthError> {
    let ids: Vec<_> = listed.iter().map(String::as_str).collect();
    let groups = active_groups(conn, &ids, None).await?;
    let mut all = listed.clone();
    for id in &listed {
        if let Some(members) = groups.get(id) {
            all.extend(
                members
                    .iter()
                    .map(|member| trellis_idl::role_selection_id(member)),
            );
        }
    }
    Ok(all)
}

// New built-in roles share the published dispatch identities. The five
// original groups retain their partial, optional-grant semantics.
pub(super) fn whole_role(id: &str, members: &[String]) -> bool {
    members
        .iter()
        .any(|member| trellis_idl::role_member_name(member).is_some())
        || (id.starts_with("trellis.")
            && !id.contains('/')
            && !matches!(
                id,
                "trellis.auth.v1:account"
                    | "trellis.auth.v1:administration"
                    | "trellis.jobs.v1:operator"
                    | "trellis.events.v1:operator"
                    | "trellis.health.v1:monitor"
            ))
}

/// Whether entitlements cover a selected capability or group: for a group,
/// any current member, or every one for API roles and required groups.
pub(super) async fn covers(
    conn: &mut PgConnection,
    entitled: &BTreeMap<String, Entitlement>,
    id: &str,
    whole: bool,
) -> Result<bool, AuthError> {
    Ok(match current_members(conn, id).await? {
        Some(members) if whole || whole_role(id, &members) => {
            !members.is_empty() && members.iter().all(|member| entitled.contains_key(member))
        }
        Some(members) => members.iter().any(|member| entitled.contains_key(member)),
        None => entitled.contains_key(id),
    })
}

/// The one entitlement union used by display, approval, issuance and enforcement.
/// Deadlines are unioned per capability: losing one path cannot remove another.
pub(super) async fn entitlements(
    conn: &mut PgConnection,
    principal: &str,
    login: Option<&str>,
    now: i64,
) -> Result<BTreeMap<String, Entitlement>, AuthError> {
    let mut values: BTreeMap<String, Entitlement> = BTreeMap::new();
    let mut sources: Vec<(String, Option<i64>, String)> = sqlx::query_as(
        "SELECT c.capability_id, d.expires_at, \
                CASE WHEN d.tenant_id IN ('default', 'system') THEN 'direct'::TEXT \
                     ELSE 'tenant:' || d.tenant_id || ':direct' END \
         FROM trellis_platform.direct_capabilities d \
         JOIN trellis_platform.capability_identities c \
           ON c.tenant_id = d.capability_tenant_id \
          AND c.capability_id = d.capability_id \
          AND c.identity_generation = d.capability_generation \
         WHERE d.principal_id = $1 \
           AND c.state = 'active' \
           AND (d.expires_at IS NULL OR d.expires_at > $2) \
         UNION ALL \
         SELECT c.capability_id, a.expires_at, \
                CASE WHEN r.tenant_id IN ('default', 'system') THEN 'role:' || r.role_id \
                     ELSE 'tenant:' || r.tenant_id || ':role:' || r.role_id END \
         FROM trellis_platform.role_assignments a \
         JOIN trellis_platform.roles r \
           ON r.role_id = a.role_id \
          AND r.identity_generation = a.role_generation \
         CROSS JOIN LATERAL jsonb_to_recordset(r.capabilities_json) \
           AS rc(\"tenantId\" TEXT, \"capabilityId\" TEXT, \"capabilityGeneration\" BIGINT) \
         JOIN trellis_platform.capability_identities c \
           ON c.tenant_id = rc.\"tenantId\" \
          AND c.capability_id = rc.\"capabilityId\" \
          AND c.identity_generation = rc.\"capabilityGeneration\" \
         WHERE a.principal_id = $1 \
           AND r.state = 'active' \
           AND c.state = 'active' \
           AND (a.expires_at IS NULL OR a.expires_at > $2)",
    )
    .bind(principal)
    .bind(now)
    .fetch_all(&mut *conn)
    .await?;

    if let Some(login) = login {
        // Only verified claims saved by the login boundary are consulted. No
        // caller claim payload or dependency revision enters this calculation.
        // Refresh only the selected upstream identity: another linked subject
        // at the same provider cannot remove or supply this login's roles.
        let claims_row: Option<(serde_json::Value, i64, serde_json::Value)> = sqlx::query_as(
            "SELECT latest.verified_claims_json, latest.fresh_until, p.role_mappings_json \
             FROM trellis_platform.login_sessions own \
             JOIN trellis_platform.login_sessions latest \
               ON latest.principal_id = own.principal_id \
              AND latest.provider_id = own.provider_id \
              AND latest.upstream_subject = own.upstream_subject \
             JOIN trellis_platform.oidc_providers p \
               ON p.provider_id = latest.provider_id \
             WHERE own.login_session_id = $1 \
               AND own.principal_id = $2 \
               AND own.revoked_at IS NULL \
               AND own.expires_at > $3 \
               AND latest.observation_order = ( \
                   SELECT max(observation_order) \
                   FROM trellis_platform.login_sessions observation \
                   WHERE observation.principal_id = own.principal_id \
                     AND observation.provider_id = own.provider_id \
                     AND observation.upstream_subject = own.upstream_subject \
               ) \
               AND latest.revoked_at IS NULL \
               AND latest.expires_at > $3 \
               AND latest.fresh_until > $3 \
               AND p.state = 'active'",
        )
        .bind(login)
        .bind(principal)
        .bind(now)
        .fetch_optional(&mut *conn)
        .await?;

        if let Some((claims, fresh_until, mappings_json)) = claims_row {
            let mappings: Vec<StoredOidcRoleMapping> = serde_json::from_value(mappings_json)?;
            for mapping in mappings {
                let claim = claims.pointer(&mapping.claim_name);
                let matched = claim.is_some_and(|claim| {
                    claim.as_str() == Some(&mapping.claim_value)
                        || claim.as_array().is_some_and(|items| {
                            items
                                .iter()
                                .any(|item| item.as_str() == Some(&mapping.claim_value))
                        })
                });
                if !matched {
                    continue;
                }
                for role_ref in &mapping.roles {
                    let role_caps: Vec<(String, String)> = sqlx::query_as(
                        "SELECT c.capability_id, r.tenant_id \
                         FROM trellis_platform.roles r \
                         CROSS JOIN LATERAL jsonb_to_recordset(r.capabilities_json) \
                           AS rc(\"tenantId\" TEXT, \"capabilityId\" TEXT, \"capabilityGeneration\" BIGINT) \
                         JOIN trellis_platform.capability_identities c \
                           ON c.tenant_id = rc.\"tenantId\" \
                          AND c.capability_id = rc.\"capabilityId\" \
                          AND c.identity_generation = rc.\"capabilityGeneration\" \
                         WHERE r.role_id = $1 \
                           AND r.identity_generation = $2 \
                           AND r.state = 'active' \
                           AND c.state = 'active'",
                    )
                    .bind(&role_ref.role_id)
                    .bind(to_i64(role_ref.role_generation)?)
                    .fetch_all(&mut *conn)
                    .await?;
                    for (capability_id, role_tenant_id) in role_caps {
                        let source = if role_tenant_id == "default" || role_tenant_id == "system" {
                            format!("oidc:{}", mapping.mapping_id)
                        } else {
                            format!("tenant:{role_tenant_id}:oidc:{}", mapping.mapping_id)
                        };
                        sources.push((capability_id, Some(fresh_until), source));
                    }
                }
            }
        }
    }

    // The default administrator holds every administrative capability by
    // being the default administrator; no grant, role or mapping can take it.
    let protected: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM trellis_platform.installation \
         WHERE id = 1 AND bootstrap_admin_principal_id = $1)",
    )
    .bind(principal)
    .fetch_one(&mut *conn)
    .await?;
    if protected {
        for administration in super::Administration::ALL {
            sources.push((
                administration.capability_id().into(),
                None,
                "administrator".into(),
            ));
        }
    }

    // Every active user holds the "account" group: using one's own account
    // needs no role. Its RPCs act only on the caller's own account.
    let user: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM trellis_platform.principals \
         WHERE principal_id = $1 AND kind = 'user' AND state = 'active')",
    )
    .bind(principal)
    .fetch_one(&mut *conn)
    .await?;
    if user {
        sources.push(("trellis.auth.v1:account".into(), None, "account".into()));
        sources.push((
            "trellis.auth.v1:httpKeys.personal".into(),
            None,
            "account".into(),
        ));
    }

    // Holding a group is holding its current members.
    let ids: Vec<_> = sources.iter().map(|(id, _, _)| id.as_str()).collect();
    let groups = active_groups(conn, &ids, None).await?;
    let mut expanded = Vec::new();
    for (id, deadline, source) in &sources {
        for member in groups.get(id).into_iter().flatten() {
            expanded.push((member.clone(), *deadline, source.clone()));
        }
    }
    sources.extend(expanded);
    for (capability, deadline, source) in sources {
        values
            .entry(capability)
            .and_modify(|current| {
                current.deadline = match (current.deadline, deadline) {
                    (Some(a), Some(b)) => Some(a.max(b)),
                    _ => None,
                };
                current.sources.push(source.clone());
            })
            .or_insert(Entitlement {
                deadline,
                sources: vec![source],
            });
    }
    Ok(values)
}

pub(super) async fn evaluate(
    conn: &mut PgConnection,
    credential: &Credential,
    now: i64,
) -> Result<Evaluation, AuthError> {
    let root = super::authorization_sessions::credential_snapshot(conn, credential, now).await?;
    let entitled = entitlements(
        conn,
        &root.principal_id,
        root.login_session_id.as_deref(),
        now,
    )
    .await?;
    let workspace = root
        .native
        .as_ref()
        .map(|instance| instance.tenant_id.clone());
    let workspace = workspace.as_deref();
    let mut result = Evaluation {
        principal_id: root.principal_id,
        principal_kind: root.principal_kind,
        binding: root.binding,
        login_session_id: root.login_session_id,
        selection: root.selection,
        capabilities: vec![],
        required_missing: vec![],
        apis: vec![],
        providers: vec![],
        resource_bindings_digest: root.resource_bindings_digest,
        capability_deadlines: BTreeMap::new(),
        root_not_after: root.not_after,
        not_after: root.not_after,
        explanations: BTreeMap::new(),
        native: root.native,
    };
    let required: BTreeSet<_> = result.selection.required.iter().cloned().collect();
    let selected: BTreeSet<_> = required
        .iter()
        .chain(&result.selection.optional)
        .cloned()
        .collect();
    if selected
        .iter()
        .any(|id| trellis_idl::role_member_name(id).is_some())
    {
        return Err(AuthError::Invalid("select a whole API role".into()));
    }
    let mut ids: Vec<_> = selected.iter().map(String::as_str).collect();
    let groups = active_groups(conn, &ids, workspace).await?;
    ids.extend(groups.values().flatten().map(String::as_str));
    let active = active_capabilities(conn, workspace, &ids).await?;
    for selected in selected {
        let current = active.get(&selected).map(|(_, cap)| cap);
        let is_required = required.contains(&selected);
        let consent_deadline = root.consent_deadlines.get(&selected).copied();
        if let (Some(current), Some(members)) = (current, groups.get(&selected)) {
            // A group stands for its current members. Approval covers the
            // group's `grants` wording, exactly as for a capability.
            let consented: &[String] = if root
                .approved
                .as_ref()
                .is_none_or(|approved| approved.contains(current))
            {
                members
            } else {
                &[]
            };
            // A role is indivisible even if it is optional. In particular, a
            // viewer cannot activate an editor selection through the read
            // actions they share. Recheck after revocation on every issuance.
            if whole_role(&selected, consented)
                && consented.iter().any(|id| !entitled.contains_key(id))
            {
                if is_required {
                    result.required_missing.push(selected);
                }
                continue;
            }
            let mut granted = 0;
            for member in consented {
                if let Some(entitlement) = entitled.get(member) {
                    let (_, member_cap) = active
                        .get(member)
                        .ok_or_else(|| AuthError::NotFound(format!("no capability {member}")))?;
                    grant(
                        &mut result,
                        member,
                        member_cap,
                        entitlement,
                        consent_deadline,
                    );
                    granted += 1;
                }
            }
            if is_required && (consented.is_empty() || granted < consented.len()) {
                result.required_missing.push(selected);
            }
            continue;
        }
        let consent = !(selected == super::deployments::SELF_HEALTH_CAPABILITY
            && result.principal_kind == trellis_protocol::PrincipalKind::User)
            && current.is_some_and(|current| {
                root.approved
                    .as_ref()
                    .is_none_or(|approved| approved.contains(current))
            });
        if let (Some(current), Some(entitlement), true) =
            (current, entitled.get(&selected), consent)
        {
            grant(
                &mut result,
                &selected,
                current,
                entitlement,
                consent_deadline,
            );
        } else if is_required {
            result.required_missing.push(selected);
        }
    }
    // A capability may be granted directly and through several groups.
    // Apply each deadline above, then resolve its catalog only once.
    result
        .capabilities
        .sort_by(|a, b| a.capability_id.cmp(&b.capability_id));
    result.capabilities.dedup();
    let mut apis = BTreeMap::new();
    let granted: Vec<_> = result
        .capabilities
        .iter()
        .map(|cap| cap.capability_id.as_str())
        .collect();
    let catalogs: Vec<(String, String, i64, i64, String)> = sqlx::query_as(
        "SELECT DISTINCT ON (c.capability_id) c.capability_id, a.api_id, a.generation, a.accepted_revision, s.snapshot_digest \
         FROM trellis_platform.capability_identities c \
         JOIN trellis_platform.accepted_apis a \
           ON a.tenant_id = c.tenant_id AND a.api_id = c.api_id \
         JOIN trellis_platform.api_verification_snapshots s \
           ON s.tenant_id = a.tenant_id AND s.source_digest IS NULL \
          AND s.api_id = a.api_id \
          AND s.generation = a.generation \
          AND s.accepted_revision = a.accepted_revision \
          AND s.issuer_key_id = ( \
              SELECT key_id FROM trellis_platform.authorization_issuers \
              WHERE is_current = TRUE \
          ) \
         WHERE c.capability_id = ANY($1) AND c.state = 'active' \
           AND ($2::text IS NULL OR c.tenant_id IN ($2, 'system')) \
         ORDER BY c.capability_id, (c.tenant_id = 'system') DESC, c.tenant_id",
    )
    .bind(&granted)
    .bind(workspace)
    .fetch_all(&mut *conn)
    .await?;
    if catalogs.len() != granted.len() {
        // A missing catalog is a failed lookup, not evidence that access
        // was revoked. Preserve the single-row lookup's error classification.
        return Err(sqlx::Error::RowNotFound.into());
    }
    for (_, api_id, generation, revision, catalog_snapshot_digest) in catalogs {
        apis.insert(
            api_id.clone(),
            AuthorityApi {
                api_id,
                generation: U64s::new(to_u64(generation)?),
                accepted_revision: U64s::new(to_u64(revision)?),
                catalog_snapshot_digest,
            },
        );
    }
    // Provider rights and resource ownership are independent of caller grants.
    for provider in root.providers {
        let row: Option<(String, i64, i64, String)> = sqlx::query_as(
            "SELECT a.api_id, a.generation, a.accepted_revision, s.snapshot_digest \
             FROM trellis_platform.accepted_apis a \
             JOIN trellis_platform.api_verification_snapshots s \
               ON s.tenant_id = a.tenant_id AND s.source_digest IS NULL \
              AND s.api_id = a.api_id \
              AND s.generation = a.generation \
              AND s.accepted_revision = a.accepted_revision \
              AND s.issuer_key_id = ( \
                  SELECT key_id FROM trellis_platform.authorization_issuers \
                  WHERE is_current = TRUE \
              ) \
             WHERE a.api_id = $1 AND a.generation = $2 \
               AND ($3::text IS NULL OR a.tenant_id IN ($3, 'system')) \
             ORDER BY (a.tenant_id = 'system') DESC, a.tenant_id ASC \
             LIMIT 1",
        )
        .bind(&provider.api_id)
        .bind(to_i64(provider.generation.get())?)
        .bind(workspace)
        .fetch_optional(&mut *conn)
        .await?;
        let (api_id, generation, accepted_revision, catalog_snapshot_digest) =
            row.ok_or(AuthError::Denied)?;
        let api = AuthorityApi {
            api_id,
            generation: U64s::new(to_u64(generation)?),
            accepted_revision: U64s::new(to_u64(accepted_revision)?),
            catalog_snapshot_digest,
        };
        apis.insert(api.api_id.clone(), api);
        result.providers.push(provider);
    }
    result.apis = apis.into_values().collect();
    if result.not_after <= now {
        return Err(AuthError::Denied);
    }
    Ok(result)
}

/// Add one entitled, consented capability to an evaluation.
fn grant(
    result: &mut Evaluation,
    id: &str,
    authority: &CapabilityAuthority,
    entitlement: &Entitlement,
    consent_deadline: Option<i64>,
) {
    // Entitlement unions and consent bounds apply only to this right.
    if let Some(deadline) = entitlement.deadline.iter().chain(&consent_deadline).min() {
        let current = result
            .capability_deadlines
            .entry(id.to_owned())
            .or_insert(*deadline);
        *current = (*current).min(*deadline);
        result.not_after = result.not_after.min(*deadline);
    }
    result
        .explanations
        .entry(id.to_owned())
        .or_default()
        .extend(entitlement.sources.iter().cloned());
    result.capabilities.push(authority.clone());
}

/// Apply policy and its enforcement intents within the caller's aggregate transaction.
pub(super) async fn apply_policy_in_transaction(
    tx: &mut PgTx<'_>,
    identity: &Mutation,
    mutation: &PolicyMutation,
    now: i64,
) -> Result<u64, AuthError> {
    apply_workspace_policy(tx, identity, mutation, now, DEFAULT_TENANT_ID).await
}

pub(super) async fn apply_workspace_policy(
    tx: &mut PgTx<'_>,
    identity: &Mutation,
    mutation: &PolicyMutation,
    now: i64,
    workspace: &str,
) -> Result<u64, AuthError> {
    let required = match mutation {
        PolicyMutation::ClientState { .. } => Some(Administration::ManageClients),
        PolicyMutation::PrincipalState { principal_id, .. } => {
            let kind: String = sqlx::query_scalar(
                "SELECT kind FROM trellis_platform.principals WHERE principal_id = $1",
            )
            .bind(principal_id)
            .fetch_optional(tx.conn())
            .await?
            .ok_or_else(|| AuthError::NotFound(format!("no user or service {principal_id}")))?;
            if kind == "user" {
                PostgresAuthorizationStore::require_account_access(
                    tx.conn(),
                    &identity.actor,
                    principal_id,
                )
                .await?;
                None
            } else {
                Some(Administration::ManagePrincipals)
            }
        }
        PolicyMutation::ConsentRevoke { principal_id, .. } if principal_id == &identity.actor => {
            None
        }
        PolicyMutation::ConsentRevoke { .. } => Some(Administration::ManagePrincipals),
        _ => Some(Administration::ManageRoles),
    };
    if let Some(required) = required {
        PostgresAuthorizationStore::require_administration(tx.conn(), &identity.actor, required)
            .await?;
    }
    let involved = administrative_capabilities_involved(tx.conn(), mutation).await?;
    PostgresAuthorizationStore::require_platform_for(
        tx.conn(),
        &identity.actor,
        involved.iter().map(String::as_str),
    )
    .await?;
    let (scope, revision) = apply_policy(tx, mutation, now, workspace).await?;
    super::outgoing::suspend_invalid(tx.conn(), workspace, &scope, now).await?;
    PostgresAuthorizationStore::policy_changed(tx, &scope, now).await?;
    tx.mark_work_queued();
    Ok(revision)
}

/// Why a create of a role assignment or direct grant that is already saved was
/// refused. An expired record gives no access, so saying it is held would send
/// an administrator away without restoring access: it says when it ended and
/// which revision to update instead.
fn already_held(
    target: &str,
    active: &str,
    revision: u64,
    expiry: Option<i64>,
    now: i64,
) -> String {
    match expiry {
        Some(deadline) if deadline <= now => {
            let ended = time::OffsetDateTime::from_unix_timestamp(deadline)
                .ok()
                .and_then(|at| {
                    at.format(&time::format_description::well_known::Rfc3339)
                        .ok()
                })
                .unwrap_or_else(|| deadline.to_string());
            format!("{target} expired at {ended}; renew it by updating revision {revision}")
        }
        _ => active.to_owned(),
    }
}

async fn apply_policy(
    tx: &mut PgTx<'_>,
    mutation: &PolicyMutation,
    now: i64,
    workspace: &str,
) -> Result<(EnforcementScope, u64), AuthError> {
    if let PolicyMutation::RoleAssign { principal_id, .. }
    | PolicyMutation::CapabilityGrant { principal_id, .. } = mutation
    {
        let foreign: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT FROM trellis_platform.principals
             WHERE principal_id=$1 AND kind='service_account' AND tenant_id!=$2)",
        )
        .bind(principal_id)
        .bind(workspace)
        .fetch_one(tx.conn())
        .await?;
        if foreign {
            return Err(AuthError::Denied);
        }
    }
    match mutation {
        PolicyMutation::RolePut {
            role_id,
            expected_revision,
            title,
            description,
            capabilities,
        } => {
            if trellis_protocol::model::parse_id(role_id, &[trellis_protocol::model::IdKind::Role])
                .is_err()
                || title.is_empty()
                || title.len() > 256
                || description.len() > 4096
            {
                return Err(AuthError::Invalid("invalid role".into()));
            }
            let mut cap_refs = Vec::new();
            let mut cap_ids = Vec::new();
            for name in capabilities.iter().collect::<BTreeSet<_>>() {
                let (cap_tenant_id, cap) =
                    capability_with_tenant(tx.conn(), Some(workspace), name).await?;
                cap_refs.push(RoleCapabilityRef {
                    tenant_id: cap_tenant_id,
                    capability_id: name.clone(),
                    capability_generation: cap.identity_generation.get(),
                });
                cap_ids.push(name.clone());
            }
            let caps_json = serde_json::to_value(&cap_refs)?;

            let current = role_with_tenant(tx.conn(), role_id).await;
            match current {
                Ok((owner, _, _)) if owner != workspace => return Err(AuthError::Denied),
                Ok((_, generation, revision)) if revision == *expected_revision => {
                    sqlx::query(
                        "UPDATE trellis_platform.roles \
                         SET title = $1, description = $2, revision = revision + 1, \
                             updated_at = $3, capabilities_json = $4, capability_ids = $5 \
                         WHERE role_id = $6 AND identity_generation = $7",
                    )
                    .bind(title)
                    .bind(description)
                    .bind(now)
                    .bind(&caps_json)
                    .bind(&cap_ids)
                    .bind(role_id)
                    .bind(to_i64(generation)?)
                    .execute(tx.conn())
                    .await?;
                }
                Err(AuthError::NotFound(_)) if *expected_revision == 0 => {
                    let generation: i64 = sqlx::query_scalar(
                        "SELECT coalesce(max(identity_generation), 0) + 1 \
                         FROM trellis_platform.roles WHERE role_id = $1",
                    )
                    .bind(role_id)
                    .fetch_one(tx.conn())
                    .await?;
                    sqlx::query(
                        "INSERT INTO trellis_platform.roles \
                         (role_id, identity_generation, tenant_id, revision, title, description, \
                          state, created_at, updated_at, capabilities_json, capability_ids) \
                         VALUES ($1, $2, $3, 1, $4, $5, 'active', $6, $6, $7, $8)",
                    )
                    .bind(role_id)
                    .bind(generation)
                    .bind(workspace)
                    .bind(title)
                    .bind(description)
                    .bind(now)
                    .bind(&caps_json)
                    .bind(&cap_ids)
                    .execute(tx.conn())
                    .await?;
                }
                Ok(_) if *expected_revision == 0 => {
                    return Err(AuthError::Invalid(format!(
                        "role {role_id} already exists; edit it instead"
                    )));
                }
                Ok(_) => return Err(changed_since(&format!("role {role_id}"), expected_revision)),
                Err(error) => return Err(error),
            }
            Ok((
                EnforcementScope::Role(role_id.clone()),
                expected_revision + 1,
            ))
        }
        PolicyMutation::RoleDelete {
            role_id,
            expected_revision,
        } => {
            let (generation, revision) = role(tx.conn(), role_id).await?;
            if revision != *expected_revision {
                return Err(changed_since(&format!("role {role_id}"), expected_revision));
            }
            sqlx::query(
                "UPDATE trellis_platform.roles \
                 SET state = 'deleted', revision = revision + 1, updated_at = $1 \
                 WHERE role_id = $2 AND identity_generation = $3",
            )
            .bind(now)
            .bind(role_id)
            .bind(to_i64(generation)?)
            .execute(tx.conn())
            .await?;
            Ok((EnforcementScope::Role(role_id.clone()), revision + 1))
        }
        PolicyMutation::RoleAssign {
            principal_id,
            role_id,
            expected_revision,
            expires_at,
        } => {
            if expires_at.is_some_and(|deadline| deadline <= now) {
                return Err(AuthError::Invalid("expired assignment".into()));
            }
            let (role_tenant_id, generation, _) = role_with_tenant(tx.conn(), role_id).await?;
            let saved: Option<(i64, Option<i64>)> = sqlx::query_as(
                "SELECT revision, expires_at \
                 FROM trellis_platform.role_assignments \
                 WHERE tenant_id = $1 AND principal_id = $2 \
                   AND role_id = $3 AND role_generation = $4",
            )
            .bind(&role_tenant_id)
            .bind(principal_id)
            .bind(role_id)
            .bind(to_i64(generation)?)
            .fetch_optional(tx.conn())
            .await?;
            let saved = saved
                .map(|(rev, exp)| Ok::<_, AuthError>((to_u64(rev)?, exp)))
                .transpose()?;
            if let (Some((revision, expiry)), 0) = (saved, *expected_revision) {
                return Err(AuthError::Invalid(already_held(
                    &format!("{principal_id}'s role {role_id}"),
                    &format!("{principal_id} already has role {role_id}"),
                    revision,
                    expiry,
                    now,
                )));
            }
            let current = saved.map(|(revision, _)| revision);
            expect_revision(
                &format!("assignment of role {role_id} to {principal_id}"),
                current,
                *expected_revision,
            )?;
            sqlx::query(
                "INSERT INTO trellis_platform.role_assignments \
                 (assignment_id, tenant_id, principal_id, role_id, role_generation, revision, \
                  expires_at, created_at) \
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8) \
                 ON CONFLICT (tenant_id, principal_id, role_id, role_generation) \
                 DO UPDATE SET revision = excluded.revision, expires_at = excluded.expires_at",
            )
            .bind(IdKind::RoleAssignment.generate())
            .bind(&role_tenant_id)
            .bind(principal_id)
            .bind(role_id)
            .bind(to_i64(generation)?)
            .bind(to_i64(expected_revision + 1)?)
            .bind(expires_at)
            .bind(now)
            .execute(tx.conn())
            .await?;
            Ok((
                EnforcementScope::Principal(principal_id.clone()),
                expected_revision + 1,
            ))
        }
        PolicyMutation::RoleRevoke {
            principal_id,
            role_id,
            expected_revision,
        } => {
            let (role_tenant_id, generation, _) = role_with_tenant(tx.conn(), role_id).await?;
            let deleted = sqlx::query(
                "DELETE FROM trellis_platform.role_assignments \
                 WHERE tenant_id = $1 AND principal_id = $2 \
                   AND role_id = $3 AND role_generation = $4 AND revision = $5",
            )
            .bind(&role_tenant_id)
            .bind(principal_id)
            .bind(role_id)
            .bind(to_i64(generation)?)
            .bind(to_i64(*expected_revision)?)
            .execute(tx.conn())
            .await?;
            if deleted.rows_affected() != 1 {
                let assigned: bool = sqlx::query_scalar(
                    "SELECT EXISTS(SELECT 1 FROM trellis_platform.role_assignments \
                     WHERE tenant_id = $1 AND principal_id = $2 \
                       AND role_id = $3 AND role_generation = $4)",
                )
                .bind(&role_tenant_id)
                .bind(principal_id)
                .bind(role_id)
                .bind(to_i64(generation)?)
                .fetch_one(tx.conn())
                .await?;
                let target = format!("assignment of role {role_id} to {principal_id}");
                return Err(if assigned {
                    changed_since(&target, expected_revision)
                } else {
                    AuthError::NotFound(format!("no {target}"))
                });
            }
            Ok((
                EnforcementScope::Principal(principal_id.clone()),
                expected_revision + 1,
            ))
        }
        PolicyMutation::CapabilityGrant {
            principal_id,
            capability_id,
            expected_revision,
            expires_at,
        } => {
            if expires_at.is_some_and(|deadline| deadline <= now) {
                return Err(AuthError::Invalid("expired grant".into()));
            }
            let (cap_tenant_id, cap) =
                capability_with_tenant(tx.conn(), Some(workspace), capability_id).await?;
            if capability_id == super::deployments::SELF_HEALTH_CAPABILITY {
                let native: bool = sqlx::query_scalar(
                    "SELECT EXISTS(SELECT 1 FROM trellis_platform.principals \
                     WHERE principal_id = $1 AND kind IN ('service', 'device'))",
                )
                .bind(principal_id)
                .fetch_one(tx.conn())
                .await?;
                if !native {
                    return Err(AuthError::Denied);
                }
                super::deployments::native_health_capability(tx.conn()).await?;
            }
            let grant_tenant_id = workspace;
            let saved: Option<(i64, Option<i64>)> = sqlx::query_as(
                "SELECT revision, expires_at \
                 FROM trellis_platform.direct_capabilities \
                 WHERE tenant_id = $1 AND principal_id = $2 \
                   AND capability_tenant_id = $3 AND capability_id = $4 \
                   AND capability_generation = $5",
            )
            .bind(grant_tenant_id)
            .bind(principal_id)
            .bind(&cap_tenant_id)
            .bind(capability_id)
            .bind(to_i64(cap.identity_generation.get())?)
            .fetch_optional(tx.conn())
            .await?;
            let saved = saved
                .map(|(rev, exp)| Ok::<_, AuthError>((to_u64(rev)?, exp)))
                .transpose()?;
            if let (Some((revision, expiry)), 0) = (saved, *expected_revision) {
                return Err(AuthError::Invalid(already_held(
                    &format!("{principal_id}'s capability {capability_id}"),
                    &format!("{principal_id} already has capability {capability_id}"),
                    revision,
                    expiry,
                    now,
                )));
            }
            let current = saved.map(|(revision, _)| revision);
            expect_revision(
                &format!("grant of capability {capability_id} to {principal_id}"),
                current,
                *expected_revision,
            )?;
            sqlx::query(
                "INSERT INTO trellis_platform.direct_capabilities \
                 (grant_id, tenant_id, principal_id, capability_tenant_id, capability_id, \
                  capability_generation, revision, expires_at, created_at) \
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9) \
                 ON CONFLICT (tenant_id, principal_id, capability_tenant_id, capability_id, capability_generation) \
                 DO UPDATE SET revision = excluded.revision, expires_at = excluded.expires_at",
            )
            .bind(IdKind::Grant.generate())
            .bind(grant_tenant_id)
            .bind(principal_id)
            .bind(&cap_tenant_id)
            .bind(capability_id)
            .bind(to_i64(cap.identity_generation.get())?)
            .bind(to_i64(expected_revision + 1)?)
            .bind(expires_at)
            .bind(now)
            .execute(tx.conn())
            .await?;
            Ok((
                EnforcementScope::Principal(principal_id.clone()),
                expected_revision + 1,
            ))
        }
        PolicyMutation::CapabilityRevoke {
            principal_id,
            capability_id,
            expected_revision,
        } => {
            let (cap_tenant_id, cap) =
                capability_with_tenant(tx.conn(), Some(workspace), capability_id).await?;
            let deleted = sqlx::query(
                "DELETE FROM trellis_platform.direct_capabilities \
                 WHERE principal_id = $1 AND capability_tenant_id = $2 \
                   AND capability_id = $3 AND capability_generation = $4 \
                   AND revision = $5 AND tenant_id = $6",
            )
            .bind(principal_id)
            .bind(&cap_tenant_id)
            .bind(capability_id)
            .bind(to_i64(cap.identity_generation.get())?)
            .bind(to_i64(*expected_revision)?)
            .bind(workspace)
            .execute(tx.conn())
            .await?;
            if deleted.rows_affected() != 1 {
                let granted: bool = sqlx::query_scalar(
                    "SELECT EXISTS(SELECT 1 FROM trellis_platform.direct_capabilities \
                     WHERE principal_id = $1 AND capability_tenant_id = $2 \
                       AND capability_id = $3 AND capability_generation = $4 AND tenant_id = $5)",
                )
                .bind(principal_id)
                .bind(&cap_tenant_id)
                .bind(capability_id)
                .bind(to_i64(cap.identity_generation.get())?)
                .bind(workspace)
                .fetch_one(tx.conn())
                .await?;
                let target = format!("grant of capability {capability_id} to {principal_id}");
                return Err(if granted {
                    changed_since(&target, expected_revision)
                } else {
                    AuthError::NotFound(format!("no {target}"))
                });
            }
            Ok((
                EnforcementScope::Principal(principal_id.clone()),
                expected_revision + 1,
            ))
        }
        PolicyMutation::ClientState {
            client_id,
            expected_revision,
            state,
        } => {
            if !["active", "disabled", "deleted"].contains(&state.as_str()) {
                return Err(AuthError::Invalid("invalid client state".into()));
            }
            let updated = sqlx::query(
                "UPDATE trellis_platform.oauth_clients \
                 SET state = $1, revision = revision + 1, updated_at = $2 \
                 WHERE client_id = $3 AND revision = $4 AND state != 'deleted'",
            )
            .bind(state)
            .bind(now)
            .bind(client_id)
            .bind(to_i64(*expected_revision)?)
            .execute(tx.conn())
            .await?;
            if updated.rows_affected() != 1 {
                let current: Option<String> = sqlx::query_scalar(
                    "SELECT state FROM trellis_platform.oauth_clients WHERE client_id = $1",
                )
                .bind(client_id)
                .fetch_optional(tx.conn())
                .await?;
                return Err(match current.as_deref() {
                    None => AuthError::NotFound(format!("no app {client_id}")),
                    Some("deleted") => {
                        AuthError::Invalid(format!("app {client_id} is already deleted"))
                    }
                    Some(_) => changed_since(&format!("app {client_id}"), expected_revision),
                });
            }
            tx.mark_clients_changed();
            Ok((
                EnforcementScope::Client(client_id.clone()),
                expected_revision + 1,
            ))
        }
        PolicyMutation::PrincipalState {
            principal_id,
            expected_revision,
            state,
        } => {
            if !["active", "disabled", "revoked"].contains(&state.as_str()) {
                return Err(AuthError::Invalid("invalid principal state".into()));
            }
            let protected: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM trellis_platform.installation \
                 WHERE id = 1 AND bootstrap_admin_principal_id = $1)",
            )
            .bind(principal_id)
            .fetch_one(tx.conn())
            .await?;
            if protected && state != "active" {
                return Err(AuthError::Denied);
            }
            let updated = sqlx::query(
                "UPDATE trellis_platform.principals \
                 SET state = $1, \
                     disabled_at = CASE WHEN $1 = 'disabled' THEN $2 ELSE NULL END, \
                     revoked_at = CASE WHEN $1 = 'revoked' THEN $2 ELSE NULL END, \
                     updated_at = $2, \
                     version = version + 1 \
                 WHERE principal_id = $3 AND version = $4 AND state != 'revoked'",
            )
            .bind(state)
            .bind(now)
            .bind(principal_id)
            .bind(to_i64(*expected_revision)?)
            .execute(tx.conn())
            .await?;
            if updated.rows_affected() != 1 {
                let current: Option<(String, String)> = sqlx::query_as(
                    "SELECT kind, state FROM trellis_platform.principals WHERE principal_id = $1",
                )
                .bind(principal_id)
                .fetch_optional(tx.conn())
                .await?;
                return Err(match current {
                    None => AuthError::NotFound(format!("no user or service {principal_id}")),
                    Some((kind, state)) if state == "revoked" => {
                        AuthError::Invalid(format!("{kind} {principal_id} is already deleted"))
                    }
                    Some((kind, _)) => {
                        changed_since(&format!("{kind} {principal_id}"), expected_revision)
                    }
                });
            }
            Ok((
                EnforcementScope::Principal(principal_id.clone()),
                expected_revision + 1,
            ))
        }
        PolicyMutation::ConsentRevoke {
            principal_id,
            client_id,
            binding_kind,
            binding_value,
            capability_id,
        } => {
            sqlx::query(
                "UPDATE trellis_platform.remembered_consent \
                 SET decision = 'declined', revision = revision + 1, updated_at = $1 \
                 WHERE principal_id = $2 AND client_id = $3 \
                   AND binding_kind = $4 AND binding_value = $5 \
                   AND ($6::TEXT IS NULL OR capability_id = $6)",
            )
            .bind(now)
            .bind(principal_id)
            .bind(client_id)
            .bind(binding_kind)
            .bind(binding_value)
            .bind(capability_id.as_deref())
            .execute(tx.conn())
            .await?;
            // Originally approved choices are never reintroduced at token renewal.
            let rows: Vec<(String, serde_json::Value)> = sqlx::query_as(
                "SELECT oauth_grant_id, approved_capabilities_json \
                 FROM trellis_platform.oauth_grants \
                 WHERE principal_id = $1 AND client_id = $2 \
                   AND binding_kind = $3 AND binding_value = $4 \
                   AND revoked_at IS NULL",
            )
            .bind(principal_id)
            .bind(client_id)
            .bind(binding_kind)
            .bind(binding_value)
            .fetch_all(tx.conn())
            .await?;
            for (grant_id, approved_json) in rows {
                let mut approved: Vec<CapabilityAuthority> = serde_json::from_value(approved_json)?;
                approved.retain(|cap| {
                    capability_id
                        .as_ref()
                        .is_some_and(|id| id != &cap.capability_id)
                });
                let next_approved = serde_json::to_value(&approved)?;
                sqlx::query(
                    "UPDATE trellis_platform.oauth_grants \
                     SET approved_capabilities_json = $1, revision = revision + 1, \
                         revoked_at = CASE WHEN $2::TEXT IS NULL THEN $3 ELSE revoked_at END \
                     WHERE oauth_grant_id = $4",
                )
                .bind(&next_approved)
                .bind(capability_id.as_deref())
                .bind(now)
                .bind(&grant_id)
                .execute(tx.conn())
                .await?;
            }
            Ok((EnforcementScope::Principal(principal_id.clone()), 1))
        }
        PolicyMutation::OidcMappingPut {
            mapping_id,
            provider_id,
            claim_name,
            claim_value,
            role_ids,
            expected_revision,
        } => {
            if trellis_protocol::model::parse_id(
                mapping_id,
                &[trellis_protocol::model::IdKind::OidcRoleMapping],
            )
            .is_err()
                || !claim_name.starts_with('/')
            {
                return Err(AuthError::Invalid("invalid OIDC mapping".into()));
            }
            let target_exists: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM trellis_platform.oidc_providers WHERE provider_id = $1)",
            )
            .bind(provider_id)
            .fetch_one(tx.conn())
            .await?;
            if !target_exists {
                return Err(AuthError::NotFound(format!(
                    "no OIDC provider {provider_id}"
                )));
            }
            let providers: Vec<(String, serde_json::Value)> = sqlx::query_as(
                "SELECT provider_id, role_mappings_json FROM trellis_platform.oidc_providers",
            )
            .fetch_all(tx.conn())
            .await?;
            let mut previous_owner: Option<(String, Vec<StoredOidcRoleMapping>)> = None;
            let mut current_revision: Option<u64> = None;
            let mut target_mappings: Vec<StoredOidcRoleMapping> = Vec::new();
            for (pid, json_val) in providers {
                let mappings: Vec<StoredOidcRoleMapping> = serde_json::from_value(json_val)?;
                if let Some(found) = mappings.iter().find(|m| m.mapping_id == *mapping_id) {
                    current_revision = Some(found.revision);
                    if pid != *provider_id {
                        previous_owner = Some((pid.clone(), mappings.clone()));
                    }
                }
                if pid == *provider_id {
                    target_mappings = mappings;
                }
            }
            expect_revision(
                &format!("OIDC role mapping {mapping_id}"),
                current_revision,
                *expected_revision,
            )?;
            let mut resolved_roles = Vec::new();
            for role_id in role_ids.iter().collect::<BTreeSet<_>>() {
                let (generation, _) = role(tx.conn(), role_id).await?;
                resolved_roles.push(StoredOidcMappingRole {
                    role_id: role_id.clone(),
                    role_generation: generation,
                });
            }
            if let Some((prev_pid, mut prev_mappings)) = previous_owner {
                prev_mappings.retain(|m| m.mapping_id != *mapping_id);
                let prev_json = serde_json::to_value(&prev_mappings)?;
                sqlx::query(
                    "UPDATE trellis_platform.oidc_providers \
                     SET role_mappings_json = $1 WHERE provider_id = $2",
                )
                .bind(&prev_json)
                .bind(&prev_pid)
                .execute(tx.conn())
                .await?;
            }
            target_mappings.retain(|m| m.mapping_id != *mapping_id);
            target_mappings.push(StoredOidcRoleMapping {
                mapping_id: mapping_id.clone(),
                claim_name: claim_name.clone(),
                claim_value: claim_value.clone(),
                roles: resolved_roles,
                revision: expected_revision + 1,
            });
            let target_json = serde_json::to_value(&target_mappings)?;
            sqlx::query(
                "UPDATE trellis_platform.oidc_providers \
                 SET role_mappings_json = $1 WHERE provider_id = $2",
            )
            .bind(&target_json)
            .bind(provider_id)
            .execute(tx.conn())
            .await?;
            tx.mark_oidc_changed();
            Ok((EnforcementScope::All, expected_revision + 1))
        }
        PolicyMutation::OidcMappingDelete {
            mapping_id,
            expected_revision,
        } => {
            let providers: Vec<(String, serde_json::Value)> = sqlx::query_as(
                "SELECT provider_id, role_mappings_json FROM trellis_platform.oidc_providers",
            )
            .fetch_all(tx.conn())
            .await?;
            for (pid, json_val) in providers {
                let mut mappings: Vec<StoredOidcRoleMapping> = serde_json::from_value(json_val)?;
                if let Some(pos) = mappings.iter().position(|m| m.mapping_id == *mapping_id) {
                    if mappings[pos].revision != *expected_revision {
                        return Err(changed_since(
                            &format!("OIDC role mapping {mapping_id}"),
                            expected_revision,
                        ));
                    }
                    mappings.remove(pos);
                    let next_json = serde_json::to_value(&mappings)?;
                    sqlx::query(
                        "UPDATE trellis_platform.oidc_providers \
                         SET role_mappings_json = $1 WHERE provider_id = $2",
                    )
                    .bind(&next_json)
                    .bind(&pid)
                    .execute(tx.conn())
                    .await?;
                    tx.mark_oidc_changed();
                    return Ok((EnforcementScope::All, expected_revision + 1));
                }
            }
            Err(AuthError::NotFound(format!(
                "no OIDC role mapping {mapping_id}"
            )))
        }
    }
}

/// Administrative capabilities whose holders the mutation could change: what a
/// role, grant or identity-provider mapping carries before and after it.
async fn administrative_capabilities_involved(
    conn: &mut PgConnection,
    mutation: &PolicyMutation,
) -> Result<Vec<String>, AuthError> {
    async fn role_capabilities(
        conn: &mut PgConnection,
        role_id: &str,
    ) -> Result<Vec<String>, AuthError> {
        let rows: Vec<Vec<String>> = sqlx::query_scalar(
            "SELECT capability_ids FROM trellis_platform.roles WHERE role_id = $1",
        )
        .bind(role_id)
        .fetch_all(conn)
        .await?;
        Ok(rows.into_iter().flatten().collect())
    }

    async fn mapping_roles(
        conn: &mut PgConnection,
        mapping_id: &str,
    ) -> Result<Vec<String>, AuthError> {
        let rows: Vec<serde_json::Value> =
            sqlx::query_scalar("SELECT role_mappings_json FROM trellis_platform.oidc_providers")
                .fetch_all(conn)
                .await?;
        for value in rows {
            let mappings: Vec<StoredOidcRoleMapping> = serde_json::from_value(value)?;
            if let Some(found) = mappings.into_iter().find(|m| m.mapping_id == mapping_id) {
                return Ok(found.roles.into_iter().map(|r| r.role_id).collect());
            }
        }
        Ok(Vec::new())
    }

    let mut capabilities = Vec::new();
    match mutation {
        PolicyMutation::RolePut {
            role_id,
            capabilities: next,
            ..
        } => {
            capabilities.extend(next.iter().cloned());
            capabilities.extend(role_capabilities(conn, role_id).await?);
        }
        PolicyMutation::RoleDelete { role_id, .. }
        | PolicyMutation::RoleAssign { role_id, .. }
        | PolicyMutation::RoleRevoke { role_id, .. } => {
            capabilities.extend(role_capabilities(conn, role_id).await?);
        }
        PolicyMutation::CapabilityGrant { capability_id, .. }
        | PolicyMutation::CapabilityRevoke { capability_id, .. } => {
            capabilities.push(capability_id.clone());
        }
        PolicyMutation::OidcMappingPut {
            mapping_id,
            role_ids,
            ..
        } => {
            let existing = mapping_roles(conn, mapping_id).await?;
            for role_id in role_ids.iter().cloned().chain(existing) {
                capabilities.extend(role_capabilities(conn, &role_id).await?);
            }
        }
        PolicyMutation::OidcMappingDelete { mapping_id, .. } => {
            for role_id in mapping_roles(conn, mapping_id).await? {
                capabilities.extend(role_capabilities(conn, &role_id).await?);
            }
        }
        PolicyMutation::ClientState { .. }
        | PolicyMutation::PrincipalState { .. }
        | PolicyMutation::ConsentRevoke { .. } => {}
    }
    let mut involved = Vec::new();
    for capability in capabilities {
        if super::administration::administrative(conn, &capability).await? {
            involved.push(capability);
        }
    }
    Ok(involved)
}
