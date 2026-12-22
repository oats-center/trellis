use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use sqlx::PgConnection;
use trellis_idl::{
    api_digest, compare_implementation, compile_evidence, ActionKind, ActionSelection,
    InteractionDirection, PackageEvidence, PackageGraph,
};
use trellis_protocol::model::IdKind;
use trellis_protocol::{
    ApiSurfaceKind, CatalogAction, CatalogActionIdentity, CatalogCapability,
    CatalogCapabilityMembership, PermissionAction, SignedCatalogSnapshot, U64s,
    CATALOG_SNAPSHOT_FORMAT_V1,
};

use super::policy::{PolicyMutation, StoredOidcRoleMapping};
use super::postgres::{
    decode, digest, json, AuthError, Mutation, PgTx, PostgresAuthorizationStore, SYSTEM_TENANT_ID,
};
use super::revocation::EnforcementScope;
use super::Administration;

/// Stored action & route entry inside `trellis_platform.accepted_apis.actions_json`.
#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct StoredApiAction {
    pub(super) introduced_revision: u64,
    pub(super) identity: CatalogActionIdentity,
    pub(super) route: super::transport::ActionRoute,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct ApiReview {
    pub(crate) review_id: String,
    pub(crate) api_id: String,
    pub(crate) definition_digest: String,
    pub(crate) expected_generation: u64,
    pub(crate) expected_revision: u64,
    pub(crate) compatible: bool,
    pub(crate) breaking_changes: Vec<String>,
    pub(crate) removed_capabilities: Vec<String>,
    pub(crate) consent_changes: Vec<String>,
    pub(crate) changed_actions: Vec<String>,
    pub(crate) affected_roles: BTreeMap<String, u64>,
    pub(crate) affected_mappings: BTreeMap<String, u64>,
    pub(crate) affected_providers: Vec<String>,
    pub(crate) affected_grants: Vec<String>,
    pub(crate) policy_digest: String,
    pub(crate) proposed: PackageEvidence,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct ApiAcceptance {
    pub(crate) review_id: String,
    pub(crate) reviewed_digest: String,
    pub(crate) force: bool,
    pub(crate) acknowledge_breakage: bool,
    pub(crate) confirm_consent_meanings: bool,
    /// Existing meanings explicitly declared materially changed by the operator.
    pub(crate) materially_changed: Vec<String>,
    pub(crate) policy_edits: Vec<PolicyMutation>,
}

fn to_u64(value: i64) -> Result<u64, AuthError> {
    u64::try_from(value).map_err(|_| AuthError::Unavailable)
}

fn to_i64(value: u64) -> Result<i64, AuthError> {
    i64::try_from(value).map_err(|_| AuthError::Invalid("numeric value out of range".into()))
}

pub(super) fn api_tenant_id<'a>(store_tenant_id: &'a str, api_id: &str) -> &'a str {
    if api_id.to_ascii_lowercase().starts_with(RESERVED_API_PREFIX) {
        SYSTEM_TENANT_ID
    } else {
        store_tenant_id
    }
}

pub(super) fn action_identity(selection: &ActionSelection) -> Vec<CatalogActionIdentity> {
    let kind = match selection.action.kind {
        ActionKind::Rpc => ApiSurfaceKind::Rpc,
        ActionKind::Operation => ApiSurfaceKind::Operation,
        ActionKind::Event | ActionKind::Broadcast => ApiSurfaceKind::Event,
        ActionKind::Live => ApiSurfaceKind::Live,
    };
    let directions = match selection.direction {
        InteractionDirection::Call => vec![PermissionAction::Call],
        InteractionDirection::Invoke => vec![
            PermissionAction::Invoke,
            PermissionAction::Observe,
            PermissionAction::Cancel,
            PermissionAction::Control,
        ],
        InteractionDirection::Publish => vec![PermissionAction::Publish],
        InteractionDirection::Subscribe => vec![PermissionAction::Subscribe],
    };
    directions
        .into_iter()
        .map(|direction| CatalogActionIdentity {
            kind,
            name: selection.action.name.clone(),
            direction,
        })
        .collect()
}

pub(super) fn resolve_api<'a>(
    graph: &'a PackageGraph,
    api: &str,
) -> Result<trellis_idl::ResolvedApi<'a>, AuthError> {
    graph
        .packages()
        .values()
        .flat_map(|package| package.apis().keys())
        .find(|id| id.as_str() == api)
        .and_then(|id| graph.api(id))
        .ok_or_else(|| AuthError::NotFound(format!("no API {api} in the package")))
}

async fn roles_referencing_api(
    conn: &mut PgConnection,
    tenant_id: &str,
    api: &str,
) -> Result<BTreeSet<(String, u64)>, AuthError> {
    let rows: Vec<(String, i64)> = sqlx::query_as(
        "SELECT DISTINCT r.role_id, r.identity_generation \
         FROM trellis_platform.roles r \
         CROSS JOIN LATERAL jsonb_to_recordset(r.capabilities_json) \
           AS rc(\"tenantId\" TEXT, \"capabilityId\" TEXT, \"capabilityGeneration\" BIGINT) \
         JOIN trellis_platform.capability_identities c \
           ON c.tenant_id = rc.\"tenantId\" \
          AND c.capability_id = rc.\"capabilityId\" \
          AND c.identity_generation = rc.\"capabilityGeneration\" \
         WHERE c.tenant_id = $1 AND c.api_id = $2",
    )
    .bind(tenant_id)
    .bind(api)
    .fetch_all(conn)
    .await?;
    rows.into_iter()
        .map(|(role_id, generation)| Ok((role_id, to_u64(generation)?)))
        .collect()
}

async fn affected_mappings_for_roles(
    conn: &mut PgConnection,
    affected_role_keys: &BTreeSet<(String, u64)>,
) -> Result<BTreeMap<String, u64>, AuthError> {
    if affected_role_keys.is_empty() {
        return Ok(BTreeMap::new());
    }
    let rows: Vec<serde_json::Value> =
        sqlx::query_scalar("SELECT role_mappings_json FROM trellis_platform.oidc_providers")
            .fetch_all(conn)
            .await?;
    let mut mappings = BTreeMap::new();
    for value in rows {
        let provider_mappings: Vec<StoredOidcRoleMapping> = serde_json::from_value(value)?;
        for mapping in provider_mappings {
            if mapping
                .roles
                .iter()
                .any(|r| affected_role_keys.contains(&(r.role_id.clone(), r.role_generation)))
            {
                mappings.insert(mapping.mapping_id, mapping.revision);
            }
        }
    }
    Ok(mappings)
}

/// A review fences all relevant policy edits, not just the catalog row. This
/// value stays inside Auth and is never a runtime authorization floor.
async fn policy_snapshot(
    conn: &mut PgConnection,
    tenant_id: &str,
    api: &str,
) -> Result<String, AuthError> {
    let role_rows: Vec<String> = sqlx::query_scalar(
        "SELECT DISTINCT r.role_id || ':' || r.identity_generation || ':' || r.revision \
         FROM trellis_platform.roles r \
         CROSS JOIN LATERAL jsonb_to_recordset(r.capabilities_json) \
           AS rc(\"tenantId\" TEXT, \"capabilityId\" TEXT, \"capabilityGeneration\" BIGINT) \
         JOIN trellis_platform.capability_identities c \
           ON c.tenant_id = rc.\"tenantId\" \
          AND c.capability_id = rc.\"capabilityId\" \
          AND c.identity_generation = rc.\"capabilityGeneration\" \
         WHERE c.tenant_id = $1 AND c.api_id = $2 \
         ORDER BY 1",
    )
    .bind(tenant_id)
    .bind(api)
    .fetch_all(&mut *conn)
    .await?;

    let role_keys = roles_referencing_api(&mut *conn, tenant_id, api).await?;
    let mapping_map = affected_mappings_for_roles(&mut *conn, &role_keys).await?;
    let mapping_rows: Vec<String> = mapping_map
        .into_iter()
        .map(|(id, rev)| format!("{id}:{rev}"))
        .collect();

    let grant_rows: Vec<String> = sqlx::query_scalar(
        "SELECT d.principal_id || ':' || d.capability_id || ':' || d.capability_generation || ':' || d.revision \
         FROM trellis_platform.direct_capabilities d \
         JOIN trellis_platform.capability_identities c \
           ON c.tenant_id = d.capability_tenant_id \
          AND c.capability_id = d.capability_id \
          AND c.identity_generation = d.capability_generation \
         WHERE c.tenant_id = $1 AND c.api_id = $2 \
         ORDER BY 1",
    )
    .bind(tenant_id)
    .bind(api)
    .fetch_all(&mut *conn)
    .await?;

    let deployment_rows: Vec<String> = sqlx::query_scalar(
        "SELECT deployment_id || ':' || binding_revision \
         FROM trellis_platform.deployments \
         WHERE binding_json IS NOT NULL \
           AND EXISTS ( \
               SELECT 1 \
               FROM jsonb_array_elements(COALESCE(binding_json->'providedApis', '[]'::jsonb)) AS elem \
               WHERE elem->>'apiId' = $1 \
           ) \
         ORDER BY 1",
    )
    .bind(api)
    .fetch_all(&mut *conn)
    .await?;

    digest(&vec![role_rows, mapping_rows, grant_rows, deployment_rows])
}

/// Only the APIs Trellis ships may use this namespace, which is also where
/// administrative capabilities live.
const RESERVED_API_PREFIX: &str = "trellis.";

/// Definition digests of the APIs Trellis ships, by API ID.
fn builtin_api_digests() -> &'static BTreeMap<String, String> {
    static DIGESTS: std::sync::OnceLock<BTreeMap<String, String>> = std::sync::OnceLock::new();
    DIGESTS.get_or_init(|| {
        let mut digests = BTreeMap::new();
        for (apis, evidence) in
            super::initialization::builtin_package_evidence().expect("built-in evidence decodes")
        {
            let graph = compile_evidence(evidence).expect("built-in contracts compile");
            for api in apis {
                let resolved = resolve_api(&graph, api).expect("built-in API resolves");
                digests.insert(
                    (*api).to_owned(),
                    api_digest(&graph, resolved.definition().identity())
                        .expect("built-in API digests"),
                );
            }
        }
        digests
    })
}

/// The consent meaning of a capability or group.
struct Meaning<'a> {
    /// Its `grants` wording changed, so users approve it again.
    regranted: bool,
    title: &'a str,
    description: &'a str,
    grants: &'a str,
}

/// Update an active capability or group identity's meaning, or start a new
/// identity generation. Auth owns the consent revision: it advances only when
/// the `grants` wording changes. Returns the generation and consent revision.
#[expect(clippy::too_many_arguments)]
async fn upsert_identity(
    conn: &mut PgConnection,
    tenant_id: &str,
    api_id: &str,
    id: &str,
    kind: &str,
    meaning: Meaning<'_>,
    member_capability_ids: &[String],
    actions_json: &serde_json::Value,
    now: i64,
) -> Result<(u64, u64), AuthError> {
    let current: Option<(i64, i64)> = sqlx::query_as(
        "SELECT identity_generation, consent_revision \
         FROM trellis_platform.capability_identities \
         WHERE tenant_id = $1 AND capability_id = $2 AND state = 'active'",
    )
    .bind(tenant_id)
    .bind(id)
    .fetch_optional(&mut *conn)
    .await?;
    if let Some((generation, consent_revision)) = current {
        let generation_u64 = to_u64(generation)?;
        let consent_revision_u64 = to_u64(consent_revision)? + u64::from(meaning.regranted);
        sqlx::query(
            "UPDATE trellis_platform.capability_identities \
             SET consent_revision = $1, title = $2, description = $3, grants = $4, \
                 member_capability_ids = $5, actions_json = $6 \
             WHERE tenant_id = $7 AND capability_id = $8 AND identity_generation = $9",
        )
        .bind(to_i64(consent_revision_u64)?)
        .bind(meaning.title)
        .bind(meaning.description)
        .bind(meaning.grants)
        .bind(member_capability_ids)
        .bind(actions_json)
        .bind(tenant_id)
        .bind(id)
        .bind(generation)
        .execute(conn)
        .await?;
        return Ok((generation_u64, consent_revision_u64));
    }
    let generation: i64 = sqlx::query_scalar(
        "SELECT coalesce(max(identity_generation), 0) + 1 \
         FROM trellis_platform.capability_identities \
         WHERE tenant_id = $1 AND capability_id = $2",
    )
    .bind(tenant_id)
    .bind(id)
    .fetch_one(&mut *conn)
    .await?;
    sqlx::query(
        "INSERT INTO trellis_platform.capability_identities \
         (tenant_id, capability_id, identity_generation, api_id, consent_revision, \
          title, description, grants, state, created_at, deleted_at, kind, \
          member_capability_ids, actions_json) \
         VALUES ($1, $2, $3, $4, 1, $5, $6, $7, 'active', $8, NULL, $9, $10, $11)",
    )
    .bind(tenant_id)
    .bind(id)
    .bind(generation)
    .bind(api_id)
    .bind(meaning.title)
    .bind(meaning.description)
    .bind(meaning.grants)
    .bind(now)
    .bind(kind)
    .bind(member_capability_ids)
    .bind(actions_json)
    .execute(conn)
    .await?;
    Ok((to_u64(generation)?, 1))
}

impl PostgresAuthorizationStore {
    pub(crate) async fn review_api(
        &self,
        actor: &str,
        proposed: PackageEvidence,
        api_id: &str,
        now: i64,
    ) -> Result<ApiReview, AuthError> {
        let actor = actor.to_owned();
        let api_id = api_id.to_owned();
        self.transaction("api.review", |tx| {
            let actor = actor.clone();
            let proposed = proposed.clone();
            let api_id = api_id.clone();
            Box::pin(async move {
                Self::require_administration(tx.conn(), &actor, Administration::AcceptApis).await?;
                self.review_api_in_transaction(tx.conn(), proposed, &api_id, now)
                    .await
            })
        })
        .await
    }

    pub(super) async fn review_api_in_transaction(
        &self,
        conn: &mut PgConnection,
        proposed: PackageEvidence,
        api_id: &str,
        now: i64,
    ) -> Result<ApiReview, AuthError> {
        let graph = compile_evidence(proposed.clone())
            .map_err(|error| AuthError::Invalid(error.to_string()))?;
        let candidate = resolve_api(&graph, api_id)?;
        let definition_digest = api_digest(&graph, candidate.definition().identity())
            .map_err(|error| AuthError::Invalid(error.to_string()))?;
        if api_id.starts_with(RESERVED_API_PREFIX)
            && builtin_api_digests().get(api_id) != Some(&definition_digest)
        {
            return Err(AuthError::Invalid(format!(
                "API IDs starting with `{RESERVED_API_PREFIX}` are reserved for Trellis"
            )));
        }
        let tenant_id = api_tenant_id(self.tenant_id(), api_id);
        let existing: Option<(i64, i64, String)> = sqlx::query_as(
            "SELECT generation, accepted_revision, definition_json \
             FROM trellis_platform.accepted_apis \
             WHERE tenant_id = $1 AND api_id = $2",
        )
        .bind(tenant_id)
        .bind(api_id)
        .fetch_optional(&mut *conn)
        .await?;

        let mut review = ApiReview {
            review_id: IdKind::Review.generate(),
            api_id: api_id.into(),
            definition_digest,
            expected_generation: 0,
            expected_revision: 0,
            compatible: true,
            breaking_changes: vec![],
            removed_capabilities: vec![],
            consent_changes: vec![],
            changed_actions: vec![],
            affected_roles: BTreeMap::new(),
            affected_mappings: BTreeMap::new(),
            affected_providers: vec![],
            affected_grants: vec![],
            policy_digest: policy_snapshot(&mut *conn, tenant_id, api_id).await?,
            proposed,
        };
        if let Some((generation, revision, definition)) = existing {
            review.expected_generation = to_u64(generation)?;
            review.expected_revision = to_u64(revision)?;
            let previous = compile_evidence(decode(&definition)?)
                .map_err(|error| AuthError::Invalid(error.to_string()))?;
            let old = resolve_api(&previous, api_id)?;
            let comparison = compare_implementation(old, candidate);
            review.compatible = comparison.compatible;
            review.breaking_changes = comparison
                .issues
                .into_iter()
                .map(|issue| format!("{}: {}", issue.path, issue.message))
                .collect();
            // Consent covers hook management and the approved `grants` text. The
            // designer changes it when the meaning changes. Other edits,
            // including what a capability allows or a group's members,
            // reach approved apps within the same API version.
            for (capability, definition) in old.definition().capabilities() {
                match candidate.definition().capabilities().get(capability) {
                    None => review.removed_capabilities.push(capability.to_string()),
                    Some(next)
                        if next.grants != definition.grants || next.hooks != definition.hooks =>
                    {
                        review.consent_changes.push(capability.to_string());
                    }
                    _ => {}
                }
            }
            for (group, definition) in old.definition().groups() {
                // A new role may reuse a legacy group's spelling. Start a
                // distinct identity so the old grant cannot activate it.
                if old.definition().uses_roles() != candidate.definition().uses_roles() {
                    review.removed_capabilities.push(group.to_string());
                    continue;
                }
                match candidate.definition().groups().get(group) {
                    None => review.removed_capabilities.push(group.to_string()),
                    // HTTP approval uses the dispatch member. Keep the public
                    // role's OAuth approval in step on managed hook changes too.
                    Some(next)
                        if next.grants != definition.grants
                            || review.consent_changes.iter().any(|id| {
                                trellis_idl::role_member_name(id).is_some()
                                    && trellis_idl::role_selection_id(id) == group.as_str()
                            }) =>
                    {
                        review.consent_changes.push(group.to_string());
                    }
                    _ => {}
                }
            }
            let old_actions = old
                .definition()
                .actions()
                .keys()
                .map(|action| format!("{:?}:{}", action.kind, action.name))
                .collect::<BTreeSet<_>>();
            let next_actions = candidate
                .definition()
                .actions()
                .keys()
                .map(|action| format!("{:?}:{}", action.kind, action.name))
                .collect::<BTreeSet<_>>();
            review.changed_actions = old_actions
                .symmetric_difference(&next_actions)
                .cloned()
                .collect();
        }

        let role_rows: Vec<(String, i64)> = sqlx::query_as(
            "SELECT DISTINCT r.role_id, r.revision \
             FROM trellis_platform.roles r \
             CROSS JOIN LATERAL jsonb_to_recordset(r.capabilities_json) \
               AS rc(\"tenantId\" TEXT, \"capabilityId\" TEXT, \"capabilityGeneration\" BIGINT) \
             JOIN trellis_platform.capability_identities c \
               ON c.tenant_id = rc.\"tenantId\" \
              AND c.capability_id = rc.\"capabilityId\" \
              AND c.identity_generation = rc.\"capabilityGeneration\" \
             WHERE c.tenant_id = $1 AND c.api_id = $2 AND r.state = 'active' \
             ORDER BY r.role_id",
        )
        .bind(tenant_id)
        .bind(api_id)
        .fetch_all(&mut *conn)
        .await?;
        for (role_id, rev) in role_rows {
            review.affected_roles.insert(role_id, to_u64(rev)?);
        }

        let role_keys = roles_referencing_api(&mut *conn, tenant_id, api_id).await?;
        review.affected_mappings = affected_mappings_for_roles(&mut *conn, &role_keys).await?;

        review.affected_providers = sqlx::query_scalar(
            "SELECT DISTINCT deployment_id \
             FROM trellis_platform.provider_certificates \
             WHERE api_id = $1 \
             ORDER BY deployment_id",
        )
        .bind(api_id)
        .fetch_all(&mut *conn)
        .await?;

        review.affected_grants = sqlx::query_scalar(
            "SELECT DISTINCT g.oauth_grant_id \
             FROM trellis_platform.oauth_grants g \
             CROSS JOIN LATERAL jsonb_array_elements(g.approved_capabilities_json) AS j \
             JOIN trellis_platform.capability_identities c \
               ON c.capability_id = j->>'capabilityId' \
             WHERE c.tenant_id = $1 AND c.api_id = $2 AND g.revoked_at IS NULL \
             ORDER BY g.oauth_grant_id",
        )
        .bind(tenant_id)
        .bind(api_id)
        .fetch_all(&mut *conn)
        .await?;

        let review_json = serde_json::to_value(&review)?;
        sqlx::query(
            "INSERT INTO trellis_platform.api_reviews \
             (review_id, tenant_id, api_id, review_json, created_at, expires_at) \
             VALUES ($1, $2, $3, $4, $5, $6)",
        )
        .bind(&review.review_id)
        .bind(tenant_id)
        .bind(api_id)
        .bind(&review_json)
        .bind(now)
        .bind(now.saturating_add(900))
        .execute(conn)
        .await?;
        Ok(review)
    }

    pub(crate) async fn accept_api(
        &self,
        identity: &Mutation,
        acceptance: &ApiAcceptance,
        now: i64,
    ) -> Result<SignedCatalogSnapshot, AuthError> {
        self.mutate("api.accept", identity, acceptance, now, |tx| {
            Box::pin(async move {
                Self::require_acceptance(tx.conn(), &identity.actor, acceptance.force).await?;
                self.accept_api_in_transaction(tx, identity, acceptance, now)
                    .await
            })
        })
        .await
    }

    /// Accepting needs `apis.accept`; a force replacement also needs
    /// `apis.forceReplace`. A service update accepts its own compatible APIs
    /// under the update's authority instead.
    pub(super) async fn require_acceptance(
        conn: &mut PgConnection,
        actor: &str,
        force: bool,
    ) -> Result<(), AuthError> {
        Self::require_administration(conn, actor, Administration::AcceptApis).await?;
        if force {
            Self::require_administration(conn, actor, Administration::ForceReplaceApis).await?;
        }
        Ok(())
    }

    pub(super) async fn accept_api_in_transaction(
        &self,
        tx: &mut PgTx<'_>,
        identity: &Mutation,
        acceptance: &ApiAcceptance,
        now: i64,
    ) -> Result<SignedCatalogSnapshot, AuthError> {
        self.current_signer(tx.conn()).await?;
        let review_row: Option<(String, serde_json::Value)> = sqlx::query_as(
            "SELECT tenant_id, review_json \
             FROM trellis_platform.api_reviews \
             WHERE review_id = $1 AND expires_at > $2 AND consumed_at IS NULL",
        )
        .bind(&acceptance.review_id)
        .bind(now)
        .fetch_optional(tx.conn())
        .await?;
        let (tenant_id, review_value) = review_row.ok_or_else(|| {
            AuthError::Invalid(format!(
                "API review {} has expired or was already used; review the API again",
                acceptance.review_id
            ))
        })?;
        let review: ApiReview = serde_json::from_value(review_value)?;
        if acceptance.reviewed_digest != review.definition_digest
            || (!review.compatible && !acceptance.force)
            || (acceptance.force
                && (!acceptance.acknowledge_breakage || !acceptance.confirm_consent_meanings))
            || acceptance
                .materially_changed
                .iter()
                .any(|capability| !review.consent_changes.contains(capability))
        {
            return Err(AuthError::Denied);
        }
        if review.policy_digest != policy_snapshot(tx.conn(), &tenant_id, &review.api_id).await? {
            return Err(AuthError::Conflict(format!(
                "access to API {} changed since it was reviewed; review it again",
                review.api_id
            )));
        }
        let current: Option<(i64, i64)> = sqlx::query_as(
            "SELECT generation, accepted_revision \
             FROM trellis_platform.accepted_apis \
             WHERE tenant_id = $1 AND api_id = $2",
        )
        .bind(&tenant_id)
        .bind(&review.api_id)
        .fetch_optional(tx.conn())
        .await?;
        let current = current
            .map(|(g, r)| Ok::<_, AuthError>((to_u64(g)?, to_u64(r)?)))
            .transpose()?;
        if current.unwrap_or((0, 0)) != (review.expected_generation, review.expected_revision) {
            return Err(AuthError::Conflict(format!(
                "API {} changed since it was reviewed; review it again",
                review.api_id
            )));
        }
        let graph = compile_evidence(review.proposed.clone())
            .map_err(|error| AuthError::Invalid(error.to_string()))?;
        let resolved = resolve_api(&graph, &review.api_id)?;
        let api = resolved.definition();
        let generation = if acceptance.force {
            review.expected_generation + 1
        } else {
            review.expected_generation.max(1)
        };
        let revision = if acceptance.force {
            1
        } else {
            review.expected_revision + 1
        };
        // Startup rehearses built-in upgrades before running migrations.
        // Use V1 columns only. Every signature of a revision carries the
        // same action introduction and capability membership history.
        let old_snapshot_bytes: Option<Vec<u8>> = sqlx::query_scalar(
            "SELECT signed_bytes \
             FROM trellis_platform.api_verification_snapshots \
             WHERE tenant_id = $1 AND api_id = $2 \
               AND generation = $3 AND accepted_revision = $4 \
             LIMIT 1",
        )
        .bind(&tenant_id)
        .bind(&review.api_id)
        .bind(to_i64(review.expected_generation)?)
        .bind(to_i64(review.expected_revision)?)
        .fetch_optional(tx.conn())
        .await?;
        let old_snapshot: Option<SignedCatalogSnapshot> = old_snapshot_bytes
            .map(|bytes| {
                let text = String::from_utf8_lossy(&bytes);
                decode::<SignedCatalogSnapshot>(&text)
            })
            .transpose()?;

        let mut snapshot = SignedCatalogSnapshot {
            format: CATALOG_SNAPSHOT_FORMAT_V1.into(),
            issuer_key_id: self.current_issuer(tx.conn()).await?.key_id,
            trellis_instance_id: self.settings.instance_id.clone(),
            transport_audience: self.settings.account.clone(),
            api_id: review.api_id.clone(),
            generation: U64s::new(generation),
            accepted_revision: U64s::new(revision),
            definition_digest: review.definition_digest.clone(),
            actions: vec![],
            capabilities: vec![],
            issued_at: now,
            extensions: Default::default(),
            critical: vec![],
            signature: String::new(),
        };

        let mut actions = BTreeMap::new();
        let mut stored_actions = BTreeMap::new();
        // All actions are recorded, including actions no capability currently
        // grants. Later membership of an existing action gets its own fence.
        for action in api.actions().keys() {
            let directions = match action.kind {
                ActionKind::Rpc => vec![InteractionDirection::Call],
                ActionKind::Operation => vec![InteractionDirection::Invoke],
                ActionKind::Event | ActionKind::Broadcast => vec![
                    InteractionDirection::Publish,
                    InteractionDirection::Subscribe,
                ],
                ActionKind::Live => vec![InteractionDirection::Subscribe],
            };
            for direction in directions {
                for identity in action_identity(&ActionSelection {
                    action: action.clone(),
                    direction,
                }) {
                    let introduction = old_snapshot
                        .as_ref()
                        .filter(|_| !acceptance.force)
                        .and_then(|old| old.actions.iter().find(|old| old.identity == identity))
                        .map_or(revision, |old| old.introduced_revision.get());
                    let key = json(&identity)?;
                    let route = super::transport::ActionRoute::derive(api, &identity)?;
                    stored_actions.insert(
                        key.clone(),
                        StoredApiAction {
                            introduced_revision: introduction,
                            identity: identity.clone(),
                            route,
                        },
                    );
                    actions.insert(
                        key,
                        CatalogAction {
                            identity,
                            introduced_revision: U64s::new(introduction),
                        },
                    );
                }
            }
        }
        snapshot.actions = actions.into_values().collect();
        let actions_json = serde_json::to_value(&stored_actions)?;
        // Canonical JSON preserved verbatim as TEXT in `definition_json`.
        let definition_json = json(&review.proposed)?;

        sqlx::query(
            "INSERT INTO trellis_platform.accepted_apis \
             (tenant_id, api_id, generation, accepted_revision, definition_digest, \
              definition_json, actions_json, accepted_at, accepted_by, revision) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, 1) \
             ON CONFLICT (tenant_id, api_id) DO UPDATE SET \
                 generation = excluded.generation, \
                 accepted_revision = excluded.accepted_revision, \
                 definition_digest = excluded.definition_digest, \
                 definition_json = excluded.definition_json, \
                 actions_json = excluded.actions_json, \
                 accepted_at = excluded.accepted_at, \
                 accepted_by = excluded.accepted_by, \
                 revision = trellis_platform.accepted_apis.revision + 1",
        )
        .bind(&tenant_id)
        .bind(&review.api_id)
        .bind(to_i64(generation)?)
        .bind(to_i64(revision)?)
        .bind(&review.definition_digest)
        .bind(&definition_json)
        .bind(&actions_json)
        .bind(now)
        .bind(&identity.actor)
        .execute(tx.conn())
        .await?;

        for removed in &review.removed_capabilities {
            sqlx::query(
                "UPDATE trellis_platform.capability_identities \
                 SET state = 'deleted', deleted_at = $1 \
                 WHERE tenant_id = $2 AND capability_id = $3 AND state = 'active'",
            )
            .bind(now)
            .bind(&tenant_id)
            .bind(removed)
            .execute(tx.conn())
            .await?;
        }

        let renew_consents = !review.consent_changes.is_empty()
            && super::http_keys::consent::available(tx.conn()).await?;
        let empty_members: Vec<String> = Vec::new();
        for (name, definition) in api.capabilities() {
            // Determine identity_generation first (or compute memberships after upsert).
            let current_gen: Option<i64> = sqlx::query_scalar(
                "SELECT identity_generation \
                 FROM trellis_platform.capability_identities \
                 WHERE tenant_id = $1 AND capability_id = $2 AND state = 'active'",
            )
            .bind(&tenant_id)
            .bind(name.as_str())
            .fetch_optional(tx.conn())
            .await?;
            let next_gen = match current_gen {
                Some(gen) => to_u64(gen)?,
                None => {
                    let max_gen: i64 = sqlx::query_scalar(
                        "SELECT coalesce(max(identity_generation), 0) + 1 \
                         FROM trellis_platform.capability_identities \
                         WHERE tenant_id = $1 AND capability_id = $2",
                    )
                    .bind(&tenant_id)
                    .bind(name.as_str())
                    .fetch_one(tx.conn())
                    .await?;
                    to_u64(max_gen)?
                }
            };
            let mut memberships = Vec::new();
            for selection in &definition.allows {
                for action in action_identity(selection) {
                    let member_since = old_snapshot
                        .as_ref()
                        .filter(|_| !acceptance.force)
                        .and_then(|old| {
                            old.capabilities.iter().find(|capability| {
                                capability.capability_id == name.as_str()
                                    && capability.identity_generation.get() == next_gen
                            })
                        })
                        .and_then(|capability| {
                            capability
                                .memberships
                                .iter()
                                .find(|member| member.action == action)
                        })
                        .map_or(revision, |member| member.member_since_revision.get());
                    memberships.push(CatalogCapabilityMembership {
                        action,
                        member_since_revision: U64s::new(member_since),
                    });
                }
            }
            let cap_actions_json = serde_json::to_value(&memberships)?;
            let (identity_generation, consent_revision) = upsert_identity(
                tx.conn(),
                &tenant_id,
                &review.api_id,
                name.as_str(),
                "capability",
                Meaning {
                    regranted: review.consent_changes.contains(&name.to_string()),
                    title: &definition.title,
                    description: &definition.description,
                    grants: &definition.grants,
                },
                &empty_members,
                &cap_actions_json,
                now,
            )
            .await?;
            if !definition.hooks.is_empty()
                || (renew_consents && review.consent_changes.contains(&name.to_string()))
            {
                sqlx::query(
                    "UPDATE trellis_platform.capability_identities SET managed_hooks=$4
                    WHERE tenant_id=$1 AND capability_id=$2 AND identity_generation=$3",
                )
                .bind(&tenant_id)
                .bind(name.as_str())
                .bind(to_i64(identity_generation)?)
                .bind(definition.hooks.iter().collect::<Vec<_>>())
                .execute(tx.conn())
                .await?;
            }
            snapshot.capabilities.push(CatalogCapability {
                capability_id: name.to_string(),
                identity_generation: U64s::new(identity_generation),
                consent_revision: U64s::new(consent_revision),
                memberships,
            });
        }

        // The first installation of whole built-in roles is the cutover. Include
        // tombstones so a later removal or reintroduction cannot replay it.
        let migrate_roles = if current.is_some()
            && tenant_id == SYSTEM_TENANT_ID
            && builtin_api_digests().contains_key(&review.api_id)
            && api
                .groups()
                .keys()
                .any(|id| super::policy::whole_role(id.as_str(), &[]))
        {
            let prior: Vec<String> = sqlx::query_scalar(
                "SELECT capability_id FROM trellis_platform.capability_identities
                 WHERE tenant_id=$1 AND api_id=$2 AND kind='group'",
            )
            .bind(&tenant_id)
            .bind(&review.api_id)
            .fetch_all(tx.conn())
            .await?;
            !prior.iter().any(|id| super::policy::whole_role(id, &[]))
        } else {
            false
        };
        let empty_actions = serde_json::json!([]);
        for (id, group) in api.groups() {
            let member_ids: Vec<String> = group.members.iter().map(|m| m.to_string()).collect();
            upsert_identity(
                tx.conn(),
                &tenant_id,
                &review.api_id,
                id.as_str(),
                "group",
                Meaning {
                    regranted: review.consent_changes.contains(&id.to_string()),
                    title: &group.title,
                    description: &group.description,
                    grants: &group.grants,
                },
                &member_ids,
                &empty_actions,
                now,
            )
            .await?;
        }

        if migrate_roles {
            super::role_upgrade::migrate(tx.conn(), &review.api_id, now).await?;
        } else if acceptance.force && !review.removed_capabilities.is_empty() {
            super::role_upgrade::retire_preapprovals(
                tx.conn(),
                &tenant_id,
                &review.api_id,
                &review.removed_capabilities,
                now,
            )
            .await?;
        }
        for edit in &acceptance.policy_edits {
            if !matches!(
                edit,
                PolicyMutation::RolePut { .. }
                    | PolicyMutation::RoleDelete { .. }
                    | PolicyMutation::OidcMappingPut { .. }
                    | PolicyMutation::OidcMappingDelete { .. }
            ) {
                return Err(AuthError::Denied);
            }
            super::policy::apply_workspace_policy(tx, identity, edit, now, &tenant_id).await?;
        }

        if renew_consents {
            super::http_keys::consent::activate(tx.conn(), &tenant_id, &review, now).await?;
        }
        let signer = self.current_signer(tx.conn()).await?;
        let snapshot = snapshot.sign(&signer)?;
        let snapshot_digest = snapshot.digest()?;
        let issuer_key_id = self.current_issuer(tx.conn()).await?.key_id;
        let signed_bytes = json(&snapshot)?.into_bytes();

        sqlx::query(
            "INSERT INTO trellis_platform.api_verification_snapshots \
             (tenant_id, snapshot_digest, api_id, generation, accepted_revision, \
              issuer_key_id, signed_bytes, created_at) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
        )
        .bind(&tenant_id)
        .bind(&snapshot_digest)
        .bind(&review.api_id)
        .bind(to_i64(generation)?)
        .bind(to_i64(revision)?)
        .bind(&issuer_key_id)
        .bind(&signed_bytes)
        .bind(now)
        .execute(tx.conn())
        .await?;

        sqlx::query(
            "UPDATE trellis_platform.api_reviews SET consumed_at = $1 WHERE review_id = $2",
        )
        .bind(now)
        .bind(&review.review_id)
        .execute(tx.conn())
        .await?;

        let scope = if migrate_roles {
            EnforcementScope::All
        } else {
            EnforcementScope::Api(review.api_id.clone())
        };
        Self::policy_changed(tx, &scope, now).await?;
        super::revocation::enqueue_effect(
            tx,
            &tenant_id,
            "authority_publish",
            &serde_json::json!({"kind": "catalog", "digest": snapshot_digest}),
            None,
            now,
        )
        .await?;
        tx.mark_work_queued();
        Ok(snapshot)
    }

    pub(crate) async fn current_catalog(
        &self,
        api_id: &str,
    ) -> Result<SignedCatalogSnapshot, AuthError> {
        let tenant_id = api_tenant_id(self.tenant_id(), api_id);
        let mut conn = self.pool().acquire().await?;
        let bytes: Option<Vec<u8>> = sqlx::query_scalar(
            "SELECT s.signed_bytes \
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
             WHERE a.tenant_id = $1 AND a.api_id = $2",
        )
        .bind(tenant_id)
        .bind(api_id)
        .fetch_optional(&mut *conn)
        .await?;
        let bytes =
            bytes.ok_or_else(|| AuthError::NotFound(format!("no accepted API {api_id}")))?;
        Ok(serde_json::from_slice(&bytes)?)
    }
}
