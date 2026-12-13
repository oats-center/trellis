//! Roles, role members, direct grants and app consent, written so that
//! another installation can recreate them.
//!
//! A service bundle carries those that name a capability of an API its
//! deployment provides; an installation export carries every role and grant.
//! Users are named by their Trellis user ID and their sign-ins. An import
//! finds each user by ID, or by the same OIDC issuer and subject, and
//! recreates what it can: a user it cannot find, a user someone else here is
//! in the way of, or a role that exists with another definition, is skipped
//! and reported, and the rest still applies. See
//! `design/auth/service-export.md` and `design/auth/installation-export.md`.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sqlx::PgConnection;

use super::policy::{apply_workspace_policy, PolicyMutation};
use super::postgres::DEFAULT_TENANT_ID;
use super::postgres::{AuthError, Mutation, PgTx, PostgresAuthorizationStore};

/// A user named by access records.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
#[serde(deny_unknown_fields)]
pub(super) struct UserRef {
    /// The user's Trellis user ID in the exporting installation.
    pub(super) user_id: String,
    pub(super) identities: Vec<SignIn>,
}

/// One way a user signs in: `local` with their username, or an OIDC
/// provider with the provider's subject for them.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
#[serde(deny_unknown_fields)]
pub(super) struct SignIn {
    /// `local`, or the OIDC provider's ID.
    pub(super) provider: String,
    /// The OIDC provider's issuer, which finds the same provider in an
    /// installation where it has another ID.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) issuer: Option<String>,
    pub(super) subject: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
#[serde(deny_unknown_fields)]
pub(super) struct RoleRecord {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) tenant_id: Option<String>,
    pub(super) role_id: String,
    pub(super) title: String,
    pub(super) description: String,
    /// Whether the role is given to every user created afterwards.
    pub(super) new_users: bool,
    /// Every capability the role gives, not only those of the bundle's APIs.
    pub(super) capabilities: Vec<String>,
    pub(super) members: Vec<Member>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
#[serde(deny_unknown_fields)]
pub(super) struct Member {
    pub(super) user_id: String,
    pub(super) expires_at: Option<i64>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
#[serde(deny_unknown_fields)]
pub(super) struct GrantRecord {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) tenant_id: Option<String>,
    pub(super) user_id: String,
    pub(super) capability: String,
    pub(super) expires_at: Option<i64>,
}

/// Capabilities an app may use without asking each person, which an
/// administrator set as the app's implied consent.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
#[serde(deny_unknown_fields)]
pub(super) struct AppConsentRecord {
    pub(super) client_id: String,
    pub(super) capabilities: Vec<String>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
#[serde(deny_unknown_fields)]
pub(super) struct AccessDocument {
    pub(super) users: Vec<UserRef>,
    pub(super) roles: Vec<RoleRecord>,
    pub(super) grants: Vec<GrantRecord>,
    pub(super) apps: Vec<AppConsentRecord>,
}

/// Read the access to the capabilities of `apis`, or with `None` every role
/// and direct grant; app consent is read only for `apis`. Users that are
/// deleted, and principals other than users, are left out.
///
/// Only access this installation's authorization honours at `now` is read,
/// as [`super::policy::entitlements`] counts it: a grant or role
/// assignment that has expired, and a grant or role capability whose
/// capability is no longer in the catalog, stay behind, so an import
/// cannot bring back what the source no longer gives.
pub(super) async fn read_access(
    conn: &mut PgConnection,
    apis: Option<&[String]>,
    now: i64,
) -> Result<AccessDocument, AuthError> {
    let roles: Vec<(String, i64, String, String, bool, String)> = sqlx::query_as(
        "SELECT r.role_id, r.identity_generation, r.title, r.description, r.assign_to_new_users, r.tenant_id \
         FROM trellis_platform.roles r \
         WHERE r.state = 'active' \
           AND ($1::TEXT[] IS NULL OR EXISTS ( \
               SELECT 1 \
               FROM jsonb_to_recordset(r.capabilities_json) \
                 AS rc(\"tenantId\" TEXT, \"capabilityId\" TEXT, \"capabilityGeneration\" BIGINT) \
               JOIN trellis_platform.capability_identities ci \
                 ON ci.tenant_id = rc.\"tenantId\" \
                AND ci.capability_id = rc.\"capabilityId\" \
                AND ci.identity_generation = rc.\"capabilityGeneration\" \
               WHERE ci.api_id = ANY($1) \
           )) \
         ORDER BY r.role_id",
    )
    .bind(apis)
    .fetch_all(&mut *conn)
    .await?;

    let mut document = AccessDocument::default();
    let mut users = BTreeSet::new();
    for (role_id, generation, title, description, new_users, tenant_id) in roles {
        let capabilities: Vec<String> = sqlx::query_scalar(
            "SELECT ci.capability_id \
             FROM trellis_platform.roles r \
             CROSS JOIN LATERAL jsonb_to_recordset(r.capabilities_json) \
               AS rc(\"tenantId\" TEXT, \"capabilityId\" TEXT, \"capabilityGeneration\" BIGINT) \
             JOIN trellis_platform.capability_identities ci \
               ON ci.tenant_id = rc.\"tenantId\" \
              AND ci.capability_id = rc.\"capabilityId\" \
              AND ci.identity_generation = rc.\"capabilityGeneration\" \
              AND ci.state = 'active' \
             WHERE r.role_id = $1 AND r.identity_generation = $2 \
             ORDER BY ci.capability_id",
        )
        .bind(&role_id)
        .bind(generation)
        .fetch_all(&mut *conn)
        .await?;

        let member_rows: Vec<(String, Option<i64>)> = sqlx::query_as(
            "SELECT a.principal_id, a.expires_at \
             FROM trellis_platform.role_assignments a \
             JOIN trellis_platform.principals p ON p.principal_id = a.principal_id \
             WHERE a.role_id = $1 AND a.role_generation = $2 \
               AND (a.expires_at IS NULL OR a.expires_at > $3) \
               AND p.kind = 'user' AND p.state != 'revoked' \
             ORDER BY a.principal_id",
        )
        .bind(&role_id)
        .bind(generation)
        .bind(now)
        .fetch_all(&mut *conn)
        .await?;

        let members: Vec<Member> = member_rows
            .into_iter()
            .map(|(user_id, expires_at)| Member {
                user_id,
                expires_at,
            })
            .collect();
        users.extend(members.iter().map(|member| member.user_id.clone()));
        document.roles.push(RoleRecord {
            tenant_id: (tenant_id != DEFAULT_TENANT_ID).then_some(tenant_id),
            role_id,
            title,
            description,
            new_users,
            capabilities,
            members,
        });
    }

    let grant_rows: Vec<(String, String, Option<i64>, String)> = sqlx::query_as(
        "SELECT d.principal_id, d.capability_id, d.expires_at, d.tenant_id \
         FROM trellis_platform.direct_capabilities d \
         JOIN trellis_platform.capability_identities ci \
           ON ci.tenant_id = d.capability_tenant_id \
          AND ci.capability_id = d.capability_id \
          AND ci.identity_generation = d.capability_generation \
         JOIN trellis_platform.principals p ON p.principal_id = d.principal_id \
         WHERE p.kind = 'user' AND p.state != 'revoked' AND ci.state = 'active' \
           AND (d.expires_at IS NULL OR d.expires_at > $2) \
           AND ($1::TEXT[] IS NULL OR ci.api_id = ANY($1)) \
         ORDER BY d.principal_id, d.capability_id",
    )
    .bind(apis)
    .bind(now)
    .fetch_all(&mut *conn)
    .await?;

    document.grants = grant_rows
        .into_iter()
        .map(|(user_id, capability, expires_at, tenant_id)| GrantRecord {
            tenant_id: (tenant_id != DEFAULT_TENANT_ID).then_some(tenant_id),
            user_id,
            capability,
            expires_at,
        })
        .collect();
    users.extend(document.grants.iter().map(|grant| grant.user_id.clone()));

    if let Some(apis) = apis {
        let clients: Vec<(String, serde_json::Value)> = sqlx::query_as(
            "SELECT client_id, implied_capabilities_json \
             FROM trellis_platform.oauth_clients \
             WHERE state != 'deleted' \
             ORDER BY client_id",
        )
        .fetch_all(&mut *conn)
        .await?;
        for (client_id, implied_json) in clients {
            let mut capabilities = Vec::new();
            for capability in serde_json::from_value::<Vec<String>>(implied_json)? {
                let ours: bool = sqlx::query_scalar(
                    "SELECT EXISTS(SELECT 1 FROM trellis_platform.capability_identities \
                     WHERE capability_id = $1 AND state = 'active' AND api_id = ANY($2))",
                )
                .bind(&capability)
                .bind(apis)
                .fetch_one(&mut *conn)
                .await?;
                if ours {
                    capabilities.push(capability);
                }
            }
            if !capabilities.is_empty() {
                document.apps.push(AppConsentRecord {
                    client_id,
                    capabilities,
                });
            }
        }
    }

    for user_id in users {
        let identities = sign_ins(&mut *conn, &user_id).await?;
        document.users.push(UserRef {
            user_id,
            identities,
        });
    }
    Ok(document)
}

/// The sign-ins of `principal`, OIDC ones with their provider's issuer.
pub(super) async fn sign_ins(
    conn: &mut PgConnection,
    principal: &str,
) -> Result<Vec<SignIn>, AuthError> {
    let rows: Vec<(String, Option<String>, String)> = sqlx::query_as(
        "SELECT i.provider, o.issuer, i.provider_subject \
         FROM trellis_platform.provider_identities i \
         LEFT JOIN trellis_platform.oidc_providers o ON o.provider_id = i.provider \
         WHERE i.principal_id = $1 \
         ORDER BY i.provider, i.provider_subject",
    )
    .bind(principal)
    .fetch_all(conn)
    .await?;
    Ok(rows
        .into_iter()
        .map(|(provider, issuer, subject)| SignIn {
            provider,
            issuer,
            subject,
        })
        .collect())
}

/// Who a user named by access records is in this installation.
#[derive(Clone, Debug)]
pub(super) enum Match {
    /// The same person: the user with that ID whose sign-ins agree, or the
    /// one user with one of its OIDC sign-ins. `by` says which.
    Found {
        principal: String,
        by: &'static str,
    },
    Missing,
    /// Someone else here is in the way: why the user, and everything that
    /// names them, is skipped.
    Conflict(String),
}

/// The live user that signs in with `sign_in` here. An OIDC sign-in is the
/// same subject at a provider with the same issuer, whatever its ID here.
async fn owner(conn: &mut PgConnection, sign_in: &SignIn) -> Result<Option<String>, AuthError> {
    if sign_in.provider == "local" {
        return Ok(sqlx::query_scalar(
            "SELECT principal_id FROM trellis_platform.principals \
             WHERE kind = 'user' AND state != 'revoked' \
               AND principal_id IN ( \
                   SELECT principal_id FROM trellis_platform.provider_identities \
                   WHERE provider = 'local' AND provider_subject = $1 \
                   UNION \
                   SELECT principal_id FROM trellis_platform.local_credentials \
                   WHERE normalized_username = $1 \
               ) \
             LIMIT 1",
        )
        .bind(&sign_in.subject)
        .fetch_optional(conn)
        .await?);
    }
    let Some(issuer) = &sign_in.issuer else {
        return Ok(None);
    };
    Ok(sqlx::query_scalar(
        "SELECT i.principal_id \
         FROM trellis_platform.provider_identities i \
         JOIN trellis_platform.oidc_providers o ON o.provider_id = i.provider \
         JOIN trellis_platform.principals p ON p.principal_id = i.principal_id \
         WHERE i.provider_subject = $1 AND o.issuer = $2 \
           AND p.kind = 'user' AND p.state != 'revoked' \
         LIMIT 1",
    )
    .bind(&sign_in.subject)
    .bind(issuer)
    .fetch_optional(conn)
    .await?)
}

/// Find `user` here. The user with the same ID is the same person when its
/// sign-ins agree: it has the same username or none, and no sign-in of the
/// record belongs to anyone else. With no user under that ID, the one user
/// with the same OIDC issuer and subject is the same person. Anyone else in
/// the way, such as another user with the same username, is a conflict.
pub(super) async fn find_user(conn: &mut PgConnection, user: &UserRef) -> Result<Match, AuthError> {
    let by_id: Option<(String, String)> = sqlx::query_as(
        "SELECT kind, state FROM trellis_platform.principals WHERE principal_id = $1",
    )
    .bind(&user.user_id)
    .fetch_optional(&mut *conn)
    .await?;
    if let Some((kind, state)) = by_id {
        if kind != "user" || state == "revoked" {
            return Ok(Match::Conflict(format!(
                "user ID {} belongs to a {} here",
                user.user_id,
                if kind == "user" {
                    "deleted user"
                } else {
                    &kind
                }
            )));
        }
        let username: Option<String> = sqlx::query_scalar(
            "SELECT provider_subject FROM trellis_platform.provider_identities \
             WHERE principal_id = $1 AND provider = 'local' \
             UNION ALL \
             SELECT normalized_username FROM trellis_platform.local_credentials \
             WHERE principal_id = $1 \
             LIMIT 1",
        )
        .bind(&user.user_id)
        .fetch_optional(&mut *conn)
        .await?;
        for sign_in in &user.identities {
            if let Some(here) = username.as_ref().filter(|_| sign_in.provider == "local") {
                if *here != sign_in.subject {
                    return Ok(Match::Conflict(format!(
                        "user {} here has the username {here}, not {}",
                        user.user_id, sign_in.subject
                    )));
                }
            }
            if let Some(other) = owner(&mut *conn, sign_in)
                .await?
                .filter(|other| *other != user.user_id)
            {
                return Ok(Match::Conflict(format!(
                    "its sign-in {} belongs to user {other} here",
                    sign_in.subject
                )));
            }
        }
        return Ok(Match::Found {
            principal: user.user_id.clone(),
            by: "id",
        });
    }
    let mut owners = BTreeSet::new();
    for sign_in in &user.identities {
        let Some(found) = owner(&mut *conn, sign_in).await? else {
            continue;
        };
        // A username names an account, not a person: another user with it
        // is someone else.
        if sign_in.provider == "local" {
            return Ok(Match::Conflict(format!(
                "username {} belongs to user {found} here, under another user ID",
                sign_in.subject
            )));
        }
        owners.insert(found);
    }
    Ok(match owners.len() {
        0 => Match::Missing,
        1 => Match::Found {
            principal: owners.into_iter().next().unwrap_or_default(),
            by: "signIn",
        },
        _ => Match::Conflict(format!(
            "its sign-ins belong to {} users here: {}",
            owners.len(),
            owners.into_iter().collect::<Vec<_>>().join(", ")
        )),
    })
}

/// What an import recreated and what it skipped, and why.
#[derive(Debug, Default, Serialize)]
pub(super) struct AccessOutcome {
    pub(super) recreated: Vec<Value>,
    pub(super) skipped: Vec<Value>,
}

async fn capability_exists(
    conn: &mut PgConnection,
    capability: &str,
    workspace: &str,
) -> Result<bool, AuthError> {
    Ok(sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM trellis_platform.capability_identities \
         WHERE capability_id = $1 AND state = 'active' AND tenant_id IN ($2, 'system'))",
    )
    .bind(capability)
    .bind(workspace)
    .fetch_one(conn)
    .await?)
}

/// Recreate `access` here, as `identity`'s actor. Each role, member, grant
/// and app consent is recreated, found already present, or skipped with its
/// reason; a skipped one changes nothing. `known` says who some of the
/// record's users are here, as the caller decided; [`find_user`] finds the
/// others.
pub(super) async fn recreate(
    tx: &mut PgTx<'_>,
    identity: &Mutation,
    access: &AccessDocument,
    known: &BTreeMap<String, Match>,
    now: i64,
) -> Result<AccessOutcome, AuthError> {
    let mut outcome = AccessOutcome::default();
    let mut matches = known.clone();
    for user in &access.users {
        if !matches.contains_key(&user.user_id) {
            matches.insert(user.user_id.clone(), find_user(tx.conn(), user).await?);
        }
    }
    // Who a record's user is here, or why the record is skipped.
    let target = |user_id: &str| match matches.get(user_id) {
        Some(Match::Found { principal, by }) => Ok((principal.clone(), *by)),
        Some(Match::Conflict(reason)) => Err(format!("its user was skipped: {reason}")),
        _ => Err(format!(
            "no user here has ID {user_id} or any of its sign-ins"
        )),
    };
    for role in &access.roles {
        let workspace = role.tenant_id.as_deref().unwrap_or(DEFAULT_TENANT_ID);
        let item = json!({ "kind": "role", "roleId": role.role_id, "role": role.title });
        let existing: Option<(String, String, String, Vec<String>, i64)> = sqlx::query_as(
            "SELECT tenant_id, title, description, capability_ids, revision \
             FROM trellis_platform.roles \
             WHERE role_id = $1 AND state = 'active'",
        )
        .bind(&role.role_id)
        .fetch_optional(tx.conn())
        .await?;
        let mut available = BTreeSet::new();
        for capability in &role.capabilities {
            if capability_exists(tx.conn(), capability, workspace).await? {
                available.insert(capability.clone());
            } else {
                outcome.skipped.push(json!({
                    "kind": "roleCapability",
                    "roleId": role.role_id,
                    "role": role.title,
                    "capability": capability,
                    "reason": "the capability is not in this installation's catalog",
                }));
            }
        }
        let recreated = match existing {
            // The same role, found again: the same ID and name, and nothing
            // the record lacks. It gets what it is missing.
            Some((owner, title, description, held_ids, revision)) => {
                let held: BTreeSet<String> = held_ids.into_iter().collect();
                let recorded: BTreeSet<&String> = role.capabilities.iter().collect();
                if owner != workspace
                    || title != role.title
                    || description != role.description
                    || held.iter().any(|capability| !recorded.contains(capability))
                {
                    Err(format!(
                        "role {} exists here as {title:?} with another definition; \
                        it was left as it is",
                        role.role_id
                    ))
                } else if available.is_subset(&held) {
                    Ok(false)
                } else {
                    let revision = u64::try_from(revision).map_err(|_| AuthError::Unavailable)?;
                    let mutation = PolicyMutation::RolePut {
                        role_id: role.role_id.clone(),
                        expected_revision: revision,
                        title: role.title.clone(),
                        description: role.description.clone(),
                        capabilities: held.union(&available).cloned().collect(),
                    };
                    attempt_policy(tx, identity, &mutation, now, workspace)
                        .await?
                        .map(|_| true)
                }
            }
            None => {
                let saved_wake = tx.wake;
                sqlx::query("SAVEPOINT access_record")
                    .execute(tx.conn())
                    .await?;
                let mutation = PolicyMutation::RolePut {
                    role_id: role.role_id.clone(),
                    expected_revision: 0,
                    title: role.title.clone(),
                    description: role.description.clone(),
                    capabilities: available.iter().cloned().collect(),
                };
                let step_result: Result<(), AuthError> = async {
                    apply_workspace_policy(tx, identity, &mutation, now, workspace).await?;
                    if role.new_users {
                        sqlx::query(
                            "UPDATE trellis_platform.roles SET assign_to_new_users = TRUE \
                             WHERE role_id = $1 AND state = 'active'",
                        )
                        .bind(&role.role_id)
                        .execute(tx.conn())
                        .await?;
                    }
                    Ok(())
                }
                .await;
                finish_savepoint(tx, saved_wake, step_result)
                    .await?
                    .map(|()| true)
            }
        };
        match recreated {
            Ok(true) => outcome.recreated.push(item),
            Ok(false) => {}
            Err(reason) => {
                let mut item = item;
                item["reason"] = Value::String(reason);
                outcome.skipped.push(item);
                for member in &role.members {
                    outcome.skipped.push(json!({
                        "kind": "assignment",
                        "roleId": role.role_id,
                        "role": role.title,
                        "userId": member.user_id,
                        "reason": "its role was skipped",
                    }));
                }
                continue;
            }
        }
        for member in &role.members {
            let mut item = json!({
                "kind": "assignment",
                "roleId": role.role_id,
                "role": role.title,
                "userId": member.user_id,
            });
            let result = match target(&member.user_id) {
                Err(reason) => Err(reason),
                Ok(_) if member.expires_at.is_some_and(|deadline| deadline <= now) => {
                    Err("the assignment had expired".to_owned())
                }
                Ok((principal, by)) => {
                    item["matchedUserId"] = Value::String(principal.clone());
                    item["matchedBy"] = Value::String(by.to_owned());
                    let held: bool = sqlx::query_scalar(
                        "SELECT EXISTS(SELECT 1 FROM trellis_platform.role_assignments a \
                         JOIN trellis_platform.roles r \
                           ON r.role_id = a.role_id AND r.identity_generation = a.role_generation \
                         WHERE a.principal_id = $1 AND a.role_id = $2 AND r.state = 'active')",
                    )
                    .bind(&principal)
                    .bind(&role.role_id)
                    .fetch_one(tx.conn())
                    .await?;
                    if held {
                        Ok(false)
                    } else {
                        let mutation = PolicyMutation::RoleAssign {
                            principal_id: principal.clone(),
                            role_id: role.role_id.clone(),
                            expected_revision: 0,
                            expires_at: member.expires_at,
                        };
                        attempt_policy(tx, identity, &mutation, now, workspace)
                            .await?
                            .map(|_| true)
                    }
                }
            };
            report(&mut outcome, item, result);
        }
    }
    for grant in &access.grants {
        let workspace = grant.tenant_id.as_deref().unwrap_or(DEFAULT_TENANT_ID);
        let mut item = json!({
            "kind": "grant",
            "capability": grant.capability,
            "userId": grant.user_id,
        });
        let result = match target(&grant.user_id) {
            Err(reason) => Err(reason),
            Ok(_) if grant.expires_at.is_some_and(|deadline| deadline <= now) => {
                Err("the grant had expired".to_owned())
            }
            Ok(_) if !capability_exists(tx.conn(), &grant.capability, workspace).await? => {
                Err("the capability is not in this installation's catalog".to_owned())
            }
            Ok((principal, by)) => {
                item["matchedUserId"] = Value::String(principal.clone());
                item["matchedBy"] = Value::String(by.to_owned());
                let held: bool = sqlx::query_scalar(
                    "SELECT EXISTS(SELECT 1 FROM trellis_platform.direct_capabilities d \
                     JOIN trellis_platform.capability_identities ci \
                       ON ci.tenant_id = d.capability_tenant_id \
                      AND ci.capability_id = d.capability_id \
                      AND ci.identity_generation = d.capability_generation \
                     WHERE d.principal_id = $1 AND d.capability_id = $2 AND d.tenant_id = $3 AND ci.state = 'active')",
                )
                .bind(&principal)
                .bind(&grant.capability)
                .bind(workspace)
                .fetch_one(tx.conn())
                .await?;
                if held {
                    Ok(false)
                } else {
                    let mutation = PolicyMutation::CapabilityGrant {
                        principal_id: principal.clone(),
                        capability_id: grant.capability.clone(),
                        expected_revision: 0,
                        expires_at: grant.expires_at,
                    };
                    attempt_policy(tx, identity, &mutation, now, workspace)
                        .await?
                        .map(|_| true)
                }
            }
        };
        report(&mut outcome, item, result);
    }
    for app in &access.apps {
        for capability in &app.capabilities {
            let item = json!({
                "kind": "appConsent",
                "clientId": app.client_id,
                "capability": capability,
            });
            let saved_wake = tx.wake;
            sqlx::query("SAVEPOINT access_record")
                .execute(tx.conn())
                .await?;
            let step_result =
                add_implied_consent(tx, identity, &app.client_id, capability, now).await;
            let result = finish_savepoint(tx, saved_wake, step_result).await?;
            report(&mut outcome, item, result);
        }
    }
    Ok(outcome)
}

async fn attempt_policy(
    tx: &mut PgTx<'_>,
    identity: &Mutation,
    mutation: &PolicyMutation,
    now: i64,
    workspace: &str,
) -> Result<Result<u64, String>, AuthError> {
    let saved_wake = tx.wake;
    sqlx::query("SAVEPOINT access_record")
        .execute(tx.conn())
        .await?;
    let result = apply_workspace_policy(tx, identity, mutation, now, workspace).await;
    finish_savepoint(tx, saved_wake, result).await
}

async fn finish_savepoint<T>(
    tx: &mut PgTx<'_>,
    saved_wake: super::postgres::WakeHints,
    result: Result<T, AuthError>,
) -> Result<Result<T, String>, AuthError> {
    match result {
        Ok(value) => {
            sqlx::query("RELEASE SAVEPOINT access_record")
                .execute(tx.conn())
                .await?;
            Ok(Ok(value))
        }
        Err(error) => {
            sqlx::query("ROLLBACK TO SAVEPOINT access_record")
                .execute(tx.conn())
                .await?;
            sqlx::query("RELEASE SAVEPOINT access_record")
                .execute(tx.conn())
                .await?;
            tx.wake = saved_wake;
            match error {
                AuthError::NotFound(_)
                | AuthError::Hidden(..)
                | AuthError::Conflict(_)
                | AuthError::InUse(_)
                | AuthError::IdentityTaken
                | AuthError::Denied
                | AuthError::DeniedNeeding(_)
                | AuthError::Invalid(_)
                | AuthError::ResourceLimit => Ok(Err(error.to_string())),
                error => Err(error),
            }
        }
    }
}

/// File one record's result under recreated or skipped; one found already
/// present is neither.
fn report(outcome: &mut AccessOutcome, mut item: Value, result: Result<bool, String>) {
    match result {
        Ok(true) => outcome.recreated.push(item),
        Ok(false) => {}
        Err(reason) => {
            item["reason"] = Value::String(reason);
            outcome.skipped.push(item);
        }
    }
}

/// Add `capability` to app `client_id`'s implied consent, as saving the app
/// with it would. Whether anything changed.
async fn add_implied_consent(
    tx: &mut PgTx<'_>,
    identity: &Mutation,
    client_id: &str,
    capability: &str,
    now: i64,
) -> Result<bool, AuthError> {
    PostgresAuthorizationStore::require_administration(
        tx.conn(),
        &identity.actor,
        super::Administration::ManageClients,
    )
    .await?;
    PostgresAuthorizationStore::require_platform_for(tx.conn(), &identity.actor, [capability])
        .await?;
    let row: Option<(String, serde_json::Value)> = sqlx::query_as(
        "SELECT tenant_id, implied_capabilities_json FROM trellis_platform.oauth_clients \
         WHERE client_id = $1 AND state != 'deleted'",
    )
    .bind(client_id)
    .fetch_optional(tx.conn())
    .await?;
    let (tenant_id, implied_json) =
        row.ok_or_else(|| AuthError::NotFound(format!("no app {client_id} here")))?;
    if !capability_exists(tx.conn(), capability, &tenant_id).await? {
        return Err(AuthError::NotFound(format!(
            "capability {capability} is not in this installation's catalog"
        )));
    }
    let mut implied: Vec<String> = serde_json::from_value(implied_json)?;
    if implied.iter().any(|held| held == capability) {
        return Ok(false);
    }
    implied.push(capability.to_owned());
    let next_implied = serde_json::to_value(&implied)?;
    sqlx::query(
        "UPDATE trellis_platform.oauth_clients \
         SET implied_capabilities_json = $2, revision = revision + 1, updated_at = $3 \
         WHERE client_id = $1",
    )
    .bind(client_id)
    .bind(&next_implied)
    .bind(now)
    .execute(tx.conn())
    .await?;
    super::revocation::enqueue_scope(
        tx,
        &tenant_id,
        &super::revocation::EnforcementScope::Client(client_id.to_owned()),
        now,
    )
    .await?;
    tx.mark_clients_changed();
    tx.mark_work_queued();
    Ok(true)
}
