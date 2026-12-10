//! Configuration a participant declares and Trellis keeps.
//!
//! See `design/core/config-patterns.md`. A service or device declares typed
//! fields in IDL. Administrators store values per deployment, with optional
//! overrides per instance; every write is a complete new revision of that
//! target. Values are stored for any field name, declared or not: each build
//! reads the fields it declares, checked against its own types, and ignores
//! the rest, so values for a later build can be set while an earlier one runs.
//! Secret values are sealed with the installation's storage key and only the
//! participant itself reads them back.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use serde_json::{json, Map, Value};
use sqlx::PgConnection;
use trellis_idl::{
    compile_evidence, AppKind, AppRequestDefinition, ConfigFieldDefinition, PackageGraph,
};
use trellis_rs::client::EventDescriptor;
use trellis_rs::generated::ParticipantDescriptor;
use trellis_runtime_apis::{
    __types::{trellis::*, CursorPage, CursorPageInfo},
    apis::trellis_auth_v1::{events, Provider},
};

use super::oauth::storage::OAuthStorage;
use super::postgres::{
    changed_since, decode, digest, timestamp, AuthError, Mutation, PendingAuditEvent, PgTx,
    PostgresAuthorizationStore,
};
use super::revocation::enqueue_effect;
use super::rpc::{caller, mutation, rpc_error};
use super::Administration;

/// Register the administrator surface and the participant's own read.
pub(crate) fn register_rpc<P: ParticipantDescriptor>(
    provider: &mut Provider<'_, P>,
    engine: Arc<super::OAuthEngine>,
) {
    let get = Arc::clone(&engine);
    provider.register_config_get(move |context, input| {
        let engine = Arc::clone(&get);
        async move {
            let actor = caller(&context, None).map_err(rpc_error)?;
            let storage = engine.server.store();
            let mut conn = storage
                .authority
                .pool()
                .acquire()
                .await
                .map_err(|e| rpc_error(e.into()))?;
            require_any(
                &mut conn,
                &actor,
                &[
                    Administration::ReadConfig,
                    Administration::ManageConfig,
                    Administration::ManageConfigSecrets,
                ],
            )
            .await
            .map_err(rpc_error)?;
            let target = Target::resolve(&mut conn, &input.target)
                .await
                .map_err(rpc_error)?;
            response(&mut conn, storage, &target)
                .await
                .map_err(rpc_error)
        }
    });
    let set = Arc::clone(&engine);
    provider.register_config_set(move |context, input| {
        let engine = Arc::clone(&set);
        async move {
            let identity =
                mutation(&context, &input.idempotency_key, None, &input).map_err(rpc_error)?;
            set_values(engine.server.store(), &identity, &input)
                .await
                .map_err(rpc_error)
        }
    });
    let list = Arc::clone(&engine);
    provider.register_config_revisions_list(move |context, input| {
        let engine = Arc::clone(&list);
        async move {
            let actor = caller(&context, None).map_err(rpc_error)?;
            let mut conn = engine
                .server
                .store()
                .authority
                .pool()
                .acquire()
                .await
                .map_err(|e| rpc_error(e.into()))?;
            require_any(
                &mut conn,
                &actor,
                &[
                    Administration::ReadConfig,
                    Administration::ManageConfig,
                    Administration::ManageConfigSecrets,
                ],
            )
            .await
            .map_err(rpc_error)?;
            let target = Target::resolve(&mut conn, &input.target)
                .await
                .map_err(rpc_error)?;
            revisions(&mut conn, &target, &input)
                .await
                .map_err(rpc_error)
        }
    });
    let delete = Arc::clone(&engine);
    provider.register_config_revisions_delete(move |context, input| {
        let engine = Arc::clone(&delete);
        async move {
            let identity =
                mutation(&context, &input.idempotency_key, None, &input).map_err(rpc_error)?;
            let identity = &identity;
            let input = &input;
            let storage = engine.server.store();
            storage
                .authority
                .mutate(
                    "rpc.config.revisions.delete",
                    identity,
                    input,
                    crate::clock::unix_now(),
                    |tx| {
                        Box::pin(async move {
                            require_any(
                                tx.conn(),
                                &identity.actor,
                                &[
                                    Administration::ManageConfig,
                                    Administration::ManageConfigSecrets,
                                ],
                            )
                            .await?;
                            let target = Target::resolve(tx.conn(), &input.target).await?;
                            let key = target.key();
                            let current = current(tx.conn(), target.tenant_id(), &key)
                                .await?
                                .ok_or_else(|| {
                                    AuthError::NotFound(format!(
                                        "{} has no saved settings",
                                        target.name()
                                    ))
                                })?;
                            let revision = input.revision.0;
                            if revision == current.revision {
                                return Err(AuthError::Invalid(
                                    "the current revision cannot be deleted".into(),
                                ));
                            }
                            // Deleting a revision that holds secrets destroys
                            // them, which only a role that can set secrets may do.
                            let holds_secrets =
                                stored(tx.conn(), target.tenant_id(), &key, Some(revision))
                                    .await?
                                    .is_some_and(|stored| stored.sealed.is_some());
                            if holds_secrets {
                                require(
                                    tx.conn(),
                                    &identity.actor,
                                    Administration::ManageConfigSecrets,
                                    "deleting a revision that holds secrets",
                                )
                                .await?;
                            }
                            // A build reads an earlier revision's value when a
                            // newer one doesn't fit it, so deleting that revision
                            // would change what the build uses with no new
                            // revision or `Config.Changed`. Every build in use
                            // must read the same values without it.
                            let builds = builds_in_use(tx.conn(), &target).await?;
                            let before = read_build_layers(
                                tx.conn(),
                                storage,
                                target.tenant_id(),
                                &key,
                                &builds,
                            )
                            .await?;
                            let deleted = sqlx::query(
                                "DELETE FROM trellis_platform.config_revisions \
                             WHERE tenant_id = $1 \
                               AND target_key = $2 \
                               AND revision = $3",
                            )
                            .bind(target.tenant_id())
                            .bind(&key)
                            .bind(i64::from(revision))
                            .execute(tx.conn())
                            .await?
                            .rows_affected();
                            if deleted == 0 {
                                return Err(AuthError::NotFound(format!(
                                    "settings of {} have no revision {revision}",
                                    target.name()
                                )));
                            }
                            let after = read_build_layers(
                                tx.conn(),
                                storage,
                                target.tenant_id(),
                                &key,
                                &builds,
                            )
                            .await?;
                            for (((build, _), before), after) in
                                builds.iter().zip(&before).zip(&after)
                            {
                                if let Some(((name, _), _)) = before
                                    .iter()
                                    .zip(after)
                                    .find(|(before, after)| before != after)
                                {
                                    return Err(AuthError::Invalid(format!(
                                    "revision {revision} still gives {build} its value for {name}; \
                                    set a value for {name} that fits that build, then delete it"
                                )));
                                }
                            }
                            tx.mark_config_changed();
                            if target.deployment().is_some() {
                                tx.mark_webhooks_changed();
                            }
                            response(tx.conn(), storage, &target).await
                        })
                    },
                )
                .await
                .map_err(rpc_error)
        }
    });
    let rollback = Arc::clone(&engine);
    provider.register_config_rollback(move |context, input| {
        let engine = Arc::clone(&rollback);
        async move {
            let identity =
                mutation(&context, &input.idempotency_key, None, &input).map_err(rpc_error)?;
            roll_back(engine.server.store(), &identity, &input)
                .await
                .map_err(rpc_error)
        }
    });
    let reveal = Arc::clone(&engine);
    provider.register_config_secrets_reveal(move |context, input| {
        let engine = Arc::clone(&reveal);
        async move {
            let actor = caller(&context, None).map_err(rpc_error)?;
            reveal_secret(
                engine.server.store(),
                &actor,
                &input,
                crate::clock::unix_now(),
            )
            .await
            .map_err(rpc_error)
        }
    });
    let declare = Arc::clone(&engine);
    provider.register_config_apps_declare(move |context, input| {
        let engine = Arc::clone(&declare);
        async move {
            let identity =
                mutation(&context, &input.idempotency_key, None, &input).map_err(rpc_error)?;
            let identity = &identity;
            let input = &input;
            let storage = engine.server.store();
            let now = crate::clock::unix_now();
            storage
                .authority
                .mutate("rpc.config.apps.declare", identity, input, now, |tx| {
                    Box::pin(async move {
                        PostgresAuthorizationStore::require_administration(
                            tx.conn(),
                            &identity.actor,
                            Administration::ManageConfig,
                        )
                        .await?;
                        let target = Target::resolve(
                            tx.conn(),
                            &serde_json::from_value(json!({ "clientId": input.client_id }))?,
                        )
                        .await?;
                        let evidence: trellis_idl::PackageEvidence =
                            serde_json::from_value(input.package_evidence.clone())?;
                        let graph = compile_evidence(evidence)
                            .map_err(|error| AuthError::Invalid(error.to_string()))?;
                        let declared = match app_request(&graph, &input.request_id)?.kind() {
                            AppKind::Browser => "browser",
                            AppKind::Native => "native",
                        };
                        // The declaration names the app the client signs in
                        // as, so its IDL kind must be the registration's kind.
                        let registered: String = sqlx::query_scalar(
                            "SELECT kind \
                         FROM trellis_platform.oauth_clients \
                         WHERE client_id = $1",
                        )
                        .bind(input.client_id.to_string())
                        .fetch_one(tx.conn())
                        .await?;
                        if declared != registered {
                            return Err(AuthError::Invalid(format!(
                                "{} is declared as a {declared} app, but app {} is registered \
                            as a {registered} app",
                                input.request_id, input.client_id
                            )));
                        }
                        // Connected users of the app reread only when told, so a
                        // declaration that changes what they read is announced.
                        let before = read_client_effective(tx.conn(), storage, &target)
                            .await
                            .ok();
                        let declaration_json = json!({
                            "requestId": input.request_id,
                            "evidence": input.package_evidence,
                            "declaredBy": identity.actor,
                            "declaredAt": now,
                        });
                        sqlx::query(
                            "UPDATE trellis_platform.oauth_clients \
                         SET config_declaration_json = $2, \
                             updated_at = $3 \
                         WHERE client_id = $1",
                        )
                        .bind(input.client_id.to_string())
                        .bind(&declaration_json)
                        .bind(now)
                        .execute(tx.conn())
                        .await?;
                        if Some(read_client_effective(tx.conn(), storage, &target).await?) != before
                        {
                            let revision = current(tx.conn(), target.tenant_id(), &target.key())
                                .await?
                                .map(|stored| stored.revision);
                            announce(tx, &target, revision, now).await?;
                        }
                        tx.mark_config_changed();
                        response(tx.conn(), storage, &target).await
                    })
                })
                .await
                .map_err(rpc_error)
        }
    });
    let app = Arc::clone(&engine);
    provider.register_config_app_get(move |context, _input| {
        let engine = Arc::clone(&app);
        async move {
            caller(&context, None).map_err(rpc_error)?;
            let binding = context
                .request()
                .verified_request()
                .map(|request| request.caller().binding.clone());
            let client = match binding {
                Some(trellis_protocol::SessionBinding::Browser { client_id, .. })
                | Some(trellis_protocol::SessionBinding::Native { client_id, .. }) => client_id,
                _ => return Err(rpc_error(AuthError::Denied)),
            };
            let storage = engine.server.store();
            let mut conn = storage
                .authority
                .pool()
                .acquire()
                .await
                .map_err(|e| rpc_error(e.into()))?;
            let tenant_id: String = sqlx::query_scalar(
                "SELECT tenant_id FROM trellis_platform.oauth_clients WHERE client_id = $1",
            )
            .bind(&client)
            .fetch_optional(&mut *conn)
            .await
            .map_err(|e| rpc_error(e.into()))?
            .unwrap_or_else(|| storage.authority.tenant_id().to_owned());
            let declared = Declared::client(&mut conn, &client)
                .await
                .map_err(rpc_error)?;
            let layer = layer(
                &mut conn,
                storage,
                &declared,
                &tenant_id,
                &format!("client:{client}"),
                None,
                "client",
            )
            .await
            .map_err(rpc_error)?;
            let revision = layer.revision;
            let values = effective(&declared, &[layer])
                .into_iter()
                .filter_map(|(name, value)| value.value.map(|value| (name, value)))
                .collect::<Map<_, _>>();
            serde_json::from_value(json!({
                "revision": revision,
                "values": values,
            }))
            .map_err(|e| rpc_error(AuthError::from(e)))
        }
    });
    let own = Arc::clone(&engine);
    provider.register_config_own_get(move |context, input| {
        let engine = Arc::clone(&own);
        async move {
            let actor = caller(&context, None).map_err(rpc_error)?;
            own_config(engine.server.store(), &actor, input.at_connect)
                .await
                .map_err(rpc_error)
        }
    });
    let report = Arc::clone(&engine);
    provider.register_config_own_report(move |context, input| {
        let engine = Arc::clone(&report);
        async move {
            let actor = caller(&context, None).map_err(rpc_error)?;
            let now = crate::clock::unix_now();
            engine
                .server
                .store()
                .authority
                .transaction("config_own_report", |tx| {
                    let actor = actor.clone();
                    let input = input.clone();
                    Box::pin(async move {
                        let row: Option<(String, Option<Value>)> = sqlx::query_as(
                            "SELECT i.instance_id, i.config_report_json \
                             FROM trellis_platform.instances i \
                             JOIN trellis_platform.deployments d \
                               ON d.deployment_id = i.deployment_id \
                             WHERE i.principal_id = $1 \
                               AND i.state = 'active' \
                               AND d.state = 'active'",
                        )
                        .bind(&actor)
                        .fetch_optional(tx.conn())
                        .await?;
                        let (instance, existing_report) = row.ok_or(AuthError::Denied)?;
                        let report = serde_json::to_value(&input)?;
                        // Status shows the reason in lists and on one line, so
                        // only its first KiB is kept, cut at a character.
                        let reason = report["reason"].as_str().map(|reason| {
                            if reason.len() <= REPORTED_REASON_LIMIT {
                                return reason.to_owned();
                            }
                            let mut end = REPORTED_REASON_LIMIT - '…'.len_utf8();
                            while !reason.is_char_boundary(end) {
                                end -= 1;
                            }
                            format!("{}…", &reason[..end])
                        });
                        let state = report["state"].as_str();
                        let instance_revision = report["instanceRevision"].as_u64();
                        // A rejection leaves the instance on the settings it
                        // applied last, so their instance revision is kept.
                        let applied_instance_revision = if state == Some("applied") {
                            instance_revision
                        } else {
                            existing_report
                                .as_ref()
                                .and_then(|r| r.get("appliedInstanceRevision"))
                                .and_then(Value::as_u64)
                        };
                        let stored_report = json!({
                            "deploymentRevision": report["revision"].as_u64(),
                            "instanceRevision": instance_revision,
                            "appliedInstanceRevision": applied_instance_revision,
                            "state": state,
                            "fields": report["fields"],
                            "reason": reason,
                            "reportedAt": now,
                        });
                        sqlx::query(
                            "UPDATE trellis_platform.instances \
                             SET config_report_json = $2 \
                             WHERE instance_id = $1",
                        )
                        .bind(&instance)
                        .bind(&stored_report)
                        .execute(tx.conn())
                        .await?;
                        Ok(AuthEmpty {
                            extra: Default::default(),
                        })
                    })
                })
                .await
                .map_err(rpc_error)
        }
    });
}

async fn read_build_layers(
    conn: &mut PgConnection,
    storage: &OAuthStorage,
    tenant_id: &str,
    key: &str,
    builds: &[(String, Declared)],
) -> Result<Vec<Vec<(String, Option<Value>)>>, AuthError> {
    let mut out = Vec::with_capacity(builds.len());
    for (_, declared) in builds {
        let fields = layer(&mut *conn, storage, declared, tenant_id, key, None, "")
            .await?
            .fields
            .into_iter()
            .map(|(name, (value, _))| (name, value))
            .collect();
        out.push(fields);
    }
    Ok(out)
}

async fn read_client_effective(
    conn: &mut PgConnection,
    storage: &OAuthStorage,
    target: &Target,
) -> Result<Vec<(String, Option<Value>)>, AuthError> {
    let declared = Declared::of_target(&mut *conn, target).await?;
    let layer = layer(
        &mut *conn,
        storage,
        &declared,
        target.tenant_id(),
        &target.key(),
        None,
        "client",
    )
    .await?;
    Ok(effective(&declared, &[layer])
        .into_iter()
        .map(|(name, value)| (name, value.value))
        .collect())
}

/// Longest rejection reason stored from `Config.Own.Report`, in bytes.
const REPORTED_REASON_LIMIT: usize = 1024;

/// Secrets one administrator may be shown within [`REVEAL_WINDOW_SECONDS`].
/// Enough to read every secret of a few services in one sitting, too few to
/// copy them all out of a large installation unnoticed.
const REVEALS_PER_WINDOW: i64 = 30;
const REVEAL_WINDOW_SECONDS: i64 = 600;
const REVEAL_AUDIT_KIND: &str = "rpc.config.secrets.reveal";

/// Show one stored secret to an administrator holding `config.manageSecrets`.
/// The audit record names who asked, the target, and the field, never the
/// value, and it commits with the answer, so a value is shown only once its
/// reveal is on record. A secret on an instance's deployment shows through
/// the instance, as `Config.Get` reports it set there.
async fn reveal_secret(
    storage: &OAuthStorage,
    actor: &str,
    input: &AuthConfigSecretRevealRequest,
    now: i64,
) -> Result<AuthConfigSecretRevealResponse, AuthError> {
    storage
        .authority
        .transaction("config_secrets_reveal", |tx| {
            let actor = actor.to_owned();
            let input = input.clone();
            Box::pin(async move {
                require(
                    tx.conn(),
                    &actor,
                    Administration::ManageConfigSecrets,
                    "showing a secret",
                )
                .await?;
                let target = Target::resolve(tx.conn(), &input.target).await?;
                if target.client().is_some() {
                    return Err(AuthError::Invalid(
                        "an app's settings are public, so it has no secrets".into(),
                    ));
                }
                let recent: i64 = sqlx::query_scalar(
                    "SELECT COUNT(*) \
                     FROM trellis_platform.security_audit \
                     WHERE actor_principal_id = $1 \
                       AND kind = $2 \
                       AND created_at > $3",
                )
                .bind(&actor)
                .bind(REVEAL_AUDIT_KIND)
                .bind(now - REVEAL_WINDOW_SECONDS)
                .fetch_one(tx.conn())
                .await?;
                if recent >= REVEALS_PER_WINDOW {
                    return Err(AuthError::RateLimited(format!(
                        "{REVEALS_PER_WINDOW} secrets were shown to you in the last {} minutes; \
                        try again later",
                        REVEAL_WINDOW_SECONDS / 60
                    )));
                }
                let field = input.field.as_str();
                // Sources as `Config.Get` names them; a claim's values read as its
                // deployment's.
                let keys = match target.instance() {
                    Some(_) => vec![
                        (target.key(), "instance"),
                        (target.base_key(), "deployment"),
                    ],
                    None => vec![(target.key(), "deployment")],
                };
                for (key, source) in keys {
                    let Some(stored) = current(tx.conn(), target.tenant_id(), &key).await? else {
                        continue;
                    };
                    let mut secrets = open_secrets(storage, &key, stored.sealed.as_deref())?;
                    let Some(value) = secrets.remove(field) else {
                        continue;
                    };
                    let audit_id = trellis_protocol::model::IdKind::Audit.generate();
                    let audit_data = json!({
                        "target": input.target,
                        "field": field,
                        "source": source,
                        "revision": stored.revision,
                    });
                    sqlx::query(
                        "INSERT INTO trellis_platform.security_audit ( \
                             audit_id, tenant_id, actor_principal_id, kind, target_id, \
                             data_json, created_at \
                         ) \
                         VALUES ($1, $2, $3, $4, $5, $6, $7)",
                    )
                    .bind(&audit_id)
                    .bind(target.tenant_id())
                    .bind(&actor)
                    .bind(REVEAL_AUDIT_KIND)
                    .bind(target.key())
                    .bind(&audit_data)
                    .bind(now)
                    .execute(tx.conn())
                    .await?;
                    tx.pending_audit.push(PendingAuditEvent {
                        audit_id,
                        actor_principal_id: Some(actor.clone()),
                        kind: REVEAL_AUDIT_KIND.to_owned(),
                        target_id: target.key(),
                        created_at: now,
                    });
                    return Ok(serde_json::from_value(
                        json!({ "value": value, "source": source }),
                    )?);
                }
                Err(AuthError::Invalid(format!(
                    "no secret named {field} is stored here"
                )))
            })
        })
        .await
}

/// Every build that reads `target`'s values, each named for an administrator:
/// the declaration the target is shown against and, for a deployment or an
/// instance, the build each of its active instances runs.
async fn builds_in_use(
    conn: &mut PgConnection,
    target: &Target,
) -> Result<Vec<(String, Declared)>, AuthError> {
    let mut builds = Vec::new();
    let mut seen = BTreeSet::new();
    if let Some(deployment) = target.deployment() {
        let installed: Option<(String, Option<i64>)> = sqlx::query_as(
            "SELECT participant_id, binding_installed_revision \
             FROM trellis_platform.deployments \
             WHERE deployment_id = $1",
        )
        .bind(deployment)
        .fetch_optional(&mut *conn)
        .await?;
        let installed = installed.and_then(|(p, r)| r.map(|rev| (p, rev)));
        let running: Vec<(String, i64)> = sqlx::query_as(
            "SELECT DISTINCT d.participant_id, i.installed_revision \
             FROM trellis_platform.instances i \
             JOIN trellis_platform.deployments d ON d.deployment_id = i.deployment_id \
             WHERE i.deployment_id = $1 \
               AND i.state = 'active' \
               AND ($2::text IS NULL OR i.instance_id = $2)",
        )
        .bind(deployment)
        .bind(target.instance())
        .fetch_all(&mut *conn)
        .await?;
        for (participant, revision) in installed.into_iter().chain(running) {
            if seen.insert((participant.clone(), revision)) {
                builds.push((
                    format!("{participant} build {revision}"),
                    Declared::of(&mut *conn, target.tenant_id(), &participant, revision).await?,
                ));
            }
        }
    } else {
        let label = if target.client().is_some() {
            "the app's declaration"
        } else {
            "the build the service submitted"
        };
        builds.push((
            label.to_owned(),
            Declared::of_target(&mut *conn, target).await?,
        ));
    }
    Ok(builds)
}

/// Like [`PostgresAuthorizationStore::require_administration`], but a denial
/// names the capability `action` needs.
async fn require(
    conn: &mut PgConnection,
    actor: &str,
    administration: Administration,
    action: &str,
) -> Result<(), AuthError> {
    PostgresAuthorizationStore::require_administration(&mut *conn, actor, administration)
        .await
        .map_err(|error| match error {
            AuthError::Denied => AuthError::DeniedNeeding(format!(
                "{action} needs {}",
                administration.capability_id()
            )),
            other => other,
        })
}

async fn require_any(
    conn: &mut PgConnection,
    actor: &str,
    any: &[Administration],
) -> Result<(), AuthError> {
    for administration in any {
        if PostgresAuthorizationStore::require_administration(&mut *conn, actor, *administration)
            .await
            .is_ok()
        {
            return Ok(());
        }
    }
    Err(AuthError::Denied)
}

/// Whose configuration a request names.
enum Target {
    Deployment {
        tenant_id: String,
        deployment: String,
    },
    Instance {
        tenant_id: String,
        deployment: String,
        instance: String,
    },
    Client {
        tenant_id: String,
        client: String,
    },
    /// A service added without its IDL, until its service connects and an
    /// administrator approves it.
    Claim {
        tenant_id: String,
        claim: String,
    },
}

impl Target {
    async fn resolve(
        conn: &mut PgConnection,
        target: &AuthConfigTarget,
    ) -> Result<Self, AuthError> {
        if let Some(claim) = &target.claim_id {
            if target.deployment_id.is_some()
                || target.instance_id.is_some()
                || target.client_id.is_some()
            {
                return Err(AuthError::Invalid(
                    "name a service claim alone, without a deployment or client".into(),
                ));
            }
            let claim = claim.to_string();
            let found: Option<(String, String, Option<String>)> = sqlx::query_as(
                "SELECT tenant_id, state, deployment_id \
                 FROM trellis_platform.service_claims \
                 WHERE claim_id = $1",
            )
            .bind(&claim)
            .fetch_optional(&mut *conn)
            .await?;
            // An approved claim is its deployment now, settings included.
            return match found {
                Some((tenant_id, state, _)) if state == "waiting" => {
                    Ok(Self::Claim { tenant_id, claim })
                }
                Some((tenant_id, state, Some(deployment))) if state == "claimed" => {
                    Ok(Self::Deployment {
                        tenant_id,
                        deployment,
                    })
                }
                _ => Err(AuthError::NotFound(format!("no waiting service {claim}"))),
            };
        }
        if let Some(client) = &target.client_id {
            if target.deployment_id.is_some() || target.instance_id.is_some() {
                return Err(AuthError::Invalid(
                    "name either an app's client or a deployment, not both".into(),
                ));
            }
            let client = client.to_string();
            let tenant_id: Option<String> = sqlx::query_scalar(
                "SELECT tenant_id \
                 FROM trellis_platform.oauth_clients \
                 WHERE client_id = $1 \
                   AND state != 'deleted'",
            )
            .bind(&client)
            .fetch_optional(&mut *conn)
            .await?;
            let Some(tenant_id) = tenant_id else {
                return Err(AuthError::NotFound(format!("no app {client}")));
            };
            return Ok(Self::Client { tenant_id, client });
        }
        let deployment = target
            .deployment_id
            .as_ref()
            .ok_or_else(|| AuthError::Invalid("name the deployment to configure".into()))?
            .to_string();
        let tenant_id: Option<String> = sqlx::query_scalar(
            "SELECT tenant_id \
             FROM trellis_platform.deployments \
             WHERE deployment_id = $1 \
               AND state != 'revoked'",
        )
        .bind(&deployment)
        .fetch_optional(&mut *conn)
        .await?;
        let Some(tenant_id) = tenant_id else {
            return Err(AuthError::NotFound(format!("no deployment {deployment}")));
        };
        let Some(instance) = target.instance_id.as_ref().map(ToString::to_string) else {
            return Ok(Self::Deployment {
                tenant_id,
                deployment,
            });
        };
        let belongs: bool = sqlx::query_scalar(
            "SELECT EXISTS( \
                 SELECT 1 \
                 FROM trellis_platform.instances \
                 WHERE instance_id = $1 \
                   AND deployment_id = $2 \
                   AND state != 'revoked' \
             )",
        )
        .bind(&instance)
        .bind(&deployment)
        .fetch_one(&mut *conn)
        .await?;
        if !belongs {
            return Err(AuthError::NotFound(format!(
                "no instance {instance} in deployment {deployment}"
            )));
        }
        Ok(Self::Instance {
            tenant_id,
            deployment,
            instance,
        })
    }

    fn tenant_id(&self) -> &str {
        match self {
            Self::Deployment { tenant_id, .. }
            | Self::Instance { tenant_id, .. }
            | Self::Client { tenant_id, .. }
            | Self::Claim { tenant_id, .. } => tenant_id,
        }
    }

    /// How errors name what the settings belong to.
    fn name(&self) -> String {
        match self {
            Self::Deployment { deployment, .. } => format!("deployment {deployment}"),
            Self::Instance { instance, .. } => format!("instance {instance}"),
            Self::Client { client, .. } => format!("app {client}"),
            Self::Claim { claim, .. } => format!("waiting service {claim}"),
        }
    }

    fn key(&self) -> String {
        match self {
            Self::Deployment { deployment, .. } => format!("deployment:{deployment}"),
            Self::Instance { instance, .. } => format!("instance:{instance}"),
            Self::Client { client, .. } => format!("client:{client}"),
            Self::Claim { claim, .. } => format!("claim:{claim}"),
        }
    }

    /// The key whose values sit under any instance overrides.
    fn base_key(&self) -> String {
        match self {
            Self::Deployment { deployment, .. } | Self::Instance { deployment, .. } => {
                format!("deployment:{deployment}")
            }
            Self::Client { .. } | Self::Claim { .. } => self.key(),
        }
    }

    fn deployment(&self) -> Option<&str> {
        match self {
            Self::Deployment { deployment, .. } | Self::Instance { deployment, .. } => {
                Some(deployment)
            }
            Self::Client { .. } | Self::Claim { .. } => None,
        }
    }

    fn instance(&self) -> Option<&str> {
        match self {
            Self::Instance { instance, .. } => Some(instance),
            _ => None,
        }
    }

    fn client(&self) -> Option<&str> {
        match self {
            Self::Client { client, .. } => Some(client),
            _ => None,
        }
    }

    fn claim(&self) -> Option<&str> {
        match self {
            Self::Claim { claim, .. } => Some(claim),
            _ => None,
        }
    }

    fn wire(&self) -> Result<AuthConfigTarget, AuthError> {
        Ok(serde_json::from_value(json!({
            "deploymentId": self.deployment(),
            "instanceId": self.instance(),
            "clientId": self.client(),
            "claimId": self.claim(),
        }))?)
    }
}

/// The fields one build declares, with the graph their types live in.
struct Declared {
    graph: Option<Arc<PackageGraph>>,
    fields: BTreeMap<String, ConfigFieldDefinition>,
}

impl Declared {
    fn none() -> Self {
        Self {
            graph: None,
            fields: BTreeMap::new(),
        }
    }

    /// The fields `participant` declares in a package evidence document.
    fn compile(evidence: &str, participant: &str) -> Result<Self, AuthError> {
        let graph = compile_evidence(decode(evidence)?)
            .map_err(|error| AuthError::Invalid(error.to_string()))?;
        let fields = graph
            .packages()
            .values()
            .flat_map(|package| package.participants().values())
            .find(|definition| definition.identity().as_str() == participant)
            .ok_or(AuthError::Unavailable)?
            .config()
            .clone();
        Ok(Self {
            graph: Some(graph),
            fields,
        })
    }

    async fn of(
        conn: &mut PgConnection,
        tenant_id: &str,
        participant: &str,
        revision: i64,
    ) -> Result<Self, AuthError> {
        let evidence: String = sqlx::query_scalar(
            "SELECT projection_json \
             FROM trellis_platform.installed_participants \
             WHERE tenant_id = $1 \
               AND participant_id = $2 \
               AND revision = $3",
        )
        .bind(tenant_id)
        .bind(participant)
        .bind(revision)
        .fetch_one(&mut *conn)
        .await?;
        Self::compile(&evidence, participant)
    }

    /// The fields of the build a deployment currently has installed. A
    /// deployment no build has been applied to declares nothing yet.
    async fn installed(conn: &mut PgConnection, deployment: &str) -> Result<Self, AuthError> {
        let installed: Option<(String, String, Option<i64>)> = sqlx::query_as(
            "SELECT tenant_id, participant_id, binding_installed_revision \
             FROM trellis_platform.deployments \
             WHERE deployment_id = $1",
        )
        .bind(deployment)
        .fetch_optional(&mut *conn)
        .await?;
        match installed {
            Some((tenant_id, participant, Some(revision))) => {
                Self::of(&mut *conn, &tenant_id, &participant, revision).await
            }
            _ => Ok(Self::none()),
        }
    }

    /// The fields of the build a claim's service submitted, once it connected.
    async fn submitted(conn: &mut PgConnection, claim: &str) -> Result<Self, AuthError> {
        let pending: Option<(String, String)> = sqlx::query_as(
            "SELECT participant_id, evidence_json \
             FROM trellis_platform.service_updates \
             WHERE deployment_id = $1 \
               AND state = 'pending' \
             ORDER BY requested_at DESC, update_id DESC \
             LIMIT 1",
        )
        .bind(claim)
        .fetch_optional(&mut *conn)
        .await?;
        match pending {
            Some((participant, evidence)) => Self::compile(&evidence, &participant),
            None => Ok(Self::none()),
        }
    }

    /// The fields an administrator attached to an app's client, if any.
    async fn client(conn: &mut PgConnection, client: &str) -> Result<Self, AuthError> {
        let declared: Option<Option<Value>> = sqlx::query_scalar(
            "SELECT config_declaration_json \
             FROM trellis_platform.oauth_clients \
             WHERE client_id = $1",
        )
        .bind(client)
        .fetch_optional(&mut *conn)
        .await?;
        let Some(Some(declaration)) = declared else {
            return Ok(Self::none());
        };
        let Some(request) = declaration.get("requestId").and_then(Value::as_str) else {
            return Ok(Self::none());
        };
        let Some(evidence_value) = declaration.get("evidence") else {
            return Ok(Self::none());
        };
        let evidence: trellis_idl::PackageEvidence =
            serde_json::from_value(evidence_value.clone())?;
        let graph =
            compile_evidence(evidence).map_err(|error| AuthError::Invalid(error.to_string()))?;
        let fields = app_request(&graph, request)?.config().clone();
        Ok(Self {
            graph: Some(graph),
            fields,
        })
    }

    async fn of_target(conn: &mut PgConnection, target: &Target) -> Result<Self, AuthError> {
        match target {
            Target::Deployment { deployment, .. } | Target::Instance { deployment, .. } => {
                Self::installed(&mut *conn, deployment).await
            }
            Target::Client { client, .. } => Self::client(&mut *conn, client).await,
            Target::Claim { claim, .. } => Self::submitted(&mut *conn, claim).await,
        }
    }

    /// Why `value`, stored for the declared field `name`, doesn't fit its type.
    /// A secret's value never appears in the reason.
    fn problem(&self, name: &str, value: &Value) -> Result<Option<String>, AuthError> {
        let field = &self.fields[name];
        let graph = self.graph.as_deref().ok_or(AuthError::Unavailable)?;
        let schema = schema(graph, field)?;
        let validator = jsonschema::validator_for(&schema)
            .map_err(|error| AuthError::Invalid(error.to_string()))?;
        let problem = validator.iter_errors(value).next().map(|error| {
            if field.secret {
                format!("{name}: the stored secret doesn't fit the declared type")
            } else {
                format!("{name}: {error}")
            }
        });
        Ok(problem)
    }
}

fn schema(graph: &PackageGraph, field: &ConfigFieldDefinition) -> Result<Value, AuthError> {
    trellis_idl::expression_json_schema(graph, &field.ty)
        .map_err(|error| AuthError::Invalid(error.to_string()))
}

/// A declared field as `AuthConfigDeclaration` describes it.
pub(super) fn declaration(
    graph: &PackageGraph,
    name: &str,
    field: &ConfigFieldDefinition,
) -> Result<Map<String, Value>, AuthError> {
    let mut entry = json!({
        "name": name,
        "title": field.docs.title,
        "description": field.docs.description,
        // Described for forms, which show a model field's doc comment.
        "schema": trellis_idl::described_expression_json_schema(graph, &field.ty)
            .map_err(|error| AuthError::Invalid(error.to_string()))?,
        "required": field.default.is_none(),
        "secret": field.secret,
        "restart": field.restart,
    });
    // Absent and JSON null differ for `json` fields, so absent keys stay absent.
    if let Some(default) = &field.default {
        entry["default"] = default.clone();
    }
    let Value::Object(entry) = entry else {
        unreachable!("a JSON object literal");
    };
    Ok(entry)
}

/// One app request `graph` declares.
fn app_request<'a>(
    graph: &'a PackageGraph,
    request: &str,
) -> Result<&'a AppRequestDefinition, AuthError> {
    graph
        .packages()
        .values()
        .flat_map(|package| package.app_requests().values())
        .find(|definition| definition.identity().as_str() == request)
        .ok_or_else(|| AuthError::Invalid(format!("the package declares no app named {request}")))
}

/// One stored revision of a target: its settings and sealed secrets.
struct Stored {
    revision: u32,
    values: Map<String, Value>,
    sealed: Option<Vec<u8>>,
}

async fn stored(
    conn: &mut PgConnection,
    tenant_id: &str,
    key: &str,
    revision: Option<u32>,
) -> Result<Option<Stored>, AuthError> {
    let row: Option<(i64, Value, Option<Vec<u8>>)> = sqlx::query_as(
        "SELECT revision, values_json, sealed_secrets \
         FROM trellis_platform.config_revisions \
         WHERE tenant_id = $1 \
           AND target_key = $2 \
           AND ($3::bigint IS NULL OR revision = $3) \
         ORDER BY revision DESC \
         LIMIT 1",
    )
    .bind(tenant_id)
    .bind(key)
    .bind(revision.map(i64::from))
    .fetch_optional(&mut *conn)
    .await?;
    row.map(|(revision, values, sealed)| {
        let revision = u32::try_from(revision).map_err(|_| AuthError::Unavailable)?;
        let values: Map<String, Value> = serde_json::from_value(values)?;
        Ok(Stored {
            revision,
            values,
            sealed,
        })
    })
    .transpose()
}

async fn current(
    conn: &mut PgConnection,
    tenant_id: &str,
    key: &str,
) -> Result<Option<Stored>, AuthError> {
    stored(&mut *conn, tenant_id, key, None).await
}

/// One target's current settings with its secrets opened, as a service
/// bundle carries them. Only the current revision moves: deleting older
/// revisions is how a replaced secret stops existing.
#[derive(serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct BundledSettings {
    pub(super) values: Map<String, Value>,
    pub(super) secrets: Map<String, Value>,
}

/// The current settings of `deployment`, or of its `instance`'s overrides,
/// opened with this installation's storage key for a service bundle.
pub(super) async fn export_settings(
    conn: &mut PgConnection,
    storage: &OAuthStorage,
    deployment: &str,
    instance: Option<&str>,
) -> Result<Option<BundledSettings>, AuthError> {
    let tenant_id: String = sqlx::query_scalar(
        "SELECT tenant_id FROM trellis_platform.deployments WHERE deployment_id = $1",
    )
    .bind(deployment)
    .fetch_one(&mut *conn)
    .await?;
    let key = match instance {
        Some(instance) => format!("instance:{instance}"),
        None => format!("deployment:{deployment}"),
    };
    current(&mut *conn, &tenant_id, &key)
        .await?
        .map(|stored| {
            Ok(BundledSettings {
                secrets: open_secrets(storage, &key, stored.sealed.as_deref())?,
                values: stored.values,
            })
        })
        .transpose()
}

/// Store a bundle's settings as the first revision of an imported target,
/// sealing its secrets with this installation's storage key.
pub(super) async fn import_settings(
    tx: &mut PgTx<'_>,
    storage: &OAuthStorage,
    deployment: &str,
    instance: Option<&str>,
    settings: &BundledSettings,
    actor: &str,
    now: i64,
) -> Result<(), AuthError> {
    let tenant_id: String = sqlx::query_scalar(
        "SELECT tenant_id FROM trellis_platform.deployments WHERE deployment_id = $1",
    )
    .bind(deployment)
    .fetch_one(tx.conn())
    .await?;
    let target = match instance {
        Some(instance) => Target::Instance {
            tenant_id,
            deployment: deployment.to_owned(),
            instance: instance.to_owned(),
        },
        None => Target::Deployment {
            tenant_id,
            deployment: deployment.to_owned(),
        },
    };
    write_revision(
        tx,
        storage,
        &target,
        1,
        &settings.values,
        &settings.secrets,
        &settings.values.keys().cloned().collect(),
        &settings.secrets.keys().cloned().collect(),
        actor,
        now,
    )
    .await
}

/// Secrets are bound to their target, never to one revision, so a rollback
/// can carry an earlier revision's sealed values forward unchanged.
fn open_secrets(
    storage: &OAuthStorage,
    key: &str,
    sealed: Option<&[u8]>,
) -> Result<Map<String, Value>, AuthError> {
    sealed
        .map(|sealed| {
            let plain = storage
                .authority
                .unseal_bytes("configSecrets", key, sealed)?;
            Ok(serde_json::from_slice(&plain)?)
        })
        .transpose()
        .map(Option::unwrap_or_default)
}

fn seal_secrets(
    storage: &OAuthStorage,
    key: &str,
    secrets: &Map<String, Value>,
) -> Result<Option<Vec<u8>>, AuthError> {
    if secrets.is_empty() {
        return Ok(None);
    }
    let plain = serde_json::to_vec(secrets)?;
    storage
        .authority
        .seal_bytes("configSecrets", key, &plain)
        .map(Some)
}

/// What one target's stored revisions give a build.
struct Layer {
    source: &'static str,
    /// The revision read, absent when nothing is stored.
    revision: Option<u32>,
    /// For each declared field, the value this build uses from here, and why
    /// the newest value stored here doesn't fit it.
    fields: BTreeMap<String, (Option<Value>, Option<String>)>,
    /// For each declared field with a value here, the revision it was read from.
    sources: BTreeMap<String, u32>,
    /// The revision's settings and secrets, for what the build doesn't declare.
    values: Map<String, Value>,
    secrets: Map<String, Value>,
}

/// Read `key` as of revision `upto` (the current one when absent) for the
/// build that declares `declared`. A stored value that doesn't fit the build,
/// by type or by being a secret where the build wants a setting or the other
/// way round, is skipped for the value the field had before it, so a value
/// set for a later build never disturbs the one running. A field stored
/// nowhere before that has no value here.
async fn layer(
    conn: &mut PgConnection,
    storage: &OAuthStorage,
    declared: &Declared,
    tenant_id: &str,
    key: &str,
    upto: Option<u32>,
    source: &'static str,
) -> Result<Layer, AuthError> {
    let rows: Vec<(i64, Value, Option<Vec<u8>>)> = sqlx::query_as(
        "SELECT revision, values_json, sealed_secrets \
         FROM trellis_platform.config_revisions \
         WHERE tenant_id = $1 \
           AND target_key = $2 \
           AND ($3::bigint IS NULL OR revision <= $3) \
         ORDER BY revision DESC",
    )
    .bind(tenant_id)
    .bind(key)
    .bind(upto.map(i64::from))
    .fetch_all(&mut *conn)
    .await?;
    let mut result = Layer {
        source,
        revision: None,
        fields: BTreeMap::new(),
        sources: BTreeMap::new(),
        values: Map::new(),
        secrets: Map::new(),
    };
    let mut problems = BTreeMap::new();
    let mut open: Vec<&String> = declared.fields.keys().collect();
    for (revision, values_json, sealed) in rows {
        if open.is_empty() && result.revision.is_some() {
            break;
        }
        let revision = u32::try_from(revision).map_err(|_| AuthError::Unavailable)?;
        let values: Map<String, Value> = serde_json::from_value(values_json)?;
        let secrets = open_secrets(storage, key, sealed.as_deref())?;
        let newest = result.revision.is_none();
        let mut unresolved = Vec::new();
        for name in open {
            let field = &declared.fields[name];
            let (wanted, other) = if field.secret {
                (&secrets, &values)
            } else {
                (&values, &secrets)
            };
            let problem = match wanted.get(name.as_str()) {
                Some(value) => match declared.problem(name, value)? {
                    None => {
                        let problem = problems.remove(name);
                        result
                            .fields
                            .insert(name.clone(), (Some(value.clone()), problem));
                        result.sources.insert(name.clone(), revision);
                        continue;
                    }
                    Some(problem) => problem,
                },
                None if other.contains_key(name.as_str()) => {
                    if field.secret {
                        format!(
                            "{name} is stored as a plain setting, but this build declares it \
                            secret; set it as a secret"
                        )
                    } else {
                        format!(
                            "{name} is stored as a secret, but this build declares a plain \
                            setting; set it as a value"
                        )
                    }
                }
                None => {
                    let problem = problems.remove(name);
                    result.fields.insert(name.clone(), (None, problem));
                    continue;
                }
            };
            if newest {
                problems.insert(name.clone(), problem);
            }
            unresolved.push(name);
        }
        open = unresolved;
        if newest {
            result.revision = Some(revision);
            result.values = values;
            result.secrets = secrets;
        }
    }
    for name in open {
        let problem = problems.remove(name);
        result.fields.insert(name.clone(), (None, problem));
    }
    Ok(result)
}

/// A field's value after instance overrides, deployment values, and defaults.
struct Effective {
    value: Option<Value>,
    source: &'static str,
    invalid: Option<String>,
}

/// Layers are most specific first.
fn effective(declared: &Declared, layers: &[Layer]) -> BTreeMap<String, Effective> {
    declared
        .fields
        .iter()
        .map(|(name, field)| {
            let mut found = None;
            let mut invalid = None;
            for layer in layers {
                let (value, problem) = &layer.fields[name];
                invalid = invalid.or_else(|| problem.clone());
                if let Some(value) = value {
                    found = Some((value.clone(), layer.source));
                    break;
                }
            }
            let (value, source) = match (found, &field.default) {
                (Some((value, source)), _) => (Some(value), source),
                (None, Some(default)) => (Some(default.clone()), "default"),
                (None, None) => (None, "unset"),
            };
            (
                name.clone(),
                Effective {
                    value,
                    source,
                    invalid,
                },
            )
        })
        .collect()
}

/// The target's own layer and, for an instance, its deployment's beneath it,
/// each as of `upto` (current when absent). A layer an instance had nothing
/// stored in when it connected is left out.
async fn layers(
    conn: &mut PgConnection,
    storage: &OAuthStorage,
    declared: &Declared,
    target: &Target,
    upto: Option<(Option<u32>, Option<u32>)>,
) -> Result<Vec<Layer>, AuthError> {
    let base = match target {
        Target::Client { .. } => "client",
        _ => "deployment",
    };
    let mut layers = Vec::new();
    match upto {
        None => {
            if target.instance().is_some() {
                layers.push(
                    layer(
                        &mut *conn,
                        storage,
                        declared,
                        target.tenant_id(),
                        &target.key(),
                        None,
                        "instance",
                    )
                    .await?,
                );
            }
            layers.push(
                layer(
                    &mut *conn,
                    storage,
                    declared,
                    target.tenant_id(),
                    &target.base_key(),
                    None,
                    base,
                )
                .await?,
            );
        }
        Some((instance, deployment)) => {
            if let (Some(revision), Some(_)) = (instance, target.instance()) {
                layers.push(
                    layer(
                        &mut *conn,
                        storage,
                        declared,
                        target.tenant_id(),
                        &target.key(),
                        Some(revision),
                        "instance",
                    )
                    .await?,
                );
            }
            if let Some(revision) = deployment {
                layers.push(
                    layer(
                        &mut *conn,
                        storage,
                        declared,
                        target.tenant_id(),
                        &target.base_key(),
                        Some(revision),
                        base,
                    )
                    .await?,
                );
            }
        }
    }
    Ok(layers)
}

/// The administrator's view of a target: fields with settings shown and
/// secrets reduced to whether they are set, stored values the build doesn't
/// use, plus each instance's connect state.
async fn response(
    conn: &mut PgConnection,
    storage: &OAuthStorage,
    target: &Target,
) -> Result<AuthConfigResponse, AuthError> {
    let declared = Declared::of_target(&mut *conn, target).await?;
    let layers = layers(&mut *conn, storage, &declared, target, None).await?;
    let resolved = effective(&declared, &layers);
    let mut fields = Vec::new();
    let mut missing = Vec::new();
    if let Some(graph) = declared.graph.as_deref() {
        for (name, field) in &declared.fields {
            let value = &resolved[name];
            if value.value.is_none() {
                missing.push(name.clone());
            }
            let mut entry = declaration(graph, name, field)?;
            entry.insert(
                "isSet".into(),
                json!(matches!(value.source, "instance" | "deployment" | "client")),
            );
            entry.insert("source".into(), json!(value.source));
            // A plain value saved here before the build declared the field
            // secret: never shown, only reported, so it can be set as one.
            entry.insert(
                "storedAsPlain".into(),
                json!(field.secret && layers[0].values.contains_key(name.as_str())),
            );
            if let (false, Some(current)) = (field.secret, &value.value) {
                entry.insert("value".into(), current.clone());
            }
            if let Some(invalid) = &value.invalid {
                entry.insert("invalid".into(), json!(invalid));
            }
            fields.push(Value::Object(entry));
        }
    }
    let mut unused = Vec::new();
    let mut seen = BTreeSet::new();
    for layer in &layers {
        for (name, value) in &layer.values {
            if !declared.fields.contains_key(name) && seen.insert(name.clone()) {
                unused.push(json!({
                    "name": name,
                    "secret": false,
                    "value": value,
                    "source": layer.source,
                }));
            }
        }
        for name in layer.secrets.keys() {
            if !declared.fields.contains_key(name) && seen.insert(name.clone()) {
                unused.push(json!({ "name": name, "secret": true, "source": layer.source }));
            }
        }
    }
    type InstanceRow = (
        String,
        String,
        Option<Value>,
        Option<Value>,
        String,
        i64,
        Option<i64>,
    );
    let rows: Vec<InstanceRow> = if let Some(deployment) = target.deployment() {
        sqlx::query_as(
            "SELECT i.instance_id, i.title, i.config_connection_json, i.config_report_json, \
                    d.participant_id, i.installed_revision, \
                    (SELECT MAX(r.revision) \
                     FROM trellis_platform.config_revisions r \
                     WHERE r.tenant_id = i.tenant_id \
                       AND r.target_key = 'instance:' || i.instance_id) \
             FROM trellis_platform.instances i \
             JOIN trellis_platform.deployments d ON d.deployment_id = i.deployment_id \
             WHERE i.deployment_id = $1 \
               AND i.state = 'active' \
               AND ($2::text IS NULL OR i.instance_id = $2) \
             ORDER BY i.instance_id",
        )
        .bind(deployment)
        .bind(target.instance())
        .fetch_all(&mut *conn)
        .await?
    } else {
        Vec::new()
    };
    let deployment_current = match target.deployment() {
        Some(deployment) => current(
            &mut *conn,
            target.tenant_id(),
            &format!("deployment:{deployment}"),
        )
        .await?
        .map(|stored| stored.revision),
        None => None,
    };
    let mut builds: BTreeMap<i64, Declared> = BTreeMap::new();
    let mut instances = Vec::new();
    for (instance, title, connection_json, report_json, participant, build, instance_current_raw) in
        rows
    {
        let instance_current = instance_current_raw
            .map(|r| u32::try_from(r).map_err(|_| AuthError::Unavailable))
            .transpose()?;
        let revision = connection_json
            .as_ref()
            .and_then(|c| c.get("deploymentRevision"))
            .and_then(Value::as_u64)
            .and_then(|v| u32::try_from(v).ok());
        let instance_revision = connection_json
            .as_ref()
            .and_then(|c| c.get("instanceRevision"))
            .and_then(Value::as_u64)
            .and_then(|v| u32::try_from(v).ok());
        let connected = connection_json
            .as_ref()
            .and_then(|c| c.get("connectedAt"))
            .and_then(Value::as_i64);
        let conn_installed_revision = connection_json
            .as_ref()
            .and_then(|c| c.get("installedRevision"))
            .and_then(Value::as_i64);
        // Only a report from the build installed now applies: once another
        // build is installed, the earlier build's report says nothing about it.
        let matching_report = report_json
            .as_ref()
            .filter(|_| conn_installed_revision == Some(build));
        let reported = matching_report
            .and_then(|r| r.get("deploymentRevision"))
            .and_then(Value::as_u64)
            .and_then(|v| u32::try_from(v).ok());
        let reported_instance = matching_report
            .and_then(|r| r.get("instanceRevision"))
            .and_then(Value::as_u64)
            .and_then(|v| u32::try_from(v).ok());
        let state = matching_report
            .and_then(|r| r.get("state"))
            .and_then(Value::as_str)
            .map(str::to_owned);
        let reported_fields: Vec<String> = matching_report
            .and_then(|r| r.get("fields"))
            .and_then(|v| serde_json::from_value(v.clone()).ok())
            .unwrap_or_default();
        let reason = matching_report
            .and_then(|r| r.get("reason"))
            .and_then(Value::as_str)
            .map(str::to_owned);
        let reported_at = matching_report
            .and_then(|r| r.get("reportedAt"))
            .and_then(Value::as_i64);
        let applied_instance = matching_report
            .and_then(|r| r.get("appliedInstanceRevision"))
            .and_then(Value::as_u64)
            .and_then(|v| u32::try_from(v).ok());

        let declared = match builds.entry(build) {
            std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
            std::collections::btree_map::Entry::Vacant(entry) => entry
                .insert(Declared::of(&mut *conn, target.tenant_id(), &participant, build).await?),
        };
        let declared = &*declared;
        let own = Target::Instance {
            tenant_id: target.tenant_id().to_owned(),
            deployment: target.deployment().unwrap_or_default().to_owned(),
            instance: instance.clone(),
        };
        let settings = if declared.fields.is_empty() {
            None
        } else if state.is_some()
            && reported == deployment_current
            && reported_instance == instance_current
        {
            // Where each refused value came from in the revisions refused,
            // so the advice names the layer whose rollback undoes it.
            let (sources, override_revision) = if state.as_deref() == Some("rejected") {
                let refused = effective(
                    declared,
                    &self::layers(
                        &mut *conn,
                        storage,
                        declared,
                        &own,
                        Some((reported_instance, reported)),
                    )
                    .await?,
                );
                let sources = reported_fields
                    .iter()
                    .filter_map(|name| refused.get(name).map(|value| (name.clone(), value.source)))
                    .collect::<BTreeMap<_, _>>();
                let beneath = sources
                    .iter()
                    .filter(|(_, source)| **source != "instance")
                    .map(|(name, _)| name)
                    .collect::<Vec<_>>();
                let override_revision = match applied_instance {
                    Some(applied) if !beneath.is_empty() && Some(applied) != reported_instance => {
                        let kept = layer(
                            &mut *conn,
                            storage,
                            declared,
                            own.tenant_id(),
                            &own.key(),
                            Some(applied),
                            "instance",
                        )
                        .await?;
                        beneath
                            .iter()
                            .all(|name| {
                                kept.fields
                                    .get(name.as_str())
                                    .is_some_and(|(value, _)| value.is_some())
                            })
                            .then_some(applied)
                    }
                    _ => None,
                };
                (
                    Some(
                        sources
                            .into_iter()
                            .map(|(name, source)| (name, json!(source)))
                            .collect::<Map<String, Value>>(),
                    ),
                    override_revision,
                )
            } else {
                (None, None)
            };
            Some(json!({
                "revision": reported,
                "instanceRevision": reported_instance,
                "state": state,
                "fields": reported_fields,
                "sources": sources,
                "overrideRevision": override_revision,
                "reason": reason,
                "at": reported_at.map(timestamp).transpose()?,
            }))
        } else {
            let inst_at = saved_at(
                &mut *conn,
                target.tenant_id(),
                &format!("instance:{instance}"),
                instance_current,
            )
            .await?;
            let dep_at = saved_at(
                &mut *conn,
                target.tenant_id(),
                &format!("deployment:{}", target.deployment().unwrap_or_default()),
                deployment_current,
            )
            .await?;
            let at = inst_at.into_iter().chain(dep_at).max();
            Some(json!({
                "revision": deployment_current,
                "instanceRevision": instance_current,
                "state": "pending",
                "fields": [],
                "at": at.map(timestamp).transpose()?,
            }))
        };
        // Only what the instance's own build reads after a restart counts:
        // values for fields it doesn't declare, or that don't fit it, leave
        // it as it is.
        let restart_pending = match connected {
            None => false,
            Some(_) => {
                let now_vals = effective(
                    declared,
                    &self::layers(&mut *conn, storage, declared, &own, None).await?,
                );
                let then_vals = effective(
                    declared,
                    &self::layers(
                        &mut *conn,
                        storage,
                        declared,
                        &own,
                        Some((instance_revision, revision)),
                    )
                    .await?,
                );
                declared.fields.iter().any(|(name, field)| {
                    field.restart && now_vals[name].value != then_vals[name].value
                })
            }
        };
        instances.push(json!({
            "instanceId": instance,
            "title": title,
            "connectedRevision": revision,
            "connectedInstanceRevision": instance_revision,
            "connectedAt": connected.map(timestamp).transpose()?,
            "restartPending": restart_pending,
            "settings": settings,
        }));
    }
    let deployment_revision = match target {
        Target::Instance { .. } => layers.get(1).and_then(|layer| layer.revision),
        _ => None,
    };
    Ok(serde_json::from_value(json!({
        "target": target.wire()?,
        "revision": layers[0].revision,
        "deploymentRevision": deployment_revision,
        "declared": declared.graph.is_some(),
        "fields": fields,
        "missing": missing,
        "unused": unused,
        "instances": instances,
    }))?)
}

async fn saved_at(
    conn: &mut PgConnection,
    tenant_id: &str,
    key: &str,
    revision: Option<u32>,
) -> Result<Option<i64>, AuthError> {
    let Some(revision) = revision else {
        return Ok(None);
    };
    Ok(sqlx::query_scalar(
        "SELECT created_at \
         FROM trellis_platform.config_revisions \
         WHERE tenant_id = $1 \
           AND target_key = $2 \
           AND revision = $3",
    )
    .bind(tenant_id)
    .bind(key)
    .bind(i64::from(revision))
    .fetch_optional(&mut *conn)
    .await?)
}

/// Record a new complete revision and tell the target's instances.
#[expect(
    clippy::too_many_arguments,
    reason = "internal revision writer taking transaction, storage, target, and change sets"
)]
async fn write_revision(
    tx: &mut PgTx<'_>,
    storage: &OAuthStorage,
    target: &Target,
    revision: u32,
    values: &Map<String, Value>,
    secrets: &Map<String, Value>,
    changed: &BTreeSet<String>,
    changed_secrets: &BTreeSet<String>,
    actor: &str,
    now: i64,
) -> Result<(), AuthError> {
    let key = target.key();
    let values_json = Value::Object(values.clone());
    let changed_json = serde_json::to_value(changed)?;
    let changed_secrets_json = serde_json::to_value(changed_secrets)?;
    let sealed = seal_secrets(storage, &key, secrets)?;
    sqlx::query(
        "INSERT INTO trellis_platform.config_revisions ( \
             tenant_id, target_key, revision, deployment_id, instance_id, client_id, claim_id, \
             values_json, sealed_secrets, changed_json, changed_secrets_json, \
             created_by, created_at \
         ) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)",
    )
    .bind(target.tenant_id())
    .bind(&key)
    .bind(i64::from(revision))
    .bind(target.deployment())
    .bind(target.instance())
    .bind(target.client())
    .bind(target.claim())
    .bind(&values_json)
    .bind(&sealed)
    .bind(&changed_json)
    .bind(&changed_secrets_json)
    .bind(actor)
    .bind(now)
    .execute(tx.conn())
    .await?;
    // Each change of a secret is a new generation, replacing the target's
    // newest one, whose value the revision before this one holds.
    for field in changed_secrets {
        let predecessor: Option<i64> = sqlx::query_scalar(
            "SELECT generation \
             FROM trellis_platform.config_secret_generations \
             WHERE tenant_id = $1 \
               AND target_key = $2 \
               AND field = $3 \
             ORDER BY revision DESC \
             LIMIT 1",
        )
        .bind(target.tenant_id())
        .bind(&key)
        .bind(field)
        .fetch_optional(tx.conn())
        .await?;
        let predecessor_revision = predecessor.map(|_| i64::from(revision - 1));
        sqlx::query(
            "INSERT INTO trellis_platform.config_secret_generations ( \
                 tenant_id, target_key, field, revision, deployment_id, instance_id, claim_id, \
                 predecessor, predecessor_revision, changed_at \
             ) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)",
        )
        .bind(target.tenant_id())
        .bind(&key)
        .bind(field)
        .bind(i64::from(revision))
        .bind(target.deployment())
        .bind(target.instance())
        .bind(target.claim())
        .bind(predecessor)
        .bind(predecessor_revision)
        .bind(now)
        .execute(tx.conn())
        .await?;
    }
    tx.mark_config_changed();
    if target.deployment().is_some() {
        tx.mark_webhooks_changed();
    }
    // Nothing runs as a claim yet: its service reads the settings when it
    // connects as the deployment's instance.
    if target.claim().is_some() {
        return Ok(());
    }
    announce(tx, target, Some(revision), now).await
}

/// Durably queue `Config.Changed` for a target; it commits with the change.
/// `revision` is the target's current one, absent when nothing is stored.
async fn announce(
    tx: &mut PgTx<'_>,
    target: &Target,
    revision: Option<u32>,
    now: i64,
) -> Result<(), AuthError> {
    let event: AuthConfigChanged = serde_json::from_value(json!({
        "eventId": trellis_protocol::model::IdKind::Event.generate(),
        "occurredAt": timestamp(now)?,
        "deploymentId": target.deployment(),
        "instanceId": target.instance(),
        "clientId": target.client(),
        "revision": revision,
    }))?;
    enqueue_effect(
        tx,
        target.tenant_id(),
        "event",
        &json!({
            "subject": <events::ConfigChanged as EventDescriptor>::SUBJECT,
            "descriptor": <events::ConfigChanged as EventDescriptor>::descriptor_identity()
                .map_err(|_| AuthError::Unavailable)?,
            "event": event,
        }),
        None,
        now,
    )
    .await?;
    Ok(())
}

fn changed_keys(before: &Map<String, Value>, after: &Map<String, Value>) -> BTreeSet<String> {
    before
        .keys()
        .chain(after.keys())
        .filter(|name| before.get(*name) != after.get(*name))
        .cloned()
        .collect()
}

/// Store values for any field name, declared or not. Whether a value fits is
/// each build's own question, answered when it reads them, so a value meant
/// for a later build can be set while an earlier one runs.
async fn set_values(
    storage: &OAuthStorage,
    identity: &Mutation,
    input: &AuthConfigSetRequest,
) -> Result<AuthConfigResponse, AuthError> {
    let values = input.values.clone().unwrap_or_default();
    let secrets = input.secrets.clone().unwrap_or_default();
    let unset = input.unset.clone().unwrap_or_default();
    // Secrets never reach the audit record or the replay digest's preimage.
    let audit = json!({
        "requestDigest": identity.request_digest,
        "target": input.target,
        "values": values,
        "secrets": secrets.keys().collect::<Vec<_>>(),
        "unset": unset,
        "expectedRevision": input.expected_revision,
    });
    let safe = Mutation {
        request_digest: digest(&audit)?,
        ..identity.clone()
    };
    let now = crate::clock::unix_now();
    storage
        .authority
        .mutate("rpc.config.set", &safe, &audit, now, |tx| {
            let values = values.clone();
            let secrets = secrets.clone();
            let unset = unset.clone();
            let actor = safe.actor.clone();
            Box::pin(async move {
                let target = Target::resolve(tx.conn(), &input.target).await?;
                let declared = Declared::of_target(tx.conn(), &target).await?;
                for name in values.keys().chain(secrets.keys()) {
                    // The IDL's rule for field names, so a build can declare it.
                    let mut characters = name.chars();
                    if !characters.next().is_some_and(|c| c.is_ascii_lowercase())
                        || !characters.all(|c| c.is_ascii_alphanumeric())
                    {
                        return Err(AuthError::Invalid(format!(
                            "{name} isn't a setting name; names are lowerCamelCase, such as databaseUrl"
                        )));
                    }
                    if values.contains_key(name) && secrets.contains_key(name) {
                        return Err(AuthError::Invalid(format!(
                            "{name} is given both as a setting and as a secret"
                        )));
                    }
                    // A value typed for a known secret would be stored where
                    // every administrator reads it.
                    if values.contains_key(name)
                        && declared.fields.get(name).is_some_and(|field| field.secret)
                    {
                        return Err(AuthError::Invalid(format!(
                            "{name} is a secret; set it as a secret"
                        )));
                    }
                }
                // Every user of an app reads its settings, so nothing is secret.
                if target.client().is_some() && !secrets.is_empty() {
                    return Err(AuthError::Invalid(
                        "an app's settings are public, so it has no secrets".into(),
                    ));
                }
                if values.is_empty() && secrets.is_empty() && unset.is_empty() {
                    return Err(AuthError::Invalid("there is nothing to change".into()));
                }
                let key = target.key();
                let previous = current(tx.conn(), target.tenant_id(), &key).await?;
                let before_values = previous
                    .as_ref()
                    .map(|stored| stored.values.clone())
                    .unwrap_or_default();
                let before_secrets = open_secrets(
                    storage,
                    &key,
                    previous
                        .as_ref()
                        .and_then(|stored| stored.sealed.as_deref()),
                )?;
                let mut touches_settings = !values.is_empty();
                let mut touches_secrets = !secrets.is_empty();
                for name in &unset {
                    let secret = match declared.fields.get(name.as_str()) {
                        Some(field) => field.secret,
                        None => before_secrets.contains_key(name.as_str()),
                    };
                    if secret {
                        touches_secrets = true;
                    } else {
                        touches_settings = true;
                    }
                }
                // A field is stored either as a setting or as a secret.
                let mut after_values = before_values.clone();
                let mut after_secrets = before_secrets.clone();
                for (name, value) in &values {
                    after_secrets.remove(name);
                    after_values.insert(name.clone(), value.clone());
                }
                for (name, value) in &secrets {
                    after_values.remove(name);
                    after_secrets.insert(name.clone(), value.clone());
                }
                for name in &unset {
                    after_values.remove(name.as_str());
                    after_secrets.remove(name.as_str());
                }
                let changed = changed_keys(&before_values, &after_values);
                let changed_secrets = changed_keys(&before_secrets, &after_secrets);
                // A plain value under a name the build declares secret goes when
                // the secret is set, which is the secret's business alone.
                let changes_settings = changed
                    .iter()
                    .any(|name| !declared.fields.get(name).is_some_and(|field| field.secret));
                if touches_settings || changes_settings {
                    require(
                        tx.conn(),
                        &actor,
                        Administration::ManageConfig,
                        "changing settings",
                    )
                    .await?;
                }
                if touches_secrets || !changed_secrets.is_empty() {
                    require(
                        tx.conn(),
                        &actor,
                        Administration::ManageConfigSecrets,
                        "setting secrets",
                    )
                    .await?;
                }
                match (
                    previous.as_ref().map(|stored| stored.revision),
                    input.expected_revision.as_ref().map(|revision| revision.0),
                ) {
                    (current, expected) if current == expected => {}
                    (Some(current), None) => {
                        return Err(AuthError::Conflict(format!(
                            "settings of {} were saved as revision {current} since you read \
                            them; reload and try again",
                            target.name()
                        )))
                    }
                    (_, Some(expected)) => {
                        return Err(changed_since(
                            &format!("settings of {}", target.name()),
                            expected,
                        ))
                    }
                    (None, None) => unreachable!("equal revisions matched above"),
                }
                if !changed.is_empty() || !changed_secrets.is_empty() {
                    let revision = previous.as_ref().map_or(1, |stored| stored.revision + 1);
                    write_revision(
                        tx,
                        storage,
                        &target,
                        revision,
                        &after_values,
                        &after_secrets,
                        &changed,
                        &changed_secrets,
                        &actor,
                        now,
                    )
                    .await?;
                }
                response(tx.conn(), storage, &target).await
            })
        })
        .await
}

async fn roll_back(
    storage: &OAuthStorage,
    identity: &Mutation,
    input: &AuthConfigRollbackRequest,
) -> Result<AuthConfigResponse, AuthError> {
    let now = crate::clock::unix_now();
    storage
        .authority
        .mutate("rpc.config.rollback", identity, input, now, |tx| {
            Box::pin(async move {
                let target = Target::resolve(tx.conn(), &input.target).await?;
                let key = target.key();
                let previous = current(tx.conn(), target.tenant_id(), &key)
                    .await?
                    .ok_or_else(|| {
                        AuthError::NotFound(format!("{} has no saved settings", target.name()))
                    })?;
                if previous.revision != input.expected_revision.0 {
                    return Err(changed_since(
                        &format!("settings of {}", target.name()),
                        input.expected_revision.0,
                    ));
                }
                let earlier = stored(tx.conn(), target.tenant_id(), &key, Some(input.revision.0))
                    .await?
                    .ok_or_else(|| {
                        AuthError::NotFound(format!(
                            "settings of {} have no revision {}",
                            target.name(),
                            input.revision.0
                        ))
                    })?;
                let before_secrets = open_secrets(storage, &key, previous.sealed.as_deref())?;
                let after_secrets = open_secrets(storage, &key, earlier.sealed.as_deref())?;
                let changed = changed_keys(&previous.values, &earlier.values);
                let changed_secrets = changed_keys(&before_secrets, &after_secrets);
                if !changed.is_empty() {
                    require(
                        tx.conn(),
                        &identity.actor,
                        Administration::ManageConfig,
                        "rolling back settings",
                    )
                    .await?;
                }
                if !changed_secrets.is_empty() {
                    require(
                        tx.conn(),
                        &identity.actor,
                        Administration::ManageConfigSecrets,
                        "rolling back secrets",
                    )
                    .await?;
                }
                if changed.is_empty() && changed_secrets.is_empty() {
                    return Err(AuthError::Invalid(format!(
                        "revision {} has the same values as the current one",
                        earlier.revision
                    )));
                }
                write_revision(
                    tx,
                    storage,
                    &target,
                    previous.revision + 1,
                    &earlier.values,
                    &after_secrets,
                    &changed,
                    &changed_secrets,
                    &identity.actor,
                    now,
                )
                .await?;
                response(tx.conn(), storage, &target).await
            })
        })
        .await
}

async fn revisions(
    conn: &mut PgConnection,
    target: &Target,
    input: &AuthConfigRevisionsListRequest,
) -> Result<AuthConfigRevisionsListResponse, AuthError> {
    let limit = input
        .page
        .as_ref()
        .and_then(|page| page.limit)
        .unwrap_or(50);
    if !(1..=200).contains(&limit) {
        return Err(AuthError::Invalid("invalid page limit".into()));
    }
    let limit = limit as usize;
    let before = input
        .page
        .as_ref()
        .and_then(|page| page.cursor.as_deref())
        .map(|cursor| {
            cursor
                .parse::<u32>()
                .map_err(|_| AuthError::Invalid("invalid cursor".into()))
        })
        .transpose()?;
    let key = target.key();
    let latest = current(&mut *conn, target.tenant_id(), &key)
        .await?
        .map(|stored| stored.revision);
    // A plain value saved before the build declared its field secret is
    // never shown again once it is.
    let declared = Declared::of_target(&mut *conn, target).await?;
    let mut rows: Vec<(i64, Value, Value, Value, String, i64)> = sqlx::query_as(
        "SELECT revision, values_json, changed_json, changed_secrets_json, created_by, created_at \
         FROM trellis_platform.config_revisions \
         WHERE tenant_id = $1 \
           AND target_key = $2 \
           AND ($3::bigint IS NULL OR revision < $3) \
         ORDER BY revision DESC \
         LIMIT $4",
    )
    .bind(target.tenant_id())
    .bind(&key)
    .bind(before.map(i64::from))
    .bind(i64::try_from(limit + 1).map_err(|_| AuthError::Unavailable)?)
    .fetch_all(&mut *conn)
    .await?;
    let next_cursor = (rows.len() > limit).then(|| rows[limit - 1].0.to_string());
    rows.truncate(limit);
    let items = rows
        .into_iter()
        .map(|(revision, values, changed, secrets, by, at)| {
            let revision = u32::try_from(revision).map_err(|_| AuthError::Unavailable)?;
            let mut values: Map<String, Value> = serde_json::from_value(values)?;
            let hidden = declared
                .fields
                .iter()
                .filter(|(name, field)| field.secret && values.remove(name.as_str()).is_some())
                .map(|(name, _)| name.clone())
                .collect::<Vec<_>>();
            Ok(serde_json::from_value(json!({
                "revision": revision,
                "createdAt": timestamp(at)?,
                "createdBy": by,
                "values": values,
                "hiddenValues": hidden,
                "changed": changed,
                "changedSecrets": secrets,
                "current": Some(revision) == latest,
            }))?)
        })
        .collect::<Result<Vec<_>, AuthError>>()?;
    Ok(CursorPage {
        items,
        page: CursorPageInfo { next_cursor },
    })
}

/// Approving a claim makes its settings the new deployment's, every revision
/// included. Secrets are sealed to their target, so each revision's secrets
/// are sealed again for the deployment.
pub(super) async fn adopt_claim(
    tx: &mut PgTx<'_>,
    storage: &OAuthStorage,
    claim: &str,
    deployment: &str,
) -> Result<(), AuthError> {
    let from = format!("claim:{claim}");
    let to = format!("deployment:{deployment}");
    let rows: Vec<(String, i64, Option<Vec<u8>>)> = sqlx::query_as(
        "SELECT tenant_id, revision, sealed_secrets \
         FROM trellis_platform.config_revisions \
         WHERE target_key = $1",
    )
    .bind(&from)
    .fetch_all(tx.conn())
    .await?;
    for (tenant_id, revision, sealed) in rows {
        let secrets = open_secrets(storage, &from, sealed.as_deref())?;
        let resealed = seal_secrets(storage, &to, &secrets)?;
        sqlx::query(
            "UPDATE trellis_platform.config_revisions \
             SET target_key = $3, \
                 deployment_id = $4, \
                 claim_id = NULL, \
                 sealed_secrets = $5 \
             WHERE tenant_id = $1 \
               AND target_key = $2 \
               AND revision = $6",
        )
        .bind(&tenant_id)
        .bind(&from)
        .bind(&to)
        .bind(deployment)
        .bind(&resealed)
        .bind(revision)
        .execute(tx.conn())
        .await?;
    }
    sqlx::query(
        "UPDATE trellis_platform.config_secret_generations \
         SET target_key = $2, \
             deployment_id = $3, \
             claim_id = NULL \
         WHERE target_key = $1",
    )
    .bind(&from)
    .bind(&to)
    .bind(deployment)
    .execute(tx.conn())
    .await?;
    tx.mark_config_changed();
    tx.mark_webhooks_changed();
    Ok(())
}

/// Required fields the build an instance runs has no usable value for, and the
/// Console page where they are set.
pub(super) async fn missing_settings(
    conn: &mut PgConnection,
    storage: &OAuthStorage,
    instance: &str,
) -> Result<(Vec<String>, Option<String>), AuthError> {
    let row: Option<(String, String, String, String, i64)> = sqlx::query_as(
        "SELECT i.tenant_id, i.deployment_id, d.participant_id, d.participant_kind, \
                i.installed_revision \
         FROM trellis_platform.instances i \
         JOIN trellis_platform.deployments d ON d.deployment_id = i.deployment_id \
         WHERE i.instance_id = $1",
    )
    .bind(instance)
    .fetch_optional(&mut *conn)
    .await?;
    let Some((tenant_id, deployment, participant, kind, revision)) = row else {
        return Ok((Vec::new(), None));
    };
    let declared = Declared::of(&mut *conn, &tenant_id, &participant, revision).await?;
    let target = Target::Instance {
        tenant_id,
        deployment: deployment.clone(),
        instance: instance.to_owned(),
    };
    let layers = layers(&mut *conn, storage, &declared, &target, None).await?;
    let missing: Vec<String> = effective(&declared, &layers)
        .into_iter()
        .filter(|(_, value)| value.value.is_none())
        .map(|(name, _)| name)
        .collect();
    let section = if kind == "device" {
        "devices"
    } else {
        "services"
    };
    let url = storage
        .authority
        .settings
        .console_origin
        .as_ref()
        .map(|origin| format!("{origin}/console/admin/{section}/{deployment}#settings"));
    Ok((missing, url))
}

/// A service or device reads its own effective configuration, secrets
/// included, as the build it runs declares it. At connect, the revisions it
/// loaded are recorded so restart-only settings show which instances still
/// run older values, and the previous run's report is dropped.
async fn own_config(
    storage: &OAuthStorage,
    principal: &str,
    at_connect: bool,
) -> Result<AuthOwnConfigResponse, AuthError> {
    let now = crate::clock::unix_now();
    storage
        .authority
        .transaction("config_own_get", |tx| {
            let principal = principal.to_owned();
            Box::pin(async move {
                type Instance = (String, String, String, String, String, i64);
                let row: Option<Instance> = sqlx::query_as(
                    "SELECT i.tenant_id, i.instance_id, i.deployment_id, d.participant_id, \
                            d.participant_kind, i.installed_revision \
                     FROM trellis_platform.instances i \
                     JOIN trellis_platform.deployments d ON d.deployment_id = i.deployment_id \
                     JOIN trellis_platform.principals p ON p.principal_id = i.principal_id \
                     WHERE i.principal_id = $1 \
                       AND i.state = 'active' \
                       AND d.state = 'active' \
                       AND p.state = 'active'",
                )
                .bind(&principal)
                .fetch_optional(tx.conn())
                .await?;
                let (tenant_id, instance, deployment, participant, kind, revision) =
                    row.ok_or(AuthError::Denied)?;
                // The fields of the build this instance runs, which may trail its deployment.
                let declared = Declared::of(tx.conn(), &tenant_id, &participant, revision).await?;
                let target = Target::Instance {
                    tenant_id,
                    deployment: deployment.clone(),
                    instance: instance.clone(),
                };
                let layers = layers(tx.conn(), storage, &declared, &target, None).await?;
                let instance_revision = layers[0].revision;
                let deployment_revision = layers[1].revision;
                let mut values = Map::new();
                let mut missing = Vec::new();
                let mut invalid = Map::new();
                for (name, value) in effective(&declared, &layers) {
                    if let Some(problem) = value.invalid {
                        invalid.insert(name.clone(), json!(problem));
                    }
                    match value.value {
                        Some(value) => {
                            values.insert(name, value);
                        }
                        None => missing.push(name),
                    }
                }
                if at_connect {
                    let conn_json = json!({
                        "deploymentRevision": deployment_revision,
                        "instanceRevision": instance_revision,
                        "installedRevision": revision,
                        "connectedAt": now,
                    });
                    // What an earlier run reported says nothing about this one, whose
                    // checks may refuse the same revision: it reads pending until
                    // this run reports.
                    sqlx::query(
                        "UPDATE trellis_platform.instances \
                         SET config_connection_json = $2, \
                             config_report_json = NULL \
                         WHERE instance_id = $1",
                    )
                    .bind(&instance)
                    .bind(&conn_json)
                    .execute(tx.conn())
                    .await?;
                }
                let section = if kind == "device" {
                    "devices"
                } else {
                    "services"
                };
                Ok(serde_json::from_value(json!({
                    "deploymentRevision": deployment_revision,
                    "instanceRevision": instance_revision,
                    "values": values,
                    "missing": missing,
                    "invalid": invalid,
                    "configUrl": storage.authority.settings.console_origin.as_ref().map(|origin| {
                        format!("{origin}/console/admin/{section}/{deployment}#settings")
                    }),
                }))?)
            })
        })
        .await
}

/// One deployment setting a webhook verifier reads.
#[derive(Clone, Debug, Default)]
pub(crate) struct WebhookSettingValue {
    /// The deployment's effective value, `None` while unset.
    pub(crate) current: Option<Value>,
    /// For a secret with a stored value, the generation that value belongs
    /// to: the change that set it, never inferred from the value itself.
    pub(crate) generation: Option<i64>,
    /// The value that generation replaced, while the revision that held it
    /// when the change was made still exists.
    pub(crate) previous: Option<PreviousSecret>,
}

/// The value a secret's current generation replaced.
#[derive(Clone, Debug)]
pub(crate) struct PreviousSecret {
    pub(crate) value: Value,
    pub(crate) generation: i64,
    /// When the change was made, in seconds; the overlap runs from here.
    pub(crate) changed_at: i64,
}

/// The deployment's own values of `fields`, secrets decrypted, for webhook
/// verification. Per-instance overrides never apply: an endpoint belongs to
/// the whole service. A secret comes with its generation and, while the
/// revision holding it still exists, the value that generation replaced and
/// when, so the caller can accept it during an overlap.
pub(crate) async fn webhook_settings(
    conn: &mut PgConnection,
    storage: &OAuthStorage,
    deployment: &str,
    fields: &BTreeSet<String>,
) -> Result<BTreeMap<String, WebhookSettingValue>, AuthError> {
    let tenant_id: String = sqlx::query_scalar(
        "SELECT tenant_id FROM trellis_platform.deployments WHERE deployment_id = $1",
    )
    .bind(deployment)
    .fetch_one(&mut *conn)
    .await?;
    let declared = Declared::installed(&mut *conn, deployment).await?;
    let key = format!("deployment:{deployment}");
    let current = layer(
        &mut *conn,
        storage,
        &declared,
        &tenant_id,
        &key,
        None,
        "deployment",
    )
    .await?;
    let sources = current.sources.clone();
    let current_values = effective(&declared, &[current]);
    let mut result = BTreeMap::new();
    for field in fields {
        let mut value = WebhookSettingValue {
            current: current_values
                .get(field)
                .and_then(|effective| effective.value.clone())
                .filter(|value| !value.is_null()),
            generation: None,
            previous: None,
        };
        let secret = declared
            .fields
            .get(field)
            .is_some_and(|declared| declared.secret);
        // A stored value belongs to the newest change at or before the
        // revision it was read from.
        let source = sources
            .get(field)
            .filter(|_| secret && value.current.is_some());
        if let Some(source) = source {
            let generation: Option<(i64, Option<i64>, Option<i64>, i64)> = sqlx::query_as(
                "SELECT generation, predecessor, predecessor_revision, changed_at \
                 FROM trellis_platform.config_secret_generations \
                 WHERE tenant_id = $1 \
                   AND target_key = $2 \
                   AND field = $3 \
                   AND revision <= $4 \
                 ORDER BY revision DESC \
                 LIMIT 1",
            )
            .bind(&tenant_id)
            .bind(&key)
            .bind(field)
            .bind(i64::from(*source))
            .fetch_optional(&mut *conn)
            .await?;
            if let Some((generation, predecessor, held_in, changed_at)) = generation {
                value.generation = Some(generation);
                // Only the exact revision that held the replaced value when
                // the change was made: once it is deleted the overlap is
                // over, and no older revision stands in.
                if let (Some(predecessor), Some(held_in)) = (predecessor, held_in) {
                    let held_in = u32::try_from(held_in).map_err(|_| AuthError::Unavailable)?;
                    if let Some(stored) =
                        stored(&mut *conn, &tenant_id, &key, Some(held_in)).await?
                    {
                        let secrets = open_secrets(storage, &key, stored.sealed.as_deref())?;
                        if let Some(replaced) = secrets.get(field).filter(|value| !value.is_null())
                        {
                            if declared.problem(field, replaced)?.is_none() {
                                value.previous = Some(PreviousSecret {
                                    value: replaced.clone(),
                                    generation: predecessor,
                                    changed_at,
                                });
                            }
                        }
                    }
                }
            }
        }
        result.insert(field.clone(), value);
    }
    Ok(result)
}
