//! Administrative resource discovery and explicit detached-allocation removal.

use std::sync::Arc;

use async_nats::jetstream::{context::GetStreamErrorKind, stream::ConsumerErrorKind, ErrorCode};
use sqlx::PgConnection;
use trellis_rs::generated::ParticipantDescriptor;
use trellis_runtime_apis::{
    __types::{CursorPage, CursorPageInfo},
    apis::trellis_auth_v1,
    types::*,
};

use super::postgres::{changed_since, AuthError, Mutation, PostgresAuthorizationStore};
use super::rpc::{caller, mutation, requested_tenant, resolve_operator_tenant, rpc_error};
use super::Administration;

/// Register resource management on the ordinary platform provider.
pub(crate) fn register_resource_rpc<P: ParticipantDescriptor>(
    provider: &mut trellis_auth_v1::Provider<'_, P>,
    store: Arc<PostgresAuthorizationStore>,
    oauth: Arc<super::OAuthEngine>,
    operational: async_nats::Client,
) {
    let list_store = store.clone();
    let list_oauth = oauth.clone();
    let list_nats = operational.clone();
    provider.register_resources_list(move |context, input| {
        let store = list_store.clone();
        let oauth = list_oauth.clone();
        let nats = list_nats.clone();
        async move {
            let actor =
                caller(&context, Some(Administration::ManagePrincipals)).map_err(rpc_error)?;
            let req_tid =
                requested_tenant(input.tenant_id.as_ref().map(|t| t.as_str()), &input.extra);
            let target = resolve_operator_tenant(
                &store,
                &oauth,
                &nats,
                &actor,
                req_tid,
                Administration::ManagePrincipals,
            )
            .await
            .map_err(rpc_error)?;
            let tenant_id = target.tenant_id.clone();
            target
                .store
                .transaction("rpc_resources_list", |tx| {
                    let input = input.clone();
                    let tenant_id = tenant_id.clone();
                    Box::pin(async move { list_resources(tx.conn(), &tenant_id, &input).await })
                })
                .await
                .map_err(rpc_error)
        }
    });

    let get_store = store.clone();
    let get_oauth = oauth.clone();
    let get_nats = operational.clone();
    provider.register_resources_get(move |context, input| {
        let store = get_store.clone();
        let oauth = get_oauth.clone();
        let nats = get_nats.clone();
        async move {
            let actor =
                caller(&context, Some(Administration::ManagePrincipals)).map_err(rpc_error)?;
            let req_tid = requested_tenant(None, &input.extra);
            let target = resolve_operator_tenant(
                &store,
                &oauth,
                &nats,
                &actor,
                req_tid,
                Administration::ManagePrincipals,
            )
            .await
            .map_err(rpc_error)?;
            let tenant_id = target.tenant_id.clone();
            let resource_id = input.resource_id.to_string();
            target
                .store
                .transaction("rpc_resources_get", |tx| {
                    let tenant_id = tenant_id.clone();
                    let resource_id = resource_id.clone();
                    Box::pin(async move {
                        Ok(AuthResourceGetResponse {
                            resource: read_resource(tx.conn(), &tenant_id, &resource_id).await?,
                            extra: Default::default(),
                        })
                    })
                })
                .await
                .map_err(rpc_error)
        }
    });

    let inspector_store = store.clone();
    let inspector_oauth = oauth.clone();
    let inspector_nats = operational.clone();
    super::resource_inspector::register_inspector_rpc(
        provider,
        inspector_store,
        inspector_oauth,
        inspector_nats,
    );

    provider.register_resources_remove(move |context, input| {
        let store = store.clone();
        let oauth = oauth.clone();
        let operational = operational.clone();
        async move {
            let identity = mutation(
                &context,
                &input.idempotency_key,
                Some(Administration::ManagePrincipals),
                &input,
            )
            .map_err(rpc_error)?;
            let req_tid = requested_tenant(None, &input.extra);
            let target = resolve_operator_tenant(
                &store,
                &oauth,
                &operational,
                &identity.actor,
                req_tid,
                Administration::ManagePrincipals,
            )
            .await
            .map_err(rpc_error)?;
            remove_resource(
                &target.store,
                &target.nats,
                &identity,
                &input,
                crate::clock::unix_now(),
            )
            .await
            .map_err(rpc_error)
        }
    });
}

pub(super) async fn read_resource(
    conn: &mut PgConnection,
    tenant_id: &str,
    id: &str,
) -> Result<AuthResourceBinding, AuthError> {
    type Row = (
        String,
        String,
        Option<String>,
        String,
        String,
        i64,
        String,
        Option<serde_json::Value>,
    );
    let row: Option<Row> = sqlx::query_as(
        "SELECT owner_kind, owner_id, participant_id, local_name, kind, revision, \
                state, namespace_json \
         FROM trellis_platform.resources \
         WHERE (tenant_id = $1 OR ($1 = 'default' AND tenant_id = 'system')) \
           AND resource_id = $2",
    )
    .bind(tenant_id)
    .bind(id)
    .fetch_optional(conn)
    .await?;
    let (owner, owner_id, participant, name, kind, revision, state, namespace) =
        row.ok_or_else(|| AuthError::NotFound(format!("no resource {id}")))?;
    let namespace = namespace.unwrap_or_default();
    let rev_u64 = u64::try_from(revision).map_err(|_| AuthError::Unavailable)?;
    Ok(AuthResourceBinding {
        resource_id: id.to_string().into(),
        owner_kind: serde_json::from_value(owner.into())?,
        owner_id: owner_id.parse().map_err(|_| AuthError::Unavailable)?,
        participant_id: participant,
        client_id: namespace
            .get("clientId")
            .and_then(serde_json::Value::as_str)
            .map(str::to_owned),
        browser_origin: namespace
            .get("origin")
            .and_then(serde_json::Value::as_str)
            .map(str::to_owned),
        local_name: name,
        kind: if kind == "consumer" {
            AuthResourceKind::EventConsumer
        } else {
            serde_json::from_value(kind.into())?
        },
        revision: AuthRevision(rev_u64.into()),
        state: serde_json::from_value(state.into())?,
        extra: Default::default(),
    })
}

pub(super) async fn list_resources(
    conn: &mut PgConnection,
    tenant_id: &str,
    input: &AuthResourcesListRequest,
) -> Result<AuthResourcesListResponse, AuthError> {
    let cursor = input
        .page
        .as_ref()
        .and_then(|page| page.cursor.as_deref())
        .unwrap_or("");
    let limit = input
        .page
        .as_ref()
        .and_then(|page| page.limit)
        .unwrap_or(50) as usize;
    if limit == 0 || limit > 200 {
        return Err(AuthError::Invalid("invalid page size".into()));
    }
    let owner_id = input.owner_id.as_ref().map(ToString::to_string);
    let mut ids: Vec<String> = sqlx::query_scalar(
        "SELECT resource_id FROM trellis_platform.resources \
         WHERE (tenant_id = $1 OR ($1 = 'default' AND tenant_id = 'system')) \
           AND resource_id > $2 \
           AND ($3::TEXT IS NULL OR owner_kind = $3) \
           AND ($4::TEXT IS NULL OR owner_id = $4) \
           AND ($5::TEXT IS NULL OR state = $5) \
         ORDER BY resource_id \
         LIMIT $6",
    )
    .bind(tenant_id)
    .bind(cursor)
    .bind(input.owner_kind.as_ref().map(|owner| owner.as_str()))
    .bind(owner_id.as_deref())
    .bind(input.state.as_ref().map(|state| state.as_str()))
    .bind((limit + 1) as i64)
    .fetch_all(&mut *conn)
    .await?;
    let next_cursor = (ids.len() > limit).then(|| ids[limit - 1].clone());
    ids.truncate(limit);
    let mut items = Vec::with_capacity(ids.len());
    for id in &ids {
        items.push(read_resource(conn, tenant_id, id).await?);
    }
    Ok(CursorPage {
        items,
        page: CursorPageInfo { next_cursor },
    })
}

/// Permanently delete only a detached owned allocation selected by an administrator.
/// Broker failure leaves a durable manual intent; only retrying that same request
/// resumes it. Deployment changes and startup never create or resume removals.
pub(super) async fn remove_resource(
    store: &Arc<PostgresAuthorizationStore>,
    operational: &async_nats::Client,
    identity: &Mutation,
    input: &AuthResourceRemoveRequest,
    now: i64,
) -> Result<AuthMutationResult, AuthError> {
    let tenant_id = store.tenant_id().to_owned();
    let execution_owner = trellis_protocol::model::IdKind::Owner.generate();
    let (result, command) = store
        .transaction("rpc_resources_remove_prepare", |tx| {
            let store = Arc::clone(store);
            let identity = identity.clone();
            let input = input.clone();
            let tenant_id = tenant_id.clone();
            let execution_owner = execution_owner.clone();
            Box::pin(async move {
                PostgresAuthorizationStore::require_tenant_capability(
                    tx.conn(),
                    &identity.actor,
                    &tenant_id,
                    Administration::ManagePrincipals.capability_id(),
                )
                .await?;
                let result = store
                    .mutate_in_transaction(
                        tx,
                        &identity,
                        "rpc.resources.remove",
                        &input,
                        now,
                        |tx| {
                            let id = input.resource_id.to_string();
                            let tenant_id = tenant_id.clone();
                            let expected_rev = input.expected_revision;
                            let actor = identity.actor.clone();
                            let request_id = identity.request_id.clone();
                            Box::pin(async move {
                                let resource = read_resource(tx.conn(), &tenant_id, &id).await?;
                                if resource.state == AuthResourceState::Destroying {
                                    return Err(AuthError::Invalid(format!(
                                        "resource {id} is already being removed"
                                    )));
                                }
                                if resource.state != AuthResourceState::Detached {
                                    return Err(AuthError::Invalid(format!(
                                        "resource {id} is {}; only a detached resource can be removed",
                                        resource.state.as_str()
                                    )));
                                }
                                if resource.revision != expected_rev {
                                    return Err(changed_since(
                                        &format!("resource {id}"),
                                        expected_rev.0 .0,
                                    ));
                                }
                                if resource.owner_kind.as_str() != "deployment"
                                    && !(resource.owner_kind.as_str() == "user"
                                        && resource.kind == AuthResourceKind::State)
                                {
                                    return Err(AuthError::Invalid(format!(
                                        "resource {id} can't be removed here; only deployment resources and \
                                        user state can"
                                    )));
                                }
                                let (res_tenant_id, physical, allocation): (
                                    String,
                                    String,
                                    String,
                                ) = sqlx::query_as(
                                    "SELECT tenant_id, physical_id, allocation_id \
                                     FROM trellis_platform.resources \
                                     WHERE (tenant_id = $1 OR ($1 = 'default' AND tenant_id = 'system')) \
                                       AND resource_id = $2",
                                )
                                .bind(&tenant_id)
                                .bind(&id)
                                .fetch_one(tx.conn())
                                .await?;
                                let revision = resource.revision.0 .0 + 1;
                                let rev_i64 =
                                    i64::try_from(revision).map_err(|_| AuthError::Unavailable)?;
                                let exp_i64 = i64::try_from(expected_rev.0 .0)
                                    .map_err(|_| AuthError::Unavailable)?;
                                let updated = sqlx::query(
                                    "UPDATE trellis_platform.resources \
                                     SET state = 'destroying', revision = $3, updated_at = $4, \
                                         history_json = history_json || jsonb_build_array( \
                                             jsonb_build_object( \
                                                 'revision', $3, \
                                                 'commitment', commitment_json, \
                                                 'actual', actual_json, \
                                                 'state', 'destroying', \
                                                 'recordedAt', $4 \
                                             ) \
                                         ) \
                                     WHERE tenant_id = $1 AND resource_id = $2 \
                                       AND state = 'detached' AND revision = $5",
                                )
                                .bind(&res_tenant_id)
                                .bind(&id)
                                .bind(rev_i64)
                                .bind(now)
                                .bind(exp_i64)
                                .execute(tx.conn())
                                .await?
                                .rows_affected();
                                if updated != 1 {
                                    return Err(changed_since(
                                        &format!("resource {id}"),
                                        expected_rev.0 .0,
                                    ));
                                }
                                sqlx::query(
                                    "INSERT INTO trellis_platform.resource_removals \
                                     (tenant_id, actor_id, request_id, resource_id, \
                                      resource_revision, physical_id, allocation_id, state) \
                                     VALUES ($1, $2, $3, $4, $5, $6, $7, 'accepted')",
                                )
                                .bind(&res_tenant_id)
                                .bind(&actor)
                                .bind(&request_id)
                                .bind(&id)
                                .bind(rev_i64)
                                .bind(&physical)
                                .bind(&allocation)
                                .execute(tx.conn())
                                .await?;
                                Ok(AuthMutationResult {
                                    revision: AuthRevision(revision.into()),
                                    enforcement: None,
                                    extra: Default::default(),
                                })
                            })
                        },
                    )
                    .await?;

                let command: (String, String, i64, String, String, String) = sqlx::query_as(
                    "SELECT tenant_id, resource_id, resource_revision, physical_id, state, allocation_id \
                     FROM trellis_platform.resource_removals \
                     WHERE (tenant_id = $1 OR ($1 = 'default' AND tenant_id = 'system')) \
                       AND actor_id = $2 AND request_id = $3",
                )
                .bind(&tenant_id)
                .bind(&identity.actor)
                .bind(&identity.request_id)
                .fetch_one(tx.conn())
                .await?;
                let res_tenant_id = command.0.clone();
                if command.4 != "completed" {
                    let exists: bool = sqlx::query_scalar(
                        "SELECT EXISTS( \
                            SELECT 1 FROM trellis_platform.resources \
                            WHERE tenant_id = $1 AND resource_id = $2 \
                              AND revision = $3 AND allocation_id = $4 \
                              AND state = 'destroying' \
                        )",
                    )
                    .bind(&res_tenant_id)
                    .bind(&command.1)
                    .bind(command.2)
                    .bind(&command.5)
                    .fetch_one(tx.conn())
                    .await?;
                    if !exists {
                        return Err(AuthError::Conflict(format!(
                            "resource {} changed while it was being removed; reload and try again",
                            command.1
                        )));
                    }
                    let claimed = sqlx::query(
                        "UPDATE trellis_platform.resource_removals \
                         SET state = 'executing', execution_owner = $4, lease_until = $5 \
                         WHERE tenant_id = $1 AND actor_id = $2 AND request_id = $3 \
                           AND (state = 'accepted' OR (state = 'executing' AND lease_until <= $6))",
                    )
                    .bind(&res_tenant_id)
                    .bind(&identity.actor)
                    .bind(&identity.request_id)
                    .bind(&execution_owner)
                    .bind(now + 30)
                    .bind(now)
                    .execute(tx.conn())
                    .await?
                    .rows_affected();
                    if claimed != 1 {
                        return Err(AuthError::Conflict(format!(
                            "resource {} is already being removed; try again in a moment",
                            command.1
                        )));
                    }
                }
                Ok((result, command))
            })
        })
        .await?;

    let (tenant_id, id, revision, physical, state, allocation) = command;
    if state == "completed" {
        return Ok(result);
    }
    let jetstream = async_nats::jetstream::new(operational.clone());
    let named = id.clone();
    let incomplete = || {
        AuthError::Invalid(format!(
            "Trellis's record of resource {named} is incomplete"
        ))
    };
    let foreign = |what: &str| {
        AuthError::Invalid(format!(
            "{what} is not the one Trellis made for resource {named}, so Trellis leaves it in \
            place"
        ))
    };
    let deletion: Result<(), AuthError> = async {
        let (kind, local_name, owner_id, owner_kind): (String, String, String, String) =
            sqlx::query_as(
                "SELECT kind, local_name, owner_id, owner_kind \
                 FROM trellis_platform.resources \
                 WHERE tenant_id = $1 AND resource_id = $2 \
                   AND allocation_id = $3 AND revision = $4 AND state = 'destroying'",
            )
            .bind(&tenant_id)
            .bind(&id)
            .bind(&allocation)
            .bind(revision)
            .fetch_one(store.pool())
            .await?;
        let marker = format!("trellis.resource.v1:{id}:{allocation}");
        if kind == "state" {
            let state = jetstream
                .get_key_value("trellis_state")
                .await
                .map_err(|error| AuthError::Broker(error.to_string()))?;
            if state
                .status()
                .await
                .map_err(|error| AuthError::Broker(error.to_string()))?
                .info
                .config
                .description
                .as_deref()
                != Some(crate::platform::state::OWNERSHIP_MARKER)
            {
                return Err(foreign("the trellis_state bucket"));
            }
            if owner_kind == "deployment" {
                jetstream
                    .get_stream("KV_trellis_state")
                    .await
                    .map_err(|error| AuthError::Broker(error.to_string()))?
                    .purge()
                    .filter(format!("$KV.trellis_state.{physical}.>"))
                    .await
                    .map_err(|error| AuthError::Broker(error.to_string()))?;
            } else {
                state
                    .purge(&physical)
                    .await
                    .map_err(|error| AuthError::Broker(error.to_string()))?;
            }
        } else if kind == "job" || kind == "consumer" || kind == "webhook" {
            let mut value: serde_json::Value = serde_json::from_str(&physical)?;
            let owned = value.get("owned").unwrap_or(&value).clone();
            let consumer = owned["consumer"].as_str().ok_or_else(incomplete)?;
            let mut targets = vec![(
                if kind == "job" {
                    crate::resources::JOBS_WORK_STREAM
                } else {
                    crate::resources::EVENT_STREAM
                },
                consumer.to_owned(),
            )];
            if kind == "consumer" || kind == "webhook" {
                targets.push((
                    trellis_events_runtime::REPLAY_STREAM,
                    owned["replay_consumer"]
                        .as_str()
                        .ok_or_else(incomplete)?
                        .to_owned(),
                ));
            }
            for (stream_name, name) in &targets {
                let stream = jetstream
                    .get_stream(*stream_name)
                    .await
                    .map_err(|error| AuthError::Broker(error.to_string()))?;
                match stream.consumer_info(name).await {
                    Ok(info) if info.config.description.as_deref() == Some(&marker) => (),
                    Ok(_) => return Err(foreign(&format!("consumer {name} on {stream_name}"))),
                    Err(error)
                        if error.kind()
                            == async_nats::jetstream::context::ConsumerInfoErrorKind::NotFound => {}
                    Err(error) => return Err(AuthError::Broker(error.to_string())),
                }
            }
            if kind == "job" && value.get("purges").is_none() {
                let namespace = owned["namespace"].as_str().ok_or_else(incomplete)?;
                let mut purges = Vec::new();
                for (stream_name, filter) in [
                    (
                        crate::resources::JOBS_STREAM.to_owned(),
                        format!(
                            "{}.>",
                            owned["publish_prefix"].as_str().ok_or_else(incomplete)?
                        ),
                    ),
                    (
                        crate::resources::JOBS_WORK_STREAM.to_owned(),
                        owned["work_subject"]
                            .as_str()
                            .ok_or_else(incomplete)?
                            .to_owned(),
                    ),
                    (
                        format!("KV_JOBS_KEYS_{namespace}"),
                        format!("$KV.JOBS_KEYS_{namespace}.{namespace}.{local_name}.>"),
                    ),
                ] {
                    match jetstream.get_stream(&stream_name).await {
                        Ok(stream) => {
                            let info = stream.cached_info();
                            if stream_name.starts_with("KV_")
                                && info.config.description.as_deref()
                                    != Some(format!("trellis.jobs.keys.v1:{owner_id}").as_str())
                            {
                                return Err(foreign(&format!("stream {stream_name}")));
                            }
                            purges.push(serde_json::json!({
                                "stream": stream_name,
                                "filter": filter,
                                "before": info
                                    .state
                                    .last_sequence
                                    .checked_add(1)
                                    .ok_or(AuthError::Unavailable)?
                            }));
                        }
                        Err(error)
                            if matches!(
                                error.kind(),
                                GetStreamErrorKind::JetStream(error)
                                    if error.error_code() == ErrorCode::STREAM_NOT_FOUND
                            ) => {}
                        Err(error) => return Err(AuthError::Broker(error.to_string())),
                    }
                }
                value = serde_json::json!({"owned": owned, "purges": purges});
                let encoded = serde_json::to_string(&value)?;
                let updated = store
                    .transaction("rpc_resources_remove_record_purges", |tx| {
                        let tenant_id = tenant_id.clone();
                        let actor = identity.actor.clone();
                        let request_id = identity.request_id.clone();
                        let owner = execution_owner.clone();
                        let encoded = encoded.clone();
                        let previous = physical.clone();
                        Box::pin(async move {
                            let rows = sqlx::query(
                                "UPDATE trellis_platform.resource_removals \
                                 SET physical_id = $5 \
                                 WHERE tenant_id = $1 AND actor_id = $2 AND request_id = $3 \
                                   AND execution_owner = $4 AND state = 'executing' \
                                   AND physical_id = $6",
                            )
                            .bind(&tenant_id)
                            .bind(&actor)
                            .bind(&request_id)
                            .bind(&owner)
                            .bind(&encoded)
                            .bind(&previous)
                            .execute(tx.conn())
                            .await?
                            .rows_affected();
                            Ok(rows)
                        })
                    })
                    .await?;
                if updated != 1 {
                    return Err(AuthError::Conflict(format!(
                        "another attempt took over removing resource {id}; try again"
                    )));
                }
            }
            for (stream_name, name) in targets {
                let stream = jetstream
                    .get_stream(stream_name)
                    .await
                    .map_err(|error| AuthError::Broker(error.to_string()))?;
                match stream.delete_consumer(&name).await {
                    Ok(_) => (),
                    Err(error)
                        if matches!(
                            error.kind(),
                            ConsumerErrorKind::JetStream(error)
                                if error.error_code() == ErrorCode::CONSUMER_NOT_FOUND
                        ) => {}
                    Err(error) => return Err(AuthError::Broker(error.to_string())),
                }
            }
            if let Some(purges) = value.get("purges").and_then(serde_json::Value::as_array) {
                for purge in purges {
                    let stream = jetstream
                        .get_stream(purge["stream"].as_str().ok_or_else(incomplete)?)
                        .await
                        .map_err(|error| AuthError::Broker(error.to_string()))?;
                    stream
                        .purge()
                        .filter(purge["filter"].as_str().ok_or_else(incomplete)?)
                        .sequence(purge["before"].as_u64().ok_or_else(incomplete)?)
                        .await
                        .map_err(|error| AuthError::Broker(error.to_string()))?;
                }
            }
        } else {
            match jetstream
                .get_stream(format!(
                    "{}_{physical}",
                    if kind == "store" { "OBJ" } else { "KV" }
                ))
                .await
            {
                Ok(mut stream) => {
                    if stream
                        .info()
                        .await
                        .map_err(|error| AuthError::Broker(error.to_string()))?
                        .config
                        .description
                        .as_deref()
                        != Some(format!("trellis.resource.v1:{id}:{allocation}").as_str())
                    {
                        return Err(foreign(&format!("bucket {physical}")));
                    }
                    if kind == "store" {
                        jetstream
                            .delete_object_store(&physical)
                            .await
                            .map_err(|error| AuthError::Broker(error.to_string()))?;
                    } else {
                        jetstream
                            .delete_key_value(&physical)
                            .await
                            .map_err(|error| AuthError::Broker(error.to_string()))?;
                    }
                }
                Err(error)
                    if matches!(
                        error.kind(),
                        GetStreamErrorKind::JetStream(error)
                            if error.error_code() == ErrorCode::STREAM_NOT_FOUND
                    ) => {}
                Err(error) => return Err(AuthError::Broker(error.to_string())),
            }
        }
        Ok(())
    }
    .await;

    if let Err(error) = deletion {
        store
            .transaction("rpc_resources_remove_release", |tx| {
                let tenant_id = tenant_id.clone();
                let actor = identity.actor.clone();
                let request_id = identity.request_id.clone();
                let execution_owner = execution_owner.clone();
                Box::pin(async move {
                    sqlx::query(
                        "UPDATE trellis_platform.resource_removals \
                         SET state = 'accepted', execution_owner = NULL, lease_until = NULL \
                         WHERE tenant_id = $1 AND actor_id = $2 AND request_id = $3 \
                           AND state = 'executing' AND execution_owner = $4",
                    )
                    .bind(&tenant_id)
                    .bind(&actor)
                    .bind(&request_id)
                    .bind(&execution_owner)
                    .execute(tx.conn())
                    .await?;
                    Ok(())
                })
            })
            .await?;
        return Err(error);
    }

    store
        .transaction("rpc_resources_remove_complete", |tx| {
            let tenant_id = tenant_id.clone();
            let actor = identity.actor.clone();
            let request_id = identity.request_id.clone();
            let allocation = allocation.clone();
            let execution_owner = execution_owner.clone();
            let id = id.clone();
            Box::pin(async move {
                let updated = sqlx::query(
                    "UPDATE trellis_platform.resource_removals \
                     SET state = 'completed', execution_owner = NULL, lease_until = NULL \
                     WHERE tenant_id = $1 AND actor_id = $2 AND request_id = $3 \
                       AND allocation_id = $4 AND resource_revision = $5 \
                       AND state = 'executing' AND execution_owner = $6",
                )
                .bind(&tenant_id)
                .bind(&actor)
                .bind(&request_id)
                .bind(&allocation)
                .bind(revision)
                .bind(&execution_owner)
                .execute(tx.conn())
                .await?
                .rows_affected();
                if updated != 1 {
                    return Err(AuthError::Conflict(format!(
                        "another attempt took over removing resource {id}; try again"
                    )));
                }
                let exists: bool = sqlx::query_scalar(
                    "SELECT EXISTS( \
                        SELECT 1 FROM trellis_platform.resources \
                        WHERE tenant_id = $1 AND resource_id = $2 \
                          AND allocation_id = $3 AND revision = $4 \
                          AND state = 'destroying' \
                    )",
                )
                .bind(&tenant_id)
                .bind(&id)
                .bind(&allocation)
                .bind(revision)
                .fetch_one(tx.conn())
                .await?;
                if !exists {
                    return Err(AuthError::Conflict(format!(
                        "resource {id} changed while it was being removed; reload and try again"
                    )));
                }
                sqlx::query(
                    "DELETE FROM trellis_platform.resource_binding_evidence \
                     WHERE tenant_id = $1 AND binding_id = $2",
                )
                .bind(&tenant_id)
                .bind(&id)
                .execute(tx.conn())
                .await?;
                sqlx::query(
                    "DELETE FROM trellis_platform.resources \
                     WHERE tenant_id = $1 AND resource_id = $2 \
                       AND revision = $3 AND allocation_id = $4 \
                       AND state = 'destroying'",
                )
                .bind(&tenant_id)
                .bind(&id)
                .bind(revision)
                .bind(&allocation)
                .execute(tx.conn())
                .await?;
                Ok(())
            })
        })
        .await?;
    Ok(result)
}

#[cfg(test)]
#[path = "rpc_resources_tests.rs"]
mod tests;
