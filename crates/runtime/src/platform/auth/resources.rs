//! Startup materialization of installed native resource declarations.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Duration,
};

use async_nats::jetstream::{context::GetStreamErrorKind, ErrorCode};
use serde::{Deserialize, Serialize};
use sqlx::PgConnection;
use trellis_idl::{compile_evidence, PackageEvidence, ResourceDefinition};
use trellis_rs::service::{
    EventConsumerResourceBinding, KvResourceBinding, ServiceResourceBindings, StoreResourceBinding,
};

use super::postgres::{decode, digest, json, AuthError, PostgresAuthorizationStore};

/// NATS state named `what` that Trellis did not make, or not as it now is.
fn foreign(what: &str) -> AuthError {
    AuthError::Invalid(format!(
        "{what} in NATS has settings Trellis did not give it, so Trellis leaves it as it is"
    ))
}

/// Detach omitted allocations without deleting any provider data.
pub(super) async fn detach_deployment_resources(
    conn: &mut PgConnection,
    deployment: &str,
    keep: &BTreeSet<(String, String)>,
    now: i64,
) -> Result<(), AuthError> {
    let resources: Vec<(String, String, String, String, String)> = sqlx::query_as(
        "SELECT tenant_id, resource_id, kind, local_name, state \
         FROM trellis_platform.resources \
         WHERE owner_kind = 'deployment' \
           AND owner_id = $1",
    )
    .bind(deployment)
    .fetch_all(&mut *conn)
    .await?;
    for (tenant_id, resource, kind, name, state) in resources {
        if keep.contains(&(kind, name)) || state == "detached" || state == "destroying" {
            continue;
        }
        // A provider allocation in flight must finish before deployment changes.
        if state == "pending" {
            return Err(AuthError::Conflict(format!(
                "resource {resource} is still being created; try again once it is ready"
            )));
        }
        sqlx::query(
            "UPDATE trellis_platform.resources \
             SET state = 'detached', \
                 revision = revision + 1, \
                 updated_at = $3, \
                 history_json = history_json || jsonb_build_array( \
                     jsonb_build_object( \
                         'revision', revision + 1, \
                         'commitment', commitment_json, \
                         'actual', actual_json, \
                         'state', 'detached', \
                         'changedAt', $3 \
                     ) \
                 ) \
             WHERE tenant_id = $1 \
               AND resource_id = $2",
        )
        .bind(&tenant_id)
        .bind(&resource)
        .bind(now)
        .execute(&mut *conn)
        .await?;
        sqlx::query(
            "UPDATE trellis_platform.resource_binding_evidence \
             SET state = 'unavailable', materialized_at = $3 \
             WHERE tenant_id = $1 \
               AND binding_id = $2",
        )
        .bind(&tenant_id)
        .bind(&resource)
        .bind(now)
        .execute(&mut *conn)
        .await?;
    }
    Ok(())
}

#[derive(Clone, Serialize, Deserialize)]
struct NativeAllocation {
    kind: String,
    resource_id: String,
    allocation_id: String,
    history: i64,
    ttl_ms: i64,
    consumer: Option<EventConsumerResourceBinding>,
    job: Option<trellis_rs::service::JobsQueueResourceBinding>,
    state: Option<super::state::StateDeclaration>,
}

#[derive(Serialize, Deserialize)]
struct ResourcePlan {
    tenant_id: String,
    principal: String,
    deployment: String,
    participant: String,
    installed_revision: i64,
    binding_revision: i64,
    kv: BTreeMap<String, NativeAllocation>,
    materialized: BTreeSet<String>,
    key_bucket_materialized: bool,
}

/// What preparing a deployment's resources does while an import of it has
/// not loaded its data yet.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum WhileImporting {
    /// Refuse with a conflict.
    Refuse,
    /// Do nothing: the import prepares them when it finishes.
    Skip,
    /// Prepare them, as the import does once its data is in place, and end
    /// the import in the transaction that commits them.
    Finish,
}

/// Materialize installed declarations using the operational connection, then
/// commit actual bindings before any native provider is admitted. This is a
/// startup-owner operation, not a caller authorization or allocation API.
/// It refuses a deployment whose import has not loaded its data yet.
pub(crate) async fn materialize_native_kv(
    store: &Arc<PostgresAuthorizationStore>,
    operational: &async_nats::Client,
    deployment: &str,
    now: i64,
) -> Result<ServiceResourceBindings, AuthError> {
    materialize(store, operational, deployment, now, WhileImporting::Refuse)
        .await?
        .ok_or_else(|| still_importing(deployment))
}

/// Prepare the resources of `deployment` for an instance just provisioned,
/// enrolled or approved, unless an import of it has not loaded its data yet:
/// the import prepares them when it finishes.
pub(crate) async fn prepare_for_instance(
    store: &Arc<PostgresAuthorizationStore>,
    operational: &async_nats::Client,
    deployment: &str,
    now: i64,
) -> Result<(), AuthError> {
    materialize(store, operational, deployment, now, WhileImporting::Skip)
        .await
        .map(drop)
}

fn still_importing(deployment: &str) -> AuthError {
    AuthError::Conflict(format!(
        "deployment {deployment} is still loading the data of its import; run the import \
        again to finish it"
    ))
}

/// Materialize `deployment`'s resources, as `importing` says for one whose
/// import has not finished; `None` when that skips them.
pub(super) async fn materialize(
    store: &Arc<PostgresAuthorizationStore>,
    operational: &async_nats::Client,
    deployment: &str,
    now: i64,
    importing: WhileImporting,
) -> Result<Option<ServiceResourceBindings>, AuthError> {
    let plan = store
        .transaction("materialize_resources_plan", |tx| {
            let deployment = deployment.to_owned();
            Box::pin(async move {
                // Preparing a stream the import has not restored yet would make
                // it empty, and the import would then replace what the service
                // wrote to it.
                let loading: bool = sqlx::query_scalar(
                    "SELECT importing FROM trellis_platform.deployments WHERE deployment_id = $1",
                )
                .bind(&deployment)
                .fetch_optional(tx.conn())
                .await?
                .unwrap_or(false);
                match (loading, importing) {
                    (true, WhileImporting::Refuse) => return Err(still_importing(&deployment)),
                    (true, WhileImporting::Skip) => return Ok(None),
                    _ => {}
                }
                type DeploymentResourceRow =
                    (String, String, String, Option<i64>, Option<i64>, String);
                let row: Option<DeploymentResourceRow> = sqlx::query_as(
                    "SELECT d.tenant_id, i.principal_id, d.participant_id, \
                                d.binding_installed_revision, d.binding_revision, \
                                p.projection_json \
                         FROM trellis_platform.deployments d \
                         JOIN trellis_platform.installed_participants p \
                           ON p.tenant_id = d.tenant_id \
                          AND p.participant_id = d.participant_id \
                          AND p.revision = d.binding_installed_revision \
                         JOIN trellis_platform.instances i ON i.deployment_id = d.deployment_id \
                         JOIN trellis_platform.principals a ON a.principal_id = i.principal_id \
                         WHERE d.deployment_id = $1 \
                           AND d.state = 'active' \
                           AND d.binding_installed_revision IS NOT NULL \
                           AND i.state = 'active' \
                           AND a.state = 'active' \
                         LIMIT 1",
                )
                .bind(&deployment)
                .fetch_optional(tx.conn())
                .await?;
                let (
                    tenant_id,
                    principal,
                    participant,
                    installed_revision,
                    binding_revision,
                    evidence,
                ) = row.ok_or_else(|| {
                    AuthError::NotFound(format!("no active deployment {deployment}"))
                })?;
                let installed_revision = installed_revision.ok_or(AuthError::Denied)?;
                let binding_revision = binding_revision.ok_or(AuthError::Denied)?;
                let evidence: PackageEvidence = decode(&evidence)?;
                let graph = compile_evidence(evidence)
                    .map_err(|error| AuthError::Invalid(error.to_string()))?;
                let definition = graph
                    .root_package()
                    .participants()
                    .values()
                    .find(|definition| definition.identity().as_str() == participant)
                    .ok_or_else(|| {
                        AuthError::NotFound(format!("the package has no participant {participant}"))
                    })?;
                let mut kv = BTreeMap::new();
                for (name, declaration) in definition.resources() {
                    let (kind, history, ttl_ms) = match declaration {
                        ResourceDefinition::Kv {
                            history, ttl_ms, ..
                        } => ("kv", *history, *ttl_ms),
                        ResourceDefinition::Store { ttl_ms, .. } => ("store", 0, *ttl_ms),
                        ResourceDefinition::Consumer { .. } => ("consumer", 0, 0),
                        ResourceDefinition::Webhook { .. } => ("webhook", 0, 0),
                        ResourceDefinition::Job { .. } => ("job", 0, 0),
                        ResourceDefinition::State { .. } => ("state", 0, 0),
                    };
                    let name = name.to_string();
                    let resource_id =
                        digest(&("deployment", &deployment, &participant, kind, &name))?;
                    let state = if let ResourceDefinition::State {
                        schema,
                        version,
                        accepts,
                        ..
                    } = declaration
                    {
                        Some(super::state::StateDeclaration {
                            resource_id: resource_id.clone(),
                            resource_name: name.clone(),
                            schema: trellis_idl::json_schema(&graph, schema)
                                .map_err(|error| AuthError::Invalid(error.to_string()))?,
                            representation_version: *version,
                            accepted_versions: accepts
                                .iter()
                                .map(|old| {
                                    Ok((
                                        old.version,
                                        trellis_idl::json_schema(&graph, &old.ty).map_err(
                                            |error| AuthError::Invalid(error.to_string()),
                                        )?,
                                    ))
                                })
                                .collect::<Result<_, AuthError>>()?,
                        })
                    } else {
                        None
                    };
                    // A webhook endpoint's events reach the service through its own
                    // durable consumer, filtered to exactly this endpoint.
                    let webhook_filter = |endpoint: &str| {
                        trellis_protocol::derive_event_subject("trellis.webhooks@v1", "Received")
                            .map(|base| {
                                format!(
                                    "{base}.{}.{}",
                                    trellis_protocol::encode_subject_token(&deployment),
                                    trellis_protocol::encode_subject_token(endpoint)
                                )
                            })
                            .map_err(|error| AuthError::Invalid(error.to_string()))
                    };
                    let consumer = match declaration {
                        ResourceDefinition::Webhook { endpoint, .. } => Some((
                            vec![webhook_filter(&name)?],
                            endpoint.concurrency,
                            &trellis_idl::Replay::All,
                            &endpoint.retry,
                        )),
                        ResourceDefinition::Consumer {
                            events,
                            concurrency,
                            replay,
                            retry,
                            ..
                        } => Some((
                            events
                                .iter()
                                .map(|(api, event)| {
                                    let action = trellis_idl::ActionId {
                                        kind: trellis_idl::ActionKind::Event,
                                        name: event.clone(),
                                    };
                                    let parameters =
                                        match graph.api(api).and_then(|api| {
                                            match api.definition().actions().get(&action) {
                                                Some(trellis_idl::ActionDefinition::Event {
                                                    parameters,
                                                    ..
                                                }) => Some(parameters.len()),
                                                _ => None,
                                            }
                                        }) {
                                            Some(parameters) => parameters,
                                            None => {
                                                return Err(AuthError::Invalid(format!(
                                                    "consumer event {}.{event} is not declared",
                                                    api.as_str()
                                                )))
                                            }
                                        };
                                    trellis_protocol::derive_event_wildcard_subject(
                                        api.as_str(),
                                        event,
                                        parameters,
                                    )
                                    .map_err(|error| AuthError::Invalid(error.to_string()))
                                })
                                .collect::<Result<_, _>>()?,
                            *concurrency,
                            replay,
                            retry,
                        )),
                        _ => None,
                    };
                    let consumer =
                        if let Some((filter_subjects, concurrency, replay, retry)) = consumer {
                            Some(EventConsumerResourceBinding {
                                resource_id: resource_id.clone(),
                                stream: crate::resources::EVENT_STREAM.into(),
                                consumer_name: String::new(),
                                filter_subjects,
                                concurrency,
                                replay: match replay {
                                    trellis_idl::Replay::New => {
                                        trellis_rs::service::EventConsumerReplay::New
                                    }
                                    trellis_idl::Replay::All => {
                                        trellis_rs::service::EventConsumerReplay::All
                                    }
                                },
                                ack_wait_ms: 30_000,
                                max_deliver: retry
                                    .as_ref()
                                    .map_or(5, |retry| i64::from(retry.attempts)),
                                backoff_ms: retry
                                    .as_ref()
                                    .map(|retry| {
                                        retry
                                            .backoff_ms
                                            .iter()
                                            .map(|value| {
                                                i64::try_from(*value).map_err(|_| AuthError::Denied)
                                            })
                                            .collect::<Result<Vec<_>, _>>()
                                    })
                                    .transpose()?
                                    .unwrap_or_else(|| vec![5_000, 30_000, 120_000, 600_000]),
                                replay_binding: trellis_rs::service::EventConsumerReplayBinding {
                                    stream: trellis_events_runtime::REPLAY_STREAM.into(),
                                    consumer_name: String::new(),
                                },
                            })
                        } else {
                            None
                        };
                    let job = if let ResourceDefinition::Job {
                        payload,
                        result,
                        update,
                        deadline_ms,
                        retry,
                        key_concurrency,
                        schedule,
                        ..
                    } = declaration
                    {
                        use trellis_rs::jobs::bindings::{
                            JobKeyConcurrencyBinding, JobKeyStalePolicy, JobQueueDepthBinding,
                            JobQueueWhenFull,
                        };
                        let namespace = digest(&("jobs", &deployment))?;
                        Some(trellis_rs::service::JobsQueueResourceBinding {
                            queue_type: name.clone(),
                            publish_prefix: format!("trellis.jobs.{namespace}.{name}"),
                            updates_prefix: update
                                .as_ref()
                                .map(|_| format!("trellis.jobs_updates.{namespace}.{name}")),
                            work_subject: format!("trellis.work.{namespace}.{name}"),
                            consumer_name: String::new(),
                            payload: trellis_rs::service::JobsSchemaRef {
                                schema: payload
                                    .as_ref()
                                    .map(|ty| ty.id.to_string())
                                    .unwrap_or_else(|| "unit".to_owned()),
                            },
                            result: result
                                .as_ref()
                                .map(|ty| trellis_rs::service::JobsSchemaRef {
                                    schema: ty.id.to_string(),
                                }),
                            update: update
                                .as_ref()
                                .map(|ty| trellis_rs::service::JobsSchemaRef {
                                    schema: ty.id.to_string(),
                                }),
                            max_deliver: retry
                                .as_ref()
                                .map_or(5, |retry| i64::from(retry.attempts)),
                            backoff_ms: retry
                                .as_ref()
                                .map(|retry| {
                                    retry
                                        .backoff_ms
                                        .iter()
                                        .map(|value| {
                                            i64::try_from(*value).map_err(|_| AuthError::Denied)
                                        })
                                        .collect::<Result<Vec<_>, _>>()
                                })
                                .transpose()?
                                .unwrap_or_else(|| vec![5_000, 30_000, 120_000, 600_000]),
                            ack_wait_ms: 30_000,
                            default_deadline_ms: deadline_ms
                                .map(|value| i64::try_from(value).map_err(|_| AuthError::Denied))
                                .transpose()?,
                            key_concurrency: key_concurrency.as_ref().map(|key| {
                                JobKeyConcurrencyBinding {
                                    key: vec![format!("/{}", key.path.join("/"))],
                                    max_active: 1,
                                    heartbeat_interval_ms: 10_000,
                                    heartbeat_ttl_ms: 30_000,
                                    stale_policy: JobKeyStalePolicy::Block,
                                }
                            }),
                            queue: key_concurrency.as_ref().map(|key| JobQueueDepthBinding {
                                max_queued_per_key: match key.policy {
                                    trellis_idl::KeyConcurrencyPolicy::Queue => u64::from(u32::MAX),
                                    trellis_idl::KeyConcurrencyPolicy::Reject => 0,
                                    trellis_idl::KeyConcurrencyPolicy::Supersede => 1,
                                },
                                when_full: match key.policy {
                                    trellis_idl::KeyConcurrencyPolicy::Supersede => {
                                        JobQueueWhenFull::ReplaceOldest
                                    }
                                    _ => JobQueueWhenFull::Reject,
                                },
                            }),
                            schedule: schedule.as_ref().map(|sched| {
                                let (cron, timezone, every_ms) = match &sched.cadence {
                                    trellis_idl::JobScheduleCadence::Cron {
                                        expression,
                                        timezone,
                                    } => (Some(expression.clone()), Some(timezone.clone()), None),
                                    trellis_idl::JobScheduleCadence::Every { interval_ms } => {
                                        (None, None, Some(*interval_ms))
                                    }
                                };
                                trellis_rs::service::JobScheduleBinding {
                                    cron,
                                    timezone,
                                    every_ms,
                                    overlap: match sched.overlap {
                                        trellis_idl::JobScheduleOverlap::Skip => "skip".to_owned(),
                                        trellis_idl::JobScheduleOverlap::Queue => {
                                            "queue".to_owned()
                                        }
                                    },
                                    misfire: match sched.misfire {
                                        trellis_idl::JobScheduleMisfire::Skip => "skip".to_owned(),
                                        trellis_idl::JobScheduleMisfire::Coalesce => {
                                            "coalesce".to_owned()
                                        }
                                    },
                                    payload: sched.payload.clone(),
                                }
                            }),
                        })
                    } else {
                        None
                    };
                    kv.insert(
                        name.clone(),
                        NativeAllocation {
                            kind: kind.into(),
                            resource_id,
                            allocation_id: trellis_protocol::model::IdKind::Allocation.generate(),
                            history: i64::try_from(history).map_err(|_| AuthError::Denied)?,
                            ttl_ms: i64::try_from(ttl_ms).map_err(|_| AuthError::Denied)?,
                            consumer,
                            job,
                            state,
                        },
                    );
                }
                let mut materialized = BTreeSet::new();
                let previous_jobs: Vec<Option<serde_json::Value>> = sqlx::query_scalar(
                    "SELECT actual_json \
                     FROM trellis_platform.resource_binding_evidence \
                     WHERE tenant_id = $1 \
                       AND owner_kind = 'deployment' \
                       AND owner_id = $2 \
                       AND resource_kind = 'jobQueue'",
                )
                .bind(&tenant_id)
                .bind(&deployment)
                .fetch_all(tx.conn())
                .await?;
                let mut key_bucket_materialized = false;
                for binding in previous_jobs.into_iter().flatten() {
                    let binding: trellis_rs::service::JobsQueueResourceBinding =
                        serde_json::from_value(binding)?;
                    key_bucket_materialized |= binding.key_concurrency.is_some();
                }
                for (name, allocation) in &mut kv {
                    if let Some(declaration) = &allocation.state {
                        let history_value: Option<serde_json::Value> = sqlx::query_scalar(
                            "SELECT history_json \
                             FROM trellis_platform.resources \
                             WHERE tenant_id = $1 \
                               AND resource_id = $2",
                        )
                        .bind(&tenant_id)
                        .bind(&allocation.resource_id)
                        .fetch_optional(tx.conn())
                        .await?;
                        if let Some(entries) =
                            history_value.as_ref().and_then(serde_json::Value::as_array)
                        {
                            for entry in entries {
                                let Some(commitment) = entry.get("commitment") else {
                                    continue;
                                };
                                let previous: super::state::StateDeclaration =
                                    serde_json::from_value(commitment.clone())?;
                                for (version, schema) in std::iter::once((
                                    &declaration.representation_version,
                                    &declaration.schema,
                                ))
                                .chain(&declaration.accepted_versions)
                                {
                                    let old = if *version == previous.representation_version {
                                        Some(&previous.schema)
                                    } else {
                                        previous.accepted_versions.get(version)
                                    };
                                    if old.is_some_and(|old| old != schema) {
                                        return Err(AuthError::Invalid(
                                            "State representation versions are immutable".into(),
                                        ));
                                    }
                                }
                            }
                        }
                    }
                    let current: Option<(String, String, bool)> = sqlx::query_as(
                        "SELECT state, allocation_id, actual_json IS NOT NULL \
                         FROM trellis_platform.resources \
                         WHERE tenant_id = $1 \
                           AND resource_id = $2",
                    )
                    .bind(&tenant_id)
                    .bind(&allocation.resource_id)
                    .fetch_optional(tx.conn())
                    .await?;
                    if let Some((state, incarnation, previously_materialized)) = current {
                        if state == "destroying" {
                            return Err(AuthError::Conflict(format!(
                                "resource {} is being removed; try again once it is gone",
                                allocation.resource_id
                            )));
                        }
                        allocation.allocation_id = incarnation;
                        if previously_materialized {
                            materialized.insert(allocation.resource_id.clone());
                        }
                    }
                    if let Some(consumer) = &mut allocation.consumer {
                        consumer.consumer_name = format!(
                            "TRELLIS_RESOURCE_{}_{}",
                            allocation.resource_id, allocation.allocation_id
                        );
                        consumer.replay_binding.consumer_name =
                            format!("{}_replay", consumer.consumer_name);
                    }
                    if let Some(job) = &mut allocation.job {
                        job.consumer_name = format!(
                            "TRELLIS_RESOURCE_{}_{}",
                            allocation.resource_id, allocation.allocation_id
                        );
                        let namespace = digest(&("jobs", &deployment))?;
                        let queue_token = format!("{name}_{}", allocation.allocation_id);
                        job.publish_prefix = format!("trellis.jobs.{namespace}.{queue_token}");
                        job.work_subject = format!("trellis.work.{namespace}.{queue_token}");
                        if job.updates_prefix.is_some() {
                            job.updates_prefix =
                                Some(format!("trellis.jobs_updates.{namespace}.{queue_token}"));
                        }
                    }
                    let commitment_value = serde_json::to_value(&*allocation)?;
                    let physical_id = format!(
                        "TRELLIS_RESOURCE_{}_{}",
                        allocation.resource_id, allocation.allocation_id
                    );
                    sqlx::query(
                        "INSERT INTO trellis_platform.resources ( \
                             tenant_id, resource_id, allocation_id, owner_kind, owner_id, \
                             participant_id, kind, local_name, commitment_json, state, \
                             binding_revision, revision, created_at, updated_at, physical_id \
                         ) \
                         VALUES ( \
                             $1, $2, $3, 'deployment', $4, $5, $6, $7, $8, 'pending', \
                             $9, 1, $10, $10, $11 \
                         ) \
                         ON CONFLICT (tenant_id, resource_id) DO UPDATE \
                         SET state = 'pending', updated_at = EXCLUDED.updated_at",
                    )
                    .bind(&tenant_id)
                    .bind(&allocation.resource_id)
                    .bind(&allocation.allocation_id)
                    .bind(&deployment)
                    .bind(&participant)
                    .bind(&allocation.kind)
                    .bind(name)
                    .bind(&commitment_value)
                    .bind(binding_revision)
                    .bind(now)
                    .bind(&physical_id)
                    .execute(tx.conn())
                    .await?;
                    if allocation.kind == "webhook" {
                        super::webhooks::declare_endpoint(tx.conn(), &deployment, name, now)
                            .await?;
                        tx.mark_webhooks_changed();
                    }
                }
                Ok(Some(ResourcePlan {
                    tenant_id,
                    principal,
                    deployment,
                    participant,
                    installed_revision,
                    binding_revision,
                    kv,
                    materialized,
                    key_bucket_materialized,
                }))
            })
        })
        .await?;
    let Some(plan) = plan else {
        return Ok(None);
    };
    let mut jetstream = async_nats::jetstream::new(operational.clone());
    jetstream.set_timeout(Duration::from_secs(15));
    let replicas = store.settings.jetstream_replicas;
    // Empty projections are valid only after inspecting the installed declaration set.
    let mut bindings = ServiceResourceBindings::default();
    // Each broker call below builds its own large configuration; on the heap
    // these steps leave every caller, built-in provider preparation and service
    // provisioning included, a small future and small debug stack frames.
    let allocation_result: Result<(), AuthError> = Box::pin(async {
        let operations =
            super::framework_storage::materialize_operations(store, operational, deployment, now);
        Box::pin(operations).await?;
        for (name, allocation) in &plan.kv {
            if allocation.state.is_some() {
                bindings
                    .state
                    .insert(name.clone(), allocation.resource_id.clone());
                continue;
            }
            let bucket = format!(
                "TRELLIS_RESOURCE_{}_{}",
                allocation.resource_id, allocation.allocation_id
            );
            let marker = format!(
                "trellis.resource.v1:{}:{}",
                allocation.resource_id, allocation.allocation_id
            );
            // Each kind's broker calls run in their own heap state machine, so
            // only the kind being materialized occupies the debug stack.
            if let Some(binding) = &allocation.job {
                Box::pin(async {
                    let namespace = digest(&("jobs", deployment))?;
                    let stream = jetstream
                        .get_stream(crate::resources::JOBS_WORK_STREAM)
                        .await
                        .map_err(|error| AuthError::Broker(error.to_string()))?;
                    let backoff: Vec<_> = binding
                        .backoff_ms
                        .iter()
                        .map(|ms| Duration::from_millis(*ms as u64))
                        .collect();
                    let ack_wait = backoff
                        .first()
                        .copied()
                        .unwrap_or(Duration::from_millis(binding.ack_wait_ms as u64));
                    match stream.consumer_info(&binding.consumer_name).await {
                        Ok(info) => {
                            let config = &info.config;
                            if config.description.as_deref() != Some(marker.as_str())
                                || config.filter_subject != binding.work_subject
                                || config.ack_policy
                                    != async_nats::jetstream::consumer::AckPolicy::Explicit
                                || config.max_deliver != -1
                                || config.ack_wait != ack_wait
                                || config.backoff != backoff
                            {
                                return Err(foreign(&format!(
                                    "consumer {}",
                                    binding.consumer_name
                                )));
                            }
                        }
                        Err(error)
                            if matches!(
                                error.kind(),
                                async_nats::jetstream::context::ConsumerInfoErrorKind::NotFound
                            ) =>
                        {
                            if plan.materialized.contains(&allocation.resource_id) {
                                return Err(AuthError::Broker(format!(
                                    "previously materialized Job consumer '{}' is missing",
                                    binding.consumer_name
                                )));
                            }
                            stream
                                .create_consumer_strict(
                                    async_nats::jetstream::consumer::pull::Config {
                                        durable_name: Some(binding.consumer_name.clone()),
                                        description: Some(marker.clone()),
                                        filter_subject: binding.work_subject.clone(),
                                        ack_policy:
                                            async_nats::jetstream::consumer::AckPolicy::Explicit,
                                        ack_wait,
                                        max_deliver: -1,
                                        backoff,
                                        ..Default::default()
                                    },
                                )
                                .await
                                .map_err(|error| AuthError::Broker(error.to_string()))?;
                        }
                        Err(error) => return Err(AuthError::Broker(error.to_string())),
                    }
                    if binding.key_concurrency.is_some() {
                        let key_bucket = format!("JOBS_KEYS_{namespace}");
                        let key_marker = format!("trellis.jobs.keys.v1:{deployment}");
                        let stream_name = format!("KV_{key_bucket}");
                        match jetstream.get_stream(&stream_name).await {
                            Ok(mut stream) => {
                                let config = &stream
                                    .info()
                                    .await
                                    .map_err(|error| AuthError::Broker(error.to_string()))?
                                    .config;
                                if config.description.as_deref() != Some(key_marker.as_str())
                                    || config.storage
                                        != async_nats::jetstream::stream::StorageType::File
                                    || config.max_age != Duration::ZERO
                                    || config.subjects != vec![format!("$KV.{key_bucket}.>")]
                                {
                                    return Err(foreign(&format!("bucket {key_bucket}")));
                                }
                                if config.num_replicas != replicas {
                                    let mut updated = config.clone();
                                    updated.num_replicas = replicas;
                                    jetstream
                                        .update_stream(updated)
                                        .await
                                        .map_err(|error| AuthError::Broker(error.to_string()))?;
                                }
                            }
                            Err(error)
                                if matches!(
                                    error.kind(),
                                    GetStreamErrorKind::JetStream(error)
                                        if error.error_code() == ErrorCode::STREAM_NOT_FOUND
                                ) =>
                            {
                                if plan.key_bucket_materialized {
                                    return Err(AuthError::Broker(format!(
                                        "previously materialized Job key bucket '{key_bucket}' is missing"
                                    )));
                                }
                                jetstream
                                    .create_key_value(async_nats::jetstream::kv::Config {
                                        bucket: key_bucket,
                                        description: key_marker,
                                        history: 1,
                                        storage: async_nats::jetstream::stream::StorageType::File,
                                        num_replicas: replicas,
                                        ..Default::default()
                                    })
                                    .await
                                    .map_err(|error| AuthError::Broker(error.to_string()))?;
                            }
                            Err(error) => return Err(AuthError::Broker(error.to_string())),
                        }
                    }
                    bindings
                        .jobs
                        .get_or_insert_with(|| trellis_rs::service::JobsResourceBinding {
                            service_name: plan.participant.clone(),
                            namespace,
                            work_stream: Some(crate::resources::JOBS_WORK_STREAM.into()),
                            queues: BTreeMap::new(),
                        })
                        .queues
                        .insert(name.clone(), binding.clone());
                    Ok::<(), AuthError>(())
                })
                .await?;
                continue;
            }
            if let Some(binding) = &allocation.consumer {
                Box::pin(async {
                    for (stream_name, consumer_name, filters, replay) in [
                        (
                            &binding.stream,
                            &binding.consumer_name,
                            binding.filter_subjects.clone(),
                            match binding.replay {
                                trellis_rs::service::EventConsumerReplay::New => {
                                    async_nats::jetstream::consumer::DeliverPolicy::New
                                }
                                _ => async_nats::jetstream::consumer::DeliverPolicy::All,
                            },
                        ),
                        (
                            &binding.replay_binding.stream,
                            &binding.replay_binding.consumer_name,
                            vec![trellis_events_runtime::dead_letters::replay_filter_subject(
                                &allocation.resource_id,
                            )],
                            async_nats::jetstream::consumer::DeliverPolicy::All,
                        ),
                    ] {
                        let stream = jetstream
                            .get_stream(stream_name)
                            .await
                            .map_err(|error| AuthError::Broker(error.to_string()))?;
                        match stream.consumer_info(consumer_name).await {
                            Ok(info) => {
                                let config = &info.config;
                                // Existing delivery position and unacknowledged messages belong
                                // to this allocation. Never recreate or widen it on reapply.
                                if config.description.as_deref() != Some(marker.as_str())
                                    || config.filter_subjects.iter().collect::<BTreeSet<_>>()
                                        != filters.iter().collect()
                                    || config.deliver_policy != replay
                                    || config.ack_policy
                                        != async_nats::jetstream::consumer::AckPolicy::Explicit
                                    || config.max_deliver != binding.max_deliver
                                {
                                    return Err(foreign(&format!("consumer {consumer_name}")));
                                }
                            }
                            Err(error)
                                if matches!(
                                    error.kind(),
                                    async_nats::jetstream::context::ConsumerInfoErrorKind::NotFound
                                ) =>
                            {
                                if plan.materialized.contains(&allocation.resource_id) {
                                    return Err(AuthError::Broker(format!(
                                        "previously materialized Event consumer '{consumer_name}' is missing"
                                    )));
                                }
                                use async_nats::jetstream::consumer::AckPolicy;
                                stream
                                    .create_consumer_strict(
                                        async_nats::jetstream::consumer::pull::Config {
                                            durable_name: Some(consumer_name.clone()),
                                            description: Some(marker.clone()),
                                            filter_subjects: filters,
                                            deliver_policy: replay,
                                            ack_policy: AckPolicy::Explicit,
                                            ack_wait: Duration::from_millis(
                                                binding.ack_wait_ms as u64,
                                            ),
                                            max_deliver: binding.max_deliver,
                                            ..Default::default()
                                        },
                                    )
                                    .await
                                    .map_err(|error| AuthError::Broker(error.to_string()))?;
                            }
                            Err(error) => return Err(AuthError::Broker(error.to_string())),
                        }
                    }
                    bindings
                        .event_consumers
                        .insert(name.clone(), binding.clone());
                    Ok::<(), AuthError>(())
                })
                .await?;
                continue;
            }
            if allocation.kind == "store" {
                Box::pin(async {
                    let stream_name = format!("OBJ_{bucket}");
                    match jetstream.get_stream(&stream_name).await {
                        Ok(_) => (),
                        Err(error)
                            if matches!(
                                error.kind(),
                                GetStreamErrorKind::JetStream(error)
                                    if error.error_code() == ErrorCode::STREAM_NOT_FOUND
                            ) =>
                        {
                            if plan.materialized.contains(&allocation.resource_id) {
                                return Err(AuthError::Broker(format!(
                                    "previously materialized object store '{bucket}' is missing"
                                )));
                            }
                            jetstream
                                .create_object_store(async_nats::jetstream::object_store::Config {
                                    bucket: bucket.clone(),
                                    description: Some(marker.clone()),
                                    max_age: Duration::from_millis(allocation.ttl_ms as u64),
                                    storage: async_nats::jetstream::stream::StorageType::File,
                                    num_replicas: replicas,
                                    ..Default::default()
                                })
                                .await
                                .map_err(|error| AuthError::Broker(error.to_string()))?;
                        }
                        Err(error) => return Err(AuthError::Broker(error.to_string())),
                    }
                    let mut stream = jetstream
                        .get_stream(&stream_name)
                        .await
                        .map_err(|error| AuthError::Broker(error.to_string()))?;
                    let mut config = stream
                        .info()
                        .await
                        .map_err(|error| AuthError::Broker(error.to_string()))?
                        .config
                        .clone();
                    if config.description.as_deref() != Some(marker.as_str())
                        || config.storage != async_nats::jetstream::stream::StorageType::File
                        || config.subjects.iter().collect::<BTreeSet<_>>()
                            != [format!("$O.{bucket}.C.>"), format!("$O.{bucket}.M.>")]
                                .iter()
                                .collect()
                    {
                        return Err(foreign(&format!("bucket {bucket}")));
                    }
                    let ttl = Duration::from_millis(allocation.ttl_ms as u64);
                    if ttl != Duration::ZERO
                        && (config.max_age == Duration::ZERO || ttl < config.max_age)
                    {
                        return Err(AuthError::Invalid("potential_data_loss".into()));
                    }
                    if ttl != config.max_age || config.num_replicas != replicas {
                        config.max_age = ttl;
                        config.num_replicas = replicas;
                        jetstream
                            .update_stream(config)
                            .await
                            .map_err(|error| AuthError::Broker(error.to_string()))?;
                        config = stream
                            .info()
                            .await
                            .map_err(|error| AuthError::Broker(error.to_string()))?
                            .config
                            .clone();
                    }
                    bindings.store.insert(
                        name.clone(),
                        StoreResourceBinding {
                            name: bucket,
                            ttl_ms: i64::try_from(config.max_age.as_millis())
                                .map_err(|_| AuthError::Unavailable)?,
                            max_total_bytes: (config.max_bytes > 0).then_some(config.max_bytes),
                            max_object_bytes: None,
                        },
                    );
                    Ok::<(), AuthError>(())
                })
                .await?;
                continue;
            }
            Box::pin(async {
                let resource = match jetstream.get_stream(format!("KV_{bucket}")).await {
                    Ok(_) => jetstream
                        .get_key_value(&bucket)
                        .await
                        .map_err(|error| AuthError::Broker(error.to_string()))?,
                    Err(error)
                        if matches!(
                            error.kind(),
                            GetStreamErrorKind::JetStream(error)
                                if error.error_code() == ErrorCode::STREAM_NOT_FOUND
                        ) =>
                    {
                        if plan.materialized.contains(&allocation.resource_id) {
                            return Err(AuthError::Broker(format!(
                                "previously materialized KV bucket '{bucket}' is missing"
                            )));
                        }
                        jetstream
                            .create_key_value(async_nats::jetstream::kv::Config {
                                bucket: bucket.clone(),
                                description: marker.clone(),
                                history: allocation.history,
                                max_age: Duration::from_millis(allocation.ttl_ms as u64),
                                storage: async_nats::jetstream::stream::StorageType::File,
                                num_replicas: replicas,
                                ..Default::default()
                            })
                            .await
                            .map_err(|error| AuthError::Broker(error.to_string()))?
                    }
                    Err(error) => return Err(AuthError::Broker(error.to_string())),
                };
                let mut status = resource
                    .status()
                    .await
                    .map_err(|error| AuthError::Broker(error.to_string()))?;
                if status.info.config.description.as_deref() != Some(marker.as_str())
                    || status.info.config.storage
                        != async_nats::jetstream::stream::StorageType::File
                    || status.info.config.subjects != vec![format!("$KV.{bucket}.>")]
                {
                    return Err(foreign(&format!("bucket {bucket}")));
                }
                let desired_ttl = Duration::from_millis(allocation.ttl_ms as u64);
                if allocation.history < status.history()
                    || (desired_ttl != Duration::ZERO
                        && (status.max_age() == Duration::ZERO
                            || desired_ttl < status.max_age()))
                {
                    return Err(AuthError::Invalid("potential_data_loss".into()));
                }
                if allocation.history != status.history()
                    || desired_ttl != status.max_age()
                    || status.info.config.num_replicas != replicas
                {
                    let mut config = status.info.config.clone();
                    config.max_messages_per_subject = allocation.history;
                    config.max_age = desired_ttl;
                    config.num_replicas = replicas;
                    jetstream
                        .update_stream(config)
                        .await
                        .map_err(|error| AuthError::Broker(error.to_string()))?;
                    status = resource
                        .status()
                        .await
                        .map_err(|error| AuthError::Broker(error.to_string()))?;
                }
                bindings.kv.insert(
                    name.clone(),
                    KvResourceBinding {
                        bucket,
                        history: status.history(),
                        ttl_ms: allocation.ttl_ms,
                        // Capacity desires are not hard limits. Report the broker's actual limit.
                        max_value_bytes: (status.info.config.max_message_size > 0)
                            .then_some(status.info.config.max_message_size as i64),
                    },
                );
                Ok::<(), AuthError>(())
            })
            .await?;
        }
        Ok(())
    })
    .await;
    if let Err(error) = allocation_result {
        let plan_tenant = plan.tenant_id.clone();
        let plan_deployment = plan.deployment.clone();
        let plan_kv = plan.kv.clone();
        store
            .transaction("materialize_resources_fail", |tx| {
                let plan_tenant = plan_tenant.clone();
                let plan_deployment = plan_deployment.clone();
                let plan_kv = plan_kv.clone();
                Box::pin(async move {
                    let mut failed = false;
                    for allocation in plan_kv.values() {
                        let affected = sqlx::query(
                            "UPDATE trellis_platform.resources \
                             SET state = 'failed', \
                                 revision = revision + 1, \
                                 updated_at = $4 \
                             WHERE tenant_id = $1 \
                               AND resource_id = $2 \
                               AND allocation_id = $3 \
                               AND state = 'pending'",
                        )
                        .bind(&plan_tenant)
                        .bind(&allocation.resource_id)
                        .bind(&allocation.allocation_id)
                        .bind(now)
                        .execute(tx.conn())
                        .await?
                        .rows_affected();
                        if affected == 1 {
                            failed = true;
                            sqlx::query(
                                "UPDATE trellis_platform.resource_binding_evidence \
                                 SET state = 'unavailable' \
                                 WHERE tenant_id = $1 \
                                   AND binding_id = $2",
                            )
                            .bind(&plan_tenant)
                            .bind(&allocation.resource_id)
                            .execute(tx.conn())
                            .await?;
                        }
                    }
                    if failed {
                        PostgresAuthorizationStore::policy_changed(
                            tx,
                            &super::EnforcementScope::Deployment(plan_deployment),
                            now,
                        )
                        .await?;
                    }
                    Ok(())
                })
            })
            .await?;
        return Err(error);
    }
    let bindings_value = serde_json::to_value(&bindings)?;
    store
        .transaction("materialize_resources_commit", |tx| {
            let plan_tenant = plan.tenant_id.clone();
            let plan_deployment = plan.deployment.clone();
            let plan_principal = plan.principal.clone();
            let plan_participant = plan.participant.clone();
            let plan_installed_revision = plan.installed_revision;
            let plan_binding_revision = plan.binding_revision;
            let plan_kv = plan.kv.clone();
            let bindings = bindings.clone();
            let bindings_value = bindings_value.clone();
            Box::pin(async move {
                let current: Option<(Option<i64>, Option<i64>)> = sqlx::query_as(
                    "SELECT d.binding_installed_revision, d.binding_revision \
                     FROM trellis_platform.deployments d \
                     JOIN trellis_platform.principals p ON p.principal_id = $2 \
                     WHERE d.deployment_id = $1 \
                       AND d.state = 'active' \
                       AND p.state = 'active'",
                )
                .bind(&plan_deployment)
                .bind(&plan_principal)
                .fetch_optional(tx.conn())
                .await?;
                if current != Some((Some(plan_installed_revision), Some(plan_binding_revision))) {
                    return Err(AuthError::Conflict(format!(
                        "deployment {plan_deployment} changed while Trellis was preparing its resources; try again"
                    )));
                }
                for (name, allocation) in &plan_kv {
                    let (physical, actual, evidence_kind) =
                        if let Some(declaration) = &allocation.state {
                            (
                                format!("{}.{}", allocation.resource_id, allocation.allocation_id),
                                serde_json::to_value(declaration)?,
                                "state",
                            )
                        } else if let Some(binding) = &allocation.job {
                            let namespace = &bindings
                                .jobs
                                .as_ref()
                                .ok_or(AuthError::Unavailable)?
                                .namespace;
                            (
                                json(&serde_json::json!({
                                    "namespace": namespace,
                                    "work_stream": crate::resources::JOBS_WORK_STREAM,
                                    "consumer": binding.consumer_name,
                                    "publish_prefix": binding.publish_prefix,
                                    "work_subject": binding.work_subject
                                }))?,
                                serde_json::to_value(binding)?,
                                "jobQueue",
                            )
                        } else if let Some(binding) = &allocation.consumer {
                            (
                                json(&serde_json::json!({
                                    "stream": binding.stream,
                                    "consumer": binding.consumer_name,
                                    "filter_subjects": binding.filter_subjects,
                                    "replay_consumer": binding.replay_binding.consumer_name
                                }))?,
                                serde_json::to_value(binding)?,
                                "eventConsumer",
                            )
                        } else if allocation.kind == "store" {
                            let binding = &bindings.store[name];
                            (binding.name.clone(), serde_json::to_value(binding)?, "store")
                        } else {
                            let binding = &bindings.kv[name];
                            (
                                binding.bucket.clone(),
                                serde_json::to_value(binding)?,
                                "kv",
                            )
                        };
                    let commitment = if let Some(declaration) = &allocation.state {
                        serde_json::to_value(declaration)?
                    } else {
                        serde_json::to_value(allocation)?
                    };
                    let updated = sqlx::query(
                        "UPDATE trellis_platform.resources \
                         SET commitment_json = $3, \
                             physical_id = $4, \
                             actual_json = $5, \
                             state = 'ready', \
                             binding_revision = $6, \
                             revision = revision + 1, \
                             updated_at = $7, \
                             history_json = history_json || jsonb_build_array( \
                                 jsonb_build_object( \
                                     'revision', revision + 1, \
                                     'commitment', $3::jsonb, \
                                     'actual', $5::jsonb, \
                                     'state', 'ready', \
                                     'changedAt', $7 \
                                 ) \
                             ) \
                         WHERE tenant_id = $1 \
                           AND resource_id = $2 \
                           AND allocation_id = $8 \
                           AND state = 'pending'",
                    )
                    .bind(&plan_tenant)
                    .bind(&allocation.resource_id)
                    .bind(&commitment)
                    .bind(&physical)
                    .bind(&actual)
                    .bind(plan_binding_revision)
                    .bind(now)
                    .bind(&allocation.allocation_id)
                    .execute(tx.conn())
                    .await?
                    .rows_affected();
                    if updated == 0 {
                        // If another worker (e.g. background resource_reconcile after the
                        // foreground delay) already committed this exact allocation and
                        // revision, treat it as idempotently ready instead of failing
                        // the caller with Conflict.
                        let already_ready: bool = sqlx::query_scalar(
                            "SELECT EXISTS( \
                                 SELECT 1 \
                                 FROM trellis_platform.resources \
                                 WHERE tenant_id = $1 \
                                   AND resource_id = $2 \
                                   AND allocation_id = $3 \
                                   AND physical_id = $4 \
                                   AND binding_revision = $5 \
                                   AND state = 'ready' \
                             )",
                        )
                        .bind(&plan_tenant)
                        .bind(&allocation.resource_id)
                        .bind(&allocation.allocation_id)
                        .bind(&physical)
                        .bind(plan_binding_revision)
                        .fetch_one(tx.conn())
                        .await?;
                        if !already_ready {
                            return Err(AuthError::Conflict(format!(
                                "resource {} changed while Trellis was preparing it; try again",
                                allocation.resource_id
                            )));
                        }
                        continue;
                    }
                    sqlx::query(
                        "UPDATE trellis_platform.resource_binding_evidence \
                         SET state = 'unavailable' \
                         WHERE tenant_id = $1 \
                           AND binding_id = $2",
                    )
                    .bind(&plan_tenant)
                    .bind(&allocation.resource_id)
                    .execute(tx.conn())
                    .await?;
                    sqlx::query(
                        "INSERT INTO trellis_platform.resource_binding_evidence ( \
                             tenant_id, owner_kind, owner_id, participant_tenant_id, \
                             participant_id, installed_revision, resource_kind, local_name, \
                             binding_id, provider_identity, actual_json, state, materialized_at \
                         ) \
                         VALUES ( \
                             $1, 'deployment', $2, $1, $3, $4, $5, $6, $7, $8, $9, \
                             'available', $10 \
                         ) \
                         ON CONFLICT ( \
                             tenant_id, owner_kind, owner_id, participant_id, \
                             installed_revision, resource_kind, local_name \
                         ) DO UPDATE \
                         SET provider_identity = EXCLUDED.provider_identity, \
                             actual_json = EXCLUDED.actual_json, \
                             state = 'available', \
                             materialized_at = EXCLUDED.materialized_at",
                    )
                    .bind(&plan_tenant)
                    .bind(&plan_deployment)
                    .bind(&plan_participant)
                    .bind(plan_installed_revision)
                    .bind(evidence_kind)
                    .bind(name)
                    .bind(&allocation.resource_id)
                    .bind(&physical)
                    .bind(&actual)
                    .bind(now)
                    .execute(tx.conn())
                    .await?;
                }
                sqlx::query(
                    "UPDATE trellis_platform.deployments \
                     SET binding_json = jsonb_set( \
                         COALESCE(binding_json, '{}'::jsonb), \
                         '{resourceCommitments}', \
                         $2::jsonb, \
                         TRUE \
                     ) \
                     WHERE deployment_id = $1",
                )
                .bind(&plan_deployment)
                .bind(&bindings_value)
                .execute(tx.conn())
                .await?;
                if importing == WhileImporting::Finish {
                    sqlx::query(
                        "UPDATE trellis_platform.deployments \
                         SET importing = FALSE \
                         WHERE deployment_id = $1",
                    )
                    .bind(&plan_deployment)
                    .execute(tx.conn())
                    .await?;
                }
                Ok(Some(bindings))
            })
        })
        .await
}
