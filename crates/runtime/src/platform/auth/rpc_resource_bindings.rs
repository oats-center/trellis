//! Capability-scoped resource evidence for independently deployed runtime roles.

use std::sync::Arc;

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use sha2::{Digest, Sha256};
use trellis_runtime_apis::{
    __types::{CursorPage, CursorPageInfo},
    apis::trellis_auth_v1,
    types::*,
};

use super::postgres::{decode, AuthError, PostgresAuthorizationStore};
use super::rpc::{caller, rpc_error};

pub(super) fn register<P: trellis_rs::generated::ParticipantDescriptor>(
    provider: &mut trellis_auth_v1::Provider<'_, P>,
    store: Arc<PostgresAuthorizationStore>,
) {
    provider.register_resource_bindings_query(move |context, input| {
        let store = store.clone();
        async move {
            caller(&context, None).map_err(rpc_error)?;
            let capability = match &input.kind {
                AuthResourceEvidenceKind::JobQueue => "trellis.auth.v1:bindings.readJobs",
                AuthResourceEvidenceKind::EventConsumer => "trellis.auth.v1:bindings.readEvents",
                _ => return Err(rpc_error(AuthError::Denied)),
            };
            // Both capabilities authorize the same route, not each other's data.
            let authorized = context.request().verified_request().is_some_and(|request| {
                request
                    .authority()
                    .authority()
                    .capabilities
                    .iter()
                    .any(|granted| granted.capability_id == capability)
            });
            if !authorized {
                return Err(rpc_error(AuthError::Denied));
            }
            let limit = input
                .page
                .as_ref()
                .and_then(|page| page.limit)
                .unwrap_or(50) as usize;
            if !(1..=200).contains(&limit) {
                return Err(rpc_error(AuthError::Invalid("invalid page".into())));
            }
            let cursor = input
                .page
                .as_ref()
                .and_then(|page| page.cursor.as_deref())
                .unwrap_or("")
                .to_owned();
            store
                .transaction("rpc_resource_bindings_query", |tx| {
                    let input = input.clone();
                    let cursor = cursor.clone();
                    Box::pin(async move {
                        let projection = match input.instance_id.as_ref() {
                            Some(instance) => Some(
                                super::native_projection::project_instance(
                                    tx.conn(),
                                    &instance.to_string(),
                                    crate::clock::unix_now(),
                                )
                                .await?,
                            ),
                            None => None,
                        };
                        if let Some(projection) = &projection {
                            if input
                                .owner_id
                                .as_ref()
                                .is_some_and(|owner| owner.to_string() != projection.deployment_id)
                                || input.participant_id.as_ref().is_some_and(|participant| {
                                    *participant != projection.participant_id
                                })
                            {
                                return Err(AuthError::Denied);
                            }
                        }
                        let owner_id = input
                            .owner_id
                            .as_ref()
                            .map(ToString::to_string)
                            .or_else(|| {
                                projection
                                    .as_ref()
                                    .map(|projection| projection.deployment_id.clone())
                            });
                        type Row = (
                            String,
                            String,
                            String,
                            i64,
                            String,
                            String,
                            String,
                            Option<serde_json::Value>,
                            Option<serde_json::Value>,
                        );
                        let mut rows: Vec<Row> = sqlx::query_as(
                            "SELECT e.binding_id, e.owner_id, e.participant_id, e.installed_revision, \
                                    e.local_name, e.state, e.provider_identity, e.actual_json, \
                                    CASE \
                                        WHEN e.state = 'available' \
                                         AND r.state = 'ready' \
                                         AND r.binding_revision = d.binding_revision \
                                         AND d.binding_installed_revision = e.installed_revision \
                                         AND d.state = 'active' \
                                        THEN d.binding_json->'resourceCommitments' \
                                        ELSE NULL \
                                    END \
                             FROM trellis_platform.resource_binding_evidence e \
                             LEFT JOIN trellis_platform.deployments d ON d.deployment_id = e.owner_id \
                             LEFT JOIN trellis_platform.resources r \
                               ON r.tenant_id = e.tenant_id AND r.resource_id = e.binding_id \
                             WHERE e.owner_kind = 'deployment' \
                               AND e.resource_kind = $1 \
                               AND e.binding_id > $2 \
                               AND e.actual_json IS NOT NULL \
                               AND ($3::TEXT IS NULL OR e.owner_id = $3) \
                               AND ($4::TEXT IS NULL OR e.participant_id = $4) \
                               AND ($5::TEXT IS NULL OR e.local_name = $5) \
                               AND ($6::TEXT IS NULL OR e.binding_id = $6) \
                             ORDER BY e.binding_id \
                             LIMIT $7",
                        )
                        .bind(input.kind.as_str())
                        .bind(&cursor)
                        .bind(owner_id.as_deref())
                        .bind(input.participant_id.as_deref())
                        .bind(input.local_name.as_deref())
                        .bind(input.resource_id.as_ref().map(|id| id.as_ref()))
                        .bind((limit + 1) as i64)
                        .fetch_all(tx.conn())
                        .await?;
                        let next_cursor = (rows.len() > limit).then(|| rows[limit - 1].0.clone());
                        rows.truncate(limit);
                        let mut items = Vec::with_capacity(rows.len());
                        for (
                            resource_id,
                            owner,
                            participant_id,
                            revision,
                            local_name,
                            state,
                            physical,
                            actual,
                            commitments,
                        ) in rows
                        {
                            if let Some(projection) = &projection {
                                let entries = match &input.kind {
                                    AuthResourceEvidenceKind::JobQueue => projection
                                        .resources
                                        .get("jobs")
                                        .and_then(|jobs| jobs.get("queues")),
                                    AuthResourceEvidenceKind::EventConsumer => {
                                        projection.resources.get("eventConsumers")
                                    }
                                    _ => None,
                                };
                                let has_entry =
                                    entries.is_some_and(|map| map.get(&local_name).is_some());
                                if !has_entry {
                                    continue;
                                }
                            }
                            let actual = actual.ok_or(AuthError::Unavailable)?;
                            let resource_bindings_digest = commitments
                                .map(|value| -> Result<AuthDigest, AuthError> {
                                    let value = if let Some(projection) = &projection {
                                        projection.resources.clone()
                                    } else {
                                        value
                                    };
                                    let canonical = trellis_protocol::canonicalize_json(&value)?;
                                    Ok(URL_SAFE_NO_PAD
                                        .encode(Sha256::digest(canonical.as_bytes()))
                                        .into())
                                })
                                .transpose()?;
                            let (job, event_consumer) = match &input.kind {
                                AuthResourceEvidenceKind::JobQueue => {
                                    let binding: trellis_rs::service::JobsQueueResourceBinding =
                                        serde_json::from_value(actual)?;
                                    let physical: serde_json::Value = decode(&physical)?;
                                    let namespace = physical
                                        .get("namespace")
                                        .and_then(serde_json::Value::as_str)
                                        .ok_or(AuthError::Unavailable)?
                                        .to_owned();
                                    let work_stream = physical
                                        .get("work_stream")
                                        .and_then(serde_json::Value::as_str)
                                        .ok_or(AuthError::Unavailable)?
                                        .to_owned();
                                    (
                                        Some(AuthJobResourceEvidence {
                                            namespace,
                                            work_stream,
                                            consumer: binding.consumer_name,
                                            publish_prefix: binding.publish_prefix,
                                            work_subject: binding.work_subject,
                                            max_deliver: Some(trellis_runtime_apis::Int64(
                                                binding.max_deliver,
                                            )),
                                            default_deadline_ms: binding
                                                .default_deadline_ms
                                                .map(trellis_runtime_apis::Int64),
                                            schedule: binding.schedule.map(|sched| {
                                                AuthJobScheduleEvidence {
                                                    cron: sched.cron,
                                                    timezone: sched.timezone,
                                                    every_ms: sched
                                                        .every_ms
                                                        .map(trellis_runtime_apis::Uint64),
                                                    overlap: sched.overlap,
                                                    misfire: sched.misfire,
                                                    payload: sched.payload,
                                                    extra: Default::default(),
                                                }
                                            }),
                                            extra: Default::default(),
                                        }),
                                        None,
                                    )
                                }
                                AuthResourceEvidenceKind::EventConsumer => {
                                    let binding: trellis_rs::service::EventConsumerResourceBinding =
                                        serde_json::from_value(actual)?;
                                    (
                                        None,
                                        Some(AuthEventConsumerEvidence {
                                            stream: binding.stream,
                                            consumer: binding.consumer_name,
                                            replay_consumer: binding.replay_binding.consumer_name,
                                            filter_subjects: binding.filter_subjects,
                                            extra: Default::default(),
                                        }),
                                    )
                                }
                                _ => return Err(AuthError::Denied),
                            };
                            let rev_u64 =
                                u64::try_from(revision).map_err(|_| AuthError::Unavailable)?;
                            items.push(AuthResourceEvidence {
                                resource_id: resource_id.into(),
                                owner_id: owner.parse().map_err(|_| AuthError::Unavailable)?,
                                participant_id,
                                installed_revision: AuthRevision(rev_u64.into()),
                                local_name,
                                kind: input.kind.clone(),
                                state: serde_json::from_value(state.into())?,
                                resource_bindings_digest,
                                job,
                                event_consumer,
                                extra: Default::default(),
                            });
                        }
                        Ok(CursorPage {
                            items,
                            page: CursorPageInfo { next_cursor },
                        })
                    })
                })
                .await
                .map_err(rpc_error)
        }
    });
}
