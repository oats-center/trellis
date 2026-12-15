//! State representation registration in the existing resource catalog.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use trellis_protocol::SessionBinding;
use trellis_runtime_apis::types::{
    StateRegisterRequest, StateRegisterResponse, StateRegistrationConflict, StateRevision,
};

use super::{postgres::digest, AuthError, Mutation, PostgresAuthorizationStore};

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct StateDeclaration {
    pub(crate) resource_id: String,
    pub(crate) resource_name: String,
    pub(crate) schema: Value,
    pub(crate) representation_version: u32,
    pub(crate) accepted_versions: BTreeMap<u32, Value>,
}

impl PostgresAuthorizationStore {
    pub(crate) fn state_namespace(
        principal: &str,
        binding: &SessionBinding,
        resource_name: &str,
    ) -> Result<(String, Value), AuthError> {
        let namespace = match binding {
            SessionBinding::Browser { client_id, origin } => {
                json!({"kind":"browser","clientId":client_id,"origin":origin})
            }
            SessionBinding::Native { client_id, .. } => {
                json!({"kind":"native","clientId":client_id})
            }
            SessionBinding::Device { participant_id, .. } => {
                json!({"kind":"device","participantId":participant_id})
            }
            SessionBinding::Service { .. }
            | SessionBinding::Http { .. }
            | SessionBinding::Anonymous { .. } => return Err(AuthError::Denied),
        };
        let resource_id = digest(&("trellis.state", principal, &namespace, resource_name))?;
        Ok((resource_id, namespace))
    }

    pub(crate) async fn state_declaration(
        &self,
        resource_id: &str,
    ) -> Result<StateDeclaration, AuthError> {
        let mut conn = self.pool().acquire().await?;
        let declaration: Option<(Value, Option<String>, String)> = sqlx::query_as(
            "SELECT commitment_json, physical_id, allocation_id \
             FROM trellis_platform.resources \
             WHERE tenant_id = $1 \
               AND resource_id = $2 \
               AND kind = 'state' \
               AND state = 'ready'",
        )
        .bind(self.tenant_id())
        .bind(resource_id)
        .fetch_optional(&mut *conn)
        .await?;
        let (commitment, physical, allocation) = declaration
            .ok_or_else(|| AuthError::NotFound(format!("no ready state resource {resource_id}")))?;
        let Some(physical) = physical else {
            return Err(AuthError::Denied);
        };
        if physical != format!("{resource_id}.{allocation}") {
            return Err(AuthError::Denied);
        }
        let mut declaration: StateDeclaration = serde_json::from_value(commitment)?;
        declaration.resource_id = physical;
        Ok(declaration)
    }

    pub(crate) async fn device_state_declaration(
        &self,
        principal: &str,
        binding: &SessionBinding,
        bindings_digest: Option<&str>,
        resource_name: &str,
    ) -> Result<StateDeclaration, AuthError> {
        let SessionBinding::Device {
            deployment_id,
            instance_id,
            participant_id,
        } = binding
        else {
            return Err(AuthError::Denied);
        };
        let mut conn = self.pool().acquire().await?;
        let projection = super::native_projection::project_instance(
            &mut conn,
            instance_id,
            crate::clock::unix_now(),
        )
        .await?;
        let active: bool = sqlx::query_scalar(
            "SELECT EXISTS( \
                 SELECT 1 \
                 FROM trellis_platform.instances \
                 WHERE principal_id = $1 \
                   AND deployment_id = $2 \
                   AND kind = 'device' \
                   AND device_state = 'active' \
             )",
        )
        .bind(principal)
        .bind(deployment_id)
        .fetch_one(&mut *conn)
        .await?;
        if !active
            || projection.principal_id != principal
            || projection.deployment_id != *deployment_id
            || projection.participant_id != *participant_id
        {
            return Err(AuthError::Denied);
        }
        let resources = projection.resources;
        if bindings_digest != Some(digest(&resources)?.as_str()) {
            return Err(AuthError::Denied);
        }
        let resource_id = resources
            .get("state")
            .and_then(|state| state.get(resource_name))
            .and_then(Value::as_str)
            .ok_or(AuthError::Denied)?;
        let commitment: Option<(Value, Option<String>, String)> = sqlx::query_as(
            "SELECT commitment_json, physical_id, allocation_id \
             FROM trellis_platform.resources \
             WHERE tenant_id = $1 \
               AND resource_id = $2 \
               AND owner_kind = 'deployment' \
               AND owner_id = $3 \
               AND participant_id = $4 \
               AND local_name = $5 \
               AND kind = 'state' \
               AND state = 'ready'",
        )
        .bind(&projection.tenant_id)
        .bind(resource_id)
        .bind(deployment_id)
        .bind(participant_id)
        .bind(resource_name)
        .fetch_optional(&mut *conn)
        .await?;
        let (commitment, physical, allocation) = commitment.ok_or(AuthError::Denied)?;
        let Some(physical) = physical else {
            return Err(AuthError::Denied);
        };
        if physical != format!("{resource_id}.{allocation}") {
            return Err(AuthError::Denied);
        }
        let mut declaration: StateDeclaration = serde_json::from_value(commitment)?;
        // The installed schema belongs to the deployment; values belong to this device.
        declaration.resource_id = format!(
            "{physical}.{}",
            Self::state_namespace(principal, binding, resource_name)?.0
        );
        Ok(declaration)
    }

    pub(crate) async fn register_state(
        &self,
        principal: &str,
        binding: &SessionBinding,
        input: &StateRegisterRequest,
        now: i64,
    ) -> Result<Result<StateRegisterResponse, StateRegistrationConflict>, AuthError> {
        if !matches!(
            binding,
            SessionBinding::Browser { .. } | SessionBinding::Native { .. }
        ) {
            return Err(AuthError::Denied);
        }
        let (resource_id, namespace) =
            Self::state_namespace(principal, binding, &input.resource_name.0)?;
        let mut schemas = BTreeMap::new();
        for representation in std::iter::once(&input.representation).chain(&input.accepts) {
            if representation.schema.0.len() > 65_536 || representation.version.0 == 0 {
                return Err(AuthError::Invalid("invalid State representation".into()));
            }
            let schema: Value = serde_json::from_slice(&representation.schema.0)?;
            // User schemas cannot cause remote retrieval during registration or reads.
            let mut pending = vec![&schema];
            while let Some(value) = pending.pop() {
                match value {
                    Value::Object(fields) => {
                        if ["$ref", "$dynamicRef", "$recursiveRef"].iter().any(|key| {
                            fields
                                .get(*key)
                                .and_then(Value::as_str)
                                .is_some_and(|reference| !reference.starts_with('#'))
                        }) {
                            return Err(AuthError::Invalid(
                                "State schemas require local references".into(),
                            ));
                        }
                        pending.extend(fields.values());
                    }
                    Value::Array(values) => pending.extend(values),
                    _ => {}
                }
            }
            jsonschema::validator_for(&schema)
                .map_err(|_| AuthError::Invalid("invalid State schema".into()))?;
            if schemas.insert(representation.version.0, schema).is_some() {
                return Err(AuthError::Invalid(
                    "duplicate State representation version".into(),
                ));
            }
        }
        let schema = schemas
            .remove(&input.representation.version.0)
            .ok_or(AuthError::Unavailable)?;
        let declaration = StateDeclaration {
            resource_id: resource_id.clone(),
            resource_name: input.resource_name.0.clone(),
            schema,
            representation_version: input.representation.version.0,
            accepted_versions: schemas,
        };
        let request_id = input.idempotency_key.to_string();
        trellis_protocol::model::parse_id(
            &request_id,
            &[trellis_protocol::model::IdKind::IdempotencyKey],
        )
        .map_err(|error| AuthError::Invalid(error.to_string()))?;
        let identity = Mutation {
            actor: principal.into(),
            request_id,
            request_digest: digest(&(&namespace, input))?,
            session: None,
        };
        let tenant_id = self.tenant_id().to_string();
        let principal = principal.to_string();
        self.mutate(
            "state.register",
            &identity,
            &(&namespace, input),
            now,
            |tx| {
                let tenant_id = tenant_id.clone();
                let principal = principal.clone();
                let resource_id = resource_id.clone();
                let namespace = namespace.clone();
                let declaration = declaration.clone();
                Box::pin(async move {
                    let existing: Option<(Value, i64, Value)> = sqlx::query_as(
                        "SELECT commitment_json, revision, history_json \
                         FROM trellis_platform.resources \
                         WHERE tenant_id = $1 \
                           AND resource_id = $2 \
                           AND state = 'ready'",
                    )
                    .bind(&tenant_id)
                    .bind(&resource_id)
                    .fetch_optional(tx.conn())
                    .await?;
                    let declaration_value = serde_json::to_value(&declaration)?;
                    if let Some((previous, revision, _)) = &existing {
                        let previous: StateDeclaration = serde_json::from_value(previous.clone())?;
                        if serde_json::to_value(&previous)? == declaration_value {
                            return Ok(Ok(StateRegisterResponse {
                                revision: StateRevision(revision.to_string()),
                                extra: Default::default(),
                            }));
                        }
                    }
                    let history_value: Option<Value> = if let Some((_, _, history)) = &existing {
                        Some(history.clone())
                    } else {
                        sqlx::query_scalar(
                            "SELECT history_json \
                             FROM trellis_platform.resources \
                             WHERE tenant_id = $1 \
                               AND resource_id = $2",
                        )
                        .bind(&tenant_id)
                        .bind(&resource_id)
                        .fetch_optional(tx.conn())
                        .await?
                    };
                    if let Some(entries) = history_value.as_ref().and_then(Value::as_array) {
                        for entry in entries {
                            let Some(commitment) = entry.get("commitment") else {
                                continue;
                            };
                            let previous: StateDeclaration =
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
                    let revision = existing.as_ref().map_or(0i64, |(_, revision, _)| *revision);
                    if input.expected_revision.0 != revision.to_string() {
                        return Ok(Err(StateRegistrationConflict {
                            current_revision: StateRevision(revision.to_string()),
                            extra: Default::default(),
                        }));
                    }
                    let next = revision.checked_add(1).ok_or(AuthError::Unavailable)?;
                    let history_entry = json!({
                        "revision": next,
                        "commitment": declaration_value,
                        "actual": Value::Null,
                        "state": "ready",
                        "changedAt": now,
                    });
                    if existing.is_some() {
                        sqlx::query(
                            "UPDATE trellis_platform.resources \
                             SET commitment_json = $3, \
                                 revision = $4, \
                                 updated_at = $5, \
                                 history_json = history_json || jsonb_build_array($6::jsonb) \
                             WHERE tenant_id = $1 \
                               AND resource_id = $2",
                        )
                        .bind(&tenant_id)
                        .bind(&resource_id)
                        .bind(&declaration_value)
                        .bind(next)
                        .bind(now)
                        .bind(&history_entry)
                        .execute(tx.conn())
                        .await?;
                    } else {
                        let allocation = trellis_protocol::model::IdKind::Allocation.generate();
                        let history_array = Value::Array(vec![history_entry]);
                        sqlx::query(
                            "INSERT INTO trellis_platform.resources ( \
                                 tenant_id, resource_id, allocation_id, owner_kind, owner_id, \
                                 namespace_json, kind, local_name, commitment_json, physical_id, \
                                 state, binding_revision, revision, history_json, \
                                 created_at, updated_at \
                             ) \
                             VALUES ( \
                                 $1, $2, $3, 'user', $4, $5, 'state', $6, $7, $8, \
                                 'ready', 1, 1, $9, $10, $10 \
                             )",
                        )
                        .bind(&tenant_id)
                        .bind(&resource_id)
                        .bind(&allocation)
                        .bind(&principal)
                        .bind(&namespace)
                        .bind(&declaration.resource_name)
                        .bind(&declaration_value)
                        .bind(format!("{resource_id}.{allocation}"))
                        .bind(&history_array)
                        .bind(now)
                        .execute(tx.conn())
                        .await?;
                    }
                    Ok(Ok(StateRegisterResponse {
                        revision: StateRevision(next.to_string()),
                        extra: Default::default(),
                    }))
                })
            },
        )
        .await
    }
}
