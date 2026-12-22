use std::collections::{BTreeMap, BTreeSet};

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use ed25519_dalek::VerifyingKey;
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use sqlx::PgConnection;
use trellis_idl::{
    api_digest, compile_evidence, participant_digest, ActionKind, ActionSelection,
    InteractionDirection, PackageEvidence, ParticipantKind,
};
use trellis_protocol::{model::IdKind, CatalogActionIdentity};

use super::authorization_sessions::ProviderImplementation;
use super::catalog::{action_identity, resolve_api};
use super::policy::capability;
use super::postgres::{
    decode, digest, json, AuthError, Mutation, PgTx, PostgresAuthorizationStore, SYSTEM_TENANT_ID,
};
use super::Administration;

pub(super) const SELF_HEALTH_CAPABILITY: &str = "trellis.health.v1:health.report";
/// Every service and device instance reads its own configuration.
pub(super) const OWN_CONFIG_CAPABILITY: &str = "trellis.auth.v1:config.readOwn";
/// Every service instance may submit its own build as a participant update.
pub(super) const SERVICE_UPDATE_CAPABILITY: &str = "trellis.auth.v1:serviceUpdates.submit";
pub(super) const JOB_HISTORY_CAPABILITY: &str = "trellis.jobs.v1:history.read";
pub(super) const CONSUMER_RUNTIME_CAPABILITY: &str = "trellis.events.v1:replays.process";

/// Consolidated 1:1 deployment binding stored in `trellis_platform.deployments.binding_json`.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct DeploymentBinding {
    #[serde(default)]
    pub(super) provided_apis: Vec<ProviderImplementation>,
    #[serde(default)]
    pub(super) required_capabilities: Vec<String>,
    #[serde(default)]
    pub(super) optional_capabilities: Vec<String>,
    #[serde(default)]
    pub(super) resource_commitments: serde_json::Value,
}

/// Resolves the `tenant_id` owning `(capability_id, identity_generation)` for
/// a deployment's tenant.
async fn capability_tenant_id(
    conn: &mut PgConnection,
    tenant_id: &str,
    capability_id: &str,
    generation: i64,
) -> Result<String, AuthError> {
    sqlx::query_scalar(
        "SELECT tenant_id \
         FROM trellis_platform.capability_identities \
         WHERE capability_id = $1 \
           AND identity_generation = $2 \
           AND tenant_id IN ($3, $4) \
         ORDER BY (tenant_id = $3) DESC \
         LIMIT 1",
    )
    .bind(capability_id)
    .bind(generation)
    .bind(tenant_id)
    .bind(SYSTEM_TENANT_ID)
    .fetch_optional(&mut *conn)
    .await?
    .ok_or(AuthError::Denied)
}

/// The automatically assigned runtime right must never expand into domain actions.
pub(super) async fn native_health_capability(
    conn: &mut PgConnection,
) -> Result<trellis_protocol::CapabilityAuthority, AuthError> {
    let cap = capability(conn, SELF_HEALTH_CAPABILITY).await?;
    let generation =
        i64::try_from(cap.identity_generation.get()).map_err(|_| AuthError::Unavailable)?;
    let row: Option<(String, serde_json::Value)> = sqlx::query_as(
        "SELECT api_id, actions_json \
         FROM trellis_platform.capability_identities \
         WHERE tenant_id = $1 \
           AND capability_id = $2 \
           AND identity_generation = $3",
    )
    .bind(SYSTEM_TENANT_ID)
    .bind(SELF_HEALTH_CAPABILITY)
    .bind(generation)
    .fetch_optional(&mut *conn)
    .await?;
    let (api_id, actions_json) = row.ok_or(AuthError::Denied)?;
    let action = trellis_protocol::CatalogActionIdentity {
        kind: trellis_protocol::ApiSurfaceKind::Event,
        name: "Heartbeat".into(),
        direction: trellis_protocol::PermissionAction::Publish,
    };
    let expected_value = serde_json::to_value(&action)?;
    let expected_key = json(&action)?;
    let Some(entries) = actions_json.as_array() else {
        return Err(AuthError::Denied);
    };
    let matches_only_heartbeat = api_id == "trellis.health@v1"
        && entries.len() == 1
        && (entries[0] == expected_value
            || entries[0].get("action") == Some(&expected_value)
            || entries[0]
                .get("actionKey")
                .and_then(serde_json::Value::as_str)
                == Some(expected_key.as_str()));
    if !matches_only_heartbeat {
        return Err(AuthError::Denied);
    }
    Ok(cap)
}

/// Deployment authoring comes from native source evidence, never reconstructed
/// action schemas. The provisioner supplies resolved runtime resource commitments.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct DeploymentProvisioning {
    pub(crate) evidence: PackageEvidence,
    pub(crate) participant_id: String,
    pub(crate) expected_api_generations: BTreeMap<String, u64>,
    pub(crate) identity_public_key: String,
    pub(crate) resource_commitments: serde_json::Value,
    pub(crate) expires_at: Option<i64>,
}

/// The key ID of a canonical, strong Ed25519 identity public key.
pub(super) fn identity_key_id(public_key: &str) -> Result<String, AuthError> {
    let invalid = || {
        AuthError::Invalid(
            "identity public key must be a base64url-encoded (unpadded) Ed25519 public key".into(),
        )
    };
    let bytes = URL_SAFE_NO_PAD.decode(public_key).map_err(|_| invalid())?;
    let raw: [u8; 32] = bytes.try_into().map_err(|_| invalid())?;
    if VerifyingKey::from_bytes(&raw)
        .map_err(|_| invalid())?
        .is_weak()
        || URL_SAFE_NO_PAD.encode(raw) != public_key
    {
        return Err(invalid());
    }
    Ok(URL_SAFE_NO_PAD.encode(Sha256::digest(raw)))
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct ProvisionedDeployment {
    pub(crate) participant_id: String,
    pub(crate) principal_id: String,
    pub(crate) deployment_id: String,
    pub(crate) instance_id: String,
    pub(crate) identity_key_id: String,
}

struct BuiltinProviderSource {
    participant: String,
    implements: Vec<String>,
    evidence: PackageEvidence,
    participant_digest: String,
    public_key: String,
    key_id: String,
}

impl BuiltinProviderSource {
    fn new(participant: &str, evidence: PackageEvidence, seed: &str) -> Result<Self, AuthError> {
        let graph = compile_evidence(evidence.clone())
            .map_err(|error| AuthError::Invalid(error.to_string()))?;
        let definition = graph
            .root_package()
            .participants()
            .values()
            .find(|definition| definition.identity().as_str() == participant)
            .ok_or_else(|| {
                AuthError::NotFound(format!("the package has no participant {participant}"))
            })?;
        if definition.kind() != ParticipantKind::Service
            || definition.companion().is_some()
            || definition
                .resources()
                .values()
                .any(|resource| !matches!(resource, trellis_idl::ResourceDefinition::Kv { .. }))
        {
            return Err(AuthError::Invalid(
                "built-in startup supports services with native KV declarations, \
                not companions or other resource kinds"
                    .into(),
            ));
        }
        let expected_digest = participant_digest(&graph, definition.identity())
            .map_err(|error| AuthError::Invalid(error.to_string()))?;
        let bytes = URL_SAFE_NO_PAD
            .decode(seed)
            .map_err(|_| AuthError::Denied)?;
        let raw: [u8; 32] = bytes.try_into().map_err(|_| AuthError::Denied)?;
        let public = URL_SAFE_NO_PAD.encode(
            ed25519_dalek::SigningKey::from_bytes(&raw)
                .verifying_key()
                .as_bytes(),
        );
        let key_id = URL_SAFE_NO_PAD.encode(Sha256::digest(
            URL_SAFE_NO_PAD
                .decode(&public)
                .map_err(|_| AuthError::Denied)?,
        ));
        Ok(Self {
            participant: participant.into(),
            implements: definition
                .implements()
                .iter()
                .map(ToString::to_string)
                .collect(),
            evidence,
            participant_digest: expected_digest,
            public_key: public,
            key_id,
        })
    }

    /// The built-in's current identity. `Conflict` means it is installed at a
    /// different build than this binary ships.
    async fn lookup(
        &self,
        conn: &mut PgConnection,
        now: i64,
    ) -> Result<ProvisionedDeployment, AuthError> {
        type BuiltinLookupRow = (
            String,
            String,
            String,
            String,
            Option<String>,
            String,
            i64,
            Option<i64>,
            String,
        );
        let row: Option<BuiltinLookupRow> = sqlx::query_as(
            "SELECT i.principal_id, i.deployment_id, i.instance_id, i.participant_id, \
                    i.identity_state, d.state, i.installed_revision, \
                    d.binding_installed_revision, s.participant_digest \
             FROM trellis_platform.instances i \
             JOIN trellis_platform.deployments d ON d.deployment_id = i.deployment_id \
             JOIN trellis_platform.installed_participants s \
               ON s.tenant_id = d.tenant_id \
              AND s.participant_id = i.participant_id \
              AND s.revision = i.installed_revision \
             JOIN trellis_platform.principals a ON a.principal_id = i.principal_id \
             WHERE i.identity_key_id = $1 \
               AND i.identity_public_key = $2 \
               AND a.state = 'active' \
               AND i.state = 'active' \
               AND d.participant_id = i.participant_id \
               AND (d.expires_at IS NULL OR d.expires_at > $3)",
        )
        .bind(&self.key_id)
        .bind(&self.public_key)
        .bind(now)
        .fetch_optional(&mut *conn)
        .await?;
        if let Some((
            principal_id,
            deployment_id,
            instance_id,
            participant,
            identity_state,
            deployment_state,
            revision,
            bound_revision,
            installed_digest,
        )) = row
        {
            if participant != self.participant
                || identity_state.as_deref() != Some("active")
                || deployment_state != "active"
                || Some(revision) != bound_revision
            {
                return Err(AuthError::Denied);
            }
            if installed_digest != self.participant_digest {
                return Err(AuthError::Conflict(format!(
                    "built-in service {} changed since it was installed",
                    self.participant
                )));
            }
            return Ok(ProvisionedDeployment {
                participant_id: participant,
                principal_id,
                deployment_id,
                instance_id,
                identity_key_id: self.key_id.clone(),
            });
        }
        let known: bool = sqlx::query_scalar(
            "SELECT EXISTS( \
                 SELECT 1 FROM trellis_platform.instances WHERE identity_key_id = $1 \
             )",
        )
        .bind(&self.key_id)
        .fetch_one(&mut *conn)
        .await?;
        Err(if known {
            AuthError::Denied
        } else {
            AuthError::NotFound(format!(
                "built-in service {} is not installed",
                self.participant
            ))
        })
    }
}

impl PostgresAuthorizationStore {
    /// Lease-owning host startup installs the bundled native provider through
    /// ordinary catalog acceptance and deployment approval. Existing identities
    /// are checked, never re-enabled or reassigned by startup.
    pub(crate) async fn initialize_builtin_provider<
        C: trellis_rs::generated::ParticipantDescriptor,
    >(
        &self,
        seed: &str,
        now: i64,
    ) -> Result<ProvisionedDeployment, AuthError> {
        C::validate().map_err(|error| AuthError::Invalid(error.to_string()))?;
        let evidence = serde_json::from_value(serde_json::to_value(C::package_evidence())?)?;
        self.initialize_builtin(C::ID, evidence, seed, now).await
    }

    /// Builds for each built-in this server starts, as
    /// `(participant, evidence, identity seed)`, in the order it starts them.
    pub(crate) async fn check_builtin_upgrades(
        &self,
        builtins: Vec<(String, PackageEvidence, String)>,
        now: i64,
    ) -> Result<(), AuthError> {
        // Startup commits each built-in on its own. Trying every upgrade
        // first, in one transaction that's rolled back, means a later built-in
        // this release can't take leaves the earlier ones untouched too, so
        // the previous server still starts.
        self.rehearse(|tx| {
            Box::pin(async move {
                for (participant, evidence, seed) in builtins {
                    let source = BuiltinProviderSource::new(&participant, evidence, &seed)?;
                    self.existing_builtin(tx, &source, &participant, now)
                        .await?;
                }
                Ok(())
            })
        })
        .await
    }

    /// The installed built-in `source` names, upgraded to its build when the
    /// server's build changed it. `None` before it's installed.
    async fn existing_builtin(
        &self,
        tx: &mut PgTx<'_>,
        source: &BuiltinProviderSource,
        participant: &str,
        now: i64,
    ) -> Result<Option<ProvisionedDeployment>, AuthError> {
        let admin: Option<String> = sqlx::query_scalar(
            "SELECT bootstrap_admin_principal_id \
             FROM trellis_platform.installation \
             WHERE id = 1",
        )
        .fetch_optional(tx.conn())
        .await?
        .flatten();
        let admin = admin.ok_or(AuthError::Denied)?;
        Self::require_administration(tx.conn(), &admin, Administration::ManagePrincipals).await?;
        match source.lookup(tx.conn(), now).await {
            Ok(existing) => Ok(Some(existing)),
            Err(AuthError::NotFound(_)) => Ok(None),
            Err(AuthError::Conflict(_)) => {
                // The operator chose this build by upgrading the server,
                // so it needs no approval; an incompatible API still fails.
                let upgrade_result = super::service_updates::upgrade_builtin(
                    tx,
                    self,
                    &admin,
                    &source.key_id,
                    &source.evidence,
                    participant,
                    now,
                )
                .await;
                if let Err(error) = upgrade_result {
                    return Err(match error {
                        AuthError::Invalid(reason) => {
                            // The installed build's package names the server
                            // release that installed it.
                            let installed =
                                installed_root_package_version(tx.conn(), &source.key_id)
                                    .await
                                    .ok()
                                    .flatten();
                            let release = env!("CARGO_PKG_VERSION");
                            AuthError::Invalid(match installed {
                                Some(installed) => format!(
                                    "Trellis {release} can't upgrade the installation's built-in \
                                    {participant}, installed by Trellis {installed}: {reason}. \
                                    Start it with Trellis {installed}, or create a new installation"
                                ),
                                None => format!(
                                    "Trellis {release} can't upgrade the installation's built-in \
                                    {participant}: {reason}. Start it with the server version \
                                    that created it, or create a new installation"
                                ),
                            })
                        }
                        error => error,
                    });
                }
                source.lookup(tx.conn(), now).await.map(Some)
            }
            Err(error) => Err(error),
        }
    }

    /// Startup of the built-in `participant` as `evidence` declares it. A
    /// server upgrade that changed it installs the new build as the
    /// deployment's next revision, as an applied service update would.
    pub(super) async fn initialize_builtin(
        &self,
        participant: &str,
        evidence: PackageEvidence,
        seed: &str,
        now: i64,
    ) -> Result<ProvisionedDeployment, AuthError> {
        let source = BuiltinProviderSource::new(participant, evidence, seed)?;
        let existing = self
            .transaction("initialize_builtin_existing", |tx| {
                let source = &source;
                Box::pin(async move { self.existing_builtin(tx, source, participant, now).await })
            })
            .await?;
        if let Some(existing) = existing {
            return Ok(existing);
        }
        let admin: String = sqlx::query_scalar(
            "SELECT bootstrap_admin_principal_id \
             FROM trellis_platform.installation \
             WHERE id = 1",
        )
        .fetch_optional(self.pool())
        .await?
        .flatten()
        .ok_or(AuthError::Denied)?;
        let mut expected_api_generations = BTreeMap::new();
        for api in &source.implements {
            match self.current_catalog(api).await {
                Ok(catalog) => {
                    expected_api_generations.insert(api.clone(), catalog.generation.get());
                }
                Err(AuthError::NotFound(_)) => {
                    let review = self
                        .review_api(&admin, source.evidence.clone(), api, now)
                        .await?;
                    let acceptance = super::catalog::ApiAcceptance {
                        review_id: review.review_id.clone(),
                        reviewed_digest: review.definition_digest,
                        force: false,
                        acknowledge_breakage: false,
                        confirm_consent_meanings: false,
                        materially_changed: vec![],
                        policy_edits: vec![],
                    };
                    let command = Mutation {
                        actor: admin.clone(),
                        request_id: review.review_id,
                        request_digest: digest(&acceptance)?,
                        session: None,
                    };
                    let catalog = self.accept_api(&command, &acceptance, now).await?;
                    expected_api_generations.insert(api.clone(), catalog.generation.get());
                }
                Err(error) => return Err(error),
            }
        }
        let input = DeploymentProvisioning {
            evidence: source.evidence.clone(),
            participant_id: participant.into(),
            expected_api_generations,
            identity_public_key: source.public_key.clone(),
            resource_commitments: serde_json::json!({}),
            expires_at: None,
        };
        // These are pending commitments, not an empty admitted binding. The
        // declaration-derived materializer must commit actual resources before CONNECT.
        let request_hash = Sha256::digest(format!(
            "builtin:{}:{}",
            self.settings.instance_id, participant
        ));
        let mut request_bytes = [0; 16];
        request_bytes.copy_from_slice(&request_hash[..16]);
        let provisioned = self
            .provision_deployment(
                &Mutation {
                    actor: admin,
                    request_id: format!(
                        "{}{}",
                        IdKind::Request.prefix(),
                        ulid::Ulid::from_bytes(request_bytes)
                    ),
                    request_digest: digest(&input)?,
                    session: None,
                },
                &input,
                now,
            )
            .await?;
        // Ordinary mutation replay returns its historical result. Startup may
        // only use it if the provisioned identity still exists and is active.
        let mut conn = self.pool().acquire().await?;
        let current = source.lookup(&mut conn, now).await?;
        if current.principal_id != provisioned.principal_id
            || current.deployment_id != provisioned.deployment_id
            || current.instance_id != provisioned.instance_id
        {
            return Err(AuthError::Denied);
        }
        Ok(current)
    }

    /// Trusted provisioning and Runtime startup use the same native participant
    /// installation and compiler as every other service/device identity.
    pub(crate) async fn provision_deployment(
        &self,
        mutation: &Mutation,
        input: &DeploymentProvisioning,
        now: i64,
    ) -> Result<ProvisionedDeployment, AuthError> {
        let store_tenant = self.tenant_id();
        self.mutate("deployment.provision", mutation, input, now, |tx| {
            Box::pin(async move {
                Self::require_administration(
                    tx.conn(),
                    &mutation.actor,
                    Administration::ManagePrincipals,
                )
                .await?;
                let title = {
                    let graph = compile_evidence(input.evidence.clone())
                        .map_err(|error| AuthError::Invalid(error.to_string()))?;
                    graph
                        .root_package()
                        .participants()
                        .values()
                        .find(|participant| participant.identity().as_str() == input.participant_id)
                        .ok_or_else(|| {
                            AuthError::NotFound(format!(
                                "the package has no participant {}",
                                input.participant_id
                            ))
                        })?
                        .name()
                        .to_owned()
                };
                let deployment = Self::install_deployment_in_transaction(
                    tx,
                    store_tenant,
                    &mutation.actor,
                    input,
                    None,
                    &title,
                    now,
                )
                .await?;
                Self::provision_instance_in_transaction(
                    tx,
                    &deployment,
                    Some(&input.identity_public_key),
                    &title,
                    None,
                    now,
                )
                .await
            })
        })
        .await
    }

    /// Install native participant evidence and bind a deployment without creating
    /// a principal or allocating resources. Resource producers commit actual
    /// bindings separately before the credential can be admitted.
    pub(super) async fn install_deployment_in_transaction(
        tx: &mut PgTx<'_>,
        default_tenant_id: &str,
        actor: &str,
        input: &DeploymentProvisioning,
        existing: Option<&str>,
        title: &str,
        now: i64,
    ) -> Result<String, AuthError> {
        if title.trim().is_empty() {
            return Err(AuthError::Invalid("deployment title is required".into()));
        }
        struct ExtractedCompanion {
            request_id: String,
            optional: bool,
            required: Vec<String>,
            optional_caps: Vec<String>,
        }
        struct ExtractedInstall {
            participant_digest: String,
            needs_digest: String,
            required: Vec<String>,
            optional: Vec<String>,
            kind: &'static str,
            implements: Vec<(String, String, Vec<CatalogActionIdentity>)>,
            uses: Vec<String>,
            companion: Option<ExtractedCompanion>,
            kv_resources: Vec<(String, u64, u64)>,
            resource_identities: BTreeSet<(String, String)>,
            has_consumer_or_webhook: bool,
        }
        let extracted = {
            let graph = compile_evidence(input.evidence.clone())
                .map_err(|error| AuthError::Invalid(error.to_string()))?;
            let participant = graph
                .root_package()
                .participants()
                .values()
                .find(|participant| participant.identity().as_str() == input.participant_id)
                .ok_or_else(|| {
                    AuthError::NotFound(format!(
                        "the package has no participant {}",
                        input.participant_id
                    ))
                })?;
            let needs = graph
                .participant_needs(participant.identity())
                .ok_or_else(|| {
                    AuthError::NotFound(format!(
                        "the package has no participant {}",
                        input.participant_id
                    ))
                })?;
            let participant_digest = participant_digest(&graph, participant.identity())
                .map_err(|error| AuthError::Invalid(error.to_string()))?;
            let required: Vec<String> = needs
                .required_capabilities()
                .iter()
                .map(ToString::to_string)
                .collect();
            let optional: Vec<String> = needs
                .optional_capabilities()
                .iter()
                .map(ToString::to_string)
                .collect();
            let kind = match participant.kind() {
                ParticipantKind::Service => "service",
                ParticipantKind::Device => "device",
            };
            let mut implements = Vec::new();
            for api in participant.implements() {
                let implementation = graph
                    .api(api)
                    .ok_or_else(|| AuthError::NotFound(format!("no API {api} in the package")))?;
                let implemented_actions = implementation
                    .definition()
                    .actions()
                    .keys()
                    .flat_map(|identity| {
                        action_identity(&ActionSelection {
                            action: identity.clone(),
                            direction: match identity.kind {
                                ActionKind::Rpc => InteractionDirection::Call,
                                ActionKind::Operation => InteractionDirection::Invoke,
                                ActionKind::Event | ActionKind::Broadcast => {
                                    InteractionDirection::Publish
                                }
                                ActionKind::Live => InteractionDirection::Subscribe,
                            },
                        })
                    })
                    .collect();
                let impl_digest = api_digest(&graph, api)
                    .map_err(|error| AuthError::Invalid(error.to_string()))?;
                implements.push((api.to_string(), impl_digest, implemented_actions));
            }
            let uses: Vec<String> = participant.uses().keys().map(ToString::to_string).collect();
            let companion = if let Some(companion) = participant.companion() {
                let request = graph
                    .packages()
                    .values()
                    .find_map(|package| package.app_requests().get(&companion.request))
                    .ok_or_else(|| {
                        AuthError::NotFound(format!(
                            "the package has no app request {}",
                            companion.request
                        ))
                    })?;
                if request.kind() != trellis_idl::AppKind::Native {
                    return Err(AuthError::Invalid(
                        "device companions require a native OAuth request".into(),
                    ));
                }
                let mut companion_required: Vec<_> = request
                    .uses()
                    .values()
                    .flat_map(|selection| selection.required_capabilities.iter())
                    .map(ToString::to_string)
                    .collect();
                if !request.states().is_empty() {
                    companion_required.extend(
                        [
                            "trellis.state.v1:values.read",
                            "trellis.state.v1:values.write",
                            "trellis.state.v1:values.delete",
                        ]
                        .map(str::to_owned),
                    );
                    companion_required.sort();
                    companion_required.dedup();
                }
                let companion_optional: Vec<_> = request
                    .uses()
                    .values()
                    .flat_map(|selection| selection.optional_capabilities.iter())
                    .map(ToString::to_string)
                    .collect();
                Some(ExtractedCompanion {
                    request_id: companion.request.to_string(),
                    optional: companion.optional,
                    required: companion_required,
                    optional_caps: companion_optional,
                })
            } else {
                None
            };
            let mut kv_resources = Vec::new();
            let mut resource_identities = BTreeSet::new();
            let mut has_consumer_or_webhook = false;
            for (name, definition) in participant.resources() {
                let rkind = match definition {
                    trellis_idl::ResourceDefinition::Kv {
                        history, ttl_ms, ..
                    } => {
                        kv_resources.push((name.to_string(), *history, *ttl_ms));
                        "kv"
                    }
                    trellis_idl::ResourceDefinition::Store { .. } => "store",
                    trellis_idl::ResourceDefinition::Consumer { .. } => {
                        has_consumer_or_webhook = true;
                        "consumer"
                    }
                    trellis_idl::ResourceDefinition::Webhook { .. } => {
                        has_consumer_or_webhook = true;
                        "webhook"
                    }
                    trellis_idl::ResourceDefinition::Job { .. } => "job",
                    trellis_idl::ResourceDefinition::State { .. } => "state",
                };
                resource_identities.insert((rkind.to_owned(), name.to_string()));
            }
            ExtractedInstall {
                participant_digest,
                needs_digest: needs.digest().to_owned(),
                required,
                optional,
                kind,
                implements,
                uses,
                companion,
                kv_resources,
                resource_identities,
                has_consumer_or_webhook,
            }
        };
        let ExtractedInstall {
            participant_digest,
            needs_digest,
            required,
            optional,
            kind,
            implements,
            uses,
            companion,
            kv_resources,
            resource_identities,
            has_consumer_or_webhook,
        } = extracted;
        // Deploying a participant that selects administration changes who
        // holds it, which takes `trellis.auth.v1:platform.manage`.
        let all_caps: Vec<&str> = required
            .iter()
            .chain(&optional)
            .map(String::as_str)
            .collect();
        Self::require_platform_for(tx.conn(), actor, all_caps).await?;
        if input.expires_at.is_some_and(|expiry| expiry <= now)
            || !input.resource_commitments.is_object()
        {
            return Err(AuthError::Denied);
        }
        let tenant_id: String = if let Some(deployment) = existing {
            sqlx::query_scalar(
                "SELECT tenant_id FROM trellis_platform.deployments WHERE deployment_id = $1",
            )
            .bind(deployment)
            .fetch_optional(tx.conn())
            .await?
            .ok_or_else(|| AuthError::NotFound(format!("no deployment {deployment}")))?
        } else if super::tenants::is_system_participant(&input.participant_id) {
            SYSTEM_TENANT_ID.to_owned()
        } else {
            default_tenant_id.to_owned()
        };
        let mut accepted_for_check = Vec::new();
        let mut provided = Vec::new();
        for (api, implementation_digest, implemented_actions) in implements {
            let row: Option<(i64, String)> = sqlx::query_as(
                "SELECT generation, definition_json \
                 FROM trellis_platform.accepted_apis \
                 WHERE api_id = $1 \
                   AND tenant_id IN ($2, $3) \
                 ORDER BY (tenant_id = $2) DESC \
                 LIMIT 1",
            )
            .bind(&api)
            .bind(&tenant_id)
            .bind(SYSTEM_TENANT_ID)
            .fetch_optional(tx.conn())
            .await?;
            let (generation, accepted_json) = row.ok_or(AuthError::Denied)?;
            let generation = u64::try_from(generation).map_err(|_| AuthError::Unavailable)?;
            if input.expected_api_generations.get(api.as_str()) != Some(&generation) {
                return Err(AuthError::Conflict(format!(
                    "API {api} is at generation {generation} now; reload and try again"
                )));
            }
            accepted_for_check.push((api.clone(), accepted_json));
            provided.push(ProviderImplementation {
                api_id: api,
                generation,
                implementation_digest,
                implemented_actions,
            });
        }
        if !accepted_for_check.is_empty() {
            let graph = compile_evidence(input.evidence.clone())
                .map_err(|error| AuthError::Invalid(error.to_string()))?;
            for (api, accepted_json) in accepted_for_check {
                let accepted = compile_evidence(decode(&accepted_json)?)
                    .map_err(|error| AuthError::Invalid(error.to_string()))?;
                let implementation = resolve_api(&graph, &api)?;
                let accepted = resolve_api(&accepted, &api)?;
                if !trellis_idl::compare_implementation(implementation, accepted).compatible {
                    return Err(AuthError::Denied);
                }
            }
        }
        if input.expected_api_generations.len() != provided.len() {
            return Err(AuthError::Invalid(format!(
                "the expected API generations name APIs participant {} doesn't implement",
                input.participant_id
            )));
        }
        // Its permissions only exist once each API it uses is accepted.
        let mut unaccepted = Vec::new();
        for api in uses {
            let accepted: bool = sqlx::query_scalar(
                "SELECT EXISTS( \
                     SELECT 1 \
                     FROM trellis_platform.accepted_apis \
                     WHERE api_id = $1 \
                       AND tenant_id IN ($2, $3) \
                 )",
            )
            .bind(&api)
            .bind(&tenant_id)
            .bind(SYSTEM_TENANT_ID)
            .fetch_one(tx.conn())
            .await?;
            if !accepted {
                unaccepted.push(api);
            }
        }
        if !unaccepted.is_empty() {
            return Err(AuthError::Invalid(format!(
                "This deployment uses {} {}, which {} not accepted; review and accept {} before deploying",
                if unaccepted.len() == 1 { "API" } else { "APIs" },
                unaccepted.join(", "),
                if unaccepted.len() == 1 { "is" } else { "are" },
                if unaccepted.len() == 1 { "it" } else { "them" },
            )));
        }
        for requested in required.iter().chain(&optional) {
            capability(tx.conn(), requested).await?;
        }
        for package in &input.evidence.packages {
            sqlx::query(
                "INSERT INTO trellis_platform.package_evidence (tenant_id, package_digest, accepted_at) \
                 VALUES ($1, $2, $3) \
                 ON CONFLICT (tenant_id, package_digest) DO NOTHING",
            )
            .bind(&tenant_id)
            .bind(&package.digest)
            .bind(now)
            .execute(tx.conn())
            .await?;
        }
        let evidence_digest = digest(&input.evidence)?;
        let evidence_canonical = json(&input.evidence)?;
        sqlx::query(
            "INSERT INTO trellis_platform.package_evidence ( \
                 tenant_id, package_digest, accepted_at, documents_json \
             ) \
             VALUES ( \
                 $1, $2, $3, \
                 jsonb_build_object($4::text, jsonb_build_object('evidenceJson', $5::text, 'createdAt', $3)) \
             ) \
             ON CONFLICT (tenant_id, package_digest) DO UPDATE \
             SET documents_json = CASE \
                 WHEN trellis_platform.package_evidence.documents_json ? $4 \
                     THEN trellis_platform.package_evidence.documents_json \
                 ELSE trellis_platform.package_evidence.documents_json || \
                     jsonb_build_object($4::text, jsonb_build_object('evidenceJson', $5::text, 'createdAt', $3)) \
             END",
        )
        .bind(&tenant_id)
        .bind(&input.evidence.root_digest)
        .bind(now)
        .bind(&evidence_digest)
        .bind(&evidence_canonical)
        .execute(tx.conn())
        .await?;
        let unchanged: Option<i64> = if let Some(deployment) = existing {
            sqlx::query_scalar(
                "SELECT binding_installed_revision \
                 FROM trellis_platform.deployments \
                 WHERE deployment_id = $1 \
                   AND implementation_digest = $2",
            )
            .bind(deployment)
            .bind(&participant_digest)
            .fetch_optional(tx.conn())
            .await?
            .flatten()
        } else {
            None
        };
        let revision: i64 = match unchanged {
            Some(revision) => revision,
            None => {
                sqlx::query_scalar(
                    "SELECT COALESCE(MAX(revision), 0) + 1 \
                 FROM trellis_platform.installed_participants \
                 WHERE tenant_id = $1 \
                   AND participant_id = $2",
                )
                .bind(&tenant_id)
                .bind(&input.participant_id)
                .fetch_one(tx.conn())
                .await?
            }
        };
        if unchanged.is_none() {
            let companion_request = companion.as_ref().map(|c| c.request_id.as_str());
            let companion_kind = companion_request.map(|_| "native");
            sqlx::query(
                "INSERT INTO trellis_platform.installed_participants ( \
                     tenant_id, participant_id, revision, participant_kind, \
                     participant_digest, needs_digest, package_digest, evidence_digest, \
                     participant_path, companion_required, projection_json, installed_at, \
                     companion_request_id, companion_request_kind \
                 ) \
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $2, $9, $10, $11, $12, $13)",
            )
            .bind(&tenant_id)
            .bind(&input.participant_id)
            .bind(revision)
            .bind(kind)
            .bind(&participant_digest)
            .bind(&needs_digest)
            .bind(&input.evidence.root_digest)
            .bind(&evidence_digest)
            .bind(companion.as_ref().is_some_and(|c| !c.optional))
            .bind(&evidence_canonical)
            .bind(now)
            .bind(companion_request)
            .bind(companion_kind)
            .execute(tx.conn())
            .await?;
        }
        let deployment_id = existing.map(str::to_owned).unwrap_or_else(|| {
            if kind == "device" {
                IdKind::DeviceDeployment.generate()
            } else {
                IdKind::ServiceDeployment.generate()
            }
        });
        if let Some(companion) = companion {
            for name in companion.required.iter().chain(&companion.optional_caps) {
                capability(tx.conn(), name).await?;
            }
            let client = format!("trellis.device.{deployment_id}.companion");
            let metadata = serde_json::json!({
                "grant_types": ["urn:ietf:params:oauth:grant-type:device_code", "refresh_token"],
                "trellis_companion": {
                    "deploymentId": deployment_id,
                    "requestId": companion.request_id,
                    "required": companion.required,
                    "optional": companion.optional_caps,
                    "participantDigest": participant_digest
                }
            });
            // This registration is derived from the accepted deployment, not
            // caller-supplied OAuth metadata. It grants no user authority.
            sqlx::query(
                "INSERT INTO trellis_platform.oauth_clients ( \
                     client_id, tenant_id, kind, display_name, redirect_uris_json, \
                     development, implied_capabilities_json, metadata_json, state, \
                     revision, created_at, updated_at \
                 ) \
                 VALUES ($1, $2, 'native', $3, '[]'::jsonb, FALSE, '[]'::jsonb, $4, 'active', 1, $5, $5) \
                 ON CONFLICT (client_id) DO UPDATE \
                 SET metadata_json = EXCLUDED.metadata_json, \
                     display_name = EXCLUDED.display_name, \
                     revision = trellis_platform.oauth_clients.revision + 1, \
                     updated_at = EXCLUDED.updated_at \
                 WHERE trellis_platform.oauth_clients.metadata_json != EXCLUDED.metadata_json",
            )
            .bind(&client)
            .bind(&tenant_id)
            .bind(format!("{title} companion"))
            .bind(&metadata)
            .bind(now)
            .execute(tx.conn())
            .await?;
            tx.mark_clients_changed();
        }
        for (name, history, ttl_ms) in kv_resources {
            let saved: Option<serde_json::Value> = sqlx::query_scalar(
                "SELECT commitment_json \
                 FROM trellis_platform.resources \
                 WHERE tenant_id = $1 \
                   AND owner_kind = 'deployment' \
                   AND owner_id = $2 \
                   AND participant_id = $3 \
                   AND kind = 'kv' \
                   AND local_name = $4",
            )
            .bind(&tenant_id)
            .bind(&deployment_id)
            .bind(&input.participant_id)
            .bind(&name)
            .fetch_optional(tx.conn())
            .await?;
            if let Some(saved) = saved {
                let old_history = saved["history"].as_u64().ok_or(AuthError::Unavailable)?;
                let old_ttl = saved["ttl_ms"].as_u64().ok_or(AuthError::Unavailable)?;
                if history < old_history || (ttl_ms != 0 && (old_ttl == 0 || ttl_ms < old_ttl)) {
                    return Err(AuthError::Invalid("potential_data_loss".into()));
                }
            }
        }
        super::resources::detach_deployment_resources(
            tx.conn(),
            &deployment_id,
            &resource_identities,
            now,
        )
        .await?;
        let mut resource_commitments = input.resource_commitments.clone();
        if let Some(kv) = resource_commitments
            .get_mut("kv")
            .and_then(serde_json::Value::as_object_mut)
        {
            kv.retain(|name, _| resource_identities.contains(&("kv".to_owned(), name.clone())));
        }
        let binding_json = serde_json::to_value(DeploymentBinding {
            provided_apis: provided,
            required_capabilities: required,
            optional_capabilities: optional,
            resource_commitments,
        })?;
        if existing.is_none() {
            sqlx::query(
                "INSERT INTO trellis_platform.deployments ( \
                     deployment_id, tenant_id, title, participant_id, participant_kind, \
                     state, expires_at, binding_installed_revision, implementation_digest, \
                     binding_json, binding_revision \
                 ) \
                 VALUES ($1, $2, $3, $4, $5, 'active', $6, $7, $8, $9, 1)",
            )
            .bind(&deployment_id)
            .bind(&tenant_id)
            .bind(title)
            .bind(&input.participant_id)
            .bind(kind)
            .bind(input.expires_at)
            .bind(revision)
            .bind(&participant_digest)
            .bind(&binding_json)
            .execute(tx.conn())
            .await?;
        } else {
            sqlx::query(
                "UPDATE trellis_platform.deployments \
                 SET binding_installed_revision = $2, \
                     implementation_digest = $3, \
                     binding_json = $4, \
                     binding_revision = COALESCE(binding_revision, 0) + 1 \
                 WHERE deployment_id = $1",
            )
            .bind(&deployment_id)
            .bind(revision)
            .bind(&participant_digest)
            .bind(&binding_json)
            .execute(tx.conn())
            .await?;
        }
        if unchanged.is_some() {
            // Identical declarations retain the same allocations. Carry only
            // ready evidence verified at the immediately preceding binding;
            // changed, pending, detached, or already stale evidence stays fenced.
            sqlx::query(
                "UPDATE trellis_platform.resources \
                 SET binding_revision = binding_revision + 1 \
                 WHERE tenant_id = $1 \
                   AND owner_kind = 'deployment' \
                   AND owner_id = $2 \
                   AND state = 'ready' \
                   AND binding_revision = ( \
                       SELECT binding_revision - 1 \
                       FROM trellis_platform.deployments \
                       WHERE deployment_id = $2 \
                   )",
            )
            .bind(&tenant_id)
            .bind(&deployment_id)
            .execute(tx.conn())
            .await?;
        }
        if kind == "service" && has_consumer_or_webhook {
            let cap = capability(tx.conn(), CONSUMER_RUNTIME_CAPABILITY).await?;
            let cap_gen =
                i64::try_from(cap.identity_generation.get()).map_err(|_| AuthError::Unavailable)?;
            let cap_tenant =
                capability_tenant_id(tx.conn(), &tenant_id, CONSUMER_RUNTIME_CAPABILITY, cap_gen)
                    .await?;
            let principals: Vec<String> = sqlx::query_scalar(
                "SELECT principal_id FROM trellis_platform.instances WHERE deployment_id = $1",
            )
            .bind(&deployment_id)
            .fetch_all(tx.conn())
            .await?;
            for principal in principals {
                sqlx::query(
                    "INSERT INTO trellis_platform.direct_capabilities ( \
                         grant_id, tenant_id, principal_id, capability_tenant_id, \
                         capability_id, capability_generation, revision, expires_at, created_at \
                     ) \
                     VALUES ($1, $2, $3, $4, $5, $6, 1, $7, $8) \
                     ON CONFLICT ( \
                         tenant_id, principal_id, capability_tenant_id, \
                         capability_id, capability_generation \
                     ) DO NOTHING",
                )
                .bind(IdKind::Grant.generate())
                .bind(&tenant_id)
                .bind(&principal)
                .bind(&cap_tenant)
                .bind(CONSUMER_RUNTIME_CAPABILITY)
                .bind(cap_gen)
                .bind(input.expires_at)
                .bind(now)
                .execute(tx.conn())
                .await?;
            }
        }
        announce_providers(tx, &deployment_id, now).await?;
        Ok(deployment_id)
    }

    /// Provision one immutable credential/principal/instance aggregate against
    /// the exact installed deployment revision and approved capability selection.
    /// `identity` gives the principal and instance their IDs, as an import
    /// keeps them; without it both are new.
    pub(super) async fn provision_instance_in_transaction(
        tx: &mut PgTx<'_>,
        deployment: &str,
        public_key: Option<&str>,
        title: &str,
        identity: Option<(&str, &str)>,
        now: i64,
    ) -> Result<ProvisionedDeployment, AuthError> {
        if title.trim().is_empty() {
            return Err(AuthError::Invalid("instance title is required".into()));
        }
        let identity_key_id = public_key.map(identity_key_id).transpose()?;
        type DeploymentProvisionRow = (
            String,
            String,
            String,
            Option<i64>,
            Option<serde_json::Value>,
            Option<i64>,
        );
        let row: Option<DeploymentProvisionRow> = sqlx::query_as(
            "SELECT tenant_id, participant_id, participant_kind, \
                    binding_installed_revision, binding_json, expires_at \
             FROM trellis_platform.deployments \
             WHERE deployment_id = $1 \
               AND state = 'active' \
               AND (expires_at IS NULL OR expires_at > $2)",
        )
        .bind(deployment)
        .bind(now)
        .fetch_optional(tx.conn())
        .await?;
        let (tenant_id, participant, kind, revision, binding_json, expiry) =
            row.ok_or(AuthError::Denied)?;
        let revision = revision.ok_or(AuthError::Denied)?;
        let binding: DeploymentBinding =
            serde_json::from_value(binding_json.ok_or(AuthError::Denied)?)?;
        let mut required = binding.required_capabilities;
        if kind == "service" || kind == "device" {
            let evidence: String = sqlx::query_scalar(
                "SELECT projection_json \
                 FROM trellis_platform.installed_participants \
                 WHERE tenant_id = $1 \
                   AND participant_id = $2 \
                   AND revision = $3",
            )
            .bind(&tenant_id)
            .bind(&participant)
            .bind(revision)
            .fetch_one(tx.conn())
            .await?;
            let graph = trellis_idl::compile_evidence(decode(&evidence)?)
                .map_err(|error| AuthError::Invalid(error.to_string()))?;
            let installed = graph
                .packages()
                .values()
                .flat_map(|package| package.participants().values())
                .find(|value| value.identity().as_str() == participant);
            if kind == "service"
                && installed.is_some_and(|value| {
                    value.resources().values().any(|resource| {
                        matches!(resource, trellis_idl::ResourceDefinition::Job { .. })
                    })
                })
            {
                required.push(JOB_HISTORY_CAPABILITY.into());
            }
            if kind == "service"
                && installed.is_some_and(|value| {
                    value.resources().values().any(|resource| {
                        matches!(
                            resource,
                            trellis_idl::ResourceDefinition::Consumer { .. }
                                | trellis_idl::ResourceDefinition::Webhook { .. }
                        )
                    })
                })
            {
                required.push(CONSUMER_RUNTIME_CAPABILITY.into());
            }
            if kind == "device"
                && installed.is_some_and(|value| {
                    value.resources().values().any(|resource| {
                        matches!(resource, trellis_idl::ResourceDefinition::State { .. })
                    })
                })
            {
                required.extend(
                    [
                        "trellis.state.v1:values.read",
                        "trellis.state.v1:values.write",
                        "trellis.state.v1:values.delete",
                    ]
                    .map(str::to_owned),
                );
            }
        }
        let optional = binding.optional_capabilities;
        let (principal_id, instance_id) = identity
            .map(|(principal, instance)| (principal.to_owned(), instance.to_owned()))
            .unwrap_or_else(|| {
                let instance = if kind == "device" {
                    IdKind::DeviceInstance
                } else {
                    IdKind::ServiceInstance
                };
                (IdKind::InstancePrincipal.generate(), instance.generate())
            });
        let result = ProvisionedDeployment {
            participant_id: participant.clone(),
            principal_id,
            deployment_id: deployment.into(),
            instance_id,
            identity_key_id: identity_key_id.clone().unwrap_or_default(),
        };
        if let Some(key_id) = &identity_key_id {
            let known: bool = sqlx::query_scalar(
                "SELECT EXISTS( \
                     SELECT 1 FROM trellis_platform.instances WHERE identity_key_id = $1 \
                 )",
            )
            .bind(key_id)
            .fetch_one(tx.conn())
            .await?;
            if known {
                return Err(AuthError::Invalid(format!(
                    "identity key {key_id} is already provisioned"
                )));
            }
        }
        sqlx::query(
            "INSERT INTO trellis_platform.principals ( \
                 principal_id, kind, tenant_id, state, created_at, updated_at, version \
             ) \
             VALUES ($1, $2, $3, 'active', $4, $4, 1)",
        )
        .bind(&result.principal_id)
        .bind(&kind)
        .bind(&tenant_id)
        .bind(now)
        .execute(tx.conn())
        .await?;
        let (instance_state, device_state, identity_state) = if public_key.is_some() {
            (
                "active",
                (kind == "device").then_some("active"),
                Some("active"),
            )
        } else {
            if kind != "device" {
                return Err(AuthError::Denied);
            }
            ("disabled", Some("pending"), None)
        };
        sqlx::query(
            "INSERT INTO trellis_platform.instances ( \
                 instance_id, tenant_id, title, deployment_id, principal_id, participant_id, \
                 kind, installed_revision, state, device_state, identity_key_id, \
                 identity_public_key, identity_state, created_at, updated_at, version \
             ) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $14, 1)",
        )
        .bind(&result.instance_id)
        .bind(&tenant_id)
        .bind(title)
        .bind(deployment)
        .bind(&result.principal_id)
        .bind(&participant)
        .bind(&kind)
        .bind(revision)
        .bind(instance_state)
        .bind(device_state)
        .bind(identity_key_id.as_deref())
        .bind(public_key)
        .bind(identity_state)
        .bind(now)
        .execute(tx.conn())
        .await?;
        native_health_capability(tx.conn()).await?;
        let requested: std::collections::BTreeSet<_> = required
            .iter()
            .chain(&optional)
            .map(String::as_str)
            .chain(std::iter::once(SELF_HEALTH_CAPABILITY))
            .chain(std::iter::once(OWN_CONFIG_CAPABILITY))
            .chain((kind == "service").then_some(SERVICE_UPDATE_CAPABILITY))
            .collect();
        for requested in requested {
            let cap = capability(tx.conn(), requested).await?;
            let cap_gen =
                i64::try_from(cap.identity_generation.get()).map_err(|_| AuthError::Unavailable)?;
            let cap_tenant =
                capability_tenant_id(tx.conn(), &tenant_id, requested, cap_gen).await?;
            sqlx::query(
                "INSERT INTO trellis_platform.direct_capabilities ( \
                     grant_id, tenant_id, principal_id, capability_tenant_id, \
                     capability_id, capability_generation, revision, expires_at, created_at \
                 ) \
                 VALUES ($1, $2, $3, $4, $5, $6, 1, $7, $8) \
                 ON CONFLICT ( \
                     tenant_id, principal_id, capability_tenant_id, \
                     capability_id, capability_generation \
                 ) DO NOTHING",
            )
            .bind(IdKind::Grant.generate())
            .bind(&tenant_id)
            .bind(&result.principal_id)
            .bind(&cap_tenant)
            .bind(requested)
            .bind(cap_gen)
            .bind(expiry)
            .bind(now)
            .execute(tx.conn())
            .await?;
        }
        announce_providers(tx, deployment, now).await?;
        Ok(result)
    }
}

/// Reads the root package version string for the installed participant
/// associated with `identity_key_id`.
async fn installed_root_package_version(
    conn: &mut PgConnection,
    identity_key_id: &str,
) -> Result<Option<String>, AuthError> {
    let projection: Option<String> = sqlx::query_scalar(
        "SELECT s.projection_json \
         FROM trellis_platform.instances i \
         JOIN trellis_platform.deployments d ON d.deployment_id = i.deployment_id \
         JOIN trellis_platform.installed_participants s \
           ON s.tenant_id = d.tenant_id \
          AND s.participant_id = i.participant_id \
          AND s.revision = i.installed_revision \
         WHERE i.identity_key_id = $1",
    )
    .bind(identity_key_id)
    .fetch_optional(&mut *conn)
    .await?;
    let Some(projection) = projection else {
        return Ok(None);
    };
    let evidence: serde_json::Value = serde_json::from_str(&projection)?;
    let root = evidence
        .get("rootPackage")
        .and_then(serde_json::Value::as_str);
    let version = evidence
        .get("packages")
        .and_then(serde_json::Value::as_array)
        .and_then(|packages| {
            packages
                .iter()
                .find(|pkg| pkg.get("name").and_then(serde_json::Value::as_str) == root)
        })
        .and_then(|pkg| pkg.get("version"))
        .and_then(serde_json::Value::as_str)
        .map(str::to_owned);
    Ok(version)
}

/// Queue a notice for each API `deployment` provides, once it is reachable:
/// enabled, with an active instance. A caller's transport policy names only
/// the providers that existed at its admission, so earlier callers renew on
/// the notice to reach this one. Nothing is announced while it is unreachable.
pub(super) async fn announce_providers(
    tx: &mut PgTx<'_>,
    deployment: &str,
    now: i64,
) -> Result<(), AuthError> {
    let row: Option<(String, Option<serde_json::Value>)> = sqlx::query_as(
        "SELECT d.tenant_id, d.binding_json \
         FROM trellis_platform.deployments d \
         WHERE d.deployment_id = $1 \
           AND d.state = 'active' \
           AND EXISTS( \
               SELECT 1 \
               FROM trellis_platform.instances i \
               WHERE i.deployment_id = $1 \
                 AND i.state = 'active' \
           )",
    )
    .bind(deployment)
    .fetch_optional(tx.conn())
    .await?;
    let Some((tenant_id, Some(binding_json))) = row else {
        return Ok(());
    };
    let binding: DeploymentBinding = serde_json::from_value(binding_json)?;
    for implementation in binding.provided_apis {
        // A fresh id keeps a later notice for the same API from being taken
        // for this one.
        super::revocation::enqueue_effect(
            tx,
            &tenant_id,
            "providers_notice",
            &serde_json::json!({"apiId": implementation.api_id, "noticeId": IdKind::ProviderNotice.generate()}),
            None,
            now,
        )
        .await?;
    }
    Ok(())
}
