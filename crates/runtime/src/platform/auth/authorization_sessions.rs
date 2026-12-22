use super::Administration;
use std::{collections::BTreeMap, sync::Arc};
use trellis_protocol::model::IdKind;

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use ed25519_dalek::SigningKey;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest as _, Sha256};
use sqlx::PgConnection;
use trellis_protocol::{
    sign_session_authority, AuthorityIssuerKey, AuthorityIssuerState, AuthorityProvider,
    CapabilityAuthority, CatalogActionIdentity, PrincipalKind, SessionBinding,
    SignedIssuerRotation, SignedProviderCertificate, SignedSessionAuthority, U64s,
    UnsignedSessionAuthority, ISSUER_ROTATION_FORMAT_V1, PROVIDER_CERTIFICATE_FORMAT_V1,
    SESSION_AUTHORITY_FORMAT_V1,
};

use super::native_projection::NativeInstanceProjection;
use super::own_context::admission_registry;
use super::policy::{evaluate, CapabilitySelection};
use super::postgres::{
    digest, issuer_key, json, text_digest, AuthError, Mutation, PgTx, PostgresAuthorizationStore,
};
use super::revocation::{enqueue_effect, retire_session};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum Credential {
    OAuthGrant(String),
    ProvisionedIdentity(String),
}

/// Passed only after the admission boundary authenticates the credential's
/// association with this ephemeral key and the broker's nonce possession proof.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct AdmissionIdentity {
    pub(crate) credential: Credential,
    /// Original verified OAuth admission family, never inferred from a grant.
    pub(crate) refresh_family_id: Option<String>,
    pub(crate) runtime_id: String,
    pub(crate) session_public_key: String,
    pub(crate) inbox_prefix: String,
}

#[derive(Clone, Debug)]
pub(crate) struct IssuedAuthority {
    pub(crate) authority: SignedSessionAuthority,
    pub(crate) digest: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct ProviderImplementation {
    pub(crate) api_id: String,
    pub(crate) generation: u64,
    pub(crate) implementation_digest: String,
    pub(crate) implemented_actions: Vec<CatalogActionIdentity>,
}

pub(super) struct CredentialSnapshot {
    pub(super) principal_id: String,
    pub(super) principal_kind: PrincipalKind,
    pub(super) binding: SessionBinding,
    pub(super) login_session_id: Option<String>,
    pub(super) selection: CapabilitySelection,
    pub(super) approved: Option<Vec<CapabilityAuthority>>,
    pub(super) consent_deadlines: BTreeMap<String, i64>,
    pub(super) providers: Vec<AuthorityProvider>,
    pub(super) resource_bindings_digest: Option<String>,
    /// Shared credential lifetime, independent of selected permission limits.
    pub(super) not_after: i64,
    /// The installed instance a native credential is bound to.
    pub(super) native: Option<Arc<NativeInstanceProjection>>,
}

/// Grant-local approval supersedes remembered choices observed at creation.
/// Only later shared decisions constrain it; its own optional lifetime remains.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct GrantConsentBasis {
    pub(super) revision: u64,
    pub(super) expires_at: Option<i64>,
}

pub(super) async fn credential_snapshot(
    conn: &mut PgConnection,
    credential: &Credential,
    now: i64,
) -> Result<CredentialSnapshot, AuthError> {
    match credential {
        Credential::OAuthGrant(grant) => {
            type GrantRow = (
                String,
                String,
                String,
                String,
                String,
                String,
                String,
                Value,
                Value,
                Value,
                Value,
                i64,
            );
            let record: Option<GrantRow> = sqlx::query_as(
                "SELECT g.tenant_id, g.principal_id, g.login_session_id, g.client_id, \
                        g.binding_kind, g.binding_value, g.durable_dpop_jkt, \
                        g.required_capabilities_json, g.optional_capabilities_json, \
                        g.approved_capabilities_json, g.consent_basis_json, \
                        LEAST(g.expires_at, l.expires_at) \
                 FROM trellis_platform.oauth_grants g \
                 JOIN trellis_platform.login_sessions l \
                   ON l.login_session_id = g.login_session_id \
                  AND l.principal_id = g.principal_id \
                 JOIN trellis_platform.principals p ON p.principal_id = g.principal_id \
                 WHERE g.oauth_grant_id = $1 \
                   AND g.revoked_at IS NULL \
                   AND l.revoked_at IS NULL \
                   AND g.expires_at > $2 \
                   AND l.expires_at > $2 \
                   AND p.state = 'active'",
            )
            .bind(grant)
            .bind(now)
            .fetch_optional(&mut *conn)
            .await?;
            let (
                grant_tenant_id,
                principal,
                login,
                client,
                kind,
                value,
                jkt,
                required,
                optional,
                approved,
                basis,
                deadline,
            ) = record.ok_or(AuthError::Denied)?;
            let client_state: Option<String> = sqlx::query_scalar(
                "SELECT state FROM trellis_platform.oauth_clients WHERE client_id = $1",
            )
            .bind(&client)
            .fetch_optional(&mut *conn)
            .await?;
            let validated_cimd: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM trellis_platform.cimd_clients WHERE client_id = $1)",
            )
            .bind(&client)
            .fetch_one(&mut *conn)
            .await?;
            if client_state
                .as_deref()
                .is_some_and(|state| state != "active")
                || (client_state.is_none() && !validated_cimd)
            {
                return Err(AuthError::Denied);
            }
            let provider_active: bool = sqlx::query_scalar(
                "SELECT NOT EXISTS( \
                    SELECT 1 \
                    FROM trellis_platform.login_sessions l \
                    JOIN trellis_platform.oidc_providers p ON p.provider_id = l.provider_id \
                    WHERE l.login_session_id = $1 AND p.state != 'active' \
                 )",
            )
            .bind(&login)
            .fetch_one(&mut *conn)
            .await?;
            if !provider_active {
                return Err(AuthError::Denied);
            }
            // A revoked refresh family is a hard grant barrier, not a policy
            // reduction that can be escaped by creating another logical session.
            let families: (i64, Option<i64>) = sqlx::query_as(
                "SELECT COUNT(*), MAX(CASE \
                    WHEN revoked_at IS NULL AND expires_at > $2 THEN expires_at \
                 END) \
                 FROM trellis_platform.oauth_families \
                 WHERE oauth_grant_id = $1",
            )
            .bind(grant)
            .bind(now)
            .fetch_one(&mut *conn)
            .await?;
            if families.0 > 0 && families.1.is_none() {
                return Err(AuthError::Denied);
            }
            let deadline = families.1.map_or(deadline, |expiry| deadline.min(expiry));
            let approved: Vec<CapabilityAuthority> = serde_json::from_value(approved)?;
            let basis: BTreeMap<String, GrantConsentBasis> = serde_json::from_value(basis)?;
            let mut consent_deadlines = BTreeMap::new();
            let mut retained = Vec::new();
            // Match the latest decision for the exact grant, including the
            // capability generation and the consent wording it approved.
            let ids: Vec<_> = approved
                .iter()
                .map(|cap| cap.capability_id.as_str())
                .collect();
            type Decision = (String, i64, i64, String, Option<i64>, i64);
            let rows: Vec<Decision> = sqlx::query_as(
                "SELECT DISTINCT ON (capability_id, capability_generation, consent_revision) \
                    capability_id, capability_generation, consent_revision, decision, expires_at, revision \
                 FROM trellis_platform.remembered_consent \
                 WHERE tenant_id = $1 AND principal_id = $2 AND client_id = $3 \
                   AND binding_kind = $4 AND binding_value = $5 AND capability_id = ANY($6) \
                 ORDER BY capability_id, capability_generation, consent_revision, revision DESC",
            )
            .bind(&grant_tenant_id)
            .bind(&principal)
            .bind(&client)
            .bind(&kind)
            .bind(&value)
            .bind(&ids)
            .fetch_all(&mut *conn)
            .await?;
            let decisions: BTreeMap<_, _> = rows
                .iter()
                .map(|(id, generation, consent, decision, expiry, revision)| {
                    (
                        (id, *generation, *consent),
                        (decision.as_str(), *expiry, *revision),
                    )
                })
                .collect();
            for cap in approved {
                let approval = basis.get(&cap.capability_id).ok_or(AuthError::Denied)?;
                let consent = decisions
                    .get(&(
                        &cap.capability_id,
                        i64::try_from(cap.identity_generation.get())
                            .map_err(|_| AuthError::Denied)?,
                        i64::try_from(cap.consent_revision.get()).map_err(|_| AuthError::Denied)?,
                    ))
                    .copied();
                let expires = if let Some((decision, expires, _)) =
                    consent.filter(|(_, _, revision)| {
                        u64::try_from(*revision).unwrap_or(0) > approval.revision
                    }) {
                    if decision != "approved" {
                        continue;
                    }
                    expires
                } else {
                    approval.expires_at
                };
                if expires.is_some_and(|expiry| expiry <= now) {
                    continue;
                }
                if let Some(expires) = expires {
                    consent_deadlines.insert(cap.capability_id.clone(), expires);
                }
                retained.push(cap);
            }
            let binding = match kind.as_str() {
                "browser" => SessionBinding::Browser {
                    client_id: client,
                    origin: value,
                },
                "native" if value == jkt => SessionBinding::Native {
                    client_id: client,
                    durable_dpop_jkt: jkt,
                },
                _ => return Err(AuthError::Denied),
            };
            Ok(CredentialSnapshot {
                principal_id: principal,
                principal_kind: PrincipalKind::User,
                binding,
                login_session_id: Some(login),
                selection: CapabilitySelection {
                    required: serde_json::from_value(required)?,
                    optional: serde_json::from_value(optional)?,
                },
                approved: Some(retained),
                consent_deadlines,
                providers: vec![],
                resource_bindings_digest: None,
                not_after: deadline,
                native: None,
            })
        }
        Credential::ProvisionedIdentity(identity) => {
            #[expect(clippy::type_complexity, reason = "SQL row projection")]
            let row: Option<(
                String,
                String,
                String,
                String,
                String,
                String,
                Option<i64>,
                Option<String>,
            )> = sqlx::query_as(
                "SELECT i.tenant_id, i.principal_id, i.deployment_id, i.instance_id, \
                        i.participant_id, i.kind, d.expires_at, i.device_state \
                 FROM trellis_platform.instances i \
                 JOIN trellis_platform.principals p ON p.principal_id = i.principal_id \
                 JOIN trellis_platform.deployments d \
                   ON d.deployment_id = i.deployment_id \
                  AND d.participant_id = i.participant_id \
                 WHERE i.identity_key_id = $1 \
                   AND i.identity_state = 'active' \
                   AND p.state = 'active' \
                   AND p.kind = i.kind \
                   AND d.state = 'active' \
                   AND d.binding_installed_revision IS NOT NULL \
                   AND i.state = 'active' \
                   AND (d.expires_at IS NULL OR d.expires_at > $2)",
            )
            .bind(identity)
            .bind(now)
            .fetch_optional(&mut *conn)
            .await?;
            let Some((
                tenant_id,
                principal,
                deployment,
                instance,
                participant,
                kind,
                deadline,
                device_state,
            )) = row
            else {
                return claim_snapshot(conn, identity).await;
            };
            // After an administrator replaces an API the deployment provides,
            // its installed build no longer answers for the accepted one. The
            // service may then only present its build, which installs itself
            // when it matches.
            let replaced: bool = sqlx::query_scalar(
                "SELECT EXISTS( \
                    SELECT 1 \
                    FROM trellis_platform.deployments d \
                    CROSS JOIN LATERAL jsonb_array_elements(COALESCE(d.binding_json->'providedApis', '[]'::jsonb)) p \
                    LEFT JOIN trellis_platform.accepted_apis a \
                      ON a.api_id = p->>'api_id' \
                     AND a.tenant_id IN (d.tenant_id, 'system') \
                    WHERE d.deployment_id = $1 \
                      AND a.generation IS DISTINCT FROM (p->>'generation')::BIGINT \
                 )",
            )
            .bind(&deployment)
            .fetch_one(&mut *conn)
            .await?;
            if replaced && kind == "service" {
                return submit_only(
                    tenant_id,
                    principal,
                    SessionBinding::Service {
                        deployment_id: deployment,
                        instance_id: instance,
                        participant_id: participant,
                    },
                    deadline.unwrap_or(i64::MAX),
                );
            }
            let projection =
                match super::native_projection::project_instance(conn, &instance, now).await {
                    Ok(projection) => Arc::new(projection),
                    // An instance still pinned to an earlier build that the
                    // deployment's current revision no longer accepts, such as one
                    // providing the previous major of an API, has no authority of
                    // its own left. Like a replaced API, it may only present its
                    // build, which installs itself when it matches.
                    Err(error) if kind == "service" => {
                        let pinned: bool = sqlx::query_scalar(
                            "SELECT i.installed_revision <> d.binding_installed_revision \
                             FROM trellis_platform.instances i \
                             JOIN trellis_platform.deployments d \
                               ON d.deployment_id = i.deployment_id \
                             WHERE i.instance_id = $1",
                        )
                        .bind(&instance)
                        .fetch_one(&mut *conn)
                        .await?;
                        if !pinned {
                            return Err(error);
                        }
                        return submit_only(
                            tenant_id,
                            principal,
                            SessionBinding::Service {
                                deployment_id: deployment,
                                instance_id: instance,
                                participant_id: participant,
                            },
                            deadline.unwrap_or(i64::MAX),
                        );
                    }
                    Err(error) => return Err(error),
                };
            let (principal_kind, binding) = match kind.as_str() {
                "service" => (
                    PrincipalKind::Service,
                    SessionBinding::Service {
                        deployment_id: deployment.clone(),
                        instance_id: instance,
                        participant_id: participant,
                    },
                ),
                "device" => {
                    if device_state.as_deref() != Some("active") {
                        return Err(AuthError::Denied);
                    }
                    (
                        PrincipalKind::Device,
                        SessionBinding::Device {
                            deployment_id: deployment.clone(),
                            instance_id: instance,
                            participant_id: participant,
                        },
                    )
                }
                _ => return Err(AuthError::Denied),
            };
            let providers = projection
                .provided
                .iter()
                .map(|provider| AuthorityProvider {
                    api_id: provider.api_id.clone(),
                    generation: U64s::new(provider.generation),
                    deployment_id: deployment.clone(),
                    implementation_digest: provider.implementation_digest.clone(),
                    provider_certificate_digest: String::new(),
                })
                .collect();
            let resources = &projection.resources;
            super::deployments::native_health_capability(conn).await?;
            let mut required = projection.required.clone();
            if principal_kind == PrincipalKind::Device
                && resources
                    .get("state")
                    .and_then(Value::as_object)
                    .is_some_and(|state| !state.is_empty())
            {
                for capability in [
                    "trellis.state.v1:values.read",
                    "trellis.state.v1:values.write",
                    "trellis.state.v1:values.delete",
                ] {
                    if !required.iter().any(|id| id == capability) {
                        required.push(capability.into());
                    }
                }
            }
            if principal_kind == PrincipalKind::Service
                && resources
                    .get("jobs")
                    .and_then(|jobs| jobs.get("queues"))
                    .and_then(Value::as_object)
                    .is_some_and(|queues| !queues.is_empty())
                && !required
                    .iter()
                    .any(|id| id == super::deployments::JOB_HISTORY_CAPABILITY)
            {
                required.push(super::deployments::JOB_HISTORY_CAPABILITY.into());
            }
            if principal_kind == PrincipalKind::Service
                && resources
                    .get("eventConsumers")
                    .and_then(Value::as_object)
                    .is_some_and(|consumers| !consumers.is_empty())
                && !required
                    .iter()
                    .any(|id| id == super::deployments::CONSUMER_RUNTIME_CAPABILITY)
            {
                required.push(super::deployments::CONSUMER_RUNTIME_CAPABILITY.into());
            }
            if !required
                .iter()
                .any(|id| id == super::deployments::SELF_HEALTH_CAPABILITY)
            {
                required.push(super::deployments::SELF_HEALTH_CAPABILITY.into());
            }
            if !required
                .iter()
                .any(|id| id == super::deployments::OWN_CONFIG_CAPABILITY)
            {
                required.push(super::deployments::OWN_CONFIG_CAPABILITY.into());
            }
            if principal_kind == PrincipalKind::Service
                && !required
                    .iter()
                    .any(|id| id == super::deployments::SERVICE_UPDATE_CAPABILITY)
            {
                required.push(super::deployments::SERVICE_UPDATE_CAPABILITY.into());
            }
            // An enrolled instance may retire itself when it stops.
            if principal_kind == PrincipalKind::Service
                && sqlx::query_scalar::<_, bool>(
                    "SELECT EXISTS( \
                        SELECT 1 FROM trellis_platform.instances \
                        WHERE principal_id = $1 AND enrollment_secret_id IS NOT NULL \
                     )",
                )
                .bind(&principal)
                .fetch_one(&mut *conn)
                .await?
            {
                required.push(super::instances::RETIRE_OWN_CAPABILITY.into());
            }
            Ok(CredentialSnapshot {
                principal_id: principal,
                principal_kind,
                binding,
                login_session_id: None,
                selection: CapabilitySelection {
                    required,
                    optional: projection.optional.clone(),
                },
                approved: None,
                consent_deadlines: BTreeMap::new(),
                providers,
                resource_bindings_digest: Some(digest(resources)?),
                not_after: deadline.unwrap_or(i64::MAX),
                native: Some(projection),
            })
        }
    }
}

/// A waiting service claim's identity connects with nothing installed: it may
/// only submit its own build and ask how that went.
async fn claim_snapshot(
    conn: &mut PgConnection,
    identity: &str,
) -> Result<CredentialSnapshot, AuthError> {
    let row: Option<(String, String, String)> = sqlx::query_as(
        "SELECT c.tenant_id, c.claim_id, c.principal_id \
         FROM trellis_platform.service_claims c \
         JOIN trellis_platform.principals p ON p.principal_id = c.principal_id \
         WHERE c.identity_key_id = $1 AND c.state = 'waiting' AND p.state = 'active'",
    )
    .bind(identity)
    .fetch_optional(&mut *conn)
    .await?;
    let (tenant_id, claim, principal) = row.ok_or(AuthError::Denied)?;
    submit_only(
        tenant_id,
        principal,
        SessionBinding::Service {
            deployment_id: claim.clone(),
            instance_id: claim,
            participant_id: String::new(),
        },
        i64::MAX,
    )
}

/// A service session that may only submit its build and ask how that went. Its
/// bootstrap names no participant digest, so the SDK always submits.
fn submit_only(
    tenant_id: String,
    principal: String,
    binding: SessionBinding,
    not_after: i64,
) -> Result<CredentialSnapshot, AuthError> {
    let SessionBinding::Service {
        deployment_id,
        participant_id,
        ..
    } = &binding
    else {
        return Err(AuthError::Denied);
    };
    let required = vec![super::deployments::SERVICE_UPDATE_CAPABILITY.to_owned()];
    let resources = serde_json::to_value(trellis_rs::service::ServiceResourceBindings::default())?;
    let projection = Arc::new(NativeInstanceProjection {
        tenant_id,
        deployment_id: deployment_id.clone(),
        participant_id: participant_id.clone(),
        participant_digest: String::new(),
        principal_id: principal.clone(),
        graph: None,
        revision: 0,
        evidence_digest: String::new(),
        resources: resources.clone(),
        required: required.clone(),
        optional: vec![],
        provided: vec![],
    });
    Ok(CredentialSnapshot {
        principal_id: principal,
        principal_kind: PrincipalKind::Service,
        binding,
        login_session_id: None,
        selection: CapabilitySelection {
            required,
            optional: vec![],
        },
        approved: None,
        consent_deadlines: BTreeMap::new(),
        providers: vec![],
        resource_bindings_digest: Some(digest(&resources)?),
        not_after,
        native: Some(projection),
    })
}

/// Stored signed artifacts are canonical JSON text.
pub(super) fn signed_text(bytes: Vec<u8>) -> Result<String, AuthError> {
    String::from_utf8(bytes).map_err(|_| AuthError::Unavailable)
}

pub(super) async fn session_credential(
    conn: &mut PgConnection,
    session: &str,
) -> Result<Credential, AuthError> {
    let row: Option<(String, Option<String>, Option<String>)> = sqlx::query_as(
        "SELECT credential_kind, oauth_grant_id, identity_key_id \
         FROM trellis_platform.authorization_sessions \
         WHERE authorization_session_id = $1",
    )
    .bind(session)
    .fetch_optional(&mut *conn)
    .await?;
    let (kind, grant, identity) =
        row.ok_or_else(|| AuthError::NotFound(format!("no session {session}")))?;
    match (kind.as_str(), grant, identity) {
        ("oauthGrant", Some(grant), None) => Ok(Credential::OAuthGrant(grant)),
        ("provisionedIdentity", None, Some(identity)) => {
            Ok(Credential::ProvisionedIdentity(identity))
        }
        _ => Err(AuthError::Denied),
    }
}

/// What reduction checks compare in an issued authority, stored beside it so a
/// renewal never re-parses the session's signed authorities.
#[derive(Serialize, Deserialize)]
struct ReductionProjection {
    capabilities: Vec<CapabilityAuthority>,
    apis: Vec<(String, U64s)>,
    providers: Vec<(String, U64s, String, String)>,
    resource_bindings_digest: Option<String>,
}

impl ReductionProjection {
    fn of(authority: &UnsignedSessionAuthority) -> Self {
        Self {
            capabilities: authority.capabilities.clone(),
            apis: authority
                .apis
                .iter()
                .map(|api| (api.api_id.clone(), api.generation))
                .collect(),
            providers: authority
                .provider_bindings
                .iter()
                .map(|provider| {
                    (
                        provider.api_id.clone(),
                        provider.generation,
                        provider.deployment_id.clone(),
                        provider.implementation_digest.clone(),
                    )
                })
                .collect(),
            resource_bindings_digest: authority.resource_bindings_digest.clone(),
        }
    }
}

/// Compare every still-usable context, not the last issuance alone. A narrower
/// renewal can never hide an earlier live provider/capability right.
pub(super) async fn loses_authority(
    conn: &mut PgConnection,
    session: &str,
    current: &super::policy::Evaluation,
    now: i64,
) -> Result<bool, AuthError> {
    // Family invalidation is a session-root reduction, not a grant-wide policy
    // change: another family of this same grant cannot keep this session live.
    let family_unavailable: bool = sqlx::query_scalar(
        "SELECT EXISTS( \
            SELECT 1 \
            FROM trellis_platform.authorization_sessions s \
            JOIN trellis_platform.oauth_families f \
              ON f.family_lookup_hash = s.refresh_family_lookup_hash \
             AND f.oauth_grant_id = s.oauth_grant_id \
            WHERE s.authorization_session_id = $1 \
              AND (f.revoked_at IS NOT NULL OR f.expires_at <= $2) \
         )",
    )
    .bind(session)
    .bind(now)
    .fetch_one(&mut *conn)
    .await?;
    if family_unavailable {
        return Ok(true);
    }
    // Renewals usually repeat one projection; each distinct one is compared
    // once at its latest expiry, which every check below is monotone in.
    let rows: Vec<(Value, i64)> = sqlx::query_as(
        "SELECT projection_json, MAX(expires_at) \
         FROM trellis_platform.session_authorities \
         WHERE authorization_session_id = $1 \
           AND maximum_acceptance_deadline > $2 \
         GROUP BY projection_json",
    )
    .bind(session)
    .bind(now)
    .fetch_all(&mut *conn)
    .await?;
    for (projection, expires_at) in rows {
        let old: ReductionProjection = serde_json::from_value(projection)?;
        if expires_at > current.root_not_after
            || old.capabilities.iter().any(|capability| {
                !current.capabilities.contains(capability)
                    || current
                        .capability_deadlines
                        .get(&capability.capability_id)
                        .is_some_and(|deadline| expires_at > *deadline)
            })
            || old.apis.iter().any(|(api_id, generation)| {
                current
                    .apis
                    .iter()
                    .find(|next| &next.api_id == api_id)
                    .is_none_or(|next| next.generation != *generation)
            })
            || old
                .providers
                .iter()
                .any(|(api_id, generation, deployment, implementation)| {
                    !current.providers.iter().any(|next| {
                        &next.api_id == api_id
                            && next.generation == *generation
                            && &next.deployment_id == deployment
                            && &next.implementation_digest == implementation
                    })
                })
            || old.resource_bindings_digest != current.resource_bindings_digest
        {
            return Ok(true);
        }
    }
    Ok(false)
}

/// What issuance read and derived inside one transaction. Admission and
/// ContextGet reuse it for the transport policy and the signed bootstrap
/// instead of evaluating the credential and projecting the instance again.
pub(crate) struct AdmissionPlan {
    pub(super) signer: SigningKey,
    pub(super) issuer: AuthorityIssuerKey,
    /// The installed instance a native credential is bound to.
    pub(super) native: Option<Arc<NativeInstanceProjection>>,
    /// Issuance limit of the evaluated credential.
    pub(super) not_after: i64,
    /// The issued authority's canonical signed bytes.
    pub(super) authority_json: String,
    pub(super) registry: Value,
}

impl PostgresAuthorizationStore {
    pub(super) async fn issue_authority_in_transaction(
        &self,
        tx: &mut PgTx<'_>,
        admission: &AdmissionIdentity,
        renew_session: Option<&str>,
        now: i64,
    ) -> Result<Result<IssuedAuthority, AuthError>, AuthError> {
        Ok(self
            .issue_admission_in_transaction(tx, admission, renew_session, None, now)
            .await?
            .map(|(issued, _)| issued))
    }

    pub(super) async fn issue_admission_in_transaction(
        &self,
        tx: &mut PgTx<'_>,
        admission: &AdmissionIdentity,
        renew_session: Option<&str>,
        attached_digest: Option<&str>,
        now: i64,
    ) -> Result<Result<(IssuedAuthority, AdmissionPlan), AuthError>, AuthError> {
        let signer = self.current_signer(tx.conn()).await?;
        let issuer = issuer_key(&signer);
        let (kind, grant, identity) = match &admission.credential {
            Credential::OAuthGrant(grant) => ("oauthGrant", Some(grant.as_str()), None),
            Credential::ProvisionedIdentity(identity) => {
                ("provisionedIdentity", None, Some(identity.as_str()))
            }
        };
        // Read the renewal binding and lifetime once in this serializable
        // snapshot. Check the credential before any retirement decision.
        let renewal = if let Some(session) = renew_session {
            let (binding, deadline, matches): (String, i64, bool) = sqlx::query_as(
                "SELECT binding_key, hard_deadline, \
                        credential_kind = $4 AND oauth_grant_id IS NOT DISTINCT FROM $5 \
                        AND identity_key_id IS NOT DISTINCT FROM $6 \
                        AND original_refresh_family_id IS NOT DISTINCT FROM $7 \
                 FROM trellis_platform.authorization_sessions \
                 WHERE authorization_session_id = $1 AND state = 'active' \
                   AND runtime_id = $2 AND session_public_key = $3 AND tenant_id = $8",
            )
            .bind(session)
            .bind(&admission.runtime_id)
            .bind(&admission.session_public_key)
            .bind(kind)
            .bind(grant)
            .bind(identity)
            .bind(&admission.refresh_family_id)
            .bind(self.tenant_id())
            .fetch_optional(tx.conn())
            .await?
            .ok_or(AuthError::Retired)?;
            if !matches {
                return Err(AuthError::Denied);
            }
            Some((session, binding, deadline))
        } else {
            None
        };
        let family_deadline = match (&admission.credential, &admission.refresh_family_id) {
            (Credential::OAuthGrant(grant), Some(family)) => {
                match self
                    .oauth_family_deadline_in(tx.conn(), grant, family, now)
                    .await
                {
                    Ok(deadline) => deadline,
                    Err(AuthError::Denied) => {
                        if let Some(session) = renew_session {
                            retire_session(
                                self,
                                tx,
                                session,
                                "oauth_family_unavailable",
                                true,
                                None,
                                now,
                            )
                            .await?;
                            return Ok(Err(AuthError::Retired));
                        }
                        return Err(AuthError::Denied);
                    }
                    Err(error) => return Err(error),
                }
            }
            (Credential::ProvisionedIdentity(_), None) => i64::MAX,
            _ => return Err(AuthError::Denied),
        };
        let mut current = match evaluate(tx.conn(), &admission.credential, now).await {
            Ok(current) => current,
            Err(
                error @ (AuthError::Denied | AuthError::RequiredMissing | AuthError::NotFound(_)),
            ) => {
                if let Some(session) = renew_session {
                    retire_session(
                        self,
                        tx,
                        session,
                        "credential_unavailable",
                        matches!(&error, AuthError::Denied | AuthError::NotFound(_)),
                        None,
                        now,
                    )
                    .await?;
                    // The outer transaction must commit the cutoff and ordered
                    // kicks even though renewal returns no replacement authority.
                    return Ok(Err(AuthError::Retired));
                }
                return Err(error);
            }
            Err(error) => return Err(error),
        };
        if !matches!(self.tenant_id(), "default" | "system") {
            for api in &mut current.apis {
                let catalog = self.catalog_in_transaction(tx.conn(), &api.api_id).await?;
                if api.generation != catalog.generation
                    || api.accepted_revision != catalog.accepted_revision
                {
                    return Err(AuthError::Denied);
                }
                api.catalog_snapshot_digest = catalog.digest()?;
            }
        }
        let binding_key = digest(&(&current.principal_id, &current.binding))?;
        let existing: Option<(String, i64)> = if let Some((session, binding, deadline)) = renewal {
            if binding != binding_key {
                return Err(AuthError::Retired);
            }
            Some((session.to_owned(), deadline))
        } else {
            // Return mismatches explicitly. Filtering them out would allow
            // a different credential to be treated as a new session.
            let found: Option<(String, i64, bool)> = sqlx::query_as(
                "SELECT authorization_session_id, hard_deadline, \
                        credential_kind = $5 AND oauth_grant_id IS NOT DISTINCT FROM $6 \
                        AND identity_key_id IS NOT DISTINCT FROM $7 \
                        AND original_refresh_family_id IS NOT DISTINCT FROM $8 \
                 FROM trellis_platform.authorization_sessions \
                 WHERE tenant_id = $1 AND binding_key = $2 AND runtime_id = $3 \
                   AND session_public_key = $4 AND state = 'active'",
            )
            .bind(self.tenant_id())
            .bind(&binding_key)
            .bind(&admission.runtime_id)
            .bind(&admission.session_public_key)
            .bind(kind)
            .bind(grant)
            .bind(identity)
            .bind(&admission.refresh_family_id)
            .fetch_optional(tx.conn())
            .await?;
            if let Some((id, deadline, matches)) = found {
                if !matches {
                    return Err(AuthError::Denied);
                }
                Some((id, deadline))
            } else {
                None
            }
        };
        let mut existing_deadline = i64::MAX;
        let mut session = None;
        if let Some((ref existing, deadline)) = existing {
            let expired = deadline <= now;
            if expired
                || !current.required_missing.is_empty()
                || loses_authority(tx.conn(), existing, &current, now).await?
            {
                retire_session(
                    self,
                    tx,
                    existing,
                    if expired {
                        "authorization_expired"
                    } else {
                        "policy_reduction"
                    },
                    false,
                    None,
                    now,
                )
                .await?;
                if renew_session.is_some() {
                    return Ok(Err(AuthError::Retired));
                }
            } else {
                session = Some(existing.clone());
                existing_deadline = deadline;
            }
        }
        if !current.required_missing.is_empty() {
            return Ok(Err(AuthError::RequiredMissing));
        }
        let session = session.unwrap_or_else(|| IdKind::Session.generate());
        let hard_deadline = current
            .root_not_after
            .min(family_deadline)
            .min(existing_deadline);
        let expires_at = current
            .not_after
            .min(hard_deadline)
            .min(now.saturating_add(i64::from(self.settings.authority_lifetime_seconds)));
        if expires_at <= now {
            return Err(AuthError::Denied);
        }
        let maximum_acceptance =
            expires_at.saturating_add(i64::from(self.settings.clock_skew_seconds));
        let binding_kind = match &current.binding {
            SessionBinding::Browser { .. } => "browser",
            SessionBinding::Native { .. } => "native",
            SessionBinding::Service { .. } => "service",
            SessionBinding::Device { .. } => "device",
            SessionBinding::Http { .. } | SessionBinding::Anonymous { .. } => {
                return Err(AuthError::Denied)
            }
        };
        let session_hard_deadline = if hard_deadline == i64::MAX {
            9_007_199_254_740_991_i64
        } else {
            hard_deadline
        };
        let family_hash = admission
            .refresh_family_id
            .as_ref()
            .map(|family| URL_SAFE_NO_PAD.encode(Sha256::digest(family.as_bytes())));
        let approved_capability_ids: Vec<String> = current
            .capabilities
            .iter()
            .map(|cap| cap.capability_id.clone())
            .collect();
        // CONNECT and its signed admission often issue an identical projection.
        // Avoid writing a new row version when no persisted evidence changes.
        sqlx::query(
            "INSERT INTO trellis_platform.authorization_sessions AS stored ( \
                authorization_session_id, tenant_id, principal_id, binding_kind, \
                binding_key, binding_json, runtime_id, session_public_key, \
                credential_kind, oauth_grant_id, identity_key_id, \
                selected_capabilities_json, approved_capabilities_json, \
                approved_capability_ids, issued_at, hard_deadline, \
                latest_context_expiry, original_refresh_family_id, \
                refresh_family_lookup_hash, state, revision \
             ) VALUES ( \
                $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, \
                $15, $16, $17, $18, $19, 'active', 1 \
             ) \
             ON CONFLICT (authorization_session_id) DO UPDATE SET \
                hard_deadline = LEAST( \
                    stored.hard_deadline, \
                    EXCLUDED.hard_deadline \
                ), \
                latest_context_expiry = GREATEST( \
                    stored.latest_context_expiry, \
                    EXCLUDED.latest_context_expiry \
                ), \
                approved_capabilities_json = EXCLUDED.approved_capabilities_json, \
                approved_capability_ids = EXCLUDED.approved_capability_ids, \
                revision = stored.revision + 1 \
             WHERE stored.hard_deadline > EXCLUDED.hard_deadline \
                OR stored.latest_context_expiry < EXCLUDED.latest_context_expiry \
                OR stored.approved_capabilities_json IS DISTINCT FROM EXCLUDED.approved_capabilities_json \
                OR stored.approved_capability_ids IS DISTINCT FROM EXCLUDED.approved_capability_ids",
        )
        .bind(&session)
        .bind(self.tenant_id())
        .bind(&current.principal_id)
        .bind(binding_kind)
        .bind(&binding_key)
        .bind(serde_json::to_value(&current.binding)?)
        .bind(&admission.runtime_id)
        .bind(&admission.session_public_key)
        .bind(kind)
        .bind(grant)
        .bind(identity)
        .bind(serde_json::to_value(&current.selection)?)
        .bind(serde_json::to_value(&current.capabilities)?)
        .bind(&approved_capability_ids)
        .bind(now)
        .bind(session_hard_deadline)
        .bind(expires_at)
        .bind(&admission.refresh_family_id)
        .bind(&family_hash)
        .execute(tx.conn())
        .await?;
        // When a provisioned service or device establishes a new authorization
        // session (e.g. after a restart), supersede older active sessions for
        // the same binding that are past the initial connection handshake
        // window and no longer have any open attachments so active sessions do
        // not accumulate unboundedly.
        //
        // Exempt built-in `LiveProviderRole` system participants so active-active
        // replicas sharing a built-in provider identity do not supersede each
        // other's live sessions (the > 24h expired cleanup in
        // `prune_bounded_retention` still cleans up abandoned sessions).
        let is_live_provider = matches!(
            &current.binding,
            SessionBinding::Service { participant_id, .. }
                if super::tenants::is_system_participant(participant_id)
        );
        if kind == "provisionedIdentity" && !is_live_provider {
            let handshake_grace_cutoff = now.saturating_sub(300);
            sqlx::query(
                "UPDATE trellis_platform.authorization_sessions \
                 SET state = 'superseded', \
                     retired_at = COALESCE(retired_at, $1), \
                     revision = revision + 1 \
                 WHERE tenant_id = $2 \
                   AND binding_kind = $3 \
                   AND binding_key = $4 \
                   AND principal_id = $5 \
                   AND authorization_session_id != $6 \
                   AND state = 'active' \
                   AND issued_at <= $7 \
                   AND NOT EXISTS ( \
                       SELECT 1 FROM trellis_platform.attachments a \
                       WHERE a.authorization_session_id = trellis_platform.authorization_sessions.authorization_session_id \
                         AND a.state != 'closed' \
                   )",
            )
            .bind(now)
            .bind(self.tenant_id())
            .bind(binding_kind)
            .bind(&binding_key)
            .bind(&current.principal_id)
            .bind(&session)
            .bind(handshake_grace_cutoff)
            .execute(tx.conn())
            .await?;
        }
        let mut providers = current.providers.clone();
        let mut certificates = Vec::with_capacity(providers.len());
        if let SessionBinding::Service {
            deployment_id,
            instance_id,
            ..
        }
        | SessionBinding::Device {
            deployment_id,
            instance_id,
            ..
        } = &current.binding
        {
            let provided = &current.native.as_deref().ok_or(AuthError::Denied)?.provided;
            for provider in &mut providers {
                let implementation = provided
                    .iter()
                    .find(|implementation| {
                        implementation.api_id == provider.api_id
                            && implementation.generation == provider.generation.get()
                    })
                    .ok_or(AuthError::Denied)?;
                let catalog = self
                    .catalog_in_transaction(tx.conn(), &provider.api_id)
                    .await?;
                if implementation.implemented_actions.iter().any(|action| {
                    !catalog
                        .actions
                        .iter()
                        .any(|entry| &entry.identity == action)
                }) {
                    return Err(AuthError::Denied);
                }
                let certificate = SignedProviderCertificate {
                    format: PROVIDER_CERTIFICATE_FORMAT_V1.into(),
                    issuer_key_id: issuer.key_id.clone(),
                    trellis_instance_id: self.settings.instance_id.clone(),
                    transport_audience: self.settings.account.clone(),
                    principal_id: current.principal_id.clone(),
                    deployment_id: deployment_id.clone(),
                    instance_id: instance_id.clone(),
                    session_public_key: admission.session_public_key.clone(),
                    api_id: provider.api_id.clone(),
                    generation: provider.generation,
                    implementation_digest: provider.implementation_digest.clone(),
                    implemented_actions: implementation.implemented_actions.clone(),
                    issued_at: now,
                    not_before: now,
                    expires_at,
                    extensions: Default::default(),
                    critical: vec![],
                    signature: String::new(),
                }
                .sign(&signer)?;
                let cert_digest = certificate.digest()?;
                provider.provider_certificate_digest = cert_digest.clone();
                certificates.push((cert_digest, certificate));
            }
        }
        let mut extensions = serde_json::Map::new();
        extensions.insert(
            "trellis.tenant.v1".into(),
            serde_json::json!({ "tenantId": self.tenant_id() }),
        );
        'native: {
            if let SessionBinding::Service {
                deployment_id,
                instance_id,
                participant_id,
            }
            | SessionBinding::Device {
                deployment_id,
                instance_id,
                participant_id,
            } = &current.binding
            {
                // A waiting service claim has nothing installed to describe.
                if participant_id.is_empty() {
                    break 'native;
                }
                let (revision, participant_digest): (i64, String) = sqlx::query_as(
                    "SELECT i.installed_revision, p.participant_digest \
                     FROM trellis_platform.instances i \
                     JOIN trellis_platform.installed_participants p \
                       ON p.participant_id = $3 \
                      AND p.revision = i.installed_revision \
                      AND p.tenant_id IN (i.tenant_id, 'system') \
                     WHERE i.instance_id = $1 \
                       AND i.deployment_id = $2 \
                       AND i.principal_id = $4 \
                     ORDER BY CASE WHEN p.tenant_id = i.tenant_id THEN 0 ELSE 1 END \
                     LIMIT 1",
                )
                .bind(instance_id)
                .bind(deployment_id)
                .bind(participant_id)
                .bind(&current.principal_id)
                .fetch_one(tx.conn())
                .await?;
                // A session that may only submit a build answers for no
                // installed build, as its bootstrap says too.
                let participant_digest = if current
                    .native
                    .as_ref()
                    .is_some_and(|native| native.participant_digest.is_empty())
                {
                    String::new()
                } else {
                    participant_digest
                };
                extensions.insert(
                    "trellis.nativeParticipant.v1".into(),
                    serde_json::json!({
                        "participantId": participant_id,
                        "installedRevision": revision.to_string(),
                        "participantDigest": participant_digest
                    }),
                );
            }
        }
        if current.principal_kind == PrincipalKind::User {
            // Handlers see their own caller's profile without directory access.
            let profile = super::profiles::read(tx.conn(), &current.principal_id).await?;
            let avatar_url =
                super::avatars::avatar_url(self, tx.conn(), &current.principal_id, &profile).await;
            extensions.insert(
                trellis_protocol::USER_PROFILE_EXTENSION.into(),
                serde_json::to_value(trellis_protocol::CallerUser {
                    display_name: profile.display_name,
                    given_name: profile.given_name,
                    family_name: profile.family_name,
                    email: profile.email,
                    email_verified: profile.email_verified,
                    avatar_url,
                })?,
            );
            let client_id = match &current.binding {
                SessionBinding::Browser { client_id, .. }
                | SessionBinding::Native { client_id, .. } => Some(client_id.as_str()),
                _ => None,
            };
            if matches!(
                client_id,
                Some(
                    super::initialization::CONSOLE_CLIENT_ID | super::initialization::CLI_CLIENT_ID
                )
            ) {
                let admin_scope =
                    super::administration::load_admin_scope(tx.conn(), &current.principal_id, now)
                        .await?;
                extensions.insert(
                    super::administration::ADMIN_SCOPE_EXTENSION.into(),
                    serde_json::to_value(&admin_scope)?,
                );
            }
        }
        let native = current.native;
        let not_after = current.not_after;
        let authority = sign_session_authority(
            UnsignedSessionAuthority {
                format: SESSION_AUTHORITY_FORMAT_V1.into(),
                issuer_key_id: issuer.key_id.clone(),
                trellis_instance_id: self.settings.instance_id.clone(),
                transport_audience: self.settings.account.clone(),
                principal_id: current.principal_id.clone(),
                principal_kind: current.principal_kind,
                binding: current.binding,
                authorization_session_id: session.clone(),
                runtime_id: admission.runtime_id.clone(),
                session_public_key: admission.session_public_key.clone(),
                inbox_prefix: admission.inbox_prefix.clone(),
                login_session_id: current.login_session_id,
                oauth_grant_id: grant.map(str::to_owned),
                http: None,
                capabilities: current.capabilities,
                apis: current.apis,
                provider_bindings: providers,
                resource_bindings_digest: current.resource_bindings_digest,
                issued_at: now,
                not_before: now,
                expires_at,
                extensions,
                critical: vec![],
            },
            &signer,
        )?;
        // Canonical signed bytes, stored and served exactly; the digest addresses them.
        let authority_json = json(&authority)?;
        let digest = text_digest(&authority_json);
        let registry = admission_registry(tx.conn(), self.tenant_id(), &issuer).await?;
        super::own_context::ensure_first_reply_fits(
            &self.settings,
            &issuer.key_id,
            &authority.unsigned,
            &authority_json,
            registry.clone(),
        )?;
        let plan = AdmissionPlan {
            signer,
            issuer,
            native,
            not_after,
            authority_json,
            registry,
        };
        // The attachment references the committed (digest, session) pair.
        // Recompute all policy and signed bytes first. Only an exact match
        // proves CONNECT already stored these certificates, authority,
        // retention bound and durable publication intents atomically.
        if attached_digest == Some(digest.as_str()) {
            return Ok(Ok((IssuedAuthority { authority, digest }, plan)));
        }
        for (cert_digest, certificate) in certificates {
            sqlx::query(
                "INSERT INTO trellis_platform.provider_certificates ( \
                        certificate_digest, tenant_id, deployment_id, instance_id, \
                        principal_id, api_id, api_generation, implementation_digest, \
                        issuer_key_id, implemented_actions_json, signed_bytes, \
                        issued_at, expires_at \
                     ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13) \
                     ON CONFLICT (certificate_digest) DO NOTHING",
            )
            .bind(&cert_digest)
            .bind(self.tenant_id())
            .bind(&certificate.deployment_id)
            .bind(&certificate.instance_id)
            .bind(&current.principal_id)
            .bind(&certificate.api_id)
            .bind(i64::try_from(certificate.generation.get()).map_err(|_| AuthError::Denied)?)
            .bind(&certificate.implementation_digest)
            .bind(&certificate.issuer_key_id)
            .bind(serde_json::to_value(&certificate.implemented_actions)?)
            .bind(json(&certificate)?.into_bytes())
            .bind(now)
            .bind(expires_at)
            .execute(tx.conn())
            .await?;
            enqueue_effect(
                tx,
                self.tenant_id(),
                "authority_publish",
                &serde_json::json!({"kind": "provider", "digest": cert_digest}),
                None,
                now,
            )
            .await?;
        }
        let api_ids: Vec<String> = authority
            .unsigned
            .apis
            .iter()
            .map(|api| api.api_id.clone())
            .collect();
        sqlx::query(
            "INSERT INTO trellis_platform.session_authorities ( \
                context_digest, tenant_id, authorization_session_id, issuer_key_id, \
                signed_bytes, api_snapshots_json, api_ids, issued_at, not_before, \
                expires_at, maximum_acceptance_deadline, projection_json \
             ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $8, $9, $10, $11) \
             ON CONFLICT (context_digest) DO NOTHING",
        )
        .bind(&digest)
        .bind(self.tenant_id())
        .bind(&session)
        .bind(&plan.issuer.key_id)
        .bind(plan.authority_json.as_bytes())
        .bind(serde_json::to_value(&authority.unsigned.apis)?)
        .bind(&api_ids)
        .bind(now)
        .bind(expires_at)
        .bind(maximum_acceptance)
        .bind(serde_json::to_value(ReductionProjection::of(
            &authority.unsigned,
        ))?)
        .execute(tx.conn())
        .await?;
        // Reserve up to one minute of issuer retention on extension. This
        // shared high-water mark is separate from every signed expiry and
        // each record's exact acceptance deadline. Concurrent reconnects in
        // the covered interval need no write to the common signer row.
        sqlx::query(
            "UPDATE trellis_platform.authorization_issuers \
             SET maximum_acceptance_deadline = $3 \
             WHERE key_id = $2 AND maximum_acceptance_deadline < $1",
        )
        .bind(maximum_acceptance)
        .bind(&plan.issuer.key_id)
        .bind(maximum_acceptance.saturating_add(60))
        .execute(tx.conn())
        .await?;
        enqueue_effect(
            tx,
            self.tenant_id(),
            "authority_publish",
            &serde_json::json!({"kind": "authority", "digest": digest}),
            None,
            now,
        )
        .await?;
        Ok(Ok((IssuedAuthority { authority, digest }, plan)))
    }

    pub(super) async fn catalog_in_transaction(
        &self,
        conn: &mut PgConnection,
        api: &str,
    ) -> Result<trellis_protocol::SignedCatalogSnapshot, AuthError> {
        let (source, bytes): (String, Vec<u8>) = sqlx::query_as(
            "SELECT s.snapshot_digest, COALESCE(w.signed_bytes, s.signed_bytes) \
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
             LEFT JOIN trellis_platform.api_verification_snapshots w \
               ON w.tenant_id = $2 AND w.source_digest = s.snapshot_digest \
             WHERE a.api_id = $1 AND a.tenant_id IN ($2, 'system') \
             ORDER BY CASE WHEN a.tenant_id = $2 THEN 0 ELSE 1 END \
             LIMIT 1",
        )
        .bind(api)
        .bind(self.tenant_id())
        .fetch_one(&mut *conn)
        .await?;
        let mut catalog: trellis_protocol::SignedCatalogSnapshot = serde_json::from_slice(&bytes)?;
        if catalog.transport_audience == self.settings.account
            && catalog.trellis_instance_id == self.settings.instance_id
        {
            return Ok(catalog);
        }
        // A shared definition must still be signed for this account. Retain
        // the issuance time so concurrent admissions derive identical bytes.
        catalog
            .transport_audience
            .clone_from(&self.settings.account);
        catalog
            .trellis_instance_id
            .clone_from(&self.settings.instance_id);
        let catalog = catalog.sign(&self.current_signer(conn).await?)?;
        sqlx::query(
            "INSERT INTO trellis_platform.api_verification_snapshots \
                (tenant_id, source_digest, snapshot_digest, signed_bytes, api_id, \
                 generation, accepted_revision, issuer_key_id, created_at) \
             SELECT $1, snapshot_digest, $3, $4, api_id, generation, accepted_revision, \
                    issuer_key_id, created_at \
             FROM trellis_platform.api_verification_snapshots \
             WHERE snapshot_digest = $2 AND tenant_id IN ($1, 'system') \
             ON CONFLICT DO NOTHING",
        )
        .bind(self.tenant_id())
        .bind(source)
        .bind(catalog.digest()?)
        .bind(serde_json::to_vec(&catalog)?)
        .execute(conn)
        .await?;
        Ok(catalog)
    }

    /// The persisted logical lifecycle and its signed retirement evidence, read in
    /// one snapshot for the signed metadata protocol.
    pub(super) async fn authorization_session_status_in(
        conn: &mut PgConnection,
        session: &str,
    ) -> Result<trellis_protocol::AuthorizationSessionStatus, AuthError> {
        use trellis_protocol::AuthorizationSessionState;
        let row: Option<(String, Option<Vec<u8>>)> = sqlx::query_as(
            "SELECT state, revocation_signed_bytes \
             FROM trellis_platform.authorization_sessions \
             WHERE authorization_session_id = $1",
        )
        .bind(session)
        .fetch_optional(&mut *conn)
        .await?;
        let (state, revocation) =
            row.ok_or_else(|| AuthError::NotFound(format!("no session {session}")))?;
        Ok(trellis_protocol::AuthorizationSessionStatus {
            authorization_session_id: session.into(),
            state: match state.as_str() {
                "active" => AuthorizationSessionState::Active,
                "superseded" => AuthorizationSessionState::Superseded,
                "revoked" => AuthorizationSessionState::Revoked,
                _ => return Err(AuthError::Unavailable),
            },
            revocation: revocation.map(signed_text).transpose()?,
        })
    }

    /// Immutable verification material is resolved by content identity. Current
    /// catalog selection remains separate; history is never a routing fallback.
    pub(crate) async fn resolve_verification_material(
        &self,
        kind: &str,
        key: &str,
    ) -> Result<Vec<u8>, AuthError> {
        let bytes: Option<Vec<u8>> = match kind {
            "authority" => {
                sqlx::query_scalar(
                    "SELECT signed_bytes \
                     FROM trellis_platform.session_authorities \
                     WHERE context_digest = $1",
                )
                .bind(key)
                .fetch_optional(self.pool())
                .await?
            }
            "catalog" => {
                sqlx::query_scalar(
                    "SELECT signed_bytes \
                     FROM trellis_platform.api_verification_snapshots \
                     WHERE snapshot_digest = $1",
                )
                .bind(key)
                .fetch_optional(self.pool())
                .await?
            }
            "provider" => {
                sqlx::query_scalar(
                    "SELECT signed_bytes \
                     FROM trellis_platform.provider_certificates \
                     WHERE certificate_digest = $1",
                )
                .bind(key)
                .fetch_optional(self.pool())
                .await?
            }
            "rotation" => {
                let seq: i64 = key
                    .parse()
                    .map_err(|_| AuthError::Invalid("invalid rotation sequence".into()))?;
                sqlx::query_scalar(
                    "SELECT signed_bytes \
                     FROM trellis_platform.issuer_rotations \
                     WHERE tenant_id = $1 AND sequence = $2",
                )
                .bind(self.tenant_id())
                .bind(seq)
                .fetch_optional(self.pool())
                .await?
            }
            _ => return Err(AuthError::Invalid("unknown verification material".into())),
        };
        bytes.ok_or_else(|| AuthError::NotFound(format!("no {kind} material {key}")))
    }

    /// Persist successor custody in PostgreSQL (AEAD-sealed) and announce the successor.
    ///
    /// The successor's chain link, material and re-signed catalogs are
    /// published at once, but Auth keeps signing with the current key until
    /// the activation delay has passed; the `issuer_activate` effect then
    /// switches signers. Participants, including those reading from a lagging
    /// NATS node, have the link well before anything the successor signs.
    pub(crate) async fn rotate_issuer(
        &self,
        identity: &Mutation,
        input: &trellis_runtime_apis::types::AuthIssuerRotateRequest,
        now: i64,
    ) -> Result<SignedIssuerRotation, AuthError> {
        // Authorization applies to replays too; an old request is not a privilege.
        self.transaction("rotate_issuer", |tx| {
            Box::pin(async move {
                Self::require_administration(
                    tx.conn(),
                    &identity.actor,
                    Administration::ManagePlatform,
                )
                .await?;
                self.mutate_in_transaction(tx, identity, "issuer.rotate", input, now, |tx| {
                    Box::pin(async move {
                        let signer = self.current_signer(tx.conn()).await?;
                        let previous_key_id = self.current_issuer(tx.conn()).await?.key_id;
                        if let Some((pending, activates_at)) = pending_successor(tx.conn()).await? {
                            return Err(AuthError::Invalid(format!(
                        "issuer key {pending} is already announced and becomes the signing \
                        key at {}; rotate again after then",
                        rfc3339(activates_at)
                    )));
                        }
                        if previous_key_id != input.expected_current_key_id.as_ref() {
                            return Err(AuthError::Invalid(format!(
                                "issuer key {} is not the current signing key; the current key is \
                        {previous_key_id}",
                                input.expected_current_key_id
                            )));
                        }
                        let mut seed = [0u8; 32];
                        getrandom::fill(&mut seed).map_err(|_| AuthError::Unavailable)?;
                        let next = SigningKey::from_bytes(&seed);
                        let next_public_key =
                            URL_SAFE_NO_PAD.encode(next.verifying_key().as_bytes());
                        let next_key_id =
                            URL_SAFE_NO_PAD.encode(Sha256::digest(next.verifying_key().as_bytes()));
                        let sealed_seed = self.seal_issuer_seed(&next_key_id, &seed)?;
                        let sequence_i64: i64 = sqlx::query_scalar(
                            "SELECT COALESCE(MAX(sequence), 0) + 1 \
                     FROM trellis_platform.issuer_rotations \
                     WHERE tenant_id = $1",
                        )
                        .bind(self.tenant_id())
                        .fetch_one(tx.conn())
                        .await?;
                        let sequence =
                            u64::try_from(sequence_i64).map_err(|_| AuthError::Unavailable)?;
                        let activated_at = now.saturating_add(i64::from(
                            self.settings.issuer_activation_delay_seconds,
                        ));
                        let rotation = SignedIssuerRotation {
                            format: ISSUER_ROTATION_FORMAT_V1.into(),
                            trellis_instance_id: self.settings.instance_id.clone(),
                            transport_audience: self.settings.account.clone(),
                            sequence: U64s::new(sequence),
                            previous_key_id,
                            next_key_id: next_key_id.clone(),
                            next_public_key: next_public_key.clone(),
                            activated_at,
                            // Authority the predecessor signed stays live until it
                            // expires, so a routine rotation interrupts nobody.
                            // Revocation, not rotation, ends a compromised key at once.
                            previous_retired_at: activated_at.saturating_add(i64::from(
                                self.settings.authority_lifetime_seconds,
                            )),
                            extensions: Default::default(),
                            critical: vec![],
                            signature: String::new(),
                        }
                        .sign(&signer)?;
                        // The successor is announced, not current: the predecessor
                        // keeps signing until the activation effect switches them.
                        sqlx::query(
                            "INSERT INTO trellis_platform.authorization_issuers ( \
                        key_id, public_key, sealed_private_seed, is_current, \
                        state, activated_at, maximum_acceptance_deadline, created_at \
                     ) VALUES ($1, $2, $3, FALSE, 'active', $4, $4, $5)",
                        )
                        .bind(&next_key_id)
                        .bind(&next_public_key)
                        .bind(&sealed_seed)
                        .bind(activated_at)
                        .bind(now)
                        .execute(tx.conn())
                        .await?;
                        tx.mark_issuer_changed();
                        // Its copies of the current catalogs are distributed now too.
                        resign_current_catalogs(
                            tx,
                            &rotation.previous_key_id,
                            &next_key_id,
                            &next,
                            now,
                        )
                        .await?;
                        sqlx::query(
                            "INSERT INTO trellis_platform.issuer_rotations ( \
                        tenant_id, sequence, previous_key_id, next_key_id, \
                        trellis_instance_id, transport_audience, signed_bytes, activated_at \
                     ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
                        )
                        .bind(self.tenant_id())
                        .bind(sequence_i64)
                        .bind(&rotation.previous_key_id)
                        .bind(&rotation.next_key_id)
                        .bind(&self.settings.instance_id)
                        .bind(&self.settings.account)
                        .bind(json(&rotation)?.into_bytes())
                        .bind(now)
                        .execute(tx.conn())
                        .await?;
                        let link = enqueue_effect(
                            tx,
                            self.tenant_id(),
                            "authority_publish",
                            &serde_json::json!({"kind": "rotation", "sequence": sequence}),
                            None,
                            now,
                        )
                        .await?;
                        let activation = enqueue_effect(
                            tx,
                            self.tenant_id(),
                            "issuer_activate",
                            &serde_json::json!({"sequence": sequence}),
                            Some(&link),
                            now,
                        )
                        .await?;
                        sqlx::query(
                            "UPDATE trellis_platform.post_commit_actions \
                     SET next_attempt_at = $1 \
                     WHERE action_id = $2",
                        )
                        .bind(activated_at)
                        .bind(&activation)
                        .execute(tx.conn())
                        .await?;
                        // Sessions renew on this notice, so revoking the retired
                        // key later spares the services among them. It follows the
                        // switch, so renewal is answered with the successor's
                        // authority.
                        enqueue_effect(
                            tx,
                            self.tenant_id(),
                            "issuer_notice",
                            &serde_json::json!({"sequence": sequence}),
                            Some(&activation),
                            now,
                        )
                        .await?;
                        Ok(rotation)
                    })
                })
                .await
            })
        })
        .await
    }

    /// Switch signing to an announced successor once its activation time came.
    ///
    /// The predecessor retires with the link's signed `previousRetiredAt` as
    /// its live deadline. Catalogs accepted during the announcement get the
    /// successor's copy now. Repeating a completed activation changes nothing.
    pub(crate) async fn activate_issuer(&self, sequence: u64, now: i64) -> Result<(), AuthError> {
        let sequence_i64 = i64::try_from(sequence).map_err(|_| AuthError::Denied)?;
        self.transaction("activate_issuer", |tx| {
            Box::pin(async move {
                let bytes: Option<Vec<u8>> = sqlx::query_scalar(
                    "SELECT signed_bytes \
                 FROM trellis_platform.issuer_rotations \
                 WHERE tenant_id = $1 AND sequence = $2",
                )
                .bind(self.tenant_id())
                .bind(sequence_i64)
                .fetch_optional(tx.conn())
                .await?;
                let bytes = bytes
                    .ok_or_else(|| AuthError::NotFound(format!("no issuer rotation {sequence}")))?;
                let rotation: SignedIssuerRotation = serde_json::from_slice(&bytes)?;
                if rotation.activated_at > now {
                    return Err(AuthError::Unavailable);
                }
                let current = self.current_issuer(tx.conn()).await?.key_id;
                if current == rotation.next_key_id {
                    return Ok(());
                }
                if current != rotation.previous_key_id {
                    return Err(AuthError::Conflict(format!(
                        "issuer rotation {sequence} does not follow the current key {current}"
                    )));
                }
                // retired_at is the end of live use, the signed deadline.
                sqlx::query(
                    "UPDATE trellis_platform.authorization_issuers \
                 SET is_current = FALSE, state = 'retired', retired_at = $1 \
                 WHERE key_id = $2 AND is_current = TRUE",
                )
                .bind(rotation.previous_retired_at)
                .bind(&rotation.previous_key_id)
                .execute(tx.conn())
                .await?;
                sqlx::query(
                    "UPDATE trellis_platform.authorization_issuers \
                 SET is_current = TRUE \
                 WHERE key_id = $1 AND state = 'active' AND revoked_at IS NULL",
                )
                .bind(&rotation.next_key_id)
                .execute(tx.conn())
                .await?;
                tx.mark_issuer_changed();
                let next = self.current_signer(tx.conn()).await?;
                resign_current_catalogs(
                    tx,
                    &rotation.previous_key_id,
                    &rotation.next_key_id,
                    &next,
                    now,
                )
                .await?;
                Ok(())
            })
        })
        .await
    }

    pub(super) async fn resolve_issuer_in(
        conn: &mut PgConnection,
        key_id: &str,
    ) -> Result<AuthorityIssuerKey, AuthError> {
        let row: Option<(String, String)> = sqlx::query_as(
            "SELECT public_key, state \
             FROM trellis_platform.authorization_issuers \
             WHERE key_id = $1",
        )
        .bind(key_id)
        .fetch_optional(&mut *conn)
        .await?;
        let (public, state) =
            row.ok_or_else(|| AuthError::NotFound(format!("no issuer key {key_id}")))?;
        Ok(AuthorityIssuerKey {
            key_id: key_id.into(),
            public_key: public,
            state: match state.as_str() {
                "active" => AuthorityIssuerState::Active,
                "retired" => AuthorityIssuerState::Retired,
                _ => AuthorityIssuerState::Revoked,
            },
        })
    }
}

/// The announced successor not yet signing, with its activation time.
pub(super) async fn pending_successor(
    conn: &mut PgConnection,
) -> Result<Option<(String, i64)>, AuthError> {
    let row: Option<(String, i64)> = sqlx::query_as(
        "SELECT key_id, activated_at \
         FROM trellis_platform.authorization_issuers \
         WHERE is_current = FALSE AND state = 'active' AND revoked_at IS NULL \
         LIMIT 1",
    )
    .fetch_optional(&mut *conn)
    .await?;
    Ok(row)
}

/// RFC 3339 text for an issuer time in a refusal message.
pub(super) fn rfc3339(seconds: i64) -> String {
    time::OffsetDateTime::from_unix_timestamp(seconds)
        .ok()
        .and_then(|time| {
            time.format(&time::format_description::well_known::Rfc3339)
                .ok()
        })
        .unwrap_or_else(|| seconds.to_string())
}

/// Accepted API catalogs outlive the key that signed them. The successor signs
/// a copy of each current one that lacks it, so later sessions reference its
/// copy and revoking the retired key strands no API.
async fn resign_current_catalogs(
    tx: &mut PgTx<'_>,
    previous_key_id: &str,
    next_key_id: &str,
    next: &SigningKey,
    now: i64,
) -> Result<(), AuthError> {
    let current: Vec<(String, Vec<u8>)> = sqlx::query_as(
        "SELECT s.tenant_id, s.signed_bytes \
         FROM trellis_platform.accepted_apis a \
         JOIN trellis_platform.api_verification_snapshots s \
           ON s.tenant_id = a.tenant_id AND s.source_digest IS NULL \
          AND s.api_id = a.api_id \
          AND s.generation = a.generation \
          AND s.accepted_revision = a.accepted_revision \
         WHERE s.issuer_key_id = $1 \
           AND NOT EXISTS ( \
               SELECT 1 FROM trellis_platform.api_verification_snapshots n \
               WHERE n.tenant_id = s.tenant_id AND n.source_digest IS NULL \
                 AND n.api_id = s.api_id \
                 AND n.generation = s.generation \
                 AND n.accepted_revision = s.accepted_revision \
                 AND n.issuer_key_id = $2 \
           )",
    )
    .bind(previous_key_id)
    .bind(next_key_id)
    .fetch_all(tx.conn())
    .await?;
    for (tenant_id, bytes) in current {
        let mut snapshot: trellis_protocol::SignedCatalogSnapshot = serde_json::from_slice(&bytes)?;
        snapshot.issuer_key_id = next_key_id.to_owned();
        snapshot.issued_at = now;
        let snapshot = snapshot.sign(next)?;
        let snapshot_digest = snapshot.digest()?;
        sqlx::query(
            "INSERT INTO trellis_platform.api_verification_snapshots ( \
                tenant_id, snapshot_digest, api_id, generation, \
                accepted_revision, issuer_key_id, signed_bytes, created_at \
             ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
        )
        .bind(&tenant_id)
        .bind(&snapshot_digest)
        .bind(&snapshot.api_id)
        .bind(i64::try_from(snapshot.generation.get()).map_err(|_| AuthError::Unavailable)?)
        .bind(i64::try_from(snapshot.accepted_revision.get()).map_err(|_| AuthError::Unavailable)?)
        .bind(next_key_id)
        .bind(json(&snapshot)?.into_bytes())
        .bind(now)
        .execute(tx.conn())
        .await?;
        enqueue_effect(
            tx,
            &tenant_id,
            "authority_publish",
            &serde_json::json!({"kind": "catalog", "digest": snapshot_digest}),
            None,
            now,
        )
        .await?;
    }
    Ok(())
}
