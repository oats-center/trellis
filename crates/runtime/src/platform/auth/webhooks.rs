//! Auth's part of webhook endpoints: their URLs, whether they are enabled,
//! the runtime settings a deployment chose, and the settings and secrets
//! their verifiers read. Intake reads all of it as one [`WebhookEndpointRecord`]
//! per endpoint the installed build declares.

use std::collections::{BTreeMap, BTreeSet};

use sqlx::PgConnection;
use trellis_idl::{ResourceDefinition, WebhookDefinition, WebhookVerifier};
use trellis_runtime_apis::__types::trellis::{
    AuthWebhookChange, AuthWebhookSetting, AuthWebhooksUpdateRequest, AuthWebhooksUpdateResponse,
};

use crate::platform::auth::rpc::{requested_id, DEPLOYMENT_KINDS};

use super::administration::Administration;
use super::config::WebhookSettingValue;
use super::oauth::storage::OAuthStorage;
use super::postgres::{decode, Mutation, PostgresAuthorizationStore};
use super::AuthError;

/// A new random URL ID: `WH`, then 128 random bits.
fn url_id() -> Result<String, AuthError> {
    trellis_protocol::model::TokenKind::WebhookUrl
        .generate()
        .map_err(|_| AuthError::Unavailable)
}

/// The URL's service segment: the deployment's name, lowercased, with runs of
/// anything but letters and digits made one `-`.
pub(super) fn service_name(title: &str) -> String {
    let mut name = String::new();
    for character in title.chars().flat_map(char::to_lowercase) {
        if character.is_ascii_alphanumeric() {
            name.push(character);
        } else if !name.ends_with('-') && !name.is_empty() {
            name.push('-');
        }
    }
    let name = name.trim_end_matches('-');
    let name: String = name.chars().take(63).collect();
    if name.is_empty() {
        "service".to_owned()
    } else {
        name
    }
}

/// Record an endpoint the deployment's build declares, giving it a URL the
/// first time. An endpoint declared again keeps its URL and enabled state.
pub(super) async fn declare_endpoint(
    conn: &mut PgConnection,
    deployment: &str,
    endpoint: &str,
    now: i64,
) -> Result<(), AuthError> {
    let (tenant_id, title): (String, String) = sqlx::query_as(
        "SELECT tenant_id, title FROM trellis_platform.deployments WHERE deployment_id = $1",
    )
    .bind(deployment)
    .fetch_one(&mut *conn)
    .await?;
    let inserted = sqlx::query(
        "INSERT INTO trellis_platform.webhook_endpoints ( \
             deployment_id, tenant_id, endpoint, service_name, enabled, created_at \
         ) \
         VALUES ($1, $2, $3, $4, TRUE, $5) \
         ON CONFLICT (deployment_id, endpoint) DO NOTHING",
    )
    .bind(deployment)
    .bind(&tenant_id)
    .bind(endpoint)
    .bind(service_name(&title))
    .bind(now)
    .execute(&mut *conn)
    .await?
    .rows_affected();
    if inserted == 1 {
        sqlx::query(
            "INSERT INTO trellis_platform.webhook_urls ( \
                 url_id, tenant_id, deployment_id, endpoint, current, created_at \
             ) \
             VALUES ($1, $2, $3, $4, TRUE, $5)",
        )
        .bind(url_id()?)
        .bind(&tenant_id)
        .bind(deployment)
        .bind(endpoint)
        .bind(now)
        .execute(&mut *conn)
        .await?;
    }
    Ok(())
}

/// The settings name a deployment-wide setting is stored under.
pub(crate) const DEPLOYMENT_WIDE: &str = "";

/// The stored name of a runtime setting, and whether it applies to the whole
/// deployment rather than one endpoint.
pub(crate) fn setting_name(
    setting: &AuthWebhookSetting,
) -> Result<(&'static str, bool), AuthError> {
    Ok(match setting {
        AuthWebhookSetting::RequestsPerSecond => ("requestsPerSecond", false),
        AuthWebhookSetting::Burst => ("burst", false),
        AuthWebhookSetting::FailuresPerMinute => ("failuresPerMinute", true),
        AuthWebhookSetting::MaxBody => ("maxBody", false),
        AuthWebhookSetting::DedupeWindow => ("dedupeWindow", false),
        AuthWebhookSetting::SyncDecideDeadline => ("syncDecideDeadline", false),
        AuthWebhookSetting::AsyncDecideDeadline => ("asyncDecideDeadline", false),
        AuthWebhookSetting::RotationOverlap => ("rotationOverlap", false),
        AuthWebhookSetting::RecordRetention => ("recordRetention", true),
        AuthWebhookSetting::IntakeRetention => ("intakeRetention", true),
        AuthWebhookSetting::IntakeMaxBytes => ("intakeMaxBytes", true),
        AuthWebhookSetting::Unknown(_) => {
            return Err(AuthError::Invalid("unknown webhook setting".into()))
        }
    })
}

/// `Auth.Webhooks.Update`: enable, disable, rotate or retire a URL, or set a
/// runtime setting. Each takes the capability that changes a service's
/// resources.
pub(super) async fn update(
    store: &PostgresAuthorizationStore,
    identity: &Mutation,
    input: &AuthWebhooksUpdateRequest,
    now: i64,
) -> Result<AuthWebhooksUpdateResponse, AuthError> {
    store
        .mutate("rpc.webhooks.update", identity, input, now, |tx| {
            Box::pin(async move {
                PostgresAuthorizationStore::require_administration(
                    tx.conn(),
                    &identity.actor,
                    Administration::ManagePrincipals,
                )
                .await?;
                let deployment = requested_id(&input.deployment_id, DEPLOYMENT_KINDS)?;
                let endpoint = input.endpoint.as_str();
                let row: Option<(String, bool)> = sqlx::query_as(
                    "SELECT tenant_id, enabled \
                 FROM trellis_platform.webhook_endpoints \
                 WHERE deployment_id = $1 \
                   AND endpoint = $2",
                )
                .bind(&deployment)
                .bind(endpoint)
                .fetch_optional(tx.conn())
                .await?;
                let (tenant_id, enabled) = row.ok_or_else(|| {
                    AuthError::NotFound(format!(
                        "deployment {deployment} has no webhook endpoint {endpoint}"
                    ))
                })?;
                let enabled = match &input.change {
                    AuthWebhookChange::Enable | AuthWebhookChange::Disable => {
                        let enable = input.change == AuthWebhookChange::Enable;
                        sqlx::query(
                            "UPDATE trellis_platform.webhook_endpoints \
                         SET enabled = $3 \
                         WHERE deployment_id = $1 \
                           AND endpoint = $2",
                        )
                        .bind(&deployment)
                        .bind(endpoint)
                        .bind(enable)
                        .execute(tx.conn())
                        .await?;
                        enable
                    }
                    AuthWebhookChange::RotateUrl => {
                        sqlx::query(
                            "UPDATE trellis_platform.webhook_urls \
                         SET current = FALSE \
                         WHERE deployment_id = $1 \
                           AND endpoint = $2",
                        )
                        .bind(&deployment)
                        .bind(endpoint)
                        .execute(tx.conn())
                        .await?;
                        sqlx::query(
                            "INSERT INTO trellis_platform.webhook_urls ( \
                             url_id, tenant_id, deployment_id, endpoint, current, created_at \
                         ) \
                         VALUES ($1, $2, $3, $4, TRUE, $5)",
                        )
                        .bind(url_id()?)
                        .bind(&tenant_id)
                        .bind(&deployment)
                        .bind(endpoint)
                        .bind(now)
                        .execute(tx.conn())
                        .await?;
                        enabled
                    }
                    AuthWebhookChange::RetireUrl => {
                        let retired = sqlx::query(
                            "DELETE FROM trellis_platform.webhook_urls \
                         WHERE deployment_id = $1 \
                           AND endpoint = $2 \
                           AND current = FALSE",
                        )
                        .bind(&deployment)
                        .bind(endpoint)
                        .execute(tx.conn())
                        .await?
                        .rows_affected();
                        if retired == 0 {
                            return Err(AuthError::Invalid(
                                "the endpoint has no earlier URL to retire; rotate it first".into(),
                            ));
                        }
                        enabled
                    }
                    AuthWebhookChange::Set => {
                        let setting = input
                            .setting
                            .as_ref()
                            .ok_or_else(|| AuthError::Invalid("set needs a setting".into()))?;
                        let (name, deployment_wide) = setting_name(setting)?;
                        match &input.value {
                            Some(trellis_protocol::model::Nullable::Value(value)) => {
                                let value = i64::try_from(value.0)
                                    .map_err(|_| AuthError::Invalid("value is too large".into()))?;
                                check_setting(name, value)?;
                                if deployment_wide {
                                    sqlx::query(
                                        "UPDATE trellis_platform.deployments \
                                     SET webhook_settings_json = webhook_settings_json || \
                                         jsonb_build_object($2::text, to_jsonb($3::bigint)) \
                                     WHERE deployment_id = $1",
                                    )
                                    .bind(&deployment)
                                    .bind(name)
                                    .bind(value)
                                    .execute(tx.conn())
                                    .await?;
                                } else {
                                    sqlx::query(
                                        "UPDATE trellis_platform.webhook_endpoints \
                                     SET settings_json = settings_json || \
                                         jsonb_build_object($3::text, to_jsonb($4::bigint)) \
                                     WHERE deployment_id = $1 \
                                       AND endpoint = $2",
                                    )
                                    .bind(&deployment)
                                    .bind(endpoint)
                                    .bind(name)
                                    .bind(value)
                                    .execute(tx.conn())
                                    .await?;
                                }
                            }
                            Some(trellis_protocol::model::Nullable::Null) | None => {
                                if deployment_wide {
                                    sqlx::query(
                                        "UPDATE trellis_platform.deployments \
                                     SET webhook_settings_json = webhook_settings_json - $2::text \
                                     WHERE deployment_id = $1",
                                    )
                                    .bind(&deployment)
                                    .bind(name)
                                    .execute(tx.conn())
                                    .await?;
                                } else {
                                    sqlx::query(
                                        "UPDATE trellis_platform.webhook_endpoints \
                                     SET settings_json = settings_json - $3::text \
                                     WHERE deployment_id = $1 \
                                       AND endpoint = $2",
                                    )
                                    .bind(&deployment)
                                    .bind(endpoint)
                                    .bind(name)
                                    .execute(tx.conn())
                                    .await?;
                                }
                            }
                        }
                        enabled
                    }
                    AuthWebhookChange::Unknown(_) => {
                        return Err(AuthError::Invalid("unknown webhook change".into()))
                    }
                };
                tx.mark_webhooks_changed();
                Ok(AuthWebhooksUpdateResponse {
                    endpoint: endpoint.to_owned(),
                    enabled,
                    extra: Default::default(),
                })
            })
        })
        .await
}

/// Bounds a deployment's value must respect, so a setting cannot disable a
/// protection by accident or exceed what intake can honor.
fn check_setting(name: &str, value: i64) -> Result<(), AuthError> {
    let (minimum, maximum) = match name {
        "requestsPerSecond" | "burst" | "failuresPerMinute" => (1, 1_000_000),
        "maxBody" => (1, 64 << 20),
        "dedupeWindow" => (1_000, 30 * 86_400_000),
        "syncDecideDeadline" => (1, 10_000),
        "asyncDecideDeadline" => (1, 60_000),
        "rotationOverlap" => (0, 30 * 86_400_000),
        "recordRetention" => (3_600_000, 3_650 * 86_400_000),
        // Longer than the longest async decide retry chain before every 10 min.
        "intakeRetention" => (3_600_000, 365 * 86_400_000),
        "intakeMaxBytes" => (1 << 20, 1 << 40),
        _ => return Err(AuthError::Invalid("unknown webhook setting".into())),
    };
    if value < minimum || value > maximum {
        return Err(AuthError::Invalid(format!(
            "{name} must be between {minimum} and {maximum}"
        )));
    }
    Ok(())
}

/// Decodes a JSONB settings object into a `BTreeMap<String, u64>`.
fn decode_settings_map(value: &serde_json::Value) -> BTreeMap<String, u64> {
    let mut map = BTreeMap::new();
    if let Some(obj) = value.as_object() {
        for (k, v) in obj {
            if let Some(n) = v.as_u64() {
                map.insert(k.clone(), n);
            }
        }
    }
    map
}

/// The deployments an administrator removed. Removal is final, so their
/// intake streams can go.
pub(crate) async fn removed_deployments(storage: &OAuthStorage) -> Result<Vec<String>, AuthError> {
    let rows: Vec<String> = sqlx::query_scalar(
        "SELECT deployment_id FROM trellis_platform.deployments WHERE state = 'revoked' AND tenant_id = $1",
    )
    .bind(storage.authority.tenant_id()).fetch_all(storage.authority.pool())
    .await?;
    Ok(rows)
}

/// Every deployment's own deployment-wide webhook settings, by deployment,
/// whether or not it still has an endpoint, so its records keep expiring.
pub(crate) async fn load_retention(
    storage: &OAuthStorage,
) -> Result<BTreeMap<String, BTreeMap<String, u64>>, AuthError> {
    let rows: Vec<(String, serde_json::Value)> = sqlx::query_as(
        "SELECT deployment_id, webhook_settings_json \
         FROM trellis_platform.deployments \
         WHERE tenant_id = $1 AND webhook_settings_json != '{}'::jsonb",
    )
    .bind(storage.authority.tenant_id())
    .fetch_all(storage.authority.pool())
    .await?;
    let mut settings: BTreeMap<String, BTreeMap<String, u64>> = BTreeMap::new();
    for (deployment, raw) in rows {
        let map = decode_settings_map(&raw);
        if !map.is_empty() {
            settings.insert(deployment, map);
        }
    }
    Ok(settings)
}

/// One endpoint as intake serves it.
#[derive(Clone, Debug)]
pub(crate) struct WebhookEndpointRecord {
    pub(crate) deployment_id: String,
    pub(crate) service_name: String,
    pub(crate) endpoint: String,
    pub(crate) title: String,
    pub(crate) description: String,
    pub(crate) definition: WebhookDefinition,
    pub(crate) deployment_enabled: bool,
    pub(crate) endpoint_enabled: bool,
    pub(crate) current_url: String,
    pub(crate) previous_urls: Vec<String>,
    /// Settings the deployment chose: the endpoint's own, then deployment-wide ones.
    pub(crate) settings: BTreeMap<String, u64>,
    /// The settings and secrets the verifiers name.
    pub(crate) values: BTreeMap<String, WebhookSettingValue>,
}

/// Every endpoint an installed build of a deployment that still exists
/// declares. Endpoints a newer build dropped are left out, so their URLs
/// answer 404 until a build declares them again.
pub(crate) async fn load_endpoints(
    storage: &OAuthStorage,
) -> Result<Vec<WebhookEndpointRecord>, AuthError> {
    use sqlx::{Connection, Executor};
    let mut conn = storage.authority.pool().acquire().await?;
    let mut tx = conn.begin().await?;
    tx.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        .await?;
    type EndpointRow = (
        String,
        String,
        String,
        bool,
        String,
        String,
        i64,
        String,
        serde_json::Value,
        serde_json::Value,
    );
    let rows: Vec<EndpointRow> = sqlx::query_as(
        "SELECT e.deployment_id, e.endpoint, e.service_name, e.enabled, d.state, \
                d.participant_id, d.binding_installed_revision, p.projection_json, \
                e.settings_json, d.webhook_settings_json \
         FROM trellis_platform.webhook_endpoints e \
         JOIN trellis_platform.deployments d ON d.deployment_id = e.deployment_id \
         JOIN trellis_platform.installed_participants p \
           ON p.tenant_id = d.tenant_id \
          AND p.participant_id = d.participant_id \
          AND p.revision = d.binding_installed_revision \
         WHERE d.tenant_id = $1 AND e.tenant_id = d.tenant_id AND d.state != 'revoked' \
           AND d.binding_installed_revision IS NOT NULL \
         ORDER BY e.deployment_id, e.endpoint",
    )
    .bind(storage.authority.tenant_id())
    .fetch_all(&mut *tx)
    .await?;
    let mut urls = BTreeMap::<_, Vec<_>>::new();
    let url_rows: Vec<(String, String, String, bool)> = sqlx::query_as(
        "SELECT deployment_id, endpoint, url_id, current FROM trellis_platform.webhook_urls \
         WHERE tenant_id = $1 ORDER BY created_at DESC",
    )
    .bind(storage.authority.tenant_id())
    .fetch_all(&mut *tx)
    .await?;
    for (deployment, endpoint, id, current) in url_rows {
        urls.entry((deployment, endpoint))
            .or_default()
            .push((id, current));
    }
    let mut graphs = BTreeMap::new();
    let mut records = Vec::new();
    for (
        deployment,
        endpoint,
        name,
        enabled,
        state,
        participant,
        revision,
        evidence,
        endpoint_settings,
        deployment_settings,
    ) in rows
    {
        let graph = match graphs.entry((participant.clone(), revision)) {
            std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
            std::collections::btree_map::Entry::Vacant(entry) => entry.insert(
                trellis_idl::compile_evidence(decode(&evidence)?)
                    .map_err(|error| AuthError::Invalid(error.to_string()))?,
            ),
        };
        let Some(definition) = graph
            .root_package()
            .participants()
            .values()
            .find(|definition| definition.identity().as_str() == participant)
        else {
            continue;
        };
        let Some((docs, declared)) =
            definition
                .resources()
                .iter()
                .find_map(|(local, resource)| match resource {
                    ResourceDefinition::Webhook {
                        docs,
                        endpoint: declared,
                    } if local.as_str() == endpoint => Some((docs, declared)),
                    _ => None,
                })
        else {
            continue;
        };
        let Some(urls) = urls.remove(&(deployment.clone(), endpoint.clone())) else {
            continue;
        };
        let mut current_url = None;
        let mut previous_urls = Vec::new();
        for (url, current) in urls {
            if current {
                current_url = Some(url);
            } else {
                previous_urls.push(url);
            }
        }
        let Some(current_url) = current_url else {
            continue;
        };
        let mut settings = decode_settings_map(&deployment_settings);
        for (k, v) in decode_settings_map(&endpoint_settings) {
            settings.insert(k, v);
        }
        let mut fields = BTreeSet::new();
        for verifier in &declared.verifiers {
            match verifier {
                WebhookVerifier::Hmac(hmac) => {
                    fields.insert(hmac.key.clone());
                }
                WebhookVerifier::Token { secret, .. } => {
                    fields.insert(secret.clone());
                }
                WebhookVerifier::Basic { username, password } => {
                    fields.insert(username.clone());
                    fields.insert(password.clone());
                }
                WebhookVerifier::Address { ranges } => {
                    fields.insert(ranges.clone());
                }
                WebhookVerifier::None => {}
            }
        }
        let values =
            super::config::webhook_settings(&mut tx, storage, &deployment, &fields).await?;
        records.push(WebhookEndpointRecord {
            deployment_id: deployment,
            service_name: name,
            endpoint,
            title: docs.title.clone(),
            description: docs.description.clone(),
            definition: (**declared).clone(),
            deployment_enabled: state == "active",
            endpoint_enabled: enabled,
            current_url,
            previous_urls,
            settings,
            values,
        });
    }
    tx.commit().await?;
    Ok(records)
}
