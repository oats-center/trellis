//! Moving a whole installation's configuration to another installation:
//! `trellis-server export` and `trellis-server import`.
//!
//! See `design/auth/installation-export.md`. An export reads the platform
//! database and the installation's NATS, and writes plain records, one entry
//! per record kind, each with its own format number, followed by one service
//! bundle per service and device deployment across all tenants. Secrets are
//! opened with this installation's storage key and carried in the clear inside
//! the passphrase-sealed file; an import seals them with its own key.
//!
//! An import runs while the target's server is stopped and its NATS runs. It
//! recreates every record it can in one transaction, skipping and reporting
//! one that existing data is in the way of, then loads each imported
//! deployment's data as a resumed service import does. `--check` runs the
//! same transaction and rolls it back.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::io::{Read, Write};
use std::path::Path;
use std::sync::Arc;

use base64::engine::general_purpose::STANDARD;
use base64::Engine as _;
use serde_json::{json, Map, Value};
use sqlx::PgConnection;
use trellis_protocol::model::IdKind;

use super::access_records::{
    self, AccessDocument, GrantRecord, Match, RoleRecord, SignIn, UserRef,
};
use super::postgres::{
    digest, AuthError, Mutation, PgTx, PostgresAuthorizationStore, DEFAULT_TENANT_ID,
    SYSTEM_TENANT_ID,
};
use super::service_bundles;
use super::OAuthStorage;

/// The first bytes of the content, before the container's format number.
const MAGIC: &[u8; 16] = b"TRELLIS-INSTALL\n";
/// The container format this build writes (v1 baseline for 0.100.0, carrying
/// all tenants' records and deployment bundles).
/// See `design/auth/installation-export.md`.
const FORMAT: u32 = 1;
/// The largest content chunk accepted, and the size this build writes.
const MAX_CHUNK: usize = 1 << 20;
const CHUNK: usize = 64 * 1024;
/// The largest record entry an import holds in memory, and the largest an
/// export writes.
const MAX_RECORDS: usize = 256 << 20;
/// Clients each installation registers for itself; only their sign-up
/// settings move.
const BUILTIN_CLIENTS: [&str; 2] = ["trellis.console", "trellis.cli"];

/// Every record kind with the format this build writes, and reads. A record
/// kind, entry or field this build does not write is damage. From the first
/// stable release on, a release that changes a kind's records gives it a new
/// format and converts each earlier stable release's to it.
mod http;
const KINDS: [(&str, u32); 17] = [
    ("signInSettings", 1),
    ("tenants", 1),
    ("oidcProviders", 1),
    ("packageRegistries", 1),
    ("users", 1),
    ("roles", 1),
    ("grants", 1),
    ("oidcRoleMappings", 1),
    ("oauthClients", 1),
    ("consents", 1),
    ("portalThemes", 1),
    ("state", 1),
    ("serviceAccounts", 1),
    ("httpApis", 1),
    ("httpMounts", 1),
    ("httpKeys", 1),
    ("hookSubscriptions", 1),
];

/// The fields this build writes and reads in a record of `kind`, as
/// [`misshapen`] takes a shape. A field that is not here is damage.
fn shape(kind: &str) -> Value {
    let fields = |list: &str| {
        Value::Object(
            list.split(',')
                .map(|field| (field.to_owned(), Value::Null))
                .collect(),
        )
    };
    match kind {
        "signInSettings" => {
            fields("local_users,local_sign_up,password_min_length,skip_account_confirmation")
        }
        "tenants" => fields(
            "tenant_id,title,description,state,quotas_json,instance_id,created_at,updated_at",
        ),
        "oidcProviders" => fields(
            "provider_id,issuer,display_name,client_id,issuer_certificate,config_json,\
            claim_freshness_seconds,state,revision,created_at,updated_at,client_secret",
        ),
        "packageRegistries" => fields("name,prefix,username,secret"),
        "users" => {
            let mut user =
                fields("userId,state,createdAt,defaultAdministrator,username,localSignIn");
            user["credentials"] = fields("password_hash,hash_profile,password_changed_at");
            user["identities"] = json!([fields(
                "provider,issuer,provider_subject,linked_at,last_seen_at,profile_json"
            )]);
            user["profile"] = fields(
                "displayName,givenName,familyName,displaySource,givenSource,familySource,\
                email,emailVerified,emailSource,emailProvider,picture,pictureProvider,\
                revision,updatedAt",
            );
            user
        }
        "roles" => {
            let mut role = fields("tenantId,roleId,title,description,newUsers,capabilities");
            role["members"] = json!([fields("userId,expiresAt")]);
            role
        }
        "grants" => fields("tenantId,userId,capability,expiresAt"),
        "oidcRoleMappings" => fields("mapping_id,provider_id,claim_name,claim_value,roles"),
        "oauthClients" => fields(
            "client_id,tenant_id,kind,display_name,redirect_uris_json,development,\
            implied_capabilities_json,metadata_json,state,revision,created_at,updated_at",
        ),
        "consents" => fields(
            "tenant_id,principal_id,client_id,binding_kind,binding_value,capability_tenant_id,\
            capability_id,decision,expires_at,grants",
        ),
        "portalThemes" => fields("client_id,theme_json,logo_format,logo,stylesheet"),
        "state" => {
            let mut state = fields(
                "tenantId,owner,userId,deploymentId,participantId,namespace,name,declaration,\
                revision,createdAt,updatedAt,value",
            );
            state["declaration"] = json!("object");
            state["history"] = json!([fields("revision,commitment,actual,state,changedAt")]);
            state["values"] = json!([fields("principalId,value")]);
            state
        }
        "serviceAccounts"=>fields("tenant_id,principal_id,state,service_account_name,version,created_at,grants,assignments"),
        "httpApis"=>fields("tenant_id,api_id,generation,revision,revisions"),
        "httpMounts"=>fields("tenant_id,mount_id,api_id,generation,revision,segment,starts_enabled,origins,version,anonymous_principals,control_projections"),
        "httpKeys"=>fields("tenant_id,key_id,owner_id,name,verifier,previous_verifier,overlap_until,expires_at,version,approved_at,last_used_at,apis,approvals"),
        "hookSubscriptions"=>fields("tenant_id,subscription_id,api_id,generation,revision,hook,filters,url,issuer_pem,secret,previous,overlap_until,subscriber,customer,version,created_at"),
        "meta" => {
            let mut meta =
                fields("format,trellisVersion,exportedAt,sourceInstallationId,sourceOrigin,kinds");
            meta["deploymentTenants"] = json!("object");
            meta
        }
        _ => Value::Null,
    }
}

/// The first part of `value` that does not fit `known`, a [`shape`]: a
/// field it does not name, or one whose JSON type differs, an object where
/// it names fields, a list where it has one, and an object for a field read
/// whole that it marks `"object"`; `None` when every part fits. A null
/// field holds nothing and fits anything.
fn misshapen(value: &Value, known: &Value, at: &str) -> Option<String> {
    let here = || {
        if at.is_empty() {
            ".".to_owned()
        } else {
            at.to_owned()
        }
    };
    match (value, known) {
        (Value::Null, _) => None,
        (Value::Object(fields), Value::Object(shape)) => fields.iter().find_map(|(name, field)| {
            let path = if at.is_empty() {
                name.clone()
            } else {
                format!("{at}.{name}")
            };
            match shape.get(name) {
                Some(shape) => misshapen(field, shape, &path),
                None => Some(path),
            }
        }),
        (Value::Array(items), Value::Array(shape)) => {
            items.iter().enumerate().find_map(|(index, item)| {
                let shape = if shape.len() == 1 {
                    shape.first()
                } else {
                    shape.get(index)
                };
                shape.and_then(|shape| misshapen(item, shape, &format!("{at}[]")))
            })
        }
        (_, Value::Object(_) | Value::Array(_)) => Some(here()),
        (value, Value::String(kind)) => (kind == "object" && !value.is_object()).then(here),
        _ => None,
    }
}

/// What an installation export leaves out, in plain words.
const NOT_CARRIED: [&str; 10] = [
    "sign-in sessions and app sessions: everyone signs in again",
    "the NATS operator, accounts and credentials",
    "the installation's TLS certificates",
    "the issuer signing keys",
    "the security audit, and job, event, health and webhook request history",
    "earlier settings revisions",
    "password reset and setup links that were not used",
    "device activation reviews",
    "deleted users, and APIs no deployment provides",
    "the exported administrator's account: its roles and grants go to this \
    installation's administrator",
];

fn damaged(detail: impl std::fmt::Display) -> AuthError {
    AuthError::Invalid(format!("the installation export is damaged: {detail}"))
}

fn io(error: std::io::Error) -> AuthError {
    AuthError::Invalid(format!("the installation export cannot be read: {error}"))
}

fn text(record: &Map<String, Value>, field: &str) -> String {
    record
        .get(field)
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned()
}

fn encode_opt_bytes(bytes: Option<Vec<u8>>) -> Value {
    match bytes {
        Some(b) => json!({ "base64": STANDARD.encode(b) }),
        None => Value::Null,
    }
}

fn decode_opt_bytes(value: Option<&Value>) -> Result<Option<Vec<u8>>, AuthError> {
    match value {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Object(obj)) => match obj.get("base64").and_then(Value::as_str) {
            Some(b64) => STANDARD
                .decode(b64)
                .map(Some)
                .map_err(|_| damaged("a binary value is not base64")),
            None => Err(damaged("a binary value is missing base64")),
        },
        _ => Err(damaged("a binary value has an unexpected type")),
    }
}

fn parse_json_field(record: &Map<String, Value>, field: &str) -> Result<Value, AuthError> {
    match record.get(field) {
        None | Some(Value::Null) => Ok(json!({})),
        Some(Value::String(s)) => {
            serde_json::from_str(s).map_err(|e| damaged(format!("{field}: {e}")))
        }
        Some(other) => Ok(other.clone()),
    }
}

// ---------------------------------------------------------------------------
// The container: named entries of length-prefixed chunks.

fn write_entry(out: &mut dyn Write, name: &str, data: &mut dyn Read) -> Result<(), AuthError> {
    let length = u16::try_from(name.len()).map_err(|_| damaged("an entry name is too long"))?;
    out.write_all(&length.to_be_bytes()).map_err(io)?;
    out.write_all(name.as_bytes()).map_err(io)?;
    let mut buffer = vec![0; CHUNK];
    loop {
        let read = data.read(&mut buffer).map_err(io)?;
        if read == 0 {
            break;
        }
        out.write_all(&u32::try_from(read).unwrap_or_default().to_be_bytes())
            .map_err(io)?;
        out.write_all(&buffer[..read]).map_err(io)?;
    }
    out.write_all(&0u32.to_be_bytes()).map_err(io)
}

/// The next entry's name, or `None` at the end of the content.
fn read_name(input: &mut dyn Read) -> Result<Option<String>, AuthError> {
    let mut length = [0; 2];
    match input.read(&mut length[..1]).map_err(io)? {
        0 => return Ok(None),
        _ => input.read_exact(&mut length[1..]).map_err(io)?,
    }
    let mut name = vec![0; usize::from(u16::from_be_bytes(length))];
    input.read_exact(&mut name).map_err(io)?;
    String::from_utf8(name)
        .map(Some)
        .map_err(|_| damaged("an entry name is not text"))
}

/// Copy the entry's chunks into `out`, refusing more than `limit` bytes.
fn read_entry(input: &mut dyn Read, out: &mut dyn Write, limit: usize) -> Result<(), AuthError> {
    let mut total = 0usize;
    loop {
        let mut length = [0; 4];
        input.read_exact(&mut length).map_err(io)?;
        let length = u32::from_be_bytes(length) as usize;
        if length == 0 {
            return Ok(());
        }
        if length > MAX_CHUNK {
            return Err(damaged("a chunk is too long"));
        }
        total += length;
        if total > limit {
            return Err(damaged("an entry is too large"));
        }
        let mut chunk = vec![0; length];
        input.read_exact(&mut chunk).map_err(io)?;
        out.write_all(&chunk).map_err(io)?;
    }
}

// ---------------------------------------------------------------------------
// Export.

/// Write each kind's records as entries an import reads: one or more
/// `records/<kind>.json` entries, each at most `limit` bytes, so a kind with
/// more records than one entry holds is split across several. A single
/// record larger than `limit` fails the export, which then writes no file.
fn write_records(
    out: &mut dyn Write,
    records: &BTreeMap<&'static str, Vec<Value>>,
    limit: usize,
) -> Result<(), AuthError> {
    for (kind, format) in KINDS {
        let name = format!("records/{kind}.json");
        let empty = serde_json::to_vec(&json!({ "kind": kind, "format": format, "records": [] }))?;
        let mut batch: Vec<Vec<u8>> = Vec::new();
        let mut size = empty.len();
        let mut flush = |batch: &mut Vec<Vec<u8>>| -> Result<(), AuthError> {
            let mut entry = empty[..empty.len() - 2].to_vec();
            for (index, record) in batch.iter().enumerate() {
                if index > 0 {
                    entry.push(b',');
                }
                entry.extend_from_slice(record);
            }
            entry.extend_from_slice(b"]}");
            batch.clear();
            write_entry(out, &name, &mut entry.as_slice())
        };
        let kind_records = records.get(kind).map(Vec::as_slice).unwrap_or_default();
        for record in kind_records {
            let record = serde_json::to_vec(record)?;
            if empty.len() + record.len() > limit {
                return Err(AuthError::Invalid(format!(
                    "a {kind} record takes {} bytes, more than the {limit} an import reads in \
                    one entry",
                    record.len()
                )));
            }
            let added = record.len() + usize::from(!batch.is_empty());
            if size + added > limit {
                flush(&mut batch)?;
                size = empty.len();
            }
            size += record.len() + usize::from(!batch.is_empty());
            batch.push(record);
        }
        if !batch.is_empty() || kind_records.is_empty() {
            flush(&mut batch)?;
        }
    }
    Ok(())
}

/// The records of each kind across all tenants, read in one transaction.
pub(super) async fn read_records(
    conn: &mut PgConnection,
    storage: &OAuthStorage,
    now: i64,
) -> Result<BTreeMap<&'static str, Vec<Value>>, AuthError> {
    let mut records: BTreeMap<&'static str, Vec<Value>> = BTreeMap::new();

    // Sign-in settings (single-row installation table).
    let sign_in: Option<(bool, bool, i32, bool)> = sqlx::query_as(
        "SELECT local_users, local_sign_up, password_min_length, skip_account_confirmation \
         FROM trellis_platform.installation \
         WHERE id = 1",
    )
    .fetch_optional(&mut *conn)
    .await?;
    records.insert(
        "signInSettings",
        sign_in
            .map(|(local_users, local_sign_up, password_min_length, skip)| {
                let mut settings = json!({
                    "local_users": local_users,
                    "local_sign_up": local_sign_up,
                    "password_min_length": password_min_length,
                });
                // Keep the original record when confirmation is on. Earlier
                // exports have no such field and always asked the user.
                if skip {
                    settings["skip_account_confirmation"] = json!(true);
                }
                vec![settings]
            })
            .unwrap_or_default(),
    );

    // Tenants (all non-system tenants).
    type TenantRow = (
        String,
        String,
        String,
        String,
        Value,
        Option<String>,
        i64,
        i64,
    );
    let tenant_rows: Vec<TenantRow> = sqlx::query_as(
        "SELECT tenant_id, title, description, state, quotas_json, instance_id, \
                created_at, updated_at \
         FROM trellis_platform.tenants \
         WHERE tenant_id != $1 \
         ORDER BY tenant_id",
    )
    .bind(SYSTEM_TENANT_ID)
    .fetch_all(&mut *conn)
    .await?;
    records.insert(
        "tenants",
        tenant_rows
            .into_iter()
            .map(
                |(
                    tenant_id,
                    title,
                    description,
                    state,
                    quotas_json,
                    instance_id,
                    created_at,
                    updated_at,
                )| {
                    json!({
                        "tenant_id": tenant_id,
                        "title": title,
                        "description": description,
                        "state": state,
                        "quotas_json": quotas_json,
                        "instance_id": instance_id,
                        "created_at": created_at,
                        "updated_at": updated_at,
                    })
                },
            )
            .collect(),
    );

    // OIDC providers & their embedded role mappings.
    type OidcRow = (
        String,
        String,
        String,
        String,
        Option<Vec<u8>>,
        Option<Vec<u8>>,
        Value,
        Value,
        i64,
        String,
        i64,
        i64,
        i64,
    );
    let oidc_rows: Vec<OidcRow> = sqlx::query_as(
        "SELECT provider_id, issuer, display_name, client_id, sealed_client_secret, \
                issuer_certificate, config_json, role_mappings_json, claim_freshness_seconds, \
                state, revision, created_at, updated_at \
         FROM trellis_platform.oidc_providers \
         ORDER BY provider_id",
    )
    .fetch_all(&mut *conn)
    .await?;
    let mut providers = Vec::new();
    let mut mappings = Vec::new();
    for (
        provider_id,
        issuer,
        display_name,
        client_id,
        sealed_client_secret,
        issuer_certificate,
        config_json,
        role_mappings_json,
        claim_freshness_seconds,
        state,
        revision,
        created_at,
        updated_at,
    ) in oidc_rows
    {
        if state != "deleted" {
            let secret = storage
                .upstream_client_secret(&provider_id, sealed_client_secret.as_deref())
                .map_err(|_| AuthError::Unavailable)?
                .map(|secret| secret.secret().clone());
            providers.push(json!({
                "provider_id": provider_id,
                "issuer": issuer,
                "display_name": display_name,
                "client_id": client_id,
                "issuer_certificate": encode_opt_bytes(issuer_certificate),
                "config_json": config_json,
                "claim_freshness_seconds": claim_freshness_seconds,
                "state": state,
                "revision": revision,
                "created_at": created_at,
                "updated_at": updated_at,
                "client_secret": secret,
            }));
        }
        if let Some(entries) = role_mappings_json.as_array() {
            for entry in entries {
                let mapping_id = entry
                    .get("mappingId")
                    .or_else(|| entry.get("mapping_id"))
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                let claim_name = entry
                    .get("claimName")
                    .or_else(|| entry.get("claim_name"))
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                let claim_value = entry
                    .get("claimValue")
                    .or_else(|| entry.get("claim_value"))
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                let roles: Vec<Value> = entry
                    .get("roles")
                    .or_else(|| entry.get("roleIds"))
                    .and_then(Value::as_array)
                    .map(|arr| {
                        arr.iter()
                            .filter_map(|item| {
                                item.as_str()
                                    .or_else(|| {
                                        item.get("roleId")
                                            .or_else(|| item.get("role_id"))
                                            .and_then(Value::as_str)
                                    })
                                    .map(|s| Value::String(s.to_owned()))
                            })
                            .collect()
                    })
                    .unwrap_or_default();
                mappings.push(json!({
                    "mapping_id": mapping_id,
                    "provider_id": provider_id,
                    "claim_name": claim_name,
                    "claim_value": claim_value,
                    "roles": roles,
                }));
            }
        }
    }
    records.insert("oidcProviders", providers);
    records.insert("oidcRoleMappings", mappings);

    // Package registries.
    type RegistryRow = (String, String, Option<String>, Option<Vec<u8>>);
    let reg_rows: Vec<RegistryRow> = sqlx::query_as(
        "SELECT name, prefix, username, sealed_secret \
         FROM trellis_platform.package_registries \
         ORDER BY name",
    )
    .fetch_all(&mut *conn)
    .await?;
    let mut registries = Vec::new();
    for (name, prefix, username, sealed_secret) in reg_rows {
        let secret = sealed_secret
            .map(|sealed| {
                let plain =
                    storage
                        .authority
                        .unseal_bytes(super::registries::SEAL, &name, &sealed)?;
                serde_json::from_slice::<String>(&plain).map_err(AuthError::from)
            })
            .transpose()?;
        registries.push(json!({
            "name": name,
            "prefix": prefix,
            "username": username,
            "secret": secret,
        }));
    }
    records.insert("packageRegistries", registries);

    // Users.
    let administrator: Option<String> = sqlx::query_scalar(
        "SELECT bootstrap_admin_principal_id FROM trellis_platform.installation WHERE id = 1",
    )
    .fetch_optional(&mut *conn)
    .await?
    .flatten();
    let user_rows: Vec<(String, String, i64, Option<Value>)> = sqlx::query_as(
        "SELECT principal_id, state, created_at, profile_json \
         FROM trellis_platform.principals \
         WHERE kind = 'user' \
           AND state != 'revoked' \
         ORDER BY principal_id",
    )
    .fetch_all(&mut *conn)
    .await?;
    let mut users = Vec::new();
    for (user_id, state, created_at, profile_json) in user_rows {
        let username: Option<String> = sqlx::query_scalar(
            "SELECT provider_subject \
             FROM trellis_platform.provider_identities \
             WHERE principal_id = $1 \
               AND provider = 'local' \
             UNION ALL \
             SELECT normalized_username \
             FROM trellis_platform.local_credentials \
             WHERE principal_id = $1 \
             LIMIT 1",
        )
        .bind(&user_id)
        .fetch_optional(&mut *conn)
        .await?;
        let credentials: Option<(Option<String>, i64, i64)> = sqlx::query_as(
            "SELECT password_hash, hash_profile, password_changed_at \
             FROM trellis_platform.local_credentials \
             WHERE principal_id = $1",
        )
        .bind(&user_id)
        .fetch_optional(&mut *conn)
        .await?;
        type IdRow = (String, Option<String>, String, i64, i64, Option<Value>);
        let id_rows: Vec<IdRow> = sqlx::query_as(
            "SELECT i.provider, o.issuer, i.provider_subject, i.linked_at, i.last_seen_at, \
                    i.profile_json \
             FROM trellis_platform.provider_identities i \
             LEFT JOIN trellis_platform.oidc_providers o ON o.provider_id = i.provider \
             WHERE i.principal_id = $1 \
               AND i.provider != 'local' \
             ORDER BY i.provider, i.provider_subject",
        )
        .bind(&user_id)
        .fetch_all(&mut *conn)
        .await?;
        let identities: Vec<Value> = id_rows
            .into_iter()
            .map(
                |(provider, issuer, provider_subject, linked_at, last_seen_at, id_profile)| {
                    json!({
                        "provider": provider,
                        "issuer": issuer,
                        "provider_subject": provider_subject,
                        "linked_at": linked_at,
                        "last_seen_at": last_seen_at,
                        "profile_json": id_profile,
                    })
                },
            )
            .collect();
        let local_sign_in: bool = sqlx::query_scalar(
            "SELECT EXISTS( \
                 SELECT 1 \
                 FROM trellis_platform.provider_identities \
                 WHERE principal_id = $1 \
                   AND provider = 'local' \
             )",
        )
        .bind(&user_id)
        .fetch_one(&mut *conn)
        .await?;
        let credentials_val =
            credentials.map(|(password_hash, hash_profile, password_changed_at)| {
                json!({
                    "password_hash": password_hash,
                    "hash_profile": hash_profile,
                    "password_changed_at": password_changed_at,
                })
            });
        users.push(json!({
            "userId": user_id,
            "state": state,
            "createdAt": created_at,
            "defaultAdministrator": administrator.as_deref() == Some(user_id.as_str()),
            "username": username,
            "localSignIn": local_sign_in,
            "credentials": credentials_val,
            "identities": identities,
            "profile": profile_json,
        }));
    }
    records.insert("users", users);

    // Roles and grants across all tenants.
    let access = access_records::read_access(&mut *conn, None, now).await?;
    records.insert(
        "roles",
        access
            .roles
            .iter()
            .map(serde_json::to_value)
            .collect::<Result<_, _>>()?,
    );
    records.insert(
        "grants",
        access
            .grants
            .iter()
            .map(serde_json::to_value)
            .collect::<Result<_, _>>()?,
    );

    // OAuth clients across all tenants.
    type ClientRow = (
        String,
        String,
        String,
        String,
        Value,
        bool,
        Value,
        Value,
        String,
        i64,
        i64,
        i64,
    );
    let client_rows: Vec<ClientRow> = sqlx::query_as(
        "SELECT client_id, tenant_id, kind, display_name, redirect_uris_json, development, \
                implied_capabilities_json, metadata_json, state, revision, created_at, updated_at \
         FROM trellis_platform.oauth_clients \
         WHERE state != 'deleted' \
         ORDER BY client_id",
    )
    .fetch_all(&mut *conn)
    .await?;
    records.insert(
        "oauthClients",
        client_rows
            .into_iter()
            .map(
                |(
                    client_id,
                    tenant_id,
                    kind,
                    display_name,
                    redirect_uris_json,
                    development,
                    implied_capabilities_json,
                    metadata_json,
                    state,
                    revision,
                    created_at,
                    updated_at,
                )| {
                    json!({
                        "client_id": client_id,
                        "tenant_id": tenant_id,
                        "kind": kind,
                        "display_name": display_name,
                        "redirect_uris_json": redirect_uris_json,
                        "development": development,
                        "implied_capabilities_json": implied_capabilities_json,
                        "metadata_json": metadata_json,
                        "state": state,
                        "revision": revision,
                        "created_at": created_at,
                        "updated_at": updated_at,
                    })
                },
            )
            .collect(),
    );

    // Remembered consents across all tenants.
    type ConsentRow = (
        String,
        String,
        String,
        String,
        String,
        String,
        String,
        String,
        Option<i64>,
        String,
    );
    let consent_rows: Vec<ConsentRow> = sqlx::query_as(
        "SELECT c.tenant_id, c.principal_id, c.client_id, c.binding_kind, c.binding_value, \
                c.capability_tenant_id, c.capability_id, c.decision, c.expires_at, ci.grants \
         FROM trellis_platform.remembered_consent c \
         JOIN trellis_platform.capability_identities ci \
           ON ci.tenant_id = c.capability_tenant_id \
          AND ci.capability_id = c.capability_id \
          AND ci.identity_generation = c.capability_generation \
          AND ci.state = 'active' \
          AND ci.consent_revision = c.consent_revision \
         JOIN trellis_platform.principals p ON p.principal_id = c.principal_id \
         WHERE p.kind = 'user' \
           AND p.state != 'revoked' \
         ORDER BY c.tenant_id, c.principal_id, c.client_id, c.capability_id",
    )
    .fetch_all(&mut *conn)
    .await?;
    records.insert(
        "consents",
        consent_rows
            .into_iter()
            .map(
                |(
                    tenant_id,
                    principal_id,
                    client_id,
                    binding_kind,
                    binding_value,
                    capability_tenant_id,
                    capability_id,
                    decision,
                    expires_at,
                    grants,
                )| {
                    json!({
                        "tenant_id": tenant_id,
                        "principal_id": principal_id,
                        "client_id": client_id,
                        "binding_kind": binding_kind,
                        "binding_value": binding_value,
                        "capability_tenant_id": capability_tenant_id,
                        "capability_id": capability_id,
                        "decision": decision,
                        "expires_at": expires_at,
                        "grants": grants,
                    })
                },
            )
            .collect(),
    );

    // Portal themes.
    type ThemeRow = (
        String,
        Value,
        Option<String>,
        Option<Vec<u8>>,
        Option<String>,
    );
    let theme_rows: Vec<ThemeRow> = sqlx::query_as(
        "SELECT client_id, theme_json, logo_format, logo, stylesheet \
         FROM trellis_platform.portal_themes \
         ORDER BY client_id",
    )
    .fetch_all(&mut *conn)
    .await?;
    records.insert(
        "portalThemes",
        theme_rows
            .into_iter()
            .map(|(client_id, theme_json, logo_format, logo, stylesheet)| {
                json!({
                    "client_id": client_id,
                    "theme_json": theme_json,
                    "logo_format": logo_format,
                    "logo": encode_opt_bytes(logo),
                    "stylesheet": stylesheet,
                })
            })
            .collect(),
    );

    http::read(conn, storage, now, &mut records).await?;
    Ok(records)
}

/// A State resource of a user or device, read in the export's transaction,
/// whose values are read from NATS afterwards.
enum StateResource {
    /// A user's value, at `key`.
    User { record: Value, key: String },
    /// A device deployment's values, one per device: the key prefix, and
    /// each device's principal by the key suffix its values have.
    Device {
        record: Value,
        prefix: String,
        devices: BTreeMap<String, String>,
    },
}

/// The ready State resources of live users and of carried device
/// deployments across all tenants.
async fn read_state(conn: &mut PgConnection) -> Result<Vec<StateResource>, AuthError> {
    let mut found = Vec::new();
    type UserStateRow = (
        String,
        String,
        Option<Value>,
        String,
        Value,
        Option<String>,
        i64,
        i64,
        i64,
        Value,
    );
    let user_rows: Vec<UserStateRow> = sqlx::query_as(
        "SELECT r.tenant_id, r.owner_id, r.namespace_json, r.local_name, r.commitment_json, \
                r.physical_id, r.revision, r.created_at, r.updated_at, r.history_json \
         FROM trellis_platform.resources r \
         JOIN trellis_platform.principals p ON p.principal_id = r.owner_id \
         WHERE r.owner_kind = 'user' \
           AND r.kind = 'state' \
           AND r.state = 'ready' \
           AND p.kind = 'user' \
           AND p.state != 'revoked' \
         ORDER BY r.tenant_id, r.owner_id, r.resource_id",
    )
    .fetch_all(&mut *conn)
    .await?;
    for (
        tenant_id,
        owner_id,
        namespace_json,
        local_name,
        commitment_json,
        physical_id,
        revision,
        created_at,
        updated_at,
        history_json,
    ) in user_rows
    {
        found.push(StateResource::User {
            key: physical_id.unwrap_or_default(),
            record: json!({
                "tenantId": tenant_id,
                "owner": "user",
                "userId": owner_id,
                "namespace": namespace_json.unwrap_or(Value::Null),
                "name": local_name,
                "declaration": commitment_json,
                "revision": revision,
                "createdAt": created_at,
                "updatedAt": updated_at,
                "history": history_json,
            }),
        });
    }

    type DeviceStateRow = (String, String, Option<String>, String, Option<String>);
    let device_rows: Vec<DeviceStateRow> = sqlx::query_as(
        "SELECT r.tenant_id, r.owner_id, r.participant_id, r.local_name, r.physical_id \
         FROM trellis_platform.resources r \
         JOIN trellis_platform.deployments d ON d.deployment_id = r.owner_id \
         WHERE r.owner_kind = 'deployment' \
           AND r.kind = 'state' \
           AND r.state = 'ready' \
           AND d.state != 'revoked' \
           AND d.participant_kind = 'device' \
           AND d.participant_id NOT LIKE 'trellis.%' \
         ORDER BY r.tenant_id, r.owner_id, r.local_name",
    )
    .fetch_all(&mut *conn)
    .await?;
    for (tenant_id, deployment_id, participant_id, name, physical_id) in device_rows {
        let participant_id = participant_id.unwrap_or_default();
        let mut devices = BTreeMap::new();
        let device_instances: Vec<(String, String)> = sqlx::query_as(
            "SELECT principal_id, instance_id \
             FROM trellis_platform.instances \
             WHERE deployment_id = $1 \
               AND identity_state = 'active' \
               AND state IN ('active', 'disabled')",
        )
        .bind(&deployment_id)
        .fetch_all(&mut *conn)
        .await?;
        for (principal, instance_id) in device_instances {
            let (suffix, _) = PostgresAuthorizationStore::state_namespace(
                &principal,
                &trellis_protocol::SessionBinding::Device {
                    deployment_id: deployment_id.clone(),
                    instance_id,
                    participant_id: participant_id.clone(),
                },
                &name,
            )?;
            devices.insert(suffix, principal);
        }
        found.push(StateResource::Device {
            prefix: format!("{}.", physical_id.unwrap_or_default()),
            devices,
            record: json!({
                "tenantId": tenant_id,
                "owner": "device",
                "deploymentId": deployment_id,
                "participantId": participant_id,
                "name": name,
            }),
        });
    }
    Ok(found)
}

/// The `state` records of `resources`, with their values read from the
/// State bucket. A value no carried device owns stays behind.
async fn state_records(
    nats: &async_nats::Client,
    resources: Vec<StateResource>,
) -> Result<Vec<Value>, AuthError> {
    if resources.is_empty() {
        return Ok(Vec::new());
    }
    let store = crate::platform::state::existing_store(&async_nats::jetstream::new(nats.clone()))
        .await
        .map_err(|error| AuthError::Broker(error.to_string()))?
        .ok_or_else(|| {
            AuthError::Broker(format!(
                "{} State resources are registered, and this installation's NATS has no \
                State bucket to read their values from; restore its JetStream, for example \
                from a backup, before exporting",
                resources.len()
            ))
        })?;
    let value = |entry: Option<async_nats::jetstream::kv::Entry>| {
        entry
            .filter(|entry| entry.operation == async_nats::jetstream::kv::Operation::Put)
            .map(|entry| json!({ "base64": STANDARD.encode(&entry.value) }))
    };
    let mut keys = None;
    let mut records = Vec::new();
    for resource in resources {
        match resource {
            StateResource::User { mut record, key } => {
                let entry = store
                    .entry(&key)
                    .await
                    .map_err(|error| AuthError::Broker(error.to_string()))?;
                record["value"] = value(entry).unwrap_or(Value::Null);
                records.push(record);
            }
            StateResource::Device {
                mut record,
                prefix,
                devices,
            } => {
                if keys.is_none() {
                    let mut listed = Vec::new();
                    let mut stream = store
                        .keys()
                        .await
                        .map_err(|error| AuthError::Broker(error.to_string()))?;
                    while let Some(key) = futures_util::StreamExt::next(&mut stream).await {
                        listed.push(key.map_err(|error| AuthError::Broker(error.to_string()))?);
                    }
                    keys = Some(listed);
                }
                let mut values = Vec::new();
                for key in keys.iter().flatten() {
                    let Some(principal) = key
                        .strip_prefix(&prefix)
                        .and_then(|suffix| devices.get(suffix))
                    else {
                        continue;
                    };
                    let entry = store
                        .entry(key)
                        .await
                        .map_err(|error| AuthError::Broker(error.to_string()))?;
                    if let Some(value) = value(entry) {
                        values.push(json!({ "principalId": principal, "value": value }));
                    }
                }
                record["values"] = Value::Array(values);
                records.push(record);
            }
        }
    }
    Ok(records)
}

/// Write the installation behind `storage` and `nats` into `out` as content
/// of an installation export across all tenants, and return its report.
pub(crate) async fn export(
    storage: &OAuthStorage,
    nats: &async_nats::Client,
    directory: &Path,
    out: &mut dyn Write,
) -> Result<Value, AuthError> {
    let (mut records, deployments, administrator, state) = {
        let mut conn = storage.authority.pool().acquire().await?;
        let administrator: String = sqlx::query_scalar(
            "SELECT bootstrap_admin_principal_id \
             FROM trellis_platform.installation \
             WHERE id = 1",
        )
        .fetch_optional(&mut *conn)
        .await?
        .flatten()
        .ok_or_else(|| {
            AuthError::Invalid(
                "the installation has no administrator yet; finish its setup first".into(),
            )
        })?;
        let deployments: Vec<(String, String, String)> = sqlx::query_as(
            "SELECT tenant_id, deployment_id, title \
             FROM trellis_platform.deployments \
             WHERE state != 'revoked' \
               AND participant_kind IN ('service', 'device') \
               AND participant_id NOT LIKE 'trellis.%' \
             ORDER BY tenant_id, deployment_id",
        )
        .fetch_all(&mut *conn)
        .await?;
        let now = crate::clock::unix_now();
        let records = read_records(&mut conn, storage, now).await?;
        let state = read_state(&mut conn).await?;
        (records, deployments, administrator, state)
    };
    records.insert("state", state_records(nats, state).await?);
    let settings = storage.authority.settings.clone();
    let exported_at = crate::clock::unix_now();
    let kinds: BTreeMap<&str, u32> = KINDS.into_iter().collect();
    let meta = json!({
        "format": FORMAT,
        "trellisVersion": env!("CARGO_PKG_VERSION"),
        "exportedAt": exported_at,
        "sourceInstallationId": settings.instance_id,
        "sourceOrigin": settings.oauth_origin(),
        "kinds": kinds,
        "deploymentTenants": deployments.iter().map(|(tenant, id, _)| (id, tenant)).collect::<BTreeMap<_, _>>(),
    });
    out.write_all(MAGIC).map_err(io)?;
    out.write_all(&FORMAT.to_be_bytes()).map_err(io)?;
    write_entry(out, "meta.json", &mut serde_json::to_vec(&meta)?.as_slice())?;
    let mut counts = Map::new();
    for (kind, _) in KINDS {
        counts.insert(
            kind.to_owned(),
            json!(records.get(kind).map_or(0, Vec::len)),
        );
    }
    write_records(out, &records, MAX_RECORDS)?;
    let mut exported = Vec::new();
    for (tenant_id, deployment_id, title) in deployments {
        let tenant_storage = storage.for_tenant(&tenant_id);
        let quiet = |_: &str, _: u64| std::future::ready(Ok::<(), AuthError>(()));
        let content = service_bundles::export_content(
            &tenant_storage,
            nats,
            directory,
            &administrator,
            &deployment_id,
            true,
            &quiet,
        )
        .await?;
        let (size, report) = (content.size, content.report);
        write_entry(
            out,
            &format!("deployments/{deployment_id}.bundle"),
            &mut content.spool.reader()?,
        )?;
        exported.push(json!({
            "tenantId": tenant_id,
            "deploymentId": deployment_id,
            "title": title,
            "size": size,
            "resources": report["resources"],
            "leftBehind": report["leftBehind"],
        }));
    }
    Ok(json!({
        "sourceInstallationId": meta["sourceInstallationId"],
        "sourceOrigin": meta["sourceOrigin"],
        "exportedAt": exported_at,
        "records": counts,
        "deployments": exported,
        "notCarried": NOT_CARRIED,
    }))
}

// ---------------------------------------------------------------------------
// Import.

/// What a read installation export holds: records by kind, and each
/// deployment's bundle content in a file of its own.
pub(super) struct Received {
    pub(super) meta: Value,
    pub(super) records: BTreeMap<String, Vec<Value>>,
    pub(super) bundles: Vec<(String, Arc<service_bundles::Spool>)>,
}

/// Read the content `input` holds, refusing a record entry larger than
/// `limit` bytes, and spool each bundle into `directory`.
fn receive(input: &mut dyn Read, directory: &Path, limit: usize) -> Result<Received, AuthError> {
    let mut header = [0; 20];
    input.read_exact(&mut header).map_err(io)?;
    if &header[..16] != MAGIC {
        return Err(damaged("it is not a Trellis installation export"));
    }
    let format = u32::from_be_bytes([header[16], header[17], header[18], header[19]]);
    if format != FORMAT {
        return Err(AuthError::Invalid(format!(
            "the export has container format {format}, and this Trellis {} reads format \
            {FORMAT}; a later release made it, so import it into that release or a later one",
            env!("CARGO_PKG_VERSION")
        )));
    }
    let mut received = Received {
        meta: Value::Null,
        records: BTreeMap::new(),
        bundles: Vec::new(),
    };
    while let Some(name) = read_name(input)? {
        if received.meta.is_null() && name != "meta.json" {
            return Err(damaged(format!("its first entry is {name}, not meta.json")));
        }
        let kind = name
            .strip_prefix("records/")
            .and_then(|rest| rest.strip_suffix(".json"));
        let bundle = name
            .strip_prefix("deployments/")
            .and_then(|rest| rest.strip_suffix(".bundle"));
        if name != "meta.json" && kind.is_none() && bundle.is_none() {
            return Err(damaged(format!("it has an entry {name} no Trellis writes")));
        }
        if let Some(deployment) = bundle {
            if trellis_protocol::model::parse_id(
                deployment,
                &[IdKind::ServiceDeployment, IdKind::DeviceDeployment],
            )
            .is_err()
            {
                return Err(damaged(format!("entry {name}")));
            }
            let (spool, mut writer) = service_bundles::Spool::create(directory)?;
            read_entry(input, &mut writer, usize::MAX)?;
            writer.finish()?;
            received.bundles.push((deployment.to_owned(), spool));
            continue;
        }
        let mut bytes = Vec::new();
        read_entry(input, &mut bytes, limit)?;
        let mut document: Value =
            serde_json::from_slice(&bytes).map_err(|error| damaged(format!("{name}: {error}")))?;
        let Some(object) = document.as_object_mut() else {
            return Err(damaged(format!("{name} is not a JSON object")));
        };
        let Some(kind) = kind else {
            if !received.meta.is_null() {
                return Err(damaged("it has a second meta.json"));
            }
            let made_by = document["trellisVersion"]
                .as_str()
                .ok_or_else(|| damaged("meta.json names no Trellis version"))?;
            service_bundles::importable(made_by, env!("CARGO_PKG_VERSION"), "the export")?;
            if let Some(field) = misshapen(&document, &shape("meta"), "") {
                return Err(damaged(format!(
                    "meta.json: field {field} is not what this Trellis reads"
                )));
            }
            received.meta = document;
            continue;
        };
        let Some(Value::Array(records)) = object.remove("records") else {
            return Err(damaged(format!("{name} has no records")));
        };
        let format = document["format"]
            .as_u64()
            .ok_or_else(|| damaged(format!("{name} has no format")))?;
        let Some(current) = KINDS
            .iter()
            .find(|(known, _)| *known == kind)
            .map(|(_, current)| u64::from(*current))
        else {
            return Err(damaged(format!(
                "it has {kind} records, which no Trellis writes"
            )));
        };
        if format != current {
            return Err(damaged(format!(
                "its {kind} records have format {format}, which no Trellis wrote"
            )));
        }
        let known = shape(kind);
        for record in &records {
            if let Some(field) = misshapen(record, &known, "") {
                return Err(damaged(format!(
                    "{name}: field {field} of a {kind} record is not what this Trellis reads"
                )));
            }
        }
        received
            .records
            .entry(kind.to_owned())
            .or_default()
            .extend(records);
    }
    if received.meta.is_null() {
        return Err(damaged("it has no meta.json"));
    }
    Ok(received)
}

/// What this installation already holds that an import adds to.
async fn existing(conn: &mut PgConnection) -> Result<Map<String, Value>, AuthError> {
    let mut found = Map::new();
    let checks: [(&str, i64); 7] = [
        (
            "users",
            sqlx::query_scalar(
                "SELECT COUNT(*) \
                 FROM trellis_platform.principals \
                 WHERE kind = 'user' \
                   AND state != 'revoked' \
                   AND principal_id NOT IN ( \
                       SELECT bootstrap_admin_principal_id \
                       FROM trellis_platform.installation \
                       WHERE id = 1 \
                         AND bootstrap_admin_principal_id IS NOT NULL \
                   )",
            )
            .fetch_one(&mut *conn)
            .await?,
        ),
        (
            "oidcProviders",
            sqlx::query_scalar(
                "SELECT COUNT(*) FROM trellis_platform.oidc_providers WHERE state != 'deleted'",
            )
            .fetch_one(&mut *conn)
            .await?,
        ),
        (
            "roles",
            sqlx::query_scalar(
                "SELECT COUNT(*) \
                 FROM trellis_platform.roles r \
                 WHERE r.state = 'active' \
                   AND ( \
                       NOT EXISTS( \
                           SELECT 1 \
                           FROM trellis_platform.role_assignments a \
                           WHERE a.role_id = r.role_id \
                             AND a.role_generation = r.identity_generation \
                       ) OR EXISTS( \
                           SELECT 1 \
                           FROM trellis_platform.role_assignments a \
                           WHERE a.role_id = r.role_id \
                             AND a.role_generation = r.identity_generation \
                             AND a.principal_id NOT IN ( \
                                 SELECT bootstrap_admin_principal_id \
                                 FROM trellis_platform.installation \
                                 WHERE id = 1 \
                                   AND bootstrap_admin_principal_id IS NOT NULL \
                             ) \
                       ) \
                   )",
            )
            .fetch_one(&mut *conn)
            .await?,
        ),
        (
            "oauthClients",
            sqlx::query_scalar(
                "SELECT COUNT(*) \
                 FROM trellis_platform.oauth_clients \
                 WHERE state != 'deleted' \
                   AND client_id NOT IN ('trellis.console', 'trellis.cli')",
            )
            .fetch_one(&mut *conn)
            .await?,
        ),
        (
            "deployments",
            sqlx::query_scalar(
                "SELECT COUNT(*) \
                 FROM trellis_platform.deployments \
                 WHERE state != 'revoked' \
                   AND participant_id NOT LIKE 'trellis.%'",
            )
            .fetch_one(&mut *conn)
            .await?,
        ),
        (
            "portalThemes",
            sqlx::query_scalar("SELECT COUNT(*) FROM trellis_platform.portal_themes")
                .fetch_one(&mut *conn)
                .await?,
        ),
        (
            "packageRegistries",
            sqlx::query_scalar("SELECT COUNT(*) FROM trellis_platform.package_registries")
                .fetch_one(&mut *conn)
                .await?,
        ),
    ];
    for (name, value) in checks {
        if value > 0 {
            found.insert(name.to_owned(), json!(value));
        }
    }
    Ok(found)
}

/// A State value to write once the import's transaction commits.
struct StateWrite {
    key: String,
    value: Vec<u8>,
    /// The report entry naming it.
    item: Value,
}

/// The outcome of one import transaction.
#[derive(Default)]
pub(super) struct Outcome {
    pub(super) created: Vec<Value>,
    matched: Vec<Value>,
    changed: Vec<Value>,
    pub(super) skipped: Vec<Value>,
    /// Records that wait for something this run cannot finish, with what
    /// finishes them.
    pending: Vec<Value>,
    pub(super) access: Value,
    administrator: Value,
    /// Deployments recorded by this import, whose data loads afterwards.
    deployments: Vec<String>,
    /// User State values, written after the transaction commits.
    state: Vec<StateWrite>,
    /// Who each carried user of the export is here: the user this import
    /// created or found as the same person, by the exported user ID.
    people: BTreeMap<String, String>,
    target: Value,
}

impl Outcome {
    fn created(&mut self, kind: &str, id: &str) {
        self.created.push(json!({ "kind": kind, "id": id }));
    }

    fn skipped(&mut self, kind: &str, id: &str, reason: impl Into<String>) {
        self.skipped
            .push(json!({ "kind": kind, "id": id, "reason": reason.into() }));
    }

    /// An installation-wide setting the export replaced, with what it was.
    fn changed(&mut self, kind: &str, id: &str, old: Value, new: Value) {
        self.changed
            .push(json!({ "kind": kind, "id": id, "old": old, "new": new }));
    }
}

/// Run `step` in a savepoint: a refusal rolls back what it wrote and is
/// returned as the reason it was skipped; a storage failure stops the import.
async fn attempt<'inner, T, F>(tx: &mut PgTx<'_>, step: F) -> Result<Result<T, String>, AuthError>
where
    F: for<'a> FnOnce(
            &'a mut PgTx<'inner>,
        )
            -> std::pin::Pin<Box<dyn Future<Output = Result<T, AuthError>> + Send + 'a>>
        + 'inner,
{
    sqlx::query("SAVEPOINT installation_record")
        .execute(tx.conn())
        .await?;
    let res = tx.scope(step).await;
    match res {
        Ok(value) => {
            sqlx::query("RELEASE SAVEPOINT installation_record")
                .execute(tx.conn())
                .await?;
            Ok(Ok(value))
        }
        Err(error) => {
            sqlx::query("ROLLBACK TO SAVEPOINT installation_record")
                .execute(tx.conn())
                .await?;
            sqlx::query("RELEASE SAVEPOINT installation_record")
                .execute(tx.conn())
                .await?;
            match error {
                AuthError::Storage(_) | AuthError::Json(_) | AuthError::Unavailable => Err(error),
                error => Ok(Err(error.to_string())),
            }
        }
    }
}

fn records<'a>(received: &'a Received, kind: &str) -> &'a [Value] {
    received
        .records
        .get(kind)
        .map(Vec::as_slice)
        .unwrap_or_default()
}

/// Make `user` here as the export recorded it, or say what is in the way.
async fn create_user(
    conn: &mut PgConnection,
    user: &Value,
    providers: &BTreeMap<String, String>,
    now: i64,
) -> Result<Vec<String>, AuthError> {
    let user_id = user["userId"].as_str().unwrap_or_default();
    if trellis_protocol::model::parse_id(user_id, &[IdKind::User]).is_err() {
        return Err(damaged(format!("{user_id:?} is not a user ID")));
    }
    let taken: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM trellis_platform.principals WHERE principal_id = $1)",
    )
    .bind(user_id)
    .fetch_one(&mut *conn)
    .await?;
    if taken {
        return Err(AuthError::InUse(format!(
            "user ID {user_id} is already in use here"
        )));
    }
    let username = user["username"].as_str();
    if let Some(username) = username {
        let owner: Option<String> = sqlx::query_scalar(
            "SELECT principal_id \
             FROM trellis_platform.provider_identities \
             WHERE provider = 'local' \
               AND provider_subject = $1 \
             UNION ALL \
             SELECT principal_id \
             FROM trellis_platform.local_credentials \
             WHERE normalized_username = $1 \
             LIMIT 1",
        )
        .bind(username)
        .fetch_optional(&mut *conn)
        .await?;
        if let Some(owner) = owner {
            return Err(AuthError::InUse(format!(
                "username {username} belongs to user {owner} here"
            )));
        }
    }
    let state = user["state"].as_str().unwrap_or("active");
    let profile_json = user
        .get("profile")
        .and_then(Value::as_object)
        .map(|profile| {
            let mut profile = profile.clone();
            // A provider the import did not bring cannot vouch for the email.
            for field in [
                "emailProviderId",
                "email_provider_id",
                "pictureProviderId",
                "picture_provider_id",
            ] {
                if profile.contains_key(field) {
                    let mapped = profile
                        .get(field)
                        .and_then(Value::as_str)
                        .and_then(|provider| providers.get(provider))
                        .cloned();
                    profile.insert(field.into(), mapped.map_or(Value::Null, Value::String));
                }
            }
            let oidc_email = profile.get("emailSource").and_then(Value::as_str) == Some("oidc")
                || profile.get("email_source").and_then(Value::as_str) == Some("oidc");
            let missing_provider = profile.get("emailProviderId").is_some_and(Value::is_null)
                || profile.get("email_provider_id").is_some_and(Value::is_null);
            if oidc_email && missing_provider {
                if profile.contains_key("emailSource") {
                    profile.insert("emailSource".into(), json!("manual"));
                    profile.insert("emailVerified".into(), json!(false));
                } else {
                    profile.insert("email_source".into(), json!("manual"));
                    profile.insert("email_verified".into(), json!(0));
                }
            }
            Value::Object(profile)
        });
    sqlx::query(
        "INSERT INTO trellis_platform.principals ( \
             principal_id, kind, state, created_at, updated_at, version, disabled_at, profile_json \
         ) \
         VALUES ($1, 'user', $2, $3, $4, 1, $5, $6)",
    )
    .bind(user_id)
    .bind(state)
    .bind(user["createdAt"].as_i64().unwrap_or(now))
    .bind(now)
    .bind((state == "disabled").then_some(now))
    .bind(&profile_json)
    .execute(&mut *conn)
    .await?;
    if let Some(username) = username {
        if user["localSignIn"].as_bool() == Some(true) {
            sqlx::query(
                "INSERT INTO trellis_platform.provider_identities ( \
                     identity_id, provider, provider_subject, principal_id, linked_at, last_seen_at \
                 ) \
                 VALUES ($1, 'local', $2, $3, $4, $4)",
            )
            .bind(IdKind::LinkedSignIn.generate())
            .bind(username)
            .bind(user_id)
            .bind(now)
            .execute(&mut *conn)
            .await?;
        }
        if let Some(credentials) = user["credentials"].as_object() {
            sqlx::query(
                "INSERT INTO trellis_platform.local_credentials ( \
                     principal_id, normalized_username, password_hash, hash_profile, \
                     password_changed_at, updated_at, version \
                 ) \
                 VALUES ($1, $2, $3, $4, $5, $6, 1)",
            )
            .bind(user_id)
            .bind(username)
            .bind(credentials.get("password_hash").and_then(Value::as_str))
            .bind(
                credentials
                    .get("hash_profile")
                    .and_then(Value::as_i64)
                    .unwrap_or(1),
            )
            .bind(
                credentials
                    .get("password_changed_at")
                    .and_then(Value::as_i64)
                    .unwrap_or(now),
            )
            .bind(now)
            .execute(&mut *conn)
            .await?;
        }
    }
    let mut left_out = Vec::new();
    for identity in user["identities"].as_array().into_iter().flatten() {
        let subject = identity["provider_subject"].as_str().unwrap_or_default();
        let Some(provider) = providers.get(identity["provider"].as_str().unwrap_or_default())
        else {
            left_out.push(subject.to_owned());
            continue;
        };
        let owner: Option<String> = sqlx::query_scalar(
            "SELECT principal_id \
             FROM trellis_platform.provider_identities \
             WHERE provider = $1 \
               AND provider_subject = $2",
        )
        .bind(provider)
        .bind(subject)
        .fetch_optional(&mut *conn)
        .await?;
        if let Some(owner) = owner {
            return Err(AuthError::InUse(format!(
                "its sign-in {subject} belongs to user {owner} here"
            )));
        }
        let id_profile: Option<Value> = match identity.get("profile_json") {
            None | Some(Value::Null) => None,
            Some(Value::String(s)) => serde_json::from_str(s).ok(),
            Some(v) => Some(v.clone()),
        };
        sqlx::query(
            "INSERT INTO trellis_platform.provider_identities ( \
                 identity_id, provider, provider_subject, principal_id, linked_at, \
                 last_seen_at, profile_json \
             ) \
             VALUES ($1, $2, $3, $4, $5, $6, $7)",
        )
        .bind(IdKind::LinkedSignIn.generate())
        .bind(provider)
        .bind(subject)
        .bind(user_id)
        .bind(identity["linked_at"].as_i64().unwrap_or(now))
        .bind(identity["last_seen_at"].as_i64().unwrap_or(now))
        .bind(&id_profile)
        .execute(&mut *conn)
        .await?;
    }
    Ok(left_out)
}

/// What an OIDC provider record sets, as a report shows it.
fn provider_settings(record: &Map<String, Value>) -> Value {
    let config = match record.get("config_json") {
        Some(Value::String(s)) => serde_json::from_str::<Value>(s).ok(),
        Some(v) => Some(v.clone()),
        None => None,
    };
    json!({
        "displayName": record.get("display_name"),
        "clientId": record.get("client_id"),
        "config": config,
        "claimFreshnessSeconds": record.get("claim_freshness_seconds"),
        "state": record.get("state"),
        "pinnedCertificate": record.get("issuer_certificate").is_some_and(|value| !value.is_null()),
    })
}

/// What a Portal theme record sets, as a report shows it.
fn theme_settings(record: &Map<String, Value>) -> Value {
    let theme = match record.get("theme_json") {
        Some(Value::String(s)) => serde_json::from_str::<Value>(s).ok(),
        Some(v) => Some(v.clone()),
        None => None,
    };
    json!({
        "theme": theme,
        "logo": record.get("logo").is_some_and(|value| !value.is_null()),
        "stylesheet": record.get("stylesheet").is_some_and(|value| !value.is_null()),
    })
}

/// An app record in a form two installations can compare.
fn app_settings(record: &Map<String, Value>) -> Result<Value, AuthError> {
    let mut implied = parse_json_field(record, "implied_capabilities_json")?
        .as_array()
        .cloned()
        .unwrap_or_default();
    implied.sort_by_key(Value::to_string);
    let dev = match record.get("development") {
        Some(Value::Bool(b)) => *b,
        Some(Value::Number(n)) => n.as_i64() == Some(1),
        _ => false,
    };
    Ok(json!({
        "kind": record.get("kind"),
        "displayName": record.get("display_name"),
        "redirectUris": parse_json_field(record, "redirect_uris_json")?,
        "development": dev,
        "impliedConsent": implied,
        "metadata": parse_json_field(record, "metadata_json")?,
        "state": record.get("state"),
    }))
}

/// Everything an import writes to the Auth database, in one transaction.
pub(super) async fn apply(
    tx: &mut PgTx<'_>,
    storage: &OAuthStorage,
    received: &Received,
    bundles: &[(String, String, service_bundles::Bundle)],
    now: i64,
) -> Result<Outcome, AuthError> {
    let mut outcome = Outcome::default();
    let found = existing(tx.conn()).await?;
    outcome.target = json!({ "empty": found.is_empty(), "existing": found });
    let administrator: String = sqlx::query_scalar(
        "SELECT bootstrap_admin_principal_id \
         FROM trellis_platform.installation \
         WHERE id = 1",
    )
    .fetch_optional(tx.conn())
    .await?
    .flatten()
    .ok_or_else(|| {
        AuthError::Invalid(
            "this installation has no administrator yet; finish its setup first".into(),
        )
    })?;
    let identity = Mutation {
        actor: administrator.clone(),
        request_id: IdKind::Request.generate(),
        request_digest: IdKind::Request.generate(),
        session: None,
    };

    // Sign-in settings.
    if let Some(settings) = records(received, "signInSettings").first() {
        let current: (bool, bool, i32, bool) = sqlx::query_as(
            "SELECT local_users, local_sign_up, password_min_length, skip_account_confirmation \
             FROM trellis_platform.installation \
             WHERE id = 1",
        )
        .fetch_one(tx.conn())
        .await?;
        let as_bool = |v: &Value| v.as_bool().unwrap_or_else(|| v.as_i64() == Some(1));
        let wanted = (
            as_bool(&settings["local_users"]),
            as_bool(&settings["local_sign_up"]),
            settings["password_min_length"]
                .as_i64()
                .and_then(|v| i32::try_from(v).ok())
                .unwrap_or(current.2),
            settings["skip_account_confirmation"]
                .as_bool()
                .unwrap_or(false),
        );
        if wanted != current {
            sqlx::query(
                "UPDATE trellis_platform.installation \
                 SET local_users = $1, \
                     local_sign_up = $2, \
                     password_min_length = $3, \
                     skip_account_confirmation = $5, \
                     sign_in_revision = sign_in_revision + 1, \
                     sign_in_updated_at = $4 \
                 WHERE id = 1",
            )
            .bind(wanted.0)
            .bind(wanted.1)
            .bind(wanted.2)
            .bind(now)
            .bind(wanted.3)
            .execute(tx.conn())
            .await?;
            let shown = |(local_users, local_sign_up, minimum, skip): (bool, bool, i32, bool)| {
                json!({
                    "localUsers": local_users,
                    "localSignUp": local_sign_up,
                    "passwordMinLength": minimum,
                    "skipAccountConfirmation": skip,
                })
            };
            outcome.changed("signInSettings", "", shown(current), shown(wanted));
        }
    }

    // Workspace tenants.
    for tenant in records(received, "tenants") {
        let Some(record) = tenant.as_object() else {
            return Err(damaged("a tenant is not a record"));
        };
        let tenant_id = text(record, "tenant_id");
        if tenant_id.is_empty() || tenant_id == SYSTEM_TENANT_ID {
            continue;
        }
        let title = text(record, "title");
        let description = text(record, "description");
        let state = if text(record, "state") == "disabled" {
            "disabled".to_owned()
        } else {
            "active".to_owned()
        };
        let quotas_json = parse_json_field(record, "quotas_json")?;
        if tenant_id == DEFAULT_TENANT_ID {
            let current: (String, String, Value) = sqlx::query_as(
                "SELECT title, description, quotas_json \
                 FROM trellis_platform.tenants \
                 WHERE tenant_id = $1",
            )
            .bind(DEFAULT_TENANT_ID)
            .fetch_one(tx.conn())
            .await?;
            let wanted = (title.clone(), description.clone(), quotas_json.clone());
            if wanted != current {
                sqlx::query(
                    "UPDATE trellis_platform.tenants \
                     SET title = $1, \
                         description = $2, \
                         quotas_json = $3, \
                         revision = revision + 1, \
                         updated_at = $4 \
                     WHERE tenant_id = $5",
                )
                .bind(&title)
                .bind(&description)
                .bind(&quotas_json)
                .bind(now)
                .bind(DEFAULT_TENANT_ID)
                .execute(tx.conn())
                .await?;
                tx.mark_tenants_changed();
                outcome.changed(
                    "tenants",
                    DEFAULT_TENANT_ID,
                    json!({ "title": current.0, "description": current.1, "quotasJson": current.2 }),
                    json!({ "title": title, "description": description, "quotasJson": quotas_json }),
                );
            }
            continue;
        }
        let exists: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM trellis_platform.tenants WHERE tenant_id = $1)",
        )
        .bind(&tenant_id)
        .fetch_one(tx.conn())
        .await?;
        if exists {
            outcome.skipped(
                "tenants",
                &tenant_id,
                "a tenant with this ID already exists in this installation",
            );
            continue;
        }
        let instance_id = {
            let id = text(record, "instance_id");
            if id.is_empty() {
                IdKind::Installation.generate()
            } else {
                id
            }
        };
        let created_at = record
            .get("created_at")
            .and_then(Value::as_i64)
            .unwrap_or(now);
        let updated_at = record
            .get("updated_at")
            .and_then(Value::as_i64)
            .unwrap_or(now);
        let nats_account =
            trellis_bootstrap::TenantNatsAccount::new(&tenant_id).map_err(|err| {
                AuthError::Invalid(format!(
                    "generating NATS account for tenant '{tenant_id}': {err}"
                ))
            })?;
        let sealed_account_seed = storage.authority.seal_bytes(
            "tenantNatsAccount",
            &tenant_id,
            &serde_json::to_vec(&nats_account.account_seed)?,
        )?;
        let sealed_signing_seed = storage.authority.seal_bytes(
            "tenantNatsSigning",
            &tenant_id,
            &serde_json::to_vec(&nats_account.signing_seed)?,
        )?;
        let sealed_user_creds = storage.authority.seal_bytes(
            "tenantNatsUser",
            &tenant_id,
            &serde_json::to_vec(&nats_account.user.creds())?,
        )?;
        sqlx::query(
            "INSERT INTO trellis_platform.tenants ( \
                 tenant_id, title, description, kind, state, revision, created_at, updated_at, \
                 instance_id, nats_account_public_key, sealed_nats_account_seed, \
                 sealed_nats_signing_seed, sealed_nats_user_creds, quotas_json \
             ) \
             VALUES ($1, $2, $3, 'workspace', $4, 1, $5, $6, $7, $8, $9, $10, $11, $12)",
        )
        .bind(&tenant_id)
        .bind(&title)
        .bind(&description)
        .bind(&state)
        .bind(created_at)
        .bind(updated_at)
        .bind(&instance_id)
        .bind(&nats_account.account_public_key)
        .bind(&sealed_account_seed)
        .bind(&sealed_signing_seed)
        .bind(&sealed_user_creds)
        .bind(&quotas_json)
        .execute(tx.conn())
        .await?;
        tx.mark_tenants_changed();
        outcome.created("tenants", &tenant_id);
    }

    // OIDC providers.
    let mut providers = BTreeMap::new();
    for provider in records(received, "oidcProviders") {
        let Some(record) = provider.as_object() else {
            return Err(damaged("an OIDC provider is not a record"));
        };
        let provider_id = text(record, "provider_id");
        let issuer = text(record, "issuer");
        let same_id: Option<(String, String)> = sqlx::query_as(
            "SELECT issuer, state FROM trellis_platform.oidc_providers WHERE provider_id = $1",
        )
        .bind(&provider_id)
        .fetch_optional(tx.conn())
        .await?;
        let same_issuer: Option<String> = sqlx::query_scalar(
            "SELECT provider_id \
             FROM trellis_platform.oidc_providers \
             WHERE issuer = $1 \
               AND state != 'deleted'",
        )
        .bind(&issuer)
        .fetch_optional(tx.conn())
        .await?;
        let here = match (same_id, same_issuer) {
            (Some((here, state)), _) if here == issuer && state != "deleted" => provider_id.clone(),
            (Some(_), _) => {
                outcome.skipped(
                    "oidcProvider",
                    &provider_id,
                    "a provider with this ID and another issuer, or a deleted one, exists here; \
                    it was left as it is, and sign-ins through it were not brought",
                );
                continue;
            }
            (None, Some(here)) => here,
            (None, None) => {
                let sealed = record
                    .get("client_secret")
                    .and_then(Value::as_str)
                    .map(|secret| {
                        storage
                            .seal_upstream_client_secret(&provider_id, secret)
                            .map_err(|_| AuthError::Unavailable)
                    })
                    .transpose()?;
                let issuer_cert = decode_opt_bytes(record.get("issuer_certificate"))?;
                let config_json = parse_json_field(record, "config_json")?;
                sqlx::query(
                    "INSERT INTO trellis_platform.oidc_providers ( \
                         provider_id, issuer, display_name, client_id, sealed_client_secret, \
                         issuer_certificate, config_json, claim_freshness_seconds, state, \
                         revision, created_at, updated_at \
                     ) \
                     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)",
                )
                .bind(&provider_id)
                .bind(&issuer)
                .bind(text(record, "display_name"))
                .bind(text(record, "client_id"))
                .bind(&sealed)
                .bind(&issuer_cert)
                .bind(&config_json)
                .bind(
                    record
                        .get("claim_freshness_seconds")
                        .and_then(Value::as_i64)
                        .unwrap_or(300),
                )
                .bind(text(record, "state"))
                .bind(record.get("revision").and_then(Value::as_i64).unwrap_or(1))
                .bind(
                    record
                        .get("created_at")
                        .and_then(Value::as_i64)
                        .unwrap_or(now),
                )
                .bind(
                    record
                        .get("updated_at")
                        .and_then(Value::as_i64)
                        .unwrap_or(now),
                )
                .execute(tx.conn())
                .await?;
                tx.mark_oidc_changed();
                providers.insert(provider_id.clone(), provider_id.clone());
                outcome.created("oidcProvider", &provider_id);
                continue;
            }
        };
        providers.insert(provider_id.clone(), here.clone());
        type CurOidc = (
            String,
            String,
            Option<Vec<u8>>,
            Value,
            i64,
            String,
            Option<Vec<u8>>,
        );
        let cur: CurOidc = sqlx::query_as(
            "SELECT display_name, client_id, issuer_certificate, config_json, \
                    claim_freshness_seconds, state, sealed_client_secret \
             FROM trellis_platform.oidc_providers \
             WHERE provider_id = $1",
        )
        .bind(&here)
        .fetch_one(tx.conn())
        .await?;
        let mut current_map = Map::new();
        current_map.insert("display_name".into(), json!(cur.0));
        current_map.insert("client_id".into(), json!(cur.1));
        current_map.insert("issuer_certificate".into(), encode_opt_bytes(cur.2.clone()));
        current_map.insert("config_json".into(), cur.3.clone());
        current_map.insert("claim_freshness_seconds".into(), json!(cur.4));
        current_map.insert("state".into(), json!(cur.5));
        let secret_here = storage
            .upstream_client_secret(&here, cur.6.as_deref())
            .map_err(|_| AuthError::Unavailable)?
            .map(|secret| secret.secret().clone());
        let secret = record.get("client_secret").and_then(Value::as_str);
        let secret_changed = secret_here.as_deref() != secret;
        let wanted_config = parse_json_field(record, "config_json")?;
        let wanted_cert = decode_opt_bytes(record.get("issuer_certificate"))?;
        let wanted_freshness = record
            .get("claim_freshness_seconds")
            .and_then(Value::as_i64)
            .unwrap_or(cur.4);
        let wanted_display = text(record, "display_name");
        let wanted_client_id = text(record, "client_id");
        let wanted_state = text(record, "state");
        if !secret_changed
            && cur.0 == wanted_display
            && cur.1 == wanted_client_id
            && cur.2 == wanted_cert
            && cur.3 == wanted_config
            && cur.4 == wanted_freshness
            && cur.5 == wanted_state
        {
            continue;
        }
        let sealed = secret
            .map(|secret| {
                storage
                    .seal_upstream_client_secret(&here, secret)
                    .map_err(|_| AuthError::Unavailable)
            })
            .transpose()?;
        sqlx::query(
            "UPDATE trellis_platform.oidc_providers \
             SET display_name = $2, \
                 client_id = $3, \
                 issuer_certificate = $4, \
                 config_json = $5, \
                 claim_freshness_seconds = $6, \
                 state = $7, \
                 sealed_client_secret = $8, \
                 revision = revision + 1, \
                 updated_at = $9 \
             WHERE provider_id = $1",
        )
        .bind(&here)
        .bind(&wanted_display)
        .bind(&wanted_client_id)
        .bind(&wanted_cert)
        .bind(&wanted_config)
        .bind(wanted_freshness)
        .bind(&wanted_state)
        .bind(&sealed)
        .bind(now)
        .execute(tx.conn())
        .await?;
        tx.mark_oidc_changed();
        let mut new = provider_settings(record);
        new["clientSecretChanged"] = json!(secret_changed);
        outcome.changed("oidcProvider", &here, provider_settings(&current_map), new);
    }

    // Package registries.
    for registry in records(received, "packageRegistries") {
        let name = registry["name"].as_str().unwrap_or_default().to_owned();
        let here: Option<(String, Option<String>, Option<Vec<u8>>)> = sqlx::query_as(
            "SELECT prefix, username, sealed_secret \
             FROM trellis_platform.package_registries \
             WHERE name = $1",
        )
        .bind(&name)
        .fetch_optional(tx.conn())
        .await?;
        if let Some((prefix, username, sealed)) = here {
            let secret = sealed
                .map(|sealed| {
                    let plain =
                        storage
                            .authority
                            .unseal_bytes(super::registries::SEAL, &name, &sealed)?;
                    serde_json::from_slice::<String>(&plain).map_err(AuthError::from)
                })
                .transpose()?;
            if registry["prefix"].as_str() != Some(prefix.as_str())
                || registry["username"].as_str() != username.as_deref()
                || registry["secret"].as_str() != secret.as_deref()
            {
                outcome.skipped(
                    "packageRegistry",
                    &name,
                    "a package registry with this name and other settings exists here; it was \
                    left as it is",
                );
            }
            continue;
        }
        let name_ref = name.as_str();
        let result = attempt(tx, |tx| {
            Box::pin(async move {
                let sealed = registry["secret"]
                    .as_str()
                    .map(|secret| {
                        storage.authority.seal_bytes(
                            super::registries::SEAL,
                            name_ref,
                            &serde_json::to_vec(&secret)?,
                        )
                    })
                    .transpose()?;
                sqlx::query(
                    "INSERT INTO trellis_platform.package_registries ( \
                         name, prefix, username, sealed_secret, updated_at \
                     ) \
                     VALUES ($1, $2, $3, $4, $5)",
                )
                .bind(name_ref)
                .bind(registry["prefix"].as_str())
                .bind(registry["username"].as_str())
                .bind(&sealed)
                .bind(now)
                .execute(tx.conn())
                .await?;
                Ok(())
            })
        })
        .await?;
        match result {
            Ok(()) => outcome.created("packageRegistry", &name),
            Err(reason) => outcome.skipped("packageRegistry", &name, reason),
        }
    }

    // Users.
    let mut known = BTreeMap::new();
    let mut user_refs = Vec::new();
    let mut exported_administrator = None;
    for user in records(received, "users") {
        let user_id = user["userId"].as_str().unwrap_or_default().to_owned();
        let mut identities: Vec<SignIn> = user["identities"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|identity| SignIn {
                provider: identity["provider"].as_str().unwrap_or_default().to_owned(),
                issuer: identity["issuer"].as_str().map(str::to_owned),
                subject: identity["provider_subject"]
                    .as_str()
                    .unwrap_or_default()
                    .to_owned(),
            })
            .collect();
        if let Some(username) = user["username"].as_str() {
            identities.push(SignIn {
                provider: "local".into(),
                issuer: None,
                subject: username.to_owned(),
            });
        }
        let user_ref = UserRef {
            user_id: user_id.clone(),
            identities,
        };
        user_refs.push(user_ref.clone());
        if user["defaultAdministrator"].as_bool() == Some(true) {
            known.insert(
                user_id.clone(),
                Match::Found {
                    principal: administrator.clone(),
                    by: "administrator",
                },
            );
            exported_administrator = Some(user_id);
            continue;
        }
        let found = match access_records::find_user(tx.conn(), &user_ref).await? {
            Match::Missing => {
                let providers_ref = &providers;
                let res = attempt(tx, |tx| {
                    Box::pin(async move { create_user(tx.conn(), user, providers_ref, now).await })
                })
                .await?;
                match res {
                    Ok(left_out_capture) => {
                        for subject in left_out_capture {
                            outcome.skipped(
                                "userSignIn",
                                &user_id,
                                format!(
                                    "its sign-in {subject} is through an OIDC provider the export does \
                                    not have, such as one deleted there, or one this import skipped; \
                                    the account was created without it"
                                ),
                            );
                        }
                        outcome.created("user", &user_id);
                        Match::Found {
                            principal: user_id.clone(),
                            by: "id",
                        }
                    }
                    Err(reason) => {
                        outcome.skipped("user", &user_id, reason.clone());
                        Match::Conflict(reason)
                    }
                }
            }
            Match::Found { principal, by } => {
                outcome.matched.push(json!({
                    "kind": "user",
                    "id": user_id,
                    "userId": principal,
                    "matchedBy": by,
                }));
                Match::Found { principal, by }
            }
            Match::Conflict(reason) => {
                outcome.skipped(
                    "user",
                    &user_id,
                    format!("{reason}; nothing was given to that user"),
                );
                Match::Conflict(reason)
            }
        };
        if let Match::Found { principal, .. } = &found {
            outcome.people.insert(user_id.clone(), principal.clone());
        }
        known.insert(user_id, found);
    }
    let unplaced = |user_id: &str| match known.get(user_id) {
        Some(Match::Found {
            by: "administrator",
            ..
        }) => "it names the exported administrator, which is not imported as a user".to_owned(),
        Some(Match::Conflict(reason)) => format!("its user was skipped: {reason}"),
        _ => format!("its user {user_id} is not in the export"),
    };

    // Deployments.
    for (deployment_id, tenant_id, bundle) in bundles {
        let tenant = storage.for_tenant(tenant_id);
        let admin_ref = administrator.as_str();
        let result = attempt(tx, |tx| {
            Box::pin(async move {
                service_bundles::apply_import(tx, &tenant, bundle, admin_ref, now).await
            })
        })
        .await?;
        match result {
            Ok(()) => {
                outcome.created("deployment", deployment_id);
                outcome.deployments.push(deployment_id.clone());
            }
            Err(reason) => outcome.skipped("deployment", deployment_id, reason),
        }
    }

    // Roles and grants.
    let access = AccessDocument {
        users: user_refs,
        roles: records(received, "roles")
            .iter()
            .map(|record| serde_json::from_value::<RoleRecord>(record.clone()))
            .collect::<Result<_, _>>()
            .map_err(|error| damaged(format!("a role: {error}")))?,
        grants: records(received, "grants")
            .iter()
            .map(|record| serde_json::from_value::<GrantRecord>(record.clone()))
            .collect::<Result<_, _>>()
            .map_err(|error| damaged(format!("a grant: {error}")))?,
        apps: Vec::new(),
    };
    let recreated = access_records::recreate(tx, &identity, &access, &known, now).await?;
    let skipped_roles: BTreeSet<String> = recreated
        .skipped
        .iter()
        .filter(|item| item["kind"] == "role")
        .filter_map(|item| item["roleId"].as_str().map(str::to_owned))
        .collect();
    if let Some(exported) = exported_administrator {
        outcome.administrator = json!({
            "exportedUserId": exported,
            "userId": administrator,
            "detail": "the exported administrator is not imported as a user; this \
                installation's administrator received the roles and grants it held",
            "received": recreated
                .recreated
                .iter()
                .filter(|item| item["matchedBy"] == "administrator")
                .collect::<Vec<_>>(),
        });
    }
    outcome.access = serde_json::to_value(recreated)?;

    // OIDC role mappings (consolidated into `oidc_providers.role_mappings_json`).
    let mut provider_mappings: BTreeMap<String, Vec<Value>> = BTreeMap::new();
    for mapping in records(received, "oidcRoleMappings") {
        let mapping_id = mapping["mapping_id"]
            .as_str()
            .unwrap_or_default()
            .to_owned();
        let Some(provider) = providers.get(mapping["provider_id"].as_str().unwrap_or_default())
        else {
            outcome.skipped(
                "oidcRoleMapping",
                &mapping_id,
                "its provider is not in the export, such as one deleted there, or this import \
                skipped it",
            );
            continue;
        };
        let mut roles = BTreeSet::new();
        for role in mapping["roles"].as_array().into_iter().flatten() {
            let role = role.as_str().unwrap_or_default().to_owned();
            let here: bool = sqlx::query_scalar(
                "SELECT EXISTS( \
                     SELECT 1 FROM trellis_platform.roles WHERE role_id = $1 AND state = 'active' \
                 )",
            )
            .bind(&role)
            .fetch_one(tx.conn())
            .await?;
            if skipped_roles.contains(&role) {
                outcome.skipped(
                    "oidcRoleMappingRole",
                    &mapping_id,
                    format!("role {role} was skipped, so the mapping does not give it"),
                );
            } else if !here {
                outcome.skipped(
                    "oidcRoleMappingRole",
                    &mapping_id,
                    format!(
                        "role {role} is in neither the export nor this installation, so the \
                        mapping does not give it"
                    ),
                );
            } else {
                roles.insert(role);
            }
        }
        if roles.is_empty() {
            outcome.skipped(
                "oidcRoleMapping",
                &mapping_id,
                "none of its roles exist here",
            );
            continue;
        }
        let claim_name = mapping["claim_name"].as_str().unwrap_or_default();
        let claim_value = mapping["claim_value"].as_str().unwrap_or_default();
        provider_mappings
            .entry(provider.clone())
            .or_default()
            .push(json!({
                "mappingId": mapping_id,
                "claimName": claim_name,
                "claimValue": claim_value,
                "roles": roles
                    .into_iter()
                    .map(|role_id| json!({ "tenantId": "default", "roleId": role_id }))
                    .collect::<Vec<_>>(),
                "revision": 1,
            }));
        outcome.created("oidcRoleMapping", &mapping_id);
    }
    for (provider_id, entries) in provider_mappings {
        sqlx::query(
            "UPDATE trellis_platform.oidc_providers \
             SET role_mappings_json = $2, \
                 revision = revision + 1, \
                 updated_at = $3 \
             WHERE provider_id = $1",
        )
        .bind(&provider_id)
        .bind(Value::Array(entries))
        .bind(now)
        .execute(tx.conn())
        .await?;
        tx.mark_oidc_changed();
    }

    // OAuth clients.
    let mut skipped_apps = BTreeSet::new();
    for client in records(received, "oauthClients") {
        let Some(record) = client.as_object() else {
            return Err(damaged("an OAuth client is not a record"));
        };
        let client_id = text(record, "client_id");
        let tenant_id = {
            let t = text(record, "tenant_id");
            if t.is_empty() {
                DEFAULT_TENANT_ID.to_owned()
            } else {
                t
            }
        };
        type ExistingClient = (String, String, Value, bool, Value, Value, String);
        let here: Option<ExistingClient> = sqlx::query_as(
            "SELECT kind, display_name, redirect_uris_json, development, \
                    implied_capabilities_json, metadata_json, state \
             FROM trellis_platform.oauth_clients \
             WHERE client_id = $1",
        )
        .bind(&client_id)
        .fetch_optional(tx.conn())
        .await?;
        if BUILTIN_CLIENTS.contains(&client_id.as_str()) {
            let wanted = parse_json_field(record, "metadata_json")?
                .get("sign_up")
                .cloned();
            let Some((_, _, _, _, _, mut metadata, _)) = here else {
                continue;
            };
            let old = metadata.get("sign_up").cloned();
            if old == wanted {
                continue;
            }
            match &wanted {
                Some(wanted) => metadata["sign_up"] = wanted.clone(),
                None => {
                    if let Some(fields) = metadata.as_object_mut() {
                        fields.remove("sign_up");
                    }
                }
            }
            sqlx::query(
                "UPDATE trellis_platform.oauth_clients \
                 SET metadata_json = $2, \
                     revision = revision + 1, \
                     updated_at = $3 \
                 WHERE client_id = $1",
            )
            .bind(&client_id)
            .bind(&metadata)
            .bind(now)
            .execute(tx.conn())
            .await?;
            tx.mark_clients_changed();
            outcome.changed(
                "clientSignUp",
                &client_id,
                old.unwrap_or(Value::Null),
                wanted.unwrap_or(Value::Null),
            );
            continue;
        }
        if let Some((kind, display_name, redirect_uris, development, implied, metadata, state)) =
            here
        {
            let mut here_map = Map::new();
            here_map.insert("kind".into(), json!(kind));
            here_map.insert("display_name".into(), json!(display_name));
            here_map.insert("redirect_uris_json".into(), redirect_uris);
            here_map.insert("development".into(), json!(development));
            here_map.insert("implied_capabilities_json".into(), implied);
            here_map.insert("metadata_json".into(), metadata);
            here_map.insert("state".into(), json!(state));
            if state != "deleted" && app_settings(&here_map)? == app_settings(record)? {
                outcome
                    .matched
                    .push(json!({ "kind": "oauthClient", "id": client_id }));
            } else {
                outcome.skipped(
                    "oauthClient",
                    &client_id,
                    "an app with this client ID and other settings exists here; it was left \
                    as it is, and nothing of the export attaches to it",
                );
                skipped_apps.insert(client_id);
            }
            continue;
        }
        let client_id_ref = client_id.as_str();
        let tenant_id_ref = tenant_id.as_str();
        let res = attempt(tx, |tx| {
            Box::pin(async move {
                let redirect_uris = parse_json_field(record, "redirect_uris_json")?;
                let implied = parse_json_field(record, "implied_capabilities_json")?;
                let metadata = parse_json_field(record, "metadata_json")?;
                let development = match record.get("development") {
                    Some(Value::Bool(b)) => *b,
                    Some(Value::Number(n)) => n.as_i64() == Some(1),
                    _ => false,
                };
                sqlx::query(
                    "INSERT INTO trellis_platform.oauth_clients ( \
                         client_id, tenant_id, kind, display_name, redirect_uris_json, development, \
                         implied_capabilities_json, metadata_json, state, revision, created_at, \
                         updated_at \
                     ) \
                     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)",
                )
                .bind(client_id_ref)
                .bind(tenant_id_ref)
                .bind(text(record, "kind"))
                .bind(text(record, "display_name"))
                .bind(&redirect_uris)
                .bind(development)
                .bind(&implied)
                .bind(&metadata)
                .bind(text(record, "state"))
                .bind(record.get("revision").and_then(Value::as_i64).unwrap_or(1))
                .bind(
                    record
                        .get("created_at")
                        .and_then(Value::as_i64)
                        .unwrap_or(now),
                )
                .bind(
                    record
                        .get("updated_at")
                        .and_then(Value::as_i64)
                        .unwrap_or(now),
                )
                .execute(tx.conn())
                .await?;
                tx.mark_clients_changed();
                Ok(())
            })
        })
        .await?;
        match res {
            Ok(()) => outcome.created("oauthClient", &client_id),
            Err(reason) => {
                outcome.skipped("oauthClient", &client_id, reason);
                skipped_apps.insert(client_id);
            }
        }
    }

    // Consents.
    let mut consents = 0u64;
    let mut left = BTreeMap::new();
    for consent in records(received, "consents") {
        let tenant_id = consent["tenant_id"]
            .as_str()
            .filter(|s| !s.is_empty())
            .unwrap_or(DEFAULT_TENANT_ID);
        let cap_tenant_id = consent["capability_tenant_id"]
            .as_str()
            .filter(|s| !s.is_empty())
            .unwrap_or(tenant_id);
        let principal = consent["principal_id"].as_str().unwrap_or_default();
        let client_id = consent["client_id"].as_str().unwrap_or_default();
        let Some(here) = outcome.people.get(principal) else {
            left.entry(("user", principal.to_owned()))
                .or_insert_with(|| unplaced(principal));
            continue;
        };
        if skipped_apps.contains(client_id) {
            left.entry(("app", client_id.to_owned()))
                .or_insert_with(|| "its app was skipped".to_owned());
            continue;
        }
        let capability = consent["capability_id"].as_str().unwrap_or_default();
        let wording: Option<String> = sqlx::query_scalar(
            "SELECT grants \
             FROM trellis_platform.capability_identities \
             WHERE tenant_id IN ($1, $2) \
               AND capability_id = $3 \
               AND state = 'active' \
             ORDER BY (tenant_id = $1) DESC \
             LIMIT 1",
        )
        .bind(cap_tenant_id)
        .bind(SYSTEM_TENANT_ID)
        .bind(capability)
        .fetch_optional(tx.conn())
        .await?;
        if wording.is_some() && wording.as_deref() != consent["grants"].as_str() {
            outcome.skipped(
                "consent",
                &format!("{principal}/{client_id}/{capability}"),
                "this installation describes what the capability grants differently from \
                what the person answered; they are asked again",
            );
            continue;
        }
        consents += sqlx::query(
            "INSERT INTO trellis_platform.remembered_consent ( \
                 tenant_id, principal_id, client_id, binding_kind, binding_value, \
                 capability_tenant_id, capability_id, capability_generation, consent_revision, \
                 decision, expires_at, revision, updated_at \
             ) \
             SELECT $1, $2, $3, $4, $5, ci.tenant_id, ci.capability_id, ci.identity_generation, \
                    ci.consent_revision, $7, $8, 1, $9 \
             FROM trellis_platform.capability_identities ci \
             WHERE ci.tenant_id IN ($6, $10) \
               AND ci.capability_id = $11 \
               AND ci.state = 'active' \
               AND EXISTS( \
                   SELECT 1 FROM trellis_platform.oauth_clients \
                   WHERE client_id = $3 AND state != 'deleted' \
               ) \
             ORDER BY (ci.tenant_id = $6) DESC \
             LIMIT 1 \
             ON CONFLICT DO NOTHING",
        )
        .bind(tenant_id)
        .bind(here)
        .bind(client_id)
        .bind(consent["binding_kind"].as_str())
        .bind(consent["binding_value"].as_str())
        .bind(cap_tenant_id)
        .bind(consent["decision"].as_str())
        .bind(consent["expires_at"].as_i64())
        .bind(now)
        .bind(SYSTEM_TENANT_ID)
        .bind(capability)
        .execute(tx.conn())
        .await?
        .rows_affected();
    }
    if consents > 0 {
        outcome.created("consents", &consents.to_string());
    }
    for ((kind, id), reason) in left {
        outcome.skipped(
            if kind == "user" {
                "consentsOfUser"
            } else {
                "consentsToApp"
            },
            &id,
            reason,
        );
    }

    // Portal themes.
    for theme in records(received, "portalThemes") {
        let Some(record) = theme.as_object() else {
            return Err(damaged("a Portal theme is not a record"));
        };
        let client_id = text(record, "client_id");
        let label = if client_id.is_empty() {
            "the installation's"
        } else {
            client_id.as_str()
        };
        if !client_id.is_empty() {
            let here: bool = sqlx::query_scalar(
                "SELECT EXISTS( \
                     SELECT 1 FROM trellis_platform.oauth_clients \
                     WHERE client_id = $1 AND state != 'deleted' \
                 )",
            )
            .bind(&client_id)
            .fetch_one(tx.conn())
            .await?;
            if skipped_apps.contains(&client_id) || !here {
                outcome.skipped("portalTheme", label, "its app was skipped or is not here");
                continue;
            }
        }
        type ThemeRow = (Value, Option<String>, Option<Vec<u8>>, Option<String>);
        let here: Option<ThemeRow> = sqlx::query_as(
            "SELECT theme_json, logo_format, logo, stylesheet \
             FROM trellis_platform.portal_themes \
             WHERE client_id = $1",
        )
        .bind(&client_id)
        .fetch_optional(tx.conn())
        .await?;
        let wanted_theme = parse_json_field(record, "theme_json")?;
        let wanted_logo_format = record
            .get("logo_format")
            .and_then(Value::as_str)
            .map(str::to_owned);
        let wanted_logo = decode_opt_bytes(record.get("logo"))?;
        let wanted_stylesheet = record
            .get("stylesheet")
            .and_then(Value::as_str)
            .map(str::to_owned);
        if let Some((cur_theme, cur_format, cur_logo, cur_sheet)) = &here {
            if cur_theme == &wanted_theme
                && cur_format == &wanted_logo_format
                && cur_logo == &wanted_logo
                && cur_sheet == &wanted_stylesheet
            {
                continue;
            }
        }
        sqlx::query(
            "INSERT INTO trellis_platform.portal_themes ( \
                 client_id, theme_json, logo_format, logo, stylesheet, revision, updated_at \
             ) \
             VALUES ($1, $2, $3, $4, $5, 1, $6) \
             ON CONFLICT (client_id) DO UPDATE \
             SET theme_json = EXCLUDED.theme_json, \
                 logo_format = EXCLUDED.logo_format, \
                 logo = EXCLUDED.logo, \
                 stylesheet = EXCLUDED.stylesheet, \
                 revision = trellis_platform.portal_themes.revision + 1, \
                 updated_at = EXCLUDED.updated_at",
        )
        .bind(&client_id)
        .bind(&wanted_theme)
        .bind(&wanted_logo_format)
        .bind(&wanted_logo)
        .bind(&wanted_stylesheet)
        .bind(now)
        .execute(tx.conn())
        .await?;
        match here {
            Some((cur_theme, cur_format, cur_logo, cur_sheet)) => {
                let mut cur_map = Map::new();
                cur_map.insert("theme_json".into(), cur_theme);
                cur_map.insert("logo_format".into(), json!(cur_format));
                cur_map.insert("logo".into(), encode_opt_bytes(cur_logo));
                cur_map.insert("stylesheet".into(), json!(cur_sheet));
                outcome.changed(
                    "portalTheme",
                    label,
                    theme_settings(&cur_map),
                    theme_settings(record),
                );
            }
            None => outcome.created("portalTheme", label),
        }
    }

    // Users' State.
    for record in records(received, "state") {
        if record["owner"] != "user" {
            continue;
        }
        let tenant_id = record["tenantId"]
            .as_str()
            .filter(|s| !s.is_empty())
            .unwrap_or(DEFAULT_TENANT_ID);
        let user_id = record["userId"].as_str().unwrap_or_default();
        let name = record["name"].as_str().unwrap_or_default();
        let label = format!("{user_id}/{name}");
        let Some(principal) = outcome.people.get(user_id).cloned() else {
            outcome.skipped("state", &label, unplaced(user_id));
            continue;
        };
        let namespace = record["namespace"].clone();
        if let Some(client) = namespace["clientId"]
            .as_str()
            .filter(|client| skipped_apps.contains(*client))
        {
            outcome.skipped("state", &label, format!("its app {client} was skipped"));
            continue;
        }
        let resource_id = digest(&("trellis.state", &principal, &namespace, name))?;
        let named = |declaration: &Value| {
            let mut declaration = declaration.clone();
            declaration["resource_id"] = Value::String(resource_id.clone());
            declaration
        };
        let declaration = named(&record["declaration"]);
        let here: Option<(Value, Option<String>)> = sqlx::query_as(
            "SELECT commitment_json, physical_id \
             FROM trellis_platform.resources \
             WHERE tenant_id = $1 \
               AND resource_id = $2",
        )
        .bind(tenant_id)
        .bind(&resource_id)
        .fetch_optional(tx.conn())
        .await?;
        let key = match here {
            Some((commitment, physical)) => {
                if commitment != declaration {
                    outcome.skipped(
                        "state",
                        &label,
                        "the user has this State here with another representation; it was \
                        left as it is",
                    );
                    continue;
                }
                physical.unwrap_or_default()
            }
            None => {
                let allocation = IdKind::Allocation.generate();
                let physical = format!("{resource_id}.{allocation}");
                let created = record["createdAt"].as_i64().unwrap_or(now);
                let history_entries: Vec<Value> = record["history"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .map(|entry| {
                        let commitment = entry
                            .get("commitment")
                            .map(&named)
                            .unwrap_or_else(|| json!({}));
                        json!({
                            "revision": entry["revision"],
                            "commitment": commitment,
                            "actual": entry.get("actual").cloned().unwrap_or(Value::Null),
                            "state": entry["state"],
                            "changedAt": entry["changedAt"],
                        })
                    })
                    .collect();
                sqlx::query(
                    "INSERT INTO trellis_platform.resources ( \
                         tenant_id, resource_id, allocation_id, owner_kind, owner_id, \
                         namespace_json, kind, local_name, commitment_json, physical_id, state, \
                         binding_revision, revision, history_json, created_at, updated_at \
                     ) \
                     VALUES ( \
                         $1, $2, $3, 'user', $4, $5, 'state', $6, $7, $8, 'ready', \
                         1, $9, $10, $11, $12 \
                     )",
                )
                .bind(tenant_id)
                .bind(&resource_id)
                .bind(&allocation)
                .bind(&principal)
                .bind(&namespace)
                .bind(name)
                .bind(&declaration)
                .bind(&physical)
                .bind(record["revision"].as_i64().unwrap_or(1))
                .bind(Value::Array(history_entries))
                .bind(created)
                .bind(record["updatedAt"].as_i64().unwrap_or(now).max(created))
                .execute(tx.conn())
                .await?;
                physical
            }
        };
        let item = json!({ "kind": "state", "id": label, "userId": principal });
        match record["value"]["base64"].as_str() {
            Some(value) => outcome.state.push(StateWrite {
                key,
                value: STANDARD
                    .decode(value)
                    .map_err(|_| damaged("a State value is not base64"))?,
                item,
            }),
            None => outcome.created.push(item),
        }
    }
    http::restore(tx, storage, received, now, &administrator, &mut outcome).await?;
    Ok(outcome)
}

/// Why a deployment's data waits after an import: it has no instance that
/// can run here.
const NO_INSTANCE_YET: &str = "the deployment has no instance that can run here yet, so its \
    data and waiting jobs have not loaded; enable the deployment and an instance, or provision \
    one, then run the same import again";

/// Why a deployment's data waits after an import: loading it replaces what
/// `replaces` names, and that was not approved.
fn needs_approval(replaces: &[Value]) -> String {
    let named = replaces
        .iter()
        .map(|item| {
            let stream = item["stream"].as_str().unwrap_or_default();
            match item["subjects"].as_str() {
                Some(subjects) => format!("{subjects} in stream {stream}"),
                None => format!("stream {stream}"),
            }
        })
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        "this installation's NATS already holds {named}, under the deployment's own names; run \
        the import again with --replace-existing to replace it with the export's data"
    )
}

/// Import the installation export `input` into the installation behind
/// `storage` and `nats`, or with `check` report what it would do and change
/// nothing. A deployment's data replaces what is already in NATS under its
/// names only with `replace`.
pub(crate) async fn import(
    storage: &OAuthStorage,
    nats: &async_nats::Client,
    directory: &Path,
    input: &mut (dyn Read + Send),
    check: bool,
    replace: bool,
) -> Result<Value, AuthError> {
    let received = receive(input, directory, MAX_RECORDS)?;
    // Older exports carried no ownership map. Only default-only installations
    // have an unambiguous destination for those bundles.
    let workspaces: BTreeSet<_> = records(&received, "tenants")
        .iter()
        .filter_map(|tenant| tenant["tenant_id"].as_str())
        .filter(|id| !id.is_empty() && *id != SYSTEM_TENANT_ID && *id != DEFAULT_TENANT_ID)
        .collect();
    let mut owners = match received.meta.get("deploymentTenants") {
        Some(mapping) => serde_json::from_value::<BTreeMap<String, String>>(mapping.clone())
            .map_err(|_| damaged("invalid deployment workspace mapping"))?,
        None if workspaces.is_empty() => received.bundles.iter()
            .map(|(id, _)| (id.clone(), DEFAULT_TENANT_ID.to_owned()))
            .collect(),
        None if received.bundles.is_empty() => BTreeMap::new(),
        None => return Err(AuthError::Invalid(
            "this export lacks deployment workspace ownership. Export the source installation again".into(),
        )),
    };
    if owners.len() != received.bundles.len()
        || owners
            .values()
            .any(|id| id != DEFAULT_TENANT_ID && !workspaces.contains(id.as_str()))
    {
        return Err(damaged(
            "the deployment workspace mapping does not match the exported tenants and bundles",
        ));
    }
    let carries_state = records(&received, "state").iter().any(|record| {
        !record["value"].is_null()
            || record["values"]
                .as_array()
                .is_some_and(|values| !values.is_empty())
    });
    let state_store = {
        let jetstream = async_nats::jetstream::new(nats.clone());
        match (carries_state, check) {
            (false, _) => Ok(None),
            (true, true) => crate::platform::state::existing_store(&jetstream).await,
            (true, false) => crate::platform::state::open_store(
                &jetstream,
                storage.authority.settings.jetstream_replicas,
            )
            .await
            .map(Some),
        }
        .map_err(|error| AuthError::Broker(error.to_string()))?
    };
    let mut bundles = Vec::new();
    let mut refused = Vec::new();
    let mut in_the_way = Vec::new();
    for (deployment_id, spool) in &received.bundles {
        let tenant_id = owners.remove(deployment_id).ok_or_else(|| {
            damaged(format!(
                "missing or repeated workspace assignment for {deployment_id}"
            ))
        })?;
        let tenant = storage.for_tenant(&tenant_id);
        let reader = service_bundles::spool_reader(Arc::clone(spool));
        match service_bundles::prepare_import(
            &tenant.authority,
            nats,
            directory,
            deployment_id,
            reader,
        )
        .await
        {
            Ok((bundle, replaces)) => {
                if !replace && !replaces.is_empty() {
                    in_the_way.push((deployment_id.clone(), replaces));
                }
                bundles.push((deployment_id.clone(), tenant_id, bundle));
            }
            Err(error) => {
                refused.push(json!({
                    "kind": "deployment",
                    "id": deployment_id,
                    "reason": error.to_string(),
                }));
            }
        }
    }
    let now = crate::clock::unix_now();
    let received = Arc::new(received);
    let bundles = Arc::new(bundles);
    let waiting: Vec<String> = if check {
        bundles.iter().map(|(id, _, _)| id.clone()).collect()
    } else {
        Vec::new()
    };
    let mut outcome = if check {
        storage
            .authority
            .rehearse(|tx| {
                let storage = storage.clone();
                let received = Arc::clone(&received);
                let bundles = Arc::clone(&bundles);
                let waiting = waiting.clone();
                Box::pin(async move {
                    let mut outcome = apply(tx, &storage, &received, &bundles, now).await?;
                    for deployment_id in &waiting {
                        if service_bundles::waits_for_an_instance(tx.conn(), deployment_id).await? {
                            outcome.pending.push(json!({
                                "kind": "deploymentData",
                                "id": deployment_id,
                                "reason": NO_INSTANCE_YET,
                            }));
                        }
                    }
                    Ok(outcome)
                })
            })
            .await?
    } else {
        storage
            .authority
            .transaction("installation_import", |tx| {
                let storage = storage.clone();
                let received = Arc::clone(&received);
                let bundles = Arc::clone(&bundles);
                Box::pin(async move { apply(tx, &storage, &received, &bundles, now).await })
            })
            .await?
    };
    outcome.skipped.extend(refused);
    if check {
        for (deployment_id, replaces) in &in_the_way {
            outcome.pending.push(json!({
                "kind": "deploymentData",
                "id": deployment_id,
                "reason": needs_approval(replaces),
                "replaces": replaces,
            }));
        }
    }
    let mut deployments = Vec::new();
    if !check {
        for (deployment_id, tenant_id, bundle) in bundles.iter() {
            let tenant = storage.for_tenant(tenant_id);
            match service_bundles::finish_import(&tenant, nats, bundle, replace).await {
                Ok(Some(report)) => {
                    let replaces = report["replaces"]
                        .as_array()
                        .map(Vec::as_slice)
                        .unwrap_or_default();
                    if report["complete"] == false && !replace && !replaces.is_empty() {
                        outcome.pending.push(json!({
                            "kind": "deploymentData",
                            "id": deployment_id,
                            "reason": needs_approval(replaces),
                            "replaces": replaces,
                        }));
                    } else if report["complete"] == false {
                        outcome.pending.push(json!({
                            "kind": "deploymentData",
                            "id": deployment_id,
                            "reason": NO_INSTANCE_YET,
                        }));
                    }
                    deployments.push(json!({ "deploymentId": deployment_id, "report": report }));
                }
                Ok(None) => {}
                Err(error) => {
                    outcome.pending.push(json!({
                        "kind": "deploymentData",
                        "id": deployment_id,
                        "reason": format!(
                            "loading its data stopped: {error}; run the same import again to \
                            finish it"
                        ),
                    }));
                    deployments.push(json!({
                        "deploymentId": deployment_id,
                        "error": error.to_string(),
                        "retry": "run the same import again to finish loading its data",
                    }));
                }
            }
        }
    }
    // Devices' State.
    let mut writes = std::mem::take(&mut outcome.state);
    let devices: Vec<Value> = records(&received, "state")
        .iter()
        .filter(|record| record["owner"] == "device")
        .cloned()
        .collect();
    let placed = {
        let mut conn = storage.authority.pool().acquire().await?;
        let mut placed = Vec::new();
        for record in &devices {
            let deployment_id = record["deploymentId"].as_str().unwrap_or_default();
            let participant_id = record["participantId"].as_str().unwrap_or_default();
            let name = record["name"].as_str().unwrap_or_default();
            let physical: Option<Option<String>> = sqlx::query_scalar(
                "SELECT physical_id \
                 FROM trellis_platform.resources \
                 WHERE owner_kind = 'deployment' \
                   AND owner_id = $1 \
                   AND participant_id = $2 \
                   AND kind = 'state' \
                   AND local_name = $3 \
                   AND tenant_id = $4 \
                   AND state = 'ready'",
            )
            .bind(deployment_id)
            .bind(participant_id)
            .bind(name)
            .bind(record["tenantId"].as_str().unwrap_or(DEFAULT_TENANT_ID))
            .fetch_optional(&mut *conn)
            .await?;
            let physical = physical.flatten();
            for value in record["values"].as_array().into_iter().flatten() {
                let principal = value["principalId"].as_str().unwrap_or_default();
                let item = json!({
                    "kind": "deviceState",
                    "id": format!("{deployment_id}/{name}"),
                    "deviceId": principal,
                });
                let instance: Option<String> = sqlx::query_scalar(
                    "SELECT instance_id \
                     FROM trellis_platform.instances \
                     WHERE deployment_id = $1 \
                       AND principal_id = $2",
                )
                .bind(deployment_id)
                .bind(principal)
                .fetch_optional(&mut *conn)
                .await?;
                let bytes = STANDARD
                    .decode(value["value"]["base64"].as_str().unwrap_or_default())
                    .map_err(|_| damaged("a State value is not base64"))?;
                placed.push(match (&physical, instance) {
                    (Some(physical), Some(instance_id)) => {
                        let (suffix, _) = PostgresAuthorizationStore::state_namespace(
                            principal,
                            &trellis_protocol::SessionBinding::Device {
                                deployment_id: deployment_id.to_owned(),
                                instance_id,
                                participant_id: participant_id.to_owned(),
                            },
                            name,
                        )?;
                        Ok((format!("{physical}.{suffix}"), bytes, item))
                    }
                    _ => Err(item),
                });
            }
        }
        placed
    };
    for placed in placed {
        match placed {
            Ok((key, value, item)) => writes.push(StateWrite { key, value, item }),
            Err(mut item) => {
                item["reason"] = json!(if check {
                    "its device's deployment is created by this import, and its State is \
                    written once the deployment's data has loaded"
                } else {
                    "its device or its deployment's State is not here yet; run the same \
                    import again once the deployment's data has loaded"
                });
                outcome.pending.push(item);
            }
        }
    }
    let broker = |error: &dyn std::fmt::Display| AuthError::Broker(error.to_string());
    for write in writes {
        let here = match &state_store {
            Some(store) => store
                .entry(&write.key)
                .await
                .map_err(|error| broker(&error))?
                .filter(|entry| entry.operation == async_nats::jetstream::kv::Operation::Put),
            None => None,
        };
        match (here, &state_store) {
            (Some(here), _) if here.value.as_ref() == write.value.as_slice() => {}
            (Some(_), _) => outcome.skipped.push({
                let mut item = write.item;
                item["reason"] = json!("another value is stored here; it was left as it is");
                item
            }),
            (None, Some(store)) if !check => {
                store
                    .put(&write.key, write.value.into())
                    .await
                    .map_err(|error| broker(&error))?;
                outcome.created.push(write.item);
            }
            (None, _) => outcome.created.push(write.item),
        }
    }
    Ok(json!({
        "applied": !check,
        "source": {
            "installationId": received.meta["sourceInstallationId"],
            "origin": received.meta["sourceOrigin"],
            "trellisVersion": received.meta["trellisVersion"],
            "exportedAt": received.meta["exportedAt"],
        },
        "target": outcome.target,
        "created": outcome.created,
        "matched": outcome.matched,
        "changed": outcome.changed,
        "skipped": outcome.skipped,
        "pending": outcome.pending,
        "administrator": outcome.administrator,
        "access": outcome.access,
        "deployments": deployments,
        "notCarried": NOT_CARRIED,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The content of an export holding `records`, with entries of at most
    /// `limit` bytes, as an export writes it.
    fn content(
        records: &BTreeMap<&'static str, Vec<Value>>,
        limit: usize,
    ) -> Result<Vec<u8>, AuthError> {
        let mut out = MAGIC.to_vec();
        out.extend_from_slice(&FORMAT.to_be_bytes());
        let meta = json!({ "trellisVersion": env!("CARGO_PKG_VERSION") });
        write_entry(
            &mut out,
            "meta.json",
            &mut serde_json::to_vec(&meta)?.as_slice(),
        )?;
        write_records(&mut out, records, limit)?;
        Ok(out)
    }

    #[test]
    fn an_export_writes_only_record_entries_its_import_reads() {
        let limit = 1024;
        let users: Vec<Value> = (0..40)
            .map(|index| json!({ "userId": index, "username": "x".repeat(100) }))
            .collect();
        let grants = vec![json!({ "userId": 1, "capability": "c" })];
        let records = BTreeMap::from([("users", users.clone()), ("grants", grants.clone())]);
        let written = content(&records, limit).unwrap();
        assert!(written.len() > 4 * limit);
        let directory = tempfile::tempdir().unwrap();
        let received = receive(&mut written.as_slice(), directory.path(), limit).unwrap();
        assert_eq!(received.records["users"], users);
        assert_eq!(received.records["grants"], grants);
        assert_eq!(received.records["roles"], Vec::<Value>::new());

        let oversized = BTreeMap::from([("users", vec![json!({ "username": "x".repeat(limit) })])]);
        assert!(matches!(
            content(&oversized, limit),
            Err(AuthError::Invalid(_))
        ));
    }

    #[test]
    fn format_v1_export_carries_multi_tenant_records_cleanly() {
        let tenants = vec![json!({
            "tenant_id": "krishi-dev",
            "title": "Krishi Dev",
            "description": "Staging",
            "state": "active",
            "quotas_json": {"maxStorageBytes": 1048576},
            "instance_id": "I_DEV",
            "created_at": 100,
            "updated_at": 100,
        })];
        let records = BTreeMap::from([("tenants", tenants.clone())]);
        let bytes = content(&records, 4096).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let received = receive(&mut bytes.as_slice(), dir.path(), 4096).unwrap();
        assert_eq!(received.records["tenants"], tenants);
    }
}
