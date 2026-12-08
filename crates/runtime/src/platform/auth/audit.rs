//! Security audit query RPC (`Auth.Audit.Query`), post-commit audit emission,
//! and signed archive-and-compact retention for `auth_security_audit`.

use std::fs::{self, File};
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use ed25519_dalek::Signer as _;
use flate2::write::GzEncoder;
use flate2::Compression;
use rusqlite::types::Value as SqlValue;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest as _, Sha256};
use time::format_description::well_known::Rfc3339;
use time::OffsetDateTime;
use trellis_protocol::model::IdKind;
use trellis_protocol::{
    canonicalize_json, decode_pagination_cursor, encode_pagination_cursor, pagination_query_digest,
};
use trellis_rs::generated::{ParticipantDescriptor, Timestamp, Ulid};
use trellis_runtime_apis::{
    __types::{trellis::*, CursorPage, CursorPageInfo},
    apis::trellis_auth_v1::Provider,
};

use super::rpc::{
    caller, requested_id, requested_tenant, resolve_operator_tenant_capability, rpc_error,
    PRINCIPAL_KINDS,
};
use super::sqlite::timestamp;
use super::{blocking, AuthError, SqliteAuthorizationStore};

/// Minimum retention floor for `auth_security_audit` compaction (7 days) so
/// 24-hour enrollment refusal alerts and secret-reveal rate limits are never
/// cleared prematurely.
pub(crate) const MIN_AUDIT_RETENTION_SECONDS: i64 = 7 * 86_400;

const AUDIT_ARCHIVE_BATCH: usize = 500;
const AUDIT_CAPABILITY: &str = "trellis.auth.v1:audit.read";
const AUDIT_ARCHIVE_SIGNATURE_DOMAIN: &[u8] = b"trellis.auth.audit_archive.v1\0";

/// Register `Auth.Audit.Query` on the Auth RPC provider.
pub(super) fn register_rpc<P: ParticipantDescriptor>(
    provider: &mut Provider<'_, P>,
    store: Arc<SqliteAuthorizationStore>,
    oauth: Arc<super::OAuthEngine>,
    operational: async_nats::Client,
) {
    provider.register_audit_query(move |context, input| {
        let store = Arc::clone(&store);
        let oauth = Arc::clone(&oauth);
        let operational = operational.clone();
        async move {
            let actor = caller(&context, None).map_err(rpc_error)?;
            blocking(move || {
                let req_tid =
                    requested_tenant(input.tenant_id.as_ref().map(|t| t.as_str()), &input.extra);
                let explicit_tid = req_tid.is_some();
                let target = resolve_operator_tenant_capability(
                    &store,
                    &oauth,
                    &operational,
                    &actor,
                    req_tid,
                    AUDIT_CAPABILITY,
                )?;
                let tenant_filter =
                    if target.cell.is_none() && (explicit_tid || !target.is_system_admin) {
                        Some(target.tenant_id.as_str())
                    } else {
                        None
                    };
                target.run_sync(|target_store| {
                    query_audit_filtered(target_store, &actor, &input, tenant_filter)
                })
            })
            .await
            .map_err(rpc_error)
        }
    });
}

/// Emit a structured post-commit security audit event for real-time log/OTLP
/// pipelines. Call only after the enclosing SQLite transaction has committed.
pub(crate) fn emit_post_commit_audit(
    audit_id: &str,
    actor_principal_id: Option<&str>,
    kind: &str,
    target_id: &str,
    created_at: i64,
) {
    tracing::info!(
        target: "trellis.auth.audit",
        audit_id = %audit_id,
        actor_principal_id = actor_principal_id.unwrap_or(""),
        audit_kind = %kind,
        target_id = %target_id,
        created_at = created_at,
        "trellis.auth.security_audit"
    );
}

#[derive(Debug, Serialize, Deserialize)]
struct AuditCursorAfter {
    created_at: i64,
    audit_id: String,
}

fn parse_rfc3339_seconds(value: &Timestamp) -> Result<i64, AuthError> {
    OffsetDateTime::parse(value.as_str(), &Rfc3339)
        .map(|dt| dt.unix_timestamp())
        .map_err(|_| AuthError::Invalid("invalid timestamp".into()))
}

#[allow(dead_code)]
pub(crate) fn query_audit(
    store: &SqliteAuthorizationStore,
    actor: &str,
    input: &AuthAuditQueryRequest,
) -> Result<AuthAuditQueryResponse, AuthError> {
    query_audit_filtered(store, actor, input, None)
}

pub(crate) fn query_audit_filtered(
    store: &SqliteAuthorizationStore,
    actor: &str,
    input: &AuthAuditQueryRequest,
    tenant_filter: Option<&str>,
) -> Result<AuthAuditQueryResponse, AuthError> {
    let limit = input
        .page
        .as_ref()
        .and_then(|page| page.limit)
        .unwrap_or(50);
    if !(1..=200).contains(&limit) {
        return Err(AuthError::Invalid("invalid page limit".into()));
    }

    let actor_filter = match input.actor_principal_id.as_ref() {
        Some(raw) => Some(requested_id(raw, PRINCIPAL_KINDS)?),
        None => None,
    };
    let kind_filter = input
        .kind
        .as_ref()
        .map(|s| s.as_str().trim())
        .filter(|value| !value.is_empty())
        .map(str::to_owned);
    let target_filter = input
        .target_id
        .as_ref()
        .map(|s| s.as_str().trim())
        .filter(|value| !value.is_empty())
        .map(str::to_owned);
    let since_ts = input
        .since
        .as_ref()
        .map(parse_rfc3339_seconds)
        .transpose()?;
    let until_ts = input
        .until
        .as_ref()
        .map(parse_rfc3339_seconds)
        .transpose()?;
    let search_filter = input
        .search
        .as_ref()
        .map(|s| s.as_str().trim())
        .filter(|value| !value.is_empty())
        .map(|value| value.to_ascii_lowercase());

    let query_digest = pagination_query_digest(
        "trellis.auth.v1:Audit.Query",
        &json!({
            "actorPrincipalId": actor_filter,
            "kind": kind_filter,
            "targetId": target_filter,
            "since": since_ts,
            "until": until_ts,
            "search": search_filter,
            "tenantId": tenant_filter,
        }),
    )
    .map_err(|_| AuthError::Invalid("invalid audit query".into()))?;

    let after: Option<AuditCursorAfter> =
        match input.page.as_ref().and_then(|page| page.cursor.as_deref()) {
            Some(cursor) => Some(
                decode_pagination_cursor::<AuditCursorAfter>(cursor, &query_digest)
                    .map_err(|_| AuthError::Invalid("invalid pagination cursor".into()))?,
            ),
            None => None,
        };

    store.read(|connection| {
        SqliteAuthorizationStore::require_capability(connection, actor, AUDIT_CAPABILITY)?;

        let mut clauses: Vec<String> = Vec::new();
        let mut params: Vec<SqlValue> = Vec::new();

        if let Some(tid) = tenant_filter {
            params.push(SqlValue::Text(tid.to_owned()));
            clauses.push(format!("COALESCE(tenant_id, 'default') = ?{}", params.len()));
        }
        if let Some(ref actor_id) = actor_filter {
            params.push(SqlValue::Text(actor_id.clone()));
            clauses.push(format!("actor_principal_id = ?{}", params.len()));
        }
        if let Some(ref kind) = kind_filter {
            params.push(SqlValue::Text(kind.clone()));
            clauses.push(format!("kind = ?{}", params.len()));
        }
        if let Some(ref target) = target_filter {
            params.push(SqlValue::Text(target.clone()));
            clauses.push(format!("target_id = ?{}", params.len()));
        }
        if let Some(since) = since_ts {
            params.push(SqlValue::Integer(since));
            clauses.push(format!("created_at >= ?{}", params.len()));
        }
        if let Some(until) = until_ts {
            params.push(SqlValue::Integer(until));
            clauses.push(format!("created_at <= ?{}", params.len()));
        }
        if let Some(ref needle) = search_filter {
            let escaped = needle
                .replace('\\', "\\\\")
                .replace('%', "\\%")
                .replace('_', "\\_");
            let pattern = format!("%{escaped}%");
            params.push(SqlValue::Text(pattern));
            let idx = params.len();
            clauses.push(format!(
                "(lower(kind) LIKE ?{idx} ESCAPE '\\' OR lower(target_id) LIKE ?{idx} ESCAPE '\\' \
                 OR lower(COALESCE(actor_principal_id, '')) LIKE ?{idx} ESCAPE '\\' \
                 OR lower(data_json) LIKE ?{idx} ESCAPE '\\')"
            ));
        }
        if let Some(ref cursor) = after {
            params.push(SqlValue::Integer(cursor.created_at));
            let ts_idx = params.len();
            params.push(SqlValue::Text(cursor.audit_id.clone()));
            let id_idx = params.len();
            clauses.push(format!(
                "(created_at < ?{ts_idx} OR (created_at = ?{ts_idx} AND audit_id < ?{id_idx}))"
            ));
        }

        let where_sql = if clauses.is_empty() {
            String::new()
        } else {
            format!("WHERE {}", clauses.join(" AND "))
        };
        let fetch_limit = i64::from(limit) + 1;
        params.push(SqlValue::Integer(fetch_limit));
        let limit_idx = params.len();

        let sql = format!(
            "SELECT audit_id, actor_principal_id, kind, target_id, data_json, created_at, COALESCE(tenant_id, 'default') \
             FROM auth_security_audit \
             {where_sql} \
             ORDER BY created_at DESC, audit_id DESC \
             LIMIT ?{limit_idx}"
        );

        let mut statement = connection.prepare(&sql)?;
        let rows = statement
            .query_map(rusqlite::params_from_iter(params.iter()), |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, Option<String>>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, String>(4)?,
                    row.get::<_, i64>(5)?,
                    row.get::<_, String>(6)?,
                ))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;

        let has_more = rows.len() > limit as usize;
        let page_rows = if has_more {
            &rows[..limit as usize]
        } else {
            &rows[..]
        };

        let mut items = Vec::with_capacity(page_rows.len());
        for (audit_id, actor_id, kind, target_id, data_json, created_at, tenant_id) in page_rows {
            let data: Value = serde_json::from_str(data_json).unwrap_or(Value::Null);
            items.push(AuthAuditEntry {
                tenant_id: Some(AuthTenantId(tenant_id.clone())),
                audit_id: Ulid::parse(audit_id).map_err(|_| AuthError::Unavailable)?,
                actor_principal_id: actor_id
                    .as_deref()
                    .map(Ulid::parse)
                    .transpose()
                    .map_err(|_| AuthError::Unavailable)?,
                kind: AuthName(kind.clone()),
                target_id: AuthPath(target_id.clone()),
                data,
                created_at: timestamp(*created_at)?,
                extra: Default::default(),
            });
        }

        let next_cursor = if has_more {
            page_rows.last().map(|last| {
                encode_pagination_cursor(
                    &query_digest,
                    &AuditCursorAfter {
                        created_at: last.5,
                        audit_id: last.0.clone(),
                    },
                )
            })
        } else {
            None
        }
        .transpose()
        .map_err(|_| AuthError::Unavailable)?;

        Ok(CursorPage {
            items,
            page: CursorPageInfo { next_cursor },
        })
    })
}

/// Signed manifest accompanying each compacted `auth_security_audit` archive.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct AuditArchiveSignature {
    pub(crate) archive_file: String,
    pub(crate) installation_id: String,
    pub(crate) key_id: String,
    pub(crate) first_audit_id: String,
    pub(crate) last_audit_id: String,
    pub(crate) row_count: usize,
    pub(crate) sha256: String,
    pub(crate) archived_at: i64,
    pub(crate) signature: String,
}

/// Archive one batch of `auth_security_audit` rows older than `cutoff` into a
/// gzipped JSONL file with an Ed25519 signature manifest, sync to disk, and
/// only then delete those exact rows from SQLite.
pub(crate) fn archive_and_compact_batch(
    store: &SqliteAuthorizationStore,
    archive_dir: &Path,
    now: i64,
    retention_seconds: i64,
) -> Result<Option<(PathBuf, AuditArchiveSignature)>, AuthError> {
    let effective_retention = retention_seconds.max(MIN_AUDIT_RETENTION_SECONDS);
    let cutoff = now.saturating_sub(effective_retention);

    let rows: Vec<(String, Option<String>, String, String, String, i64)> =
        store.read(|connection| {
            let mut stmt = connection.prepare(
                "SELECT audit_id, actor_principal_id, kind, target_id, data_json, created_at \
                 FROM auth_security_audit \
                 WHERE created_at <= ?1 \
                 ORDER BY created_at ASC, audit_id ASC \
                 LIMIT ?2",
            )?;
            let found = stmt
                .query_map(
                    rusqlite::params![cutoff, AUDIT_ARCHIVE_BATCH as i64],
                    |row| {
                        Ok((
                            row.get(0)?,
                            row.get(1)?,
                            row.get(2)?,
                            row.get(3)?,
                            row.get(4)?,
                            row.get(5)?,
                        ))
                    },
                )?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(found)
        })?;

    if rows.is_empty() {
        return Ok(None);
    }

    fs::create_dir_all(archive_dir).map_err(|_| AuthError::Unavailable)?;

    let first_id = rows.first().expect("non-empty").0.clone();
    let last_id = rows.last().expect("non-empty").0.clone();
    let batch_id = IdKind::Audit.generate();
    let archive_name = format!("audit-{first_id}-{last_id}-{batch_id}.jsonl.gz");
    let archive_path = archive_dir.join(&archive_name);
    let sig_path = archive_dir.join(format!("{archive_name}.sig.json"));

    // 1. Write gzipped JSONL and compute SHA-256 of the compressed archive.
    let mut compressed = Vec::new();
    {
        let mut encoder = GzEncoder::new(&mut compressed, Compression::default());
        for (audit_id, actor_id, kind, target_id, data_json, created_at) in &rows {
            let data: Value = serde_json::from_str(data_json).unwrap_or(Value::Null);
            let line = serde_json::to_string(&json!({
                "auditId": audit_id,
                "actorPrincipalId": actor_id,
                "kind": kind,
                "targetId": target_id,
                "data": data,
                "createdAt": timestamp(*created_at)?.as_str(),
            }))
            .map_err(|_| AuthError::Unavailable)?;
            encoder
                .write_all(line.as_bytes())
                .and_then(|_| encoder.write_all(b"\n"))
                .map_err(|_| AuthError::Unavailable)?;
        }
        encoder.finish().map_err(|_| AuthError::Unavailable)?;
    }

    let sha256 = URL_SAFE_NO_PAD.encode(Sha256::digest(&compressed));
    {
        let mut file = File::create(&archive_path).map_err(|_| AuthError::Unavailable)?;
        file.write_all(&compressed)
            .and_then(|_| file.sync_all())
            .map_err(|_| AuthError::Unavailable)?;
    }

    // 2. Sign canonical archive metadata with the active Auth Ed25519 issuer key.
    let (key_id, signing_key) = store.read(|connection| {
        let signer = store.current_signer(connection)?;
        Ok((super::sqlite::issuer_key(&signer).key_id, signer))
    })?;
    let unsigned = json!({
        "archiveFile": archive_name,
        "installationId": store.settings.instance_id.as_str(),
        "keyId": key_id,
        "firstAuditId": first_id,
        "lastAuditId": last_id,
        "rowCount": rows.len(),
        "sha256": sha256,
        "archivedAt": now,
    });
    let canonical = canonicalize_json(&unsigned).map_err(|_| AuthError::Unavailable)?;
    let mut signing_input =
        Vec::with_capacity(AUDIT_ARCHIVE_SIGNATURE_DOMAIN.len() + canonical.len());
    signing_input.extend_from_slice(AUDIT_ARCHIVE_SIGNATURE_DOMAIN);
    signing_input.extend_from_slice(canonical.as_bytes());
    let signature = URL_SAFE_NO_PAD.encode(signing_key.sign(&signing_input).to_bytes());

    let manifest = AuditArchiveSignature {
        archive_file: archive_name,
        installation_id: store.settings.instance_id.as_str().to_owned(),
        key_id,
        first_audit_id: first_id,
        last_audit_id: last_id,
        row_count: rows.len(),
        sha256,
        archived_at: now,
        signature,
    };
    {
        let manifest_bytes =
            serde_json::to_vec_pretty(&manifest).map_err(|_| AuthError::Unavailable)?;
        let mut file = File::create(&sig_path).map_err(|_| AuthError::Unavailable)?;
        file.write_all(&manifest_bytes)
            .and_then(|_| file.sync_all())
            .map_err(|_| AuthError::Unavailable)?;
    }
    File::open(archive_dir)
        .and_then(|dir_file| dir_file.sync_all())
        .map_err(|_| AuthError::Unavailable)?;

    // 3. Delete only the exact archived audit_ids after durable archive sync.
    let ids: Vec<String> = rows.into_iter().map(|row| row.0).collect();
    store.transaction(|connection| {
        let mut delete =
            connection.prepare("DELETE FROM auth_security_audit WHERE audit_id = ?1")?;
        for audit_id in &ids {
            delete.execute([audit_id])?;
        }
        Ok(())
    })?;

    Ok(Some((archive_path, manifest)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use ed25519_dalek::{Signature, Verifier as _, VerifyingKey};

    fn open_test_store(dir: &Path) -> SqliteAuthorizationStore {
        let db_path = dir.join("platform.db");
        let mut conn = rusqlite::Connection::open(&db_path).unwrap();
        let v1 = refinery::Migration::unapplied(
            "V1__platform_init",
            include_str!("../../storage/sqlite/platform/V1__platform_init.sql"),
        )
        .unwrap();
        let v2 = refinery::Migration::unapplied(
            "V2__platform_audit_and_retention",
            include_str!("../../storage/sqlite/platform/V2__platform_audit_and_retention.sql"),
        )
        .unwrap();
        let v3 = refinery::Migration::unapplied(
            "V3__tenants",
            include_str!("../../storage/sqlite/platform/V3__tenants.sql"),
        )
        .unwrap();
        let v4 = refinery::Migration::unapplied(
            "V4__tenant_cells",
            include_str!("../../storage/sqlite/platform/V4__tenant_cells.sql"),
        )
        .unwrap();
        let v5 = refinery::Migration::unapplied(
            "V5__platform_ephemeral_retention",
            include_str!("../../storage/sqlite/platform/V5__platform_ephemeral_retention.sql"),
        )
        .unwrap();
        refinery::Runner::new(&[v1, v2, v3, v4, v5])
            .run(&mut conn)
            .unwrap();
        let store = SqliteAuthorizationStore::from_connection(
            conn,
            ed25519_dalek::SigningKey::from_bytes(&[29; 32]),
            super::super::sqlite::AuthSettings {
                avatar_external_fetch_enabled: false,
                administration: Default::default(),
                instance_id: trellis_protocol::model::IdKind::Installation.generate(),
                account: "audit-test".into(),
                oauth_issuer: "https://auth.example".into(),
                console_origin: Some("https://trellis.example".into()),
                nats_sentinel: None,
                authority_lifetime_seconds: 300,
                clock_skew_seconds: 30,
                oauth_admission_lifetime_seconds: 300,
                issuer_activation_delay_seconds: 60,
                login_lifetime_seconds: 86400,
                enforcement_page_size: 128,
                jetstream_replicas: 1,
                jobs_db_path: None,
            },
            dir.join("issuer.keys"),
        )
        .unwrap();
        store.initialize_issuer(1_000).unwrap();
        store
    }

    #[test]
    fn query_audit_filters_paginates_and_archives_with_valid_ed25519_signature() {
        let dir = tempfile::tempdir().unwrap();
        let store = open_test_store(dir.path());
        let actor_a = store
            .seed_administrator_and_console(
                "https://trellis.example",
                "admin",
                "Passw0rd!1234",
                1_000,
            )
            .unwrap();
        let actor_b = trellis_protocol::model::IdKind::User.generate();
        let id_old_1 = trellis_protocol::model::IdKind::Audit.generate();
        let id_old_2 = trellis_protocol::model::IdKind::Audit.generate();
        let id_new_1 = trellis_protocol::model::IdKind::Audit.generate();

        store
            .transaction(|conn| {
                conn.execute(
                    "INSERT INTO auth_principals(principal_id,kind,state,created_at,updated_at,version) \
                     VALUES(?1,'user','active',1,1,1)",
                    rusqlite::params![&actor_b],
                )?;
                conn.execute("DELETE FROM auth_security_audit", [])?;
                for (id, actor, kind, target, ts) in [
                    (&id_old_1, &actor_a, "rpc.users.create", "target-1", 100i64),
                    (&id_old_2, &actor_b, "rpc.users.disable", "target-2", 200i64),
                    (&id_new_1, &actor_a, "rpc.users.create", "target-3", 900_000i64),
                ] {
                    conn.execute(
                        "INSERT INTO auth_security_audit(audit_id,actor_principal_id,kind,target_id,data_json,created_at) \
                         VALUES(?1,?2,?3,?4,'{\"ok\":true}',?5)",
                        rusqlite::params![id, actor, kind, target, ts],
                    )?;
                }
                Ok(())
            })
            .unwrap();

        // Keyset pagination: page 1 (limit 2) + page 2 (limit 2).
        let page1 = query_audit(
            &store,
            &actor_a,
            &AuthAuditQueryRequest {
                tenant_id: None,
                actor_principal_id: None,
                kind: None,
                target_id: None,
                since: None,
                until: None,
                search: None,
                page: Some(trellis_runtime_apis::CursorQuery {
                    limit: Some(2),
                    cursor: None,
                }),
                extra: Default::default(),
            },
        )
        .unwrap();
        assert_eq!(page1.items.len(), 2);
        assert_eq!(page1.items[0].audit_id.to_string(), id_new_1);
        assert_eq!(page1.items[1].audit_id.to_string(), id_old_2);
        let cursor = page1.page.next_cursor.expect("expected next cursor");

        let page2 = query_audit(
            &store,
            &actor_a,
            &AuthAuditQueryRequest {
                tenant_id: None,
                actor_principal_id: None,
                kind: None,
                target_id: None,
                since: None,
                until: None,
                search: None,
                page: Some(trellis_runtime_apis::CursorQuery {
                    limit: Some(2),
                    cursor: Some(cursor),
                }),
                extra: Default::default(),
            },
        )
        .unwrap();
        assert_eq!(page2.items.len(), 1);
        assert_eq!(page2.items[0].audit_id.to_string(), id_old_1);
        assert!(page2.page.next_cursor.is_none());

        // Filter by actor + kind.
        let filtered = query_audit(
            &store,
            &actor_a,
            &AuthAuditQueryRequest {
                tenant_id: None,
                actor_principal_id: Some(Ulid::parse(&actor_a).unwrap()),
                kind: Some(AuthName("rpc.users.create".to_owned())),
                target_id: None,
                since: None,
                until: None,
                search: None,
                page: None,
                extra: Default::default(),
            },
        )
        .unwrap();
        assert_eq!(filtered.items.len(), 2);

        // Archive & compact rows older than cutoff
        // (now = 1_000_000, retention = 7 days -> cutoff = 395_200).
        let archive_dir = dir.path().join("audit-archives");
        let (archive_path, manifest) =
            archive_and_compact_batch(&store, &archive_dir, 1_000_000, MIN_AUDIT_RETENTION_SECONDS)
                .unwrap()
                .expect("expected archive batch");
        assert_eq!(manifest.row_count, 2);
        assert!(archive_path.exists());

        // Verify SHA-256 of the .jsonl.gz file and Ed25519 signature.
        let gz_bytes = std::fs::read(&archive_path).unwrap();
        let actual_sha = URL_SAFE_NO_PAD.encode(Sha256::digest(&gz_bytes));
        assert_eq!(manifest.sha256, actual_sha);

        let public_key_b64: String = store
            .read(|conn| {
                Ok(conn.query_row(
                    "SELECT public_key FROM auth_authorization_issuers WHERE key_id=?1",
                    [&manifest.key_id],
                    |row| row.get(0),
                )?)
            })
            .unwrap();
        let pk_bytes: [u8; 32] = URL_SAFE_NO_PAD
            .decode(public_key_b64)
            .unwrap()
            .try_into()
            .unwrap();
        let verifying_key = VerifyingKey::from_bytes(&pk_bytes).unwrap();
        let sig_bytes: [u8; 64] = URL_SAFE_NO_PAD
            .decode(&manifest.signature)
            .unwrap()
            .try_into()
            .unwrap();
        let sig = Signature::from_bytes(&sig_bytes);
        let unsigned = json!({
            "archiveFile": manifest.archive_file,
            "installationId": manifest.installation_id,
            "keyId": manifest.key_id,
            "firstAuditId": manifest.first_audit_id,
            "lastAuditId": manifest.last_audit_id,
            "rowCount": manifest.row_count,
            "sha256": manifest.sha256,
            "archivedAt": manifest.archived_at,
        });
        let canonical = canonicalize_json(&unsigned).unwrap();
        let mut signing_input =
            Vec::with_capacity(AUDIT_ARCHIVE_SIGNATURE_DOMAIN.len() + canonical.len());
        signing_input.extend_from_slice(AUDIT_ARCHIVE_SIGNATURE_DOMAIN);
        signing_input.extend_from_slice(canonical.as_bytes());
        verifying_key
            .verify(&signing_input, &sig)
            .expect("Ed25519 archive signature must verify");

        // Only the 2 archived rows were compacted; the newer row survives.
        let remaining = query_audit(
            &store,
            &actor_a,
            &AuthAuditQueryRequest {
                tenant_id: None,
                actor_principal_id: None,
                kind: None,
                target_id: None,
                since: None,
                until: None,
                search: None,
                page: None,
                extra: Default::default(),
            },
        )
        .unwrap();
        assert_eq!(remaining.items.len(), 1);
        assert_eq!(remaining.items[0].audit_id.to_string(), id_new_1);

        // Verify prune_bounded_retention executes cleanly on bundled SQLite
        // (no SQLITE_ENABLE_UPDATE_DELETE_LIMIT syntax error).
        let pruned = store
            .prune_bounded_retention(1_000_000, MIN_AUDIT_RETENTION_SECONDS)
            .unwrap();
        assert_eq!(pruned, 0);
    }
}
