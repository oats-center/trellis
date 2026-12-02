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

use super::rpc::{caller, requested_id, rpc_error, PRINCIPAL_KINDS};
use super::sqlite::timestamp;
use super::{blocking, AuthError, SqliteAuthorizationStore};

/// Minimum retention floor for `auth_security_audit` compaction (7 days) so
/// 24-hour enrollment refusal alerts and secret-reveal rate limits are never
/// cleared prematurely.
pub(crate) const MIN_AUDIT_RETENTION_SECONDS: i64 = 7 * 86_400;

/// Default retention window for `auth_security_audit` compaction (90 days).
pub(crate) const DEFAULT_AUDIT_RETENTION_DAYS: u32 = 90;

const AUDIT_ARCHIVE_BATCH: usize = 500;
const AUDIT_CAPABILITY: &str = "trellis.auth.v1:audit.read";
const AUDIT_ARCHIVE_SIGNATURE_DOMAIN: &[u8] = b"trellis.auth.audit_archive.v1\0";

/// Register `Auth.Audit.Query` on the Auth RPC provider.
pub(super) fn register_rpc<P: ParticipantDescriptor>(
    provider: &mut Provider<'_, P>,
    store: Arc<SqliteAuthorizationStore>,
) {
    provider.register_audit_query(move |context, input| {
        let store = Arc::clone(&store);
        async move {
            let actor = caller(&context, None).map_err(rpc_error)?;
            blocking(move || query_audit(&store, &actor, &input))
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

pub(crate) fn query_audit(
    store: &SqliteAuthorizationStore,
    actor: &str,
    input: &AuthAuditQueryRequest,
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
            "SELECT audit_id, actor_principal_id, kind, target_id, data_json, created_at \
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
        for (audit_id, actor_id, kind, target_id, data_json, created_at) in page_rows {
            let data: Value = serde_json::from_str(data_json).unwrap_or(Value::Null);
            items.push(AuthAuditEntry {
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
    if let Ok(dir_file) = File::open(archive_dir) {
        let _ = dir_file.sync_all();
    }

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
